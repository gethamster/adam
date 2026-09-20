//! Resolves compiled channel routes into an effective route plan (`compiler/channel-route-plan.ts`).

use indexmap::IndexMap;

use crate::diagnostics::{CompilerDiagnostic, create_channel_route_shadowed_diagnostic};
use crate::error::CompileResult;
use crate::host_inventory::HOST_HTTP_INVENTORY;
use crate::manifest::{
    CompiledChannelDefinition, CompiledChannelPreflightDefinition, CompiledChannelRoutePlan,
    CompiledShadowedChannelRoute, OptionsMethod,
};
use crate::source_graph::{AgentModuleBinding, AgentSourceDescriptor};

pub struct ChannelRoutePlanInput<'a> {
    pub bindings: &'a IndexMap<String, AgentModuleBinding>,
    pub channels: &'a [CompiledChannelDefinition],
    pub diagnostics: Option<&'a mut Vec<CompilerDiagnostic>>,
    pub node_id: &'a str,
    pub sources: &'a IndexMap<String, AgentSourceDescriptor>,
}

pub fn create_compiled_channel_route_plan(
    input: ChannelRoutePlanInput<'_>,
) -> CompileResult<CompiledChannelRoutePlan> {
    let mut effective: Vec<CompiledChannelDefinition> = Vec::new();
    let mut shadowed: Vec<CompiledShadowedChannelRoute> = Vec::new();
    let mut diagnostics = input.diagnostics;

    for channel in input.channels {
        if let Some(reserved) = HOST_HTTP_INVENTORY.iter().find(|host| {
            methods_overlap(channel.method.as_str(), host.method.as_str())
                && route_patterns_overlap(&channel.url_path, host.path)
        }) {
            return Err(compile_err!(
                "compile/reserved-route-collision: {} {} overlaps reserved {} {}.",
                channel.method.as_str(),
                channel.url_path,
                reserved.method.as_str(),
                reserved.path
            ));
        }
        let winner = effective.iter().find(|candidate| {
            methods_overlap(channel.method.as_str(), candidate.method.as_str())
                && route_patterns_overlap(&channel.url_path, &candidate.url_path)
        });
        let Some(winner) = winner else {
            effective.push(channel.clone());
            continue;
        };
        if winner.source_id == channel.source_id {
            return Err(compile_err!(
                "compile/channel-route-duplicate: source \"{}\" emits {} {} more than once.",
                channel.source_id,
                channel.method.as_str(),
                channel.url_path
            ));
        }
        let (Some(_binding), Some(source), Some(winner_source)) = (
            input.bindings.get(&channel.source_id),
            input.sources.get(&channel.source_id),
            input.sources.get(&winner.source_id),
        ) else {
            return Err(compile_err!(
                "Channel source \"{}\" has no compiled binding.",
                channel.source_id
            ));
        };
        shadowed.push(CompiledShadowedChannelRoute {
            method: channel.method,
            source: source.clone(),
            url_path: channel.url_path.clone(),
            winner_source_id: winner.source_id.clone(),
        });
        if let Some(diagnostics) = diagnostics.as_deref_mut() {
            diagnostics.push(create_channel_route_shadowed_diagnostic(
                source,
                channel.method.as_str(),
                input.node_id,
                &channel.url_path,
                winner_source,
            ));
        }
    }

    let preflight = derive_preflights(&effective)?;
    Ok(CompiledChannelRoutePlan {
        effective,
        preflight,
        shadowed,
    })
}

fn derive_preflights(
    effective: &[CompiledChannelDefinition],
) -> CompileResult<Vec<CompiledChannelPreflightDefinition>> {
    let cors_routes: Vec<&CompiledChannelDefinition> = effective
        .iter()
        .filter(|channel| channel.method.as_str() != "WEBSOCKET" && channel.cors.is_some())
        .collect();
    for (index, route) in cors_routes.iter().enumerate() {
        if let Some(conflict) = cors_routes[index + 1..].iter().find(|candidate| {
            route_patterns_overlap(&route.url_path, &candidate.url_path)
                && cors_json(route) != cors_json(candidate)
        }) {
            return Err(compile_err!(
                "compile/channel-cors-conflict: overlapping routes at \"{}\" and \"{}\" declare different CORS policies.",
                route.url_path,
                conflict.url_path
            ));
        }
    }

    let mut by_path: IndexMap<String, Vec<&CompiledChannelDefinition>> = IndexMap::new();
    for channel in &cors_routes {
        by_path
            .entry(normalize_route_pattern(&channel.url_path))
            .or_default()
            .push(channel);
    }
    let mut preflights = Vec::new();
    for routes in by_path.values() {
        let first = routes[0];
        let normalized_cors = cors_json(first);
        if routes
            .iter()
            .any(|route| cors_json(route) != normalized_cors)
        {
            return Err(compile_err!(
                "compile/channel-cors-conflict: routes at \"{}\" declare different CORS policies.",
                first.url_path
            ));
        }
        if effective.iter().any(|route| {
            route.method.as_str() == "OPTIONS"
                && route_patterns_overlap(&route.url_path, &first.url_path)
        }) {
            return Err(compile_err!(
                "compile/channel-preflight-collision: explicit OPTIONS route overlaps generated preflight at \"{}\".",
                first.url_path
            ));
        }
        let mut source_ids: Vec<String> = Vec::new();
        for route in routes {
            if !source_ids.contains(&route.source_id) {
                source_ids.push(route.source_id.clone());
            }
        }
        preflights.push(CompiledChannelPreflightDefinition {
            cors: first.cors.clone().expect("cors routes carry cors"),
            method: OptionsMethod,
            source_ids,
            url_path: first.url_path.clone(),
        });
    }
    Ok(preflights)
}

fn cors_json(channel: &CompiledChannelDefinition) -> String {
    serde_json::to_string(&channel.cors).expect("cors serializes")
}

pub(crate) fn methods_overlap(left: &str, right: &str) -> bool {
    left == "ALL" || right == "ALL" || left == right
}

pub(crate) fn route_patterns_overlap(left: &str, right: &str) -> bool {
    let left_segments = split_route(left);
    let right_segments = split_route(right);
    left_segments.len() == right_segments.len()
        && left_segments
            .iter()
            .zip(right_segments.iter())
            .all(|(l, r)| is_parameter(l) || is_parameter(r) || l == r)
}

pub(crate) fn normalize_route_pattern(path: &str) -> String {
    split_route(path)
        .into_iter()
        .map(|segment| if is_parameter(segment) { ":" } else { segment })
        .collect::<Vec<_>>()
        .join("/")
}

fn split_route(path: &str) -> Vec<&str> {
    path.trim_matches('/').split('/').collect()
}

fn is_parameter(segment: &str) -> bool {
    segment.starts_with(':')
        || (segment.len() >= 3
            && segment.starts_with('[')
            && segment.ends_with(']')
            && !segment[1..segment.len() - 1].contains(']'))
}
