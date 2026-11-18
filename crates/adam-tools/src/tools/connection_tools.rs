//! Cache-stable framework connection tools (Eve #4023 and explicit sign-in #4135).
#[path = "connection_tools_approval.rs"]
mod approval;
#[path = "connection_tools_definitions.rs"]
mod definitions;
#[path = "connection_tools_execute.rs"]
mod execution;
use crate::{
    connection_rank::{RankCandidate, rank_connection_tools},
    connection_signature::render_tool_signature,
    connections::{
        CONNECTION_REGISTRY_KEY, ConnectionRegistryAccess, ConnectionSummary, ConnectionToolError,
    },
};
use adam_context::get_context;
use adam_definitions::{
    BoxError,
    authorization::AuthorizationSignal,
    connection::{ConnectionAuthError, ConnectionToolMetadata},
    dynamic::{DynamicDefinition, DynamicResolver},
    tool::{DynamicToolResult, ToolError, ToolOutcome},
};
use adam_protocol::JsonValue;
use serde::Deserialize;
use serde_json::json;
use std::{collections::BTreeMap, sync::Arc};

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct SearchInput {
    query: Option<String>,
    connection: Option<String>,
    #[serde(default)]
    sign_in: bool,
    limit: Option<f64>,
    offset: Option<f64>,
}
fn registry() -> Result<Arc<dyn ConnectionRegistryAccess>, ToolError> {
    get_context(&CONNECTION_REGISTRY_KEY)
        .map_err(|e| ToolError::message(e.to_string()))?
        .ok_or_else(|| ToolError::message("This agent has no connections."))
}
fn require_connection(
    registry: &dyn ConnectionRegistryAccess,
    name: &str,
) -> Result<ConnectionSummary, ToolError> {
    registry
        .connections()
        .into_iter()
        .find(|c| c.connection_name == name)
        .ok_or_else(|| {
            ToolError::message(format!(
                "Connection \"{name}\" is not available. Available connections: {}.",
                registry.connection_names().join(", ")
            ))
        })
}
fn clamp(value: Option<f64>, min: usize, max: usize, fallback: usize) -> usize {
    value.filter(|v| v.is_finite()).map_or(fallback, |v| {
        v.trunc().clamp(min as f64, max as f64) as usize
    })
}
struct Unavailable {
    connection: String,
    error: String,
    terminal: bool,
    requires_sign_in: bool,
}
enum Listed {
    Tools(Vec<ConnectionToolMetadata>),
    Unavailable(Unavailable),
    SignIn(AuthorizationSignal),
}
async fn list(
    registry: &dyn ConnectionRegistryAccess,
    connection: &ConnectionSummary,
    sign_in: bool,
    completed: bool,
) -> Result<Listed, ToolError> {
    let name = &connection.connection_name;
    let error = match registry.tool_metadata(name).await {
        Ok(tools) => return Ok(Listed::Tools(tools)),
        Err(error) => error,
    };
    if matches!(
        error,
        ConnectionToolError::Authorization(ConnectionAuthError::Required(_))
    ) {
        let interactive = registry
            .can_start_authorization(name)
            .await
            .map_err(ToolError::Authorization)?;
        if interactive && completed {
            return Ok(Listed::Unavailable(Unavailable {
                connection: name.clone(),
                error: format!(
                    "Authorization failed for \"{name}\": the service rejected the token immediately after authorization."
                ),
                terminal: true,
                requires_sign_in: false,
            }));
        }
        if !interactive {
            let error =
                format!("\"{name}\" requires authorization and cannot start interactive sign-in.");
            if sign_in {
                return Err(ToolError::message(error));
            }
            return Ok(Listed::Unavailable(Unavailable {
                connection: name.clone(),
                error,
                terminal: false,
                requires_sign_in: false,
            }));
        }
        if sign_in {
            return match registry.start_authorization(name).await {
                Some(Ok(started)) => {
                    Ok(Listed::SignIn(AuthorizationSignal::new(started.challenges)))
                }
                Some(Err(error)) => Err(ToolError::Authorization(error)),
                None => Err(ToolError::message(format!(
                    "\"{name}\" cannot start interactive sign-in."
                ))),
            };
        }
        return Ok(Listed::Unavailable(Unavailable {
            connection: name.clone(),
            error: format!(
                "Sign-in required: the user has not signed in to \"{name}\", so its tools cannot be listed. If the request needs \"{name}\", call connection_search with connection \"{name}\" and signIn: true to ask the user to sign in."
            ),
            terminal: false,
            requires_sign_in: true,
        }));
    }
    Ok(Listed::Unavailable(Unavailable {
        connection: name.clone(),
        error: format!("Failed to load tools for \"{name}\": {error}"),
        terminal: true,
        requires_sign_in: false,
    }))
}

pub async fn search_connection_tools(raw: JsonValue) -> Result<ToolOutcome, ToolError> {
    let input: SearchInput = serde_json::from_value(if raw.is_object() { raw } else { json!({}) })
        .map_err(|e| ToolError::InvalidInput(e.to_string()))?;
    let registry = registry()?;
    let name = input.connection.as_deref().filter(|n| !n.is_empty());
    if input.sign_in && name.is_none() {
        return Err(ToolError::InvalidInput("connection_search with signIn: true requires `connection`. Ask the user to sign in to one connection at a time.".into()));
    }
    let targets = match name {
        Some(name) => vec![require_connection(registry.as_ref(), name)?],
        None => registry.connections(),
    };
    let mut candidates = Vec::new();
    let mut unavailable = Vec::new();
    for connection in &targets {
        let completed = registry
            .complete_pending_authorization(&connection.connection_name)
            .await
            .map_err(ToolError::Authorization)?;
        match list(registry.as_ref(), connection, input.sign_in, completed).await? {
            Listed::Tools(tools) => candidates.push((connection, tools)),
            Listed::SignIn(signal) => return Ok(ToolOutcome::Authorization(signal)),
            Listed::Unavailable(failure) => unavailable.push(failure),
        }
    }
    if !targets.is_empty() && unavailable.iter().filter(|u| u.terminal).count() == targets.len() {
        return Err(ToolError::message(
            unavailable
                .iter()
                .map(|u| u.error.as_str())
                .collect::<Vec<_>>()
                .join("\n"),
        ));
    }
    let ranked = rank_connection_tools(
        input.query.as_deref().unwrap_or(""),
        candidates
            .iter()
            .flat_map(|(connection, tools)| {
                tools.iter().map(|tool| RankCandidate { connection, tool })
            })
            .collect(),
    );
    let total = ranked.len();
    let offset = clamp(input.offset, 0, usize::MAX, 0);
    let limit = clamp(input.limit, 1, 50, 10);
    let tools:Vec<_>=ranked.into_iter().skip(offset).take(limit).map(|r|json!({"connection":r.connection.connection_name,"tool":r.tool.name,"description":r.tool.description,"signature":render_tool_signature(r.tool)})).collect();
    let mut output = json!({"tools":tools,"total":total});
    if !unavailable.is_empty() {
        output["unavailable"] = JsonValue::Array(
            unavailable
                .into_iter()
                .map(|u| {
                    let mut value = json!({"connection":u.connection,"error":u.error});
                    if u.requires_sign_in {
                        value["requiresSignIn"] = json!(true);
                    }
                    value
                })
                .collect(),
        );
    }
    Ok(ToolOutcome::Value(output))
}

pub async fn resolve_connection_tools() -> Result<DynamicToolResult, BoxError> {
    if get_context(&CONNECTION_REGISTRY_KEY)?.is_none() {
        return Ok(DynamicToolResult::None);
    }
    let search = definitions::search_definition();
    let mut execute = definitions::execute_definition();
    approval::configure(&mut execute, registry()?.as_ref());
    Ok(DynamicToolResult::Map(BTreeMap::from([
        ("connection_search".into(), Arc::new(search)),
        ("connection_execute".into(), Arc::new(execute)),
    ])))
}
// Private marker for this stateless native factory, preserved through legitimate scope wrapping.
struct NativeConnectionTools;

pub fn connection_tools() -> DynamicDefinition<DynamicToolResult> {
    let resolver: DynamicResolver<DynamicToolResult> =
        Arc::new(|_| Box::pin(resolve_connection_tools()));
    DynamicDefinition::new(resolver).with_native_code_identity::<NativeConnectionTools>()
}

/// Reconstructs the exact native factory's descriptor shape without evaluating a live registry.
/// The runtime must validate the retained evaluation's source and owner before calling this.
/// Other authored definitions return `None` and must use isolated dynamic restoration.
#[doc(hidden)]
pub fn restore_connection_tools_definition(
    definition: &DynamicDefinition<DynamicToolResult>,
    context: &adam_context::ContextContainer,
    response_required: bool,
) -> Result<Option<DynamicToolResult>, BoxError> {
    if !definition.has_native_code_identity::<NativeConnectionTools>() {
        return Ok(None);
    }
    let search = definitions::search_definition();
    let mut execute = definitions::execute_definition();
    approval::restore_callbacks(&mut execute, context, response_required)?;
    Ok(Some(definition.wrap_native_result(DynamicToolResult::Map(
        BTreeMap::from([
            ("connection_search".into(), Arc::new(search)),
            ("connection_execute".into(), Arc::new(execute)),
        ]),
    ))))
}
#[cfg(test)]
#[path = "connection_tools_tests.rs"]
mod tests;
