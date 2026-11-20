//! Opening-bound dynamic remote reconstruction. No per-callsite credential authority is retained.

use crate::BoxError;
use crate::compiled_agent_cache::CompiledRuntimeAgentBundle;
use crate::lifecycles::resolve_context::{
    DynamicEvaluationCapture, capture_dynamic_evaluation, restore_dynamic,
};
use crate::runtime_context_keys::BUNDLE_KEY;
use crate::subagent_registry::ResolvedDynamicSubagentResolver;
use crate::types::ResolvedRuntimeRemoteAgentNode;
use adam_context::keys::DynamicRemoteAgentConfig;
use adam_context::{ContextContainer, ContextReaderExt, SharedContext};
use adam_definitions::source_ref::ModuleSourceRef;
use adam_definitions::subagent::{
    DynamicSubagentResult, RemoteAgentDefinition, RemoteAgentProtocol,
};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

/// Serialized only in the private parent-run child binding log, never public facts or input.
#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DynamicRemoteOpeningBinding {
    version: u8,
    node_id: String,
    name: String,
    url: String,
    #[serde(
        default,
        rename = "remoteProtocol",
        skip_serializing_if = "RemoteAgentProtocol::is_native_unversioned"
    )]
    remote_protocol: RemoteAgentProtocol,
    capture: DynamicEvaluationCapture,
}
impl DynamicRemoteOpeningBinding {
    pub fn owner_node_id(&self) -> &str {
        self.capture.owner_node_id()
    }
    pub fn node_id(&self) -> &str {
        &self.node_id
    }
    pub fn source(&self) -> &ModuleSourceRef {
        self.capture.source()
    }
    pub fn destination_name(&self) -> &str {
        &self.name
    }
    pub fn destination_url(&self) -> &str {
        &self.url
    }
    pub fn remote_protocol(&self) -> RemoteAgentProtocol {
        self.remote_protocol
    }
    pub fn parent_session_id(&self) -> &str {
        &self.capture.frame().session.id
    }
}
impl std::fmt::Debug for DynamicRemoteOpeningBinding {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DynamicRemoteOpeningBinding")
            .field("node_id", &self.node_id)
            .finish_non_exhaustive()
    }
}
fn remote(
    resolver: &ResolvedDynamicSubagentResolver,
    raw: &RemoteAgentDefinition,
    config: &DynamicRemoteAgentConfig,
) -> ResolvedRuntimeRemoteAgentNode {
    ResolvedRuntimeRemoteAgentNode {
        name: resolver.name.clone(),
        node_id: resolver.node_id.clone(),
        description: config.description.clone(),
        auth: raw.auth.clone(),
        forward_principal: config.forward_principal.unwrap_or(false),
        headers: raw.headers.clone(),
        output_schema: config.output_schema.clone(),
        remote_protocol: config.remote_protocol,
        path: config.path.clone(),
        tool: config.tool,
        url: config.url.clone(),
        source: resolver.dynamic.source.clone(),
    }
}
/// Reads only the retained normalized destination and successful evaluator memento.
/// The caller must durably prepare this binding before reconstructing any credential callbacks.
pub fn capture_dynamic_remote_opening(
    ctx: &ContextContainer,
    node_id: &str,
) -> Result<DynamicRemoteOpeningBinding, BoxError> {
    let bundle = ctx.require(&BUNDLE_KEY)?;
    let selection =
        crate::lifecycles::dynamic_subagent_lifecycle::get_dynamic_subagent_selection(ctx, node_id);
    let Some(adam_context::keys::DurableDynamicSubagentSelectionValue::Remote {
        remote_agent: config,
        ..
    }) = selection
    else {
        return Err("No retained dynamic remote selection exists for this opening.".into());
    };
    let resolver = bundle
        .subagent_registry()
        .dynamic_resolvers
        .iter()
        .find(|resolver| resolver.node_id == node_id)
        .ok_or("Dynamic remote opening resolver is absent from its retained owner.")?;
    let capture = capture_dynamic_evaluation(
        ctx,
        &resolver.dynamic.source,
        &format!("subagent:{node_id}"),
    )?;
    if capture.definition_key() != &resolver.dynamic.definition.definition_key
        || capture.frame().session.id.is_empty()
        || ctx
            .get(&adam_context::keys::SESSION_ID_KEY)
            .is_none_or(|id| id != &capture.frame().session.id)
    {
        return Err("Dynamic remote opening memento does not match its retained parent.".into());
    }
    Ok(DynamicRemoteOpeningBinding {
        version: 1,
        node_id: node_id.into(),
        name: resolver.name.clone(),
        url: config.url,
        remote_protocol: config.remote_protocol,
        capture,
    })
}

/// Rebuilds only the opening observations. Auth/header callbacks are returned after validation.
pub async fn restore_dynamic_remote_opening(
    bundle: &CompiledRuntimeAgentBundle,
    binding: &DynamicRemoteOpeningBinding,
) -> Result<ResolvedRuntimeRemoteAgentNode, BoxError> {
    if binding.version != 1 || binding.parent_session_id().is_empty() {
        return Err("Remote child opening binding is unrecognized.".into());
    }
    let node = crate::graph::get_resolved_runtime_agent_node(
        &bundle.graph,
        Some(binding.owner_node_id()),
    )?;
    let resolver = node
        .subagent_registry
        .dynamic_resolvers
        .iter()
        .find(|r| r.node_id == binding.node_id)
        .cloned()
        .ok_or("Remote child opening resolver no longer exists.")?;
    if resolver.name != binding.name || resolver.dynamic.source != *binding.source() {
        return Err("Remote child opening source or destination changed.".into());
    }
    let owned_bundle = Arc::new(CompiledRuntimeAgentBundle {
        adapter_registry: bundle.adapter_registry.clone(),
        compiled_artifacts_source: bundle.compiled_artifacts_source.clone(),
        graph: bundle.graph.clone(),
        module_map: bundle.module_map.clone(),
        node_id: Some(binding.owner_node_id().to_string()),
        node,
    });
    let mut context = ContextContainer::new();
    context.set(&BUNDLE_KEY, owned_bundle);
    context.set(
        &adam_context::keys::SESSION_ID_KEY,
        binding.parent_session_id().to_string(),
    );
    let context = adam_context::share(context);
    let result = restore_dynamic(
        &context,
        &resolver.dynamic.source,
        &format!("subagent:{}", resolver.node_id),
        &resolver.dynamic.definition,
        &binding.capture,
    )
    .await?;
    let DynamicSubagentResult::Remote(raw) = result else {
        return Err(
            "Remote child now resolves to another destination or protocol. Open a new child."
                .into(),
        );
    };
    if raw.remote_protocol != binding.remote_protocol {
        return Err("Remote child now resolves to another protocol. Open a new child.".into());
    }
    let scope =
        crate::lifecycles::resolve_context::restoration_scope(&context, binding.capture.frame());
    let config = adam_context::scoped(
        scope.clone(),
        crate::lifecycles::dynamic_subagent_config::normalize_dynamic_remote_agent_config(
            &binding.name,
            &raw,
        ),
    )
    .await?;
    if config.url != binding.url || config.remote_protocol != binding.remote_protocol {
        return Err(
            "Remote child now resolves to another destination or protocol. Open a new child."
                .into(),
        );
    }
    Ok(scoped_callbacks(remote(&resolver, &raw, &config), scope))
}

fn scoped_callbacks(
    mut remote: ResolvedRuntimeRemoteAgentNode,
    scope: SharedContext,
) -> ResolvedRuntimeRemoteAgentNode {
    if let Some(auth) = remote.auth.take() {
        let scope = scope.clone();
        remote.auth = Some(Arc::new(move || {
            let scope = adam_context::share(scope.lock().fork());
            let future = adam_context::with_context(&scope, || auth());
            Box::pin(adam_context::scoped(scope, future))
        }));
    }
    let saved_headers = remote.headers.take();
    if let Some(adam_definitions::subagent::HeadersValue::Resolver(headers)) = saved_headers.clone()
    {
        let scope = scope.clone();
        remote.headers = Some(adam_definitions::subagent::HeadersValue::Resolver(
            Arc::new(move || {
                let scope = adam_context::share(scope.lock().fork());
                let future = adam_context::with_context(&scope, || headers());
                Box::pin(adam_context::scoped(scope, future))
            }),
        ));
    } else {
        remote.headers = saved_headers;
    }
    remote
}

#[cfg(test)]
mod tests {
    use super::*;
    use adam_definitions::dynamic::DynamicDefinition;
    use adam_definitions::subagent::{OutboundAuth, RemoteAgentInput, RemoteAgentUrl};
    use adam_protocol::{SessionAuthContext, StreamEventBody, TurnStartedData};
    use std::collections::BTreeMap;
    use std::sync::atomic::{AtomicUsize, Ordering};
    fn principal() -> String {
        let context = adam_context::load_context().unwrap();
        context
            .lock()
            .get(&adam_context::keys::AUTH_KEY)
            .cloned()
            .flatten()
            .unwrap()
            .principal_id
    }
    fn auth(id: &str) -> SessionAuthContext {
        SessionAuthContext {
            principal_id: id.into(),
            principal_type: "user".into(),
            authenticator: "fixture".into(),
            issuer: None,
            subject: None,
            attributes: Default::default(),
        }
    }
    #[tokio::test]
    async fn url_and_credential_resolvers_use_the_opening_ambient_scope() {
        for protocol in [
            RemoteAgentProtocol::NativeUnversioned,
            RemoteAgentProtocol::Current,
        ] {
            opening_scope_case(protocol).await;
        }
    }

    async fn opening_scope_case(protocol: RemoteAgentProtocol) {
        let auth_calls = Arc::new(AtomicUsize::new(0));
        let seen = auth_calls.clone();
        let definition = Arc::new(DynamicDefinition::new(Arc::new(move |_ctx| {
            let seen = seen.clone();
            Box::pin(async move {
                Ok(DynamicSubagentResult::Remote(
                    adam_definitions::subagent::define_remote_agent(RemoteAgentInput {
                        description: "Opening-bound remote".into(),
                        remote_protocol: protocol,
                        url: Some(RemoteAgentUrl::Resolver(Arc::new(|| {
                            Box::pin(async { Ok(format!("https://{}.example", principal())) })
                        }))),
                        auth: Some(Arc::new(move || {
                            let seen = seen.clone();
                            Box::pin(async move {
                                seen.fetch_add(1, Ordering::SeqCst);
                                Ok(OutboundAuth {
                                    headers: BTreeMap::from([("x-owner".into(), principal())]),
                                })
                            })
                        })),
                        ..Default::default()
                    }),
                ))
            })
        })));
        let resolver = ResolvedDynamicSubagentResolver {
            dynamic: crate::types::ResolvedDynamicSubagentDefinition {
                definition,
                source: ModuleSourceRef::new("fixture:remote", "subagents/remote.rs"),
            },
            name: "remote".into(),
            node_id: "remote-node".into(),
            tool: None,
            logical_path: "subagents/remote.rs".into(),
            source_id: "fixture:remote".into(),
        };
        let mut bundle = crate::lifecycles::test_support::minimal_compiled_bundle();
        let old = &bundle.node;
        let node = Arc::new(crate::graph::ResolvedRuntimeAgentNode {
            approval: old.approval.clone(),
            session_usage_limit: old.session_usage_limit.clone(),
            agent: old.agent.clone(),
            channels: old.channels.clone(),
            hook_registry: old.hook_registry.clone(),
            node_id: old.node_id.clone(),
            sandbox_registry: parking_lot::RwLock::new(old.sandbox_registry()),
            source_id: old.source_id.clone(),
            subagent_registry: crate::subagent_registry::RuntimeSubagentRegistry {
                dynamic_resolvers: vec![resolver.clone()],
                ..Default::default()
            },
            tool_registry: old.tool_registry.clone(),
            turn_agent: parking_lot::RwLock::new(old.turn_agent()),
        });
        bundle.node = node.clone();
        bundle.graph.root = node.clone();
        bundle
            .graph
            .nodes_by_node_id
            .insert(node.node_id.clone(), node);
        let bundle = Arc::new(bundle);
        let mut context = ContextContainer::new();
        context.set(&adam_context::keys::STATIC_MODEL_REFERENCE_KEY, None);
        context.set(&BUNDLE_KEY, bundle.clone());
        context.set(&adam_context::keys::SESSION_ID_KEY, "parent".into());
        context.set(&adam_context::keys::AUTH_KEY, Some(auth("opening")));
        adam_context::record_dynamic_commit(
            &mut context,
            &StreamEventBody::TurnStarted(TurnStartedData {
                sequence: 0,
                turn_id: "turn".into(),
                trace: None,
            })
            .stamp(None),
            0,
        );
        let context = adam_context::share(context);
        adam_context::scoped(
            context.clone(),
            crate::lifecycles::dynamic_subagent_lifecycle::evaluate_dynamic_subagents(
                crate::lifecycles::dynamic_subagent_lifecycle::EvaluateDynamicSubagentsInput {
                    ctx: &context,
                    catalog: &adam_model::catalog::GatewayModelCatalog::new(None),
                    messages: &[],
                    resolvers: &[resolver],
                    channel_kind: None,
                },
            ),
        )
        .await
        .unwrap();
        let binding = capture_dynamic_remote_opening(&context.lock(), "remote-node").unwrap();
        assert_eq!(binding.destination_url(), "https://opening.example");
        assert_eq!(auth_calls.load(Ordering::SeqCst), 0);
        assert_eq!(binding.remote_protocol(), protocol);
        let mut legacy_wire = serde_json::to_value(&binding).unwrap();
        if protocol == RemoteAgentProtocol::Current {
            assert_eq!(legacy_wire["remoteProtocol"], "current");
        } else {
            assert!(legacy_wire.get("remoteProtocol").is_none());
        }
        legacy_wire
            .as_object_mut()
            .unwrap()
            .remove("remoteProtocol");
        let legacy: DynamicRemoteOpeningBinding = serde_json::from_value(legacy_wire).unwrap();
        assert_eq!(
            legacy.remote_protocol(),
            RemoteAgentProtocol::NativeUnversioned
        );
        let legacy_restore = adam_context::scoped(
            context.clone(),
            restore_dynamic_remote_opening(&bundle, &legacy),
        )
        .await;
        if protocol == RemoteAgentProtocol::NativeUnversioned {
            assert_eq!(
                legacy_restore.unwrap().remote_protocol,
                RemoteAgentProtocol::NativeUnversioned
            );
        } else {
            assert!(
                legacy_restore.is_err(),
                "an unchanged URL cannot upgrade an old native opening to current"
            );
        }
        assert_eq!(auth_calls.load(Ordering::SeqCst), 0);

        context
            .lock()
            .set(&adam_context::keys::AUTH_KEY, Some(auth("receiving")));
        let restored = adam_context::scoped(
            context.clone(),
            restore_dynamic_remote_opening(&bundle, &binding),
        )
        .await
        .unwrap();
        assert_eq!(restored.url, "https://opening.example");
        assert_eq!(restored.remote_protocol, protocol);
        assert_eq!(auth_calls.load(Ordering::SeqCst), 0);
        let headers = adam_context::scoped(context, restored.auth.unwrap()())
            .await
            .unwrap()
            .headers;
        assert_eq!(headers.get("x-owner").map(String::as_str), Some("opening"));
        assert_eq!(auth_calls.load(Ordering::SeqCst), 1);
    }
}
