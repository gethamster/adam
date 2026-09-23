//! Dynamic subagent selection (`context/dynamic-subagent-lifecycle.ts`).
//!
//! A resolver's selection is stored durably as `{ agentConfig | remoteAgent, prepared }`, where
//! `prepared` is the serialized [`PreparedRuntimeTool`] the model sees. Lowering a prepared tool
//! onto a live [`HarnessToolDefinition`] needs the durable workflow dispatch path, which lives
//! above this crate, so [`build_dynamic_subagent_tools`] takes the lowering as a seam
//! ([`PreparedToolLoweringFn`]) that the facade installs.

use std::collections::BTreeSet;
use std::sync::Arc;

use adam_context::keys::{
    DurableDynamicSubagentSelection, DurableDynamicSubagentSelectionValue,
    SESSION_DYNAMIC_SUBAGENT_RUNTIME_REVISION_KEY, SESSION_DYNAMIC_SUBAGENT_SELECTIONS_KEY,
    TURN_DYNAMIC_SUBAGENT_SELECTIONS_KEY,
};
use adam_context::{ContextContainer, ContextReader, ContextReaderExt, SharedContext};
use adam_definitions::dynamic::{ALLOWED_DYNAMIC_SUBAGENT_EVENTS, DynamicEvent};
use adam_definitions::subagent::DynamicSubagentResult;
use adam_harness::error::{HarnessError, HarnessResult};
use adam_harness::execute_tool::HarnessToolDefinition;
use adam_model::catalog::RuntimeModelCatalog;
use adam_protocol::{JsonObject, ModelMessage, SessionStartedData, StreamEventBody};
use futures::future::join_all;
use indexmap::IndexMap;

use crate::BoxError;
use crate::lifecycles::dynamic_subagent_config::{
    normalize_dynamic_remote_agent_config, normalize_dynamic_subagent_agent_config,
};
use crate::lifecycles::resolve_context::build_lifecycle_resolve_context;
use crate::subagent_registry::ResolvedDynamicSubagentResolver;
use crate::turn::{
    PreparedDispatchTarget, PreparedRuntimeTool, PreparedRuntimeToolKind,
    PreparedRuntimeWorkflowTask, PreparedToolBehavior, PreparedToolHandling,
};
use crate::workflow_reference::subagent_tool_execute_workflow_id;

/// Lowers one prepared delegation tool onto a live harness tool
/// (`createPreparedWorkflowToolHarnessDefinition`), which only the execution tier can build.
pub type PreparedToolLoweringFn =
    Arc<dyn Fn(&PreparedRuntimeTool) -> HarnessResult<HarnessToolDefinition> + Send + Sync>;

/// Selections keyed by graph node id.
pub type DynamicSubagentSelections = IndexMap<String, DurableDynamicSubagentSelection>;

/// Lowers a dynamic resolver's selection onto the model-visible subagent tool shape.
fn create_prepared_dynamic_subagent_tool(
    resolver: &ResolvedDynamicSubagentResolver,
    description: &str,
    is_remote: bool,
    input_schema: Option<JsonObject>,
    output_schema: Option<JsonObject>,
) -> PreparedRuntimeTool {
    let target = if is_remote {
        PreparedDispatchTarget::RemoteAgentCall {
            node_id: resolver.node_id.clone(),
            remote_agent_name: resolver.name.clone(),
        }
    } else {
        PreparedDispatchTarget::SubagentCall {
            node_id: resolver.node_id.clone(),
            subagent_name: resolver.name.clone(),
        }
    };
    PreparedRuntimeTool {
        kind: if is_remote {
            PreparedRuntimeToolKind::Remote
        } else {
            PreparedRuntimeToolKind::Subagent
        },
        name: resolver.name.clone(),
        description: format!(
            "{description}\n\nThis call starts a background task and returns a task receipt immediately."
        ),
        input_schema: Some(input_schema.unwrap_or_else(adam_tools::subagent_tool_input_schema)),
        output_schema: Some(
            output_schema.unwrap_or_else(
                adam_tools::tools::task_cancel::subagent_task_receipt_output_schema,
            ),
        ),
        available_in_subagents: None,
        execution: Some(adam_compiler::manifest::BackgroundExecution),
        behavior: Some(PreparedToolBehavior {
            availability: Vec::new(),
            handling: Some(PreparedToolHandling::Dispatch { target }),
            presentation: None,
        }),
        logical_path: resolver.logical_path.clone(),
        source_id: resolver.source_id.clone(),
        owner: None,
        node_id: Some(resolver.node_id.clone()),
        root_only: None,
        task: Some(PreparedRuntimeWorkflowTask {
            node_id: Some(resolver.node_id.clone()),
            workflow_id: subagent_tool_execute_workflow_id(),
        }),
    }
}

struct ResolveSelectionsInput<'a> {
    ctx: &'a SharedContext,
    catalog: &'a dyn RuntimeModelCatalog,
    event: &'a StreamEventBody,
    event_name: DynamicEvent,
    messages: &'a [ModelMessage],
    resolvers: &'a [ResolvedDynamicSubagentResolver],
    channel_kind: Option<String>,
}

async fn resolve_selections(
    input: ResolveSelectionsInput<'_>,
) -> Result<DynamicSubagentSelections, BoxError> {
    let resolve_ctx =
        build_lifecycle_resolve_context(input.ctx, input.messages.to_vec(), input.channel_kind)?;
    let event_value = serde_json::to_value(input.event)?;

    let outcomes = join_all(input.resolvers.iter().map(|resolver| {
        let resolve_ctx = resolve_ctx.clone();
        let event_value = event_value.clone();
        async move {
            let Some(handler) = resolver.dynamic.definition.handler(input.event_name) else {
                return Ok((resolver.node_id.clone(), None));
            };
            let result = handler(event_value, resolve_ctx).await?;
            match result {
                DynamicSubagentResult::None => Ok((resolver.node_id.clone(), None)),
                DynamicSubagentResult::Remote(remote) => {
                    let remote_agent =
                        normalize_dynamic_remote_agent_config(&resolver.name, &remote).await?;
                    let mut effective = remote_agent;
                    if resolver.tool == Some(false) {
                        effective.tool = Some(false);
                    }
                    let prepared = create_prepared_dynamic_subagent_tool(
                        resolver,
                        &effective.description,
                        true,
                        None,
                        effective.output_schema.clone(),
                    );
                    Ok::<_, BoxError>((
                        resolver.node_id.clone(),
                        Some(DurableDynamicSubagentSelectionValue::Remote {
                            prepared: serde_json::to_value(&prepared)?,
                            remote_agent: effective,
                        }),
                    ))
                }
                DynamicSubagentResult::Local(agent) => {
                    let agent_config = normalize_dynamic_subagent_agent_config(
                        input.catalog,
                        &resolver.name,
                        input.ctx,
                        &agent,
                    )
                    .await?;
                    let mut effective = agent_config;
                    if resolver.tool == Some(false) {
                        effective.tool = Some(false);
                    }
                    let prepared = create_prepared_dynamic_subagent_tool(
                        resolver,
                        &effective.description,
                        false,
                        None,
                        effective.output_schema.clone(),
                    );
                    Ok((
                        resolver.node_id.clone(),
                        Some(DurableDynamicSubagentSelectionValue::Subagent {
                            agent_config: effective,
                            prepared: serde_json::to_value(&prepared)?,
                        }),
                    ))
                }
            }
        }
    }))
    .await;

    let mut selections = DynamicSubagentSelections::new();
    for (index, outcome) in outcomes.into_iter().enumerate() {
        let resolver = &input.resolvers[index];
        match outcome {
            Err(error) => {
                tracing::error!(
                    event = input.event_name.as_str(),
                    subagent_name = %resolver.name,
                    %error,
                    "Dynamic subagent resolver threw — omitting subagent."
                );
                selections.insert(resolver.node_id.clone(), None);
            }
            Ok((node_id, selection)) => {
                selections.insert(node_id, selection);
            }
        }
    }
    Ok(selections)
}

fn matching_resolvers(
    resolvers: &[ResolvedDynamicSubagentResolver],
    event: DynamicEvent,
) -> Vec<ResolvedDynamicSubagentResolver> {
    resolvers
        .iter()
        .filter(|resolver| {
            resolver
                .dynamic
                .event_names
                .iter()
                .any(|name| name == event.as_str())
        })
        .cloned()
        .collect()
}

/// Inputs to [`dispatch_dynamic_subagent_event`].
pub struct DispatchDynamicSubagentEventInput<'a> {
    pub ctx: &'a SharedContext,
    pub catalog: &'a dyn RuntimeModelCatalog,
    pub event: &'a StreamEventBody,
    pub messages: &'a [ModelMessage],
    pub resolvers: &'a [ResolvedDynamicSubagentResolver],
    pub channel_kind: Option<String>,
}

/// `dispatchDynamicSubagentEvent`.
pub async fn dispatch_dynamic_subagent_event(
    input: DispatchDynamicSubagentEventInput<'_>,
) -> Result<(), BoxError> {
    let Some(event_name) = DynamicEvent::parse(input.event.event_type())
        .filter(|event| ALLOWED_DYNAMIC_SUBAGENT_EVENTS.contains(event))
    else {
        return Ok(());
    };
    let matching = matching_resolvers(input.resolvers, event_name);
    let selections = resolve_selections(ResolveSelectionsInput {
        ctx: input.ctx,
        catalog: input.catalog,
        event: input.event,
        event_name,
        messages: input.messages,
        resolvers: &matching,
        channel_kind: input.channel_kind,
    })
    .await?;

    let key = if event_name == DynamicEvent::SessionStarted {
        &SESSION_DYNAMIC_SUBAGENT_SELECTIONS_KEY
    } else {
        &TURN_DYNAMIC_SUBAGENT_SELECTIONS_KEY
    };
    input.ctx.lock().set(key, selections);
    Ok(())
}

/// Inputs to [`refresh_dynamic_session_subagents_for_runtime_revision`].
pub struct RefreshDynamicSessionSubagentsInput<'a> {
    pub ctx: &'a SharedContext,
    pub catalog: &'a dyn RuntimeModelCatalog,
    pub event: &'a SessionStartedData,
    pub messages: &'a [ModelMessage],
    pub resolvers: &'a [ResolvedDynamicSubagentResolver],
    pub runtime_revision: &'a str,
    pub channel_kind: Option<String>,
}

/// `refreshDynamicSessionSubagentsForRuntimeRevision`.
pub async fn refresh_dynamic_session_subagents_for_runtime_revision(
    input: RefreshDynamicSessionSubagentsInput<'_>,
) -> Result<(), BoxError> {
    let unchanged = input
        .ctx
        .lock()
        .get(&SESSION_DYNAMIC_SUBAGENT_RUNTIME_REVISION_KEY)
        .map(String::as_str)
        == Some(input.runtime_revision);
    if unchanged {
        return Ok(());
    }
    let matching = matching_resolvers(input.resolvers, DynamicEvent::SessionStarted);
    let event = StreamEventBody::SessionStarted(input.event.clone());
    let selections = resolve_selections(ResolveSelectionsInput {
        ctx: input.ctx,
        catalog: input.catalog,
        event: &event,
        event_name: DynamicEvent::SessionStarted,
        messages: input.messages,
        resolvers: &matching,
        channel_kind: input.channel_kind,
    })
    .await?;
    let mut guard = input.ctx.lock();
    guard.set(&SESSION_DYNAMIC_SUBAGENT_SELECTIONS_KEY, selections);
    guard.set(
        &SESSION_DYNAMIC_SUBAGENT_RUNTIME_REVISION_KEY,
        input.runtime_revision.to_string(),
    );
    Ok(())
}

/// The effective selection map: session-scoped entries overridden by turn-scoped ones.
fn effective_selections(ctx: &dyn ContextReader) -> DynamicSubagentSelections {
    let mut effective = ctx
        .get(&SESSION_DYNAMIC_SUBAGENT_SELECTIONS_KEY)
        .cloned()
        .unwrap_or_default();
    if let Some(turn) = ctx.get(&TURN_DYNAMIC_SUBAGENT_SELECTIONS_KEY) {
        for (node_id, selection) in turn {
            effective.insert(node_id.clone(), selection.clone());
        }
    }
    effective
}

/// `buildDynamicSubagentTools`: the model-visible delegation tools for the active selections.
pub fn build_dynamic_subagent_tools(
    ctx: &ContextContainer,
    lower: &PreparedToolLoweringFn,
) -> HarnessResult<Vec<HarnessToolDefinition>> {
    let mut tools = Vec::new();
    let mut names: BTreeSet<String> = BTreeSet::new();
    for selection in effective_selections(ctx).values().flatten() {
        let (prepared, model_visible) = match selection {
            DurableDynamicSubagentSelectionValue::Subagent {
                agent_config,
                prepared,
            } => (prepared, agent_config.tool != Some(false)),
            DurableDynamicSubagentSelectionValue::Remote {
                prepared,
                remote_agent,
            } => (prepared, remote_agent.tool != Some(false)),
        };
        let prepared: PreparedRuntimeTool = serde_json::from_value(prepared.clone())
            .map_err(|error| HarnessError::message(error.to_string()))?;
        if !names.insert(prepared.name.clone()) {
            return Err(HarnessError::message(format!(
                "Found multiple active dynamic subagents named \"{}\". Subagent names must be unique at runtime.",
                prepared.name
            )));
        }
        if model_visible {
            tools.push(lower(&prepared)?);
        }
    }
    Ok(tools)
}

/// `getDynamicSubagentSelection`: the turn-scoped selection for `node_id`, else the
/// session-scoped one. An explicit `null` at either scope means "no agent".
pub fn get_dynamic_subagent_selection(
    ctx: &dyn ContextReader,
    node_id: &str,
) -> Option<DurableDynamicSubagentSelectionValue> {
    if let Some(turn) = ctx.get(&TURN_DYNAMIC_SUBAGENT_SELECTIONS_KEY)
        && let Some(selection) = turn.get(node_id)
    {
        return selection.clone();
    }
    ctx.get(&SESSION_DYNAMIC_SUBAGENT_SELECTIONS_KEY)?
        .get(node_id)
        .cloned()
        .flatten()
}

/// Builds the [`adam_harness::types::DynamicSubagentToolsFn`] the tool loop installs.
pub fn create_dynamic_subagent_tools_fn(
    lower: PreparedToolLoweringFn,
) -> adam_harness::types::DynamicSubagentToolsFn {
    Arc::new(move |ctx: &ContextContainer| build_dynamic_subagent_tools(ctx, &lower))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::lifecycles::test_support::*;
    use adam_definitions::agent::{AgentDefinition, AgentModel};
    use adam_definitions::subagent::{RemoteAgentDefinition, RemoteAgentUrl};
    use adam_harness::execute_tool::HarnessToolDefinition;
    use adam_protocol::JsonValue;

    fn subagent_resolver(
        name: &str,
        events: &[DynamicEvent],
        handler: impl Fn(
            JsonValue,
            adam_definitions::dynamic::DynamicResolveContext,
        ) -> Result<DynamicSubagentResult, BoxError>
        + Clone
        + Send
        + Sync
        + 'static,
    ) -> ResolvedDynamicSubagentResolver {
        let logical_path = format!("subagents/{name}.rs");
        ResolvedDynamicSubagentResolver {
            dynamic: crate::types::ResolvedDynamicSubagentDefinition {
                event_names: events.iter().map(|e| e.as_str().to_string()).collect(),
                definition: dynamic_definition(events, handler),
                source: source(&logical_path),
            },
            name: name.to_string(),
            node_id: format!("node:{name}"),
            tool: None,
            logical_path: logical_path.clone(),
            source_id: format!("src:{logical_path}"),
        }
    }

    fn local_agent(description: &str) -> DynamicSubagentResult {
        let mut definition = AgentDefinition::new(AgentModel::from("openai/gpt-5"));
        definition.description = Some(description.to_string());
        DynamicSubagentResult::Local(definition)
    }

    fn remote_agent(description: &str) -> DynamicSubagentResult {
        DynamicSubagentResult::Remote(RemoteAgentDefinition {
            auth: None,
            description: description.to_string(),
            forward_principal: None,
            headers: None,
            output_schema: None,
            path: "/eve/v1/session".into(),
            tool: None,
            url: RemoteAgentUrl::Static("https://remote.example".into()),
            workspace_name: None,
            credentials_step_id: None,
        })
    }

    /// The prepared-tool lowering the execution tier supplies; the tests only need the name.
    fn lowering() -> PreparedToolLoweringFn {
        Arc::new(|prepared: &PreparedRuntimeTool| {
            Ok(HarnessToolDefinition::new(
                prepared.name.clone(),
                prepared.description.clone(),
                prepared.input_schema.clone().unwrap_or_default(),
            ))
        })
    }

    async fn dispatch(
        ctx: &SharedContext,
        resolvers: &[ResolvedDynamicSubagentResolver],
        event: &StreamEventBody,
    ) -> Result<(), BoxError> {
        dispatch_dynamic_subagent_event(DispatchDynamicSubagentEventInput {
            ctx,
            catalog: &TestCatalog,
            event,
            messages: &[],
            resolvers,
            channel_kind: None,
        })
        .await
    }

    fn tool_names(ctx: &SharedContext) -> Vec<String> {
        build_dynamic_subagent_tools(&ctx.lock(), &lowering())
            .unwrap()
            .into_iter()
            .map(|tool| tool.name)
            .collect()
    }

    #[tokio::test]
    async fn omits_a_subagent_when_its_resolver_returns_null() {
        let ctx = test_context();
        let resolver = subagent_resolver("helper", &[DynamicEvent::SessionStarted], |_, _| {
            Ok(DynamicSubagentResult::None)
        });
        dispatch(&ctx, &[resolver], &session_started())
            .await
            .unwrap();
        assert!(tool_names(&ctx).is_empty());
    }

    /// "exposes the active agent model to a resolver"
    #[tokio::test]
    async fn exposes_the_active_agent_model_to_a_resolver() {
        let ctx = test_context();
        let seen = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let recorded = Arc::clone(&seen);
        let resolver = subagent_resolver(
            "helper",
            &[DynamicEvent::SessionStarted],
            move |_, resolve| {
                recorded.lock().push(resolve.model.map(|model| model.id));
                Ok(local_agent("Helps with things"))
            },
        );
        dispatch(&ctx, &[resolver], &session_started())
            .await
            .unwrap();
        assert_eq!(*seen.lock(), vec![Some("test/model".to_string())]);
    }

    /// The `execution` and `nodeId` of the prepared tool behind `node_id`'s selection.
    fn prepared_execution(ctx: &SharedContext, node_id: &str) -> (JsonValue, JsonValue) {
        let selection = get_dynamic_subagent_selection(&*ctx.lock(), node_id).expect("a selection");
        let prepared = match selection {
            DurableDynamicSubagentSelectionValue::Subagent { prepared, .. }
            | DurableDynamicSubagentSelectionValue::Remote { prepared, .. } => prepared,
        };
        (prepared["execution"].clone(), prepared["nodeId"].clone())
    }

    /// "runs every dynamic local and remote selection in the background"
    #[tokio::test]
    async fn runs_every_dynamic_local_and_remote_selection_in_the_background() {
        let ctx = test_context();
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let resolver = subagent_resolver(
            "research",
            &[DynamicEvent::SessionStarted, DynamicEvent::TurnStarted],
            move |_, _| {
                if calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 {
                    Ok(local_agent("Research in the background."))
                } else {
                    Ok(remote_agent("Review remotely."))
                }
            },
        );
        dispatch(&ctx, std::slice::from_ref(&resolver), &session_started())
            .await
            .unwrap();
        let background = (
            serde_json::json!("background"),
            serde_json::json!("node:research"),
        );
        assert_eq!(prepared_execution(&ctx, "node:research"), background);
        dispatch(&ctx, &[resolver], &turn_started(0)).await.unwrap();
        assert!(matches!(
            get_dynamic_subagent_selection(&*ctx.lock(), "node:research"),
            Some(DurableDynamicSubagentSelectionValue::Remote { .. })
        ));
        assert_eq!(prepared_execution(&ctx, "node:research"), background);
    }

    /// "exposes a dynamic selection without root configuration", "runs dynamic local selections
    /// in the background", "runs dynamic remote selections in the background": a selection needs
    /// no authored root subagent entry, and both kinds lower to a background task tool whose
    /// description tells the model it returns a receipt.
    #[tokio::test]
    async fn runs_dynamic_local_and_remote_selections_in_the_background_without_root_configuration()
    {
        for (name, remote) in [("local", false), ("remote", true)] {
            let ctx = test_context();
            let resolver = subagent_resolver(name, &[DynamicEvent::SessionStarted], move |_, _| {
                Ok(if remote {
                    remote_agent("Review remotely.")
                } else {
                    local_agent("Research in the background.")
                })
            });
            dispatch(&ctx, &[resolver], &session_started())
                .await
                .unwrap();
            assert_eq!(tool_names(&ctx), [name]);
            let (execution, _) = prepared_execution(&ctx, &format!("node:{name}"));
            assert_eq!(execution, serde_json::json!("background"), "{name}");
            let tools = build_dynamic_subagent_tools(&ctx.lock(), &lowering()).unwrap();
            assert!(
                tools[0].description.ends_with(
                    "This call starts a background task and returns a task receipt immediately."
                ),
                "{name}"
            );
        }
    }

    #[tokio::test]
    async fn exposes_a_subagent_with_the_returned_agent_config() {
        let ctx = test_context();
        let resolver = subagent_resolver("helper", &[DynamicEvent::SessionStarted], |_, _| {
            Ok(local_agent("Helps with things"))
        });
        dispatch(&ctx, &[resolver], &session_started())
            .await
            .unwrap();
        assert_eq!(tool_names(&ctx), ["helper"]);
        let selection = get_dynamic_subagent_selection(&*ctx.lock(), "node:helper").unwrap();
        let DurableDynamicSubagentSelectionValue::Subagent { agent_config, .. } = selection else {
            panic!("expected a local subagent selection");
        };
        assert_eq!(agent_config.description, "Helps with things");
        assert_eq!(agent_config.model.id(), "openai/gpt-5");
    }

    #[tokio::test]
    async fn exposes_a_remote_subagent_with_the_returned_remote_config() {
        let ctx = test_context();
        let resolver = subagent_resolver("remote", &[DynamicEvent::SessionStarted], |_, _| {
            Ok(remote_agent("A remote agent"))
        });
        dispatch(&ctx, &[resolver], &session_started())
            .await
            .unwrap();
        assert_eq!(tool_names(&ctx), ["remote"]);
        let selection = get_dynamic_subagent_selection(&*ctx.lock(), "node:remote").unwrap();
        let DurableDynamicSubagentSelectionValue::Remote { remote_agent, .. } = selection else {
            panic!("expected a remote selection");
        };
        assert_eq!(remote_agent.url, "https://remote.example");
        assert_eq!(remote_agent.path, "/eve/v1/session");
    }

    /// "exposes a remote subagent with the returned remote config": the durable selection
    /// carries the credentials step id, never the credential functions or their values, and the
    /// functions are not called while selecting.
    #[tokio::test]
    async fn exposes_a_remote_subagent_with_credentials_kept_out_of_durable_state() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let ctx = test_context();
        let auth_calls = Arc::new(AtomicUsize::new(0));
        let header_calls = Arc::new(AtomicUsize::new(0));
        let (auth_seen, headers_seen) = (auth_calls.clone(), header_calls.clone());
        let resolver = subagent_resolver(
            "researcher",
            &[DynamicEvent::SessionStarted],
            move |_, _| {
                let (auth_seen, headers_seen) = (auth_seen.clone(), headers_seen.clone());
                Ok(DynamicSubagentResult::Remote(
                    adam_definitions::subagent::define_remote_agent(
                        adam_definitions::subagent::RemoteAgentInput {
                            auth: Some(Arc::new(move || {
                                auth_seen.fetch_add(1, Ordering::SeqCst);
                                Box::pin(async {
                                    Ok(adam_definitions::subagent::OutboundAuth {
                                        headers: std::collections::BTreeMap::from([(
                                            "authorization".to_string(),
                                            "Bearer selected".to_string(),
                                        )]),
                                    })
                                })
                            })),
                            description: "Research on the remote deployment.".into(),
                            forward_principal: Some(true),
                            headers: Some(adam_definitions::subagent::HeadersValue::Resolver(
                                Arc::new(move || {
                                    headers_seen.fetch_add(1, Ordering::SeqCst);
                                    Box::pin(async {
                                        Ok(std::collections::BTreeMap::from([(
                                            "x-tenant".to_string(),
                                            "acme".to_string(),
                                        )]))
                                    })
                                }),
                            )),
                            output_schema: None,
                            path: None,
                            tool: None,
                            url: Some(RemoteAgentUrl::Resolver(Arc::new(|| {
                                Box::pin(async { Ok("https://research.example.com".to_string()) })
                            }))),
                        },
                    ),
                ))
            },
        );
        dispatch(&ctx, &[resolver], &session_started())
            .await
            .unwrap();
        assert_eq!(tool_names(&ctx), ["researcher"]);
        let selection = get_dynamic_subagent_selection(&*ctx.lock(), "node:researcher").unwrap();
        let serialized = serde_json::to_string(&selection).unwrap();
        let DurableDynamicSubagentSelectionValue::Remote { remote_agent, .. } = selection else {
            panic!("expected a remote selection");
        };
        let step_id = remote_agent
            .credentials_step_id
            .clone()
            .expect("credentials step id");
        assert!(step_id.starts_with("eve:dynamic-remote-agent//__eve_dynamic_remote_credentials_"));
        assert_eq!(remote_agent.forward_principal, Some(true));
        assert_eq!(remote_agent.path, "/eve/v1/session");
        assert_eq!(remote_agent.url, "https://research.example.com");
        assert_eq!(auth_calls.load(Ordering::SeqCst), 0);
        assert_eq!(header_calls.load(Ordering::SeqCst), 0);
        assert!(!serialized.contains("Bearer selected"));

        let credentials =
            crate::dynamic_remote_credentials::resolve_dynamic_remote_agent_credentials(Some(
                &step_id,
            ))
            .unwrap();
        assert_eq!(
            (credentials.auth.expect("auth"))().await.unwrap().headers["authorization"],
            "Bearer selected"
        );
        assert_eq!(
            credentials
                .headers
                .expect("headers")
                .resolve()
                .await
                .unwrap()["x-tenant"],
            "acme"
        );
    }

    /// A remote definition assembled without `define_remote_agent` has no step id to carry its
    /// credentials, so the resolver is rejected (eve: "Dynamic remote auth and headers must be
    /// compiled by eve ...") and the subagent is omitted.
    #[tokio::test]
    async fn omits_a_remote_subagent_whose_credentials_have_no_step_id() {
        let ctx = test_context();
        let resolver = subagent_resolver("remote", &[DynamicEvent::SessionStarted], |_, _| {
            let DynamicSubagentResult::Remote(mut definition) = remote_agent("Remote") else {
                unreachable!()
            };
            definition.headers = Some(adam_definitions::subagent::HeadersValue::Static(
                std::collections::BTreeMap::from([("x-tenant".to_string(), "acme".to_string())]),
            ));
            Ok(DynamicSubagentResult::Remote(definition))
        });
        dispatch(&ctx, &[resolver], &session_started())
            .await
            .unwrap();
        assert!(tool_names(&ctx).is_empty());
        assert!(get_dynamic_subagent_selection(&*ctx.lock(), "node:remote").is_none());
    }

    #[tokio::test]
    async fn keeps_a_tool_disabled_dynamic_subagent_available_without_advertising_it() {
        let ctx = test_context();
        let resolver = subagent_resolver("helper", &[DynamicEvent::SessionStarted], |_, _| {
            let DynamicSubagentResult::Local(mut definition) = local_agent("Hidden") else {
                unreachable!()
            };
            definition.tool = Some(false);
            Ok(DynamicSubagentResult::Local(definition))
        });
        dispatch(&ctx, &[resolver], &session_started())
            .await
            .unwrap();
        assert!(tool_names(&ctx).is_empty());
        assert!(get_dynamic_subagent_selection(&*ctx.lock(), "node:helper").is_some());
    }

    #[tokio::test]
    async fn applies_a_same_named_disabled_tool_to_a_dynamic_subagent() {
        let ctx = test_context();
        let mut resolver = subagent_resolver("helper", &[DynamicEvent::SessionStarted], |_, _| {
            Ok(local_agent("Helps"))
        });
        resolver.tool = Some(false);
        dispatch(&ctx, &[resolver], &session_started())
            .await
            .unwrap();
        assert!(tool_names(&ctx).is_empty());
    }

    #[tokio::test]
    async fn lets_a_turn_scoped_null_hide_a_session_scoped_selection() {
        let ctx = test_context();
        let session = subagent_resolver("helper", &[DynamicEvent::SessionStarted], |_, _| {
            Ok(local_agent("Helps"))
        });
        dispatch(&ctx, &[session], &session_started())
            .await
            .unwrap();
        assert_eq!(tool_names(&ctx), ["helper"]);
        let turn = subagent_resolver("helper", &[DynamicEvent::TurnStarted], |_, _| {
            Ok(DynamicSubagentResult::None)
        });
        dispatch(&ctx, &[turn], &turn_started(1)).await.unwrap();
        assert!(tool_names(&ctx).is_empty());
        assert!(get_dynamic_subagent_selection(&*ctx.lock(), "node:helper").is_none());
    }

    #[tokio::test]
    async fn lets_a_turn_scoped_agent_config_switch_the_subagent_model() {
        let ctx = test_context();
        let session = subagent_resolver("helper", &[DynamicEvent::SessionStarted], |_, _| {
            Ok(local_agent("Helps"))
        });
        dispatch(&ctx, &[session], &session_started())
            .await
            .unwrap();
        let turn = subagent_resolver("helper", &[DynamicEvent::TurnStarted], |_, _| {
            let mut definition = AgentDefinition::new(AgentModel::from("anthropic/claude"));
            definition.description = Some("Helps".into());
            Ok(DynamicSubagentResult::Local(definition))
        });
        dispatch(&ctx, &[turn], &turn_started(1)).await.unwrap();
        let selection = get_dynamic_subagent_selection(&*ctx.lock(), "node:helper").unwrap();
        let DurableDynamicSubagentSelectionValue::Subagent { agent_config, .. } = selection else {
            panic!("expected a local subagent selection");
        };
        assert_eq!(agent_config.model.id(), "anthropic/claude");
    }

    #[tokio::test]
    async fn omits_an_invalid_non_null_result() {
        let ctx = test_context();
        // A local agent without a description cannot be lowered onto a delegation tool.
        let resolver = subagent_resolver("helper", &[DynamicEvent::SessionStarted], |_, _| {
            Ok(DynamicSubagentResult::Local(AgentDefinition::new(
                AgentModel::from("openai/gpt-5"),
            )))
        });
        dispatch(&ctx, &[resolver], &session_started())
            .await
            .unwrap();
        assert!(tool_names(&ctx).is_empty());
        assert!(get_dynamic_subagent_selection(&*ctx.lock(), "node:helper").is_none());
    }

    #[tokio::test]
    async fn refreshes_session_availability_once_per_runtime_revision() {
        let ctx = test_context();
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counter = calls.clone();
        let resolver = subagent_resolver("helper", &[DynamicEvent::SessionStarted], move |_, _| {
            counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(local_agent("Helps"))
        });
        let event = adam_protocol::SessionStartedData {
            invocation: None,
            runtime: None,
            trace: None,
        };
        for _ in 0..2 {
            refresh_dynamic_session_subagents_for_runtime_revision(
                RefreshDynamicSessionSubagentsInput {
                    ctx: &ctx,
                    catalog: &TestCatalog,
                    event: &event,
                    messages: &[],
                    resolvers: std::slice::from_ref(&resolver),
                    runtime_revision: "rev-1",
                    channel_kind: None,
                },
            )
            .await
            .unwrap();
        }
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert_eq!(tool_names(&ctx), ["helper"]);
    }

    #[tokio::test]
    async fn rejects_multiple_active_dynamic_subagents_with_the_same_name() {
        let ctx = test_context();
        let first = subagent_resolver("helper", &[DynamicEvent::SessionStarted], |_, _| {
            Ok(local_agent("A"))
        });
        let mut second = subagent_resolver("helper", &[DynamicEvent::SessionStarted], |_, _| {
            Ok(local_agent("B"))
        });
        second.node_id = "node:helper-2".into();
        dispatch(&ctx, &[first, second], &session_started())
            .await
            .unwrap();
        let error = build_dynamic_subagent_tools(&ctx.lock(), &lowering())
            .expect_err("duplicate runtime subagent names are fatal");
        assert!(error.to_string().contains("Subagent names must be unique"));
    }

    #[tokio::test]
    async fn ignores_events_outside_the_allowed_set() {
        let ctx = test_context();
        let resolver = subagent_resolver("helper", &[DynamicEvent::SessionStarted], |_, _| {
            Ok(local_agent("Helps"))
        });
        dispatch(&ctx, &[resolver], &step_started("turn_1", 0))
            .await
            .unwrap();
        assert!(tool_names(&ctx).is_empty());
    }

    /// The execution tier's lowering (`adam_subagents::dynamic_tools::
    /// create_prepared_workflow_tool_harness_definition`, which this crate sits below): a
    /// workflow-backed tool that runs in the background through the task runtime's executor.
    fn workflow_lowering() -> PreparedToolLoweringFn {
        Arc::new(|prepared: &PreparedRuntimeTool| {
            let mut definition = HarnessToolDefinition::new(
                prepared.name.clone(),
                prepared.description.clone(),
                prepared.input_schema.clone().unwrap_or_default(),
            );
            definition.behavior = prepared.behavior.clone();
            definition.node_id = prepared.node_id.clone();
            if let Some(task) = &prepared.task {
                definition.workflow_id = Some(task.workflow_id.clone());
            }
            if prepared.execution.is_some() {
                definition.execution =
                    Some(adam_harness::execute_tool::ToolExecutionMode::Background);
            }
            adam_harness::background_tools::ensure_workflow_tool_background_execute(
                &mut definition,
            );
            Ok(definition)
        })
    }

    /// `harness/tool-loop.test.ts` "does not park dynamic background subagent calls on the
    /// turn": a dynamic subagent selection is a background delegation, so its call is requested
    /// and admitted without parking the turn on a pending coordination batch.
    #[tokio::test]
    async fn does_not_park_dynamic_background_subagent_calls_on_the_turn() {
        use adam_harness::tool_loop::ToolLoopHarness;
        use adam_harness::types::{
            CompactionConfig, HarnessSession, HarnessToolMap, SessionAgent, ToolLoopHarnessConfig,
        };
        use adam_model::mock::{MockModel, MockModelResponse, MockModelToolCall};
        use adam_protocol::{RunMode, StepInput, UserContent};

        let ctx = test_context();
        let resolver = subagent_resolver("researcher", &[DynamicEvent::SessionStarted], |_, _| {
            Ok(local_agent("Research the request."))
        });
        dispatch(&ctx, &[resolver], &session_started())
            .await
            .unwrap();

        let model = MockModel::respond(|request| {
            if request.tool_results.is_empty() {
                MockModelResponse {
                    tool_calls: vec![MockModelToolCall {
                        id: Some("call-dynamic".into()),
                        ..MockModelToolCall::new(
                            "researcher",
                            serde_json::json!({ "message": "investigate" }),
                        )
                    }],
                    ..Default::default()
                }
            } else {
                MockModelResponse::from("Started the research.")
            }
        });
        let model: adam_model::SharedModel = Arc::new(model);
        let events: Arc<parking_lot::Mutex<Vec<StreamEventBody>>> = Arc::default();
        let recorded = events.clone();
        let mut config = ToolLoopHarnessConfig::new(
            RunMode::Conversation,
            HarnessToolMap::new(),
            Arc::new(move |_reference, _instance| {
                let model = model.clone();
                Box::pin(async move { Ok(model) })
            }),
        );
        config.handle_event = Some(Arc::new(move |event, _messages| {
            recorded.lock().push(event);
            Box::pin(async { Ok(()) })
        }));
        config.dynamic_subagent_tools = Some(create_dynamic_subagent_tools_fn(workflow_lowering()));
        let session = HarnessSession {
            agent: SessionAgent {
                model_reference: Some(model_reference("test/model")),
                system: "test".into(),
                ..SessionAgent::default()
            },
            compaction: CompactionConfig {
                recent_window_size: 10,
                threshold: 100_000,
                ..CompactionConfig::default()
            },
            continuation_token: "http:test".into(),
            session_id: "sess-test".into(),
            ..HarnessSession::default()
        };

        let result = adam_context::scoped(
            ctx.clone(),
            ToolLoopHarness::new(config).run_step(
                session,
                Some(StepInput {
                    message: Some(UserContent::Text("Research this.".into())),
                    ..StepInput::default()
                }),
            ),
        )
        .await
        .unwrap();

        let requested = events
            .lock()
            .iter()
            .find_map(|event| match event {
                StreamEventBody::ActionsRequested(data) => {
                    Some(serde_json::to_value(&data.actions).unwrap())
                }
                _ => None,
            })
            .expect("actions.requested");
        let actions = requested.as_array().unwrap();
        assert_eq!(actions.len(), 1, "{actions:?}");
        assert_eq!(actions[0]["callId"], "call-dynamic");
        assert_eq!(
            actions[0]["input"],
            serde_json::json!({ "message": "investigate" })
        );
        assert_eq!(actions[0]["kind"], "tool-call");
        assert_eq!(actions[0]["toolName"], "researcher");
        assert!(
            adam_harness::coordination::get_pending_coordination_batch(
                result.session.state.as_ref()
            )
            .is_none()
        );
    }
}
