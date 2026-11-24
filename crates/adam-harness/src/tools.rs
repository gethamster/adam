//! Assembles the model-facing tool set from harness definitions (`harness/tools.ts`).

use std::collections::HashSet;
use std::sync::Arc;

use adam_context::keys::RuntimeModelReference;
use adam_context::{build_callback_context, current_context};
use adam_definitions::approval::{
    ApprovalContext, ApprovalMemory, ApprovalStatus, evaluate_approval_scoped,
};
use adam_definitions::context::{CancelToken, SessionContext};
use adam_definitions::tool::{ToolError, ToolOutcome};
use adam_definitions::{BoxFuture, BoxStream};
use adam_model::ToolSpec;
use adam_protocol::{JsonValue, SessionCapabilities, ToolResultOutput};
use futures::StreamExt;

use crate::authorization::{authorization_pending_model_text, model_facing_authorization_output};
use crate::background_tools::{
    BackgroundExecutableTool, BackgroundToolCallBatch, execute_background_tool_call,
};
use crate::error::{HarnessError, HarnessResult};
use crate::execute_tool::{HarnessToolDefinition, PreparedToolHandling, ToolExecuteOptions};
use crate::model_call::{
    ModelTool, ModelToolSet, NormalizedToolOutcome, ToolApprovalFn, WrappedExecuteFn,
};
use crate::provider_tools::{resolve_web_search_backend, resolve_web_search_provider_tool};
use crate::tool_interrupts::{read_ambient_tool_interrupt, stash_tool_interrupt};
use crate::tool_model_output::normalize_tool_model_output;
use crate::tool_output_serialization::ToolOutputSerializationBoundary;
use crate::types::HarnessToolMap;

pub struct BuildToolSetInput<'a> {
    pub approval_memory: Option<&'a ApprovalMemory>,
    /// Compatibility input only; name-based recorded grants are not policy authority.
    pub approved_tools: &'a HashSet<String>,
    pub background_batch: &'a BackgroundToolCallBatch,
    pub capabilities: Option<&'a SessionCapabilities>,
    pub disabled_provider_tools: Option<&'a HashSet<String>>,
    pub tools: &'a HarnessToolMap,
}

/// Builds the model tool set from harness definitions. Tools without `execute` are surfaced as
/// client-side tools. `ask_question` is only exposed when the session may request input.
pub fn build_tool_set(input: BuildToolSetInput<'_>) -> HarnessResult<ModelToolSet> {
    let mut tools = ModelToolSet::new();
    let can_request_input = input
        .capabilities
        .is_some_and(|c| c.request_input == Some(true));
    for definition in input.tools.values() {
        if definition
            .availability()
            .contains(&adam_definitions::tool::ToolAvailabilityCondition::RequiresRequestInput)
            && !can_request_input
        {
            continue;
        }
        if input
            .disabled_provider_tools
            .is_some_and(|d| d.contains(&definition.name))
        {
            continue;
        }
        input.background_batch.set_tool(
            &definition.name,
            if definition.is_background() && definition.execute.is_some() {
                Some(BackgroundExecutableTool {
                    label: definition.label.clone(),
                    execute_input: definition.execute_input.clone(),
                    name: definition.name.clone(),
                    node_id: definition.node_id.clone(),
                    workflow_id: require_background_workflow_id(definition)?,
                })
            } else {
                None
            },
        );
        let approval = definition.approval.as_ref().map(|_| {
            build_approval_fn(
                definition,
                input.approval_memory.cloned().unwrap_or_default(),
            )
        });
        let mut tool = ModelTool::client_side(
            definition.name.clone(),
            Some(definition.description.clone()),
            definition.input_schema.clone(),
        )
        .with_output_schema(definition.output_schema.clone());
        tool.execute = wrap_tool_execute(definition, input.background_batch);
        if definition.is_background() {
            tool.background_task = Some(crate::execute_tool::PreparedRuntimeWorkflowTask {
                node_id: definition.node_id.clone(),
                workflow_id: require_background_workflow_id(definition)?,
            });
        }
        tool.requires_completed_answer =
            definition.workflow_id.is_some() || definition.runtime_action.is_some();
        if definition.workflow_id.is_some() && !definition.is_background() {
            tool.blocking_workflow = Some(crate::execute_tool::PreparedRuntimeWorkflowTask {
                node_id: definition.node_id.clone(),
                workflow_id: definition.workflow_id.clone().expect("workflow checked"),
            });
            let captured = definition.clone();
            tool.prepare_workflow_call = Some(Arc::new(move |call| {
                let definitions = [(captured.name.clone(), captured.clone())]
                    .into_iter()
                    .collect();
                match crate::coordination::create_coordination_request_from_tool_call(
                    call,
                    &definitions,
                )? {
                    crate::coordination::CoordinationRequest::Task(task) => {
                        Ok(crate::workflow_admission::WorkflowCallDraft {
                            task,
                            input_schema: captured.input_schema.clone(),
                        })
                    }
                    _ => Err(HarnessError::message(
                        "A workflow admission must name its captured workflow.",
                    )),
                }
            }));
        }
        if let Some(PreparedToolHandling::Inline {
            completion_on_abort_ms,
        }) = definition.handling()
        {
            if !(1..=adam_definitions::tool::MAX_TOOL_COMPLETION_ON_ABORT_MS)
                .contains(completion_on_abort_ms)
                || definition.execute.is_none()
                || definition.is_background()
            {
                return Err(HarnessError::type_error(
                    "Inline completionOnAbortMs must be 1..=60000 and requires an inline executor.",
                ));
            }
            tool.completion_on_abort_ms = Some(*completion_on_abort_ms);
        }

        if definition.is_background() {
            let batch = input.background_batch.clone();
            let name = definition.name.clone();
            let has_execute = definition.execute.is_some();
            tool.on_input_available =
                Some(Arc::new(move |call_id: &str, tool_input: &JsonValue| {
                    if !has_execute {
                        return Err(HarnessError::message(format!(
                            "Background tool \"{name}\" has no execute function."
                        )));
                    }
                    batch.register(call_id, tool_input, &name)
                }));
        }
        let author_to_model_output = definition.to_model_output.clone();
        let tool_name = definition.name.clone();
        if definition.execute.is_some() {
            tool.to_model_output = Some(Arc::new(
                move |output: JsonValue, tool_call_id: Option<String>| {
                    let author = author_to_model_output.clone();
                    let tool_name = tool_name.clone();
                    Box::pin(async move {
                        if let Some(signal) = tool_call_id
                            .as_deref()
                            .and_then(read_ambient_tool_interrupt)
                        {
                            let connections = signal
                                .challenges
                                .into_iter()
                                .map(|entry| entry.name)
                                .collect::<Vec<_>>();
                            return Ok(ToolResultOutput::Text {
                                value: authorization_pending_model_text(&connections),
                            });
                        }
                        if let Some(author) = author {
                            let projected = author(output).await.map_err(HarnessError::from_box)?;
                            return Ok(normalize_tool_model_output(
                                &projected,
                                tool_call_id.as_deref(),
                                &tool_name,
                            )?);
                        }
                        if let JsonValue::String(text) = output {
                            return Ok(ToolResultOutput::Text { value: text });
                        }
                        Ok(ToolResultOutput::Json { value: output })
                    })
                },
            ));
        } else if let Some(author) = author_to_model_output {
            tool.to_model_output = Some(Arc::new(
                move |output: JsonValue, tool_call_id: Option<String>| {
                    let author = author.clone();
                    let tool_name = tool_name.clone();
                    Box::pin(async move {
                        let projected = author(output).await.map_err(HarnessError::from_box)?;
                        Ok(normalize_tool_model_output(
                            &projected,
                            tool_call_id.as_deref(),
                            &tool_name,
                        )?)
                    })
                },
            ));
        }
        tool.approval = approval;
        tools.insert(definition.name.clone(), tool);
    }
    Ok(tools)
}

fn require_background_workflow_id(definition: &HarnessToolDefinition) -> HarnessResult<String> {
    definition.workflow_id.clone().ok_or_else(|| {
        HarnessError::message(format!(
            "Background tool \"{}\" must be defined with defineWorkflowTool().",
            definition.name
        ))
    })
}

/// Builds a tool set from an ordered list of definitions; the first definition for a name wins.
pub fn build_tool_set_from_definitions(
    approved_tools: &HashSet<String>,
    background_batch: &BackgroundToolCallBatch,
    capabilities: Option<&SessionCapabilities>,
    disabled_provider_tools: Option<&HashSet<String>>,
    tools: &[HarnessToolDefinition],
) -> HarnessResult<ModelToolSet> {
    build_tool_set_from_definitions_with_memory(
        approved_tools,
        background_batch,
        capabilities,
        disabled_provider_tools,
        tools,
        None,
    )
}

pub fn build_tool_set_from_definitions_with_memory(
    approved_tools: &HashSet<String>,
    background_batch: &BackgroundToolCallBatch,
    capabilities: Option<&SessionCapabilities>,
    disabled_provider_tools: Option<&HashSet<String>>,
    tools: &[HarnessToolDefinition],
    approval_memory: Option<&ApprovalMemory>,
) -> HarnessResult<ModelToolSet> {
    let mut map = HarnessToolMap::new();
    for definition in tools {
        map.entry(definition.name.clone())
            .or_insert_with(|| definition.clone());
    }
    build_tool_set(BuildToolSetInput {
        approval_memory,
        approved_tools,
        background_batch,
        capabilities,
        disabled_provider_tools,
        tools: &map,
    })
}

/// Wraps a tool's `execute` so a returned authorization signal is stashed out-of-band while the
/// model records an opaque pending output. `None` for client-side tools.
pub fn wrap_tool_execute(
    definition: &HarnessToolDefinition,
    background_batch: &BackgroundToolCallBatch,
) -> Option<WrappedExecuteFn> {
    let execute = definition.execute.clone()?;
    let name = definition.name.clone();
    let is_background = definition.is_background();
    let background_batch = background_batch.clone();
    let background_definition = if is_background {
        Some(BackgroundExecutableTool {
            label: definition.label.clone(),
            execute_input: definition.execute_input.clone(),
            name: definition.name.clone(),
            node_id: definition.node_id.clone(),
            workflow_id: definition.workflow_id.clone().unwrap_or_default(),
        })
    } else {
        None
    };
    Some(Arc::new(
        move |input: JsonValue, options: ToolExecuteOptions| {
            let execute = execute.clone();
            let name = name.clone();
            let background_batch = background_batch.clone();
            let background_definition = background_definition.clone();
            Box::pin(async move {
                let outcome = match background_definition {
                    Some(definition) => {
                        background_batch
                            .register(&options.tool_call_id, &input, &name)
                            .map_err(|error| ToolError::message(error.to_string()))?;
                        let value = execute_background_tool_call(
                            background_batch,
                            definition,
                            options.clone(),
                            input,
                        )
                        .await?;
                        ToolOutcome::Value(value)
                    }
                    None => execute(input, options.clone()).await?,
                };
                // Only the typed runtime outcome may interrupt execution; tool JSON is data.
                Ok(match outcome {
                    ToolOutcome::Value(value) => NormalizedToolOutcome::Value(
                        normalize_tool_execute_output(value, &name, &options.tool_call_id),
                    ),
                    ToolOutcome::Authorization(signal) => {
                        stash_signal(&options.tool_call_id, &signal);
                        NormalizedToolOutcome::Value(model_facing_authorization_output(&signal))
                    }
                    ToolOutcome::Stream(stream) => {
                        let name = name.clone();
                        let call_id = options.tool_call_id.clone();
                        let normalized: BoxStream<'static, Result<JsonValue, ToolError>> = stream
                            .map(move |item| {
                                item.map(|value| {
                                    normalize_tool_execute_output(value, &name, &call_id)
                                })
                            })
                            .boxed();
                        NormalizedToolOutcome::Stream(normalized)
                    }
                })
            })
        },
    ))
}

fn stash_signal(tool_call_id: &str, signal: &crate::authorization::AuthorizationSignal) {
    if let Some(ctx) = current_context() {
        stash_tool_interrupt(&mut ctx.lock(), tool_call_id, signal.clone());
    }
}

fn normalize_tool_execute_output(
    output: JsonValue,
    tool_name: &str,
    tool_call_id: &str,
) -> JsonValue {
    crate::tool_model_output::normalize_tool_json_output(
        ToolOutputSerializationBoundary::Execute,
        Some(output),
        Some(tool_call_id),
        tool_name,
    )
}

/// Builds the model tool set for one step, injecting provider-managed tools for framework
/// sentinels without a local executor and dropping ones the model cannot serve.
pub fn build_tool_set_with_provider_tools(
    input: BuildToolSetInput<'_>,
    model_reference: &RuntimeModelReference,
) -> HarnessResult<ModelToolSet> {
    let disabled = input.disabled_provider_tools;
    let definitions = input.tools;
    let mut tools = build_tool_set(input)?;
    for definition in definitions.values() {
        let Some(PreparedToolHandling::ProviderTool { provider }) = definition.handling() else {
            continue;
        };
        if definition.execute.is_some() || disabled.is_some_and(|d| d.contains(&definition.name)) {
            continue;
        }
        // Provider-managed actions execute remotely before the harness sees their arguments.
        // Advertising one here would discard the request policy and bypass its approval.
        if definition.approval.is_some() {
            tools.shift_remove(&definition.name);
            continue;
        }
        match resolve_web_search_backend(model_reference, *provider) {
            None => {
                tools.shift_remove(&definition.name);
            }
            Some(backend) => {
                let spec = resolve_web_search_provider_tool(backend);
                let mut tool = ModelTool::provider(spec);
                tool.output_schema = Some(crate::provider_tools::resolve_web_search_output_schema(
                    backend,
                ));
                tools.insert(definition.name.clone(), tool);
            }
        }
    }
    Ok(tools)
}

fn build_approval_fn(
    definition: &HarnessToolDefinition,
    approval_memory: ApprovalMemory,
) -> ToolApprovalFn {
    let approval = definition.approval.clone();
    let approval_key = definition.approval_key.clone();
    let tool_name = definition.name.clone();
    Arc::new(
        move |tool_input: JsonValue, call_id: String, abort: Option<CancelToken>| {
            let approval = approval.clone();
            let approval_key = approval_key.clone();
            let tool_name = tool_name.clone();
            let approval_memory = approval_memory.clone();
            Box::pin(async move {
                let Some(approval) = approval else {
                    return Ok(None);
                };
                let callback = build_callback_context()?;
                let session: Arc<dyn SessionContext> = Arc::new(callback);
                let recheck = adam_context::approval_recheck::is_approval_recheck();
                let namespace = approval_key
                    .as_ref()
                    .and_then(|key| tool_input.as_object().map(|input| key(input)))
                    .transpose()
                    .map_err(HarnessError::from_box)?;
                let evaluated = evaluate_approval_scoped(
                    approval.request_policy(),
                    ApprovalContext {
                        evaluation: None,
                        session,
                        abort: abort.unwrap_or_default(),
                        approved_tools: HashSet::new(),
                        call_id: call_id.clone(),
                        tool_input: tool_input.as_object().map(|_| tool_input.clone()),
                        tool_name: tool_name.clone(),
                    },
                    approval_memory,
                    recheck,
                    namespace,
                )
                .await
                .map_err(HarnessError::from_box)?;
                if !recheck {
                    crate::approval_memory::record_evaluation(
                        &call_id,
                        &tool_name,
                        &tool_input,
                        evaluated.remember,
                    );
                }
                Ok(Some(evaluated.status))
            })
        },
    )
}

/// Resolves the approval status for one call against the assembled tool set (`buildToolApproval`).
pub fn resolve_tool_approval(
    tools: &ModelToolSet,
    tool_name: &str,
    tool_call_id: &str,
    tool_input: &JsonValue,
    abort: Option<CancelToken>,
) -> BoxFuture<'static, HarnessResult<Option<ApprovalStatus>>> {
    let Some(approval) = tools.get(tool_name).and_then(|tool| tool.approval.clone()) else {
        return Box::pin(async { Ok(None) });
    };
    approval(tool_input.clone(), tool_call_id.to_string(), abort)
}

/// The tool specs the model receives, in tool-set order.
pub fn tool_specs(tools: &ModelToolSet) -> Vec<ToolSpec> {
    tools.values().map(|tool| tool.spec.clone()).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    use adam_compiler::manifest::{CompiledModelSourceRef, CompiledRuntimeModelReference};
    use adam_context::keys::{SESSION_KEY, Session};
    use adam_context::{ContextContainer, scoped, share};
    use adam_definitions::agent::ModelRouting;
    use adam_definitions::approval::Approval;
    use adam_definitions::source_ref::ModuleSourceKind;
    use adam_definitions::tool::{
        ToolAvailabilityCondition, ToolContext, ToolExecuteFn, ToolModelOutput, ToolModelOutputPart,
    };
    use adam_model::{WebSearchBackend, web_search};
    use adam_protocol::{
        AuthAttributeValue, SessionAuth, SessionAuthContext, SessionParent, SessionTurn,
    };
    use futures::StreamExt;
    use parking_lot::Mutex;
    use serde_json::json;

    use crate::background_tools::{
        BACKGROUND_TOOL_EXECUTOR_KEY, BackgroundToolExecutor, create_background_tool_call_batch,
    };
    use crate::execute_tool::ToolExecutionMode;
    use crate::hitl::approval_input_requests::get_approved_tools;
    use crate::hitl::pending_input_resolution::ResolutionOutcome;
    use crate::input_requests::resolve_pending_input;
    use crate::pending_input_batches::append_pending_input_batch;
    use crate::provider_tools::resolve_web_search_output_schema;
    use crate::tool_auth::create_tool_execute_with_auth;
    use crate::types::{HarnessSession, StepInput};
    use adam_protocol::{
        AssistantContentPart, AssistantMessageContent, InputDisplay, InputOption, InputRequest,
        InputRequestKind, InputResponse, ModelMessage, ToolCallActionRequest,
    };

    fn object(value: JsonValue) -> adam_protocol::JsonObject {
        value.as_object().cloned().expect("an object")
    }

    fn definition(name: &str, description: &str) -> HarnessToolDefinition {
        HarnessToolDefinition::new(name, description, Default::default())
    }

    fn tool_map(definitions: Vec<HarnessToolDefinition>) -> HarnessToolMap {
        definitions
            .into_iter()
            .map(|definition| (definition.name.clone(), definition))
            .collect()
    }

    fn build(tools: &HarnessToolMap) -> ModelToolSet {
        build_with(tools, None, &HashSet::new(), None)
    }

    fn build_with(
        tools: &HarnessToolMap,
        capabilities: Option<&SessionCapabilities>,
        approved_tools: &HashSet<String>,
        disabled_provider_tools: Option<&HashSet<String>>,
    ) -> ModelToolSet {
        build_tool_set(BuildToolSetInput {
            approval_memory: None,
            approved_tools,
            background_batch: &create_background_tool_call_batch(),
            capabilities,
            disabled_provider_tools,
            tools,
        })
        .expect("tool set")
    }

    fn execute_options(tool_call_id: &str, abort: CancelToken) -> ToolExecuteOptions {
        ToolExecuteOptions {
            completion_lease: None,
            tool_call_id: tool_call_id.to_string(),
            abort,
            messages: Vec::new(),
        }
    }

    async fn execute_tool(
        tool: &ModelTool,
        input: JsonValue,
        options: ToolExecuteOptions,
    ) -> Result<JsonValue, ToolError> {
        let execute = tool.execute.clone().expect("an executable tool");
        match execute(input, options).await? {
            NormalizedToolOutcome::Value(value) => Ok(value),
            NormalizedToolOutcome::Stream(_) => panic!("expected a value outcome"),
        }
    }

    fn value_tool(name: &str, output: JsonValue) -> HarnessToolDefinition {
        definition(name, "Return a value").with_execute(HarnessToolDefinition::execute_fn(
            move |_input, _options| {
                let output = output.clone();
                async move { Ok(ToolOutcome::Value(output)) }
            },
        ))
    }

    fn default_session() -> Session {
        Session {
            auth: SessionAuth {
                current: None,
                initiator: None,
            },
            parent: None,
            session_id: "session-1".into(),
            turn: SessionTurn {
                id: "turn-1".into(),
                sequence: 0,
            },
        }
    }

    fn session_scope(session: Session) -> adam_context::SharedContext {
        let mut container = ContextContainer::new();
        container.set(&SESSION_KEY, session);
        share(container)
    }

    async fn resolve_approval(
        tools: &ModelToolSet,
        tool_name: &str,
        input: JsonValue,
        session: Option<Session>,
        abort: Option<CancelToken>,
    ) -> Option<ApprovalStatus> {
        let ctx = session_scope(session.unwrap_or_else(default_session));
        scoped(
            ctx,
            resolve_tool_approval(tools, tool_name, "call_1", &input, abort),
        )
        .await
        .expect("approval resolved")
    }

    fn approval_policy(
        policy: impl Fn(ApprovalContext) -> ApprovalStatus + Send + Sync + 'static,
    ) -> Approval {
        Approval::Policy(Arc::new(move |ctx| {
            let status = policy(ctx);
            Box::pin(async move { Ok(status) })
        }))
    }

    async fn project_output(tool: &ModelTool, output: JsonValue) -> ToolResultOutput {
        let to_model_output = tool.to_model_output.clone().expect("a projection");
        to_model_output(output, Some("call_1".into()))
            .await
            .expect("projected")
    }

    fn gateway_model(id: &str) -> RuntimeModelReference {
        RuntimeModelReference {
            model: CompiledRuntimeModelReference {
                id: id.into(),
                routing: ModelRouting::Gateway {
                    target: id.split('/').next().unwrap_or("").into(),
                    byok: None,
                },
                context_window_tokens: None,
                max_output_tokens: None,
                provider_options: None,
                prompt_cache_ttl: None,
                source: None,
            },
            reasoning: None,
        }
    }

    fn byo_model(id: &str, export_name: &str) -> RuntimeModelReference {
        let mut reference = gateway_model(id);
        reference.model.routing = ModelRouting::External {
            provider: export_name.into(),
        };
        reference.model.source = Some(CompiledModelSourceRef {
            export_name: Some(export_name.into()),
            source_kind: ModuleSourceKind,
            logical_path: "agent.ts".into(),
            source_id: "agent.ts".into(),
        });
        reference
    }

    fn web_search_tool(
        provider: adam_definitions::tool::WebSearchProvider,
    ) -> HarnessToolDefinition {
        let mut tool = definition("web_search", "Web search.");
        tool.behavior = Some(crate::execute_tool::PreparedToolBehavior {
            availability: Vec::new(),
            handling: Some(PreparedToolHandling::ProviderTool { provider }),
            presentation: None,
        });
        tool
    }

    // --- buildToolSet ---

    #[tokio::test]
    async fn forwards_the_execute_options_to_the_tool_definition() {
        let received: Arc<Mutex<Option<ToolExecuteOptions>>> = Arc::new(Mutex::new(None));
        let sink = received.clone();
        let tool = definition("observe_options", "Observe the execute options.").with_execute(
            HarnessToolDefinition::execute_fn(move |_input, options: ToolExecuteOptions| {
                *sink.lock() = Some(options);
                async move { Ok(ToolOutcome::Value(json!({"ok": true}))) }
            }),
        );
        let abort = CancelToken::default();
        let tools = build(&tool_map(vec![tool]));

        execute_tool(
            &tools["observe_options"],
            json!({}),
            execute_options("call_observe", abort.clone()),
        )
        .await
        .expect("executed");

        let received = received.lock();
        let options = received.as_ref().expect("options");
        assert_eq!(options.tool_call_id, "call_observe");
        assert!(!options.abort.is_cancelled());
        abort.cancel();
        assert!(options.abort.is_cancelled());
    }

    struct RecordingBackgroundExecutor {
        batches: Arc<Mutex<Vec<Vec<String>>>>,
    }

    impl BackgroundToolExecutor for RecordingBackgroundExecutor {
        fn execute(
            &self,
            batch: BackgroundToolCallBatch,
            _definition: BackgroundExecutableTool,
            _options: ToolExecuteOptions,
            _tool_input: JsonValue,
        ) -> adam_definitions::BoxFuture<'_, Result<JsonValue, ToolError>> {
            self.batches.lock().push(
                batch
                    .calls()
                    .into_iter()
                    .map(|call| call.call_id)
                    .collect::<Vec<_>>(),
            );
            Box::pin(async { Ok(json!({"status": "working"})) })
        }
    }

    #[tokio::test]
    async fn registers_background_calls_at_execution_when_input_callbacks_are_skipped_or_repeated()
    {
        let batches: Arc<Mutex<Vec<Vec<String>>>> = Arc::new(Mutex::new(Vec::new()));
        let mut container = ContextContainer::new();
        container.set(
            &BACKGROUND_TOOL_EXECUTOR_KEY,
            Arc::new(RecordingBackgroundExecutor {
                batches: batches.clone(),
            }) as Arc<dyn BackgroundToolExecutor>,
        );
        let ctx = share(container);

        let mut tool = definition("background_work", "Start background work.").with_execute(
            HarnessToolDefinition::execute_fn(|_input, _options| async move {
                Ok(ToolOutcome::Value(json!({"status": "working"})))
            }),
        );
        tool.execution = Some(ToolExecutionMode::Background);
        tool.workflow_id = Some("workflow//test//background_work".into());
        let tools = build(&tool_map(vec![tool]));
        let background = tools["background_work"].clone();

        scoped(ctx, async move {
            execute_tool(
                &background,
                json!({"task": "resume"}),
                execute_options("approved-call", CancelToken::default()),
            )
            .await
            .expect("executed");

            let on_input = background
                .on_input_available
                .clone()
                .expect("a background input hook");
            on_input("new-call", &json!({"task": "new"})).expect("registered");

            execute_tool(
                &background,
                json!({"task": "new"}),
                execute_options("new-call", CancelToken::default()),
            )
            .await
            .expect("executed");
        })
        .await;

        assert_eq!(
            *batches.lock(),
            vec![
                vec!["approved-call".to_string()],
                vec!["approved-call".to_string(), "new-call".to_string()],
            ]
        );
    }

    fn observing_tool(
        name: &str,
        observe: impl Fn(&dyn ToolContext) + Send + Sync + 'static,
    ) -> HarnessToolDefinition {
        let execute: ToolExecuteFn = Arc::new(move |_input, ctx: Arc<dyn ToolContext>| {
            observe(ctx.as_ref());
            Box::pin(async move { Ok(ToolOutcome::Value(json!({"ok": true}))) })
        });
        let mut tool = definition(name, "Observe the tool context.");
        tool.execute = Some(create_tool_execute_with_auth(name, execute));
        tool
    }

    #[tokio::test]
    async fn passes_the_abort_signal_to_the_authored_tool_context() {
        let cancelled: Arc<Mutex<Option<bool>>> = Arc::new(Mutex::new(None));
        let sink = cancelled.clone();
        let abort = CancelToken::default();
        abort.cancel();
        let tools = build(&tool_map(vec![observing_tool(
            "observe_signal",
            move |ctx| {
                *sink.lock() = Some(ctx.abort().is_cancelled());
            },
        )]));

        scoped(session_scope(default_session()), async {
            execute_tool(
                &tools["observe_signal"],
                json!({}),
                execute_options("call_1", abort),
            )
            .await
            .expect("executed");
        })
        .await;

        assert_eq!(*cancelled.lock(), Some(true));
    }

    #[tokio::test]
    async fn supplies_an_inert_abort_signal_when_the_caller_provides_none() {
        let cancelled: Arc<Mutex<Option<bool>>> = Arc::new(Mutex::new(None));
        let sink = cancelled.clone();
        let tools = build(&tool_map(vec![observing_tool(
            "observe_signal",
            move |ctx| {
                *sink.lock() = Some(ctx.abort().is_cancelled());
            },
        )]));

        scoped(session_scope(default_session()), async {
            execute_tool(
                &tools["observe_signal"],
                json!({}),
                execute_options("call_1", CancelToken::default()),
            )
            .await
            .expect("executed");
        })
        .await;

        assert_eq!(*cancelled.lock(), Some(false));
    }

    #[tokio::test]
    async fn passes_the_tool_call_id_to_the_authored_tool_context_as_call_id() {
        let call_id: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
        let sink = call_id.clone();
        let tools = build(&tool_map(vec![observing_tool(
            "observe_call_id",
            move |ctx| {
                *sink.lock() = Some(ctx.call_id().to_string());
            },
        )]));

        scoped(session_scope(default_session()), async {
            execute_tool(
                &tools["observe_call_id"],
                json!({}),
                execute_options("call_observe", CancelToken::default()),
            )
            .await
            .expect("executed");
        })
        .await;

        assert_eq!(call_id.lock().as_deref(), Some("call_observe"));
    }

    #[tokio::test]
    async fn preserves_authored_streaming_outputs() {
        let tool = definition("stream_progress", "Stream progress.").with_execute(
            HarnessToolDefinition::execute_fn(|_input, _options| async move {
                let stream = futures::stream::iter(vec![
                    Ok(json!({"stage": "started"})),
                    Ok(json!({"stage": "complete"})),
                ])
                .boxed();
                Ok(ToolOutcome::Stream(stream))
            }),
        );
        let tools = build(&tool_map(vec![tool]));

        let execute = tools["stream_progress"]
            .execute
            .clone()
            .expect("an executable tool");
        let outcome = execute(
            json!({}),
            execute_options("call_stream", CancelToken::default()),
        )
        .await
        .expect("executed");
        let NormalizedToolOutcome::Stream(stream) = outcome else {
            panic!("expected a stream outcome");
        };
        let values: Vec<JsonValue> = stream.map(|item| item.expect("item")).collect().await;

        assert_eq!(
            values,
            vec![json!({"stage": "started"}), json!({"stage": "complete"})]
        );
    }

    #[test]
    fn passes_through_the_input_schema_to_the_model_tool() {
        let schema = object(json!({
            "properties": {"city": {"type": "string"}},
            "required": ["city"],
            "type": "object",
        }));
        let mut tool = value_tool("echo_city", json!("ok"));
        tool.input_schema = schema.clone();
        let tools = build(&tool_map(vec![tool]));

        let ToolSpec::Function { input_schema, .. } = &tools["echo_city"].spec else {
            panic!("expected a function tool");
        };
        assert_eq!(input_schema, &schema);
    }

    #[test]
    fn passes_through_the_output_schema_to_the_model_tool() {
        let output_schema = object(json!({
            "properties": {"summary": {"type": "string"}},
            "required": ["summary"],
            "type": "object",
        }));
        let mut tool = value_tool("summarize", json!({"summary": "ok"}));
        tool.output_schema = Some(output_schema.clone());
        let tools = build(&tool_map(vec![tool]));

        assert_eq!(
            tools["summarize"].output_schema.as_ref(),
            Some(&output_schema)
        );
    }

    #[test]
    fn supports_client_side_tools_without_server_executors() {
        let schema = object(json!({
            "properties": {"prompt": {"type": "string"}},
            "required": ["prompt"],
            "type": "object",
        }));
        let mut tool = definition("ask_question", "Ask the user a question.");
        tool.input_schema = schema.clone();
        let tools = build_with(
            &tool_map(vec![tool]),
            Some(&SessionCapabilities {
                request_input: Some(true),
            }),
            &HashSet::new(),
            None,
        );

        let ToolSpec::Function { input_schema, .. } = &tools["ask_question"].spec else {
            panic!("expected a function tool");
        };
        assert_eq!(input_schema, &schema);
        assert!(tools["ask_question"].execute.is_none());
    }

    #[test]
    fn omits_tools_whose_name_is_in_disabled_provider_tools() {
        // The harness recovery path lists tools to drop after a gateway fallback provider
        // rejected them; the retry call must not re-send the offending tool.
        let tools = tool_map(vec![
            web_search_tool(adam_definitions::tool::WebSearchProvider::Parallel),
            value_tool("echo", json!("ok")),
        ]);
        let disabled: HashSet<String> = HashSet::from(["web_search".to_string()]);

        let result = build_with(&tools, None, &HashSet::new(), Some(&disabled));

        assert!(!result.contains_key("web_search"));
        assert!(result.contains_key("echo"));
    }

    #[test]
    fn injects_the_selected_web_search_provider_output_schema() {
        let cases: Vec<(RuntimeModelReference, adam_protocol::JsonObject)> = vec![
            (
                gateway_model("openai/gpt-5.4"),
                web_search::web_search_exa_output_schema(),
            ),
            (
                gateway_model("anthropic/claude-opus-4.6"),
                web_search::web_search_exa_output_schema(),
            ),
            (
                byo_model("openai.chat/gpt-5.4", "openai"),
                web_search::web_search_openai_output_schema(),
            ),
            (
                byo_model("anthropic.messages/claude-opus-4.6", "anthropic"),
                web_search::web_search_anthropic_output_schema(),
            ),
            (
                byo_model("google.generative-ai/gemini-3.1-pro", "google"),
                web_search::web_search_google_output_schema(),
            ),
            (
                gateway_model("mistral/mistral-large"),
                web_search::web_search_exa_output_schema(),
            ),
        ];

        for (model_reference, expected) in cases {
            let tools = tool_map(vec![web_search_tool(
                adam_definitions::tool::WebSearchProvider::Exa,
            )]);
            let result = build_tool_set_with_provider_tools(
                BuildToolSetInput {
                    approval_memory: None,
                    approved_tools: &HashSet::new(),
                    background_batch: &create_background_tool_call_batch(),
                    capabilities: None,
                    disabled_provider_tools: None,
                    tools: &tools,
                },
                &model_reference,
            )
            .expect("tool set");

            assert_eq!(
                result["web_search"].output_schema.as_ref(),
                Some(&expected),
                "{}",
                model_reference.id()
            );
        }
    }

    #[test]
    fn injects_parallel_when_configured_for_a_gateway_model() {
        let tools = tool_map(vec![web_search_tool(
            adam_definitions::tool::WebSearchProvider::Parallel,
        )]);
        let result = build_tool_set_with_provider_tools(
            BuildToolSetInput {
                approval_memory: None,
                approved_tools: &HashSet::new(),
                background_batch: &create_background_tool_call_batch(),
                capabilities: None,
                disabled_provider_tools: None,
                tools: &tools,
            },
            &gateway_model("openai/gpt-5.4"),
        )
        .expect("tool set");

        assert_eq!(
            result["web_search"].output_schema,
            Some(resolve_web_search_output_schema(WebSearchBackend::Parallel))
        );
    }

    #[test]
    fn agent_approval_never_advertises_an_unguardable_provider_action() {
        let mut sentinel = web_search_tool(adam_definitions::tool::WebSearchProvider::Exa);
        let root = Approval::always().request_policy().clone();
        let guarded =
            crate::agent_approval::with_agent_approval_on_tool(sentinel.clone(), Some(&root));
        for (definition, advertised) in [(sentinel.clone(), true), (guarded, false)] {
            let tools = tool_map(vec![definition]);
            let assembled = build_tool_set_with_provider_tools(
                BuildToolSetInput {
                    approval_memory: None,
                    approved_tools: &HashSet::new(),
                    background_batch: &create_background_tool_call_batch(),
                    capabilities: None,
                    disabled_provider_tools: None,
                    tools: &tools,
                },
                &gateway_model("openai/gpt-5.4"),
            )
            .unwrap();
            assert_eq!(assembled.contains_key("web_search"), advertised);
        }
        sentinel.execute = Some(HarnessToolDefinition::execute_fn(|_, _| async {
            Ok(adam_definitions::tool::ToolOutcome::Value(json!(
                "local search"
            )))
        }));
        let tools = tool_map(vec![crate::agent_approval::with_agent_approval_on_tool(
            sentinel,
            Some(&root),
        )]);
        let assembled = build_tool_set_with_provider_tools(
            BuildToolSetInput {
                approval_memory: None,
                approved_tools: &HashSet::new(),
                background_batch: &create_background_tool_call_batch(),
                capabilities: None,
                disabled_provider_tools: None,
                tools: &tools,
            },
            &gateway_model("openai/gpt-5.4"),
        )
        .unwrap();
        assert!(assembled["web_search"].execute.is_some());
        assert!(assembled["web_search"].approval.is_some());
    }

    #[test]
    fn omits_provider_managed_web_search_when_no_provider_backend_is_available() {
        let tools = tool_map(vec![web_search_tool(
            adam_definitions::tool::WebSearchProvider::Exa,
        )]);
        let result = build_tool_set_with_provider_tools(
            BuildToolSetInput {
                approval_memory: None,
                approved_tools: &HashSet::new(),
                background_batch: &create_background_tool_call_batch(),
                capabilities: None,
                disabled_provider_tools: None,
                tools: &tools,
            },
            &byo_model("some-provider/some-model", "model"),
        )
        .expect("tool set");

        assert!(!result.contains_key("web_search"));
    }

    #[test]
    fn omits_ask_question_when_the_session_cannot_request_input() {
        let mut tool = definition("ask_question", "Ask the user a question.");
        tool.behavior = Some(crate::execute_tool::PreparedToolBehavior {
            availability: vec![ToolAvailabilityCondition::RequiresRequestInput],
            handling: Some(PreparedToolHandling::RequestInput {
                request: adam_definitions::tool::RequestInputKind::Question,
            }),
            presentation: None,
        });
        let tools = tool_map(vec![tool]);

        let without = build(&tools);
        let with = build_with(
            &tools,
            Some(&SessionCapabilities {
                request_input: Some(true),
            }),
            &HashSet::new(),
            None,
        );

        assert!(!without.contains_key("ask_question"));
        assert!(with.contains_key("ask_question"));
    }

    #[tokio::test]
    async fn defaults_to_no_approval_when_no_approval_function_is_set() {
        let tools = build(&tool_map(vec![value_tool("dangerous_tool", json!("ok"))]));
        assert_eq!(
            resolve_approval(&tools, "dangerous_tool", json!({}), None, None).await,
            None
        );
    }

    #[test]
    fn forwards_to_model_output_to_the_model_tool() {
        let mut tool = value_tool("report", json!({"full": "data", "internal": "details"}));
        tool.to_model_output = Some(Arc::new(|output: JsonValue| {
            Box::pin(async move {
                Ok(
                    serde_json::to_value(ToolModelOutput::text(output.to_string()))
                        .expect("serializes"),
                )
            })
        }));
        let tools = build(&tool_map(vec![tool]));

        assert!(tools["report"].to_model_output.is_some());
    }

    #[test]
    fn adds_default_to_model_output_for_executable_tools_without_an_authored_mapper() {
        let tools = build(&tool_map(vec![value_tool("echo", json!("ok"))]));
        assert!(tools["echo"].to_model_output.is_some());
    }

    #[tokio::test]
    async fn to_model_output_wrapper_passes_only_output_to_the_authored_function() {
        let captured: Arc<Mutex<Option<JsonValue>>> = Arc::new(Mutex::new(None));
        let sink = captured.clone();
        let mut tool = value_tool("report", json!("ok"));
        tool.to_model_output = Some(Arc::new(move |output: JsonValue| {
            *sink.lock() = Some(output);
            Box::pin(async move {
                Ok(serde_json::to_value(ToolModelOutput::text("summary")).expect("serializes"))
            })
        }));
        let tools = build(&tool_map(vec![tool]));

        let projected = project_output(
            &tools["report"],
            json!({"full": "data", "secret": "hidden"}),
        )
        .await;

        assert_eq!(
            captured.lock().clone(),
            Some(json!({"full": "data", "secret": "hidden"}))
        );
        assert_eq!(
            projected,
            ToolResultOutput::Text {
                value: "summary".into()
            }
        );
    }

    #[tokio::test]
    async fn preserves_valid_execute_output_identity() {
        let output = json!({"summary": "ok"});
        let tools = build(&tool_map(vec![value_tool("report", output.clone())]));

        assert_eq!(
            execute_tool(
                &tools["report"],
                json!({}),
                execute_options("call_1", CancelToken::default())
            )
            .await
            .expect("executed"),
            output
        );
    }

    #[tokio::test]
    async fn normalizes_an_absent_execute_output_to_null() {
        let tools = build(&tool_map(vec![value_tool("maybe_empty", JsonValue::Null)]));

        assert_eq!(
            execute_tool(
                &tools["maybe_empty"],
                json!({}),
                execute_options("call_1", CancelToken::default())
            )
            .await
            .expect("executed"),
            JsonValue::Null
        );
    }

    #[tokio::test]
    async fn passes_valid_content_to_model_output_values_through() {
        let pixel = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR4nGP4z8DwHwAFAAH/q842iQAAAABJRU5ErkJggg==";
        let mut tool = value_tool("screenshot", json!({"ok": true}));
        let projection = serde_json::to_value(ToolModelOutput::content(vec![
            ToolModelOutputPart::text("Screenshot:"),
            ToolModelOutputPart::file(pixel, "image/png", Some("pixel.png".into())),
        ]))
        .expect("serializes");
        tool.to_model_output = Some(Arc::new(move |_output| {
            let projection = projection.clone();
            Box::pin(async move { Ok(projection) })
        }));
        let tools = build(&tool_map(vec![tool]));

        let projected = project_output(&tools["screenshot"], json!({"ok": true})).await;

        assert_eq!(
            projected,
            ToolResultOutput::Content {
                value: vec![
                    adam_protocol::ToolResultContentPart::Text {
                        text: "Screenshot:".into(),
                        provider_options: None
                    },
                    adam_protocol::ToolResultContentPart::FileData {
                        data: pixel.into(),
                        media_type: "image/png".into(),
                        filename: Some("pixel.png".into()),
                        provider_options: None
                    },
                ]
            }
        );
    }

    #[tokio::test]
    async fn passes_valid_text_to_model_output_values_through() {
        let mut tool = value_tool("report", json!({"ok": true}));
        tool.to_model_output = Some(Arc::new(|_output| {
            Box::pin(async move {
                Ok(serde_json::to_value(ToolModelOutput::text("visible")).expect("serializes"))
            })
        }));
        let tools = build(&tool_map(vec![tool]));

        assert_eq!(
            project_output(&tools["report"], json!({"ok": true})).await,
            ToolResultOutput::Text {
                value: "visible".into()
            }
        );
    }

    // --- tool-level approval override ---

    #[tokio::test]
    async fn normalizes_loose_approval_results() {
        let mut dangerous = value_tool("dangerous", json!("ok"));
        dangerous.approval = Some(approval_policy(|_| ApprovalStatus::UserApproval));
        let mut safe = value_tool("safe", json!("ok"));
        safe.approval = Some(approval_policy(|_| ApprovalStatus::NotApplicable));
        let tools = build(&tool_map(vec![dangerous, safe]));

        assert_eq!(
            resolve_approval(&tools, "dangerous", json!({}), None, None).await,
            Some(ApprovalStatus::UserApproval)
        );
        assert_eq!(
            resolve_approval(&tools, "safe", json!({}), None, None).await,
            Some(ApprovalStatus::NotApplicable)
        );
    }

    #[tokio::test]
    async fn preserves_structured_approval_statuses() {
        let mut tool = value_tool("delete_account", json!("ok"));
        tool.approval = Some(approval_policy(|_| ApprovalStatus::Denied {
            reason: Some("Account is protected.".into()),
        }));
        let tools = build(&tool_map(vec![tool]));

        assert_eq!(
            resolve_approval(&tools, "delete_account", json!({}), None, None).await,
            Some(ApprovalStatus::Denied {
                reason: Some("Account is protected.".into())
            })
        );
    }

    async fn resolve_bash_approval(
        approval: Approval,
        approved_tools: HashSet<String>,
    ) -> Option<ApprovalStatus> {
        let mut tool = value_tool("bash", json!("ok"));
        tool.approval = Some(approval);
        let tools = build_with(&tool_map(vec![tool]), None, &approved_tools, None);
        resolve_approval(&tools, "bash", json!({}), None, None).await
    }

    #[tokio::test]
    async fn always_requires_approval() {
        assert_eq!(
            resolve_bash_approval(adam_model::always(), HashSet::new()).await,
            Some(ApprovalStatus::UserApproval)
        );
    }

    #[tokio::test]
    async fn never_skips_approval() {
        assert_eq!(
            resolve_bash_approval(adam_model::never(), HashSet::new()).await,
            Some(ApprovalStatus::NotApplicable)
        );
    }

    #[tokio::test]
    async fn once_requires_approval_when_the_tool_is_not_yet_approved() {
        assert_eq!(
            resolve_bash_approval(adam_model::once(), HashSet::new()).await,
            Some(ApprovalStatus::UserApproval)
        );
    }

    #[tokio::test]
    async fn once_does_not_reuse_a_legacy_name_grant_without_policy_provenance() {
        assert_eq!(
            resolve_bash_approval(adam_model::once(), HashSet::from(["bash".to_string()])).await,
            Some(ApprovalStatus::UserApproval)
        );
    }

    /// eve's "approval survives the authorization park so an auth+approval tool is not approved
    /// twice" (`harness/input-requests.test.ts`). A tool requiring both approval and auth is
    /// approved first, then its execute parks for sign-in. On resume the step re-runs and the
    /// toolset is rebuilt from its policy-issued scoped memory; recorded approval survives on
    /// session.state across the park, so approval returns `Approved` and the user is never
    /// asked to approve a second time.
    #[tokio::test]
    async fn approval_survives_the_authorization_park_so_an_auth_and_approval_tool_is_not_approved_twice()
     {
        let request = InputRequest {
            action: ToolCallActionRequest {
                parent_call_id: None,
                call_id: "approval-call".into(),
                input: object(json!({})),
                kind: Default::default(),
                tool_name: "linear_whoami".into(),
            },
            allow_freeform: Some(false),
            display: Some(InputDisplay::Confirmation),
            kind: InputRequestKind::ToolApproval,
            options: Some(vec![
                InputOption {
                    description: None,
                    id: "approve".into(),
                    label: "Yes".into(),
                    style: None,
                },
                InputOption {
                    description: None,
                    id: "cancel".into(),
                    label: "No".into(),
                    style: None,
                },
            ]),
            prompt: "Approve tool call: linear_whoami".into(),
            request_id: "approval-1".into(),
        };
        let response_message = ModelMessage::Assistant {
            content: AssistantMessageContent::Parts(vec![
                AssistantContentPart::ToolCall {
                    tool_call_id: "approval-call".into(),
                    tool_name: "linear_whoami".into(),
                    input: json!({}),
                    provider_executed: None,
                    provider_options: None,
                },
                AssistantContentPart::ToolApprovalRequest {
                    approval_id: "approval-1".into(),
                    tool_call_id: "approval-call".into(),
                    is_automatic: None,
                },
            ]),
            provider_options: None,
        };
        let session = scoped(session_scope(default_session()), async {
            let mut whoami = value_tool("linear_whoami", json!({"ok":true}));
            whoami.approval = Some(adam_model::once());
            let initial = build(&tool_map(vec![whoami]));
            assert_eq!(
                resolve_tool_approval(&initial, "linear_whoami", "approval-call", &json!({}), None)
                    .await
                    .unwrap(),
                Some(ApprovalStatus::UserApproval)
            );
            append_pending_input_batch(
                &HarnessSession::default(),
                None,
                None,
                vec![request],
                None,
                vec![response_message],
            )
        })
        .await;

        let step_input = StepInput {
            input_responses: Some(vec![InputResponse {
                request_id: "approval-1".into(),
                option_id: Some("approve".into()),
                text: None,
            }]),
            ..Default::default()
        };
        let result =
            resolve_pending_input(false, None, None, None, false, &session, Some(&step_input))
                .expect("resolves");
        assert_eq!(result.outcome, ResolutionOutcome::Resolved);

        // The resume-after-sign-in step rebuilds the toolset from the persisted approvals.
        // once() must not re-request approval for the now-approved tool.
        let mut whoami = value_tool("linear_whoami", json!({"ok": true}));
        whoami.approval = Some(adam_model::once());
        let tools = build_tool_set_from_definitions_with_memory(
            &get_approved_tools(&result.session, None),
            &create_background_tool_call_batch(),
            None,
            None,
            &[whoami],
            Some(&crate::approval_memory::approval_memory(&result.session)),
        )
        .unwrap();

        assert_eq!(
            resolve_approval(&tools, "linear_whoami", json!({}), None, None).await,
            Some(ApprovalStatus::Approved { reason: None })
        );
    }

    #[tokio::test]
    async fn once_keeps_authored_input_approval_keys_independent() {
        scoped(session_scope(default_session()), async {
            let mut tool = value_tool("delete", json!("ok"));
            tool.approval = Some(adam_model::once());
            tool.approval_key = Some(Arc::new(|input| {
                Ok(input["workspace"].as_str().unwrap().to_string())
            }));
            let first = build(&tool_map(vec![tool.clone()]));
            let input = json!({"workspace":"one"});
            assert_eq!(
                resolve_tool_approval(&first, "delete", "call-one", &input, None)
                    .await
                    .unwrap(),
                Some(ApprovalStatus::UserApproval)
            );
            let request: InputRequest = serde_json::from_value(json!({
                "action":{"kind":"tool-call","callId":"call-one","toolName":"delete","input":input},
                "kind":"tool-approval","prompt":"Delete?","requestId":"approval-one",
            }))
            .unwrap();
            let parked = append_pending_input_batch(
                &HarnessSession::default(),
                None,
                None,
                vec![request],
                None,
                vec![],
            );
            let response = StepInput {
                input_responses: Some(vec![InputResponse {
                    request_id: "approval-one".into(),
                    option_id: Some("approve".into()),
                    text: None,
                }]),
                ..Default::default()
            };
            let resolved =
                resolve_pending_input(false, None, None, None, false, &parked, Some(&response))
                    .unwrap();
            let memory = crate::approval_memory::approval_memory(&resolved.session);
            let rebuilt = build_tool_set_from_definitions_with_memory(
                &HashSet::new(),
                &create_background_tool_call_batch(),
                None,
                None,
                &[tool],
                Some(&memory),
            )
            .unwrap();
            assert_eq!(
                resolve_tool_approval(&rebuilt, "delete", "same-workspace", &input, None)
                    .await
                    .unwrap(),
                Some(ApprovalStatus::Approved { reason: None })
            );
            assert_eq!(
                resolve_tool_approval(
                    &rebuilt,
                    "delete",
                    "other-workspace",
                    &json!({"workspace":"two"}),
                    None
                )
                .await
                .unwrap(),
                Some(ApprovalStatus::UserApproval)
            );
        })
        .await;
    }

    #[tokio::test]
    async fn a_tool_without_approval_stays_unset_when_another_tool_has_an_override() {
        let mut bash = value_tool("bash", json!("ok"));
        bash.approval = Some(adam_model::always());
        let tools = build(&tool_map(vec![bash, value_tool("write_file", json!("ok"))]));

        assert_eq!(
            resolve_approval(&tools, "bash", json!({}), None, None).await,
            Some(ApprovalStatus::UserApproval)
        );
        assert_eq!(
            resolve_approval(&tools, "write_file", json!({}), None, None).await,
            None
        );
    }

    #[tokio::test]
    async fn passes_tool_input_into_approval() {
        let captured: Arc<Mutex<Option<JsonValue>>> = Arc::new(Mutex::new(None));
        let sink = captured.clone();
        let mut tool = value_tool("vercel__list_projects", json!("ok"));
        tool.approval = Some(approval_policy(move |ctx| {
            *sink.lock() = ctx.tool_input.clone();
            ApprovalStatus::UserApproval
        }));
        let tools = build(&tool_map(vec![tool]));
        let tool_input = json!({"teamId": "team_abc", "limit": 20});

        resolve_approval(
            &tools,
            "vercel__list_projects",
            tool_input.clone(),
            None,
            None,
        )
        .await;

        assert_eq!(captured.lock().clone(), Some(tool_input));
    }

    #[tokio::test]
    async fn passes_the_call_id_into_approval() {
        let captured: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
        let sink = captured.clone();
        let mut tool = value_tool("vercel__list_projects", json!("ok"));
        tool.approval = Some(approval_policy(move |ctx| {
            *sink.lock() = Some(ctx.call_id.clone());
            ApprovalStatus::UserApproval
        }));
        let tools = build(&tool_map(vec![tool]));

        resolve_approval(&tools, "vercel__list_projects", json!({}), None, None).await;

        assert_eq!(captured.lock().as_deref(), Some("call_1"));
    }

    #[tokio::test]
    async fn passes_cancellation_into_approval() {
        let captured: Arc<Mutex<Option<bool>>> = Arc::new(Mutex::new(None));
        let sink = captured.clone();
        let mut tool = value_tool("deploy", json!("ok"));
        tool.approval = Some(approval_policy(move |ctx| {
            *sink.lock() = Some(ctx.abort.is_cancelled());
            ApprovalStatus::UserApproval
        }));
        let tools = build(&tool_map(vec![tool]));
        let abort = CancelToken::default();
        abort.cancel();

        resolve_approval(&tools, "deploy", json!({}), None, Some(abort)).await;

        assert_eq!(*captured.lock(), Some(true));
    }

    #[tokio::test]
    async fn passes_the_active_caller_and_session_context_into_approval() {
        let captured: Arc<Mutex<Option<adam_definitions::context::SessionInfo>>> =
            Arc::new(Mutex::new(None));
        let sink = captured.clone();
        let mut tool = value_tool("delete_project", json!("ok"));
        tool.approval = Some(approval_policy(move |ctx| {
            let info = ctx.session.session().clone();
            *sink.lock() = Some(info.clone());
            let tenant = info
                .auth
                .current
                .as_ref()
                .and_then(|auth| auth.attributes.get("tenant"));
            if tenant == Some(&AuthAttributeValue::One("tenant_abc".into())) {
                ApprovalStatus::UserApproval
            } else {
                ApprovalStatus::Denied { reason: None }
            }
        }));
        let tools = build(&tool_map(vec![tool]));
        let principal = |id: &str| SessionAuthContext {
            attributes: BTreeMap::from([(
                "tenant".to_string(),
                AuthAttributeValue::One("tenant_abc".into()),
            )]),
            authenticator: "jwt".into(),
            issuer: None,
            principal_id: id.into(),
            principal_type: "user".into(),
            subject: None,
        };
        let session = Session {
            auth: SessionAuth {
                current: Some(principal("user_current")),
                initiator: Some(principal("user_initiator")),
            },
            parent: Some(SessionParent {
                call_id: "call_parent".into(),
                root_session_id: "session_root".into(),
                session_id: "session_parent".into(),
                turn: SessionTurn {
                    id: "turn_parent".into(),
                    sequence: 1,
                },
            }),
            session_id: "session_current".into(),
            turn: SessionTurn {
                id: "turn_current".into(),
                sequence: 2,
            },
        };

        assert_eq!(
            resolve_approval(
                &tools,
                "delete_project",
                json!({}),
                Some(session.clone()),
                None
            )
            .await,
            Some(ApprovalStatus::UserApproval)
        );

        let captured = captured.lock().clone().expect("a session");
        assert_eq!(captured.id, "session_current");
        assert_eq!(captured.auth, session.auth);
        assert_eq!(captured.parent, session.parent);
        assert_eq!(captured.turn, session.turn);
        assert_eq!(
            captured
                .auth
                .current
                .as_ref()
                .map(|a| a.principal_id.as_str()),
            Some("user_current")
        );
    }

    #[tokio::test]
    async fn uses_the_active_principal_for_schedule_approval() {
        let human = SessionAuthContext {
            attributes: BTreeMap::new(),
            authenticator: "test".into(),
            issuer: None,
            principal_id: "eve:app".into(),
            principal_type: "user".into(),
            subject: None,
        };
        let mut tool = value_tool("refund", json!("ok"));
        tool.approval = Some(approval_policy(|ctx| {
            let auth = ctx.session.session().auth.current.clone();
            let schedule = &*adam_channel::schedule_auth::SCHEDULE_APP_AUTH;
            match auth {
                Some(auth)
                    if auth.authenticator == schedule.authenticator
                        && auth.principal_id == schedule.principal_id
                        && auth.principal_type == schedule.principal_type =>
                {
                    ApprovalStatus::NotApplicable
                }
                _ => ApprovalStatus::UserApproval,
            }
        }));
        let tools = build(&tool_map(vec![tool]));
        let schedule_auth = adam_channel::schedule_auth::SCHEDULE_APP_AUTH.clone();
        let schedule_session = Session {
            auth: SessionAuth {
                current: Some(schedule_auth.clone()),
                initiator: Some(schedule_auth.clone()),
            },
            parent: None,
            session_id: "schedule-session".into(),
            turn: SessionTurn {
                id: "schedule-turn".into(),
                sequence: 0,
            },
        };
        let human_resumed_session = Session {
            auth: SessionAuth {
                current: Some(human),
                initiator: Some(schedule_auth),
            },
            parent: None,
            session_id: "schedule-session".into(),
            turn: SessionTurn {
                id: "human-turn".into(),
                sequence: 1,
            },
        };

        assert_eq!(
            resolve_approval(&tools, "refund", json!({}), Some(schedule_session), None).await,
            Some(ApprovalStatus::NotApplicable)
        );
        assert_eq!(
            resolve_approval(
                &tools,
                "refund",
                json!({}),
                Some(human_resumed_session),
                None
            )
            .await,
            Some(ApprovalStatus::UserApproval)
        );
    }

    #[tokio::test]
    async fn input_aware_approval_does_not_receive_an_unproven_legacy_compound_grant() {
        let mut tool = value_tool("vercel__list_projects", json!("ok"));
        tool.approval = Some(approval_policy(|ctx| {
            if ctx.approved_tools.contains(&ctx.tool_name) {
                return ApprovalStatus::NotApplicable;
            }
            let team = ctx
                .tool_input
                .as_ref()
                .and_then(|input| input.get("teamId"))
                .and_then(JsonValue::as_str);
            match team {
                None => ApprovalStatus::UserApproval,
                Some(team)
                    if ctx
                        .approved_tools
                        .contains(&format!("{}:{team}", ctx.tool_name)) =>
                {
                    ApprovalStatus::NotApplicable
                }
                Some(_) => ApprovalStatus::UserApproval,
            }
        }));
        let tools = build_with(
            &tool_map(vec![tool]),
            None,
            &HashSet::from(["vercel__list_projects:team_abc".to_string()]),
            None,
        );

        assert_eq!(
            resolve_approval(
                &tools,
                "vercel__list_projects",
                json!({"teamId": "team_abc", "limit": 10}),
                None,
                None
            )
            .await,
            Some(ApprovalStatus::UserApproval)
        );
        assert_eq!(
            resolve_approval(
                &tools,
                "vercel__list_projects",
                json!({"teamId": "team_xyz", "limit": 10}),
                None,
                None
            )
            .await,
            Some(ApprovalStatus::UserApproval)
        );
    }
}
