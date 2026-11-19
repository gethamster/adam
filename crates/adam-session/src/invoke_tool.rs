//! One model-free authored invocation, owned by its exact compiled route and fresh context.
use adam_channel::invoke_tool::{
    AuthoredToolRouteOwner, InvokeToolFailureCode, InvokeToolOptions, InvokeToolRejection,
    InvokeToolResult,
};
use adam_context::keys::{
    AUTH_KEY, INITIATOR_AUTH_KEY, PARENT_TRACE_CONTEXT_KEY, SANDBOX_KEY, SESSION_ID_KEY,
    SESSION_KEY, Session,
};
use adam_context::sandbox_access::SandboxAccess;
use adam_context::{ContextContainer, ContextReaderExt, SharedContext, scoped, share};
use adam_definitions::context::{CancelToken, SessionInfo};
use adam_definitions::sandbox::{SandboxBackendSessionState, SandboxDeleteOptions, SandboxSession};
use adam_definitions::skill::{SkillFile, SkillHandle};
use adam_definitions::tool::{ToolError, ToolOutcome};
use adam_definitions::{BoxError, BoxFuture};
use adam_protocol::{JsonValue, SessionAuth, SessionTurn, ToolResultOutput};
use adam_runtime::compiled_agent_cache::CompiledRuntimeAgentBundle;
use adam_runtime::runtime_context_keys::BUNDLE_KEY;
use futures::StreamExt;
use std::sync::{Arc, Mutex};

fn invalid(message: impl Into<String>) -> InvokeToolResult {
    InvokeToolResult::Failed {
        code: InvokeToolFailureCode::InvalidInput,
        message: message.into(),
        error_id: None,
    }
}
fn cancelled() -> InvokeToolResult {
    InvokeToolResult::Failed {
        code: InvokeToolFailureCode::Internal,
        message: "The tool call was cancelled.".into(),
        error_id: None,
    }
}
fn failed(tool: &str, phase: &str) -> InvokeToolResult {
    let id = adam_protocol::ulid::create_ulid();
    tracing::error!(error_id=%id,tool_name=tool,phase,"Standalone authored tool failed");
    InvokeToolResult::Failed {
        code: InvokeToolFailureCode::Internal,
        message: format!("Tool \"{tool}\" failed: {phase}."),
        error_id: Some(id),
    }
}

#[allow(
    clippy::disallowed_methods,
    reason = "the retained standalone call actor runs outside durable workflow bodies"
)]
pub async fn invoke(
    bundle: Arc<CompiledRuntimeAgentBundle>,
    owner: AuthoredToolRouteOwner,
    name: String,
    input: JsonValue,
    mut options: InvokeToolOptions,
) -> Result<InvokeToolResult, BoxError> {
    if options.abort.is_cancelled() {
        return Ok(cancelled());
    }
    let node = adam_runtime::authored_tools::route_node(&bundle, &owner)?;
    let Some(registered) = node
        .tool_registry
        .tools_by_name
        .get(&name)
        .filter(|registered| adam_runtime::authored_tools::is_invocable(&registered.definition))
    else {
        return Ok(invalid(format!(
            "Tool \"{name}\" is not an invocable static authored tool."
        )));
    };
    if !input.is_object() {
        return Ok(invalid("Tool arguments must be a JSON object."));
    }
    let schema = registered
        .definition
        .compiled
        .input_schema
        .clone()
        .unwrap_or_default();
    match adam_harness::execute_tool::validate_standalone_tool_input_schema(&name, &schema, &input)
    {
        Ok(None) => {}
        Ok(Some(message)) => return Ok(invalid(message)),
        Err(_) => return Ok(invalid("The compiled tool input schema is invalid.")),
    }
    let turn_agent = node.turn_agent();
    let Some(mut definition) =
        crate::node_step::create_node_harness_tools(&node, &turn_agent).remove(&name)
    else {
        return Ok(invalid("The compiled authored executor is unavailable."));
    };
    definition.input_schema = schema;
    let Some(execute) = definition.execute.clone() else {
        return Ok(invalid("The compiled tool has no direct executor."));
    };
    let scoped_bundle = Arc::new(CompiledRuntimeAgentBundle {
        adapter_registry: bundle.adapter_registry.clone(),
        compiled_artifacts_source: bundle.compiled_artifacts_source.clone(),
        graph: bundle.graph.clone(),
        module_map: bundle.module_map.clone(),
        node_id: Some(node.node_id.clone()),
        node: node.clone(),
    });
    let call_id = format!("call_{}", adam_protocol::ulid::create_ulid());
    let session_id = format!("call_session_{}", adam_protocol::ulid::create_ulid());
    let stop = CancelToken::new();
    options.abort = CancelToken::any([options.abort, stop.clone()]);
    let mut container = ContextContainer::new();
    // Only native trace inheritance crosses this boundary; no parent authored state, consent,
    // sandbox, pending batch, workflow owner or caller keys are copied.
    if let Some(parent) = adam_context::current_context()
        .and_then(|ctx| ctx.lock().get(&PARENT_TRACE_CONTEXT_KEY).cloned())
    {
        container.set(&PARENT_TRACE_CONTEXT_KEY, parent);
    }
    if let Some(parent) = &options.trace_parent {
        let inherited = container.get(&PARENT_TRACE_CONTEXT_KEY).cloned();
        container.set(
            &PARENT_TRACE_CONTEXT_KEY,
            adam_protocol::SessionTraceContext {
                span_id: parent.span_id.clone(),
                trace_flags: parent.trace_flags,
                trace_id: parent.trace_id.clone(),
                decision: inherited.as_ref().and_then(|p| p.decision),
                forwarded_trace_policy: inherited.and_then(|p| p.forwarded_trace_policy),
            },
        );
    }
    let auth = SessionAuth {
        current: Some(options.auth.clone()),
        initiator: options
            .initiator
            .clone()
            .unwrap_or_else(|| Some(options.auth.clone())),
    };
    container.set(&AUTH_KEY, auth.current.clone());
    container.set(&INITIATOR_AUTH_KEY, auth.initiator.clone());
    container.set(&SESSION_ID_KEY, session_id.clone());
    container.set(&BUNDLE_KEY, scoped_bundle.clone());
    if let Some(adapter) = node
        .channels
        .iter()
        .find(|route| owner.matches(route))
        .and_then(|route| route.adapter.clone())
    {
        crate::channel_context::set_channel_context_named(
            &mut container,
            adapter,
            Some(&owner.channel_name),
        );
    }
    container.set_virtual_context(
        &SESSION_KEY,
        Session {
            auth: auth.clone(),
            parent: None,
            session_id: session_id.clone(),
            turn: SessionTurn {
                id: call_id.clone(),
                sequence: 0,
            },
        },
    );
    container.set(
        &adam_harness::authorization::AUTHORIZATION_HOOK_KEY,
        format!("invoke-tool:{call_id}"),
    );
    if let Some(installer) = crate::session::instrumentation::session_instrumentation_installer() {
        installer.initialize_session(&turn_agent.id, &mut container);
    } else {
        crate::session::instrumentation::initialize_untraced_session(&mut container);
    }
    let context = share(container);
    let session = adam_harness::types::HarnessSession {
        session_id: session_id.clone(),
        ..Default::default()
    };
    let access = crate::sandbox_provider::standalone_sandbox_access(
        &scoped_bundle,
        &context,
        &session,
        SessionInfo {
            id: session_id.clone(),
            auth,
            turn: SessionTurn {
                id: call_id.clone(),
                sequence: 0,
            },
            parent: None,
        },
    )?;
    let sandbox = access.map(|base| {
        Arc::new(CallSandbox {
            base,
            state: Arc::new(AccessState::default()),
        })
    });
    if let Some(access) = &sandbox {
        context
            .lock()
            .set_virtual_context(&SANDBOX_KEY, access.clone() as Arc<dyn SandboxAccess>);
    }
    let registry = Arc::new(adam_connections::ConnectionRegistry::new(
        node.agent
            .connections
            .iter()
            .map(crate::connection_provider::to_resolved_connection)
            .collect(),
    ));
    crate::connection_provider::install_connection_context(&mut context.lock(), &registry);
    adam_connections::scoped_authorization::install_standalone_authorization(&mut context.lock());
    let observer = crate::session::instrumentation::session_instrumentation_installer().and_then(
        |installer| {
            installer.bind_standalone_tool(
                crate::session::instrumentation::BindStandaloneToolInput {
                    ctx: &context,
                    agent_name: &turn_agent.id,
                    session_id: &session_id,
                    call_id: &call_id,
                    tool_name: &name,
                },
            )
        },
    );
    let runtime_session = adam_runtime::runtime_session::get_active_runtime_session();
    let (tx, rx) = tokio::sync::oneshot::channel();
    let wait = CancelWaiter(stop);
    // The retained single-call task owns cleanup even if the HTTP waiter disappears. This is
    // not a workflow/agent dispatch and has no durable approval or model-attempt identity.
    tokio::spawn(async move {
        let scope = context.clone();
        let result = adam_runtime::runtime_session::with_runtime_session(
            runtime_session,
            scoped(scope, async move {
                let result = run_admitted(
                    &name,
                    input,
                    definition,
                    execute,
                    &call_id,
                    &options,
                    observer.as_ref(),
                )
                .await;
                registry.dispose().await;
                let cleanup = match sandbox {
                    Some(sandbox) => sandbox.close().await,
                    None => Ok(()),
                };
                if let Some(observer) = observer {
                    observer.finish().await;
                }
                if cleanup.is_err() {
                    failed(&name, "sandbox cleanup could not be verified")
                } else {
                    result
                }
            }),
        )
        .await;
        let _ = tx.send(result);
    });
    let result = rx
        .await
        .map_err(|_| "The standalone tool call could not complete.")?;
    drop(wait);
    Ok(result)
}

struct CancelWaiter(CancelToken);
impl Drop for CancelWaiter {
    fn drop(&mut self) {
        self.0.cancel();
    }
}

async fn run_admitted(
    name: &str,
    input: JsonValue,
    definition: adam_harness::execute_tool::HarnessToolDefinition,
    execute: adam_harness::execute_tool::HarnessExecuteFn,
    call_id: &str,
    options: &InvokeToolOptions,
    observer: Option<&Arc<dyn crate::session::instrumentation::StandaloneToolInstrumentation>>,
) -> InvokeToolResult {
    if options.abort.is_cancelled() {
        return cancelled();
    }
    let map: adam_harness::types::HarnessToolMap =
        [(name.to_owned(), definition)].into_iter().collect();
    let batch = adam_harness::background_tools::BackgroundToolCallBatch::default();
    let tools = match adam_harness::tools::build_tool_set_from_definitions(
        &std::collections::HashSet::new(),
        &batch,
        None,
        None,
        &map.into_values().collect::<Vec<_>>(),
    ) {
        Ok(tools) => tools,
        Err(_) => return failed(name, "tool preparation"),
    };
    let status = tokio::select! {biased;_=options.abort.cancelled()=>return cancelled(),status=adam_harness::tools::resolve_tool_approval(&tools,name,call_id,&input,Some(options.abort.clone()))=>status};
    match status {
        Err(_) => return failed(name, "approval policy"),
        Ok(Some(adam_definitions::approval::ApprovalStatus::Denied { reason })) => {
            return InvokeToolResult::Rejected(InvokeToolRejection::Denied {
                reason: reason.unwrap_or_else(|| "The approval policy denied this call.".into()),
            });
        }
        Ok(Some(
            adam_definitions::approval::ApprovalStatus::UserApproval
            | adam_definitions::approval::ApprovalStatus::UserApprovalWithMemory(_),
        )) => return InvokeToolResult::Rejected(InvokeToolRejection::ApprovalRequired),
        Ok(
            None
            | Some(
                adam_definitions::approval::ApprovalStatus::NotApplicable
                | adam_definitions::approval::ApprovalStatus::Approved { .. },
            ),
        ) => {}
    }
    if options.abort.is_cancelled() {
        return cancelled();
    }
    let future = execute(
        input.clone(),
        adam_harness::execute_tool::ToolExecuteOptions {
            tool_call_id: call_id.into(),
            abort: options.abort.clone(),
            completion_lease: None,
            messages: Vec::new(),
        },
    );
    let execute: BoxFuture<'static, Result<ToolOutcome, ToolError>> = Box::pin(async move {
        match future.await? {
            ToolOutcome::Stream(mut stream) => {
                let mut last = JsonValue::Null;
                while let Some(value) = stream.next().await {
                    last = value?;
                }
                Ok(ToolOutcome::Value(last))
            }
            other => Ok(other),
        }
    });
    let execute = match observer {
        Some(observer) => observer.execute(input, execute),
        None => execute,
    };
    let outcome = tokio::select! {biased;_=options.abort.cancelled()=>return cancelled(),outcome=execute=>outcome};
    let output = match outcome {
        Ok(ToolOutcome::Authorization(signal)) => {
            return InvokeToolResult::Rejected(InvokeToolRejection::AuthorizationRequired {
                connections: signal
                    .challenges
                    .into_iter()
                    .map(|challenge| challenge.name)
                    .collect(),
            });
        }
        Err(ToolError::Authorization(
            adam_definitions::connection::ConnectionAuthError::Required(required),
        )) => {
            return InvokeToolResult::Rejected(InvokeToolRejection::AuthorizationRequired {
                connections: vec![required.connection_name],
            });
        }
        Ok(ToolOutcome::Value(value)) => value,
        Ok(ToolOutcome::Stream(_)) => unreachable!("single execution stream is collected"),
        Err(_) => return failed(name, "execution"),
    };
    let output = adam_harness::tool_model_output::normalize_tool_json_output(
        adam_harness::tool_output_serialization::ToolOutputSerializationBoundary::Execute,
        Some(output),
        Some(call_id),
        name,
    );
    let projection = tools
        .get(name)
        .and_then(|tool| tool.to_model_output.clone());
    let model_output = match projection {
        Some(project) => match project(output.clone(), Some(call_id.into())).await {
            Ok(value) => value,
            Err(_) => return failed(name, "model output projection"),
        },
        None => ToolResultOutput::Json {
            value: output.clone(),
        },
    };
    InvokeToolResult::Completed {
        output,
        model_output,
    }
}

#[derive(Default)]
struct AccessState {
    state: Mutex<AccessAdmission>,
    changed: tokio::sync::Notify,
}
#[derive(Default)]
struct AccessAdmission {
    closed: bool,
    requested: bool,
    pending: usize,
}
impl AccessState {
    fn admit(self: &Arc<Self>) -> Result<AccessAdmissionGuard, BoxError> {
        let mut state = self
            .state
            .lock()
            .expect("standalone sandbox admission mutex");
        if state.closed {
            return Err("The standalone tool call ended.".into());
        }
        state.requested = true;
        state.pending += 1;
        Ok(AccessAdmissionGuard(self.clone()))
    }
    async fn close(&self) -> bool {
        let requested = {
            let mut state = self
                .state
                .lock()
                .expect("standalone sandbox admission mutex");
            state.closed = true;
            state.requested
        };
        loop {
            let changed = self.changed.notified();
            if self
                .state
                .lock()
                .expect("standalone sandbox admission mutex")
                .pending
                == 0
            {
                return requested;
            }
            changed.await;
        }
    }
}
struct AccessAdmissionGuard(Arc<AccessState>);
impl Drop for AccessAdmissionGuard {
    fn drop(&mut self) {
        self.0
            .state
            .lock()
            .expect("standalone sandbox admission mutex")
            .pending -= 1;
        self.0.changed.notify_one();
    }
}
struct CallSandbox {
    base: Arc<dyn SandboxAccess>,
    state: Arc<AccessState>,
}
impl CallSandbox {
    async fn close(&self) -> Result<(), BoxError> {
        if self.state.close().await {
            self.base.delete(SandboxDeleteOptions::default()).await?;
        }
        Ok(())
    }
}
impl SandboxAccess for CallSandbox {
    fn capture_state(&self) -> BoxFuture<'_, Result<SandboxBackendSessionState, BoxError>> {
        Box::pin(async { Err("A standalone sandbox has no durable reconnect authority.".into()) })
    }
    fn get(&self) -> BoxFuture<'_, Result<Option<Arc<dyn SandboxSession>>, BoxError>> {
        Box::pin(async move {
            let _admission = self.state.admit()?;
            self.base.get().await
        })
    }
    fn supports_delete(&self) -> bool {
        false
    }
    fn delete(&self, _options: SandboxDeleteOptions) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async { Err("The standalone call owns sandbox cleanup.".into()) })
    }
    fn stop(&self) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async { Err("The standalone call owns sandbox cleanup.".into()) })
    }
    fn skill_handle(&self, name: &str) -> Box<dyn SkillHandle> {
        Box::new(CallSkill {
            base: self.base.skill_handle(name),
            state: self.state.clone(),
        })
    }
}
struct CallSkill {
    base: Box<dyn SkillHandle>,
    state: Arc<AccessState>,
}
impl SkillHandle for CallSkill {
    fn name(&self) -> &str {
        self.base.name()
    }
    fn file(&self, path: &str) -> Box<dyn SkillFile> {
        Box::new(CallFile {
            base: self.base.file(path),
            state: self.state.clone(),
        })
    }
}
struct CallFile {
    base: Box<dyn SkillFile>,
    state: Arc<AccessState>,
}
impl SkillFile for CallFile {
    fn bytes(&self) -> BoxFuture<'_, Result<Vec<u8>, BoxError>> {
        Box::pin(async move {
            let _admission = self.state.admit()?;
            self.base.bytes().await
        })
    }
    fn text(&self) -> BoxFuture<'_, Result<String, BoxError>> {
        Box::pin(async move {
            let _admission = self.state.admit()?;
            self.base.text().await
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[derive(Default)]
    struct Access {
        opens: AtomicUsize,
        deletes: AtomicUsize,
        entered: tokio::sync::Notify,
        release: tokio::sync::Notify,
    }
    impl SandboxAccess for Access {
        fn capture_state(&self) -> BoxFuture<'_, Result<SandboxBackendSessionState, BoxError>> {
            Box::pin(async { Err("not reconnectable".into()) })
        }
        fn get(&self) -> BoxFuture<'_, Result<Option<Arc<dyn SandboxSession>>, BoxError>> {
            Box::pin(async move {
                self.opens.fetch_add(1, Ordering::SeqCst);
                self.entered.notify_one();
                self.release.notified().await;
                Ok(None)
            })
        }
        fn supports_delete(&self) -> bool {
            true
        }
        fn delete(&self, _: SandboxDeleteOptions) -> BoxFuture<'_, Result<(), BoxError>> {
            Box::pin(async move {
                self.deletes.fetch_add(1, Ordering::SeqCst);
                Ok(())
            })
        }
        fn stop(&self) -> BoxFuture<'_, Result<(), BoxError>> {
            Box::pin(async { Err("not owned by authored code".into()) })
        }
        fn skill_handle(&self, _: &str) -> Box<dyn SkillHandle> {
            panic!("these controls do not request a skill")
        }
    }
    fn access(base: Arc<Access>) -> Arc<CallSandbox> {
        Arc::new(CallSandbox {
            base,
            state: Arc::new(AccessState::default()),
        })
    }

    #[tokio::test]
    async fn unused_standalone_sandbox_does_not_open_for_cleanup() {
        let base = Arc::new(Access::default());
        let scope = access(base.clone());
        scope.close().await.unwrap();
        assert_eq!(base.opens.load(Ordering::SeqCst), 0);
        assert_eq!(base.deletes.load(Ordering::SeqCst), 0);
        assert!(scope.get().await.is_err());
        assert_eq!(base.opens.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn standalone_cleanup_waits_for_admitted_late_open_and_rejects_new_admission() {
        let base = Arc::new(Access::default());
        let scope = access(base.clone());
        let opening = scope.get();
        tokio::pin!(opening);
        tokio::select! {
            biased;
            result = &mut opening => panic!("open unexpectedly finished: {}", result.is_ok()),
            _ = base.entered.notified() => {}
        }
        let closing = scope.close();
        tokio::pin!(closing);
        assert!(futures::poll!(&mut closing).is_pending());
        assert!(scope.get().await.is_err());
        assert_eq!(base.opens.load(Ordering::SeqCst), 1);
        assert_eq!(base.deletes.load(Ordering::SeqCst), 0);
        base.release.notify_one();
        assert!(opening.await.unwrap().is_none());
        closing.await.unwrap();
        assert_eq!(base.deletes.load(Ordering::SeqCst), 1);
        assert!(scope.get().await.is_err());
    }

    #[tokio::test]
    async fn dropping_an_admitted_open_releases_cleanup_without_later_reopening() {
        let base = Arc::new(Access::default());
        let scope = access(base.clone());
        {
            let opening = scope.get();
            tokio::pin!(opening);
            tokio::select! {
                biased;
                result = &mut opening => panic!("open unexpectedly finished: {}", result.is_ok()),
                _ = base.entered.notified() => {}
            }
        }
        scope.close().await.unwrap();
        assert_eq!(base.deletes.load(Ordering::SeqCst), 1);
        assert!(scope.get().await.is_err());
    }

    #[tokio::test]
    async fn standalone_scopes_do_not_close_each_others_admission() {
        let a = access(Arc::new(Access::default()));
        let b_base = Arc::new(Access::default());
        let b = access(b_base.clone());
        a.close().await.unwrap();
        b_base.release.notify_one();
        assert!(b.get().await.unwrap().is_none());
        b.close().await.unwrap();
        assert_eq!(b_base.opens.load(Ordering::SeqCst), 1);
        assert_eq!(b_base.deletes.load(Ordering::SeqCst), 1);
    }

    struct File(Arc<AtomicUsize>);
    impl SkillFile for File {
        fn bytes(&self) -> BoxFuture<'_, Result<Vec<u8>, BoxError>> {
            Box::pin(async move {
                self.0.fetch_add(1, Ordering::SeqCst);
                Ok(vec![42])
            })
        }
        fn text(&self) -> BoxFuture<'_, Result<String, BoxError>> {
            Box::pin(async move {
                self.0.fetch_add(1, Ordering::SeqCst);
                Ok("skill".into())
            })
        }
    }

    #[tokio::test]
    async fn retained_skill_file_cannot_open_a_sandbox_after_scope_closure() {
        let scope = access(Arc::new(Access::default()));
        let reads = Arc::new(AtomicUsize::new(0));
        let file = CallFile {
            base: Box::new(File(reads.clone())),
            state: scope.state.clone(),
        };
        assert_eq!(file.bytes().await.unwrap(), vec![42]);
        scope.close().await.unwrap();
        assert!(file.bytes().await.is_err());
        assert!(file.text().await.is_err());
        assert_eq!(reads.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn dropping_standalone_waiter_stops_only_its_linked_call() {
        let parent = CancelToken::new();
        let local = CancelToken::new();
        let linked = CancelToken::any([parent.clone(), local.clone()]);
        drop(CancelWaiter(local));
        assert!(linked.is_cancelled());
        assert!(!parent.is_cancelled());
    }
}
