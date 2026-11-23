//! Preserves a mounted source's immutable configuration around live callbacks.

use std::sync::Arc;

use adam_protocol::{JsonObject, JsonValue};

use crate::approval::*;
use crate::connection::*;
use crate::durable_callbacks::*;
use crate::dynamic::DynamicDefinition;
use crate::extension_scope::ExtensionConfigScope;
use crate::tool::*;
use crate::{BoxError, BoxFuture, Export};

macro_rules! async_callback {
    ($scope:expr, $callback:expr, $ty:ty, $($arg:ident),+) => {{
        let scope = $scope.clone();
        let callback = $callback.clone();
        let wrapped: $ty = Arc::new(move |$($arg),+| scope.call_future(|| callback($($arg),+)));
        wrapped
    }};
}
macro_rules! execute_callback {
    ($scope:expr, $callback:expr, $ty:ty, $($arg:ident),+) => {{
        let scope = $scope.clone();
        let callback = $callback.clone();
        let wrapped: $ty = Arc::new(move |$($arg),+| {
            let future = scope.call_future(|| callback($($arg),+));
            let scope = scope.clone();
            Box::pin(async move {
                future.await.map(|outcome| match outcome {
                    ToolOutcome::Stream(stream) => ToolOutcome::Stream(scope.stream(stream)),
                    outcome => outcome,
                })
            })
        });
        wrapped
    }};
}
macro_rules! sync_callback {
    ($scope:expr, $callback:expr, $ty:ty, $($arg:ident),+) => {{
        let scope = $scope.clone();
        let callback = $callback.clone();
        let wrapped: $ty = Arc::new(move |$($arg),+| scope.run(|| callback($($arg),+)));
        wrapped
    }};
}

struct ScopedChannelExport {
    inner: Arc<dyn crate::channel::ChannelExport>,
    scope: ExtensionConfigScope,
}
impl crate::channel::ChannelExport for ScopedChannelExport {
    fn describe(&self) -> crate::channel::ChannelDescriptor {
        self.scope.run(|| self.inner.describe())
    }
    fn extension_config_scope(&self) -> Option<ExtensionConfigScope> {
        Some(self.scope.clone())
    }
    fn as_any(&self) -> &dyn std::any::Any {
        self.inner.as_any()
    }
    fn into_any_arc(self: Arc<Self>) -> Arc<dyn std::any::Any + Send + Sync> {
        self.inner.clone().into_any_arc()
    }
}

fn approval(approval: &Approval, scope: &ExtensionConfigScope) -> Approval {
    Approval::Configured {
        request: async_callback!(scope, approval.request_policy(), ApprovalPolicy, context),
        response: approval
            .response_policy()
            .map(|callback| async_callback!(scope, callback, ApprovalResponsePolicy, context)),
    }
}

fn tool(tool: &ToolDefinition, scope: &ExtensionConfigScope) -> Arc<ToolDefinition> {
    let mut result = tool.clone();
    result.execution =
        match &tool.execution {
            ToolExecution::Inline(f) => {
                ToolExecution::Inline(execute_callback!(scope, f, ToolExecuteFn, input, context))
            }
            ToolExecution::BackgroundInline(f) => ToolExecution::BackgroundInline(
                execute_callback!(scope, f, ToolExecuteFn, input, context),
            ),
            ToolExecution::Workflow {
                workflow_id,
                execute,
            } => ToolExecution::Workflow {
                workflow_id: workflow_id.clone(),
                execute: execute_callback!(scope, execute, WorkflowToolExecuteFn, input, context),
            },
            ToolExecution::Background {
                workflow_id,
                execute,
            } => ToolExecution::Background {
                workflow_id: workflow_id.clone(),
                execute: execute_callback!(scope, execute, WorkflowToolExecuteFn, input, context),
            },
            ToolExecution::Native => ToolExecution::Native,
        };
    result.approval = tool.approval.as_ref().map(|a| approval(a, scope));
    result.approval_key = tool
        .approval_key
        .as_ref()
        .map(|f| sync_callback!(scope, f, ApprovalKeyFn, input));
    result.to_model_output = tool
        .to_model_output
        .as_ref()
        .map(|f| async_callback!(scope, f, ToModelOutputFn, output));
    result.label = tool.label.as_ref().map(|label| ToolLabel {
        start: label
            .start
            .as_ref()
            .map(|f| sync_callback!(scope, f, LabelStartFn, input)),
        delta: label
            .delta
            .as_ref()
            .map(|f| sync_callback!(scope, f, LabelProgressFn, input, value)),
        complete: label
            .complete
            .as_ref()
            .map(|f| sync_callback!(scope, f, LabelProgressFn, input, value)),
    });
    if let Some(callbacks) = &mut result.durable_callbacks {
        scope_durable_callbacks(callbacks, scope);
    }
    Arc::new(result)
}

type DurableRequest = Arc<
    dyn Fn(JsonObject, ApprovalContext) -> BoxFuture<'static, Result<ApprovalStatus, BoxError>>
        + Send
        + Sync,
>;
type DurableResponse = Arc<
    dyn Fn(
            JsonObject,
            ApprovalResponseContext,
        ) -> BoxFuture<'static, Result<ApprovalResponseDecision, BoxError>>
        + Send
        + Sync,
>;
type DurableKey = Arc<dyn Fn(JsonObject, &JsonValue) -> Result<String, BoxError> + Send + Sync>;
type DurableStart = Arc<dyn Fn(JsonObject, &JsonValue) -> String + Send + Sync>;
type DurableProgress = Arc<dyn Fn(JsonObject, &JsonValue, &JsonValue) -> String + Send + Sync>;
type DurableOutput = Arc<
    dyn Fn(JsonObject, JsonValue) -> BoxFuture<'static, Result<ToolModelOutput, BoxError>>
        + Send
        + Sync,
>;

fn scope_durable_callbacks(
    callbacks: &mut LiveDurableDynamicToolCallbacks,
    scope: &ExtensionConfigScope,
) {
    macro_rules! wrap_async {
        ($entry:expr, $ty:ty, $($arg:ident),+) => {
            if let Some(stamped) = $entry.as_mut()
                && let Some(callback) = stamped.callback.downcast_ref::<$ty>()
            {
                let wrapped = async_callback!(scope, callback, $ty, $($arg),+);
                stamped.callback = Arc::new(wrapped);
            }
        };
    }
    macro_rules! wrap_sync {
        ($entry:expr, $ty:ty, $($arg:ident),+) => {
            if let Some(stamped) = $entry.as_mut()
                && let Some(callback) = stamped.callback.downcast_ref::<$ty>()
            {
                let wrapped = sync_callback!(scope, callback, $ty, $($arg),+);
                stamped.callback = Arc::new(wrapped);
            }
        };
    }
    if let Some(stamped) = callbacks.execute.as_mut()
        && let Some(callback) = stamped.callback.downcast_ref::<DurableToolExecuteFn>()
    {
        let wrapped = execute_callback!(
            scope,
            callback,
            DurableToolExecuteFn,
            closure,
            input,
            context
        );
        stamped.callback = Arc::new(wrapped);
    }
    wrap_async!(callbacks.approval_request, DurableRequest, closure, context);
    wrap_async!(
        callbacks.approval_response,
        DurableResponse,
        closure,
        context
    );
    wrap_async!(callbacks.to_model_output, DurableOutput, closure, output);
    wrap_sync!(callbacks.approval_key, DurableKey, closure, input);
    if let Some(label) = &mut callbacks.label {
        wrap_sync!(label.start, DurableStart, closure, input);
        wrap_sync!(label.delta, DurableProgress, closure, input, value);
        wrap_sync!(label.complete, DurableProgress, closure, input, value);
    }
}

fn dynamic<R: Send + 'static>(
    definition: &DynamicDefinition<R>,
    scope: &ExtensionConfigScope,
    project: fn(R, &ExtensionConfigScope) -> R,
) -> Arc<DynamicDefinition<R>> {
    let callback = definition.evaluate.clone();
    let scope = scope.clone();
    let native_result_wrapper = if definition.native_code_identity.is_some() {
        let previous = definition.native_result_wrapper.clone();
        let scope = scope.clone();
        let wrap: Arc<dyn Fn(R) -> R + Send + Sync> = Arc::new(move |result| {
            let result = match &previous {
                Some(wrap) => wrap(result),
                None => result,
            };
            project(result, &scope)
        });
        Some(wrap)
    } else {
        None
    };
    let evaluate: crate::dynamic::DynamicResolver<R> = Arc::new(move |context| {
        let future = scope.call_future(|| callback(context));
        let scope = scope.clone();
        Box::pin(async move { future.await.map(|result| project(result, &scope)) })
    });
    Arc::new(DynamicDefinition {
        evaluate,
        definition_key: definition.definition_key.clone(),
        rebind_missing_callbacks: definition.rebind_missing_callbacks,
        native_code_identity: definition.native_code_identity,
        native_result_wrapper,
    })
}

fn dynamic_tools(result: DynamicToolResult, scope: &ExtensionConfigScope) -> DynamicToolResult {
    match result {
        DynamicToolResult::Single(value) => DynamicToolResult::Single(tool(&value, scope)),
        DynamicToolResult::Map(values) => DynamicToolResult::Map(
            values
                .into_iter()
                .map(|(key, value)| (key, tool(&value, scope)))
                .collect(),
        ),
        DynamicToolResult::None => DynamicToolResult::None,
    }
}

fn headers(value: &HeadersDefinition, scope: &ExtensionConfigScope) -> HeadersDefinition {
    match value {
        HeadersDefinition::Resolver(f) => {
            HeadersDefinition::Resolver(async_callback!(scope, f, _, context))
        }
        HeadersDefinition::Map(values) => HeadersDefinition::Map(
            values
                .iter()
                .map(|(key, value)| {
                    (
                        key.clone(),
                        match value {
                            HeaderValue::Static(value) => HeaderValue::Static(value.clone()),
                            HeaderValue::Resolver(f) => {
                                HeaderValue::Resolver(async_callback!(scope, f, _, context))
                            }
                        },
                    )
                })
                .collect(),
        ),
    }
}

struct ScopedAuthorization {
    inner: Arc<dyn Authorization>,
    scope: ExtensionConfigScope,
}
impl Authorization for ScopedAuthorization {
    fn credential_owner(&self) -> CredentialOwner {
        self.scope.run(|| self.inner.credential_owner())
    }
    fn display_name(&self) -> Option<&str> {
        self.scope.run(|| self.inner.display_name())
    }
    fn connector(&self) -> Option<&str> {
        self.scope.run(|| self.inner.connector())
    }
    fn get_token(
        &self,
        request: TokenRequest,
    ) -> BoxFuture<'_, Result<TokenResult, ConnectionAuthError>> {
        self.scope.call_future(|| self.inner.get_token(request))
    }
    fn evict(&self, request: TokenRequest) -> BoxFuture<'_, ()> {
        self.scope.call_future(|| self.inner.evict(request))
    }
    fn invalidate_rejected_token<'a>(
        &'a self,
        request: TokenRequest,
        rejected: &'a str,
    ) -> BoxFuture<'a, ()> {
        self.scope
            .call_future(|| self.inner.invalidate_rejected_token(request, rejected))
    }
    fn interactive(&self) -> Option<&dyn InteractiveAuthorization> {
        self.inner
            .interactive()
            .map(|_| self as &dyn InteractiveAuthorization)
    }
}
impl InteractiveAuthorization for ScopedAuthorization {
    fn start_authorization(
        &self,
        request: TokenRequest,
        callback_url: String,
    ) -> BoxFuture<'_, Result<StartedAuthorization, ConnectionAuthError>> {
        self.scope.call_future(|| {
            self.inner
                .interactive()
                .expect("interactive wrapper is exposed only for interactive providers")
                .start_authorization(request, callback_url)
        })
    }
    fn complete_authorization(
        &self,
        request: CompleteAuthorizationRequest,
    ) -> BoxFuture<'_, Result<TokenResult, ConnectionAuthError>> {
        self.scope.call_future(|| {
            self.inner
                .interactive()
                .expect("interactive wrapper is exposed only for interactive providers")
                .complete_authorization(request)
        })
    }
}
fn auth(
    value: &ConnectionAuthDefinition,
    scope: &ExtensionConfigScope,
) -> ConnectionAuthDefinition {
    match value {
        ConnectionAuthDefinition::Provider(inner) => {
            ConnectionAuthDefinition::Provider(Arc::new(ScopedAuthorization {
                inner: inner.clone(),
                scope: scope.clone(),
            }))
        }
        ConnectionAuthDefinition::Resolver(f) => {
            let callback = f.clone();
            let scope = scope.clone();
            ConnectionAuthDefinition::Resolver(Arc::new(move |context| {
                let future = scope.call_future(|| callback(context));
                let scope = scope.clone();
                Box::pin(async move {
                    future.await.map(|inner| {
                        Arc::new(ScopedAuthorization { inner, scope }) as Arc<dyn Authorization>
                    })
                })
            }))
        }
    }
}
fn connection(value: &ConnectionDefinition, scope: &ExtensionConfigScope) -> ConnectionDefinition {
    let mut result = value.clone();
    let (approval_value, auth_value, headers_value, call_value) = match &mut result {
        ConnectionDefinition::Mcp(value) => (
            &mut value.approval,
            &mut value.auth,
            &mut value.headers,
            &mut value.tool_call,
        ),
        ConnectionDefinition::OpenApi(value) => (
            &mut value.approval,
            &mut value.auth,
            &mut value.headers,
            &mut value.tool_call,
        ),
    };
    *approval_value = approval_value.as_ref().map(|value| approval(value, scope));
    *auth_value = auth_value.as_ref().map(|value| auth(value, scope));
    *headers_value = headers_value.as_ref().map(|value| headers(value, scope));
    if let Some(call) = call_value
        && let Some(values) = &mut call.provided_arguments
    {
        for value in values.values_mut() {
            if let ProvidedArgumentValue::Resolver(f) = value {
                *f = async_callback!(scope, f, _, context);
            }
        }
    }
    result
}
fn dynamic_connections(
    result: DynamicConnectionResult,
    scope: &ExtensionConfigScope,
) -> DynamicConnectionResult {
    match result {
        DynamicConnectionResult::Single(value) => {
            DynamicConnectionResult::Single(connection(&value, scope))
        }
        DynamicConnectionResult::Map(values) => DynamicConnectionResult::Map(
            values
                .into_iter()
                .map(|(key, value)| (key, connection(&value, scope)))
                .collect(),
        ),
        DynamicConnectionResult::None => DynamicConnectionResult::None,
    }
}

fn agent(
    value: &crate::agent::AgentDefinition,
    scope: &ExtensionConfigScope,
) -> crate::agent::AgentDefinition {
    let mut result = value.clone();
    result.approval = value
        .approval
        .as_ref()
        .map(|callback| async_callback!(scope, callback, ApprovalPolicy, context));
    if let Some(limits) = &mut result.limits
        && let Some(crate::agent::SessionUsageLimit::Predicate(callback)) = &limits.session_usage
    {
        let scope = scope.clone();
        let callback = callback.clone();
        limits.session_usage = Some(crate::agent::SessionUsageLimit::new(move |usage| {
            scope.run(|| callback(usage))
        }));
    }
    if let crate::agent::AgentModel::Dynamic(definition) = &value.model {
        result.model =
            crate::agent::AgentModel::Dynamic(dynamic(definition, scope, |value, _| value));
    }
    result
}

/// Attaches a source's mount ancestry to its live callback implementations.
pub fn scope_export(export: Export, scope: &ExtensionConfigScope) -> Export {
    match export {
        Export::Agent(value) => Export::Agent(Arc::new(agent(&value, scope))),
        Export::DynamicSchedules(value) => {
            use crate::schedule_collection::*;
            let mut result = value.as_ref().clone();
            result.scope = value
                .scope
                .as_ref()
                .map(|callback| async_callback!(scope, callback, ScheduleScopeFn, context));
            result.prepare_payload = value.prepare_payload.as_ref().map(|callback| {
                async_callback!(scope, callback, SchedulePreparePayloadFn, payload, context)
            });
            result.scopes = value.scopes.as_ref().map(|scopes| {
                scopes
                    .iter()
                    .map(|(name, entry)| {
                        let mut entry = entry.clone();
                        entry.resolve =
                            async_callback!(scope, &entry.resolve, ScheduleScopeFn, context);
                        entry.prepare_payload = entry.prepare_payload.as_ref().map(|callback| {
                            async_callback!(
                                scope,
                                callback,
                                SchedulePreparePayloadFn,
                                payload,
                                context
                            )
                        });
                        entry.run = entry.run.as_ref().map(|callback| {
                            async_callback!(scope, callback, DynamicSchedulesRunFn, args)
                        });
                        entry.approval = entry
                            .approval
                            .iter()
                            .map(|(operation, policy)| (*operation, approval(policy, scope)))
                            .collect();
                        (name.clone(), entry)
                    })
                    .collect()
            });
            result.auth = async_callback!(scope, &value.auth, ScheduleAuthFn, context);
            result.run = async_callback!(scope, &value.run, DynamicSchedulesRunFn, args);
            result.on_dispatched = value
                .on_dispatched
                .as_ref()
                .map(|callback| async_callback!(scope, callback, ScheduleOccurrenceEventFn, event));
            result.on_failed = value
                .on_failed
                .as_ref()
                .map(|callback| async_callback!(scope, callback, ScheduleOccurrenceEventFn, event));
            result.approval = value
                .approval
                .iter()
                .map(|(operation, policy)| (*operation, approval(policy, scope)))
                .collect();
            // Provider identity is a configured binding, not a callback wrapper or serialized ID.
            Export::DynamicSchedules(Arc::new(result))
        }
        Export::Channel(value) => Export::Channel(Arc::new(ScopedChannelExport {
            inner: value,
            scope: scope.clone(),
        })),
        Export::Schedule(value) => {
            let mut result = value.as_ref().clone();
            if let crate::schedule::ScheduleBody::Run(callback) = &value.body {
                result.body = crate::schedule::ScheduleBody::Run(async_callback!(
                    scope,
                    callback,
                    crate::schedule::ScheduleRunFn,
                    args
                ));
            }
            Export::Schedule(Arc::new(result))
        }
        Export::Tool(value) => Export::Tool(tool(&value, scope)),
        Export::DynamicTools(value) => Export::DynamicTools(dynamic(&value, scope, dynamic_tools)),
        Export::DynamicConnections(value) => {
            Export::DynamicConnections(dynamic(&value, scope, dynamic_connections))
        }
        Export::DynamicSkills(value) => {
            Export::DynamicSkills(dynamic(&value, scope, |value, _| value))
        }
        Export::DynamicInstructions(value) => {
            Export::DynamicInstructions(dynamic(&value, scope, |value, _| value))
        }
        Export::Connection(value) => Export::Connection(Arc::new(connection(&value, scope))),
        Export::Hook(value) => {
            let events = value
                .events
                .iter()
                .map(|(event, f)| {
                    (
                        event.clone(),
                        async_callback!(scope, f, crate::hook::HookHandler, event, context),
                    )
                })
                .collect();
            Export::Hook(Arc::new(crate::hook::HookDefinition { events }))
        }
        value => value,
    }
}

#[cfg(test)]
mod native_reconstruction_tests {
    use super::*;
    use crate::extension::{BoundExtensionConfig, bound_extension_config};

    struct NativeProbe;
    type LabelCallback = Arc<dyn Fn(JsonObject, &JsonValue) -> String + Send + Sync>;

    fn scope(value: &str) -> ExtensionConfigScope {
        ExtensionConfigScope::default().with_mount(
            "probe".into(),
            "probe-package".into(),
            BoundExtensionConfig {
                package_name: "probe-package".into(),
                config_json: serde_json::json!({"value":value}),
                config: Arc::new(()),
            },
        )
    }
    fn current() -> String {
        bound_extension_config("probe").unwrap().config_json["value"]
            .as_str()
            .unwrap()
            .into()
    }
    fn reconstructed(scope: &ExtensionConfigScope) -> Arc<ToolDefinition> {
        let definition = DynamicDefinition::new(Arc::new(|_| {
            Box::pin(async { panic!("native reconstruction must not execute the evaluator") })
        }))
        .with_native_code_identity::<NativeProbe>();
        let Export::DynamicTools(definition) =
            scope_export(Export::DynamicTools(Arc::new(definition)), scope)
        else {
            panic!("dynamic tool export expected")
        };
        let mut tool = ToolDefinition::new(
            "probe",
            JsonObject::new(),
            Arc::new(|_, _| Box::pin(async { panic!("label probe must not execute a tool") })),
        );
        let label: LabelCallback = Arc::new(|_, _| current());
        tool.durable_callbacks.as_mut().unwrap().label = Some(LiveDurableDynamicLabelCallbacks {
            start: Some(StampedDurableDynamicCallback::new(label, JsonObject::new())),
            ..Default::default()
        });
        let DynamicToolResult::Single(tool) =
            definition.wrap_native_result(DynamicToolResult::Single(Arc::new(tool)))
        else {
            panic!("single native tool expected")
        };
        tool
    }

    #[test]
    fn reconstructed_native_callbacks_keep_their_source_scope_and_restore_the_receiver() {
        let a = reconstructed(&scope("a"));
        let b = reconstructed(&scope("b"));
        let invoke = |tool: &ToolDefinition| {
            let stamped = tool
                .durable_callbacks
                .as_ref()
                .unwrap()
                .label
                .as_ref()
                .unwrap()
                .start
                .as_ref()
                .unwrap();
            let callback = stamped.callback.downcast_ref::<LabelCallback>().unwrap();
            callback(stamped.closure.clone(), &JsonValue::Null)
        };
        scope("receiver").run(|| {
            assert_eq!(invoke(&a), "a");
            assert_eq!(current(), "receiver");
            assert_eq!(invoke(&b), "b");
            assert_eq!(current(), "receiver");
            assert_eq!(invoke(&a), "a");
        });
        assert!(ExtensionConfigScope::current().is_none());
    }
    #[test]
    fn scoped_mcp_export_preserves_explicit_principal_forwarding_and_definition_key() {
        let definition = ConnectionDefinition::Mcp(McpClientConnectionDefinition {
            url: "https://mcp.example.test".into(),
            protocol_version_discovery: None,
            forward_principal: Some(true),
            description: "probe".into(),
            auth: None,
            instance_key: None,
            approval: None,
            headers: None,
            tool_call: None,
            tools: None,
        });
        let wrapped = connection(&definition, &scope("mounted"));
        assert!(wrapped.forward_principal());
        assert_eq!(wrapped.definition_key(), definition.definition_key());
    }
    #[test]
    fn session_usage_callbacks_keep_their_actual_mount_scope() {
        use crate::agent::{AgentDefinition, Limits, SessionUsage, SessionUsageLimit};
        let mut definition = AgentDefinition::new("openai/gpt-5.4");
        definition.limits = Some(Limits {
            session_usage: Some(SessionUsageLimit::new(|_| Ok(current() == "source"))),
            ..Default::default()
        });
        let wrapped = agent(&definition, &scope("source"));
        let Some(SessionUsageLimit::Predicate(callback)) = wrapped.limits.unwrap().session_usage
        else {
            panic!("the scoped usage callback must be preserved")
        };
        scope("receiver").run(|| {
            assert!(
                callback(SessionUsage {
                    total: Default::default(),
                    window: Default::default()
                })
                .unwrap()
            );
            assert_eq!(current(), "receiver");
        });
    }

    #[test]
    fn schedule_creator_callbacks_keep_mount_scope_without_replacing_the_provider() {
        use crate::schedule_collection::*;
        use crate::schedule_provider::*;
        struct Provider;
        macro_rules! unavailable {
            ($name:ident, $result:ty, $($ty:ty),*) => {
                fn $name(&self, $(_: $ty),*) -> BoxFuture<'_, Result<$result,BoxError>> {
                    panic!("the mount wrapper must not invoke a schedule provider")
                }
            };
        }
        impl ScheduleProvider for Provider {
            fn kind(&self) -> &str {
                "mounted-test"
            }
            fn as_any(&self) -> &dyn std::any::Any {
                self
            }
            unavailable!(
                create,
                ScheduleRecord,
                ScheduleProviderContext,
                ScheduleCreate
            );
            unavailable!(list, SchedulePage, ScheduleProviderContext, ScheduleList);
            unavailable!(get, Option<ScheduleRecord>, ScheduleProviderContext, String);
            unavailable!(
                update,
                ScheduleRecord,
                ScheduleProviderContext,
                String,
                SchedulePatch
            );
            unavailable!(enable, ScheduleRecord, ScheduleProviderContext, String);
            unavailable!(disable, ScheduleRecord, ScheduleProviderContext, String);
            unavailable!(invoke, (), ScheduleProviderContext, String);
            unavailable!(delete, bool, ScheduleProviderContext, String);
        }
        struct Handle;
        impl ScheduleHandle for Handle {
            fn disable(&self) -> BoxFuture<'_, Result<(), BoxError>> {
                Box::pin(async { panic!("no provider effect") })
            }
            fn delete(&self) -> BoxFuture<'_, Result<bool, BoxError>> {
                Box::pin(async { panic!("no provider effect") })
            }
        }
        let provider: Arc<dyn ScheduleProvider> = Arc::new(Provider);
        let mut definition = DynamicSchedulesDefinition::new(
            JsonObject::new(),
            provider.clone(),
            Arc::new(|_| {
                assert_eq!(current(), "source");
                Box::pin(async {
                    assert_eq!(current(), "source");
                    Ok(ScheduleAuthResult::Denied)
                })
            }),
            Arc::new(|_| Box::pin(async { Ok(()) })),
        );
        definition.scope = Some(Arc::new(|_| {
            Box::pin(async { Ok(Some(ScheduleScope::Key(current()))) })
        }));
        let original = Arc::new(definition);
        let Export::DynamicSchedules(wrapped) =
            scope_export(Export::DynamicSchedules(original.clone()), &scope("source"))
        else {
            panic!("collection expected")
        };
        assert!(Arc::ptr_eq(&provider, &wrapped.provider));
        assert!(!Arc::ptr_eq(&original, &wrapped));
        assert!(original.same_declaration(&wrapped));
        scope("receiver").run(|| {
            futures::executor::block_on(async {
                let caller = ScheduleScopeContext {
                    application: "app".into(),
                    collection: "jobs".into(),
                    scope_name: None,
                    operation: ScheduleOperation::Create,
                    name: None,
                    session_id: "session".into(),
                    auth: Default::default(),
                    channel_kind: None,
                    continuation_token: None,
                    channel_metadata: JsonObject::new(),
                    occurrence: None,
                };
                assert_eq!(
                    wrapped.scope.as_ref().unwrap()(caller).await.unwrap(),
                    Some(ScheduleScope::Key("source".into()))
                );
                let occurrence = ScheduleOccurrenceIdentity {
                    collection: "jobs".into(),
                    execution_id: "execution".into(),
                    name: "job".into(),
                    schedule_id: "schedule".into(),
                    scheduled_at: "2026-11-21T00:00:00Z".into(),
                };
                assert!(matches!(
                    (wrapped.auth)(ScheduleAuthContext {
                        principal: SchedulePrincipalReference {
                            principal_type: "user".into(),
                            authenticator: "http".into(),
                            issuer: None,
                            principal_id: "alice".into(),
                            subject: None
                        },
                        payload: JsonValue::Null,
                        occurrence,
                        schedule: Arc::new(Handle)
                    })
                    .await
                    .unwrap(),
                    ScheduleAuthResult::Denied
                ));
                let mut named = original.as_ref().clone();
                named.scope = None;
                let entry = ScheduleNamedScope::new(Arc::new(|_| {
                    assert_eq!(current(), "source");
                    Box::pin(async { Ok(Some(ScheduleScope::Key(current()))) })
                }));
                named.scopes = Some(std::collections::BTreeMap::from([(
                    "personal".into(),
                    entry,
                )]));
                let Export::DynamicSchedules(named) =
                    scope_export(Export::DynamicSchedules(Arc::new(named)), &scope("source"))
                else {
                    panic!("named collection expected")
                };
                assert!(Arc::ptr_eq(&provider, &named.provider));
                let caller = ScheduleScopeContext {
                    application: "app".into(),
                    collection: "jobs/personal".into(),
                    scope_name: Some("personal".into()),
                    operation: ScheduleOperation::Create,
                    name: None,
                    session_id: "session".into(),
                    auth: Default::default(),
                    channel_kind: None,
                    continuation_token: None,
                    channel_metadata: JsonObject::new(),
                    occurrence: None,
                };
                let entry = &named.scopes.as_ref().unwrap()["personal"];
                assert_eq!(
                    (entry.resolve)(caller.clone()).await.unwrap(),
                    Some(ScheduleScope::Key("source".into()))
                );
                assert_eq!(current(), "receiver");
            })
        });
        assert!(ExtensionConfigScope::current().is_none());
    }
}
