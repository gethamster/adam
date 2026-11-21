//! The framework adapter that bridges a child subagent session to its parent
//! (`subagents/adapter.ts`).
//!
//! It proxies the child's `input.requested` and authorization events upward so the parent channel
//! can render HITL prompts and route responses back down to the child.

use std::sync::Arc;

use adam_channel::adapter::{AdapterBehavior, ChannelAdapter};
use adam_channel::adapter_context::AdapterContext;
use adam_channel::{BoxError, BoxFuture};
use adam_context::ContextReaderExt;
use adam_context::keys::{CONTINUATION_TOKEN_KEY, SESSION_ID_KEY};
use adam_protocol::{
    HookPayload, StreamEventBody, SubagentAuthorizationEvent,
    SubagentAuthorizationEventHookPayload, SubagentInputRequestEvent,
    SubagentInputRequestHookPayload,
};

use crate::adapter_state::{SUBAGENT_ADAPTER_KIND, read_subagent_adapter_state};

/// Resumes one hook on the durable engine. Installed once at boot by
/// [`crate::runtime::install_subagent_runtime`].
pub trait ParentHookResumer: Send + Sync {
    fn resume<'a>(
        &'a self,
        token: &'a str,
        payload: HookPayload,
    ) -> BoxFuture<'a, Result<(), BoxError>>;
}

static RESUMER: std::sync::RwLock<Option<Arc<dyn ParentHookResumer>>> =
    std::sync::RwLock::new(None);

/// Installs the process-wide parent-hook resumer the subagent adapter forwards through.
pub fn set_parent_hook_resumer(resumer: Arc<dyn ParentHookResumer>) {
    *RESUMER.write().unwrap_or_else(|error| error.into_inner()) = Some(resumer);
}

/// Clears the installed resumer (tests).
pub fn clear_parent_hook_resumer() {
    *RESUMER.write().unwrap_or_else(|error| error.into_inner()) = None;
}

fn parent_hook_resumer() -> Option<Arc<dyn ParentHookResumer>> {
    RESUMER
        .read()
        .unwrap_or_else(|error| error.into_inner())
        .clone()
}

/// The behavior half of [`subagent_adapter`].
#[derive(Clone, Copy, Debug, Default)]
pub struct SubagentAdapterBehavior;

impl AdapterBehavior for SubagentAdapterBehavior {
    fn event_types(&self) -> Vec<&'static str> {
        vec![
            "approval.candidate",
            "approval.settled",
            "authorization.required",
            "authorization.completed",
            "input.requested",
            "input.resolved",
        ]
    }

    fn on_event<'a>(
        &'a self,
        event: &'a StreamEventBody,
        ctx: &'a AdapterContext,
    ) -> BoxFuture<'a, Result<(), BoxError>> {
        Box::pin(async move {
            let state = ctx.state_snapshot();
            let Some(state) = read_subagent_adapter_state(Some(&state)) else {
                return Ok(());
            };
            let (child_session_id, child_continuation_token, child_session_inbox) = {
                let guard = ctx.ctx.lock();
                (
                    guard.get(&SESSION_ID_KEY).cloned().unwrap_or_default(),
                    guard
                        .get(&CONTINUATION_TOKEN_KEY)
                        .cloned()
                        .unwrap_or_default(),
                    guard.get(&adam_context::keys::SESSION_INBOX_KEY).cloned(),
                )
            };

            let payload = match event.clone() {
                StreamEventBody::InputRequested(data) => {
                    HookPayload::SubagentInputRequest(SubagentInputRequestHookPayload {
                        input_source: ctx.input_source.clone(),
                        call_id: state.call_id.clone(),
                        child_continuation_token: child_continuation_token.clone(),
                        child_session_id: child_session_id.clone(),
                        child_session_inbox,
                        event: SubagentInputRequestEvent {
                            requests: data.requests,
                            sequence: data.sequence,
                            step_index: data.step_index,
                            turn_id: data.turn_id,
                        },
                        kind: Default::default(),
                        subagent_name: state.subagent_name.clone(),
                    })
                }
                other => match SubagentAuthorizationEvent::try_from(other) {
                    Err(_) => return Ok(()),
                    Ok(event) => HookPayload::SubagentAuthorizationEvent(
                        SubagentAuthorizationEventHookPayload {
                            input_source: ctx.input_source.clone(),
                            call_id: state.call_id.clone(),
                            child_session_id: child_session_id.clone(),
                            event,
                            kind: Default::default(),
                            subagent_name: state.subagent_name.clone(),
                        },
                    ),
                },
            };

            let Some(resumer) = parent_hook_resumer() else {
                // Without an installed resumer the child cannot reach its parent; failing here
                // parks the child instead of silently dropping a human's prompt.
                return Err("The subagent adapter has no parent hook resumer installed.".into());
            };
            if let Err(error) = resumer
                .resume(&state.parent_continuation_token, payload)
                .await
            {
                let diagnostic = adam_channel::capability_error::format_capability_error(
                    error.as_ref(),
                    &[&state.parent_continuation_token, &child_continuation_token],
                );
                tracing::warn!(
                    call_id = %state.call_id,
                    child_session_id = %child_session_id,
                    event_type = event.event_type(),
                    subagent_name = %state.subagent_name,
                    error_id = %diagnostic.error_id,
                    error = %diagnostic.message,
                    error_detail = %diagnostic.detail,
                    "failed to forward a child event to its parent"
                );
                return Err(error);
            }
            Ok(())
        })
    }
}

/// The framework subagent adapter, registered through `create_runtime_adapter_registry`'s
/// `framework_adapters`.
pub fn subagent_adapter() -> ChannelAdapter {
    ChannelAdapter {
        kind: SUBAGENT_ADAPTER_KIND.to_string(),
        state: None,
        behavior: Arc::new(SubagentAdapterBehavior),
        upload_policy: None,
        activity_presentation: None,
    }
}

/// Registers the subagent adapter on the runtime's framework-adapter set, so every bundle's
/// adapter registry can rehydrate a live subagent adapter for a delegated child run.
pub fn register_subagent_adapter() {
    adam_runtime::compiled_agent_cache::register_framework_adapter(subagent_adapter());
}

/// The framework adapters a deployment with subagents serves: the channel crate's own plus the
/// subagent adapter.
pub fn framework_adapters() -> Vec<ChannelAdapter> {
    let mut adapters = adam_channel::registry::default_framework_adapters();
    adapters.push(subagent_adapter());
    adapters
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;
    use std::sync::{Arc as StdArc, Mutex as StdMutex};

    use adam_context::key_names::CHANNEL_CONTEXT_KEY_NAME;
    use adam_context::keys::SESSION_INBOX_KEY;
    use adam_context::{ContextContainer, share};
    use adam_protocol::inbox::SessionInboxAddress;
    use adam_protocol::{JsonObject, JsonValue, TurnCaller, TurnReplyTo};
    use serde_json::json;

    #[test]
    fn the_subagent_adapter_declares_the_six_proxied_events() {
        let adapter = subagent_adapter();
        assert_eq!(adapter.kind, SUBAGENT_ADAPTER_KIND);
        assert_eq!(
            adapter.behavior.event_types(),
            vec![
                "approval.candidate",
                "approval.settled",
                "authorization.required",
                "authorization.completed",
                "input.requested",
                "input.resolved",
            ]
        );
        assert!(!adapter.behavior.has_deliver());
    }

    #[test]
    fn the_framework_adapter_set_includes_the_subagent_adapter() {
        assert!(
            framework_adapters()
                .iter()
                .any(|adapter| adapter.kind == SUBAGENT_ADAPTER_KIND)
        );
    }

    // `subagents/adapter.test.ts`. `RESUMER` is a crate-wide static, so every test that installs
    // one serializes on `TEST_LOCK` to avoid racing a concurrent `cargo test` thread.
    static TEST_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

    /// Holds `TEST_LOCK` for its lifetime; the guard's only job is the drop side effect below.
    #[allow(dead_code)]
    struct ResumerGuard(std::sync::MutexGuard<'static, ()>);

    impl Drop for ResumerGuard {
        fn drop(&mut self) {
            clear_parent_hook_resumer();
        }
    }

    fn lock_resumer() -> ResumerGuard {
        let guard = TEST_LOCK.lock().unwrap_or_else(|error| error.into_inner());
        ResumerGuard(guard)
    }

    #[derive(Default)]
    struct FakeResumer {
        calls: StdMutex<Vec<(String, HookPayload)>>,
        fail_with: Option<&'static str>,
    }

    impl FakeResumer {
        fn new() -> Self {
            Self::default()
        }

        fn failing(message: &'static str) -> Self {
            Self {
                calls: StdMutex::new(Vec::new()),
                fail_with: Some(message),
            }
        }
    }

    impl ParentHookResumer for FakeResumer {
        fn resume<'a>(
            &'a self,
            token: &'a str,
            payload: HookPayload,
        ) -> BoxFuture<'a, Result<(), BoxError>> {
            Box::pin(async move {
                self.calls
                    .lock()
                    .unwrap_or_else(|error| error.into_inner())
                    .push((token.to_string(), payload));
                match self.fail_with {
                    Some(message) => Err(message.into()),
                    None => Ok(()),
                }
            })
        }
    }

    /// eve's `makeContext()` durable adapter state.
    fn adapter_state_json() -> JsonObject {
        json!({
            "callId": "call-123",
            "parentContinuationToken": "parent-token",
            "parentSessionId": "parent-session",
            "subagentName": "linear",
        })
        .as_object()
        .cloned()
        .unwrap()
    }

    /// eve's `makeContext()` context container: a child continuation token and session ID.
    fn child_context() -> ContextContainer {
        let mut container = ContextContainer::new();
        container.set(&CONTINUATION_TOKEN_KEY, "child-token".to_string());
        container.set(&SESSION_ID_KEY, "child-session".to_string());
        container
    }

    fn adapter_context(state: JsonObject, container: ContextContainer) -> AdapterContext {
        AdapterContext::new(state, share(container))
    }

    /// eve's `sampleRequest()`.
    fn sample_request_json() -> JsonValue {
        json!({
            "action": {
                "callId": "tool-call-1",
                "input": {},
                "kind": "tool-call",
                "toolName": "create_issue",
            },
            "kind": "tool-approval",
            "options": [
                { "id": "approve", "label": "Approve" },
                { "id": "cancel", "label": "Cancel" },
            ],
            "prompt": "Approve?",
            "requestId": "req-1",
        })
    }

    fn input_requested_event(step_index: u64, turn_id: &str) -> StreamEventBody {
        serde_json::from_value(json!({
            "type": "input.requested",
            "data": {
                "requests": [sample_request_json()],
                "sequence": 0,
                "stepIndex": step_index,
                "turnId": turn_id,
            },
        }))
        .expect("input.requested event")
    }

    /// eve's `authorization` fixture.
    fn authorization_challenge_json() -> JsonValue {
        json!({
            "displayName": "Linear",
            "instructions": "Sign in to continue.",
            "url": "https://idp.example/authorize",
        })
    }

    fn authorization_required_event() -> StreamEventBody {
        serde_json::from_value(json!({
            "type": "authorization.required",
            "data": {
                "authorization": authorization_challenge_json(),
                "description": "Authorization required for linear",
                "name": "linear",
                "sequence": 2,
                "stepIndex": 3,
                "turnId": "turn-auth",
                "webhookUrl": "https://eve.example/connections/linear/callback/child-session%3Aauth",
            },
        }))
        .expect("authorization.required event")
    }

    fn authorization_completed_event() -> StreamEventBody {
        serde_json::from_value(json!({
            "type": "authorization.completed",
            "data": {
                "authorization": authorization_challenge_json(),
                "name": "linear",
                "outcome": "authorized",
                "sequence": 2,
                "stepIndex": 4,
                "turnId": "turn-auth",
            },
        }))
        .expect("authorization.completed event")
    }

    struct FieldVisitor<'a>(&'a mut BTreeMap<String, String>);

    impl tracing::field::Visit for FieldVisitor<'_> {
        fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
            self.0
                .insert(field.name().to_string(), format!("{value:?}"));
        }
        fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
            self.0.insert(field.name().to_string(), value.to_string());
        }
    }

    struct CaptureSubscriber {
        events: StdArc<StdMutex<Vec<BTreeMap<String, String>>>>,
    }

    impl tracing::Subscriber for CaptureSubscriber {
        fn enabled(&self, _metadata: &tracing::Metadata<'_>) -> bool {
            true
        }
        fn new_span(&self, _span: &tracing::span::Attributes<'_>) -> tracing::span::Id {
            tracing::span::Id::from_u64(1)
        }
        fn record(&self, _span: &tracing::span::Id, _values: &tracing::span::Record<'_>) {}
        fn record_follows_from(&self, _span: &tracing::span::Id, _follows: &tracing::span::Id) {}
        fn event(&self, event: &tracing::Event<'_>) {
            let mut fields = BTreeMap::new();
            event.record(&mut FieldVisitor(&mut fields));
            self.events
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .push(fields);
        }
        fn enter(&self, _span: &tracing::span::Id) {}
        fn exit(&self, _span: &tracing::span::Id) {}
    }

    fn capture_logs() -> (
        tracing::subscriber::DefaultGuard,
        StdArc<StdMutex<Vec<BTreeMap<String, String>>>>,
    ) {
        let events = StdArc::new(StdMutex::new(Vec::new()));
        let guard = tracing::subscriber::set_default(CaptureSubscriber {
            events: StdArc::clone(&events),
        });
        (guard, events)
    }

    fn warn_breadcrumb(
        events: &StdMutex<Vec<BTreeMap<String, String>>>,
    ) -> BTreeMap<String, String> {
        events
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .iter()
            .find(|fields| {
                fields.get("message").is_some_and(|message| {
                    message == "failed to forward a child event to its parent"
                })
            })
            .cloned()
            .expect("warn breadcrumb")
    }

    // eve: "forwards a required event through each nested subagent adapter hop".
    #[tokio::test]
    async fn forwards_a_required_event_through_each_nested_subagent_adapter_hop() {
        let _guard = lock_resumer();
        let resumer = StdArc::new(FakeResumer::new());
        set_parent_hook_resumer(resumer.clone());

        let ctx = adapter_context(adapter_state_json(), child_context());
        let event = authorization_required_event();
        SubagentAdapterBehavior
            .on_event(&event, &ctx)
            .await
            .expect("forwarded");

        let calls = resumer.calls.lock().unwrap_or_else(|e| e.into_inner());
        assert_eq!(calls.len(), 1);
        let (token, payload) = &calls[0];
        assert_eq!(token, "parent-token");
        assert_eq!(
            serde_json::to_value(payload).unwrap(),
            json!({
                "callId": "call-123",
                "childSessionId": "child-session",
                "event": {
                    "type": "authorization.required",
                    "data": {
                        "authorization": authorization_challenge_json(),
                        "description": "Authorization required for linear",
                        "name": "linear",
                        "sequence": 2,
                        "stepIndex": 3,
                        "turnId": "turn-auth",
                        "webhookUrl": "https://eve.example/connections/linear/callback/child-session%3Aauth",
                    },
                },
                "kind": "subagent-authorization-event",
                "subagentName": "linear",
            })
        );
    }

    // eve: "forwards authorization.completed unchanged via resumeHook".
    #[tokio::test]
    async fn forwards_authorization_completed_unchanged_via_resumehook() {
        let _guard = lock_resumer();
        let resumer = StdArc::new(FakeResumer::new());
        set_parent_hook_resumer(resumer.clone());

        let ctx = adapter_context(adapter_state_json(), child_context());
        let event = authorization_completed_event();
        SubagentAdapterBehavior
            .on_event(&event, &ctx)
            .await
            .expect("forwarded");

        let calls = resumer.calls.lock().unwrap_or_else(|e| e.into_inner());
        assert_eq!(calls.len(), 1);
        let (token, payload) = &calls[0];
        assert_eq!(token, "parent-token");
        assert_eq!(
            serde_json::to_value(payload).unwrap(),
            json!({
                "callId": "call-123",
                "childSessionId": "child-session",
                "event": {
                    "type": "authorization.completed",
                    "data": {
                        "authorization": authorization_challenge_json(),
                        "name": "linear",
                        "outcome": "authorized",
                        "sequence": 2,
                        "stepIndex": 4,
                        "turnId": "turn-auth",
                    },
                },
                "kind": "subagent-authorization-event",
                "subagentName": "linear",
            })
        );
    }

    // eve: "skips forwarding when the adapter state is invalid".
    #[tokio::test]
    async fn skips_forwarding_when_the_adapter_state_is_invalid() {
        let _guard = lock_resumer();
        let resumer = StdArc::new(FakeResumer::new());
        set_parent_hook_resumer(resumer.clone());

        let ctx = adapter_context(JsonObject::new(), child_context());
        let event = authorization_required_event();
        let result = SubagentAdapterBehavior.on_event(&event, &ctx).await;

        assert!(result.is_ok());
        assert!(
            resumer
                .calls
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .is_empty()
        );
    }

    // eve: "advertises the durable public session address".
    #[tokio::test]
    async fn advertises_the_durable_public_session_address() {
        let _guard = lock_resumer();
        let resumer = StdArc::new(FakeResumer::new());
        set_parent_hook_resumer(resumer.clone());

        let mut container = child_context();
        container.set(
            &SESSION_INBOX_KEY,
            SessionInboxAddress {
                session_id: "child-session".to_string(),
            },
        );
        let ctx = adapter_context(adapter_state_json(), container);
        let event = input_requested_event(0, "turn-1");
        SubagentAdapterBehavior
            .on_event(&event, &ctx)
            .await
            .expect("forwarded");

        let calls = resumer.calls.lock().unwrap_or_else(|e| e.into_inner());
        let HookPayload::SubagentInputRequest(payload) = &calls[0].1 else {
            panic!("expected an input-request payload");
        };
        assert_eq!(
            payload.child_session_inbox,
            Some(SessionInboxAddress {
                session_id: "child-session".to_string(),
            })
        );
    }

    // eve: "forwards continuation HITL to the newly bound parent turn".
    #[tokio::test]
    async fn forwards_continuation_hitl_to_the_newly_bound_parent_turn() {
        let _guard = lock_resumer();
        let resumer = StdArc::new(FakeResumer::new());
        set_parent_hook_resumer(resumer.clone());

        let mut serialized_context = JsonObject::new();
        serialized_context.insert(
            CHANNEL_CONTEXT_KEY_NAME.to_string(),
            json!({
                "kind": SUBAGENT_ADAPTER_KIND,
                "state": adapter_state_json(),
            }),
        );
        let caller = TurnCaller {
            activity_observer: None,
            call_id: "call-continued".to_string(),
            subagent_name: "linear".to_string(),
            task_id: None,
            reply_to: TurnReplyTo::Hook {
                token: "parent-token-current".to_string(),
            },
        };
        let rebound =
            crate::parent_notification::bind_turn_caller_context(&caller, serialized_context)
                .expect("rebound context");
        let state = rebound
            .get(CHANNEL_CONTEXT_KEY_NAME)
            .and_then(JsonValue::as_object)
            .and_then(|channel| channel.get("state"))
            .and_then(JsonValue::as_object)
            .cloned()
            .expect("rebound adapter state");

        let ctx = adapter_context(state, child_context());
        let event = input_requested_event(1, "turn-continued");
        SubagentAdapterBehavior
            .on_event(&event, &ctx)
            .await
            .expect("forwarded");

        let calls = resumer.calls.lock().unwrap_or_else(|e| e.into_inner());
        assert_eq!(calls.len(), 1);
        let (token, payload) = &calls[0];
        assert_eq!(token, "parent-token-current");
        let HookPayload::SubagentInputRequest(payload) = payload else {
            panic!("expected an input-request payload");
        };
        assert_eq!(payload.call_id, "call-continued");
    }

    // eve: "forwards the child's HITL batch via resumeHook".
    #[tokio::test]
    async fn forwards_the_childs_hitl_batch_via_resumehook() {
        let _guard = lock_resumer();
        let resumer = StdArc::new(FakeResumer::new());
        set_parent_hook_resumer(resumer.clone());

        let mut ctx = adapter_context(adapter_state_json(), child_context());
        ctx.input_source = Some("native-workflow-source".into());
        let event = input_requested_event(1, "turn-0");
        SubagentAdapterBehavior
            .on_event(&event, &ctx)
            .await
            .expect("forwarded");

        let calls = resumer.calls.lock().unwrap_or_else(|e| e.into_inner());
        assert_eq!(calls.len(), 1);
        let (token, payload) = &calls[0];
        assert_eq!(token, "parent-token");
        assert_eq!(
            serde_json::to_value(payload).unwrap(),
            json!({
                "inputSource": "native-workflow-source",
                "callId": "call-123",
                "childContinuationToken": "child-token",
                "childSessionId": "child-session",
                "event": {
                    "requests": [sample_request_json()],
                    "sequence": 0,
                    "stepIndex": 1,
                    "turnId": "turn-0",
                },
                "kind": "subagent-input-request",
                "subagentName": "linear",
            })
        );
    }

    // eve: "skips forwarding when the adapter state is missing a parent continuation token".
    #[tokio::test]
    async fn skips_forwarding_when_the_adapter_state_is_missing_a_parent_continuation_token() {
        let _guard = lock_resumer();
        let resumer = StdArc::new(FakeResumer::new());
        set_parent_hook_resumer(resumer.clone());

        let state = json!({
            "callId": "call-123",
            "parentContinuationToken": "",
            "parentSessionId": "parent-session",
            "subagentName": "linear",
        })
        .as_object()
        .cloned()
        .unwrap();
        let ctx = adapter_context(state, child_context());
        let event = input_requested_event(0, "turn-0");
        let result = SubagentAdapterBehavior.on_event(&event, &ctx).await;

        assert!(result.is_ok());
        assert!(
            resumer
                .calls
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .is_empty()
        );
    }

    // eve: "warn-logs a structured breadcrumb and rethrows when the parent resumeHook fails".
    #[tokio::test]
    async fn warn_logs_a_structured_breadcrumb_and_rethrows_when_the_parent_resumehook_fails() {
        let _guard = lock_resumer();
        let resumer = StdArc::new(FakeResumer::failing(
            "parent gone parent:cap/token parent%3Acap%2Ftoken child:cap/token child%3Acap%2Ftoken",
        ));
        set_parent_hook_resumer(resumer.clone());
        let (_log_guard, events) = capture_logs();

        let mut state = adapter_state_json();
        state.insert("parentContinuationToken".into(), json!("parent:cap/token"));
        let mut child = child_context();
        child.set(&CONTINUATION_TOKEN_KEY, "child:cap/token".into());
        let ctx = adapter_context(state, child);
        let event = input_requested_event(1, "turn-0");
        let error = SubagentAdapterBehavior
            .on_event(&event, &ctx)
            .await
            .expect_err("resume failure propagates");
        assert!(error.to_string().contains("parent gone"));

        let warning = warn_breadcrumb(&events);
        assert_eq!(warning["call_id"], "call-123");
        assert_eq!(warning["child_session_id"], "child-session");
        assert!(!warning.contains_key("parent_continuation_token"));
        assert!(!warning["error_id"].is_empty());
        for token in [
            "parent:cap/token",
            "parent%3Acap%2Ftoken",
            "child:cap/token",
            "child%3Acap%2Ftoken",
        ] {
            assert!(!format!("{warning:?}").contains(token));
            assert!(
                error.to_string().contains(token),
                "original error is preserved"
            );
        }
        let calls = resumer
            .calls
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        assert_eq!(calls[0].0, "parent:cap/token");
        assert!(
            serde_json::to_string(&calls[0].1)
                .unwrap()
                .contains("child:cap/token")
        );
        drop(calls);
        adam_channel::adapter::call_adapter_event_handler(&subagent_adapter(), &event, &ctx)
            .await
            .unwrap();
        let logs = format!(
            "{:?}",
            events.lock().unwrap_or_else(|error| error.into_inner())
        );
        assert!(
            logs.contains("adapter event handler threw"),
            "canonical outer logger exercised"
        );
        for token in [
            "parent:cap/token",
            "parent%3Acap%2Ftoken",
            "child:cap/token",
            "child%3Acap%2Ftoken",
        ] {
            assert!(
                !logs.contains(token),
                "outer logger must also scrub known capabilities"
            );
        }
        assert_eq!(warning["subagent_name"], "linear");
        assert!(warning["error"].contains("parent gone"));
    }

    // eve: "includes the authorization event type when auth forwarding fails".
    #[tokio::test]
    async fn includes_the_authorization_event_type_when_auth_forwarding_fails() {
        let _guard = lock_resumer();
        let resumer = StdArc::new(FakeResumer::failing("parent gone"));
        set_parent_hook_resumer(resumer.clone());
        let (_log_guard, events) = capture_logs();

        let ctx = adapter_context(adapter_state_json(), child_context());
        let event = authorization_required_event();
        let error = SubagentAdapterBehavior
            .on_event(&event, &ctx)
            .await
            .expect_err("resume failure propagates");
        assert!(error.to_string().contains("parent gone"));

        let warning = warn_breadcrumb(&events);
        assert_eq!(warning["event_type"], "authorization.required");
    }
}
