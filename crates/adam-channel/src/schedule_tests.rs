//! Cases ported 1:1 from eve `channel/schedule.test.ts`.
//!
//! "uses the schedule default unless send supplies %s" (the `it.each` over `undefined`, `"auto"`,
//! `"cohort"`) is covered at its run-context half by `adam-session`
//! `runtime_context_eve_ports.rs::uses_the_schedule_default_unless_send_supplies_a_policy`: the
//! dispatcher here forwards `ProactiveSendOptions::task_delivery_policy` onto the created run
//! unchanged, and that crate asserts the created run resolves an omitted policy to `cohort`.

use std::sync::Arc;

use adam_context::container;
use adam_context::keys::SCHEDULE_ID_KEY;
use adam_protocol::{
    GetEventStreamOptions, SessionCommand, SessionCommandResult, SessionSendCommandResult,
};
use async_trait::async_trait;
use futures::StreamExt;
use parking_lot::Mutex;
use serde_json::json;

use super::*;
use crate::channel_operations::ChannelSendOptions;
use crate::compiled_channel::Channel;
use crate::define_channel::{ChannelDefinition, define_channel};
use crate::http::ChannelResponse;
use crate::resolved::ResolvedChannelDefinition;
use crate::routes::route_handler;
use crate::runtime::{EventStream, ResolvedContinuation, RunHandle, Runtime};
use crate::testing::RecordingRuntime;

/// A synthetic Slack-like channel (eve's `slackChannel()`): its `receive` mints a fresh
/// continuation address under the target's `channelId` before delegating to `ctx.from(..).send`,
/// reproducing the `slack:<channelId>:<uuid>` continuation-token shape the eve test asserts on.
fn slack_like_channel() -> Channel {
    define_channel(
        ChannelDefinition::<()>::new(Vec::new())
            .kind_hint("slack")
            .receive(|input, ctx| async move {
                let channel_id = input
                    .target
                    .get("channelId")
                    .and_then(|value| value.as_str())
                    .unwrap_or("default")
                    .to_string();
                let address = format!("{channel_id}:{}", uuid::Uuid::new_v4());
                ctx.from(&address)?
                    .send_delivery(
                        input.message,
                        ChannelSendOptions {
                            context: input.context,
                            history: input.history,
                            title: input.title,
                            idempotency_key: input.idempotency_key,

                            auth: input.auth,
                            output_schema: input.output_schema,
                            ..Default::default()
                        },
                    )
                    .await
            }),
    )
}

fn resolved_channel(name: &str, channel: &Channel) -> ResolvedChannelDefinition {
    ResolvedChannelDefinition {
        name: name.to_string(),
        method: adam_definitions::channel::ChannelRouteMethod::Post,
        url_path: format!("/eve/v1/{name}"),
        cors: None,
        fetch: route_handler(|_, _| async {
            Ok(ChannelResponse::new(http::StatusCode::NOT_FOUND))
        }),
        handler: None,
        websocket: None,
        receive: channel.receive.clone(),
        definition: Some(channel.clone()),
        adapter: Some(channel.adapter.clone()),
        turn_policy: None,
        logical_path: format!("channels/{name}.rs"),
        source_id: format!("channel-{name}"),
        export_name: None,
    }
}

fn schedule_owner_auth() -> SessionAuthContext {
    serde_json::from_value(json!({
        "attributes": {},
        "authenticator": "slack",
        "principalId": "schedule-owner",
        "principalType": "user",
    }))
    .unwrap()
}

/// A runtime whose `create_session` always fails (eve's
/// `runtime.createSession = vi.fn().mockRejectedValue(new Error("boom"))`).
struct FailingRuntime;

#[async_trait]
impl Runtime for FailingRuntime {
    fn supports_delivery_publication(&self) -> bool {
        true
    }
    async fn create_delivery(
        &self,
        _input: RunInput,
    ) -> Result<crate::delivery::AcceptedCommand, BoxError> {
        Err("boom".into())
    }
    async fn create_session(&self, _input: RunInput) -> Result<RunHandle, BoxError> {
        Err("boom".into())
    }

    async fn dispatch_continuation(
        &self,
        _continuation_token: &str,
        _command: SessionCommand,
    ) -> Result<SessionCommandResult, BoxError> {
        unreachable!("not exercised by this test")
    }

    async fn dispatch_session(
        &self,
        _session_id: &str,
        _command: SessionCommand,
    ) -> Result<SessionCommandResult, BoxError> {
        unreachable!("not exercised by this test")
    }

    async fn resolve_continuation(
        &self,
        _continuation_token: &str,
    ) -> Result<Option<ResolvedContinuation>, BoxError> {
        unreachable!("not exercised by this test")
    }

    async fn get_event_stream(
        &self,
        _session_id: &str,
        _options: GetEventStreamOptions,
    ) -> Result<EventStream, BoxError> {
        unreachable!("not exercised by this test")
    }

    async fn get_stream_tail_index(&self, _session_id: &str) -> Result<i64, BoxError> {
        unreachable!("not exercised by this test")
    }
}

/// A runtime that records the schedule id visible in the ambient context (`SCHEDULE_ID_KEY`) at
/// the moment each `create_session` runs (eve's `contextStorage.getStore()?.get(ScheduleIdKey)`).
#[derive(Default)]
struct ScheduleIdRecordingRuntime {
    observed: Mutex<Vec<Option<String>>>,
}

#[async_trait]
impl Runtime for ScheduleIdRecordingRuntime {
    fn supports_delivery_publication(&self) -> bool {
        true
    }
    async fn create_delivery(
        &self,
        _input: RunInput,
    ) -> Result<crate::delivery::AcceptedCommand, BoxError> {
        let schedule_id =
            container::current_context().and_then(|ctx| ctx.lock().get_cloned(&SCHEDULE_ID_KEY));
        self.observed.lock().push(schedule_id);
        Ok(crate::testing::mock_delivery("session-1"))
    }
    async fn create_session(&self, _input: RunInput) -> Result<RunHandle, BoxError> {
        let schedule_id =
            container::current_context().and_then(|ctx| ctx.lock().get_cloned(&SCHEDULE_ID_KEY));
        self.observed.lock().push(schedule_id);
        Ok(RunHandle {
            session_id: "session-1".to_string(),
            events: futures::stream::empty().boxed(),
        })
    }

    async fn dispatch_continuation(
        &self,
        _continuation_token: &str,
        _command: SessionCommand,
    ) -> Result<SessionCommandResult, BoxError> {
        // No session owns any address yet, so a send falls through to `create_session` (eve's
        // `dispatchContinuation: vi.fn().mockResolvedValue({ status: "session_not_active" })`).
        Ok(SessionCommandResult::Send(
            SessionSendCommandResult::SessionNotActive { retryable: None },
        ))
    }

    async fn dispatch_session(
        &self,
        _session_id: &str,
        _command: SessionCommand,
    ) -> Result<SessionCommandResult, BoxError> {
        unreachable!("not exercised by this test")
    }

    async fn resolve_continuation(
        &self,
        _continuation_token: &str,
    ) -> Result<Option<ResolvedContinuation>, BoxError> {
        Ok(None)
    }

    async fn get_event_stream(
        &self,
        _session_id: &str,
        _options: GetEventStreamOptions,
    ) -> Result<EventStream, BoxError> {
        unreachable!("not exercised by this test")
    }

    async fn get_stream_tail_index(&self, _session_id: &str) -> Result<i64, BoxError> {
        unreachable!("not exercised by this test")
    }
}

mod markdown_form_tests {
    use super::*;

    #[tokio::test]
    async fn starts_a_session_via_runtime_create_session_with_the_schedule_adapter() {
        let runtime = Arc::new(RecordingRuntime::default());
        let shared: SharedRuntime = runtime.clone();
        let dispatcher = ScheduleDispatcher::new(shared, Vec::new());

        let result = dispatcher
            .trigger(ScheduleDispatchInput {
                schedule_id: "heartbeat".to_string(),
                run: None,
                markdown: Some("Run heartbeat task.".to_string()),
            })
            .await
            .unwrap();

        let created = runtime.created.lock().clone();
        assert_eq!(created.len(), 1);
        assert_eq!(created[0].adapter.kind, SCHEDULE_ADAPTER_KIND);
        assert_eq!(created[0].auth, Some(SCHEDULE_APP_AUTH.clone()));
        assert_eq!(created[0].mode, RunMode::Conversation);
        assert_eq!(
            created[0].input.message,
            Some(UserContent::text("Run heartbeat task."))
        );
        let sessions = result.sessions();
        assert_eq!(sessions.len(), 1);
        assert_eq!(sessions[0].receipt().session_id, "session-1");
        assert!(result.wait_until_tasks.is_empty());
    }

    #[tokio::test]
    async fn propagates_runtime_create_session_failures() {
        let dispatcher = ScheduleDispatcher::new(Arc::new(FailingRuntime), Vec::new());

        let Err(error) = dispatcher
            .trigger(ScheduleDispatchInput {
                schedule_id: "heartbeat".to_string(),
                run: None,
                markdown: Some("x".to_string()),
            })
            .await
        else {
            panic!("expected runtime.create_session's failure to propagate");
        };

        assert!(error.to_string().contains("boom"), "{error}");
    }
}

mod run_handler_form_tests {
    use super::*;

    #[tokio::test]
    async fn invokes_the_author_s_run_with_to_wait_until_app_auth() {
        let channel = slack_like_channel();
        let resolved = resolved_channel("slack", &channel);
        let runtime = Arc::new(RecordingRuntime::unowned());
        let shared: SharedRuntime = runtime.clone();
        let dispatcher = ScheduleDispatcher::new(shared, vec![resolved]);

        let observed_principal: Arc<Mutex<Option<String>>> = Arc::default();
        let definition_for_run = channel.clone();
        let observed_for_run = observed_principal.clone();
        let run: ScheduleRunFn = Arc::new(move |args: Box<dyn ScheduleHandlerArgs>| {
            let definition = definition_for_run.clone();
            let observed = observed_for_run.clone();
            Box::pin(async move {
                let app_auth = args.app_auth();
                *observed.lock() = Some(app_auth.principal_id.clone());
                args.to(&*definition, json!({ "channelId": "C0123ABC" }))
                    .send(
                        UserContent::text("post the digest"),
                        ProactiveSendOptions {
                            auth: Some(app_auth),
                            ..Default::default()
                        },
                    )
                    .await?;
                Ok(())
            })
        });

        let result = dispatcher
            .trigger(ScheduleDispatchInput {
                schedule_id: "daily-digest".to_string(),
                run: Some(run),
                markdown: None,
            })
            .await
            .unwrap();

        assert_eq!(observed_principal.lock().as_deref(), Some("eve:app"));
        assert_eq!(result.sessions().len(), 1);

        let created = runtime.created.lock().clone();
        assert_eq!(created.len(), 1);
        let token = created[0]
            .continuation_token
            .as_deref()
            .expect("a continuation token");
        let suffix = token
            .strip_prefix("slack:C0123ABC:")
            .unwrap_or_else(|| panic!("expected a slack:C0123ABC:<uuid> token, got {token}"));
        uuid::Uuid::parse_str(suffix).expect("a uuid suffix");
        assert_eq!(created[0].auth, Some(SCHEDULE_APP_AUTH.clone()));
    }

    #[tokio::test]
    async fn collects_wait_until_promises_so_the_caller_can_await_them() {
        let runtime = Arc::new(RecordingRuntime::default());
        let shared: SharedRuntime = runtime.clone();
        let dispatcher = ScheduleDispatcher::new(shared, Vec::new());

        // `ScheduleHandlerArgs::wait_until` takes a unit-returning `BoxFuture`, unlike JS's
        // `Promise<T>`, so eve's "resolves to `["done", 42]`" value check has no Rust
        // equivalent: only the task count and that they complete without panicking are checked.
        let run: ScheduleRunFn = Arc::new(|args: Box<dyn ScheduleHandlerArgs>| {
            Box::pin(async move {
                args.wait_until(Box::pin(async {}));
                args.wait_until(Box::pin(async {}));
                Ok(())
            })
        });

        let result = dispatcher
            .trigger(ScheduleDispatchInput {
                schedule_id: "background-job".to_string(),
                run: Some(run),
                markdown: None,
            })
            .await
            .unwrap();

        assert!(result.sessions().is_empty());
        assert_eq!(result.wait_until_tasks.len(), 2);
        for task in result.wait_until_tasks {
            task.await;
        }
    }

    #[tokio::test]
    async fn scopes_user_auth_sessions_started_through_wait_until_to_the_active_schedule() {
        let channel = slack_like_channel();
        let resolved = resolved_channel("slack", &channel);
        let runtime = Arc::new(ScheduleIdRecordingRuntime::default());
        let shared: SharedRuntime = runtime.clone();
        let dispatcher = ScheduleDispatcher::new(shared, vec![resolved]);

        let definition_for_run = channel.clone();
        let run: ScheduleRunFn = Arc::new(move |args: Box<dyn ScheduleHandlerArgs>| {
            let definition = definition_for_run.clone();
            Box::pin(async move {
                let target = args.to(&*definition, json!({ "channelId": "C0123ABC" }));
                args.wait_until(Box::pin(async move {
                    let _ = target
                        .send(
                            UserContent::text("run"),
                            ProactiveSendOptions {
                                auth: Some(schedule_owner_auth()),
                                ..Default::default()
                            },
                        )
                        .await;
                }));
                Ok(())
            })
        });

        let result = dispatcher
            .trigger(ScheduleDispatchInput {
                schedule_id: "dynamic-tasks".to_string(),
                run: Some(run),
                markdown: None,
            })
            .await
            .unwrap();

        for task in result.wait_until_tasks {
            task.await;
        }

        assert_eq!(
            runtime.observed.lock().clone(),
            vec![Some("dynamic-tasks".to_string())]
        );
        assert!(container::current_context().is_none());
    }

    #[tokio::test]
    async fn throws_when_ctx_to_channel_is_called_with_an_unregistered_channel() {
        let runtime = Arc::new(RecordingRuntime::default());
        let shared: SharedRuntime = runtime.clone();
        let dispatcher = ScheduleDispatcher::new(shared, Vec::new());
        let stranger = define_channel(ChannelDefinition::<()>::new(Vec::new()).kind_hint("x"));

        let run: ScheduleRunFn = Arc::new(move |args: Box<dyn ScheduleHandlerArgs>| {
            let stranger = stranger.clone();
            Box::pin(async move {
                args.to(&*stranger, json!({}))
                    .send(UserContent::text("x"), ProactiveSendOptions::default())
                    .await?;
                Ok(())
            })
        });

        let Err(error) = dispatcher
            .trigger(ScheduleDispatchInput {
                schedule_id: "stranger".to_string(),
                run: Some(run),
                markdown: None,
            })
            .await
        else {
            panic!("expected an unregistered channel error");
        };

        assert!(
            error.to_string().contains("not registered in this agent"),
            "{error}"
        );
    }
}

#[tokio::test]
async fn throws_when_neither_run_nor_markdown_is_provided() {
    let runtime = Arc::new(RecordingRuntime::default());
    let shared: SharedRuntime = runtime.clone();
    let dispatcher = ScheduleDispatcher::new(shared, Vec::new());

    let Err(error) = dispatcher
        .trigger(ScheduleDispatchInput {
            schedule_id: "empty".to_string(),
            run: None,
            markdown: None,
        })
        .await
    else {
        panic!("expected neither-run-nor-markdown to fail");
    };

    assert!(
        error
            .to_string()
            .contains("has neither \"run\" nor \"markdown\""),
        "{error}"
    );
}

#[tokio::test]
async fn forwards_the_schedule_send_schema_to_the_receiving_turn() {
    let schema = json!({"type":"object","properties":{"ok":{"type":"boolean"}}});
    for expected in [schema.clone(), serde_json::Value::Null] {
        let channel = slack_like_channel();
        let runtime = Arc::new(RecordingRuntime::unowned());
        let dispatcher =
            ScheduleDispatcher::new(runtime.clone(), vec![resolved_channel("slack", &channel)]);
        let output_schema = expected.as_object().cloned();
        let run: ScheduleRunFn = Arc::new(move |args| {
            let channel = channel.clone();
            let output_schema = output_schema.clone();
            Box::pin(async move {
                args.to(&*channel, json!({"channelId":"C1"}))
                    .send(
                        UserContent::text("work"),
                        ProactiveSendOptions {
                            auth: Some(args.app_auth()),
                            output_schema,
                            ..Default::default()
                        },
                    )
                    .await?;
                Ok(())
            })
        });
        dispatcher
            .trigger(ScheduleDispatchInput {
                schedule_id: "schema".into(),
                run: Some(run),
                markdown: None,
            })
            .await
            .unwrap();
        let created = runtime.created.lock();
        assert_eq!(
            created[0].input.output_schema,
            expected.as_object().cloned()
        );
        assert_eq!(created[0].auth, Some(SCHEDULE_APP_AUTH.clone()));
    }
}

#[tokio::test]
async fn unsupported_profile_rejects_before_authored_schedule_effects() {
    let runtime = Arc::new(RecordingRuntime {
        unsupported_delivery: true,
        ..Default::default()
    });
    let effects = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let observed = effects.clone();
    let dispatcher = ScheduleDispatcher::new(runtime.clone(), Vec::new());
    let outcome = dispatcher
        .trigger(ScheduleDispatchInput {
            schedule_id: "unsupported".into(),
            markdown: None,
            run: Some(Arc::new(move |_| {
                observed.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                Box::pin(async { Ok(()) })
            })),
        })
        .await;
    assert!(outcome.is_err());
    assert_eq!(effects.load(std::sync::atomic::Ordering::SeqCst), 0);
    assert!(runtime.created.lock().is_empty());
}

#[tokio::test]
async fn dynamic_collection_requires_the_exact_admitted_receipt_not_only_its_session() {
    let channel = slack_like_channel();
    let runtime = Arc::new(RecordingRuntime::default());
    let to = create_cross_channel_to_fn(
        runtime,
        to_cross_channel_targets(&[resolved_channel("slack", &channel)]),
    );
    let handle = to(&*channel, json!({"channelId":"C1"})).unwrap();
    let collected = Arc::new(Mutex::new(Vec::new()));
    let admitted = Arc::new(Mutex::new(std::collections::BTreeSet::from([(
        "session-1".into(),
        "different-delivery".into(),
    )])));
    let target = CollectingTarget {
        handle,
        sessions: collected.clone(),
        created_deliveries: Some(admitted.clone()),
    };
    let error = target
        .send("work".into(), Default::default())
        .await
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("outside its scoped create operation")
    );
    assert!(collected.lock().is_empty());
    admitted
        .lock()
        .insert(("session-1".into(), "fixture-delivery".into()));
    let work = target
        .send("work".into(), Default::default())
        .await
        .unwrap();
    assert_eq!(collected.lock()[0].receipt(), work.receipt());
}
