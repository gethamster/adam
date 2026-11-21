//! Port of eve's `execution/tasks/child/notify.test.ts`.
//!
//! eve mocks `resumeSessionInbox`, `resumeWorkflowToolRunAnswers` and `submitActivity` and
//! asserts on the mock's recorded calls. adam has no such module-level mock seam, so this harness
//! parks a real hook on a real in-memory [`adam_workflow::Engine`] (mirroring
//! `crates/adam-session/tests/support/mod.rs`'s approach for the parent-task tests) and asserts
//! on the payload the parked run actually received once driven to completion.

#[path = "support/mod.rs"]
mod support;

use std::sync::Arc;

use adam_protocol::{
    InputResponse, TaskErrorOutput, TaskInboundAnswerInput, TaskMetadata, TaskResultOutput,
    TaskView, TaskViewState, WorkflowToolAgentRequest, WorkflowToolExecution, WorkflowToolRunRef,
    WorkflowToolRunRequestMessage,
};
use adam_session::session_inbox::address::{
    SessionInboxAddress, session_command_hook_token, session_inbox_hook_token,
};
use adam_session::tasks::child::{
    DeliverTaskInputOutcome, RemoteTaskInputDelivery, TaskParentNotification,
    deliver_task_input_responses_step, notify_task_parent, project_task_activity,
};
use adam_workflow::{Engine, HookOptions, StartOptions};
use serde_json::{Value as JsonValue, json};

fn metadata() -> TaskMetadata {
    TaskMetadata {
        kind: "tool".into(),
        name: "reviewer".into(),
        extra: Default::default(),
    }
}

fn completed_view() -> TaskView {
    TaskView {
        task_id: "task-1".into(),
        metadata: metadata(),
        usage: None,
        state: TaskViewState::Completed {
            last_output: TaskResultOutput {
                output_type: Default::default(),
                data: json!("done"),
            },
        },
    }
}

/// Parks a run whose hook is the session-inbox physical token derived from `logical_token`
/// (what [`notify_task_parent`] and the local branch of [`deliver_task_input_responses_step`]
/// address through `resume_session_inbox`).
async fn park_hook(logical_token: &str) -> (Arc<Engine>, String) {
    // `resume_session_inbox` reads the owning session id back off the hook's own metadata for a
    // bare-token address; a real session-inbox hook always carries it (`create_session_inbox`).
    let metadata = json!({ "sessionId": "sess-1" });
    park_hook_with_metadata(&session_inbox_hook_token(logical_token), Some(metadata)).await
}

/// Parks a run whose hook is exactly `token` (no session-inbox wrapping) — what the
/// workflow-tool-run answer-hook branch of [`deliver_task_input_responses_step`] resumes
/// directly through `engine.resume_hook`.
async fn park_hook_raw(token: &str) -> (Arc<Engine>, String) {
    park_hook_with_metadata(token, None).await
}

async fn park_hook_with_metadata(
    token: &str,
    metadata: Option<JsonValue>,
) -> (Arc<Engine>, String) {
    let engine = support::build_engine();
    let run_id = "notify-target".to_string();
    let workflow_id = format!("workflow//adam-session-tests//{run_id}");
    let hook_token = token.to_string();
    engine
        .registry()
        .register_fn(workflow_id.clone(), move |ctx, _input| {
            let hook_token = hook_token.clone();
            let metadata = metadata.clone();
            Box::pin(async move {
                let hook = ctx.create_hook(HookOptions {
                    token: Some(hook_token),
                    metadata,
                    ..Default::default()
                });
                let payload = hook.next().await?;
                Ok(payload)
            })
        });
    let handle = engine
        .start(
            &workflow_id,
            JsonValue::Null,
            StartOptions {
                run_id: Some(run_id.clone()),
                ..StartOptions::default()
            },
        )
        .await
        .expect("start parked run");
    engine.drive(handle.run_id()).await.expect("drive to park");
    (engine, run_id)
}

async fn drive_and_read(engine: &Arc<Engine>, run_id: &str) -> JsonValue {
    engine.drive(run_id).await.expect("drive to completion");
    let handle = engine.get_run(run_id);
    handle.return_value().await.expect("run completes")
}

mod notify_task_parent_tests {
    use super::*;

    #[tokio::test]
    async fn preserves_the_payload_and_deduplication_identity() {
        let token = "parent-token";
        let (engine, run_id) = park_hook(token).await;
        notify_task_parent(
            &engine,
            token,
            TaskParentNotification::View {
                view: completed_view(),
                update: None,
            },
        )
        .await
        .expect("notify succeeds");
        let received = drive_and_read(&engine, &run_id).await;
        assert_eq!(received["kind"], json!("send"));
        assert_eq!(received["taskDeliveryId"], json!("task-1:ready:completed"));
        assert_eq!(
            received["payload"]["message"],
            json!("Background task task-1 (reviewer) is completed.\n\nResult:\ndone")
        );
        assert_eq!(
            received["payload"]["task"]["views"][0]["taskId"],
            json!("task-1")
        );
    }

    #[tokio::test]
    async fn tolerates_an_ended_parent() {
        // No hook was ever created at this token: resume_hook reports it not found, which
        // resume_session_inbox surfaces as an inactive command target.
        let engine = support::build_engine();
        let result = notify_task_parent(
            &engine,
            "parent-token",
            TaskParentNotification::View {
                view: completed_view(),
                update: None,
            },
        )
        .await;
        assert!(result.is_ok(), "an ended parent is tolerated: {result:?}");
    }

    #[tokio::test]
    async fn propagates_transient_delivery_failures_so_the_durable_step_can_retry() {
        // The hook exists (unlike `tolerates_an_ended_parent`), but carries no `sessionId`
        // metadata, so `require_session_id` fails with a plain `SessionError` instead of
        // `HookNotFound`; `notify_task_parent` must propagate that, not swallow it.
        let token = "parent-token";
        let physical = session_inbox_hook_token(token);
        let (engine, _run_id) = park_hook_with_metadata(&physical, None).await;
        let result = notify_task_parent(
            &engine,
            token,
            TaskParentNotification::View {
                view: completed_view(),
                update: None,
            },
        )
        .await;
        assert!(result.is_err(), "a non-HookNotFound failure must propagate");
    }

    #[tokio::test]
    async fn independent_input_sources_at_equal_coordinates_have_distinct_delivery_shares() {
        async fn delivered(source: Option<&str>) -> JsonValue {
            let token = "parent-token";
            let (engine, run_id) = park_hook(token).await;
            let request: WorkflowToolRunRequestMessage = serde_json::from_value(json!({
                "inputSource":source,
                "from":{"callId":"call-1","execution":"background","input":{},"runId":"run-1","sequence":0,"stepIndex":0,"toolName":"research","turnId":"turn-1"},
                "replyTo":"shared-child",
                "requestOwner":{"callId":"child-call","childSessionId":"child","turnId":"child-turn"},
                "requestCoordinates":{"turnId":"child-turn","stepIndex":2,"sequence":3},
                "request":{"kind":"input-batch","requests":[{"requestId":source.unwrap_or("legacy"),"kind":"question","prompt":"Continue?","action":{"kind":"tool-call","callId":"ask","toolName":"ask","input":{}}}]}
            })).unwrap();
            notify_task_parent(
                &engine,
                token,
                TaskParentNotification::Request {
                    task_id: "task-1".into(),
                    request,
                },
            )
            .await
            .unwrap();
            drive_and_read(&engine, &run_id).await
        }
        let alice = delivered(Some("alice")).await;
        let bob = delivered(Some("bob")).await;
        assert_ne!(alice["taskDeliveryId"], bob["taskDeliveryId"]);
        for (message, source) in [(&alice, "alice"), (&bob, "bob")] {
            let input = &message["payload"]["task"]["inputRequests"][0];
            assert_eq!(
                input["inputSource"],
                serde_json::to_string(&json!(["workflow-tool", "run-1", source])).unwrap()
            );
            assert_eq!(input["requestOwner"]["childSessionId"], "child");
        }
        assert_eq!(
            delivered(None).await["taskDeliveryId"],
            "task-1:input:child-turn:2:3"
        );
    }

    #[tokio::test]
    async fn forwards_an_agent_invocation_through_the_typed_task_envelope() {
        let token = "parent-token";
        let (engine, run_id) = park_hook(token).await;
        let request = WorkflowToolRunRequestMessage {
            input_source: None,
            request_owner: None,
            from: WorkflowToolRunRef {
                call_id: "call-1".into(),
                execution: WorkflowToolExecution::Background,
                input: Default::default(),
                run_id: "run-1".into(),
                sequence: 0,
                step_index: 0,
                tool_name: "research".into(),
                turn_id: "turn-1".into(),
                task_id: None,
            },
            reply_to: "agent-reply".into(),
            request: adam_protocol::WorkflowToolRequest::Agent(
                WorkflowToolAgentRequest::AgentInvoke {
                    input: adam_protocol::InternalAgentInput {
                        model: None,
                        agent_id: None,
                        message: adam_protocol::UserContent::text("Find it"),
                        output_schema: None,
                        target: "research".into(),
                    },
                    invocation_id: "call-1:research".into(),
                },
            ),
            request_coordinates: None,
        };
        notify_task_parent(
            &engine,
            token,
            TaskParentNotification::Request {
                task_id: "task-1".into(),
                request,
            },
        )
        .await
        .expect("notify succeeds");
        let received = drive_and_read(&engine, &run_id).await;
        assert_eq!(
            received["taskDeliveryId"],
            json!("task-1:agent:run-1:call-1:research")
        );
        let delivered = &received["payload"]["task"]["agentRequests"][0];
        assert_eq!(delivered["taskId"], json!("task-1"));
        assert_eq!(delivered["replyTo"], json!("agent-reply"));
        assert_eq!(
            delivered["request"]["invocationId"],
            json!("call-1:research")
        );
    }
}

mod project_task_activity_tests {
    use super::*;
    use adam_protocol::activity::{ActivityEventV1, ActivityWorkKind, ActivityWorkPhase};
    use adam_protocol::{ActivityObserverConfig, ActivitySinkV1, activity::ActivityVersion1};

    fn sink() -> ActivitySinkV1 {
        ActivitySinkV1 {
            url: "https://parent.example/eve/v1/activity/abcdefghijklmnopqrstuvwxyz123456".into(),
            version: ActivityVersion1,
        }
    }

    #[test]
    fn projects_terminal_task_settlement() {
        let observer = ActivityObserverConfig {
            sink: sink(),
            work_identity: Some(adam_protocol::activity::ActivityWorkIdentityV1 {
                extra: Default::default(),
                call_id: None,
                id: "work:task".into(),
                kind: ActivityWorkKind::Task,
                label: None,
                name: None,
                parent_id: None,
                root_session_id: "root".into(),
                root_turn_id: "turn".into(),
                session_id: None,
                turn_id: None,
            }),
        };
        let events = project_task_activity(
            Some(&observer),
            "2026-01-01T00:00:00.000Z",
            &completed_view(),
        );
        assert_eq!(events.len(), 1);
        match &events[0] {
            ActivityEventV1::WorkSettled {
                outcome, work_id, ..
            } => {
                assert_eq!(*outcome, ActivityWorkPhase::Completed);
                assert_eq!(work_id, "work:task");
            }
            other => panic!("expected work.settled, got {other:?}"),
        }
    }

    #[test]
    fn projects_task_work_when_execution_starts() {
        let work_identity = adam_protocol::activity::ActivityWorkIdentityV1 {
            extra: Default::default(),
            call_id: None,
            id: "work:task".into(),
            kind: ActivityWorkKind::Task,
            label: None,
            name: Some("export".into()),
            parent_id: Some("work:root".into()),
            root_session_id: "root".into(),
            root_turn_id: "turn".into(),
            session_id: None,
            turn_id: None,
        };
        let observer = ActivityObserverConfig {
            sink: sink(),
            work_identity: Some(work_identity.clone()),
        };
        let view = TaskView {
            task_id: "task-1".into(),
            metadata: metadata(),
            usage: None,
            state: TaskViewState::Working,
        };
        let events = project_task_activity(Some(&observer), "2026-01-01T00:00:00.000Z", &view);
        assert_eq!(
            events,
            vec![ActivityEventV1::WorkStarted {
                event_id: "work:task:started".into(),
                started_at: "2026-01-01T00:00:00.000Z".into(),
                work: work_identity,
            }]
        );
    }

    #[test]
    fn does_nothing_without_activity_observation() {
        let view = TaskView {
            task_id: "task-1".into(),
            metadata: metadata(),
            usage: None,
            state: TaskViewState::Working,
        };
        assert_eq!(
            project_task_activity(None, "2026-01-01T00:00:00.000Z", &view),
            Vec::new()
        );
    }
}

mod format_task_notification_tests {
    use super::*;
    use adam_tasks::notification::format_task_notification;

    #[test]
    fn includes_terminal_output_in_the_parent_notification() {
        let string_view = TaskView {
            task_id: "task-1".into(),
            metadata: metadata(),
            usage: None,
            state: TaskViewState::Completed {
                last_output: TaskResultOutput {
                    output_type: Default::default(),
                    data: json!("ship it"),
                },
            },
        };
        assert_eq!(
            format_task_notification(&string_view),
            "Background task task-1 (reviewer) is completed.\n\nResult:\nship it"
        );

        let object_view = TaskView {
            task_id: "task-1".into(),
            metadata: metadata(),
            usage: None,
            state: TaskViewState::Completed {
                last_output: TaskResultOutput {
                    output_type: Default::default(),
                    data: json!({ "verdict": "ship" }),
                },
            },
        };
        assert_eq!(
            format_task_notification(&object_view),
            "Background task task-1 (reviewer) is completed.\n\nResult:\n{\"verdict\":\"ship\"}"
        );

        let failed_view = TaskView {
            task_id: "task-1".into(),
            metadata: metadata(),
            usage: None,
            state: TaskViewState::Failed {
                last_output: TaskErrorOutput {
                    output_type: Default::default(),
                    data: json!({ "code": "FAILED" }),
                },
            },
        };
        assert_eq!(
            format_task_notification(&failed_view),
            "Background task task-1 (reviewer) failed.\n\nError:\n{\"code\":\"FAILED\"}"
        );
    }

    #[test]
    fn reports_cancellation_without_inventing_output() {
        let view = TaskView {
            task_id: "task-1".into(),
            metadata: metadata(),
            usage: None,
            state: TaskViewState::Cancelled,
        };
        assert_eq!(
            format_task_notification(&view),
            "Background task task-1 (reviewer) is cancelled."
        );
    }
}

mod deliver_task_input_responses_step_tests {
    use super::*;

    fn answer() -> TaskInboundAnswerInput {
        TaskInboundAnswerInput {
            forwarding_id: None,
            workflow_responder: None,
            remote_target: None,
            auth: None,
            child_continuation_token: "eve:eve:op:0123456789abcdef0123456789abcdef".into(),
            child_session_inbox: None,
            child_response_url: None,
            input_responses: vec![
                InputResponse {
                    option_id: Some("approve".into()),
                    request_id: "req-1".into(),
                    text: None,
                },
                InputResponse {
                    option_id: None,
                    request_id: "stale".into(),
                    text: Some("ignore".into()),
                },
            ],
            kind: Default::default(),
            task_id: "task-1".into(),
        }
    }

    #[tokio::test]
    async fn answer_hook_projects_accepted_provenance_and_rejects_malformed_auth() {
        let actor: adam_protocol::SessionAuthContext = serde_json::from_value(json!({
            "authenticator":"verified","issuer":"fixture","principalId":"answerer","principalType":"user",
            "attributes":{"private":"never-publish-canary"}
        })).unwrap();
        let forwarded = adam_protocol::ResponderIdentity {
            principal_id: "forwarded".into(),
            ..adam_protocol::ResponderIdentity::from(&actor)
        };
        for (auth, expected) in [
            (
                Some(serde_json::to_value(&actor).unwrap()),
                Some("answerer"),
            ),
            (Some(JsonValue::Null), None),
            (None, Some("forwarded")),
        ] {
            let token = "private-answer";
            let (engine, run_id) = park_hook_raw(token).await;
            let mut input = answer();
            input.child_continuation_token = token.into();
            input.auth = Some(json!({"principalId":"forged"}));
            assert!(
                deliver_task_input_responses_step(
                    &engine,
                    "parent",
                    None,
                    &input,
                    Some(&run_id),
                    &["req-1".into()]
                )
                .await
                .is_err()
            );
            input.auth = auth;
            input.workflow_responder = Some(forwarded.clone());
            deliver_task_input_responses_step(
                &engine,
                "parent",
                None,
                &input,
                Some(&run_id),
                &["req-1".into()],
            )
            .await
            .unwrap();
            let payload = drive_and_read(&engine, &run_id).await;
            assert_eq!(payload["responder"]["principalId"].as_str(), expected);
            assert!(!payload.to_string().contains("never-publish-canary"));
        }
    }

    #[tokio::test]
    async fn delivers_a_local_child_answer_through_the_child_session_inbox() {
        let answer = answer();
        let (engine, run_id) = park_hook(&answer.child_continuation_token).await;
        let outcome = deliver_task_input_responses_step(
            &engine,
            "parent",
            None,
            &answer,
            None,
            &["req-1".to_string()],
        )
        .await
        .expect("delivery succeeds");
        assert!(outcome.is_delivered());
        let received = drive_and_read(&engine, &run_id).await;
        let delivery_id = received["taskDeliveryId"].as_str().expect("delivery ID");
        assert!(delivery_id.starts_with("task-1:answer:"));
        assert_eq!(delivery_id.len(), "task-1:answer:".len() + 64);
        assert_eq!(
            received["payload"]["inputResponses"],
            json!([{ "optionId": "approve", "requestId": "req-1" }])
        );
    }

    #[tokio::test]
    async fn answer_delivery_identity_is_stable_for_retries_and_distinct_for_new_answers() {
        let mut ids = Vec::new();
        for (person, option) in [
            ("user-1", "approve"),
            ("user-1", "approve"),
            ("user-2", "approve"),
            ("user-1", "cancel"),
        ] {
            let mut answer = answer();
            answer.auth = Some(json!({ "attributes": {}, "authenticator": "test",
                "principalId": person, "principalType": "user" }));
            answer.input_responses[0].option_id = Some(option.into());
            let (engine, run_id) = park_hook(&answer.child_continuation_token).await;
            deliver_task_input_responses_step(
                &engine,
                "parent",
                None,
                &answer,
                None,
                &["req-1".into()],
            )
            .await
            .expect("answer delivered");
            let received = drive_and_read(&engine, &run_id).await;
            ids.push(received["taskDeliveryId"].as_str().unwrap().to_owned());
        }
        assert_eq!(ids[0], ids[1], "the same durable answer keeps its identity");
        assert_ne!(
            ids[0], ids[2],
            "another authenticated responder gets a new delivery"
        );
        assert_ne!(ids[0], ids[3], "a changed decision gets a new delivery");
    }

    #[tokio::test]
    async fn uses_the_persisted_child_address_after_its_continuation_alias_changes() {
        let mut answer = answer();
        answer.child_session_inbox = Some(SessionInboxAddress {
            session_id: "original-child".into(),
        });
        let physical = session_inbox_hook_token(&session_command_hook_token("original-child"));
        let (engine, run_id) =
            park_hook_with_metadata(&physical, Some(json!({ "sessionId": "original-child" })))
                .await;

        let outcome = deliver_task_input_responses_step(
            &engine,
            "parent",
            None,
            &answer,
            None,
            &["req-1".to_string()],
        )
        .await
        .expect("delivery succeeds");
        assert!(outcome.is_delivered());
        let received = drive_and_read(&engine, &run_id).await;
        assert_eq!(
            received["payload"]["inputResponses"],
            json!([{ "optionId": "approve", "requestId": "req-1" }])
        );
    }

    struct FakeRemote {
        ok: bool,
    }
    impl RemoteTaskInputDelivery for FakeRemote {
        fn post_input_responses<'a>(
            &'a self,
            _url: &'a str,
            _input_responses: &'a [InputResponse],
        ) -> adam_definitions::BoxFuture<'a, Result<DeliverTaskInputOutcome, String>> {
            let ok = self.ok;
            Box::pin(async move {
                Ok(if ok {
                    DeliverTaskInputOutcome::Delivered { receipt: None }
                } else {
                    DeliverTaskInputOutcome::Unreachable
                })
            })
        }
    }

    #[tokio::test]
    async fn posts_a_remote_child_answer_to_its_narrowed_task_input_route() {
        let mut answer = answer();
        answer.child_response_url = Some("https://remote.example/eve/v1/task-input/token".into());
        let engine = support::build_engine();
        let remote = FakeRemote { ok: true };
        let outcome = deliver_task_input_responses_step(
            &engine,
            "parent",
            Some(&remote),
            &answer,
            None,
            &["req-1".to_string()],
        )
        .await
        .expect("delivery succeeds");
        assert!(outcome.is_delivered());
    }

    #[tokio::test]
    async fn keeps_the_task_blocked_when_a_remote_child_no_longer_has_a_pending_input() {
        let mut answer = answer();
        answer.child_response_url = Some("https://remote.example/eve/v1/task-input/token".into());
        let engine = support::build_engine();
        let remote = FakeRemote { ok: false };
        let outcome = deliver_task_input_responses_step(
            &engine,
            "parent",
            Some(&remote),
            &answer,
            None,
            &["req-1".to_string()],
        )
        .await
        .expect("delivery succeeds");
        assert_eq!(outcome, DeliverTaskInputOutcome::Unreachable);
    }

    #[tokio::test]
    async fn resumes_a_workflow_tools_private_answer_hook_directly() {
        let mut answer = answer();
        answer.child_continuation_token = "eve:workflow-tool-run-answer:run-1:0".into();
        let (engine, run_id) = park_hook_raw(&answer.child_continuation_token).await;
        let outcome = deliver_task_input_responses_step(
            &engine,
            "parent",
            None,
            &answer,
            Some("run-1"),
            &["req-1".to_string()],
        )
        .await
        .expect("delivery succeeds");
        assert!(outcome.is_delivered());
        let received = drive_and_read(&engine, &run_id).await;
        assert_eq!(received, json!({ "optionId": "approve", "text": null }));
    }
}

mod emit_task_activity_step_tests {
    //! eve: `describe("emitTaskActivityStep")`.

    use super::*;
    use adam_definitions::BoxFuture;
    use adam_protocol::activity::{
        ActivityEventV1, ActivityVersion1, ActivityWorkIdentityV1, ActivityWorkKind,
    };
    use adam_protocol::{ActivityObserverConfig, ActivitySinkV1};
    use adam_session::tasks::child::{TaskActivitySubmitter, emit_task_activity_step};
    use chrono::{DateTime, TimeZone, Utc};
    use parking_lot::Mutex;
    use tokio::sync::oneshot;

    /// Records each submission, then parks until the test releases it.
    struct GatedSubmitter {
        submitted: Mutex<Option<oneshot::Sender<Vec<ActivityEventV1>>>>,
        release: Mutex<Option<oneshot::Receiver<()>>>,
    }

    impl TaskActivitySubmitter for GatedSubmitter {
        fn now(&self) -> DateTime<Utc> {
            Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap()
        }

        fn submit<'a>(
            &'a self,
            _sink: &'a ActivitySinkV1,
            events: Vec<ActivityEventV1>,
        ) -> BoxFuture<'a, ()> {
            Box::pin(async move {
                if let Some(submitted) = self.submitted.lock().take() {
                    let _ = submitted.send(events);
                }
                let release = self.release.lock().take();
                if let Some(release) = release {
                    let _ = release.await;
                }
            })
        }
    }

    fn observer() -> ActivityObserverConfig {
        ActivityObserverConfig {
            sink: ActivitySinkV1 {
                url: "https://parent.example/eve/v1/activity/abcdefghijklmnopqrstuvwxyz123456"
                    .into(),
                version: ActivityVersion1,
            },
            work_identity: Some(ActivityWorkIdentityV1 {
                extra: Default::default(),
                call_id: Some("task-1".into()),
                id: "work:task".into(),
                kind: ActivityWorkKind::Task,
                label: None,
                name: Some("reviewer".into()),
                parent_id: Some("work:root".into()),
                root_session_id: "root".into(),
                root_turn_id: "turn".into(),
                session_id: None,
                turn_id: None,
            }),
        }
    }

    #[tokio::test]
    async fn waits_for_best_effort_activity_submission_before_the_step_finishes() {
        let (submitted_tx, submitted_rx) = oneshot::channel();
        let (release_tx, release_rx) = oneshot::channel();
        let submitter = Arc::new(GatedSubmitter {
            submitted: Mutex::new(Some(submitted_tx)),
            release: Mutex::new(Some(release_rx)),
        });
        let finished = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let step = tokio::spawn({
            let submitter = submitter.clone();
            let finished = finished.clone();
            async move {
                let observer = observer();
                emit_task_activity_step(&completed_view(), Some(&observer), Some(&*submitter))
                    .await;
                finished.store(true, std::sync::atomic::Ordering::SeqCst);
            }
        });
        let events = submitted_rx.await.expect("the step submitted");
        assert_eq!(
            events,
            vec![ActivityEventV1::WorkSettled {
                event_id: "work:task:settled:completed".into(),
                outcome: adam_protocol::activity::ActivityWorkPhase::Completed,
                settled_at: "2026-01-01T00:00:00.000Z".into(),
                work_id: "work:task".into(),
            }]
        );
        tokio::task::yield_now().await;
        assert!(!finished.load(std::sync::atomic::Ordering::SeqCst));
        release_tx.send(()).expect("the submission is parked");
        step.await.expect("the step finishes");
        assert!(finished.load(std::sync::atomic::Ordering::SeqCst));
    }

    #[tokio::test]
    async fn submits_nothing_without_a_submitter_or_a_work_identity() {
        let unidentified = ActivityObserverConfig {
            work_identity: None,
            ..observer()
        };
        let (submitted_tx, mut submitted_rx) = oneshot::channel();
        let submitter = GatedSubmitter {
            submitted: Mutex::new(Some(submitted_tx)),
            release: Mutex::new(None),
        };
        emit_task_activity_step(&completed_view(), Some(&unidentified), Some(&submitter)).await;
        emit_task_activity_step(&completed_view(), None, Some(&submitter)).await;
        emit_task_activity_step(&completed_view(), Some(&observer()), None).await;
        assert!(submitted_rx.try_recv().is_err());
    }
}
