//! Settled reply acknowledgements never suppress failed interaction delivery.
#![allow(clippy::disallowed_methods)]

use super::*;
use crate::callback_step::{
    REMOTE_CALLBACK_NOT_PENDING, REMOTE_CALLBACK_NOT_PENDING_MESSAGE, is_callback_not_pending,
};
use crate::http::testing::FakeRemoteHttp;
use crate::http::{HttpError, HttpResponse, RedirectPolicy};
use serde_json::json;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

const URL: &str = "https://caller.example/eve/v1/callback/private-parent-token";
fn caller() -> TurnCaller {
    serde_json::from_value(json!({"callId":"call-remote", "subagentName":"remote", "replyTo":{"kind":"callback","token":"private-parent-token","url":URL}})).unwrap()
}
fn result(failed: bool) -> SubagentChildResult {
    create_settled_turn_result(
        &caller(),
        if failed {
            TurnLifecycle::Terminal
        } else {
            TurnLifecycle::Parked
        },
        &SettledTurnNotification {
            output: json!("private-child-answer"),
            is_error: failed,
            usage: None,
        },
    )
}
fn not_pending() -> HttpResponse {
    HttpResponse { status:404, body: json!({"code":REMOTE_CALLBACK_NOT_PENDING,"error":REMOTE_CALLBACK_NOT_PENDING_MESSAGE,"ok":false}).to_string() }
}

#[test]
fn recognizes_only_documented_not_pending_http_responses() {
    assert!(is_callback_not_pending(&not_pending()));
    assert!(is_callback_not_pending(&HttpResponse {
        status: 404,
        body: json!({"error":REMOTE_CALLBACK_NOT_PENDING_MESSAGE}).to_string()
    }));
    for response in [
        HttpResponse {
            status: 503,
            ..not_pending()
        },
        HttpResponse {
            status: 200,
            ..not_pending()
        },
        HttpResponse {
            status: 404,
            body: "Not Found".into(),
        },
        HttpResponse {
            status: 404,
            body: json!({"error":"Session callback not pending"}).to_string(),
        },
        HttpResponse {
            status: 404,
            body: json!({"message":REMOTE_CALLBACK_NOT_PENDING_MESSAGE}).to_string(),
        },
        HttpResponse {
            status: 404,
            body: json!({"nested":{"code":REMOTE_CALLBACK_NOT_PENDING}}).to_string(),
        },
        HttpResponse {
            status: 404,
            body: json!([{"code":REMOTE_CALLBACK_NOT_PENDING}]).to_string(),
        },
    ] {
        assert!(
            !is_callback_not_pending(&response),
            "unrecognized acknowledgement must fail normally"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn delivers_once_when_the_parent_registers_during_the_retry_window() {
    let attempts = Arc::new(AtomicUsize::new(0));
    let delivered = Arc::new(AtomicUsize::new(0));
    let counted = attempts.clone();
    let accepted = delivered.clone();
    let http = FakeRemoteHttp::responding(move |_| {
        if counted.fetch_add(1, Ordering::SeqCst) < 2 {
            Ok(not_pending())
        } else {
            accepted.fetch_add(1, Ordering::SeqCst);
            Ok(HttpResponse {
                status: 202,
                body: String::new(),
            })
        }
    });
    let started = tokio::time::Instant::now();
    post_turn_callback(&http, URL, &result(false), "child-session")
        .await
        .unwrap();
    assert_eq!(attempts.load(Ordering::SeqCst), 3);
    assert_eq!(delivered.load(Ordering::SeqCst), 1);
    assert_eq!(started.elapsed(), std::time::Duration::from_millis(750));
    let requests = http.requests();
    assert!(
        requests.windows(2).all(|pair| pair[0] == pair[1]),
        "retry exact same settled payload"
    );
    assert!(
        requests
            .iter()
            .all(|request| request.callback && request.redirect == RedirectPolicy::Error)
    );
}

#[tokio::test(start_paused = true)]
async fn terminal_acknowledgements_finish_only_after_the_full_bounded_window_and_log_no_capability()
{
    for body in [
        not_pending().body,
        json!({"error":REMOTE_CALLBACK_NOT_PENDING_MESSAGE,"ok":false}).to_string(),
    ] {
        for failed in [false, true] {
            let http = FakeRemoteHttp::constant(404, body.clone());
            let (_guard, logs) = crate::callback_step::tests::capture_logs();
            let started = tokio::time::Instant::now();
            post_turn_callback(&http, URL, &result(failed), "child-session")
                .await
                .unwrap();
            assert_eq!(http.requests().len(), 6);
            assert_eq!(started.elapsed(), std::time::Duration::from_millis(7750));
            let text = format!("{:?}", logs.lock().unwrap());
            assert!(text.contains("turn caller no longer waits for this result"));
            assert!(text.contains("call-remote"));
            assert!(!text.contains("private-parent-token"));
            assert!(!text.contains("private-child-answer"));
        }
    }
}

#[tokio::test(start_paused = true)]
async fn unknown_responses_and_transport_failures_leave_normal_step_failure_ownership() {
    for response in [
        HttpResponse {
            status: 404,
            body: "Not Found".into(),
        },
        HttpResponse {
            status: 503,
            ..not_pending()
        },
        HttpResponse {
            status: 404,
            body: json!({"error":"Session callback not pending"}).to_string(),
        },
    ] {
        let http = FakeRemoteHttp::constant(response.status, response.body);
        assert!(
            post_turn_callback(&http, URL, &result(false), "child-session")
                .await
                .is_err()
        );
        assert_eq!(http.requests().len(), 1);
    }
    for error in [
        HttpError::new("CALLBACK_NOT_PENDING"),
        HttpError::blocked_destination(),
    ] {
        let unsafe_destination = error.is_unsafe_destination();
        let http = FakeRemoteHttp::responding(move |_| {
            Err(if unsafe_destination {
                HttpError::blocked_destination()
            } else {
                HttpError::new("CALLBACK_NOT_PENDING")
            })
        });
        assert!(
            post_turn_callback(&http, URL, &result(false), "child-session")
                .await
                .is_err()
        );
        assert_eq!(http.requests().len(), 1);
    }
    let redirect = FakeRemoteHttp::constant(302, String::new());
    assert!(
        post_turn_callback(&redirect, URL, &result(false), "child-session")
            .await
            .unwrap_err()
            .contains("unexpected redirect")
    );
    assert_eq!(redirect.requests().len(), 1);
}

#[tokio::test(start_paused = true)]
async fn strict_interaction_and_session_callbacks_do_not_drop_not_pending_responses() {
    let callback:SessionCallback=serde_json::from_value(json!({"callId":"call-remote","subagentName":"remote","taskId":"task-1","token":"private-parent-token","url":URL})).unwrap();
    let http = FakeRemoteHttp::constant(404, not_pending().body);
    let event = crate::callback_step::TaskCallbackEvent::InputRequested(json!({"requests":[]}));
    assert!(
        crate::callback_step::fire_task_event_callback(
            &http,
            &callback,
            "child-token",
            "child-session",
            &event
        )
        .await
        .is_err()
    );
    assert_eq!(http.requests().len(), 1);
    let context = json!({"eve.sessionId":"child-session","eve.sessionCallback":callback})
        .as_object()
        .unwrap()
        .clone();
    assert!(
        crate::callback_step::fire_session_callback(
            &http,
            &context,
            Some(&json!("result")),
            None,
            None
        )
        .await
        .is_err()
    );
    assert_eq!(http.requests().len(), 2);
}

#[tokio::test(start_paused = true)]
async fn abandoning_the_notification_future_stops_retry_admission() {
    use futures::FutureExt;
    let http = FakeRemoteHttp::constant(404, not_pending().body);
    let value = result(false);
    let mut notify = Box::pin(post_turn_callback(&http, URL, &value, "child-session"));
    assert!(notify.as_mut().now_or_never().is_none());
    assert_eq!(http.requests().len(), 1);
    drop(notify);
    tokio::time::advance(std::time::Duration::from_secs(20)).await;
    assert_eq!(http.requests().len(), 1);
}

#[tokio::test(start_paused = true)]
async fn native_notification_step_preserves_the_child_and_replay_does_not_resend_a_settled_reply() {
    use crate::child_runtime::SubagentTierConfig;
    use crate::runtime::SubagentChildRuntime;
    use adam_harness::types::SettledTurn;
    use adam_runtime::artifacts_source::RuntimeCompiledArtifactsSource;
    use adam_session::child_session_runtime::{
        CallerLifecycle, ChildSessionRuntime, NotifyTurnCallerInput,
    };
    use adam_workflow::{
        Engine, EngineConfig, HookOptions, MemoryStore, RunStatus, StartOptions, StepError,
        WorkflowRegistry,
    };

    for late_registration in [false, true] {
        let attempts = Arc::new(AtomicUsize::new(0));
        let counted = attempts.clone();
        let http = Arc::new(FakeRemoteHttp::responding(move |_| {
            let attempt = counted.fetch_add(1, Ordering::SeqCst);
            Ok(if late_registration && attempt >= 2 {
                HttpResponse {
                    status: 202,
                    body: String::new(),
                }
            } else {
                not_pending()
            })
        }));
        let registry = WorkflowRegistry::new();
        let engine = Engine::new(
            Arc::new(MemoryStore::new()),
            registry,
            EngineConfig::for_deployment("callback-fixture"),
        );
        let runtime = SubagentChildRuntime::new(
            SubagentTierConfig::new(engine.clone(), RuntimeCompiledArtifactsSource::Bundled)
                .with_http(http.clone()),
        );
        let weak = Arc::downgrade(&runtime);
        const WORKFLOW: &str = "workflow//adam-subagents-tests//settled-callback";
        engine.registry().register_fn(WORKFLOW, move |ctx, _| {
            let runtime = weak
                .upgrade()
                .expect("owning runtime stays alive during the native journey");
            Box::pin(async move {
                let child_session_id = ctx.run_id();
                ctx.step("settled-reply", json!(null), move |_, _| {
                    let runtime = runtime.clone();
                    let child_session_id = child_session_id.clone();
                    async move {
                        runtime
                            .notify_turn_caller(NotifyTurnCallerInput {
                                caller: caller(),
                                lifecycle: CallerLifecycle::Parked,
                                session_id: child_session_id,
                                settled: SettledTurn {
                                    output: json!("private-child-answer"),
                                    is_error: None,
                                    usage: None,
                                    notify_caller: None,
                                },
                            })
                            .await
                            .map_err(|error| StepError::fatal(error.to_string()))?;
                        Ok(json!(null))
                    }
                })
                .await?;
                let hook = ctx.create_hook(HookOptions {
                    token: Some("continue-child".into()),
                    ..Default::default()
                });
                hook.next().await?;
                Ok(json!("child continued"))
            })
        });
        let run = engine
            .start(WORKFLOW, json!(null), StartOptions::default())
            .await
            .unwrap();
        engine.drive(run.run_id()).await.unwrap();
        let before = engine.get_run(run.run_id()).get().await.unwrap();
        assert!(
            !matches!(before.status, RunStatus::Failed | RunStatus::Completed),
            "settled reply must preserve the waiting child: {:?}",
            before.error
        );
        engine
            .get_hook_by_token("continue-child")
            .await
            .expect("child remains available for its next input");
        let requests = http.requests();
        let sent = requests.len();
        assert!(
            requests
                .iter()
                .all(
                    |request| serde_json::from_str::<JsonValue>(request.body.as_deref().unwrap())
                        .unwrap()["sessionId"]
                        == run.run_id()
                ),
            "callback retains the actual child's identity"
        );
        assert_eq!(sent, if late_registration { 3 } else { 6 });
        engine
            .resume_hook("continue-child", json!({"message":"next"}))
            .await
            .unwrap();
        engine.drive(run.run_id()).await.unwrap();
        assert_eq!(
            engine.get_run(run.run_id()).status().await.unwrap(),
            RunStatus::Completed
        );
        assert_eq!(
            http.requests().len(),
            sent,
            "durable step replay must not notify twice"
        );
    }
}
