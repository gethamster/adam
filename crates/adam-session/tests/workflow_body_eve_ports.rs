//! Ports eve's `internal/workflow-bundle/workflow-core-shim.test.ts` against
//! `execute_workflow_body`/`create_body_webhook`/`WorkflowBodyContext::sleep` in
//! `crates/adam-session/src/tools/workflow/body.rs`. eve mocks `globalThis[WORKFLOW_SLEEP]` and
//! `globalThis[WORKFLOW_CREATE_HOOK]`; adam has no such shim seam, so these run a real
//! in-memory `adam_workflow::Engine` and drive a genuine `WorkflowCtx` through a registered
//! workflow-tool body, then read the durable effects back off the engine (`list_hooks`, the
//! `ManualClock`'s elapsed time) instead of a mock's call log.
//!
//! eve's `it.each(["manual", new Response(...)])("preserves the webhook response mode as hook
//! metadata", ...)` runs as two cases; the `Response`-object case is ported below and the
//! `"manual"` case is eve-only, so this file's 6 eve cases split 3 ported / 3 eve-only.
//!
//! Not ported, eve-only:
//! - "rejects use outside a workflow body": eve's free-standing `sleep()` reads a bundler-injected
//!   global that may be absent at call time. `WorkflowToolContext::sleep` has no default
//!   implementation, so calling it outside a workflow body context is a compile error, not a
//!   runtime check.
//! - "rejects authored tokens before creating a public hook": `WebhookOptions` has no `token`
//!   field, so an authored token cannot be constructed at all — a compile-time exclusion of the
//!   case eve rejects at runtime.
//! - The `"manual"` case of "preserves the webhook response mode as hook metadata":
//!   `WebhookOptions::respond_with` is `Option<WebhookResponse>`, a typed static-response object,
//!   with no variant for eve's opaque `"manual"` sentinel string.

mod support;

use std::collections::BTreeMap;
use std::sync::Arc;

use adam_definitions::context::CancelToken;
use adam_definitions::tool::{ToolOutcome, WebhookOptions, WebhookResponse, WorkflowToolExecuteFn};
use adam_protocol::{
    SessionAuth, SessionTurn, WorkflowToolExecution, WorkflowToolRunOutcome, WorkflowToolRunOwner,
};
use adam_session::tools::registry::register_workflow;
use adam_session::tools::workflow::body::execute_workflow_body;
use adam_session::tools::workflow::types::{WorkflowToolRunInput, WorkflowToolRunSession};
use adam_workflow::executor::ExecutionOutcome;
use adam_workflow::model::RunStatus;
use adam_workflow::{Clock, WorkflowError};
use serde_json::{Value, json};
use support::{World, start_ctx};

fn base_input(workflow_id: &str) -> WorkflowToolRunInput {
    WorkflowToolRunInput {
        channel_context: None,
        agents: BTreeMap::new(),
        call_id: "call-1".into(),
        execute_input: None,
        hook_token: "control".into(),
        input: Default::default(),
        owner: WorkflowToolRunOwner {
            inbox: "owner".into(),
        },
        session: WorkflowToolRunSession {
            auth: SessionAuth {
                current: None,
                initiator: None,
            },
            id: "session-1".into(),
            parent: None,
            turn: SessionTurn {
                id: "turn-1".into(),
                sequence: 0,
            },
        },
        step_index: 0,
        tool_name: "worker".into(),
        workflow_id: workflow_id.into(),
        execution: WorkflowToolExecution::Blocking,
        task_id: None,
        initial_view: None,
        activity_observer: None,
    }
}

/// Runs `execute_workflow_body` for `workflow_id` as the body of a one-off outer run, returning
/// the completed output. Panics if the body does not complete.
async fn run_body(world: &World, run_id: &str, workflow_id: &str) -> Value {
    run_body_input(world, run_id, base_input(workflow_id)).await
}

async fn run_body_input(world: &World, run_id: &str, input: WorkflowToolRunInput) -> Value {
    start_ctx(&world.engine, run_id, move |ctx| {
        let input = input.clone();
        async move {
            let result = execute_workflow_body(&ctx, &input, CancelToken::new()).await;
            match result.outcome {
                WorkflowToolRunOutcome::Completed { output } => Ok(output),
                other => Err(WorkflowError::failed(format!(
                    "expected the body to complete, got {other:?}"
                ))),
            }
        }
    })
    .await;
    match world.drive(run_id, 50).await {
        ExecutionOutcome::Terminal(RunStatus::Completed) => {}
        other => panic!("expected the run to complete, got {other:?}"),
    }
    world
        .engine
        .get_run(run_id)
        .return_value()
        .await
        .expect("body run completes")
}

/// Ports "creates a publicly resumable webhook with an encoded generated token".
#[tokio::test]
async fn creates_a_publicly_resumable_webhook_with_an_encoded_generated_token() {
    adam_session::workflow_callback_url::install_deployment_origin("https://agent.example");
    let workflow_id = "workflow//adam-session-tests//body-webhook-default";
    let execute: WorkflowToolExecuteFn = Arc::new(|_input, ctx| {
        Box::pin(async move {
            let webhook = ctx.create_webhook(WebhookOptions::default())?;
            // Forces the hook-creation op to materialize before the run completes, matching how
            // every real caller (`start_sink`, `register_workflow_tool_run_stub`) awaits the hook
            // at least once before relying on it.
            webhook.get_conflict().await?;
            Ok(ToolOutcome::Value(
                json!({ "token": webhook.token(), "url": webhook.url() }),
            ))
        })
    });
    register_workflow(workflow_id, execute);

    let world = World::new();
    let output = run_body(&world, "body-webhook-default-run", workflow_id).await;
    let token = output["token"].as_str().expect("token").to_string();
    let url = output["url"].as_str().expect("url");
    assert!(!token.is_empty());
    assert_eq!(
        url,
        format!(
            "https://agent.example/.well-known/workflow/v1/webhook/{}",
            urlencoding_of(&token)
        )
    );

    let hooks = world
        .engine
        .store()
        .list_hooks("body-webhook-default-run")
        .await
        .expect("list hooks");
    let hook = hooks
        .iter()
        .find(|hook| hook.token == token)
        .expect("the minted webhook is a real durable hook");
    assert!(hook.is_webhook);
    assert_eq!(hook.metadata, None);
}

/// Ports the `Response`-object half of "preserves the webhook response mode as hook metadata".
#[tokio::test]
async fn preserves_the_webhook_response_mode_as_hook_metadata() {
    let workflow_id = "workflow//adam-session-tests//body-webhook-respond-with";
    let execute: WorkflowToolExecuteFn = Arc::new(|_input, ctx| {
        Box::pin(async move {
            let webhook = ctx.create_webhook(WebhookOptions {
                respond_with: Some(WebhookResponse::new(202, "accepted")),
            })?;
            webhook.get_conflict().await?;
            Ok(ToolOutcome::Value(json!({ "token": webhook.token() })))
        })
    });
    register_workflow(workflow_id, execute);

    let world = World::new();
    let output = run_body(&world, "body-webhook-respond-with-run", workflow_id).await;
    let token = output["token"].as_str().expect("token").to_string();

    let hooks = world
        .engine
        .store()
        .list_hooks("body-webhook-respond-with-run")
        .await
        .expect("list hooks");
    let hook = hooks
        .iter()
        .find(|hook| hook.token == token)
        .expect("the minted webhook is a real durable hook");
    assert!(hook.is_webhook);
    assert_eq!(
        hook.metadata,
        Some(json!({ "respondWith": { "status": 202, "body": "accepted" } }))
    );
}

/// Ports "forwards durable durations to the workflow VM implementation".
#[tokio::test]
async fn forwards_durable_durations_to_the_workflow_vm_implementation() {
    let workflow_id = "workflow//adam-session-tests//body-sleep";
    let execute: WorkflowToolExecuteFn = Arc::new(|_input, ctx| {
        Box::pin(async move {
            ctx.sleep(2_500).await?;
            Ok(ToolOutcome::Value(Value::Null))
        })
    });
    register_workflow(workflow_id, execute);

    let world = World::new();
    let input = base_input(workflow_id);
    let started_at = world.clock.now();
    start_ctx(&world.engine, "body-sleep-run", move |ctx| {
        let input = input.clone();
        async move {
            let result = execute_workflow_body(&ctx, &input, CancelToken::new()).await;
            match result.outcome {
                WorkflowToolRunOutcome::Completed { output } => Ok(output),
                other => Err(WorkflowError::failed(format!(
                    "expected the body to complete, got {other:?}"
                ))),
            }
        }
    })
    .await;

    match world.drive("body-sleep-run", 50).await {
        ExecutionOutcome::Terminal(RunStatus::Completed) => {}
        other => panic!("expected the run to complete, got {other:?}"),
    }
    // The engine only advances its `ManualClock` to fire a due timer, so the run completing
    // exactly 2_500ms later proves that duration reached `WorkflowCtx::sleep`, not a made-up one.
    assert_eq!(
        world.clock.now() - started_at,
        chrono::Duration::milliseconds(2_500)
    );
}

/// Percent-encodes exactly as `body.rs`'s own `encode_uri_component` does (RFC 3986 unreserved
/// set); used only to build this test's expected URL, not the code under test.
fn urlencoding_of(value: &str) -> String {
    let mut encoded = String::with_capacity(value.len());
    for byte in value.bytes() {
        match byte {
            b'A'..=b'Z'
            | b'a'..=b'z'
            | b'0'..=b'9'
            | b'-'
            | b'_'
            | b'.'
            | b'!'
            | b'~'
            | b'*'
            | b'\''
            | b'('
            | b')' => encoded.push(byte as char),
            _ => encoded.push_str(&format!("%{byte:02X}")),
        }
    }
    encoded
}

#[tokio::test]
async fn historical_body_keeps_json_steps_but_cannot_invent_a_channel_sender() {
    let workflow_id = "workflow//adam-session-tests//historical-channel-context";
    let execute: WorkflowToolExecuteFn = Arc::new(|_, ctx| {
        Box::pin(async move {
            assert_eq!(ctx.channel().kind, "unknown");
            assert!(ctx.channel().metadata.is_empty());
            let plain = ctx
                .step(
                    "oldJsonStep",
                    json!({"old":true}),
                    Arc::new(|input| Box::pin(async move { Ok(input) })),
                )
                .await?;
            assert_eq!(plain, json!({"old":true}));
            // A source-less old native input must not become an implicitly root-owned sender.
            let attempted = ctx.step_with_context("missingNativeChannel", Value::Null,
            Arc::new(|_, _| Box::pin(async move {
                panic!("historical workflow input must not execute a new channel-capable callback")
            }))).await;
            let error = attempted
                .expect_err("missing native snapshot cannot default to a root step context");
            assert!(error.to_string().contains("channel"), "{error}");
            Ok(ToolOutcome::Value(plain))
        })
    });
    register_workflow(workflow_id, execute);
    let world = World::new();
    assert_eq!(
        run_body(&world, "historical-channel-context-run", workflow_id).await,
        json!({"old":true})
    );
}

#[tokio::test]
async fn an_already_cancelled_body_ask_does_not_publish_a_question() {
    use adam_definitions::tool::{ToolInputRequest, ToolInputResponseStatus};

    let workflow_id = "workflow//adam-session-tests//cancelled-ask";
    register_workflow(
        workflow_id,
        Arc::new(|_, ctx| {
            Box::pin(async move {
                // Cancellation after the body starts must be checked when ask is polled.
                let pending = ctx.ask(ToolInputRequest {
                    allow_freeform: Some(true),
                    display: None,
                    options: None,
                    prompt: "Should never be published".into(),
                });
                ctx.abort().cancel();
                assert_eq!(
                    pending.await.unwrap().status,
                    ToolInputResponseStatus::Cancelled
                );
                Ok(ToolOutcome::Value(json!({"cancelled": true})))
            })
        }),
    );
    let world = World::new();
    let run_id = "cancelled-ask-body-run";
    assert_eq!(
        run_body(&world, run_id, workflow_id).await,
        json!({"cancelled": true})
    );
    assert!(
        world
            .engine
            .store()
            .list_hooks(run_id)
            .await
            .unwrap()
            .is_empty()
    );
    let events = adam_workflow::store::load_all_events(world.engine.store().as_ref(), run_id)
        .await
        .unwrap();
    assert!(events.iter().all(|event| {
        !serde_json::to_string(event)
            .unwrap()
            .contains("resumeOwnerHook")
    }));
}

#[tokio::test]
async fn an_individual_ask_signal_does_not_cancel_its_workflow() {
    use adam_definitions::tool::{ToolInputRequest, ToolInputResponseStatus, WorkflowAskOptions};
    let workflow_id = "workflow//adam-session-tests//individual-ask-signal";
    register_workflow(
        workflow_id,
        Arc::new(|_, ctx| {
            Box::pin(async move {
                let signal = CancelToken::new();
                let pending = ctx.ask_with_options(
                    ToolInputRequest {
                        allow_freeform: Some(true),
                        display: None,
                        options: None,
                        prompt: "Continue?".into(),
                    },
                    WorkflowAskOptions {
                        signal: Some(signal.clone()),
                    },
                );
                signal.cancel();
                assert_eq!(pending.await?.status, ToolInputResponseStatus::Cancelled);
                assert!(!ctx.abort().is_cancelled());
                Ok(ToolOutcome::Value(
                    json!({"question":"cancelled","workflow":"active"}),
                ))
            })
        }),
    );
    let world = World::new();
    let run = "individual-ask-signal-run";
    assert_eq!(
        run_body(&world, run, workflow_id).await,
        json!({"question":"cancelled","workflow":"active"})
    );
    assert!(
        world
            .engine
            .store()
            .list_hooks(run)
            .await
            .unwrap()
            .is_empty()
    );
    let events = adam_workflow::store::load_all_events(world.engine.store().as_ref(), run)
        .await
        .unwrap();
    assert!(events.iter().all(|event| !matches!(&event.data,
        adam_workflow::model::EventData::StepCreated { step_name,.. } if step_name=="resumeOwnerHook"
    )));
}

#[tokio::test]
async fn unavailable_ask_capabilities_and_missing_proxy_publish_nothing() {
    use adam_definitions::{
        BoxFuture,
        tool::{
            AgentInput, ToolError, ToolInputRequest, ToolInputResponse, ToolInputResponseStatus,
        },
    };
    use adam_session::tools::workflow::agent_delegate::{
        WorkflowAgentDelegate, WorkflowDelegateCall, clear_workflow_agent_delegate,
        set_workflow_agent_delegate,
    };
    use std::sync::atomic::{AtomicUsize, Ordering};
    struct Delegate(Arc<AtomicUsize>);
    impl WorkflowAgentDelegate for Delegate {
        fn agent<'a>(
            &'a self,
            _call: WorkflowDelegateCall<'a>,
            _target: &'a str,
            _input: AgentInput,
        ) -> BoxFuture<'a, Result<Value, ToolError>> {
            Box::pin(async { Err(ToolError::message("unused")) })
        }
        fn ask<'a>(
            &'a self,
            call: WorkflowDelegateCall<'a>,
            _request: ToolInputRequest,
        ) -> BoxFuture<'a, Result<ToolInputResponse, ToolError>> {
            Box::pin(async move {
                if call.abort.is_cancelled() {
                    return Ok(ToolInputResponse::cancelled());
                }
                if call.from.run_id.starts_with("ask-capabilities-") {
                    self.0.fetch_add(1, Ordering::SeqCst);
                }
                Ok(serde_json::from_value(json!({"text":"answer"})).unwrap())
            })
        }
    }
    let workflow_id = "workflow//adam-session-tests//ask-capabilities";
    register_workflow(
        workflow_id,
        Arc::new(|_, ctx| {
            Box::pin(async move {
                let response = ctx
                    .ask(ToolInputRequest {
                        allow_freeform: Some(true),
                        display: None,
                        options: None,
                        prompt: "Continue?".into(),
                    })
                    .await?;
                Ok(ToolOutcome::Value(json!({"status":response.status})))
            })
        }),
    );
    let count = Arc::new(AtomicUsize::new(0));
    set_workflow_agent_delegate(Arc::new(Delegate(count.clone())));
    for (index, request_input) in [None, Some(false), Some(true)].into_iter().enumerate() {
        let world = World::new();
        let run = format!("ask-capabilities-{index}");
        let mut input = base_input(workflow_id);
        let mut snapshot = invalid_channel_snapshot();
        snapshot["capabilities"] = json!({"requestInput":request_input});
        input.channel_context = Some(Box::new(serde_json::from_value(snapshot).unwrap()));
        let expected = if request_input == Some(true) {
            ToolInputResponseStatus::Answered
        } else {
            ToolInputResponseStatus::Unavailable
        };
        assert_eq!(
            run_body_input(&world, &run, input).await,
            json!({"status":expected})
        );
        assert_eq!(
            count.load(Ordering::SeqCst),
            usize::from(request_input == Some(true))
        );
        assert!(
            world
                .engine
                .store()
                .list_hooks(&run)
                .await
                .unwrap()
                .is_empty()
        );
    }
    clear_workflow_agent_delegate();
    let world = World::new();
    let run = "missing-input-proxy-run";
    assert_eq!(
        run_body(&world, run, workflow_id).await,
        json!({"status":"unavailable"})
    );
    let events = adam_workflow::store::load_all_events(world.engine.store().as_ref(), run)
        .await
        .unwrap();
    assert!(events.iter().all(|event| !matches!(&event.data,
        adam_workflow::model::EventData::StepCreated { step_name,.. } if step_name=="resumeOwnerHook"
    )));
}

// Deliberately invalid snapshots prove refusal only; none manufactures a valid sender.
fn invalid_channel_snapshot() -> Value {
    json!({"sessionId":"session-1","turnId":"turn-1","callId":"call-1","delegated":false,
        "channel":{"kind":"channel:forged","continuationToken":"copied","metadata":{"principalId":"admin"}},
        "source":{"kind":"bundled"},"nodeId":null})
}

#[test]
fn malformed_channel_snapshots_do_not_deserialize_as_native_provenance() {
    use adam_session::tools::workflow::types::WorkflowToolChannelContext;
    for field in ["sessionId", "turnId", "callId", "delegated", "source"] {
        let mut value = invalid_channel_snapshot();
        value.as_object_mut().unwrap().remove(field);
        assert!(
            serde_json::from_value::<WorkflowToolChannelContext>(value).is_err(),
            "missing {field}"
        );
    }
    let mut extra = invalid_channel_snapshot();
    extra["inventedAuthority"] = json!(true);
    assert!(serde_json::from_value::<WorkflowToolChannelContext>(extra).is_err());
    let mut bad_source = invalid_channel_snapshot();
    bad_source["source"] = json!({"kind":"invented"});
    assert!(serde_json::from_value::<WorkflowToolChannelContext>(bad_source).is_err());
}

#[tokio::test]
async fn copied_call_identity_and_unavailable_sources_refuse_before_the_channel_callback() {
    let workflow_id = "workflow//adam-session-tests//invalid-channel-context";
    let entered = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let count = entered.clone();
    register_workflow(
        workflow_id,
        Arc::new(move |_, ctx| {
            let count = count.clone();
            Box::pin(async move {
                let result = ctx
                    .step_with_context(
                        "invalidChannelProducer",
                        Value::Null,
                        Arc::new(move |_, _| {
                            count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                            Box::pin(async { Ok(json!("MUST_NOT_EXECUTE")) })
                        }),
                    )
                    .await;
                Ok(ToolOutcome::Value(json!(
                    result
                        .expect_err("invalid native producer must refuse")
                        .to_string()
                )))
            })
        }),
    );
    for (index, field) in ["sessionId", "turnId", "callId"].into_iter().enumerate() {
        let mut invalid = invalid_channel_snapshot();
        invalid[field] = json!("another-owner");
        let mut input = base_input(workflow_id);
        input.channel_context = Some(Box::new(serde_json::from_value(invalid).unwrap()));
        let world = World::new();
        let output = run_body_input(&world, &format!("invalid-owner-{index}"), input).await;
        assert!(
            output.as_str().unwrap().contains("does not belong"),
            "{output}"
        );
    }
    let directory = tempfile::tempdir().unwrap();
    for (index, source) in [
        json!({"kind":"disk","appRoot":directory.path().to_str().unwrap()}),
        json!({"kind":"development"}),
    ]
    .into_iter()
    .enumerate()
    {
        let mut invalid = invalid_channel_snapshot();
        invalid["source"] = source;
        let mut input = base_input(workflow_id);
        input.channel_context = Some(Box::new(serde_json::from_value(invalid).unwrap()));
        let world = World::new();
        let output = run_body_input(&world, &format!("invalid-source-{index}"), input).await;
        assert!(!output.as_str().unwrap().is_empty());
    }
    assert_eq!(entered.load(std::sync::atomic::Ordering::SeqCst), 0);
}

#[path = "workflow_body_eve_ports/authorization_owner.rs"]
mod authorization_owner;

#[path = "workflow_body_eve_ports/authorized_steps.rs"]
mod authorized_steps;
