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
    let input = base_input(workflow_id);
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
