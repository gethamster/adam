//! Port of eve's `test/scenarios/dev-server-apps.scenario.test.ts`: "runs an authored workflow
//! tool through the development server".
//!
//! eve's fixture (`WORKFLOW_TOOL_DESCRIPTOR`) authors a `deploy_service` workflow tool whose
//! `execute` plans the deploy (`deploy ${service}`), hashes the plan in a durable step, sleeps,
//! and returns `{ digest, plan, session, tool }`; it starts a real `adam dev`-equivalent server
//! and asserts an `action.result` event settles the call with the plan and the tool's own name,
//! followed by `message.completed`.
//!
//! `adam-host`'s own HTTP tests exercise only a `FakeRuntime` with no session/model/tool-call
//! semantics, and the real workflow-tool-through-a-session behavior was, until now, covered only
//! below the HTTP boundary (`adam-session/tests/workflow_tool_run_workflow.rs`,
//! `adam-test-runtime/tests/workflow_tool_run.rs`). This port compiles the same kind of
//! blocking workflow tool on the real in-process [`TestRuntime`] (a real engine, a live worker,
//! and a scripted [`MockModel`]) and serves it over the real host router: only `adam` may depend
//! on both `adam-host` and `adam-session` (transitively, through `adam-test-runtime`), so the test
//! lives in the facade, alongside `tests/concurrent_session_boot.rs` and
//! `tests/mcp_invocation_lifecycle.rs`, which establish the same `AppState`-over-a-real-runtime
//! pattern this test reuses for the message-send route instead of `channels/mcp`.

// The test waits on a real worker running on its own tasks and reads a live HTTP stream: bounded
// wall-clock polling is the only way to observe either.
#![allow(clippy::disallowed_methods)]

use std::sync::Arc;
use std::time::Duration;

use adam_channel::cross_channel_receive::{create_cross_channel_to_fn, to_cross_channel_targets};
use adam_channel::resolved::ResolvedChannelDefinition;
use adam_channel::routes::RouteDefinition;
use adam_channel::runtime::SharedRuntime;
use adam_channel::session::{SessionHandleMetadata, create_attach_session_fn};
use adam_channel_auth::none as no_auth;
use adam_channel_eve::channel::eve_channel;
use adam_channel_eve::types::EveChannelInput;
use adam_definitions::tool::{ToolOutcome, WorkflowToolExecuteFn};
use adam_host::config::{HostConfig, HostMode};
use adam_host::state::AppState;
use adam_model::SharedModel;
use adam_model::mock::{MockModel, MockModelResponse, MockModelToolCall};
use adam_protocol::EVE_SESSION_ID_HEADER;
use adam_test_runtime::{TestApp, TestRuntime, workflow_tool};
use axum::body::Body;
use axum::http::{Request, StatusCode};
use http_body_util::BodyExt;
use serde_json::{Value, json};
use tower::ServiceExt;

/// eve's `describePlan` + `hashPlan` + `sleep("10ms")`, as one adam workflow-tool body.
fn deploy_service_workflow() -> WorkflowToolExecuteFn {
    Arc::new(|input, ctx| {
        Box::pin(async move {
            let service = input["service"].as_str().unwrap_or_default().to_string();
            let plan = format!("deploy {service}");
            let tool_name = ctx.tool_name().to_string();
            let digest = ctx
                .step(
                    "hashPlan",
                    json!(plan.clone()),
                    Arc::new(|input: Value| {
                        Box::pin(async move {
                            let plan = input.as_str().unwrap_or_default();
                            Ok(json!(format!("{plan}-digest")))
                        })
                    }),
                )
                .await?;
            ctx.sleep(10).await?;
            Ok(ToolOutcome::Value(json!({
                "digest": digest,
                "plan": plan,
                "tool": tool_name,
            })))
        })
    })
}

/// eve's scripted model: calls `deploy_service` once, then answers with a completion.
fn deploy_service_model() -> MockModel {
    MockModel::respond(|request| {
        let already_ran = request
            .tool_results
            .iter()
            .any(|result| result.name == "deploy_service");
        if already_ran {
            MockModelResponse::from("Deployed api.")
        } else {
            MockModelResponse {
                tool_calls: vec![MockModelToolCall::new(
                    "deploy_service",
                    json!({ "service": "api" }),
                )],
                ..Default::default()
            }
        }
    })
}

fn deploy_service_input_schema() -> Value {
    json!({
        "additionalProperties": false,
        "properties": { "service": { "type": "string" } },
        "required": ["service"],
        "type": "object",
    })
}

/// The real `channels/eve` routes, resolved the way `adam-runtime` resolves a channel export
/// (mirrors `tests/concurrent_session_boot.rs`'s `eve_routes`).
fn eve_routes() -> Vec<ResolvedChannelDefinition> {
    let channel = eve_channel(EveChannelInput::new(vec![no_auth()]));
    channel
        .routes
        .iter()
        .filter_map(|route| match route {
            RouteDefinition::Http(http) => Some(ResolvedChannelDefinition {
                name: "eve".to_string(),
                method: http.method.into(),
                url_path: http.path.clone(),
                cors: channel.cors.clone(),
                fetch: http.handler.clone(),
                handler: Some(http.handler.clone()),
                websocket: None,
                receive: channel.receive.clone(),
                definition: Some(channel.clone()),
                adapter: Some(channel.adapter.clone()),
                turn_policy: channel.turn_policy,
                logical_path: "channels/eve.rs".into(),
                source_id: "channels/eve".into(),
                export_name: None,
            }),
            RouteDefinition::WebSocket(_) => None,
        })
        .collect()
}

/// Reads the session's live NDJSON stream from the start until a `message.completed` event
/// appears, the way eve's `sendDevelopmentMessage` reads a development turn to its boundary.
async fn read_turn_events(router: &axum::Router, session_id: &str) -> Vec<Value> {
    let response = router
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri(format!("/eve/v1/session/{session_id}/stream?startIndex=0"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let mut body = response.into_body();
    let mut buffer: Vec<u8> = Vec::new();
    let mut events = Vec::new();
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let Some(frame) = body.frame().await else {
                break;
            };
            let frame = frame.expect("stream frame");
            let Some(data) = frame.data_ref() else {
                continue;
            };
            buffer.extend_from_slice(data);
            while let Some(newline) = buffer.iter().position(|byte| *byte == b'\n') {
                let line: Vec<u8> = buffer.drain(..=newline).collect();
                let line = &line[..line.len() - 1];
                if line.is_empty() {
                    continue;
                }
                let event: Value = serde_json::from_slice(line).expect("ndjson line is valid JSON");
                let is_completed = event["type"] == "message.completed";
                events.push(event);
                if is_completed {
                    return;
                }
            }
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "timed out waiting for message.completed; events so far: {:?}",
            events
                .iter()
                .map(|event| event["type"].as_str().unwrap_or_default())
                .collect::<Vec<_>>()
        )
    });
    events
}

fn native_router(test_runtime: &TestRuntime) -> axum::Router {
    let shared_runtime: SharedRuntime = test_runtime.runtime.clone();
    let all_channels = Arc::new(eve_routes());
    let cross_channel_to = create_cross_channel_to_fn(
        shared_runtime.clone(),
        to_cross_channel_targets(&all_channels),
    );
    let attach_session =
        create_attach_session_fn(shared_runtime.clone(), SessionHandleMetadata::default());
    let clock: adam_workflow::SharedClock = Arc::new(adam_workflow::clock::SystemClock);
    let config = HostConfig::new(
        adam_runtime::RuntimeCompiledArtifactsSource::bundled(),
        shared_runtime,
        "127.0.0.1:0".parse().unwrap(),
        clock,
    )
    .with_mode(HostMode::Development);
    let state = Arc::new(AppState {
        manifest: test_runtime.artifacts.manifest.clone(),
        module_map: test_runtime.artifacts.module_map.clone(),
        all_channels,
        preflight: Vec::new(),
        cross_channel_to,
        attach_session,
        wait_until_tracker: tokio_util::task::TaskTracker::new(),
        cron_token: "test-cron-token".into(),
        agent_name: "weather-agent-workflow-tool".into(),
        config,
    });
    adam_host::dispatch::mount(state)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn runs_an_authored_workflow_tool_through_the_development_server() {
    let app = TestApp::named("weather-agent-workflow-tool")
        .with_tool(
            "deploy_service",
            workflow_tool(
                "dev-server-workflow-tool-scenario/deploy_service",
                "Deploy a service after planning it durably.",
                deploy_service_input_schema(),
                false,
                deploy_service_workflow(),
            ),
        )
        .with_model(Arc::new(deploy_service_model()) as SharedModel);
    let test_runtime = TestRuntime::start(app).await;

    let router = native_router(&test_runtime);

    let create_response = router
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/eve/v1/session")
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({ "message": "Run deploy_service with service \"api\"" }).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(create_response.status(), StatusCode::ACCEPTED);
    let session_id = create_response
        .headers()
        .get(EVE_SESSION_ID_HEADER)
        .expect("x-eve-session-id header")
        .to_str()
        .unwrap()
        .to_string();

    let events = read_turn_events(&router, &session_id).await;

    let action_result = events
        .iter()
        .find(|event| event["type"] == "action.result")
        .unwrap_or_else(|| {
            panic!(
                "Expected the workflow tool's return value to settle a tool call.\nevents: {:?}",
                events
                    .iter()
                    .map(|event| event["type"].as_str().unwrap_or_default())
                    .collect::<Vec<_>>()
            )
        });
    assert_eq!(
        action_result["data"]["result"]["toolName"],
        "deploy_service"
    );
    assert_eq!(
        action_result["data"]["result"]["output"]["plan"],
        "deploy api"
    );
    assert!(
        events
            .iter()
            .any(|event| event["type"] == "message.completed")
    );

    test_runtime.shutdown().await;
}

#[path = "dev_server_workflow_tool_scenario/tool_channels.rs"]
mod tool_channels;

#[path = "dev_server_workflow_tool_scenario/request_owner_liveness.rs"]
mod request_owner_liveness;
