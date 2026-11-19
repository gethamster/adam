//! Actual compiled MCP route → Host native owner binding → model-free SessionRuntime.
#[path = "../../adam-session/tests/standalone_authored_tools/support.rs"]
pub mod support;

use std::sync::Arc;
use std::sync::atomic::Ordering;

use adam_channel::forwarded_principal::{
    FORWARDED_BY_ATTRIBUTE, ForwardedPrincipal, trusted_forwarders,
};
use adam_channel::mcp_forwarded_principal::encode_forwarded_principal_header;
use adam_channel_auth::AuthFn;
use adam_channel_mcp::{
    McpCallToolResult, McpChannelInput, McpToolDefinition, define_mcp_tool, mcp_channel_with_tools,
};
use adam_host::{config::HostConfig, state::AppState};
use adam_protocol::JsonValue;
use adam_runtime::{
    RuntimeCompiledArtifactsSource, runtime_session::with_bundled_compiled_artifacts,
};
use adam_workflow::{ListRunsParams, WorldStore};
use axum::{body::Body, http::Request};
use http_body_util::BodyExt;
use serde_json::json;
use tower::ServiceExt;

async fn rpc(
    app: Arc<AppState>,
    method: &str,
    params: JsonValue,
    forwarded: Option<&str>,
) -> JsonValue {
    let mut request = Request::post("/mcp")
        .header("host", "agent.example")
        .header("x-forwarded-proto", "https")
        .header("accept", "application/json, text/event-stream")
        .header("content-type", "application/json");
    if let Some(header) = forwarded {
        request = request.header("eve-forwarded-principal", header);
    }
    let response = adam_host::dispatch::mount(app)
        .oneshot(
            request
                .body(Body::from(
                    serde_json::to_vec(
                        &json!({"id":1,"jsonrpc":"2.0","method":method,"params":params}),
                    )
                    .unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    let text = std::str::from_utf8(&bytes).unwrap();
    assert!(status.is_success(), "{method}: HTTP {status}: {text}");
    let body = text
        .lines()
        .find_map(|line| line.strip_prefix("data: "))
        .unwrap_or(text);
    serde_json::from_str(body).unwrap()
}

#[tokio::test]
async fn actual_compiled_mcp_uses_forwarded_user_only_for_authored_tools() {
    let observations = Arc::new(support::Observations::default());
    let owner_tool = define_mcp_tool(
        McpToolDefinition::new(
            "owner_identity",
            "Inspect route owner",
            json!({"type":"object"}).as_object().unwrap().clone(),
        ),
        |_, context| async move {
            let mut result = McpCallToolResult::success(Vec::new());
            result.structured_content = Some(serde_json::to_value(context.auth).unwrap());
            Ok(result)
        },
    );
    let channel = mcp_channel_with_tools(
        McpChannelInput {
            auth: vec![AuthFn::new(|_| async {
                Ok(Some(support::principal("router")))
            })],
            route: Some("/mcp".into()),
            agent: Some(false),
            tools: Some(true),
            trusted_forwarders: Some(trusted_forwarders(|router, assertion| async move {
                assert_eq!(router.principal_id, "router");
                let principal = assertion.principal.as_ref().unwrap();
                for actor in [&principal.current, &principal.initiator] {
                    assert_eq!(
                        serde_json::to_value(&actor.attributes).unwrap()[FORWARDED_BY_ATTRIBUTE],
                        "router"
                    );
                }
                Ok(principal.current.principal_id == "alice"
                    && principal.initiator.principal_id == "original")
            })),
            agent_name: "standalone-proof".into(),
            agent_description: None,
            server_version: "fixture".into(),
        },
        None,
        vec![owner_tool],
    )
    .unwrap();
    with_bundled_compiled_artifacts(
        support::artifacts_with_channel(observations.clone(), channel),
        Some("host-compiled-mcp"),
        async {
            let (runtime, store) = support::runtime();
            let app = AppState::build(HostConfig::new(
                RuntimeCompiledArtifactsSource::bundled(),
                runtime,
                "127.0.0.1:0".parse().unwrap(),
                Arc::new(adam_workflow::SystemClock),
            ))
            .await
            .unwrap();
            let header = encode_forwarded_principal_header(
                &ForwardedPrincipal {
                    current: support::principal("alice"),
                    initiator: Some(support::principal("original")),
                },
                "fixture",
            )
            .unwrap();
            let listed = rpc(app.clone(), "tools/list", json!({}), Some(&header)).await;
            let names: Vec<_> = listed["result"]["tools"]
                .as_array()
                .unwrap()
                .iter()
                .map(|tool| tool["name"].as_str().unwrap())
                .collect();
            assert!(names.contains(&"identity_a"));
            assert!(names.contains(&"owner_identity"));
            for omitted in [
                "agent_start",
                "workflow",
                "nonexecute",
                "task_cancel",
                "ask_question",
            ] {
                assert!(!names.contains(&omitted));
            }
            let invoked = rpc(
                app.clone(),
                "tools/call",
                json!({"name":"identity_a","arguments":{"value":"hello"}}),
                Some(&header),
            )
            .await;
            let value = &invoked["result"]["structuredContent"];
            assert_eq!(value["auth"]["current"]["principalId"], "alice");
            assert_eq!(value["auth"]["initiator"]["principalId"], "original");
            assert_eq!(
                value["auth"]["current"]["attributes"][FORWARDED_BY_ATTRIBUTE],
                "router"
            );
            assert_eq!(value["before"], "scope-a");
            assert_eq!(value["after"], "scope-a");
            assert_eq!(value["count"], 1);
            let owner = rpc(
                app.clone(),
                "tools/call",
                json!({"name":"owner_identity","arguments":{}}),
                Some(&header),
            )
            .await;
            assert_eq!(
                owner["result"]["structuredContent"]["principalId"],
                "router"
            );
            for (name, code) in [
                ("approval", "approval_required"),
                ("denied", "denied"),
                ("requires_token", "authorization_required"),
            ] {
                let response = rpc(
                    app.clone(),
                    "tools/call",
                    json!({"name":name,"arguments":{"value":"ok"}}),
                    Some(&header),
                )
                .await;
                assert_eq!(
                    response["result"]["structuredContent"]["error"]["code"], code,
                    "{response}"
                );
            }
            let invalid = rpc(
                app,
                "tools/call",
                json!({"name":"identity_a","arguments":{"value":42}}),
                Some(&header),
            )
            .await;
            assert!(invalid.get("error").is_some() || invalid["result"]["isError"] == true);
            assert_eq!(observations.executions.lock().unwrap().len(), 1);
            assert_eq!(observations.sign_in_starts.load(Ordering::SeqCst), 0);
            assert_eq!(observations.model_resolutions.load(Ordering::SeqCst), 0);
            assert!(
                store
                    .list_runs(ListRunsParams::default())
                    .await
                    .unwrap()
                    .data
                    .is_empty()
            );
        },
    )
    .await;
}
