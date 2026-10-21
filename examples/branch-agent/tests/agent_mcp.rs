//! Exercise authenticated MCP dispatch against a real HTTP owner stub, without a model.
use adam::channel::http::{ChannelRequest, Outcome};
use adam::channels::mcp::{
    MCP_PROTOCOL_VERSION, McpStreamableHttpServerOptions, create_mcp_streamable_http_server,
};
use axum::{
    Json, Router,
    extract::State,
    http::{HeaderMap, StatusCode},
    routing::post,
};
use branch_agent::{agent_access::FoundryAccess, agent_workflow::workflow_tool};
use serde_json::{Value, json};
use std::sync::{Arc, Mutex};

const ACTOR: &str = "10000000-0000-4000-8000-000000000001";
const GRANT: &str = "10000000-0000-4000-8000-000000000002";
const ORG: &str = "10000000-0000-4000-8000-000000000003";
const PROJECT: &str = "10000000-0000-4000-8000-000000000004";
const TOKEN: &str = "test-external-token-opaque-do-not-persist";
type Seen = Arc<Mutex<Vec<(HeaderMap, Value)>>>;

async fn owner() -> (FoundryAccess, Seen, tokio::task::JoinHandle<()>) {
    let seen: Seen = Arc::default();
    let router = Router::new()
        .route("/internal/agent-access/authenticate", post(|State(seen): State<Seen>, headers: HeaderMap, Json(body): Json<Value>| async move {
            seen.lock().unwrap().push((headers, body.clone()));
            if body["token"] != TOKEN { return (StatusCode::UNAUTHORIZED, Json(json!({"error":"revoked"}))); }
            (StatusCode::OK, Json(json!({"id":GRANT,"actor_id":ACTOR,"org_id":ORG,"project_id":PROJECT,"client_id":"claude"})))
        }))
        .route("/internal/agent-access/operations", post(|State(seen): State<Seen>, headers: HeaderMap, Json(body): Json<Value>| async move {
            seen.lock().unwrap().push((headers, body.clone()));
            let status = body["arguments"]["testStatus"].as_u64().unwrap_or(200) as u16;
            if status != 200 { return (StatusCode::from_u16(status).unwrap(), Json(json!({"error":"owner-rejected","code":"stale_revision"}))); }
            (StatusCode::OK, Json(json!({"threadId":"thread-actual","runId":"run-actual","version":7,"grant":body["grant_id"]})))
        })).with_state(seen.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let task = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    (
        FoundryAccess::new(&format!("http://{address}"), &"s".repeat(32), false).unwrap(),
        seen,
        task,
    )
}

fn request(method: &str, mut params: Value) -> ChannelRequest {
    params["_meta"] = json!({
        "io.modelcontextprotocol/protocolVersion": MCP_PROTOCOL_VERSION,
        "io.modelcontextprotocol/clientCapabilities": {},
        "io.modelcontextprotocol/clientInfo": {"name":"branch-agent-test","version":"1"},
    });
    let name = params
        .get("name")
        .and_then(Value::as_str)
        .map(str::to_owned);
    let mut request = ChannelRequest::new(
        http::Method::POST,
        url::Url::parse("https://adam.example/eve/v1/mcp").unwrap(),
    )
    .with_header("authorization", &format!("Bearer {TOKEN}"))
    .with_header("accept", "application/json, text/event-stream")
    .with_header("mcp-protocol-version", MCP_PROTOCOL_VERSION)
    .with_header("mcp-method", method);
    if let Some(name) = name {
        request = request.with_header("mcp-name", &name);
    }
    request.with_json_body(&json!({"jsonrpc":"2.0","id":1,"method":method,"params":params}))
}

async fn rpc_result(response: adam::channel::http::ChannelResponse) -> Value {
    let bytes = response.collect_body().await.unwrap();
    let text = std::str::from_utf8(&bytes).unwrap();
    let payload = text
        .lines()
        .find_map(|line| line.strip_prefix("data: "))
        .unwrap_or(text);
    serde_json::from_str(payload).unwrap()
}

#[tokio::test]
async fn owner_identity_is_live_and_tokens_do_not_enter_session_context() {
    let (owner, seen, task) = owner().await;
    let req = request("tools/list", json!({}));
    let auth = owner.authenticate(&req).await.unwrap().unwrap();
    assert_eq!(auth.principal_id, ACTOR);
    assert_eq!(auth.authenticator, "external-agent");
    let serialized = serde_json::to_value(&auth).unwrap();
    assert_eq!(serialized["attributes"]["browser_tenant_id"], ORG);
    assert_eq!(serialized["attributes"]["browser_project_id"], PROJECT);
    assert!(!serialized.to_string().contains(TOKEN));
    assert!(
        owner
            .authenticate(&req.with_header("authorization", "Bearer revoked-long-test-token"))
            .await
            .is_err()
    );
    let captured = seen.lock().unwrap();
    assert_eq!(captured.len(), 2);
    assert!(
        captured
            .iter()
            .all(|(headers, _)| headers["authorization"] == format!("Bearer {}", "s".repeat(32)))
    );
    task.abort();
}

#[tokio::test]
async fn decision_requests_preserve_scope_and_cannot_submit_a_human_response() {
    let (owner, seen, task) = owner().await;
    let auth = owner
        .authenticate(&request("tools/list", json!({})))
        .await
        .unwrap()
        .unwrap();
    let proposal = json!({"operationId":"decision-create-1","threadId":PROJECT,"expectedVersion":7,"respondentId":ACTOR,"expiresInSeconds":900,"action":"review","payload":{"artifactId":PROJECT,"version":3,"decision":"approved","comment":""}});
    for (operation, arguments) in [
        ("decisions.request", proposal),
        (
            "decisions.get",
            json!({"decisionId":GRANT,"testStatus":409}),
        ),
    ] {
        let (status, _) = owner
            .operation(&auth, operation, arguments.clone())
            .await
            .unwrap();
        assert_eq!(
            status,
            if operation == "decisions.get" {
                409
            } else {
                200
            }
        );
        let captured = seen.lock().unwrap();
        let (_, forwarded) = captured.last().unwrap();
        assert_eq!(forwarded["operation"], operation);
        assert_eq!(forwarded["grant_id"], GRANT);
        assert_eq!(forwarded["arguments"], arguments);
        assert!(!forwarded.to_string().contains(TOKEN));
    }
    let before = seen.lock().unwrap().len();
    for operation in ["decisions.respond", "decisions.approve", "decisions.cancel"] {
        assert!(
            owner
                .operation(&auth, operation, json!({"decisionId":GRANT,"human":true}))
                .await
                .is_err()
        );
    }
    assert_eq!(seen.lock().unwrap().len(), before);
    task.abort();
}

#[tokio::test]
async fn dispatcher_lists_and_calls_owner_without_invoking_model_preserving_errors_and_ids() {
    let (owner, seen, task) = owner().await;
    let auth_owner = owner.clone();
    let server = create_mcp_streamable_http_server(McpStreamableHttpServerOptions {
        name: "System".into(),
        version: "test".into(),
        instructions: None,
        tools: vec![workflow_tool(Some(owner))],
        authenticate: Arc::new(move |request| {
            let owner = auth_owner.clone();
            let request = request.clone();
            Box::pin(async move {
                match owner.authenticate(&request).await {
                    Ok(auth) => Outcome::Value(auth),
                    Err(_) => Outcome::Response(adam::channel::http::ChannelResponse::json(
                        StatusCode::UNAUTHORIZED,
                        &json!({"error":"denied"}),
                    )),
                }
            })
        }),
    })
    .unwrap();
    let listed = server.handle(request("tools/list", json!({}))).await;
    let listed: Value = rpc_result(listed).await;
    assert_eq!(
        listed["result"]["resultType"], "complete",
        "modern response: {listed}"
    );
    assert_eq!(
        listed["result"]["_meta"]["io.modelcontextprotocol/serverInfo"]["name"],
        "System"
    );
    assert_eq!(listed["result"]["tools"][0]["name"], "system_workflow");
    let operations = listed["result"]["tools"][0]["inputSchema"]["properties"]["operation"]["enum"]
        .as_array()
        .unwrap();
    assert!(operations.contains(&json!("decisions.request")));
    assert!(operations.contains(&json!("decisions.get")));
    assert!(!operations.contains(&json!("decisions.respond")));
    for status in [200, 400, 401, 403, 404, 409, 503] {
        let response = server.handle(request("tools/call", json!({"name":"system_workflow","arguments":{"operation":"threads.command","arguments":{"threadId":"thread-actual","operationId":"stable-operation","action":"build","payload":{},"testStatus":status}}}))).await;
        let value: Value = rpc_result(response).await;
        let result = &value["result"];
        assert_eq!(result["isError"], status != 200, "{value}");
        assert_eq!(result["structuredContent"]["httpStatus"], status);
        // Error hosts can discard structuredContent; the text-only view must retain
        // both the retry class and the owner's unchanged payload.
        if [403, 409, 503].contains(&status) {
            let text_only: Value =
                serde_json::from_str(result["content"][0]["text"].as_str().unwrap()).unwrap();
            assert_eq!(
                text_only, result["structuredContent"],
                "text-only host lost status {status}"
            );
        }
        if status == 200 {
            assert_eq!(result["structuredContent"]["data"]["runId"], "run-actual");
        }
        if status == 409 {
            assert_eq!(
                result["structuredContent"]["data"]["code"],
                "stale_revision"
            );
        }
        if status == 503 {
            assert!(
                result["structuredContent"]["data"]["error"]
                    .as_str()
                    .unwrap()
                    .contains("original operationId")
            );
        }
    }
    for operation in ["decisions.request", "decisions.get"] {
        let arguments = if operation == "decisions.request" {
            json!({"operationId":"stable-operation","threadId":PROJECT,"expectedVersion":7,"respondentId":ACTOR,"action":"release","payload":{"acceptanceOperationId":"accepted-1"},"testStatus":409})
        } else {
            json!({"decisionId":GRANT,"testStatus":503})
        };
        let response = server.handle(request("tools/call", json!({"name":"system_workflow","arguments":{"operation":operation,"arguments":arguments}}))).await;
        let value = rpc_result(response).await;
        assert_eq!(value["result"]["isError"], true);
        assert_eq!(
            value["result"]["structuredContent"]["httpStatus"],
            arguments["testStatus"]
        );
        let forwarded = seen.lock().unwrap().last().unwrap().1.clone();
        assert_eq!(forwarded["arguments"], arguments);
        assert_eq!(forwarded["grant_id"], GRANT);
    }
    let invalid = server.handle(request("tools/call", json!({"name":"system_workflow","arguments":{"operation":"admin.erase","arguments":{}}}))).await;
    let invalid: Value = rpc_result(invalid).await;
    assert!(
        invalid["result"]["isError"].as_bool().unwrap_or(false) || invalid["error"].is_object()
    );
    let captured = seen.lock().unwrap();
    let ops: Vec<_> = captured
        .iter()
        .filter(|(_, body)| body.get("operation").is_some())
        .collect();
    assert_eq!(ops.len(), 9);
    for (headers, body) in ops {
        assert_eq!(body["grant_id"], GRANT);
        if body["operation"] != "decisions.get" {
            assert_eq!(body["arguments"]["operationId"], "stable-operation");
        }
        assert!(!body.to_string().contains(TOKEN));
        assert_eq!(
            headers["authorization"],
            format!("Bearer {}", "s".repeat(32))
        );
    }
    task.abort();
}

#[test]
fn transport_rejects_unsafe_origins_and_secrets() {
    for origin in [
        "http://evil.example",
        "https://user:pass@example.com",
        "https://example.com/path",
        "https://example.com/?token=x",
    ] {
        assert!(FoundryAccess::new(origin, &"s".repeat(32), false).is_err());
    }
    assert!(FoundryAccess::new("https://foundry.example", "short", false).is_err());
    assert!(FoundryAccess::new("http://host.docker.internal", &"s".repeat(32), false).is_err());
    assert!(FoundryAccess::new("http://host.docker.internal", &"s".repeat(32), true).is_ok());
}

#[test]
fn metadata_uses_the_foundry_authorization_scope_and_explicit_adam_resource() {
    use adam::channels::auth::{AuthFn, read_oauth_resource_options};
    let auth = branch_agent::agent_access::with_resource_metadata(
        AuthFn::new(|_| async { Ok(None) }),
        "https://adam.example/eve/v1/mcp",
        "https://foundry.example",
    )
    .unwrap();
    let policy = [auth];
    let metadata = read_oauth_resource_options(&policy).unwrap();
    assert_eq!(metadata.scopes.as_ref().unwrap(), &["system:access"]);
    assert_eq!(
        metadata.resource.as_deref(),
        Some("https://adam.example/eve/v1/mcp")
    );
    assert_eq!(metadata.authorization_servers, ["https://foundry.example"]);
    assert!(
        branch_agent::agent_access::with_resource_metadata(
            AuthFn::new(|_| async { Ok(None) }),
            "http://public.example/eve/v1/mcp",
            "https://foundry.example"
        )
        .is_err()
    );
}

#[tokio::test]
async fn nested_workflow_preserves_signed_grant_and_rejects_missing_delegation() {
    use adam_protocol::AuthAttributeValue;
    let (owner, seen, task) = owner().await;
    let authenticated = owner
        .authenticate(&request("tools/list", json!({})))
        .await
        .unwrap()
        .unwrap();
    let mut nested = authenticated.clone();
    nested.authenticator = "foundry-service".into();
    nested.principal_type = "service".into();
    nested.attributes.remove("agent_connection_id");
    assert!(
        owner
            .operation(&nested, "projects.list", json!({}))
            .await
            .is_err()
    );
    nested.attributes.insert(
        "foundry_external_grant_id".into(),
        AuthAttributeValue::One(GRANT.into()),
    );
    assert_eq!(
        owner
            .operation(&nested, "projects.list", json!({}))
            .await
            .unwrap()
            .0,
        200
    );
    assert_eq!(seen.lock().unwrap().last().unwrap().1["grant_id"], GRANT);
    nested.attributes.insert(
        "foundry_external_grant_id".into(),
        AuthAttributeValue::One("invalid/grant".into()),
    );
    assert!(
        owner
            .operation(&nested, "projects.list", json!({}))
            .await
            .is_err()
    );
    assert_eq!(seen.lock().unwrap().len(), 2);
    task.abort();
}
