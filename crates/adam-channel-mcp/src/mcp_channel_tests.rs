//! Cases ported 1:1 from eve `public/channels/mcp.test.ts`.
//!
//! eve's `routeArgs()` attaches the agent-info responder (`compiled-agent`, "Investigates
//! tasks.") and a `createSession` mock to the route args; adam's `mcp_channel` takes the agent
//! name and description on its input, and starts work through the route's `from()` address, so
//! the "before starting work" assertions check both the session-creator mock and the recording
//! runtime.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use adam_channel::http::{ChannelRequest, ChannelResponse};
use adam_channel::route_context::{
    AgentInfoRouteResponse, RouteChannelName, RouteInvocationRuns, RouteSessionCreator,
};
use adam_channel::routes::{RouteDefinition, RouteHandlerArgs};
use adam_channel::testing::{
    EmptyInvocationRuns, RecordingRuntime, WaitUntilCollector, route_args,
};
use adam_channel_auth::{
    AuthError, AuthErrorOptions, AuthFn, ChallengeScheme, OAuthResourceOptions,
    UnauthorizedChallenge, none, oauth_resource, with_auth_challenges,
};
use adam_protocol::SessionAuthContext;
use http::{Method, StatusCode};
use serde_json::{Value as JsonValue, json};
use url::Url;

use super::*;
use crate::streamable_http_server::{MCP_LEGACY_PROTOCOL_VERSION, MCP_PROTOCOL_VERSION};

fn principal() -> SessionAuthContext {
    SessionAuthContext {
        attributes: Default::default(),
        authenticator: "test".to_string(),
        issuer: None,
        principal_id: "user-1".to_string(),
        principal_type: "user".to_string(),
        subject: None,
    }
}

fn input(auth: Vec<AuthFn>) -> McpChannelInput {
    McpChannelInput {
        auth,
        route: None,
        agent_name: "compiled-agent".to_string(),
        agent_description: Some("Investigates tasks.".to_string()),
        server_version: "0.0.0".to_string(),
    }
}

fn channel(input: McpChannelInput) -> Channel {
    mcp_channel(input).expect("valid mcp channel")
}

fn route_names(channel: &Channel) -> Vec<String> {
    channel
        .routes
        .iter()
        .map(|route| format!("{} {}", route.method().as_str(), route.path()))
        .collect()
}

/// Counts `createSession` calls made through the route context.
#[derive(Clone, Default)]
struct SessionCreations(Arc<AtomicUsize>);

impl SessionCreations {
    fn count(&self) -> usize {
        self.0.load(Ordering::SeqCst)
    }
}

/// eve's `routeArgs(createSession)`: agent-info responder, session creator, and channel name.
fn mcp_route_args(
    channel: &Channel,
    runtime: Arc<RecordingRuntime>,
    creations: &SessionCreations,
) -> RouteHandlerArgs {
    let mut args = route_args(channel, "mcp", runtime, &WaitUntilCollector::default());
    args.request_ip = Some("127.0.0.1".to_string());
    let counter = creations.0.clone();
    args.extensions
        .insert(RouteSessionCreator::new(move |_input| {
            counter.fetch_add(1, Ordering::SeqCst);
            async { Err("createSession is not available in this test.".into()) }
        }))
        .insert(AgentInfoRouteResponse::new(|| async {
            Ok(ChannelResponse::ok_json(&json!({
                "agent": { "description": "Investigates tasks.", "name": "compiled-agent" },
            })))
        }))
        .insert(RouteChannelName("mcp".to_string()))
        .insert(RouteInvocationRuns(Arc::new(EmptyInvocationRuns)));
    args
}

async fn call(
    channel: &Channel,
    index: usize,
    request: ChannelRequest,
    args: RouteHandlerArgs,
) -> ChannelResponse {
    let RouteDefinition::Http(route) = &channel.routes[index] else {
        panic!("expected HTTP route");
    };
    let response = (route.handler)(request, args).await.expect("route handler");
    // Buffer a streamed (SSE) body so cases can read it the way eve reads a Fetch `Response`.
    let status = response.status;
    let headers = response.headers.clone();
    let body = response.collect_body().await.expect("response body");
    let mut buffered = ChannelResponse::new(status).with_body(body);
    buffered.headers = headers;
    buffered
}

async fn post_mcp(channel: &Channel, request: ChannelRequest) -> ChannelResponse {
    let runtime = Arc::new(RecordingRuntime::default());
    let args = mcp_route_args(channel, runtime, &SessionCreations::default());
    call(channel, 1, request, args).await
}

fn mcp_request(body: &JsonValue) -> ChannelRequest {
    ChannelRequest::new(
        Method::POST,
        Url::parse("https://agent.example/mcp").unwrap(),
    )
    .with_header("accept", "application/json, text/event-stream")
    .with_header("content-type", "application/json")
    .with_header("host", "agent.example")
    .with_json_body(body)
}

fn request_with_host(method: Method, url: &str) -> ChannelRequest {
    let url = Url::parse(url).unwrap();
    let host = url.host_str().unwrap().to_string();
    ChannelRequest::new(method, url).with_header("host", &host)
}

/// eve's `jsonRpcResponse`: a JSON body, or the first `data:` event of an SSE body.
fn json_rpc_response(response: &ChannelResponse) -> JsonValue {
    let event_stream = response
        .header("content-type")
        .is_some_and(|value| value.contains("text/event-stream"));
    if !event_stream {
        return response.body_json().expect("JSON-RPC body");
    }
    let text = String::from_utf8(response.body_bytes().to_vec()).expect("UTF-8 SSE body");
    let data = text
        .lines()
        .find_map(|line| line.strip_prefix("data: "))
        .expect("MCP SSE response did not contain a data event.");
    serde_json::from_str(data).expect("JSON-RPC SSE event")
}

fn initialize_body() -> JsonValue {
    json!({
        "id": 1,
        "jsonrpc": "2.0",
        "method": "initialize",
        "params": {
            "capabilities": {},
            "clientInfo": { "name": "test-client", "version": "0.0.0" },
            "protocolVersion": MCP_LEGACY_PROTOCOL_VERSION,
        },
    })
}

fn www_authenticate(response: &ChannelResponse) -> Option<String> {
    let values: Vec<&str> = response
        .headers
        .get_all("www-authenticate")
        .iter()
        .filter_map(|value| value.to_str().ok())
        .collect();
    (!values.is_empty()).then(|| values.join(", "))
}

fn bearer_count(challenge: &str) -> usize {
    challenge
        .split(|character: char| !character.is_ascii_alphanumeric())
        .filter(|word| *word == "Bearer")
        .count()
}

fn tool_text(result: &JsonValue) -> &str {
    result["result"]["content"][0]["text"].as_str().unwrap()
}

fn forbidden(challenges: Vec<UnauthorizedChallenge>) -> AuthFn {
    AuthFn::new(move |_| {
        let challenges = challenges.clone();
        async move {
            Err(AuthError::forbidden(AuthErrorOptions {
                challenges,
                ..Default::default()
            }))
        }
    })
}

fn skip() -> AuthFn {
    AuthFn::new(|_| async { Ok(None) })
}

fn oauth(issuer: &str) -> OAuthResourceOptions {
    OAuthResourceOptions::issuer(issuer)
}

#[test]
fn fails_closed_when_auth_is_omitted() {
    let Err(error) = mcp_channel(input(Vec::new())) else {
        panic!("empty auth must fail closed");
    };
    assert_eq!(
        error.to_string(),
        "mcpChannel requires auth. Use none() for explicit public access."
    );
}

#[tokio::test]
async fn publishes_task_mode_durable_invocation_compatibility_tools() {
    let channel = channel(input(vec![none()]));
    assert_eq!(
        route_names(&channel),
        ["GET /eve/v1/mcp", "POST /eve/v1/mcp", "DELETE /eve/v1/mcp"]
    );

    let initialize = json_rpc_response(&post_mcp(&channel, mcp_request(&initialize_body())).await);
    assert!(
        initialize["result"]["instructions"]
            .as_str()
            .unwrap()
            .contains("pollAfterMs")
    );
    assert_eq!(initialize["result"]["serverInfo"]["name"], "compiled-agent");

    let discovered = post_mcp(
        &channel,
        mcp_request(&json!({
            "id": "discover",
            "jsonrpc": "2.0",
            "method": "server/discover",
            "params": {
                "_meta": {
                    "io.modelcontextprotocol/clientCapabilities": {},
                    "io.modelcontextprotocol/clientInfo": { "name": "test-client", "version": "0.0.0" },
                    "io.modelcontextprotocol/protocolVersion": MCP_PROTOCOL_VERSION,
                },
            },
        }))
        .with_header("mcp-method", "server/discover")
        .with_header("mcp-protocol-version", MCP_PROTOCOL_VERSION),
    )
    .await;
    let discovery = json_rpc_response(&discovered);
    let instructions = discovery["result"]["instructions"].as_str().unwrap();
    assert!(instructions.contains("idempotencyKey"));
    assert!(instructions.contains("ask the user before starting again"));
    assert!(instructions.contains("agent_cancel"));
    assert!(instructions.len() < 1000);

    let body = json_rpc_response(
        &post_mcp(
            &channel,
            mcp_request(&json!({ "id": 2, "jsonrpc": "2.0", "method": "tools/list" })),
        )
        .await,
    );
    let tools = body["result"]["tools"].as_array().unwrap();
    let names: Vec<&str> = tools
        .iter()
        .map(|tool| tool["name"].as_str().unwrap())
        .collect();
    assert_eq!(
        names,
        ["agent_start", "agent_get", "agent_update", "agent_cancel"]
    );

    let start = &tools[0];
    assert_eq!(start["annotations"]["destructiveHint"], true);
    assert_eq!(start["annotations"]["openWorldHint"], true);
    let start_description = start["description"].as_str().unwrap();
    assert!(start_description.contains("Investigates tasks."));
    assert!(start_description.contains("idempotencyKey"));
    assert_eq!(start["outputSchema"]["type"], "object");

    let get = &tools[1];
    assert_eq!(get["annotations"]["idempotentHint"], true);
    assert_eq!(get["annotations"]["openWorldHint"], false);
    assert_eq!(get["annotations"]["readOnlyHint"], true);
    assert!(get["description"].as_str().unwrap().contains("pollAfterMs"));

    let update = &tools[2];
    assert!(
        update["description"]
            .as_str()
            .unwrap()
            .contains("partial batches are rejected")
    );
    let cancel_description = tools[3]["description"].as_str().unwrap();
    assert!(cancel_description.contains("until status is terminal"));
    assert!(!cancel_description.contains("until status is cancelled"));

    assert_eq!(update["annotations"]["idempotentHint"], false);
    let items = &update["inputSchema"]["properties"]["responses"]["items"];
    assert_eq!(items["properties"]["optionId"]["type"], "string");
    assert_eq!(items["properties"]["requestId"]["type"], "string");
    assert_eq!(items["properties"]["text"]["type"], "string");
    assert_eq!(items["required"], json!(["requestId"]));

    let variants = update["outputSchema"]["oneOf"].as_array().unwrap();
    let variant = |status: &str| {
        variants
            .iter()
            .find(|variant| variant["properties"]["status"]["const"] == status)
            .unwrap_or_else(|| panic!("missing {status} variant"))
    };
    let requires = |variant: &JsonValue, field: &str| {
        variant["required"]
            .as_array()
            .unwrap()
            .iter()
            .any(|entry| entry == field)
    };
    let input_required = variant("input_required");
    assert_eq!(
        input_required["properties"]["status"],
        json!({ "const": "input_required", "type": "string" })
    );
    assert!(input_required["properties"]["inputRequests"].is_object());
    assert!(requires(input_required, "inputRequests"));
    let authorization_required = variant("authorization_required");
    assert_eq!(
        authorization_required["properties"]["status"],
        json!({ "const": "authorization_required", "type": "string" })
    );
    assert_eq!(
        authorization_required["properties"]["authorizations"]["minItems"],
        1
    );
    assert!(requires(authorization_required, "authorizations"));
    let failed = variant("failed");
    assert_eq!(
        failed["properties"]["status"],
        json!({ "const": "failed", "type": "string" })
    );
    assert!(failed["properties"]["error"].is_object());
    assert!(requires(failed, "error"));
}

#[tokio::test]
async fn uses_existing_eve_auth_strategies_directly() {
    let channel = channel(input(vec![AuthFn::new(|_| async {
        Ok(Some(principal()))
    })]));

    let response = post_mcp(&channel, mcp_request(&initialize_body())).await;

    assert_eq!(response.status, StatusCode::OK);
}

#[tokio::test]
async fn rejects_cross_origin_requests_before_running_auth() {
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = calls.clone();
    let channel = channel(input(vec![AuthFn::new(move |_| {
        counter.fetch_add(1, Ordering::SeqCst);
        async { Ok(Some(principal())) }
    })]));

    let response = post_mcp(
        &channel,
        mcp_request(&json!({ "id": 1, "jsonrpc": "2.0", "method": "tools/list" }))
            .with_header("origin", "https://attacker.example"),
    )
    .await;

    assert_eq!(response.status, StatusCode::FORBIDDEN);
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn bounds_and_rejects_external_output_schemas_before_starting_work() {
    let channel = channel(input(vec![none()]));
    let runtime = Arc::new(RecordingRuntime::default());
    let creations = SessionCreations::default();

    let response = call(
        &channel,
        1,
        mcp_request(&json!({
            "id": 1,
            "jsonrpc": "2.0",
            "method": "tools/call",
            "params": {
                "arguments": {
                    "message": "work",
                    "outputSchema": { "$ref": "https://attacker.example/schema.json" },
                },
                "name": "agent_start",
            },
        })),
        mcp_route_args(&channel, runtime.clone(), &creations),
    )
    .await;

    let body = json_rpc_response(&response);
    assert_eq!(
        body["result"]["content"],
        json!([{ "text": "outputSchema external $ref values are not supported.", "type": "text" }])
    );
    assert_eq!(body["result"]["isError"], true);
    let error = &body["result"]["structuredContent"]["error"];
    assert_eq!(error["code"], "invalid_input");
    assert_eq!(
        error["message"],
        "outputSchema external $ref values are not supported."
    );
    assert_eq!(error["retryable"], false);
    assert_eq!(creations.count(), 0);
    assert!(runtime.sends().is_empty());
    assert!(runtime.created.lock().is_empty());
}

#[tokio::test]
async fn rejects_oversized_utf_8_messages_and_input_responses_before_starting_work() {
    let channel = channel(input(vec![none()]));
    let runtime = Arc::new(RecordingRuntime::default());
    let creations = SessionCreations::default();

    // 3 bytes per char: well under 64 Ki characters, over 64 KiB.
    let oversized_start = call(
        &channel,
        1,
        mcp_request(&json!({
            "id": 1,
            "jsonrpc": "2.0",
            "method": "tools/call",
            "params": {
                "arguments": { "message": "日".repeat(24 * 1_024) },
                "name": "agent_start",
            },
        })),
        mcp_route_args(&channel, runtime.clone(), &creations),
    )
    .await;
    let start = json_rpc_response(&oversized_start);
    assert_eq!(start["result"]["isError"], true);
    assert_eq!(start["result"]["content"][0]["type"], "text");
    assert!(tool_text(&start).contains("Input validation error"));

    let oversized_update = call(
        &channel,
        1,
        mcp_request(&json!({
            "id": 2,
            "jsonrpc": "2.0",
            "method": "tools/call",
            "params": {
                "arguments": {
                    "invocationId": "inv",
                    "responses": [{ "requestId": "r", "text": "日".repeat(6 * 1_024) }],
                },
                "name": "agent_update",
            },
        })),
        mcp_route_args(&channel, runtime.clone(), &creations),
    )
    .await;
    assert_eq!(
        json_rpc_response(&oversized_update)["result"]["isError"],
        true
    );
    assert_eq!(creations.count(), 0);
    assert!(runtime.sends().is_empty());
    assert!(runtime.session_commands.lock().is_empty());
}

#[tokio::test]
async fn mounts_oauth_resource_metadata_and_augments_auth_failures() {
    let auth = oauth_resource(
        vec![with_auth_challenges(
            skip(),
            vec![
                UnauthorizedChallenge::basic(vec![("realm".to_string(), "eve".to_string())]),
                UnauthorizedChallenge::bearer(),
            ],
        )],
        OAuthResourceOptions {
            resource: Some("https://agent.example/delegate".to_string()),
            scopes: Some(vec!["agent:invoke".to_string()]),
            ..oauth("https://issuer.example")
        },
    )
    .unwrap();
    let channel = channel(McpChannelInput {
        route: Some("/delegate".to_string()),
        ..input(vec![auth])
    });
    assert_eq!(
        route_names(&channel),
        [
            "GET /.well-known/oauth-protected-resource/delegate",
            "HEAD /.well-known/oauth-protected-resource/delegate",
            "OPTIONS /.well-known/oauth-protected-resource/delegate",
            "GET /delegate",
            "POST /delegate",
            "DELETE /delegate",
        ]
    );

    let runtime = Arc::new(RecordingRuntime::default());
    let metadata = call(
        &channel,
        0,
        request_with_host(
            Method::GET,
            "https://private.example/.well-known/oauth-protected-resource/delegate",
        ),
        mcp_route_args(&channel, runtime.clone(), &SessionCreations::default()),
    )
    .await;
    assert_eq!(
        metadata.body_json::<JsonValue>().unwrap(),
        json!({
            "authorization_servers": ["https://issuer.example"],
            "resource": "https://agent.example/delegate",
            "scopes_supported": ["agent:invoke"],
        })
    );
    assert_eq!(metadata.header("access-control-allow-origin"), Some("*"));

    let response = call(
        &channel,
        4,
        request_with_host(Method::POST, "https://private.example/delegate"),
        mcp_route_args(&channel, runtime, &SessionCreations::default()),
    )
    .await;
    assert_eq!(response.status, StatusCode::UNAUTHORIZED);
    let challenge = www_authenticate(&response).unwrap();
    assert!(
        challenge.contains(
            "resource_metadata=\"https://agent.example/.well-known/oauth-protected-resource/delegate\""
        ),
        "{challenge}"
    );
    assert!(challenge.contains("Basic realm=\"eve\""), "{challenge}");
    assert!(challenge.contains("scope=\"agent:invoke\""), "{challenge}");
    assert_eq!(bearer_count(&challenge), 1, "{challenge}");
}

#[tokio::test]
async fn adds_resource_metadata_only_to_explicit_insufficient_scope_responses() {
    let scoped_options = || OAuthResourceOptions {
        scopes: Some(vec!["agent:invoke".to_string()]),
        ..oauth("https://issuer.example")
    };
    let runtime = Arc::new(RecordingRuntime::default());

    let generic_channel = channel(input(vec![
        oauth_resource(vec![forbidden(Vec::new())], scoped_options()).unwrap(),
    ]));
    let generic = call(
        &generic_channel,
        4,
        request_with_host(Method::POST, "https://agent.example/eve/v1/mcp"),
        mcp_route_args(
            &generic_channel,
            runtime.clone(),
            &SessionCreations::default(),
        ),
    )
    .await;
    assert_eq!(generic.status, StatusCode::FORBIDDEN);
    assert_eq!(www_authenticate(&generic), None);

    let scoped_channel = channel(input(vec![
        oauth_resource(
            vec![forbidden(vec![UnauthorizedChallenge {
                scheme: ChallengeScheme::Bearer,
                parameters: vec![
                    ("error".to_string(), "insufficient_scope".to_string()),
                    ("scope".to_string(), "agent:admin".to_string()),
                ],
            }])],
            scoped_options(),
        )
        .unwrap(),
    ]));
    let scoped = call(
        &scoped_channel,
        4,
        request_with_host(Method::POST, "https://agent.example/eve/v1/mcp"),
        mcp_route_args(&scoped_channel, runtime, &SessionCreations::default()),
    )
    .await;
    let scoped_challenge = www_authenticate(&scoped).unwrap();
    assert_eq!(scoped.status, StatusCode::FORBIDDEN);
    assert!(
        scoped_challenge.contains("error=\"insufficient_scope\""),
        "{scoped_challenge}"
    );
    assert!(
        scoped_challenge.contains("scope=\"agent:admin\""),
        "{scoped_challenge}"
    );
    assert!(
        !scoped_challenge.contains("scope=\"agent:invoke\""),
        "{scoped_challenge}"
    );
    assert!(
        scoped_challenge.contains(
            "resource_metadata=\"https://agent.example/.well-known/oauth-protected-resource/eve/v1/mcp\""
        ),
        "{scoped_challenge}"
    );
    assert_eq!(bearer_count(&scoped_challenge), 1, "{scoped_challenge}");
}

#[tokio::test]
async fn preserves_invalid_token_in_the_oauth_resource_challenge() {
    let channel = channel(input(vec![
        oauth_resource(
            vec![with_auth_challenges(
                skip(),
                vec![UnauthorizedChallenge::bearer()],
            )],
            OAuthResourceOptions {
                scopes: Some(vec!["agent:invoke".to_string()]),
                ..oauth("https://issuer.example")
            },
        )
        .unwrap(),
    ]));
    let runtime = Arc::new(RecordingRuntime::default());

    let response = call(
        &channel,
        4,
        request_with_host(Method::POST, "https://agent.example/eve/v1/mcp")
            .with_header("authorization", "Bearer expired-token"),
        mcp_route_args(&channel, runtime, &SessionCreations::default()),
    )
    .await;

    assert_eq!(response.status, StatusCode::UNAUTHORIZED);
    let challenge = www_authenticate(&response).unwrap();
    assert!(challenge.contains("error=\"invalid_token\""), "{challenge}");
    assert!(challenge.contains("scope=\"agent:invoke\""), "{challenge}");
    assert!(
        challenge.contains(
            "resource_metadata=\"https://agent.example/.well-known/oauth-protected-resource/eve/v1/mcp\""
        ),
        "{challenge}"
    );
    assert_eq!(bearer_count(&challenge), 1, "{challenge}");
}

#[tokio::test]
async fn derives_the_protected_resource_from_the_public_request_origin() {
    let channel = channel(McpChannelInput {
        route: Some("/delegate".to_string()),
        ..input(vec![
            oauth_resource(vec![skip()], oauth("https://issuer.example")).unwrap(),
        ])
    });
    let runtime = Arc::new(RecordingRuntime::default());

    let response = call(
        &channel,
        0,
        request_with_host(
            Method::GET,
            "https://agent.example/.well-known/oauth-protected-resource/delegate",
        ),
        mcp_route_args(&channel, runtime, &SessionCreations::default()),
    )
    .await;

    assert_eq!(
        response.body_json::<JsonValue>().unwrap(),
        json!({
            "authorization_servers": ["https://issuer.example"],
            "resource": "https://agent.example/delegate",
        })
    );
}

#[test]
fn allows_overriding_the_protected_resource_metadata_path() {
    let channel = channel(input(vec![
        oauth_resource(
            vec![skip()],
            OAuthResourceOptions {
                metadata_path: Some("/.well-known/custom-resource".to_string()),
                ..oauth("https://issuer.example")
            },
        )
        .unwrap(),
    ]));

    assert_eq!(
        route_names(&channel)[..3],
        [
            "GET /.well-known/custom-resource",
            "HEAD /.well-known/custom-resource",
            "OPTIONS /.well-known/custom-resource",
        ]
    );
}

#[tokio::test]
async fn serves_protected_resource_metadata_to_cross_origin_browser_clients() {
    let channel = channel(input(vec![
        oauth_resource(vec![skip()], oauth("https://issuer.example")).unwrap(),
    ]));
    let runtime = Arc::new(RecordingRuntime::default());
    let args = || mcp_route_args(&channel, runtime.clone(), &SessionCreations::default());
    let url = "https://agent.example/.well-known/oauth-protected-resource/eve/v1/mcp";
    let origin = "https://client.example";

    let get = call(
        &channel,
        0,
        request_with_host(Method::GET, url).with_header("origin", origin),
        args(),
    )
    .await;
    assert_eq!(get.status, StatusCode::OK);
    assert_eq!(get.header("access-control-allow-origin"), Some("*"));

    let head = call(
        &channel,
        1,
        request_with_host(Method::HEAD, url).with_header("origin", origin),
        args(),
    )
    .await;
    assert_eq!(head.status, StatusCode::OK);
    assert_eq!(head.header("access-control-allow-origin"), Some("*"));
    assert!(
        head.header("content-type")
            .unwrap_or_default()
            .contains("application/json")
    );
    assert!(head.body_bytes().is_empty());

    let options = call(
        &channel,
        2,
        request_with_host(Method::OPTIONS, url)
            .with_header(
                "access-control-request-headers",
                "authorization, mcp-protocol-version",
            )
            .with_header("access-control-request-method", "GET")
            .with_header("origin", origin),
        args(),
    )
    .await;
    assert_eq!(options.status, StatusCode::NO_CONTENT);
    assert_eq!(options.header("access-control-allow-origin"), Some("*"));
    assert_eq!(
        options.header("access-control-allow-methods"),
        Some("GET, HEAD, OPTIONS")
    );
    assert_eq!(
        options.header("access-control-allow-headers"),
        Some("authorization, mcp-protocol-version")
    );
    assert_eq!(
        options.header("vary"),
        Some("Access-Control-Request-Headers")
    );
}

#[tokio::test]
async fn additional_tools_share_verified_auth_and_do_not_create_model_sessions() {
    let tool = crate::define_mcp_tool(
        serde_json::from_value(json!({
            "name":"owner_read", "inputSchema":{"type":"object","properties":{}}
        }))
        .unwrap(),
        |_args, context| async move {
            Ok(serde_json::from_value(
                json!({"content":[{"type":"text","text":context.auth.unwrap().principal_id}]}),
            )
            .unwrap())
        },
    );
    let channel = super::mcp_channel_with_tools(
        input(vec![AuthFn::new(|_| async { Ok(Some(principal())) })]),
        None,
        vec![tool],
    )
    .unwrap();
    let counter = SessionCreations::default();
    let args = mcp_route_args(&channel, Arc::new(RecordingRuntime::default()), &counter);
    let response = call(&channel, 1, mcp_request(&json!({"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"owner_read","arguments":{}}})), args).await;
    assert_eq!(tool_text(&json_rpc_response(&response)), "user-1");
    assert_eq!(counter.count(), 0);
    let response = post_mcp(
        &channel,
        mcp_request(&json!({"jsonrpc":"2.0","id":2,"method":"tools/list","params":{}})),
    )
    .await;
    assert_eq!(
        json_rpc_response(&response)["result"]["tools"]
            .as_array()
            .unwrap()
            .len(),
        5
    );
}

#[test]
fn additional_tools_cannot_shadow_invocations_or_each_other() {
    let tool = |name: &str| {
        crate::define_mcp_tool(
            serde_json::from_value(json!({
                "name":name, "inputSchema":{"type":"object","properties":{}}
            }))
            .unwrap(),
            |_, _| async { Ok(serde_json::from_value(json!({"content":[]})).unwrap()) },
        )
    };
    assert!(
        super::mcp_channel_with_tools(input(vec![skip()]), None, vec![tool("agent_start")])
            .is_err()
    );
    assert!(
        super::mcp_channel_with_tools(
            input(vec![skip()]),
            None,
            vec![tool("owner_read"), tool("owner_read")]
        )
        .is_err()
    );
}
