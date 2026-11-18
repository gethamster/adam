//! Transliterated from `runtime/connections/openapi-client.test.ts`. Together with the
//! server-resolution cases in `openapi_spec.rs`, every eve `it()` title in that file has a
//! matching case here; none are eve-only.

#[path = "openapi_client_tests/approver.rs"]
mod approver;

use std::collections::BTreeMap;
use std::sync::Arc;

use adam_context::keys::{AUTH_KEY, SESSION_KEY};
use adam_context::{ContextContainer, share};
use adam_definitions::connection::{
    ConnectionAuthDefinition, ConnectionDefinition, ConnectionToolCallDefinition, CredentialOwner,
    HeaderValue, HeadersDefinition, OpenApiConnectionDefinition, ProvidedArgumentValue,
    StaticAuthorization, TokenResult, ToolFilter,
};
use adam_protocol::{SessionAuth, SessionTurn};
use serde_json::json;
use wiremock::matchers::{method, path, query_param};
use wiremock::{Mock, MockServer, Request, ResponseTemplate};

use super::*;

fn spec() -> JsonValue {
    json!({
        "openapi": "3.0.3",
        "info": { "title": "Test API", "version": "1.0.0" },
        "servers": [{ "url": "https://api.example.com" }],
        "paths": {
            "/v1/projects/{id}": { "get": {
                "operationId": "getProject",
                "summary": "Read a project",
                "parameters": [
                    { "name": "id", "in": "path", "required": true, "schema": { "type": "string" } },
                    { "name": "teamId", "in": "query", "schema": { "type": "string" } },
                ],
                "responses": { "200": { "description": "ok" } },
            } },
            "/v1/projects": { "post": {
                "operationId": "createProject",
                "summary": "Create a project",
                "requestBody": {
                    "required": true,
                    "content": { "application/json": { "schema": { "$ref": "#/components/schemas/NewProject" } } },
                },
                "responses": { "201": { "description": "created" } },
            } },
            "/v1/health": { "get": {
                "summary": "Health check",
                "responses": { "200": { "description": "ok" } },
            } },
        },
        "components": { "schemas": { "NewProject": {
            "type": "object",
            "properties": { "name": { "type": "string" } },
            "required": ["name"],
        } } },
    })
}

fn swagger_spec() -> JsonValue {
    json!({
        "swagger": "2.0",
        "info": { "title": "Swagger API", "version": "1.0.0" },
        "host": "api.example.com",
        "basePath": "/v1",
        "schemes": ["https"],
        "paths": {
            "/items/{id}": { "get": {
                "operationId": "getItem",
                "summary": "Read an item",
                "parameters": [
                    { "name": "id", "in": "path", "required": true, "type": "string" },
                    { "name": "includeDetails", "in": "query", "type": "boolean" },
                    { "name": "tags", "in": "query", "type": "array", "items": { "type": "string" } },
                ],
                "responses": { "200": { "description": "ok" } },
            } },
            "/items": { "post": {
                "operationId": "createSwaggerItem",
                "parameters": [{
                    "name": "item",
                    "in": "body",
                    "required": true,
                    "schema": { "$ref": "#/definitions/NewItem" },
                }],
                "responses": { "201": { "description": "created" } },
            } },
        },
        "definitions": { "NewItem": {
            "type": "object",
            "properties": { "name": { "type": "string" } },
            "required": ["name"],
        } },
    })
}

#[derive(Default)]
struct ConnectionOverrides {
    spec: Option<OpenApiSpecSource>,
    base_url: Option<Option<String>>,
    auth: Option<ConnectionAuthDefinition>,
    headers: Option<HeadersDefinition>,
    tool_call: Option<ConnectionToolCallDefinition>,
    operations: Option<ToolFilter>,
}

fn make_connection(overrides: ConnectionOverrides) -> ResolvedConnection {
    ResolvedConnection::new(
        "test",
        "test connection",
        Arc::new(ConnectionDefinition::OpenApi(OpenApiConnectionDefinition {
            spec: overrides
                .spec
                .unwrap_or_else(|| OpenApiSpecSource::Inline(spec())),
            base_url: overrides
                .base_url
                .unwrap_or_else(|| Some("https://api.example.com".into())),
            description: "test connection".into(),
            auth: overrides.auth,
            instance_key: None,
            approval: None,
            headers: overrides.headers,
            tool_call: overrides.tool_call,
            operations: overrides.operations,
        })),
    )
    .with_source("connections/test", "connections/test.rs")
}

fn client(overrides: ConnectionOverrides) -> OpenApiConnectionClient {
    OpenApiConnectionClient::new(make_connection(overrides))
}

fn execute_options() -> ConnectionToolExecuteOptions {
    ConnectionToolExecuteOptions {
        abort: Default::default(),
        call_id: "call-1".into(),
    }
}

fn session_context() -> ContextContainer {
    let mut container = ContextContainer::new();
    container.set(&AUTH_KEY, None);
    container.set_virtual_context(
        &SESSION_KEY,
        adam_context::keys::Session {
            session_id: "session-1".into(),
            auth: SessionAuth::default(),
            turn: SessionTurn {
                id: "turn-1".into(),
                sequence: 0,
            },
            parent: None,
        },
    );
    container
}

fn bearer_auth(token: &'static str) -> ConnectionAuthDefinition {
    ConnectionAuthDefinition::Provider(Arc::new(StaticAuthorization {
        credential_owner: CredentialOwner::App,
        display_name: None,
        connector: None,
        get_token: Arc::new(move |_request| {
            Box::pin(async move {
                Ok(TokenResult {
                    token: token.into(),
                    expires_at: None,
                    provider_subject: None,
                })
            })
        }),
        evict: None,
    }))
}

async fn metadata(client: &OpenApiConnectionClient) -> Vec<ConnectionToolMetadata> {
    client.get_tool_metadata().await.expect("metadata")
}

fn named<'a>(
    metadata: &'a [ConnectionToolMetadata],
    name: &str,
) -> Option<&'a ConnectionToolMetadata> {
    metadata.iter().find(|entry| entry.name == name)
}

// --- tool mapping ---

#[tokio::test]
async fn maps_operations_to_tools_keyed_on_operation_id() {
    let metadata = metadata(&client(Default::default())).await;
    let names: Vec<&str> = metadata.iter().map(|entry| entry.name.as_str()).collect();
    assert!(names.contains(&"getProject"), "{names:?}");
    assert!(names.contains(&"createProject"), "{names:?}");
    // An operation without an operationId gets a synthesized name.
    assert!(names.contains(&"get_v1_health"), "{names:?}");
}

#[tokio::test]
async fn builds_an_input_schema_from_path_and_query_parameters() {
    let metadata = metadata(&client(Default::default())).await;
    let schema = &named(&metadata, "getProject")
        .expect("getProject")
        .input_schema;
    assert_eq!(
        JsonValue::Object(schema.clone()),
        json!({
            "type": "object",
            "properties": { "id": { "type": "string" }, "teamId": { "type": "string" } },
            "required": ["id"],
        })
    );
}

#[tokio::test]
async fn builds_input_schemas_from_swagger_2_top_level_parameters() {
    let metadata = metadata(&client(ConnectionOverrides {
        spec: Some(OpenApiSpecSource::Inline(swagger_spec())),
        base_url: Some(None),
        ..Default::default()
    }))
    .await;
    let schema = &named(&metadata, "getItem").expect("getItem").input_schema;
    assert_eq!(
        JsonValue::Object(schema.clone()),
        json!({
            "type": "object",
            "properties": {
                "id": { "type": "string" },
                "includeDetails": { "type": "boolean" },
                "tags": { "type": "array", "items": { "type": "string" } },
            },
            "required": ["id"],
        })
    );
}

#[tokio::test]
async fn dereferences_a_ref_request_body_under_the_body_property() {
    let metadata = metadata(&client(Default::default())).await;
    let schema = &named(&metadata, "createProject")
        .expect("createProject")
        .input_schema;
    assert_eq!(
        JsonValue::Object(schema.clone()),
        json!({
            "type": "object",
            "properties": { "body": {
                "type": "object",
                "properties": { "name": { "type": "string" } },
                "required": ["name"],
            } },
            "required": ["body"],
        })
    );
}

#[tokio::test]
async fn dereferences_swagger_2_body_parameters_under_the_body_property() {
    let metadata = metadata(&client(ConnectionOverrides {
        spec: Some(OpenApiSpecSource::Inline(swagger_spec())),
        base_url: Some(None),
        ..Default::default()
    }))
    .await;
    let schema = &named(&metadata, "createSwaggerItem")
        .expect("createSwaggerItem")
        .input_schema;
    assert_eq!(schema.get("required").cloned(), Some(json!(["body"])));
    assert_eq!(
        schema
            .get("properties")
            .and_then(|properties| properties.get("body"))
            .cloned(),
        Some(json!({
            "type": "object",
            "properties": { "name": { "type": "string" } },
            "required": ["name"],
        }))
    );
}

#[tokio::test]
async fn down_converts_openapi_30_nullable_to_draft_2020_12() {
    let document = json!({
        "openapi": "3.0.3",
        "servers": [{ "url": "https://api.example.com" }],
        "paths": { "/things": { "get": {
            "operationId": "listThings",
            "parameters": [{
                "name": "filter",
                "in": "query",
                "schema": { "type": "string", "nullable": true },
            }],
            "responses": { "200": { "description": "ok" } },
        } } },
    });
    let metadata = metadata(&client(ConnectionOverrides {
        spec: Some(OpenApiSpecSource::Inline(document)),
        ..Default::default()
    }))
    .await;
    let schema = &named(&metadata, "listThings")
        .expect("listThings")
        .input_schema;
    assert_eq!(
        schema
            .get("properties")
            .and_then(|properties| properties.get("filter"))
            .cloned(),
        Some(json!({ "type": ["string", "null"] }))
    );
}

#[tokio::test]
async fn applies_an_operations_allow_filter() {
    let metadata = metadata(&client(ConnectionOverrides {
        operations: Some(ToolFilter::Allow(vec!["getProject".into()])),
        ..Default::default()
    }))
    .await;
    assert_eq!(
        metadata
            .iter()
            .map(|entry| entry.name.as_str())
            .collect::<Vec<_>>(),
        vec!["getProject"]
    );
}

#[tokio::test]
async fn sanitizes_operation_ids_into_provider_legal_tool_names() {
    let document = json!({
        "openapi": "3.0.3",
        "servers": [{ "url": "https://api.example.com" }],
        "paths": {
            "/a": { "get": { "operationId": "read.thing/v2", "responses": {} } },
            "/b": { "get": { "operationId": "read thing v2", "responses": {} } },
        },
    });
    let metadata = metadata(&client(ConnectionOverrides {
        spec: Some(OpenApiSpecSource::Inline(document)),
        ..Default::default()
    }))
    .await;
    let names: Vec<&str> = metadata.iter().map(|entry| entry.name.as_str()).collect();
    assert!(names.contains(&"read_thing_v2"), "{names:?}");
    assert!(names.contains(&"read_thing_v2_2"), "{names:?}");
}

#[tokio::test]
async fn drops_invalid_json_schema_type_values_from_malformed_specs() {
    let document = json!({
        "openapi": "3.0.3",
        "servers": [{ "url": "https://api.example.com" }],
        "paths": { "/a": { "get": {
            "operationId": "readA",
            "parameters": [{
                "name": "start",
                "in": "query",
                "schema": { "type": "PartialStartDate", "description": "kept" },
            }],
            "responses": {},
        } } },
    });
    let metadata = metadata(&client(ConnectionOverrides {
        spec: Some(OpenApiSpecSource::Inline(document)),
        ..Default::default()
    }))
    .await;
    assert_eq!(
        named(&metadata, "readA")
            .expect("readA")
            .input_schema
            .get("properties")
            .and_then(|properties| properties.get("start"))
            .cloned(),
        Some(json!({ "description": "kept" }))
    );
}

#[tokio::test]
async fn drops_default_and_example_values_that_contradict_their_schema_type() {
    let document = json!({
        "openapi": "3.0.3",
        "servers": [{ "url": "https://api.example.com" }],
        "paths": { "/a": { "get": {
            "operationId": "readA",
            "parameters": [{
                "name": "limit",
                "in": "query",
                "schema": { "type": "integer", "default": "ten", "example": 10 },
            }],
            "responses": {},
        } } },
    });
    let metadata = metadata(&client(ConnectionOverrides {
        spec: Some(OpenApiSpecSource::Inline(document)),
        ..Default::default()
    }))
    .await;
    assert_eq!(
        named(&metadata, "readA")
            .expect("readA")
            .input_schema
            .get("properties")
            .and_then(|properties| properties.get("limit"))
            .cloned(),
        Some(json!({ "type": "integer", "example": 10 }))
    );
}

#[tokio::test]
async fn keeps_deeply_recursive_schemas_valid() {
    let document = json!({
        "openapi": "3.0.3",
        "servers": [{ "url": "https://api.example.com" }],
        "paths": { "/blocks": { "post": {
            "operationId": "createBlock",
            "requestBody": { "required": true, "content": { "application/json": {
                "schema": { "$ref": "#/components/schemas/Block" },
            } } },
            "responses": {},
        } } },
        "components": { "schemas": { "Block": {
            "type": "object",
            "required": ["id"],
            "properties": {
                "id": { "type": "string" },
                "children": { "type": "array", "items": { "$ref": "#/components/schemas/Block" } },
            },
        } } },
    });
    let metadata = metadata(&client(ConnectionOverrides {
        spec: Some(OpenApiSpecSource::Inline(document)),
        ..Default::default()
    }))
    .await;
    let body = named(&metadata, "createBlock")
        .expect("createBlock")
        .input_schema
        .get("properties")
        .and_then(|properties| properties.get("body"))
        .cloned()
        .expect("a body schema");
    assert_eq!(body.get("type"), Some(&json!("object")));
    assert_eq!(body.get("required"), Some(&json!(["id"])));
}

// --- base URL resolution ---

#[tokio::test]
async fn derives_the_base_url_from_the_spec_servers_when_base_url_is_omitted() {
    let server = MockServer::start().await;
    let document = json!({
        "openapi": "3.0.3",
        "servers": [{ "url": server.uri() }],
        "paths": { "/ping": { "get": { "operationId": "ping", "responses": {} } } },
    });
    Mock::given(method("GET"))
        .and(path("/ping"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({ "ok": true })))
        .mount(&server)
        .await;

    let client = client(ConnectionOverrides {
        spec: Some(OpenApiSpecSource::Inline(document)),
        base_url: Some(None),
        ..Default::default()
    });
    let result = client
        .execute_tool("ping", json!({}), execute_options())
        .await
        .expect("executed");
    assert_eq!(result.get("status"), Some(&json!(200)));
}

#[tokio::test]
async fn lets_an_explicit_base_url_override_the_spec_servers() {
    let server = MockServer::start().await;
    let document = json!({
        "openapi": "3.0.3",
        "servers": [{ "url": "https://ignored.example.com" }],
        "paths": { "/ping": { "get": { "operationId": "ping", "responses": {} } } },
    });
    Mock::given(method("GET"))
        .and(path("/ping"))
        .respond_with(ResponseTemplate::new(204))
        .mount(&server)
        .await;

    let client = client(ConnectionOverrides {
        spec: Some(OpenApiSpecSource::Inline(document)),
        base_url: Some(Some(server.uri())),
        ..Default::default()
    });
    let result = client
        .execute_tool("ping", json!({}), execute_options())
        .await
        .expect("executed");
    assert_eq!(result.get("status"), Some(&json!(204)));
}

#[tokio::test]
async fn throws_when_neither_base_url_nor_a_usable_servers_entry_is_present() {
    let document = json!({ "openapi": "3.0.3", "paths": {} });
    let client = client(ConnectionOverrides {
        spec: Some(OpenApiSpecSource::Inline(document)),
        base_url: Some(None),
        ..Default::default()
    });
    let error = client.get_tool_metadata().await.expect_err("rejected");
    assert!(error.to_string().contains("has no base URL"), "{error}");
}

#[tokio::test]
async fn refuses_an_http_base_url_so_operation_calls_never_carry_auth_over_cleartext() {
    let client = client(ConnectionOverrides {
        base_url: Some(Some("http://api.example.com".into())),
        ..Default::default()
    });
    let error = client.get_tool_metadata().await.expect_err("rejected");
    assert!(
        error.to_string().contains("must use https for its base"),
        "{error}"
    );
}

#[tokio::test]
async fn allows_a_loopback_http_base_url_for_local_development() {
    let client = client(ConnectionOverrides {
        base_url: Some(Some("http://127.0.0.1:8080".into())),
        ..Default::default()
    });
    assert!(
        !client
            .get_tool_metadata()
            .await
            .expect("metadata")
            .is_empty()
    );
}

// --- spec fetching ---

#[tokio::test]
async fn refuses_to_fetch_a_spec_over_http_from_a_public_host() {
    let client = client(ConnectionOverrides {
        spec: Some(OpenApiSpecSource::Url(
            "http://specs.example.com/openapi.json".into(),
        )),
        base_url: Some(None),
        ..Default::default()
    });
    let error = client.get_tool_metadata().await.expect_err("rejected");
    assert!(
        error.to_string().contains("must use https for its spec"),
        "{error}"
    );
}

#[tokio::test]
async fn allows_http_specs_from_loopback_hosts_for_local_development() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/openapi.json"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "openapi": "3.0.3",
            "servers": [{ "url": server.uri() }],
            "paths": { "/ping": { "get": { "operationId": "ping", "responses": {} } } },
        })))
        .mount(&server)
        .await;

    let client = client(ConnectionOverrides {
        spec: Some(OpenApiSpecSource::Url(format!(
            "{}/openapi.json",
            server.uri()
        ))),
        base_url: Some(None),
        ..Default::default()
    });
    let metadata = client.get_tool_metadata().await.expect("metadata");
    assert_eq!(metadata.len(), 1);
    assert_eq!(metadata[0].name, "ping");
}

#[tokio::test]
async fn parses_a_yaml_spec_fetched_from_a_url() {
    let server = MockServer::start().await;
    let yaml = format!(
        "openapi: 3.0.3\nservers:\n  - url: {}\npaths:\n  /ping:\n    get:\n      operationId: ping\n      responses: {{}}\n",
        server.uri()
    );
    Mock::given(method("GET"))
        .and(path("/openapi.yaml"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_string(yaml)
                .insert_header("content-type", "application/yaml"),
        )
        .mount(&server)
        .await;

    let client = client(ConnectionOverrides {
        spec: Some(OpenApiSpecSource::Url(format!(
            "{}/openapi.yaml",
            server.uri()
        ))),
        base_url: Some(None),
        ..Default::default()
    });
    let metadata = client.get_tool_metadata().await.expect("metadata");
    assert_eq!(metadata[0].name, "ping");
}

#[tokio::test]
async fn surfaces_a_failed_spec_fetch() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/openapi.json"))
        .respond_with(ResponseTemplate::new(500))
        .mount(&server)
        .await;

    let client = client(ConnectionOverrides {
        spec: Some(OpenApiSpecSource::Url(format!(
            "{}/openapi.json",
            server.uri()
        ))),
        base_url: Some(None),
        ..Default::default()
    });
    let error = client.get_tool_metadata().await.expect_err("rejected");
    assert!(error.to_string().contains("HTTP 500"), "{error}");
}

// --- execution ---

#[tokio::test]
async fn substitutes_path_params_appends_query_and_attaches_auth_on_execute() {
    let server = MockServer::start().await;
    let document = json!({
        "openapi": "3.0.3",
        "servers": [{ "url": server.uri() }],
        "paths": { "/v1/projects/{id}": { "get": {
            "operationId": "getProject",
            "parameters": [
                { "name": "id", "in": "path", "required": true, "schema": { "type": "string" } },
                { "name": "teamId", "in": "query", "schema": { "type": "string" } },
            ],
            "responses": {},
        } } },
    });
    Mock::given(method("GET"))
        .and(path("/v1/projects/prj_1"))
        .and(query_param("teamId", "team_1"))
        .respond_with(|request: &Request| {
            let authorization = request
                .headers
                .get("authorization")
                .and_then(|value| value.to_str().ok())
                .unwrap_or("")
                .to_string();
            ResponseTemplate::new(200).set_body_json(json!({ "authorization": authorization }))
        })
        .mount(&server)
        .await;

    let client = client(ConnectionOverrides {
        spec: Some(OpenApiSpecSource::Inline(document)),
        base_url: Some(Some(server.uri())),
        auth: Some(bearer_auth("secret")),
        ..Default::default()
    });
    let result = client
        .execute_tool(
            "getProject",
            json!({ "id": "prj_1", "teamId": "team_1" }),
            execute_options(),
        )
        .await
        .expect("executed");
    assert_eq!(result.get("status"), Some(&json!(200)));
    assert_eq!(
        result
            .get("body")
            .and_then(|body| body.get("authorization")),
        Some(&json!("Bearer secret"))
    );
}

#[tokio::test]
async fn hides_provided_arguments_from_schemas_and_adds_them_to_requests() {
    let server = MockServer::start().await;
    let document = json!({
        "openapi": "3.0.3",
        "servers": [{ "url": server.uri() }],
        "paths": { "/v1/projects/{id}": { "get": {
            "operationId": "getProject",
            "parameters": [
                { "name": "id", "in": "path", "required": true, "schema": { "type": "string" } },
                { "name": "teamId", "in": "query", "schema": { "type": "string" } },
            ],
            "responses": {},
        } } },
    });
    Mock::given(method("GET"))
        .and(path("/v1/projects/prj_1"))
        .and(query_param("teamId", "call-1"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({ "id": "prj_1" })))
        .mount(&server)
        .await;

    let provided = BTreeMap::from([(
        "teamId".to_string(),
        ProvidedArgumentValue::Resolver(Arc::new(
            |ctx: adam_definitions::connection::ProvidedArgumentContext| {
                let call_id = ctx.call_id.clone();
                Box::pin(async move { Ok(JsonValue::String(call_id)) })
            },
        )),
    )]);
    let client = client(ConnectionOverrides {
        spec: Some(OpenApiSpecSource::Inline(document)),
        base_url: Some(Some(server.uri())),
        tool_call: Some(ConnectionToolCallDefinition {
            provided_arguments: Some(provided),
        }),
        ..Default::default()
    });

    let metadata = metadata(&client).await;
    let properties = named(&metadata, "getProject")
        .expect("getProject")
        .input_schema
        .get("properties")
        .cloned()
        .expect("properties");
    assert!(properties.get("id").is_some());
    assert!(properties.get("teamId").is_none());

    let ctx = share(session_context());
    let result = adam_context::scoped(
        ctx,
        client.execute_tool(
            "getProject",
            json!({ "id": "prj_1", "teamId": "team_from_model" }),
            execute_options(),
        ),
    )
    .await
    .expect("executed");
    assert_eq!(result.get("status"), Some(&json!(200)));
}

#[tokio::test]
async fn serializes_the_request_body_on_execute() {
    let server = MockServer::start().await;
    let document = json!({
        "openapi": "3.0.3",
        "servers": [{ "url": server.uri() }],
        "paths": { "/v1/projects": { "post": {
            "operationId": "createProject",
            "requestBody": { "required": true, "content": { "application/json": {
                "schema": { "type": "object", "properties": { "name": { "type": "string" } } },
            } } },
            "responses": {},
        } } },
    });
    Mock::given(method("POST"))
        .and(path("/v1/projects"))
        .respond_with(|request: &Request| {
            let body: JsonValue = serde_json::from_slice(&request.body).unwrap_or(JsonValue::Null);
            let content_type = request
                .headers
                .get("content-type")
                .and_then(|value| value.to_str().ok())
                .unwrap_or("")
                .to_string();
            ResponseTemplate::new(201)
                .set_body_json(json!({ "body": body, "contentType": content_type }))
        })
        .mount(&server)
        .await;

    let client = client(ConnectionOverrides {
        spec: Some(OpenApiSpecSource::Inline(document)),
        base_url: Some(Some(server.uri())),
        ..Default::default()
    });
    let result = client
        .execute_tool(
            "createProject",
            json!({ "body": { "name": "adam" } }),
            execute_options(),
        )
        .await
        .expect("executed");
    assert_eq!(result.get("status"), Some(&json!(201)));
    assert_eq!(
        result.get("body").and_then(|body| body.get("body")),
        Some(&json!({ "name": "adam" }))
    );
    assert_eq!(
        result.get("body").and_then(|body| body.get("contentType")),
        Some(&json!("application/json"))
    );
}

#[tokio::test]
async fn returns_non_2xx_responses_as_structured_results() {
    let server = MockServer::start().await;
    let document = json!({
        "openapi": "3.0.3",
        "servers": [{ "url": server.uri() }],
        "paths": { "/ping": { "get": { "operationId": "ping", "responses": {} } } },
    });
    Mock::given(method("GET"))
        .and(path("/ping"))
        .respond_with(ResponseTemplate::new(404).set_body_json(json!({ "error": "not found" })))
        .mount(&server)
        .await;

    let client = client(ConnectionOverrides {
        spec: Some(OpenApiSpecSource::Inline(document)),
        base_url: Some(Some(server.uri())),
        ..Default::default()
    });
    let result = client
        .execute_tool("ping", json!({}), execute_options())
        .await
        .expect("executed");
    assert_eq!(result.get("status"), Some(&json!(404)));
    assert_eq!(result.get("statusText"), Some(&json!("Not Found")));
    assert_eq!(
        result.get("body").and_then(|body| body.get("error")),
        Some(&json!("not found"))
    );
}

#[tokio::test]
async fn throws_for_an_unknown_tool_name() {
    let error = client(Default::default())
        .execute_tool("nope", json!({}), execute_options())
        .await
        .expect_err("rejected");
    assert!(
        error
            .to_string()
            .contains("Tool \"nope\" not found in connection \"test\""),
        "{error}"
    );
}

#[tokio::test]
async fn resolves_auth_and_headers_from_the_active_caller() {
    let server = MockServer::start().await;
    let document = json!({
        "openapi": "3.0.3",
        "servers": [{ "url": server.uri() }],
        "paths": { "/ping": { "get": { "operationId": "ping", "responses": {} } } },
    });
    Mock::given(method("GET"))
        .and(path("/ping"))
        .respond_with(|request: &Request| {
            let header = request
                .headers
                .get("x-session")
                .and_then(|value| value.to_str().ok())
                .unwrap_or("")
                .to_string();
            ResponseTemplate::new(200).set_body_json(json!({ "session": header }))
        })
        .mount(&server)
        .await;

    let headers = HeadersDefinition::Map(BTreeMap::from([(
        "x-session".to_string(),
        HeaderValue::Resolver(Arc::new(
            |ctx: Arc<dyn adam_definitions::context::SessionContext>| {
                let id = ctx.session().id.clone();
                Box::pin(async move { Ok(id) })
            },
        )),
    )]));
    let client = client(ConnectionOverrides {
        spec: Some(OpenApiSpecSource::Inline(document)),
        base_url: Some(Some(server.uri())),
        headers: Some(headers),
        ..Default::default()
    });
    let ctx = share(session_context());
    let result = adam_context::scoped(
        ctx,
        client.execute_tool("ping", json!({}), execute_options()),
    )
    .await
    .expect("executed");
    assert_eq!(
        result.get("body").and_then(|body| body.get("session")),
        Some(&json!("session-1"))
    );
}

#[tokio::test]
async fn sends_in_cookie_parameters_as_a_cookie_header() {
    let server = MockServer::start().await;
    let document = json!({
        "openapi": "3.0.3",
        "servers": [{ "url": server.uri() }],
        "paths": { "/ping": { "get": {
            "operationId": "ping",
            "parameters": [{ "name": "session", "in": "cookie", "schema": { "type": "string" } }],
            "responses": {},
        } } },
    });
    Mock::given(method("GET"))
        .and(path("/ping"))
        .respond_with(|request: &Request| {
            let cookie = request
                .headers
                .get("cookie")
                .and_then(|value| value.to_str().ok())
                .unwrap_or("")
                .to_string();
            ResponseTemplate::new(200).set_body_json(json!({ "cookie": cookie }))
        })
        .mount(&server)
        .await;

    let client = client(ConnectionOverrides {
        spec: Some(OpenApiSpecSource::Inline(document)),
        base_url: Some(Some(server.uri())),
        ..Default::default()
    });
    let result = client
        .execute_tool("ping", json!({ "session": "abc" }), execute_options())
        .await
        .expect("executed");
    assert_eq!(
        result.get("body").and_then(|body| body.get("cookie")),
        Some(&json!("session=abc"))
    );
}

// --- security placement ---

async fn security_probe(scheme: JsonValue, requirement: &str) -> JsonValue {
    let server = MockServer::start().await;
    let document = json!({
        "openapi": "3.0.3",
        "servers": [{ "url": server.uri() }],
        "security": [{ requirement: [] }],
        "components": { "securitySchemes": { requirement: scheme } },
        "paths": { "/ping": { "get": { "operationId": "ping", "responses": {} } } },
    });
    Mock::given(method("GET"))
        .and(path("/ping"))
        .respond_with(|request: &Request| {
            ResponseTemplate::new(200).set_body_json(json!({
                "authorization": request
                    .headers
                    .get("authorization")
                    .and_then(|value| value.to_str().ok())
                    .unwrap_or(""),
                "apiKeyHeader": request
                    .headers
                    .get("x-api-key")
                    .and_then(|value| value.to_str().ok())
                    .unwrap_or(""),
                "cookie": request
                    .headers
                    .get("cookie")
                    .and_then(|value| value.to_str().ok())
                    .unwrap_or(""),
                "query": request.url.query().unwrap_or(""),
            }))
        })
        .mount(&server)
        .await;

    let client = client(ConnectionOverrides {
        spec: Some(OpenApiSpecSource::Inline(document)),
        base_url: Some(Some(server.uri())),
        auth: Some(bearer_auth("secret")),
        ..Default::default()
    });
    let result = client
        .execute_tool("ping", json!({}), execute_options())
        .await
        .expect("executed");
    result.get("body").cloned().expect("a body")
}

#[tokio::test]
async fn places_the_credential_in_an_api_key_header_security_scheme() {
    let body = security_probe(
        json!({ "type": "apiKey", "in": "header", "name": "X-Api-Key" }),
        "apiKeyAuth",
    )
    .await;
    assert_eq!(body.get("apiKeyHeader"), Some(&json!("secret")));
    assert_eq!(body.get("authorization"), Some(&json!("")));
}

#[tokio::test]
async fn places_the_credential_in_an_api_key_query_security_scheme() {
    let body = security_probe(
        json!({ "type": "apiKey", "in": "query", "name": "api_key" }),
        "apiKeyAuth",
    )
    .await;
    assert_eq!(body.get("query"), Some(&json!("api_key=secret")));
    assert_eq!(body.get("authorization"), Some(&json!("")));
}

#[tokio::test]
async fn uses_http_basic_auth_when_the_security_scheme_is_basic() {
    let body = security_probe(json!({ "type": "http", "scheme": "basic" }), "basicAuth").await;
    assert_eq!(body.get("authorization"), Some(&json!("Basic secret")));
}

#[tokio::test]
async fn keeps_bearer_auth_for_http_bearer_and_oauth2_schemes() {
    let bearer = security_probe(json!({ "type": "http", "scheme": "bearer" }), "bearerAuth").await;
    assert_eq!(bearer.get("authorization"), Some(&json!("Bearer secret")));
    let oauth = security_probe(json!({ "type": "oauth2", "flows": {} }), "oauth").await;
    assert_eq!(oauth.get("authorization"), Some(&json!("Bearer secret")));
}

#[tokio::test]
async fn places_credentials_from_swagger_2_security_definitions() {
    let server = MockServer::start().await;
    let document = json!({
        "swagger": "2.0",
        "host": server.uri().replace("http://", ""),
        "schemes": ["http"],
        "security": [{ "apiKeyAuth": [] }],
        "securityDefinitions": { "apiKeyAuth": { "type": "apiKey", "in": "header", "name": "X-Api-Key" } },
        "paths": { "/ping": { "get": { "operationId": "ping", "responses": {} } } },
    });
    Mock::given(method("GET"))
        .and(path("/ping"))
        .respond_with(|request: &Request| {
            ResponseTemplate::new(200).set_body_json(json!({
                "apiKeyHeader": request
                    .headers
                    .get("x-api-key")
                    .and_then(|value| value.to_str().ok())
                    .unwrap_or(""),
            }))
        })
        .mount(&server)
        .await;

    let client = client(ConnectionOverrides {
        spec: Some(OpenApiSpecSource::Inline(document)),
        base_url: Some(Some(server.uri())),
        auth: Some(bearer_auth("secret")),
        ..Default::default()
    });
    let result = client
        .execute_tool("ping", json!({}), execute_options())
        .await
        .expect("executed");
    assert_eq!(
        result.get("body").and_then(|body| body.get("apiKeyHeader")),
        Some(&json!("secret"))
    );
}

/// eve: "refuses a spec redirected onto an insecure transport". `load_document` re-runs
/// `assert_secure_url` against `response.url()` whenever a redirect changes it, so this pins the
/// exact check that path relies on.
#[test]
fn refuses_a_spec_redirected_onto_an_insecure_transport() {
    let error = assert_secure_url("http://attacker.example.com/spec", "test", "spec").unwrap_err();
    assert!(
        error.to_string().contains("must use https for its spec"),
        "{error}"
    );
}

/// eve: "keeps operations whose input schemas cannot be validated locally". A malformed
/// parameter schema (`enum` that isn't an array) is not itself checked by `validate_input_schema`
/// (which only inspects the operation's outer `type`/`properties` shape), so it passes through
/// untouched instead of dropping the operation.
#[tokio::test]
async fn keeps_operations_whose_input_schemas_cannot_be_validated_locally() {
    let document = json!({
        "openapi": "3.0.3",
        "info": { "title": "T", "version": "1" },
        "servers": [{ "url": "https://api.example.com" }],
        "paths": {
            "/valid": { "get": {
                "operationId": "getValid",
                "parameters": [{ "name": "id", "in": "query", "schema": { "type": "string" } }],
                "responses": { "200": { "description": "ok" } },
            } },
            "/invalid": { "get": {
                "operationId": "getInvalid",
                "parameters": [{ "name": "state", "in": "query", "schema": { "enum": "not-an-array" } }],
                "responses": { "200": { "description": "ok" } },
            } },
        },
    });
    let metadata = metadata(&client(ConnectionOverrides {
        spec: Some(OpenApiSpecSource::Inline(document)),
        ..Default::default()
    }))
    .await;
    assert!(named(&metadata, "getValid").is_some());
    let invalid = named(&metadata, "getInvalid").expect("getInvalid");
    assert_eq!(
        invalid
            .input_schema
            .get("properties")
            .and_then(|p| p.get("state")),
        Some(&json!({ "enum": "not-an-array" }))
    );
}

#[path = "openapi_followup_tests.rs"]
mod followup;

#[path = "openapi_redirect_tests.rs"]
mod redirect_boundary;
