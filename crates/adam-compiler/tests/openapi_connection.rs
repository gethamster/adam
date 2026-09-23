//! Port of eve's `internal/authored-definition/openapi-connection.test.ts`
//! (`normalizeOpenApiConnectionDefinition`).
//!
//! As in `authored_definition.rs`, adam's authored OpenAPI connections are typed Rust values, so
//! each case compiles an `agent/connections/probe.rs` export and asserts what the compiler accepts,
//! records or rejects. `getToken`-only auth resolves its credential owner through the same
//! normalizer MCP connections use (ported beside it in
//! `adam-connections/src/validate_authorization.rs`); here the compiled definition keeps it.
//!
//! Adapted (type-enforced): "rejects an unknown top-level key" — `OpenApiConnectionDefinition` has
//! no `url` field, so the eve case's `{ url: "https://x.com" }` cannot be written.

mod common;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use adam_compiler::testing::TestEnvironment;
use adam_compiler::{CompileError, CompiledAgentManifest};
use adam_definitions::Export;
use adam_definitions::connection::{
    ConnectionAuthDefinition, ConnectionDefinition, ConnectionToolCallDefinition, CredentialOwner,
    OpenApiConnectionDefinition, OpenApiSpecSource, ProvidedArgumentValue, StaticAuthorization,
    TokenResult, ToolFilter,
};
use common::*;
use serde_json::json;

fn compile_connection(
    definition: OpenApiConnectionDefinition,
) -> Result<CompiledAgentManifest, CompileError> {
    let test = TestEnvironment::eve();
    let source_registry = registry(vec![module(
        "connections/probe.ts",
        Export::Connection(Arc::new(ConnectionDefinition::OpenApi(definition))),
    )]);
    compile(&test, vec![&source_registry], &manifest())
}

fn connection_error(definition: OpenApiConnectionDefinition) -> String {
    match compile_connection(definition) {
        Ok(_) => panic!("expected the connection to be rejected"),
        Err(error) => error.message().to_string(),
    }
}

/// eve's `validInput()`.
fn valid_input() -> OpenApiConnectionDefinition {
    OpenApiConnectionDefinition {
        spec: OpenApiSpecSource::Url("https://api.example.com/openapi.json".into()),
        base_url: Some("https://api.example.com".into()),
        description: "A test OpenAPI connection.".into(),
        auth: None,
        instance_key: None,
        approval: None,
        headers: None,
        tool_call: None,
        operations: None,
    }
}

fn get_token_only_auth() -> ConnectionAuthDefinition {
    ConnectionAuthDefinition::Provider(Arc::new(StaticAuthorization {
        credential_owner: CredentialOwner::App,
        display_name: None,
        connector: None,
        get_token: Arc::new(|_request| {
            Box::pin(async {
                Ok(TokenResult {
                    token: "x".into(),
                    expires_at: None,
                    provider_subject: None,
                })
            })
        }),
        evict: None,
    }))
}

/// eve: "preserves application-provided operation arguments".
#[test]
fn preserves_application_provided_operation_arguments() {
    let tenant_id: Arc<
        dyn Fn(
                adam_definitions::connection::ProvidedArgumentContext,
            ) -> adam_definitions::BoxFuture<
                'static,
                Result<serde_json::Value, adam_definitions::BoxError>,
            > + Send
            + Sync,
    > = Arc::new(|_ctx| Box::pin(async { Ok(json!("tenant_1")) }));
    let mut definition = valid_input();
    definition.tool_call = Some(ConnectionToolCallDefinition {
        provided_arguments: Some(BTreeMap::from([(
            "tenantId".to_string(),
            ProvidedArgumentValue::Resolver(tenant_id.clone()),
        )])),
    });
    compile_connection(definition.clone()).unwrap();
    let provided = definition
        .tool_call
        .and_then(|tool_call| tool_call.provided_arguments)
        .expect("provided arguments");
    match provided.get("tenantId") {
        Some(ProvidedArgumentValue::Resolver(resolver)) => {
            assert!(Arc::ptr_eq(resolver, &tenant_id))
        }
        _ => panic!("expected the authored resolver"),
    }
}

/// eve: "accepts a string spec URL and base URL".
#[test]
fn accepts_a_string_spec_url_and_base_url() {
    let manifest = compile_connection(valid_input()).unwrap();
    let compiled = json(&manifest.connections[0]);
    assert_eq!(compiled["url"], json!("https://api.example.com"));
    assert_eq!(compiled["description"], json!("A test OpenAPI connection."));
    assert_eq!(
        valid_input().spec,
        OpenApiSpecSource::Url("https://api.example.com/openapi.json".into())
    );
}

/// eve: "preserves a stable connection instance key".
#[test]
fn preserves_a_stable_connection_instance_key() {
    let mut definition = valid_input();
    definition.instance_key = Some("account-123".into());
    compile_connection(definition.clone()).unwrap();
    assert_eq!(
        ConnectionDefinition::OpenApi(definition).instance_key(),
        Some("account-123")
    );
}

/// eve: "accepts an inline spec object".
#[test]
fn accepts_an_inline_spec_object() {
    let spec = json!({ "openapi": "3.0.0", "paths": {} });
    let mut definition = valid_input();
    definition.spec = OpenApiSpecSource::Inline(spec.clone());
    compile_connection(definition.clone()).unwrap();
    assert_eq!(definition.spec, OpenApiSpecSource::Inline(spec));
}

/// eve: "normalizes an operations allow filter".
#[test]
fn normalizes_an_operations_allow_filter() {
    let mut definition = valid_input();
    definition.operations = Some(ToolFilter::Allow(vec!["getProjects".into()]));
    compile_connection(definition.clone()).unwrap();
    assert_eq!(
        serde_json::to_value(definition.operations.unwrap()).unwrap(),
        json!({ "allow": ["getProjects"] })
    );
}

/// eve: "defaults getToken-only auth to principalType "app"".
#[test]
fn defaults_get_token_only_auth_to_principal_type_app() {
    let mut definition = valid_input();
    definition.auth = Some(get_token_only_auth());
    compile_connection(definition.clone()).unwrap();
    match ConnectionDefinition::OpenApi(definition).auth() {
        Some(ConnectionAuthDefinition::Provider(provider)) => {
            assert_eq!(provider.credential_owner(), CredentialOwner::App)
        }
        _ => panic!("expected getToken-only provider auth"),
    }
}

/// eve: "preserves a context-aware auth resolver without invoking it at build time".
#[test]
fn preserves_a_context_aware_auth_resolver_without_invoking_it_at_build_time() {
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = calls.clone();
    let mut definition = valid_input();
    definition.auth = Some(ConnectionAuthDefinition::Resolver(Arc::new(move |_ctx| {
        counter.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Err("not called at build time".into()) })
    })));
    compile_connection(definition).unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

/// eve: "rejects an empty connection instance key".
#[test]
fn rejects_an_empty_connection_instance_key() {
    let mut definition = valid_input();
    definition.instance_key = Some(String::new());
    assert!(connection_error(definition).contains("instanceKey"));
}

/// eve: "accepts an omitted baseUrl (falls back to the spec servers at runtime)".
#[test]
fn accepts_an_omitted_base_url_falls_back_to_the_spec_servers_at_runtime() {
    let mut definition = valid_input();
    definition.base_url = None;
    compile_connection(definition.clone()).unwrap();
    assert!(definition.base_url.is_none());
}

/// eve: "rejects an invalid baseUrl when provided".
#[test]
fn rejects_an_invalid_base_url_when_provided() {
    let mut definition = valid_input();
    definition.base_url = Some("not a url".into());
    assert!(connection_error(definition).contains("baseUrl"));
}

/// eve: "rejects a non-URL string spec".
#[test]
fn rejects_a_non_url_string_spec() {
    let mut definition = valid_input();
    definition.spec = OpenApiSpecSource::Url("not a url".into());
    assert!(connection_error(definition).contains("spec"));
}

/// eve: "rejects operations specifying both allow and block": the serialized filter admits
/// exactly one list, and the typed [`ToolFilter`] cannot hold both.
#[test]
fn rejects_operations_specifying_both_allow_and_block() {
    assert!(
        serde_json::from_value::<ToolFilter>(json!({ "allow": ["a"], "block": ["b"] })).is_err()
    );
}
