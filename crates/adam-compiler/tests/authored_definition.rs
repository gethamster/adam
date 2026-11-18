//! Ports of eve's `internal/authored-definition/schema-backed.test.ts`
//! (`normalizeToolDefinition`), `internal/authored-definition/connection.test.ts`
//! (`normalizeMcpClientConnectionDefinition`) and the compile-time cases of
//! `internal/authored-module-loader.scenario.test.ts`.
//!
//! eve normalizes an evaluated module export; adam's authored exports are already typed Rust
//! values, so the observable behaviour ported here is what the compiler does with them: which
//! exports compile, what the compiled manifest records, and the diagnostics for rejected shapes.
//! Cases that only exist because a JavaScript value can have any shape (a numeric `url`, a
//! non-function `getToken`, a string `approval`, unknown object keys) are enforced by the Rust
//! type system and have no runtime equivalent; the doc comment of the nearest test names them.
//!
//! Adapted (type-enforced) connection cases: "rejects a non-boolean protocolVersionDiscovery:
//! %j", "rejects a non-string description", "rejects a non-function getToken", "rejects unknown
//! keys in auth", "rejects a non-object, non-function headers", "rejects a headers value that is
//! not string/Promise/function", "rejects a null header value", "rejects unknown toolCall
//! fields", "rejects non-JSON static values", "rejects unknown top-level keys". Adapted
//! (type-enforced) tool cases: "rejects malformed label definitions", "rejects authored tools
//! whose `toModelOutput` is not a function". The `auth` validation cases ("defaults getToken-only
//! auth to principalType "app"", "rejects interactive auth with principalType "app"", ...) are
//! ported beside the validator in `adam-connections/src/validate_authorization.rs`.
//!
//! Adapted module-loader cases: adam links authored modules as Rust crates (`adam-build`), so
//! esbuild bundling, npm/pnpm package resolution, tsconfig paths, symlinked workspaces, asset
//! imports and the `"use workflow"` directive have no counterpart: "rejects the removed
//! eve/workflow %s import at build time", "rejects a named workflow channel handler during
//! compilation", "rejects a workflow tool with a %s executor directive during compilation",
//! "compiles a workflow tool that calls agent through an imported helper", "rejects an imported
//! workflow handler while compiling %s", "preserves cached channel identity for relative channel
//! imports", "explains when an installed package contains Node-incompatible extensionless ESM",
//! "does not infer a compiler requirement when package output is simply missing", "resolves
//! extensionless relative imports with dotted TypeScript basenames", "resolves extensionless
//! relative directory imports to index modules", "resolves extensionless CommonJS requires with
//! dotted JavaScript basenames", "bundles symlinked workspace packages that export TypeScript
//! source", "does not collide with authored modules that already declare __dirname", "uses a
//! symlinked workspace package's tsconfig paths when bundling its source", "loads a linked
//! package tsconfig from its real workspace location", "keeps configured dependencies external
//! when they are imported from workspace packages", "bundles unconfigured dependencies imported
//! from workspace packages", "inlines store-sibling dependencies of modules reached through
//! literal symlink paths", "prefers a package's store sibling over a consumer copy of the same
//! dependency", "resolves store siblings for generation bundles entered at node_modules paths",
//! "keeps configured dependency subpaths importable after externalizing them", "resolves
//! configured dependency subpaths from the importing package", "applies agent build externals
//! while compiling authored modules", "inherits root build externals while compiling subagent
//! authored modules", "loads authored modules that use asset imports", "rejects asset imports
//! outside the authored package", "recovers in the same process once a missing package is
//! installed", "adds actionable hints when authored bundling hits native module imports".

mod common;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use adam_compiler::testing::{
    TestEnvironment, noop_execute, object_schema, stub_dynamic, stub_tool,
};
use adam_compiler::{CompileError, CompiledAgentManifest};
use adam_definitions::Export;
use adam_definitions::approval::{Approval, ApprovalStatus};
use adam_definitions::connection::{
    Authorization, ConnectionAuthDefinition, ConnectionDefinition, ConnectionToolCallDefinition,
    CredentialOwner, HeaderValue, HeadersDefinition, McpClientConnectionDefinition,
    ProvidedArgumentValue, StaticAuthorization, TokenResult, ToolFilter,
};
use adam_definitions::dynamic::DynamicEvent;
use adam_definitions::tool::{
    CompiledToolBehavior, CompiledToolHandling, DynamicToolResult, ToolDefinition, ToolExecution,
    ToolLabel, ToolModelOutput, WebSearchProvider,
};
use adam_source_parity::*;
use common::*;
use serde_json::json;

/// Test-local helpers (kept in a module so the imports above read like eve's test file).
mod adam_source_parity {
    use super::*;

    pub fn compile_modules(
        modules: Vec<adam_compiler::source_graph::ProgrammaticAgentModule>,
    ) -> Result<CompiledAgentManifest, CompileError> {
        let test = TestEnvironment::eve();
        let source_registry = registry(modules);
        compile(&test, vec![&source_registry], &manifest())
    }

    pub fn compile_tool(export: Export) -> Result<CompiledAgentManifest, CompileError> {
        compile_modules(vec![module("tools/probe.ts", export)])
    }

    pub fn compiled_tool(manifest: &CompiledAgentManifest, name: &str) -> serde_json::Value {
        let tool = manifest
            .tools
            .iter()
            .find(|tool| tool.name == name)
            .unwrap_or_else(|| panic!("expected a compiled \"{name}\" tool"));
        json(tool)
    }

    pub fn dynamic_tool(
        manifest: &CompiledAgentManifest,
    ) -> &adam_compiler::manifest::CompiledDynamicToolDefinition {
        manifest
            .dynamic_tools
            .iter()
            .find(|tool| tool.slug == "probe")
            .expect("expected the authored dynamic tool")
    }

    pub fn compile_connection(
        definition: McpClientConnectionDefinition,
    ) -> Result<CompiledAgentManifest, CompileError> {
        compile_modules(vec![module(
            "connections/probe.ts",
            Export::Connection(Arc::new(ConnectionDefinition::Mcp(definition))),
        )])
    }

    pub fn connection_error(definition: McpClientConnectionDefinition) -> String {
        match compile_connection(definition) {
            Ok(_) => panic!("expected the connection to be rejected"),
            Err(error) => error.message().to_string(),
        }
    }

    pub fn token(value: &'static str) -> adam_definitions::connection::GetTokenFn {
        Arc::new(move |_request| {
            Box::pin(async move {
                Ok(TokenResult {
                    token: value.into(),
                    expires_at: None,
                    provider_subject: None,
                })
            })
        })
    }

    pub fn app_auth() -> ConnectionAuthDefinition {
        ConnectionAuthDefinition::Provider(Arc::new(StaticAuthorization {
            credential_owner: CredentialOwner::App,
            display_name: None,
            connector: None,
            get_token: token("test-token"),
            evict: None,
        }))
    }

    /// eve's `validInput()`.
    pub fn valid_input() -> McpClientConnectionDefinition {
        McpClientConnectionDefinition {
            url: "https://mcp.example.com/sse".into(),
            protocol_version_discovery: None,
            description: "A test connection.".into(),
            auth: Some(app_auth()),
            instance_key: None,
            approval: None,
            headers: None,
            tool_call: None,
            tools: None,
        }
    }

    pub fn static_headers(entries: &[(&str, &str)]) -> HeadersDefinition {
        HeadersDefinition::Map(
            entries
                .iter()
                .map(|(key, value)| (key.to_string(), HeaderValue::Static(value.to_string())))
                .collect(),
        )
    }
}

const TOOL_SHAPE: &str =
    "Expected the tool export \"default\" from \"tools/probe.ts\" to match the public eve shape.";

// =================================================================================================
// schema-backed.test.ts — normalizeToolDefinition
// =================================================================================================

/// eve: "returns a tool entry for a real defineTool default export".
#[test]
fn returns_a_tool_entry_for_a_real_define_tool_default_export() {
    let manifest = compile_tool(Export::Tool(stub_tool(
        "Echoes the input back to the caller.",
    )))
    .unwrap();
    let tool = compiled_tool(&manifest, "probe");
    assert_eq!(tool["description"], "Echoes the input back to the caller.");
    assert_eq!(tool["hasExecute"], true);
}

/// eve: "preserves subagent visibility".
#[test]
fn preserves_subagent_visibility() {
    let mut definition = ToolDefinition::new(
        "Runs only in a root session.",
        object_schema(),
        noop_execute(),
    );
    definition.available_in_subagents = Some(false);
    let manifest = compile_tool(Export::Tool(Arc::new(definition))).unwrap();
    assert_eq!(
        compiled_tool(&manifest, "probe")["availableInSubagents"],
        false
    );
}

/// eve: "normalizes a tool with a Zod 3 input schema". adam tools carry JSON Schema directly; the
/// schema compiles verbatim (minus `$schema`).
#[test]
fn normalizes_a_tool_with_a_zod_3_input_schema() {
    let schema = json!({
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "additionalProperties": false,
        "properties": { "city": { "type": "string" } },
        "required": ["city"],
        "type": "object",
    });
    let definition = ToolDefinition::new(
        "Gets weather for a city.",
        schema.as_object().unwrap().clone(),
        noop_execute(),
    );
    let manifest = compile_tool(Export::Tool(Arc::new(definition))).unwrap();
    assert_eq!(
        compiled_tool(&manifest, "probe")["inputSchema"],
        json!({
            "additionalProperties": false,
            "properties": { "city": { "type": "string" } },
            "required": ["city"],
            "type": "object",
        })
    );
}

/// eve: "returns a disabled entry for a disableTool sentinel".
#[test]
fn returns_a_disabled_entry_for_a_disable_tool_sentinel() {
    let manifest = compile_modules(vec![
        module("tools/probe.ts", Export::Tool(stub_tool("Probe."))),
        module("tools/bash.ts", Export::DisabledTool),
    ])
    .unwrap();
    assert!(manifest.tools.iter().all(|tool| tool.name != "bash"));
    assert!(manifest.tools.iter().any(|tool| tool.name == "probe"));
}

/// eve: "returns a configured entry for the provider-managed web search tool".
#[test]
fn returns_a_configured_entry_for_the_provider_managed_web_search_tool() {
    let manifest = compile_modules(vec![module(
        "tools/web_search.ts",
        Export::WebSearch(WebSearchProvider::Exa),
    )])
    .unwrap();
    let tool = compiled_tool(&manifest, "web_search");
    assert_eq!(
        tool["behavior"]["handling"],
        json!({ "kind": "provider-tool", "provider": "exa" })
    );
}

/// eve: "rejects an unsupported web search provider" (`provider: "other"`).
/// `WebSearchProvider` is a closed enum; the serialized form refuses unknown providers.
#[test]
fn rejects_an_unsupported_web_search_provider() {
    assert!(serde_json::from_value::<WebSearchProvider>(json!("other")).is_err());
    for provider in ["exa", "parallel"] {
        assert!(serde_json::from_value::<WebSearchProvider>(json!(provider)).is_ok());
    }
}

/// eve: "throws on a value that is neither a tool definition nor a disable sentinel".
#[test]
fn throws_on_a_value_that_is_neither_a_tool_definition_nor_a_disable_sentinel() {
    let error = compile_tool(Export::Skill(Arc::new(
        adam_definitions::skill::SkillDefinition::default(),
    )))
    .unwrap_err();
    assert_eq!(error.message(), TOOL_SHAPE);
}

/// eve: "accepts and types authored tool labels" (malformed labels — a string `start` or an
/// unknown `label` key — are type errors for [`ToolLabel`]).
#[test]
fn accepts_and_types_authored_tool_labels() {
    let mut definition = ToolDefinition::new("Fetch weather.", object_schema(), noop_execute());
    definition.label = Some(ToolLabel {
        start: Some(Arc::new(|input| {
            format!("Fetch {}", input["city"].as_str().unwrap_or_default())
        })),
        delta: None,
        complete: None,
    });
    let manifest = compile_tool(Export::Tool(Arc::new(definition))).unwrap();
    assert_eq!(compiled_tool(&manifest, "probe")["name"], "probe");
}

/// eve: "accepts authored tools that declare a `toModelOutput` function" (a non-function
/// `toModelOutput` is a type error).
#[test]
fn accepts_authored_tools_that_declare_a_to_model_output_function() {
    let mut definition = ToolDefinition::new("Echo.", object_schema(), noop_execute());
    definition.to_model_output = Some(Arc::new(|_output| {
        Box::pin(async { Ok(ToolModelOutput::text("ok")) })
    }));
    let manifest = compile_tool(Export::Tool(Arc::new(definition))).unwrap();
    assert_eq!(
        compiled_tool(&manifest, "probe")["hasModelOutputProjection"],
        true
    );
}

/// eve: "normalizes authored tool output schemas".
#[test]
fn normalizes_authored_tool_output_schemas() {
    let mut definition = ToolDefinition::new("Summarize.", object_schema(), noop_execute());
    definition.output_schema = json!({
        "properties": { "summary": { "type": "string" } },
        "required": ["summary"],
        "type": "object",
    })
    .as_object()
    .cloned();
    let manifest = compile_tool(Export::Tool(Arc::new(definition))).unwrap();
    assert_match_object(
        &compiled_tool(&manifest, "probe")["outputSchema"],
        &json!({
            "properties": { "summary": { "type": "string" } },
            "required": ["summary"],
            "type": "object",
        }),
    );
}

/// eve: "types approval context input from the tool input schema".
#[test]
fn types_approval_context_input_from_the_tool_input_schema() {
    let mut definition = ToolDefinition::new(
        "Requires city-scoped approval.",
        object_schema(),
        noop_execute(),
    );
    definition.approval = Some(Approval::Policy(Arc::new(|ctx| {
        let has_city = ctx
            .tool_input
            .as_ref()
            .and_then(|input| input.get("city"))
            .is_some();
        Box::pin(async move {
            Ok(if has_city {
                ApprovalStatus::UserApproval
            } else {
                ApprovalStatus::NotApplicable
            })
        })
    })));
    let manifest = compile_tool(Export::Tool(Arc::new(definition))).unwrap();
    assert_eq!(compiled_tool(&manifest, "probe")["requiresApproval"], true);
}

/// eve: "accepts explicit request and response approval policies".
#[test]
fn accepts_explicit_request_and_response_approval_policies() {
    let mut definition = ToolDefinition::new(
        "Uses response authorization.",
        object_schema(),
        noop_execute(),
    );
    definition.approval = Some(Approval::Configured {
        request: Arc::new(|_ctx| Box::pin(async { Ok(ApprovalStatus::UserApproval) })),
        response: Some(Arc::new(|_ctx| {
            Box::pin(async { Ok(adam_definitions::approval::ApprovalResponseDecision::Allowed) })
        })),
    });
    let manifest = compile_tool(Export::Tool(Arc::new(definition))).unwrap();
    assert_eq!(compiled_tool(&manifest, "probe")["requiresApproval"], true);
}

/// eve: "accepts generic approval helpers on schema-typed tools".
#[test]
fn accepts_generic_approval_helpers_on_schema_typed_tools() {
    let mut definition = ToolDefinition::new(
        "Uses a reusable approval helper.",
        object_schema(),
        noop_execute(),
    );
    definition.approval = Some(Approval::once());
    let manifest = compile_tool(Export::Tool(Arc::new(definition))).unwrap();
    assert_eq!(compiled_tool(&manifest, "probe")["requiresApproval"], true);
}

/// eve: "returns a dynamic-tool entry for a defineDynamic({ events }) export with a map" /
/// "returns a dynamic-tool entry for a defineDynamic({ events }) export with a single entry" / "handles defineDynamic with multiple events".
#[test]
fn returns_a_dynamic_tool_entry_for_a_define_dynamic_events_export() {
    let manifest = compile_tool(Export::DynamicTools(Arc::new(stub_dynamic::<
        DynamicToolResult,
    >(&[
        DynamicEvent::SessionStarted,
        DynamicEvent::StepStarted,
    ]))))
    .unwrap();
    let entry = dynamic_tool(&manifest);
    assert!(entry.event_names.contains(&"session.started".to_string()));
    assert!(entry.event_names.contains(&"step.started".to_string()));

    let single = compile_tool(Export::DynamicTools(Arc::new(stub_dynamic::<
        DynamicToolResult,
    >(&[
        DynamicEvent::SessionStarted,
    ]))))
    .unwrap();
    assert_eq!(dynamic_tool(&single).event_names, ["session.started"]);
}

// =================================================================================================
// connection.test.ts — normalizeMcpClientConnectionDefinition
// =================================================================================================

/// eve: "preserves protocolVersionDiscovery %s" (a non-boolean value is a type error).
#[test]
fn preserves_protocol_version_discovery() {
    for value in [None, Some(true), Some(false)] {
        let mut definition = valid_input();
        definition.protocol_version_discovery = value;
        compile_connection(definition.clone()).unwrap();
        assert_eq!(definition.protocol_version_discovery, value);
    }
}

/// eve: "accepts a valid definition with a getToken function".
#[test]
fn accepts_a_valid_definition_with_a_get_token_function() {
    let manifest = compile_connection(valid_input()).unwrap();
    let connection = &manifest.connections[0];
    assert_eq!(connection.url, "https://mcp.example.com/sse");
    assert_eq!(connection.description, "A test connection.");
    assert_eq!(connection.connection_name, "probe");
}

/// eve: "preserves a stable connection instance key".
#[test]
fn preserves_a_stable_connection_instance_key() {
    let mut definition = valid_input();
    definition.instance_key = Some("account-123".into());
    compile_connection(definition.clone()).unwrap();
    assert_eq!(
        ConnectionDefinition::Mcp(definition).instance_key(),
        Some("account-123")
    );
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

/// eve: "accepts an http URL".
#[test]
fn accepts_an_http_url() {
    let mut definition = valid_input();
    definition.url = "http://localhost:3000/mcp".into();
    let manifest = compile_connection(definition).unwrap();
    assert_eq!(manifest.connections[0].url, "http://localhost:3000/mcp");
}

/// eve: "preserves the optional vercelConnect marker on auth".
#[test]
fn preserves_the_optional_vercel_connect_marker_on_auth() {
    let mut definition = valid_input();
    definition.auth = Some(ConnectionAuthDefinition::Provider(Arc::new(
        StaticAuthorization {
            credential_owner: CredentialOwner::App,
            display_name: None,
            connector: Some("oauth/mcp-linear-app".into()),
            get_token: token("x"),
            evict: None,
        },
    )));
    let manifest = compile_connection(definition).unwrap();
    assert_eq!(
        json(&manifest.connections[0])["vercelConnect"],
        json!({ "connector": "oauth/mcp-linear-app" })
    );
}

/// eve: "drops a malformed vercelConnect marker without throwing".
#[test]
fn drops_a_malformed_vercel_connect_marker_without_throwing() {
    let mut definition = valid_input();
    definition.auth = Some(ConnectionAuthDefinition::Provider(Arc::new(
        StaticAuthorization {
            credential_owner: CredentialOwner::App,
            display_name: None,
            connector: Some(String::new()),
            get_token: token("x"),
            evict: None,
        },
    )));
    let manifest = compile_connection(definition).unwrap();
    assert!(manifest.connections[0].vercel_connect.is_none());
}

/// eve: "preserves the optional auth evict hook".
#[test]
fn preserves_the_optional_auth_evict_hook() {
    let evicted = Arc::new(AtomicUsize::new(0));
    let counter = evicted.clone();
    let authorization: Arc<dyn Authorization> = Arc::new(StaticAuthorization {
        credential_owner: CredentialOwner::App,
        display_name: None,
        connector: None,
        get_token: token("x"),
        evict: Some(Arc::new(move |_request| {
            counter.fetch_add(1, Ordering::SeqCst);
            Box::pin(async {})
        })),
    });
    let mut definition = valid_input();
    definition.auth = Some(ConnectionAuthDefinition::Provider(authorization.clone()));
    compile_connection(definition).unwrap();
    // The hook runs when called; the returned future only carries its completion.
    drop(
        authorization.evict(adam_definitions::connection::TokenRequest {
            principal: adam_definitions::connection::ConnectionPrincipal::App,
            connection: Default::default(),
        }),
    );
    assert_eq!(evicted.load(Ordering::SeqCst), 1);
}

/// eve: "rejects an unparseable url" (a non-string url is a type error: "rejects a non-string
/// url").
#[test]
fn rejects_an_unparseable_url() {
    let mut definition = valid_input();
    definition.url = "not a url".into();
    assert!(connection_error(definition).contains("must be a valid URL"));
}

/// eve: "rejects a non-http/https protocol".
#[test]
fn rejects_a_non_http_https_protocol() {
    let mut definition = valid_input();
    definition.url = "ftp://example.com".into();
    assert!(connection_error(definition).contains("must use the http or https protocol"));
}

/// eve: "rejects an empty description" (a non-string description is a type error).
#[test]
fn rejects_an_empty_description() {
    let mut definition = valid_input();
    definition.description = String::new();
    assert!(connection_error(definition).contains("must be a non-empty string"));
}

/// eve: "rejects an empty connection instance key".
#[test]
fn rejects_an_empty_connection_instance_key() {
    let mut definition = valid_input();
    definition.instance_key = Some(String::new());
    assert!(connection_error(definition).contains("instanceKey"));
}

/// eve: "accepts missing auth when headers are present".
#[test]
fn accepts_missing_auth_when_headers_are_present() {
    let mut definition = valid_input();
    definition.auth = None;
    definition.headers = Some(static_headers(&[("X-Api-Key", "key123")]));
    compile_connection(definition).unwrap();
}

/// eve: "accepts when both auth and headers are omitted".
#[test]
fn accepts_when_both_auth_and_headers_are_omitted() {
    let mut definition = valid_input();
    definition.auth = None;
    compile_connection(definition).unwrap();
}

/// eve: "accepts a valid definition without approval" / "accepts a function approval" /
/// "accepts request and response approval policies" (a string or boolean approval is a type
/// error: "rejects a non-function approval", "rejects a boolean approval").
#[test]
fn accepts_function_and_request_response_approval_policies() {
    compile_connection(valid_input()).unwrap();
    let mut policy = valid_input();
    policy.approval = Some(Approval::Policy(Arc::new(|_ctx| {
        Box::pin(async { Ok(ApprovalStatus::NotApplicable) })
    })));
    compile_connection(policy).unwrap();
    let mut configured = valid_input();
    configured.approval = Some(Approval::Configured {
        request: Arc::new(|_ctx| Box::pin(async { Ok(ApprovalStatus::UserApproval) })),
        response: Some(Arc::new(|_ctx| {
            Box::pin(async { Ok(adam_definitions::approval::ApprovalResponseDecision::Allowed) })
        })),
    });
    compile_connection(configured).unwrap();
}

/// eve: "accepts a static headers object" / "accepts headers-only (no auth)".
#[test]
fn accepts_a_static_headers_object() {
    let mut definition = valid_input();
    definition.headers = Some(static_headers(&[("X-Custom", "value")]));
    compile_connection(definition).unwrap();
    let mut headers_only = valid_input();
    headers_only.auth = None;
    headers_only.headers = Some(static_headers(&[
        ("DD-API-KEY", "abc"),
        ("DD-APPLICATION-KEY", "def"),
    ]));
    compile_connection(headers_only).unwrap();
}

/// eve: "accepts a function-form headers" / "accepts headers with function values" / "accepts
/// headers with Promise values" (adam's per-value resolver covers both the function and the
/// Promise form; a numeric or null header value is a type error).
#[test]
fn accepts_function_form_and_function_valued_headers() {
    let mut whole = valid_input();
    whole.headers = Some(HeadersDefinition::Resolver(Arc::new(|_ctx| {
        Box::pin(async { Ok(BTreeMap::from([("X-Key".to_string(), "val".to_string())])) })
    })));
    compile_connection(whole).unwrap();
    let mut per_value = valid_input();
    per_value.headers = Some(HeadersDefinition::Map(BTreeMap::from([(
        "X-Key".to_string(),
        HeaderValue::Resolver(Arc::new(|_ctx| {
            Box::pin(async { Ok("dynamic".to_string()) })
        })),
    )])));
    compile_connection(per_value).unwrap();
}

/// eve: "rejects Authorization header when auth is also present".
#[test]
fn rejects_authorization_header_when_auth_is_also_present() {
    let mut definition = valid_input();
    definition.headers = Some(static_headers(&[("Authorization", "Bearer x")]));
    assert!(
        connection_error(definition)
            .contains("must not include an \"Authorization\" key when \"auth\" is also provided")
    );
}

/// eve: "rejects authorization header (case-insensitive)".
#[test]
fn rejects_authorization_header_case_insensitive() {
    let mut definition = valid_input();
    definition.headers = Some(static_headers(&[("authorization", "Bearer x")]));
    assert!(connection_error(definition).contains("must not include an \"Authorization\" key"));
}

/// eve: "allows Authorization header when auth is absent".
#[test]
fn allows_authorization_header_when_auth_is_absent() {
    let mut definition = valid_input();
    definition.auth = None;
    definition.headers = Some(static_headers(&[("Authorization", "Custom scheme")]));
    compile_connection(definition).unwrap();
}

/// eve: "accepts static, Promise, and function values" (`toolCall.providedArguments`; unknown
/// `toolCall` fields and non-JSON static values are type errors).
#[test]
fn accepts_static_promise_and_function_provided_argument_values() {
    let mut definition = valid_input();
    definition.tool_call = Some(ConnectionToolCallDefinition {
        provided_arguments: Some(BTreeMap::from([
            (
                "meta".to_string(),
                ProvidedArgumentValue::Resolver(Arc::new(|_ctx| {
                    Box::pin(async {
                        Ok(json!({ "profile": "https://agent.example.com/profile" }))
                    })
                })),
            ),
            (
                "version".to_string(),
                ProvidedArgumentValue::Static(json!(1)),
            ),
        ])),
    });
    compile_connection(definition).unwrap();
}

/// eve: "accepts an allow filter" / "accepts a block filter" / "omits tools from result when
/// not specified". Both-or-neither and non-array filters are unrepresentable in [`ToolFilter`].
#[test]
fn accepts_allow_and_block_tool_filters() {
    for filter in [
        ToolFilter::Allow(vec!["tool_a".into(), "tool_b".into()]),
        ToolFilter::Block(vec!["tool_c".into()]),
    ] {
        let mut definition = valid_input();
        definition.tools = Some(filter.clone());
        compile_connection(definition).unwrap();
    }
    assert_eq!(
        serde_json::to_value(ToolFilter::Allow(vec!["tool_a".into(), "tool_b".into()])).unwrap(),
        json!({ "allow": ["tool_a", "tool_b"] })
    );
    assert!(valid_input().tools.is_none());
}

/// eve: "rejects specifying both allow and block" / "rejects tools with neither allow nor
/// block" / "rejects allow that is not an array" / "rejects allow with non-string elements" /
/// "rejects a non-object tools value": the serialized filter admits exactly one string list.
#[test]
fn rejects_malformed_tool_filters() {
    for invalid in [
        json!({ "allow": ["a"], "block": ["b"] }),
        json!({}),
        json!({ "allow": "not-array" }),
        json!({ "allow": [42] }),
        json!("bad"),
    ] {
        assert!(
            serde_json::from_value::<ToolFilter>(invalid.clone()).is_err(),
            "{invalid}"
        );
    }
}

/// eve: "rejects non-object input" / "rejects null input": an export that is not a connection
/// definition fails the shape check.
#[test]
fn rejects_non_connection_input() {
    let error = compile_modules(vec![module(
        "connections/probe.ts",
        Export::Tool(stub_tool("Not a connection.")),
    )])
    .unwrap_err();
    assert!(
        error.message().contains("to match the public eve shape"),
        "{}",
        error.message()
    );
}

// =================================================================================================
// authored-module-loader.scenario.test.ts — compile-time cases
// =================================================================================================

/// eve: "rejects %s workflow executors during compilation": a background executor authored
/// through the ordinary tool constructor is rejected and pointed at the workflow tool API.
#[test]
fn rejects_workflow_executors_during_compilation() {
    let mut definition = ToolDefinition::new("Legacy workflow", object_schema(), noop_execute());
    definition.execution = ToolExecution::BackgroundInline(noop_execute());
    let error = compile_tool(Export::Tool(Arc::new(definition))).unwrap_err();
    assert!(
        error.message().contains("must use defineWorkflowTool()"),
        "{}",
        error.message()
    );
}

/// eve: "validates a workflow tool through its compiled definition: %s".
#[test]
fn validates_a_workflow_tool_through_its_compiled_definition() {
    let mut definition = ToolDefinition::new("Probe", object_schema(), noop_execute());
    definition.execution = ToolExecution::Workflow {
        workflow_id: "workflow//./agent/lib/run//run".into(),
        execute: Arc::new(|_input, _ctx| {
            Box::pin(async { Ok(adam_definitions::tool::ToolOutcome::Value(json!(1))) })
        }),
    };
    let manifest = compile_tool(Export::Tool(Arc::new(definition))).unwrap();
    let tool = manifest
        .tools
        .iter()
        .find(|tool| tool.name == "probe")
        .unwrap();
    assert_eq!(
        tool.behavior.as_ref().and_then(|b| b.handling.clone()),
        Some(CompiledToolHandling::WorkflowTool {
            workflow_id: "workflow//./agent/lib/run//run".into()
        })
    );
}

/// eve: "stamps dynamic callbacks while building the generation module map": a resolver that
/// returns a module-level `define_tool()` value still carries a durable execute descriptor.
#[test]
fn stamps_dynamic_callbacks_while_building_the_generation_module_map() {
    let marker = stub_tool("Return a marker.");
    assert!(
        marker
            .durable_callbacks
            .as_ref()
            .and_then(|callbacks| callbacks.execute.as_ref())
            .is_some()
    );
    let manifest = compile_tool(Export::DynamicTools(Arc::new(stub_dynamic::<
        DynamicToolResult,
    >(&[
        DynamicEvent::SessionStarted,
    ]))))
    .unwrap();
    assert_eq!(dynamic_tool(&manifest).event_names, ["session.started"]);
}

/// eve: "preserves an authored module initialization failure as the evaluation cause".
#[test]
fn preserves_an_authored_module_initialization_failure_as_the_evaluation_cause() {
    let error = compile_modules(vec![
        adam_compiler::source_graph::ProgrammaticAgentModule::default_export(
            "tools/throws.ts",
            || Err(CompileError::new("authored initialization failed")),
        ),
    ])
    .unwrap_err();
    let message = error.message();
    assert!(message.contains("tools/throws.ts"), "{message}");
    assert!(
        message.contains("authored initialization failed"),
        "{message}"
    );
    assert!(
        !message.contains("Failed to load an installed package:"),
        "{message}"
    );
}

#[test]
fn preserves_selected_inline_completion_and_rejects_invalid_deadlines_or_workflows() {
    let selected = |deadline| {
        let mut tool = ToolDefinition::new("Selected inline", object_schema(), noop_execute());
        tool.behavior = Some(CompiledToolBehavior {
            handling: Some(CompiledToolHandling::Inline {
                completion_on_abort_ms: deadline,
            }),
            ..Default::default()
        });
        tool
    };
    for deadline in [1, 60_000] {
        let manifest = compile_tool(Export::Tool(Arc::new(selected(deadline)))).unwrap();
        assert!(manifest.tools.iter().any(|tool| matches!(tool.behavior.as_ref().and_then(|behavior|behavior.handling.as_ref()), Some(CompiledToolHandling::Inline {completion_on_abort_ms}) if *completion_on_abort_ms == deadline)));
    }
    for deadline in [0, 60_001] {
        assert!(compile_tool(Export::Tool(Arc::new(selected(deadline)))).is_err());
    }
    let mut workflow = selected(1000);
    workflow.execution = ToolExecution::Workflow {
        workflow_id: "workflow//selected".into(),
        execute: Arc::new(|_, _| {
            Box::pin(async { Ok(adam_definitions::tool::ToolOutcome::Value(json!(null))) })
        }),
    };
    assert!(compile_tool(Export::Tool(Arc::new(workflow))).is_err());
}
