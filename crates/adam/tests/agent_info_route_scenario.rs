//! Port of eve's `test/scenarios/agent-info-route.scenario.test.ts` ("eve agent info route").
//!
//! eve compiles an app and dispatches `GET /eve/v1/info` through its channel dispatcher with a
//! development artifacts config. Here the app is compiled from memory against adam's real
//! framework registry (the facade's framework channels, including the default `channels/eve`
//! with its auth walk) and installed as the process's bundled artifacts, and the request goes
//! through the real host dispatcher (`adam_host::dispatch::mount`). eve's `EVE_DEV=1` stub is
//! `adam::channels::set_development_mode`, the flag `serve --dev` sets.
//!
//! The bundled artifacts and the development flag are process-wide, so cases run one at a time.
//!
//! eve's deployment rejects with a Vercel OIDC `Bearer` challenge; adam has no Vercel OIDC
//! strategy, so the second case checks the 401 and that nothing about the agent leaks.

use std::net::SocketAddr;
use std::sync::Arc;

use adam_channel::cross_channel_receive::{create_cross_channel_to_fn, to_cross_channel_targets};
use adam_channel::runtime::SharedRuntime;
use adam_channel::session::{SessionHandleMetadata, create_attach_session_fn};
use adam_channel_auth::AuthFn;
use adam_channel_eve::channel::eve_channel;
use adam_channel_eve::types::EveChannelInput;
use adam_compiler::compile_from_memory::{
    CompileFromMemoryInput, CompileFromMemoryToolInput, compile_from_memory,
};
use adam_compiler::model_catalog::BuiltInModelCatalog;
use adam_compiler::source_graph::ProgrammaticAgentModule;
use adam_definitions::Export;
use adam_definitions::instructions::InstructionsDefinition;
use adam_definitions::tool::ToolOutcome;
use adam_host::config::{HostConfig, HostMode};
use adam_host::state::AppState;
use adam_protocol::SessionAuthContext;
use adam_runtime::RuntimeCompiledArtifactsSource;
use adam_runtime::compiled_agent_cache::{
    clear_compiled_runtime_agent_bundle_cache, get_compiled_runtime_agent_bundle,
};
use adam_runtime::runtime_session::{BundledCompiledArtifacts, install_bundled_compiled_artifacts};
use axum::body::Body;
use axum::http::{Request, StatusCode};
use serde_json::{Value, json};
use tower::ServiceExt;

static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// eve's scenario app: `agent.mjs`, `instructions.md`, `tools/get_weather.mjs`, plus `modules`.
fn compile(
    modules: Vec<ProgrammaticAgentModule>,
) -> adam_compiler::compile_from_memory::CompileFromMemoryResult {
    let framework = adam::tools::framework::framework_registry(
        ".ts",
        &adam::channels::framework_channel_export,
    )
    .unwrap();
    let mut input = CompileFromMemoryInput::model("openai/gpt-5.4");
    input.name = Some("agent-info-route-test-agent".into());
    let mut weather = CompileFromMemoryToolInput::named("get_weather");
    weather.description = Some("Get the weather.".into());
    weather.execute = Some(Arc::new(|_input, _ctx| {
        Box::pin(async { Ok(ToolOutcome::Value(json!({ "temperature": 72 }))) })
    }));
    input.tools = vec![weather];
    input.modules = modules;
    input.modules.push(ProgrammaticAgentModule::default_export(
        "instructions/static.ts",
        || {
            Ok(Export::Instructions(Arc::new(
                InstructionsDefinition::system("You are a precise assistant."),
            )))
        },
    ));
    compile_from_memory(&framework, &BuiltInModelCatalog::new(), input).unwrap()
}

/// Installs `compiled` and requests `GET /eve/v1/info` from `host` through the real dispatcher.
async fn request_agent_info(
    compiled: adam_compiler::compile_from_memory::CompileFromMemoryResult,
    mode: HostMode,
    host: &str,
    headers: &[(&str, &str)],
) -> (StatusCode, axum::http::HeaderMap, String) {
    clear_compiled_runtime_agent_bundle_cache();
    install_bundled_compiled_artifacts(BundledCompiledArtifacts {
        manifest: Arc::new(compiled.manifest.clone()),
        metadata: None,
        module_map: Arc::new(compiled.module_map),
    });
    let source = RuntimeCompiledArtifactsSource::bundled();
    let bundle = get_compiled_runtime_agent_bundle(&source, None)
        .await
        .unwrap();
    // The info route starts no sessions.
    let runtime: SharedRuntime = Arc::new(adam_channel::testing::RecordingRuntime::default());
    let all_channels = Arc::new(bundle.all_channels());
    let bind_addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let clock: adam_workflow::SharedClock = Arc::new(adam_workflow::clock::SystemClock);
    let state = Arc::new(AppState {
        manifest: Arc::new(compiled.manifest),
        module_map: bundle.module_map.clone(),
        cross_channel_to: create_cross_channel_to_fn(
            runtime.clone(),
            to_cross_channel_targets(&all_channels),
        ),
        attach_session: create_attach_session_fn(runtime.clone(), SessionHandleMetadata::default()),
        all_channels,
        preflight: Vec::new(),
        wait_until_tracker: tokio_util::task::TaskTracker::new(),
        cron_token: "test-cron-token".into(),
        agent_name: "agent-info-route-test-agent".into(),
        config: HostConfig::new(source, runtime, bind_addr, clock).with_mode(mode),
    });
    let mut request = Request::builder().uri("/eve/v1/info").header("host", host);
    for (name, value) in headers {
        request = request.header(*name, *value);
    }
    let response = adam_host::dispatch::mount(state)
        .oneshot(request.body(Body::empty()).unwrap())
        .await
        .unwrap();
    let status = response.status();
    let headers = response.headers().clone();
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    (status, headers, String::from_utf8_lossy(&body).into_owned())
}

fn tool_names(payload: &Value) -> Vec<String> {
    payload["tools"]["static"]
        .as_array()
        .unwrap()
        .iter()
        .map(|tool| tool["name"].as_str().unwrap().to_string())
        .collect()
}

fn tool<'a>(payload: &'a Value, name: &str) -> &'a Value {
    payload["tools"]["static"]
        .as_array()
        .unwrap()
        .iter()
        .find(|tool| tool["name"] == name)
        .unwrap_or_else(|| panic!("no {name} tool"))
}

#[tokio::test]
async fn returns_inspection_json_in_a_local_dev_environment() {
    let _serial = SERIAL.lock().await;
    adam::channels::set_development_mode(true);

    let (status, headers, body) =
        request_agent_info(compile(vec![]), HostMode::Development, "localhost", &[]).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        headers.get("content-type").unwrap(),
        "application/json; charset=utf-8"
    );
    assert_eq!(headers.get("cache-control").unwrap(), "no-store");
    let payload: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(payload["kind"], "eve-agent-info");
    assert_eq!(payload["version"], 4);
    assert_eq!(payload["mode"], "development");
    assert_eq!(payload["agent"]["model"]["id"], "openai/gpt-5.4");
    assert!(
        payload["instructions"]["static"][0]["content"]
            .as_str()
            .unwrap_or_default()
            .contains("precise assistant"),
        "{}",
        payload["instructions"]
    );
    assert_eq!(payload["instructions"]["static"][0]["role"], "system");
    assert_eq!(payload["instructions"]["dynamic"], json!([]));
    let application_tools: Vec<&str> = payload["tools"]["static"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|tool| tool["owner"]["kind"] == "application")
        .map(|tool| tool["name"].as_str().unwrap())
        .collect();
    assert_eq!(application_tools, vec!["get_weather"]);
    let names = tool_names(&payload);
    for expected in ["bash", "agent", "get_weather"] {
        assert!(names.iter().any(|name| name == expected), "{names:?}");
    }
    assert_eq!(tool(&payload, "bash")["owner"]["kind"], "framework");
    assert_eq!(tool(&payload, "agent")["owner"]["kind"], "framework");
    let routes = payload["channels"]["routes"].as_array().unwrap();
    assert!(
        routes
            .iter()
            .any(|route| route["urlPath"] == "/eve/v1/session")
    );
    assert!(
        routes
            .iter()
            .any(|route| route["owner"]["kind"] == "framework")
    );
    assert_eq!(
        payload["diagnostics"],
        json!({ "discoveryErrors": 0, "discoveryWarnings": 0 })
    );

    // Disabling the framework `agent` tool removes it and records the composition decision.
    let disabled = compile(vec![ProgrammaticAgentModule::default_export(
        "tools/agent.ts",
        || Ok(Export::DisabledTool),
    )]);
    let (_, _, body) = request_agent_info(disabled, HostMode::Development, "localhost", &[]).await;
    let payload: Value = serde_json::from_str(&body).unwrap();
    assert!(!tool_names(&payload).iter().any(|name| name == "agent"));
    assert!(
        payload["composition"]["disabled"]
            .as_array()
            .unwrap()
            .iter()
            .any(|entry| entry["logicalPath"] == "tools/agent.ts"),
        "{}",
        payload["composition"]
    );

    adam::channels::set_development_mode(false);
}

#[tokio::test]
async fn returns_401_for_a_deployment_request_without_a_vercel_oidc_bearer_token() {
    let _serial = SERIAL.lock().await;
    adam::channels::set_development_mode(false);

    let (status, _, body) = request_agent_info(
        compile(vec![]),
        HostMode::Production,
        "weather-agent.vercel.app",
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "{body}");
    // The unauthenticated response must not leak any agent metadata.
    let lower = body.to_lowercase();
    for leak in ["openai", "gpt-5", "gpt5", "precise assistant"] {
        assert!(!lower.contains(leak), "{body}");
    }
}

#[tokio::test]
async fn uses_authored_eve_channel_auth_for_public_hostname_info_requests() {
    let _serial = SERIAL.lock().await;
    adam::channels::set_development_mode(false);

    // eve's `issue389Auth`: a request carrying `x-eve-info-token: issue-389` authenticates.
    // It admits a `user` principal, and agent info is served only to operator credentials
    // unless the authenticator grants it (`allow_agent_info`, see `docs/channels/eve.md`).
    let issue_389_auth = |allow_info: bool| {
        let auth = AuthFn::new(|request: adam_channel::http::ChannelRequest| async move {
            if request.header("x-eve-info-token") != Some("issue-389") {
                return Ok(None);
            }
            Ok(Some(
                serde_json::from_value::<SessionAuthContext>(json!({
                    "attributes": { "source": "agent/channels/eve.ts" },
                    "authenticator": "issue-389",
                    "principalId": "issue-389-user",
                    "principalType": "user",
                }))
                .unwrap(),
            ))
        });
        if allow_info {
            auth.allow_agent_info(true)
        } else {
            auth
        }
    };
    let authored = move |allow_info: bool| {
        compile(vec![ProgrammaticAgentModule::default_export(
            "channels/eve.ts",
            move || {
                Ok(
                    eve_channel(EveChannelInput::new(vec![issue_389_auth(allow_info)]))
                        .into_export(),
                )
            },
        )])
    };

    let (rejected, _, _) = request_agent_info(
        authored(true),
        HostMode::Production,
        "weather-agent.vercel.app",
        &[],
    )
    .await;
    assert_eq!(rejected, StatusCode::UNAUTHORIZED);

    let (forbidden, _, body) = request_agent_info(
        authored(false),
        HostMode::Production,
        "weather-agent.vercel.app",
        &[("x-eve-info-token", "issue-389")],
    )
    .await;
    assert_eq!(forbidden, StatusCode::FORBIDDEN, "{body}");
    assert!(body.contains("info_forbidden"), "{body}");

    let (accepted, _, body) = request_agent_info(
        authored(true),
        HostMode::Production,
        "weather-agent.vercel.app",
        &[("x-eve-info-token", "issue-389")],
    )
    .await;
    assert_eq!(accepted, StatusCode::OK, "{body}");
    let payload: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(payload["kind"], "eve-agent-info");
    assert_eq!(payload["agent"]["model"]["id"], "openai/gpt-5.4");
}
