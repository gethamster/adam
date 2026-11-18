//! Actual compiled dynamic Git tools, private durable journal, and isolated Docker execution.
//! Only synthetic credentials and a read-only GitHub /user request are used.
#[path = "native_isolated_api/support.rs"]
mod support;
use adam_compiler::source_graph::ProgrammaticAgentModule;
use adam_context::{
    ContextContainer,
    keys::{AUTH_KEY, SANDBOX_KEY, SESSION_ID_KEY, SESSION_KEY, Session},
    sandbox_access::SandboxAccess,
    share,
};
use adam_definitions::{
    connection::{CredentialOwner, StaticAuthorization, TokenResult},
    context::CancelToken,
    sandbox::{
        SandboxBackendCreateInput, SandboxBackendHandle, SandboxBackendRuntimeContext,
        SandboxDeleteOptions,
    },
    tool::{ToolError, ToolOutcome},
};
use adam_git::{Config, GitHubConfig, GitHubCredentialScope, GitHubUserConfig};
use adam_harness::{
    dynamic_tools::build_dynamic_tools,
    execute_tool::ToolExecuteOptions,
    inline_completion::{InlineCompletionCall, current_journal},
};
use adam_protocol::{
    SessionAuth, SessionAuthContext, SessionStartedData, SessionTurn, StreamEvent, StreamEventBody,
    TurnStartedData,
};
use adam_runtime::{
    lifecycles::{
        DispatchDynamicToolEventInput, DispatchStreamEventHooksInput, dispatch_dynamic_tool_event,
        dispatch_stream_event_hooks,
    },
    runtime_context_keys::BUNDLE_KEY,
};
use adam_sandbox_docker::{DockerSandboxCreateOptions, DockerSandboxPullPolicy};
use adam_test_runtime::{TestApp, TestRuntime};
use futures::FutureExt;
use serde_json::json;
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};
use support::{Access, Counts};
const TOKEN: &str = "ghs_adam_native_invalid_fixture_token";

fn app(config: Config) -> TestApp {
    let scope = adam_definitions::extension_scope::ExtensionConfigScope::default().with_mount(
        "native_git".into(),
        adam_git::PACKAGE.package_name.into(),
        adam_definitions::extension::BoundExtensionConfig {
            package_name: adam_git::PACKAGE.package_name.into(),
            config_json: serde_json::to_value(&config).unwrap(),
            config: Arc::new(config),
        },
    );
    let mut app = TestApp::named("native Git boundary");
    // The memory builder contributes module sources directly. Preserve the native package's
    // typed mount scope inside each export, then exercise normal runtime metadata/replay below.
    for module in adam_git::PACKAGE.nodes.iter().flat_map(|node| node.modules) {
        let export = module.export;
        let scope = scope.clone();
        app = app.with_module(ProgrammaticAgentModule::default_export(
            module.logical_path,
            move || {
                Ok(adam_definitions::extension_scoped_export::scope_export(
                    export(),
                    &scope,
                ))
            },
        ));
    }
    app
}

fn auth() -> SessionAuth {
    SessionAuth {
        current: Some(SessionAuthContext {
            principal_id: "native-caller".into(),
            principal_type: "user".into(),
            authenticator: "fixture".into(),
            issuer: None,
            subject: None,
            attributes: Default::default(),
        }),
        initiator: None,
    }
}

#[path = "native_isolated_api/journey.rs"]
mod journey;

#[tokio::test]
#[ignore = "requires task-owned Docker daemon and immutable ADAM_GIT_SMOKE_IMAGE"]
async fn native_compiled_api_cancellation_and_failed_close_retain_real_journal_admission() {
    qualify(false).await;
}

#[tokio::test]
#[ignore = "requires task-owned Docker daemon and image; synthetic read-only GitHub request"]
async fn native_compiled_api_authorizes_before_lease_settles_401_and_sign_in_never_replays() {
    qualify(true).await;
}

#[tokio::test]
#[ignore = "requires task-owned Docker and immutable ADAM_GIT_SMOKE_IMAGE; no GitHub requests"]
async fn native_user_repository_allowlists_deny_declared_targets_before_credential_installation() {
    let state = journey::Journey::default();
    state.repository_allowlist.store(true, Ordering::SeqCst);
    qualify_with_state(state, false).await;
}

async fn qualify(network: bool) {
    qualify_with_state(journey::Journey::default(), network).await;
}

// Native qualification reads a task-owned environment before entering any workflow.
#[allow(clippy::disallowed_methods)]
async fn qualify_with_state(state: journey::Journey, network: bool) {
    let image = std::env::var("ADAM_GIT_SMOKE_IMAGE").expect("immutable trusted image ID");
    assert!(image.starts_with("sha256:"));
    let runtime = TestRuntime::start(app(state.config())).await;
    let bundle = runtime.bundle().await;
    let backend = adam_sandbox_docker::docker(DockerSandboxCreateOptions {
        image: Some(image),
        workspace_volume: true,
        // The authorization-only regression cannot contact GitHub even if it regresses.
        network_policy: state
            .repository_allowlist
            .load(Ordering::SeqCst)
            .then_some(adam_definitions::sandbox::SandboxNetworkPolicy::DENY_ALL),
        pull_policy: Some(DockerSandboxPullPolicy::Never),
        ..Default::default()
    });
    let handle: Arc<dyn SandboxBackendHandle> = Arc::from(
        backend
            .create(SandboxBackendCreateInput {
                template_key: None,
                session_key: format!("adam-git-native-{}", uuid::Uuid::new_v4()),
                existing_metadata: None,
                tags: None,
                runtime_context: SandboxBackendRuntimeContext {
                    app_root: std::env::temp_dir().to_string_lossy().into_owned(),
                },
            })
            .await
            .unwrap(),
    );
    let access = Arc::new(Access {
        handle: handle.clone(),
        counts: state.counts.clone(),
    }) as Arc<dyn SandboxAccess>;
    let run_id = format!("native-git-journal-{}", uuid::Uuid::new_v4());
    let run = runtime
        .run_workflow(&run_id, move |workflow| {
            let inner = workflow.clone();
            let state = state.clone();
            let bundle = bundle.clone();
            let access = access.clone();
            async move {
                workflow
                    .step(
                        "native-credential-journey",
                        serde_json::Value::Null,
                        move |_, _| {
                            let inner = inner.clone();
                            let state = state.clone();
                            let bundle = bundle.clone();
                            let access = access.clone();
                            async move { state.workflow(&inner, bundle, access, network).await }
                        },
                    )
                    .await
            }
        })
        .await;
    let captured = handle.capture_state().await;
    let cleanup = handle.delete(SandboxDeleteOptions::default()).await;
    runtime.shutdown().await;
    cleanup.expect("retire native source sandbox and owned volumes");
    assert_eq!(
        run.output,
        Some(json!({"qualified":true,"network":network})),
        "{run:?}"
    );
    assert!(
        !serde_json::to_string(&captured.unwrap())
            .unwrap()
            .contains(TOKEN)
    );
}

#[path = "native_isolated_api/checkout.rs"]
mod checkout;
