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
    SessionAuth, SessionAuthContext, SessionTurn, StepStartedData, StreamEvent, StreamEventBody,
    TurnStartedData,
};
use adam_runtime::{
    lifecycles::{
        DispatchStreamEventHooksInput, EvaluateDynamicToolsInput, dispatch_stream_event_hooks,
        evaluate_dynamic_tools,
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

#[path = "native_isolated_api/pull_requests.rs"]
mod pull_requests;

#[path = "native_isolated_api/pr_approval.rs"]
mod pr_approval;

#[path = "native_isolated_api/remote_refs.rs"]
mod remote_refs;

#[path = "native_isolated_api/fetch.rs"]
mod fetch;

#[tokio::test]
#[ignore = "requires task-owned Docker/image; fixed GitHub synthetic refusal and zero shared import"]
async fn native_mounted_fetch_keeps_target_caller_source_and_cleanup_boundaries() {
    let state = journey::Journey::default();
    state.fetch.store(true, Ordering::SeqCst);
    qualify_with_state(state, true).await;
}

#[tokio::test]
#[ignore = "requires task-owned Docker/image; real cold approval and fixed GitHub synthetic refusal"]
async fn native_mounted_fetch_cold_approval_retains_requester_and_never_replays_work() {
    let state = journey::Journey::default();
    state.fetch.store(true, Ordering::SeqCst);
    state.pr_approval.store(true, Ordering::SeqCst);
    qualify_with_state(state, true).await;
}

#[tokio::test]
#[ignore = "requires task-owned Docker/image; selected signed cold approval and fixed synthetic401"]
async fn native_mounted_nested_signed_cold_approval_retains_requester_and_private_source() {
    let state = journey::Journey::default();
    state.signed_commit.store(true, Ordering::SeqCst);
    state.pr_approval.store(true, Ordering::SeqCst);
    qualify_with_state(state, true).await;
}

#[tokio::test]
#[ignore = "requires task-owned Docker/image; real approval park/resume and synthetic fixed401"]
async fn native_mounted_pr_approval_resume_retains_requester_against_ambient_caller() {
    let state = journey::Journey::default();
    state.pr_approval.store(true, Ordering::SeqCst);
    qualify_with_state(state, true).await;
}

#[tokio::test]
#[ignore = "requires task-owned Docker/image; fixed GitHub requests with synthetic token only"]
async fn native_mounted_explicit_pr_commands_keep_approval_caller_repository_and_dispatch_boundaries()
 {
    let state = journey::Journey::default();
    state.pull_requests.store(true, Ordering::SeqCst);
    qualify_with_state(state, true).await;
}

#[tokio::test]
#[ignore = "requires task-owned Docker/image; synthetic token cannot create a GitHub issue"]
async fn native_mounted_issue_commands_keep_approval_caller_repository_and_dispatch_boundaries() {
    let state = journey::Journey::default();
    state.issues.store(true, Ordering::SeqCst);
    state.pull_requests.store(true, Ordering::SeqCst);
    qualify_with_state(state, true).await;
}

#[path = "native_isolated_api/repository_mutations.rs"]
mod repository_mutations;

#[tokio::test]
#[ignore = "requires task-owned Docker/image; synthetic token cannot mutate GitHub items"]
async fn native_mounted_repository_mutations_keep_approval_caller_repository_and_dispatch_boundaries()
 {
    let state = journey::Journey::default();
    state.repository_mutations.store(true, Ordering::SeqCst);
    qualify_with_state(state, true).await;
}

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

#[tokio::test]
#[ignore = "requires task-owned Docker/image; fixed GitHub GET with synthetic credential only"]
async fn native_mounted_signed_commit_authorizes_private_snapshot_and_refuses_fixed_401_without_source_helpers()
 {
    let state = journey::Journey::default();
    state.signed_commit.store(true, Ordering::SeqCst);
    qualify_with_state(state, true).await;
}

#[tokio::test]
#[ignore = "requires task-owned Docker/image; literal GitHub ref query with synthetic credential only"]
async fn native_mounted_remote_refs_keep_target_credentials_source_and_cleanup_boundaries() {
    let state = journey::Journey::default();
    state.remote_refs.store(true, Ordering::SeqCst);
    qualify_with_state(state, true).await;
}

#[tokio::test]
#[ignore = "requires task-owned Docker/image; real cold approval with fixed GitHub synthetic refusal"]
async fn native_mounted_remote_refs_cold_approval_retains_requester_and_never_repeats_completed_work()
 {
    let state = journey::Journey::default();
    state.remote_refs.store(true, Ordering::SeqCst);
    state.pr_approval.store(true, Ordering::SeqCst);
    qualify_with_state(state, true).await;
}

async fn qualify(network: bool) {
    qualify_with_state(journey::Journey::default(), network).await;
}

#[tokio::test]
#[ignore = "requires task-owned Docker/image; synthetic fixed-GitHub credential refusal only"]
async fn native_mounted_pull_preserves_caller_source_and_pending_cleanup() {
    let state = journey::Journey::default();
    state.pull.store(true, Ordering::SeqCst);
    qualify_with_state(state, true).await;
}
#[tokio::test]
#[ignore = "requires task-owned Docker/image; actual cold approval with synthetic fixed-GitHub refusal"]
async fn native_mounted_pull_cold_approval_preserves_original_requester_and_selection() {
    let state = journey::Journey::default();
    state.pull.store(true, Ordering::SeqCst);
    state.pr_approval.store(true, Ordering::SeqCst);
    qualify_with_state(state, true).await;
}
#[path = "native_isolated_api/pull.rs"]
mod pull;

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
    let signed = state.signed_commit.load(Ordering::SeqCst)
        || state.repository_mutations.load(Ordering::SeqCst)
        || state.pull_requests.load(Ordering::SeqCst)
        || state.pr_approval.load(Ordering::SeqCst)
        || state.remote_refs.load(Ordering::SeqCst)
        || state.fetch.load(Ordering::SeqCst)
        || state.pull.load(Ordering::SeqCst);
    let before = if signed {
        use adam_definitions::sandbox::SandboxRunOptions;
        let source = handle.session();
        let setup=source.run(SandboxRunOptions {cmd:"/bin/bash".into(),args:vec!["-c".into(),r#"set -eu
/usr/bin/git init -q -b main
/usr/bin/git -c user.name=Fixture -c user.email=fixture@example.invalid commit --allow-empty -qm initial
printf 'staged fixture\n' > README
/usr/bin/git add README
if test "${ADAM_GIT_PULL_FIXTURE:-}" = 1; then
 /usr/bin/git -c user.name=Fixture -c user.email=fixture@example.invalid commit -qm initial-files
fi
printf '#!/bin/sh\nprintf invoked > /workspace/source-helper-ran\n' > /workspace/source-helper
chmod 755 /workspace/source-helper
/usr/bin/git config core.fsmonitor /workspace/source-helper
/usr/bin/git status --porcelain >/dev/null 2>&1
[ -f /workspace/source-helper-ran ]
/bin/rm /workspace/source-helper-ran
/usr/bin/git config core.hooksPath /workspace/source-helper
"#.into()],cwd:Some(source.resolve_path("")),env:std::collections::BTreeMap::from([("ADAM_GIT_PULL_FIXTURE".into(), if state.pull.load(Ordering::SeqCst) {"1".into()} else {"0".into()})]),..Default::default()}).await.unwrap();
        assert_eq!(setup.exit_code, 0, "{}", setup.stderr);
        Some(source.run(SandboxRunOptions {cmd:"/usr/bin/python3".into(),args:vec!["-I".into(),"-c".into(),
            "import hashlib,json; print(json.dumps([open('/workspace/.git/refs/heads/main').read(),hashlib.sha256(open('/workspace/.git/index','rb').read()).hexdigest(),open('/workspace/README').read()]))".into()],..Default::default()}).await.unwrap().stdout)
    } else {
        None
    };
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
    if let Some(before) = before {
        use adam_definitions::sandbox::SandboxRunOptions;
        let after=handle.session().run(SandboxRunOptions {cmd:"/usr/bin/python3".into(),args:vec!["-I".into(),"-c".into(),
            "import os,hashlib,json; assert not os.path.exists('/workspace/source-helper-ran'); print(json.dumps([open('/workspace/.git/refs/heads/main').read(),hashlib.sha256(open('/workspace/.git/index','rb').read()).hexdigest(),open('/workspace/README').read()]))".into()],..Default::default()}).await.unwrap();
        assert_eq!(after.exit_code, 0, "{}", after.stderr);
        assert_eq!(
            after.stdout, before,
            "denial and fixed401 preserve exact head/index/worktree"
        );
    }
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
