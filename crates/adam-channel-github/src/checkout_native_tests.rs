//! Owning integration: actual channel source, workflow journal, Docker quiescence and CAS.
//! Private bundle seeding is local; it does not claim authenticated github.com fetch success.
#![allow(clippy::disallowed_methods)]

use super::operation::{CheckoutOperation, CheckoutTransaction};
use super::private::PrivateCheckout;
use super::*;
use adam_channel::define_channel::{ChannelContext, ChannelEvents};
use adam_channel::runtime::{RunInput, RunInputMessage};
use adam_compiler::source_graph::ProgrammaticAgentModule;
use adam_context::{
    ContextReaderExt, SharedContext,
    channel_completion::channel_event_completion,
    keys::{SANDBOX_KEY, SESSION_ID_KEY},
    sandbox_access::SandboxAccess,
};
use adam_definitions::sandbox::{
    SandboxBackendSource, SandboxDeleteOptions, SandboxReadTextFileOptions, SandboxSession,
};
use adam_harness::inline_completion::{InlineCompletionJournal, current_journal};
use adam_model::mock::MockModel;
use adam_protocol::{RunMode, UserContent};
use adam_sandbox_docker::{DockerSandboxCreateOptions, DockerSandboxPullPolicy};
use adam_test_runtime::{TestApp, TestRuntime};
use bytes::Bytes;
use futures::FutureExt;
use parking_lot::Mutex;
use serde_json::json;
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};

const TOKEN: &str = "ghs_adam_native_checkout_invalid_fixture";
#[path = "checkout_native_cancel.rs"]
mod cancel;
#[path = "checkout_native_default.rs"]
mod default_handler;
#[path = "checkout_native_lease.rs"]
mod lease;
#[path = "checkout_native_rejection.rs"]
mod rejection;
#[path = "checkout_native_support.rs"]
mod support;
#[derive(Default)]
struct Counts {
    mutation_attempts: AtomicUsize,
    production_fetches: AtomicUsize,
    http_statuses: Mutex<Vec<u16>>,
    hold_fetch: AtomicBool,
    fetch_entered: tokio::sync::Notify,
    installs: AtomicUsize,
    removals: AtomicUsize,
    closes: AtomicUsize,
}

#[derive(Clone)]
struct Bundle {
    bytes: Bytes,
    sha: String,
}
#[derive(Default)]
struct Observed {
    mode: AtomicUsize,
    target: AtomicUsize,
    operation: Mutex<Option<Arc<CheckoutOperation>>>,
    source: Mutex<Option<Arc<dyn SandboxSession>>>,
    parent: Mutex<Option<String>>,
    access: Mutex<Option<Arc<dyn SandboxAccess>>>,
    session: Mutex<Option<String>>,
    journal: Mutex<Option<Arc<dyn InlineCompletionJournal>>>,
    fault: Mutex<Option<Fault>>,
    mints: AtomicUsize,
    counts: Arc<Counts>,
    phase: AtomicUsize,
    cancel_waiter: tokio::sync::Notify,
}
struct Fault {
    session: Arc<dyn SandboxSession>,
    path: String,
    original: std::collections::BTreeMap<u64, serde_json::Value>,
}

#[tokio::test]
#[ignore = "requires task-owned Docker daemon and immutable ADAM_GIT_SMOKE_IMAGE; local bundle only"]
async fn native_channel_private_checkout_repairs_before_resume_and_model_admission() {
    Box::pin(native_channel_checkout_journey()).await;
}

async fn native_channel_checkout_journey() {
    let image = std::env::var("ADAM_GIT_SMOKE_IMAGE").expect("immutable trusted image");
    assert!(image.starts_with("sha256:"));
    let bundles = Arc::new(bundles());
    let state = Arc::new(Observed::default());
    let runtime = Box::pin(runtime(state.clone(), bundles.clone(), image)).await;
    let model = runtime.1;
    let runtime = runtime.0;
    let bundle = runtime.bundle().await;
    let token = format!("github:native-checkout-{}", uuid::Uuid::new_v4());
    let adapter =
        bundle.adapter_registry.adapters_by_kind["channel:checkout"].with_state(channel_state());
    let outcome = Box::pin(
        std::panic::AssertUnwindSafe(async {
            let mut input = RunInput::new(
                adapter,
                None,
                RunInputMessage {
                    message: Some(UserContent::text("verify the checked out repository")),
                    ..Default::default()
                },
                RunMode::Conversation,
            );
            input.continuation_token = Some(token.clone());
            input.channel_name = Some("checkout".into());
            let mut session = runtime.create_session(input).await;
            let first = session.next_turn().await;
            assert!(
                first.iter().any(|event| event["type"] == "turn.completed"),
                "phase {}: {first:?}",
                state.phase.load(Ordering::SeqCst)
            );
            assert_eq!(model.calls().len(), 1);
            assert_eq!(
                read(&state, "/workspace/README.md").await,
                "first owned target\n"
            );
            admission(&state).await.unwrap();
            state.target.store(1, Ordering::SeqCst);
            state.mode.store(1, Ordering::SeqCst);
            let interrupted = send(&runtime, &mut session, &token).await;
            assert!(
                interrupted
                    .iter()
                    .any(|event| event["type"] == "turn.failed"),
                "{interrupted:?}"
            );
            assert_eq!(
                model.calls().len(),
                1,
                "verified rollback still settles the original failed turn"
            );
            assert_eq!(
                read(&state, "/workspace/README.md").await,
                "first owned target\n"
            );
            assert!(!paused(state.parent.lock().as_deref().unwrap()));
            admission(&state).await.unwrap();
            state.mode.store(2, Ordering::SeqCst);
            let unknown = send(&runtime, &mut session, &token).await;
            assert!(
                unknown.iter().any(|event| event["type"] == "turn.failed"),
                "{unknown:?}"
            );
            assert_eq!(model.calls().len(), 1);
            assert!(paused(state.parent.lock().as_deref().unwrap()));
            assert!(admission(&state).await.is_err());
            restore_exact_fault(&state).await;
            let identity = state.session.lock().clone().unwrap();
            operation::recover_session(&identity).await.unwrap();
            *state.operation.lock() = None;
            assert!(!paused(state.parent.lock().as_deref().unwrap()));
            admission(&state).await.unwrap();
            state.mode.store(0, Ordering::SeqCst);
            let recovered = send(&runtime, &mut session, &token).await;
            assert!(
                recovered
                    .iter()
                    .any(|event| event["type"] == "turn.completed"),
                "{recovered:?}"
            );
            assert_eq!(model.calls().len(), 2);
            assert_eq!(
                read(&state, "/workspace/README.md").await,
                "second owned target\n"
            );
            assert_eq!(
                state.mints.load(Ordering::SeqCst),
                0,
                "local bundle path has no credential acquisition"
            );
            session.cancel().await;
        })
        .catch_unwind(),
    )
    .await;
    restore_exact_fault(&state).await;
    let cleanup_session = state.session.lock().clone();
    if let Some(session) = cleanup_session {
        operation::recover_session(&session)
            .await
            .expect("reconcile exact native fixture before deletion");
        *state.operation.lock() = None;
        operation::retire_session(&session);
    }
    let access = state.access.lock().clone();
    if let Some(access) = access {
        access
            .delete(SandboxDeleteOptions::default())
            .await
            .expect("delete task-owned native source/volumes");
    }
    runtime.shutdown().await;
    assert!(
        outcome.is_ok(),
        "native private checkout assertions failed; exact resources reconciled and retired"
    );
}

async fn runtime(
    state: Arc<Observed>,
    bundles: Arc<Vec<Bundle>>,
    image: String,
) -> (TestRuntime, MockModel) {
    runtime_with_policy(state, bundles, image, None).await
}
async fn runtime_with_policy(
    state: Arc<Observed>,
    bundles: Arc<Vec<Bundle>>,
    image: String,
    policy: Option<adam_definitions::sandbox::SandboxNetworkPolicy>,
) -> (TestRuntime, MockModel) {
    let callback = state.clone();
    let use_default_checkout = state.mode.load(Ordering::SeqCst) == 6;
    let mut events = ChannelEvents::default()
        .turn_started(
            move |_, channel: ChannelContext<crate::GitHubChannelContext>, ctx| {
                let state = callback.clone();
                let bundles = bundles.clone();
                async move {
                    let session = ctx.session().id.clone();
                    let callback =
                        Box::pin(native_callback(&state, &bundles, &channel.ctx, &session));
                    if state.mode.load(Ordering::SeqCst) == 5 {
                        // Test only: drop the real callback waiter after the provider has
                        // installed a credential lease. The session command inbox is not
                        // polled while TurnStarted itself is awaited.
                        tokio::select! {
                            result = callback => result,
                            _ = state.cancel_waiter.notified() => Err(checkout_boundary_error()),
                        }
                    } else {
                        callback.await
                    }
                }
            },
        )
        .message_completed(|_, _, _| async { Ok(()) })
        .turn_failed(|_, _, _| async { Ok(()) })
        .session_failed(|_, _| async { Ok(()) });
    if use_default_checkout {
        // Exercise the actual built-in startup handler; no test hook substitutes for it.
        events.turn_started = None;
    }
    let mint = state.clone();
    let channel = crate::github_channel(crate::GitHubChannelConfig {
        progress: Some(crate::GitHubProgressConfig {
            reactions: Some(false),
        }),
        credentials: Some(crate::GitHubChannelCredentials {
            installation_token: Some(crate::GitHubInstallationToken::lazy(move || {
                mint.mints.fetch_add(1, Ordering::SeqCst);
                if let Some(context) = adam_context::current_context() {
                    *mint.session.lock() = context.lock().get(&SESSION_ID_KEY).cloned();
                    *mint.journal.lock() = current_journal();
                    *mint.access.lock() = context.lock().get(&SANDBOX_KEY).cloned();
                }
                async { Ok(TOKEN.into()) }
            })),
            ..Default::default()
        }),
        events,
        ..Default::default()
    });
    let model = MockModel::text("checkout verified");
    let runtime = TestRuntime::start(
        TestApp::named("native private checkout")
            .with_model(Arc::new(model.clone()))
            .with_module(ProgrammaticAgentModule::default_export(
                "channels/checkout.rs",
                move || Ok(channel.clone().into_export()),
            )),
    )
    .await;
    let bundle = runtime.bundle().await;
    bundle
        .node
        .sandbox_registry
        .write()
        .sandbox
        .definition
        .backend = Some(SandboxBackendSource::Value(Arc::new(support::Backend {
        state: state.counts.clone(),
        inner: adam_sandbox_docker::docker(DockerSandboxCreateOptions {
            image: Some(image),
            network_policy: policy,
            workspace_volume: true,
            pull_policy: Some(DockerSandboxPullPolicy::Never),
            ..Default::default()
        }),
    })));

    (runtime, model)
}

async fn native_callback(
    state: &Arc<Observed>,
    bundles: &[Bundle],
    context: &SharedContext,
    session: &str,
) -> Result<(), BoxError> {
    operation::recover_session(session).await?;
    state.phase.store(1, Ordering::SeqCst);
    *state.session.lock() = Some(session.into());
    *state.journal.lock() = Some(current_journal().ok_or_else(checkout_boundary_error)?);
    *state.access.lock() = context.lock().get(&SANDBOX_KEY).cloned();
    let source = Box::pin(noop::clean_source(context, session)).await?;
    state.phase.store(2, Ordering::SeqCst);
    *state.source.lock() = Some(source.clone());
    let mode = state.mode.load(Ordering::SeqCst);
    if mode == 9 {
        return Ok(());
    }
    if mode == 4 || mode == 5 {
        let mint = state.clone();
        return isolated::checkout_with_native_boundary(
            context,
            session,
            GitHubCheckoutInput {
                owner: Some("gethamster".into()),
                repo: Some("oss-adam".into()),
                installation_id: Some(55),
                default_branch: Some("main".into()),
                head_sha: Some("0".repeat(40)),
                credentials: Some(crate::GitHubChannelCredentials {
                    installation_token: Some(crate::GitHubInstallationToken::lazy(move || {
                        mint.mints.fetch_add(1, Ordering::SeqCst);
                        async { Ok(TOKEN.into()) }
                    })),
                    ..Default::default()
                }),
                ..Default::default()
            },
        )
        .await
        .map(|_| ());
    }
    let cap = channel_event_completion(context).ok_or_else(checkout_boundary_error)?;
    let reservation = CheckoutOperation::reserve(cap.clone(), session)?;
    let operation = CheckoutOperation::register(cap.begin().await?, reservation)?;
    state.phase.store(3, Ordering::SeqCst);
    *state.operation.lock() = Some(operation.clone());
    let body_operation = operation.clone();
    let body_state = state.clone();
    let target = bundles[state.target.load(Ordering::SeqCst)].clone();
    let result = isolated::retain_actor(context.clone(), operation.clone(), async move {
        Box::pin(stage_and_apply(
            &body_operation,
            &body_state,
            &target,
            source,
        ))
        .await?;
        Ok(GitHubCheckout {
            path: "/workspace".into(),
            sha: target.sha.clone(),
            r#ref: target.sha,
            base_ref: None,
        })
    })
    .await;
    if operation.is_acknowledged() {
        *state.operation.lock() = None;
    }
    result.map(|_| ())
}

async fn stage_and_apply(
    operation: &Arc<CheckoutOperation>,
    state: &Observed,
    bundle: &Bundle,
    source: Arc<dyn SandboxSession>,
) -> Result<(), BoxError> {
    let handle = operation.open(source.as_ref()).await?;
    state.phase.store(4, Ordering::SeqCst);
    *state.parent.lock() = Some(handle.parent_scope_id().into());
    let sandbox = handle.session();
    let directory = PrivateCheckout::directory(handle.control_path())?;
    operation.set_directory(directory.clone());
    let staging = Arc::new(PrivateCheckout::prepare(sandbox.as_ref(), directory).await?);
    state.phase.store(5, Ordering::SeqCst);
    let seed = format!("{}/fixture.bundle", staging.root);
    sandbox
        .write_binary_file(&seed, bundle.bytes.clone())
        .await?;
    let mut options = credentials::probe_options(String::new());
    options.cmd = "/usr/bin/git".into();
    options.args = vec![
        "-c".into(),
        "protocol.file.allow=always".into(),
        "fetch".into(),
        "--quiet".into(),
        "--".into(),
        seed,
        "HEAD:refs/adam/checkout".into(),
    ];
    staging.configure(&mut options);
    if sandbox.run(options).await?.exit_code != 0 {
        return Err(checkout_boundary_error());
    }
    let manifest = staging.stage(sandbox.as_ref(), Some(&bundle.sha)).await?;
    state.phase.store(7, Ordering::SeqCst);
    let mutation = handle
        .acquire_workspace_mutation_lease()
        .await?
        .ok_or_else(checkout_boundary_error)?;
    state.phase.store(8, Ordering::SeqCst);
    let transaction = Arc::new(CheckoutTransaction {
        staging,
        manifest,
        previous: operation.previous(handle.as_ref()),
        target_untouched: AtomicBool::new(true),
    });
    operation.set_transaction(Arc::from(mutation), transaction.clone())?;
    let request = operation.transaction_request(handle.as_ref(), "apply", &transaction)?;
    let mut options = transaction.staging.transaction_options(request)?;
    let mode = state.mode.load(Ordering::SeqCst);
    if mode > 0 {
        options.args[2]=options.args[2].replace("                    os.fsync(other)","                    os.fsync(other)\n                    if destination == 'README.md': os._exit(99)");
    }
    transaction.target_untouched.store(false, Ordering::SeqCst);
    let result = sandbox.run(options).await?;
    if mode == 0 {
        if result.exit_code != 0
            || serde_json::from_str::<serde_json::Value>(&result.stdout)?["state"] != "committed"
        {
            return Err(checkout_boundary_error());
        }
    } else {
        if result.exit_code != 99 {
            return Err(checkout_boundary_error());
        }
        if mode == 2 {
            corrupt_last_effect(state, sandbox.clone(), &transaction.staging.root).await?;
        }
        return Err(checkout_boundary_error());
    }
    Ok(())
}

async fn corrupt_last_effect(
    state: &Observed,
    sandbox: Arc<dyn SandboxSession>,
    root: &str,
) -> Result<(), BoxError> {
    let path = format!("{root}/apply.jsonl");
    let wal = sandbox
        .read_text_file(SandboxReadTextFileOptions {
            path: path.clone(),
            ..Default::default()
        })
        .await?
        .ok_or_else(checkout_boundary_error)?;
    let mut records: Vec<serde_json::Value> = wal
        .lines()
        .map(serde_json::from_str)
        .collect::<Result<_, _>>()?;
    let mut original = std::collections::BTreeMap::new();
    for record in records
        .iter_mut()
        .filter(|record| record["record"] == "intent" && record["kind"] == "move")
    {
        original.insert(
            record["number"].as_u64().unwrap(),
            record["identity"].clone(),
        );
        if record["path"] == "README.md" {
            record["identity"] = json!([0, 0]);
        }
    }
    *state.fault.lock() = Some(Fault {
        session: sandbox.clone(),
        path: path.clone(),
        original,
    });
    let data = records
        .iter()
        .map(|record| serde_json::to_string(record).unwrap() + "\n")
        .collect::<String>();
    sandbox.write_text_file(&path, data).await
}

async fn restore_exact_fault(state: &Observed) {
    let fault = state.fault.lock().take();
    if let Some(fault) = fault {
        let wal = fault
            .session
            .read_text_file(SandboxReadTextFileOptions {
                path: fault.path.clone(),
                ..Default::default()
            })
            .await
            .unwrap()
            .unwrap();
        let mut records: Vec<serde_json::Value> = wal
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        for record in &mut records {
            if record["record"] == "intent"
                && let Some(original) = record["number"]
                    .as_u64()
                    .and_then(|number| fault.original.get(&number))
            {
                record["identity"] = original.clone();
            }
        }
        fault
            .session
            .write_text_file(
                &fault.path,
                records
                    .iter()
                    .map(|record| serde_json::to_string(record).unwrap() + "\n")
                    .collect(),
            )
            .await
            .unwrap();
    }
}

async fn send(
    runtime: &TestRuntime,
    session: &mut adam_test_runtime::TestSession,
    token: &str,
) -> Vec<serde_json::Value> {
    runtime
        .resume_session_inbox(
            token,
            json!({"kind":"send","payload":{"message":"verify next target"}}),
        )
        .await;
    session.next_turn().await
}
async fn admission(state: &Observed) -> Result<(), BoxError> {
    let journal = state.journal.lock().clone().unwrap();
    journal
        .check_admission()
        .await
        .map_err(|error| Box::new(error) as BoxError)
}
async fn read(state: &Observed, path: &str) -> String {
    let source = state.source.lock().clone().unwrap();
    source
        .read_text_file(SandboxReadTextFileOptions {
            path: path.into(),
            ..Default::default()
        })
        .await
        .unwrap()
        .unwrap()
}
fn paused(cid: &str) -> bool {
    let output = std::process::Command::new("docker")
        .args(["inspect", "-f", "{{.State.Paused}}", cid])
        .output()
        .unwrap();
    assert!(output.status.success());
    String::from_utf8(output.stdout).unwrap().trim() == "true"
}
fn channel_state() -> adam_protocol::JsonObject {
    let mut state = serde_json::to_value(crate::initial_github_state())
        .unwrap()
        .as_object()
        .unwrap()
        .clone();
    state.extend(json!({"conversationKind":"issue","installationId":55,"issueNumber":1,"owner":"gethamster","repo":"oss-adam","repositoryId":1}).as_object().unwrap().clone());
    state
}
fn bundles() -> Vec<Bundle> {
    let directory = tempfile::tempdir().unwrap();
    let git = |args: &[&str]| {
        let output = std::process::Command::new("/usr/bin/git")
            .args(args)
            .current_dir(directory.path())
            .env_clear()
            .env("PATH", "/usr/bin:/bin")
            .env("HOME", directory.path())
            .env("GIT_CONFIG_COUNT", "0")
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        output.stdout
    };
    git(&["init", "--quiet"]);
    let mut result = Vec::new();
    for text in ["first owned target\n", "second owned target\n"] {
        std::fs::write(directory.path().join("README.md"), text).unwrap();
        git(&["add", "README.md"]);
        git(&[
            "-c",
            "user.name=Fixture",
            "-c",
            "user.email=fixture@example.invalid",
            "commit",
            "--quiet",
            "-m",
            "fixture",
        ]);
        let sha = String::from_utf8(git(&["rev-parse", "HEAD"]))
            .unwrap()
            .trim()
            .into();
        let path = directory.path().join(format!("{}.bundle", result.len()));
        git(&["bundle", "create", path.to_str().unwrap(), "HEAD"]);
        result.push(Bundle {
            bytes: std::fs::read(path).unwrap().into(),
            sha,
        });
    }
    result
}
