//! Port of eve's `test/scenarios/dev-server-rebuild.scenario.test.ts` ("eve dev server rebuild
//! transactions"), covering all 5 of its current cases (upstream has since merged two of the six
//! this file originally mapped).
//!
//! eve edits a scenario app under `eve dev` and watches its development revision and worker id.
//! Here the dev supervisor runs over the fake worker fixture (`tests/fixtures/fake_worker.rs`,
//! whose `/whoami` names the generation that answered): a watched edit is a settled batch handed
//! to `handle_batch` (the classifier decides whether the worker is replaced), and a broken edit is
//! a candidate build that fails.
//!
//! Ported (3):
//! - "switches Gateway credentials through the host without rebuilding or replacing the worker":
//!   a provider switch (`.adam/provider.json`) rebuilds nothing and keeps the worker, and the
//!   host's model-credential route refuses an untrusted caller without leaking the credential.
//!   Workers reading the switched credential per request is `dev::model_auth`'s
//!   `workers_read_credentials_through_the_supervisor_control_plane`.
//! - "scopes a local-dev capability through the host and releases its watcher lease": the fake
//!   worker's own `/local-dev-capability` route suspends and resumes the watcher lease over real
//!   HTTP against the same control plane `dev::model_auth::DevModelAuthBroker` answers
//!   (`dev::runtime_artifacts`), exactly as a real agent worker resolving
//!   `runtime/local-dev-capability.ts` would.
//! - "keeps the complete prior generation active when a structural candidate fails".
//!
//! Eve-only (2):
//! - "publishes authored tool removals without replacing the active host": eve re-imports
//!   authored JavaScript modules into a running worker; adam links tools into the agent binary
//!   (`dev::classify`: "Structural always wins"), so a removed tool file is necessarily a
//!   structural rebuild (a new worker, a new binary) — there is no adam counterpart to a
//!   same-process module drop.
//! - "rebuilds after its startup runtime generation is force-pruned and completes a streamed
//!   turn": exercises Nitro bundler internals (`internal/nitro/dev-runtime-artifacts.ts`'s on-disk
//!   snapshot directory and pointer file a live worker depends on); adam's dev workers are
//!   self-contained compiled binaries with no on-disk build-output snapshot a running process
//!   depends on.

// A test binary, not a workflow body; see `fake_worker.rs`'s copy of this note.
#![allow(clippy::disallowed_methods)]

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use adam_cli::dev::classify::RebuildOutcome;
use adam_cli::dev::coordinator::{CandidateBuilder, DevSupervisor, WorkerLaunch};
use adam_cli::dev::model_auth::DevModelAuthBroker;
use adam_cli::dev::runtime_artifacts::{ControlCommand, RuntimeArtifactsControl, SourceSuspension};
use adam_definitions::BoxFuture;
use adam_model::model_auth::broker_server::DevelopmentCredentialSources;
use adam_model::model_auth::chatgpt::{ChatGptToken, TokenReason};
use adam_model::model_auth::gateway_credential::ModelAuthContext;
use adam_model::model_auth::store::{MemoryModelSecretStore, ModelKeyProvider, ModelSecrets};
use adam_model::model_auth::{
    CredentialKind, DevelopmentModelCredential, ModelAuthEnv, ModelAuthResult,
};
use adam_setup::provider_settings::{KeySource, ProviderSelection, write_provider_selection};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

const GATEWAY_KEY: &str = "fixture-gateway-key";

fn fake_worker_path() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_adam-cli-fake-worker"))
}

fn working_builder() -> Box<dyn CandidateBuilder> {
    Box::new(|| -> anyhow::Result<PathBuf> { Ok(fake_worker_path()) })
}

/// A candidate build that fails the way an edit importing a missing module does.
fn broken_builder() -> Box<dyn CandidateBuilder> {
    Box::new(|| -> anyhow::Result<PathBuf> {
        anyhow::bail!("error[E0583]: file not found for module `missing_candidate_module`")
    })
}

async fn start_supervisor(app_root: &std::path::Path) -> DevSupervisor {
    DevSupervisor::start(
        app_root.to_path_buf(),
        "fake-worker".to_string(),
        "127.0.0.1:0".parse().unwrap(),
        working_builder(),
        WorkerLaunch {
            args: Vec::new(),
            extra_env_fn: Box::new(|addr: SocketAddr| {
                vec![("FAKE_WORKER_BIND".to_string(), addr.to_string())]
            }),
        },
    )
    .await
    .expect("supervisor starts generation 0")
}

async fn get_with_headers(addr: SocketAddr, path: &str, extra_headers: &str) -> (u16, String) {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    stream
        .write_all(
            format!(
                "GET {path} HTTP/1.1\r\nHost: {addr}\r\n{extra_headers}Connection: close\r\n\r\n"
            )
            .as_bytes(),
        )
        .await
        .unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).await.unwrap();
    let status = response
        .split_whitespace()
        .nth(1)
        .and_then(|code| code.parse().ok())
        .unwrap_or_else(|| panic!("no status line: {response:?}"));
    let body = response
        .split_once("\r\n\r\n")
        .map(|(_, body)| body.to_string())
        .unwrap_or_default();
    (status, body)
}

async fn get(addr: SocketAddr, path: &str) -> (u16, String) {
    get_with_headers(addr, path, "").await
}

async fn worker(supervisor: &DevSupervisor) -> String {
    let (status, body) = get(supervisor.public_addr(), "/whoami").await;
    assert_eq!(status, 200);
    body
}

/// Serves the gateway key eve's scenario puts in `AI_GATEWAY_API_KEY`.
struct GatewayKey;

impl DevelopmentCredentialSources for GatewayKey {
    fn load_environment(&self) -> ModelAuthContext {
        ModelAuthContext::new(
            ModelAuthEnv::from_map::<&str, &str>([]),
            Arc::new(ModelSecrets::new(Arc::new(MemoryModelSecretStore::new()))),
        )
    }
    fn gateway<'a>(
        &'a self,
        _ctx: &'a ModelAuthContext,
        _rejected: Option<&'a str>,
    ) -> BoxFuture<'a, ModelAuthResult<DevelopmentModelCredential>> {
        Box::pin(async {
            Ok(DevelopmentModelCredential::new(
                CredentialKind::ApiKey,
                GATEWAY_KEY,
            ))
        })
    }
    fn api_key<'a>(
        &'a self,
        _ctx: &'a ModelAuthContext,
        _provider: ModelKeyProvider,
    ) -> BoxFuture<'a, ModelAuthResult<String>> {
        Box::pin(async { Ok(GATEWAY_KEY.to_string()) })
    }
    fn chatgpt(&self, _reason: TokenReason) -> BoxFuture<'_, ModelAuthResult<ChatGptToken>> {
        Box::pin(async { Ok(ChatGptToken::new(GATEWAY_KEY)) })
    }
}

#[tokio::test]
async fn switches_gateway_credentials_through_the_host_without_rebuilding_or_replacing_the_worker()
{
    let dir = tempfile::tempdir().unwrap();
    let app_root = dir.path();
    write_provider_selection(
        app_root,
        ProviderSelection::GatewayKey,
        Some(KeySource::Environment),
    )
    .await
    .unwrap();
    let mut supervisor = start_supervisor(app_root).await;
    let initial_worker = worker(&supervisor).await;

    write_provider_selection(app_root, ProviderSelection::ChatGpt, None)
        .await
        .unwrap();
    let outcome = supervisor
        .handle_batch(&[app_root.join(".adam/provider.json")])
        .await;
    assert_eq!(outcome, RebuildOutcome::Unchanged);
    assert_eq!(supervisor.current_generation(), 0);
    assert_eq!(worker(&supervisor).await, initial_worker);

    let broker = DevModelAuthBroker::serve(Arc::new(GatewayKey), "transport-secret".into())
        .await
        .unwrap();
    let addr: SocketAddr = broker
        .control_url()
        .trim_start_matches("http://")
        .parse()
        .unwrap();
    let (status, body) = get(
        addr,
        "/eve/v1/dev/internal/model-credential?provider=gateway",
    )
    .await;
    assert_eq!(status, 401);
    assert!(!body.contains(GATEWAY_KEY), "{body}");
    supervisor.shutdown().await;
}

/// "scopes a local-dev capability through the host and releases its watcher lease": the fake
/// worker's `/local-dev-capability` route (`tests/fixtures/fake_worker.rs`) suspends and resumes
/// the watcher lease over real HTTP against `DevModelAuthBroker`'s control plane, exactly as a
/// real agent worker resolving `runtime/local-dev-capability.ts` would from its own process
/// environment (`EVE_DEV_CONTROL_URL`, `ADAM_APP_ROOT`).
#[tokio::test]
async fn scopes_a_local_dev_capability_through_the_host_and_releases_its_watcher_lease() {
    let dir = tempfile::tempdir().unwrap();
    let app_root = dir.path();

    let (control, mut commands) = RuntimeArtifactsControl::channel();
    let broker = DevModelAuthBroker::serve_with_control(
        Arc::new(GatewayKey),
        "transport-secret".into(),
        Some(control),
    )
    .await
    .unwrap();
    // What the lease's release handed back to the coordinator: `Some(vec![])` proves the release
    // completed with nothing deferred behind it, rather than leaving the watcher stuck suspended.
    let released: Arc<Mutex<Option<Vec<PathBuf>>>> = Arc::default();
    let recorder = released.clone();
    let control_task = tokio::spawn(async move {
        let mut suspension = SourceSuspension::default();
        while let Some(command) = commands.recv().await {
            match command {
                ControlCommand::Suspend { lease, reply } => {
                    suspension.suspend(lease);
                    let _ = reply.send(());
                }
                ControlCommand::Resume { lease, reply } => {
                    *recorder.lock().unwrap() = Some(suspension.resume(&lease).unwrap_or_default());
                    let _ = reply.send("released".to_string());
                }
            }
        }
    });

    let worker_env = broker.worker_env();
    let mut supervisor = DevSupervisor::start(
        app_root.to_path_buf(),
        "fake-worker".to_string(),
        "127.0.0.1:0".parse().unwrap(),
        working_builder(),
        WorkerLaunch {
            args: Vec::new(),
            extra_env_fn: Box::new(move |addr: SocketAddr| {
                let mut env = worker_env.clone();
                env.push(("FAKE_WORKER_BIND".to_string(), addr.to_string()));
                env
            }),
        },
    )
    .await
    .expect("supervisor starts generation 0");
    let initial_worker = worker(&supervisor).await;

    let (status, body) = get_with_headers(
        supervisor.public_addr(),
        "/local-dev-capability",
        "x-eve-dev-interactive-client: 1\r\n",
    )
    .await;
    assert_eq!(status, 200);
    let capability: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(
        capability,
        serde_json::json!({
            "appRoot": app_root.to_str().unwrap(),
            "available": true,
            "interactiveClient": true,
        })
    );
    assert!(app_root.join("local-dev-capability.marker").exists());
    assert_eq!(
        released.lock().unwrap().take(),
        Some(Vec::new()),
        "the lease was released with nothing deferred behind it"
    );

    // The release did not leave the coordinator stuck: a batch handled right after goes through
    // normally, reaching a new generation exactly like
    // `replaces_the_worker_for_instrumentation_changes_and_preserves_compiled_routes` below.
    let outcome = supervisor
        .handle_batch(&[app_root.join("agent/instrumentation/reload.rs")])
        .await;
    assert_eq!(outcome, RebuildOutcome::Structural);
    assert_ne!(worker(&supervisor).await, initial_worker);

    supervisor.shutdown().await;
    drop(broker);
    control_task.await.unwrap();
}

#[tokio::test]
async fn replaces_the_worker_for_instrumentation_changes_and_preserves_compiled_routes() {
    let dir = tempfile::tempdir().unwrap();
    let app_root = dir.path();
    let mut supervisor = start_supervisor(app_root).await;
    let initial_worker = worker(&supervisor).await;

    // A forced rebuild with nothing changed keeps the worker.
    assert_eq!(
        supervisor.handle_batch(&[]).await,
        RebuildOutcome::Unchanged
    );
    assert_eq!(worker(&supervisor).await, initial_worker);

    let outcome = supervisor
        .handle_batch(&[app_root.join("agent/instrumentation/reload.rs")])
        .await;
    assert_eq!(outcome, RebuildOutcome::Structural);
    assert_ne!(worker(&supervisor).await, initial_worker);
    assert_eq!(get(supervisor.public_addr(), "/eve/v1/health").await.0, 200);
    supervisor.shutdown().await;
}

#[tokio::test]
async fn keeps_the_complete_prior_generation_active_when_a_structural_candidate_fails() {
    let dir = tempfile::tempdir().unwrap();
    let app_root = dir.path();
    let mut supervisor = start_supervisor(app_root).await;
    let channel = app_root.join("agent/channels/dev_generation.rs");
    let instrumentation = app_root.join("agent/instrumentation/reload.rs");

    // A channel importing a missing module: the candidate never builds.
    supervisor.set_builder_for_test(broken_builder());
    supervisor
        .handle_batch(std::slice::from_ref(&channel))
        .await;
    assert_eq!(supervisor.current_generation(), 0);
    assert_eq!(worker(&supervisor).await, "0");

    // A candidate rejected in a later stage (instrumentation throwing at boot) is the same
    // transaction failing: the prior generation keeps serving.
    supervisor.set_builder_for_test(Box::new(|| -> anyhow::Result<PathBuf> {
        Ok(PathBuf::from("/nonexistent/adam-agent"))
    }));
    supervisor
        .handle_batch(&[instrumentation.clone(), channel.clone()])
        .await;
    assert_eq!(supervisor.current_generation(), 0);
    assert_eq!(worker(&supervisor).await, "0");

    // The fixed candidate is promoted.
    supervisor.set_builder_for_test(working_builder());
    supervisor
        .handle_batch(std::slice::from_ref(&instrumentation))
        .await;
    assert_eq!(supervisor.current_generation(), 1);
    assert_eq!(worker(&supervisor).await, "1");

    // Reverting is another complete generation.
    supervisor.handle_batch(&[channel, instrumentation]).await;
    assert_eq!(supervisor.current_generation(), 2);
    assert_eq!(worker(&supervisor).await, "2");
    supervisor.shutdown().await;
}
