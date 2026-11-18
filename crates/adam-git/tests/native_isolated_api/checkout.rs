//! Real default-channel continuation through production SandboxProvider and guarded Docker reopen.
use super::*;
use adam_channel::adapter::ChannelAdapter;
use adam_channel::adapter_context::AdapterContext;
use adam_channel_github::{
    GitHubChannelConfig, GitHubChannelCredentials, GitHubInstallationToken, GitHubProgressConfig,
    github_channel, initial_github_state,
};
use adam_context::{ContextReaderExt, SharedContext, provider::FrameworkContextProvider};
use adam_definitions::sandbox::{
    DomainRule, HeaderTransform, SandboxBackend, SandboxBackendPrewarmInput,
    SandboxBackendPrewarmResult, SandboxBackendSource, SandboxCredentialCommandSession,
    SandboxCredentialOverlay, SandboxCredentialRestoreRequirement, SandboxNetworkHeaderMatch,
    SandboxNetworkMatch, SandboxNetworkMatcher, SandboxNetworkPolicy, SandboxRunOptions,
    SandboxSession,
};
use adam_definitions::{BoxError, BoxFuture};
use adam_harness::types::HarnessSession;
use adam_runtime::runtime_context_keys::{CHANNEL_KEY, CompiledBundle};
use adam_session::sandbox_provider::SandboxProvider;
use std::collections::BTreeMap;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

#[tokio::test]
#[ignore = "requires task-owned Docker daemon and immutable ADAM_GIT_SMOKE_IMAGE; local fixture only"]
#[allow(clippy::disallowed_methods)]
async fn native_default_checkout_guarded_reattach_is_token_free_and_preserves_command_lease() {
    let image = std::env::var("ADAM_GIT_SMOKE_IMAGE").expect("immutable trusted image");
    assert!(image.starts_with("sha256:"));
    let mints = Arc::new(AtomicUsize::new(0));
    let minted = mints.clone();
    let channel = github_channel(GitHubChannelConfig {
        progress: Some(GitHubProgressConfig {
            reactions: Some(false),
        }),
        credentials: Some(GitHubChannelCredentials {
            installation_token: Some(GitHubInstallationToken::lazy(move || {
                minted.fetch_add(1, Ordering::SeqCst);
                async { Err("no-op must never resolve a token".into()) }
            })),
            ..Default::default()
        }),
        ..Default::default()
    });
    let module = channel.clone();
    let runtime = TestRuntime::start(TestApp::named("guarded native checkout").with_module(
        ProgrammaticAgentModule::default_export("channels/remote_git.rs", move || {
            Ok(module.clone().into_export())
        }),
    ))
    .await;
    let bundle = runtime.bundle().await;
    let backend = adam_sandbox_docker::docker(DockerSandboxCreateOptions {
        image: Some(image),
        workspace_volume: true,
        pull_policy: Some(DockerSandboxPullPolicy::Never),
        ..Default::default()
    });
    let counted = Arc::new(CountingBackend {
        inner: backend,
        ordinary: AtomicUsize::new(0),
        guarded: AtomicUsize::new(0),
    });
    // Existing live-registry reconfiguration seam, scoped to this test-owned compiled runtime.
    bundle
        .node
        .sandbox_registry
        .write()
        .sandbox
        .definition
        .backend = Some(SandboxBackendSource::Value(counted.clone()));
    let adapter = bundle.adapter_registry.adapters_by_kind["channel:remote_git"].clone();
    let session_id = format!("native-checkout-{}", uuid::Uuid::new_v4());
    let context = fixture_context(bundle.clone(), adapter.clone(), &session_id, 0);
    SandboxProvider
        .create(
            &context,
            &HarnessSession {
                session_id: session_id.clone(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let access = context.lock().get(&SANDBOX_KEY).unwrap().clone();
    let source = access.get().await.unwrap().unwrap();
    let child_slot = Arc::new(parking_lot::Mutex::new(
        None::<Arc<dyn SandboxCredentialCommandSession>>,
    ));
    let fixture = HttpFixture::start().await;
    let outcome = std::panic::AssertUnwindSafe(async {
        let sha = seed(source.as_ref()).await;
        source
            .write_text_file("/workspace/README.md", "dirty fixture content\n".into())
            .await
            .unwrap();
        source
            .write_text_file(
                "/workspace/UNTRACKED.md",
                "untracked fixture content\n".into(),
            )
            .await
            .unwrap();
        let captured = access.capture_state().await.unwrap();
        let original_logical_id = source.id().to_owned();
        let original_cid = captured.metadata["containerId"]
            .as_str()
            .unwrap()
            .to_owned();
        assert_host_container(&original_cid);
        access.stop().await.unwrap();
        let restored = fixture_context(bundle.clone(), adapter.clone(), &session_id, 1);
        SandboxProvider
            .create(
                &restored,
                &HarnessSession {
                    session_id: session_id.clone(),
                    sandbox_state: Some(captured),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let state = state(&sha);
        let event = StreamEventBody::TurnStarted(TurnStartedData {
            sequence: 1,
            turn_id: "restored".into(),
            trace: None,
        });
        let adapter_context = AdapterContext::new(state, restored.clone());
        assert_eq!(counted.guarded.load(Ordering::SeqCst), 1);
        assert_eq!(counted.ordinary.load(Ordering::SeqCst), 0);
        restored
            .lock()
            .set_virtual_context(&SESSION_KEY, fixture_session("other-session", 1));
        denied(&adapter, &event, &adapter_context).await;
        restored
            .lock()
            .set_virtual_context(&SESSION_KEY, fixture_session(&session_id, 1));
        let another_owner = Arc::new(
            adam_runtime::compiled_agent_cache::CompiledRuntimeAgentBundle {
                adapter_registry: bundle.adapter_registry.clone(),
                compiled_artifacts_source: bundle.compiled_artifacts_source.clone(),
                graph: bundle.graph.clone(),
                module_map: bundle.module_map.clone(),
                node_id: bundle.node_id.clone(),
                node: bundle.node.clone(),
            },
        );
        restored.lock().set(&BUNDLE_KEY, another_owner);
        denied(&adapter, &event, &adapter_context).await;
        restored.lock().set(&BUNDLE_KEY, bundle.clone());
        restored
            .lock()
            .set(&CHANNEL_KEY, ChannelAdapter::bare(adapter.kind.clone()));
        denied(&adapter, &event, &adapter_context).await;
        restored.lock().set(&CHANNEL_KEY, adapter.clone());
        let public = adam_context::serialize_context(&restored.lock()).unwrap();
        assert!(!public.contains_key("eve.internal.credentialRestoreAccess"));
        let mut forged = public.clone();
        forged.insert(
            "eve.internal.credentialRestoreAccess".into(),
            json!({"sessionId":session_id,"trusted":true}),
        );
        assert!(adam_context::deserialize_context(forged).await.is_err());
        let mut cold = adam_context::deserialize_context(public).await.unwrap();
        cold.set_virtual_context(&SESSION_KEY, fixture_session(&session_id, 1));
        denied(
            &adapter,
            &event,
            &AdapterContext::new(adapter_context.state_snapshot(), share(cold)),
        )
        .await;
        assert_eq!(
            counted.guarded.load(Ordering::SeqCst),
            1,
            "mismatches/cold/JSON must never look up or restart source"
        );
        adam_context::scoped(
            adapter_context.ctx.clone(),
            adapter.behavior.on_event(&event, &adapter_context),
        )
        .await
        .unwrap();
        assert_eq!(
            adapter_context.state_snapshot()["checkoutPath"],
            "/workspace"
        );
        assert_eq!(adapter_context.state_snapshot()["headSha"], sha);
        let restored_access = restored.lock().get(&SANDBOX_KEY).unwrap().clone();
        let reopened = restored_access.get().await.unwrap().unwrap();
        assert_eq!(reopened.id(), original_logical_id);
        assert_eq!(
            restored_access.capture_state().await.unwrap().metadata["containerId"],
            original_cid
        );
        assert_host_container(&original_cid);
        assert_eq!(counted.guarded.load(Ordering::SeqCst), 2);
        assert_eq!(counted.ordinary.load(Ordering::SeqCst), 0);
        for (path, expected) in [
            ("/workspace/README.md", "dirty fixture content\n"),
            ("/workspace/UNTRACKED.md", "untracked fixture content\n"),
        ] {
            assert_eq!(
                reopened
                    .read_text_file(adam_definitions::sandbox::SandboxReadTextFileOptions {
                        path: path.into(),
                        ..Default::default()
                    })
                    .await
                    .unwrap()
                    .as_deref(),
                Some(expected)
            );
        }
        assert_eq!(mints.load(Ordering::SeqCst), 0);
        let retained = SandboxNetworkPolicy::Allow {
            allow: BTreeMap::from([
                (
                    "127.0.0.1".into(),
                    vec![DomainRule {
                        match_: None,
                        transform: None,
                    }],
                ),
                (
                    "retained.example".into(),
                    vec![DomainRule {
                        match_: None,
                        transform: None,
                    }],
                ),
            ]),
        };
        reopened.set_network_policy(retained).await.unwrap();
        let child: Arc<dyn SandboxCredentialCommandSession> = Arc::from(
            reopened
                .open_credential_command_session()
                .await
                .unwrap()
                .unwrap(),
        );
        *child_slot.lock() = Some(child.clone());
        let isolated = child.session();
        let base = isolated
            .current_base_network_policy()
            .await
            .unwrap()
            .unwrap();
        let placeholder = format!("opaque-checkout-preservation-{}", uuid::Uuid::new_v4());
        assert_eq!(
            probe(isolated.as_ref(), &fixture.url, &placeholder).await,
            200
        );
        let lease = uuid::Uuid::new_v4().to_string();
        isolated
            .install_credential_overlay(SandboxCredentialOverlay {
                owner: "adam.github.commands".into(),
                lease_id: lease.clone(),
                rules: BTreeMap::from([(
                    "127.0.0.1".into(),
                    vec![DomainRule {
                        match_: Some(SandboxNetworkMatch {
                            headers: Some(vec![SandboxNetworkHeaderMatch {
                                key: Some(SandboxNetworkMatcher::Exact("authorization".into())),
                                value: Some(SandboxNetworkMatcher::Exact(format!(
                                    "Bearer {placeholder}"
                                ))),
                            }]),
                        }),
                        transform: Some(vec![HeaderTransform {
                            headers: BTreeMap::from([(
                                "authorization".into(),
                                format!("Bearer {TOKEN}"),
                            )]),
                        }]),
                    }],
                )]),
            })
            .await
            .unwrap();
        // A matched live credential must not cross plaintext HTTP. Removal would return200.
        assert_eq!(
            probe(isolated.as_ref(), &fixture.url, &placeholder).await,
            403
        );
        let before = reopened
            .current_base_network_policy()
            .await
            .unwrap()
            .unwrap();
        adam_context::scoped(
            adapter_context.ctx.clone(),
            adapter.behavior.on_event(&event, &adapter_context),
        )
        .await
        .unwrap();
        assert_eq!(
            reopened.current_base_network_policy().await.unwrap(),
            Some(before)
        );
        assert_eq!(
            isolated.current_base_network_policy().await.unwrap(),
            Some(base)
        );
        assert_eq!(
            probe(isolated.as_ref(), &fixture.url, &placeholder).await,
            403
        );
        isolated
            .remove_credential_overlay("adam.github.commands".into(), lease)
            .await
            .unwrap();
        assert_eq!(
            probe(isolated.as_ref(), &fixture.url, &placeholder).await,
            200
        );
        assert_eq!(fixture.hits.load(Ordering::SeqCst), 2);
        assert!(!fixture.leaked.load(Ordering::SeqCst));
        assert_eq!(mints.load(Ordering::SeqCst), 0);
        let serialized =
            serde_json::to_string(&adam_context::serialize_context(&restored.lock()).unwrap())
                .unwrap();
        assert!(!serialized.contains("credentialRestoreAccess"));
        assert!(!serialized.contains(TOKEN));
    })
    .catch_unwind()
    .await;
    let child = { child_slot.lock().take() };
    let child_cleanup = if let Some(child) = child {
        child.close().await
    } else {
        Ok(())
    };
    fixture.task.abort();
    let cleanup = access.delete(SandboxDeleteOptions::default()).await;
    runtime.shutdown().await;
    child_cleanup.expect("close exact preservation fixture child");
    cleanup.expect("delete owned source and volumes");
    assert!(
        outcome.is_ok(),
        "native no-op assertions failed; owned resources cleaned"
    );
}
fn fixture_context(
    bundle: CompiledBundle,
    adapter: ChannelAdapter,
    session_id: &str,
    sequence: u64,
) -> SharedContext {
    let mut context = ContextContainer::new();
    context.set(&SESSION_ID_KEY, session_id.to_owned());
    context.set(&AUTH_KEY, None);
    context.set_virtual_context(&SESSION_KEY, fixture_session(session_id, sequence));
    context.set(&BUNDLE_KEY, bundle);
    context.set(&CHANNEL_KEY, adapter);
    share(context)
}

/// Logical SandboxSession.id is a session key; this proof inspects the captured immutable CID.
#[allow(clippy::disallowed_methods)]
fn assert_host_container(cid: &str) {
    assert_eq!(cid.len(), 64);
    assert!(cid.bytes().all(|byte| byte.is_ascii_hexdigit()));
    let output = std::process::Command::new("docker")
        .args(["inspect", "-f", "{{.Id}} {{.State.Running}}", cid])
        .output()
        .unwrap();
    assert!(output.status.success());
    assert_eq!(
        String::from_utf8(output.stdout).unwrap().trim(),
        format!("{cid} true")
    );
}
fn fixture_session(session_id: &str, sequence: u64) -> Session {
    Session {
        session_id: session_id.into(),
        auth: SessionAuth::default(),
        turn: SessionTurn {
            id: format!("turn-{sequence}"),
            sequence,
        },
        parent: None,
    }
}
async fn denied(adapter: &ChannelAdapter, event: &StreamEventBody, context: &AdapterContext) {
    let error = adam_context::scoped(
        context.ctx.clone(),
        adapter.behavior.on_event(event, context),
    )
    .await
    .unwrap_err();
    assert!(error.is::<adam_channel::ChannelBoundaryError>());
}
struct CountingBackend {
    inner: Arc<dyn SandboxBackend>,
    ordinary: AtomicUsize,
    guarded: AtomicUsize,
}
impl SandboxBackend for CountingBackend {
    fn name(&self) -> &str {
        self.inner.name()
    }
    fn create(
        &self,
        input: SandboxBackendCreateInput,
    ) -> BoxFuture<'_, Result<Box<dyn SandboxBackendHandle>, BoxError>> {
        self.ordinary.fetch_add(1, Ordering::SeqCst);
        self.inner.create(input)
    }
    fn create_with_credential_restore_requirement(
        &self,
        input: SandboxBackendCreateInput,
        requirement: SandboxCredentialRestoreRequirement,
    ) -> BoxFuture<'_, Result<Box<dyn SandboxBackendHandle>, BoxError>> {
        self.guarded.fetch_add(1, Ordering::SeqCst);
        self.inner
            .create_with_credential_restore_requirement(input, requirement)
    }
    fn prewarm(
        &self,
        input: SandboxBackendPrewarmInput,
    ) -> BoxFuture<'_, Result<SandboxBackendPrewarmResult, BoxError>> {
        self.inner.prewarm(input)
    }
}

fn state(sha: &str) -> adam_protocol::JsonObject {
    let mut state = serde_json::to_value(initial_github_state())
        .unwrap()
        .as_object()
        .unwrap()
        .clone();
    state.extend(json!({"conversationKind":"issue","installationId":55,"issueNumber":5,"owner":"acme","repo":"example","repositoryId":123,"headSha":sha}).as_object().unwrap().clone());
    state
}
async fn seed(source: &dyn SandboxSession) -> String {
    source
        .write_text_file("/workspace/README.md", "native checkout fixture\n".into())
        .await
        .unwrap();
    git(source, &["init", "--quiet"]).await;
    git(source, &["add", "README.md"]).await;
    git(
        source,
        &[
            "-c",
            "user.name=Fixture",
            "-c",
            "user.email=fixture@example.invalid",
            "commit",
            "--quiet",
            "-m",
            "fixture",
        ],
    )
    .await;
    git(source, &["rev-parse", "HEAD"]).await.trim().to_owned()
}
async fn git(source: &dyn SandboxSession, args: &[&str]) -> String {
    let result = source
        .run(SandboxRunOptions {
            cmd: "/usr/bin/git".into(),
            args: args.iter().map(|arg| (*arg).to_owned()).collect(),
            cwd: Some("/workspace".into()),
            env: BTreeMap::from([
                ("GIT_CONFIG_NOSYSTEM".into(), "1".into()),
                ("GIT_CONFIG_GLOBAL".into(), "/dev/null".into()),
                ("GIT_CONFIG_SYSTEM".into(), "/dev/null".into()),
            ]),
            timeout_ms: Some(10_000),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(result.exit_code, 0, "{}", result.stderr);
    result.stdout
}
async fn probe(source: &dyn SandboxSession, url: &str, placeholder: &str) -> u16 {
    let script = r#"import os,sys,urllib.request,urllib.error
proxy=os.environ.get('HTTP_PROXY') or os.environ.get('http_proxy')
opener=urllib.request.build_opener(urllib.request.ProxyHandler({'http':proxy}))
request=urllib.request.Request(sys.argv[1],headers={'Authorization':'Bearer '+os.environ['ADAM_FIXTURE_PLACEHOLDER']})
try:
    with opener.open(request,timeout=5) as response: print(response.status)
except urllib.error.HTTPError as error: print(error.code)
"#;
    let result = source
        .run(SandboxRunOptions {
            cmd: "/usr/bin/python3".into(),
            args: vec!["-I".into(), "-c".into(), script.into(), url.into()],
            env: BTreeMap::from([
                ("ADAM_FIXTURE_PLACEHOLDER".into(), placeholder.into()),
                ("NO_PROXY".into(), String::new()),
                ("no_proxy".into(), String::new()),
            ]),
            timeout_ms: Some(10_000),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(result.exit_code, 0, "{}", result.stderr);
    result.stdout.trim().parse().unwrap()
}
struct HttpFixture {
    url: String,
    hits: Arc<AtomicUsize>,
    leaked: Arc<AtomicBool>,
    task: tokio::task::JoinHandle<()>,
}
impl HttpFixture {
    async fn start() -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let hits = Arc::new(AtomicUsize::new(0));
        let leaked = Arc::new(AtomicBool::new(false));
        let counts = hits.clone();
        let failure = leaked.clone();
        let task = tokio::spawn(async move {
            while let Ok((mut socket, _)) = listener.accept().await {
                let mut request = Vec::new();
                let mut buffer = [0; 1024];
                while request.len() < 8192 && !request.windows(4).any(|part| part == b"\r\n\r\n") {
                    let Ok(size) = socket.read(&mut buffer).await else {
                        break;
                    };
                    if size == 0 {
                        break;
                    };
                    request.extend_from_slice(&buffer[..size]);
                }
                counts.fetch_add(1, Ordering::SeqCst);
                if String::from_utf8_lossy(&request).contains(TOKEN) {
                    failure.store(true, Ordering::SeqCst);
                }
                let _ = socket
                    .write_all(
                        b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok",
                    )
                    .await;
            }
        });
        Self {
            url: format!("http://{address}/"),
            hits,
            leaked,
            task,
        }
    }
}
