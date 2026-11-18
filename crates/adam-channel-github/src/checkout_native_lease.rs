use super::*;
use adam_definitions::sandbox::{
    DomainRule, HeaderTransform, SandboxCredentialCommandSession, SandboxCredentialOverlay,
    SandboxNetworkHeaderMatch, SandboxNetworkMatch, SandboxNetworkMatcher, SandboxNetworkPolicy,
    SandboxRunOptions,
};
use std::collections::BTreeMap;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

#[tokio::test]
#[ignore = "requires task-owned Docker/image; local plaintext-denial fixture only"]
async fn native_checkout_refuses_live_gh_writer_and_preserves_its_credential_lease() {
    let image = std::env::var("ADAM_GIT_SMOKE_IMAGE").expect("immutable trusted image");
    assert!(image.starts_with("sha256:"));
    let state = Arc::new(Observed::default());
    let policy = SandboxNetworkPolicy::Allow {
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
    let (runtime, model) = runtime_with_policy(
        state.clone(),
        Arc::new(bundles()),
        image,
        Some(policy.clone()),
    )
    .await;
    let bundle = runtime.bundle().await;
    let adapter =
        bundle.adapter_registry.adapters_by_kind["channel:checkout"].with_state(channel_state());
    let token = format!("github:native-independent-{}", uuid::Uuid::new_v4());
    let fixture = Http::start().await;
    let gh = Arc::new(Mutex::new(None::<Arc<dyn SandboxCredentialCommandSession>>));
    let outcome = std::panic::AssertUnwindSafe(async {
        let mut input = RunInput::new(
            adapter,
            None,
            RunInputMessage {
                message: Some(UserContent::text("verify first target")),
                ..Default::default()
            },
            RunMode::Conversation,
        );
        input.continuation_token = Some(token.clone());
        input.channel_name = Some("checkout".into());
        let mut session = runtime.create_session(input).await;
        let events = session.next_turn().await;
        assert!(
            events.iter().any(|event| event["type"] == "turn.completed"),
            "{events:?}"
        );
        assert_eq!(model.calls().len(), 1);
        let source = state.source.lock().clone().unwrap();
        source
            .write_text_file("/workspace/untracked.txt", "unrelated bytes\n".into())
            .await
            .unwrap();
        let command: Arc<dyn SandboxCredentialCommandSession> = Arc::from(
            source
                .open_credential_command_session()
                .await
                .unwrap()
                .unwrap(),
        );
        *gh.lock() = Some(command.clone());
        let sandbox = command.session();
        let placeholder = format!("opaque-independent-{}", uuid::Uuid::new_v4());
        assert_eq!(
            probe(sandbox.as_ref(), &fixture.url, &placeholder).await,
            200
        );
        let generation = uuid::Uuid::new_v4().to_string();
        sandbox
            .install_credential_overlay(SandboxCredentialOverlay {
                owner: "adam.github.commands".into(),
                lease_id: generation.clone(),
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
        assert_eq!(
            probe(sandbox.as_ref(), &fixture.url, &placeholder).await,
            403
        );
        state.target.store(1, Ordering::SeqCst);
        let denied = send(&runtime, &mut session, &token).await;
        assert!(
            denied.iter().any(|event| event["type"] == "turn.failed"),
            "{denied:?}"
        );
        assert_eq!(model.calls().len(), 1);
        admission(&state).await.unwrap();
        assert!(!paused(command.parent_scope_id()));
        assert_eq!(
            read(&state, "/workspace/README.md").await,
            "first owned target\n"
        );
        assert_eq!(
            read(&state, "/workspace/untracked.txt").await,
            "unrelated bytes\n"
        );
        assert_eq!(
            source.current_base_network_policy().await.unwrap(),
            Some(policy.clone())
        );
        assert_eq!(
            sandbox.current_base_network_policy().await.unwrap(),
            Some(policy)
        );
        assert_eq!(
            probe(sandbox.as_ref(), &fixture.url, &placeholder).await,
            403,
            "checkout refusal/close must preserve the other exact live lease"
        );
        sandbox
            .remove_credential_overlay("adam.github.commands".into(), generation)
            .await
            .unwrap();
        assert_eq!(
            probe(sandbox.as_ref(), &fixture.url, &placeholder).await,
            200
        );
        assert_eq!(fixture.hits.load(Ordering::SeqCst), 2);
        assert!(!fixture.leaked.load(Ordering::SeqCst));
        command.close().await.unwrap();
        *gh.lock() = None;
        let next = send(&runtime, &mut session, &token).await;
        assert!(
            next.iter().any(|event| event["type"] == "turn.completed"),
            "{next:?}"
        );
        assert_eq!(model.calls().len(), 2);
        assert_eq!(
            read(&state, "/workspace/README.md").await,
            "second owned target\n"
        );
        assert_eq!(
            read(&state, "/workspace/untracked.txt").await,
            "unrelated bytes\n"
        );
        session.cancel().await;
    })
    .catch_unwind()
    .await;
    let command = gh.lock().take();
    if let Some(command) = command {
        command
            .close()
            .await
            .expect("close exact independent fixture worker");
    }
    let identity = state.session.lock().clone();
    if let Some(identity) = identity {
        operation::recover_session(&identity).await.unwrap();
        operation::retire_session(&identity);
    }
    let access = state.access.lock().clone();
    if let Some(access) = access {
        access
            .delete(SandboxDeleteOptions::default())
            .await
            .expect("delete exact lease fixture source");
    }
    fixture.task.abort();
    runtime.shutdown().await;
    assert!(
        outcome.is_ok(),
        "independent gh lease assertions failed; exact resources retired"
    );
}

async fn probe(sandbox: &dyn SandboxSession, url: &str, placeholder: &str) -> u16 {
    let result=sandbox.run(SandboxRunOptions {
        cmd:"/usr/bin/python3".into(),args:vec!["-I".into(),"-c".into(),r#"import os,sys,urllib.request,urllib.error
try:
    response=urllib.request.urlopen(urllib.request.Request(sys.argv[1],headers={'Authorization':os.environ['ADAM_HEADER']}),timeout=5)
    print(response.status)
except urllib.error.HTTPError as error: print(error.code)
"#.into(),url.into()],
        env:BTreeMap::from([("ADAM_HEADER".into(),format!("Bearer {placeholder}")),("NO_PROXY".into(),String::new()),("no_proxy".into(),String::new())]),timeout_ms:Some(8000),..Default::default()
    }).await.unwrap();
    assert_eq!(result.exit_code, 0);
    result.stdout.trim().parse().unwrap()
}
struct Http {
    url: String,
    hits: Arc<AtomicUsize>,
    leaked: Arc<AtomicBool>,
    task: tokio::task::JoinHandle<()>,
}
impl Http {
    async fn start() -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://127.0.0.1:{}", listener.local_addr().unwrap().port());
        let hits = Arc::new(AtomicUsize::new(0));
        let leaked = Arc::new(AtomicBool::new(false));
        let count = hits.clone();
        let leak = leaked.clone();
        let task = tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let mut bytes = Vec::new();
                while bytes.len() < 8192 && !bytes.windows(4).any(|end| end == b"\r\n\r\n") {
                    let mut chunk = [0; 1024];
                    let size = stream.read(&mut chunk).await.unwrap();
                    if size == 0 {
                        break;
                    }
                    bytes.extend_from_slice(&chunk[..size]);
                }
                count.fetch_add(1, Ordering::SeqCst);
                if String::from_utf8_lossy(&bytes).contains(TOKEN) {
                    leak.store(true, Ordering::SeqCst);
                }
                let _ = stream
                    .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                    .await;
            }
        });
        Self {
            url,
            hits,
            leaked,
            task,
        }
    }
}
