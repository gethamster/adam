//! Local HTTP/private Git qualification; fixed GitHub transport is a separate mounted refusal.
use super::*;
use adam_definitions::sandbox::{
    SandboxBackendCreateInput, SandboxBackendHandle, SandboxBackendRuntimeContext,
    SandboxDeleteOptions, SandboxReadTextFileOptions, SandboxRunOptions, SandboxSession,
};
use adam_sandbox_docker::{DockerSandboxCreateOptions, DockerSandboxPullPolicy};
use wiremock::{Mock, MockServer, ResponseTemplate, matchers::method};

async fn run(
    sandbox: &dyn SandboxSession,
    cmd: &str,
    args: Vec<String>,
    env: BTreeMap<String, String>,
) -> String {
    let output = sandbox
        .run(SandboxRunOptions {
            cmd: cmd.into(),
            args,
            env,
            cwd: Some(sandbox.resolve_path("")),
            timeout_ms: Some(30_000),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(
        output.exit_code, 0,
        "native fixture command failed: {}",
        output.stderr
    );
    output.stdout
}
async fn raw(sandbox: &dyn SandboxSession) -> serde_json::Value {
    serde_json::from_str(&run(sandbox,"/usr/bin/python3",vec!["-I".into(),"-c".into(),
        "import hashlib,json,os; print(json.dumps({'head':open('/workspace/.git/refs/heads/main').read().strip(),'index':hashlib.sha256(open('/workspace/.git/index','rb').read()).hexdigest(),'worktree':open('/workspace/README').read(),'observer':os.path.exists('/workspace/source-helper-ran')}))".into()],BTreeMap::new()).await).unwrap()
}

#[tokio::test]
#[ignore = "requires task-owned Docker and ADAM_GIT_SMOKE_IMAGE; local synthetic GraphQL and file-bundle only"]
#[allow(clippy::disallowed_methods)]
async fn native_private_signed_snapshot_publishes_once_and_preserves_drift_with_real_mutation_isolation()
 {
    for mode in [
        "success",
        "drift",
        "lost-response",
        "unknown-repair",
        "hidden-assume",
        "hidden-skip",
        "corrupt-object",
    ] {
        let drift = mode == "drift";
        let image = std::env::var("ADAM_GIT_SMOKE_IMAGE").expect("immutable trusted image");
        assert!(image.starts_with("sha256:"));
        let backend = adam_sandbox_docker::docker(DockerSandboxCreateOptions {
            image: Some(image),
            workspace_volume: true,
            pull_policy: Some(DockerSandboxPullPolicy::Never),
            ..Default::default()
        });
        let parent: Arc<dyn SandboxBackendHandle> = Arc::from(
            backend
                .create(SandboxBackendCreateInput {
                    template_key: None,
                    session_key: format!("signed-private-native-{}", uuid::Uuid::new_v4()),
                    existing_metadata: None,
                    tags: None,
                    runtime_context: SandboxBackendRuntimeContext {
                        app_root: std::env::temp_dir().to_string_lossy().into_owned(),
                    },
                })
                .await
                .unwrap(),
        );
        let source = parent.session();
        let output = run(
            source.as_ref(),
            "/bin/bash",
            vec![
                "-c".into(),
                r#"set -eu
/usr/bin/git init -q -b main
printf 'base\n' > README
/usr/bin/git add README
/usr/bin/git -c user.name=Fixture -c user.email=fixture@example.invalid commit -qm base
old=$(/usr/bin/git rev-parse HEAD)
printf 'authorized staged bytes\n' > README
/usr/bin/git add README
/usr/bin/git -c user.name=Fixture -c user.email=fixture@example.invalid commit -qm accepted
accepted=$(/usr/bin/git rev-parse HEAD)
/usr/bin/git bundle create /workspace/publication.bundle main
/usr/bin/git reset --soft "$old"
printf '#!/bin/sh\nprintf observer > /workspace/source-helper-ran\n' > /workspace/source-helper
chmod 755 /workspace/source-helper
/usr/bin/git config core.fsmonitor /workspace/source-helper
/usr/bin/git status --porcelain >/dev/null 2>&1
[ -f /workspace/source-helper-ran ]
/bin/rm /workspace/source-helper-ran
/usr/bin/git config core.hooksPath /workspace/source-helper
printf '%s\n%s\n' "$old" "$accepted"
"#
                .into(),
            ],
            BTreeMap::new(),
        )
        .await;
        let ids: Vec<_> = output.lines().collect();
        let old = ids[0].to_string();
        let accepted = ids[1].to_string();
        let before = raw(source.as_ref()).await;
        let handle: Arc<dyn SandboxCredentialCommandSession> = Arc::from(
            source
                .open_credential_command_session()
                .await
                .unwrap()
                .unwrap(),
        );
        eprintln!(
            "signed private native: case={mode} parent_cid={}",
            handle.parent_scope_id()
        );
        let session = handle.session();
        let cwd = format!("{}/command-{}", handle.control_path(), uuid::Uuid::new_v4());
        run(
            session.as_ref(),
            "/usr/bin/python3",
            vec![
                "-I".into(),
                "-c".into(),
                "import os,sys; os.mkdir(sys.argv[1],0o700)".into(),
                cwd.clone(),
            ],
            BTreeMap::new(),
        )
        .await;
        let transaction = SignedTransaction::new(
            handle.clone(),
            &cwd,
            "main",
            "native-session",
            "gh",
            "signed-call",
        )
        .unwrap();
        if matches!(mode, "hidden-assume" | "hidden-skip" | "corrupt-object") {
            if mode == "corrupt-object" {
                run(
                    source.as_ref(),
                    "/usr/bin/python3",
                    vec![
                        "-I".into(),
                        "-c".into(),
                        r#"import os,zlib
head=open('/workspace/.git/refs/heads/main').read().strip()
path='/workspace/.git/objects/'+head[:2]+'/'+head[2:]
raw=zlib.decompress(open(path,'rb').read())
assert raw.endswith(b'base\n')
raw=raw[:-5]+b'evil\n'
os.chmod(path,0o644)
open(path,'wb').write(zlib.compress(raw))
"#
                        .into(),
                    ],
                    BTreeMap::new(),
                )
                .await;
            } else {
                let flag = if mode == "hidden-assume" {
                    "--assume-unchanged"
                } else {
                    "--skip-worktree"
                };
                run(source.as_ref(),"/bin/bash",vec!["-c".into(),format!("set -eu; /usr/bin/git -c core.fsmonitor=false update-index {flag} README; printf 'hidden unstaged bytes\\n' > README; /usr/bin/git -c core.fsmonitor=false diff --quiet")],BTreeMap::new()).await;
            }
            let protected = raw(source.as_ref()).await;
            assert!(
                transaction.snapshot(&CancelToken::new()).await.is_err(),
                "hidden dirtiness or invalid objects must reject before publication"
            );
            transaction.reconcile().await.unwrap();
            assert!(!paused(handle.parent_scope_id()));
            assert_eq!(
                raw(source.as_ref()).await,
                protected,
                "rejected snapshot preserves exact source bytes"
            );
            handle.close().await.unwrap();
            parent
                .delete(SandboxDeleteOptions::default())
                .await
                .unwrap();
            continue;
        }
        transaction.snapshot(&CancelToken::new()).await.unwrap();
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({"object":{"sha":old}})))
            .expect(1)
            .mount(&server)
            .await;
        let published = accepted.clone();
        Mock::given(method("POST"))
            .respond_with(move |request: &wiremock::Request| {
                assert_eq!(
                    request.headers.get("authorization").unwrap(),
                    "Bearer synthetic-private-host-token"
                );
                let body: serde_json::Value = serde_json::from_slice(&request.body).unwrap();
                assert_eq!(body["variables"]["input"]["expectedHeadOid"], old);
                let addition = &body["variables"]["input"]["fileChanges"]["additions"][0];
                assert_eq!(addition["path"], "README");
                use base64::Engine as _;
                assert_eq!(
                    base64::engine::general_purpose::STANDARD
                        .decode(addition["contents"].as_str().unwrap())
                        .unwrap(),
                    b"authorized staged bytes\n"
                );
                ResponseTemplate::new(200).set_body_json(
                    json!({"data":{"createCommitOnBranch":{"commit":{"oid":published}}}}),
                )
            })
            .expect(1)
            .mount(&server)
            .await;
        let options = crate::signed_commit::SignedCommitOptions {
            input: crate::signed_commit::SignedCommitInput {
                repository: "acme/widgets".into(),
                branch: "main".into(),
                base: None,
                headline: "Authorized staged fixture".into(),
                body: None,
            },
            working_directory: transaction.working_directory().unwrap(),
            git_binary: "/usr/bin/git".into(),
            git_env: transaction
                .environment(BTreeMap::from([
                    ("GIT_CONFIG_NOSYSTEM".into(), "1".into()),
                    ("GIT_CONFIG_GLOBAL".into(), "/dev/null".into()),
                ]))
                .unwrap(),
            api_base: server.uri(),
            token: "synthetic-private-host-token".into(),
            abort: CancelToken::new(),
        };
        let result =
            crate::signed_commit::publish_private_snapshot(session.as_ref(), &options, || {
                transaction.before_publish()
            })
            .await
            .unwrap();
        assert_eq!(result, accepted);
        // Test-only local transport seeds the exact accepted objects. Production remains pinned
        // to github.com and its native fixed-target 401 control never reaches this path.
        let mut arguments = vec![
            "-c".into(),
            "protocol.file.allow=always".into(),
            "fetch".into(),
            "--no-tags".into(),
            "--".into(),
            "/workspace/publication.bundle".into(),
            "refs/heads/main".into(),
        ];
        arguments.insert(
            0,
            format!(
                "--git-dir={}",
                transaction.snapshot.lock().as_ref().unwrap()["metadata"]
                    .as_str()
                    .unwrap()
            ),
        );
        run(
            session.as_ref(),
            "/usr/bin/git",
            arguments,
            options.git_env.clone(),
        )
        .await;
        let drifted = if drift {
            run(source.as_ref(),"/bin/bash",vec!["-c".into(),"printf 'later caller change\\n' > README; /usr/bin/git -c core.fsmonitor=false add README".into()],BTreeMap::new()).await;
            Some(raw(source.as_ref()).await)
        } else {
            None
        };
        let result = if matches!(mode, "lost-response" | "unknown-repair") {
            transaction.acquire().await.unwrap();
            *transaction.accepted.lock() = Some(accepted.clone());
            transaction.applying.store(true, Ordering::SeqCst);
            let applied = transaction
                .helper("apply", Some(&accepted), None)
                .await
                .unwrap();
            assert_eq!(applied["state"], "committed");
            // The actor deliberately loses the successful apply response before settlement.
            if mode == "unknown-repair" {
                let path = format!("{}/apply.jsonl", transaction.root);
                let saved = session
                    .read_text_file(SandboxReadTextFileOptions {
                        path: path.clone(),
                        ..Default::default()
                    })
                    .await
                    .unwrap()
                    .unwrap();
                session
                    .write_text_file(&path, "{truncated\n".into())
                    .await
                    .unwrap();
                assert!(transaction.reconcile().await.is_err());
                assert!(
                    transaction.mutation.lock().is_some(),
                    "unknown repair must retain exact native pause ownership"
                );
                assert!(
                    paused(handle.parent_scope_id()),
                    "the source must remain paused on unknown repair"
                );
                session.write_text_file(&path, saved).await.unwrap();
            }
            transaction.reconcile().await
        } else {
            transaction.apply(&accepted).await
        };
        if drift {
            assert!(
                result
                    .unwrap_err()
                    .to_string()
                    .contains("local index or worktree changed")
            );
        } else {
            result.unwrap();
        }
        transaction.reconcile().await.unwrap();
        assert!(
            !paused(handle.parent_scope_id()),
            "positive reconciliation must resume the exact physical source"
        );
        let after = raw(source.as_ref()).await;
        assert_eq!(
            after["observer"], false,
            "source helpers must never execute in credential/private paths"
        );
        if let Some(drifted) = drifted {
            assert_eq!(after, drifted, "CAS refusal preserves exact changed source");
        } else {
            assert_eq!(after["head"], accepted);
            assert_eq!(after["index"], before["index"]);
            assert_eq!(after["worktree"], before["worktree"]);
        }
        let repeated = SignedTransaction::new(
            handle.clone(),
            &cwd,
            "main",
            "native-session",
            "gh",
            "signed-call",
        )
        .unwrap();
        assert!(
            repeated
                .snapshot(&CancelToken::new())
                .await
                .unwrap_err()
                .to_string()
                .contains("may already have published")
        );
        let requests = server.received_requests().await.unwrap();
        assert_eq!(
            requests
                .iter()
                .filter(|request| request.method.as_str() == "POST")
                .count(),
            1
        );
        handle.close().await.unwrap();
        parent
            .delete(SandboxDeleteOptions::default())
            .await
            .unwrap();
    }
}

#[allow(clippy::disallowed_methods)]
fn paused(cid: &str) -> bool {
    let output = std::process::Command::new("docker")
        .args(["inspect", "--format", "{{.State.Paused}}", cid])
        .output()
        .unwrap();
    assert!(output.status.success());
    String::from_utf8(output.stdout).unwrap().trim() == "true"
}
