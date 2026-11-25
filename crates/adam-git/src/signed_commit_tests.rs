use super::*;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use adam_definitions::sandbox::{
    SandboxNetworkPolicy, SandboxProcess, SandboxReadTextFileOptions, SandboxRemovePathOptions,
};
use adam_definitions::{BoxFuture, BoxStream};
use bytes::Bytes;
use tempfile::TempDir;
use wiremock::{Mock, MockServer, ResponseTemplate, matchers::method};

struct ProcessSandbox {
    workspace: PathBuf,
    remote: PathBuf,
    calls: Mutex<Vec<SandboxRunOptions>>,
    wrong_fetch: bool,
}

impl SandboxSession for ProcessSandbox {
    fn id(&self) -> &str {
        "signed-test"
    }
    fn resolve_path(&self, path: &str) -> String {
        self.workspace.join(path).to_string_lossy().into_owned()
    }
    fn run(
        &self,
        options: SandboxRunOptions,
    ) -> BoxFuture<'_, Result<SandboxCommandResult, BoxError>> {
        Box::pin(async move {
            self.calls.lock().unwrap().push(options.clone());
            let mut args = options.args.clone();
            if args.iter().any(|arg| arg == "fetch") {
                assert!(
                    args.iter()
                        .any(|arg| arg == "https://github.com/acme/widgets.git")
                );
                if self.wrong_fetch {
                    return Ok(SandboxCommandResult {
                        exit_code: 1,
                        stdout: String::new(),
                        stderr: "fixture refusal".into(),
                    });
                }
                for arg in &mut args {
                    if arg == "https://github.com/acme/widgets.git" {
                        *arg = self.remote.to_string_lossy().into_owned();
                    }
                    if arg == "protocol.allow=never" {
                        *arg = "protocol.allow=always".into();
                    }
                }
            }
            let mut command = tokio::process::Command::new(&options.cmd);
            command.args(args).envs(&options.env);
            if let Some(cwd) = options.cwd {
                command.current_dir(cwd);
            }
            let output = command.output().await?;
            Ok(SandboxCommandResult {
                exit_code: output.status.code().unwrap_or(-1),
                stdout: String::from_utf8_lossy(&output.stdout).into_owned(),
                stderr: String::from_utf8_lossy(&output.stderr).into_owned(),
            })
        })
    }
    fn spawn(
        &self,
        _: SandboxRunOptions,
    ) -> BoxFuture<'_, Result<Box<dyn SandboxProcess>, BoxError>> {
        Box::pin(async { Err("unsupported".into()) })
    }
    fn read_file(
        &self,
        _: &str,
    ) -> BoxFuture<'_, Result<Option<BoxStream<'static, Result<Bytes, BoxError>>>, BoxError>> {
        Box::pin(async { Err("unsupported".into()) })
    }
    fn read_binary_file(&self, _: &str) -> BoxFuture<'_, Result<Option<Bytes>, BoxError>> {
        Box::pin(async { Err("unsupported".into()) })
    }
    fn read_text_file(
        &self,
        _: SandboxReadTextFileOptions,
    ) -> BoxFuture<'_, Result<Option<String>, BoxError>> {
        Box::pin(async { Err("unsupported".into()) })
    }
    fn write_file(
        &self,
        _: &str,
        _: BoxStream<'static, Result<Bytes, BoxError>>,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async { Err("unsupported".into()) })
    }
    fn write_binary_file(&self, _: &str, _: Bytes) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async { Err("unsupported".into()) })
    }
    fn write_text_file(&self, _: &str, _: String) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async { Err("unsupported".into()) })
    }
    fn remove_path(&self, _: SandboxRemovePathOptions) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async { Err("unsupported".into()) })
    }
    fn set_network_policy(&self, _: SandboxNetworkPolicy) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async { Err("unexpected policy change".into()) })
    }
}

fn git_local(cwd: &Path, args: &[&str]) -> String {
    let output = std::process::Command::new("/usr/bin/git")
        .arg("-C")
        .arg(cwd)
        .args(args)
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_AUTHOR_NAME", "Fixture")
        .env("GIT_AUTHOR_EMAIL", "fixture@example.invalid")
        .env("GIT_COMMITTER_NAME", "Fixture")
        .env("GIT_COMMITTER_EMAIL", "fixture@example.invalid")
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{args:?}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout)
        .unwrap()
        .trim_end_matches('\n')
        .into()
}

struct Fixture {
    _temporary: TempDir,
    sandbox: Arc<ProcessSandbox>,
    repo: PathBuf,
    old: String,
    accepted: String,
    binary: Vec<u8>,
}
impl Fixture {
    fn new() -> Self {
        let temporary = tempfile::tempdir().unwrap();
        let workspace = temporary.path().join("workspace");
        std::fs::create_dir(&workspace).unwrap();
        let repo = workspace.join("repository with spaces");
        std::fs::create_dir(&repo).unwrap();
        git_local(&repo, &["init", "--initial-branch=main"]);
        std::fs::write(repo.join("README"), b"old\n").unwrap();
        git_local(&repo, &["add", "README"]);
        git_local(&repo, &["commit", "-m", "initial"]);
        let old = git_local(&repo, &["rev-parse", "HEAD"]);
        std::fs::write(repo.join("README"), b"index version\n").unwrap();
        let binary = vec![0, 255, 254, 1, 10, 13];
        std::fs::write(repo.join("binary.dat"), &binary).unwrap();
        git_local(&repo, &["add", "README", "binary.dat"]);
        git_local(&repo, &["commit", "-m", "publication fixture"]);
        let accepted = git_local(&repo, &["rev-parse", "HEAD"]);
        let remote = temporary.path().join("remote.git");
        git_local(
            &repo,
            &[
                "clone",
                "--bare",
                repo.to_str().unwrap(),
                remote.to_str().unwrap(),
            ],
        );
        git_local(&repo, &["reset", "--soft", &old]);
        let sandbox = Arc::new(ProcessSandbox {
            workspace,
            remote,
            calls: Mutex::new(Vec::new()),
            wrong_fetch: false,
        });
        Self {
            _temporary: temporary,
            sandbox,
            repo,
            old,
            accepted,
            binary,
        }
    }
    fn options(&self, server: &MockServer) -> SignedCommitOptions {
        SignedCommitOptions {
            input: SignedCommitInput {
                repository: "acme/widgets".into(),
                branch: "main".into(),
                base: None,
                headline: "Signed fixture".into(),
                body: Some("body".into()),
            },
            working_directory: self.repo.to_string_lossy().into_owned(),
            git_binary: "/usr/bin/git".into(),
            git_env: BTreeMap::from([("GIT_CONFIG_NOSYSTEM".into(), "1".into())]),
            api_base: server.uri(),
            token: "fixture-host-token-never-in-sandbox".into(),
            abort: CancelToken::new(),
        }
    }
    fn index(&self) -> Vec<u8> {
        std::fs::read(self.repo.join(".git/index")).unwrap()
    }
    fn head(&self) -> String {
        git_local(&self.repo, &["rev-parse", "HEAD"])
    }
    async fn head_mock(&self, server: &MockServer) {
        let old = self.old.clone();
        Mock::given(method("GET"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({"object":{"sha":old}})))
            .mount(server)
            .await;
    }
}

#[test]
fn parses_signed_arguments_without_ambiguity() {
    let args = [
        "--repo",
        "acme/widgets",
        "--branch",
        "topic/branch",
        "-m",
        "headline",
        "-b",
        "body",
    ]
    .map(str::to_string);
    let input = parse_signed_commit_args(&args).unwrap();
    assert_eq!(input.branch, "topic/branch");
    for args in [
        vec!["--repo", "acme/widgets", "--repo", "other/repo"],
        vec!["--repo"],
        vec![
            "--repo",
            "acme/widgets",
            "--branch",
            ".hidden",
            "-m",
            "title",
        ],
    ] {
        assert!(
            parse_signed_commit_args(&args.into_iter().map(str::to_string).collect::<Vec<_>>())
                .is_err()
        );
    }
}

#[tokio::test]
async fn publishes_exact_binary_index_and_preserves_worktree_changes_during_http() {
    let fixture = Fixture::new();
    let server = MockServer::start().await;
    let old = fixture.old.clone();
    let repo = fixture.repo.clone();
    Mock::given(method("GET"))
        .respond_with(move |_: &wiremock::Request| {
            std::fs::write(repo.join("README"), b"concurrent user update\n").unwrap();
            ResponseTemplate::new(200).set_body_json(json!({"object":{"sha":old}}))
        })
        .mount(&server)
        .await;
    let accepted = fixture.accepted.clone();
    let old = fixture.old.clone();
    let binary = fixture.binary.clone();
    Mock::given(method("POST"))
        .respond_with(move |request: &wiremock::Request| {
            assert_eq!(
                request.headers.get("authorization").unwrap(),
                "Bearer fixture-host-token-never-in-sandbox"
            );
            assert!(
                request
                    .headers
                    .get("user-agent")
                    .unwrap()
                    .to_str()
                    .unwrap()
                    .starts_with("adam-git/")
            );
            let body: Value = serde_json::from_slice(&request.body).unwrap();
            let input = &body["variables"]["input"];
            assert_eq!(input["expectedHeadOid"], old);
            assert_eq!(input["branch"]["repositoryNameWithOwner"], "acme/widgets");
            let additions = input["fileChanges"]["additions"].as_array().unwrap();
            let contents = |name| {
                additions.iter().find(|v| v["path"] == name).unwrap()["contents"]
                    .as_str()
                    .unwrap()
            };
            assert_eq!(
                base64::engine::general_purpose::STANDARD
                    .decode(contents("binary.dat"))
                    .unwrap(),
                binary
            );
            assert_eq!(
                base64::engine::general_purpose::STANDARD
                    .decode(contents("README"))
                    .unwrap(),
                b"index version\n"
            );
            ResponseTemplate::new(200)
                .set_body_json(json!({"data":{"createCommitOnBranch":{"commit":{"oid":accepted}}}}))
        })
        .mount(&server)
        .await;
    let result = execute_signed_commit(fixture.sandbox.as_ref(), &fixture.options(&server))
        .await
        .unwrap();
    assert_eq!(result.stdout, format!("{}\n", fixture.accepted));
    assert_eq!(fixture.head(), fixture.accepted);
    assert_eq!(
        std::fs::read(fixture.repo.join("README")).unwrap(),
        b"concurrent user update\n"
    );
    assert_eq!(
        git_local(&fixture.repo, &["diff", "--cached", "--name-only"]),
        ""
    );
    let calls = fixture.sandbox.calls.lock().unwrap();
    assert!(calls.iter().any(|c| c.args.iter().any(|a| a == "fetch")));
    assert!(!format!("{calls:?}").contains("fixture-host-token-never-in-sandbox"));
}

#[tokio::test]
async fn refuses_unstaged_and_unsafe_index_modes_before_http_without_changing_index() {
    use std::os::unix::fs::PermissionsExt;
    for change in ["unstaged", "executable", "symlink", "unmerged"] {
        let fixture = Fixture::new();
        let server = MockServer::start().await;
        match change {
            "unstaged" => std::fs::write(fixture.repo.join("README"), b"user change").unwrap(),
            "executable" => {
                std::fs::set_permissions(
                    fixture.repo.join("README"),
                    std::fs::Permissions::from_mode(0o755),
                )
                .unwrap();
                git_local(&fixture.repo, &["add", "README"]);
            }
            "symlink" => {
                std::os::unix::fs::symlink("README", fixture.repo.join("link")).unwrap();
                git_local(&fixture.repo, &["add", "link"]);
            }
            "unmerged" => {
                let blob = git_local(&fixture.repo, &["rev-parse", "HEAD:README"]);
                let mut child = std::process::Command::new("/usr/bin/git")
                    .arg("-C")
                    .arg(&fixture.repo)
                    .args(["update-index", "--index-info"])
                    .stdin(std::process::Stdio::piped())
                    .spawn()
                    .unwrap();
                use std::io::Write;
                child.stdin.take().unwrap().write_all(format!("0 {}\tREADME\n100644 {blob} 1\tREADME\n100644 {blob} 2\tREADME\n100644 {blob} 3\tREADME\n","0".repeat(40)).as_bytes()).unwrap();
                assert!(child.wait().unwrap().success());
            }
            _ => unreachable!(),
        }
        let index = fixture.index();
        let head = fixture.head();
        assert!(
            execute_signed_commit(fixture.sandbox.as_ref(), &fixture.options(&server))
                .await
                .is_err(),
            "{change}"
        );
        assert_eq!(fixture.index(), index, "{change}");
        assert_eq!(fixture.head(), head);
        assert!(
            server.received_requests().await.unwrap().is_empty(),
            "{change}"
        );
    }
}

#[tokio::test]
async fn expected_head_rejection_and_inconclusive_mutation_never_advance_or_retry() {
    for inconclusive in [false, true] {
        let fixture = Fixture::new();
        let server = MockServer::start().await;
        fixture.head_mock(&server).await;
        let body = if inconclusive {
            json!({"data":{}})
        } else {
            json!({"errors":[{"message":"expected head mismatch fixture-host-token-never-in-sandbox"}]})
        };
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200).set_body_json(body))
            .expect(1)
            .mount(&server)
            .await;
        let index = fixture.index();
        let error = execute_signed_commit(fixture.sandbox.as_ref(), &fixture.options(&server))
            .await
            .unwrap_err()
            .to_string();
        assert!(!error.contains("fixture-host-token-never-in-sandbox"));
        assert!(error.contains("may already have published"), "{error}");
        assert_eq!(fixture.index(), index);
        assert_eq!(fixture.head(), fixture.old);
        assert!(
            !fixture
                .sandbox
                .calls
                .lock()
                .unwrap()
                .iter()
                .any(|c| c.args.iter().any(|a| a == "fetch"))
        );
        server.verify().await;
    }
}

#[tokio::test]
async fn refuses_redirects_without_forwarding_credentials() {
    let fixture = Fixture::new();
    let server = MockServer::start().await;
    let destination = MockServer::start().await;
    fixture.head_mock(&server).await;
    Mock::given(method("POST"))
        .respond_with(
            ResponseTemplate::new(307)
                .insert_header("location", format!("{}/stolen", destination.uri())),
        )
        .expect(1)
        .mount(&server)
        .await;
    let index = fixture.index();
    assert!(
        execute_signed_commit(fixture.sandbox.as_ref(), &fixture.options(&server))
            .await
            .is_err()
    );
    assert!(destination.received_requests().await.unwrap().is_empty());
    assert_eq!(fixture.index(), index);
    assert_eq!(fixture.head(), fixture.old);
    server.verify().await;
}

#[tokio::test]
async fn accepted_remote_commit_with_failed_fetch_reports_uncertainty_and_preserves_index() {
    let mut fixture = Fixture::new();
    Arc::get_mut(&mut fixture.sandbox).unwrap().wrong_fetch = true;
    let server = MockServer::start().await;
    fixture.head_mock(&server).await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200).set_body_json(
            json!({"data":{"createCommitOnBranch":{"commit":{"oid":fixture.accepted}}}}),
        ))
        .expect(1)
        .mount(&server)
        .await;
    let index = fixture.index();
    let error = execute_signed_commit(fixture.sandbox.as_ref(), &fixture.options(&server))
        .await
        .unwrap_err()
        .to_string();
    assert_eq!(error, PUBLISHED_WARNING);
    assert_eq!(fixture.index(), index);
    assert_eq!(fixture.head(), fixture.old);
    server.verify().await;
}

#[tokio::test]
async fn refuses_physical_worktree_or_git_metadata_outside_workspace() {
    let fixture = Fixture::new();
    let server = MockServer::start().await;
    let mut options = fixture.options(&server);
    options.working_directory = fixture._temporary.path().to_string_lossy().into_owned();
    assert!(
        execute_signed_commit(fixture.sandbox.as_ref(), &options)
            .await
            .unwrap_err()
            .to_string()
            .contains("outside")
    );
    let moved = fixture._temporary.path().join("outside-git-metadata");
    std::fs::rename(fixture.repo.join(".git"), &moved).unwrap();
    std::fs::write(
        fixture.repo.join(".git"),
        format!("gitdir: {}\n", moved.display()),
    )
    .unwrap();
    options.working_directory = fixture.repo.to_string_lossy().into_owned();
    assert!(
        execute_signed_commit(fixture.sandbox.as_ref(), &options)
            .await
            .unwrap_err()
            .to_string()
            .contains("metadata resolves outside")
    );
    assert!(server.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn creates_missing_branch_from_default_base_then_publishes_once() {
    let fixture = Fixture::new();
    let server = MockServer::start().await;
    git_local(
        &fixture.sandbox.remote,
        &["branch", "topic/new", &fixture.accepted],
    );
    let old = fixture.old.clone();
    let accepted = fixture.accepted.clone();
    Mock::given(method("GET"))
        .respond_with(move |request: &wiremock::Request| {
            let path = request.url.path();
            if path.ends_with("heads%2Ftopic%2Fnew") {
                ResponseTemplate::new(404)
            } else if path.ends_with("heads%2Fmain") {
                ResponseTemplate::new(200).set_body_json(json!({"object":{"sha":old}}))
            } else {
                assert_eq!(path, "/repos/acme/widgets");
                ResponseTemplate::new(200).set_body_json(json!({"default_branch":"main"}))
            }
        })
        .mount(&server)
        .await;
    let old = fixture.old.clone();
    Mock::given(method("POST"))
        .respond_with(move |request: &wiremock::Request| {
            let body: Value = serde_json::from_slice(&request.body).unwrap();
            if request.url.path().ends_with("/git/refs") {
                assert_eq!(body, json!({"ref":"refs/heads/topic/new","sha":old}));
                ResponseTemplate::new(201).set_body_json(json!({"ref":"refs/heads/topic/new"}))
            } else {
                assert_eq!(request.url.path(), "/graphql");
                assert_eq!(body["variables"]["input"]["expectedHeadOid"], old);
                ResponseTemplate::new(200).set_body_json(
                    json!({"data":{"createCommitOnBranch":{"commit":{"oid":accepted}}}}),
                )
            }
        })
        .mount(&server)
        .await;
    let mut options = fixture.options(&server);
    options.input.branch = "topic/new".into();
    execute_signed_commit(fixture.sandbox.as_ref(), &options)
        .await
        .unwrap();
    let requests = server.received_requests().await.unwrap();
    assert_eq!(requests.len(), 5);
    assert_eq!(fixture.head(), fixture.accepted);
}

#[tokio::test]
async fn private_publication_dispatches_once_without_touching_shared_git_metadata() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let fixture = Fixture::new();
    let server = MockServer::start().await;
    fixture.head_mock(&server).await;
    let accepted = fixture.accepted.clone();
    Mock::given(method("POST"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(
                json!({"data":{"createCommitOnBranch":{"commit":{"oid":accepted}}}}),
            ),
        )
        .expect(1)
        .mount(&server)
        .await;
    let dispatches = AtomicUsize::new(0);
    let index = fixture.index();
    let result = publish_private_snapshot(
        fixture.sandbox.as_ref(),
        &fixture.options(&server),
        || async {
            assert_eq!(dispatches.fetch_add(1, Ordering::SeqCst), 0);
            Ok(())
        },
    )
    .await
    .unwrap();
    assert_eq!(result, fixture.accepted);
    assert_eq!(fixture.head(), fixture.old);
    assert_eq!(fixture.index(), index);
    assert!(
        !fixture
            .sandbox
            .calls
            .lock()
            .unwrap()
            .iter()
            .any(|call| call.args.iter().any(|arg| arg == "fetch" || arg == "reset"))
    );
    assert_eq!(dispatches.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn private_publication_requires_durable_intent_before_any_remote_mutation() {
    let fixture = Fixture::new();
    let server = MockServer::start().await;
    fixture.head_mock(&server).await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(500))
        .expect(0)
        .mount(&server)
        .await;
    let index = fixture.index();
    let error = publish_private_snapshot(
        fixture.sandbox.as_ref(),
        &fixture.options(&server),
        || async { Err("publication dispatch could not be durably recorded".into()) },
    )
    .await
    .unwrap_err();
    assert!(error.to_string().contains("durably recorded"));
    assert_eq!(fixture.head(), fixture.old);
    assert_eq!(fixture.index(), index);
}

#[path = "signed_commit_tests/new_branch.rs"]
mod new_branch;
