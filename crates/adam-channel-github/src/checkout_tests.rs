use super::*;
use crate::auth::{
    SeedGitHubInstallationTokenInput, clear_github_installation_token_cache,
    seed_github_installation_token_for_tests,
};
use adam_definitions::sandbox::{
    SandboxCommandResult, SandboxCredentialOverlay, SandboxNetworkPolicy, SandboxProcess,
    SandboxReadTextFileOptions, SandboxRemovePathOptions, SandboxRunOptions,
};
use adam_definitions::{BoxFuture, BoxStream};
use bytes::Bytes;
use parking_lot::Mutex;
use pretty_assertions::assert_eq;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

async fn checkout_attested_fixture(
    sandbox: &Arc<dyn SandboxSession>,
    input: GitHubCheckoutInput,
) -> Result<GitHubCheckout, BoxError> {
    checkout_after_credential_boundary(sandbox, input, "/test-owned-private-control").await
}

fn command_text(options: &SandboxRunOptions) -> &str {
    if options.cmd == "/bin/bash"
        && (options.args[..options.args.len().saturating_sub(1)] == ["--noprofile", "--norc", "-c"]
            || options.args[..options.args.len().saturating_sub(1)]
                == ["--noprofile", "--norc", "-p", "-c"])
    {
        options.args.last().expect("fixed Bash script")
    } else {
        options.shell_command().unwrap_or_default()
    }
}

type RunHandler = Arc<dyn Fn(&SandboxRunOptions) -> SandboxCommandResult + Send + Sync>;

struct MockSandbox {
    run_handler: RunHandler,
    command_log: Mutex<Vec<String>>,
    options_log: Mutex<Vec<SandboxRunOptions>>,
    overlays: Mutex<Vec<SandboxCredentialOverlay>>,
    removals: Mutex<Vec<(String, String)>>,
    active_overlays: Arc<Mutex<BTreeMap<String, SandboxCredentialOverlay>>>,
    conditional: AtomicBool,
    ephemeral: AtomicBool,
    uid: Mutex<Option<u32>>,
    install_error: AtomicBool,
    removal_error: AtomicBool,
    network_policy_updates: Mutex<Vec<SandboxNetworkPolicy>>,
}

impl SandboxSession for MockSandbox {
    fn id(&self) -> &str {
        "mock"
    }
    fn resolve_path(&self, path: &str) -> String {
        path.to_string()
    }
    fn run(
        &self,
        options: SandboxRunOptions,
    ) -> BoxFuture<'_, Result<SandboxCommandResult, BoxError>> {
        Box::pin(async move {
            let command = command_text(&options).to_string();
            self.options_log.lock().push(options.clone());
            self.command_log.lock().push(command);
            Ok((self.run_handler)(&options))
        })
    }
    fn spawn(
        &self,
        _options: SandboxRunOptions,
    ) -> BoxFuture<'_, Result<Box<dyn SandboxProcess>, BoxError>> {
        Box::pin(async { Err("not supported".into()) })
    }
    fn read_file(
        &self,
        _path: &str,
    ) -> BoxFuture<'_, Result<Option<BoxStream<'static, Result<Bytes, BoxError>>>, BoxError>> {
        Box::pin(async { Ok(None) })
    }
    fn read_binary_file(&self, _path: &str) -> BoxFuture<'_, Result<Option<Bytes>, BoxError>> {
        Box::pin(async { Ok(None) })
    }
    fn read_text_file(
        &self,
        _options: SandboxReadTextFileOptions,
    ) -> BoxFuture<'_, Result<Option<String>, BoxError>> {
        Box::pin(async { Ok(None) })
    }
    fn write_file(
        &self,
        _path: &str,
        _data: BoxStream<'static, Result<Bytes, BoxError>>,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async { Ok(()) })
    }
    fn write_binary_file(&self, _path: &str, _data: Bytes) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async { Ok(()) })
    }
    fn write_text_file(&self, _path: &str, _text: String) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async { Ok(()) })
    }
    fn remove_path(
        &self,
        _options: SandboxRemovePathOptions,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async { Ok(()) })
    }
    fn supports_conditional_header_transforms(&self) -> bool {
        self.conditional.load(Ordering::SeqCst)
    }
    fn supports_ephemeral_credential_overlays(&self) -> bool {
        self.ephemeral.load(Ordering::SeqCst)
    }
    fn command_uid(&self) -> BoxFuture<'_, Result<Option<u32>, BoxError>> {
        let value = *self.uid.lock();
        Box::pin(async move { Ok(value) })
    }
    fn install_credential_overlay(
        &self,
        overlay: SandboxCredentialOverlay,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
        self.overlays.lock().push(overlay.clone());
        self.active_overlays
            .lock()
            .insert(overlay.owner.clone(), overlay);
        let failed = self.install_error.load(Ordering::SeqCst);
        Box::pin(async move {
            if failed {
                Err("backend install error with ghs_checkout".into())
            } else {
                Ok(())
            }
        })
    }
    fn remove_credential_overlay(
        &self,
        owner: String,
        lease: String,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
        self.removals.lock().push((owner.clone(), lease.clone()));
        let failed = self.removal_error.load(Ordering::SeqCst);
        if !failed {
            let mut active = self.active_overlays.lock();
            if active
                .get(&owner)
                .is_some_and(|overlay| overlay.lease_id == lease)
            {
                active.remove(&owner);
            }
        }
        Box::pin(async move {
            if failed {
                Err("backend cleanup error with ghs_checkout".into())
            } else {
                Ok(())
            }
        })
    }
    fn set_network_policy(
        &self,
        policy: SandboxNetworkPolicy,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
        self.network_policy_updates.lock().push(policy);
        Box::pin(async { Ok(()) })
    }
}

fn mock_sandbox(
    run_handler: impl Fn(&SandboxRunOptions) -> SandboxCommandResult + Send + Sync + 'static,
) -> Arc<MockSandbox> {
    Arc::new(MockSandbox {
        run_handler: Arc::new(run_handler),
        command_log: Mutex::new(Vec::new()),
        options_log: Mutex::new(Vec::new()),
        overlays: Mutex::new(Vec::new()),
        removals: Mutex::new(Vec::new()),
        active_overlays: Arc::new(Mutex::new(BTreeMap::new())),
        conditional: AtomicBool::new(true),
        ephemeral: AtomicBool::new(true),
        uid: Mutex::new(Some(1000)),
        install_error: AtomicBool::new(false),
        removal_error: AtomicBool::new(false),
        network_policy_updates: Mutex::new(Vec::new()),
    })
}

async fn seed_tokens() {
    clear_github_installation_token_cache();
    seed_github_installation_token_for_tests(SeedGitHubInstallationTokenInput {
        api_base_url: Some("https://api.github.com"),
        app_id: None,
        installation_id: 55,
        token: "ghs_checkout",
        clock: None,
    });
}

fn test_credentials() -> GitHubChannelCredentials {
    GitHubChannelCredentials {
        app_id: Some(crate::auth::GitHubAppId::value("test-app")),
        ..Default::default()
    }
}

#[tokio::test]
async fn fetches_and_checks_out_a_shallow_commit_brokering_the_token_at_the_firewall() {
    let _guard = crate::auth::installation_token_test_lock().await;
    seed_tokens().await;
    let head_sha = "a".repeat(40);
    let base_sha = "b".repeat(40);
    let head_sha_clone = head_sha.clone();
    let sandbox = mock_sandbox(move |options| {
        let command = command_text(options);
        if command.contains("git rev-parse HEAD 2>/dev/null") {
            SandboxCommandResult {
                exit_code: 128,
                stderr: String::new(),
                stdout: String::new(),
            }
        } else if command.contains("git rev-parse HEAD") {
            SandboxCommandResult {
                exit_code: 0,
                stderr: String::new(),
                stdout: format!("{head_sha_clone}\n"),
            }
        } else {
            SandboxCommandResult {
                exit_code: 0,
                stderr: String::new(),
                stdout: String::new(),
            }
        }
    });
    let sandbox_dyn: Arc<dyn SandboxSession> = sandbox.clone();

    let checkout = checkout_attested_fixture(
        &sandbox_dyn,
        GitHubCheckoutInput {
            base_ref: Some("main".to_string()),
            base_sha: Some(base_sha.clone()),
            credentials: Some(test_credentials()),
            head_sha: Some(head_sha.clone()),
            include_base: true,
            installation_id: Some(55),
            owner: Some("vercel".to_string()),
            repo: Some("eve".to_string()),
            ..Default::default()
        },
    )
    .await
    .unwrap();

    assert_eq!(
        checkout,
        GitHubCheckout {
            base_ref: Some("main".to_string()),
            path: "/workspace".to_string(),
            r#ref: head_sha.clone(),
            sha: head_sha.clone(),
        }
    );
    let log = sandbox.command_log.lock().clone();
    assert!(log.contains(&format!(
        "cd '/workspace' && /usr/bin/git fetch --depth 1 origin '{head_sha}'"
    )));
    assert!(log.contains(&format!(
        "cd '/workspace' && /usr/bin/git checkout --detach '{head_sha}'"
    )));
    assert!(log.contains(&format!(
        "cd '/workspace' && /usr/bin/git fetch --depth 1 origin '{base_sha}'"
    )));
    assert!(log.contains(
        &"cd '/workspace' && /usr/bin/git remote add origin 'https://github.com/vercel/eve.git'".to_string()
    ));
    assert!(
        !log.iter()
            .any(|command| command.contains("git remote set-url"))
    );
    assert!(!log.iter().any(|command| command.contains("ghs_checkout")));

    assert!(sandbox.network_policy_updates.lock().is_empty());
    let overlays = sandbox.overlays.lock();
    assert_eq!(overlays.len(), 1);
    let overlay = &overlays[0];
    assert_eq!(overlay.owner, GITHUB_CREDENTIAL_OVERLAY_OWNER);
    assert!(overlay.rules.contains_key("github.com"));
    assert!(overlay.rules.contains_key("codeload.github.com"));
    assert!(!overlay.rules.contains_key("*"));
    assert_eq!(
        *sandbox.removals.lock(),
        vec![(overlay.owner.clone(), overlay.lease_id.clone())]
    );
    assert!(sandbox.active_overlays.lock().is_empty());
    let options = sandbox.options_log.lock();
    for options in options
        .iter()
        .filter(|o| o.cmd == "/bin/bash" && o.env.contains_key("GIT_CONFIG_COUNT"))
    {
        let count: usize = options.env["GIT_CONFIG_COUNT"].parse().unwrap();
        let config: Vec<_> = (0..count)
            .map(|index| {
                (
                    options.env[&format!("GIT_CONFIG_KEY_{index}")].as_str(),
                    options.env[&format!("GIT_CONFIG_VALUE_{index}")].as_str(),
                )
            })
            .collect();
        assert!(config.contains(&("core.hooksPath", "/dev/null")));
        assert!(config.contains(&("core.fsmonitor", "false")));
        assert!(config.contains(&("credential.helper", "")));
        assert!(config.contains(&("protocol.allow", "never")));
        assert!(config.contains(&("protocol.https.allow", "always")));
        if command_text(options).contains("git fetch") {
            let header = config
                .iter()
                .rev()
                .find(|(key, _)| *key == "http.https://github.com/.extraheader")
                .unwrap()
                .1;
            let expected = serde_json::to_value(&overlay.rules["github.com"][0]).unwrap();
            assert_eq!(
                expected["match"]["headers"][0]["value"]["exact"],
                header.strip_prefix("Authorization: ").unwrap()
            );
            assert!(header.starts_with("Authorization: Basic "));
        }
        assert_eq!(options.args[..3], ["--noprofile", "--norc", "-c"]);
        assert_eq!(
            options.env.get("BASH_ENV").map(String::as_str),
            Some("/dev/null")
        );
        assert_eq!(
            options.env.get("ENV").map(String::as_str),
            Some("/dev/null")
        );
        assert_eq!(
            options.env.get("PATH").map(String::as_str),
            Some("/usr/bin:/bin")
        );
        assert!(!format!("{options:?}").contains("ghs_checkout"));
    }
}

#[tokio::test]
async fn skips_fetch_when_the_workspace_is_already_at_the_target_commit() {
    let _guard = crate::auth::installation_token_test_lock().await;
    seed_tokens().await;
    let head_sha = "a".repeat(40);
    let head_sha_clone = head_sha.clone();
    let sandbox = mock_sandbox(move |options| {
        let command = command_text(options);
        if command.contains("git rev-parse HEAD 2>/dev/null") {
            SandboxCommandResult {
                exit_code: 0,
                stderr: String::new(),
                stdout: format!("{head_sha_clone}\n"),
            }
        } else {
            SandboxCommandResult {
                exit_code: 0,
                stderr: String::new(),
                stdout: String::new(),
            }
        }
    });
    let sandbox_dyn: Arc<dyn SandboxSession> = sandbox.clone();

    let checkout = checkout_attested_fixture(
        &sandbox_dyn,
        GitHubCheckoutInput {
            base_ref: Some("main".to_string()),
            credentials: Some(test_credentials()),
            head_sha: Some(head_sha.clone()),
            include_base: true,
            installation_id: Some(55),
            owner: Some("vercel".to_string()),
            repo: Some("eve".to_string()),
            ..Default::default()
        },
    )
    .await
    .unwrap();

    assert_eq!(
        checkout,
        GitHubCheckout {
            base_ref: Some("main".to_string()),
            path: "/workspace".to_string(),
            r#ref: head_sha.clone(),
            sha: head_sha,
        }
    );
    assert!(
        !sandbox
            .command_log
            .lock()
            .iter()
            .any(|c| c.contains("git fetch"))
    );
    assert!(sandbox.network_policy_updates.lock().is_empty());
}

#[tokio::test]
async fn falls_back_to_refs_pull_when_pr_metadata_lacks_a_head_sha() {
    let _guard = crate::auth::installation_token_test_lock().await;
    seed_tokens().await;
    let server = MockServer::start().await;
    seed_github_installation_token_for_tests(SeedGitHubInstallationTokenInput {
        api_base_url: Some(&server.uri()),
        app_id: Some("test-app"),
        installation_id: 55,
        token: "ghs_checkout",
        clock: None,
    });
    Mock::given(method("GET"))
            .and(path("/repos/vercel/eve/pulls/7"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "base": { "ref": "main", "repo": { "default_branch": "main", "full_name": "vercel/eve" }, "sha": "b".repeat(40) },
                "head": { "ref": "feature", "repo": { "full_name": "octocat/eve" }, "sha": null },
                "number": 7,
                "title": "Checkout",
            })))
            .expect(1)
            .mount(&server)
            .await;
    let resolved_sha = "c".repeat(40);
    let resolved_sha_clone = resolved_sha.clone();
    let sandbox = mock_sandbox(move |options| {
        let command = command_text(options);
        if command.contains("git rev-parse HEAD") {
            SandboxCommandResult {
                exit_code: 0,
                stderr: String::new(),
                stdout: format!("{resolved_sha_clone}\n"),
            }
        } else {
            SandboxCommandResult {
                exit_code: 0,
                stderr: String::new(),
                stdout: String::new(),
            }
        }
    });
    let sandbox_dyn: Arc<dyn SandboxSession> = sandbox.clone();

    let checkout = checkout_attested_fixture(
        &sandbox_dyn,
        GitHubCheckoutInput {
            api: Some(crate::api::GitHubApiOptions {
                api_base_url: Some(server.uri()),
                ..Default::default()
            }),
            credentials: Some(test_credentials()),
            installation_id: Some(55),
            owner: Some("vercel".to_string()),
            pull_request_number: Some(7),
            repo: Some("eve".to_string()),
            ..Default::default()
        },
    )
    .await
    .unwrap();

    assert_eq!(checkout.r#ref, "refs/pull/7/head");
    let log = sandbox.command_log.lock().clone();
    assert!(log.contains(
        &"cd '/workspace' && /usr/bin/git fetch --depth 1 origin 'refs/pull/7/head'".to_string()
    ));
}

#[tokio::test]
async fn surfaces_fetch_failures_with_an_installation_access_hint() {
    let _guard = crate::auth::installation_token_test_lock().await;
    seed_tokens().await;
    let sandbox = mock_sandbox(|options| {
        let command = command_text(options);
        if command.contains("git fetch") {
            SandboxCommandResult {
                exit_code: 128,
                stderr: "fatal: could not read from remote repository".to_string(),
                stdout: String::new(),
            }
        } else {
            SandboxCommandResult {
                exit_code: 0,
                stderr: String::new(),
                stdout: String::new(),
            }
        }
    });
    let sandbox_dyn: Arc<dyn SandboxSession> = sandbox;

    let error = checkout_attested_fixture(
        &sandbox_dyn,
        GitHubCheckoutInput {
            credentials: Some(test_credentials()),
            head_sha: Some("e".repeat(40)),
            installation_id: Some(55),
            owner: Some("vercel".to_string()),
            repo: Some("eve".to_string()),
            ..Default::default()
        },
    )
    .await
    .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("Verify the GitHub App installation has access to this repository")
    );
}

#[test]
fn shell_quote_escapes_embedded_single_quotes() {
    assert_eq!(shell_quote("it's"), "'it'\\''s'");
}

#[test]
fn is_full_git_sha_requires_forty_hex_characters() {
    assert!(is_full_git_sha(&"a".repeat(40)));
    assert!(!is_full_git_sha("abc123"));
}

#[path = "checkout_credentials_tests.rs"]
mod credential_tests;
