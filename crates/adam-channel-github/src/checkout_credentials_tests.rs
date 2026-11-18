use super::*;
use pretty_assertions::assert_eq;

const TOKEN: &str = "ghs_checkout_fixture_secret";

fn input(calls: Arc<AtomicUsize>) -> GitHubCheckoutInput {
    GitHubCheckoutInput {
        credentials: Some(GitHubChannelCredentials {
            installation_token: Some(crate::auth::GitHubInstallationToken::lazy(move || {
                calls.fetch_add(1, Ordering::SeqCst);
                async { Ok(TOKEN.into()) }
            })),
            ..Default::default()
        }),
        owner: Some("acme".into()),
        repo: Some("widgets".into()),
        installation_id: Some(55),
        head_sha: Some("a".repeat(40)),
        ..Default::default()
    }
}

fn command_result(options: &SandboxRunOptions) -> SandboxCommandResult {
    let command = command_text(options);
    if command.contains("git rev-parse HEAD 2>/dev/null") {
        SandboxCommandResult {
            exit_code: 128,
            stdout: String::new(),
            stderr: String::new(),
        }
    } else {
        SandboxCommandResult {
            exit_code: 0,
            stdout: if command.contains("git rev-parse HEAD") {
                "a".repeat(40)
            } else {
                String::new()
            },
            stderr: String::new(),
        }
    }
}

#[tokio::test]
async fn unknown_legacy_authority_is_critical_before_even_a_noop_probe() {
    let calls = Arc::new(AtomicUsize::new(0));
    let sandbox = mock_sandbox(|_| panic!("unattested boundary must not execute a probe"));
    let typed: Arc<dyn SandboxSession> = sandbox.clone();
    let error = checkout_github_repository(&typed, input(calls.clone()))
        .await
        .unwrap_err();
    assert!(
        error
            .downcast_ref::<adam_channel::ChannelBoundaryError>()
            .is_some()
    );
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert!(sandbox.options_log.lock().is_empty());
    assert!(sandbox.overlays.lock().is_empty());
    assert!(sandbox.network_policy_updates.lock().is_empty());
}

#[tokio::test]
async fn isolated_fast_path_needs_no_token_or_overlay_after_a_clean_boundary_attestation() {
    let calls = Arc::new(AtomicUsize::new(0));
    let sandbox = mock_sandbox(|_| SandboxCommandResult {
        exit_code: 0,
        stdout: "a".repeat(40),
        stderr: String::new(),
    });
    sandbox.conditional.store(false, Ordering::SeqCst);
    sandbox.ephemeral.store(false, Ordering::SeqCst);
    *sandbox.uid.lock() = None;
    let typed: Arc<dyn SandboxSession> = sandbox.clone();
    // The private helper represents a future host-attested clean boundary. The public entry
    // remains unavailable until that capability actually exists.
    let result = checkout_attested_fixture(&typed, input(calls.clone()))
        .await
        .unwrap();
    assert_eq!(result.sha, "a".repeat(40));
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert_eq!(sandbox.options_log.lock().len(), 1);
    assert!(sandbox.overlays.lock().is_empty());
}

#[tokio::test]
async fn missing_overlay_support_or_nonroot_attestation_precedes_metadata_and_minting() {
    let server = MockServer::start().await;
    for (conditional, ephemeral, uid) in [
        (false, true, Some(1000)),
        (true, false, Some(1000)),
        (true, true, None),
        (true, true, Some(0)),
    ] {
        let calls = Arc::new(AtomicUsize::new(0));
        let sandbox = mock_sandbox(command_result);
        sandbox.conditional.store(conditional, Ordering::SeqCst);
        sandbox.ephemeral.store(ephemeral, Ordering::SeqCst);
        *sandbox.uid.lock() = uid;
        let typed: Arc<dyn SandboxSession> = sandbox.clone();
        let mut input = input(calls.clone());
        input.api = Some(crate::api::GitHubApiOptions {
            api_base_url: Some(server.uri()),
            ..Default::default()
        });
        input.head_sha = None;
        input.pull_request_number = Some(7);
        assert!(checkout_attested_fixture(&typed, input).await.is_err());
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        assert!(sandbox.overlays.lock().is_empty());
        assert!(sandbox.options_log.lock().is_empty());
    }
    assert!(server.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn uncertain_overlay_install_still_cleans_without_executing_checkout() {
    let calls = Arc::new(AtomicUsize::new(0));
    let sandbox = mock_sandbox(command_result);
    sandbox.install_error.store(true, Ordering::SeqCst);
    let typed: Arc<dyn SandboxSession> = sandbox.clone();
    let error = checkout_attested_fixture(&typed, input(calls.clone()))
        .await
        .unwrap_err();
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert!(!error.to_string().contains("ghs_checkout"));
    assert_eq!(sandbox.overlays.lock().len(), 1);
    assert_eq!(sandbox.removals.lock().len(), 1);
    assert!(sandbox.active_overlays.lock().is_empty());
    assert!(
        !sandbox
            .command_log
            .lock()
            .iter()
            .any(|line| line.contains("git fetch"))
    );
    assert!(sandbox.network_policy_updates.lock().is_empty());
}

#[tokio::test]
async fn command_failure_is_redacted_and_releases_the_exact_checkout_overlay() {
    let sandbox = mock_sandbox(|options| {
        if command_text(options).contains("git fetch") {
            let placeholder = options
                .env
                .values()
                .find(|value| value.starts_with("Authorization: Basic "))
                .unwrap();
            let encoded = base64::Engine::encode(
                &base64::engine::general_purpose::STANDARD,
                format!("x-access-token:{TOKEN}"),
            );
            SandboxCommandResult {
                exit_code: 128,
                stdout: format!("{TOKEN} Basic {encoded}"),
                stderr: placeholder.clone(),
            }
        } else {
            command_result(options)
        }
    });
    let typed: Arc<dyn SandboxSession> = sandbox.clone();
    let error = checkout_attested_fixture(&typed, input(Arc::new(AtomicUsize::new(0))))
        .await
        .unwrap_err();
    let text = error.to_string();
    assert!(text.contains("Verify the GitHub App installation has access"));
    assert!(!text.contains(TOKEN));
    assert!(!text.contains(&base64::Engine::encode(
        &base64::engine::general_purpose::STANDARD,
        format!("x-access-token:{TOKEN}")
    )));
    assert!(!text.contains("adam-checkout-"));
    assert!(text.contains("[redacted]"));
    assert_eq!(sandbox.removals.lock().len(), 1);
    assert!(sandbox.active_overlays.lock().is_empty());
    assert!(sandbox.network_policy_updates.lock().is_empty());
}

#[tokio::test]
async fn revocation_failure_is_a_safe_critical_boundary_error() {
    let sandbox = mock_sandbox(command_result);
    sandbox.removal_error.store(true, Ordering::SeqCst);
    let typed: Arc<dyn SandboxSession> = sandbox.clone();
    let error = checkout_attested_fixture(&typed, input(Arc::new(AtomicUsize::new(0))))
        .await
        .unwrap_err();
    assert!(
        error
            .downcast_ref::<adam_channel::ChannelBoundaryError>()
            .is_some()
    );
    assert_eq!(
        error.to_string(),
        "GitHub credential cleanup could not be confirmed."
    );
    assert!(!error.to_string().contains("ghs_checkout"));
    assert_eq!(sandbox.active_overlays.lock().len(), 1);
    assert!(sandbox.network_policy_updates.lock().is_empty());
}

#[tokio::test]
async fn cleanup_keeps_an_independent_rule_and_a_known_successor_lease() {
    use adam_definitions::sandbox::SandboxCredentialOverlay;
    let active = Arc::new(Mutex::new(BTreeMap::from([(
        "other.consumer".into(),
        SandboxCredentialOverlay {
            owner: "other.consumer".into(),
            lease_id: "other".into(),
            rules: BTreeMap::new(),
        },
    )])));
    active.lock().insert(
        "adam.github.commands".into(),
        SandboxCredentialOverlay {
            owner: "adam.github.commands".into(),
            lease_id: "independent-gh-command".into(),
            rules: BTreeMap::new(),
        },
    );
    let successor = active.clone();
    let mut sandbox = mock_sandbox(move |options| {
        if command_text(options).contains("git fetch") {
            successor.lock().insert(
                GITHUB_CREDENTIAL_OVERLAY_OWNER.into(),
                SandboxCredentialOverlay {
                    owner: GITHUB_CREDENTIAL_OVERLAY_OWNER.into(),
                    lease_id: "successor".into(),
                    rules: BTreeMap::new(),
                },
            );
        }
        command_result(options)
    });
    Arc::get_mut(&mut sandbox).unwrap().active_overlays = active.clone();
    let typed: Arc<dyn SandboxSession> = sandbox.clone();
    checkout_attested_fixture(&typed, input(Arc::new(AtomicUsize::new(0))))
        .await
        .unwrap();
    assert_eq!(
        active.lock()[GITHUB_CREDENTIAL_OVERLAY_OWNER].lease_id,
        "successor"
    );
    assert_eq!(active.lock()["other.consumer"].lease_id, "other");
    assert_eq!(
        active.lock()["adam.github.commands"].lease_id,
        "independent-gh-command"
    );
    assert_ne!(sandbox.removals.lock()[0].1, "successor");
    assert!(sandbox.network_policy_updates.lock().is_empty());
}

#[cfg(unix)]
#[tokio::test]
async fn fixed_probe_does_not_source_a_model_controlled_bash_env() {
    let root = tempfile::tempdir().unwrap();
    let sentinel = root.path().join("sourced-profile");
    let profile = root.path().join("profile.sh");
    std::fs::write(
        &profile,
        format!(
            "printf compromised > {}",
            shell_quote(&sentinel.display().to_string())
        ),
    )
    .unwrap();
    let options = credentials::probe_options("printf safe".into());
    let output = tokio::process::Command::new(&options.cmd)
        .args(&options.args)
        .env("BASH_ENV", profile)
        .envs(&options.env)
        .output()
        .await
        .unwrap();
    assert!(output.status.success());
    assert_eq!(output.stdout, b"safe");
    assert!(!sentinel.exists());
}
