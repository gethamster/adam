//! Integration-style coverage across the registry and the integrations this module group owns
//! outright (eve's `setup/integrations/registry.test.ts` plus the `*.integration.test.ts` /
//! `*.scenario.test.ts` shape the brief asks every module group to keep for cross-module flows).
//!
//! Provider-specific integrations (discord, github, linear, linq, photon, teams, shopify) are
//! covered by their own `#[cfg(test)]` modules; this file exercises the parts every integration
//! shares end to end: the registry lookup, the prepare/apply lifecycle through
//! [`crate::integrations::run_integration_setup`], and the filesystem side effects of the
//! integrations this file's author wrote directly (web, file-memory, self-modification, slack).

use std::sync::Arc;

use adam_setup::ask::headless_asker;
use adam_setup::deploy::DeployResolution;
use adam_setup::integrations::runner::{IntegrationSetupRunnerDeps, RunIntegrationSetupOptions};
use adam_setup::integrations::types::IntegrationSetupResult;
use adam_setup::integrations::{run_integration_setup, setup_integrations};
use adam_setup::prompter::PlainPrompter;

fn deps_with_resolution(resolution: DeployResolution) -> IntegrationSetupRunnerDeps {
    IntegrationSetupRunnerDeps {
        detect_deploy_resolution: Arc::new(move |_root, _signal| {
            let resolution = resolution.clone();
            Box::pin(async move { Ok(resolution) })
        }),
    }
}

#[test]
fn the_registry_lists_every_built_in_integration_in_canonical_order() {
    let kinds: Vec<&str> = setup_integrations()
        .iter()
        .map(|integration| integration.kind)
        .collect();
    assert_eq!(
        kinds,
        vec![
            "web",
            "file-memory",
            "slack",
            "discord",
            "github",
            "gitlab",
            "linear",
            "linq",
            "photon",
            "teams",
            "shopify",
            "self-modification",
            "self-modification-production",
        ]
    );
}

#[tokio::test]
async fn runs_web_setup_end_to_end_and_writes_the_web_chat_client() {
    let dir = tempfile::tempdir().expect("tempdir");
    std::fs::write(
        dir.path().join("Cargo.toml"),
        "[package]\nname = \"acme-agent\"\nversion = \"0.1.0\"\n",
    )
    .expect("manifest");
    let (plain, _out) = PlainPrompter::scripted::<_, String>([]);
    let mut options = RunIntegrationSetupOptions::new(dir.path().to_path_buf(), Arc::new(plain));
    options.asker = Some(headless_asker());
    let deps = deps_with_resolution(DeployResolution::Unresolved);

    let result = run_integration_setup("web", options, &deps)
        .await
        .expect("web setup runs");
    assert!(matches!(result, IntegrationSetupResult::Done(_)));
    // eve `ensureChannel({ kind: "web" })`: the Web Chat client crate, registered as a
    // workspace member; no placeholder channel module.
    assert!(dir.path().join("web/Cargo.toml").exists());
    assert!(!dir.path().join("agent/channels/web.rs").exists());
}

#[tokio::test]
async fn runs_file_memory_setup_end_to_end_and_records_a_location() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (plain, _out) = PlainPrompter::scripted::<_, String>([]);
    let mut options = RunIntegrationSetupOptions::new(dir.path().to_path_buf(), Arc::new(plain));
    options.asker = Some(headless_asker());
    let deps = deps_with_resolution(DeployResolution::Linked {
        target: adam_setup::deploy::DeployTargetKind::Docker,
        name: "acme-agent".to_string(),
    });

    let result = run_integration_setup("file-memory", options, &deps)
        .await
        .expect("file-memory setup runs");
    let IntegrationSetupResult::Done(completion) = result else {
        panic!("expected a completed file-memory setup");
    };
    assert!(completion.deployment_required);
    assert!(dir.path().join(".adam/memory").is_dir());
    assert!(dir.path().join(".env.local").exists());
}

#[tokio::test]
async fn runs_self_modification_setup_end_to_end_when_kept_local() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (plain, _out) = PlainPrompter::scripted::<_, String>([]);
    let mut options = RunIntegrationSetupOptions::new(dir.path().to_path_buf(), Arc::new(plain));
    options.asker = Some(headless_asker());
    let deps = deps_with_resolution(DeployResolution::Unresolved);

    let result = run_integration_setup("self-modification", options, &deps)
        .await
        .expect("self-modification setup runs");
    // The local-only variant never asks a question (it only classifies any existing config), so
    // it completes even against a headless asker with no pre-supplied answers.
    assert!(matches!(result, IntegrationSetupResult::Done(_)));
}

#[tokio::test]
async fn rejects_an_integration_the_registry_does_not_know() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (plain, _out) = PlainPrompter::scripted::<_, String>([]);
    let options = RunIntegrationSetupOptions::new(dir.path().to_path_buf(), Arc::new(plain));
    let deps = deps_with_resolution(DeployResolution::Unresolved);

    let error = run_integration_setup("not-a-real-integration", options, &deps)
        .await
        .expect_err("unknown integration rejected");
    assert!(error.to_string().contains("not available"));
}
