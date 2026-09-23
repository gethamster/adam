//! End-to-end scaffold tier tests (eve
//! `setup/scaffold/index.integration.test.ts`).
//!
//! eve's integration suite is dominated by Next.js/pnpm-specific scenarios
//! (Vercel Services config, competing `next.config` files, npm dist-tag
//! decoration, sign-in-with-vercel auth, ancestor pnpm/npm/yarn/bun workspace
//! variants) that have no adam equivalent — see `crates/adam-setup/src/
//! scaffold/update/channels.rs` and `create/web_template.rs`'s doc comments
//! for what replaced them. This file ports the scenarios that still apply to
//! adam's cargo-crate scaffold: normalizing a Slack connector slug end to
//! end, writing and skipping a Slack channel, writing the Web Chat client and
//! registering it as a workspace member, scaffolding a base project (plain
//! and workspace-member, byok and gateway), scaffolding an extension project,
//! adding an agent to an existing crate, and overwrite-tracking for an
//! in-place scaffold. Behavior specific to a single module (glob matching,
//! version-token resolution, manifest patching in isolation, ...) is already
//! covered by that module's own `#[cfg(test)]` unit tests and is not
//! duplicated here.

use adam_setup::scaffold::{
    self, AddAgentToProjectOptions, ChannelMutationAction, ChannelMutationResult,
    ConnectionMutationAction, EnsureChannelOptions, EnsureConnectionOptions,
    ScaffoldBaseProjectOptions, ScaffoldExtensionProjectOptions, SlackChannelRenderInput,
    SlackCredentials,
};
use adam_setup::state::ChannelKind;

fn fake_slack_render(_input: &SlackChannelRenderInput) -> adam_setup::SetupResult<String> {
    Ok("adam::channel! {\n    app_id: \"placeholder\",\n}\n".to_string())
}

fn fake_connection_render(
    input: &scaffold::update::connections::ConnectionRenderInput<'_>,
) -> adam_setup::SetupResult<String> {
    Ok(format!(
        "adam::connection! {{\n    // {}\n}}\n",
        input.description
    ))
}

#[test]
fn normalizes_a_slack_connector_slug_end_to_end() {
    assert_eq!(
        scaffold::normalize_slack_connector_slug("@acme/My Cool Agent!!"),
        "my-cool-agent"
    );
}

#[tokio::test]
async fn scaffolds_a_base_project_then_adds_a_slack_channel() {
    let dir = tempfile::tempdir().expect("tempdir");
    let project_root = scaffold::scaffold_base_project(ScaffoldBaseProjectOptions {
        project_name: "my-agent",
        model: "anthropic/claude-sonnet-5",
        reasoning: None,
        target_directory: Some(dir.path()),
        overwrite_existing: false,
        on_overwrite_file: None,
        adam_version: Some("1.0.0"),
        adam_path: None,
        workspace_probe_directory: None,
        workspace_root_mutations: None,
        byok_provider: false,
        with_web_chat: false,
    })
    .await
    .expect("scaffold base project");

    let result = scaffold::ensure_channel(EnsureChannelOptions {
        project_root: &project_root,
        environment_root: None,
        kind: ChannelKind::Slack,
        workspace_probe_directory: None,
        force: false,
        slack_credentials: SlackCredentials::OauthBroker,
        slack_connector_slug: None,
        adam_version: Some("1.0.0"),
        skip_dependency_mutation: false,
        render_slack_channel: fake_slack_render,
    })
    .await
    .expect("ensure slack channel");
    let ChannelMutationResult::Slack(result) = result else {
        panic!("expected a Slack result");
    };
    assert_eq!(result.action, ChannelMutationAction::Created);
    assert_eq!(result.slack_connector_slug, "my-agent");
    assert!(project_root.join("agent/channels/slack.rs").exists());

    // Re-running without force leaves the authored channel alone.
    let skipped = scaffold::ensure_channel(EnsureChannelOptions {
        project_root: &project_root,
        environment_root: None,
        kind: ChannelKind::Slack,
        workspace_probe_directory: None,
        force: false,
        slack_credentials: SlackCredentials::OauthBroker,
        slack_connector_slug: None,
        adam_version: Some("1.0.0"),
        skip_dependency_mutation: false,
        render_slack_channel: fake_slack_render,
    })
    .await
    .expect("re-run");
    let ChannelMutationResult::Slack(skipped) = skipped else {
        panic!("expected a Slack result");
    };
    assert_eq!(skipped.action, ChannelMutationAction::Skipped);
}

#[tokio::test]
async fn scaffolds_a_base_project_then_adds_web_chat_as_a_workspace_member() {
    let dir = tempfile::tempdir().expect("tempdir");
    let project_root = scaffold::scaffold_base_project(ScaffoldBaseProjectOptions {
        project_name: "my-agent",
        model: "anthropic/claude-sonnet-5",
        reasoning: None,
        target_directory: Some(dir.path()),
        overwrite_existing: false,
        on_overwrite_file: None,
        adam_version: Some("1.0.0"),
        adam_path: None,
        workspace_probe_directory: None,
        workspace_root_mutations: None,
        byok_provider: false,
        with_web_chat: false,
    })
    .await
    .expect("scaffold base project");
    assert!(!project_root.join("web").exists());

    let result = scaffold::ensure_channel(EnsureChannelOptions {
        project_root: &project_root,
        environment_root: None,
        kind: ChannelKind::Adam,
        workspace_probe_directory: None,
        force: false,
        slack_credentials: SlackCredentials::OauthBroker,
        slack_connector_slug: None,
        adam_version: Some("1.0.0"),
        skip_dependency_mutation: false,
        render_slack_channel: fake_slack_render,
    })
    .await
    .expect("ensure web chat");
    let ChannelMutationResult::Adam(result) = result else {
        panic!("expected an Adam (web chat) result");
    };
    assert_eq!(result.action, ChannelMutationAction::Created);
    assert!(project_root.join("web/Cargo.toml").exists());
    assert!(project_root.join("web/src/lib.rs").exists());
    let root_manifest = std::fs::read_to_string(project_root.join("Cargo.toml")).expect("read");
    assert!(root_manifest.contains("[workspace]"));
    assert!(root_manifest.contains("\"web\""));
    // No scaffolded agent/channels/eve.rs: the framework already defaults
    // `channels/eve` (`crates/adam/src/channels.rs`), unlike eve's own web
    // channel which always needs an authored file.
    assert!(!project_root.join("agent/channels/eve.rs").exists());
}

#[tokio::test]
async fn scaffolds_a_base_project_then_adds_a_curated_connection() {
    let dir = tempfile::tempdir().expect("tempdir");
    let project_root = scaffold::scaffold_base_project(ScaffoldBaseProjectOptions {
        project_name: "my-agent",
        model: "anthropic/claude-sonnet-5",
        reasoning: None,
        target_directory: Some(dir.path()),
        overwrite_existing: false,
        on_overwrite_file: None,
        adam_version: Some("1.0.0"),
        adam_path: None,
        workspace_probe_directory: None,
        workspace_root_mutations: None,
        byok_provider: false,
        with_web_chat: false,
    })
    .await
    .expect("scaffold base project");

    let entry = scaffold::get_catalog_entry("linear").expect("linear is curated");
    let result = scaffold::ensure_connection(EnsureConnectionOptions {
        project_root: &project_root,
        slug: None,
        protocol: scaffold::ConnectionProtocol::Mcp,
        entry,
        force: false,
        render_connection: fake_connection_render,
    })
    .await
    .expect("ensure connection");
    assert_eq!(result.action, ConnectionMutationAction::Created);
    assert!(project_root.join("agent/connections/linear.rs").exists());
    assert!(
        result.env_keys_required.is_empty(),
        "linear authenticates via the adam-oauth broker"
    );

    let browser_use = scaffold::get_catalog_entry("browser-use").expect("browser-use is curated");
    let result = scaffold::ensure_connection(EnsureConnectionOptions {
        project_root: &project_root,
        slug: None,
        protocol: scaffold::ConnectionProtocol::Mcp,
        entry: browser_use,
        force: false,
        render_connection: fake_connection_render,
    })
    .await
    .expect("ensure connection");
    assert_eq!(
        result.env_keys_required,
        vec!["BROWSER_USE_API_KEY".to_string()]
    );
    let env_local = std::fs::read_to_string(project_root.join(".env.local")).expect("read");
    assert!(env_local.contains("BROWSER_USE_API_KEY="));

    let authored = scaffold::list_authored_connections(&project_root)
        .await
        .expect("list");
    assert_eq!(
        authored,
        vec!["browser-use".to_string(), "linear".to_string()]
    );
}

#[tokio::test]
async fn scaffolds_a_byok_agent_project_under_a_target_directory() {
    let dir = tempfile::tempdir().expect("tempdir");
    let project_root = scaffold::scaffold_base_project(ScaffoldBaseProjectOptions {
        project_name: "byok-agent",
        model: "openai/gpt-5",
        reasoning: Some("high"),
        target_directory: Some(dir.path()),
        overwrite_existing: false,
        on_overwrite_file: None,
        adam_version: Some("2.0.0"),
        adam_path: None,
        workspace_probe_directory: None,
        workspace_root_mutations: None,
        byok_provider: true,
        with_web_chat: true,
    })
    .await
    .expect("scaffold");

    let agent_rs = std::fs::read_to_string(project_root.join("agent/agent.rs")).expect("read");
    assert!(agent_rs.contains("OPENAI_API_KEY"));
    assert!(agent_rs.contains("reasoning: \"high\""));
    let cargo_toml = std::fs::read_to_string(project_root.join("Cargo.toml")).expect("read");
    assert!(
        cargo_toml
            .contains("adam = { git = \"https://github.com/gethamster/adam\", tag = \"v2.0.0\" }")
    );
    assert!(project_root.join("web/Cargo.toml").exists());
    assert!(scaffold::is_adam_project(&project_root).await);
}

#[tokio::test]
async fn scaffolds_a_project_as_a_member_of_an_ancestor_workspace() {
    let root = tempfile::tempdir().expect("tempdir");
    std::fs::write(
        root.path().join("Cargo.toml"),
        "[workspace]\nmembers = [\"examples/*\"]\n",
    )
    .expect("seed workspace root");
    let crates_dir = root.path().join("crates");
    std::fs::create_dir_all(&crates_dir).expect("mkdir");

    let project_root = scaffold::scaffold_base_project(ScaffoldBaseProjectOptions {
        project_name: "my-agent",
        model: "anthropic/claude-sonnet-5",
        reasoning: None,
        target_directory: Some(&crates_dir),
        overwrite_existing: false,
        on_overwrite_file: None,
        adam_version: Some("1.0.0"),
        adam_path: None,
        workspace_probe_directory: None,
        workspace_root_mutations: None,
        byok_provider: false,
        with_web_chat: false,
    })
    .await
    .expect("scaffold");

    // A workspace member never gets root-only `rust-version` in its own
    // manifest: it inherits from the ancestor workspace instead.
    let cargo_toml = std::fs::read_to_string(project_root.join("Cargo.toml")).expect("read");
    assert!(!cargo_toml.contains("rust-version"));
    let root_manifest = std::fs::read_to_string(root.path().join("Cargo.toml")).expect("read");
    assert!(root_manifest.contains("crates/*"));
    assert!(root_manifest.contains("[workspace.package]"));
}

#[tokio::test]
async fn scaffolds_an_extension_project() {
    let dir = tempfile::tempdir().expect("tempdir");
    let target_root = scaffold::scaffold_extension_project(ScaffoldExtensionProjectOptions {
        project_name: "acme-crm",
        target_directory: Some(dir.path()),
        overwrite_existing: false,
        on_overwrite_file: None,
        adam_version: Some("1.5.0"),
        workspace_probe_directory: None,
        workspace_root_mutations: None,
    })
    .await
    .expect("scaffold extension");
    assert!(target_root.join("extension/extension.rs").exists());
    let cargo_toml = std::fs::read_to_string(target_root.join("Cargo.toml")).expect("read");
    assert!(cargo_toml.contains("[package.metadata.adam.extension]"));
    assert!(
        cargo_toml
            .contains("adam = { git = \"https://github.com/gethamster/adam\", tag = \"v1.5.0\" }")
    );
    assert!(cargo_toml.contains(
        "adam-macros = { git = \"https://github.com/gethamster/adam\", tag = \"v1.5.0\" }"
    ));
}

#[tokio::test]
async fn adds_an_agent_to_an_existing_crate() {
    let dir = tempfile::tempdir().expect("tempdir");
    std::fs::write(
        dir.path().join("Cargo.toml"),
        "[package]\nname = \"host-app\"\n",
    )
    .expect("seed");
    let result = scaffold::add_agent_to_project(AddAgentToProjectOptions {
        project_root: dir.path(),
        model: "anthropic/claude-sonnet-5",
        reasoning: None,
        adam_version: Some("1.0.0"),
        adam_path: None,
        byok_provider: false,
        workspace_root_mutations: None,
    })
    .await
    .expect("add agent");
    assert_eq!(
        result.dependencies_added,
        [
            "adam",
            "adam-build",
            "anyhow",
            "schemars",
            "serde",
            "serde_json"
        ]
    );
    assert!(dir.path().join("agent/agent.rs").exists());
    assert!(scaffold::is_adam_project(dir.path()).await);

    // Running it again refuses: the agent directory already exists.
    let error = scaffold::add_agent_to_project(AddAgentToProjectOptions {
        project_root: dir.path(),
        model: "anthropic/claude-sonnet-5",
        reasoning: None,
        adam_version: Some("1.0.0"),
        adam_path: None,
        byok_provider: false,
        workspace_root_mutations: None,
    })
    .await
    .expect_err("refused");
    assert!(error.to_string().contains("agent/"));
}

#[tokio::test]
async fn overwrites_existing_in_place_scaffold_files_only_when_explicitly_allowed() {
    let dir = tempfile::tempdir().expect("tempdir");
    std::fs::write(dir.path().join("README.md"), "hand-authored").expect("seed");

    let refused = scaffold::scaffold_base_project(ScaffoldBaseProjectOptions {
        project_name: scaffold::CURRENT_DIRECTORY_PROJECT_NAME,
        model: "anthropic/claude-sonnet-5",
        reasoning: None,
        target_directory: Some(dir.path()),
        overwrite_existing: false,
        on_overwrite_file: None,
        adam_version: Some("1.0.0"),
        adam_path: None,
        workspace_probe_directory: None,
        workspace_root_mutations: None,
        byok_provider: false,
        with_web_chat: false,
    })
    .await
    .expect_err("refused without explicit overwrite");
    assert!(refused.to_string().contains("is not empty"));

    let mut overwritten_files: Vec<std::path::PathBuf> = Vec::new();
    let mut on_overwrite_file = |path: &std::path::Path| overwritten_files.push(path.to_path_buf());
    let project_root = scaffold::scaffold_base_project(ScaffoldBaseProjectOptions {
        project_name: scaffold::CURRENT_DIRECTORY_PROJECT_NAME,
        model: "anthropic/claude-sonnet-5",
        reasoning: None,
        target_directory: Some(dir.path()),
        overwrite_existing: true,
        on_overwrite_file: Some(&mut on_overwrite_file),
        adam_version: Some("1.0.0"),
        adam_path: None,
        workspace_probe_directory: None,
        workspace_root_mutations: None,
        byok_provider: false,
        with_web_chat: false,
    })
    .await
    .expect("scaffold with explicit overwrite");
    let readme = std::fs::read_to_string(project_root.join("README.md")).expect("read");
    assert_ne!(readme, "hand-authored");
    assert!(
        overwritten_files
            .iter()
            .any(|path| path.ends_with("README.md"))
    );
}
