//! 1:1 ports of eve `setup/scaffold/index.integration.test.ts` cases. Each
//! test quotes the eve title it ports. Cases that exercise Next.js,
//! npm-family package managers or Vercel framework detection are recorded as
//! adapted in `docs/TEST-PARITY.md` instead; the broader adam-only scaffold
//! scenarios live in `scaffold_index_integration.rs`.

use std::path::Path;

use adam_setup::scaffold::update::channels::{
    AdamChannelMutationResult, SlackChannelMutationResult, derive_slack_connector_slug,
};
use adam_setup::scaffold::{
    self, ChannelMutationAction, ChannelMutationResult, EnsureChannelOptions,
    ScaffoldBaseProjectOptions, ScaffoldExtensionProjectOptions, SlackChannelRenderInput,
    SlackCredentials,
};
use adam_setup::state::ChannelKind;

fn fake_slack_render(_input: &SlackChannelRenderInput) -> adam_setup::SetupResult<String> {
    Ok("adam::channel! {\n    app_id: \"placeholder\",\n}\n".to_string())
}

fn base_options(target_directory: &Path) -> ScaffoldBaseProjectOptions<'_> {
    ScaffoldBaseProjectOptions {
        project_name: "demo-agent",
        model: "openai/gpt-5-mini",
        reasoning: None,
        target_directory: Some(target_directory),
        overwrite_existing: false,
        on_overwrite_file: None,
        adam_version: Some("0.25.0"),
        adam_path: None,
        workspace_probe_directory: None,
        workspace_root_mutations: None,
        byok_provider: false,
        with_web_chat: false,
    }
}

fn channel_options(project_root: &Path, kind: ChannelKind) -> EnsureChannelOptions<'_> {
    EnsureChannelOptions {
        project_root,
        environment_root: None,
        kind,
        workspace_probe_directory: None,
        force: false,
        slack_credentials: SlackCredentials::OauthBroker,
        slack_connector_slug: None,
        adam_version: Some("0.25.0"),
        skip_dependency_mutation: false,
        render_slack_channel: fake_slack_render,
    }
}

fn expect_slack(result: ChannelMutationResult) -> SlackChannelMutationResult {
    match result {
        ChannelMutationResult::Slack(result) => result,
        ChannelMutationResult::Adam(_) => panic!("expected a Slack result"),
    }
}

fn expect_web(result: ChannelMutationResult) -> AdamChannelMutationResult {
    match result {
        ChannelMutationResult::Adam(result) => result,
        ChannelMutationResult::Slack(_) => panic!("expected a Web Chat result"),
    }
}

fn read(path: impl AsRef<Path>) -> String {
    std::fs::read_to_string(path).expect("read")
}

fn write(path: impl AsRef<Path>, content: &str) {
    let path = path.as_ref();
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).expect("mkdir");
    }
    std::fs::write(path, content).expect("write");
}

/// eve: "removes npm scope and unsafe connector path characters".
#[test]
fn removes_npm_scope_and_unsafe_connector_path_characters() {
    assert_eq!(
        scaffold::normalize_slack_connector_slug("@acme/My.Agent"),
        "my-agent"
    );
    assert_eq!(
        scaffold::normalize_slack_connector_slug("@acme/my_agent"),
        "my_agent"
    );
    assert_eq!(scaffold::normalize_slack_connector_slug("///"), "my-agent");
}

/// eve: "writes a Slack channel with a sanitized connector slug".
#[tokio::test]
async fn writes_a_slack_channel_with_a_sanitized_connector_slug() {
    let dir = tempfile::tempdir().expect("tempdir");
    let project_root = dir.path();
    std::fs::create_dir_all(project_root.join("agent")).expect("mkdir");
    write(
        project_root.join("Cargo.toml"),
        "[package]\nname = \"My.Agent\"\n",
    );

    let slug = derive_slack_connector_slug(project_root, None).await;
    assert_eq!(slug, "my-agent");
    let mut options = channel_options(project_root, ChannelKind::Slack);
    options.slack_connector_slug = Some(slug.clone());
    let result = expect_slack(scaffold::ensure_channel(options).await.expect("ensure"));

    assert_eq!(result.action, ChannelMutationAction::Created);
    assert_eq!(
        result.files_written,
        vec![project_root.join("agent/channels/slack.rs")]
    );
    assert!(result.files_skipped.is_empty());
    // adam's Slack channel needs no extra crate dependency (eve adds `@vercel/connect`).
    assert!(result.manifest_updated.is_empty());
    assert_eq!(result.slack_connector_slug, slug);
}

/// eve: "writes a portable Slack channel and merges its environment example".
#[tokio::test]
async fn writes_a_portable_slack_channel_and_merges_its_environment_example() {
    let dir = tempfile::tempdir().expect("tempdir");
    let project_root = dir.path();
    std::fs::create_dir_all(project_root.join("agent")).expect("mkdir");
    write(
        project_root.join("Cargo.toml"),
        "[package]\nname = \"demo\"\n",
    );
    write(
        project_root.join(".env.example"),
        "EXISTING=value\nSLACK_BOT_TOKEN=old\n",
    );

    let mut options = channel_options(project_root, ChannelKind::Slack);
    options.slack_credentials = SlackCredentials::Environment;
    let result = expect_slack(scaffold::ensure_channel(options).await.expect("ensure"));

    assert!(project_root.join("agent/channels/slack.rs").exists());
    assert_eq!(
        read(project_root.join(".env.example")),
        "EXISTING=value\nSLACK_BOT_TOKEN=old\n\nSLACK_SIGNING_SECRET=\n"
    );
    assert_eq!(
        read(project_root.join("Cargo.toml")),
        "[package]\nname = \"demo\"\n"
    );
    assert!(result.manifest_updated.is_empty());
    assert_eq!(
        result.files_written,
        vec![
            project_root.join("agent/channels/slack.rs"),
            project_root.join(".env.example"),
        ]
    );
}

/// eve: "writes a workspace agent's portable Slack environment example at the shared root".
#[tokio::test]
async fn writes_a_workspace_agents_portable_slack_environment_example_at_the_shared_root() {
    let dir = tempfile::tempdir().expect("tempdir");
    let environment_root = dir.path();
    let project_root = environment_root.join("agents").join("support");
    std::fs::create_dir_all(project_root.join("agent")).expect("mkdir");
    write(
        project_root.join("Cargo.toml"),
        "[package]\nname = \"support\"\n",
    );

    let mut options = channel_options(&project_root, ChannelKind::Slack);
    options.environment_root = Some(environment_root);
    options.slack_credentials = SlackCredentials::Environment;
    scaffold::ensure_channel(options).await.expect("ensure");

    assert!(project_root.join("agent/channels/slack.rs").exists());
    // eve writes a leading blank line into a fresh dotenv (it splits the empty
    // string); adam's `append_env` deliberately drops that stray first line.
    assert_eq!(
        read(environment_root.join(".env.example")),
        "SLACK_BOT_TOKEN=\nSLACK_SIGNING_SECRET=\n"
    );
    assert!(!project_root.join(".env.example").exists());
}

/// eve: "rolls back the environment example when portable Slack scaffolding fails".
#[tokio::test]
async fn rolls_back_the_environment_example_when_portable_slack_scaffolding_fails() {
    let dir = tempfile::tempdir().expect("tempdir");
    let project_root = dir.path();
    // A directory where the channel file goes makes the write fail.
    std::fs::create_dir_all(project_root.join("agent/channels/slack.rs")).expect("mkdir");
    write(project_root.join(".env.example"), "EXISTING=value\n");

    let mut options = channel_options(project_root, ChannelKind::Slack);
    options.slack_credentials = SlackCredentials::Environment;
    options.force = true;
    scaffold::ensure_channel(options)
        .await
        .expect_err("writing over a directory fails");

    assert_eq!(read(project_root.join(".env.example")), "EXISTING=value\n");
}

/// eve: "writes the exact Slack connector UID returned by Connect".
///
/// adam creates the Slack app itself (no Connect UID); the exact slug the
/// caller resolved is carried through unchanged rather than re-derived.
#[tokio::test]
async fn writes_the_exact_slack_connector_uid_returned_by_connect() {
    let dir = tempfile::tempdir().expect("tempdir");
    let project_root = dir.path();
    std::fs::create_dir_all(project_root.join("agent")).expect("mkdir");
    write(
        project_root.join("Cargo.toml"),
        "[package]\nname = \"my-agent\"\n",
    );

    let mut options = channel_options(project_root, ChannelKind::Slack);
    options.slack_connector_slug = Some("my-agent-2".to_string());
    let result = expect_slack(scaffold::ensure_channel(options).await.expect("ensure"));
    assert_eq!(result.slack_connector_slug, "my-agent-2");
}

/// eve: "skips an existing Slack channel unless force is set".
#[tokio::test]
async fn skips_an_existing_slack_channel_unless_force_is_set() {
    let dir = tempfile::tempdir().expect("tempdir");
    let project_root = dir.path();
    let channel_path = project_root.join("agent/channels/slack.rs");
    write(
        project_root.join("Cargo.toml"),
        "[package]\nname = \"demo\"\n",
    );
    write(&channel_path, "existing\n");

    let result = expect_slack(
        scaffold::ensure_channel(channel_options(project_root, ChannelKind::Slack))
            .await
            .expect("ensure"),
    );
    assert_eq!(read(&channel_path), "existing\n");
    assert_eq!(result.action, ChannelMutationAction::Skipped);
    assert!(result.files_written.is_empty());
    assert_eq!(result.files_skipped, vec![channel_path.clone()]);
    assert!(result.manifest_updated.is_empty());

    let mut forced = channel_options(project_root, ChannelKind::Slack);
    forced.force = true;
    let result = expect_slack(scaffold::ensure_channel(forced).await.expect("ensure"));
    assert_eq!(result.action, ChannelMutationAction::Overwritten);
    assert_ne!(read(&channel_path), "existing\n");
}

/// eve: "skips Web Chat when Next.js is already present".
///
/// adam's Web Chat client is a `web/` crate; an existing one is the analogue
/// of an existing Next.js app and is left untouched.
#[tokio::test]
async fn skips_web_chat_when_the_client_is_already_present() {
    let dir = tempfile::tempdir().expect("tempdir");
    let project_root = dir.path();
    write(
        project_root.join("Cargo.toml"),
        "[package]\nname = \"demo\"\n",
    );
    write(project_root.join("web/Cargo.toml"), "existing\n");

    let result = expect_web(
        scaffold::ensure_channel(channel_options(project_root, ChannelKind::Adam))
            .await
            .expect("ensure"),
    );
    assert_eq!(result.action, ChannelMutationAction::Skipped);
    assert!(result.files_written.is_empty());
    assert_eq!(
        result.files_skipped,
        vec![project_root.join("web/Cargo.toml")]
    );
    assert_eq!(read(project_root.join("web/Cargo.toml")), "existing\n");
    assert_eq!(
        read(project_root.join("Cargo.toml")),
        "[package]\nname = \"demo\"\n"
    );
}

/// eve: "finishes package setup after the registry installs Web Chat".
#[tokio::test]
async fn finishes_package_setup_after_the_registry_installs_web_chat() {
    let dir = tempfile::tempdir().expect("tempdir");
    let project_root = dir.path();
    write(
        project_root.join("Cargo.toml"),
        "[package]\nname = \"demo\"\n",
    );
    write(project_root.join("web/Cargo.toml"), "registry-installed\n");

    let mut options = channel_options(project_root, ChannelKind::Adam);
    options.skip_dependency_mutation = true;
    let result = expect_web(scaffold::ensure_channel(options).await.expect("ensure"));

    assert_eq!(result.action, ChannelMutationAction::Overwritten);
    // The registry-installed client is kept; only the host manifest is finished.
    assert_eq!(
        read(project_root.join("web/Cargo.toml")),
        "registry-installed\n"
    );
    let manifest = read(project_root.join("Cargo.toml"));
    assert!(manifest.contains("[workspace]"));
    assert!(manifest.contains("\"web\""));
}

/// eve: "writes a minimal extension package with peer+dev eve and no sample tools".
#[tokio::test]
async fn writes_a_minimal_extension_package_with_no_sample_tools() {
    let dir = tempfile::tempdir().expect("tempdir");
    let project_root = scaffold::scaffold_extension_project(ScaffoldExtensionProjectOptions {
        project_name: "demo-extension",
        target_directory: Some(dir.path()),
        overwrite_existing: false,
        on_overwrite_file: None,
        adam_version: Some("0.25.0"),
        workspace_probe_directory: None,
        workspace_root_mutations: None,
    })
    .await
    .expect("scaffold extension");

    let cargo_toml = read(project_root.join("Cargo.toml"));
    assert!(cargo_toml.contains("name = \"demo-extension\""));
    assert!(cargo_toml.contains("[package.metadata.adam.extension]"));
    assert!(cargo_toml.contains("source = \"extension\""));
    assert!(cargo_toml.contains("dist = \"dist/extension\""));
    assert!(cargo_toml.contains("tag = \"v0.25.0\""));
    assert!(project_root.join("extension/extension.rs").exists());
    assert!(!project_root.join("extension/tools").exists());
    assert!(!project_root.join("agent").exists());
    assert!(read(project_root.join("AGENTS.md")).contains("adam extension"));
}

/// eve: "writes a base eve project with the catalog TypeScript version".
#[tokio::test]
async fn writes_a_base_project_with_the_pinned_toolchain() {
    let dir = tempfile::tempdir().expect("tempdir");
    let project_root = scaffold::scaffold_base_project(base_options(dir.path()))
        .await
        .expect("scaffold");

    let agent_source = read(project_root.join("agent/agent.rs"));
    assert!(agent_source.contains("model: \"openai/gpt-5-mini\""));
    assert!(!agent_source.contains("model_options"));
    let readme = read(project_root.join("README.md"));
    assert!(readme.contains("# demo-agent"));
    assert!(readme.contains("## Getting started"));
    assert!(readme.contains("## Deploy"));
    assert!(!readme.contains("{{"));
    let cargo_toml = read(project_root.join("Cargo.toml"));
    assert!(cargo_toml.contains("tag = \"v0.25.0\""));
    // A standalone project carries the root-only toolchain pin.
    assert!(cargo_toml.contains("rust-version"));
    let agents_md = read(project_root.join("AGENTS.md"));
    assert!(agents_md.contains("content-only change to the root agent's"));
    assert!(agents_md.contains("preserve that file unless the user asks to change the model"));
    assert!(agents_md.contains("adam add <item> --non-interactive"));
    // eve's `.vercelignore` keeps dev artifacts and dotenv files out of a
    // source deploy; adam's `.gitignore` carries the same exclusions.
    let gitignore = read(project_root.join(".gitignore"));
    for entry in [".env*", ".adam", "/target"] {
        assert!(gitignore.lines().any(|line| line == entry), "{entry}");
    }
}

/// eve: "scaffolds a pnpm workspace member without nested root-only package files".
#[tokio::test]
async fn scaffolds_a_workspace_member_without_nested_root_only_package_files() {
    let root = tempfile::tempdir().expect("tempdir");
    write(
        root.path().join("Cargo.toml"),
        "[workspace]\nmembers = [\"apps/*\"]\n",
    );
    let apps = root.path().join("apps");
    std::fs::create_dir_all(&apps).expect("mkdir");

    let project_root = scaffold::scaffold_base_project(base_options(&apps))
        .await
        .expect("scaffold");

    let cargo_toml = read(project_root.join("Cargo.toml"));
    assert!(!cargo_toml.contains("rust-version"));
    assert!(!cargo_toml.contains("[profile"));
    let root_manifest = read(root.path().join("Cargo.toml"));
    // Already claimed by `apps/*`: no duplicate pattern.
    assert_eq!(root_manifest.matches("apps/*").count(), 1);
    assert!(root_manifest.contains("rust-version"));
}

/// eve: "scaffolds under an unclaimed pnpm workspace directory by adding a package pattern".
#[tokio::test]
async fn scaffolds_under_an_unclaimed_workspace_directory_by_adding_a_member_pattern() {
    let root = tempfile::tempdir().expect("tempdir");
    write(
        root.path().join("Cargo.toml"),
        "[workspace]\nmembers = [\"apps/*\"]\n",
    );
    let agents = root.path().join("agents");
    std::fs::create_dir_all(&agents).expect("mkdir");

    let project_root = scaffold::scaffold_base_project(base_options(&agents))
        .await
        .expect("scaffold");

    assert!(!read(project_root.join("Cargo.toml")).contains("rust-version"));
    let root_manifest = read(root.path().join("Cargo.toml"));
    assert!(root_manifest.contains("apps/*"));
    assert!(root_manifest.contains("agents/*"));
}

/// eve: "writes a byok provider agent and adds @types/node".
#[tokio::test]
async fn writes_a_byok_provider_agent() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut options = base_options(dir.path());
    options.model = "anthropic/claude-opus-4.8";
    options.byok_provider = true;
    let project_root = scaffold::scaffold_base_project(options)
        .await
        .expect("scaffold");

    let agent_source = read(project_root.join("agent/agent.rs"));
    assert!(agent_source.contains("model: \"anthropic/claude-opus-4.8\""));
    assert!(agent_source.contains("model_options"));
    assert!(agent_source.contains("byok"));
    assert!(agent_source.contains("\"anthropic\""));
    assert!(agent_source.contains("std::env::var(\"ANTHROPIC_API_KEY\")"));
}

/// eve: "derives the byok provider block from the model's provider prefix".
#[tokio::test]
async fn derives_the_byok_provider_block_from_the_models_provider_prefix() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut options = base_options(dir.path());
    options.byok_provider = true;
    let project_root = scaffold::scaffold_base_project(options)
        .await
        .expect("scaffold");

    let agent_source = read(project_root.join("agent/agent.rs"));
    assert!(agent_source.contains("model: \"openai/gpt-5-mini\""));
    assert!(agent_source.contains("\"openai\""));
    assert!(agent_source.contains("std::env::var(\"OPENAI_API_KEY\")"));
}

/// eve: "scaffolds the default eve channel from the Web Chat channel template".
///
/// adam's framework defaults `channels/eve` (`crates/adam/src/channels.rs`),
/// so the base scaffold writes no channel file at all, and the Web Chat
/// client crate is only written on request.
#[tokio::test]
async fn scaffolds_the_default_channel_from_the_framework_default() {
    let dir = tempfile::tempdir().expect("tempdir");
    let project_root = scaffold::scaffold_base_project(base_options(dir.path()))
        .await
        .expect("scaffold");
    assert!(!project_root.join("agent/channels/eve.rs").exists());
    assert!(!project_root.join("web").exists());
}
