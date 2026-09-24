//! Scaffolds `agent/channels/slack.rs` and the Web Chat client crate (eve
//! `setup/scaffold/update/channels.ts`).
//!
//! eve's `ChannelKind = "slack" | "web"` is a local subtype of the wider
//! catalog `ChannelKind`; adam already threads one `ChannelKind` enum
//! ([`crate::state::ChannelKind`]) through the whole setup tier, so this
//! module reuses it directly and only handles the two variants eve's
//! `ensureChannel` handles ([`crate::state::ChannelKind::Slack`] and
//! [`crate::state::ChannelKind::Adam`], eve's `"web"`). Every other channel
//! (Discord, GitHub, Teams, ...) is scaffolded by its own
//! `crate::integrations::<name>::setup` module, exactly as eve scaffolds them
//! outside `update/channels.ts` too.
//!
//! **Slack.** adam creates a Slack app from a manifest instead of asking
//! Vercel Connect for a connector (`crate::slack`), so the generated
//! `agent/channels/slack.rs` is rendered through an injected
//! [`RenderSlackChannelModule`] seam rather than eve's inline string
//! templates — the real implementation is `crate::codegen::render_channel`,
//! taken as a seam here so this module stays free of a dependency edge onto
//! `crate::codegen`. `crate::slack::slackbot`'s own
//! [`crate::scaffold::update::update_slack_channel::update_slack_channel_app_id`]
//! patches the app id in afterward, once the app is actually created.
//!
//! **Web Chat.** eve's `ensureWebChannel` scaffolds a whole Next.js app
//! because eve's web channel needs an authored `agent/channels/eve.ts`
//! (there is no framework default). adam's framework *does* default
//! `channels/eve` (`crates/adam/src/channels.rs`'s `default_eve_channel`,
//! `local_dev()` + `placeholder_auth()` — exactly eve's own scaffolded
//! default, minus the Vercel OIDC verifier the plan drops entirely), so
//! [`ensure_channel`] for [`crate::state::ChannelKind::Adam`] does not write
//! a channel file at all: there is nothing to override for the base
//! scaffold. What it does scaffold is the Web Chat *client* —
//! `crate::scaffold::create::web_template`'s minimal Rust/WASM crate under
//! `web/` — and registers that crate as a member of the project's own
//! `[workspace]` (promoting the project's `Cargo.toml` to also be a
//! workspace root when it is not one already), since eve's npm dependency
//! model needs no such ceremony to add a sibling package but cargo does.

use std::path::{Path, PathBuf};

use toml_edit::{DocumentMut, Item};

use super::manifest::{ManifestPatch, patch_cargo_manifest};
use crate::env_file::{AppendEnvOptions, append_env};
use crate::path_exists::path_exists;
use crate::scaffold::create::project::resolve_adam_version;
use crate::scaffold::create::web_template::web_app_template_files;
use crate::scaffold::distribution::manifest_adam_checkout;
use crate::scaffold::files::{WriteFileOptions, write_text_file};
use crate::scaffold::workspace_root::{
    apply_workspace_configuration, patch_workspace_root_manifest,
};
use crate::state::{CURRENT_DIRECTORY_PROJECT_NAME, ChannelKind};
use crate::toolchain::RustToolchainOverride;
use crate::{SetupError, SetupResult};

/// The default route a scaffolded Slack channel listens on (re-exported for
/// parity with eve's own `SLACK_CHANNEL_DEFAULT_ROUTE` export; the value
/// itself is owned by `crate::slack`, which already threads it through the
/// real Slack app lifecycle).
pub use crate::slack::SLACK_CHANNEL_DEFAULT_ROUTE;

/// Fallback connector display name when a project name cannot be derived
/// (eve `DEFAULT_SLACK_CONNECTOR_SLUG`).
pub const DEFAULT_SLACK_CONNECTOR_SLUG: &str = "my-agent";

/// A slugified, human-facing name for the Slack app a project creates. Unlike
/// eve's branded `SlackConnectorSlug` (a Vercel Connect UID component), this
/// carries no authentication meaning in adam — it is purely the app's display
/// name — so it is a plain `String`.
pub type SlackConnectorSlug = String;

/// How a scaffolded Slack channel resolves its Slack credentials.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum SlackCredentials {
    /// The adam-oauth broker's Slack app manifest flow (`crate::slack`).
    #[default]
    OauthBroker,
    /// Static `SLACK_BOT_TOKEN`/`SLACK_SIGNING_SECRET` read from the process
    /// environment.
    Environment,
}

/// One `Cargo.toml` this call added or updated dependencies in (eve
/// `PackageJsonMutation`, `scripts` dropped: no adam analogue).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ManifestMutation {
    pub path: PathBuf,
    pub dependencies: Vec<String>,
    pub dev_dependencies: Vec<String>,
}

/// `created` | `overwritten` | `skipped`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChannelMutationAction {
    Created,
    Overwritten,
    Skipped,
}

/// What [`ensure_channel`] did for a Slack channel.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SlackChannelMutationResult {
    pub action: ChannelMutationAction,
    pub file_path: PathBuf,
    pub files_written: Vec<PathBuf>,
    pub files_overwritten: Vec<PathBuf>,
    pub files_skipped: Vec<PathBuf>,
    pub manifest_updated: Vec<ManifestMutation>,
    pub slack_connector_slug: SlackConnectorSlug,
}

/// What [`ensure_channel`] did for the Web Chat client.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AdamChannelMutationResult {
    pub action: ChannelMutationAction,
    pub files_written: Vec<PathBuf>,
    pub files_overwritten: Vec<PathBuf>,
    pub files_skipped: Vec<PathBuf>,
    pub manifest_updated: Vec<ManifestMutation>,
    pub rust_version_override: Option<RustToolchainOverride>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ChannelMutationResult {
    Slack(SlackChannelMutationResult),
    Adam(AdamChannelMutationResult),
}

/// Turns a raw name (a package/project name, a user-entered value) into a
/// safe Slack app display-name slug (eve `normalizeSlackConnectorSlug`).
pub fn normalize_slack_connector_slug(input: &str) -> SlackConnectorSlug {
    let trimmed = input.trim();
    let without_scope = trimmed.strip_prefix('@').unwrap_or(trimmed);
    let without_scope = without_scope.rsplit('/').next().unwrap_or("");
    // eve: `.replace(/[^a-z0-9_-]+/g, "-")` — a run of disallowed characters
    // folds to one dash, while authored `_`/`-` are kept verbatim.
    let mut replaced = String::new();
    let mut in_disallowed_run = false;
    for ch in without_scope.to_lowercase().chars() {
        if ch.is_ascii_lowercase() || ch.is_ascii_digit() || ch == '_' || ch == '-' {
            replaced.push(ch);
            in_disallowed_run = false;
        } else if !in_disallowed_run {
            replaced.push('-');
            in_disallowed_run = true;
        }
    }
    let not_alphanumeric = |ch: char| !(ch.is_ascii_lowercase() || ch.is_ascii_digit());
    let stripped = replaced
        .trim_start_matches(not_alphanumeric)
        .trim_end_matches(not_alphanumeric);
    let truncated: String = stripped.chars().take(100).collect();
    let normalized = truncated.trim_end_matches(not_alphanumeric);
    if normalized.is_empty() {
        DEFAULT_SLACK_CONNECTOR_SLUG.to_string()
    } else {
        normalized.to_string()
    }
}

/// Derives a Slack app slug from an explicit hint, the project's `Cargo.toml`
/// `[package].name`, or the project directory's basename (eve
/// `deriveSlackConnectorSlug`).
pub async fn derive_slack_connector_slug(
    project_root: &Path,
    project_name_hint: Option<&str>,
) -> SlackConnectorSlug {
    if let Some(hint) = project_name_hint
        && !hint.is_empty()
        && hint != CURRENT_DIRECTORY_PROJECT_NAME
    {
        return normalize_slack_connector_slug(hint);
    }
    if let Ok(text) = tokio::fs::read_to_string(project_root.join("Cargo.toml")).await
        && let Ok(document) = text.parse::<DocumentMut>()
        && let Some(name) = document
            .get("package")
            .and_then(Item::as_table)
            .and_then(|package| package.get("name"))
            .and_then(Item::as_str)
    {
        return normalize_slack_connector_slug(name);
    }
    let directory = std::path::absolute(project_root)
        .unwrap_or_else(|_| project_root.to_path_buf())
        .file_name()
        .map(|name| name.to_string_lossy().into_owned())
        .unwrap_or_default();
    normalize_slack_connector_slug(&directory)
}

/// What a Slack channel module renderer needs to know.
pub struct SlackChannelRenderInput {
    pub credentials: SlackCredentials,
}

/// Renders `agent/channels/slack.rs`'s Rust source. The real implementation
/// is `crate::codegen::render_channel`; injected here (rather than called
/// directly) so this module compiles independent of that module's
/// completion — see this module's doc comment.
pub type RenderSlackChannelModule = fn(&SlackChannelRenderInput) -> SetupResult<String>;

const SLACK_ENV_KEYS: &[&str] = &["SLACK_BOT_TOKEN", "SLACK_SIGNING_SECRET"];

/// Options for [`ensure_channel`].
pub struct EnsureChannelOptions<'a> {
    pub project_root: &'a Path,
    /// Root for environment files shared by workspace agents.
    pub environment_root: Option<&'a Path>,
    pub kind: ChannelKind,
    /// Final project path used to discover ancestor workspaces.
    pub workspace_probe_directory: Option<&'a Path>,
    pub force: bool,
    pub slack_credentials: SlackCredentials,
    pub slack_connector_slug: Option<SlackConnectorSlug>,
    pub adam_version: Option<&'a str>,
    /// Web Chat / Slack files are already installed by a registry item.
    pub skip_dependency_mutation: bool,
    pub render_slack_channel: RenderSlackChannelModule,
}

/// Scaffolds `kind`'s channel (eve `ensureChannel`).
pub async fn ensure_channel(
    options: EnsureChannelOptions<'_>,
) -> SetupResult<ChannelMutationResult> {
    match options.kind {
        ChannelKind::Slack => ensure_slack_channel(options)
            .await
            .map(ChannelMutationResult::Slack),
        ChannelKind::Adam => ensure_adam_channel(options)
            .await
            .map(ChannelMutationResult::Adam),
        other => Err(SetupError::message(format!(
            "ensure_channel does not scaffold {other:?}; it is scaffolded by its own integration setup module."
        ))),
    }
}

async fn ensure_slack_channel(
    options: EnsureChannelOptions<'_>,
) -> SetupResult<SlackChannelMutationResult> {
    let file_path = options.project_root.join("agent/channels/slack.rs");
    let file_already_exists = path_exists(&file_path).await;
    let slug = match options.slack_connector_slug {
        Some(slug) => slug,
        None => derive_slack_connector_slug(options.project_root, None).await,
    };
    if !options.force && file_already_exists {
        return Ok(SlackChannelMutationResult {
            action: ChannelMutationAction::Skipped,
            file_path: file_path.clone(),
            files_written: Vec::new(),
            files_overwritten: Vec::new(),
            files_skipped: vec![file_path],
            manifest_updated: Vec::new(),
            slack_connector_slug: slug,
        });
    }

    let content = (options.render_slack_channel)(&SlackChannelRenderInput {
        credentials: options.slack_credentials,
    })?;

    let mut files_written = vec![file_path.clone()];
    let mut files_skipped = Vec::new();
    let mut env_rollback: Option<(PathBuf, Option<String>)> = None;

    if options.slack_credentials == SlackCredentials::Environment {
        let env_path = options
            .environment_root
            .unwrap_or(options.project_root)
            .join(".env.example");
        let existed_before = path_exists(&env_path).await;
        let previous = if existed_before {
            Some(
                tokio::fs::read_to_string(&env_path)
                    .await
                    .map_err(|error| {
                        SetupError::io(format!("read {}", env_path.display()), error)
                    })?,
            )
        } else {
            None
        };
        env_rollback = Some((env_path.clone(), previous));
        let values: Vec<(String, String)> = SLACK_ENV_KEYS
            .iter()
            .map(|key| ((*key).to_string(), String::new()))
            .collect();
        let result = append_env(&env_path, &values, AppendEnvOptions::default()).await?;
        if !result.written.is_empty() {
            files_written.push(env_path);
        } else {
            files_skipped.push(env_path);
        }
    }

    if let Err(error) =
        write_text_file(&file_path, &content, WriteFileOptions { force: true }).await
    {
        if let Some((path, previous)) = env_rollback {
            match previous {
                Some(content) => {
                    let _ = tokio::fs::write(&path, content).await;
                }
                None => {
                    let _ = tokio::fs::remove_file(&path).await;
                }
            }
        }
        return Err(error);
    }

    Ok(SlackChannelMutationResult {
        action: if file_already_exists {
            ChannelMutationAction::Overwritten
        } else {
            ChannelMutationAction::Created
        },
        file_path: file_path.clone(),
        files_overwritten: if file_already_exists {
            vec![file_path]
        } else {
            Vec::new()
        },
        files_written,
        files_skipped,
        manifest_updated: Vec::new(),
        slack_connector_slug: slug,
    })
}

/// Adds `member_pattern` to the project's own `Cargo.toml` `[workspace]
/// members`, promoting the manifest to also be a workspace root when it is
/// not one already. Returns whether the manifest changed.
async fn ensure_project_declares_workspace_member(
    project_root: &Path,
    member_pattern: &str,
) -> SetupResult<bool> {
    let manifest_path = project_root.join("Cargo.toml");
    let raw = tokio::fs::read_to_string(&manifest_path)
        .await
        .map_err(|error| SetupError::io(format!("read {}", manifest_path.display()), error))?;
    let mut document: DocumentMut = raw
        .parse()
        .map_err(|error: toml_edit::TomlError| SetupError::message(error.to_string()))?;

    let workspace = document
        .as_table_mut()
        .entry("workspace")
        .or_insert(Item::Table(toml_edit::Table::new()));
    let Some(workspace) = workspace.as_table_mut() else {
        return Ok(false);
    };
    let members = workspace
        .entry("members")
        .or_insert(Item::Value(toml_edit::Array::new().into()));
    let Some(members) = members.as_array_mut() else {
        return Ok(false);
    };
    if members
        .iter()
        .any(|value| value.as_str() == Some(member_pattern))
    {
        return Ok(false);
    }
    members.push(member_pattern);
    tokio::fs::write(&manifest_path, document.to_string())
        .await
        .map_err(|error| SetupError::io(format!("write {}", manifest_path.display()), error))?;
    Ok(true)
}

async fn ensure_adam_channel(
    options: EnsureChannelOptions<'_>,
) -> SetupResult<AdamChannelMutationResult> {
    let web_manifest_path = options.project_root.join("web/Cargo.toml");
    let already_exists = path_exists(&web_manifest_path).await;
    // eve skips only when the caller is not finishing a registry install
    // (`!skipDependencyMutation`): a registry-installed client still needs its
    // workspace registration and toolchain patch.
    if !options.force && !options.skip_dependency_mutation && already_exists {
        return Ok(AdamChannelMutationResult {
            action: ChannelMutationAction::Skipped,
            files_written: Vec::new(),
            files_overwritten: Vec::new(),
            files_skipped: vec![web_manifest_path],
            manifest_updated: Vec::new(),
            rust_version_override: None,
        });
    }

    let mut files_written = Vec::new();
    let mut files_overwritten = Vec::new();
    let mut files_skipped = Vec::new();

    if !options.skip_dependency_mutation {
        let app_name = options
            .project_root
            .file_name()
            .map(|name| name.to_string_lossy().into_owned())
            .unwrap_or_default();
        let adam_version = resolve_adam_version(options.adam_version)?;
        // A project scaffolded against a local checkout (`--adam-path` / `ADAM_LOCAL_PATH`)
        // keeps the web client on that checkout too; a release tag would not resolve.
        let adam_checkout = tokio::fs::read_to_string(options.project_root.join("Cargo.toml"))
            .await
            .ok()
            .and_then(|manifest| manifest_adam_checkout(&manifest))
            .map(|checkout| {
                options
                    .project_root
                    .join(checkout)
                    .to_string_lossy()
                    .into_owned()
            });
        for (relative_path, content) in
            web_app_template_files(&app_name, &adam_version, adam_checkout.as_deref())?
        {
            let file_path = options.project_root.join(&relative_path);
            let existed = path_exists(&file_path).await;
            write_text_file(&file_path, &content, WriteFileOptions { force: true }).await?;
            files_written.push(file_path.clone());
            if existed {
                files_overwritten.push(file_path);
            }
        }
    }

    ensure_project_declares_workspace_member(options.project_root, "web").await?;
    let workspace_probe_root = options
        .workspace_probe_directory
        .map(Path::to_path_buf)
        .unwrap_or_else(|| options.project_root.to_path_buf());
    let web_root = options.project_root.join("web");
    let configuration =
        apply_workspace_configuration(&web_root, Some(&workspace_probe_root), None).await?;
    files_written.extend(configuration.files_written);
    files_skipped.extend(configuration.files_skipped);

    let rust_version_override = patch_cargo_manifest(
        &options.project_root.join("Cargo.toml"),
        &ManifestPatch {
            rust_version_requirement: Some(crate::toolchain::REQUIRED_RUST_VERSION.to_string()),
            ..ManifestPatch::default()
        },
    )
    .await?
    .rust_version_override;
    let workspace_override = patch_workspace_root_manifest(
        &workspace_probe_root,
        Some(crate::toolchain::REQUIRED_RUST_VERSION),
    )
    .await?
    .1
    .rust_version_override;

    Ok(AdamChannelMutationResult {
        action: if already_exists {
            ChannelMutationAction::Overwritten
        } else {
            ChannelMutationAction::Created
        },
        files_written,
        files_overwritten,
        files_skipped,
        manifest_updated: Vec::new(),
        rust_version_override: workspace_override.or(rust_version_override),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fake_render(_input: &SlackChannelRenderInput) -> SetupResult<String> {
        Ok("adam::channel! {\n    app_id: \"placeholder\",\n}\n".to_string())
    }

    fn options<'a>(project_root: &'a Path, kind: ChannelKind) -> EnsureChannelOptions<'a> {
        EnsureChannelOptions {
            project_root,
            environment_root: None,
            kind,
            workspace_probe_directory: None,
            force: false,
            slack_credentials: SlackCredentials::OauthBroker,
            slack_connector_slug: None,
            adam_version: Some("1.0.0"),
            skip_dependency_mutation: false,
            render_slack_channel: fake_render,
        }
    }

    fn seed_project(dir: &Path, name: &str) {
        std::fs::write(
            dir.join("Cargo.toml"),
            format!("[package]\nname = \"{name}\"\n"),
        )
        .expect("seed");
    }

    #[test]
    fn normalizes_a_scoped_package_name() {
        assert_eq!(normalize_slack_connector_slug("@acme/my-agent"), "my-agent");
    }

    #[test]
    fn normalizes_punctuation_to_dashes() {
        assert_eq!(
            normalize_slack_connector_slug("My Cool Agent!!"),
            "my-cool-agent"
        );
    }

    #[test]
    fn falls_back_to_the_default_for_an_empty_result() {
        assert_eq!(
            normalize_slack_connector_slug("@@@"),
            DEFAULT_SLACK_CONNECTOR_SLUG
        );
    }

    #[tokio::test]
    async fn derives_the_slug_from_the_manifest_name() {
        let dir = tempfile::tempdir().expect("tempdir");
        seed_project(dir.path(), "my-agent");
        assert_eq!(
            derive_slack_connector_slug(dir.path(), None).await,
            "my-agent"
        );
    }

    #[tokio::test]
    async fn derives_the_slug_from_a_hint_first() {
        let dir = tempfile::tempdir().expect("tempdir");
        seed_project(dir.path(), "my-agent");
        assert_eq!(
            derive_slack_connector_slug(dir.path(), Some("Explicit Name")).await,
            "explicit-name"
        );
    }

    #[tokio::test]
    async fn scaffolds_a_slack_channel() {
        let dir = tempfile::tempdir().expect("tempdir");
        seed_project(dir.path(), "my-agent");
        let result = ensure_channel(options(dir.path(), ChannelKind::Slack))
            .await
            .expect("ensure");
        let ChannelMutationResult::Slack(result) = result else {
            panic!("expected slack result");
        };
        assert_eq!(result.action, ChannelMutationAction::Created);
        assert!(dir.path().join("agent/channels/slack.rs").exists());
        assert_eq!(result.slack_connector_slug, "my-agent");
    }

    #[tokio::test]
    async fn skips_an_existing_slack_channel_without_force() {
        let dir = tempfile::tempdir().expect("tempdir");
        seed_project(dir.path(), "my-agent");
        std::fs::create_dir_all(dir.path().join("agent/channels")).expect("mkdir");
        std::fs::write(dir.path().join("agent/channels/slack.rs"), "// existing\n").expect("seed");
        let result = ensure_channel(options(dir.path(), ChannelKind::Slack))
            .await
            .expect("ensure");
        let ChannelMutationResult::Slack(result) = result else {
            panic!("expected slack result");
        };
        assert_eq!(result.action, ChannelMutationAction::Skipped);
        let text = std::fs::read_to_string(dir.path().join("agent/channels/slack.rs")).unwrap();
        assert_eq!(text, "// existing\n");
    }

    #[tokio::test]
    async fn environment_credentials_seed_env_example_placeholders() {
        let dir = tempfile::tempdir().expect("tempdir");
        seed_project(dir.path(), "my-agent");
        let mut opts = options(dir.path(), ChannelKind::Slack);
        opts.slack_credentials = SlackCredentials::Environment;
        ensure_channel(opts).await.expect("ensure");
        let env_example = std::fs::read_to_string(dir.path().join(".env.example")).expect("read");
        assert!(env_example.contains("SLACK_BOT_TOKEN="));
        assert!(env_example.contains("SLACK_SIGNING_SECRET="));
    }

    #[tokio::test]
    async fn scaffolds_the_web_chat_client_and_registers_the_workspace_member() {
        let dir = tempfile::tempdir().expect("tempdir");
        seed_project(dir.path(), "my-agent");
        let result = ensure_channel(options(dir.path(), ChannelKind::Adam))
            .await
            .expect("ensure");
        let ChannelMutationResult::Adam(result) = result else {
            panic!("expected adam result");
        };
        assert_eq!(result.action, ChannelMutationAction::Created);
        assert!(dir.path().join("web/Cargo.toml").exists());
        let root_manifest = std::fs::read_to_string(dir.path().join("Cargo.toml")).expect("read");
        assert!(root_manifest.contains("[workspace]"));
        assert!(root_manifest.contains("\"web\""));
    }

    #[tokio::test]
    async fn the_web_chat_client_follows_a_local_checkout_project() {
        let dir = tempfile::tempdir().expect("tempdir");
        std::fs::write(
            dir.path().join("Cargo.toml"),
            "[package]\nname = \"my-agent\"\n\n[dependencies]\nadam = { path = \"/checkout/crates/adam\" }\n",
        )
        .expect("seed");
        ensure_channel(options(dir.path(), ChannelKind::Adam))
            .await
            .expect("ensure");
        let web_manifest =
            std::fs::read_to_string(dir.path().join("web/Cargo.toml")).expect("read");
        assert!(
            web_manifest.contains("adam-client = { path = \"/checkout/crates/adam-client\" }"),
            "{web_manifest}"
        );
    }

    #[tokio::test]
    async fn skips_an_existing_web_chat_client_without_force() {
        let dir = tempfile::tempdir().expect("tempdir");
        seed_project(dir.path(), "my-agent");
        std::fs::create_dir_all(dir.path().join("web")).expect("mkdir");
        std::fs::write(dir.path().join("web/Cargo.toml"), "# existing\n").expect("seed");
        let result = ensure_channel(options(dir.path(), ChannelKind::Adam))
            .await
            .expect("ensure");
        let ChannelMutationResult::Adam(result) = result else {
            panic!("expected adam result");
        };
        assert_eq!(result.action, ChannelMutationAction::Skipped);
    }

    #[tokio::test]
    async fn refuses_an_unsupported_channel_kind() {
        let dir = tempfile::tempdir().expect("tempdir");
        seed_project(dir.path(), "my-agent");
        let error = ensure_channel(options(dir.path(), ChannelKind::Discord))
            .await
            .expect_err("refused");
        assert!(error.to_string().contains("Discord"));
    }
}
