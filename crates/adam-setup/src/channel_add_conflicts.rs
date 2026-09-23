//! Refusing to scaffold a channel another module already owns
//! (eve `setup/channel-add-conflicts.ts`).
//!
//! eve compiles the authored channel modules and reads their registered routes
//! and adapter kinds, because a TypeScript module can be imported at setup
//! time. An adam channel module is Rust: importing it means building the agent
//! crate, which setup must not require. So the same facts are gathered by
//! reading the sources — the channel constructors and route paths a generated
//! module would collide with are literal in the file, exactly as the scaffold
//! writes them — and the conflict rules above that are eve's, unchanged.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use serde::{Deserialize, Serialize};

use crate::state::ChannelKind;
use crate::{SetupError, SetupResult};

/// The session route the web channel registers.
pub const SESSION_ROUTE_PATH: &str = adam_protocol::routes::EVE_SESSION_ROUTE_PATH;

/// The logical path the scaffolder writes the web channel to.
pub const SCAFFOLDED_WEB_CHANNEL_PATH: &str = "channels/adam.rs";
/// The logical path the scaffolder writes the Slack channel to.
pub const SCAFFOLDED_SLACK_CHANNEL_PATH: &str = "channels/slack.rs";

/// Reasons that make scaffoldable channel kinds unavailable in a picker
/// (eve `DisabledChannelReasons`).
pub type DisabledChannelReasons = BTreeMap<ChannelKind, String>;

/// Existing authored registrations that affect the scaffolded channel picker
/// or would conflict with a generated channel module.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExistingChannelRegistrations {
    pub disabled_channel_reasons: DisabledChannelReasons,
    pub web_route_owners: Vec<String>,
    pub slack_owners: Vec<String>,
    /// Whether the web client is already in place. Owning the session route
    /// alone does not imply the client: every scaffolded agent has
    /// `channels/adam.rs` for the dev REPL, while the client only arrives via
    /// `--web` or the web integration.
    pub web_app_present: bool,
}

/// What one authored channel source registers.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ChannelSourceFacts {
    pub owns_session_route: bool,
    pub is_slack_channel: bool,
}

/// Reads the registrations out of one channel module's source.
pub fn inspect_channel_source(source: &str) -> ChannelSourceFacts {
    let stripped = strip_comments(source);
    ChannelSourceFacts {
        // Either the framework's own session channel, or a hand-written route
        // literal for the same path.
        owns_session_route: stripped.contains("eve_channel")
            || stripped.contains("adam_channel_eve")
            || stripped.contains("channels::eve::")
            || stripped.contains(SESSION_ROUTE_PATH)
            || stripped.contains("EVE_SESSION_ROUTE_PATH"),
        is_slack_channel: stripped.contains("slack_channel")
            || stripped.contains("adam_channel_slack")
            || stripped.contains("channels::slack")
            || stripped.contains("SlackChannel"),
    }
}

/// Removes `//` and `/* */` comments so a mention in prose is not a conflict.
fn strip_comments(source: &str) -> String {
    let mut out = String::with_capacity(source.len());
    let mut chars = source.chars().peekable();
    let mut in_block = false;
    while let Some(ch) = chars.next() {
        if in_block {
            if ch == '*' && chars.peek() == Some(&'/') {
                chars.next();
                in_block = false;
            }
            continue;
        }
        if ch == '/' {
            match chars.peek() {
                Some('/') => {
                    for next in chars.by_ref() {
                        if next == '\n' {
                            out.push('\n');
                            break;
                        }
                    }
                    continue;
                }
                Some('*') => {
                    chars.next();
                    in_block = true;
                    continue;
                }
                _ => {}
            }
        }
        out.push(ch);
    }
    out
}

/// Whether the project already carries the Rust web client.
pub async fn is_web_client_project(project_root: &Path) -> bool {
    if crate::path_exists::path_exists(project_root.join("web")).await {
        return true;
    }
    match tokio::fs::read_to_string(project_root.join("Cargo.toml")).await {
        Ok(text) => text.contains("adam-web"),
        Err(_) => false,
    }
}

/// Inspects the authored channel sources so custom filenames still disable the
/// scaffold option for the channel behavior they register.
pub async fn inspect_existing_channel_registrations(
    project_root: &Path,
) -> SetupResult<ExistingChannelRegistrations> {
    let agent_root = project_root.join("agent");
    let channels_root = agent_root.join("channels");
    let mut web_route_owners: BTreeSet<String> = BTreeSet::new();
    let mut slack_owners: BTreeSet<String> = BTreeSet::new();

    if let Ok(mut entries) = tokio::fs::read_dir(&channels_root).await {
        while let Some(entry) = entries
            .next_entry()
            .await
            .map_err(|error| SetupError::io(format!("read {}", channels_root.display()), error))?
        {
            let path = entry.path();
            if path.extension().and_then(|extension| extension.to_str()) != Some("rs") {
                continue;
            }
            let Some(name) = path.file_name().and_then(|name| name.to_str()) else {
                continue;
            };
            let logical_path = format!("channels/{name}");
            let Ok(source) = tokio::fs::read_to_string(&path).await else {
                continue;
            };
            let facts = inspect_channel_source(&source);
            if facts.owns_session_route {
                web_route_owners.insert(logical_path.clone());
            }
            if facts.is_slack_channel {
                slack_owners.insert(logical_path);
            }
        }
    }

    let mut disabled_channel_reasons = DisabledChannelReasons::new();
    if web_route_owners
        .iter()
        .any(|logical_path| logical_path != SCAFFOLDED_WEB_CHANNEL_PATH)
    {
        disabled_channel_reasons.insert(
            ChannelKind::Adam,
            format!("POST {SESSION_ROUTE_PATH} already registered"),
        );
    }
    if !slack_owners.is_empty() {
        disabled_channel_reasons.insert(
            ChannelKind::Slack,
            "Slack channel already registered".to_string(),
        );
    }

    Ok(ExistingChannelRegistrations {
        disabled_channel_reasons,
        web_route_owners: web_route_owners.into_iter().collect(),
        slack_owners: slack_owners.into_iter().collect(),
        web_app_present: is_web_client_project(project_root).await,
    })
}

/// Rejects scaffolding when another authored module already owns behavior
/// emitted by the generated channel module.
pub fn assert_can_add_selected_channels(
    selected_channels: &[ChannelKind],
    registrations: &ExistingChannelRegistrations,
) -> SetupResult<()> {
    if selected_channels.contains(&ChannelKind::Adam)
        && let Some(owner) = registrations
            .web_route_owners
            .iter()
            .find(|logical_path| *logical_path != SCAFFOLDED_WEB_CHANNEL_PATH)
    {
        return Err(SetupError::message(format!(
            "Cannot scaffold web chat because agent/{owner} already defines POST {SESSION_ROUTE_PATH}. Web chat scaffolds the same adam session routes."
        )));
    }
    if selected_channels.contains(&ChannelKind::Slack)
        && let Some(owner) = registrations
            .slack_owners
            .iter()
            .find(|logical_path| *logical_path != SCAFFOLDED_SLACK_CHANNEL_PATH)
    {
        return Err(SetupError::message(format!(
            "Cannot scaffold Slack because agent/{owner} already defines a Slack channel. Slack scaffolding would register the channel again."
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn write_channel(root: &Path, name: &str, source: &str) {
        let channels = root.join("agent/channels");
        std::fs::create_dir_all(&channels).expect("mkdir");
        std::fs::write(channels.join(name), source).expect("write");
    }

    #[test]
    fn reads_the_session_route_out_of_a_source() {
        assert!(inspect_channel_source("adam::eve_channel()").owns_session_route);
        assert!(inspect_channel_source("post(\"/eve/v1/session\", handler)").owns_session_route);
        assert!(!inspect_channel_source("get(\"/hello\", handler)").owns_session_route);
    }

    #[test]
    fn reads_a_slack_channel_out_of_a_source() {
        assert!(inspect_channel_source("adam::slack_channel(..)").is_slack_channel);
        assert!(!inspect_channel_source("adam::eve_channel()").is_slack_channel);
        let facade = inspect_channel_source(
            "adam::export!(adam::channels::slack::slack_channel::slack_channel(config).into_export());",
        );
        assert!(facade.is_slack_channel);
        assert!(!facade.owns_session_route);
        assert!(
            inspect_channel_source("adam::channels::eve::channel::eve_channel(input)")
                .owns_session_route
        );
    }

    #[test]
    fn a_mention_in_a_comment_is_not_a_registration() {
        assert!(!inspect_channel_source("// slack_channel goes here later").is_slack_channel);
        assert!(
            !inspect_channel_source("/* eve_channel is the framework's own */").owns_session_route
        );
    }

    #[tokio::test]
    async fn an_empty_project_disables_nothing() {
        let dir = tempfile::tempdir().expect("tempdir");
        let registrations = inspect_existing_channel_registrations(dir.path())
            .await
            .expect("inspect");
        assert!(registrations.disabled_channel_reasons.is_empty());
        assert!(!registrations.web_app_present);
    }

    #[tokio::test]
    async fn the_scaffolded_web_channel_does_not_disable_itself() {
        let dir = tempfile::tempdir().expect("tempdir");
        write_channel(dir.path(), "adam.rs", "adam::eve_channel()");
        let registrations = inspect_existing_channel_registrations(dir.path())
            .await
            .expect("inspect");
        assert_eq!(registrations.web_route_owners, vec!["channels/adam.rs"]);
        assert!(registrations.disabled_channel_reasons.is_empty());
        assert!(assert_can_add_selected_channels(&[ChannelKind::Adam], &registrations).is_ok());
    }

    #[tokio::test]
    async fn a_custom_module_owning_the_session_route_disables_web() {
        let dir = tempfile::tempdir().expect("tempdir");
        write_channel(
            dir.path(),
            "custom.rs",
            "post(\"/eve/v1/session\", handler)",
        );
        let registrations = inspect_existing_channel_registrations(dir.path())
            .await
            .expect("inspect");
        assert_eq!(
            registrations
                .disabled_channel_reasons
                .get(&ChannelKind::Adam)
                .map(String::as_str),
            Some("POST /eve/v1/session already registered")
        );
        let error = assert_can_add_selected_channels(&[ChannelKind::Adam], &registrations)
            .expect_err("conflict");
        assert!(error.to_string().contains("agent/channels/custom.rs"));
    }

    #[tokio::test]
    async fn a_custom_slack_module_disables_slack() {
        let dir = tempfile::tempdir().expect("tempdir");
        write_channel(dir.path(), "chat.rs", "adam::slack_channel(..)");
        let registrations = inspect_existing_channel_registrations(dir.path())
            .await
            .expect("inspect");
        assert!(
            registrations
                .disabled_channel_reasons
                .contains_key(&ChannelKind::Slack)
        );
        assert!(assert_can_add_selected_channels(&[ChannelKind::Slack], &registrations).is_err());
    }

    #[tokio::test]
    async fn the_scaffolded_slack_module_does_not_conflict_with_itself() {
        let dir = tempfile::tempdir().expect("tempdir");
        write_channel(dir.path(), "slack.rs", "adam::slack_channel(..)");
        let registrations = inspect_existing_channel_registrations(dir.path())
            .await
            .expect("inspect");
        assert!(assert_can_add_selected_channels(&[ChannelKind::Slack], &registrations).is_ok());
    }

    #[tokio::test]
    async fn detects_the_web_client() {
        let dir = tempfile::tempdir().expect("tempdir");
        std::fs::write(
            dir.path().join("Cargo.toml"),
            "[dependencies]\nadam-web = \"0.1\"\n",
        )
        .expect("write");
        assert!(is_web_client_project(dir.path()).await);
    }
}
