//! Every channel module `adam integration setup <kind>` can scaffold, rendered with sample inputs.
//!
//! Each setup renders its module from values it only learns interactively (a connector uid, a
//! bot name, webhook events). This list renders every variant through the same renderer the
//! setup calls, so a compile test can build them all in one generated project (adam-cli's
//! `tests/integration_channels_compile.rs`) without driving any vendor flow.

use crate::SetupResult;

use super::discord::setup::{DISCORD_CHANNEL_RELATIVE_PATH, render_discord_channel};
use super::github::setup::{
    GITHUB_CHANNEL_RELATIVE_PATH, GitHubWebhookEvent, render_github_channel,
};
use super::linear::setup::{LINEAR_CONNECTION_RELATIVE_PATH, render_linear_connection};
use super::linq::setup::{
    LINQ_CHANNEL_RELATIVE_PATH, render_linq_managed_channel, render_linq_portable_channel,
};
use super::photon::setup_flow::{
    PHOTON_CHANNEL_RELATIVE_PATH, render_photon_managed_channel, render_photon_portable_channel,
};
use super::shopify::setup::SHOPIFY_UCP_CHANNEL_RELATIVE_PATH;
use super::shopify::templates::SHOPIFY_UCP_CHANNEL_TEMPLATE;
use super::slack::setup::{SLACK_CHANNEL_RELATIVE_PATH, render_slack_channel};
use super::teams::setup::{TEAMS_CHANNEL_RELATIVE_PATH, render_teams_channel};

/// One scaffolded module.
#[derive(Debug, Clone)]
pub struct ScaffoldedChannel {
    /// The setup kind (`adam integration setup <kind>`).
    pub kind: &'static str,
    /// Which of the setup's templates this is (`managed`, `portable`, ...).
    pub variant: &'static str,
    /// Where the setup writes it, relative to the agent crate.
    pub relative_path: &'static str,
    pub source: String,
    /// The `adam` facade feature the module's channel needs (see
    /// [`crate::codegen::ensure_channel_feature`]), if it mounts a named channel.
    pub channel_feature: Option<&'static str>,
}

/// Every module the channel setups (and Linear's connection setup) write, one per template.
pub fn scaffolded_channels() -> SetupResult<Vec<ScaffoldedChannel>> {
    const UID: &str = "sample-connector";
    let entry = |kind, variant, relative_path, source, channel_feature| ScaffoldedChannel {
        kind,
        variant,
        relative_path,
        source,
        channel_feature,
    };
    Ok(vec![
        entry(
            "slack",
            "default",
            SLACK_CHANNEL_RELATIVE_PATH,
            render_slack_channel(),
            Some(super::slack::setup::SLACK_CHANNEL_FEATURE),
        ),
        entry(
            "slack",
            "stored",
            SLACK_CHANNEL_RELATIVE_PATH,
            super::slack::setup::render_stored_slack_channel()?,
            Some(super::slack::setup::SLACK_CHANNEL_FEATURE),
        ),
        entry(
            "discord",
            "managed",
            DISCORD_CHANNEL_RELATIVE_PATH,
            render_discord_channel()?,
            Some(super::discord::setup::DISCORD_CHANNEL_FEATURE),
        ),
        entry(
            "github",
            "managed",
            GITHUB_CHANNEL_RELATIVE_PATH,
            render_github_channel(
                "adam-bot",
                &[
                    GitHubWebhookEvent::IssueComment,
                    GitHubWebhookEvent::PullRequest,
                ],
            )?,
            Some(super::github::setup::GITHUB_CHANNEL_FEATURE),
        ),
        entry(
            "gitlab",
            "portable",
            super::gitlab::setup::GITLAB_CHANNEL_RELATIVE_PATH,
            super::gitlab::setup::render_gitlab_channel(),
            Some(super::gitlab::setup::GITLAB_CHANNEL_FEATURE),
        ),
        entry(
            "linear",
            "connection",
            LINEAR_CONNECTION_RELATIVE_PATH,
            render_linear_connection(UID)?,
            None,
        ),
        entry(
            "linq",
            "managed",
            LINQ_CHANNEL_RELATIVE_PATH,
            render_linq_managed_channel()?,
            Some(super::linq::setup::LINQ_CHANNEL_FEATURE),
        ),
        entry(
            "linq",
            "portable",
            LINQ_CHANNEL_RELATIVE_PATH,
            render_linq_portable_channel()?,
            Some(super::linq::setup::LINQ_CHANNEL_FEATURE),
        ),
        entry(
            "photon",
            "managed",
            PHOTON_CHANNEL_RELATIVE_PATH,
            render_photon_managed_channel()?,
            Some(super::photon::setup_flow::PHOTON_CHANNEL_FEATURE),
        ),
        entry(
            "photon",
            "portable",
            PHOTON_CHANNEL_RELATIVE_PATH,
            render_photon_portable_channel()?,
            Some(super::photon::setup_flow::PHOTON_CHANNEL_FEATURE),
        ),
        entry(
            "teams",
            "managed",
            TEAMS_CHANNEL_RELATIVE_PATH,
            render_teams_channel()?,
            Some(super::teams::setup::TEAMS_CHANNEL_FEATURE),
        ),
        entry(
            "shopify",
            "ucp",
            SHOPIFY_UCP_CHANNEL_RELATIVE_PATH,
            SHOPIFY_UCP_CHANNEL_TEMPLATE.to_string(),
            None,
        ),
    ])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_scaffolded_channel_wraps_its_export() {
        let channels = scaffolded_channels().expect("renders");
        assert!(channels.len() >= 10);
        for channel in channels.iter().filter(|channel| channel.kind != "linear") {
            assert!(
                channel.source.contains(".into_export()"),
                "{} ({}) does not wrap its channel into an export:\n{}",
                channel.kind,
                channel.variant,
                channel.source
            );
        }
    }
}
