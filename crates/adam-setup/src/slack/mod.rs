//! Slack app provisioning (eve `setup/slackbot.ts`, `setup/slack-connect.ts`,
//! `setup/slack-connect-create.ts`, `setup/slack-connect-lifecycle.ts`).
//!
//! eve provisions a Slackbot through Vercel Connect: `vercel connect create
//! slack`, poll the connector's detail for `data.slackTeam`, attach this
//! project as the trigger destination, and clean up an abandoned attempt.
//!
//! adam has no Vercel Connect, so the same lifecycle runs against Slack
//! directly, brokered by `adam-oauth`: create the app from an **app manifest**
//! (`apps.manifest.create` with the user's configuration token), send the user
//! to the install URL, poll `auth.test` / `apps.connections.open` until the
//! workspace install lands, then store the bot and app tokens in the broker's
//! vault and record the app id in the agent's `channels/slack.rs`.
//!
//! The states below are eve's, renamed only where "connector" became "app".

pub mod connect;
pub mod connect_create;
pub mod connect_lifecycle;
pub mod slackbot;

use serde::{Deserialize, Serialize};

pub use connect::{
    SlackAppDetails, SlackAppRef, SlackWorkspaceConnection, parse_created_slack_app,
    parse_slack_app_details, pick_slack_app, slack_message_deep_link,
};
pub use connect_create::{SlackAppCreateDeps, SlackAppCreateResult, create_slack_app};
pub use connect_lifecycle::{
    SLACK_APP_RECORD_SCOPE, SLACK_CHANNEL_DEFAULT_ROUTE, SlackAppAttachmentResult,
    SlackAppCleanupResult, SlackAppDeleteDeps, SlackAppLookup, SlackManifestUpdateDeps,
    attach_slack_app, cleanup_created_attempt, detach_slack_app, find_slack_app,
    forget_local_slack_app, list_local_slack_apps, remember_local_slack_app,
};
pub use slackbot::{
    CheckSlackInstallation, Delay, PatchSlackChannelAppId, ProvisionSlackbotOptions, SelectAppFn,
    SlackAppSelection, SlackbotProvisionDeps, provision_slackbot, real_delay,
    reconcile_slack_app_id,
};

// The submodules below own the rest of the contract; this module owns only the
// result type both the integrations tier and the slackbot orchestrator speak:
//
// - `connect`: `SlackAppRef`, `SlackWorkspaceConnection`, and the pure parsers
//   for Slack API payloads (eve `slack-connect.ts`);
// - `connect_create`: `create_slack_app` from an app manifest (eve
//   `slack-connect-create.ts`);
// - `connect_lifecycle`: find / attach / detach / cleanup and the workspace
//   install poll (eve `slack-connect-lifecycle.ts`);
// - `slackbot`: `provision_slackbot(log, project_root, slug, options)` and
//   `reconcile_slack_app_id(log, project_root, &ProvisionSlackbotResult,
//   expected_app_id)` (eve `slackbot.ts`).

/// Outcome of the create-and-install sequence for a Slackbot (eve
/// `ProvisionSlackbotResult`). The discriminant is the complete lifecycle
/// state: `Attached` means an app exists, this agent is registered as its
/// event destination, and the app is installed into a Slack workspace.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "kebab-case")]
pub enum ProvisionSlackbotResult {
    /// The existing-app lookup failed, so nothing was created.
    AppLookupFailed,
    CreateFailed,
    Cancelled,
    /// An app already existed but was never installed into a workspace.
    ExistingNotInstalled {
        app_id: String,
    },
    /// An abandoned attempt may still exist; callers must stop.
    CleanupFailed {
        app_ids: Vec<String>,
    },
    /// The previous event destination could not be removed.
    DetachFailed {
        app_id: String,
    },
    /// This agent could not be registered as the event destination.
    AttachFailed {
        app_id: String,
    },
    /// The workspace-install deadline elapsed and the attempt was cleaned up.
    NotInstalled,
    InstallationCheckFailed {
        app_id: String,
    },
    Attached {
        app_id: String,
        /// Deep link that opens a DM compose with the bot.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        chat_url: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        workspace_name: Option<String>,
    },
}

impl ProvisionSlackbotResult {
    /// The app id this outcome names, when it names one.
    pub fn app_id(&self) -> Option<&str> {
        match self {
            Self::ExistingNotInstalled { app_id }
            | Self::DetachFailed { app_id }
            | Self::AttachFailed { app_id }
            | Self::InstallationCheckFailed { app_id }
            | Self::Attached { app_id, .. } => Some(app_id),
            _ => None,
        }
    }

    pub fn is_attached(&self) -> bool {
        matches!(self, Self::Attached { .. })
    }
}
