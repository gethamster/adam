//! The in-memory state threaded through every setup box (eve `setup/state.ts`).
//!
//! eve's state is shaped around a Vercel project: create/link a project, then
//! inherit its AI Gateway OIDC credential. adam self-hosts, so the same three
//! decisions survive with self-host meanings:
//!
//! | eve | adam |
//! | --- | --- |
//! | `vercelProject: ResolvedVercelProject` | [`ResolvedDeployTarget`] — docker, systemd, fly or ssh |
//! | `aiGateway: ResolvedAiGateway` | [`ResolvedCredential`] — a gateway key, a provider key, or none |
//! | `aiGatewayCredentials` | [`ResolvedCredentialStore`] — where the key was written |
//!
//! Everything else (the setup mode, the chat preference, the connection plans,
//! the resolved project path, the deployment-pending gate) is eve's, unchanged.

use serde::{Deserialize, Serialize};

use crate::deploy::{DeployResolution, DeployTargetKind, is_deploy_resolved};

/// The `"."` sentinel: scaffold into the current directory.
pub const CURRENT_DIRECTORY_PROJECT_NAME: &str = ".";

/// A channel the scaffolder can wire into a new agent.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ChannelKind {
    Adam,
    Slack,
    Discord,
    Github,
    Gitlab,
    Linear,
    Teams,
    Telegram,
    Twilio,
    Linq,
    Photon,
    Mcp,
}

impl ChannelKind {
    pub fn slug(self) -> &'static str {
        match self {
            Self::Adam => "adam",
            Self::Slack => "slack",
            Self::Discord => "discord",
            Self::Github => "github",
            Self::Gitlab => "gitlab",
            Self::Linear => "linear",
            Self::Teams => "teams",
            Self::Telegram => "telegram",
            Self::Twilio => "twilio",
            Self::Linq => "linq",
            Self::Photon => "photon",
            Self::Mcp => "mcp",
        }
    }

    pub fn label(self) -> &'static str {
        match self {
            Self::Adam => "Web Chat",
            Self::Slack => "Slack",
            Self::Discord => "Discord",
            Self::Github => "GitHub",
            Self::Gitlab => "GitLab",
            Self::Linear => "Linear",
            Self::Teams => "Microsoft Teams",
            Self::Telegram => "Telegram",
            Self::Twilio => "Twilio (SMS)",
            Self::Linq => "Linq",
            Self::Photon => "Photon",
            Self::Mcp => "MCP server",
        }
    }

    pub fn from_slug(slug: &str) -> Option<Self> {
        [
            Self::Adam,
            Self::Slack,
            Self::Discord,
            Self::Github,
            Self::Gitlab,
            Self::Linear,
            Self::Teams,
            Self::Telegram,
            Self::Twilio,
            Self::Linq,
            Self::Photon,
            Self::Mcp,
        ]
        .into_iter()
        .find(|kind| kind.slug() == slug)
    }
}

/// Where the user wants to chat with the agent after scaffolding finishes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ChatPreference {
    Web,
    Slack,
    Repl,
    Api,
    Skip,
}

/// The dotenv file a credential is written to.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum EnvFile {
    #[serde(rename = ".env.local")]
    #[default]
    Local,
    #[serde(rename = ".env")]
    Plain,
}

impl EnvFile {
    pub fn file_name(self) -> &'static str {
        match self {
            Self::Local => ".env.local",
            Self::Plain => ".env",
        }
    }
}

/// Where a resolved model credential actually landed (eve
/// `ResolvedAiGatewayCredentials`). adam adds the OS keychain, which eve has no
/// equivalent for.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "kebab-case")]
pub enum ResolvedCredentialStore {
    #[default]
    Unresolved,
    /// Written to a dotenv file in the project.
    ApiKey { env_file: EnvFile },
    /// Stored in the OS credential store under this account name.
    Keyring { account: String },
    /// Held as an OAuth token by the broker (ChatGPT / Claude subscription).
    OAuth { provider: String },
}

/// The scaffold directory. `in_place` is the directory decision (scaffold into
/// the target directory itself vs a `./<agent_name>` child). The target box
/// resolves the path before the scaffold box writes it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "kebab-case")]
pub enum ResolvedProjectPath {
    Unresolved { in_place: bool },
    Resolved { in_place: bool, path: String },
}

impl Default for ResolvedProjectPath {
    fn default() -> Self {
        Self::Unresolved { in_place: false }
    }
}

impl ResolvedProjectPath {
    pub fn in_place(&self) -> bool {
        match self {
            Self::Unresolved { in_place } | Self::Resolved { in_place, .. } => *in_place,
        }
    }

    pub fn path(&self) -> Option<&str> {
        match self {
            Self::Resolved { path, .. } => Some(path),
            Self::Unresolved { .. } => None,
        }
    }
}

/// The `--non-interactive` deploy flags. Read ONLY on the headless path (see
/// [`ProvisioningMode`]): an interactive run prompts for these decisions
/// instead, so the args never reach the prompt code.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArgsHeadlessProject {
    /// Do not create, link or deploy a deploy target.
    #[serde(default)]
    pub skip_deploy: bool,
    /// Deploy target kind. `None` = the plan's default (docker).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target: Option<DeployTargetKind>,
    /// Existing deployment name to link. `None` = create one named after the agent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project: Option<String>,
}

/// The `--non-interactive` model-credential flags.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArgsHeadlessCredential {
    /// Model API key (gateway or provider). `None` = resolve from the keychain.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub api_key: Option<String>,
}

/// Provisioning mode for the resolve-provisioning and preflight boxes. The
/// headless args live ONLY on the headless variant, so the interactive path
/// cannot read them: the type makes it unrepresentable.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "kebab-case")]
pub enum ProvisioningMode {
    Headless {
        project: ArgsHeadlessProject,
        credential: ArgsHeadlessCredential,
    },
    Interactive,
}

impl ProvisioningMode {
    pub fn is_headless(&self) -> bool {
        matches!(self, Self::Headless { .. })
    }
}

/// Stable identity of an existing deployment selected for linking.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeployTargetIdentity {
    pub id: String,
    pub name: String,
}

/// Resolved deploy decision, fully concrete. Decided once, up front, by the
/// resolve-provisioning box (eve `ResolvedVercelProject`).
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "kebab-case")]
pub enum ResolvedDeployTarget {
    #[default]
    None,
    New {
        target: DeployTargetKind,
        name: String,
    },
    Existing {
        target: DeployTargetKind,
        identity: DeployTargetIdentity,
    },
}

impl ResolvedDeployTarget {
    pub fn target(&self) -> Option<DeployTargetKind> {
        match self {
            Self::None => None,
            Self::New { target, .. } | Self::Existing { target, .. } => Some(*target),
        }
    }

    pub fn name(&self) -> Option<&str> {
        match self {
            Self::None => None,
            Self::New { name, .. } => Some(name),
            Self::Existing { identity, .. } => Some(&identity.name),
        }
    }
}

/// Resolved model-credential decision, independent of the deploy plan
/// (eve `ResolvedAiGateway`). `Inherit` reuses a credential the environment
/// already provides, `Byok` writes a gateway key, `Byop` leaves provider
/// credentials outside the gateway path.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "kebab-case")]
pub enum ResolvedCredential {
    #[default]
    Inherit,
    Byok {
        api_key: String,
    },
    Byop,
}

/// How the scaffolded agent reaches a model. `Gateway` routes through an
/// OpenAI-compatible gateway; `SelfProvider` scaffolds an inline provider
/// `byok` block reading the process environment, derived from the model picked
/// earlier in the interview (eve `WiringMode`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum WiringMode {
    #[default]
    Gateway,
    #[serde(rename = "self")]
    SelfProvider,
}

/// How much of the onboarding flow runs (eve `SetupMode`). `Complete` is the
/// full interview and provisioning sequence; `OneShot` scaffolds the base
/// template with the default model and skips everything after the scaffold.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum SetupMode {
    #[default]
    Complete,
    OneShot,
}

/// How a planned connection's connector gets provisioned.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "kebab-case")]
pub enum ConnectionProvision {
    /// Provisioned through the adam OAuth broker for this service.
    Connect {
        service: String,
    },
    /// The user pastes credentials by hand.
    ConnectManual,
    /// Print the command that finishes provisioning later.
    CommandHint {
        service: String,
    },
    None,
}

/// The connection entry a plan scaffolds: a catalog slug, or a hand-entered
/// transport.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "kebab-case")]
pub enum ConnectionInput {
    /// An entry from `adam-catalog`.
    Catalog { slug: String },
    /// A hand-entered MCP server.
    Mcp { url: String },
    /// A hand-entered OpenAPI spec.
    OpenApi { spec: String, base_url: String },
}

/// One fully-specified connection to scaffold. The select-connections box
/// resolves everything a prompt could decide during the interview, so the
/// add-connections box runs effects without prompting.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConnectionPlan {
    pub slug: String,
    pub protocol: adam_catalog::ConnectionProtocol,
    pub entry: ConnectionInput,
    pub provision: ConnectionProvision,
}

/// The in-memory state threaded through every setup box. Greenfield onboarding
/// populates every field, while in-project setup starts from the detected
/// on-disk facts and leaves the onboarding-only plans at their defaults.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct SetupState {
    pub agent_name: String,
    /// Decided by the select-setup-mode box; gates every post-scaffold box.
    pub setup_mode: SetupMode,
    pub model_id: String,
    pub model_wiring: WiringMode,
    /// Connections planned in the interview phase; scaffolded later.
    pub connection_selection: Vec<ConnectionPlan>,
    /// Channels planned in the interview phase; scaffolded later.
    pub channel_selection: Vec<ChannelKind>,
    /// Decided once by the resolve-provisioning box; executed later by the link box.
    pub deploy_target: ResolvedDeployTarget,
    /// Decided once by the resolve-provisioning box; executed by the credential box.
    pub credential: ResolvedCredential,
    pub project_path: ResolvedProjectPath,
    pub credential_store: ResolvedCredentialStore,
    pub chat: Option<ChatPreference>,

    pub deployment_dependencies_installed: bool,
    /// The linked deploy-target facts, from the link box or `adam.toml [deploy]`.
    pub project: DeployResolution,
    pub deployment_pending: bool,
}

/// The default state a fresh onboarding run starts from.
pub fn create_default_setup_state() -> SetupState {
    SetupState::default()
}

/// Whether this run has a deploy target available, planned or already linked.
pub fn has_deploy_target(state: &SetupState) -> bool {
    state.deploy_target != ResolvedDeployTarget::None || is_deploy_resolved(&state.project)
}

/// The resolved scaffold path, or an error naming the unresolved state.
pub fn require_project_path(state: &SetupState) -> crate::SetupResult<&str> {
    state
        .project_path
        .path()
        .ok_or_else(|| crate::SetupError::message("Project path has not been resolved."))
}

/// eve deep-freezes the state for a box's gather and perform faces; Rust's
/// `&SetupState` already gives that guarantee, so this snapshot exists only for
/// flows that want an explicitly detached copy.
pub fn snapshot_setup_state(state: &SetupState) -> SetupState {
    state.clone()
}
