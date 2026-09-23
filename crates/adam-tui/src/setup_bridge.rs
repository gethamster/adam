//! The `SetupBridge` seam.
//!
//! eve's TUI imports the setup wizard directly (`#setup/*`) for `/login`, `/add`, `/model`
//! credential refresh, `/deploy`, and the startup setup-issue checks. `adam-setup` exists, but the
//! dependency direction would be wrong for `adam-tui` to depend on it directly: the TUI is
//! presentation, the wizard drives external services, and `xtask check-deps`'s `TUI_ALLOWED` list
//! does not include `adam-setup`. So adam-tui declares the operations it needs and `adam-cli`
//! supplies the real implementation (`adam_cli::setup_tui_bridge::AdamSetupTuiBridge`, wired in as
//! `AdamTuiBridge`'s `setup`) — [`UnavailableSetupBridge`] below remains the default for callers
//! (tests, other embedders) that never construct one.
//!
//! Everything the bridge returns is plain data the panels render; everything it takes is either
//! plain data or the [`crate::setup_flow::SetupFlowRenderer`] trait object the TUI itself
//! implements, so a flow can ask its questions through the live TUI panel.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use crate::setup_flow::SetupFlowRenderer;
use crate::setup_issues::SetupIssue;

/// A boxed future returned by a bridge call.
pub type BridgeFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// What one bridged setup flow produced.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SetupOutcome {
    /// The flow finished and changed something; `summary` is the transcript line.
    Completed {
        /// One line describing what changed, already in eve's wording.
        summary: String,
        /// Whether the dev server must restart to pick the change up.
        requires_restart: bool,
    },
    /// The flow finished without changing anything.
    NoChange {
        /// One line explaining why.
        summary: String,
    },
    /// The user backed out (Esc / Ctrl+C inside the panel).
    Cancelled,
    /// The flow failed.
    Failed {
        /// The message the transcript shows.
        message: String,
    },
}

impl SetupOutcome {
    /// The transcript line, if the outcome has one.
    #[must_use]
    pub fn summary(&self) -> Option<&str> {
        match self {
            Self::Completed { summary, .. } | Self::NoChange { summary } => Some(summary),
            Self::Failed { message } => Some(message),
            Self::Cancelled => None,
        }
    }

    /// Whether the outcome is a failure.
    #[must_use]
    pub fn is_failure(&self) -> bool {
        matches!(self, Self::Failed { .. })
    }
}

/// One entry in `/add`'s registry listing.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RegistryEntry {
    /// The install name, e.g. `slack`.
    pub name: String,
    /// One-line description.
    pub description: String,
    /// The registry namespace or publisher, when the entry is not first-party.
    pub namespace: Option<String>,
    /// Whether the entry is already installed.
    pub installed: bool,
}

/// What `adam-cli` must supply for the TUI's setup-adjacent commands.
///
/// Every method takes the live renderer so the flow's questions appear inside the TUI's setup
/// panel rather than on a second, competing prompt surface.
pub trait SetupBridge: Send + Sync + 'static {
    /// `/login` — connect a model provider.
    fn login<'a>(&'a self, renderer: &'a dyn SetupFlowRenderer) -> BridgeFuture<'a, SetupOutcome>;

    /// `/add [name]` — add an integration from the registry. An empty `query` opens the search.
    fn add<'a>(
        &'a self,
        renderer: &'a dyn SetupFlowRenderer,
        query: &'a str,
    ) -> BridgeFuture<'a, SetupOutcome>;

    /// `/deploy` — deploy the agent.
    fn deploy<'a>(&'a self, renderer: &'a dyn SetupFlowRenderer) -> BridgeFuture<'a, SetupOutcome>;

    /// The first-run wizard the TUI embeds when the workspace is not configured yet.
    fn run_wizard<'a>(
        &'a self,
        renderer: &'a dyn SetupFlowRenderer,
    ) -> BridgeFuture<'a, SetupOutcome>;

    /// Refreshes provider credentials after `/model` picked a model the workspace cannot reach.
    fn refresh_credentials<'a>(
        &'a self,
        renderer: &'a dyn SetupFlowRenderer,
        provider: &'a str,
    ) -> BridgeFuture<'a, SetupOutcome>;

    /// The setup problems the TUI reports at startup (missing credentials, unlinked project…).
    fn setup_issues(&self) -> BridgeFuture<'_, Vec<SetupIssue>>;

    /// The registry entries `/add` offers for `query` (empty lists everything).
    fn registry_entries<'a>(&'a self, query: &'a str) -> BridgeFuture<'a, Vec<RegistryEntry>>;

    /// The structured flows `/add`, `/deploy` and the CLI installer run through (eve's
    /// `flows`), when the host has them. A flow left `None` falls back to this bridge's coarse
    /// [`SetupOutcome`] methods.
    fn setup_flows(&self) -> crate::setup_commands::TuiSetupFlows {
        crate::setup_commands::TuiSetupFlows::default()
    }
}

/// A bridge that declines every flow, used when `adam-cli` did not supply one (a remote target,
/// or `adam dev --no-setup`). Every command reports eve's "not available here" wording rather
/// than silently doing nothing.
#[derive(Debug, Clone, Copy, Default)]
pub struct UnavailableSetupBridge;

impl UnavailableSetupBridge {
    /// The line an unavailable command prints.
    #[must_use]
    pub fn message(command: &str) -> String {
        format!("/{command} is not available for this target")
    }

    fn declined(command: &'static str) -> SetupOutcome {
        SetupOutcome::NoChange {
            summary: Self::message(command),
        }
    }
}

impl SetupBridge for UnavailableSetupBridge {
    fn login<'a>(&'a self, _renderer: &'a dyn SetupFlowRenderer) -> BridgeFuture<'a, SetupOutcome> {
        Box::pin(std::future::ready(Self::declined("login")))
    }

    fn add<'a>(
        &'a self,
        _renderer: &'a dyn SetupFlowRenderer,
        _query: &'a str,
    ) -> BridgeFuture<'a, SetupOutcome> {
        Box::pin(std::future::ready(Self::declined("add")))
    }

    fn deploy<'a>(
        &'a self,
        _renderer: &'a dyn SetupFlowRenderer,
    ) -> BridgeFuture<'a, SetupOutcome> {
        Box::pin(std::future::ready(Self::declined("deploy")))
    }

    fn run_wizard<'a>(
        &'a self,
        _renderer: &'a dyn SetupFlowRenderer,
    ) -> BridgeFuture<'a, SetupOutcome> {
        Box::pin(std::future::ready(SetupOutcome::NoChange {
            summary: "Setup is not available for this target".to_string(),
        }))
    }

    fn refresh_credentials<'a>(
        &'a self,
        _renderer: &'a dyn SetupFlowRenderer,
        _provider: &'a str,
    ) -> BridgeFuture<'a, SetupOutcome> {
        Box::pin(std::future::ready(Self::declined("login")))
    }

    fn setup_issues(&self) -> BridgeFuture<'_, Vec<SetupIssue>> {
        Box::pin(std::future::ready(Vec::new()))
    }

    fn registry_entries<'a>(&'a self, _query: &'a str) -> BridgeFuture<'a, Vec<RegistryEntry>> {
        Box::pin(std::future::ready(Vec::new()))
    }
}

/// A shared handle to the active bridge.
pub type SharedSetupBridge = Arc<dyn SetupBridge>;

/// The default bridge: [`UnavailableSetupBridge`].
#[must_use]
pub fn unavailable_bridge() -> SharedSetupBridge {
    Arc::new(UnavailableSetupBridge)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unavailable_bridge_declines_with_eve_wording() {
        assert_eq!(
            UnavailableSetupBridge::message("deploy"),
            "/deploy is not available for this target"
        );
    }

    #[test]
    fn outcome_summaries() {
        assert_eq!(
            SetupOutcome::Completed {
                summary: "Connected".into(),
                requires_restart: true
            }
            .summary(),
            Some("Connected")
        );
        assert_eq!(SetupOutcome::Cancelled.summary(), None);
        assert!(
            SetupOutcome::Failed {
                message: "boom".into()
            }
            .is_failure()
        );
    }
}
