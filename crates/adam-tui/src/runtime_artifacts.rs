//! Port of eve's `services/dev-client.ts` `LocalDevelopmentRuntimeArtifactRefresher`: tracks the
//! local dev server's runtime-artifact revision (the token the authored-source watcher bumps on
//! every recompile) so the TUI can refresh its presentation before the next turn.
//!
//! The dev routes themselves are [`adam_client::dev_routes`]; this is the revision memory eve's
//! runner keeps on top of them. Each refresh returns the change it observed instead of taking
//! eve's `onRuntimeArtifactsChanged` callback, and the caller reacts to it.

use adam_client::client::SessionContext;
use adam_client::dev_routes::{
    is_local_development_server_url, read_development_runtime_artifacts_revision,
    rebuild_development_runtime_artifacts,
};
use parking_lot::Mutex;

/// A revision change one refresh observed (eve's `DevelopmentRuntimeArtifactChange`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RuntimeArtifactChange {
    /// The revision remembered before this refresh.
    pub previous_revision: String,
    /// The revision the server reports now.
    pub revision: String,
}

/// eve's `DevelopmentRuntimeArtifactRefresher` for a local dev server.
pub struct RuntimeArtifactRefresher {
    is_local: bool,
    context: SessionContext,
    revision: Mutex<Option<String>>,
}

impl std::fmt::Debug for RuntimeArtifactRefresher {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RuntimeArtifactRefresher")
            .field("is_local", &self.is_local)
            .field("revision", &*self.revision.lock())
            .finish_non_exhaustive()
    }
}

impl RuntimeArtifactRefresher {
    /// A refresher for `server_url`, talking through `context` (eve's
    /// `createDevelopmentRuntimeArtifactRefresher`). A non-local server never refreshes.
    #[must_use]
    pub fn new(server_url: &str, context: SessionContext) -> Self {
        Self {
            is_local: is_local_development_server_url(server_url),
            context,
            revision: Mutex::new(None),
        }
    }

    /// Clears the remembered revision.
    pub fn clear(&self) {
        *self.revision.lock() = None;
    }

    /// Refreshes the revision before a normal turn. Only a new message (not an answer to a
    /// parked request) rebuilds.
    pub async fn refresh(
        &self,
        has_message: bool,
        has_input_responses: bool,
    ) -> Option<RuntimeArtifactChange> {
        if !has_message || has_input_responses {
            return None;
        }
        self.refresh_runtime_artifacts(true, false).await
    }

    /// Checks for a revision change while the UI is idle.
    pub async fn refresh_idle(&self) -> Option<RuntimeArtifactChange> {
        self.refresh_runtime_artifacts(false, false).await
    }

    /// Forces one rebuild after a local setup action wrote authored source.
    pub async fn refresh_after_source_change(&self) -> Option<RuntimeArtifactChange> {
        self.refresh_runtime_artifacts(true, true).await
    }

    async fn refresh_runtime_artifacts(
        &self,
        rebuild: bool,
        force: bool,
    ) -> Option<RuntimeArtifactChange> {
        if !self.is_local {
            return None;
        }
        let rebuilt = if rebuild {
            rebuild_development_runtime_artifacts(&self.context, force).await
        } else {
            None
        };
        let revision = match rebuilt {
            Some(revision) => revision,
            None => read_development_runtime_artifacts_revision(&self.context, None).await?,
        };
        let mut remembered = self.revision.lock();
        let change = match remembered.as_ref() {
            Some(previous) if *previous != revision => Some(RuntimeArtifactChange {
                previous_revision: previous.clone(),
                revision: revision.clone(),
            }),
            _ => None,
        };
        *remembered = Some(revision);
        change
    }
}
