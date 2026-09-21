//! Local-dev capability for a mounted self-modification extension
//! (`extension/local-dev-capability.ts`, the adam-self-modification report's dev seam).
//!
//! A mounted `adam::extension!` self-modification package calls
//! `adam_self_modification::extension::local_dev_capability()` to decide whether it is running
//! under `adam dev`: when it is, `edit_file`/`publish` operate directly on the authored tree
//! instead of proposing through a sandboxed git workspace + PR. `--dev`/`serve --dev` is the
//! only local-dev surface adam has today (the watcher-based `adam dev` supervisor is a later
//! crate — see the plan's roadmap), so [`NoopSourceWatcherGuard`] has nothing to suspend yet and
//! is a no-op; wiring a real watcher here later is additive.

use std::path::PathBuf;
use std::sync::Arc;

use adam_definitions::BoxFuture;
use adam_self_modification::extension::set_local_dev_capability;
use adam_self_modification::extension::subagents::agent::tools::registry_add::LocalDevCapability;

struct ServeDevCapability {
    app_root: PathBuf,
}

/// A suspended-watcher guard with nothing to resume (no dev watcher exists yet).
struct NoopSourceWatcherGuard;

impl LocalDevCapability for ServeDevCapability {
    fn app_root(&self) -> PathBuf {
        self.app_root.clone()
    }

    fn interactive_client(&self) -> bool {
        // `serve --dev` has no attached TUI/setup panel to hand the agent; only a future `adam
        // dev` supervisor (which owns a terminal) would answer `true` here.
        false
    }

    fn suspend_source(&self) -> BoxFuture<'_, Box<dyn Send>> {
        Box::pin(async { Box::new(NoopSourceWatcherGuard) as Box<dyn Send> })
    }
}

/// Installs (or clears) the process-wide local-dev capability to match `development`.
pub fn install_dev_capability(app_root: &str, development: bool) {
    if development {
        set_local_dev_capability(Some(Arc::new(ServeDevCapability {
            app_root: PathBuf::from(app_root),
        })));
    } else {
        set_local_dev_capability(None);
    }
}
