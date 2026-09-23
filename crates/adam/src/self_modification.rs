//! Local-dev capability for a development server and a mounted self-modification extension
//! (`runtime/local-dev-capability.ts`, `extension/local-dev-capability.ts`).
//!
//! `adam dev` hands every worker generation its control-plane origin
//! ([`adam_runtime::LOCAL_DEV_CONTROL_URL_ENV`], the supervisor's loopback control plane, which
//! also serves the runtime-artifacts suspend/resume routes) and the dev transport secret. A
//! worker started with `serve --dev` then publishes the authored app root beside that origin
//! ([`adam_runtime::install_local_dev_capability_environment`], eve's dev server does the same
//! before its first worker exists), so [`adam_runtime::get_local_dev_capability`] resolves in
//! every execution on that server. A production server, or `serve --dev` without a supervisor,
//! has no watcher to pause and publishes nothing: the capability stays absent.
//!
//! A mounted `adam::extension!` self-modification package reads the same capability through
//! `adam_self_modification::extension::local_dev_capability()`; [`RuntimeDevCapability`] adapts
//! it, suspending the watcher over HTTP while `registry_add` edits the authored tree.

use std::path::PathBuf;
use std::sync::Arc;

use adam_definitions::BoxFuture;
use adam_runtime::{LocalDevEnvironment, SuspendedSource, get_local_dev_capability};
use adam_self_modification::extension::set_local_dev_capability;
use adam_self_modification::extension::subagents::agent::tools::registry_add::{
    LocalDevCapability, SourceSuspension,
};

/// The self-modification view of [`adam_runtime::LocalDevCapability`], resolved per call so the
/// dev-TUI hint follows the request scope the call runs in.
struct RuntimeDevCapability {
    app_root: PathBuf,
}

fn current() -> Option<adam_runtime::LocalDevCapability> {
    get_local_dev_capability(&LocalDevEnvironment::from_process_env())
}

impl LocalDevCapability for RuntimeDevCapability {
    fn app_root(&self) -> PathBuf {
        self.app_root.clone()
    }

    fn interactive_client(&self) -> bool {
        current().is_some_and(|capability| capability.interactive_client)
    }

    fn suspend_source(&self) -> BoxFuture<'_, Result<Box<dyn SourceSuspension>, String>> {
        Box::pin(async {
            let capability = current().ok_or_else(|| {
                "The local development capability is no longer available.".to_string()
            })?;
            let suspended = capability
                .suspend_source()
                .await
                .map_err(|error| error.to_string())?;
            Ok(Box::new(HeldSuspension(suspended)) as Box<dyn SourceSuspension>)
        })
    }
}

struct HeldSuspension(SuspendedSource);

impl SourceSuspension for HeldSuspension {
    fn resume(self: Box<Self>) -> BoxFuture<'static, Result<(), String>> {
        Box::pin(async move { self.0.resume().await.map_err(|error| error.to_string()) })
    }
}

/// Publishes the local-dev capability for a server starting in `development` mode under an
/// `adam dev` control plane at `control_url`, and installs the self-modification view of it.
/// Returns whether the capability is available; anything else clears it.
pub fn install_dev_capability(
    app_root: &str,
    development: bool,
    control_url: Option<&str>,
) -> bool {
    let control_url = control_url.filter(|url| !url.is_empty());
    let (true, Some(control_url)) = (development, control_url) else {
        set_local_dev_capability(None);
        return false;
    };
    // The restore handle is dropped on purpose: the variables live as long as the server.
    let _restore = adam_runtime::install_local_dev_capability_environment(app_root, control_url);
    let Some(capability) = current() else {
        set_local_dev_capability(None);
        return false;
    };
    set_local_dev_capability(Some(Arc::new(RuntimeDevCapability {
        app_root: PathBuf::from(capability.app_root),
    })));
    true
}
