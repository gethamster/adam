//! Local development capability (`runtime/local-dev-capability.ts`,
//! `internal/nitro/dev-client-address.ts`).

use std::sync::{Arc, RwLock};

use adam_context::keys::{LOCAL_DEV_REQUEST_KEY, LocalDevRequestProvenance};
use adam_context::{ContextReaderExt, current_context};
use adam_protocol::network_address::is_loopback_hostname;
use base64::Engine;
use hmac::{Hmac, Mac};
use sha2::{Digest, Sha256};

use crate::BoxError;

/// Authored application root published by the `adam dev` host that owns the watcher.
pub const LOCAL_DEV_APP_ROOT_ENV: &str = "EVE_DEV_APP_ROOT";
/// Origin of the dev host's control plane, which owns the watcher handle.
pub const LOCAL_DEV_CONTROL_URL_ENV: &str = "EVE_DEV_CONTROL_URL";
pub const LOCAL_DEV_INTERACTIVE_CLIENT_HEADER: &str = "x-eve-dev-interactive-client";
/// Per-process dev transport secret shared between the dev host and its worker.
pub const DEVELOPMENT_WORKFLOW_SECRET_ENV: &str = "EVE_DEV_WORKFLOW_TRANSPORT_SECRET";
pub const DEVELOPMENT_CLIENT_ADDRESS_HEADER: &str = "x-eve-dev-client-address";
pub const DEVELOPMENT_CLIENT_ADDRESS_SIGNATURE_HEADER: &str = "x-eve-dev-client-address-signature";

/// Signs a client address with the dev transport secret (`signClientAddress`).
pub fn sign_client_address(address: &str, secret: &str) -> String {
    let mut mac =
        Hmac::<Sha256>::new_from_slice(secret.as_bytes()).expect("hmac accepts any key length");
    mac.update(address.as_bytes());
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(mac.finalize().into_bytes())
}

/// Constant-time string comparison over fixed-length digests.
pub fn timing_safe_equal_strings(a: &str, b: &str) -> bool {
    use subtle_eq::ct_eq;
    ct_eq(&Sha256::digest(a.as_bytes()), &Sha256::digest(b.as_bytes()))
}

mod subtle_eq {
    /// Constant-time equality over equal-length slices.
    pub fn ct_eq(a: &[u8], b: &[u8]) -> bool {
        if a.len() != b.len() {
            return false;
        }
        let mut diff = 0u8;
        for (x, y) in a.iter().zip(b) {
            diff |= x ^ y;
        }
        diff == 0
    }
}

/// Verifies parent-stamped client provenance carried beyond the original request.
pub fn is_trusted_development_client_address(
    address: &str,
    signature: &str,
    secret: Option<&str>,
) -> bool {
    match secret {
        Some(secret) if !address.is_empty() && !signature.is_empty() && !secret.is_empty() => {
            timing_safe_equal_strings(signature, &sign_client_address(address, secret))
        }
        _ => false,
    }
}

/// Returns the parent-stamped client address when its signature verifies.
pub fn read_trusted_development_client_address(
    address: Option<&str>,
    signature: Option<&str>,
    secret: Option<&str>,
) -> Option<String> {
    match (address, signature) {
        (Some(address), Some(signature))
            if is_trusted_development_client_address(address, signature, secret) =>
        {
            Some(address.to_string())
        }
        _ => None,
    }
}

/// Builds the durable local-dev provenance for a request, or `None` when the parent host did not
/// sign a loopback peer address (`withLocalDevRequestScope`).
pub fn local_dev_request_provenance(
    address: Option<&str>,
    signature: Option<&str>,
    interactive_client_header: Option<&str>,
    secret: Option<&str>,
) -> Option<LocalDevRequestProvenance> {
    let address = read_trusted_development_client_address(address, signature, secret)?;
    if !is_loopback_hostname(&address) {
        return None;
    }
    Some(LocalDevRequestProvenance {
        address,
        interactive_client: interactive_client_header == Some("1"),
        signature: signature?.to_string(),
    })
}

/// Runs `callback` with durable local-dev provenance seeded on a fresh context, but only when the
/// parent host signed a loopback peer address (`withLocalDevRequestScope`). Public address
/// headers cannot grant access; without trusted provenance `callback` runs in the caller's scope.
///
/// `header` reads one request header by (lower-case) name.
pub async fn with_local_dev_request_scope<F: std::future::Future>(
    header: impl Fn(&str) -> Option<String>,
    secret: Option<&str>,
    callback: F,
) -> F::Output {
    let address = header(DEVELOPMENT_CLIENT_ADDRESS_HEADER);
    let signature = header(DEVELOPMENT_CLIENT_ADDRESS_SIGNATURE_HEADER);
    let interactive = header(LOCAL_DEV_INTERACTIVE_CLIENT_HEADER);
    match local_dev_request_provenance(
        address.as_deref(),
        signature.as_deref(),
        interactive.as_deref(),
        secret,
    ) {
        None => callback.await,
        Some(provenance) => {
            let ctx = adam_context::share(adam_context::ContextContainer::with_local_dev_request(
                Some(provenance),
            ));
            adam_context::scoped(ctx, callback).await
        }
    }
}

/// Publishes the authored app root and the dev host's control origin to this process
/// (`installLocalDevCapabilityEnvironment`), returning a function that restores the previous
/// values. The dev host calls it once while starting, before the runtime serves requests.
pub fn install_local_dev_capability_environment(
    app_root: &str,
    server_url: &str,
) -> impl FnOnce() + use<> {
    let previous_app_root = std::env::var(LOCAL_DEV_APP_ROOT_ENV).ok();
    let previous_control_url = std::env::var(LOCAL_DEV_CONTROL_URL_ENV).ok();
    set_process_env(LOCAL_DEV_APP_ROOT_ENV, Some(app_root));
    set_process_env(LOCAL_DEV_CONTROL_URL_ENV, Some(&url_origin(server_url)));
    move || {
        set_process_env(LOCAL_DEV_APP_ROOT_ENV, previous_app_root.as_deref());
        set_process_env(LOCAL_DEV_CONTROL_URL_ENV, previous_control_url.as_deref());
    }
}

fn set_process_env(name: &str, value: Option<&str>) {
    // SAFETY: the dev host publishes these while it starts, as eve does with `process.env`; the
    // variables are only read afterwards through `LocalDevEnvironment::from_process_env`.
    unsafe {
        match value {
            Some(value) => std::env::set_var(name, value),
            None => std::env::remove_var(name),
        }
    }
}

/// `new URL(url).origin`: scheme, host and port, without path, query or fragment.
fn url_origin(url: &str) -> String {
    match url.split_once("://") {
        Some((scheme, rest)) => {
            let authority = rest.split(['/', '?', '#']).next().unwrap_or(rest);
            format!("{}://{}", scheme.to_ascii_lowercase(), authority)
        }
        None => url.trim_end_matches('/').to_string(),
    }
}

/// Suspends and resumes the dev host's authored-source watcher.
pub trait DevRuntimeArtifactsControl: Send + Sync {
    /// `true` when the watcher was paused for `lease_id`.
    fn suspend(&self, server_url: &str, lease_id: &str) -> adam_definitions::BoxFuture<'_, bool>;
    /// The new runtime-artifacts revision, or `None` when the release did not complete.
    fn resume(
        &self,
        server_url: &str,
        lease_id: &str,
    ) -> adam_definitions::BoxFuture<'_, Option<String>>;
}

static DEV_RUNTIME_ARTIFACTS_CONTROL: RwLock<Option<Arc<dyn DevRuntimeArtifactsControl>>> =
    RwLock::new(None);

/// Installs the client that reaches the dev host's control plane.
pub fn install_dev_runtime_artifacts_control(control: Arc<dyn DevRuntimeArtifactsControl>) {
    *DEV_RUNTIME_ARTIFACTS_CONTROL
        .write()
        .unwrap_or_else(|e| e.into_inner()) = Some(control);
}

/// Capabilities available to authored code in an execution initiated by a same-machine request
/// to `adam dev`. Absence is the signal: a deployed runtime has no authored tree to mutate.
#[derive(Clone)]
pub struct LocalDevCapability {
    /// Absolute path of the authored application root, never a runtime snapshot.
    pub app_root: String,
    /// Whether the requesting client is the dev TUI and can ask questions in its terminal.
    pub interactive_client: bool,
    control_url: String,
}

impl std::fmt::Debug for LocalDevCapability {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LocalDevCapability")
            .field("app_root", &self.app_root)
            .field("interactive_client", &self.interactive_client)
            .finish()
    }
}

impl LocalDevCapability {
    /// Runs `task` with the authored-source watcher paused, then resumes it. Each suspension
    /// has an idempotent lease so concurrent holders cannot resume each other early.
    pub async fn with_suspended_source<T, F>(&self, task: F) -> Result<T, BoxError>
    where
        F: std::future::Future<Output = Result<T, BoxError>>,
    {
        let control = DEV_RUNTIME_ARTIFACTS_CONTROL
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
            .ok_or("Could not pause the eve development server. Its authored-source watcher must be suspended before the authored tree is modified.")?;
        let lease_id = uuid::Uuid::new_v4().to_string();
        if !control.suspend(&self.control_url, &lease_id).await {
            return Err("Could not pause the eve development server. Its authored-source watcher must be suspended before the authored tree is modified.".into());
        }
        let outcome = task.await;
        let resumed = control.resume(&self.control_url, &lease_id).await.is_some()
            || control.resume(&self.control_url, &lease_id).await.is_some();
        if !resumed {
            return Err("Could not resume the eve development server after modifying the authored tree. Restart eve dev before making further source changes.".into());
        }
        outcome
    }
}

/// Environment read by [`get_local_dev_capability`].
#[derive(Clone, Debug, Default)]
pub struct LocalDevEnvironment {
    pub app_root: Option<String>,
    pub control_url: Option<String>,
    pub secret: Option<String>,
}

impl LocalDevEnvironment {
    pub fn from_process_env() -> Self {
        let read = |name: &str| std::env::var(name).ok().filter(|value| !value.is_empty());
        Self {
            app_root: read(LOCAL_DEV_APP_ROOT_ENV),
            control_url: read(LOCAL_DEV_CONTROL_URL_ENV),
            secret: read(DEVELOPMENT_WORKFLOW_SECRET_ENV),
        }
    }
}

/// Resolves the local dev capability, or `None` outside an execution initiated by an authorized
/// local request to `adam dev`.
pub fn get_local_dev_capability(environment: &LocalDevEnvironment) -> Option<LocalDevCapability> {
    let ctx = current_context()?;
    let provenance = ctx.lock().get(&LOCAL_DEV_REQUEST_KEY).cloned()?;
    if !is_loopback_hostname(&provenance.address)
        || !is_trusted_development_client_address(
            &provenance.address,
            &provenance.signature,
            environment.secret.as_deref(),
        )
    {
        return None;
    }
    Some(LocalDevCapability {
        app_root: environment.app_root.clone()?,
        interactive_client: provenance.interactive_client,
        control_url: environment.control_url.clone()?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn signs_and_verifies_client_addresses() {
        let signature = sign_client_address("127.0.0.1", "secret");
        assert!(is_trusted_development_client_address(
            "127.0.0.1",
            &signature,
            Some("secret")
        ));
        assert!(!is_trusted_development_client_address(
            "127.0.0.1",
            &signature,
            Some("other")
        ));
        assert!(!is_trusted_development_client_address(
            "127.0.0.1",
            &signature,
            None
        ));
        assert!(!is_trusted_development_client_address(
            "",
            &signature,
            Some("secret")
        ));
        let provenance = local_dev_request_provenance(
            Some("127.0.0.1"),
            Some(&signature),
            Some("1"),
            Some("secret"),
        )
        .unwrap();
        assert!(provenance.interactive_client);
        let public = sign_client_address("8.8.8.8", "secret");
        assert!(
            local_dev_request_provenance(Some("8.8.8.8"), Some(&public), None, Some("secret"))
                .is_none()
        );
    }
}

#[cfg(test)]
#[path = "local_dev_capability_eve_tests.rs"]
mod eve_tests;
