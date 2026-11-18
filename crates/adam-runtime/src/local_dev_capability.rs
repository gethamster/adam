//! Local development capability (`runtime/local-dev-capability.ts`,
//! `internal/nitro/dev-client-address.ts`, `services/dev-client/runtime-artifacts.ts`).
//!
//! The capability exists wherever the `adam dev` host published the authored app root and its
//! control-plane origin ([`install_local_dev_capability_environment`]); a production runtime has
//! neither, so [`get_local_dev_capability`] answers `None` there. Request provenance, seeded at
//! the HTTP ingress by [`with_local_dev_request_scope`] from the address the dev host signed,
//! only decides the dev-TUI hint ([`LocalDevCapability::interactive_client`]), never access.

use std::sync::{Arc, RwLock};

use adam_context::keys::{LOCAL_DEV_REQUEST_KEY, LocalDevRequestProvenance};
use adam_context::{ContextReaderExt, current_context};
use adam_protocol::network_address::is_local_machine_address;
use sha2::{Digest, Sha256};

use crate::BoxError;

pub use adam_protocol::dev_client_address::{
    DEVELOPMENT_CLIENT_ADDRESS_HEADER, DEVELOPMENT_CLIENT_ADDRESS_SIGNATURE_HEADER,
    DEVELOPMENT_WORKFLOW_SECRET_ENV, LOCAL_DEV_APP_ROOT_ENV, LOCAL_DEV_CONTROL_URL_ENV,
    LOCAL_DEV_INTERACTIVE_CLIENT_HEADER, is_trusted_development_client_address,
    sign_client_address,
};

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
/// sign this machine's peer address (`withLocalDevRequestScope`).
pub fn local_dev_request_provenance(
    address: Option<&str>,
    signature: Option<&str>,
    interactive_client_header: Option<&str>,
    secret: Option<&str>,
) -> Option<LocalDevRequestProvenance> {
    let address = read_trusted_development_client_address(address, signature, secret)?;
    if !is_local_machine_address(&address) {
        return None;
    }
    Some(LocalDevRequestProvenance {
        address,
        interactive_client: interactive_client_header == Some("1"),
        signature: signature?.to_string(),
    })
}

/// Runs `callback` in a fresh context that carries the dev-TUI hint only when the dev host
/// signed this machine's peer address (`withLocalDevRequestScope`). Client-supplied address headers
/// cannot create that hint, and an untrusted request clears any hint the caller's scope carried.
///
/// `header` reads one request header by (lower-case) name; `secret` is the dev transport secret
/// ([`DEVELOPMENT_WORKFLOW_SECRET_ENV`]).
pub async fn with_local_dev_request_scope<F: std::future::Future>(
    header: impl Fn(&str) -> Option<String>,
    secret: Option<&str>,
    callback: F,
) -> F::Output {
    let address = header(DEVELOPMENT_CLIENT_ADDRESS_HEADER);
    let signature = header(DEVELOPMENT_CLIENT_ADDRESS_SIGNATURE_HEADER);
    let interactive = header(LOCAL_DEV_INTERACTIVE_CLIENT_HEADER);
    let provenance = local_dev_request_provenance(
        address.as_deref(),
        signature.as_deref(),
        interactive.as_deref(),
        secret,
    );
    let ctx = adam_context::share(adam_context::ContextContainer::with_local_dev_request(
        provenance,
    ));
    adam_context::scoped(ctx, callback).await
}

/// Publishes the authored app root and the dev host's control origin to this process
/// (`installLocalDevCapabilityEnvironment`), returning a function that restores the previous
/// values. A development server calls it once while starting, before it serves requests.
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

/// The control eve's capability always uses (`suspendDevelopmentRuntimeArtifacts` /
/// `resumeDevelopmentRuntimeArtifacts`): `POST <control origin>/eve/v1/dev/runtime-artifacts/
/// {suspend,resume}?lease=<id>`. [`LocalDevCapability::suspend_source`] reaches it unless another
/// control was installed with [`install_dev_runtime_artifacts_control`].
pub struct HttpDevRuntimeArtifactsControl {
    client: reqwest::Client,
}

impl Default for HttpDevRuntimeArtifactsControl {
    fn default() -> Self {
        Self {
            // The control plane is the dev host on loopback: never route it through a proxy,
            // and never follow a redirect away from it.
            client: reqwest::Client::builder()
                .no_proxy()
                .redirect(reqwest::redirect::Policy::none())
                .build()
                .unwrap_or_default(),
        }
    }
}

impl HttpDevRuntimeArtifactsControl {
    fn url(server_url: &str, path: &str, lease_id: &str) -> Option<reqwest::Url> {
        let mut url = reqwest::Url::parse(server_url).ok()?.join(path).ok()?;
        url.query_pairs_mut().append_pair("lease", lease_id);
        Some(url)
    }
}

impl DevRuntimeArtifactsControl for HttpDevRuntimeArtifactsControl {
    fn suspend(&self, server_url: &str, lease_id: &str) -> adam_definitions::BoxFuture<'_, bool> {
        let url = Self::url(
            server_url,
            adam_protocol::routes::EVE_DEV_RUNTIME_ARTIFACTS_SUSPEND_ROUTE_PATH,
            lease_id,
        );
        Box::pin(async move {
            let Some(url) = url else { return false };
            self.client
                .post(url)
                .send()
                .await
                .is_ok_and(|response| response.status().is_success())
        })
    }

    fn resume(
        &self,
        server_url: &str,
        lease_id: &str,
    ) -> adam_definitions::BoxFuture<'_, Option<String>> {
        let url = Self::url(
            server_url,
            adam_protocol::routes::EVE_DEV_RUNTIME_ARTIFACTS_RESUME_ROUTE_PATH,
            lease_id,
        );
        Box::pin(async move {
            let response = self.client.post(url?).send().await.ok()?;
            if !response.status().is_success() {
                return None;
            }
            let body: serde_json::Value = response.json().await.ok()?;
            body.get("revision")
                .and_then(serde_json::Value::as_str)
                .filter(|revision| !revision.is_empty())
                .map(str::to_string)
        })
    }
}

static DEV_RUNTIME_ARTIFACTS_CONTROL: RwLock<Option<Arc<dyn DevRuntimeArtifactsControl>>> =
    RwLock::new(None);

/// Replaces the client that reaches the dev host's control plane (by default
/// [`HttpDevRuntimeArtifactsControl`]).
pub fn install_dev_runtime_artifacts_control(control: Arc<dyn DevRuntimeArtifactsControl>) {
    *DEV_RUNTIME_ARTIFACTS_CONTROL
        .write()
        .unwrap_or_else(|e| e.into_inner()) = Some(control);
}

fn dev_runtime_artifacts_control() -> Arc<dyn DevRuntimeArtifactsControl> {
    DEV_RUNTIME_ARTIFACTS_CONTROL
        .write()
        .unwrap_or_else(|e| e.into_inner())
        .get_or_insert_with(|| Arc::new(HttpDevRuntimeArtifactsControl::default()))
        .clone()
}

const SUSPEND_FAILED: &str = "Could not pause the eve development server. Its authored-source watcher must be suspended before the authored tree is modified.";
const RESUME_FAILED: &str = "Could not resume the eve development server after modifying the authored tree. Restart eve dev before making further source changes.";

/// Host facilities available to authored code running on an `adam dev` server. Absence means
/// this host has no authored tree to mutate or watcher to pause.
#[derive(Clone)]
pub struct LocalDevCapability {
    /// Absolute path of the authored application root, never a runtime snapshot.
    pub app_root: String,
    /// Whether the originating client is the dev TUI and can run a flow that asks questions in
    /// its terminal. An inherited hint, not proof that the current sender has a live terminal.
    pub interactive_client: bool,
    control_url: String,
}

/// One held suspension of the authored-source watcher ([`LocalDevCapability::suspend_source`]).
/// Release it with [`SuspendedSource::resume`]; the lease is idempotent on the host, so a
/// retried release cannot resume another holder's suspension.
pub struct SuspendedSource {
    control: Arc<dyn DevRuntimeArtifactsControl>,
    control_url: String,
    lease_id: String,
}

impl SuspendedSource {
    /// Releases this lease, retrying once when the first request does not reach the host.
    pub async fn resume(self) -> Result<(), BoxError> {
        let first = self.control.resume(&self.control_url, &self.lease_id).await;
        if first.is_some()
            || self
                .control
                .resume(&self.control_url, &self.lease_id)
                .await
                .is_some()
        {
            Ok(())
        } else {
            Err(RESUME_FAILED.into())
        }
    }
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
    /// Pauses the authored-source watcher under a fresh lease.
    pub async fn suspend_source(&self) -> Result<SuspendedSource, BoxError> {
        let control = dev_runtime_artifacts_control();
        let lease_id = uuid::Uuid::new_v4().to_string();
        if !control.suspend(&self.control_url, &lease_id).await {
            return Err(SUSPEND_FAILED.into());
        }
        Ok(SuspendedSource {
            control,
            control_url: self.control_url.clone(),
            lease_id,
        })
    }

    /// Runs `task` with the authored-source watcher paused, then resumes it. Each suspension
    /// has an idempotent lease so concurrent holders cannot resume each other early.
    pub async fn with_suspended_source<T, F>(&self, task: F) -> Result<T, BoxError>
    where
        F: std::future::Future<Output = Result<T, BoxError>>,
    {
        let suspended = self.suspend_source().await?;
        let outcome = task.await;
        suspended.resume().await?;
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

/// Resolves the local development host facilities, or `None` when this host lacks the authored
/// root or the watcher control origin `adam dev` publishes. Request provenance affects only the
/// dev-TUI hint, never access to the authored tree.
pub fn get_local_dev_capability(environment: &LocalDevEnvironment) -> Option<LocalDevCapability> {
    let app_root = environment.app_root.clone().filter(|v| !v.is_empty())?;
    let control_url = environment.control_url.clone().filter(|v| !v.is_empty())?;
    let provenance =
        current_context().and_then(|ctx| ctx.lock().get(&LOCAL_DEV_REQUEST_KEY).cloned());
    let interactive_client = provenance.is_some_and(|provenance| {
        provenance.interactive_client
            && is_local_machine_address(&provenance.address)
            && is_trusted_development_client_address(
                &provenance.address,
                &provenance.signature,
                environment.secret.as_deref(),
            )
    });
    Some(LocalDevCapability {
        app_root,
        interactive_client,
        control_url,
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

    #[cfg(any(unix, windows))]
    #[tokio::test]
    async fn retains_verified_own_machine_interface_provenance_and_terminal_hint() {
        let environment = LocalDevEnvironment {
            app_root: Some("/workspace/agent".into()),
            control_url: Some("http://localhost:3000".into()),
            secret: Some("secret".into()),
        };
        let addresses = std::iter::once(std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST)).chain(
            if_addrs::get_if_addrs()
                .expect("enumerate local network interfaces")
                .into_iter()
                .map(|interface| interface.ip()),
        );
        for ip in addresses {
            if ip.is_unspecified() || ip.is_multicast() {
                continue;
            }
            let mut addresses = vec![ip.to_string()];
            if let std::net::IpAddr::V4(ipv4) = ip {
                addresses.push(ipv4.to_ipv6_mapped().to_string());
            }
            for address in addresses {
                let signature = sign_client_address(&address, "secret");
                assert!(
                    local_dev_request_provenance(
                        Some(&address),
                        Some(&signature),
                        Some("1"),
                        Some("secret"),
                    )
                    .is_some(),
                    "{address}"
                );
                assert!(
                    local_dev_request_provenance(
                        Some(&address),
                        Some("forged"),
                        Some("1"),
                        Some("secret"),
                    )
                    .is_none(),
                    "{address}"
                );
                with_local_dev_request_scope(
                    |name| match name {
                        DEVELOPMENT_CLIENT_ADDRESS_HEADER => Some(address.clone()),
                        DEVELOPMENT_CLIENT_ADDRESS_SIGNATURE_HEADER => Some(signature.clone()),
                        LOCAL_DEV_INTERACTIVE_CLIENT_HEADER => Some("1".into()),
                        _ => None,
                    },
                    Some("secret"),
                    async {
                        assert!(
                            get_local_dev_capability(&environment)
                                .unwrap()
                                .interactive_client,
                            "{address}"
                        );
                    },
                )
                .await;
            }
        }
        let remote = "192.0.2.42";
        let signature = sign_client_address(remote, "secret");
        assert!(local_dev_request_provenance(
            Some(remote), Some(&signature), Some("1"), Some("secret"),
        ).is_none());
    }
}

#[cfg(test)]
#[path = "local_dev_capability_eve_tests.rs"]
mod eve_tests;

#[cfg(test)]
#[path = "dev_client_address_eve_tests.rs"]
mod dev_client_address_eve_tests;
