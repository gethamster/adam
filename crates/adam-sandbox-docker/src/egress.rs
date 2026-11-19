//! Domain allow-list enforcement for Docker sessions through `adam-sandbox-egress`
//! (decision 10).
//!
//! eve's Docker backend rejects domain-level policies outright (`setDockerNetworkPolicy` throws
//! and points at the Vercel/microsandbox backends, whose hosted firewalls enforce them). adam's
//! plan gives every local backend the shared TLS-terminating egress proxy instead, so a Docker
//! session with `{ allow: { "github.com": [...] } }` can reach exactly the listed hosts, with the
//! per-domain header `transform`s brokered at the proxy.
//!
//! Enforcement is structural, not advisory: the session container is moved onto a per-session
//! `internal: true` network (no gateway, no route out). The only other endpoint on it is a small
//! relay container (DNS alias [`EGRESS_PROXY_ALIAS`]) that pipes TCP from port
//! [`EGRESS_RELAY_PORT`] to this process's [`EgressProxy`], which evaluates the policy per
//! request. `HTTP(S)_PROXY` and the proxy's CA bundle are injected into every exec so ordinary
//! clients just work; a process that ignores or unsets them has no route anywhere.
//!
//! The relay prefixes every connection with the proxy's random connection token, so no other
//! container that can reach the host (another session's allow-all sandbox, say) can borrow this
//! session's policy or the credentials it injects. The relay only ever connects to the proxy,
//! and binds only its address on the session network.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use adam_definitions::BoxError;
use adam_definitions::sandbox::{SandboxCredentialOverlay, SandboxNetworkPolicy};
use adam_sandbox_egress::{CertificateAuthority, EgressProxy, EgressProxyOptions};
use bollard::Docker;
use bollard::models::{
    ContainerCreateBody, EndpointSettings, HostConfig, NetworkCreateRequest, NetworkingConfig,
    VolumeCreateRequest,
};
use bollard::query_parameters::{CreateContainerOptions, RemoveContainerOptions};
use bytes::Bytes;

use crate::exec::exec_collect_as;
use crate::network::{
    ALLOW_NETWORK, DENY_NETWORK, apply_network_policy, attach_exclusively, connect,
    container_networks, disconnect, ensure_policy_networks,
};

/// Name prefix of the per-session internal network an allow-listed session sits on.
pub const EGRESS_NETWORK_PREFIX: &str = "adam-sandbox-egress-";
/// Name prefix of the per-session relay container.
pub const EGRESS_RELAY_PREFIX: &str = "adam-sandbox-egress-relay-";
const EGRESS_OWNER_LABEL: &str = "adam.sandbox.egress-owner";
/// The relay's DNS alias on the session network; `HTTP(S)_PROXY` point here.
pub const EGRESS_PROXY_ALIAS: &str = "adam-egress-proxy";
/// The port the relay listens on.
pub const EGRESS_RELAY_PORT: u16 = 3128;
/// Where the proxy's CA certificate is installed inside the session container.
pub const EGRESS_CA_PATH: &str = "/etc/adam-egress/ca.pem";
const RELAY_READY_FILE: &str = "/tmp/adam-egress-relay-ready";

/// The relay: resolves its own alias (so it binds only its session-network address), then
/// pipes every accepted connection to the proxy behind the connection-token preamble.
const RELAY_SCRIPT: &str = r#"import socket, sys, threading, time
alias, host, port, listen_port, token, ready = sys.argv[1], sys.argv[2], int(sys.argv[3]), int(sys.argv[4]), sys.argv[5], sys.argv[6]
preamble = ("ADAM-EGRESS " + token + "\n").encode()
bind_ip = None
for _ in range(100):
    try:
        bind_ip = socket.gethostbyname(alias)
        break
    except OSError:
        time.sleep(0.1)
if bind_ip is None:
    sys.exit("egress relay: cannot resolve " + alias)
server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
server.bind((bind_ip, listen_port))
server.listen(128)
open(ready, "w").close()
def pump(src, dst):
    try:
        while True:
            data = src.recv(65536)
            if not data:
                break
            dst.sendall(data)
    except OSError:
        pass
    finally:
        try:
            dst.shutdown(socket.SHUT_WR)
        except OSError:
            pass
def handle(client):
    try:
        upstream = socket.create_connection((host, port))
        upstream.sendall(preamble)
    except OSError:
        client.close()
        return
    inbound = threading.Thread(target=pump, args=(client, upstream), daemon=True)
    inbound.start()
    pump(upstream, client)
    inbound.join()
    client.close()
    upstream.close()
while True:
    conn, _ = server.accept()
    threading.Thread(target=handle, args=(conn,), daemon=True).start()
"#;

/// Whether `policy` needs the egress proxy: a non-empty domain allow-list. (An empty allow-list
/// denies everything and maps onto the coarse deny network.)
pub fn is_domain_policy(policy: &SandboxNetworkPolicy) -> bool {
    matches!(policy, SandboxNetworkPolicy::Allow { allow } if !allow.is_empty())
}

/// The environment every exec in an allow-listed session gets.
pub fn egress_exec_env() -> BTreeMap<String, String> {
    let mut env = adam_sandbox_egress::env::sandbox_env(
        SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), EGRESS_RELAY_PORT),
        std::path::Path::new(EGRESS_CA_PATH),
    );
    let proxy_url = format!("http://{EGRESS_PROXY_ALIAS}:{EGRESS_RELAY_PORT}");
    for key in ["HTTP_PROXY", "HTTPS_PROXY", "http_proxy", "https_proxy"] {
        env.insert(key.to_string(), proxy_url.clone());
    }
    env
}

struct SessionEgress {
    proxy: EgressProxy,
    owner: String,
}

#[path = "credential_restore.rs"]
mod restore;
#[path = "shared_egress.rs"]
mod shared;
#[path = "network_snapshot.rs"]
mod snapshot;
#[path = "terminal_cleanup.rs"]
mod terminal;
#[path = "workspace_mutation.rs"]
pub(crate) mod workspace_mutation;
pub(crate) use restore::CredentialRestoreGuard;

/// Per-backend registry of live egress proxies, keyed by container id.
pub struct DockerEgress {
    docker: Arc<Docker>,
    relay_image: String,
    ca: tokio::sync::OnceCell<Arc<CertificateAuthority>>,
    /// Serializes enable/disable so concurrent policy changes cannot double-start a relay.
    op_lock: tokio::sync::Mutex<()>,
    sessions: parking_lot::Mutex<HashMap<String, SessionEgress>>,
    /// The last domain policy applied per container, kept across stop so a reopened session
    /// re-establishes it.
    remembered: parking_lot::Mutex<HashMap<String, SandboxNetworkPolicy>>,
    /// Successful current-owner base initialization; never serialized or inferred from capture.
    current_base: parking_lot::Mutex<HashMap<String, SandboxNetworkPolicy>>,
    /// Isolated children inherit live base policy from their same-owner source session.
    credential_children: parking_lot::Mutex<HashMap<String, HashSet<String>>>,
    credential_owner: tokio::sync::OnceCell<String>,
    pub(crate) shared_authority: Option<crate::shared_authority::SharedAuthority>,
    shared_epochs: parking_lot::Mutex<HashMap<String, String>>,
    pub(crate) control_op_lock: tokio::sync::Mutex<()>,
    control_state: parking_lot::Mutex<shared::ControlState>,
    pub(crate) workspace_mutations: workspace_mutation::WorkspaceMutations,
    restore_requirements: parking_lot::Mutex<
        HashMap<String, adam_definitions::sandbox::SandboxCredentialRestoreRequirement>,
    >,
}

impl DockerEgress {
    /// `relay_image` must provide `python3` (the `adam-sandbox-base` image does).
    pub fn new(docker: Arc<Docker>, relay_image: impl Into<String>) -> Self {
        Self {
            docker,
            relay_image: relay_image.into(),
            ca: tokio::sync::OnceCell::new(),
            op_lock: tokio::sync::Mutex::new(()),
            sessions: parking_lot::Mutex::new(HashMap::new()),
            remembered: parking_lot::Mutex::new(HashMap::new()),
            current_base: parking_lot::Mutex::new(HashMap::new()),
            credential_children: parking_lot::Mutex::new(HashMap::new()),
            credential_owner: tokio::sync::OnceCell::new(),
            shared_authority: None,
            shared_epochs: Default::default(),
            control_op_lock: Default::default(),
            control_state: Default::default(),
            workspace_mutations: Default::default(),
            restore_requirements: parking_lot::Mutex::new(HashMap::new()),
        }
    }

    pub(crate) async fn credential_owner(&self) -> Result<&str, BoxError> {
        self.credential_owner
            .get_or_try_init(|| async {
                match &self.shared_authority {
                    Some(authority) => {
                        authority
                            .run(&self.docker, async { Ok(authority.owner()?.to_string()) })
                            .await
                    }
                    None => adam_sandbox_egress::random_token(),
                }
            })
            .await
            .map(String::as_str)
    }

    /// Initializes private control storage under the owner established at source creation.
    pub(crate) async fn initialize_credential_control(
        &self,
        source: &str,
    ) -> Result<bool, BoxError> {
        use crate::credential_command::{
            CONTROL_OWNER_LABEL, CREDENTIAL_OWNER_LABEL, VOLUME_GENERATION_LABEL,
        };
        self.ensure_credential_source_owner(source).await?;
        let generation = self.credential_owner().await?;
        let volume = self
            .docker
            .create_volume(VolumeCreateRequest {
                name: Some(format!("adam-credential-control-{source}")),
                labels: Some(HashMap::from([
                    (CONTROL_OWNER_LABEL.to_string(), source.to_string()),
                    (CREDENTIAL_OWNER_LABEL.to_string(), generation.to_string()),
                    (
                        VOLUME_GENERATION_LABEL.to_string(),
                        adam_sandbox_egress::random_token()?,
                    ),
                ])),
                ..Default::default()
            })
            .await?;
        let verified = volume.labels.get(CONTROL_OWNER_LABEL).map(String::as_str) == Some(source)
            && volume
                .labels
                .get(CREDENTIAL_OWNER_LABEL)
                .map(String::as_str)
                == Some(generation);
        if verified && let Some(authority) = &self.shared_authority {
            let mut record = authority.read(source)?;
            let expected = format!("adam-credential-control-{source}");
            if record
                .control_volume
                .as_ref()
                .is_some_and(|name| name != &expected)
            {
                return Err("Shared Docker control volume identity changed.".into());
            }
            record.control_volume = Some(expected);
            let observed = volume.labels.get(VOLUME_GENERATION_LABEL).cloned();
            if record.control_generation.is_some() && record.control_generation != observed {
                return Err("Shared Docker control volume generation changed.".into());
            }
            record.control_generation = observed;
            authority.write(&record)?;
        }
        Ok(verified)
    }

    /// Opt-in sources retain their creation owner for their complete lifetime.
    pub(crate) async fn ensure_credential_source_owner(
        &self,
        source: &str,
    ) -> Result<(), BoxError> {
        use crate::credential_command::{CREDENTIAL_OWNER_LABEL, WORKSPACE_VOLUME_LABEL};
        let labels = self
            .docker
            .inspect_container(source, None)
            .await?
            .config
            .and_then(|config| config.labels)
            .unwrap_or_default();
        if self.shared_authority.is_some() {
            self.shared_record(source).await?;
        }
        if (labels.contains_key(WORKSPACE_VOLUME_LABEL)
            || labels.contains_key(CREDENTIAL_OWNER_LABEL))
            && labels.get(CREDENTIAL_OWNER_LABEL).map(String::as_str)
                != Some(self.credential_owner().await?)
        {
            return Err("This sandbox belongs to another provider owner; reconnect, policy and lifecycle changes require its original owner.".into());
        }
        Ok(())
    }

    /// Whether `container_id` currently routes through a live proxy.
    pub fn is_active(&self, container_id: &str) -> bool {
        self.sessions.lock().contains_key(container_id)
    }

    /// The domain policy last applied to `container_id`, if any.
    pub fn remembered_policy(&self, container_id: &str) -> Option<SandboxNetworkPolicy> {
        self.remembered.lock().get(container_id).cloned()
    }

    /// Applies any policy: a domain allow-list goes through the proxy, allow-all / deny-all
    /// tear the proxy down and move the container onto the matching coarse network.
    pub async fn apply(
        &self,
        container_id: &str,
        policy: &SandboxNetworkPolicy,
    ) -> Result<(), BoxError> {
        self.with_authority(async {
            let _guard = self.op_lock.lock().await;
            self.apply_initialized_locked(container_id, policy).await
        })
        .await
    }

    pub(super) async fn apply_initialized_locked(
        &self,
        container_id: &str,
        policy: &SandboxNetworkPolicy,
    ) -> Result<(), BoxError> {
        Box::pin(self.ensure_credential_source_owner(container_id)).await?;
        self.workspace_mutations
            .ensure_base_allowed(container_id, policy)?;
        if let Some(requirement) = self.restore_requirements.lock().get(container_id).copied() {
            requirement.ensure_policy(policy)?;
        }
        if self
            .credential_children
            .lock()
            .values()
            .any(|children| children.contains(container_id))
        {
            return Err(
                "Isolated credential command base policy is controlled by its source sandbox."
                    .into(),
            );
        }
        Box::pin(self.shared_begin_policy(container_id, policy)).await?;
        self.current_base.lock().remove(container_id);
        let result = Box::pin(self.apply_locked(container_id, policy)).await;
        if result.is_ok() {
            self.current_base
                .lock()
                .insert(container_id.to_string(), policy.clone());
        }
        // If a host routing transition fails, children become stricter until an explicit retry.
        self.propagate_child_policy(
            container_id,
            if result.is_ok() {
                policy
            } else {
                &SandboxNetworkPolicy::DENY_ALL
            },
        );
        result?;
        Box::pin(self.finish_shared_policy(container_id, policy)).await
    }

    fn propagate_child_policy(&self, source: &str, policy: &SandboxNetworkPolicy) {
        let children = self.credential_children.lock();
        if let Some(children) = children.get(source) {
            let sessions = self.sessions.lock();
            let mut remembered = self.remembered.lock();
            for child in children {
                if let Some(session) = sessions.get(child) {
                    session.proxy.set_policy(policy.clone());
                    remembered.insert(child.clone(), policy.clone());
                    self.current_base
                        .lock()
                        .insert(child.clone(), policy.clone());
                }
            }
        }
    }

    pub(crate) async fn register_credential_child(
        &self,
        source: &str,
        child: &str,
    ) -> Result<(), BoxError> {
        self.with_authority(async {
            let _guard = self.op_lock.lock().await;
            let policy = self
                .current_base_locked(source)
                .await?
                .ok_or("The sandbox current base policy is unproven for credential commands.")?;
            let session = self.start(child, &policy).await?;
            self.sessions.lock().insert(child.to_string(), session);
            self.remembered
                .lock()
                .insert(child.to_string(), policy.clone());
            self.current_base
                .lock()
                .insert(child.to_string(), policy.clone());
            self.finish_shared_policy(child, &policy).await?;
            self.link_shared_child(source, child).await?;
            self.credential_children
                .lock()
                .entry(source.to_string())
                .or_default()
                .insert(child.to_string());
            Ok(())
        })
        .await
    }

    async fn apply_locked(
        &self,
        container_id: &str,
        policy: &SandboxNetworkPolicy,
    ) -> Result<(), BoxError> {
        let has_overlays = self
            .sessions
            .lock()
            .get(container_id)
            .is_some_and(|session| session.proxy.has_credential_overlays());
        if !is_domain_policy(policy) && !has_overlays {
            self.remembered.lock().remove(container_id);
            self.teardown_locked(container_id).await?;
            return apply_network_policy(&self.docker, container_id, policy).await;
        }

        self.remembered
            .lock()
            .insert(container_id.to_string(), policy.clone());
        if let Some(session) = self.sessions.lock().get(container_id) {
            session.proxy.set_policy(policy.clone());
            return Ok(());
        }
        match self.start(container_id, policy).await {
            Ok(session) => {
                self.sessions
                    .lock()
                    .insert(container_id.to_string(), session);
                Ok(())
            }
            Err(error) => Err(error),
        }
    }

    pub(crate) async fn base_policy(
        &self,
        container_id: &str,
    ) -> Result<SandboxNetworkPolicy, BoxError> {
        if let Some(policy) = self.remembered_policy(container_id) {
            return Ok(policy);
        }
        let networks = container_networks(&self.docker, container_id).await?;
        match networks.as_slice() {
            [network] if network == ALLOW_NETWORK => Ok(SandboxNetworkPolicy::ALLOW_ALL),
            [network] if network == DENY_NETWORK => Ok(SandboxNetworkPolicy::DENY_ALL),
            _ => Err(
                "The sandbox base network policy cannot be verified for credential brokering."
                    .into(),
            ),
        }
    }

    pub async fn install_credential_overlay(
        &self,
        container_id: &str,
        overlay: SandboxCredentialOverlay,
    ) -> Result<(), BoxError> {
        self.with_authority(async {
            overlay.validate()?;
            let _guard = self.op_lock.lock().await;
            self.workspace_mutations
                .ensure_worker_unfenced(container_id)?;
            self.ensure_credential_source_owner(container_id).await?;
            self.admit_shared_overlay(container_id, &overlay).await?;
            let base = self.base_policy(container_id).await?;
            if !self.is_active(container_id) {
                let session = self.start(container_id, &base).await?;
                self.sessions
                    .lock()
                    .insert(container_id.to_string(), session);
            }
            self.remembered
                .lock()
                .entry(container_id.to_string())
                .or_insert(base);
            let owner = overlay.owner.clone();
            let lease = overlay.lease_id.clone();
            self.sessions
                .lock()
                .get(container_id)
                .expect("proxy installed")
                .proxy
                .install_credential_overlay(overlay)?;
            if let Err(error) = self
                .confirm_shared_overlay(container_id, &owner, &lease)
                .await
            {
                if let Some(session) = self.sessions.lock().get(container_id) {
                    session.proxy.remove_credential_overlay(&owner, &lease);
                }
                self.release_shared_overlay(container_id, &owner, &lease)
                    .await?;
                return Err(error);
            }
            Ok(())
        })
        .await
    }

    pub async fn remove_credential_overlay(
        &self,
        container_id: &str,
        owner: &str,
        lease_id: &str,
    ) -> Result<(), BoxError> {
        self.with_authority(async {
            let _guard = self.op_lock.lock().await;
            if let Some(session) = self.sessions.lock().get(container_id) {
                session.proxy.remove_credential_overlay(owner, lease_id);
            }
            // No coarse-network or relay teardown: a local empty map is not global ownership proof.
            self.release_shared_overlay(container_id, owner, lease_id)
                .await
        })
        .await
    }

    /// Stops the proxy and removes the relay and session network, leaving the container on the
    /// deny network (fail closed). The remembered policy survives so a reopen can restore it.
    pub async fn suspend(&self, container_id: &str) -> Result<(), BoxError> {
        self.with_authority(async {
            let _guard = self.op_lock.lock().await;
            self.suspend_locked(container_id).await
        })
        .await
    }

    pub(super) async fn suspend_locked(&self, container_id: &str) -> Result<(), BoxError> {
        self.ensure_credential_source_owner(container_id).await?;
        let shared_resume = self
            .shared_record(container_id)
            .await?
            .map(|record| record.resume_base.unwrap_or(record.base));
        if shared_resume.is_some() {
            self.shared_begin_policy(container_id, &SandboxNetworkPolicy::DENY_ALL)
                .await?;
        }
        self.propagate_child_policy(container_id, &SandboxNetworkPolicy::DENY_ALL);
        let previous = self.current_base.lock().remove(container_id);
        let attached_to_egress = self.teardown_locked(container_id).await?;
        if attached_to_egress {
            apply_network_policy(&self.docker, container_id, &SandboxNetworkPolicy::DENY_ALL)
                .await?;
            self.current_base
                .lock()
                .insert(container_id.to_string(), SandboxNetworkPolicy::DENY_ALL);
        } else if let Some(policy) = previous {
            self.current_base
                .lock()
                .insert(container_id.to_string(), policy);
        }
        if let Some(resume) = shared_resume {
            apply_network_policy(&self.docker, container_id, &SandboxNetworkPolicy::DENY_ALL)
                .await?;
            self.finish_shared_policy(container_id, &SandboxNetworkPolicy::DENY_ALL)
                .await?;
            let authority = self.shared_authority.as_ref().expect("shared suspend");
            let mut record = authority.read(container_id)?;
            record.resume_base = Some(resume);
            authority.write(&record)?;
        }
        Ok(())
    }

    /// Tears everything down for a container that is about to be deleted.
    pub async fn forget(&self, container_id: &str) -> Result<(), BoxError> {
        self.with_authority(async {
            let _guard = self.op_lock.lock().await;
            self.propagate_child_policy(container_id, &SandboxNetworkPolicy::DENY_ALL);
            self.current_base.lock().remove(container_id);
            {
                let mut children = self.credential_children.lock();
                children.remove(container_id);
                for children in children.values_mut() {
                    children.remove(container_id);
                }
            }
            self.teardown_locked(container_id).await?;
            self.remembered.lock().remove(container_id);
            Ok(())
        })
        .await
    }

    /// Returns only resources whose current generation is proven to belong to this handle.
    async fn owned_resources(
        &self,
        container_id: &str,
        owner: Option<&str>,
    ) -> Result<(Option<String>, Option<String>), BoxError> {
        let (network, relay) = resource_names(container_id);
        let relay = match self.docker.inspect_container(&relay, None).await {
            Ok(info) => {
                let claimed = info
                    .config
                    .and_then(|config| config.labels)
                    .and_then(|labels| labels.get(EGRESS_OWNER_LABEL).cloned());
                if owner.is_none() || claimed.as_deref() != owner {
                    return Err(
                        "Sandbox egress relay belongs to an unverified provider generation.".into(),
                    );
                }
                Some(info.id.ok_or("Sandbox egress relay identity is missing.")?)
            }
            Err(bollard::errors::Error::DockerResponseServerError {
                status_code: 404, ..
            }) => None,
            Err(error) => return Err(error.into()),
        };
        let network = match self.docker.inspect_network(&network, None).await {
            Ok(info) => {
                let claimed = info
                    .labels
                    .and_then(|labels| labels.get(EGRESS_OWNER_LABEL).cloned());
                if owner.is_none() || claimed.as_deref() != owner {
                    return Err(
                        "Sandbox egress network belongs to an unverified provider generation."
                            .into(),
                    );
                }
                Some(
                    info.id
                        .ok_or("Sandbox egress network identity is missing.")?,
                )
            }
            Err(bollard::errors::Error::DockerResponseServerError {
                status_code: 404, ..
            }) => None,
            Err(error) => return Err(error.into()),
        };
        Ok((network, relay))
    }

    async fn teardown_locked(&self, container_id: &str) -> Result<bool, BoxError> {
        let session = self.sessions.lock().remove(container_id);
        let shared_record = self.shared_record(container_id).await?;
        let expected_owner = match &shared_record {
            Some(record) => record.relay.as_ref().map(|relay| relay.owner.as_str()),
            None => session.as_ref().map(|session| session.owner.as_str()),
        };
        let resources = self.owned_resources(container_id, expected_owner).await;
        let resources = resources.and_then(|(network, relay)| {
            if let Some(expected) = shared_record.as_ref().and_then(|r| r.relay.as_ref())
                && (network
                    .as_ref()
                    .is_some_and(|id| id != &expected.network_id)
                    || relay.as_ref().is_some_and(|id| id != &expected.relay_id))
            {
                return Err("Shared Docker teardown resource generation changed.".into());
            }
            Ok((network, relay))
        });
        // Always revoke this handle's own proxy, even when foreign resources must remain.
        if let Some(session) = session {
            session.proxy.shutdown().await;
        }
        let (network, relay) = resources?;
        let had_egress = network.is_some() || relay.is_some();
        self.remove_resources(container_id, network, relay).await?;
        Ok(had_egress)
    }

    async fn remove_resources(
        &self,
        container_id: &str,
        network: Option<String>,
        relay: Option<String>,
    ) -> Result<(), BoxError> {
        if let Some(network) = &network {
            disconnect(&self.docker, network, container_id).await?;
        }
        if let Some(relay) = relay {
            self.docker
                .remove_container(
                    &relay,
                    Some(RemoveContainerOptions {
                        force: true,
                        ..Default::default()
                    }),
                )
                .await?;
        }
        if let Some(network) = network {
            self.docker.remove_network(&network).await?;
        }
        Ok(())
    }

    async fn start(
        &self,
        container_id: &str,
        policy: &SandboxNetworkPolicy,
    ) -> Result<SessionEgress, BoxError> {
        // Reopen/takeover outside a credential lock must not destroy another SDK's live relay.
        self.owned_resources(container_id, None).await?;
        if self.docker.inspect_image(&self.relay_image).await.is_err() {
            return Err(format!(
                "domain-level network policies on the Docker backend route through an egress \
                 relay that runs on the \"{}\" image, which is not present. Run `docker build -t \
                 {} sandbox/` from the repo root.",
                self.relay_image, self.relay_image
            )
            .into());
        }
        let ca = self
            .ca
            .get_or_try_init(|| async { CertificateAuthority::generate().map(Arc::new) })
            .await?
            .clone();
        let token = adam_sandbox_egress::random_token()?;
        let owner = adam_sandbox_egress::random_token()?;
        ensure_policy_networks(&self.docker).await?;

        let (bind_ip, relay_target, extra_hosts) = self.proxy_endpoint().await;
        let proxy = EgressProxy::spawn_with_options(
            SocketAddr::new(bind_ip, 0),
            policy.clone(),
            ca.clone(),
            Some(Arc::new(|entry: &adam_sandbox_egress::EgressLogEntry| {
                if !entry.allowed {
                    tracing::info!(
                        host = %entry.host,
                        method = %entry.method,
                        "sandbox egress denied by network policy"
                    );
                }
            })),
            None,
            EgressProxyOptions {
                connection_token: Some(token.clone()),
                ..Default::default()
            },
        )
        .await?;
        let session = SessionEgress {
            proxy,
            owner: owner.clone(),
        };
        let proxy_port = session.proxy.local_addr().port();

        let wired: Result<(), BoxError> = async {
            let (network, relay) = resource_names(container_id);
            self.docker
                .create_network(NetworkCreateRequest {
                    name: network.clone(),
                    internal: Some(true),
                    labels: Some(HashMap::from([
                        ("adam.sandbox".to_string(), "1".to_string()),
                        (EGRESS_OWNER_LABEL.to_string(), owner.clone()),
                    ])),
                    ..Default::default()
                })
                .await?;

            let labels = HashMap::from([
                (EGRESS_OWNER_LABEL.to_string(), owner.clone()),
                ("adam.sandbox".to_string(), "1".to_string()),
                ("adam.sandbox.role".to_string(), "egress-relay".to_string()),
                (
                    "adam.sandbox.session-container".to_string(),
                    container_id.to_string(),
                ),
            ]);
            self.docker
                .create_container(
                    Some(CreateContainerOptions {
                        name: Some(relay.clone()),
                        platform: String::new(),
                    }),
                    ContainerCreateBody {
                        image: Some(self.relay_image.clone()),
                        entrypoint: Some(vec!["python3".to_string()]),
                        cmd: Some(vec![
                            "-c".to_string(),
                            RELAY_SCRIPT.to_string(),
                            EGRESS_PROXY_ALIAS.to_string(),
                            relay_target.clone(),
                            proxy_port.to_string(),
                            EGRESS_RELAY_PORT.to_string(),
                            token.clone(),
                            RELAY_READY_FILE.to_string(),
                        ]),
                        labels: Some(labels),
                        host_config: Some(HostConfig {
                            network_mode: Some(network.clone()),
                            extra_hosts: Some(extra_hosts.clone()),
                            ..Default::default()
                        }),
                        networking_config: Some(NetworkingConfig {
                            endpoints_config: Some(HashMap::from([(
                                network.clone(),
                                EndpointSettings {
                                    aliases: Some(vec![EGRESS_PROXY_ALIAS.to_string()]),
                                    ..Default::default()
                                },
                            )])),
                        }),
                        ..Default::default()
                    },
                )
                .await?;
            self.docker.start_container(&relay, None).await?;
            self.wait_for_relay(&relay).await?;
            // Only now give the relay a route to the host: it has already bound its
            // session-network address.
            connect(&self.docker, ALLOW_NETWORK, &relay, None).await?;

            attach_exclusively(&self.docker, container_id, &network).await?;
            disconnect(&self.docker, DENY_NETWORK, container_id).await?;
            self.install_ca(container_id, ca.ca_cert_pem()).await
        }
        .await;

        match wired {
            Ok(()) => Ok(session),
            Err(error) => {
                // Only clean up resources positively attributed to this attempted generation.
                if let Ok((network, relay)) = self.owned_resources(container_id, Some(&owner)).await
                {
                    let _ = self.remove_resources(container_id, network, relay).await;
                }
                session.proxy.shutdown().await;
                Err(error)
            }
        }
    }

    /// Where the proxy listens and how the relay reaches it. On Linux the allow network's
    /// gateway is a host address, so the proxy binds there (never on a public interface) and the
    /// relay dials it directly. Docker Desktop's gateway lives inside its VM, so the proxy binds
    /// loopback and the relay dials `host.docker.internal`.
    async fn proxy_endpoint(&self) -> (IpAddr, String, Vec<String>) {
        if let Some(gateway) = crate::network::allow_network_gateway(&self.docker).await
            && std::net::TcpListener::bind((gateway, 0)).is_ok()
        {
            return (gateway, gateway.to_string(), Vec::new());
        }
        (
            IpAddr::V4(Ipv4Addr::LOCALHOST),
            "host.docker.internal".to_string(),
            vec!["host.docker.internal:host-gateway".to_string()],
        )
    }

    async fn wait_for_relay(&self, relay: &str) -> Result<(), BoxError> {
        for _ in 0..100 {
            let ready = exec_collect_as(
                &self.docker,
                relay,
                vec![
                    "test".to_string(),
                    "-e".to_string(),
                    RELAY_READY_FILE.to_string(),
                ],
                None,
                None,
            )
            .await;
            if matches!(ready, Ok((0, _, _))) {
                return Ok(());
            }
            let running = self
                .docker
                .inspect_container(relay, None)
                .await
                .ok()
                .and_then(|inspect| inspect.state)
                .and_then(|state| state.running)
                .unwrap_or(false);
            if !running {
                return Err(format!("the sandbox egress relay \"{relay}\" exited").into());
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        Err(format!("the sandbox egress relay \"{relay}\" did not become ready").into())
    }

    async fn install_ca(&self, container_id: &str, pem: &str) -> Result<(), BoxError> {
        let dir = EGRESS_CA_PATH
            .rsplit_once('/')
            .map_or("/", |(dir, _)| dir)
            .to_string();
        let (exit_code, _out, stderr) = exec_collect_as(
            &self.docker,
            container_id,
            vec![
                "/bin/sh".to_string(),
                "-c".to_string(),
                format!("mkdir -p '{dir}' && cat > '{EGRESS_CA_PATH}'"),
            ],
            Some(Bytes::from(pem.to_string())),
            Some("root"),
        )
        .await?;
        if exit_code != 0 {
            return Err(format!(
                "installing the egress CA into the sandbox container failed: {}",
                String::from_utf8_lossy(&stderr)
            )
            .into());
        }
        Ok(())
    }
}

/// `(session network, relay container)` names for a container.
pub fn resource_names(container_id: &str) -> (String, String) {
    let short: String = container_id.chars().take(12).collect();
    (
        format!("{EGRESS_NETWORK_PREFIX}{short}"),
        format!("{EGRESS_RELAY_PREFIX}{short}"),
    )
}

#[cfg(test)]
#[path = "egress_tests.rs"]
mod tests;
