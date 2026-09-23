//! One session's live network policy: the enforcement [`crate::network::plan`] chose, and the
//! egress proxy an allow-list (or best-effort mode) runs through.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;

use adam_definitions::BoxError;
use adam_definitions::sandbox::SandboxNetworkPolicy;
use adam_sandbox_egress::{CertificateAuthority, EgressProxy, EgressProxyOptions};

use crate::network::{
    Enforcement, HostTools, Platform, UnenforceableNetworkPolicyError, plan, wrap_command,
};

/// How to launch one command under the session's policy.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Launch {
    pub program: String,
    pub args: Vec<String>,
    /// Set after the caller's own environment, so it wins.
    pub env: BTreeMap<String, String>,
}

struct RunningProxy {
    proxy: EgressProxy,
    password: String,
    ca_path: PathBuf,
}

struct State {
    policy: SandboxNetworkPolicy,
    outcome: Result<Enforcement, UnenforceableNetworkPolicyError>,
    proxy: Option<RunningProxy>,
}

/// A session's network policy and the machinery enforcing it.
pub struct SessionNetwork {
    platform: Platform,
    tools: HostTools,
    best_effort: bool,
    /// Where the proxy's CA bundle is written (outside `/workspace`).
    ca_path: PathBuf,
    state: tokio::sync::Mutex<State>,
    /// The policy last applied, readable without awaiting (for `capture_state`).
    current: parking_lot::Mutex<SandboxNetworkPolicy>,
}

impl SessionNetwork {
    /// A session that starts unrestricted (allow-all).
    pub fn new(platform: Platform, tools: HostTools, best_effort: bool, ca_path: PathBuf) -> Self {
        Self {
            platform,
            tools,
            best_effort,
            ca_path,
            state: tokio::sync::Mutex::new(State {
                policy: SandboxNetworkPolicy::ALLOW_ALL,
                outcome: Ok(Enforcement::Unrestricted),
                proxy: None,
            }),
            current: parking_lot::Mutex::new(SandboxNetworkPolicy::ALLOW_ALL),
        }
    }

    /// The policy last applied.
    pub fn policy(&self) -> SandboxNetworkPolicy {
        self.current.lock().clone()
    }

    /// Applies `policy`. A policy this host cannot enforce is still recorded, so every later
    /// command fails closed, and the error is returned.
    pub async fn apply(&self, policy: SandboxNetworkPolicy) -> Result<(), BoxError> {
        let mut state = self.state.lock().await;
        let outcome = plan(&policy, self.platform, self.tools, self.best_effort);
        *self.current.lock() = policy.clone();
        state.policy = policy.clone();
        state.outcome = outcome.clone();

        match outcome {
            Ok(enforcement) if enforcement.needs_proxy() => {
                match &state.proxy {
                    Some(running) => running.proxy.set_policy(policy),
                    None => state.proxy = Some(self.start_proxy(policy).await?),
                }
                Ok(())
            }
            Ok(_) => {
                self.stop_proxy(&mut state).await;
                Ok(())
            }
            Err(error) => {
                self.stop_proxy(&mut state).await;
                Err(Box::new(error))
            }
        }
    }

    /// How to run `cmd args` under the current policy, or the error that refuses it. Restarts
    /// the proxy if a shutdown stopped it.
    pub async fn launch(&self, cmd: &str, args: &[String]) -> Result<Launch, BoxError> {
        let mut state = self.state.lock().await;
        let enforcement = state.outcome.clone().map_err(Box::new)?;
        if enforcement.needs_proxy() && state.proxy.is_none() {
            state.proxy = Some(self.start_proxy(state.policy.clone()).await?);
        }
        let proxy = state.proxy.as_ref().filter(|_| enforcement.needs_proxy());
        let proxy_port = proxy.map(|running| running.proxy.local_addr().port());
        let (program, args) = wrap_command(enforcement, proxy_port, cmd, args);
        let env = proxy.map(proxy_env).unwrap_or_default();
        Ok(Launch { program, args, env })
    }

    /// Stops the proxy. The policy stays recorded; the next command restarts the proxy.
    pub async fn shutdown(&self) {
        let mut state = self.state.lock().await;
        self.stop_proxy(&mut state).await;
    }

    async fn start_proxy(&self, policy: SandboxNetworkPolicy) -> Result<RunningProxy, BoxError> {
        let ca = Arc::new(CertificateAuthority::generate()?);
        if let Some(parent) = self.ca_path.parent() {
            tokio::fs::create_dir_all(parent).await?;
        }
        tokio::fs::write(&self.ca_path, ca.ca_cert_pem()).await?;
        let password = adam_sandbox_egress::random_token()?;
        let proxy = EgressProxy::spawn_with_options(
            SocketAddr::from(([127, 0, 0, 1], 0)),
            policy,
            ca,
            None,
            None,
            EgressProxyOptions {
                proxy_password: Some(password.clone()),
                ..Default::default()
            },
        )
        .await?;
        Ok(RunningProxy {
            proxy,
            password,
            ca_path: self.ca_path.clone(),
        })
    }

    async fn stop_proxy(&self, state: &mut State) {
        if let Some(running) = state.proxy.take() {
            running.proxy.shutdown().await;
            let _ = tokio::fs::remove_file(&running.ca_path).await;
        }
    }
}

fn proxy_env(running: &RunningProxy) -> BTreeMap<String, String> {
    let mut env = adam_sandbox_egress::env::sandbox_env_with_password(
        running.proxy.local_addr(),
        &running.ca_path,
        Some(&running.password),
    );
    // An empty NO_PROXY overrides any exemption list the caller passed.
    env.insert("NO_PROXY".to_string(), String::new());
    env.insert("no_proxy".to_string(), String::new());
    env
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;

    fn allow_list() -> SandboxNetworkPolicy {
        SandboxNetworkPolicy::Allow {
            allow: BTreeMap::from([("example.com".to_string(), vec![])]),
        }
    }

    const LINUX_TOOLS: HostTools = HostTools {
        sandbox_exec: false,
        unshare_net: true,
    };

    #[tokio::test]
    async fn an_unenforceable_policy_blocks_every_later_command() {
        let dir = tempfile::tempdir().unwrap();
        let network = SessionNetwork::new(
            Platform::Linux,
            LINUX_TOOLS,
            false,
            dir.path().join("ca.pem"),
        );
        assert!(network.launch("true", &[]).await.is_ok());

        let error = network.apply(allow_list()).await.unwrap_err();
        assert!(error.to_string().contains("domain allow-list"));
        assert_eq!(network.policy(), allow_list());
        let refused = network.launch("true", &[]).await.unwrap_err();
        assert!(refused.to_string().contains("Refusing to run commands"));

        // Switching to a policy the host can enforce unblocks the session.
        network.apply(SandboxNetworkPolicy::DENY_ALL).await.unwrap();
        let launch = network.launch("true", &[]).await.unwrap();
        assert_eq!(launch.program, "unshare");
    }

    #[tokio::test]
    async fn best_effort_routes_through_an_authenticated_proxy() {
        let dir = tempfile::tempdir().unwrap();
        let ca_path = dir.path().join("egress").join("ca.pem");
        let network = SessionNetwork::new(Platform::Linux, LINUX_TOOLS, true, ca_path.clone());
        network.apply(allow_list()).await.unwrap();
        let launch = network.launch("curl", &["-s".to_string()]).await.unwrap();
        assert_eq!(launch.program, "curl");
        let proxy = launch.env.get("HTTPS_PROXY").unwrap();
        assert!(proxy.starts_with("http://adam:"), "{proxy}");
        assert_eq!(launch.env.get("NO_PROXY").unwrap(), "");
        assert_eq!(
            launch.env.get("SSL_CERT_FILE").unwrap(),
            &ca_path.display().to_string()
        );
        assert!(ca_path.exists());

        network
            .apply(SandboxNetworkPolicy::ALLOW_ALL)
            .await
            .unwrap();
        assert!(network.launch("true", &[]).await.unwrap().env.is_empty());
        assert!(!ca_path.exists(), "the CA bundle goes with the proxy");
    }
}
