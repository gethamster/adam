//! Whole-thread environments: a persistent sandbox whose own command is the
//! thread's agent process. The host owner holds gateway credentials and the
//! generation records; the workload receives neither. Each start advances the
//! generation, so a stale or concurrent owner cannot stop or adopt a newer one.
use crate::{OpenShellConfig, ownership};
use adam_definitions::BoxError;
use serde::Serialize;
use serde_json::Value;
use std::{path::Path, time::Duration};

/// The provider identity of one owned generation.
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ThreadEnvironment {
    pub name: String,
    pub sandbox_id: String,
    pub generation: u64,
    pub phase: String,
}

/// Host-side owner of thread environments on one explicitly configured gateway.
#[derive(Clone, Debug)]
pub struct ThreadEnvironments {
    config: OpenShellConfig,
}

fn valid_name(name: &str) -> Result<(), BoxError> {
    if name.is_empty()
        || name.len() > 19
        || !name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        || name.starts_with('-')
    {
        return Err("Thread environment names are 1-19 lowercase letters, digits or '-'".into());
    }
    Ok(())
}

impl ThreadEnvironments {
    /// # Errors
    /// Rejects mutable images and incomplete operator configuration.
    pub fn new(config: OpenShellConfig) -> Result<Self, BoxError> {
        config.validate()?;
        Ok(Self { config })
    }

    async fn inspect(&self, name: &str) -> Result<Value, BoxError> {
        Ok(serde_json::from_slice(
            &self
                .config
                .checked(&["sandbox", "get", name, "-o", "json"])
                .await?,
        )?)
    }

    #[expect(
        clippy::disallowed_methods,
        reason = "host-side runtime I/O, outside durable workflow bodies"
    )]
    async fn ready(&self, name: &str, id: &str) -> Result<(), BoxError> {
        for _ in 0..240 {
            let state = self.inspect(name).await?;
            if state["id"] != id {
                return Err("OpenShell sandbox identity changed".into());
            }
            match state["phase"].as_str() {
                Some("Ready") => return Ok(()),
                Some("Failed" | "Error") => return Err("OpenShell sandbox failed readiness".into()),
                _ => tokio::time::sleep(Duration::from_millis(250)).await,
            }
        }
        Err("OpenShell sandbox readiness timed out".into())
    }

    /// Create a new environment running `command` and own its first generation.
    /// An existing sandbox or ownership record is never adopted.
    ///
    /// # Errors
    /// Fails closed on existing names, provider errors or readiness timeout.
    pub async fn create(
        &self,
        name: &str,
        policy: &Path,
        providers: &[String],
        command: &[String],
    ) -> Result<ThreadEnvironment, BoxError> {
        valid_name(name)?;
        if !policy.is_absolute() || command.is_empty() {
            return Err("Thread creation requires an absolute policy and a command".into());
        }
        let transition = ownership::Transition::open(&self.config.state_home, name)?;
        let policy = policy.to_str().ok_or("Policy path must be UTF-8")?;
        let mut args = vec![
            "sandbox",
            "create",
            "--name",
            name,
            "--from",
            &self.config.image,
            "--policy",
            policy,
            "--no-auto-providers",
            "--detach",
        ];
        for provider in providers {
            args.extend(["--provider", provider.as_str()]);
        }
        args.push("--");
        args.extend(command.iter().map(String::as_str));
        self.config.checked(&args).await?;
        let state = self.inspect(name).await?;
        let id = state["id"].as_str().ok_or("OpenShell sandbox ID missing")?;
        let (identity, _lease) = transition.claim(id, None, Some(0))?;
        self.ready(name, id).await?;
        Ok(ThreadEnvironment {
            name: name.into(),
            sandbox_id: id.into(),
            generation: identity.generation,
            phase: "Ready".into(),
        })
    }

    /// Start a stopped environment as the next generation of its recorded identity.
    ///
    /// # Errors
    /// A concurrent owner, stale expected generation or changed identity is refused.
    pub async fn wake(
        &self,
        name: &str,
        sandbox_id: &str,
        expected_generation: u64,
    ) -> Result<ThreadEnvironment, BoxError> {
        valid_name(name)?;
        let transition = ownership::Transition::open(&self.config.state_home, name)?;
        let state = self.inspect(name).await?;
        if state["id"] != sandbox_id {
            return Err("Thread sandbox identity changed; explicit recovery is required".into());
        }
        let (identity, _lease) = transition.claim(
            sandbox_id,
            Some(expected_generation),
            Some(expected_generation),
        )?;
        if state["phase"] == "Stopped" {
            self.config.checked(&["sandbox", "start", name]).await?;
        }
        self.ready(name, sandbox_id).await?;
        Ok(ThreadEnvironment {
            name: name.into(),
            sandbox_id: sandbox_id.into(),
            generation: identity.generation,
            phase: "Ready".into(),
        })
    }

    /// Stop exactly this generation after its owner has acknowledged quiescence.
    /// An uncertain stop is recorded and blocks later ownership until reconciled.
    ///
    /// # Errors
    /// Stale generations, admitted operations and provider failures are refused.
    pub async fn stop(
        &self,
        name: &str,
        sandbox_id: &str,
        generation: u64,
    ) -> Result<ThreadEnvironment, BoxError> {
        valid_name(name)?;
        let identity =
            ownership::Identity::attach(&self.config.state_home, name, sandbox_id, generation)?;
        let transition = identity.transition()?;
        if let Err(error) = self.config.checked(&["sandbox", "stop", name]).await {
            identity.uncertain(&transition)?;
            return Err(error);
        }
        identity.stopped(&transition)?;
        let state = self.inspect(name).await?;
        Ok(ThreadEnvironment {
            name: name.into(),
            sandbox_id: sandbox_id.into(),
            generation,
            phase: state["phase"].as_str().unwrap_or("Unknown").into(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn names_are_provider_safe() {
        for name in ["tm-0123456789ab", "a", "thread-1"] {
            assert!(valid_name(name).is_ok(), "{name}");
        }
        for name in ["", "-x", "Upper", "a/b", "a_b", "01234567890123456789"] {
            assert!(valid_name(name).is_err(), "{name}");
        }
    }
}
