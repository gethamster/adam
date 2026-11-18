//! OpenShell provider. Gateway credentials stay in the host's configured CLI state.
//! Select this backend explicitly; it does not alter Adam's default provider order.
mod ownership;
mod process;
pub mod thread;

use adam_definitions::sandbox::*;
use adam_definitions::{BoxError, BoxFuture, BoxStream};
use bytes::Bytes;
use futures::StreamExt;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{path::PathBuf, process::Stdio, sync::Arc, time::Duration};
use tokio::io::AsyncWriteExt;

/// Operator-owned OpenShell configuration, never supplied by workload input.
#[derive(Clone, Debug)]
pub struct OpenShellConfig {
    pub cli: PathBuf,
    pub gateway: String,
    pub config_home: PathBuf,
    pub state_home: PathBuf,
    pub tls_directory: PathBuf,
    pub image: String,
}

impl OpenShellConfig {
    /// Validate an immutable image and explicit CLI/configuration locations.
    ///
    /// # Errors
    /// Returns an error for relative paths, missing gateway or an unpinned image.
    pub fn validate(&self) -> Result<(), BoxError> {
        if !self.cli.is_absolute()
            || !self.config_home.is_absolute()
            || !self.state_home.is_absolute()
            || !self.tls_directory.is_absolute()
            || self.gateway.is_empty()
            || self.gateway.starts_with('-')
        {
            return Err("OpenShell requires absolute operator paths and a gateway name".into());
        }
        let digest = self
            .image
            .strip_prefix("sha256:")
            .or_else(|| self.image.rsplit_once("@sha256:").map(|(_, digest)| digest));
        if !digest.is_some_and(|d| d.len() == 64 && d.bytes().all(|b| b.is_ascii_hexdigit())) {
            return Err("OpenShell workload image must be pinned by SHA-256 digest".into());
        }
        Ok(())
    }

    fn command(&self) -> tokio::process::Command {
        let mut command = tokio::process::Command::new(&self.cli);
        command
            .env_clear()
            .env("PATH", "/usr/bin:/bin:/usr/sbin:/sbin")
            .env("XDG_CONFIG_HOME", &self.config_home)
            .env("XDG_STATE_HOME", &self.state_home)
            .env("OPENSHELL_LOCAL_TLS_DIR", &self.tls_directory)
            .args(["--color", "never", "-g", &self.gateway])
            .kill_on_drop(true);
        command
    }

    #[expect(
        clippy::disallowed_methods,
        reason = "host-side runtime I/O, outside durable workflow bodies"
    )]
    async fn output(&self, args: &[&str]) -> Result<std::process::Output, BoxError> {
        Ok(
            tokio::time::timeout(Duration::from_secs(60), self.command().args(args).output())
                .await??,
        )
    }

    async fn checked(&self, args: &[&str]) -> Result<Vec<u8>, BoxError> {
        let output = self.output(args).await?;
        if !output.status.success() {
            // The CLI may include private configuration in diagnostics. Keep it host-side.
            return Err(format!("OpenShell {} failed ({})", args.join(" "), output.status).into());
        }
        Ok(output.stdout)
    }
}

/// Persistent OpenShell backend using the owning gateway's CLI contract.
#[derive(Clone, Debug)]
pub struct OpenShellBackend {
    config: OpenShellConfig,
}

impl OpenShellBackend {
    /// Construct an explicitly configured backend.
    ///
    /// # Errors
    /// Rejects mutable images and incomplete operator configuration.
    pub fn new(config: OpenShellConfig) -> Result<Self, BoxError> {
        config.validate()?;
        Ok(Self { config })
    }
}

fn name(key: &str) -> String {
    let digest = format!("{:x}", Sha256::digest(key.as_bytes()));
    format!("adam-{}", &digest[..14]) // OpenShell permits at most 19 characters.
}

fn scoped_path(path: &str) -> Result<String, BoxError> {
    let relative = path
        .strip_prefix("/workspace/")
        .or_else(|| path.strip_prefix("/sandbox/"))
        .unwrap_or(path);
    if relative.is_empty()
        || relative.starts_with('/')
        || relative
            .split('/')
            .any(|p| p.is_empty() || p == "." || p == "..")
        || relative.contains('\0')
    {
        return Err("path must identify a file within the sandbox workspace".into());
    }
    Ok(format!("/sandbox/{relative}"))
}

// Bound retained input before polling another chunk or contacting the gateway.
const MAX_FILE_BYTES: usize = 8 * 1024 * 1024;

async fn bounded_file_bytes(
    mut data: BoxStream<'static, Result<Bytes, BoxError>>,
) -> Result<Bytes, BoxError> {
    let mut bytes = Vec::new();
    while let Some(chunk) = data.next().await {
        let chunk = chunk?;
        if chunk.len() > MAX_FILE_BYTES - bytes.len() {
            return Err("OpenShell file exceeds 8 MiB limit".into());
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes.into())
}

#[derive(Clone)]
struct Remote {
    config: OpenShellConfig,
    name: String,
    id: String,
    ownership: ownership::Identity,
}

impl Remote {
    async fn inspect(config: &OpenShellConfig, name: &str) -> Result<Value, BoxError> {
        Ok(serde_json::from_slice(
            &config
                .checked(&["sandbox", "get", name, "-o", "json"])
                .await?,
        )?)
    }

    #[expect(
        clippy::disallowed_methods,
        reason = "host-side runtime I/O, outside durable workflow bodies"
    )]
    async fn ready(&self) -> Result<(), BoxError> {
        for _ in 0..120 {
            let state = Self::inspect(&self.config, &self.name).await?;
            if state["id"] != self.id {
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

    async fn stop(&self) -> Result<(), BoxError> {
        let transition = self.ownership.transition()?;
        self.config
            .checked(&["sandbox", "stop", &self.name])
            .await?;
        self.ownership.stopped(&transition)
    }

    async fn stop_admitted_process(&self, lease: &ownership::Operation) -> Result<(), BoxError> {
        if let Err(error) = self.config.checked(&["sandbox", "stop", &self.name]).await {
            self.ownership.uncertain_during_operation(lease)?;
            return Err(error);
        }
        self.ownership.stopped_during_operation(lease)
    }

    #[expect(
        clippy::disallowed_methods,
        reason = "host-side runtime I/O, outside durable workflow bodies"
    )]
    async fn file_command(
        &self,
        operation: &str,
        path: &str,
        input: Option<Bytes>,
    ) -> Result<std::process::Output, BoxError> {
        let lease = self.ownership.operation()?;
        let path = scoped_path(path)?;
        let mut child = self
            .config
            .command()
            .args([
                "sandbox",
                "exec",
                &self.name,
                "--no-tty",
                "--no-login-shell",
                "--timeout",
                "30",
                "--",
                "/usr/local/bin/adam-openshell-file",
                operation,
                path.trim_start_matches("/sandbox/"),
            ])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()?;
        let mut stdin = child.stdin.take().ok_or("OpenShell stdin unavailable")?;
        let write = async move {
            if let Some(bytes) = input {
                stdin.write_all(&bytes).await?;
            }
            drop(stdin);
            Ok::<_, BoxError>(())
        };
        let outcome = tokio::try_join!(write, async {
            Ok::<_, BoxError>(
                tokio::time::timeout(Duration::from_secs(40), child.wait_with_output()).await??,
            )
        });
        match outcome {
            Ok(((), output)) => Ok(output),
            Err(error) => {
                self.ownership.uncertain_during_operation(&lease)?;
                Err(error)
            }
        }
    }
}

impl SandboxBackend for OpenShellBackend {
    fn name(&self) -> &str {
        "openshell"
    }

    fn prewarm(
        &self,
        input: SandboxBackendPrewarmInput,
    ) -> BoxFuture<'_, Result<SandboxBackendPrewarmResult, BoxError>> {
        Box::pin(async move {
            if input.bootstrap.is_some() {
                return Err("OpenShell authored bootstrap hooks are not supported; bake tools into the image".into());
            }
            let root = self.config.state_home.join("adam-openshell-templates");
            std::fs::create_dir_all(&root)?;
            let path = root.join(format!(
                "{:x}.json",
                Sha256::digest(input.template_key.as_bytes())
            ));
            let seeds: Vec<_> = input
                .seed_files
                .into_iter()
                .map(|f| (f.path, f.content.to_vec()))
                .collect();
            for (path, _) in &seeds {
                scoped_path(path)?;
            }
            let bytes = serde_json::to_vec(&seeds)?;
            if path.exists() {
                if std::fs::read(path)? != bytes {
                    return Err("immutable OpenShell template changed".into());
                }
                return Ok(SandboxBackendPrewarmResult { reused: true });
            }
            use std::io::Write;
            let mut temporary = tempfile::NamedTempFile::new_in(&root)?;
            temporary.write_all(&bytes)?;
            temporary.as_file().sync_all()?;
            match temporary.persist_noclobber(&path) {
                Ok(_) => {}
                Err(error) if error.error.kind() == std::io::ErrorKind::AlreadyExists => {
                    if std::fs::read(path)? != bytes {
                        return Err("immutable OpenShell template changed".into());
                    }
                }
                Err(error) => return Err(error.error.into()),
            }
            Ok(SandboxBackendPrewarmResult { reused: false })
        })
    }

    fn create(
        &self,
        input: SandboxBackendCreateInput,
    ) -> BoxFuture<'_, Result<Box<dyn SandboxBackendHandle>, BoxError>> {
        Box::pin(async move {
            let seeds: Vec<(String, Vec<u8>)> = if let Some(key) = &input.template_key {
                let path = self
                    .config
                    .state_home
                    .join("adam-openshell-templates")
                    .join(format!("{:x}.json", Sha256::digest(key.as_bytes())));
                serde_json::from_slice(&std::fs::read(path)?)?
            } else {
                Vec::new()
            };
            let name = name(&input.session_key);
            let expected = json!({"gateway":self.config.gateway,"image":self.config.image,"name":name,"template":input.template_key});
            if let Some(previous) = &input.existing_metadata {
                for key in ["gateway", "image", "name", "template"] {
                    if previous.get(key) != expected.get(key) {
                        return Err("OpenShell reconnect configuration changed".into());
                    }
                }
            }
            let transition = ownership::Transition::open(&self.config.state_home, &name)?;
            // List rather than treating any failed get (including auth/network errors) as absence.
            let listing = self
                .config
                .checked(&["sandbox", "list", "-o", "json"])
                .await?;
            let listing: Value = serde_json::from_slice(&listing)?;
            let entries = listing
                .as_array()
                .or_else(|| listing.get("sandboxes").and_then(Value::as_array))
                .ok_or("unexpected OpenShell sandbox list schema")?;
            let present = entries.iter().any(|entry| entry["name"] == name);
            if present && input.existing_metadata.is_none() {
                return Err("OpenShell sandbox exists without persisted session state; explicit reconciliation is required".into());
            }
            if !present {
                if input.existing_metadata.is_some() {
                    return Err(
                        "persisted OpenShell sandbox is missing; explicit recovery is required"
                            .into(),
                    );
                }
                self.config
                    .checked(&[
                        "sandbox",
                        "create",
                        "--name",
                        &name,
                        "--from",
                        &self.config.image,
                        "--no-auto-providers",
                        "--detach",
                        "--",
                        "/bin/sleep",
                        "infinity",
                    ])
                    .await?;
            }
            let state = Remote::inspect(&self.config, &name).await?;
            let id = state["id"]
                .as_str()
                .ok_or("OpenShell sandbox ID missing")?
                .to_owned();
            if let Some(previous) = &input.existing_metadata
                && previous.get("id") != Some(&json!(id))
            {
                return Err("OpenShell sandbox identity differs from persisted session".into());
            }
            let generation = input
                .existing_metadata
                .as_ref()
                .and_then(|m| m.get("ownershipGeneration"))
                .and_then(Value::as_u64);
            let turn = input
                .tags
                .as_ref()
                .and_then(|tags| tags.get("adam.ownerTurnSequence"))
                .map(|value| value.parse())
                .transpose()?;
            let (ownership, _initialization_lease) = transition.claim(&id, generation, turn)?;
            if state["phase"] == "Stopped" {
                self.config.checked(&["sandbox", "start", &name]).await?;
            }
            let remote = Arc::new(Remote {
                config: self.config.clone(),
                name,
                id,
                ownership,
            });
            remote.ready().await?;
            let session = adam_sandbox::build_sandbox_session(remote.clone());
            let seed_digest = format!("{:x}", Sha256::digest(serde_json::to_vec(&seeds)?));
            let marker = session
                .read_text_file(SandboxReadTextFileOptions {
                    path: ".adam-template-ready".into(),
                    ..Default::default()
                })
                .await?;
            match marker {
                Some(marker) if marker == seed_digest => {}
                Some(_) => return Err("OpenShell template marker mismatch".into()),
                None if input.existing_metadata.is_some() => {
                    return Err("persisted workspace template marker missing".into());
                }
                None => {
                    for (path, bytes) in seeds {
                        session.write_binary_file(&path, bytes.into()).await?;
                    }
                    session
                        .write_text_file(".adam-template-ready", seed_digest)
                        .await?;
                }
            }
            Ok(Box::new(Handle {
                remote,
                session,
                key: input.session_key,
                template: input.template_key,
            }) as Box<dyn SandboxBackendHandle>)
        })
    }
}

struct Handle {
    remote: Arc<Remote>,
    session: Arc<dyn SandboxSession>,
    key: String,
    template: Option<String>,
}
impl SandboxBackendHandle for Handle {
    fn session(&self) -> Arc<dyn SandboxSession> {
        self.session.clone()
    }
    fn use_session(
        &self,
        options: Option<Value>,
    ) -> BoxFuture<'_, Result<Arc<dyn SandboxSession>, BoxError>> {
        Box::pin(async move {
            if let Some(options) = options
                && let Some(policy) = options.get("networkPolicy")
            {
                self.session
                    .set_network_policy(serde_json::from_value(policy.clone())?)
                    .await?;
            }
            Ok(self.session.clone())
        })
    }
    fn capture_state(&self) -> BoxFuture<'_, Result<SandboxBackendSessionState, BoxError>> {
        Box::pin(async {
            Ok(SandboxBackendSessionState {
                backend_name: "openshell".into(),
                session_key: self.key.clone(),
                metadata:
                    json!({"gateway":self.remote.config.gateway,"image":self.remote.config.image,
                             "name":self.remote.name,"id":self.remote.id,"template":self.template,
                             "ownershipGeneration":self.remote.ownership.generation})
                    .as_object()
                    .ok_or("invalid state")?
                    .clone(),
            })
        })
    }
    fn stop(&self) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(self.remote.stop())
    }
    fn shutdown(&self) -> BoxFuture<'_, Result<(), BoxError>> {
        self.stop()
    }
    fn delete(&self, _options: SandboxDeleteOptions) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async {
            let transition = self.remote.ownership.transition()?;
            self.remote
                .config
                .checked(&["sandbox", "delete", &self.remote.name])
                .await?;
            self.remote.ownership.stopped(&transition)
        })
    }
}

impl InternalSandboxSession for Remote {
    fn acquire_operation_lease(
        &self,
    ) -> BoxFuture<'_, Result<Option<Box<dyn SandboxOperationLease>>, BoxError>> {
        Box::pin(async {
            Ok(Some(
                Box::new(self.ownership.operation()?) as Box<dyn SandboxOperationLease>
            ))
        })
    }

    fn id(&self) -> &str {
        &self.id
    }
    fn resolve_path(&self, path: &str) -> String {
        // Actual file operations validate this result, including traversal and absolute paths.
        if path.starts_with('/') {
            path.into()
        } else {
            format!("/sandbox/{path}")
        }
    }
    fn spawn(
        &self,
        options: SandboxSpawnOptions,
    ) -> BoxFuture<'_, Result<Box<dyn SandboxProcess>, BoxError>> {
        Box::pin(process::spawn(self.clone(), options))
    }
    fn read_file(
        &self,
        path: &str,
    ) -> BoxFuture<'_, Result<Option<BoxStream<'static, Result<Bytes, BoxError>>>, BoxError>> {
        let path = path.to_owned();
        Box::pin(async move {
            let output = self.file_command("read", &path, None).await?;
            if output.status.code() == Some(44) {
                return Ok(None);
            }
            if !output.status.success() {
                return Err("OpenShell file read failed".into());
            }
            Ok(Some(
                futures::stream::once(async move { Ok(Bytes::from(output.stdout)) }).boxed(),
            ))
        })
    }
    fn write_file(
        &self,
        path: &str,
        data: BoxStream<'static, Result<Bytes, BoxError>>,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
        let path = path.to_owned();
        Box::pin(async move {
            let bytes = bounded_file_bytes(data).await?;
            let output = self.file_command("write", &path, Some(bytes)).await?;
            if !output.status.success() {
                return Err("OpenShell file write failed".into());
            }
            Ok(())
        })
    }
    fn remove_path(
        &self,
        options: SandboxRemovePathOptions,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async move {
            if options.recursive {
                return Err("recursive removal is not supported by this OpenShell adapter".into());
            }
            let output = self.file_command("remove", &options.path, None).await?;
            if !output.status.success() && !(options.force && output.status.code() == Some(44)) {
                return Err("OpenShell file removal failed".into());
            }
            Ok(())
        })
    }
    fn set_network_policy(
        &self,
        policy: SandboxNetworkPolicy,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async move {
            policy.ensure_conditional_header_support(false)?;
            if policy != SandboxNetworkPolicy::DENY_ALL {
                return Err(
                    "OpenShell network policy widening requires operator configuration".into(),
                );
            }
            let state: Value = serde_json::from_slice(
                &self
                    .config
                    .checked(&["policy", "get", &self.name, "--full", "-o", "json"])
                    .await?,
            )?;
            let policy = state
                .get("policy")
                .and_then(Value::as_object)
                .ok_or("OpenShell effective policy missing")?;
            if policy
                .get("network_policies")
                .is_some_and(|p| p.as_object().is_none_or(|p| !p.is_empty()))
            {
                return Err(
                    "OpenShell policy contains network grants; cannot claim deny-all".into(),
                );
            }
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn oversized_input_stops_polling_at_limit() {
        let chunks = futures::stream::iter([
            Ok(Bytes::from(vec![0; MAX_FILE_BYTES])),
            Ok(Bytes::from_static(b"overflow")),
        ])
        .chain(futures::stream::once(async {
            panic!("must not poll the producer after the size limit is exceeded")
        }))
        .boxed();
        assert!(bounded_file_bytes(chunks).await.is_err());
    }

    #[tokio::test]
    async fn bounded_input_preserves_bytes_and_producer_errors() {
        let chunks = futures::stream::iter([
            Ok(Bytes::from_static(b"hello")),
            Ok(Bytes::from_static(b" world")),
        ])
        .boxed();
        assert_eq!(
            bounded_file_bytes(chunks).await.expect("valid input"),
            "hello world"
        );
        let chunks = futures::stream::iter([Err("producer failed".into())]).boxed();
        assert_eq!(
            bounded_file_bytes(chunks)
                .await
                .expect_err("producer error")
                .to_string(),
            "producer failed"
        );
    }

    #[test]
    fn rejects_paths_outside_workspace() {
        for path in [
            "../private",
            "/etc/passwd",
            "/workspace/../secret",
            "a//b",
            "/sandbox/a/../../b",
        ] {
            assert!(scoped_path(path).is_err(), "accepted {path}");
        }
        assert_eq!(
            scoped_path("/workspace/okf/feature.md").expect("valid path"),
            "/sandbox/okf/feature.md"
        );
    }
    #[test]
    fn stable_names_fit_gateway_limit() {
        assert_eq!(name("session"), name("session"));
        assert_ne!(name("session"), name("other"));
        assert_eq!(name("session").len(), 19);
    }
}
