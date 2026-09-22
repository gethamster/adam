//! Builds and starts an agent binary's `serve` on an ephemeral port, then tears it down.
//!
//! No eve counterpart: eve's runner boots its dev server in-process with
//! `createDevelopmentServer(appRoot, { host: "127.0.0.1", port: 0 })`. An adam agent is a
//! separate compiled binary, so the local target is a child process instead — built with cargo
//! when asked, started on a free port, health-waited through `adam-client`, and killed on drop.

use std::path::PathBuf;
use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;

use adam_client::Client;
use adam_client::types::ClientOptions;
use tokio::process::{Child, Command};

/// The environment flag an adam server reads to know it is under an eval run
/// (eve: `EVE_EVALUATION_ENV_FLAG`).
pub const ADAM_EVALUATION_ENV_FLAG: &str = "ADAM_EVALUATION";
/// The per-run identifier an adam server stamps onto its runs (eve: `EVE_EVALUATION_RUN_ID_ENV`).
pub const ADAM_EVALUATION_RUN_ID_ENV: &str = "ADAM_EVALUATION_RUN_ID";

/// Env var the spawned target reads to discover the base URL of the server it is running
/// inside (eve's tools read Vercel-deployment env vars — `VERCEL_URL`/`WORKFLOW_LOCAL_BASE_URL`
/// — for the same purpose; adam has no deployment platform to source that from, so the spawner
/// sets it directly since it already knows the bound host/port before starting the child).
pub const ADAM_LOCAL_BASE_URL_ENV: &str = "ADAM_LOCAL_BASE_URL";
/// Set to `1` to stream the spawned server's stdout/stderr through the eval runner.
pub const INHERIT_OUTPUT_ENV: &str = "ADAM_EVALS_INHERIT_OUTPUT";

/// How to produce and start the local target binary.
#[derive(Clone, Debug)]
pub struct SpawnTargetOptions {
    /// Directory the build and the server run in (the agent package root).
    pub app_root: PathBuf,
    /// When set, `cargo build -p <package>` runs first and its binary is started.
    pub cargo_package: Option<String>,
    /// Extra arguments for the build (for example `--profile adam-dev`).
    pub cargo_args: Vec<String>,
    /// An already-built binary to start instead of building one.
    pub binary: Option<PathBuf>,
    /// The subcommand and flags to start the server with. Defaults to `["serve", "--dev"]`:
    /// eve's runner boots a *development* server (`createDevelopmentServer`), so the local-dev
    /// auth walk of the framework `channels/eve` route applies exactly as it does under `adam dev`.
    pub serve_args: Vec<String>,
    /// Host to bind. Defaults to `127.0.0.1`.
    pub host: String,
    /// Port to bind; `0` picks a free one.
    pub port: u16,
    /// Extra environment for the child process.
    pub env: Vec<(String, String)>,
    /// How long to wait for the target to report healthy.
    pub health_timeout: Duration,
    /// Whether to inherit the child's stdout/stderr. Defaults to false (captured and dropped)
    /// unless `ADAM_EVALS_INHERIT_OUTPUT=1` is set, which streams the server's logs through so a
    /// failing eval can be diagnosed from its `RUST_LOG` output.
    pub inherit_output: bool,
}

impl SpawnTargetOptions {
    pub fn new(app_root: impl Into<PathBuf>) -> Self {
        Self {
            app_root: app_root.into(),
            cargo_package: None,
            cargo_args: Vec::new(),
            binary: None,
            serve_args: vec!["serve".to_string(), "--dev".to_string()],
            host: "127.0.0.1".to_string(),
            port: 0,
            env: Vec::new(),
            health_timeout: Duration::from_secs(60),
            inherit_output: std::env::var(INHERIT_OUTPUT_ENV).is_ok_and(|value| value == "1"),
        }
    }

    pub fn cargo_package(mut self, package: impl Into<String>) -> Self {
        self.cargo_package = Some(package.into());
        self
    }

    pub fn binary(mut self, binary: impl Into<PathBuf>) -> Self {
        self.binary = Some(binary.into());
        self
    }
}

/// A running local target. Dropping it kills the child process.
pub struct SpawnedTarget {
    child: Option<Child>,
    url: String,
}

impl std::fmt::Debug for SpawnedTarget {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SpawnedTarget")
            .field("url", &self.url)
            .finish_non_exhaustive()
    }
}

impl SpawnedTarget {
    /// The base URL the eval client connects to.
    pub fn url(&self) -> &str {
        &self.url
    }

    /// Stops the server and waits for it to exit.
    pub async fn shutdown(mut self) -> Result<(), String> {
        let Some(mut child) = self.child.take() else {
            return Ok(());
        };
        child.start_kill().map_err(|error| error.to_string())?;
        child.wait().await.map_err(|error| error.to_string())?;
        Ok(())
    }
}

impl Drop for SpawnedTarget {
    fn drop(&mut self) {
        // A dropped handle must not leave the port bound for the next run.
        if let Some(child) = &mut self.child {
            let _ = child.start_kill();
        }
    }
}

/// Builds (when asked), starts and health-waits a local agent server.
pub async fn spawn_target(options: SpawnTargetOptions) -> Result<SpawnedTarget, String> {
    let binary = match (&options.binary, &options.cargo_package) {
        (Some(binary), _) => binary.clone(),
        (None, Some(package)) => build_agent(&options, package).await?,
        (None, None) => {
            return Err(
                "spawn_target needs either `binary` or `cargo_package` to know what to start."
                    .to_string(),
            );
        }
    };

    let port = match options.port {
        0 => reserve_free_port(&options.host)?,
        port => port,
    };
    let url = format!("http://{}:{port}", options.host);

    let mut command = Command::new(&binary);
    command
        .args(&options.serve_args)
        .arg("--host")
        .arg(&options.host)
        .arg("--port")
        .arg(port.to_string())
        .current_dir(&options.app_root)
        .env(ADAM_EVALUATION_ENV_FLAG, "1")
        .env(ADAM_EVALUATION_RUN_ID_ENV, new_run_id())
        .env(ADAM_LOCAL_BASE_URL_ENV, &url)
        .kill_on_drop(true);
    for (key, value) in &options.env {
        command.env(key, value);
    }
    if !options.inherit_output {
        command.stdout(Stdio::null()).stderr(Stdio::null());
    }

    let child = command
        .spawn()
        .map_err(|error| format!("cannot start {}: {error}", binary.display()))?;
    let mut target = SpawnedTarget {
        child: Some(child),
        url: url.clone(),
    };

    match wait_for_health(&url, options.health_timeout).await {
        Ok(()) => Ok(target),
        Err(error) => {
            let exit = target
                .child
                .as_mut()
                .and_then(|child| child.try_wait().ok().flatten());
            Err(match exit {
                Some(status) => format!("{error} The server exited with {status}."),
                None => error,
            })
        }
    }
}

async fn build_agent(options: &SpawnTargetOptions, package: &str) -> Result<PathBuf, String> {
    let cargo = std::env::var("CARGO").unwrap_or_else(|_| "cargo".to_string());
    let mut command = Command::new(&cargo);
    command
        .arg("build")
        .arg("-p")
        .arg(package)
        .args(&options.cargo_args)
        .arg("--message-format")
        .arg("json-render-diagnostics")
        .current_dir(&options.app_root)
        .stderr(if options.inherit_output {
            Stdio::inherit()
        } else {
            Stdio::null()
        });
    // The eval runner itself usually runs under `cargo run`, which exports the eval package's
    // per-package variables. Build scripts that track them (ring's reads CARGO_MANIFEST_DIR)
    // would see a different value than a plain `cargo build` does, and cargo would rebuild the
    // agent's dependency tree every time the two alternate or the fixture changes.
    for (key, _) in std::env::vars_os() {
        if let Some(key) = key.to_str()
            && is_package_scoped_cargo_var(key)
        {
            command.env_remove(key);
        }
    }
    let output = command
        .output()
        .await
        .map_err(|error| format!("cannot run cargo build -p {package}: {error}"))?;
    if !output.status.success() {
        return Err(format!(
            "cargo build -p {package} failed with {}",
            output.status
        ));
    }
    // The last `compiler-artifact` message naming an executable is the agent binary.
    let stdout = String::from_utf8_lossy(&output.stdout);
    stdout
        .lines()
        .rev()
        .find_map(|line| {
            let value: adam_protocol::JsonValue = serde_json::from_str(line).ok()?;
            if value.get("reason")?.as_str()? != "compiler-artifact" {
                return None;
            }
            let executable = value.get("executable")?.as_str()?;
            Some(PathBuf::from(executable))
        })
        .ok_or_else(|| format!("cargo build -p {package} produced no executable"))
}

/// Whether `key` is one of the variables cargo sets for a single package's build or run
/// (as opposed to cargo configuration such as `CARGO_HOME` or `CARGO_PROFILE_*`).
fn is_package_scoped_cargo_var(key: &str) -> bool {
    matches!(
        key,
        "CARGO_MANIFEST_DIR"
            | "CARGO_MANIFEST_PATH"
            | "CARGO_MANIFEST_LINKS"
            | "CARGO_CRATE_NAME"
            | "CARGO_BIN_NAME"
            | "CARGO_PRIMARY_PACKAGE"
            | "CARGO_TARGET_TMPDIR"
            | "CARGO_RUSTC_CURRENT_DIR"
            | "OUT_DIR"
    ) || key.starts_with("CARGO_PKG_")
        || key.starts_with("CARGO_BIN_EXE_")
}

/// Binds an ephemeral port, reads it, and releases it.
///
/// There is a window between releasing and the child binding, which is the same window eve's
/// `port: 0` handoff has; the health wait below reports a clear error if the child loses it.
fn reserve_free_port(host: &str) -> Result<u16, String> {
    let listener = std::net::TcpListener::bind((host, 0))
        .map_err(|error| format!("cannot reserve a port on {host}: {error}"))?;
    let port = listener
        .local_addr()
        .map_err(|error| format!("cannot read the reserved port: {error}"))?
        .port();
    drop(listener);
    Ok(port)
}

async fn wait_for_health(url: &str, timeout: Duration) -> Result<(), String> {
    let client = Client::new(ClientOptions::new(url));
    let deadline = tokio::time::Instant::now() + timeout;
    let mut last_error: Option<String> = None;
    while tokio::time::Instant::now() < deadline {
        match client.health().await {
            Ok(_) => return Ok(()),
            Err(error) => {
                last_error = Some(error.to_string());
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
    }
    Err(match last_error {
        None => format!("Timed out waiting for the spawned target at {url}."),
        Some(error) => {
            format!("Timed out waiting for the spawned target at {url}. Last error: {error}")
        }
    })
}

/// A per-run identifier: a timestamp, the process id and a process-wide counter, so two runs
/// started within the same clock tick still get distinct ids.
fn new_run_id() -> String {
    static COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let sequence = COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    format!(
        "{}-{}-{sequence}",
        chrono::Utc::now().timestamp_nanos_opt().unwrap_or_default(),
        std::process::id()
    )
}

/// A client bound to a spawned target.
pub fn client_for(target: &SpawnedTarget) -> Arc<Client> {
    Arc::new(Client::new(ClientOptions::new(target.url())))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn spawning_without_a_binary_or_package_is_an_error() {
        let error = spawn_target(SpawnTargetOptions::new("."))
            .await
            .unwrap_err();
        assert_eq!(
            error,
            "spawn_target needs either `binary` or `cargo_package` to know what to start."
        );
    }

    #[test]
    fn package_scoped_cargo_vars_are_told_apart_from_cargo_configuration() {
        for key in [
            "CARGO_MANIFEST_DIR",
            "CARGO_MANIFEST_PATH",
            "CARGO_PKG_NAME",
            "CARGO_PKG_VERSION_MAJOR",
            "CARGO_CRATE_NAME",
            "CARGO_BIN_NAME",
            "CARGO_BIN_EXE_agent",
            "CARGO_PRIMARY_PACKAGE",
            "OUT_DIR",
        ] {
            assert!(is_package_scoped_cargo_var(key), "{key}");
        }
        for key in [
            "CARGO",
            "CARGO_HOME",
            "CARGO_TARGET_DIR",
            "CARGO_INCREMENTAL",
            "CARGO_BUILD_JOBS",
            "CARGO_PROFILE_DEV_DEBUG",
            "PATH",
        ] {
            assert!(!is_package_scoped_cargo_var(key), "{key}");
        }
    }

    #[test]
    fn a_reserved_port_is_usable() {
        // It is released, so it can be bound again. Another process on the machine can take an
        // ephemeral port in the window before the rebind (the same window the spawner has), so
        // one lost race is not a failure; every attempt losing it would be.
        let rebound = (0..5).any(|_| {
            let port = reserve_free_port("127.0.0.1").unwrap();
            assert!(port > 0);
            std::net::TcpListener::bind(("127.0.0.1", port)).is_ok()
        });
        assert!(rebound, "no reserved port could be bound again");
    }

    #[tokio::test]
    async fn a_binary_that_never_serves_reports_its_exit() {
        let options = SpawnTargetOptions {
            health_timeout: Duration::from_millis(300),
            ..SpawnTargetOptions::new(std::env::temp_dir()).binary("/usr/bin/true")
        };
        let error = spawn_target(options).await.unwrap_err();
        assert!(
            error.contains("Timed out waiting for the spawned target"),
            "{error}"
        );
        assert!(error.contains("exited with"), "{error}");
    }

    #[tokio::test]
    async fn a_missing_binary_is_reported() {
        let options = SpawnTargetOptions::new(std::env::temp_dir())
            .binary("/definitely/missing/agent-binary");
        assert!(
            spawn_target(options)
                .await
                .unwrap_err()
                .starts_with("cannot start /definitely/missing/agent-binary")
        );
    }

    #[test]
    fn run_ids_are_distinct() {
        assert_ne!(new_run_id(), new_run_id());
    }
}
