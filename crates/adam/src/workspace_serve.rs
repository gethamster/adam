//! `serve --workspace`: every member of an `agents/` workspace behind one listener (eve
//! `internal/vercel/build-agent-workspace.ts`'s deployment shape, self-hosted).
//!
//! eve deploys a workspace as one Vercel Services project with one service per member: each
//! member is its own process with its own store, reached at `/eve/<name>/v1/*` through a route
//! transform that strips the prefix, and it learns its public mount from
//! `EVE_PUBLIC_ROUTE_PREFIX`. adam keeps that isolation literally: this process spawns the same
//! binary once per member (`--agent <name> serve` on a loopback port, with the member's app root,
//! its own database and `EVE_PUBLIC_ROUTE_PREFIX=/eve/<name>`), then serves
//! [`adam_host::workspace_gateway`] on the public address — the landing page at `/` and each
//! member's routes under its prefix. A member that exits takes the deployment down (so the
//! supervisor — systemd, docker, fly — restarts the whole set), and a shutdown signal drains
//! every member.

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use adam_host::workspace_gateway::{WorkspaceMount, workspace_route_prefix};
use adam_session::workflow_callback_url::PUBLIC_ROUTE_PREFIX_ENV;
use tokio::io::{AsyncBufReadExt, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::process::{Child, Command};

use crate::entry::LinkedWorkspaceAgent;
use crate::serve::{
    APP_ROOT_ENV, BIND_ENV, BoxError, DB_ENV, DEV_STATE_DIR_ENV, PUBLIC_URL_ENV, ServeOptions,
    loopback_origin, resolve_bind_addr, state,
};

/// The `serve` flag that selects workspace mode.
pub const WORKSPACE_FLAG: &str = "--workspace";

/// How long a member may take to start listening.
const READY_TIMEOUT: Duration = Duration::from_secs(120);
/// How long a member may take to drain after `SIGTERM` before it is killed.
const DRAIN_TIMEOUT: Duration = Duration::from_secs(35);

/// The workspace root `serve --workspace` serves: `--app-root`/`--cwd` or `ADAM_APP_ROOT`, else
/// the build-time workspace root while it still exists, else the current directory (a container
/// or host install that copied `agents/` next to the binary's working directory).
pub fn workspace_root(agents: &[LinkedWorkspaceAgent], explicit: Option<&str>) -> PathBuf {
    if let Some(root) = explicit.filter(|root| !root.trim().is_empty()) {
        return PathBuf::from(root);
    }
    if let Some(root) = agents
        .first()
        .and_then(|agent| Path::new(agent.app_root).parent())
        .and_then(Path::parent)
        .filter(|root| root.join("agents").is_dir())
    {
        return root.to_path_buf();
    }
    std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."))
}

/// A member's database under a shared `ADAM_DB` (`state/adam.db` → `state/adam.<name>.db`):
/// members never share a store, exactly as eve's services never share a deployment.
pub fn member_db_path(db: &str, name: &str) -> String {
    let path = Path::new(db);
    match (path.file_stem(), path.extension()) {
        (Some(stem), Some(extension)) => path
            .with_file_name(format!(
                "{}.{name}.{}",
                stem.to_string_lossy(),
                extension.to_string_lossy()
            ))
            .to_string_lossy()
            .into_owned(),
        _ => format!("{db}.{name}"),
    }
}

/// The arguments one member's `serve` process runs with.
pub fn member_args(
    name: &str,
    app_root: &Path,
    port: u16,
    public_url: &str,
    development: bool,
) -> Vec<String> {
    let mut args = vec![
        "--agent".to_string(),
        name.to_string(),
        "serve".to_string(),
        "--host".to_string(),
        "127.0.0.1".to_string(),
        "--port".to_string(),
        port.to_string(),
        "--app-root".to_string(),
        app_root.to_string_lossy().into_owned(),
        "--public-url".to_string(),
        public_url.to_string(),
    ];
    if development {
        args.push("--dev".to_string());
    }
    args
}

/// Runs `serve --workspace` with the arguments after `serve` (the flag already removed).
pub fn run_workspace_serve(
    agents: &'static [LinkedWorkspaceAgent],
    args: &[String],
    env_app_root: Option<&str>,
) -> i32 {
    let options = match ServeOptions::parse(args) {
        Ok(options) => options,
        Err(error) => {
            eprintln!("{error}");
            return 2;
        }
    };
    if let Some(extra) = &options.message {
        eprintln!("unexpected argument `{extra}`");
        return 2;
    }
    let root = workspace_root(agents, options.app_root.as_deref().or(env_app_root));
    crate::serve::block_on(serve_workspace(agents, options, root))
}

struct RunningMember {
    name: &'static str,
    child: Child,
}

async fn serve_workspace(
    agents: &'static [LinkedWorkspaceAgent],
    options: ServeOptions,
    root: PathBuf,
) -> Result<(), BoxError> {
    let executable = std::env::current_exe()?;
    let bind_addr = resolve_bind_addr(&options)?;
    let listener = tokio::net::TcpListener::bind(bind_addr).await?;
    let local_addr = listener.local_addr().unwrap_or(bind_addr);
    let public_url = options
        .public_url
        .clone()
        .or_else(|| std::env::var(PUBLIC_URL_ENV).ok())
        .filter(|url| !url.trim().is_empty())
        .unwrap_or_else(|| format!("http://{}", loopback_origin(local_addr)));
    let shared_db = std::env::var(DB_ENV)
        .ok()
        .filter(|db| !db.trim().is_empty());
    let state_root = state::from_environment(&root, options.development)?;

    let mut members = Vec::with_capacity(agents.len());
    let mut mounts = Vec::with_capacity(agents.len());
    for agent in agents {
        let app_root = root.join("agents").join(agent.name);
        std::fs::create_dir_all(&app_root)?;
        let port = reserve_loopback_port()?;
        let mut command = Command::new(&executable);
        command
            .args(member_args(
                agent.name,
                &app_root,
                port,
                &public_url,
                options.development,
            ))
            .args(options.no_schedules.then_some("--no-schedules"))
            .env(PUBLIC_ROUTE_PREFIX_ENV, workspace_route_prefix(agent.name))
            .env(PUBLIC_URL_ENV, &public_url)
            .env_remove(BIND_ENV)
            .env_remove(APP_ROOT_ENV)
            .env_remove("PORT")
            .env_remove("ADAM_LOCAL_BASE_URL")
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        if let Some(root) = &state_root {
            let member_root = state::member_directory(root, agent.name)?;
            command
                .env(DEV_STATE_DIR_ENV, &member_root)
                .env(DB_ENV, state::database_path(&member_root));
        } else if let Some(db) = &shared_db {
            command.env(DB_ENV, member_db_path(db, agent.name));
        }
        // A member's output is piped through this process; keep its log lines plain unless they
        // end up on a terminal.
        if !std::io::IsTerminal::is_terminal(&std::io::stderr()) {
            command.env("NO_COLOR", "1");
        }
        let mut child = command.spawn()?;
        forward_output(agent.name, &mut child);
        members.push(RunningMember {
            name: agent.name,
            child,
        });
        mounts.push(WorkspaceMount {
            name: agent.name.to_string(),
            upstream: SocketAddr::from(([127, 0, 0, 1], port)),
        });
    }

    for (member, mount) in members.iter_mut().zip(&mounts) {
        if let Err(error) = wait_until_listening(member, mount.upstream).await {
            terminate(&mut members).await;
            return Err(error);
        }
    }
    eprintln!(
        "adam serve: workspace {} on {local_addr} ({} agents: {})",
        root.display(),
        mounts.len(),
        mounts
            .iter()
            .map(|mount| mount.route_prefix())
            .collect::<Vec<_>>()
            .join(", ")
    );

    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let gateway = tokio::spawn(adam_host::workspace_gateway::serve_workspace_gateway(
        listener,
        mounts,
        async move {
            let _ = stopped.await;
        },
    ));
    let exited = {
        let waits = members
            .iter_mut()
            .map(|member| {
                let name = member.name;
                Box::pin(async move { (name, member.child.wait().await) })
            })
            .collect::<Vec<_>>();
        tokio::select! {
            () = adam_host::drain::shutdown_signal() => None,
            ((name, status), _, _) = futures::future::select_all(waits) => Some((name, status)),
        }
    };
    let _ = stop.send(());
    terminate(&mut members).await;
    let _ = tokio::time::timeout(DRAIN_TIMEOUT, gateway).await;
    match exited {
        None => Ok(()),
        Some((name, status)) => Err(format!(
            "agent {name} exited ({}); stopping the workspace",
            status.map_or_else(|error| error.to_string(), |status| status.to_string())
        )
        .into()),
    }
}

fn reserve_loopback_port() -> std::io::Result<u16> {
    let listener = std::net::TcpListener::bind(("127.0.0.1", 0))?;
    Ok(listener.local_addr()?.port())
}

async fn wait_until_listening(
    member: &mut RunningMember,
    address: SocketAddr,
) -> Result<(), BoxError> {
    let started = tokio::time::Instant::now();
    loop {
        if let Some(status) = member.child.try_wait()? {
            return Err(format!(
                "agent {} exited before it was ready ({status})",
                member.name
            )
            .into());
        }
        if tokio::net::TcpStream::connect(address).await.is_ok() {
            return Ok(());
        }
        if started.elapsed() > READY_TIMEOUT {
            return Err(format!(
                "agent {} did not start listening within {}s",
                member.name,
                READY_TIMEOUT.as_secs()
            )
            .into());
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Sends every member `SIGTERM` (its own graceful drain), then kills whichever has not exited
/// within [`DRAIN_TIMEOUT`].
async fn terminate(members: &mut [RunningMember]) {
    for member in members.iter() {
        signal_terminate(member.child.id());
    }
    for member in members.iter_mut() {
        if tokio::time::timeout(DRAIN_TIMEOUT, member.child.wait())
            .await
            .is_err()
        {
            tracing::warn!(agent = member.name, "agent did not drain; killing it");
            let _ = member.child.kill().await;
        }
    }
}

#[cfg(unix)]
fn signal_terminate(pid: Option<u32>) {
    if let Some(pid) = pid.and_then(|pid| libc::pid_t::try_from(pid).ok())
        && pid > 0
    {
        // SAFETY: `kill` only sends a signal to the member process this process spawned.
        unsafe {
            libc::kill(pid, libc::SIGTERM);
        }
    }
}

#[cfg(not(unix))]
fn signal_terminate(_pid: Option<u32>) {}

/// Copies a member's stdout/stderr to this process's, each line tagged `[<name>]`.
fn forward_output(name: &'static str, child: &mut Child) {
    if let Some(stdout) = child.stdout.take() {
        tokio::spawn(tag_lines(name, stdout, tokio::io::stdout()));
    }
    if let Some(stderr) = child.stderr.take() {
        tokio::spawn(tag_lines(name, stderr, tokio::io::stderr()));
    }
}

async fn tag_lines(
    name: &'static str,
    source: impl tokio::io::AsyncRead + Unpin,
    mut sink: impl AsyncWrite + Unpin,
) {
    let mut lines = BufReader::new(source).lines();
    while let Ok(Some(line)) = lines.next_line().await {
        let _ = sink
            .write_all(format!("[{name}] {line}\n").as_bytes())
            .await;
        let _ = sink.flush().await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use adam_definitions::link::LinkedManifest;

    static EMPTY: LinkedManifest = LinkedManifest {
        generator: ("test", "0"),
        discovery_json: "{}",
        module_map_source: "",
        packages: &[],
        nodes: &[],
    };

    #[test]
    fn members_get_their_own_database() {
        assert_eq!(
            member_db_path("/var/lib/adam/state/adam.db", "support"),
            "/var/lib/adam/state/adam.support.db"
        );
        assert_eq!(member_db_path("/tmp/store", "a"), "/tmp/store.a");
    }

    #[test]
    fn a_member_serves_on_loopback_with_the_shared_public_url() {
        assert_eq!(
            member_args(
                "support",
                Path::new("/srv/agents/support"),
                4100,
                "https://agents.example.com",
                true
            ),
            [
                "--agent",
                "support",
                "serve",
                "--host",
                "127.0.0.1",
                "--port",
                "4100",
                "--app-root",
                "/srv/agents/support",
                "--public-url",
                "https://agents.example.com",
                "--dev"
            ]
        );
    }

    #[test]
    fn the_workspace_root_prefers_the_explicit_root_then_the_build_tree() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(dir.path().join("agents/a")).unwrap();
        let app_root: &'static str = Box::leak(
            dir.path()
                .join("agents/a")
                .to_string_lossy()
                .into_owned()
                .into_boxed_str(),
        );
        let agents: &'static [LinkedWorkspaceAgent] = Box::leak(Box::new([LinkedWorkspaceAgent {
            name: "a",
            app_root,
            manifest: &EMPTY,
        }]));
        assert_eq!(workspace_root(agents, Some("/srv")), PathBuf::from("/srv"));
        assert_eq!(workspace_root(agents, None), dir.path());
        let moved: &'static [LinkedWorkspaceAgent] = Box::leak(Box::new([LinkedWorkspaceAgent {
            name: "a",
            app_root: "/nonexistent/build/agents/a",
            manifest: &EMPTY,
        }]));
        assert_eq!(
            workspace_root(moved, None),
            std::env::current_dir().unwrap()
        );
    }
}
