//! `adam acp [url]` (`cli/acp/command.ts`): serves an adam agent through ACP v1 over stdio.
//!
//! With a URL, this dials straight into a deployed agent. Without one, it builds and supervises a
//! single local `serve --dev` worker for the life of the ACP connection, reusing the same
//! [`crate::dev::worker`] process-management/health-probe code the `dev` supervisor uses.

use std::path::PathBuf;
use std::time::Duration;

use adam_acp::{AcpServerStreams, RunAcpServerOptions, run_acp_on_streams};
use adam_client::types::HeadersValue;

use crate::dev::worker::{Worker, ephemeral_port};
use crate::project::{cargo_build_package, package_name, resolve_project};
use crate::url_target::resolve_development_url_target;

#[derive(Clone, Debug, Default)]
pub struct AcpOptions {
    pub url: Option<String>,
    pub headers: Vec<(String, String)>,
}

const HEALTH_TIMEOUT: Duration = Duration::from_secs(30);

/// Which of `adam acp`'s two branches (`cli/acp/command.ts`'s `startHost`-or-not split)
/// `resolve_acp_plan` chose: a remote agent dialed directly, or a local project built and served
/// through an isolated worker. Split out so the routing decision (URL/header resolution, local
/// project/package resolution) is testable without a real build or a live ACP connection — eve
/// "starts an isolated local server and hands it to the ACP stdio adapter" and "connects ACP to a
/// remote agent without starting a local server" assert exactly this choice and its inputs.
pub enum AcpPlan {
    Remote {
        server_url: String,
        headers: Option<HeadersValue>,
    },
    Local {
        app_root: PathBuf,
        package: String,
    },
}

/// `adam acp`'s branch decision, with no side effects: resolves the remote target (URL parsing,
/// userinfo-to-header lowering) or the local project/package, but never builds or connects.
pub fn resolve_acp_plan(root: &str, options: &AcpOptions) -> anyhow::Result<AcpPlan> {
    if let Some(url) = options.url.as_deref() {
        let target = resolve_development_url_target(url, &options.headers)
            .map_err(|error| anyhow::anyhow!(error))?;
        let headers = target.headers_value();
        return Ok(AcpPlan::Remote {
            server_url: target.server_url,
            headers,
        });
    }
    if !options.headers.is_empty() {
        anyhow::bail!("The --header option can only be used with --url or a bare URL.");
    }
    let project = resolve_project(root)?;
    let app_root = PathBuf::from(&project.app_root);
    let package = package_name(&app_root)?;
    Ok(AcpPlan::Local { app_root, package })
}

pub async fn run(root: &str, options: AcpOptions) -> anyhow::Result<i32> {
    let (app_root, package) = match resolve_acp_plan(root, &options)? {
        AcpPlan::Remote {
            server_url,
            headers,
        } => {
            run_acp(server_url, None, headers).await?;
            return Ok(0);
        }
        AcpPlan::Local { app_root, package } => (app_root, package),
    };
    let headers = None;

    let executable = cargo_build_package(&app_root, &package, "adam-dev", true)?;
    let addr = format!("127.0.0.1:{}", ephemeral_port()?).parse()?;
    let mut worker = Worker::spawn(
        &executable,
        &app_root,
        0,
        addr,
        &["serve".to_string(), "--dev".to_string()],
        &[],
    )?;
    if !worker.wait_healthy(HEALTH_TIMEOUT).await {
        worker.drain(Duration::from_secs(2)).await;
        anyhow::bail!("local agent did not become healthy on {addr}");
    }

    let result = run_acp(
        format!("http://{addr}"),
        Some(app_root.display().to_string()),
        headers,
    )
    .await;
    worker.drain(Duration::from_secs(5)).await;
    result.map(|()| 0)
}

async fn run_acp(
    server_url: String,
    workspace_root: Option<String>,
    headers: Option<HeadersValue>,
) -> anyhow::Result<()> {
    let mut server_options = RunAcpServerOptions::new(env!("CARGO_PKG_VERSION"), server_url);
    server_options.workspace_root = workspace_root;
    server_options.headers = headers;
    run_acp_on_streams(
        server_options,
        AcpServerStreams {
            input: Box::new(tokio::io::stdin()),
            output: Box::new(tokio::io::stdout()),
        },
    )
    .await
    .map_err(|error| anyhow::anyhow!("{error}"))
}
