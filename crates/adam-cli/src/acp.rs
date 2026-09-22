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

pub async fn run(root: &str, options: AcpOptions) -> anyhow::Result<i32> {
    if let Some(url) = options.url.as_deref() {
        let target = resolve_development_url_target(url, &options.headers)
            .map_err(|error| anyhow::anyhow!(error))?;
        let headers = target.headers_value();
        run_acp(target.server_url, None, headers).await?;
        return Ok(0);
    }
    if !options.headers.is_empty() {
        anyhow::bail!("The --header option can only be used with --url or a bare URL.");
    }
    let headers = None;

    let project = resolve_project(root)?;
    let app_root = PathBuf::from(&project.app_root);
    let package = package_name(&app_root)?;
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
