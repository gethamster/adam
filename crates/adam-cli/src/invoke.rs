//! `adam invoke [prompt]` (`cli/invoke/command.ts`): runs one turn against a local or remote
//! agent without a terminal UI, printing the resulting event stream as JSON.
//!
//! This is a simplification of eve's `invoke`: eve's `InvokeResult` is a resumable, versioned
//! structure covering `--resume`/`--json-schema` round trips through a dedicated result schema.
//! This command instead prints `{sessionId, status, events}` — the same terminal-event vocabulary
//! `adam-invoke` (the built agent binary's own one-shot subcommand, `crates/adam/src/entry.rs`)
//! already uses — and does not yet support `--resume`/`--json-schema`; see the crate's final
//! report.

use std::path::PathBuf;
use std::time::Duration;

use adam_client::client::Client;
use adam_client::types::{ClientOptions, SendTurnOptions};
use adam_protocol::UserContent;
use futures::StreamExt;
use serde_json::json;

use crate::dev::worker::{Worker, ephemeral_port};
use crate::project::{cargo_build_package, package_name, resolve_project};

#[derive(Clone, Debug, Default)]
pub struct InvokeOptions {
    pub url: Option<String>,
    pub headers: Vec<(String, String)>,
}

const HEALTH_TIMEOUT: Duration = Duration::from_secs(30);

fn is_terminal(event_type: &str) -> bool {
    matches!(
        event_type,
        "session.waiting" | "session.completed" | "session.failed" | "session.ended"
    )
}

async fn invoke_against(host: String, prompt: String) -> anyhow::Result<i32> {
    let client = Client::new(ClientOptions::new(host));
    let created = client
        .sessions
        .create(UserContent::text(prompt), SendTurnOptions::default())
        .await
        .map_err(|error| anyhow::anyhow!("{error}"))?;

    let mut events = created.response.events();
    let mut collected = Vec::new();
    let mut status = "unknown".to_string();
    while let Some(event) = events.next().await {
        let event = event.map_err(|error| anyhow::anyhow!("{error}"))?;
        let event_type = event.event_type();
        collected.push(serde_json::to_value(&event)?);
        if is_terminal(event_type) {
            status = event_type.to_string();
            break;
        }
    }

    println!(
        "{}",
        serde_json::to_string_pretty(&json!({
            "sessionId": created.response.session_id,
            "status": status,
            "events": collected,
        }))?
    );
    Ok(match status.as_str() {
        "session.failed" => 1,
        "session.waiting" => 3,
        _ => 0,
    })
}

pub async fn run(
    root: &str,
    prompt: Option<String>,
    options: InvokeOptions,
) -> anyhow::Result<i32> {
    let Some(prompt) = prompt else {
        eprintln!("Pass a prompt, e.g. `adam invoke \"hello\"`.");
        return Ok(1);
    };
    let _ = &options.headers; // custom headers for a remote target: deferred, see module docs.

    if let Some(url) = options.url {
        return invoke_against(url, prompt).await;
    }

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
    let result = invoke_against(format!("http://{addr}"), prompt).await;
    worker.drain(Duration::from_secs(5)).await;
    result
}
