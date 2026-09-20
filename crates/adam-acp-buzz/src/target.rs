//! Discovers an adam target's name and authored model, for a local directory or a deployed URL
//! (`eve-buzz-acp-adapter/src/eve-target.ts`).
//!
//! See the crate docs for why the local path spawns the `adam` CLI (`--adam-bin`/`ADAM_BIN`)
//! rather than a bundled interpreter, and why the remote path has no Vercel Deployment Protection
//! special case.

use std::path::Path;
use std::time::Duration;

use adam_client::client::Client;
use adam_client::types::ClientOptions;

/// The default `adam` CLI executable this crate spawns for a local target: resolved on `PATH`,
/// matching eve's default of resolving its own bundled `eve` binary via package resolution — adam
/// has no equivalent package-manager-mediated lookup, so the default is simply the conventional
/// installed name, overridable with `--adam-bin`/`ADAM_BIN`.
pub const DEFAULT_ADAM_BIN: &str = "adam";

/// An adam target's name and authored model.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AdamTargetInfo {
    pub model_id: String,
    pub name: String,
}

/// Reads target information for a local directory by spawning `adam_bin info --json` with
/// `cwd = directory`, matching eve's local branch of `readEveTargetInfo`
/// (`execFile(node, [eveBin, "info", "--json"], { cwd })`).
pub async fn read_local_target_info(
    adam_bin: &str,
    directory: &Path,
) -> Result<AdamTargetInfo, crate::BoxError> {
    let output = tokio::process::Command::new(adam_bin)
        .args(["info", "--json"])
        .current_dir(directory)
        .output()
        .await
        .map_err(|error| {
            format!("could not run `{adam_bin} info --json` in {directory:?}: {error}")
        })?;
    if !output.status.success() {
        return Err(format!(
            "`{adam_bin} info --json` exited with {}: {}",
            output.status,
            String::from_utf8_lossy(&output.stderr)
        )
        .into());
    }
    let stdout = String::from_utf8_lossy(&output.stdout);
    let json_start = stdout.find('{').ok_or("adam info did not return JSON")?;
    let raw: serde_json::Value = serde_json::from_str(&stdout[json_start..])?;
    parse_local_target_info(&raw)
}

/// Reads target information for a deployed URL over `GET /eve/v1/info`, matching eve's remote
/// branch of `readEveTargetInfo`. Uses [`adam_client::client::Client`] directly instead of a raw
/// fetch, reusing this workspace's own HTTP client rather than reimplementing it.
pub async fn read_remote_target_info(server_url: &str) -> Result<AdamTargetInfo, crate::BoxError> {
    let client = Client::new(ClientOptions::new(server_url));
    let info = tokio::time::timeout(Duration::from_secs(10), client.info(None))
        .await
        .map_err(|_| format!("Could not reach the adam deployment at {server_url}: timed out"))?
        .map_err(|error| format!("Could not reach the adam deployment at {server_url}: {error}"))?;
    Ok(AdamTargetInfo {
        model_id: info
            .agent
            .model
            .id
            .ok_or("adam info did not report an authored model")?,
        name: info.agent.name,
    })
}

/// Parses the local CLI's `adam info --json` shape: `{"appRoot": "...", "model": "..." | null}`
/// (`crates/adam-cli/src/info.rs`), matching eve's local branch of `parseEveTargetInfo`.
fn parse_local_target_info(raw: &serde_json::Value) -> Result<AdamTargetInfo, crate::BoxError> {
    let app_root = raw
        .get("appRoot")
        .and_then(|v| v.as_str())
        .ok_or("adam info did not report an appRoot")?;
    let model_id = raw
        .get("model")
        .and_then(|v| v.as_str())
        .ok_or("adam info did not report an authored model")?;
    let name = Path::new(app_root)
        .file_name()
        .map(|name| name.to_string_lossy().to_string())
        .unwrap_or_else(|| app_root.to_string());
    Ok(AdamTargetInfo {
        model_id: model_id.to_string(),
        name,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn reads_local_cli_information() {
        let raw = json!({
            "appRoot": "/workspace/weather-agent",
            "model": "anthropic/claude-sonnet-5",
        });
        assert_eq!(
            parse_local_target_info(&raw).unwrap(),
            AdamTargetInfo {
                name: "weather-agent".to_string(),
                model_id: "anthropic/claude-sonnet-5".to_string(),
            }
        );
    }

    #[test]
    fn rejects_a_missing_model() {
        let raw = json!({ "appRoot": "/workspace/weather-agent", "model": null });
        assert!(parse_local_target_info(&raw).is_err());
    }
}
