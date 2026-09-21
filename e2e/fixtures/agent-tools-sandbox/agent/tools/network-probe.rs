//! `agent/tools/network-probe.ts`: applies a `deny-all` network policy to the live sandbox
//! mid-turn, then attempts an HTTP egress with `curl` and reports whether it was blocked. The
//! assertion is self-contained: under `deny-all` the sandbox has no egress at all, so `curl`
//! fails without depending on any external host being reachable.
use adam::prelude::*;

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {}

#[derive(Debug, Serialize, JsonSchema)]
pub struct Output {
    pub blocked: bool,
    #[serde(rename = "exitCode")]
    pub exit_code: i32,
    pub stderr: String,
}

/// Smoke-test fixture: applies a deny-all network policy to the sandbox and probes egress. Only
/// call when explicitly asked to use `network-probe`.
#[adam::tool]
pub async fn network_probe(_input: Input, ctx: &dyn ToolContext) -> Result<Output, anyhow::Error> {
    let sandbox = ctx
        .get_sandbox()
        .await
        .map_err(|error| anyhow::anyhow!(error.to_string()))?;
    sandbox
        .set_network_policy(adam::SandboxNetworkPolicy::DENY_ALL)
        .await
        .map_err(|error| anyhow::anyhow!(error.to_string()))?;
    let result = sandbox
        .run(adam::SandboxRunOptions::shell(
            "curl -sS --max-time 5 -o /dev/null https://example.com",
        ))
        .await
        .map_err(|error| anyhow::anyhow!(error.to_string()))?;
    Ok(Output {
        blocked: result.exit_code != 0,
        exit_code: result.exit_code,
        stderr: result.stderr,
    })
}
