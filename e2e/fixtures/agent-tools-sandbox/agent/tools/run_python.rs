//! `agent/tools/run_python.ts`: writes and executes a real Python script in the sandbox via
//! `ctx.get_sandbox()`, proving `getSandbox`/`writeTextFile`/`run` together against a real
//! backend. The sum is deterministic so the eval can assert an exact value.
use adam::prelude::*;

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {
    /// Integers to sum.
    pub numbers: Vec<i64>,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct Output {
    pub sum: i64,
}

/// Smoke-test fixture: sums a list of integers by writing and executing a Python script in the
/// sandbox. Only call when the user explicitly asks to use `run_python`.
#[adam::tool]
pub async fn run_python(input: Input, ctx: &dyn ToolContext) -> Result<Output, anyhow::Error> {
    let sandbox = ctx
        .get_sandbox()
        .await
        .map_err(|error| anyhow::anyhow!(error.to_string()))?;
    let numbers_json = adam::serde_json::to_string(&input.numbers)?;
    let script = format!(
        "import json\nnums = json.loads({numbers_json:?})\nprint(sum(nums))\n"
    );
    let script_path = "run_python_sum.py";
    sandbox
        .write_text_file(script_path, script)
        .await
        .map_err(|error| anyhow::anyhow!(error.to_string()))?;
    let resolved = sandbox.resolve_path(script_path);
    let result = sandbox
        .run(adam::SandboxRunOptions::shell(format!("python {resolved}")))
        .await
        .map_err(|error| anyhow::anyhow!(error.to_string()))?;
    if result.exit_code != 0 {
        anyhow::bail!("run_python: python exited {}: {}", result.exit_code, result.stderr);
    }
    let sum: i64 = result.stdout.trim().parse()?;
    Ok(Output { sum })
}
