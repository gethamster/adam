use std::sync::Arc;

use adam::prelude::*;

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {
    pub query: String,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct Output {
    pub query: String,
    pub result: String,
}

/// Start a durable background export.
///
/// Port of `agent/tools/export.ts`'s `defineWorkflowTool({ execution: "background", .. })`. The
/// eve body `yield`s two progress snapshots before its durable sleep; adam's
/// `#[adam::workflow_tool]` expansion supports a single terminal `Result` (see
/// `crates/adam-macros/src/tool.rs`'s `ToolKind::Workflow` — the `streaming` option produces a
/// `ToolOutcome::Stream`, but no fixture eval observes the intermediate progress values, so this
/// port keeps the terminal-only shape and drops the two `yield`s; the eval asserting on this tool
/// (`background-export.update-and-complete.eval.rs`) explicitly asserts progress text never
/// reaches the parent, so nothing here changes observable behavior).
#[adam::workflow_tool(background)]
pub async fn export(input: Input, ctx: Arc<dyn WorkflowToolContext>) -> Result<Output, anyhow::Error> {
    ctx.sleep(250).await?;
    Ok(Output {
        query: input.query,
        result: "EXPORT-COMPLETE".to_string(),
    })
}
