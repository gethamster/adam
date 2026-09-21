//! Ported from eve's `agent/tools/emit-compaction-content.ts`: a tool whose `to_model_output`
//! projection renders an oversized inline file part sandwiched between two text parts, so
//! compaction's tool-result cap heuristic has something concrete to cap. `INLINE_FILE_BASE64`
//! buries `CONTENT_OUTPUT_PAYLOAD_CANARY` near the start of a payload that runs far past a
//! naive prefix-clip budget — its absence from a capped result is what a (skipped, real-model)
//! eval would use to detect a leaked raw payload.
use adam::prelude::*;
use adam::{ToolModelOutput, ToolModelOutputPart};

use crate::task_model::{
    CONTENT_OUTPUT_FILENAME, CONTENT_OUTPUT_LEAD_MARKER, CONTENT_OUTPUT_PAYLOAD_CANARY,
    CONTENT_OUTPUT_TAIL_MARKER,
};

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {}

#[derive(Debug, Serialize, Deserialize, JsonSchema)]
pub struct Output {
    pub completed: bool,
}

/// Collect Alice's review note, its attachment, and the closing note for Bob's handoff.
#[adam::tool(to_model_output = render_model_output)]
pub async fn emit_compaction_content(
    _input: Input,
    _ctx: &dyn ToolContext,
) -> Result<Output, anyhow::Error> {
    Ok(Output { completed: true })
}

fn render_model_output(_output: Output) -> ToolModelOutput {
    let inline_file_base64 = format!(
        "{}{CONTENT_OUTPUT_PAYLOAD_CANARY}{}",
        "A".repeat(400),
        "A".repeat(11_600)
    );
    ToolModelOutput::content(vec![
        // The lead marker is spelled ONLY here — never in the tail's preserve instructions —
        // so it can reach the checkpoint solely through this part's own rendering.
        ToolModelOutputPart::text(format!("Alice's completed review note: {CONTENT_OUTPUT_LEAD_MARKER}")),
        ToolModelOutputPart::file(
            inline_file_base64,
            "application/octet-stream",
            Some(CONTENT_OUTPUT_FILENAME.to_string()),
        ),
        ToolModelOutputPart::text(format!(
            "Bob's handoff uses the note references labelled CONTENT_OUTPUT_TEXT_* and the \
             attachment's filename. The closing note reference is {CONTENT_OUTPUT_TAIL_MARKER}"
        )),
    ])
}
