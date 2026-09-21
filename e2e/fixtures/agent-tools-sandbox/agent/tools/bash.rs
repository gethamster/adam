//! `agent/tools/bash.ts`: the framework default `bash` tool with `approval: never()`, so the
//! sandbox smoke evals stay single-turn (HITL approval flows are exercised by the
//! `agent-tools-hitl` fixture instead).
adam::export!(adam::ToolDefinition {
    approval: Some(adam::approval::never()),
    ..adam::tools::bash()
});
