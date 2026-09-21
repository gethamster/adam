// The model-facing `workflow` program tool (eve's `agent/tools/workflow.ts`:
// `import { workflow } from "eve/tools/workflow"; export default workflow();`).
//
// `cancel-subagent.eval.rs` and `generated-program-child-hitl.eval.rs` drive the sleeper subagent
// through a generated program (`ctx.agent("sleeper", …)`), which is what this tool runs.
adam::export!(
    adam::tools::workflow(adam::tools::WorkflowToolOptions::default())
        .expect("the default max_subagents is within adam-tools's 1..=128 range")
);
