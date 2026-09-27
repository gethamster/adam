// The model-facing `workflow` program tool (eve's `agent/tools/workflow.ts`:
// `import { workflow } from "eve/tools/workflow"; export default workflow();`).
//
// Used by `session-limit-child-quota-continuation.eval.rs` to delegate to `quota-child`, whose
// inherited session-token quota is already exhausted by the parent's own 1-token budget.
adam::export!(
    adam::tools::workflow(adam::tools::WorkflowToolOptions::default())
        .expect("the default max_subagents is within adam-tools's 1..=128 range")
);
