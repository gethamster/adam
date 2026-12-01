// The model-facing `workflow` program tool (eve's `agent/tools/workflow.ts`:
// `import { workflow } from "eve/tools/workflow"; export default workflow();`).
//
// Used by `session-limit-delegated-child-policy.eval.rs` to delegate to `policy-child`, which
// runs under the root's inherited policy against its own usage window.
adam::export!(
    adam::tools::workflow(adam::tools::WorkflowToolOptions::default())
        .expect("the default max_subagents is within adam-tools's 1..=128 range")
);
