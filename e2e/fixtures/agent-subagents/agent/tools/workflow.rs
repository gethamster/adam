// The model-facing `workflow` program tool, capped at 3 child-agent calls per program
// (`workflow-subagent-limit.eval.rs`, currently `t.skip`-ped — see that file).
adam::export!(
    adam::tools::workflow(adam::tools::WorkflowToolOptions {
        max_subagents: Some(3),
    })
    .expect("a max_subagents of 3 is within adam-tools's 1..=128 range")
);
