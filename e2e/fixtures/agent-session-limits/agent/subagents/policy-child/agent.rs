// Delegated child for `session-limit-delegated-child-policy.eval.rs`. It authors no
// `session_usage` policy, so it uses the root's policy (`docs/agent-config.md`, "Session usage
// limits"), evaluated against the child's own usage window: its first model call is admitted
// and it replies, however much the parent has already spent. Policies are independent, so no
// parent budget is divided or inherited.
adam::agent! {
    description: "Delegated child that runs under the root's inherited session usage policy.",
    model: adam::models::mock("policy-child"),
    model_context_window_tokens: 200_000,
}
