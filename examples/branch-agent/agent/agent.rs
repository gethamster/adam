adam::agent! {
    description: "Discusses a Brief and its branch-based Run, feedback, preview, and release readiness.",
    model: branch_agent::borrowed_access::authored_model(),
    default_tools: false,
    reasoning: "medium",
    limits: { max_input_tokens_per_session: false },
    experimental: { workflow: { model_calls_per_step: 1, retention: "default" } },
}
