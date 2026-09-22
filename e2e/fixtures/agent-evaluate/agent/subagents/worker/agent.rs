// Port of `agent/subagents/worker/agent.ts`: its own evaluation-routed fixture model (see
// `src/routing.rs`), so each child routes independently from its own prompt, and replies
// `child-result:<model>:<requests>` from that child session's routing state.
adam::agent! {
    description: "Complete one assigned investigation.",
    model: crate::routing::fixture_model("agent-evaluate-worker", respond),
}

fn respond(
    _request: &adam::models::MockModelRequest,
    routing: &crate::routing::Routing,
) -> adam::models::MockModelResponse {
    format!("child-result:{}:{}", routing.model, routing.requests).into()
}
