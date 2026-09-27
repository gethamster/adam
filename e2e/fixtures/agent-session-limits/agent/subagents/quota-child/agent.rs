// Delegated child for eve's `turn-cancellation.scenario.test.ts`, "declines the root continuation
// after a generated child inherits zero input quota". Never actually invoked: the parent's own
// 1-token session budget is already exhausted by the model call that delegates to it, so this
// child inherits a zero-window quota and fails before its first model call
// (`crates/adam-harness/src/session_limit_enforcement.rs::enforce_session_usage_limit`, "A zero
// limit is an exhausted quota inherited by a delegated task: fail the child and let its parent
// reach the resumable limit gate").
adam::agent! {
    description: "Delegated child used to exercise a zero-window inherited session quota.",
    model: adam::models::mock("quota-child"),
    model_context_window_tokens: 200_000,
}
