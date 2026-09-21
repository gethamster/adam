//! Custom entry point (deviates from the usual `adam::main!();`): mirrors eve's
//! `agent-workflow-stress/agent/agent.ts`, whose mock model is a pure function of the request
//! (`({ lastUserMessage, userMessageCount }) => \`stress-ack:${userMessageCount}:${lastUserMessage}\``),
//! not a fixed ordered reply script — every one of the 50 concurrent sessions' turns must echo
//! back *that session's own* marker text and turn count, which the ordered `ADAM_MOCK_SCRIPT`
//! JSON catalog (`adam::models::mock`, see `hello`/`memory`) cannot express (it is keyed purely
//! by call index, not by content). `adam::model::register_mock_model` plus
//! `adam::model::MockModel::respond` (the primitive the JSON catalog is itself built on top of,
//! `crates/adam-model/src/mock.rs`) is used directly instead, with a Rust closure that mirrors
//! eve's function line for line. `agent.rs` still references the model the ordinary way,
//! through `adam::models::mock("stress")`.
include!(concat!(env!("OUT_DIR"), "/adam_modules.rs"));

fn main() {
    register_stress_mock_model();
    ::adam::entry::main(&ADAM_MANIFEST);
}

fn register_stress_mock_model() {
    use adam::model::MockModel;

    let model = MockModel::respond(|request| {
        format!(
            "stress-ack:{}:{}",
            request.user_message_count,
            request.last_user_message.unwrap_or_default()
        )
    })
    .with_model_id("stress");

    adam::model::register_mock_model("stress", model);
}
