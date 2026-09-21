//! Custom entry point (deviates from the usual `adam::main!();`): this fixture's eve source
//! (`agent-compaction-envelope/agent/agent.ts`) uses a genuinely content-aware
//! `mockModel({ respond(request) {...} })` responder — it must inspect the assembled request
//! (whether the compaction checkpoint system message, the expanded instructions, and the
//! expanded tool catalog are all present) to decide what to answer. The ordered
//! `ADAM_MOCK_SCRIPT` JSON catalog (`adam::models::mock`, see `hello`/`memory`) can only replay
//! a fixed reply sequence keyed by call index, which cannot express that branching.
//! `adam::model::register_mock_model` plus `MockModel::respond_async` (the same primitive the
//! JSON catalog is itself built on top of, `crates/adam-model/src/mock.rs`) is used directly
//! here with a Rust closure that mirrors eve's `respond()` function line for line. `agent.rs`
//! still references the model the ordinary way, through `adam::models::mock("envelope")`.
include!(concat!(env!("OUT_DIR"), "/adam_modules.rs"));

fn main() {
    register_envelope_mock_model();
    ::adam::entry::main(&ADAM_MANIFEST);
}

/// Mirrors eve's `mockModel({ modelId: "request-envelope-compaction-model", respond(request) {..} })`.
fn register_envelope_mock_model() {
    use adam::model::{MockModel, MockModelResponse, MockModelUsage};

    let model = MockModel::respond_async(|request| {
        Box::pin(async move {
            let compaction_checkpoint = request.messages.iter().any(|message| {
                message.role == "system" && message.text.contains("CONTEXT CHECKPOINT COMPACTION")
            });
            if compaction_checkpoint {
                return Ok(MockModelResponse::from(
                    "Earlier seed turns recorded evidence. Continue with the current request.",
                ));
            }

            let expanding = request
                .last_user_message
                .as_deref()
                .is_some_and(|message| message.contains("[expand-envelope]"));
            if expanding {
                let compacted = request
                    .messages
                    .iter()
                    .any(|message| message.text == "Summary of our conversation so far:");
                let instructions_grew = request.messages.iter().any(|message| {
                    message.role == "system" && message.text.contains("EXPANDED_POLICY")
                });
                let tools_grew = request
                    .tools
                    .iter()
                    .any(|tool| tool.name == "catalog_probe");
                if !compacted || !instructions_grew || !tools_grew {
                    return Err(format!(
                        "expanded request was not compacted: compacted={compacted} \
                         instructions_grew={instructions_grew} tools_grew={tools_grew}"
                    )
                    .into());
                }
                return Ok(MockModelResponse {
                    text: Some("DYNAMIC_ENVELOPE_COMPACTED".to_string()),
                    tool_calls: vec![],
                    usage: Some(MockModelUsage {
                        input_tokens: Some(9_000),
                        output_tokens: None,
                    }),
                });
            }

            Ok(MockModelResponse {
                text: Some("Seed evidence recorded. ".repeat(64)),
                tool_calls: vec![],
                usage: Some(MockModelUsage {
                    input_tokens: Some(8_000),
                    output_tokens: None,
                }),
            })
        })
    })
    .with_model_id("envelope");

    adam::model::register_mock_model("envelope", model);
}
