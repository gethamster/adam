//! Custom entry point (deviates from the usual `adam::main!();`): mirrors eve's
//! `agent-compaction-measured/agent/agent.ts` `mockModel({ respond(request) {...} })`, which
//! branches on request content (the compaction checkpoint marker, `"verify"`, and
//! `"report high usage"`) and pins provider-reported `usage.inputTokens` per call — exactly the
//! shape `adam::model::MockModel::respond_async` exists for. See
//! `agent-compaction-envelope/src/main.rs` for the fuller rationale; this fixture follows the
//! same pattern.
include!(concat!(env!("OUT_DIR"), "/adam_modules.rs"));

fn main() {
    register_measured_mock_model();
    ::adam::entry::main(&ADAM_MANIFEST);
}

fn register_measured_mock_model() {
    use adam::model::{MockModel, MockModelResponse, MockModelUsage};

    let model = MockModel::respond_async(|request| {
        Box::pin(async move {
            let compaction_checkpoint = request.messages.iter().any(|message| {
                message.role == "system"
                    && message.text.contains("CONTEXT CHECKPOINT COMPACTION")
            });
            if compaction_checkpoint {
                return Ok(MockModelResponse::from(
                    "Recorded the earlier evidence. Continue with the latest request.",
                ));
            }

            let message = request.last_user_message.clone().unwrap_or_default();
            if message.contains("verify") {
                let compacted = request
                    .messages
                    .iter()
                    .any(|message| message.text == "Summary of our conversation so far:");
                return Ok(MockModelResponse {
                    text: Some(
                        if compacted {
                            "MEASURED_COMPACTION_OK"
                        } else {
                            "MEASURED_COMPACTION_MISSING"
                        }
                        .to_string(),
                    ),
                    tool_calls: vec![],
                    usage: Some(MockModelUsage {
                        input_tokens: Some(1),
                        output_tokens: Some(1),
                    }),
                });
            }

            Ok(MockModelResponse {
                text: Some("Evidence recorded.".to_string()),
                tool_calls: vec![],
                usage: Some(MockModelUsage {
                    input_tokens: Some(if message.contains("report high usage") {
                        30_000
                    } else {
                        1
                    }),
                    output_tokens: Some(1),
                }),
            })
        })
    })
    .with_model_id("measured");

    adam::model::register_mock_model("measured", model);
}
