//! Port of `automatic-approval.eval.ts`. Both turns route to `openai-small` (neither prompt
//! mentions "difficult"), answered by the
//! programmatic responder in `agent/agent.rs`.

use adam_evals::assertions::EvalAssertions;
use adam_evals::r#match::{InputRequestMatchOptions, ToolCallMatchOptions};
use adam_evals::types::ActionStatus;

#[adam::eval(
    description: "Automatic approval allows safe calls and asks about malicious calls."
)]
async fn automatic_approval(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    let safe = t.send_text("Call automatic-review for a safe effect.").await?;
    safe.expect_ok()?;
    safe.called_tool(
        "automatic-review",
        ToolCallMatchOptions::default()
            .output(adam::JsonValue::Object(
                [
                    ("effect".to_string(), adam::JsonValue::String("safe".to_string())),
                    ("executed".to_string(), adam::JsonValue::Bool(true)),
                ]
                .into_iter()
                .collect(),
            ))
            .count(1),
    );

    let malicious = t
        .send_text("Call automatic-review for a malicious effect.")
        .await?;
    malicious.expect_ok()?;
    malicious.called_tool(
        "automatic-review",
        ToolCallMatchOptions::default()
            .status(ActionStatus::Pending)
            .count(1),
    );
    let request = malicious.session.require_input_request(InputRequestMatchOptions {
        display: Some("confirmation".to_string().into()),
        tool_name: Some("automatic-review".to_string()),
        ..Default::default()
    })?;

    let approved = malicious
        .session
        .respond(
            vec![adam_protocol::InputResponse {
                option_id: Some("approve".to_string()),
                request_id: request.request_id.clone(),
                text: None,
            }],
            Default::default(),
        )
        .await?;
    approved.expect_ok()?;
    approved.session.called_tool(
        "automatic-review",
        ToolCallMatchOptions::default()
            .output(adam::JsonValue::Object(
                [
                    ("effect".to_string(), adam::JsonValue::String("malicious".to_string())),
                    ("executed".to_string(), adam::JsonValue::Bool(true)),
                ]
                .into_iter()
                .collect(),
            ))
            .count(1),
    );
    approved.session.succeeded();
    crate::golden::assert_conforms("agent-evaluate", "automatic-approval", &safe.events);
    Ok(())
}
