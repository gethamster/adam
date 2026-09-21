use adam::serde_json::json;
use adam_evals::{EvalAbort, EvalAssertions, EvalContext, InputRequestMatchOptions, ValueMatcher};
use regex::Regex;

/// HITL flow: the `ask_question` tool parks the turn with a select display, and responding
/// resumes it. Parking is server-side, so every park/resume here is deterministic.
#[adam::eval(
    description: "HITL smoke: ask-question select parks and resumes with the chosen option."
)]
async fn ask_question_select(t: EvalContext) -> Result<(), EvalAbort> {
    let parked = t
        .send_text(
            [
                "Use the `ask_question` tool exactly once to ask me which color I prefer.",
                "Set prompt to: 'Pick a color.'",
                "Provide exactly two options: - id \"red\", label \"Red\" - id \"blue\", label \"Blue\"",
                "Do not answer the question yourself, wait for my response.",
                "After I respond, reply confirming the color I chose by name.",
            ]
            .join("\n")
            .as_str(),
        )
        .await?;
    let session = parked.session.clone();

    session.require_input_request(InputRequestMatchOptions {
        display: Some(ValueMatcher::predicate(|value| {
            value.is_none() || value == Some(&json!("select"))
        })),
        option_ids: Some(ValueMatcher::from(json!(["red", "blue"]))),
        tool_name: Some("ask_question".to_string()),
        ..Default::default()
    })?;

    session.respond_all("blue").await?;

    t.succeeded();
    t.message_matches(Regex::new(r"(?i)\bblue\b").expect("valid regex"));
    Ok(())
}
