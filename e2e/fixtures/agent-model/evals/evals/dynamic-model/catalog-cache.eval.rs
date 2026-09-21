use adam_evals::EvalAssertions;

// Dynamic model smoke: runtime catalog metadata is reusable across turns.
//
// eve compares the observed `step.started` event's `modelId` against a literal catalog model id
// (`process.env.EVE_E2E_MODEL ?? "openai/gpt-5.6-sol"`), since eve resolves a real gateway model.
// adam has no such catalog here — the "[model: catalog]" branch resolves a scripted mock model
// (`adam::models::mock("agent-model-catalog")`, see `agent/agent.rs`) — so the equivalent check is
// that the step is attributed to THAT mock model's resolved id rather than a literal gateway id.
#[adam::eval(description: "Dynamic model smoke: runtime catalog metadata is reusable across turns.")]
async fn catalog_cache(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    let first = t
        .send_text("[model: catalog] Reply with exactly the text \"catalog one\" and nothing else.")
        .await?;
    let session = first.session.clone();
    first.expect_ok()?;
    first.message_includes("catalog one");

    let second = session
        .send_text("[model: catalog] Reply with exactly the text \"catalog two\" and nothing else.")
        .await?;
    second.expect_ok()?;
    second.message_includes("catalog two");
    second.events_satisfy("the model call is attributed to the selected model", |events| {
        events.iter().any(|event| {
            matches!(
                &event.body,
                adam_protocol::StreamEventBody::StepStarted(data)
                    if data.model_id.contains("agent-model-catalog")
            )
        })
    });

    t.succeeded();
    t.used_no_tools();
    Ok(())
}
