// The dynamic-model e2e fixture: one agent, no tools, no channels — every eval here drives the
// `model:` field's `defineDynamic` resolver (eve's `agent/agent.ts`) through both lifecycle
// events it registers: `turn.started` (a durable, once-per-turn selection) and `step.started` (a
// live, once-per-step selection that overrides the durable pick for that step).
//
// eve's fixture resolves ONE literal model value (`e2eModel()`) everywhere and only varies the
// declared `modelContextWindowTokens` override per branch. adam's mock models
// (`adam::models::mock(name)`, `crates/adam/src/models.rs`) are process-local scripted reply
// queues keyed by model name, and every eval in the sibling `evals/` package drives turns against
// the SAME spawned server process, sharing those queues. To keep each eval's expected reply
// sequence independent of eval execution order, each branch below is given its OWN mock model
// name (`agent-model-mini`, `agent-model-catalog`, `agent-model-default`) instead of eve's single
// shared model id — see `mock.json` for each queue and the per-fixture report for why.
adam::agent! {
    description: "Dynamic-model smoke fixture: resolves the model at turn.started and step.started.",
    model: adam::dynamic!(model {
        "turn.started": |_event, ctx: adam::DynamicResolveContext| async move {
            let text = last_user_text(&ctx.messages);
            if text.is_empty() {
                return Err(anyhow::anyhow!("Turn resolver did not receive incoming input."));
            }
            if text.contains("\"selected again\"")
                && !ctx
                    .messages
                    .iter()
                    .any(|message| matches!(message, adam::ModelMessage::Assistant { .. }))
            {
                return Err(anyhow::anyhow!(
                    "Turn resolver did not receive message history."
                ));
            }
            // Turn selections are durable; the step resolver below supplies the live pick that
            // actually generates each step, so this durable value is never itself invoked as a
            // chat model in this fixture — any registered mock name is a valid placeholder.
            Ok::<adam::ModelSelection, anyhow::Error>(adam::ModelSelection {
                model: adam::models::mock("agent-model-default"),
                reasoning: None,
                model_context_window_tokens: Some(1_000_000),
                model_options: None,
            })
        },
        "step.started": |_event, ctx: adam::DynamicResolveContext| async move {
            let text = last_user_text(&ctx.messages);

            if text.contains("[model: boom]") {
                return Err(anyhow::anyhow!("intentional resolver failure"));
            }

            if text.contains("[model: mini]") {
                return Ok::<adam::ModelSelection, anyhow::Error>(adam::ModelSelection {
                    model: adam::models::mock("agent-model-mini"),
                    reasoning: None,
                    model_context_window_tokens: Some(128_000),
                    model_options: None,
                });
            }

            if text.contains("[model: catalog]") {
                return Ok(adam::ModelSelection::from(adam::models::mock(
                    "agent-model-catalog",
                )));
            }

            if text.contains("[model: missing]") {
                // eve's resolver returns `null as never` here to mean "no model selected"; a
                // Rust resolver's return type is `Result<ModelSelection, _>` with no null case,
                // so the equivalent "missing selection" behavior is authored as an `Err` carrying
                // the exact message adam's own validation uses for an absent selection (see
                // `crates/adam-runtime/src/model.rs::validate_dynamic_model_selection`, whose
                // sibling checks use this same "Dynamic model resolver returned ..." phrasing).
                return Err(anyhow::anyhow!(
                    "Dynamic model resolver returned no model."
                ));
            }

            Ok(adam::ModelSelection {
                model: adam::models::mock("agent-model-default"),
                reasoning: None,
                model_context_window_tokens: Some(1_000_000),
                model_options: None,
            })
        },
    }),
    // A mock instance is not in the gateway catalog, so its context window is authored per
    // selection above; the agent-level field is unused but harmless to omit.
    reasoning: "high",
}

fn last_user_text(messages: &[adam::ModelMessage]) -> String {
    for message in messages.iter().rev() {
        if let adam::ModelMessage::User { content, .. } = message {
            return match content {
                adam_protocol::UserMessageContent::Text(text) => text.clone(),
                adam_protocol::UserMessageContent::Parts(parts) => parts
                    .iter()
                    .filter_map(|part| match part {
                        adam_protocol::UserContentPart::Text { text, .. } => {
                            Some(text.as_str())
                        }
                        _ => None,
                    })
                    .collect::<Vec<_>>()
                    .join(" "),
            };
        }
    }
    String::new()
}
