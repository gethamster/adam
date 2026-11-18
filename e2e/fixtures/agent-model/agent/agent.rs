// Every model preparation resolves from the current opening turn and live history. Named
// mock queues preserve each eval’s deterministic response script and authored context window.
adam::agent! {
    description: "Dynamic-model smoke fixture: resolves the model before each call.",
    model: adam::dynamic!(model resolve_model),
    reasoning: "high",
}

async fn resolve_model(
    ctx: adam::DynamicResolveContext,
) -> Result<adam::ModelSelection, anyhow::Error> {
    let turn = ctx
        .turn
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("Model resolver did not receive the opening turn."))?;
    let opening_text = turn
        .input
        .iter()
        .filter_map(|part| match part {
            adam_protocol::MessageReceivedPart::Text { text } => Some(text.as_str()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join(" ");
    if opening_text.is_empty() {
        return Err(anyhow::anyhow!(
            "Model resolver did not receive incoming input."
        ));
    }
    let messages = ctx.messages().await.map_err(anyhow::Error::from_boxed)?;
    let text = last_user_text(&messages);
    if text.contains("\"selected again\"")
        && !messages
            .iter()
            .any(|message| matches!(message, adam::ModelMessage::Assistant { .. }))
    {
        return Err(anyhow::anyhow!(
            "Model resolver did not receive message history."
        ));
    }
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
        return Err(anyhow::anyhow!("Dynamic model resolver returned no model."));
    }

    Ok(adam::ModelSelection {
        model: adam::models::mock("agent-model-default"),
        reasoning: None,
        model_context_window_tokens: Some(1_000_000),
        model_options: None,
    })
}

fn last_user_text(messages: &[adam::ModelMessage]) -> String {
    for message in messages.iter().rev() {
        if let adam::ModelMessage::User { content, .. } = message {
            return match content {
                adam_protocol::UserMessageContent::Text(text) => text.clone(),
                adam_protocol::UserMessageContent::Parts(parts) => parts
                    .iter()
                    .filter_map(|part| match part {
                        adam_protocol::UserContentPart::Text { text, .. } => Some(text.as_str()),
                        _ => None,
                    })
                    .collect::<Vec<_>>()
                    .join(" "),
            };
        }
    }
    String::new()
}
