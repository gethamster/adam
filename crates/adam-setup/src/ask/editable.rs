//! Rendering the specialized one-row editable select through a terminal
//! prompter (eve `setup/ask-editable.ts`).

use crate::SetupResult;
use crate::ask::options::{option_by_id, required_option_id};
use crate::ask::{EditableSelectAnswer, EditableSelectQuestion};
use crate::prompter::{
    EditableSelectOptions, EditableSelectResult, PromptOption, Prompter, SelectCommon,
    SingleSelectOptions, TextOptions,
};

fn selected_value(question: &EditableSelectQuestion, id: &str) -> SetupResult<serde_json::Value> {
    match option_by_id(&question.options, id) {
        Some(option) => Ok(option.value.clone()),
        None => {
            let ids = question
                .options
                .iter()
                .map(|option| option.id.as_str())
                .collect::<Vec<_>>()
                .join(", ");
            Err(crate::SetupError::message(format!(
                "Invalid answer for \"{}\": {id}. Expected one of: {ids}.",
                question.key
            )))
        }
    }
}

fn prompt_options(question: &EditableSelectQuestion) -> Vec<PromptOption> {
    question
        .options
        .iter()
        .map(|option| PromptOption {
            value: option.id.clone(),
            label: option.label.clone(),
            hint: option.hint.clone(),
            featured: option.featured,
            ..PromptOption::default()
        })
        .collect()
}

/// Renders the editable select, preferring the prompter's inline editor and
/// falling back to select-then-text when it has none.
pub async fn render_editable_question(
    prompter: &dyn Prompter,
    question: &EditableSelectQuestion,
) -> SetupResult<EditableSelectAnswer> {
    let editable_option_id = required_option_id(
        &question.key,
        &question.options,
        &question.editable.value,
        "configured editable value",
    )?;
    let options = prompt_options(question);
    let initial_value = match &question.recommended {
        Some(value) => Some(required_option_id(
            &question.key,
            &question.options,
            value,
            "recommendation",
        )?),
        None => None,
    };
    let single = SingleSelectOptions {
        common: SelectCommon {
            message: question.message.clone(),
            options: options.clone(),
            ..SelectCommon::default()
        },
        initial_value: initial_value.clone(),
        search_action: None,
    };
    let validate = question.editable.validate.clone();
    let label = question.editable.label.clone();
    let inline = prompter
        .select_editable(EditableSelectOptions {
            single: single.clone(),
            editable_value: editable_option_id,
            editable_default: question.editable.recommended.clone(),
            format_hint: std::sync::Arc::new(move |value: &str| format!("{label}: {value}")),
            validate: validate.clone().map(|validate| {
                std::sync::Arc::new(move |value: &str| validate(value))
                    as std::sync::Arc<dyn Fn(&str) -> Option<String> + Send + Sync>
            }),
        })
        .await?;
    if let Some(result) = inline {
        let (id, text) = match result {
            EditableSelectResult::Selected { value } => (value, None),
            EditableSelectResult::Edited { value, text } => (value, Some(text)),
        };
        let value = selected_value(question, &id)?;
        return Ok(if value == question.editable.value {
            EditableSelectAnswer {
                value,
                text: Some(
                    text.unwrap_or_else(|| question.editable.recommended.clone())
                        .trim()
                        .to_string(),
                ),
            }
        } else {
            EditableSelectAnswer { value, text: None }
        });
    }

    let chosen = prompter.select(single).await?;
    let value = selected_value(question, &chosen)?;
    if value != question.editable.value {
        return Ok(EditableSelectAnswer { value, text: None });
    }
    let validate = question.editable.validate.clone();
    let text = prompter
        .text(TextOptions {
            message: question.editable.label.clone(),
            default_value: Some(question.editable.recommended.clone()),
            validate: validate.map(|validate| {
                std::sync::Arc::new(move |raw: &str| validate(raw))
                    as std::sync::Arc<dyn Fn(&str) -> Option<String> + Send + Sync>
            }),
            ..TextOptions::default()
        })
        .await?;
    Ok(EditableSelectAnswer {
        value,
        text: Some(text.trim().to_string()),
    })
}
