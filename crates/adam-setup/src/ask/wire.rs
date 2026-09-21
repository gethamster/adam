//! The serializable projection of a setup question (eve
//! `setup/setup-question-wire.ts`): removes runtime values and validators so
//! one internal question can cross a process boundary (the `--json` driver, the
//! TUI `SetupBridge` seam).

use serde::{Deserialize, Serialize};

use crate::SetupError;
use crate::ask::{AnyQuestion, QuestionKind, SelectOption, options::required_option_id};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SetupWireOption {
    pub id: String,
    pub label: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hint: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub disabled: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub disabled_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub locked: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub locked_reason: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SetupWireEditable {
    pub key: String,
    pub option_id: String,
    pub label: String,
    pub recommended: String,
}

/// One question, stripped of runtime values and validators.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "kebab-case")]
pub enum SetupWireQuestion {
    Confirm {
        key: String,
        message: String,
        required: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        recommended: Option<bool>,
    },
    Text {
        key: String,
        message: String,
        required: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        placeholder: Option<String>,
        sensitive: bool,
    },
    Environment {
        key: String,
        message: String,
        required: bool,
        variable: String,
        sensitive: bool,
    },
    Select {
        key: String,
        message: String,
        required: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        recommended: Option<String>,
        options: Vec<SetupWireOption>,
    },
    MultiSelect {
        key: String,
        message: String,
        required: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        recommended: Option<Vec<String>>,
        options: Vec<SetupWireOption>,
    },
    EditableSelect {
        key: String,
        message: String,
        required: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        recommended: Option<String>,
        options: Vec<SetupWireOption>,
        editable: SetupWireEditable,
    },
}

fn wire_options(options: &[SelectOption]) -> Vec<SetupWireOption> {
    options
        .iter()
        .map(|option| SetupWireOption {
            id: option.id.clone(),
            label: option.label.clone(),
            hint: option.hint.clone(),
            disabled: option.disabled.then_some(true),
            disabled_reason: option.disabled_reason.clone(),
            locked: option.locked.then_some(true),
            locked_reason: option.locked_reason.clone(),
        })
        .collect()
}

/// Removes runtime values and validators from one internal setup question.
pub fn setup_question_to_wire(question: &AnyQuestion) -> Result<SetupWireQuestion, SetupError> {
    match question {
        AnyQuestion::Editable(editable) => {
            let option_id = required_option_id(
                &editable.key,
                &editable.options,
                &editable.editable.value,
                "configured editable value",
            )?;
            let recommended = match &editable.recommended {
                Some(value) => Some(required_option_id(
                    &editable.key,
                    &editable.options,
                    value,
                    "recommendation",
                )?),
                None => None,
            };
            Ok(SetupWireQuestion::EditableSelect {
                key: editable.key.clone(),
                message: editable.message.clone(),
                required: editable.required,
                recommended,
                options: wire_options(&editable.options),
                editable: SetupWireEditable {
                    key: editable.editable.key.clone(),
                    option_id,
                    label: editable.editable.label.clone(),
                    recommended: editable.editable.recommended.clone(),
                },
            })
        }
        AnyQuestion::Many(many) => {
            let recommended = match &many.recommended {
                Some(values) => Some(
                    values
                        .iter()
                        .map(|value| {
                            required_option_id(&many.key, &many.options, value, "recommendation")
                        })
                        .collect::<Result<Vec<_>, _>>()?,
                ),
                None => None,
            };
            Ok(SetupWireQuestion::MultiSelect {
                key: many.key.clone(),
                message: many.message.clone(),
                required: many.required,
                recommended,
                options: wire_options(&many.options),
            })
        }
        AnyQuestion::Single(single) => match &single.kind {
            QuestionKind::Confirm => Ok(SetupWireQuestion::Confirm {
                key: single.key.clone(),
                message: single.message.clone(),
                required: single.required,
                recommended: single.recommended.as_ref().and_then(|v| v.as_bool()),
            }),
            QuestionKind::Text {
                sensitive,
                environment,
                placeholder,
                ..
            } => {
                if *sensitive {
                    Ok(SetupWireQuestion::Environment {
                        key: single.key.clone(),
                        message: single.message.clone(),
                        required: single.required,
                        variable: environment.clone().unwrap_or_default(),
                        sensitive: true,
                    })
                } else {
                    Ok(SetupWireQuestion::Text {
                        key: single.key.clone(),
                        message: single.message.clone(),
                        required: single.required,
                        placeholder: placeholder.clone(),
                        sensitive: false,
                    })
                }
            }
            QuestionKind::Select { options, .. } => {
                let recommended = match &single.recommended {
                    Some(value) => Some(required_option_id(
                        &single.key,
                        options,
                        value,
                        "recommendation",
                    )?),
                    None => None,
                };
                Ok(SetupWireQuestion::Select {
                    key: single.key.clone(),
                    message: single.message.clone(),
                    required: single.required,
                    recommended,
                    options: wire_options(options),
                })
            }
        },
    }
}
