//! Option lookup helpers shared by the prompt and wire boundaries
//! (eve `setup/question-options.ts`).

use serde_json::Value;

use crate::ask::SelectOption;

/// Finds an option by the stable id used by prompt and wire boundaries.
pub fn option_by_id<'a>(options: &'a [SelectOption], id: &str) -> Option<&'a SelectOption> {
    options.iter().find(|option| option.id == id)
}

/// Finds an option by its in-process rich value.
pub fn option_by_value<'a>(options: &'a [SelectOption], value: &Value) -> Option<&'a SelectOption> {
    options.iter().find(|option| &option.value == value)
}

/// Maps a rich value to its stable id, rejecting an invalid question definition.
pub fn required_option_id(
    key: &str,
    options: &[SelectOption],
    value: &Value,
    role: &str,
) -> Result<String, crate::SetupError> {
    option_by_value(options, value)
        .map(|option| option.id.clone())
        .ok_or_else(|| {
            crate::SetupError::message(format!(
                "Question \"{key}\" has a {role} that is not one of its options."
            ))
        })
}
