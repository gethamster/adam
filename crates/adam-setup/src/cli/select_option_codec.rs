//! Opaque transport keys for select options (eve `setup/cli/select-option-codec.ts`).
//!
//! eve's options carry a typed `PromptValue` (`string | number | boolean`)
//! that must round-trip through a renderer whose keys are plain strings
//! without primitive stringification colliding (`1` and `"1"` are distinct
//! values but identical strings). adam's [`PromptOption::value`] is already a
//! `String` — SHARED.md fixes eve's `PromptValue`/`PrompterValue` to `String`
//! throughout adam — so the type-collision half of eve's problem cannot occur
//! here. The codec still earns its keep for the other half: giving every
//! option a small opaque `option-N` key keeps arbitrary (and possibly very
//! long, or reserved-prefix-colliding — see
//! [`crate::cli::select_state::search_action_value`]) rich values out of the
//! renderer's own key space, and it still enforces that option values are
//! unique before a picker ever runs.

use std::collections::HashMap;

use crate::prompter::PromptOption;

/// Bidirectional map between a select option's rich value and its opaque
/// transport key.
pub struct SelectOptionCodec {
    pub options: Vec<PromptOption>,
    values_by_key: HashMap<String, String>,
}

impl SelectOptionCodec {
    /// Looks up the opaque key for a rich value.
    ///
    /// # Panics
    ///
    /// Panics when `value` does not match any option passed to
    /// [`create_select_option_codec`], mirroring eve's thrown
    /// `"Select initial value does not match an option."`.
    pub fn encode(&self, value: &str) -> String {
        self.values_by_key
            .iter()
            .find(|(_, rich)| rich.as_str() == value)
            .map(|(key, _)| key.clone())
            .unwrap_or_else(|| panic!("Select initial value does not match an option."))
    }

    /// Looks up the rich value for an opaque key.
    ///
    /// # Panics
    ///
    /// Panics on an unknown key, mirroring eve's thrown
    /// `"Select returned an unknown option key: {key}"`.
    pub fn decode(&self, key: &str) -> String {
        self.values_by_key
            .get(key)
            .cloned()
            .unwrap_or_else(|| panic!("Select returned an unknown option key: {key}"))
    }
}

/// Gives prompt options opaque transport keys while preserving their rich
/// values.
///
/// # Panics
///
/// Panics when two options share the same `value`, mirroring eve's thrown
/// `"Select option values must be unique; duplicate at index {index}."`.
pub fn create_select_option_codec(options: &[PromptOption]) -> SelectOptionCodec {
    let mut keys_by_value: HashMap<String, String> = HashMap::new();
    let mut values_by_key: HashMap<String, String> = HashMap::new();
    let mut next_key = 0usize;
    let mut seen = std::collections::HashSet::new();

    let encoded = options
        .iter()
        .enumerate()
        .map(|(index, option)| {
            assert!(
                seen.insert(option.value.clone()),
                "Select option values must be unique; duplicate at index {index}."
            );
            let key = keys_by_value
                .entry(option.value.clone())
                .or_insert_with(|| {
                    let key = format!("option-{next_key}");
                    next_key += 1;
                    key
                });
            values_by_key.insert(key.clone(), option.value.clone());
            PromptOption {
                value: key.clone(),
                ..option.clone()
            }
        })
        .collect();

    SelectOptionCodec {
        options: encoded,
        values_by_key,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trips_values_with_distinct_string_representations() {
        let options = vec![
            PromptOption::new("1", "Number-like"),
            PromptOption::new("true", "Boolean-like"),
            PromptOption::new("plain", "Plain"),
            PromptOption::new("with spaces and \0 nulls", "Odd"),
        ];
        let codec = create_select_option_codec(&options);
        assert_eq!(
            codec
                .options
                .iter()
                .map(|o| o.value.clone())
                .collect::<Vec<_>>(),
            vec!["option-0", "option-1", "option-2", "option-3"]
        );
        assert_eq!(codec.decode("option-0"), "1");
        assert_eq!(codec.decode("option-1"), "true");
        assert_eq!(codec.decode("option-2"), "plain");
        assert_eq!(codec.decode("option-3"), "with spaces and \0 nulls");
    }

    #[test]
    #[should_panic(expected = "Select option values must be unique")]
    fn rejects_duplicate_values() {
        let options = vec![
            PromptOption::new("same", "First"),
            PromptOption::new("same", "Second"),
        ];
        create_select_option_codec(&options);
    }

    #[test]
    #[should_panic(expected = "unknown option key")]
    fn rejects_unknown_keys() {
        let options = vec![PromptOption::new("known", "Known")];
        let codec = create_select_option_codec(&options);
        codec.decode("missing");
    }
}
