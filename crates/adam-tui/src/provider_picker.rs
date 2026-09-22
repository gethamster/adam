//! Port of eve's `cli/dev/tui/provider-picker.ts`: the provider-only picker with masked async
//! key validation.
//!
//! The request/choice/phase types below are the real seam `setup_flow` programs against, parked
//! on the live `crate::tui_prompter::TuiPrompter` `crate::terminal_renderer` holds — see
//! `crate::model_picker`'s module doc for the real gap this leaves (no terminal paint/key path
//! answers a parked request yet).

use std::sync::Arc;

use crate::setup_panel::SetupPanelOption;

/// A provider the picker can offer.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ProviderChoice {
    /// The provider id, e.g. `openai`.
    pub id: String,
    /// The display name.
    pub name: String,
    /// The environment variable its key is written to.
    pub env_var: String,
    /// Whether a key is already configured.
    pub configured: bool,
}

/// What checking a typed key against the gateway (eve's `GatewayKeyValidation`, narrowed to the
/// two outcomes the picker's state machine branches on) came back with.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ProviderKeyValidation {
    /// The key was accepted.
    Valid,
    /// The key was rejected.
    Invalid {
        /// Why, shown under the field.
        message: String,
    },
}

/// The gateway key-validation seam (eve's `opts.validateInlineKey`): checks a typed key before
/// the picker will submit it. Boxed so [`ProviderPickerRequest`] stays one concrete type across
/// a real gateway call and a scripted test double.
pub type ValidateProviderKey = Arc<dyn Fn(&str) -> ProviderKeyValidation + Send + Sync>;

/// What the provider picker was asked for (eve's `ProviderPickerRequest`).
#[derive(Clone, Default)]
pub struct ProviderPickerRequest {
    /// The question.
    pub message: String,
    /// The providers to offer.
    pub providers: Vec<ProviderChoice>,
    /// The provider selected when the panel opens.
    pub initial_value: Option<String>,
    /// Checks a typed key before it's accepted, driving the `validating`/`invalid` cycle
    /// (eve's `opts.validateInlineKey`). `None` skips straight from `editing` to submit, same as
    /// a request that never wires the gateway seam.
    pub validate_key: Option<ValidateProviderKey>,
}

impl std::fmt::Debug for ProviderPickerRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ProviderPickerRequest")
            .field("message", &self.message)
            .field("providers", &self.providers)
            .field("initial_value", &self.initial_value)
            .field("validate_key", &self.validate_key.is_some())
            .finish()
    }
}

impl PartialEq for ProviderPickerRequest {
    fn eq(&self, other: &Self) -> bool {
        self.message == other.message
            && self.providers == other.providers
            && self.initial_value == other.initial_value
            && self.validate_key.is_some() == other.validate_key.is_some()
    }
}

impl Eq for ProviderPickerRequest {}

/// What the provider picker produced (eve's `ProviderPickerChoice`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProviderPickerChoice {
    /// The chosen provider id.
    pub provider: String,
    /// The key the user entered, when they entered one.
    pub api_key: Option<String>,
}

/// The phases a masked key field moves through (eve's `ProviderPickerPhase`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum ProviderPickerPhase {
    /// Waiting for input.
    #[default]
    Editing,
    /// The key is being checked against the provider.
    Validating,
    /// The key was accepted.
    Valid,
    /// The key was rejected.
    Invalid {
        /// Why.
        message: String,
    },
}

impl ProviderPickerPhase {
    /// Whether the field is currently editable.
    #[must_use]
    pub fn is_editable(&self) -> bool {
        matches!(self, Self::Editing | Self::Invalid { .. })
    }
}

/// Builds the rows the provider page shows.
#[must_use]
pub fn provider_options(request: &ProviderPickerRequest) -> Vec<SetupPanelOption> {
    request
        .providers
        .iter()
        .map(|provider| {
            let mut option = SetupPanelOption::new(provider.id.clone(), provider.name.clone());
            option.hint = Some(provider.env_var.clone());
            if provider.configured {
                option.badge = Some("connected".to_string());
            }
            option
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn configured_providers_are_badged_connected() {
        let request = ProviderPickerRequest {
            providers: vec![ProviderChoice {
                id: "openai".into(),
                name: "OpenAI".into(),
                env_var: "OPENAI_API_KEY".into(),
                configured: true,
            }],
            ..ProviderPickerRequest::default()
        };
        assert_eq!(
            provider_options(&request)[0].badge.as_deref(),
            Some("connected")
        );
    }

    #[test]
    fn only_editing_and_invalid_phases_accept_typing() {
        assert!(ProviderPickerPhase::Editing.is_editable());
        assert!(
            ProviderPickerPhase::Invalid {
                message: "no".into()
            }
            .is_editable()
        );
        assert!(!ProviderPickerPhase::Validating.is_editable());
        assert!(!ProviderPickerPhase::Valid.is_editable());
    }
}
