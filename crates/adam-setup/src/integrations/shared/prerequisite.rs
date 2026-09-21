//! Re-exports the setup-prerequisite type (eve
//! `setup/integrations/shared/prerequisite.ts`).
//!
//! eve defines `SetupPrerequisite` and `SetupPrerequisiteRequired` here, in
//! the integrations tier, because only integration setups threw it. adam
//! moved the type to [`crate::error::SetupPrerequisite`] / one variant of
//! [`crate::error::SetupError`] so every box in the crate (not only
//! integrations) can raise it through the same [`crate::SetupResult`]. This
//! module keeps eve's import path alive for integration code and adds the one
//! constructor eve's call sites use directly: raising a `command`
//! prerequisite.

use crate::SetupResult;
use crate::error::SetupError;
pub use crate::error::SetupPrerequisite;

/// Fails with [`SetupError::PrerequisiteRequired`] for a `command` prerequisite
/// (eve `throw new SetupPrerequisiteRequired({ kind: "command", ... })`).
pub fn require_command<T>(
    code: impl Into<String>,
    message: impl Into<String>,
    command: impl Into<String>,
) -> SetupResult<T> {
    Err(SetupError::PrerequisiteRequired(Box::new(
        SetupPrerequisite::Command {
            code: code.into(),
            message: message.into(),
            command: command.into(),
        },
    )))
}

/// Fails with [`SetupError::PrerequisiteRequired`] for an `environment`
/// prerequisite (eve `throw new SetupPrerequisiteRequired({ kind:
/// "environment", ... })`).
pub fn require_environment<T>(
    code: impl Into<String>,
    message: impl Into<String>,
    variable: impl Into<String>,
) -> SetupResult<T> {
    Err(SetupError::PrerequisiteRequired(Box::new(
        SetupPrerequisite::Environment {
            code: code.into(),
            message: message.into(),
            variable: variable.into(),
            sensitive: true,
        },
    )))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn raises_a_command_prerequisite() {
        let error = require_command::<()>("link", "Link first.", "adam link").unwrap_err();
        match error {
            SetupError::PrerequisiteRequired(prerequisite) => {
                assert_eq!(
                    *prerequisite,
                    SetupPrerequisite::Command {
                        code: "link".to_string(),
                        message: "Link first.".to_string(),
                        command: "adam link".to_string(),
                    }
                );
            }
            other => panic!("expected a prerequisite error, got {other:?}"),
        }
    }

    #[test]
    fn raises_an_environment_prerequisite() {
        let error =
            require_environment::<()>("api-key", "Set the API key.", "DEMO_API_KEY").unwrap_err();
        match error {
            SetupError::PrerequisiteRequired(prerequisite) => {
                assert_eq!(prerequisite.code(), "api-key");
                assert!(
                    matches!(*prerequisite, SetupPrerequisite::Environment { sensitive, .. } if sensitive)
                );
            }
            other => panic!("expected a prerequisite error, got {other:?}"),
        }
    }
}
