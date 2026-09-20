//! Instructions prompts (`shared/instructions-definition.ts`, `public/definitions/instructions.ts`).

use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum InstructionsRole {
    #[default]
    System,
    User,
}

impl InstructionsRole {
    pub fn as_str(self) -> &'static str {
        match self {
            InstructionsRole::System => "system",
            InstructionsRole::User => "user",
        }
    }
}

/// Public definition for an instructions prompt authored in markdown or Rust.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InstructionsDefinition {
    pub content: String,
    /// Omitted `role` defaults to `system`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role: Option<InstructionsRole>,
}

impl InstructionsDefinition {
    pub fn system(content: impl Into<String>) -> Self {
        Self {
            content: content.into(),
            role: None,
        }
    }
    pub fn effective_role(&self) -> InstructionsRole {
        self.role.unwrap_or_default()
    }
}

/// Compiled instructions entry with its path-derived name.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct InternalInstructionsDefinition {
    pub content: String,
    pub name: String,
    pub role: InstructionsRole,
}

/// Return value of a dynamic instructions resolver.
pub type DynamicInstructionsResult = Option<InstructionsDefinition>;
