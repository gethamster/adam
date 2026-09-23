//! The registry-setup wire protocol (eve `setup/registry-setup-protocol.ts`).
//!
//! A registry item can ship its own setup program. The parent (the CLI or TUI)
//! spawns it and speaks this message protocol over its stdio, so a third-party
//! setup can prompt through the host's prompter without linking against it.

use serde::{Deserialize, Serialize};

use crate::ask::SetupWireQuestion;
use crate::error::SetupPrerequisite;
use crate::prompter::{AcknowledgeOptions, NoteTone, SelectNotice, SingleSelectOptions};

pub const REGISTRY_SETUP_PROTOCOL_VERSION: u32 = 2;

/// One labeled fact a finished setup reports (e.g. a webhook URL).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RegistrySetupFact {
    pub label: String,
    pub value: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<RegistrySetupFactKind>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum RegistrySetupFactKind {
    Text,
    Url,
    Phone,
}

/// What a completed setup reports back (camelCase on the wire, like eve's protocol).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RegistrySetupCompletion {
    pub facts: Vec<RegistrySetupFact>,
    /// `true` when the integration only works once the agent is deployed.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub deployment_required: bool,
}

/// Why a pre-answered setup stopped.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum RegistrySetupBlocker {
    InputRequired {
        question: SetupWireQuestion,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        issue: Option<RegistrySetupIssue>,
    },
    PrerequisiteRequired {
        prerequisite: SetupPrerequisite,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RegistrySetupIssue {
    pub code: String,
    pub message: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RegistrySetupError {
    pub message: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub details: Vec<String>,
}

/// How one registry setup ended.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "kebab-case")]
pub enum RegistrySetupOutcome {
    Completed {
        #[serde(flatten)]
        completion: RegistrySetupCompletion,
    },
    Blocked {
        blocker: RegistrySetupBlocker,
    },
    Cancelled,
    Failed {
        error: RegistrySetupError,
    },
}

/// One prompt a child setup asks the parent to render.
#[derive(Debug, Clone)]
pub enum RegistrySetupPrompt {
    Text {
        message: String,
        placeholder: Option<String>,
        default_value: Option<String>,
        notices: Vec<SelectNotice>,
    },
    Password {
        message: String,
        notices: Vec<SelectNotice>,
    },
    Select {
        options: Box<SingleSelectOptions>,
        multiple: bool,
    },
    EditableSelect {
        options: Box<SingleSelectOptions>,
        editable_value: String,
        editable_default: String,
    },
    Acknowledge {
        options: AcknowledgeOptions,
    },
    Choice {
        status: String,
        context: String,
        actions: Vec<crate::prompter::PromptOption>,
    },
}

/// Log levels a child setup emits.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum RegistrySetupLogLevel {
    Message,
    Info,
    Success,
    Warning,
    Error,
    CommandOutput,
}

/// A status line a child setup keeps updated.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "kebab-case")]
pub enum RegistrySetupStatusIntent {
    ExternalAction { emphasis: String },
}

/// Messages the child sends to the parent.
#[derive(Debug, Clone)]
pub enum RegistrySetupChildMessage {
    Ready {
        version: u32,
    },
    Prompt {
        id: u64,
        prompt: RegistrySetupPrompt,
    },
    ClosePrompt {
        id: u64,
    },
    Log {
        level: RegistrySetupLogLevel,
        text: String,
    },
    Note {
        message: String,
        title: Option<String>,
        tone: Option<NoteTone>,
    },
    Intro {
        text: String,
        subtitle: Option<String>,
    },
    Outro {
        text: String,
    },
    Result {
        outcome: RegistrySetupOutcome,
    },
    Status {
        id: u64,
        status: Option<String>,
        intent: Option<RegistrySetupStatusIntent>,
    },
}

/// Messages the parent sends to the child.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "kebab-case")]
pub enum RegistrySetupParentMessage {
    PromptResult {
        id: u64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        value: Option<serde_json::Value>,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        cancelled: bool,
    },
    Cancel,
}
