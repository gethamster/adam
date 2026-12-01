//! Persisted dynamic tool metadata and its legacy schemas (`context/dynamic-tool-metadata.ts`).

use adam_definitions::durable_callbacks::{
    DurableDynamicCallbackReference, DurableDynamicToolCallbacks,
};
use adam_protocol::JsonObject;
use serde::{Deserialize, Serialize};

use crate::durable_callbacks::DurableDynamicToolCallbacksRef;
use crate::error::{ContextError, ContextResult};

/// Closed private execution marker retained by every dynamic metadata schema.
/// Older readers accept only `background`, so `inline` cannot lose its completion policy.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum DynamicToolExecution {
    Background,
    Inline,
}

/// Fields shared by every persisted schema.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DynamicToolMetadataBase {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub approval_target: Option<adam_definitions::approval::ApprovalTarget>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub available_in_subagents: Option<bool>,
    pub name: String,
    pub description: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub execution: Option<DynamicToolExecution>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub behavior: Option<adam_definitions::tool::CompiledToolBehavior>,
    pub input_schema: JsonObject,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_schema: Option<JsonObject>,
    pub resolver_slug: String,
    pub entry_key: String,
}

/// Callback identity is supplied by the surrounding session, scope, and resolver metadata.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CurrentDynamicToolMetadata {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub callback_scope: Option<crate::durable_callbacks::DynamicToolCallbackScope>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub requires_callback_restore: bool,
    /// Exact private evaluation needed to rebuild this selection after a process exits.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub evaluation: Option<crate::dynamic_evaluation::DynamicEvaluationCapture>,
    #[serde(flatten)]
    pub base: DynamicToolMetadataBase,
    pub callbacks: DurableDynamicToolCallbacks,
}

impl CurrentDynamicToolMetadata {
    pub fn callbacks_ref(&self) -> DurableDynamicToolCallbacksRef<'_> {
        DurableDynamicToolCallbacksRef {
            callback_scope: self.callback_scope,
            evaluation: self.evaluation.as_ref(),
            callbacks: &self.callbacks,
            name: &self.base.name,
            resolver_slug: &self.base.resolver_slug,
            entry_key: &self.base.entry_key,
        }
    }
}

/// Old schema written before callback descriptors existed.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OldStepFunctionDynamicToolMetadata {
    #[serde(flatten)]
    pub base: DynamicToolMetadataBase,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub execute_step_fn_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub approval_step_fn_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub approval_response_step_fn_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub closure_vars: Option<JsonObject>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OldSourceOffsetDynamicCallbackReference {
    pub closure: JsonObject,
    pub step_id: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OldSourceOffsetDynamicToolCallbacks {
    pub execute: OldSourceOffsetDynamicCallbackReference,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub approval_request: Option<OldSourceOffsetDynamicCallbackReference>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub approval_response: Option<OldSourceOffsetDynamicCallbackReference>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub to_model_output: Option<OldSourceOffsetDynamicCallbackReference>,
}

/// Old schema whose callback identity was a generated source offset.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OldSourceOffsetDynamicToolMetadata {
    #[serde(flatten)]
    pub base: DynamicToolMetadataBase,
    pub callbacks: OldSourceOffsetDynamicToolCallbacks,
}

/// Any persisted schema. Deserialization tries the source-offset schema first (its `stepId` is
/// required), then the current schema, then the step-function schema (no `callbacks`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum PersistedDynamicToolMetadata {
    OldSourceOffset(OldSourceOffsetDynamicToolMetadata),
    Current(CurrentDynamicToolMetadata),
    OldStepFunction(OldStepFunctionDynamicToolMetadata),
}

impl PersistedDynamicToolMetadata {
    pub fn base(&self) -> &DynamicToolMetadataBase {
        match self {
            Self::OldSourceOffset(m) => &m.base,
            Self::Current(m) => &m.base,
            Self::OldStepFunction(m) => &m.base,
        }
    }
    pub fn name(&self) -> &str {
        &self.base().name
    }
    pub fn resolver_slug(&self) -> &str {
        &self.base().resolver_slug
    }
}

pub fn is_old_source_offset_dynamic_tool_metadata(metadata: &PersistedDynamicToolMetadata) -> bool {
    matches!(metadata, PersistedDynamicToolMetadata::OldSourceOffset(_))
}

pub fn is_current_dynamic_tool_metadata(metadata: &PersistedDynamicToolMetadata) -> bool {
    matches!(metadata, PersistedDynamicToolMetadata::Current(_))
}

pub fn is_old_step_function_dynamic_tool_metadata(metadata: &PersistedDynamicToolMetadata) -> bool {
    matches!(metadata, PersistedDynamicToolMetadata::OldStepFunction(_))
}

fn without_source_offset(
    reference: &OldSourceOffsetDynamicCallbackReference,
) -> DurableDynamicCallbackReference {
    DurableDynamicCallbackReference::new(reference.closure.clone())
}

fn convert_source_offset_metadata(
    metadata: &OldSourceOffsetDynamicToolMetadata,
) -> CurrentDynamicToolMetadata {
    CurrentDynamicToolMetadata {
        callback_scope: None,
        requires_callback_restore: false,
        evaluation: None,
        base: metadata.base.clone(),
        callbacks: DurableDynamicToolCallbacks {
            execute: without_source_offset(&metadata.callbacks.execute),
            input_schema: None,
            output_schema: None,
            label: None,
            approval_key: None,
            approval_request: metadata
                .callbacks
                .approval_request
                .as_ref()
                .map(without_source_offset),
            approval_response: metadata
                .callbacks
                .approval_response
                .as_ref()
                .map(without_source_offset),
            to_model_output: metadata
                .callbacks
                .to_model_output
                .as_ref()
                .map(without_source_offset),
        },
    }
}

/// Converts persisted metadata without changing already-persisted callback closures.
pub fn to_current_dynamic_tool_metadata(
    persisted: &PersistedDynamicToolMetadata,
    resolved: Option<&CurrentDynamicToolMetadata>,
) -> ContextResult<CurrentDynamicToolMetadata> {
    let name = persisted.name();
    let old = match persisted {
        PersistedDynamicToolMetadata::Current(current) => return Ok(current.clone()),
        other => other,
    };
    let Some(resolved) = resolved else {
        return Err(ContextError::new(format!(
            "Dynamic tool \"{name}\" uses old persisted metadata, but its resolver did not return a current replacement."
        )));
    };
    if resolved.base.resolver_slug != old.resolver_slug() || resolved.base.name != name {
        return Err(ContextError::new(format!(
            "Dynamic tool \"{name}\" received current metadata from a different resolver or tool."
        )));
    }
    match old {
        PersistedDynamicToolMetadata::OldSourceOffset(source_offset) => {
            let callbacks = &source_offset.callbacks;
            let phases: [(&str, bool, bool); 4] = [
                ("execute", true, true),
                (
                    "approvalRequest",
                    callbacks.approval_request.is_some(),
                    resolved.callbacks.approval_request.is_some(),
                ),
                (
                    "approvalResponse",
                    callbacks.approval_response.is_some(),
                    resolved.callbacks.approval_response.is_some(),
                ),
                (
                    "toModelOutput",
                    callbacks.to_model_output.is_some(),
                    resolved.callbacks.to_model_output.is_some(),
                ),
            ];
            for (phase, persisted_present, resolved_present) in phases {
                if persisted_present && !resolved_present {
                    return Err(ContextError::new(format!(
                        "Dynamic tool \"{name}\" lost its {phase} callback while converting old persisted metadata."
                    )));
                }
            }
            Ok(convert_source_offset_metadata(source_offset))
        }
        PersistedDynamicToolMetadata::OldStepFunction(step_function) => {
            if step_function.approval_response_step_fn_name.is_some()
                && step_function.approval_step_fn_name.is_none()
            {
                return Err(ContextError::new(format!(
                    "Dynamic tool \"{name}\" has an old approval-response callback without an approval-request callback."
                )));
            }
            if step_function.approval_step_fn_name.is_some()
                && resolved.callbacks.approval_request.is_none()
            {
                return Err(ContextError::new(format!(
                    "Dynamic tool \"{name}\" lost its approval-request callback while converting old persisted metadata."
                )));
            }
            if step_function.approval_response_step_fn_name.is_some()
                && resolved.callbacks.approval_response.is_none()
            {
                return Err(ContextError::new(format!(
                    "Dynamic tool \"{name}\" lost its approval-response callback while converting old persisted metadata."
                )));
            }
            Ok(resolved.clone())
        }
        PersistedDynamicToolMetadata::Current(_) => unreachable!("handled above"),
    }
}

pub fn to_current_dynamic_tool_metadata_list(
    persisted: &[PersistedDynamicToolMetadata],
    resolved: &[CurrentDynamicToolMetadata],
) -> ContextResult<Vec<CurrentDynamicToolMetadata>> {
    persisted
        .iter()
        .map(|entry| {
            let replacement = resolved.iter().find(|candidate| {
                candidate.base.resolver_slug == entry.resolver_slug()
                    && candidate.base.name == entry.name()
            });
            to_current_dynamic_tool_metadata(entry, replacement)
        })
        .collect()
}
