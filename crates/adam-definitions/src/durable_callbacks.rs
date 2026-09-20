//! Durable dynamic callback descriptors (`tools/durable-callbacks.ts`, types only).
//!
//! A dynamic tool returned by a resolver is rebuilt on every replay. eve therefore persists, per
//! callback phase, only a JSON closure snapshot; the live implementation is re-registered by the
//! resolver at resolve time. The process-wide registry that binds them lives in `adam-context`.

use std::any::Any;
use std::sync::Arc;

use adam_protocol::JsonObject;
use serde::{Deserialize, Serialize};

/// One callback phase of a dynamic tool.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum DurableDynamicCallbackPhase {
    LabelComplete,
    LabelDelta,
    LabelStart,
    ApprovalKey,
    ApprovalRequest,
    ApprovalResponse,
    Execute,
    ToModelOutput,
    InputSchema,
    OutputSchema,
}

impl DurableDynamicCallbackPhase {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::LabelComplete => "labelComplete",
            Self::LabelDelta => "labelDelta",
            Self::LabelStart => "labelStart",
            Self::ApprovalKey => "approvalKey",
            Self::ApprovalRequest => "approvalRequest",
            Self::ApprovalResponse => "approvalResponse",
            Self::Execute => "execute",
            Self::ToModelOutput => "toModelOutput",
            Self::InputSchema => "inputSchema",
            Self::OutputSchema => "outputSchema",
        }
    }
}

/// The live implementation of one durable callback. Its concrete signature is phase-specific
/// (`(closure, ...args) -> result`), so the registry stores it type-erased and the harness
/// downcasts it to the phase's callback type.
pub type DurableDynamicCallbackFn = Arc<dyn Any + Send + Sync>;

/// Persisted binding for one callback phase.
///
/// Identity is session, lifecycle scope, resolver, entry, tool name, and phase (carried by the
/// surrounding context and metadata), so only the snapshotted closure values persist.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DurableDynamicCallbackReference {
    pub closure: JsonObject,
    /// Additive fields persisted alongside the closure are preserved verbatim.
    #[serde(flatten)]
    pub extra: JsonObject,
}

impl DurableDynamicCallbackReference {
    pub fn new(closure: JsonObject) -> Self {
        Self {
            closure,
            extra: JsonObject::new(),
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DurableDynamicLabelCallbacks {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub complete: Option<DurableDynamicCallbackReference>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delta: Option<DurableDynamicCallbackReference>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub start: Option<DurableDynamicCallbackReference>,
}

/// Persisted callback references for one dynamic tool.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DurableDynamicToolCallbacks {
    pub execute: DurableDynamicCallbackReference,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input_schema: Option<DurableDynamicCallbackReference>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_schema: Option<DurableDynamicCallbackReference>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label: Option<DurableDynamicLabelCallbacks>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub approval_key: Option<DurableDynamicCallbackReference>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub approval_request: Option<DurableDynamicCallbackReference>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub approval_response: Option<DurableDynamicCallbackReference>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub to_model_output: Option<DurableDynamicCallbackReference>,
}

impl DurableDynamicToolCallbacks {
    pub fn execute_only(closure: JsonObject) -> Self {
        Self {
            execute: DurableDynamicCallbackReference::new(closure),
            input_schema: None,
            output_schema: None,
            label: None,
            approval_key: None,
            approval_request: None,
            approval_response: None,
            to_model_output: None,
        }
    }

    /// The phases this tool persisted, in eve's registry order.
    pub fn phases(&self) -> Vec<DurableDynamicCallbackPhase> {
        use DurableDynamicCallbackPhase as P;
        let label = self.label.as_ref();
        let entries: [(P, bool); 10] = [
            (P::Execute, true),
            (P::InputSchema, self.input_schema.is_some()),
            (P::OutputSchema, self.output_schema.is_some()),
            (
                P::LabelComplete,
                label.is_some_and(|l| l.complete.is_some()),
            ),
            (P::LabelDelta, label.is_some_and(|l| l.delta.is_some())),
            (P::LabelStart, label.is_some_and(|l| l.start.is_some())),
            (P::ApprovalKey, self.approval_key.is_some()),
            (P::ApprovalRequest, self.approval_request.is_some()),
            (P::ApprovalResponse, self.approval_response.is_some()),
            (P::ToModelOutput, self.to_model_output.is_some()),
        ];
        entries
            .into_iter()
            .filter_map(|(phase, present)| present.then_some(phase))
            .collect()
    }

    /// The persisted reference for one phase, when present.
    pub fn reference(
        &self,
        phase: DurableDynamicCallbackPhase,
    ) -> Option<&DurableDynamicCallbackReference> {
        use DurableDynamicCallbackPhase as P;
        match phase {
            P::Execute => Some(&self.execute),
            P::InputSchema => self.input_schema.as_ref(),
            P::OutputSchema => self.output_schema.as_ref(),
            P::LabelComplete => self.label.as_ref()?.complete.as_ref(),
            P::LabelDelta => self.label.as_ref()?.delta.as_ref(),
            P::LabelStart => self.label.as_ref()?.start.as_ref(),
            P::ApprovalKey => self.approval_key.as_ref(),
            P::ApprovalRequest => self.approval_request.as_ref(),
            P::ApprovalResponse => self.approval_response.as_ref(),
            P::ToModelOutput => self.to_model_output.as_ref(),
        }
    }
}

/// Live descriptor stamped on authored callbacks; `callback` never persists.
#[derive(Clone)]
pub struct StampedDurableDynamicCallback {
    pub callback: DurableDynamicCallbackFn,
    pub closure: JsonObject,
}

impl StampedDurableDynamicCallback {
    pub fn new<C: Any + Send + Sync>(callback: C, closure: JsonObject) -> Self {
        Self {
            callback: Arc::new(callback),
            closure,
        }
    }

    /// The persisted reference for this live descriptor.
    pub fn reference(&self) -> DurableDynamicCallbackReference {
        DurableDynamicCallbackReference::new(self.closure.clone())
    }
}

impl std::fmt::Debug for StampedDurableDynamicCallback {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StampedDurableDynamicCallback")
            .field("closure", &self.closure)
            .finish()
    }
}

#[derive(Clone, Debug, Default)]
pub struct LiveDurableDynamicLabelCallbacks {
    pub complete: Option<StampedDurableDynamicCallback>,
    pub delta: Option<StampedDurableDynamicCallback>,
    pub start: Option<StampedDurableDynamicCallback>,
}

/// Live stamped callbacks collected from one dynamic tool definition.
#[derive(Clone, Debug, Default)]
pub struct LiveDurableDynamicToolCallbacks {
    pub execute: Option<StampedDurableDynamicCallback>,
    pub input_schema: Option<StampedDurableDynamicCallback>,
    pub output_schema: Option<StampedDurableDynamicCallback>,
    pub label: Option<LiveDurableDynamicLabelCallbacks>,
    pub approval_key: Option<StampedDurableDynamicCallback>,
    pub approval_request: Option<StampedDurableDynamicCallback>,
    pub approval_response: Option<StampedDurableDynamicCallback>,
    pub to_model_output: Option<StampedDurableDynamicCallback>,
}

impl LiveDurableDynamicToolCallbacks {
    /// Every stamped phase with its live descriptor, in eve's registry order.
    pub fn stamped(&self) -> Vec<(DurableDynamicCallbackPhase, &StampedDurableDynamicCallback)> {
        use DurableDynamicCallbackPhase as P;
        let label = self.label.as_ref();
        let entries = [
            (P::Execute, self.execute.as_ref()),
            (P::InputSchema, self.input_schema.as_ref()),
            (P::OutputSchema, self.output_schema.as_ref()),
            (P::LabelComplete, label.and_then(|l| l.complete.as_ref())),
            (P::LabelDelta, label.and_then(|l| l.delta.as_ref())),
            (P::LabelStart, label.and_then(|l| l.start.as_ref())),
            (P::ApprovalKey, self.approval_key.as_ref()),
            (P::ApprovalRequest, self.approval_request.as_ref()),
            (P::ApprovalResponse, self.approval_response.as_ref()),
            (P::ToModelOutput, self.to_model_output.as_ref()),
        ];
        entries
            .into_iter()
            .filter_map(|(phase, stamped)| stamped.map(|s| (phase, s)))
            .collect()
    }

    /// Projects the live descriptors into the persisted references. Requires `execute`.
    pub fn to_durable(&self) -> Option<DurableDynamicToolCallbacks> {
        let reference = |stamped: &Option<StampedDurableDynamicCallback>| {
            stamped
                .as_ref()
                .map(StampedDurableDynamicCallback::reference)
        };
        Some(DurableDynamicToolCallbacks {
            execute: self.execute.as_ref()?.reference(),
            input_schema: reference(&self.input_schema),
            output_schema: reference(&self.output_schema),
            label: self
                .label
                .as_ref()
                .map(|label| DurableDynamicLabelCallbacks {
                    complete: reference(&label.complete),
                    delta: reference(&label.delta),
                    start: reference(&label.start),
                }),
            approval_key: reference(&self.approval_key),
            approval_request: reference(&self.approval_request),
            approval_response: reference(&self.approval_response),
            to_model_output: reference(&self.to_model_output),
        })
    }
}
