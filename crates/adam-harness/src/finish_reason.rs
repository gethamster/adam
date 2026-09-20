//! `harness/finish-reason.ts`.

use adam_model::FinishReason;
use adam_protocol::AssistantStepFinishReason;

/// Maps a model finish reason to the eve-owned union.
pub fn normalize_assistant_step_finish_reason(value: FinishReason) -> AssistantStepFinishReason {
    match value {
        FinishReason::ContentFilter => AssistantStepFinishReason::ContentFilter,
        FinishReason::Error => AssistantStepFinishReason::Error,
        FinishReason::Length => AssistantStepFinishReason::Length,
        FinishReason::Stop => AssistantStepFinishReason::Stop,
        FinishReason::ToolCalls => AssistantStepFinishReason::ToolCalls,
        FinishReason::Other | FinishReason::Unknown => AssistantStepFinishReason::Other,
    }
}
