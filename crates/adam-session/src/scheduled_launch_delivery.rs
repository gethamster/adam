//! Hides a scheduled background launch while preserving its turn boundary
//! (`execution/scheduled-launch-delivery.ts`).
//!
//! A schedule-created root session has no caller waiting on its first turn. When that turn only
//! launches background tasks (the turn's task delivery phase is `initiating`), any assistant text
//! it produces is a premature fallback: the real report arrives with the task wake. The launch's
//! `message.appended` and `result.completed` events are withheld from the stream and channel, and
//! its `message.completed` boundary is kept with a `null` message.

use adam_protocol::StreamEventBody;
use adam_tasks::delivery_policy::TaskDeliveryPhase;

/// Inputs to [`scheduled_launch_delivery_event`].
#[derive(Clone, Copy, Debug)]
pub struct ScheduledLaunchDeliveryInput {
    pub is_first_turn: bool,
    pub is_scheduled: bool,
    pub task_phase: Option<TaskDeliveryPhase>,
}

/// `scheduledLaunchDeliveryEvent`: the event to deliver, or `None` when it is withheld.
pub fn scheduled_launch_delivery_event(
    event: StreamEventBody,
    input: ScheduledLaunchDeliveryInput,
) -> Option<StreamEventBody> {
    if !input.is_first_turn
        || !input.is_scheduled
        || input.task_phase != Some(TaskDeliveryPhase::Initiating)
    {
        return Some(event);
    }
    match event {
        StreamEventBody::MessageAppended(_) | StreamEventBody::ResultCompleted(_) => None,
        StreamEventBody::MessageCompleted(mut data) => {
            data.message = None;
            Some(StreamEventBody::MessageCompleted(data))
        }
        other => Some(other),
    }
}

#[cfg(test)]
mod tests {
    //! Port of `execution/scheduled-launch-delivery.test.ts`.

    use adam_protocol::message::{
        AssistantStepFinishReason, MessageAppendedData, MessageCompletedData, ResultCompletedData,
        StepStartedData,
    };

    use super::*;

    fn completed() -> StreamEventBody {
        StreamEventBody::MessageCompleted(MessageCompletedData {
            finish_reason: AssistantStepFinishReason::Stop,
            message: Some("premature".to_string()),
            sequence: 0,
            step_index: 1,
            turn_id: "turn-1".to_string(),
        })
    }

    fn launch() -> ScheduledLaunchDeliveryInput {
        ScheduledLaunchDeliveryInput {
            is_first_turn: true,
            is_scheduled: true,
            task_phase: Some(TaskDeliveryPhase::Initiating),
        }
    }

    #[test]
    fn a_scheduled_launch_keeps_its_boundary_with_a_null_message() {
        let Some(StreamEventBody::MessageCompleted(data)) =
            scheduled_launch_delivery_event(completed(), launch())
        else {
            panic!("message.completed is kept");
        };
        assert_eq!(data.message, None);
    }

    #[test]
    fn a_scheduled_launch_withholds_appended_text_and_results() {
        let appended = StreamEventBody::MessageAppended(MessageAppendedData {
            message_delta: "premature".to_string(),
            sequence: 0,
            step_index: 1,
            turn_id: "turn-1".to_string(),
        });
        let result = StreamEventBody::ResultCompleted(ResultCompletedData {
            result: serde_json::json!("premature"),
            sequence: 0,
            step_index: 1,
            turn_id: "turn-1".to_string(),
        });
        assert!(scheduled_launch_delivery_event(appended, launch()).is_none());
        assert!(scheduled_launch_delivery_event(result, launch()).is_none());
    }

    #[test]
    fn other_events_and_other_turns_pass_through() {
        let started = StreamEventBody::StepStarted(StepStartedData {
            model_id: "mock".to_string(),
            sequence: 0,
            step_index: 1,
            turn_id: "turn-1".to_string(),
        });
        assert!(scheduled_launch_delivery_event(started, launch()).is_some());
        for input in [
            ScheduledLaunchDeliveryInput {
                is_first_turn: false,
                ..launch()
            },
            ScheduledLaunchDeliveryInput {
                is_scheduled: false,
                ..launch()
            },
            ScheduledLaunchDeliveryInput {
                task_phase: Some(TaskDeliveryPhase::Pending),
                ..launch()
            },
        ] {
            assert_eq!(
                scheduled_launch_delivery_event(completed(), input),
                Some(completed())
            );
        }
    }
}
