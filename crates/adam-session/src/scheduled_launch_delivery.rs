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

    /// eve: "hides an initiating scheduled reply but keeps its completion event".
    #[test]
    fn hides_an_initiating_scheduled_reply_but_keeps_its_completion_event() {
        let appended = StreamEventBody::MessageAppended(MessageAppendedData {
            message_delta: "answer".to_string(),
            sequence: 0,
            step_index: 0,
            turn_id: "turn_0".to_string(),
        });
        assert!(scheduled_launch_delivery_event(appended, launch()).is_none());

        let Some(StreamEventBody::MessageCompleted(data)) =
            scheduled_launch_delivery_event(completed(), launch())
        else {
            panic!("message.completed is kept");
        };
        assert_eq!(data.message, None);
    }

    /// eve: "keeps a direct scheduled answer" (`taskPhase: "none"`).
    #[test]
    fn keeps_a_direct_scheduled_answer() {
        let input = ScheduledLaunchDeliveryInput {
            task_phase: Some(TaskDeliveryPhase::None),
            ..launch()
        };
        assert_eq!(
            scheduled_launch_delivery_event(completed(), input),
            Some(completed())
        );
    }

    /// eve: "keeps an interactive acknowledgement in a schedule-created session".
    #[test]
    fn keeps_an_interactive_acknowledgement_in_a_schedule_created_session() {
        let input = ScheduledLaunchDeliveryInput {
            is_first_turn: false,
            ..launch()
        };
        assert_eq!(
            scheduled_launch_delivery_event(completed(), input),
            Some(completed())
        );
    }

    /// eve: "hides an initiating scheduled structured result".
    #[test]
    fn hides_an_initiating_scheduled_structured_result() {
        let result = StreamEventBody::ResultCompleted(ResultCompletedData {
            result: serde_json::json!({ "status": "pending" }),
            sequence: 0,
            step_index: 0,
            turn_id: "turn_0".to_string(),
        });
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
        let input = ScheduledLaunchDeliveryInput {
            is_scheduled: false,
            ..launch()
        };
        assert_eq!(
            scheduled_launch_delivery_event(completed(), input),
            Some(completed())
        );
    }
}
