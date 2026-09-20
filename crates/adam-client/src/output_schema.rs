//! Extracts the most recent finalized structured result from a turn event list (`client/output-schema.ts`).

use adam_protocol::message::{StreamEvent, StreamEventBody};
use serde::de::DeserializeOwned;

pub fn extract_completed_result<T: DeserializeOwned>(events: &[StreamEvent]) -> Option<T> {
    let mut result = None;
    for event in events {
        if let StreamEventBody::ResultCompleted(data) = &event.body {
            result = serde_json::from_value(data.result.clone()).ok();
        }
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    use adam_protocol::message::{EventMeta, ResultCompletedData};

    #[test]
    fn keeps_the_last_result_completed_event() {
        let meta = || {
            Some(EventMeta {
                at: "x".into(),
                id: None,
                delivery_ids: None,
            })
        };
        let events = vec![
            StreamEvent {
                body: StreamEventBody::ResultCompleted(ResultCompletedData {
                    result: serde_json::json!({"n": 1}),
                    sequence: 1,
                    step_index: 0,
                    turn_id: "t".into(),
                }),
                meta: meta(),
            },
            StreamEvent {
                body: StreamEventBody::ResultCompleted(ResultCompletedData {
                    result: serde_json::json!({"n": 2}),
                    sequence: 2,
                    step_index: 0,
                    turn_id: "t".into(),
                }),
                meta: meta(),
            },
        ];
        let result: Option<serde_json::Value> = extract_completed_result(&events);
        assert_eq!(result, Some(serde_json::json!({"n": 2})));
    }

    #[test]
    fn returns_none_without_a_result_completed_event() {
        let events: Vec<StreamEvent> = vec![];
        let result: Option<serde_json::Value> = extract_completed_result(&events);
        assert_eq!(result, None);
    }
}
