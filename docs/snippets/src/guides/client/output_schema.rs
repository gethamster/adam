//! Snippets for `docs/guides/client/output-schema.md`.

use adam_protocol::JsonObject;
use adam_protocol::message::{EventMeta, ResultCompletedData, StreamEvent, StreamEventBody};
use schemars::JsonSchema;
use serde::Deserialize;

/// The structured result a turn is asked to produce.
#[derive(Debug, Deserialize, JsonSchema)]
pub struct Summary {
    pub title: String,
    pub count: i64,
}

/// `schemars` derives the JSON Schema the same way a tool's `Input`/`Output` does; pass it as
/// `SendTurnOptions.output_schema` (a `JsonObject`) rather than a generic type parameter on
/// `send()`/`create()` the way eve's client does — adam's `result::<T>()` deserializes the
/// finalized payload into `T` after the fact, independent of what schema was requested.
pub fn summary_output_schema() -> JsonObject {
    let schema = schemars::schema_for!(Summary);
    serde_json::to_value(schema)
        .expect("schema serializes")
        .as_object()
        .cloned()
        .expect("object schema")
}

/// `adam_client::output_schema::extract_completed_result` pulls the most recent `result.completed`
/// payload out of a consumed event list — what `response.result::<T>()` uses internally. If more
/// than one `result.completed` appears, the most recent one wins.
pub fn extract_summary(events: &[StreamEvent]) -> Option<Summary> {
    adam_client::output_schema::extract_completed_result(events)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn result_completed_event(n: i64) -> StreamEvent {
        StreamEvent {
            body: StreamEventBody::ResultCompleted(ResultCompletedData {
                result: serde_json::json!({ "title": "Q3 report", "count": n }),
                sequence: n as u64,
                step_index: 0,
                turn_id: "t1".to_string(),
            }),
            meta: Some(EventMeta {
                at: "x".into(),
                id: None,
                delivery_ids: None,
            }),
        }
    }

    #[test]
    fn schema_has_the_expected_shape() {
        let schema = summary_output_schema();
        assert_eq!(schema.get("type").and_then(|v| v.as_str()), Some("object"));
    }

    #[test]
    fn extracts_the_last_result_completed_event() {
        let events = vec![result_completed_event(1), result_completed_event(2)];
        let summary = extract_summary(&events).unwrap();
        assert_eq!(summary.count, 2);
    }

    #[test]
    fn returns_none_without_a_result_completed_event() {
        assert!(extract_summary(&[]).is_none());
    }
}
