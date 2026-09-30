//! Browser views omit redundant full Run copies while the operator evidence route stays complete.
use super::*;
pub(super) fn bounded_snapshot(mut value: Value) -> Value {
    if let Some(operations) = value.get_mut("operations").and_then(Value::as_array_mut) {
        let total = operations.len();
        let start = total.saturating_sub(16);
        let pending = operations
            .iter()
            .take(start)
            .filter(|op| {
                matches!(
                    op["state"].as_str(),
                    Some("pending" | "running" | "unknown")
                )
            })
            .cloned()
            .collect::<Vec<_>>();
        let mut selected = pending.into_iter().rev().take(4).collect::<Vec<_>>();
        selected.extend(operations.drain(start..));
        for op in &mut selected {
            let active = matches!(
                op["state"].as_str(),
                Some("pending" | "running" | "unknown")
            );
            let mut request = json!({});
            for field in [
                "idempotency_key",
                "commit_sha",
                "validation_id",
                "preview_id",
                "artifact_digest",
                "acceptance_idempotency_key",
                "expected_main_head",
                "target_commit_sha",
                "feedback_id",
            ] {
                if let Some(v) = op["request"].get(field) {
                    request[field] = v.clone();
                }
            }
            if active && let Some(v) = op["request"].get("message") {
                request["message"] = v.clone();
            }
            op["request"] = request;
            if op["kind"] == "feedback" && op["state"] == "succeeded" {
                op["result"] =
                    json!({"feedback_delivered":true,"feedback_id":op["request"]["feedback_id"]});
            }
        }
        value["operation_history_truncated"] = json!(total > selected.len());
        value["operations"] = json!(selected);
    }
    if let Some(feedback) = value
        .pointer_mut("/run/feedback")
        .and_then(Value::as_array_mut)
    {
        let total = feedback.len();
        feedback.drain(..total.saturating_sub(16));
        for item in feedback.iter_mut() {
            if let Some(body) = item.get("body").and_then(Value::as_str)
                && body.chars().count() > 256
            {
                item["body"] = json!(body.chars().take(256).collect::<String>());
                item["body_truncated"] = json!(true);
            }
        }
        value["feedback_history_truncated"] = json!(total > 16);
    }
    value
}
