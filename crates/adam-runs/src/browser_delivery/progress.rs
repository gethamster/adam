use super::*;

pub(super) fn safe_delivery_progress(summary: &Value) -> Value {
    let mut pipeline = summary
        .pointer("/run/preview_pipeline")
        .map(safe_pipeline)
        .unwrap_or(json!({"phase":"waiting_for_review","error":null}));
    let status = summary
        .get("status")
        .and_then(Value::as_str)
        .unwrap_or("unknown");
    let status = if matches!(
        status,
        "pending" | "running" | "succeeded" | "blocked" | "failed" | "cancelled" | "paused"
    ) {
        status
    } else {
        "unknown"
    };
    pipeline["task_status"] = json!(status);
    if matches!(status, "blocked" | "failed" | "cancelled" | "paused") {
        pipeline["phase"] = json!("held");
        pipeline["error"] = json!(match status {
            "blocked" =>
                "Delivery is blocked. Inspect provider capacity and the project-owned action required to continue.",
            "failed" =>
                "Delivery failed. Inspect the project-owned failure before retrying the same Run.",
            "paused" => "Delivery is paused. Resume the existing Run when its hold is resolved.",
            _ => "Delivery was cancelled. Review the existing Run before requesting more work.",
        });
    }
    pipeline
}
pub(super) fn safe_pipeline(value: &Value) -> Value {
    let phase = value.get("phase").and_then(Value::as_str).unwrap_or("held");
    let phase = if matches!(
        phase,
        "waiting_for_review"
            | "queued"
            | "preparing"
            | "validating"
            | "publishing"
            | "checkpointing"
            | "publishing_branch"
            | "succeeded"
            | "held"
            | "superseded"
    ) {
        phase
    } else {
        "held"
    };
    let error = value.get("error").and_then(Value::as_str).map(|error| {
        if error.contains("admission") || error.contains("capacity") {
            "Artifact publication is waiting for available capacity."
        } else if error.contains("review") || error.contains("validation") {
            "Preview validation is held. Review the failing checks."
        } else if error.contains("interrupted") || error.contains("stopped") {
            "Preview publication was interrupted. Reconcile the existing operation before retrying."
        } else {
            "Automatic preview is held. Inspect the private controller diagnostics."
        }
    });
    let mut safe = json!({"phase":phase,"error":error});
    for field in [
        "commit_sha",
        "tree_sha",
        "recipe_hash",
        "review_step_id",
        "review_attempt_id",
    ] {
        if let Some(v) = value.get(field).and_then(Value::as_str).filter(|v| key(v)) {
            safe[field] = json!(v)
        }
    }
    if let Some(v) = value
        .get("generation")
        .and_then(Value::as_str)
        .filter(|v| key(v))
    {
        safe["policy_generation"] = json!(v)
    }
    if let Some(v) = value
        .pointer("/checkpoint/validation_id")
        .and_then(Value::as_str)
        .filter(|v| key(v))
    {
        safe["validation_id"] = json!(v)
    }
    safe
}
pub(super) fn display_name(repo: &str) -> String {
    let name = std::path::Path::new(repo)
        .file_name()
        .and_then(|v| v.to_str())
        .unwrap_or("Project");
    name.split(['-', '_'])
        .filter(|v| !v.is_empty())
        .map(|word| {
            let mut chars = word.chars();
            match chars.next() {
                Some(c) => format!("{}{}", c.to_uppercase(), chars.as_str()),
                None => String::new(),
            }
        })
        .collect::<Vec<_>>()
        .join(" ")
}
