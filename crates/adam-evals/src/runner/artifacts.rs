//! Writes the `.adam/evals/<timestamp>/` run artifacts (`evals/runner/artifacts.ts`).

use std::path::{Path, PathBuf};

use adam_protocol::JsonValue;

use crate::types::{EvalResult, EvalRunSummary, json_map};

/// Resolves the artifact output directory for one `adam eval` run.
///
/// Layout: `.adam/evals/<timestamp>/` (eve writes under `.eve/`).
pub fn resolve_artifact_directory(app_root: &Path, now: chrono::DateTime<chrono::Utc>) -> PathBuf {
    let timestamp: String = now
        .to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
        .replace([':', '.'], "-")
        .chars()
        .take(19)
        .collect();
    app_root.join(".adam").join("evals").join(timestamp)
}

/// Writes all artifacts for a completed eval run: a run summary, a JSONL results index, and
/// per-eval detail/event files under `evals/`.
pub async fn write_artifacts(
    artifact_dir: &Path,
    summary: &EvalRunSummary,
) -> Result<(), std::io::Error> {
    let evals_dir = artifact_dir.join("evals");
    tokio::fs::create_dir_all(&evals_dir).await?;

    tokio::fs::write(
        artifact_dir.join("summary.json"),
        serde_json::to_string_pretty(&build_summary_artifact(summary))?,
    )
    .await?;

    let mut lines: Vec<String> = Vec::new();
    for result in &summary.results {
        lines.push(serde_json::to_string(&build_result_line(result))?);
    }
    tokio::fs::write(
        artifact_dir.join("results.jsonl"),
        format!("{}\n", lines.join("\n")),
    )
    .await?;

    for result in &summary.results {
        let slug = sanitize_artifact_path(&result.id);
        let detail_path = evals_dir.join(format!("{slug}.json"));
        if let Some(parent) = detail_path.parent() {
            tokio::fs::create_dir_all(parent).await?;
        }
        tokio::fs::write(
            &detail_path,
            serde_json::to_string_pretty(&build_eval_artifact(result))?,
        )
        .await?;

        let mut event_lines: Vec<String> = Vec::new();
        for event in &result.result.events {
            event_lines.push(serde_json::to_string(event)?);
        }
        tokio::fs::write(
            evals_dir.join(format!("{slug}.events.ndjson")),
            format!("{}\n", event_lines.join("\n")),
        )
        .await?;
    }
    Ok(())
}

fn assertions_value(result: &EvalResult) -> JsonValue {
    serde_json::to_value(&result.assertions).unwrap_or(JsonValue::Null)
}

fn optional_string(value: &Option<String>) -> JsonValue {
    match value {
        None => JsonValue::Null,
        Some(text) => JsonValue::String(text.clone()),
    }
}

fn target_value(summary: &EvalRunSummary) -> JsonValue {
    serde_json::to_value(&summary.target).unwrap_or(JsonValue::Null)
}

fn trace_contexts(result: &EvalResult) -> JsonValue {
    serde_json::to_value(&result.result.trace_contexts).unwrap_or(JsonValue::Null)
}

fn build_summary_artifact(summary: &EvalRunSummary) -> JsonValue {
    JsonValue::Object(json_map([
        ("target".into(), target_value(summary)),
        (
            "startedAt".into(),
            JsonValue::String(summary.started_at.clone()),
        ),
        (
            "completedAt".into(),
            JsonValue::String(summary.completed_at.clone()),
        ),
        ("passed".into(), JsonValue::from(summary.passed)),
        ("failed".into(), JsonValue::from(summary.failed)),
        ("scored".into(), JsonValue::from(summary.scored)),
        ("skipped".into(), JsonValue::from(summary.skipped)),
        ("errored".into(), JsonValue::from(summary.errored)),
        ("totalEvals".into(), JsonValue::from(summary.results.len())),
        (
            "evals".into(),
            JsonValue::Array(
                summary
                    .results
                    .iter()
                    .map(|result| {
                        JsonValue::Object(json_map([
                            ("id".into(), JsonValue::String(result.id.clone())),
                            (
                                "verdict".into(),
                                JsonValue::String(result.verdict.to_string()),
                            ),
                            (
                                "status".into(),
                                JsonValue::String(result.result.status.to_string()),
                            ),
                            ("assertions".into(), assertions_value(result)),
                            ("error".into(), optional_string(&result.error)),
                            ("skipReason".into(), optional_string(&result.skip_reason)),
                            ("traceContexts".into(), trace_contexts(result)),
                        ]))
                    })
                    .collect(),
            ),
        ),
    ]))
}

fn build_result_line(result: &EvalResult) -> JsonValue {
    JsonValue::Object(json_map([
        ("id".into(), JsonValue::String(result.id.clone())),
        (
            "verdict".into(),
            JsonValue::String(result.verdict.to_string()),
        ),
        (
            "status".into(),
            JsonValue::String(result.result.status.to_string()),
        ),
        ("output".into(), result.result.output.clone()),
        ("assertions".into(), assertions_value(result)),
        ("error".into(), optional_string(&result.error)),
        ("skipReason".into(), optional_string(&result.skip_reason)),
        ("traceContexts".into(), trace_contexts(result)),
    ]))
}

fn build_eval_artifact(result: &EvalResult) -> JsonValue {
    JsonValue::Object(json_map([
        ("id".into(), JsonValue::String(result.id.clone())),
        (
            "result".into(),
            JsonValue::Object(json_map([
                ("output".into(), result.result.output.clone()),
                (
                    "finalMessage".into(),
                    optional_string(&result.result.final_message),
                ),
                (
                    "sessionId".into(),
                    optional_string(&result.result.session_id),
                ),
                (
                    "status".into(),
                    JsonValue::String(result.result.status.to_string()),
                ),
                (
                    "logs".into(),
                    JsonValue::Array(
                        result
                            .result
                            .logs
                            .iter()
                            .map(|line| JsonValue::String(line.clone()))
                            .collect(),
                    ),
                ),
                (
                    "derived".into(),
                    serde_json::to_value(&result.result.derived).unwrap_or(JsonValue::Null),
                ),
                (
                    "runtimeIdentity".into(),
                    serde_json::to_value(&result.result.runtime_identity)
                        .unwrap_or(JsonValue::Null),
                ),
                (
                    "sessions".into(),
                    JsonValue::Array(
                        result
                            .result
                            .sessions
                            .iter()
                            .map(|session| {
                                JsonValue::Object(json_map([
                                    ("sessionId".into(), optional_string(&session.session_id)),
                                    ("primary".into(), JsonValue::Bool(session.primary)),
                                    (
                                        "derived".into(),
                                        serde_json::to_value(&session.derived)
                                            .unwrap_or(JsonValue::Null),
                                    ),
                                    (
                                        "traceContexts".into(),
                                        serde_json::to_value(&session.trace_contexts)
                                            .unwrap_or(JsonValue::Null),
                                    ),
                                    (
                                        "events".into(),
                                        serde_json::to_value(&session.events)
                                            .unwrap_or(JsonValue::Null),
                                    ),
                                ]))
                            })
                            .collect(),
                    ),
                ),
                ("traceContexts".into(), trace_contexts(result)),
            ])),
        ),
        (
            "verdict".into(),
            JsonValue::String(result.verdict.to_string()),
        ),
        ("assertions".into(), assertions_value(result)),
        ("error".into(), optional_string(&result.error)),
        ("skipReason".into(), optional_string(&result.skip_reason)),
    ]))
}

/// Eval ids contain `/` for directory nesting; keep that nesting in the artifact tree and
/// sanitize every other unsafe character per segment.
fn sanitize_artifact_path(id: &str) -> String {
    id.split('/')
        .map(|segment| {
            segment
                .chars()
                .map(|c| {
                    if c.is_ascii_alphanumeric() || c == '_' || c == '-' {
                        c
                    } else {
                        '_'
                    }
                })
                .collect::<String>()
        })
        .collect::<Vec<_>>()
        .join("/")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::conformance::testing::*;
    use crate::types::{EvalTaskResult, EvalVerdict, Target, TargetCapabilities, TargetKind};

    fn summary() -> EvalRunSummary {
        EvalRunSummary {
            target: Target {
                kind: TargetKind::Local,
                url: "http://eval.test".into(),
                capabilities: TargetCapabilities { dev_routes: true },
            },
            results: vec![EvalResult {
                id: "runtime/multi turn".into(),
                result: EvalTaskResult {
                    events: vec![turn_started(0), turn_completed(0)],
                    logs: vec!["hello".into()],
                    ..EvalTaskResult::default()
                },
                assertions: Vec::new(),
                verdict: EvalVerdict::Passed,
                error: None,
                skip_reason: None,
                started_at: "2026-01-01T00:00:00.000Z".into(),
                completed_at: "2026-01-01T00:00:01.000Z".into(),
            }],
            started_at: "2026-01-01T00:00:00.000Z".into(),
            completed_at: "2026-01-01T00:00:02.000Z".into(),
            passed: 1,
            failed: 0,
            scored: 0,
            skipped: 0,
            errored: 0,
        }
    }

    #[test]
    fn the_artifact_directory_is_timestamped_under_dot_adam() {
        let now = chrono::DateTime::parse_from_rfc3339("2026-03-04T05:06:07.890Z")
            .unwrap()
            .with_timezone(&chrono::Utc);
        let dir = resolve_artifact_directory(Path::new("/app"), now);
        assert_eq!(dir, PathBuf::from("/app/.adam/evals/2026-03-04T05-06-07"));
    }

    #[test]
    fn ids_keep_their_nesting_and_sanitize_each_segment() {
        assert_eq!(sanitize_artifact_path("a/b"), "a/b");
        assert_eq!(sanitize_artifact_path("a b/c:d"), "a_b/c_d");
        assert_eq!(sanitize_artifact_path("ok-id_1"), "ok-id_1");
    }

    #[tokio::test]
    async fn writes_the_summary_index_and_per_eval_files() {
        let dir = std::env::temp_dir().join(format!("adam-evals-artifacts-{}", std::process::id()));
        let _ = tokio::fs::remove_dir_all(&dir).await;
        write_artifacts(&dir, &summary()).await.unwrap();

        let summary_json: JsonValue = serde_json::from_str(
            &tokio::fs::read_to_string(dir.join("summary.json"))
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(summary_json["totalEvals"], serde_json::json!(1));
        assert_eq!(
            summary_json["evals"][0]["verdict"],
            serde_json::json!("passed")
        );

        let index = tokio::fs::read_to_string(dir.join("results.jsonl"))
            .await
            .unwrap();
        assert_eq!(index.lines().count(), 1);
        assert!(index.ends_with('\n'));

        let detail = tokio::fs::read_to_string(dir.join("evals/runtime/multi_turn.json"))
            .await
            .unwrap();
        assert!(detail.contains("\"logs\""));
        let events = tokio::fs::read_to_string(dir.join("evals/runtime/multi_turn.events.ndjson"))
            .await
            .unwrap();
        assert_eq!(events.lines().count(), 2);

        tokio::fs::remove_dir_all(&dir).await.unwrap();
    }
}
