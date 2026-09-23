//! Lifecycle ordering driver: a Rust port of eve's
//! `e2e/fixtures/fixture-tasks/evals/lifecycle.ts`, talking to the fixture-only
//! `/eve/v1/task-lifecycle/:sessionId/:action` channel route
//! (`e2e/fixtures/fixture-tasks/agent/channels/lifecycle.rs`) over HTTP, exactly as eve's eval
//! does against its route. See that route's module doc, and
//! `e2e/fixtures/fixture-tasks/src/support/lifecycle.rs`'s module doc, for the precise gap
//! against eve's durable `lifecycleGate`/run-stream primitive this drives instead.

use std::collections::HashMap;

use adam_evals::expect::equals;
use adam_evals::{EvalAbort, EvalContext, EvalTurn};
use adam_protocol::JsonValue;
use adam_protocol::message::StreamEventBody;
use bytes::Bytes;
use serde::{Deserialize, Serialize};

use crate::task_batching::completed_task_ids;
use crate::task_shared::require_session_stream_index;

/// Wire shape of `agent/lib/lifecycle-control.ts`'s `LifecycleControlEvent`, as returned by the
/// fixture's `/eve/v1/task-lifecycle/:sessionId/next` route.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct LifecycleControlEvent {
    pub kind: String,
    pub marker: String,
    pub run_id: String,
    pub session_id: String,
    pub turn_id: String,
    #[serde(default)]
    pub token: Option<String>,
}

pub struct LifecycleDriver<'a> {
    t: &'a EvalContext,
    key: String,
    index: u64,
    pub controls: Vec<LifecycleControlEvent>,
    pub turns: Vec<EvalTurn>,
    stream_index: i64,
    session_id: String,
    pub task_ids: HashMap<String, String>,
}

pub fn lifecycle_driver<'a>(t: &'a EvalContext, key: &str) -> LifecycleDriver<'a> {
    LifecycleDriver {
        t,
        key: key.to_string(),
        index: 0,
        controls: Vec::new(),
        turns: Vec::new(),
        stream_index: 0,
        session_id: String::new(),
        task_ids: HashMap::new(),
    }
}

impl<'a> LifecycleDriver<'a> {
    async fn post_raw(
        &self,
        action: &str,
        mut body: serde_json::Map<String, JsonValue>,
    ) -> Result<JsonValue, EvalAbort> {
        body.insert("key".to_string(), JsonValue::String(self.key.clone()));
        let bytes = Bytes::from(serde_json::to_vec(&body).expect("serializable body"));
        let response = self
            .t
            .target()
            .fetch(
                &format!(
                    "/eve/v1/task-lifecycle/{}/{}",
                    percent_encode(&self.session_id),
                    action
                ),
                adam_client::transport::Method::Post,
                Some(bytes),
            )
            .await?;
        let status = response.status;
        let text = response.text().await.unwrap_or_default();
        self.t
            .require(JsonValue::from(status), equals(JsonValue::from(200)))
            .await?;
        serde_json::from_str(&text)
            .map_err(|error| EvalAbort::failed(format!("invalid task-lifecycle response: {error}")))
    }

    async fn post<T: for<'de> Deserialize<'de>>(
        &self,
        action: &str,
        body: serde_json::Map<String, JsonValue>,
    ) -> Result<T, EvalAbort> {
        let value = self.post_raw(action, body).await?;
        serde_json::from_value(value)
            .map_err(|error| EvalAbort::failed(format!("invalid task-lifecycle response: {error}")))
    }

    fn record(&mut self, turn: EvalTurn) -> EvalTurn {
        for call in &turn.tool_calls {
            if call.name != "lifecycle_task" {
                continue;
            }
            let Some(marker) = call.input.get("marker").and_then(JsonValue::as_str) else {
                continue;
            };
            let Some(task_id) = call
                .output
                .as_ref()
                .and_then(JsonValue::as_object)
                .and_then(|o| o.get("taskId"))
                .and_then(JsonValue::as_str)
            else {
                continue;
            };
            self.task_ids
                .insert(marker.to_string(), task_id.to_string());
        }
        self.turns.push(turn.clone());
        turn
    }

    pub async fn start(&mut self, message: &str) -> Result<EvalTurn, EvalAbort> {
        let turn = self
            .t
            .send(
                adam_protocol::UserContent::Text(message.to_string()),
                crate::task_shared::cohort_options(),
            )
            .await?
            .expect_ok()
            .map_err(|error| EvalAbort::failed(error.to_string()))?
            .clone();
        self.session_id = turn.session_id.clone();
        self.stream_index = require_session_stream_index(&turn.session, "Lifecycle setup")?;
        Ok(self.record(turn))
    }

    pub async fn next_turn(&mut self) -> Result<EvalTurn, EvalAbort> {
        let live = self
            .t
            .target()
            .watch_turn(&self.session_id, Some(self.stream_index))?;
        let turn = live
            .result()
            .await?
            .expect_ok()
            .map_err(|error| EvalAbort::failed(error.to_string()))?
            .clone();
        self.stream_index = require_session_stream_index(live.session(), "Lifecycle parent")?;
        Ok(self.record(turn))
    }

    pub async fn gate(&mut self, marker: &str) -> Result<LifecycleControlEvent, EvalAbort> {
        for _attempt in 0..8 {
            if let Some(found) = self
                .controls
                .iter()
                .find(|event| event.kind == "gate" && event.marker == marker)
            {
                return Ok(found.clone());
            }
            let index = self.index;
            self.index += 1;
            let mut body = serde_json::Map::new();
            body.insert("index".to_string(), JsonValue::from(index));
            let event: LifecycleControlEvent = self.post("next", body).await?;
            self.controls.push(event);
        }
        Err(EvalAbort::failed(format!(
            "No {marker} lifecycle gate acknowledgment."
        )))
    }

    pub async fn release(&self, gate: &LifecycleControlEvent) -> Result<(), EvalAbort> {
        let Some(token) = &gate.token else {
            return Err(EvalAbort::failed("Missing fixture gate token."));
        };
        let mut body = serde_json::Map::new();
        body.insert("token".to_string(), JsonValue::String(token.clone()));
        let value = self.post_raw("release", body).await?;
        self.t
            .require(value, equals(serde_json::json!({ "released": true })))
            .await?;
        Ok(())
    }

    pub async fn settled(&self, marker: &str, agent: bool) -> Result<(), EvalAbort> {
        let mut body = serde_json::Map::new();
        body.insert("marker".to_string(), JsonValue::String(marker.to_string()));
        let value = self.post_raw("settled", body).await?;
        self.t
            .require(
                value,
                equals(serde_json::json!({
                    "marker": marker,
                    "status": "completed",
                    "notificationCount": if agent { 3 } else { 1 },
                })),
            )
            .await?;
        Ok(())
    }

    pub async fn active(&self, gate: &LifecycleControlEvent) -> Result<(), EvalAbort> {
        let mut body = serde_json::Map::new();
        body.insert(
            "token".to_string(),
            gate.token
                .clone()
                .map(JsonValue::String)
                .unwrap_or(JsonValue::Null),
        );
        let value = self.post_raw("active", body).await?;
        self.t
            .require(value, equals(serde_json::json!({ "status": "running" })))
            .await?;
        Ok(())
    }

    /// Uses the same FIFO session inbox as task wakes, never a private turn/gate hook. Omits
    /// `tasks`: cancellation must not retire either background task's ownership.
    pub async fn cancel_held_turn(&self, parent: &LifecycleControlEvent) -> Result<(), EvalAbort> {
        if parent.kind != "gate"
            || parent.marker != "parent"
            || parent.session_id != self.session_id
        {
            return Err(EvalAbort::failed(
                "Cancellation must address this session's acknowledged parent gate.",
            ));
        }
        let body = serde_json::json!({ "turnId": parent.turn_id });
        let bytes = Bytes::from(serde_json::to_vec(&body).expect("serializable body"));
        let response = self
            .t
            .target()
            .fetch(
                &format!(
                    "/eve/v1/session/{}/cancel",
                    percent_encode(&self.session_id)
                ),
                adam_client::transport::Method::Post,
                Some(bytes),
            )
            .await?;
        let status = response.status;
        let text = response.text().await.unwrap_or_default();
        self.t
            .require(JsonValue::from(status), equals(JsonValue::from(202)))
            .await?;
        let value: JsonValue = serde_json::from_str(&text)
            .map_err(|error| EvalAbort::failed(format!("invalid cancel response: {error}")))?;
        self.t
            .require(
                value,
                equals(serde_json::json!({
                    "ok": true,
                    "status": "accepted",
                    "sessionId": self.session_id,
                })),
            )
            .await?;
        Ok(())
    }

    pub async fn parent_gate_cancelled(
        &mut self,
        parent: &LifecycleControlEvent,
    ) -> Result<(), EvalAbort> {
        for _attempt in 0..8 {
            if let Some(acknowledgement) = self
                .controls
                .iter()
                .find(|event| event.kind == "gate-cancelled" && event.marker == "parent")
                .cloned()
            {
                self.t
                    .require(
                        serde_json::to_value(&acknowledgement).expect("serializable"),
                        equals(serde_json::json!({
                            "kind": "gate-cancelled",
                            "marker": "parent",
                            "runId": parent.run_id,
                            "sessionId": parent.session_id,
                            "turnId": parent.turn_id,
                        })),
                    )
                    .await?;
                return Ok(());
            }
            let index = self.index;
            self.index += 1;
            let mut body = serde_json::Map::new();
            body.insert("index".to_string(), JsonValue::from(index));
            let event: LifecycleControlEvent = self.post("next", body).await?;
            self.controls.push(event);
        }
        Err(EvalAbort::failed(
            "The cancelled parent gate did not acknowledge hook disposal.",
        ))
    }

    pub async fn enqueue(&self, message: &str) -> Result<(), EvalAbort> {
        let body = serde_json::json!({ "message": message, "turnPolicy": "queue" });
        let bytes = Bytes::from(serde_json::to_vec(&body).expect("serializable body"));
        let response = self
            .t
            .target()
            .fetch(
                &format!("/eve/v1/session/{}", percent_encode(&self.session_id)),
                adam_client::transport::Method::Post,
                Some(bytes),
            )
            .await?;
        self.t
            .require(
                JsonValue::from(response.status),
                equals(JsonValue::from(202)),
            )
            .await?;
        Ok(())
    }

    pub async fn through(
        &mut self,
        message: &str,
        allow_completions: bool,
    ) -> Result<EvalTurn, EvalAbort> {
        for _attempt in 0..8 {
            let turn = self.next_turn().await?;
            if !allow_completions {
                self.t
                    .require(
                        serde_json::json!(completed_task_ids(&turn)),
                        equals(serde_json::json!(Vec::<String>::new())),
                    )
                    .await?;
            }
            let matched = turn.events.iter().any(|event| {
                matches!(&event.body, StreamEventBody::MessageReceived(data) if data.message == message)
            });
            if matched {
                return Ok(turn);
            }
        }
        Err(EvalAbort::failed(
            "Lifecycle checkpoint message was not acknowledged.",
        ))
    }

    pub async fn report(&mut self) -> Result<EvalTurn, EvalAbort> {
        for _attempt in 0..8 {
            let turn = self.next_turn().await?;
            if !completed_task_ids(&turn).is_empty() {
                return Ok(turn);
            }
        }
        Err(EvalAbort::failed(
            "Lifecycle cohort did not deliver a completion report.",
        ))
    }
}

/// `assertLifecycleUnion`.
pub fn assert_lifecycle_union(t: &EvalContext, driver: &LifecycleDriver<'_>) {
    let completions: Vec<&EvalTurn> = driver
        .turns
        .iter()
        .filter(|turn| !completed_task_ids(turn).is_empty())
        .collect();
    let mut expected: Vec<String> = driver.task_ids.values().cloned().collect();
    expected.sort();

    let launch_count = driver
        .turns
        .iter()
        .flat_map(|turn| turn.tool_calls.iter())
        .filter(|call| call.name == "lifecycle_task")
        .count();
    t.check(JsonValue::from(launch_count), equals(JsonValue::from(2)))
        .label("exactly two background launches, without replacement or duplicate tasks");

    let completion_sets: Vec<Vec<String>> = completions
        .iter()
        .map(|turn| {
            let mut ids = completed_task_ids(turn);
            ids.sort();
            ids
        })
        .collect();
    t.check(
        serde_json::json!(completion_sets),
        equals(serde_json::json!([expected])),
    )
    .label("one completion turn containing exactly the union of both launch receipts");

    let step_started = completions
        .iter()
        .flat_map(|turn| turn.events.iter())
        .filter(|event| event.event_type() == "step.started")
        .count();
    t.check(JsonValue::from(step_started), equals(JsonValue::from(1)))
        .label("no extra completion-driven model steps");

    let messages: Vec<&adam_protocol::message::StreamEvent> = completions
        .iter()
        .flat_map(|turn| turn.events.iter())
        .filter(|event| {
            matches!(&event.body, StreamEventBody::MessageCompleted(data) if data.message.is_some())
        })
        .collect();
    t.check(JsonValue::from(messages.len()), equals(JsonValue::from(1)))
        .label("exactly one visible final report");

    let Some(report) = completions.first().and_then(|turn| turn.message.clone()) else {
        // eve throws synchronously here; the caller observes this as a failed subsequent
        // assertion instead of a hard abort, since `assertLifecycleUnion` is `void`-returning
        // in eve and callers do not `await`/propagate an error from it either.
        t.check(
            JsonValue::Null,
            equals(JsonValue::String("Missing union report.".into())),
        )
        .label("union report is present");
        return;
    };
    let parsed: Result<serde_json::Value, _> = serde_json::from_str(&report);
    let Ok(parsed) = parsed else {
        t.check(
            JsonValue::String(report),
            equals(JsonValue::String("<valid LIFECYCLE-REPORT JSON>".into())),
        )
        .label("union report parses as JSON");
        return;
    };
    let report_field = parsed.get("report").cloned().unwrap_or(JsonValue::Null);
    t.check(
        report_field,
        equals(JsonValue::String("LIFECYCLE-REPORT".into())),
    );
    let notifications = parsed
        .get("notifications")
        .and_then(JsonValue::as_array)
        .cloned()
        .unwrap_or_default();
    let joined = notifications
        .iter()
        .filter_map(JsonValue::as_str)
        .collect::<Vec<_>>()
        .join("\n");
    for marker in ["A", "B"] {
        let count = joined.split(&format!("LIFECYCLE:{marker}")).count() - 1;
        t.check(JsonValue::from(count), equals(JsonValue::from(1)))
            .label(&format!(
                "{marker} output appears exactly once in the final union"
            ));
    }
}

fn percent_encode(value: &str) -> String {
    value
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.' | '~') {
                c.to_string()
            } else {
                format!("%{:02X}", c as u32)
            }
        })
        .collect()
}
