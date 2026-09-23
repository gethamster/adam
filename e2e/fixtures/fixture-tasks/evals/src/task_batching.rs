//! Full-cohort completion barrier driver: a Rust port of eve's
//! `e2e/fixtures/fixture-tasks/evals/batching.ts`.
//!
//! eve builds this as a closure-capturing object literal (`startBlockedFanout` returns an object
//! whose methods close over mutable local state). Rust has no closures-with-shared-mutable-state
//! this cheaply without `Rc<RefCell<_>>`, so this is instead a plain driver struct with `&mut
//! self` methods carrying the same fields the TS closures captured.

use std::collections::HashMap;

use adam_evals::expect::equals;
use adam_evals::{EvalAbort, EvalAssertions, EvalContext, EvalSession, EvalTurn};
use adam_protocol::JsonValue;
use adam_protocol::input::InputRequest;
use adam_protocol::message::{StreamEvent, StreamEventBody};
use bytes::Bytes;

use crate::task_shared::{require_session_stream_index, task_receipts, wait_for_child_result};

/// One released fanout child (`children` entries in `startBlockedFanout`).
#[derive(Clone, Debug)]
pub struct FanoutChild {
    pub marker: String,
    pub task_id: String,
    pub session_id: String,
    pub turn_id: String,
}

/// Driver returned by [`start_blocked_fanout`] (`ReturnType<typeof startBlockedFanout>`).
pub struct FanoutDriver {
    /// Kept for parity with eve's returned driver object; no ported eval reads it yet.
    #[allow(dead_code)]
    pub started: EvalTurn,
    pub task_ids: Vec<String>,
    pub completed_children: Vec<EvalTurn>,
    pub parent_turns: Vec<EvalTurn>,
    pub completion_turns: Vec<EvalTurn>,
    session: EvalSession,
    session_id: String,
    count: usize,
    requests: HashMap<String, InputRequest>,
    remaining: Vec<FanoutChild>,
}

/// Release children independently of parent wakes, retaining the entire parent stream suffix.
pub async fn start_blocked_fanout(
    t: &EvalContext,
    count: usize,
) -> Result<FanoutDriver, EvalAbort> {
    let started = crate::task_shared::send_cohort(t, "TASK-BATCHING-BENCHMARK").await?;
    let session_id = started.session_id.clone();
    let mut session = started.session.clone();
    started
        .expect_ok()
        .map_err(|error| EvalAbort::failed(error.to_string()))?;
    started.no_failed_actions();
    started.message_includes("TASK-FANOUT-STARTED");
    started.called_subagent(
        "fanout-worker",
        adam_evals::r#match::SubagentCallMatchOptions {
            status: Some(adam_evals::types::SubagentStatus::Working),
            count: Some(count.into()),
            ..Default::default()
        },
    );
    let receipts = task_receipts(&started.events);
    let task_ids: Vec<String> = receipts.iter().map(|r| r.task_id.clone()).collect();
    let distinct: std::collections::HashSet<&String> = task_ids.iter().collect();
    t.require(
        adam::serde_json::json!({ "receipts": task_ids.len(), "distinct": distinct.len() }),
        equals(adam::serde_json::json!({ "receipts": count, "distinct": count })),
    )
    .await?;

    let mut setup_events: Vec<StreamEvent> = Vec::new();
    let mut requests: HashMap<String, InputRequest> = HashMap::new();
    collect_requests(&started, &mut setup_events, &mut requests)?;

    let mut cursor = session.clone();
    while requests.len() < count {
        let start_index = require_session_stream_index(&cursor, "Cohort parent")?;
        let live = t.target().watch_turn(&session_id, Some(start_index))?;
        let turn = live.result().await?;
        cursor = live.session().clone();
        let turn = turn
            .expect_ok()
            .map_err(|error| EvalAbort::failed(error.to_string()))?
            .clone();
        collect_requests(&turn, &mut setup_events, &mut requests)?;
    }
    session = cursor;

    let children: Vec<FanoutChild> = setup_events
        .iter()
        .filter_map(|event| {
            let StreamEventBody::SubagentCalled(called) = &event.body else {
                return None;
            };
            let action = setup_events.iter().find_map(|entry| {
                let StreamEventBody::ActionsRequested(data) = &entry.body else {
                    return None;
                };
                data.actions
                    .iter()
                    .find(|action| action.call_id() == called.call_id)
            })?;
            let marker = action
                .input()
                .get("message")
                .and_then(JsonValue::as_str)
                .and_then(extract_fanout_marker);
            let receipt = receipts.iter().find(|r| r.call_id == called.call_id);
            match (marker, receipt) {
                (Some(marker), Some(receipt)) => Some(FanoutChild {
                    marker,
                    task_id: receipt.task_id.clone(),
                    session_id: called.child_session_id.clone(),
                    turn_id: called.turn_id.clone(),
                }),
                _ => None,
            }
        })
        .collect();
    if children.len()
        != setup_events
            .iter()
            .filter(|e| matches!(e.body, StreamEventBody::SubagentCalled(_)))
            .count()
    {
        return Err(EvalAbort::failed(
            "Fanout child has no marked delegation and matching task receipt.",
        ));
    }

    let mut sessions: std::collections::HashSet<&String> =
        children.iter().map(|c| &c.session_id).collect();
    let mut creating_turns: std::collections::HashSet<&String> =
        children.iter().map(|c| &c.turn_id).collect();
    let mut expected_markers: Vec<String> =
        (1..=count).map(|i| format!("FANOUT-WORKER-{i}")).collect();
    expected_markers.sort();
    let mut actual_markers: Vec<String> = children.iter().map(|c| c.marker.clone()).collect();
    actual_markers.sort();
    let mut actual_tasks: Vec<String> = children.iter().map(|c| c.task_id.clone()).collect();
    actual_tasks.sort();
    let mut expected_tasks = task_ids.clone();
    expected_tasks.sort();
    t.require(
        adam::serde_json::json!({
            "children": children.len(),
            "sessions": sessions.len(),
            "tasks": actual_tasks,
            "markers": actual_markers,
            "creatingTurns": creating_turns.len(),
        }),
        equals(adam::serde_json::json!({
            "children": count,
            "sessions": count,
            "tasks": expected_tasks,
            "markers": expected_markers,
            "creatingTurns": 1,
        })),
    )
    .await?;
    sessions.clear();
    creating_turns.clear();

    let mut request_markers: Vec<String> = requests.keys().cloned().collect();
    request_markers.sort();
    let request_ids: std::collections::HashSet<&String> =
        requests.values().map(|r| &r.request_id).collect();
    let mut expected_request_markers: Vec<String> =
        children.iter().map(|c| c.marker.clone()).collect();
    expected_request_markers.sort();
    t.require(
        adam::serde_json::json!({ "markers": request_markers, "requestIds": request_ids.len() }),
        equals(
            adam::serde_json::json!({ "markers": expected_request_markers, "requestIds": count }),
        ),
    )
    .await?;

    Ok(FanoutDriver {
        started,
        task_ids,
        completed_children: Vec::new(),
        parent_turns: Vec::new(),
        completion_turns: Vec::new(),
        session,
        session_id,
        count,
        requests,
        remaining: children,
    })
}

impl FanoutDriver {
    /// respond() waits for a parent boundary that the cohort barrier deliberately withholds.
    pub async fn complete_next(
        &mut self,
        t: &EvalContext,
        batch_size: usize,
    ) -> Result<(), EvalAbort> {
        let batch: Vec<FanoutChild> = self
            .remaining
            .drain(..batch_size.min(self.remaining.len()))
            .collect();
        t.require(
            adam::serde_json::json!(batch.len()),
            equals(adam::serde_json::json!(batch_size)),
        )
        .await?;
        let input_responses: Vec<JsonValue> = batch
            .iter()
            .map(|child| {
                let request = self
                    .requests
                    .get(&child.marker)
                    .expect("collected during setup");
                adam::serde_json::json!({ "requestId": request.request_id, "optionId": "approve" })
            })
            .collect();
        self.post(
            t,
            adam::serde_json::json!({ "inputResponses": input_responses }),
        )
        .await?;
        for child in &batch {
            let result = wait_for_child_result(
                t,
                &child.session_id,
                &format!("FANOUT-COMPLETE:{}", child.marker),
            )
            .await?;
            self.completed_children.push(result);
        }
        if self.remaining.is_empty() {
            for _attempt in 0..(self.count + 3) {
                let turn = self.next_turn(t).await?;
                let observed = self.observe(turn);
                let ids = completed_task_ids(observed);
                if !ids.is_empty() {
                    let mut sorted = ids;
                    sorted.sort();
                    let mut expected = self.task_ids.clone();
                    expected.sort();
                    t.require(
                        adam::serde_json::json!(sorted),
                        equals(adam::serde_json::json!(expected)),
                    )
                    .await?;
                    return Ok(());
                }
                observed.not_event(adam_evals::r#match::EventMatch::new("step.started"));
            }
            return Err(EvalAbort::failed(
                "The settled cohort produced no completion report.",
            ));
        }
        Ok(())
    }

    pub async fn send(&mut self, t: &EvalContext, message: &str) -> Result<EvalTurn, EvalAbort> {
        self.post(
            t,
            adam::serde_json::json!({ "message": message, "turnPolicy": "queue" }),
        )
        .await?;
        for _attempt in 0..(self.count + 3) {
            let turn = self.next_turn(t).await?;
            let observed = self.observe(turn);
            t.require(
                adam::serde_json::json!(completed_task_ids(observed)),
                equals(adam::serde_json::json!(Vec::<String>::new())),
            )
            .await?;
            let received = observed.events.iter().any(|event| {
                matches!(&event.body, StreamEventBody::MessageReceived(data) if data.message == message)
            });
            if received {
                return Ok(observed.clone());
            }
            observed.not_event(adam_evals::r#match::EventMatch::new("step.started"));
        }
        Err(EvalAbort::failed(
            "The user message did not run while a sibling was blocked.",
        ))
    }

    fn observe(&mut self, turn: EvalTurn) -> &EvalTurn {
        self.parent_turns.push(turn);
        let turn_ref = self.parent_turns.last().expect("just pushed");
        if !completed_task_ids(turn_ref).is_empty() {
            self.completion_turns.push(turn_ref.clone());
        }
        self.parent_turns.last().expect("just pushed")
    }

    async fn next_turn(&mut self, t: &EvalContext) -> Result<EvalTurn, EvalAbort> {
        let start_index = require_session_stream_index(&self.session, "Cohort parent")?;
        let live = t.target().watch_turn(&self.session_id, Some(start_index))?;
        let turn = live.result().await?;
        self.session = live.session().clone();
        Ok(turn
            .expect_ok()
            .map_err(|error| EvalAbort::failed(error.to_string()))?
            .clone())
    }

    async fn post(&self, t: &EvalContext, body: JsonValue) -> Result<(), EvalAbort> {
        let bytes = Bytes::from(adam::serde_json::to_vec(&body).expect("serializable body"));
        let response = t
            .target()
            .fetch(
                &format!("/eve/v1/session/{}", urlencoding_session(&self.session_id)),
                adam_client::transport::Method::Post,
                Some(bytes),
            )
            .await?;
        t.require(
            adam::serde_json::json!(response.status),
            equals(adam::serde_json::json!(202)),
        )
        .await?;
        Ok(())
    }
}

fn collect_requests(
    turn: &EvalTurn,
    setup_events: &mut Vec<StreamEvent>,
    requests: &mut HashMap<String, InputRequest>,
) -> Result<(), EvalAbort> {
    setup_events.extend(turn.events.iter().cloned());
    for request in &turn.input_requests {
        if request.action.tool_name != "release" {
            continue;
        }
        let Some(marker) = request
            .action
            .input
            .get("marker")
            .and_then(JsonValue::as_str)
        else {
            continue;
        };
        if let Some(existing) = requests.get(marker)
            && existing.request_id != request.request_id
        {
            return Err(EvalAbort::failed(
                "Fanout release requests must have distinct child markers.",
            ));
        }
        requests.insert(marker.to_string(), request.clone());
    }
    Ok(())
}

fn extract_fanout_marker(message: &str) -> Option<String> {
    let prefix = "FANOUT-WORKER-";
    let start = message.find(prefix)?;
    let rest = &message[start + prefix.len()..];
    let digits: String = rest.chars().take_while(|c| c.is_ascii_digit()).collect();
    if digits.is_empty() {
        None
    } else {
        Some(format!("{prefix}{digits}"))
    }
}

fn urlencoding_session(session_id: &str) -> String {
    // Session ids are framework-generated opaque tokens (no reserved URL characters observed in
    // practice); percent-encode defensively without pulling in a URL-encoding dependency.
    session_id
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

/// The completed background-task ids a turn's `message.received` events announce.
pub fn completed_task_ids(turn: &EvalTurn) -> Vec<String> {
    turn.events
        .iter()
        .filter_map(|event| {
            let StreamEventBody::MessageReceived(data) = &event.body else {
                return None;
            };
            Some(extract_completed_task_ids(&data.message))
        })
        .flatten()
        .collect()
}

/// Extracts every `task_...` id off one `Background task <id> (...) is completed.` message
/// (shared with `task.parent.wake.emitted-ready.eval.rs`, which needs the same extraction over
/// a message it does not reach through a whole [`EvalTurn`]).
pub fn extract_completed_task_ids(message: &str) -> Vec<String> {
    let mut out = Vec::new();
    let prefix = "Background task ";
    let mut rest = message;
    while let Some(start) = rest.find(prefix) {
        let after = &rest[start + prefix.len()..];
        let Some(paren) = after.find(" (") else {
            break;
        };
        let candidate = &after[..paren];
        let after_paren = &after[paren..];
        if candidate.starts_with("task_")
            && candidate
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '_')
            && after_paren.contains(") is completed.")
        {
            out.push(candidate.to_string());
        }
        rest = after;
    }
    out
}

/// Batching metrics logged by each case (`completionMetrics`), unused by assertions but kept for
/// parity/log-output fidelity with eve.
pub fn completion_metrics(turns: &[EvalTurn]) -> adam::serde_json::Value {
    let events: Vec<&StreamEvent> = turns.iter().flat_map(|turn| turn.events.iter()).collect();
    let messages: Vec<&StreamEvent> = events
        .iter()
        .copied()
        .filter(|event| {
            matches!(&event.body, StreamEventBody::MessageCompleted(data) if data.finish_reason != adam_protocol::message::AssistantStepFinishReason::ToolCalls)
        })
        .collect();
    let model_steps = events
        .iter()
        .filter(|event| event.event_type() == "step.started")
        .count();
    let silent = messages
        .iter()
        .filter(|event| matches!(&event.body, StreamEventBody::MessageCompleted(data) if data.message.is_none()))
        .count();
    let visible = messages.len() - silent;
    let completions_per_turn: Vec<usize> = turns
        .iter()
        .map(|turn| completed_task_ids(turn).len())
        .collect();
    adam::serde_json::json!({
        "parentTurns": turns.len(),
        "modelSteps": model_steps,
        "silentMessages": silent,
        "visibleMessages": visible,
        "completionsPerTurn": completions_per_turn,
    })
}
