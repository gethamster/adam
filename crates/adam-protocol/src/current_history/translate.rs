//! Historical event interpretation; all identities come from recorded events.

use super::interactions;
use super::state::{Family, HistoryState, Status};
use super::{fact, field, fields, str_field, string};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Clone, Debug, Default)]
pub(super) struct Translator {
    pub turn_id: Option<String>,
    follows: Option<String>,
    runs: BTreeMap<(String, String), String>,
    parts: BTreeMap<String, usize>,
    reply: Option<(String, Vec<String>)>,
    task_calls: BTreeSet<String>,
    pub approvals: BTreeMap<String, String>,
    pub interaction_calls: BTreeMap<String, String>,
    pub children: BTreeMap<String, String>,
    compaction: Option<String>,
    pending_history: Option<Vec<Value>>,
    starting_delivery: Option<String>,
}

impl Translator {
    pub fn facts_of(
        &mut self,
        name: &str,
        data: &Value,
        meta: &Value,
        position: u64,
        state: &HistoryState,
    ) -> Vec<Value> {
        let id = format!("v26_{position}");
        match name {
            "session.started" => vec![fact("session.started", session_started(data))],
            "turn.started" => self.start_turn(string(data, "turnId"), data, meta, &id, state),
            "history.imported" => {
                self.pending_history = data["messages"].as_array().map(|messages| {
                    messages
                        .iter()
                        .filter_map(|m| {
                            let role = string(m, "role")?;
                            if !matches!(role, "user" | "assistant") {
                                return None;
                            }
                            let text = string(m, "text")?;
                            Some(fields(
                                json!({"role":role,"text":text}),
                                [("id", str_field(m, "id"))],
                            ))
                        })
                        .collect()
                });
                Vec::new()
            }
            "message.received" => self.received(data, meta, &id, state),
            "step.started" => self.step_started(data, &id, state),
            "reasoning.completed" => self.content(
                data,
                "reasoning",
                "narration",
                str_field(data, "reasoning"),
                &id,
                state,
            ),
            "message.completed" => self.content(
                data,
                "text",
                if string(data, "finishReason") == Some("tool-calls") {
                    "narration"
                } else {
                    "reply"
                },
                str_field(data, "message"),
                &id,
                state,
            ),
            "result.completed" => {
                self.content(data, "result", "reply", field(data, "result"), &id, state)
            }
            "step.completed" => self.step_settled(data, "completed", state),
            "step.failed" => self.step_settled(data, "failed", state),
            "actions.requested" => self.actions_requested(data, state),
            "action.result" => self.action_result(data, state),
            "task.started" => self.task_started(data, state),
            "task.settled" => self.task_settled(data, state),
            "agent.started" => self.agent_started(data, state),
            "input.requested" => interactions::requested(self, data, state),
            "turn.waiting" => interactions::waiting(data, state),
            "input.resolved" => interactions::resolved(self, data, meta, &id, state),
            "authorization.required" => interactions::authorization_required(data, &id, state),
            "authorization.completed" => interactions::authorization_completed(data, state),
            "turn.completed" => self.end_turn(data, "completed", state),
            "turn.cancelled" => self.end_turn(data, "cancelled", state),
            "turn.failed" => self.end_turn(data, "failed", state),
            "context.cleared" => {
                self.follows = None;
                vec![
                    fact("context.started", json!({"changeId":id,"kind":"clear"})),
                    fact(
                        "context.settled",
                        json!({"changeId":id,"kind":"clear","outcome":"completed","selects":null}),
                    ),
                ]
            }
            "compaction.requested" => self.compaction_requested(data, &id, state),
            "compaction.completed" => self.compaction_settled("completed", state),
            "session.waiting" => self.compaction_settled("failed", state),
            "session.completed" => vec![fact("session.ended", json!({"outcome":"completed"}))],
            "session.failed" => session_failed(data, &id),
            _ => Vec::new(),
        }
    }
    fn start_turn(
        &mut self,
        turn: Option<&str>,
        recorded: &Value,
        meta: &Value,
        id: &str,
        state: &HistoryState,
    ) -> Vec<Value> {
        let Some(turn) = turn else { return Vec::new() };
        if state.introduced(Family::Turn, turn) {
            return Vec::new();
        }
        let delivery = self.unadmitted(meta, id, state);
        let mut facts = self.admit(&delivery, state);
        facts.push(fact(
            "turn.started",
            fields(
                json!({"turnId":turn,"cause":{"deliveryId":delivery},"follows":self.follows}),
                [("trace", trace(&recorded["trace"]))],
            ),
        ));
        self.turn_id = Some(turn.into());
        self.follows = Some(turn.into());
        self.reply = None;
        self.starting_delivery = Some(delivery);
        facts
    }
    fn received(
        &mut self,
        data: &Value,
        meta: &Value,
        id: &str,
        state: &HistoryState,
    ) -> Vec<Value> {
        let Some(turn) = string(data, "turnId") else {
            return Vec::new();
        };
        let mut facts = if state.introduced(Family::Turn, turn) {
            Vec::new()
        } else {
            self.start_turn(Some(turn), &Value::Null, meta, id, state)
        };
        let delivery = self
            .starting_delivery
            .take()
            .filter(|id| state.status(Family::Delivery, id, Status::Admitted))
            .unwrap_or_else(|| self.unadmitted(meta, id, state));
        if !facts.iter().any(|f| {
            string(f, "type") == Some("delivery.admitted")
                && string(&f["data"], "deliveryId") == Some(&delivery)
        }) {
            facts.extend(self.admit(&delivery, state));
        }
        let history = self
            .pending_history
            .take()
            .filter(|h| !h.is_empty())
            .map(|h| json!(h));
        facts.push(fact(
            "delivery.consumed",
            fields(
                json!({"deliveryId":delivery,"turnId":turn,"parts":user_parts(data)}),
                [("history", history)],
            ),
        ));
        facts
    }
    pub fn unadmitted(&self, meta: &Value, fallback: &str, state: &HistoryState) -> String {
        meta["deliveryIds"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .find(|id| {
                !state.introduced(Family::Delivery, id)
                    || state.status(Family::Delivery, id, Status::Admitted)
            })
            .unwrap_or(fallback)
            .into()
    }
    pub fn admit(&self, id: &str, state: &HistoryState) -> Vec<Value> {
        if state.introduced(Family::Delivery, id) {
            Vec::new()
        } else {
            vec![fact("delivery.admitted", json!({"deliveryId":id}))]
        }
    }
    fn run_key(data: &Value) -> Option<(String, String)> {
        // JS numeric step indexes compare by numeric value, including persisted 1.0 and 1.
        let number = data.get("stepIndex")?.as_f64()?;
        Some((string(data, "turnId")?.into(), number.to_string()))
    }
    fn run_of(&self, data: &Value) -> Option<String> {
        self.runs.get(&Self::run_key(data)?).cloned()
    }
    fn step_started(&mut self, data: &Value, id: &str, state: &HistoryState) -> Vec<Value> {
        let Some(turn) = string(data, "turnId") else {
            return Vec::new();
        };
        if !state.status(Family::Turn, turn, Status::Running) {
            return Vec::new();
        }
        let Some(key) = Self::run_key(data) else {
            return Vec::new();
        };
        if self.runs.contains_key(&key) {
            return Vec::new();
        }
        self.runs.insert(key, id.into());
        vec![
            fact(
                "model.requested",
                json!({"owner":{"turnId":turn},"runId":id}),
            ),
            fact(
                "model.started",
                json!({"attempt":0,"modelId":string(data,"modelId").unwrap_or("unknown"),"runId":id}),
            ),
        ]
    }
    fn content(
        &mut self,
        data: &Value,
        kind: &str,
        phase: &str,
        value: Option<Value>,
        id: &str,
        state: &HistoryState,
    ) -> Vec<Value> {
        let Some(value) = value else {
            return Vec::new();
        };
        let mut facts = if self.run_of(data).is_none() {
            self.step_started(data, id, state)
        } else {
            Vec::new()
        };
        let Some(run) = self.run_of(data) else {
            return Vec::new();
        };
        if !state.open(Family::Run, &run) && facts.is_empty() {
            return Vec::new();
        }
        let count = self.parts.entry(run.clone()).or_default();
        let part = format!("{run}.{count}");
        *count += 1;
        if phase == "reply" {
            if self.reply.as_ref().is_none_or(|(r, _)| r != &run) {
                self.reply = Some((run.clone(), Vec::new()));
            }
            self.reply
                .as_mut()
                .expect("reply initialized")
                .1
                .push(part.clone());
        }
        facts.push(fact(
            "content.completed",
            json!({"kind":kind,"partId":part,"phase":phase,"runId":run,"value":value}),
        ));
        facts
    }
    fn step_settled(&self, data: &Value, outcome: &str, state: &HistoryState) -> Vec<Value> {
        let Some(run) = self.run_of(data) else {
            return Vec::new();
        };
        if !state.open(Family::Run, &run) {
            return Vec::new();
        }
        let mut facts = vec![fact(
            "model.settled",
            fields(
                json!({"runId":run,"outcome":outcome}),
                [
                    ("error", (outcome == "failed").then(|| error_of(data))),
                    ("finishReason", str_field(data, "finishReason")),
                ],
            ),
        )];
        if data["usage"].is_object() {
            let usage = &data["usage"];
            let mut totals = json!({});
            for key in [
                "cacheReadTokens",
                "cacheWriteTokens",
                "inputTokens",
                "outputTokens",
            ] {
                totals[key] = usage
                    .get(key)
                    .filter(|v| v.is_number())
                    .cloned()
                    .unwrap_or(json!(0));
            }
            if usage["costUsd"].is_number() {
                totals["costUsd"] = usage["costUsd"].clone();
            }
            facts.push(fact(
                "usage.recorded",
                json!({"kind":"model","owner":{"runId":run},"usage":totals}),
            ));
        }
        facts
    }
    fn actions_requested(&self, data: &Value, state: &HistoryState) -> Vec<Value> {
        let Some(run) = self.run_of(data) else {
            return Vec::new();
        };
        let Some(actions) = data["actions"].as_array() else {
            return Vec::new();
        };
        actions
            .iter()
            .filter_map(|action| {
                let call = string(action, "callId")?;
                if state.introduced(Family::Call, call) {
                    return None;
                }
                let capability = capability(action, string(&data["presentation"][call], "label"));
                Some(fact(
                    "call.requested",
                    fields(
                        json!({"callId":call,"capability":capability,"owner":{"runId":run}}),
                        [("input", field(action, "input"))],
                    ),
                ))
            })
            .collect()
    }
    fn start_call(&self, call: &str, task: Option<&str>, state: &HistoryState) -> Vec<Value> {
        if !state.status(Family::Call, call, Status::Requested) {
            return Vec::new();
        }
        vec![fact(
            "call.started",
            fields(
                json!({"callId":call}),
                [
                    ("taskId", task.map(|id| json!(id))),
                    (
                        "clearedBy",
                        self.approvals
                            .get(call)
                            .map(|id| json!({"interactionId":id})),
                    ),
                ],
            ),
        )]
    }
    fn action_result(&self, data: &Value, state: &HistoryState) -> Vec<Value> {
        let result = &data["result"];
        let Some(call) = string(result, "callId") else {
            return Vec::new();
        };
        if !state.open(Family::Call, call) || self.task_calls.contains(call) {
            return Vec::new();
        }
        let error = data["error"].is_object().then(|| error_of(&data["error"]));
        if string(data, "status") == Some("rejected") {
            return vec![fact(
                "call.settled",
                fields(
                    json!({"callId":call,"outcome":"rejected"}),
                    [
                        (
                            "cause",
                            self.approvals
                                .get(call)
                                .map(|id| json!({"interactionId":id})),
                        ),
                        ("error", error),
                        ("output", field(result, "output")),
                    ],
                ),
            )];
        }
        let outcome = if string(data, "status") == Some("failed") {
            "failed"
        } else {
            "completed"
        };
        let mut facts = self.start_call(call, None, state);
        facts.push(fact(
            "call.settled",
            fields(
                json!({"callId":call,"outcome":outcome}),
                [
                    ("error", if outcome == "failed" { error } else { None }),
                    ("output", field(result, "output")),
                ],
            ),
        ));
        facts
    }
    fn task_started(&mut self, data: &Value, state: &HistoryState) -> Vec<Value> {
        let (Some(task), Some(call)) = (string(data, "taskId"), string(data, "callId")) else {
            return Vec::new();
        };
        let Some(row) = state.row(Family::Call, call) else {
            return Vec::new();
        };
        self.task_calls.insert(call.into());
        let mut facts = Vec::new();
        if !state.introduced(Family::Task, task) {
            facts.push(fact("task.started",json!({"kind":string(data,"kind").unwrap_or("tool"),"name":string(data,"name").or(row.capability_name.as_deref()).unwrap_or("tool"),"startedBy":{"callId":call},"taskId":task})));
        }
        facts.extend(self.start_call(call, Some(task), state));
        facts
    }
    fn task_settled(&self, data: &Value, state: &HistoryState) -> Vec<Value> {
        let Some(call) = string(data, "callId") else {
            return Vec::new();
        };
        if !state.open(Family::Call, call) {
            return Vec::new();
        }
        let mut facts = self.start_call(call, string(data, "taskId"), state);
        let outcome = match string(data, "status") {
            Some("completed") => "completed",
            Some("failed") => "failed",
            _ => "interrupted",
        };
        facts.push(fact(
            "call.settled",
            fields(
                json!({"callId":call,"outcome":outcome}),
                [
                    (
                        "error",
                        string(&data["error"], "message")
                            .map(|message| json!({"code":"task_failed","message":message})),
                    ),
                    ("output", field(data, "output")),
                    (
                        "reason",
                        string(&data["cancel"], "reason").map(|r| json!(r.replace('_', "-"))),
                    ),
                ],
            ),
        ));
        facts
    }
    fn agent_started(&mut self, data: &Value, state: &HistoryState) -> Vec<Value> {
        let (Some(session), Some(call)) = (string(data, "sessionId"), string(data, "callId"))
        else {
            return Vec::new();
        };
        let Some(row) = state.row(Family::Call, call) else {
            return Vec::new();
        };
        self.children.insert(format!("call:{call}"), session.into());
        if let Some(task) = string(data, "taskId") {
            self.children.insert(format!("task:{task}"), session.into());
        }
        if state.introduced(Family::Child, session) {
            return Vec::new();
        }
        vec![fact(
            "child.opened",
            json!({"name":string(data,"name").or(row.capability_name.as_deref()).unwrap_or("agent"),"owner":{"callId":call},"sessionId":session,"stream":string(data,"streamPath").map(str::to_owned).unwrap_or_else(||format!("/eve/v1/session/{session}/stream"))}),
        )]
    }
    fn end_turn(&mut self, data: &Value, outcome: &str, state: &HistoryState) -> Vec<Value> {
        let Some(turn) = string(data, "turnId") else {
            return Vec::new();
        };
        if !state.status(Family::Turn, turn, Status::Running) {
            return Vec::new();
        }
        let reply = if outcome == "completed" {
            self.reply
                .take()
                .map(|(_, parts)| parts)
                .filter(|p| !p.is_empty())
                .map(|p| json!(p))
        } else {
            None
        };
        self.turn_id = None;
        self.reply = None;
        vec![fact(
            "turn.settled",
            fields(
                json!({"turnId":turn,"outcome":outcome}),
                [
                    ("reply", reply),
                    ("error", (outcome == "failed").then(|| error_of(data))),
                ],
            ),
        )]
    }
    fn compaction_requested(&mut self, data: &Value, id: &str, state: &HistoryState) -> Vec<Value> {
        if self.compaction.is_some() {
            return Vec::new();
        }
        self.compaction = Some(id.into());
        vec![fact(
            "context.started",
            fields(
                json!({"changeId":id,"kind":"compaction"}),
                [
                    (
                        "turnId",
                        string(data, "turnId")
                            .filter(|turn| state.status(Family::Turn, turn, Status::Running))
                            .map(|turn| json!(turn)),
                    ),
                    (
                        "trigger",
                        data.get("usageInputTokens")
                            .filter(|n| n.is_number())
                            .map(|n| json!({"inputTokens":n})),
                    ),
                ],
            ),
        )]
    }
    fn compaction_settled(&mut self, outcome: &str, state: &HistoryState) -> Vec<Value> {
        let Some(id) = self.compaction.take() else {
            return Vec::new();
        };
        if !state.status(Family::Change, &id, Status::Running) {
            return Vec::new();
        }
        vec![fact("context.settled",fields(json!({"changeId":id,"kind":"compaction","outcome":outcome}),[("error",(outcome=="failed").then(||json!({"code":"COMPACTION_FAILED","message":"The compaction did not complete."})))]))]
    }
}

fn trace(value: &Value) -> Option<Value> {
    let span = string(value, "spanId")?;
    let trace = string(value, "traceId")?;
    let flags = value.get("traceFlags")?;
    let number = flags.as_f64()?;
    if number.fract() != 0.0 {
        return None;
    }
    Some(json!({"spanId":span,"traceId":trace,"traceFlags":flags}))
}
fn session_started(data: &Value) -> Value {
    let parent = string(&data["invocation"], "parentSessionId")
        .zip(string(&data["invocation"], "parentCallId"))
        .map(|(session, call)| json!({"sessionId":session,"callId":call}));
    fields(
        json!({}),
        [
            ("parent", parent),
            (
                "predecessor",
                string(&data["predecessor"], "sessionId").map(|id| json!({"sessionId":id})),
            ),
            (
                "runtime",
                string(&data["runtime"], "agentId").map(|_| data["runtime"].clone()),
            ),
            ("trace", trace(&data["trace"])),
        ],
    )
}
fn session_failed(data: &Value, id: &str) -> Vec<Value> {
    let error = error_of(data);
    let trigger = string(&data["details"], "trigger");
    if string(&error, "code") != Some("session_stranded") || trigger.is_none() {
        return vec![fact(
            "session.ended",
            json!({"error":error,"outcome":"failed"}),
        )];
    }
    let trigger = trigger.expect("trigger checked");
    if trigger == "reset" {
        vec![
            fact(
                "delivery.admitted",
                json!({"deliveryId":id,"source":{"control":"reset"}}),
            ),
            fact(
                "session.ended",
                json!({"cause":{"deliveryId":id},"error":error,"outcome":"failed"}),
            ),
        ]
    } else {
        vec![fact(
            "session.ended",
            json!({"cause":{"policy":format!("stranded-{trigger}")},"error":error,"outcome":"failed"}),
        )]
    }
}
pub(super) fn error_of(data: &Value) -> Value {
    fields(
        json!({"code":string(data,"code").unwrap_or("unknown"),"message":string(data,"message").unwrap_or("Unknown error.")}),
        [("name", str_field(data, "name"))],
    )
}
fn capability(action: &Value, label: Option<&str>) -> Value {
    let kind = string(action, "kind");
    let name = match kind {
        Some("subagent-call") => string(action, "name")
            .or_else(|| string(action, "subagentName"))
            .unwrap_or("agent"),
        Some("remote-agent-call") => string(action, "name")
            .or_else(|| string(action, "remoteAgentName"))
            .unwrap_or("agent"),
        Some("load-skill") => string(action, "name").unwrap_or("skill"),
        _ => string(action, "toolName")
            .or_else(|| string(action, "name"))
            .unwrap_or("tool"),
    };
    let family = match kind {
        Some("subagent-call" | "remote-agent-call") => "agent",
        Some("load-skill") => "skill",
        _ => {
            if name.starts_with("eve__task_") {
                "control"
            } else {
                "tool"
            }
        }
    };
    fields(
        json!({"kind":family,"name":name}),
        [
            ("label", label.map(|l| json!(l))),
            (
                "remote",
                (kind == Some("remote-agent-call")).then(|| json!(true)),
            ),
        ],
    )
}
fn user_parts(data: &Value) -> Vec<Value> {
    let Some(parts) = data["parts"].as_array() else {
        return string(data, "message")
            .map(|text| vec![json!({"kind":"text","text":text})])
            .unwrap_or_default();
    };
    parts
        .iter()
        .filter_map(|part| match string(part, "type") {
            Some("text") => string(part, "text").map(|text| json!({"kind":"text","text":text})),
            Some("file") => {
                let media = string(part, "mediaType")?;
                Some(fields(
                    json!({"kind":"file","mediaType":media}),
                    [
                        ("filename", str_field(part, "filename")),
                        ("size", part.get("size").filter(|v| v.is_number()).cloned()),
                        ("url", str_field(part, "url")),
                        (
                            "unavailable",
                            string(part, "url").is_none().then(|| json!(true)),
                        ),
                    ],
                ))
            }
            _ => None,
        })
        .collect()
}
