//! Compact read-only lifecycle and ancestry state used by historical conversion.

use super::{fact, fields, string};
use crate::{SessionScope, StoredSessionLine};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Family {
    Turn,
    Run,
    Change,
    Call,
    Task,
    Interaction,
    Response,
    Delivery,
    Child,
    Part,
}

impl Family {
    fn id_field(self) -> &'static str {
        match self {
            Self::Turn => "turnId",
            Self::Run => "runId",
            Self::Change => "changeId",
            Self::Call => "callId",
            Self::Task => "taskId",
            Self::Interaction => "interactionId",
            Self::Response => "responseId",
            Self::Delivery => "deliveryId",
            Self::Child => "sessionId",
            Self::Part => "partId",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct Ref {
    pub family: Family,
    pub id: String,
}
impl Ref {
    pub fn new(family: Family, id: &str) -> Self {
        Self {
            family,
            id: id.into(),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Status {
    Requested,
    Running,
    Open,
    Admitted,
    Consumed,
    Submitted,
    Settled,
    Ended,
    Complete,
}
impl Status {
    fn open(self) -> bool {
        !matches!(self, Self::Settled | Self::Ended | Self::Complete)
    }
}

#[derive(Clone, Debug)]
pub(super) struct Row {
    pub status: Status,
    at: u64,
    order: usize,
    pub owner: Option<Ref>,
    pub turn_id: Option<String>,
    pub run_id: Option<String>,
    pub task_id: Option<String>,
    interaction_id: Option<String>,
    delivery_id: Option<String>,
    pub started_by: Option<String>,
    outcome: Option<String>,
    kind: Option<String>,
    pub capability_name: Option<String>,
    reply: Vec<String>,
}

#[derive(Clone, Debug, Default)]
pub(super) struct HistoryState {
    rows: BTreeMap<Ref, Row>,
    introduced: BTreeSet<Ref>,
    next_order: usize,
    ended: bool,
    latest_turn: Option<String>,
}

pub(super) fn known_record(name: &str) -> bool {
    descriptor(name).is_some()
        || matches!(
            name,
            "session.started"
                | "session.ended"
                | "child.sent"
                | "model.retried"
                | "usage.recorded"
                | "turn.paused"
                | "call.input"
                | "call.progress"
                | "content.delta"
        )
}

#[derive(Clone, Copy, Debug)]
enum Role {
    Introduces,
    Updates,
    Terminal,
    Complete,
}
fn descriptor(name: &str) -> Option<(Family, Role, Status)> {
    use Family::*;
    use Role::*;
    Some(match name {
        "turn.started" => (Turn, Introduces, Status::Running),
        "turn.settled" => (Turn, Terminal, Status::Settled),
        "turn.paused" => (Turn, Updates, Status::Running),
        "model.requested" => (Run, Introduces, Status::Requested),
        "model.started" => (Run, Updates, Status::Running),
        "model.settled" => (Run, Terminal, Status::Settled),
        "call.requested" => (Call, Introduces, Status::Requested),
        "call.started" => (Call, Updates, Status::Running),
        "call.settled" => (Call, Terminal, Status::Settled),
        "task.started" => (Task, Introduces, Status::Running),
        "task.ended" => (Task, Terminal, Status::Ended),
        "context.started" => (Change, Introduces, Status::Running),
        "context.settled" => (Change, Terminal, Status::Settled),
        "interaction.opened" => (Interaction, Introduces, Status::Open),
        "interaction.settled" => (Interaction, Terminal, Status::Settled),
        "response.submitted" => (Response, Introduces, Status::Submitted),
        "response.admitted" => (Response, Updates, Status::Admitted),
        "response.settled" => (Response, Terminal, Status::Settled),
        "delivery.admitted" => (Delivery, Introduces, Status::Admitted),
        "delivery.consumed" => (Delivery, Updates, Status::Consumed),
        "delivery.settled" => (Delivery, Terminal, Status::Settled),
        "child.opened" => (Child, Introduces, Status::Complete),
        "content.completed" => (Part, Complete, Status::Complete),
        _ => return None,
    })
}

fn keyed_ref(data: &Value) -> Option<Ref> {
    [
        Family::Turn,
        Family::Run,
        Family::Change,
        Family::Call,
        Family::Task,
        Family::Response,
        Family::Interaction,
    ]
    .into_iter()
    .find_map(|family| string(data, family.id_field()).map(|id| Ref::new(family, id)))
}

impl HistoryState {
    pub fn row(&self, family: Family, id: &str) -> Option<&Row> {
        self.rows.get(&Ref::new(family, id))
    }
    pub fn introduced(&self, family: Family, id: &str) -> bool {
        self.introduced.contains(&Ref::new(family, id))
    }
    pub fn status(&self, family: Family, id: &str, status: Status) -> bool {
        self.row(family, id).is_some_and(|r| r.status == status)
    }
    pub fn open(&self, family: Family, id: &str) -> bool {
        self.row(family, id).is_some_and(|r| r.status.open())
    }
    pub fn ids(&self, family: Family, status: Status) -> Vec<String> {
        let mut rows: Vec<_> = self
            .rows
            .iter()
            .filter(|(r, row)| r.family == family && row.status == status)
            .collect();
        rows.sort_by_key(|(_, row)| row.order);
        rows.into_iter().map(|(r, _)| r.id.clone()).collect()
    }

    fn fold(&mut self, event: &Value, position: u64) {
        let Some(name) = string(event, "type") else {
            return;
        };
        let data = &event["data"];
        if let Some((family, Role::Introduces, _)) = descriptor(name)
            && let Some(id) = string(data, family.id_field())
        {
            self.introduced.insert(Ref::new(family, id));
        }
        if self.ended || !data.is_object() {
            return;
        }
        if name == "session.ended" {
            if string(data, "outcome").is_some() {
                self.ended = true;
            }
            return;
        }
        let Some((family, role, status)) = descriptor(name) else {
            return;
        };
        if matches!(name, "model.requested" | "call.requested" | "child.opened")
            && !data["owner"].is_object()
        {
            return;
        }
        let Some(id) = string(data, family.id_field()) else {
            return;
        };
        let key = Ref::new(family, id);
        match role {
            Role::Introduces | Role::Complete => {
                if self.rows.contains_key(&key) {
                    return;
                }
                self.rows.insert(
                    key.clone(),
                    Row {
                        status,
                        at: position,
                        order: self.next_order,
                        owner: None,
                        turn_id: None,
                        run_id: None,
                        task_id: None,
                        interaction_id: None,
                        delivery_id: None,
                        started_by: None,
                        outcome: None,
                        kind: None,
                        capability_name: None,
                        reply: Vec::new(),
                    },
                );
                self.next_order += 1;
            }
            Role::Updates | Role::Terminal => {
                let Some(row) = self.rows.get(&key) else {
                    return;
                };
                let allowed = match name {
                    "call.started" => row.status == Status::Requested,
                    "delivery.consumed" => row.status == Status::Admitted,
                    "response.admitted" => row.status == Status::Submitted,
                    _ => row.status.open(),
                };
                if !allowed || matches!(role, Role::Terminal) && string(data, "outcome").is_none() {
                    return;
                }
            }
        }
        let row = self.rows.get_mut(&key).expect("row inserted or checked");
        row.status = status;
        let owner = if family == Family::Interaction {
            keyed_ref(&data["subject"])
        } else {
            keyed_ref(&data["owner"])
        };
        if owner.is_some() {
            row.owner = owner;
        }
        for (target, key) in [
            (&mut row.turn_id, "turnId"),
            (&mut row.run_id, "runId"),
            (&mut row.task_id, "taskId"),
            (&mut row.interaction_id, "interactionId"),
            (&mut row.delivery_id, "deliveryId"),
            (&mut row.outcome, "outcome"),
            (&mut row.kind, "kind"),
        ] {
            if let Some(value) = string(data, key) {
                *target = Some(value.into());
            }
        }
        if let Some(call) = string(&data["startedBy"], "callId") {
            row.started_by = Some(call.into());
        }
        if let Some(name) = string(&data["capability"], "name") {
            row.capability_name = Some(name.into());
        }
        if let Some(reply) = data["reply"].as_array() {
            row.reply = reply
                .iter()
                .filter_map(|v| v.as_str().map(str::to_owned))
                .collect();
        }
        if name == "turn.started" {
            self.latest_turn = Some(id.into());
        }
        if name == "content.completed" {
            let run_id = string(data, "runId");
            let turn = run_id
                .and_then(|run| self.row(Family::Run, run)?.owner.as_ref())
                .filter(|r| r.family == Family::Turn)
                .map(|r| r.id.clone())
                .or_else(|| {
                    if run_id.is_none() {
                        string(&event["scope"], "turnId").map(str::to_owned)
                    } else {
                        None
                    }
                });
            if run_id.is_none()
                && let Some(part) = self.rows.get_mut(&key)
            {
                part.turn_id = turn.clone();
            }
            if string(data, "phase") == Some("reply")
                && let Some(turn) = turn
            {
                let turn_key = Ref::new(Family::Turn, &turn);
                let reply = self
                    .rows
                    .get(&turn_key)
                    .filter(|r| r.status != Status::Settled)
                    .map(|r| {
                        r.reply
                            .iter()
                            .filter(|part| {
                                self.row(Family::Part, part)
                                    .is_some_and(|row| row.run_id.as_deref() == run_id)
                            })
                            .cloned()
                            .chain(std::iter::once(id.into()))
                            .collect()
                    });
                if let Some(reply) = reply
                    && let Some(row) = self.rows.get_mut(&turn_key)
                {
                    row.reply = reply;
                }
            }
        }
    }

    pub fn fold_line(&mut self, line: &StoredSessionLine, position: u64) {
        self.prune();
        if let StoredSessionLine::Commit(line) = line {
            for fact in &line.facts {
                self.fold(fact, position);
            }
        }
    }

    fn parent(&self, r: &Ref) -> Option<Ref> {
        let row = self.rows.get(r)?;
        match r.family {
            Family::Run | Family::Interaction | Family::Child => row.owner.clone(),
            Family::Change => row.turn_id.as_deref().map(|id| Ref::new(Family::Turn, id)),
            Family::Call => {
                if let Some(id) = &row.task_id {
                    return Some(Ref::new(Family::Task, id));
                }
                let owner = row.owner.clone()?;
                if owner.family == Family::Run
                    && let Some(run) = self.rows.get(&owner)
                    && run.status == Status::Settled
                    && run.outcome.as_deref() == Some("completed")
                {
                    return run.owner.clone();
                }
                Some(owner)
            }
            Family::Response => row
                .interaction_id
                .as_deref()
                .map(|id| Ref::new(Family::Interaction, id)),
            Family::Delivery if row.status == Status::Consumed => {
                row.turn_id.as_deref().map(|id| Ref::new(Family::Turn, id))
            }
            Family::Part => row
                .run_id
                .as_deref()
                .map(|id| Ref::new(Family::Run, id))
                .or_else(|| row.turn_id.as_deref().map(|id| Ref::new(Family::Turn, id))),
            _ => None,
        }
    }
    fn ancestors(&self, r: &Ref) -> Vec<Ref> {
        let mut found = Vec::new();
        let mut seen = BTreeSet::from([r.clone()]);
        let mut next = self.parent(r);
        while let Some(owner) = next {
            if !seen.insert(owner.clone()) {
                break;
            }
            next = self.parent(&owner);
            found.push(owner);
        }
        found
    }
    fn scope(&self, r: &Ref) -> SessionScope {
        let mut scope = SessionScope::default();
        for owner in std::iter::once(r.clone()).chain(self.ancestors(r)) {
            let slot = match owner.family {
                Family::Turn => &mut scope.turn_id,
                Family::Run => &mut scope.run_id,
                Family::Task => &mut scope.task_id,
                Family::Change => &mut scope.change_id,
                _ => continue,
            };
            if slot.is_none() {
                *slot = Some(owner.id);
            }
        }
        if r.family == Family::Call
            && let Some(made) = self.rows.get(r).and_then(|r| r.owner.clone())
        {
            if made.family == Family::Run && scope.run_id.is_none() {
                scope.run_id = Some(made.id.clone());
            }
            if scope.turn_id.is_none() {
                scope.turn_id = std::iter::once(made.clone())
                    .chain(self.ancestors(&made))
                    .find(|r| r.family == Family::Turn)
                    .map(|r| r.id);
            }
        }
        scope
    }
    fn stamp(&self, mut event: Value) -> Value {
        let name = string(&event, "type").unwrap_or("");
        let data = &event["data"];
        let about = descriptor(name)
            .filter(|(family, _, _)| *family != Family::Child)
            .and_then(|(f, _, _)| string(data, f.id_field()).map(|id| Ref::new(f, id)))
            .filter(|r| self.rows.contains_key(r))
            .or_else(|| keyed_ref(&data["owner"]));
        if let Some(r) = about {
            let scope = self.scope(&r);
            if scope != SessionScope::default() {
                event["scope"] = serde_json::to_value(scope).expect("scope serializes");
            }
        }
        event
    }
    fn terminal(&self, event: &Value, only_open: bool) -> Option<Option<Ref>> {
        if string(event, "type") == Some("session.ended") {
            return Some(None);
        }
        let (f, Role::Terminal, _) = descriptor(string(event, "type")?)? else {
            return None;
        };
        let r = Ref::new(f, string(&event["data"], f.id_field())?);
        (!only_open || self.rows.get(&r).is_some_and(|row| row.status.open())).then_some(Some(r))
    }
    fn open_under(&self, owner: Option<&Ref>) -> Vec<Ref> {
        let families = [
            Family::Interaction,
            Family::Response,
            Family::Call,
            Family::Run,
            Family::Task,
            Family::Change,
            Family::Delivery,
            Family::Turn,
        ];
        let mut found = Vec::new();
        for family in families {
            let mut rows: Vec<_> = self
                .rows
                .iter()
                .filter(|(r, row)| r.family == family && row.status.open())
                .collect();
            rows.sort_by_key(|(_, row)| row.order);
            for (r, row) in rows {
                let above = self.ancestors(r);
                if owner.is_none_or(|o| above.contains(o)) {
                    found.push((r.clone(), above.len(), row.at));
                }
            }
        }
        found.sort_by(|a, b| b.1.cmp(&a.1).then(b.2.cmp(&a.2)));
        found.into_iter().map(|(r, _, _)| r).collect()
    }
    fn closing(&self, r: &Ref, reason: &str, superseded: bool, session: bool) -> Value {
        let cut = if superseded {
            "abandoned"
        } else {
            "interrupted"
        };
        let mut data = json!({r.family.id_field():r.id});
        let (name, outcome) = match r.family {
            Family::Interaction => ("interaction.settled", cut),
            Family::Response => (
                "response.settled",
                if superseded { "abandoned" } else { "withdrawn" },
            ),
            Family::Call => ("call.settled", cut),
            Family::Run => ("model.settled", cut),
            Family::Task => ("task.ended", "cancelled"),
            Family::Change => ("context.settled", "interrupted"),
            Family::Delivery => {
                let turn = self.rows.get(r).and_then(|row| row.turn_id.as_ref());
                if session || turn.is_none() {
                    data["reason"] = json!(reason);
                    ("delivery.settled", "failed")
                } else {
                    data["turnId"] = json!(turn);
                    ("delivery.settled", "handled")
                }
            }
            _ => {
                if let Some(row) = self.rows.get(r)
                    && !row.reply.is_empty()
                {
                    data["reply"] = json!(row.reply);
                }
                ("turn.settled", "cancelled")
            }
        };
        data["outcome"] = json!(outcome);
        if matches!(
            r.family,
            Family::Interaction | Family::Response | Family::Call | Family::Task
        ) {
            data["reason"] = json!(reason);
        }
        if r.family == Family::Change {
            data = fields(
                data,
                [(
                    "kind",
                    self.rows
                        .get(r)
                        .and_then(|row| row.kind.as_ref())
                        .map(|k| json!(k)),
                )],
            );
        }
        fact(name, data)
    }
    pub fn cascade(&mut self, events: Vec<Value>, position: u64) -> Vec<Value> {
        let explicit: BTreeSet<_> = events
            .iter()
            .filter_map(|e| self.terminal(e, false).flatten())
            .collect();
        let mut scratch = self.clone();
        let mut out = Vec::new();
        let apply = |state: &mut Self, out: &mut Vec<Value>, event: Value| {
            state.fold(&event, position);
            out.push(state.stamp(event));
        };
        for event in events {
            let Some(owner) = scratch.terminal(&event, true) else {
                apply(&mut scratch, &mut out, event);
                continue;
            };
            let outcome = string(&event["data"], "outcome").unwrap_or("ended");
            let superseded = outcome == "abandoned";
            let reason = match owner.as_ref().map(|r| r.family) {
                None => "session-ended".into(),
                Some(Family::Turn) => {
                    if outcome == "completed" {
                        "turn-ended".into()
                    } else {
                        format!("turn-{outcome}")
                    }
                }
                Some(Family::Run) => if superseded {
                    "model-call-retried"
                } else {
                    "steered"
                }
                .into(),
                Some(Family::Task) => string(&event["data"], "reason")
                    .unwrap_or("task-ended")
                    .into(),
                Some(Family::Interaction) => string(&event["data"], "reason")
                    .map(str::to_owned)
                    .unwrap_or_else(|| format!("interaction-{outcome}")),
                Some(Family::Change) => "context-change-failed".into(),
                Some(f) => format!(
                    "{}-{outcome}",
                    match f {
                        Family::Call => "call",
                        Family::Delivery => "delivery",
                        Family::Response => "response",
                        _ => "ended",
                    }
                ),
            };
            let mut probe = scratch.clone();
            probe.fold(&event, position);
            let under: Vec<_> = probe
                .open_under(owner.as_ref())
                .into_iter()
                .filter(|r| !explicit.contains(r))
                .collect();
            let after = |r: &Ref| r.family == Family::Delivery && owner.is_some();
            for r in under.iter().filter(|r| !after(r)) {
                let close = scratch.closing(r, &reason, superseded, owner.is_none());
                apply(&mut scratch, &mut out, close);
            }
            apply(&mut scratch, &mut out, event);
            for r in under.iter().filter(|r| after(r)) {
                let close = scratch.closing(r, &reason, superseded, false);
                apply(&mut scratch, &mut out, close);
            }
        }
        self.prune();
        for event in &out {
            self.fold(event, position);
        }
        out
    }

    fn turn_of(&self, r: &Ref) -> Option<String> {
        let scope = self.scope(r);
        scope.turn_id.or_else(|| {
            scope
                .task_id
                .and_then(|id| {
                    self.row(Family::Task, &id)?
                        .started_by
                        .as_deref()
                        .map(|call| self.scope(&Ref::new(Family::Call, call)).turn_id)
                })
                .flatten()
        })
    }
    fn prune(&mut self) {
        let mut pinned = BTreeSet::new();
        let mut stack = Vec::new();
        for (r, row) in &self.rows {
            if row.status.open()
                && matches!(
                    r.family,
                    Family::Call
                        | Family::Run
                        | Family::Change
                        | Family::Interaction
                        | Family::Delivery
                        | Family::Response
                )
            {
                stack.push(r.clone());
                if r.family == Family::Response
                    && let Some(id) = &row.delivery_id
                {
                    stack.push(Ref::new(Family::Delivery, id));
                }
            }
        }
        while let Some(r) = stack.pop() {
            if !pinned.insert(r.clone()) {
                continue;
            }
            if let Some(p) = self.parent(&r) {
                stack.push(p);
            }
            if r.family == Family::Call
                && let Some(made) = self.rows.get(&r).and_then(|r| r.owner.clone())
            {
                stack.push(made);
            }
        }
        let mut live = BTreeSet::new();
        if let Some(id) = &self.latest_turn {
            live.insert(id.clone());
            if let Some(row) = self.row(Family::Turn, id) {
                pinned.extend(row.reply.iter().map(|id| Ref::new(Family::Part, id)));
            }
        }
        for (r, row) in &self.rows {
            if r.family == Family::Call
                && row.status.open()
                && let Some(turn) = self.turn_of(r)
            {
                live.insert(turn);
            }
        }
        let drop: Vec<_> = self
            .rows
            .iter()
            .filter(|(r, row)| {
                if r.family == Family::Child {
                    return row
                        .owner
                        .as_ref()
                        .is_none_or(|owner| !self.rows.contains_key(owner));
                }
                if row.status.open() || pinned.contains(*r) {
                    return false;
                }
                let turn = if r.family == Family::Part {
                    None
                } else if r.family == Family::Delivery {
                    row.turn_id.clone()
                } else {
                    self.turn_of(r)
                };
                turn.is_none_or(|id| !live.contains(&id))
            })
            .map(|(r, _)| r.clone())
            .collect();
        for r in drop {
            self.rows.remove(&r);
        }
    }
}
