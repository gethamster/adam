//! Pure complete-commit delivery observation; public history never authorizes native execution.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, de::DeserializeOwned};

use crate::{
    DeliveryErrorInfo, DeliveryInteraction, DeliveryOutcome, DeliveryReadError, DeliveryReceipt,
    DeliveryResult, JsonValue, MaterializedSessionLine, OutputPresence, RequestStatus,
    SessionRecord, SessionScope, StoredSessionLine, is_delivery_record_type,
};

type ReadResult<T> = Result<T, DeliveryReadError>;

#[derive(Clone, Debug, Default)]
struct DeliveryRow {
    admitted: Option<u64>,
    consumed_by: Option<String>,
    settlement: Option<Settlement>,
}

#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Settlement {
    delivery_id: String,
    outcome: DeliveryOutcome,
    turn_id: Option<String>,
    reason: Option<String>,
}

#[derive(Clone, Debug, Default)]
struct TurnRow {
    outcome: Option<String>,
    reply: Option<Vec<String>>,
    error: Option<DeliveryErrorInfo>,
}

#[derive(Clone, Debug)]
struct PartRow {
    owner: SessionScope,
    kind: String,
    phase: String,
    value: OutputPresence<JsonValue>,
    referenced: bool,
}

#[derive(Clone, Debug)]
struct InteractionRow {
    shown: DeliveryInteraction,
    response_id: Option<String>,
}

#[derive(Clone, Debug)]
struct ResponseRow {
    delivery_id: String,
    interaction_id: String,
    value: Option<JsonValue>,
    settled: bool,
}

/// An immutable-input fold with atomic commit installation and per-delivery settled snapshots.
#[derive(Clone, Debug)]
pub struct DeliveryProjection {
    session_id: String,
    next_line: u64,
    lines: BTreeMap<u64, StoredSessionLine>,
    deliveries: BTreeMap<String, DeliveryRow>,
    turns: BTreeMap<String, TurnRow>,
    parts: BTreeMap<String, PartRow>,
    part_order: Vec<String>,
    interactions: BTreeMap<String, InteractionRow>,
    interaction_order: Vec<String>,
    responses: BTreeMap<String, ResponseRow>,
    response_order: Vec<String>,
    session_ended: bool,
    session_failure: Option<DeliveryErrorInfo>,
    results: BTreeMap<String, DeliveryResult<JsonValue>>,
}

impl DeliveryProjection {
    pub fn new(session_id: impl Into<String>) -> Self {
        Self {
            session_id: session_id.into(),
            next_line: 0,
            lines: BTreeMap::new(),
            deliveries: BTreeMap::new(),
            turns: BTreeMap::new(),
            parts: BTreeMap::new(),
            part_order: Vec::new(),
            interactions: BTreeMap::new(),
            interaction_order: Vec::new(),
            responses: BTreeMap::new(),
            response_order: Vec::new(),
            session_ended: false,
            session_failure: None,
            results: BTreeMap::new(),
        }
    }

    pub fn next_line(&self) -> u64 {
        self.next_line
    }

    /// Installs all facts or none. Repeated exact positions are ignored; conflicts refuse.
    pub fn apply_line(&mut self, line: u64, stored: &StoredSessionLine) -> ReadResult<bool> {
        if line < self.next_line {
            return match self.lines.get(&line) {
                Some(previous) if previous != stored => {
                    Err(conflict("line position has different bytes"))
                }
                _ => Ok(false),
            };
        }
        if line != self.next_line {
            return Err(invalid("uncovered line gap"));
        }
        crate::session_history::validate_consumed_history_in_line(stored)?;
        let mut next = self.clone();
        let mut settled = BTreeSet::new();
        if let StoredSessionLine::Commit(commit) = stored {
            for raw in &commit.facts {
                let Some(kind) = raw.get("type").and_then(JsonValue::as_str) else {
                    continue;
                };
                if !is_delivery_record_type(kind) {
                    continue;
                }
                let record: SessionRecord = parse(raw)?;
                if kind == "content.delta" {
                    return Err(invalid("progress record appeared in a commit"));
                }
                next.fold_record(line, &record, &mut settled)?;
            }
        }
        // Settlement can precede turn/content/session facts in its own commit.
        for delivery_id in settled {
            let result = next.build_result(&delivery_id)?;
            next.results.insert(delivery_id, result);
        }
        next.next_line = line
            .checked_add(1)
            .ok_or_else(|| invalid("line position overflow"))?;
        next.lines.insert(line, stored.clone());
        *self = next;
        Ok(true)
    }

    /// Applies reader coverage, including invalid stored slots and explicit position markers.
    pub fn apply_read(&mut self, read: &MaterializedSessionLine) -> ReadResult<bool> {
        if let (Some(line), Some(stored)) = (read.line, read.stored.as_ref()) {
            if read.next_line
                != line
                    .checked_add(1)
                    .ok_or_else(|| invalid("line position overflow"))?
            {
                return Err(invalid("stored line coverage does not match its position"));
            }
            return self.apply_line(line, stored);
        }
        if read.line.is_some_and(|line| {
            line != self.next_line || line.checked_add(1) != Some(read.next_line)
        }) || read.next_line < self.next_line
        {
            return Err(invalid("invalid coverage position"));
        }
        let changed = read.next_line > self.next_line;
        self.next_line = read.next_line;
        Ok(changed)
    }

    /// Reads only this exact receipt's whole-commit settlement and typed published output.
    pub fn result<T: DeserializeOwned>(
        &self,
        receipt: &DeliveryReceipt,
    ) -> ReadResult<DeliveryResult<T>> {
        if !receipt.belongs_to(&self.session_id) {
            return Err(DeliveryReadError::ReceiptMismatch);
        }
        let row = self
            .deliveries
            .get(&receipt.delivery_id)
            .filter(|row| row.admitted.is_some())
            .ok_or(DeliveryReadError::AdmissionUnavailable)?;
        let result = self
            .results
            .get(&receipt.delivery_id)
            .ok_or(DeliveryReadError::Incomplete)?;
        if row.settlement.is_none() {
            return Err(DeliveryReadError::Incomplete);
        }
        Ok(DeliveryResult {
            session_id: result.session_id.clone(),
            delivery_id: result.delivery_id.clone(),
            outcome: result.outcome,
            status: result.status,
            session_ended: result.session_ended,
            reply: result.reply.clone(),
            data: result.data.decode()?,
            interactions: result.interactions.clone(),
            error: result.error.clone(),
        })
    }

    fn fold_record(
        &mut self,
        line: u64,
        record: &SessionRecord,
        settled: &mut BTreeSet<String>,
    ) -> ReadResult<()> {
        if !record.data.is_object() {
            return Err(invalid("recognized record data must be an object"));
        }
        match record.record_type.as_str() {
            "delivery.admitted" => {
                let id = id(&record.data, "deliveryId")?;
                if self.deliveries.contains_key(id) {
                    return Err(conflict("delivery admitted twice"));
                }
                self.deliveries.insert(
                    id.into(),
                    DeliveryRow {
                        admitted: Some(line),
                        ..Default::default()
                    },
                );
            }
            "delivery.consumed" => {
                let delivery_id = id(&record.data, "deliveryId")?;
                let turn_id = id(&record.data, "turnId")?;
                check_scope(record.scope.as_ref(), turn_id)?;
                if !record.data.get("parts").is_some_and(JsonValue::is_array) {
                    return Err(invalid("consumed delivery lacks parts"));
                }
                let row = self
                    .deliveries
                    .get_mut(delivery_id)
                    .ok_or_else(|| invalid("delivery consumed before admission"))?;
                if row.consumed_by.is_some() || row.settlement.is_some() {
                    return Err(conflict("delivery consumed twice or after settlement"));
                }
                row.consumed_by = Some(turn_id.into());
            }
            "delivery.settled" => {
                optional_string(&record.data, "turnId")?;
                optional_string(&record.data, "reason")?;
                let settlement: Settlement = parse(&record.data)?;
                validate_id(&settlement.delivery_id)?;
                if let Some(turn_id) = &settlement.turn_id {
                    validate_id(turn_id)?;
                    check_scope(record.scope.as_ref(), turn_id)?;
                }
                let row = self
                    .deliveries
                    .get_mut(&settlement.delivery_id)
                    .ok_or_else(|| invalid("delivery settled before admission"))?;
                if row.settlement.is_some() {
                    return Err(conflict("delivery settled twice"));
                }
                if let (Some(consumed), Some(turn)) = (&row.consumed_by, &settlement.turn_id)
                    && consumed != turn
                {
                    return Err(conflict("settlement names a foreign consuming turn"));
                }
                settled.insert(settlement.delivery_id.clone());
                row.settlement = Some(settlement);
            }
            "turn.started" | "turn.paused" | "turn.settled" => self.fold_turn(record)?,
            "content.completed" => self.fold_content(record)?,
            "interaction.opened" | "interaction.settled" => self.fold_interaction(record)?,
            "response.submitted" | "response.admitted" | "response.settled" => {
                self.fold_response(record)?
            }
            "session.ended" => {
                if self.session_ended {
                    return Err(conflict("session ended twice"));
                }
                let outcome = id(&record.data, "outcome")?;
                if !matches!(outcome, "completed" | "failed") {
                    return Err(invalid("unknown session outcome"));
                }
                self.session_ended = true;
                if outcome == "failed" {
                    self.session_failure = Some(error_field(&record.data)?.unwrap_or_else(|| {
                        DeliveryErrorInfo::new("SESSION_FAILED", "The session failed.")
                    }));
                }
            }
            "session.started" => {}
            _ => {}
        }
        Ok(())
    }

    fn fold_turn(&mut self, record: &SessionRecord) -> ReadResult<()> {
        let turn_id = id(&record.data, "turnId")?;
        check_scope(record.scope.as_ref(), turn_id)?;
        let turn = self.turns.entry(turn_id.into()).or_default();
        match record.record_type.as_str() {
            "turn.settled" => {
                if turn.outcome.is_some() {
                    return Err(conflict("turn settled twice"));
                }
                let outcome = id(&record.data, "outcome")?;
                if !matches!(outcome, "completed" | "failed" | "cancelled") {
                    return Err(invalid("unknown turn outcome"));
                }
                turn.outcome = Some(outcome.into());
                turn.reply = record.data.get("reply").map(parse).transpose()?;
                turn.error = error_field(&record.data)?;
            }
            "turn.paused" => {
                let awaiting = record
                    .data
                    .get("awaiting")
                    .and_then(JsonValue::as_array)
                    .ok_or_else(|| invalid("paused turn lacks awaiting interactions"))?;
                for entry in awaiting {
                    id(entry, "interactionId")?;
                }
            }
            "turn.started"
                if !record.data.get("cause").is_some_and(JsonValue::is_object)
                    || !record
                        .data
                        .get("follows")
                        .is_some_and(|value| value.is_null() || value.is_string()) =>
            {
                return Err(invalid("started turn lacks cause or follows"));
            }
            _ => {}
        }
        Ok(())
    }

    fn fold_content(&mut self, record: &SessionRecord) -> ReadResult<()> {
        let part_id = id(&record.data, "partId")?;
        if self.parts.contains_key(part_id) {
            return Err(conflict("content part completed twice"));
        }
        let owner = record.scope.clone().unwrap_or_default();
        if owner.turn_id.is_none() {
            return Err(invalid("content has no explicit turn owner"));
        }
        if let (Some(run), Some(scoped)) = (
            record.data.get("runId").and_then(JsonValue::as_str),
            owner.run_id.as_deref(),
        ) && run != scoped
        {
            return Err(conflict("content has conflicting run owners"));
        }
        let kind = id(&record.data, "kind")?.to_owned();
        let phase = id(&record.data, "phase")?.to_owned();
        let value = record
            .data
            .get("value")
            .cloned()
            .map_or(OutputPresence::Absent, OutputPresence::Value);
        let referenced = record.data.get("valueRef").is_some();
        if referenced
            && !record
                .data
                .get("valueRef")
                .is_some_and(JsonValue::is_object)
        {
            return Err(invalid("invalid content value reference"));
        }
        self.parts.insert(
            part_id.into(),
            PartRow {
                owner,
                kind,
                phase,
                value,
                referenced,
            },
        );
        self.part_order.push(part_id.into());
        Ok(())
    }

    fn fold_interaction(&mut self, record: &SessionRecord) -> ReadResult<()> {
        let interaction_id = id(&record.data, "interactionId")?;
        if record.record_type == "interaction.settled" {
            let row = self
                .interactions
                .get_mut(interaction_id)
                .ok_or_else(|| invalid("interaction settled before opening"))?;
            if row.shown.status == "settled" {
                return Err(conflict("interaction settled twice"));
            }
            if let Some(scope) = &record.scope
                && scope.turn_id.is_some()
                && scope.turn_id != row.shown.turn_id
            {
                return Err(conflict("interaction changed turn owner"));
            }
            row.shown.status = "settled".into();
            row.shown.outcome = Some(id(&record.data, "outcome")?.into());
            row.shown.reason = optional_string(&record.data, "reason")?;
            if let Some(response) = record.data.get("response") {
                if !response.is_object() {
                    return Err(invalid("invalid interaction response"));
                }
                row.shown.answer = answer(interaction_id, response);
            }
            return Ok(());
        }
        if self.interactions.contains_key(interaction_id) {
            return Err(conflict("interaction opened twice"));
        }
        let subject = record
            .data
            .get("subject")
            .ok_or_else(|| invalid("interaction has no subject"))?;
        let mut turn_id = record
            .scope
            .as_ref()
            .and_then(|scope| scope.turn_id.clone());
        if let Some(subject_turn) = subject.get("turnId").and_then(JsonValue::as_str) {
            if turn_id.as_deref().is_some_and(|turn| turn != subject_turn) {
                return Err(conflict("interaction subject has foreign turn"));
            }
            turn_id = Some(subject_turn.into());
        }
        if !["turnId", "callId", "taskId", "responseId"]
            .iter()
            .any(|field| {
                subject
                    .get(field)
                    .and_then(JsonValue::as_str)
                    .is_some_and(|id| !id.is_empty())
            })
        {
            return Err(invalid("invalid interaction subject"));
        }
        let mut request = record
            .data
            .get("request")
            .filter(|value| value.is_object())
            .cloned()
            .ok_or_else(|| invalid("interaction has no request"))?;
        id(&request, "kind")?;
        if !request.get("prompt").is_some_and(JsonValue::is_string) {
            return Err(invalid("interaction has no prompt"));
        }
        if let Some(sign_in) = request.get_mut("signIn").and_then(JsonValue::as_object_mut) {
            sign_in.remove("callbackUrl");
        }
        let task_id = record
            .scope
            .as_ref()
            .and_then(|scope| scope.task_id.clone())
            .or_else(|| {
                subject
                    .get("taskId")
                    .and_then(JsonValue::as_str)
                    .map(str::to_owned)
            });
        let call = record
            .data
            .get("origin")
            .and_then(|origin| origin.get("call"))
            .cloned();
        self.interactions.insert(
            interaction_id.into(),
            InteractionRow {
                shown: DeliveryInteraction {
                    interaction_id: interaction_id.into(),
                    turn_id,
                    task_id,
                    request,
                    call,
                    status: "open".into(),
                    outcome: None,
                    reason: None,
                    answer: None,
                },
                response_id: subject
                    .get("responseId")
                    .and_then(JsonValue::as_str)
                    .map(str::to_owned),
            },
        );
        self.interaction_order.push(interaction_id.into());
        Ok(())
    }

    fn fold_response(&mut self, record: &SessionRecord) -> ReadResult<()> {
        let response_id = id(&record.data, "responseId")?;
        if record.record_type == "response.submitted" {
            if self.responses.contains_key(response_id) {
                return Err(conflict("response submitted twice"));
            }
            let delivery_id = id(&record.data, "deliveryId")?;
            if !self.deliveries.contains_key(delivery_id) {
                return Err(invalid("response has no admitted delivery"));
            }
            let interaction_id = id(&record.data, "interactionId")?;
            let value = record.data.get("value").cloned();
            if value.as_ref().is_some_and(|value| !value.is_object()) {
                return Err(invalid("invalid response value"));
            }
            self.responses.insert(
                response_id.into(),
                ResponseRow {
                    delivery_id: delivery_id.into(),
                    interaction_id: interaction_id.into(),
                    value,
                    settled: false,
                },
            );
            self.response_order.push(response_id.into());
        } else {
            let response = self
                .responses
                .get_mut(response_id)
                .ok_or_else(|| invalid("response changed before submission"))?;
            if response.settled {
                return Err(conflict("response changed after settlement"));
            }
            if record.record_type == "response.settled" {
                id(&record.data, "outcome")?;
                response.settled = true;
            }
        }
        Ok(())
    }

    fn build_result(&self, delivery_id: &str) -> ReadResult<DeliveryResult<JsonValue>> {
        let row = self
            .deliveries
            .get(delivery_id)
            .ok_or(DeliveryReadError::AdmissionUnavailable)?;
        let settlement = row
            .settlement
            .as_ref()
            .ok_or(DeliveryReadError::Incomplete)?;
        let turn_id = settlement.turn_id.as_ref().or(row.consumed_by.as_ref());
        let turn = turn_id.and_then(|id| self.turns.get(id));
        if settlement.outcome == DeliveryOutcome::Handled
            && turn.and_then(|turn| turn.outcome.as_ref()).is_none()
        {
            return Err(invalid("handled delivery lacks its owning turn settlement"));
        }
        if matches!(
            settlement.outcome,
            DeliveryOutcome::Handled | DeliveryOutcome::AwaitingInput
        ) && turn_id.is_none()
        {
            return Err(invalid("conversational delivery lacks an owning turn"));
        }
        let status = match settlement.outcome {
            DeliveryOutcome::AwaitingInput => RequestStatus::AwaitingInput,
            DeliveryOutcome::Failed | DeliveryOutcome::Refused => RequestStatus::Failed,
            DeliveryOutcome::Applied | DeliveryOutcome::Ignored => RequestStatus::Completed,
            DeliveryOutcome::Handled => match turn.and_then(|turn| turn.outcome.as_deref()) {
                Some("cancelled") => RequestStatus::Cancelled,
                Some("failed") => RequestStatus::Failed,
                _ => RequestStatus::Completed,
            },
        };
        let mut text = Vec::new();
        let mut data = OutputPresence::Absent;
        if matches!(
            settlement.outcome,
            DeliveryOutcome::Handled | DeliveryOutcome::AwaitingInput
        ) {
            let selected = turn.and_then(|turn| turn.reply.as_ref());
            let ids = selected.unwrap_or(&self.part_order);
            for part_id in ids {
                let part = self
                    .parts
                    .get(part_id)
                    .ok_or_else(|| invalid("reply references missing content"))?;
                if part.owner.turn_id.as_ref() != turn_id {
                    if selected.is_some() {
                        return Err(conflict("reply references another turn's content"));
                    }
                    continue;
                }
                if selected.is_none() && part.phase != "reply" {
                    continue;
                }
                if part.referenced
                    && matches!(part.kind.as_str(), "text" | "result")
                    && matches!(part.value, OutputPresence::Absent)
                {
                    return Err(DeliveryReadError::OutputUnavailable);
                }
                match (&*part.kind, &part.value) {
                    ("text", OutputPresence::Value(JsonValue::String(value))) => {
                        text.push(value.clone())
                    }
                    ("text", OutputPresence::Value(_)) => {
                        return Err(invalid("reply text is not a string"));
                    }
                    ("result", value) => data = value.clone(),
                    _ => {}
                }
            }
        }
        let interactions = self
            .interaction_order
            .iter()
            .filter_map(|id| self.interactions.get(id))
            .filter(|interaction| {
                interaction.shown.status == "open"
                    && (turn_id.is_some() && interaction.shown.turn_id.as_ref() == turn_id
                        || interaction
                            .response_id
                            .as_ref()
                            .and_then(|id| self.responses.get(id))
                            .is_some_and(|response| response.delivery_id == delivery_id))
            })
            .map(|interaction| {
                let mut shown = interaction.shown.clone();
                for response_id in &self.response_order {
                    let response = &self.responses[response_id];
                    if response.interaction_id == shown.interaction_id
                        && !response.settled
                        && let Some(value) = &response.value
                    {
                        shown.answer = answer(&shown.interaction_id, value);
                    }
                }
                shown
            })
            .collect();
        let error = if status == RequestStatus::Failed {
            let turn_error = turn.and_then(|turn| {
                turn.error.clone().or_else(|| {
                    (turn.outcome.as_deref() == Some("failed"))
                        .then(|| DeliveryErrorInfo::new("TURN_FAILED", "The turn failed."))
                })
            });
            Some(
                turn_error
                    .or_else(|| self.session_failure.clone())
                    .unwrap_or_else(|| {
                        let refused = settlement.outcome == DeliveryOutcome::Refused;
                        DeliveryErrorInfo::new(
                            if refused {
                                "DELIVERY_REFUSED"
                            } else {
                                "DELIVERY_FAILED"
                            },
                            settlement.reason.clone().unwrap_or_else(|| {
                                if refused {
                                    "The delivery was refused.".into()
                                } else {
                                    "The delivery failed.".into()
                                }
                            }),
                        )
                    }),
            )
        } else {
            None
        };
        Ok(DeliveryResult {
            session_id: self.session_id.clone(),
            delivery_id: delivery_id.into(),
            outcome: settlement.outcome,
            status,
            session_ended: self.session_ended,
            reply: (!text.is_empty()).then(|| text.join("\n")),
            data,
            interactions,
            error,
        })
    }
}

pub use crate::session_lines::DeliverySegment;

fn invalid(message: &str) -> DeliveryReadError {
    DeliveryReadError::InvalidLine(message.into())
}
fn conflict(message: &str) -> DeliveryReadError {
    DeliveryReadError::Conflict(message.into())
}
fn parse<T: DeserializeOwned>(value: &JsonValue) -> ReadResult<T> {
    serde_json::from_value(value.clone()).map_err(|error| invalid(&error.to_string()))
}
fn validate_id(value: &str) -> ReadResult<()> {
    if value.is_empty() {
        Err(invalid("empty entity identity"))
    } else {
        Ok(())
    }
}
fn id<'a>(value: &'a JsonValue, field: &str) -> ReadResult<&'a str> {
    let value = value
        .get(field)
        .and_then(JsonValue::as_str)
        .ok_or_else(|| invalid(&format!("missing {field}")))?;
    validate_id(value)?;
    Ok(value)
}
fn optional_string(value: &JsonValue, field: &str) -> ReadResult<Option<String>> {
    value
        .get(field)
        .map(|value| {
            value
                .as_str()
                .map(str::to_owned)
                .ok_or_else(|| invalid(&format!("invalid {field}")))
        })
        .transpose()
}
fn check_scope(scope: Option<&SessionScope>, turn_id: &str) -> ReadResult<()> {
    if scope
        .and_then(|scope| scope.turn_id.as_deref())
        .is_some_and(|id| id != turn_id)
    {
        Err(conflict("record has a foreign turn scope"))
    } else {
        Ok(())
    }
}
fn error_field(value: &JsonValue) -> ReadResult<Option<DeliveryErrorInfo>> {
    value.get("error").map(parse).transpose()
}
fn answer(interaction_id: &str, value: &JsonValue) -> Option<JsonValue> {
    let mut answer = serde_json::Map::new();
    for key in ["optionId", "text"] {
        if let Some(value) = value.get(key).filter(|value| value.is_string()) {
            answer.insert(key.into(), value.clone());
        }
    }
    if answer.is_empty() {
        return None;
    }
    answer.insert(
        "interactionId".into(),
        JsonValue::String(interaction_id.into()),
    );
    Some(JsonValue::Object(answer))
}
