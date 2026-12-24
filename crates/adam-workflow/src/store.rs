//! The durable store contract (`WorldStore`): the event log, materialized entities, streams,
//! run leases and wake scheduling, plus in-process change notifications.

use std::collections::BTreeMap;
use std::sync::Arc;

use bytes::Bytes;
use chrono::{DateTime, Utc};
use futures::future::BoxFuture;
use tokio::sync::broadcast;

use crate::error::WorldError;
use crate::model::*;

pub type StoreResult<T> = Result<T, WorldError>;

/// Physical modern Session lines; legacy `default` chunk positions keep their meaning.
pub const SESSION_LINES_STREAM: &str = "session-lines-v27";
/// Backend-owned publication journal. Callers cannot append or close it through publication.
pub const PUBLICATION_RECEIPTS_STREAM: &str = "__adam_delivery_receipts_v1";

/// An immutable value in this run's content store. References carry no ownership authority.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct JournalValueRef {
    pub version: u32,
    pub digest: String,
}

impl JournalValueRef {
    pub fn identity(&self) -> StoreResult<String> {
        if self.version != 2
            || self.digest.len() != 32
            || !self
                .digest
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        {
            return Err(WorldError::Storage(
                "Stored session content reference is invalid.".into(),
            ));
        }
        Ok(format!("shared-v1:{}", self.digest))
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct OwnedPublication {
    pub original_step_input: JsonValue,
    pub key: PublicationKey,
    pub expected_receipt_tail: i64,
    pub binding: Bytes,
    pub transition: Bytes,
    pub appends: Vec<PublicationAppend>,
    pub close: Vec<String>,
}

/// One execution-owned materialized entry. Immutable content stays in the run's digest store;
/// the current index contains only references and is committed with its public projection.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionProjectionEntry {
    pub group: String,
    pub key: String,
    pub partition: String,
    pub active: bool,
    pub value: JournalValueRef,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionProjectionBatch {
    pub version: u32,
    /// A verified legacy import supplies all existing entries once.
    pub import: bool,
    pub entries: Vec<SessionProjectionEntry>,
}

pub(crate) fn publication_projection_batch(
    request: &OwnedPublication,
) -> StoreResult<Option<SessionProjectionBatch>> {
    let Ok(value) = serde_json::from_slice::<JsonValue>(&request.binding) else {
        return Ok(None);
    };
    let Some(batch) = value.get("current") else {
        return Ok(None);
    };
    let batch: SessionProjectionBatch = serde_json::from_value(batch.clone())
        .map_err(|e| WorldError::InvalidRequest(e.to_string()))?;
    if batch.version != 2 {
        return Err(WorldError::InvalidRequest(
            "Unsupported Session current projection".into(),
        ));
    }
    let mut keys = std::collections::BTreeSet::new();
    for entry in &batch.entries {
        if entry.group.is_empty()
            || entry.group.len() > 64
            || entry.key.is_empty()
            || entry.key.len() > 1024
            || entry.partition.len() > 1024
            || !keys.insert((&entry.group, &entry.key))
        {
            return Err(WorldError::InvalidRequest(
                "Invalid Session current projection key".into(),
            ));
        }
        entry.value.identity()?;
    }
    Ok(Some(batch))
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PublicationAppend {
    pub name: String,
    pub chunks: Vec<Bytes>,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PublicationKey {
    pub step_id: String,
    pub attempt: Option<u32>,
    pub ordinal: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PublicationReceipt {
    pub key: PublicationKey,
    pub committed_attempt: u32,
    pub receipt_index: u64,
    pub ranges: Vec<PublicationRange>,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PublicationRange {
    pub name: String,
    pub first_index: u64,
    pub chunk_count: u64,
}

/// Strict backend framing for the private journal, including exact append bytes for recovery.
/// This is persisted data, never authority: `publish_owned` always revalidates native ownership.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PublicationRecord {
    pub version: u32,
    pub key: PublicationKey,
    pub binding: Vec<u8>,
    pub transition: Vec<u8>,
    pub appends: Vec<PublicationStoredAppend>,
    pub close: Vec<String>,
    pub receipt: PublicationReceipt,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PublicationStoredAppend {
    pub name: String,
    pub chunks: Vec<Vec<u8>>,
}

impl OwnedPublication {
    pub(crate) fn validate(&self, owner: &ExecutionOwner, step: &Step) -> StoreResult<()> {
        let native = owner
            .step
            .as_ref()
            .ok_or(WorldError::ExecutionOwnershipLost)?;
        owner.validate_step(Some(step), None)?;
        if self.key.step_id != native.step_id
            || self
                .key
                .attempt
                .is_some_and(|attempt| attempt != native.attempt)
            || self.original_step_input != step.input
        {
            return Err(WorldError::ExecutionOwnershipLost);
        }
        if self.expected_receipt_tail < -1 {
            return Err(WorldError::InvalidRequest(
                "Invalid publication receipt tail".into(),
            ));
        }
        let mut names = std::collections::HashSet::new();
        for append in &self.appends {
            if append.name.is_empty()
                || append.name == PUBLICATION_RECEIPTS_STREAM
                || !names.insert(append.name.as_str())
            {
                return Err(WorldError::InvalidRequest(
                    "Invalid or duplicate publication stream".into(),
                ));
            }
        }
        names.clear();
        for name in &self.close {
            if name.is_empty()
                || name == PUBLICATION_RECEIPTS_STREAM
                || !names.insert(name.as_str())
            {
                return Err(WorldError::InvalidRequest(
                    "Invalid or duplicate publication close".into(),
                ));
            }
        }
        Ok(())
    }
}

/// Exact public bytes remain part of acknowledgement identity, even when lookup is indexed.
pub(crate) async fn verify_publication_ranges<S: WorldStore + ?Sized>(
    store: &S,
    run: &str,
    record: &PublicationRecord,
) -> StoreResult<()> {
    for (append, range) in record.appends.iter().zip(&record.receipt.ranges) {
        let actual = store
            .stream_chunks(
                run,
                &range.name,
                range.first_index,
                range.chunk_count as usize,
            )
            .await?;
        if actual.start_index != range.first_index
            || actual.chunks.len() != append.chunks.len()
            || actual
                .chunks
                .iter()
                .zip(&append.chunks)
                .any(|(a, b)| a.as_ref() != b.as_slice())
        {
            return Err(WorldError::Storage(
                "Session publication bytes differ".into(),
            ));
        }
    }
    Ok(())
}

impl PublicationRecord {
    pub(crate) fn new(request: &OwnedPublication, receipt: PublicationReceipt) -> Self {
        Self {
            version: 1,
            key: request.key.clone(),
            binding: request.binding.to_vec(),
            transition: request.transition.to_vec(),
            appends: request
                .appends
                .iter()
                .map(|append| PublicationStoredAppend {
                    name: append.name.clone(),
                    chunks: append.chunks.iter().map(|chunk| chunk.to_vec()).collect(),
                })
                .collect(),
            close: request.close.clone(),
            receipt,
        }
    }

    /// Keeps only what folding the journal reads: the terminal transition. The binding and the
    /// transition's source carry a full copy of the publisher's input, so a store keeps a
    /// verified record in this form in memory; its exact bytes stay in storage. Idempotent.
    pub(crate) fn compact(&mut self) -> StoreResult<()> {
        // A transition with any other field stays whole: compacting never drops a field.
        #[derive(serde::Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Parts<'a> {
            #[serde(borrow)]
            terminal: &'a serde_json::value::RawValue,
            #[serde(rename = "source")]
            _source: serde::de::IgnoredAny,
        }
        if self.is_compacted() {
            return Ok(());
        }
        // A transition that is not a typed Session transition stays whole: compacting is only a
        // memory saving, and checking transitions belongs to folding.
        let Ok(parts) = serde_json::from_slice::<Parts<'_>>(&self.transition) else {
            return Ok(());
        };
        let mut transition = Vec::with_capacity(parts.terminal.get().len() + 26);
        transition.extend_from_slice(b"{\"terminal\":");
        transition.extend_from_slice(parts.terminal.get().as_bytes());
        transition.extend_from_slice(b",\"source\":null}");
        self.transition = transition;
        self.binding = Vec::new();
        self.appends.clear();
        self.appends.shrink_to_fit();
        Ok(())
    }

    /// Whether [`Self::compact`] dropped this record's binding. A stored binding is never empty.
    pub(crate) fn is_compacted(&self) -> bool {
        self.binding.is_empty()
    }

    pub(crate) fn matches(&self, request: &OwnedPublication) -> bool {
        // Expected tail is a precommit CAS, not part of an already committed request's identity.
        self == &Self::new(request, self.receipt.clone())
    }

    pub fn decode(bytes: &[u8], index: u64) -> StoreResult<Self> {
        match SessionJournalRecord::decode(bytes, index)? {
            SessionJournalRecord::Publication(record) => Ok(record),
            _ => Err(WorldError::Storage(
                "Expected a step publication receipt".into(),
            )),
        }
    }

    fn validate_index(&self, index: u64) -> StoreResult<()> {
        if self.version != 1
            || self.key.step_id.is_empty()
            || self.key != self.receipt.key
            || self.receipt.receipt_index != index
            || self.receipt.committed_attempt == 0
            || self
                .key
                .attempt
                .is_some_and(|attempt| attempt != self.receipt.committed_attempt)
        {
            return Err(WorldError::Storage(
                "Invalid publication receipt framing".into(),
            ));
        }
        Ok(())
    }

    pub(crate) fn encode(&self) -> StoreResult<Bytes> {
        SessionJournalRecord::Publication(self.clone()).encode()
    }
}

/// Incremental private Session state paired with the source publisher's own strict source data.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionPublicationTransition {
    pub terminal: SessionTerminalDelta,
    pub source: JsonValue,
}

/// The same strict wire shape as [`SessionPublicationTransition`], for readers that only need
/// the terminal delta: `source` must still be present and valid JSON, but it is validated
/// without building a value tree (it carries a full copy of the publisher's source data).
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct SessionPublicationTerminal {
    pub(crate) terminal: SessionTerminalDelta,
    #[serde(rename = "source")]
    _source: serde::de::IgnoredAny,
}

impl SessionPublicationTerminal {
    pub(crate) fn parse(transition: &[u8]) -> StoreResult<Self> {
        serde_json::from_slice(transition)
            .map_err(|_| session_error("malformed typed Session transition"))
    }
}

#[derive(Clone, Debug, Default, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionTerminalDelta {
    pub started: bool,
    pub admitted: Vec<String>,
    pub consumed: Vec<SessionDeliveryConsumption>,
    pub settled: Vec<SessionDeliverySettlement>,
    pub turns: Vec<SessionTerminalTurn>,
    pub interactions: Vec<SessionTerminalInteraction>,
    pub ready: Option<SessionTerminalReady>,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionDeliveryConsumption {
    pub delivery_id: String,
    pub turn_id: String,
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionDeliverySettlement {
    pub delivery_id: String,
    pub outcome: adam_protocol::DeliveryOutcome,
    pub turn_id: Option<String>,
    pub reason: Option<String>,
    pub error: Option<adam_protocol::DeliveryErrorInfo>,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionTerminalTurn {
    pub turn_id: String,
    pub settled: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionTerminalInteraction {
    pub interaction_id: String,
    /// Original native turn lineage, independent of a task's current lifetime.
    pub turn_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_id: Option<String>,
    pub settled: bool,
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionCompletedSource {
    /// Compact immutable native input/result identities. Old records retain their full values.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub proof: Option<SessionSourceProof>,
    pub step_id: String,
    pub input: JsonValue,
    pub output: JsonValue,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionSourceProof {
    pub input: String,
    pub output: String,
}

/// A native step's identities and small metadata, checked against its actual completed event.
#[derive(Clone, Debug)]
pub struct SessionStepSource {
    pub step: Arc<Step>,
    pub proof: SessionSourceProof,
    pub completed: bool,
}

impl SessionStepSource {
    pub fn matches(&self, source: &SessionCompletedSource) -> bool {
        self.step.step_id == source.step_id
            && self.step.status == StepStatus::Completed
            && self.completed
            && match &source.proof {
                Some(proof) => {
                    source.input.is_null() && source.output.is_null() && proof == &self.proof
                }
                None => {
                    session_value_identity(&source.input).ok().as_ref() == Some(&self.proof.input)
                        && session_value_identity(&source.output).ok().as_ref()
                            == Some(&self.proof.output)
                }
            }
    }
    pub fn compact(&self) -> SessionCompletedSource {
        SessionCompletedSource {
            step_id: self.step.step_id.clone(),
            proof: Some(self.proof.clone()),
            input: JsonValue::Null,
            output: JsonValue::Null,
        }
    }
}

/// Stable identity of a value in the journal's content-addressed representation.
pub fn session_value_identity(value: &JsonValue) -> StoreResult<String> {
    crate::sqlite_journal_values::value_identity(value)
}

pub fn compact_session_step(name: &str) -> bool {
    matches!(
        name,
        "turnStep" | "settleSessionDeliveries" | "stageSessionTerminalReady"
    )
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum SessionTerminalOutcome {
    Completed,
    Failed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum SessionTurnOutcome {
    Completed,
    Failed,
    Cancelled,
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionTurnSettlement {
    pub turn_id: String,
    pub outcome: SessionTurnOutcome,
    pub reply: Vec<String>,
    pub error: Option<adam_protocol::DeliveryErrorInfo>,
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(tag = "kind", rename_all = "kebab-case", deny_unknown_fields)]
pub enum SessionReplyPart {
    Text {
        part_id: String,
        turn_id: String,
        text: String,
    },
    Result {
        part_id: String,
        turn_id: String,
        value: JsonValue,
    },
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionTerminalReady {
    pub sources: Vec<SessionCompletedSource>,
    pub expected_entry_result: JsonValue,
    pub outcome: SessionTerminalOutcome,
    pub decisions: Vec<SessionDeliverySettlement>,
    pub turns: Vec<SessionTurnSettlement>,
    pub parts: Vec<SessionReplyPart>,
    pub error: Option<adam_protocol::DeliveryErrorInfo>,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(tag = "kind", rename_all = "kebab-case", deny_unknown_fields)]
pub enum SessionNativeSource {
    Initial {
        event_id: String,
        payload_ordinal: usize,
    },
    Inbox {
        event_id: String,
        hook_id: String,
        payload_ordinal: usize,
    },
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionRegisteredDelivery {
    pub delivery_id: String,
    pub source: SessionNativeSource,
    pub principal: Option<SessionProjectionPrincipal>,
    pub kind: SessionProjectionKind,
    pub channel: Option<String>,
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionTerminalDelivery {
    pub delivery_id: String,
    pub sources: Vec<SessionNativeSource>,
    pub principal: Option<SessionProjectionPrincipal>,
    pub kind: SessionProjectionKind,
    pub channel: Option<String>,
    pub admitted: bool,
    pub consumed_turn: Option<String>,
    pub settlement: Option<SessionDeliverySettlement>,
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionTerminalState {
    pub schema: u32,
    pub session_run_id: String,
    pub run_created_event_id: String,
    pub started: bool,
    pub closed: bool,
    pub deliveries: Vec<SessionTerminalDelivery>,
    pub turns: Vec<SessionTerminalTurn>,
    pub interactions: Vec<SessionTerminalInteraction>,
    pub ready: Option<SessionTerminalReady>,
    pub private_tail: i64,
}

/// A transactionally consistent working view, independent of historical receipt count.
/// It contains pending deliveries and interactions, running native steps, and completed
/// turn sources not yet accounted for by a publication. Explicit historical references
/// may be selected separately; they do not make the audit log an execution input.
#[derive(Clone, Debug)]
pub struct SessionDeliveryView {
    pub accounted_sources: std::collections::BTreeSet<String>,
    pub native_records: Vec<SessionJournalRecord>,
    pub terminal: SessionTerminalState,
    pub sources: Vec<SessionStepSource>,
    pub events: Vec<Event>,
}

/// The deliveries that selected native events registered, settled ones included, with those
/// events.
#[derive(Clone, Debug, Default)]
pub struct SessionRegisteredSources {
    pub deliveries: Vec<SessionTerminalDelivery>,
    pub events: Vec<Event>,
}

/// Native records derive their identity from the event committed by this same transaction.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionNativePublicationRecord {
    pub version: u32,
    pub event_id: String,
    pub event_slot: u64,
    pub receipt_index: u64,
    pub registered: Vec<SessionRegisteredDelivery>,
    pub appends: Vec<PublicationStoredAppend>,
    pub ranges: Vec<PublicationRange>,
    pub close: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(tag = "recordKind", rename_all = "kebab-case")]
pub enum SessionJournalRecord {
    Publication(PublicationRecord),
    NativeStart(SessionNativePublicationRecord),
    NativeIngress(SessionNativePublicationRecord),
    NativeTerminal(SessionNativePublicationRecord),
}

mod journal_decode;

impl SessionJournalRecord {
    pub fn decode(bytes: &[u8], index: u64) -> StoreResult<Self> {
        let record = journal_decode::decode(bytes)
            .map_err(|error| WorldError::Storage(format!("Invalid Session journal: {error}")))?;
        let (appends, ranges, close) = match &record {
            Self::Publication(record) => {
                record.validate_index(index)?;
                (&record.appends, &record.receipt.ranges, &record.close)
            }
            Self::NativeStart(record)
            | Self::NativeIngress(record)
            | Self::NativeTerminal(record) => {
                if record.version != 1
                    || record.event_id.is_empty()
                    || record.event_slot == 0
                    || record.receipt_index != index
                {
                    return Err(WorldError::Storage(
                        "Invalid native Session receipt framing".into(),
                    ));
                }
                (&record.appends, &record.ranges, &record.close)
            }
        };
        validate_publication_ranges(appends, ranges, close)?;
        Ok(record)
    }

    pub fn appends(&self) -> &[PublicationStoredAppend] {
        match self {
            Self::Publication(record) => &record.appends,
            Self::NativeStart(record)
            | Self::NativeIngress(record)
            | Self::NativeTerminal(record) => &record.appends,
        }
    }
    pub fn ranges(&self) -> &[PublicationRange] {
        match self {
            Self::Publication(record) => &record.receipt.ranges,
            Self::NativeStart(record)
            | Self::NativeIngress(record)
            | Self::NativeTerminal(record) => &record.ranges,
        }
    }
    /// The payload bytes this record holds in memory: its binding, transition and appended
    /// chunks. A publication's binding and transition each carry the turn's whole step input.
    pub fn retained_bytes(&self) -> usize {
        let appends: usize = self
            .appends()
            .iter()
            .flat_map(|append| &append.chunks)
            .map(Vec::len)
            .sum();
        match self {
            Self::Publication(record) => record.binding.len() + record.transition.len() + appends,
            Self::NativeStart(_) | Self::NativeIngress(_) | Self::NativeTerminal(_) => appends,
        }
    }
    pub fn close(&self) -> &[String] {
        match self {
            Self::Publication(record) => &record.close,
            Self::NativeStart(record)
            | Self::NativeIngress(record)
            | Self::NativeTerminal(record) => &record.close,
        }
    }
    pub(crate) fn encode(&self) -> StoreResult<Bytes> {
        journal_decode::encode(self).map_err(WorldError::Storage)
    }
}

fn validate_publication_ranges(
    appends: &[PublicationStoredAppend],
    ranges: &[PublicationRange],
    close: &[String],
) -> StoreResult<()> {
    let mut names = std::collections::HashSet::new();
    if appends.len() != ranges.len() {
        return Err(WorldError::Storage("Invalid publication ranges".into()));
    }
    for (append, range) in appends.iter().zip(ranges) {
        if append.name != range.name
            || append.name.is_empty()
            || append.name == PUBLICATION_RECEIPTS_STREAM
            || !names.insert(&append.name)
            || range.chunk_count != append.chunks.len() as u64
            || range
                .first_index
                .checked_add(range.chunk_count)
                .is_none_or(|end| end > i64::MAX as u64)
        {
            return Err(WorldError::Storage(
                "Invalid publication receipt range".into(),
            ));
        }
    }
    names.clear();
    if close
        .iter()
        .any(|name| name.is_empty() || name == PUBLICATION_RECEIPTS_STREAM || !names.insert(name))
    {
        return Err(WorldError::Storage(
            "Invalid publication receipt close".into(),
        ));
    }
    Ok(())
}

fn session_error(message: &str) -> WorldError {
    WorldError::Storage(format!("Session publication: {message}"))
}

fn session_event<'a>(events: &'a [Event], run_id: &str, event_id: &str) -> StoreResult<&'a Event> {
    events
        .iter()
        .find(|event| event.run_id == run_id && event.event_id == event_id)
        .ok_or_else(|| session_error("native source is unavailable"))
}

fn source_event_id(source: &SessionNativeSource) -> &str {
    match source {
        SessionNativeSource::Initial { event_id, .. }
        | SessionNativeSource::Inbox { event_id, .. } => event_id,
    }
}

fn source_auth<'a>(
    events: &'a [Event],
    run_id: &str,
    source: &SessionNativeSource,
) -> StoreResult<Option<&'a JsonValue>> {
    let event = session_event(events, run_id, source_event_id(source))?;
    match (&event.data, source) {
        (EventData::RunCreated { input, .. }, SessionNativeSource::Initial { .. }) => Ok(input
            .get("serializedContext")
            .and_then(|context| context.get("eve.auth"))
            .filter(|value| !value.is_null())),
        (EventData::HookReceived { payload, .. }, SessionNativeSource::Inbox { hook_id, .. })
            if event.correlation_id.as_deref() == Some(hook_id) =>
        {
            Ok(payload.get("auth").filter(|value| !value.is_null()))
        }
        _ => Err(session_error("native source kind differs")),
    }
}

fn projection_principal(
    auth: Option<&JsonValue>,
) -> StoreResult<Option<SessionProjectionPrincipal>> {
    auth.map(|auth| {
        let auth: adam_protocol::SessionAuthContext = serde_json::from_value(auth.clone())
            .map_err(|_| session_error("native principal is malformed"))?;
        Ok(SessionProjectionPrincipal {
            id: auth.principal_id,
            principal_type: auth.principal_type,
            issuer: auth.issuer,
        })
    })
    .transpose()
}

pub(crate) fn derive_session_ingress(
    payload: &JsonValue,
) -> StoreResult<Option<NativeSessionEventProjection>> {
    use adam_protocol::session::{DecodedSessionInbox, decode_session_inbox_payload};
    let decoded = match decode_session_inbox_payload(payload) {
        Ok(decoded) => decoded,
        Err(_) => {
            let Some(control) = adam_protocol::session::unsupported_session_control(payload) else {
                return Ok(None);
            };
            let principal =
                projection_principal(payload.get("auth").filter(|value| !value.is_null()))?;
            return Ok(Some(NativeSessionEventProjection::Ingress(
                SessionIngressProjection {
                    original_payload: payload.clone(),
                    deliveries: vec![SessionProjectionItem {
                        payload_ordinal: 0,
                        delivery_id: Some(control.delivery_id),
                        kind: SessionProjectionKind::UnsupportedControl,
                        principal,
                        channel: payload
                            .get("delivery")
                            .and_then(|metadata| metadata.get("channelKind"))
                            .and_then(JsonValue::as_str)
                            .map(str::to_owned),
                    }],
                },
            )));
        }
    };
    let principal = projection_principal(payload.get("auth").filter(|value| !value.is_null()))?;
    let deliveries = match decoded {
        DecodedSessionInbox::Deliver(delivery) => delivery
            .payloads
            .iter()
            .enumerate()
            .map(|(ordinal, body)| {
                let metadata = delivery.delivery_metadata.as_ref().and_then(|entries| {
                    entries
                        .iter()
                        .find(|entry| entry.payload_index == ordinal as u64)
                });
                SessionProjectionItem {
                    payload_ordinal: ordinal,
                    delivery_id: metadata.map(|entry| entry.metadata.delivery_id.clone()),
                    kind: if body
                        .input_responses
                        .as_ref()
                        .is_some_and(|responses| !responses.is_empty())
                    {
                        SessionProjectionKind::Respond
                    } else {
                        SessionProjectionKind::Send
                    },
                    principal: principal.clone(),
                    channel: metadata.map(|entry| entry.metadata.channel_kind.clone()),
                }
            })
            .collect(),
        DecodedSessionInbox::Cancel(_) => vec![SessionProjectionItem {
            payload_ordinal: 0,
            delivery_id: payload
                .get("delivery")
                .and_then(|delivery| delivery.get("deliveryId"))
                .and_then(JsonValue::as_str)
                .map(str::to_string),
            kind: SessionProjectionKind::Cancel,
            principal,
            channel: payload
                .get("delivery")
                .and_then(|delivery| delivery.get("channelKind"))
                .and_then(JsonValue::as_str)
                .map(str::to_string),
        }],
        DecodedSessionInbox::Clear => vec![SessionProjectionItem {
            payload_ordinal: 0,
            delivery_id: payload
                .get("delivery")
                .and_then(|delivery| delivery.get("deliveryId"))
                .and_then(JsonValue::as_str)
                .map(str::to_string),
            kind: SessionProjectionKind::Clear,
            principal,
            channel: payload
                .get("delivery")
                .and_then(|delivery| delivery.get("channelKind"))
                .and_then(JsonValue::as_str)
                .map(str::to_string),
        }],
        DecodedSessionInbox::Compact => vec![SessionProjectionItem {
            payload_ordinal: 0,
            delivery_id: payload
                .get("delivery")
                .and_then(|delivery| delivery.get("deliveryId"))
                .and_then(JsonValue::as_str)
                .map(str::to_string),
            kind: SessionProjectionKind::Compact,
            principal,
            channel: payload
                .get("delivery")
                .and_then(|delivery| delivery.get("channelKind"))
                .and_then(JsonValue::as_str)
                .map(str::to_string),
        }],
        DecodedSessionInbox::Reset(_) => vec![SessionProjectionItem {
            payload_ordinal: 0,
            delivery_id: payload
                .get("delivery")
                .and_then(|delivery| delivery.get("deliveryId"))
                .and_then(JsonValue::as_str)
                .map(str::to_string),
            kind: SessionProjectionKind::End,
            principal,
            channel: payload
                .get("delivery")
                .and_then(|delivery| delivery.get("channelKind"))
                .and_then(JsonValue::as_str)
                .map(str::to_string),
        }],
        _ => return Ok(None),
    };
    Ok(Some(NativeSessionEventProjection::Ingress(
        SessionIngressProjection {
            original_payload: payload.clone(),
            deliveries,
        },
    )))
}

fn verify_native_inbox(run_id: &str, event: &Event, events: &[Event]) -> StoreResult<()> {
    let EventData::HookReceived {
        token,
        expected_purpose,
        ..
    } = &event.data
    else {
        return Err(session_error("native inbox event is absent"));
    };
    if expected_purpose.is_some_and(|purpose| purpose != HookPurpose::SessionInbox) {
        return Err(session_error("native inbox purpose differs"));
    }
    let created = events
        .iter()
        .find(|created| {
            created.run_id == run_id
                && created.correlation_id == event.correlation_id
                && matches!(created.data, EventData::HookCreated { .. })
        })
        .ok_or_else(|| session_error("native inbox creation is absent"))?;
    let EventData::HookCreated {
        token: actual,
        purpose: Some(HookPurpose::SessionInbox),
        metadata,
        is_system: true,
        is_webhook: false,
        ..
    } = &created.data
    else {
        return Err(session_error("native inbox ownership differs"));
    };
    if token.as_deref() != Some(actual.as_str())
        || metadata
            .as_ref()
            .and_then(|value| value.get("sessionId"))
            .and_then(JsonValue::as_str)
            != Some(run_id)
    {
        return Err(session_error("native inbox target differs"));
    }
    Ok(())
}

pub(crate) fn register_items(
    run_id: &str,
    event: &Event,
    initial: bool,
    items: &[SessionProjectionItem],
) -> StoreResult<Vec<SessionRegisteredDelivery>> {
    let payload = match (&event.data, initial) {
        (EventData::RunCreated { input, .. }, true) => input,
        (EventData::HookReceived { payload, .. }, false) => payload,
        _ => return Err(session_error("event is not a native Session source")),
    };
    let context = payload.get("serializedContext");
    let auth = if initial {
        context.and_then(|context| context.get("eve.auth"))
    } else {
        payload.get("auth")
    }
    .filter(|value| !value.is_null());
    let principal = projection_principal(auth)?;
    let unsupported = (!initial)
        .then(|| adam_protocol::session::unsupported_session_control(payload))
        .flatten();
    let mut ordinals = std::collections::HashSet::new();
    let mut registered = Vec::new();
    for item in items {
        if !ordinals.insert(item.payload_ordinal) || item.principal != principal {
            return Err(session_error(
                "projection principal or ordinal differs from native source",
            ));
        }
        let (metadata, actual_kind) = if unsupported.is_some() {
            if item.payload_ordinal != 0 {
                return Err(session_error("unsupported control ordinal differs"));
            }
            (
                payload.get("delivery"),
                SessionProjectionKind::UnsupportedControl,
            )
        } else if initial {
            if item.payload_ordinal != 0
                || payload
                    .get("input")
                    .and_then(|input| input.get("message"))
                    .is_none_or(JsonValue::is_null)
            {
                return Err(session_error("initial payload does not exist"));
            }
            (
                context.and_then(|context| context.get("eve.channelDelivery")),
                SessionProjectionKind::Send,
            )
        } else {
            let kind = payload
                .get("kind")
                .and_then(JsonValue::as_str)
                .ok_or_else(|| session_error("native command kind is missing"))?;
            let (metadata, body, kind) = match kind {
                "send" if item.payload_ordinal == 0 => {
                    (payload.get("delivery"), payload.get("payload"), None)
                }
                "deliver" => {
                    let body = payload
                        .get("payloads")
                        .and_then(JsonValue::as_array)
                        .and_then(|payloads| payloads.get(item.payload_ordinal))
                        .ok_or_else(|| session_error("native payload does not exist"))?;
                    let metadata = payload
                        .get("deliveryMetadata")
                        .and_then(JsonValue::as_array)
                        .and_then(|entries| {
                            entries.iter().find(|entry| {
                                entry.get("payloadIndex").and_then(JsonValue::as_u64)
                                    == Some(item.payload_ordinal as u64)
                            })
                        });
                    (metadata, Some(body), None)
                }
                "cancel" if item.payload_ordinal == 0 => (
                    payload.get("delivery"),
                    None,
                    Some(SessionProjectionKind::Cancel),
                ),
                "clear" if item.payload_ordinal == 0 => (
                    payload.get("delivery"),
                    None,
                    Some(SessionProjectionKind::Clear),
                ),
                "compact" if item.payload_ordinal == 0 => (
                    payload.get("delivery"),
                    None,
                    Some(SessionProjectionKind::Compact),
                ),
                "reset" | "end" if item.payload_ordinal == 0 => (
                    payload.get("delivery"),
                    None,
                    Some(SessionProjectionKind::End),
                ),
                _ => return Err(session_error("unsupported native command projection")),
            };
            let kind = kind.unwrap_or_else(|| {
                if body
                    .and_then(|body| body.get("inputResponses"))
                    .and_then(JsonValue::as_array)
                    .is_some_and(|responses| !responses.is_empty())
                {
                    SessionProjectionKind::Respond
                } else {
                    SessionProjectionKind::Send
                }
            });
            (metadata, kind)
        };
        let actual_id = unsupported
            .as_ref()
            .map(|control| control.delivery_id.as_str())
            .or_else(|| {
                metadata
                    .and_then(|metadata| metadata.get("deliveryId"))
                    .and_then(JsonValue::as_str)
            });
        let actual_channel = metadata
            .and_then(|metadata| metadata.get("channelKind"))
            .and_then(JsonValue::as_str);
        let fallback = if initial { run_id } else { &event.event_id };
        if item.delivery_id.as_deref().unwrap_or(fallback) != actual_id.unwrap_or(fallback)
            || item.channel.as_deref() != actual_channel
            || item.kind != actual_kind
        {
            return Err(session_error(
                "projection identity, channel or command differs from native source",
            ));
        }
        let source = if initial {
            SessionNativeSource::Initial {
                event_id: event.event_id.clone(),
                payload_ordinal: item.payload_ordinal,
            }
        } else {
            SessionNativeSource::Inbox {
                event_id: event.event_id.clone(),
                hook_id: event
                    .correlation_id
                    .clone()
                    .ok_or_else(|| session_error("inbox hook is absent"))?,
                payload_ordinal: item.payload_ordinal,
            }
        };
        registered.push(SessionRegisteredDelivery {
            delivery_id: actual_id.unwrap_or(fallback).to_string(),
            source,
            principal: item.principal.clone(),
            kind: item.kind,
            channel: item.channel.clone(),
        });
    }
    Ok(registered)
}

fn verify_registered(
    run_id: &str,
    event: &Event,
    initial: bool,
    registered: &[SessionRegisteredDelivery],
) -> StoreResult<()> {
    let items: Vec<_> = registered
        .iter()
        .map(|delivery| SessionProjectionItem {
            payload_ordinal: match &delivery.source {
                SessionNativeSource::Initial {
                    payload_ordinal, ..
                }
                | SessionNativeSource::Inbox {
                    payload_ordinal, ..
                } => *payload_ordinal,
            },
            delivery_id: Some(delivery.delivery_id.clone()),
            kind: delivery.kind,
            principal: delivery.principal.clone(),
            channel: delivery.channel.clone(),
        })
        .collect();
    if register_items(run_id, event, initial, &items)? != registered {
        return Err(session_error("registered source differs"));
    }
    Ok(())
}

fn control_semantics(payload: &JsonValue) -> StoreResult<JsonValue> {
    let mut semantic = payload
        .as_object()
        .cloned()
        .ok_or_else(|| session_error("control is not an object"))?;
    for field in [
        "auth",
        "delivery",
        "deliveryId",
        "requestId",
        "requestTraceContext",
    ] {
        semantic.remove(field);
    }
    Ok(JsonValue::Object(semantic))
}

fn unsupported_control_source(
    run_id: &str,
    delivery: &SessionTerminalDelivery,
    events: &[Event],
) -> StoreResult<Option<adam_protocol::session::UnsupportedSessionControl>> {
    if delivery.kind != SessionProjectionKind::UnsupportedControl {
        return Ok(None);
    }
    let Some(SessionNativeSource::Inbox {
        event_id,
        hook_id,
        payload_ordinal: 0,
    }) = delivery.sources.first()
    else {
        return Err(session_error(
            "unsupported control has no native inbox source",
        ));
    };
    let event = session_event(events, run_id, event_id)?;
    let EventData::HookReceived { payload, .. } = &event.data else {
        return Err(session_error("unsupported control source differs"));
    };
    if event.correlation_id.as_deref() != Some(hook_id) {
        return Err(session_error("unsupported control hook differs"));
    }
    let control = adam_protocol::session::unsupported_session_control(payload)
        .filter(|control| control.delivery_id == delivery.delivery_id)
        .ok_or_else(|| session_error("unsupported control identity differs"))?;
    Ok(Some(control))
}

fn verify_unsupported_settlement(
    run_id: &str,
    deliveries: &[SessionTerminalDelivery],
    decision: &SessionDeliverySettlement,
    events: &[Event],
) -> StoreResult<()> {
    let Some(delivery) = deliveries
        .iter()
        .find(|delivery| delivery.delivery_id == decision.delivery_id)
    else {
        return Err(session_error("settlement lacks native registration"));
    };
    if let Some(control) = unsupported_control_source(run_id, delivery, events)?
        && (decision.outcome != adam_protocol::DeliveryOutcome::Failed
            || decision.turn_id.is_some()
            || decision.reason.as_deref() != Some(control.reason.as_str())
            || decision.error.is_some())
    {
        return Err(session_error(
            "unsupported control settlement differs from native source",
        ));
    }
    Ok(())
}

fn source_semantics(
    events: &[Event],
    run_id: &str,
    source: &SessionNativeSource,
) -> StoreResult<JsonValue> {
    let event = session_event(events, run_id, source_event_id(source))?;
    let (body, command) = match (&event.data, source) {
        (EventData::RunCreated { input, .. }, SessionNativeSource::Initial { .. }) => (
            input
                .get("input")
                .cloned()
                .ok_or_else(|| session_error("initial message is absent"))?,
            None,
        ),
        (
            EventData::HookReceived { payload, .. },
            SessionNativeSource::Inbox {
                payload_ordinal, ..
            },
        ) => {
            let kind = payload
                .get("kind")
                .and_then(JsonValue::as_str)
                .unwrap_or("");
            match kind {
                _ if adam_protocol::session::unsupported_session_control(payload).is_some() => {
                    return control_semantics(payload);
                }
                "send" => (
                    payload
                        .get("payload")
                        .cloned()
                        .ok_or_else(|| session_error("send payload is absent"))?,
                    Some(payload),
                ),
                "deliver" => (
                    payload
                        .get("payloads")
                        .and_then(JsonValue::as_array)
                        .and_then(|payloads| payloads.get(*payload_ordinal))
                        .cloned()
                        .ok_or_else(|| session_error("delivery payload is absent"))?,
                    Some(payload),
                ),
                _ => {
                    return control_semantics(payload);
                }
            }
        }
        _ => return Err(session_error("source semantic kind differs")),
    };
    let payload: adam_protocol::DeliverPayload =
        serde_json::from_value(body).map_err(|_| session_error("source payload is malformed"))?;
    Ok(
        serde_json::json!({"payload":payload,"turnPolicy":command.and_then(|command| command.get("turnPolicy")),"taskDeliveryPolicy":command.and_then(|command| command.get("taskDeliveryPolicy"))}),
    )
}

fn register_deliveries(
    state: &mut SessionTerminalState,
    registered: &[SessionRegisteredDelivery],
    events: &[Event],
) -> StoreResult<()> {
    for delivery in registered {
        if delivery.delivery_id.is_empty() {
            return Err(session_error("empty public delivery identity"));
        }
        if let Some(existing) = state
            .deliveries
            .iter_mut()
            .find(|existing| existing.delivery_id == delivery.delivery_id)
        {
            if existing.principal != delivery.principal
                || existing.kind != delivery.kind
                || existing.channel != delivery.channel
                || source_auth(events, &state.session_run_id, &existing.sources[0])?
                    != source_auth(events, &state.session_run_id, &delivery.source)?
                || source_semantics(events, &state.session_run_id, &existing.sources[0])?
                    != source_semantics(events, &state.session_run_id, &delivery.source)?
            {
                return Err(session_error(
                    "public delivery alias has a different native owner or source",
                ));
            }
            if !existing.sources.contains(&delivery.source) {
                existing.sources.push(delivery.source.clone());
            }
        } else {
            state.deliveries.push(SessionTerminalDelivery {
                delivery_id: delivery.delivery_id.clone(),
                sources: vec![delivery.source.clone()],
                principal: delivery.principal.clone(),
                kind: delivery.kind,
                channel: delivery.channel.clone(),
                admitted: false,
                consumed_turn: None,
                settlement: None,
            });
        }
    }
    Ok(())
}

fn verify_completed<S: std::borrow::Borrow<Step>>(
    ready: &SessionTerminalReady,
    run_id: &str,
    events: &[Event],
    steps: &[S],
) -> StoreResult<()> {
    let mut sources = Vec::new();
    for step in steps {
        let step = step.borrow();
        let output = step.output.as_ref().unwrap_or(&JsonValue::Null);
        let proof = SessionSourceProof {
            input: session_value_identity(&step.input)?,
            output: session_value_identity(output)?,
        };
        let completed = events.iter().any(|e| {
            e.run_id == run_id
                && e.correlation_id.as_deref() == Some(&step.step_id)
                && matches!(&e.data, EventData::StepCompleted {result,..} if result == output)
        });
        sources.push(SessionStepSource {
            step: Arc::new(step.clone()),
            proof,
            completed,
        });
    }
    verify_completed_sources(ready, run_id, &sources)
}

fn verify_completed_sources(
    ready: &SessionTerminalReady,
    run_id: &str,
    sources: &[SessionStepSource],
) -> StoreResult<()> {
    if ready.sources.is_empty() {
        return Err(session_error(
            "terminal ready has no completed native source",
        ));
    }
    let mut ids = std::collections::HashSet::new();
    for source in &ready.sources {
        if !ids.insert(&source.step_id)
            || !sources
                .iter()
                .any(|native| native.step.run_id == run_id && native.matches(source))
        {
            return Err(session_error("completed native source differs"));
        }
    }
    Ok(())
}

/// Step existence and optional full step rows for Session terminal state folding.
///
/// Normal publications only verify that referenced `turn_id`s exist as steps of the run; full
/// decoded `Step` rows are needed only when `delta.ready` (or `RunCompleted`) verifies completed
/// sources.
#[derive(Clone, Copy)]
pub(crate) enum StepLookup<'a> {
    Full(&'a [Step]),
    Shared(&'a [Arc<Step>]),
    Sources(&'a [SessionStepSource]),
    Indexed {
        ids: &'a std::collections::HashSet<String>,
        sources: &'a [SessionStepSource],
    },
}

impl StepLookup<'_> {
    fn contains(&self, run_id: &str, step_id: &str) -> bool {
        match self {
            Self::Full(steps) => steps
                .iter()
                .any(|step| step.run_id == run_id && step.step_id == step_id),
            Self::Shared(steps) => steps
                .iter()
                .any(|step| step.run_id == run_id && step.step_id == step_id),
            Self::Sources(sources) => sources
                .iter()
                .any(|source| source.step.run_id == run_id && source.step.step_id == step_id),
            Self::Indexed { ids, .. } => ids.contains(step_id),
        }
    }

    fn verify_completed(
        &self,
        ready: &SessionTerminalReady,
        run_id: &str,
        events: &[Event],
    ) -> StoreResult<()> {
        match self {
            Self::Full(steps) => verify_completed(ready, run_id, events, steps),
            Self::Shared(steps) => verify_completed(ready, run_id, events, steps),
            Self::Sources(sources) | Self::Indexed { sources, .. } => {
                verify_completed_sources(ready, run_id, sources)
            }
        }
    }
}

impl SessionTerminalState {
    pub fn fold(
        run_id: &str,
        records: &[SessionJournalRecord],
        events: &[Event],
        steps: &[Step],
    ) -> StoreResult<Option<Self>> {
        Self::fold_from(run_id, None, 0, records, events, steps)
    }

    /// Continues a fold over `records`, which follow the `start` records already folded into
    /// `state`. Each new record is checked exactly as [`Self::fold`] checks it at that index.
    pub fn fold_from(
        run_id: &str,
        state: Option<Self>,
        start: usize,
        records: &[SessionJournalRecord],
        events: &[Event],
        steps: &[Step],
    ) -> StoreResult<Option<Self>> {
        Self::fold_from_with_lookup(
            run_id,
            state,
            start,
            records,
            events,
            StepLookup::Full(steps),
        )
    }

    /// Like [`Self::fold_from`], accepting shared [`Arc<Step>`] handles without cloning steps.
    pub fn fold_from_shared(
        run_id: &str,
        state: Option<Self>,
        start: usize,
        records: &[SessionJournalRecord],
        events: &[Event],
        steps: &[Arc<Step>],
    ) -> StoreResult<Option<Self>> {
        Self::fold_from_with_lookup(
            run_id,
            state,
            start,
            records,
            events,
            StepLookup::Shared(steps),
        )
    }

    pub fn fold_from_sources(
        run_id: &str,
        state: Option<Self>,
        start: usize,
        records: &[SessionJournalRecord],
        events: &[Event],
        sources: &[SessionStepSource],
    ) -> StoreResult<Option<Self>> {
        Self::fold_from_with_lookup(
            run_id,
            state,
            start,
            records,
            events,
            StepLookup::Sources(sources),
        )
    }

    pub(crate) fn fold_from_with_lookup(
        run_id: &str,
        mut state: Option<Self>,
        start: usize,
        records: &[SessionJournalRecord],
        events: &[Event],
        steps: StepLookup<'_>,
    ) -> StoreResult<Option<Self>> {
        for (index, record) in records.iter().enumerate() {
            let index = start + index;
            match record {
                SessionJournalRecord::NativeStart(native) => {
                    if state.is_some() || index != 0 {
                        return Err(session_error("duplicate or displaced native baseline"));
                    }
                    let event = session_event(events, run_id, &native.event_id)?;
                    if event.slot != native.event_slot
                        || !matches!(event.data, EventData::RunCreated { .. })
                        || !native.appends.is_empty()
                        || !native.close.is_empty()
                    {
                        return Err(session_error("invalid native baseline"));
                    }
                    if !events.iter().any(|created| created.run_id == run_id && created.correlation_id.as_deref() == Some(crate::ids::start_hook_id(run_id).as_str()) && matches!(&created.data,EventData::HookCreated {purpose:Some(HookPurpose::SessionInbox),metadata:Some(metadata),is_system:true,is_webhook:false,..} if metadata.get("sessionId").and_then(JsonValue::as_str) == Some(run_id))) { return Err(session_error("baseline native SessionInbox source is absent")); }
                    verify_registered(run_id, event, true, &native.registered)?;
                    let mut baseline = Self {
                        schema: 1,
                        session_run_id: run_id.to_string(),
                        run_created_event_id: event.event_id.clone(),
                        started: false,
                        closed: false,
                        deliveries: Vec::new(),
                        turns: Vec::new(),
                        interactions: Vec::new(),
                        ready: None,
                        private_tail: index as i64,
                    };
                    register_deliveries(&mut baseline, &native.registered, events)?;
                    state = Some(baseline);
                }
                SessionJournalRecord::NativeIngress(native) => {
                    let state = state
                        .as_mut()
                        .ok_or_else(|| session_error("ingress precedes native baseline"))?;
                    if state.closed || !native.appends.is_empty() || !native.close.is_empty() {
                        return Err(session_error("invalid native ingress receipt"));
                    }
                    let event = session_event(events, run_id, &native.event_id)?;
                    if event.slot != native.event_slot {
                        return Err(session_error("ingress slot differs"));
                    }
                    verify_native_inbox(run_id, event, events)?;
                    verify_registered(run_id, event, false, &native.registered)?;
                    register_deliveries(state, &native.registered, events)?;
                }
                SessionJournalRecord::Publication(publication) => {
                    if let Some(state) = state.as_mut() {
                        let transition =
                            SessionPublicationTerminal::parse(&publication.transition)?;
                        state.apply(&transition.terminal, events, steps)?;
                    }
                }
                SessionJournalRecord::NativeTerminal(native) => {
                    let state = state.as_mut().ok_or_else(|| {
                        session_error("terminal receipt precedes native baseline")
                    })?;
                    let event = session_event(events, run_id, &native.event_id)?;
                    if state.closed
                        || event.slot != native.event_slot
                        || !matches!(
                            event.data,
                            EventData::RunCompleted { .. }
                                | EventData::RunFailed { .. }
                                | EventData::RunCancelled { .. }
                        )
                    {
                        return Err(session_error("invalid native terminal receipt"));
                    }
                    state.closed = true;
                }
            }
            if let Some(state) = state.as_mut() {
                state.private_tail = index as i64;
            }
        }
        Ok(state)
    }

    fn apply(
        &mut self,
        delta: &SessionTerminalDelta,
        events: &[Event],
        steps: StepLookup<'_>,
    ) -> StoreResult<()> {
        if self.closed {
            return Err(session_error("Session publication is closed"));
        }
        if delta.started {
            if self.started {
                return Err(session_error("Session started twice"));
            }
            self.started = true;
        }
        if !self.started
            && (!delta.admitted.is_empty()
                || !delta.consumed.is_empty()
                || !delta.settled.is_empty())
        {
            return Err(session_error("delivery transition precedes Session start"));
        }
        for id in &delta.admitted {
            let delivery = self
                .deliveries
                .iter_mut()
                .find(|delivery| &delivery.delivery_id == id)
                .ok_or_else(|| session_error("admission lacks native registration"))?;
            if delivery.admitted {
                return Err(session_error("delivery admitted twice"));
            }
            delivery.admitted = true;
        }
        for consumption in &delta.consumed {
            let delivery = self
                .deliveries
                .iter_mut()
                .find(|delivery| delivery.delivery_id == consumption.delivery_id)
                .ok_or_else(|| session_error("consumption lacks native registration"))?;
            if !delivery.admitted
                || delivery.kind == SessionProjectionKind::UnsupportedControl
                || delivery.consumed_turn.is_some()
                || delivery.settlement.is_some()
                || !steps.contains(&self.session_run_id, &consumption.turn_id)
            {
                return Err(session_error("consumption lacks its actual native turn"));
            }
            delivery.consumed_turn = Some(consumption.turn_id.clone());
            if !self
                .turns
                .iter()
                .any(|turn| turn.turn_id == consumption.turn_id)
            {
                self.turns.push(SessionTerminalTurn {
                    turn_id: consumption.turn_id.clone(),
                    settled: false,
                });
            }
        }
        for turn in &delta.turns {
            if !steps.contains(&self.session_run_id, &turn.turn_id) {
                return Err(session_error("turn lacks native source"));
            }
            if let Some(existing) = self
                .turns
                .iter_mut()
                .find(|existing| existing.turn_id == turn.turn_id)
            {
                if existing.settled {
                    return Err(session_error("settled turn changed"));
                }
                existing.settled = turn.settled;
            } else {
                self.turns.push(turn.clone());
            }
        }
        for interaction in &delta.interactions {
            if !self
                .turns
                .iter()
                .any(|turn| turn.turn_id == interaction.turn_id)
                || interaction.interaction_id.is_empty()
                || interaction.task_id.as_ref().is_some_and(String::is_empty)
            {
                return Err(session_error("interaction lacks an actual native turn"));
            }
            if let Some(existing) = self
                .interactions
                .iter_mut()
                .find(|existing| existing.interaction_id == interaction.interaction_id)
            {
                if existing.settled
                    || existing.turn_id != interaction.turn_id
                    || existing.task_id != interaction.task_id
                {
                    return Err(session_error(
                        "interaction owner differs or already settled",
                    ));
                }
                existing.settled = interaction.settled;
            } else {
                self.interactions.push(interaction.clone());
            }
        }
        for settlement in &delta.settled {
            verify_unsupported_settlement(
                &self.session_run_id,
                &self.deliveries,
                settlement,
                events,
            )?;
            self.settle(settlement)?;
        }
        if let Some(ready) = &delta.ready {
            steps.verify_completed(ready, &self.session_run_id, events)?;
            if self.ready.is_some() {
                return Err(session_error("terminal ready changed"));
            }
            for turn in &ready.turns {
                if !ready
                    .sources
                    .iter()
                    .any(|source| source.step_id == turn.turn_id)
                    || self
                        .turns
                        .iter()
                        .any(|existing| existing.turn_id == turn.turn_id && existing.settled)
                {
                    return Err(session_error(
                        "terminal ready turn has no unsettled completed native source",
                    ));
                }
            }
            let mut proposed = self.clone();
            // The actual native terminal transaction admits retained registrations before
            // applying Ready decisions. Simulate only that future validation here; the
            // current state and public facts remain unchanged until the terminal event.
            for delivery in &mut proposed.deliveries {
                delivery.admitted = true;
            }
            for decision in &ready.decisions {
                verify_unsupported_settlement(
                    &self.session_run_id,
                    &self.deliveries,
                    decision,
                    events,
                )?;
                proposed.settle(decision)?;
            }
            self.ready = Some(ready.clone());
        }
        Ok(())
    }

    fn settle(&mut self, settlement: &SessionDeliverySettlement) -> StoreResult<()> {
        let delivery = self
            .deliveries
            .iter_mut()
            .find(|delivery| delivery.delivery_id == settlement.delivery_id)
            .ok_or_else(|| session_error("settlement lacks native registration"))?;
        if !delivery.admitted
            || delivery.settlement.is_some()
            || settlement.turn_id != delivery.consumed_turn
        {
            return Err(session_error("settlement owner differs"));
        }
        if matches!(
            settlement.outcome,
            adam_protocol::DeliveryOutcome::Handled | adam_protocol::DeliveryOutcome::AwaitingInput
        ) && settlement.turn_id.is_none()
        {
            return Err(session_error("handled delivery has no actual turn"));
        }
        delivery.settlement = Some(settlement.clone());
        Ok(())
    }
}

pub(crate) fn validate_session_transition(
    state: Option<SessionTerminalState>,
    request: &OwnedPublication,
    events: &[Event],
    steps: &[Step],
) -> StoreResult<()> {
    validate_session_transition_with_lookup(state, request, events, StepLookup::Full(steps))
}

pub(crate) fn validate_session_transition_with_lookup(
    state: Option<SessionTerminalState>,
    request: &OwnedPublication,
    events: &[Event],
    steps: StepLookup<'_>,
) -> StoreResult<()> {
    let Some(mut state) = state else {
        return Ok(());
    };
    let transition = SessionPublicationTerminal::parse(&request.transition)?;
    if request
        .close
        .iter()
        .any(|name| name == SESSION_LINES_STREAM)
    {
        return Err(session_error(
            "only the actual native terminal event can close Session lines",
        ));
    }
    let mut facts = Vec::new();
    for append in request
        .appends
        .iter()
        .filter(|append| append.name == SESSION_LINES_STREAM)
    {
        for bytes in &append.chunks {
            let value: JsonValue = serde_json::from_slice(bytes)
                .map_err(|_| session_error("malformed modern line"))?;
            if let Some(records) = value.get("facts").and_then(JsonValue::as_array) {
                facts.extend(records.iter().cloned());
            }
        }
    }
    if facts
        .iter()
        .any(|fact| fact.get("type").and_then(JsonValue::as_str) == Some("session.ended"))
    {
        return Err(session_error(
            "Session end must share the actual native terminal commit",
        ));
    }
    let required: Vec<_> = transition
        .terminal
        .admitted
        .iter()
        .map(|id| ("delivery.admitted", "deliveryId", id.as_str()))
        .chain(transition.terminal.consumed.iter().map(|entry| {
            (
                "delivery.consumed",
                "deliveryId",
                entry.delivery_id.as_str(),
            )
        }))
        .chain(
            transition
                .terminal
                .settled
                .iter()
                .map(|entry| ("delivery.settled", "deliveryId", entry.delivery_id.as_str())),
        )
        .collect();
    if required.iter().any(|(kind, field, id)| {
        !facts.iter().any(|fact| {
            fact.get("type").and_then(JsonValue::as_str) == Some(*kind)
                && fact
                    .get("data")
                    .and_then(|data| data.get(*field))
                    .and_then(JsonValue::as_str)
                    == Some(*id)
        })
    }) {
        return Err(session_error(
            "private transition has no matching physical modern fact",
        ));
    }
    for fact in &facts {
        let kind = fact.get("type").and_then(JsonValue::as_str).unwrap_or("");
        let data = fact.get("data").unwrap_or(&JsonValue::Null);
        let id = data.get("deliveryId").and_then(JsonValue::as_str);
        match kind {
            "session.started" if !transition.terminal.started => {
                return Err(session_error(
                    "Session start is absent from private transition",
                ));
            }
            "delivery.admitted"
                if !transition
                    .terminal
                    .admitted
                    .iter()
                    .any(|entry| Some(entry.as_str()) == id) =>
            {
                return Err(session_error("admission is absent from private transition"));
            }
            "delivery.admitted" => {
                let delivery = state
                    .deliveries
                    .iter()
                    .find(|delivery| Some(delivery.delivery_id.as_str()) == id)
                    .ok_or_else(|| session_error("admission lacks native registration"))?;
                if let Some(control) =
                    unsupported_control_source(&state.session_run_id, delivery, events)?
                    && data
                        .get("source")
                        .and_then(|source| source.get("control"))
                        .and_then(JsonValue::as_str)
                        != Some(control.kind.as_str())
                {
                    return Err(session_error(
                        "unsupported control admission name differs from native source",
                    ));
                }
            }
            "delivery.consumed" => {
                let turn = data.get("turnId").and_then(JsonValue::as_str);
                if !data.get("parts").is_some_and(JsonValue::is_array)
                    || !transition.terminal.consumed.iter().any(|entry| {
                        Some(entry.delivery_id.as_str()) == id
                            && Some(entry.turn_id.as_str()) == turn
                    })
                {
                    return Err(session_error("consumption differs from private transition"));
                }
            }
            "delivery.settled" => {
                let decision = transition
                    .terminal
                    .settled
                    .iter()
                    .find(|entry| Some(entry.delivery_id.as_str()) == id)
                    .ok_or_else(|| session_error("settlement is absent from private transition"))?;
                let outcome = serde_json::to_value(decision.outcome)
                    .map_err(|_| session_error("invalid delivery outcome"))?;
                if data.get("outcome") != Some(&outcome)
                    || data.get("turnId").and_then(JsonValue::as_str) != decision.turn_id.as_deref()
                    || data.get("reason").and_then(JsonValue::as_str) != decision.reason.as_deref()
                {
                    return Err(session_error(
                        "settlement bytes differ from private transition",
                    ));
                }
            }
            "interaction.opened" | "interaction.settled" => {
                let id = data.get("interactionId").and_then(JsonValue::as_str);
                let turn = fact
                    .get("scope")
                    .and_then(|scope| scope.get("turnId"))
                    .and_then(JsonValue::as_str);
                if !transition.terminal.interactions.iter().any(|entry| {
                    Some(entry.interaction_id.as_str()) == id
                        && (if let Some(task) = entry.task_id.as_deref() {
                            turn.is_none() && fact["scope"]["taskId"].as_str() == Some(task)
                        } else {
                            Some(entry.turn_id.as_str()) == turn
                                && fact["scope"].get("taskId").is_none()
                        })
                        && entry.settled == (kind == "interaction.settled")
                }) {
                    return Err(session_error("interaction differs from private transition"));
                }
            }
            _ => {}
        }
    }
    if transition.terminal.started
        && !facts
            .iter()
            .any(|fact| fact.get("type").and_then(JsonValue::as_str) == Some("session.started"))
    {
        return Err(session_error("private Session start has no public fact"));
    }
    state.apply(&transition.terminal, events, steps)
}

pub(crate) fn verify_terminal_records(
    run: &WorkflowRun,
    records: &[SessionJournalRecord],
    events: &[Event],
    steps: &[Step],
) -> StoreResult<()> {
    verify_terminal_records_with_lookup(run, records, events, StepLookup::Full(steps))
}

pub(crate) fn verify_terminal_records_with_lookup(
    run: &WorkflowRun,
    records: &[SessionJournalRecord],
    events: &[Event],
    steps: StepLookup<'_>,
) -> StoreResult<()> {
    if !run.is_terminal() {
        return Err(session_error("native run has not terminated"));
    }
    if run.expired_at.is_some() || records.is_empty() {
        return Ok(());
    }
    let state =
        SessionTerminalState::fold_from_with_lookup(&run.run_id, None, 0, records, events, steps)?
            .ok_or_else(|| session_error("native Session baseline is missing"))?;
    let Some(SessionJournalRecord::NativeTerminal(actual)) = records.last() else {
        return Err(session_error("native terminal receipt is absent"));
    };
    let event = session_event(events, &run.run_id, &actual.event_id)?;
    let matches_run = match (&event.data, run.status) {
        (EventData::RunCompleted { output }, RunStatus::Completed) => output == &run.output,
        (EventData::RunFailed { error, error_code }, RunStatus::Failed) => {
            run.error.as_ref() == Some(error) && &run.error_code == error_code
        }
        (EventData::RunCancelled { cancel_reason }, RunStatus::Cancelled) => {
            &run.cancel_reason == cancel_reason
        }
        _ => false,
    };
    if !matches_run {
        return Err(session_error(
            "native terminal event differs from actual run",
        ));
    }
    if !state.closed || actual.close != [SESSION_LINES_STREAM] {
        return Err(session_error("native terminal closure differs"));
    }
    let prior = SessionTerminalState::fold_from_with_lookup(
        &run.run_id,
        None,
        0,
        &records[..records.len() - 1],
        events,
        steps,
    )?;
    let expected = prepare_session_native_record_with_state(
        run,
        event,
        None,
        &CreateEventParams::default(),
        None,
        &records[..records.len() - 1],
        prior,
        events,
        steps,
    )?
    .ok_or_else(|| session_error("native terminal source cannot be reconstructed"))?;
    let SessionJournalRecord::NativeTerminal(mut expected) = expected else {
        return Err(session_error("native terminal source kind differs"));
    };
    expected.ranges = actual.ranges.clone();
    if &expected != actual {
        return Err(session_error("native terminal receipt bytes differ"));
    }
    Ok(())
}

fn session_fact(
    record_type: &str,
    data: JsonValue,
    turn_id: Option<&str>,
) -> StoreResult<JsonValue> {
    serde_json::to_value(adam_protocol::SessionRecord {
        record_type: record_type.to_string(),
        data,
        scope: turn_id.map(|turn_id| adam_protocol::SessionScope {
            turn_id: Some(turn_id.to_string()),
            ..Default::default()
        }),
    })
    .map_err(|_| session_error("terminal fact could not be encoded"))
}

#[derive(serde::Serialize)]
struct AdmissionPrincipal<'a> {
    id: &'a str,
    #[serde(rename = "type")]
    principal_type: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    issuer: Option<&'a str>,
}

fn wire_principal(principal: &SessionProjectionPrincipal) -> AdmissionPrincipal<'_> {
    AdmissionPrincipal {
        id: &principal.id,
        principal_type: &principal.principal_type,
        issuer: principal.issuer.as_deref(),
    }
}

#[derive(serde::Serialize)]
#[serde(untagged)]
enum AdmissionSource<'a> {
    Channel { channel: &'a str },
    Control { control: SessionProjectionKind },
}

fn wire_source(delivery: &SessionTerminalDelivery) -> Option<AdmissionSource<'_>> {
    match delivery.kind {
        SessionProjectionKind::Cancel
        | SessionProjectionKind::Clear
        | SessionProjectionKind::Compact
        | SessionProjectionKind::End => Some(AdmissionSource::Control {
            control: delivery.kind,
        }),
        SessionProjectionKind::UnsupportedControl => None,
        SessionProjectionKind::Send | SessionProjectionKind::Respond => delivery
            .channel
            .as_deref()
            .map(|channel| AdmissionSource::Channel { channel }),
    }
}

fn admission_fact(
    run_id: &str,
    delivery: &SessionTerminalDelivery,
    events: &[Event],
) -> StoreResult<JsonValue> {
    let mut data = serde_json::json!({"deliveryId":delivery.delivery_id});
    if let Some(principal) = &delivery.principal {
        data["principal"] = serde_json::to_value(wire_principal(principal))
            .map_err(|_| session_error("admission principal could not be encoded"))?;
    }
    if let Some(control) = unsupported_control_source(run_id, delivery, events)? {
        data["source"] = serde_json::json!({"control":control.kind});
    } else if let Some(source) = wire_source(delivery) {
        data["source"] = serde_json::to_value(source)
            .map_err(|_| session_error("admission source could not be encoded"))?;
    }
    session_fact("delivery.admitted", data, None)
}

fn settlement_fact(decision: &SessionDeliverySettlement) -> StoreResult<JsonValue> {
    let mut data =
        serde_json::json!({"deliveryId":decision.delivery_id,"outcome":decision.outcome});
    if let Some(turn_id) = &decision.turn_id {
        data["turnId"] = serde_json::json!(turn_id);
    }
    if let Some(reason) = &decision.reason {
        data["reason"] = serde_json::json!(reason);
    }
    session_fact("delivery.settled", data, decision.turn_id.as_deref())
}

pub(crate) fn may_publish_session_native_record(
    event: &Event,
    hook: Option<&Hook>,
    projection: Option<&NativeSessionEventProjection>,
) -> bool {
    projection.is_some()
        || match &event.data {
            EventData::RunCompleted { .. }
            | EventData::RunFailed { .. }
            | EventData::RunCancelled { .. } => true,
            // A missing hook must still be resolved by the backend before deciding.
            EventData::HookReceived { .. } => {
                hook.is_none_or(|hook| hook.purpose == Some(HookPurpose::SessionInbox))
            }
            _ => false,
        }
}

/// Returns the `step_id`s of `ready.sources` referenced by a serialized publication transition,
/// if any. Normal turn publications carry no `ready` block and return an empty list.
pub(crate) fn transition_ready_step_ids(transition: &[u8]) -> Vec<String> {
    SessionPublicationTerminal::parse(transition)
        .ok()
        .and_then(|parsed| parsed.terminal.ready)
        .map(|ready| {
            ready
                .sources
                .into_iter()
                .map(|source| source.step_id)
                .collect()
        })
        .unwrap_or_default()
}

#[expect(
    clippy::too_many_arguments,
    reason = "keeps exact native transaction and fresh journal/event/step inputs explicit without another publication carrier"
)]
pub(crate) fn prepare_session_native_record(
    run: &WorkflowRun,
    event: &Event,
    hook: Option<&Hook>,
    params: &CreateEventParams,
    projection: Option<&NativeSessionEventProjection>,
    records: &[SessionJournalRecord],
    events: &[Event],
    steps: &[Step],
) -> StoreResult<Option<SessionJournalRecord>> {
    if !may_publish_session_native_record(event, hook, projection) {
        return Ok(None);
    }
    let state = SessionTerminalState::fold(&run.run_id, records, events, steps)?;
    prepare_session_native_record_with_state(
        run,
        event,
        hook,
        params,
        projection,
        records,
        state,
        events,
        StepLookup::Full(steps),
    )
}

#[expect(
    clippy::too_many_arguments,
    reason = "keeps exact native transaction and pre-folded journal state explicit without another publication carrier"
)]
pub(crate) fn prepare_session_native_record_with_state(
    run: &WorkflowRun,
    event: &Event,
    hook: Option<&Hook>,
    params: &CreateEventParams,
    projection: Option<&NativeSessionEventProjection>,
    records: &[SessionJournalRecord],
    state: Option<SessionTerminalState>,
    events: &[Event],
    steps: StepLookup<'_>,
) -> StoreResult<Option<SessionJournalRecord>> {
    if !may_publish_session_native_record(event, hook, projection) {
        return Ok(None);
    }
    let derived = if projection.is_none()
        && state.is_some()
        && hook.is_some_and(|hook| hook.purpose == Some(HookPurpose::SessionInbox))
    {
        match &event.data {
            EventData::HookReceived { payload, .. } => derive_session_ingress(payload)?,
            _ => None,
        }
    } else {
        None
    };
    let projection = projection.or(derived.as_ref());
    let index = state.as_ref().map_or(records.len() as u64, |state| {
        (state.private_tail + 1) as u64
    });
    let mut record = SessionNativePublicationRecord {
        version: 1,
        event_id: event.event_id.clone(),
        event_slot: event.slot,
        receipt_index: index,
        registered: Vec::new(),
        appends: Vec::new(),
        ranges: Vec::new(),
        close: Vec::new(),
    };
    if let Some(projection) = projection {
        return match projection {
            NativeSessionEventProjection::Start(start) => {
                let EventData::RunCreated { input, .. } = &event.data else {
                    return Err(session_error("Session baseline requires RunCreated"));
                };
                let claim = params
                    .start_hook
                    .as_ref()
                    .ok_or_else(|| session_error("Session baseline requires atomic start hook"))?;
                let hook = hook.ok_or_else(|| session_error("Session baseline hook is absent"))?;
                if state.is_some()
                    || start.original_input != *input
                    || claim.purpose != HookPurpose::SessionInbox
                    || hook.purpose != Some(HookPurpose::SessionInbox)
                    || hook.run_id != run.run_id
                    || hook
                        .metadata
                        .as_ref()
                        .and_then(|metadata| metadata.get("sessionId"))
                        .and_then(JsonValue::as_str)
                        != Some(run.run_id.as_str())
                    || input
                        .get("serializedContext")
                        .and_then(|context| context.get("eve.sessionId"))
                        .and_then(JsonValue::as_str)
                        .is_some_and(|id| id != run.run_id)
                {
                    return Err(session_error(
                        "Session baseline does not match actual native start",
                    ));
                }
                let has_input = input
                    .get("input")
                    .and_then(|input| input.get("message"))
                    .is_some_and(|message| !message.is_null());
                if start.initial.len() != usize::from(has_input) {
                    return Err(session_error(
                        "initial Session commands are not fully registered",
                    ));
                }
                record.registered = register_items(&run.run_id, event, true, &start.initial)?;
                Ok(Some(SessionJournalRecord::NativeStart(record)))
            }
            NativeSessionEventProjection::Ingress(ingress) => {
                let state =
                    state.ok_or_else(|| session_error("Session baseline is unavailable"))?;
                let EventData::HookReceived { payload, token, .. } = &event.data else {
                    return Err(session_error(
                        "Session ingress requires guarded SessionInbox event",
                    ));
                };
                let hook =
                    hook.ok_or_else(|| session_error("native SessionInbox hook is absent"))?;
                verify_native_inbox(&run.run_id, event, events)?;
                if state.closed
                    || ingress.original_payload != *payload
                    || hook.purpose != Some(HookPurpose::SessionInbox)
                    || hook.run_id != run.run_id
                    || event.correlation_id.as_deref() != Some(hook.hook_id.as_str())
                    || token.as_deref() != Some(hook.token.as_str())
                    || hook
                        .metadata
                        .as_ref()
                        .and_then(|metadata| metadata.get("sessionId"))
                        .and_then(JsonValue::as_str)
                        != Some(run.run_id.as_str())
                {
                    return Err(session_error(
                        "Session ingress does not match actual native hook",
                    ));
                }
                let Some(NativeSessionEventProjection::Ingress(expected)) =
                    derive_session_ingress(payload)?
                else {
                    return Err(session_error(
                        "native command has no supported public projection",
                    ));
                };
                if ingress != &expected {
                    return Err(session_error(
                        "typed ingress omits or changes actual native command projection",
                    ));
                }
                record.registered = register_items(&run.run_id, event, false, &ingress.deliveries)?;
                if let Some(existing) = records.iter().find_map(|entry| match entry {
                    SessionJournalRecord::NativeIngress(existing)
                        if existing.event_id == event.event_id =>
                    {
                        Some(existing)
                    }
                    _ => None,
                }) {
                    if existing.registered != record.registered || existing.event_slot != event.slot
                    {
                        return Err(session_error("repeated native ingress projection differs"));
                    }
                    return Ok(None);
                }

                let mut proposed = state;
                register_deliveries(&mut proposed, &record.registered, events)?;
                Ok(Some(SessionJournalRecord::NativeIngress(record)))
            }
        };
    }
    let Some(mut state) = state else {
        return Ok(None);
    };
    if !matches!(
        event.data,
        EventData::RunCompleted { .. }
            | EventData::RunFailed { .. }
            | EventData::RunCancelled { .. }
    ) {
        return Ok(None);
    }
    if state.closed {
        return Err(session_error("conflicting native terminal source"));
    }
    let mut facts = Vec::new();
    if !state.started {
        facts.push(session_fact(
            "session.started",
            serde_json::json!({}),
            None,
        )?);
        state.started = true;
    }
    for delivery in &mut state.deliveries {
        if !delivery.admitted {
            facts.push(admission_fact(&run.run_id, delivery, events)?);
            delivery.admitted = true;
        }
    }
    let (outcome, error) = match &event.data {
        EventData::RunCompleted { output } => {
            let ready = state
                .ready
                .clone()
                .ok_or_else(|| session_error("completed Session lacks verified terminal ready"))?;
            steps.verify_completed(&ready, &run.run_id, events)?;
            if output.as_ref() != Some(&ready.expected_entry_result) {
                return Err(session_error(
                    "entry result differs from verified terminal ready",
                ));
            }
            for part in &ready.parts {
                let (id, turn, kind, value) = match part {
                    SessionReplyPart::Text {
                        part_id,
                        turn_id,
                        text,
                    } => (part_id, turn_id, "text", serde_json::json!(text)),
                    SessionReplyPart::Result {
                        part_id,
                        turn_id,
                        value,
                    } => (part_id, turn_id, "result", value.clone()),
                };
                if !ready.sources.iter().any(|source| &source.step_id == turn) {
                    return Err(session_error("terminal reply lacks actual completed turn"));
                }
                facts.push(session_fact(
                    "content.completed",
                    serde_json::json!({"partId":id,"kind":kind,"phase":"reply","value":value}),
                    Some(turn),
                )?);
            }
            for decision in &ready.decisions {
                state.settle(decision)?;
                facts.push(settlement_fact(decision)?);
            }
            for turn in &ready.turns {
                if !ready
                    .sources
                    .iter()
                    .any(|source| source.step_id == turn.turn_id)
                {
                    return Err(session_error("terminal turn lacks completed source"));
                }
                let mut data = serde_json::json!({"turnId":turn.turn_id,"outcome":turn.outcome,"reply":turn.reply});
                if let Some(error) = &turn.error {
                    data["error"] = serde_json::json!(error);
                }
                facts.push(session_fact("turn.settled", data, Some(&turn.turn_id))?);
            }
            if state
                .deliveries
                .iter()
                .any(|delivery| delivery.settlement.is_none())
            {
                return Err(session_error(
                    "completed Session has unresolved accepted delivery",
                ));
            }
            (ready.outcome, ready.error)
        }
        EventData::RunFailed { error, error_code } => {
            let public = adam_protocol::DeliveryErrorInfo::new(
                error_code
                    .as_deref()
                    .or(error.code.as_deref())
                    .unwrap_or("WORKFLOW_EXECUTION_FAILED"),
                "Agent workflow failed. Inspect the private session trace for details.",
            );
            for delivery in &mut state.deliveries {
                if delivery.settlement.is_none() {
                    let unsupported = unsupported_control_source(&run.run_id, delivery, events)?;
                    let decision = SessionDeliverySettlement {
                        delivery_id: delivery.delivery_id.clone(),
                        outcome: adam_protocol::DeliveryOutcome::Failed,
                        turn_id: delivery.consumed_turn.clone(),
                        reason: Some(unsupported.as_ref().map_or_else(
                            || public.message.clone(),
                            |control| control.reason.clone(),
                        )),
                        error: if unsupported.is_some() {
                            None
                        } else {
                            Some(public.clone())
                        },
                    };
                    facts.push(settlement_fact(&decision)?);
                    delivery.settlement = Some(decision);
                }
            }
            for turn in &state.turns {
                if !turn.settled {
                    facts.push(session_fact("turn.settled", serde_json::json!({"turnId":turn.turn_id,"outcome":"failed","error":public}), Some(&turn.turn_id))?);
                }
            }
            (SessionTerminalOutcome::Failed, Some(public))
        }
        EventData::RunCancelled { .. } => {
            for delivery in &mut state.deliveries {
                if delivery.settlement.is_none() {
                    let unsupported = unsupported_control_source(&run.run_id, delivery, events)?;
                    let decision = SessionDeliverySettlement {
                        delivery_id: delivery.delivery_id.clone(),
                        outcome: if unsupported.is_some() {
                            adam_protocol::DeliveryOutcome::Failed
                        } else if delivery.consumed_turn.is_some() {
                            adam_protocol::DeliveryOutcome::Handled
                        } else {
                            adam_protocol::DeliveryOutcome::Ignored
                        },
                        turn_id: delivery.consumed_turn.clone(),
                        reason: unsupported.map(|control| control.reason),
                        error: None,
                    };
                    facts.push(settlement_fact(&decision)?);
                    delivery.settlement = Some(decision);
                }
            }
            for turn in &state.turns {
                if !turn.settled {
                    facts.push(session_fact(
                        "turn.settled",
                        serde_json::json!({"turnId":turn.turn_id,"outcome":"cancelled"}),
                        Some(&turn.turn_id),
                    )?);
                }
            }
            (SessionTerminalOutcome::Completed, None)
        }
        _ => unreachable!("terminal checked"),
    };
    for interaction in &state.interactions {
        if !interaction.settled {
            let mut value = session_fact(
                "interaction.settled",
                serde_json::json!({"interactionId":interaction.interaction_id,"outcome":"withdrawn"}),
                interaction
                    .task_id
                    .is_none()
                    .then_some(interaction.turn_id.as_str()),
            )?;
            if let Some(task) = &interaction.task_id {
                value["scope"] = serde_json::json!({"taskId":task});
            }
            facts.push(value);
        }
    }
    let mut data = serde_json::json!({"outcome":outcome});
    if let Some(error) = error {
        data["error"] = serde_json::json!(error);
    }
    facts.push(session_fact("session.ended", data, None)?);
    let bytes = adam_protocol::encode_session_line(&adam_protocol::StoredSessionLine::Commit(
        adam_protocol::CommitLine {
            at: event.created_at.to_rfc3339(),
            facts,
        },
    ))
    .map_err(|_| session_error("terminal line exceeds the supported format"))?;
    record.appends.push(PublicationStoredAppend {
        name: SESSION_LINES_STREAM.to_string(),
        chunks: vec![bytes],
    });
    record.close.push(SESSION_LINES_STREAM.to_string());
    Ok(Some(SessionJournalRecord::NativeTerminal(record)))
}
/// Filters for [`WorldStore::list_runs`].
#[derive(Clone, Debug, Default)]
pub struct ListRunsParams {
    pub workflow_name: Option<String>,
    pub status: Option<RunStatus>,
    pub deployment_id: Option<String>,
    pub limit: usize,
    /// Continue after this run id (newest-first ordering).
    pub cursor: Option<String>,
}

#[derive(Clone, Debug, Default)]
pub struct Page<T> {
    pub data: Vec<T>,
    pub cursor: Option<String>,
    pub has_more: bool,
}

/// A run claimed by a worker for execution.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RunLease {
    pub run_id: String,
    pub worker_id: String,
    /// Stable for one acquisition, including renewals and live same-worker reentry.
    pub generation: String,
    pub expires_at: DateTime<Utc>,
}

/// Captured native authority for an executor or one exact step attempt.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExecutionOwner {
    pub lease: RunLease,
    pub step: Option<StepAttempt>,
}

/// The materialized step attempt an owned mutation must still belong to.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StepAttempt {
    pub step_id: String,
    pub attempt: u32,
}

/// Required fields for an owned mutation, without materializing unrelated Step payloads.
/// This projection checks ownership metadata and JSON syntax, not payload schema or depth.
#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct StepExecutionMetadata<'a> {
    #[serde(borrow)]
    run_id: std::borrow::Cow<'a, str>,
    #[serde(borrow)]
    step_id: std::borrow::Cow<'a, str>,
    #[serde(deserialize_with = "deserialize_step_status")]
    status: StepStatus,
    attempt: u32,
}

fn deserialize_step_status<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<StepStatus, D::Error> {
    let status = <String as serde::Deserialize>::deserialize(deserializer)?;
    match status.as_str() {
        "pending" => Ok(StepStatus::Pending),
        "running" => Ok(StepStatus::Running),
        "completed" => Ok(StepStatus::Completed),
        "failed" => Ok(StepStatus::Failed),
        "cancelled" => Ok(StepStatus::Cancelled),
        _ => Err(serde::de::Error::unknown_variant(
            &status,
            &["pending", "running", "completed", "failed", "cancelled"],
        )),
    }
}

impl<'a> From<&'a Step> for StepExecutionMetadata<'a> {
    fn from(step: &'a Step) -> Self {
        Self {
            run_id: std::borrow::Cow::Borrowed(&step.run_id),
            step_id: std::borrow::Cow::Borrowed(&step.step_id),
            status: step.status,
            attempt: step.attempt,
        }
    }
}

impl ExecutionOwner {
    pub(crate) fn validate_step(
        &self,
        step: Option<&Step>,
        request: Option<&CreateEvent>,
    ) -> StoreResult<()> {
        let metadata = step.map(StepExecutionMetadata::from);
        self.validate_step_metadata(metadata.as_ref(), request)
    }

    pub(crate) fn validate_step_metadata(
        &self,
        step: Option<&StepExecutionMetadata<'_>>,
        request: Option<&CreateEvent>,
    ) -> StoreResult<()> {
        let lifecycle = request.is_some_and(|request| {
            matches!(
                request.data,
                EventData::StepStarted { .. }
                    | EventData::StepCompleted { .. }
                    | EventData::StepRetrying { .. }
                    | EventData::StepFailed { .. }
            )
        });
        let Some(owner) = &self.step else {
            return if lifecycle {
                Err(WorldError::ExecutionOwnershipLost)
            } else {
                Ok(())
            };
        };
        let native = step.ok_or(WorldError::ExecutionOwnershipLost)?;
        if owner.attempt == 0
            || owner.step_id.is_empty()
            || native.step_id.as_ref() != owner.step_id
            || native.run_id.as_ref() != self.lease.run_id
        {
            return Err(WorldError::ExecutionOwnershipLost);
        }
        if let Some(request) = request {
            if lifecycle && request.correlation_id.as_deref() != Some(owner.step_id.as_str()) {
                return Err(WorldError::ExecutionOwnershipLost);
            }
            if let EventData::StepStarted { attempt, .. } = &request.data {
                return if *attempt == Some(owner.attempt)
                    && !native.status.is_terminal()
                    && native.attempt.checked_add(1) == Some(owner.attempt)
                {
                    Ok(())
                } else {
                    Err(WorldError::ExecutionOwnershipLost)
                };
            }
        }
        if native.status == StepStatus::Running && native.attempt == owner.attempt {
            Ok(())
        } else {
            Err(WorldError::ExecutionOwnershipLost)
        }
    }
}

/// Something changed in the store; listeners refresh from the log rather than trusting payloads.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StoreNotice {
    /// A new event landed at `slot` for `run_id`.
    RunEvent {
        run_id: String,
        slot: u64,
        event_type: EventType,
    },
    /// A run became claimable (created, woken by an external event, or its lease was released).
    RunDue {
        run_id: String,
    },
    /// A chunk landed on a stream.
    StreamChunk {
        run_id: String,
        name: String,
        index: u64,
    },
    StreamClosed {
        run_id: String,
        name: String,
    },
}

/// Storage for the engine. Implementations must make every method atomic per call: a lost race
/// leaves nothing behind.
pub trait WorldStore: Send + Sync + 'static {
    /// Commits immutable content before any receipt may reference it. The native owner fences
    /// the write. The default uses an append-only private stream; SQLite shares content nodes
    /// with its native step/event journal instead of writing a second snapshot.
    fn put_journal_value_owned<'a>(
        &'a self,
        run_id: &'a str,
        value: JsonValue,
        owner: &'a ExecutionOwner,
    ) -> BoxFuture<'a, StoreResult<JournalValueRef>> {
        Box::pin(async move {
            let identity = session_value_identity(&value)?;
            let reference = JournalValueRef {
                version: 2,
                digest: identity.trim_start_matches("shared-v1:").into(),
            };
            let name = format!("__adam_content_v2_{}", reference.digest);
            let bytes =
                serde_json::to_vec(&value).map_err(|e| WorldError::Storage(e.to_string()))?;
            let prior = self.stream_chunks(run_id, &name, 0, 2).await?;
            if prior.chunks.is_empty() {
                self.stream_write_owned(run_id, &name, vec![Bytes::from(bytes.clone())], owner)
                    .await?;
            } else {
                self.stream_write_owned(run_id, &name, Vec::new(), owner)
                    .await?;
            }
            let saved = self.stream_chunks(run_id, &name, 0, 2).await?;
            if saved.chunks.is_empty()
                || saved
                    .chunks
                    .iter()
                    .any(|chunk| chunk.as_ref() != bytes.as_slice())
            {
                return Err(WorldError::Storage(
                    "Stored session content differs from its committed value.".into(),
                ));
            }
            Ok(reference)
        })
    }

    fn get_journal_value<'a>(
        &'a self,
        run_id: &'a str,
        reference: &'a JournalValueRef,
    ) -> BoxFuture<'a, StoreResult<JsonValue>> {
        Box::pin(async move {
            let expected = reference.identity()?;
            let name = format!("__adam_content_v2_{}", reference.digest);
            let saved = self.stream_chunks(run_id, &name, 0, 2).await?;
            let bytes = saved
                .chunks
                .first()
                .ok_or_else(|| WorldError::Storage("Stored session content is missing.".into()))?;
            if saved.chunks.iter().any(|chunk| chunk != bytes) {
                return Err(WorldError::Storage(
                    "Stored session content has conflicting values.".into(),
                ));
            }
            let value: JsonValue =
                serde_json::from_slice(bytes).map_err(|e| WorldError::Storage(e.to_string()))?;
            if session_value_identity(&value)? != expected {
                return Err(WorldError::Storage(
                    "Stored session content does not match its digest.".into(),
                ));
            }
            Ok(value)
        })
    }

    /// Resolves a bounded selected set of immutable references in one storage snapshot.
    fn get_journal_values<'a>(
        &'a self,
        run_id: &'a str,
        references: &'a [JournalValueRef],
    ) -> BoxFuture<'a, StoreResult<Vec<JsonValue>>> {
        Box::pin(async move {
            if references.len() > 500 {
                return Err(WorldError::InvalidRequest(
                    "Session content page exceeds 500 values".into(),
                ));
            }
            let mut values = Vec::with_capacity(references.len());
            for reference in references {
                values.push(self.get_journal_value(run_id, reference).await?);
            }
            Ok(values)
        })
    }

    /// Whether the verified legacy name set has been imported for current-state allocation.
    fn session_call_names_imported<'a>(
        &'a self,
        _run: &'a str,
    ) -> BoxFuture<'a, StoreResult<bool>> {
        Box::pin(async { Err(WorldError::ExecutionFencingUnsupported) })
    }
    /// Names reserve spellings only, never effect/replay authority. None imports the verified
    /// initial set; Some atomically allocates a fresh spelling without reading old transcripts.
    fn reserve_session_call_name_owned<'a>(
        &'a self,
        _run: &'a str,
        _known: Vec<String>,
        _raw: Option<String>,
        _owner: &'a ExecutionOwner,
    ) -> BoxFuture<'a, StoreResult<Option<String>>> {
        Box::pin(async { Err(WorldError::ExecutionFencingUnsupported) })
    }

    /// Whether the store atomically commits schema-2 Session cursors and effect evidence.
    fn supports_session_cursor(&self) -> bool {
        false
    }

    /// Reads the current continuation without replaying or decoding Session history.
    fn load_session_cursor<'a>(
        &'a self,
        _run_id: &'a str,
    ) -> BoxFuture<'a, StoreResult<Option<crate::SessionCursor>>> {
        Box::pin(async { Err(WorldError::ExecutionFencingUnsupported) })
    }
    /// Reads one effect by its stable native identity.
    fn load_session_effect<'a>(
        &'a self,
        _run_id: &'a str,
        _key: &'a crate::SessionEffectKey,
    ) -> BoxFuture<'a, StoreResult<Option<crate::SessionEffectRecord>>> {
        Box::pin(async { Err(WorldError::ExecutionFencingUnsupported) })
    }
    /// Reads at most 500 unresolved effects, ordered by their encoded keys.
    fn pending_session_effects<'a>(
        &'a self,
        _run_id: &'a str,
        _after: Option<&'a crate::SessionEffectKey>,
        _limit: usize,
    ) -> BoxFuture<'a, StoreResult<Vec<crate::SessionEffectRecord>>> {
        Box::pin(async { Err(WorldError::ExecutionFencingUnsupported) })
    }
    /// Pages immutable audit receipts, independently of the current execution cursor.
    fn session_cursor_receipts<'a>(
        &'a self,
        _run_id: &'a str,
        _after: u64,
        _limit: usize,
    ) -> BoxFuture<'a, StoreResult<Vec<crate::SessionCursorReceipt>>> {
        Box::pin(async { Err(WorldError::ExecutionFencingUnsupported) })
    }
    /// Atomically advances the fenced Session cursor and changed effects exactly once.
    fn commit_session_cursor_owned<'a>(
        &'a self,
        _run_id: &'a str,
        _commit: crate::SessionCursorCommit,
        _owner: &'a ExecutionOwner,
    ) -> BoxFuture<'a, StoreResult<crate::SessionCursorReceipt>> {
        Box::pin(async { Err(WorldError::ExecutionFencingUnsupported) })
    }

    /// Commits indexed effect evidence and its exact public bytes in one fenced transaction.
    fn commit_session_effects_owned<'a>(
        &'a self,
        _run_id: &'a str,
        _commit: crate::SessionEffectCommit,
        _owner: &'a ExecutionOwner,
    ) -> BoxFuture<'a, StoreResult<crate::SessionEffectReceipt>> {
        Box::pin(async { Err(WorldError::ExecutionFencingUnsupported) })
    }
    /// Looks up one immutable effect commit after an uncertain acknowledgement.
    fn load_session_effect_receipt<'a>(
        &'a self,
        _run_id: &'a str,
        _key: &'a str,
    ) -> BoxFuture<'a, StoreResult<Option<crate::SessionEffectReceipt>>> {
        Box::pin(async { Err(WorldError::ExecutionFencingUnsupported) })
    }
    /// Reads a bounded audit page without materializing any referenced content.
    fn session_effect_receipts<'a>(
        &'a self,
        _run_id: &'a str,
        _after: u64,
        _limit: usize,
    ) -> BoxFuture<'a, StoreResult<Vec<crate::SessionEffectReceipt>>> {
        Box::pin(async { Err(WorldError::ExecutionFencingUnsupported) })
    }

    /// Current pending delivery state. None requests the verified legacy importer, never
    /// an inference that the run has no pending work.
    fn session_delivery_view<'a>(
        &'a self,
        _run_id: &'a str,
        _extra_steps: &'a [String],
        _include_completed: bool,
    ) -> BoxFuture<'a, StoreResult<Option<SessionDeliveryView>>> {
        Box::pin(async { Ok(None) })
    }

    /// Reads the deliveries that at most 500 named native events registered. The current view
    /// leaves out a settled delivery; a caller that still holds its answer names it here.
    /// Stores without a current view keep every delivery in the verified audit instead.
    fn session_registered_sources<'a>(
        &'a self,
        _run_id: &'a str,
        _event_ids: &'a [String],
    ) -> BoxFuture<'a, StoreResult<SessionRegisteredSources>> {
        Box::pin(async { Ok(SessionRegisteredSources::default()) })
    }

    /// Resolve only explicitly referenced native sources, without decoding unrelated steps.
    fn session_step_sources_by_id<'a>(
        &'a self,
        run_id: &'a str,
        ids: &'a [String],
    ) -> BoxFuture<'a, StoreResult<Vec<SessionStepSource>>> {
        Box::pin(async move {
            Ok(self
                .session_step_sources(run_id)
                .await?
                .into_iter()
                .filter(|source| ids.contains(&source.step.step_id))
                .collect())
        })
    }

    /// Retrieves one exact publication for idempotent acknowledgement. Legacy stores may
    /// scan a bounded audit page at a time; native stores use the immutable key index.
    fn session_publication<'a>(
        &'a self,
        run_id: &'a str,
        key: &'a PublicationKey,
    ) -> BoxFuture<'a, StoreResult<Option<PublicationRecord>>> {
        Box::pin(async move {
            let mut next = 0;
            loop {
                let page = self
                    .stream_chunks(run_id, PUBLICATION_RECEIPTS_STREAM, next, 16)
                    .await?;
                if page.start_index != next {
                    return Err(WorldError::Storage(
                        "Session publication page changed".into(),
                    ));
                }
                if page.chunks.is_empty() {
                    return Ok(None);
                }
                for bytes in page.chunks {
                    if let SessionJournalRecord::Publication(record) =
                        SessionJournalRecord::decode(&bytes, next)?
                        && record.key == *key
                    {
                        verify_publication_ranges(self, run_id, &record).await?;
                        return Ok(Some(record));
                    }
                    next += 1;
                }
            }
        })
    }

    /// Current projection position. Its entries are usable only at the same publication tail.
    fn session_projection_tail<'a>(
        &'a self,
        _run_id: &'a str,
    ) -> BoxFuture<'a, StoreResult<Option<i64>>> {
        Box::pin(async { Ok(None) })
    }
    /// Point lookup; an absent current key never requires scanning the audit log.
    fn session_projection_entry<'a>(
        &'a self,
        _run_id: &'a str,
        _group: &'a str,
        _key: &'a str,
    ) -> BoxFuture<'a, StoreResult<Option<SessionProjectionEntry>>> {
        Box::pin(async { Err(WorldError::ExecutionFencingUnsupported) })
    }
    /// Bounded current-state page, optionally selecting one native owner or active entries.
    fn session_projection_entries<'a>(
        &'a self,
        _run_id: &'a str,
        _group: &'a str,
        _partition: Option<&'a str>,
        _active_only: bool,
        _after: Option<&'a str>,
        _limit: usize,
    ) -> BoxFuture<'a, StoreResult<Vec<SessionProjectionEntry>>> {
        Box::pin(async { Err(WorldError::ExecutionFencingUnsupported) })
    }

    /// Whether every call-shaped public chunk has an exact atomic normalized publication.
    /// This is only stream coverage, never proof of a call's owner or permission to execute.
    /// `None` means this store/run predates the durable index; callers verify the legacy log.
    fn session_call_stream_coverage<'a>(
        &'a self,
        _run_id: &'a str,
    ) -> BoxFuture<'a, StoreResult<Option<bool>>> {
        Box::pin(async { Ok(None) })
    }

    /// Whether run creation can commit its initial address in the same atomic write.
    /// Unknown stores must refuse claimed starts; two independent writes are not equivalent.
    fn supports_atomic_start_hook(&self) -> bool {
        false
    }

    /// Atomic storage support only; this does not establish Session provenance or authority.
    fn supports_atomic_publication(&self) -> bool {
        false
    }

    /// Atomically appends projections and a private receipt under one exact running step owner.
    fn publish_owned<'a>(
        &'a self,
        _run_id: &'a str,
        _request: OwnedPublication,
        _owner: &'a ExecutionOwner,
    ) -> BoxFuture<'a, StoreResult<PublicationReceipt>> {
        Box::pin(async { Err(WorldError::ExecutionFencingUnsupported) })
    }

    // ----- events -----------------------------------------------------------------------------

    /// Appends one event. `run_id` is `None` only for `run_created` (the store mints or accepts
    /// `params.run_id`). Slots are dense and allocated at commit; a stale `event_count` never
    /// rejects the write, the skipped events come back on the result.
    /// Native stores also purge explicit [`RunRetention::Zero`] payloads atomically with a
    /// terminal append. The engine retains an idempotent purge fallback for other stores.
    fn create_event<'a>(
        &'a self,
        run_id: Option<&'a str>,
        request: CreateEvent,
        params: CreateEventParams,
    ) -> BoxFuture<'a, StoreResult<EventResult>>;

    /// Reconciles terminal native state with its retained atomic Session projection.
    fn verify_session_terminal_publication<'a>(
        &'a self,
        _run_id: &'a str,
    ) -> BoxFuture<'a, StoreResult<()>> {
        let supported = self.supports_atomic_publication();
        Box::pin(async move {
            if supported {
                Err(WorldError::ExecutionFencingUnsupported)
            } else {
                Ok(())
            }
        })
    }

    /// Installs or registers Session publication with the actual native event atomically.
    fn create_session_event<'a>(
        &'a self,
        _run_id: Option<&'a str>,
        _request: CreateEvent,
        _params: CreateEventParams,
        _projection: NativeSessionEventProjection,
    ) -> BoxFuture<'a, StoreResult<EventResult>> {
        Box::pin(async { Err(WorldError::ExecutionFencingUnsupported) })
    }

    /// Atomically appends only while the captured native execution owner is current.
    /// A custom store must implement this atomically; separate reads and writes are insufficient.
    fn create_event_owned<'a>(
        &'a self,
        _run_id: &'a str,
        _request: CreateEvent,
        _params: CreateEventParams,
        _owner: &'a ExecutionOwner,
    ) -> BoxFuture<'a, StoreResult<EventResult>> {
        Box::pin(async { Err(WorldError::ExecutionFencingUnsupported) })
    }

    /// Events with slot greater than `after_slot`, in slot order, at most `limit`.
    fn list_events<'a>(
        &'a self,
        run_id: &'a str,
        after_slot: u64,
        limit: usize,
    ) -> BoxFuture<'a, StoreResult<Vec<Event>>>;

    /// Replay metadata without historical step inputs or results. The executor reads a
    /// completed result separately when it reaches that event, then releases it.
    fn list_replay_events<'a>(
        &'a self,
        run_id: &'a str,
        after_slot: u64,
        limit: usize,
    ) -> BoxFuture<'a, StoreResult<Vec<Event>>> {
        Box::pin(async move {
            let mut events = self.list_events(run_id, after_slot, limit).await?;
            for event in &mut events {
                compact_replay_event(event);
            }
            Ok(events)
        })
    }

    /// Session evidence retains control events and step identities, not old turn snapshots.
    fn list_session_events<'a>(
        &'a self,
        run_id: &'a str,
        after_slot: u64,
        limit: usize,
    ) -> BoxFuture<'a, StoreResult<Vec<Event>>> {
        Box::pin(async move {
            let mut events = self.list_events(run_id, after_slot, limit).await?;
            for event in &mut events {
                match &mut event.data {
                    EventData::StepCreated { input, .. } => *input = JsonValue::Null,
                    EventData::StepCompleted {
                        step_name: Some(name),
                        result,
                    } if compact_session_step(name) => *result = JsonValue::Null,
                    _ => {}
                }
            }
            Ok(events)
        })
    }

    /// Small native evidence for publication checks; step payloads remain available through
    /// `get_step`. SQLite obtains identities without expanding historical shared values.
    fn session_step_sources<'a>(
        &'a self,
        run_id: &'a str,
    ) -> BoxFuture<'a, StoreResult<Vec<SessionStepSource>>> {
        Box::pin(async move {
            let events = load_all_events(self, run_id).await?;
            let mut sources = Vec::new();
            for mut step in self.list_steps(run_id).await? {
                let output = step.output.as_ref().unwrap_or(&JsonValue::Null);
                let proof = SessionSourceProof {
                    input: session_value_identity(&step.input)?,
                    output: session_value_identity(output)?,
                };
                let completed = events.iter().any(|e| e.correlation_id.as_deref() == Some(&step.step_id)
                    && matches!(&e.data, EventData::StepCompleted {result,..} if result == output));
                if compact_session_step(&step.step_name) {
                    step.input = JsonValue::Null;
                    step.output = None;
                }
                sources.push(SessionStepSource {
                    step: Arc::new(step),
                    proof,
                    completed,
                });
            }
            Ok(sources)
        })
    }

    // ----- runs -------------------------------------------------------------------------------

    fn get_run<'a>(&'a self, run_id: &'a str) -> BoxFuture<'a, StoreResult<WorkflowRun>>;

    /// Reads ownership/expiry metadata without resolving payloads. Native stores include expired
    /// tombstones; custom stores may override this compatible default to do the same.
    fn get_run_metadata<'a>(
        &'a self,
        run_id: &'a str,
    ) -> BoxFuture<'a, StoreResult<WorkflowRunMetadata>> {
        Box::pin(async move { self.get_run(run_id).await.map(WorkflowRunMetadata::from) })
    }

    fn list_runs<'a>(
        &'a self,
        params: ListRunsParams,
    ) -> BoxFuture<'a, StoreResult<Page<WorkflowRun>>>;

    /// Resolves as soon as the run is terminal, or after `timeout` with the latest snapshot.
    fn wait_for_terminal_status<'a>(
        &'a self,
        run_id: &'a str,
        timeout: std::time::Duration,
    ) -> BoxFuture<'a, StoreResult<WorkflowRun>>;

    /// Merges attribute changes onto the run and returns the post-merge snapshot.
    fn set_attributes<'a>(
        &'a self,
        run_id: &'a str,
        changes: Vec<AttributeChange>,
        allow_reserved: bool,
    ) -> BoxFuture<'a, StoreResult<BTreeMap<String, String>>>;

    // ----- steps, hooks, waits ----------------------------------------------------------------

    fn get_step<'a>(
        &'a self,
        run_id: &'a str,
        step_id: &'a str,
    ) -> BoxFuture<'a, StoreResult<Step>>;
    fn list_steps<'a>(&'a self, run_id: &'a str) -> BoxFuture<'a, StoreResult<Vec<Step>>>;

    /// Returns all steps of `run_id` as shared [`Arc`] handles so callers that only read step
    /// state do not clone whole-history step inputs on every load.
    fn list_steps_shared<'a>(
        &'a self,
        run_id: &'a str,
    ) -> BoxFuture<'a, StoreResult<Vec<Arc<Step>>>> {
        Box::pin(async move {
            self.list_steps(run_id)
                .await
                .map(|steps| steps.into_iter().map(Arc::new).collect())
        })
    }

    /// A hook by id, including hooks kept readable by retention after their run ended.
    fn get_hook<'a>(&'a self, hook_id: &'a str) -> BoxFuture<'a, StoreResult<Hook>>;
    /// The hook that currently owns `token`. Hooks of terminal runs are gone unless retained.
    fn get_hook_by_token<'a>(&'a self, token: &'a str) -> BoxFuture<'a, StoreResult<Hook>>;
    fn list_hooks<'a>(&'a self, run_id: &'a str) -> BoxFuture<'a, StoreResult<Vec<Hook>>>;
    fn list_waits<'a>(&'a self, run_id: &'a str) -> BoxFuture<'a, StoreResult<Vec<Wait>>>;

    // ----- streams ----------------------------------------------------------------------------

    /// Appends chunks to a named stream of a run; returns the index of the first appended chunk.
    fn stream_write<'a>(
        &'a self,
        run_id: &'a str,
        name: &'a str,
        chunks: Vec<Bytes>,
    ) -> BoxFuture<'a, StoreResult<u64>>;
    fn stream_close<'a>(&'a self, run_id: &'a str, name: &'a str)
    -> BoxFuture<'a, StoreResult<()>>;
    /// The owned equivalent of stream_write, validated in the append transaction.
    fn stream_write_owned<'a>(
        &'a self,
        _run_id: &'a str,
        _name: &'a str,
        _chunks: Vec<Bytes>,
        _owner: &'a ExecutionOwner,
    ) -> BoxFuture<'a, StoreResult<u64>> {
        Box::pin(async { Err(WorldError::ExecutionFencingUnsupported) })
    }
    /// The owned equivalent of stream_close, validated in the close transaction.
    fn stream_close_owned<'a>(
        &'a self,
        _run_id: &'a str,
        _name: &'a str,
        _owner: &'a ExecutionOwner,
    ) -> BoxFuture<'a, StoreResult<()>> {
        Box::pin(async { Err(WorldError::ExecutionFencingUnsupported) })
    }
    fn stream_info<'a>(
        &'a self,
        run_id: &'a str,
        name: &'a str,
    ) -> BoxFuture<'a, StoreResult<StreamInfo>>;
    /// Chunks from `start_index` (absolute, 0-based), at most `limit`.
    fn stream_chunks<'a>(
        &'a self,
        run_id: &'a str,
        name: &'a str,
        start_index: u64,
        limit: usize,
    ) -> BoxFuture<'a, StoreResult<StreamChunks>>;
    fn list_streams<'a>(&'a self, run_id: &'a str) -> BoxFuture<'a, StoreResult<Vec<String>>>;

    // ----- scheduling -------------------------------------------------------------------------

    /// Claims runs that are due: not terminal, no live lease, and either woken (`wake_at <=
    /// now`) or abandoned by a worker whose lease lapsed. Optionally restricted to one
    /// deployment. The claim holds until `now + lease_ms` and clears the wake time: the worker
    /// now owns scheduling until it releases the run.
    fn claim_due_runs<'a>(
        &'a self,
        worker_id: &'a str,
        deployment_id: Option<&'a str>,
        now: DateTime<Utc>,
        lease_ms: i64,
        limit: usize,
    ) -> BoxFuture<'a, StoreResult<Vec<RunLease>>>;
    /// Claims one specific run regardless of its wake time (inline execution); `None` when it
    /// is terminal or another worker holds a live lease.
    fn claim_run<'a>(
        &'a self,
        run_id: &'a str,
        worker_id: &'a str,
        now: DateTime<Utc>,
        lease_ms: i64,
    ) -> BoxFuture<'a, StoreResult<Option<RunLease>>>;
    /// Extends a lease; `false` when the worker no longer holds it.
    fn renew_lease<'a>(
        &'a self,
        run_id: &'a str,
        worker_id: &'a str,
        generation: &'a str,
        now: DateTime<Utc>,
        lease_ms: i64,
    ) -> BoxFuture<'a, StoreResult<bool>>;
    /// Releases a lease and schedules the next wake (`None` parks the run until an event wakes
    /// it). `seen_event_count` is the log length the worker processed: when more events landed
    /// since, the run is woken immediately instead, so a delivery racing the release is never lost.
    fn release_lease<'a>(
        &'a self,
        run_id: &'a str,
        worker_id: &'a str,
        generation: &'a str,
        wake_at: Option<DateTime<Utc>>,
        seen_event_count: u64,
    ) -> BoxFuture<'a, StoreResult<()>>;
    /// Schedules a wake no later than `at` (earlier wakes win).
    fn wake_run<'a>(&'a self, run_id: &'a str, at: DateTime<Utc>)
    -> BoxFuture<'a, StoreResult<()>>;

    // ----- maintenance ------------------------------------------------------------------------

    /// Deletes a run's log, steps, hooks, waits and streams, keeping an expired run record.
    fn purge_run<'a>(
        &'a self,
        run_id: &'a str,
        now: DateTime<Utc>,
    ) -> BoxFuture<'a, StoreResult<()>>;

    /// Ids of terminal runs whose `retention_expires_at` is at or before `now` and that have not
    /// been purged yet (oldest-due first, at most `limit`). Drives the retention sweeper
    /// ([`crate::Engine::sweep_once`]); zero-retention runs are purged synchronously at
    /// completion and never appear here.
    fn list_retention_due<'a>(
        &'a self,
        now: DateTime<Utc>,
        limit: usize,
    ) -> BoxFuture<'a, StoreResult<Vec<String>>>;

    /// Records that `worker_id` is alive at `now` and claims runs of `deployments` (`None`: of
    /// every deployment). Workers call it on start and then regularly; it is what tells
    /// [`Self::list_unclaimed_runs`] a deployment still has a worker. Stores shared by one
    /// process only may keep the default, which records nothing.
    fn record_worker_claims<'a>(
        &'a self,
        _worker_id: &'a str,
        _deployments: Option<&'a [String]>,
        _now: DateTime<Utc>,
    ) -> BoxFuture<'a, StoreResult<()>> {
        Box::pin(async { Ok(()) })
    }

    /// Ids of unfinished runs whose deployment no worker recorded at or after `live_since`
    /// claims, that have not changed since `idle_before` and hold no live lease (oldest first, at
    /// most `limit`). Empty while no worker at all recorded its claims at or after `live_since`,
    /// so a process without a worker never sees another deployment's runs as unclaimed. Also
    /// forgets workers not seen since `forget_before`. The default lists nothing.
    fn list_unclaimed_runs<'a>(
        &'a self,
        _live_since: DateTime<Utc>,
        _idle_before: DateTime<Utc>,
        _forget_before: DateTime<Utc>,
        _limit: usize,
    ) -> BoxFuture<'a, StoreResult<Vec<String>>> {
        Box::pin(async { Ok(Vec::new()) })
    }

    /// Change notifications for this process.
    fn subscribe(&self) -> broadcast::Receiver<StoreNotice>;

    /// Drops what this store keeps in memory for `run_id` to speed up its reads: its verified
    /// journal, parsed events and decoded steps. The session calls it when its finalization
    /// settles. It does not say the run ended: a later read rebuilds from storage and is kept
    /// again. A store stops keeping a run by itself, for good, when it commits the run's
    /// terminal state. Process-local memory only, with no I/O, so a workflow body may call it.
    fn release_run_caches(&self, _run_id: &str) {}
}

pub type SharedStore = Arc<dyn WorldStore>;

/// Loads a run's whole log in slot order.
pub async fn load_all_events(
    store: &(impl WorldStore + ?Sized),
    run_id: &str,
) -> StoreResult<Vec<Event>> {
    let mut events = Vec::new();
    let mut after = 0;
    loop {
        let page = store.list_events(run_id, after, 500).await?;
        if page.is_empty() {
            return Ok(events);
        }
        after = page.last().map(|event| event.slot).unwrap_or(after);
        events.extend(page);
    }
}

#[cfg(test)]
mod ownership_metadata_tests {
    use super::*;
    use serde_json::json;

    fn owner(attempt: u32) -> ExecutionOwner {
        ExecutionOwner {
            lease: RunLease {
                run_id: "run".into(),
                worker_id: "worker".into(),
                generation: "generation".into(),
                expires_at: Utc::now(),
            },
            step: Some(StepAttempt {
                step_id: "step".into(),
                attempt,
            }),
        }
    }

    #[test]
    fn ownership_metadata_requires_exact_typed_fields_and_valid_json() {
        let valid = json!({"runId":"run","stepId":"step","status":"running","attempt":1});
        for field in ["runId", "stepId", "status", "attempt"] {
            let mut missing = valid.clone();
            missing.as_object_mut().unwrap().remove(field);
            let missing = serde_json::to_string(&missing).unwrap();
            assert!(serde_json::from_str::<StepExecutionMetadata<'_>>(&missing).is_err());
        }
        for invalid in [
            r#"{"runId":"run","stepId":"step","stepId":"other","status":"running","attempt":1}"#,
            r#"{"runId":"run","stepId":"step","status":"running","status":"completed","attempt":1}"#,
            r#"{"runId":"run","stepId":"step","status":"running","attempt":1,"attempt":2}"#,
            r#"{"runId":"run","runId":"other","stepId":"step","status":"running","attempt":1}"#,
            r#"{"runId":1,"stepId":"step","status":"running","attempt":1}"#,
            r#"{"runId":"run","stepId":null,"status":"running","attempt":1}"#,
            r#"{"runId":"run","stepId":"step","status":"future","attempt":1}"#,
            r#"{"runId":"run","stepId":"step","status":1,"attempt":1}"#,
            r#"{"runId":"run","stepId":"step","status":{"running":null},"attempt":1}"#,
            r#"{"runId":"run","stepId":"step","status":"running","attempt":4294967296}"#,
            r#"{"runId":"run","stepId":"step","status":"running","attempt":-1}"#,
            r#"{"runId":"run","stepId":"step","status":"running","attempt":1.5}"#,
            r#"{"runId":"run","stepId":"step","status":"running","attempt":1,"input":[}"#,
        ] {
            assert!(
                serde_json::from_str::<StepExecutionMetadata<'_>>(invalid).is_err(),
                "{invalid}"
            );
        }
        // Ignored payloads are syntax-checked iteratively, not built as a Value tree.
        let deep = format!("{}0{}", "[".repeat(256), "]".repeat(256));
        let text = format!(
            r#"{{"runId":"run","stepId":"step","status":"running","attempt":1,"input":{deep}}}"#
        );
        let metadata: StepExecutionMetadata<'_> = serde_json::from_str(&text).unwrap();
        assert!(
            owner(1)
                .validate_step_metadata(Some(&metadata), None)
                .is_ok()
        );
    }

    #[test]
    fn ownership_metadata_keeps_lifecycle_correlation_and_checked_attempt_rules() {
        let owned = owner(2);
        let start = CreateEvent::new(
            Some("step"),
            EventData::StepStarted {
                step_name: Some("turnStep".into()),
                attempt: Some(2),
                owner_message_id: None,
            },
        );
        for (status, attempt, allowed) in [
            ("pending", 1, true),
            ("running", 1, true),
            ("running", 2, false),
            ("completed", 1, false),
            ("failed", 1, false),
            ("cancelled", 1, false),
        ] {
            let text = format!(
                r#"{{"runId":"run","stepId":"step","status":"{status}","attempt":{attempt}}}"#
            );
            let metadata: StepExecutionMetadata<'_> = serde_json::from_str(&text).unwrap();
            assert_eq!(
                owned
                    .validate_step_metadata(Some(&metadata), Some(&start))
                    .is_ok(),
                allowed
            );
            assert_eq!(
                owned.validate_step_metadata(Some(&metadata), None).is_ok(),
                status == "running" && attempt == 2
            );
        }
        let mut wrong = start.clone();
        wrong.correlation_id = Some("other".into());
        let text = r#"{"runId":"run","stepId":"step","status":"running","attempt":2}"#;
        let metadata = serde_json::from_str::<StepExecutionMetadata<'_>>(text).unwrap();
        assert!(
            owned
                .validate_step_metadata(Some(&metadata), Some(&wrong))
                .is_err()
        );
        for text in [
            r#"{"runId":"foreign","stepId":"step","status":"running","attempt":2}"#,
            r#"{"runId":"run","stepId":"foreign","status":"running","attempt":2}"#,
        ] {
            let metadata = serde_json::from_str::<StepExecutionMetadata<'_>>(text).unwrap();
            assert!(owned.validate_step_metadata(Some(&metadata), None).is_err());
        }
        let text = r#"{"runId":"run","stepId":"step","status":"running","attempt":4294967295}"#;
        let metadata = serde_json::from_str::<StepExecutionMetadata<'_>>(text).unwrap();
        let mut overflow_start = start.clone();
        if let EventData::StepStarted { attempt, .. } = &mut overflow_start.data {
            *attempt = Some(u32::MAX);
        }
        assert!(
            owner(u32::MAX)
                .validate_step_metadata(Some(&metadata), Some(&overflow_start))
                .is_err()
        );
        assert!(owned.validate_step_metadata(None, None).is_err());
        assert!(
            owner(0)
                .validate_step_metadata(Some(&metadata), None)
                .is_err()
        );
    }
}

#[cfg(test)]
mod publication_tests {
    use super::*;
    use crate::testing::{ChaosMode, ChaosStore};
    use crate::{MemoryStore, SqliteStore};
    use serde_json::json;

    async fn stores() -> Vec<(SharedStore, Option<tempfile::TempDir>)> {
        let directory = tempfile::tempdir().unwrap();
        let sqlite = SqliteStore::open(directory.path().join("publication.sqlite"))
            .await
            .unwrap();
        vec![
            (Arc::new(MemoryStore::new()), None),
            (Arc::new(sqlite), Some(directory)),
        ]
    }

    async fn running(store: &SharedStore) -> (String, ExecutionOwner, OwnedPublication) {
        let result = store
            .create_event(
                None,
                CreateEvent::new(
                    None,
                    EventData::RunCreated {
                        deployment_id: "publication-tests".into(),
                        workflow_name: "workflow//test//publication".into(),
                        input: json!({}),
                        attributes: None,
                        allow_reserved_attributes: false,
                        execution_context: None,
                    },
                ),
                CreateEventParams::default(),
            )
            .await
            .unwrap();
        let id = result.run.run_id;
        let input = json!({"source":"native-event","ordinal":0});
        for event in [
            CreateEvent::new(None, EventData::RunStarted {}),
            CreateEvent::new(
                Some("publisher"),
                EventData::StepCreated {
                    step_name: "publish".into(),
                    input: input.clone(),
                },
            ),
            CreateEvent::new(
                Some("publisher"),
                EventData::StepStarted {
                    step_name: Some("publish".into()),
                    attempt: Some(1),
                    owner_message_id: None,
                },
            ),
        ] {
            store
                .create_event(Some(&id), event, CreateEventParams::default())
                .await
                .unwrap();
        }
        let lease = store
            .claim_run(&id, "worker", Utc::now(), 60_000)
            .await
            .unwrap()
            .unwrap();
        let owner = ExecutionOwner {
            lease,
            step: Some(StepAttempt {
                step_id: "publisher".into(),
                attempt: 1,
            }),
        };
        let request = OwnedPublication {
            original_step_input: input,
            key: PublicationKey {
                step_id: "publisher".into(),
                attempt: None,
                ordinal: 0,
            },
            expected_receipt_tail: -1,
            binding: Bytes::from_static(b"native-source"),
            transition: Bytes::from_static(b"admitted"),
            appends: vec![
                PublicationAppend {
                    name: "default".into(),
                    chunks: vec![Bytes::from_static(b"legacy")],
                },
                PublicationAppend {
                    name: SESSION_LINES_STREAM.into(),
                    chunks: vec![Bytes::from_static(b"whole-line\n")],
                },
            ],
            close: Vec::new(),
        };
        (id, owner, request)
    }

    async fn tails(store: &SharedStore, id: &str) -> Vec<i64> {
        let mut tails = Vec::new();
        for name in ["default", SESSION_LINES_STREAM, PUBLICATION_RECEIPTS_STREAM] {
            tails.push(store.stream_info(id, name).await.unwrap().tail_index);
        }
        tails
    }

    #[tokio::test]
    async fn atomic_publication_allocates_real_positions_and_recovers_lost_ack() {
        for (store, _directory) in stores().await {
            let (id, owner, mut request) = running(&store).await;
            store
                .stream_write(&id, "default", vec![Bytes::from_static(b"prefix")])
                .await
                .unwrap();
            request.close.push(SESSION_LINES_STREAM.into());
            let chaos = ChaosStore::new(store.clone(), usize::MAX, ChaosMode::AfterCommit)
                .with_stream_write_failure(SESSION_LINES_STREAM, 1);
            assert!(chaos.supports_atomic_publication());
            assert!(
                chaos
                    .publish_owned(&id, request.clone(), &owner)
                    .await
                    .is_err()
            );
            let receipt = store
                .publish_owned(&id, request.clone(), &owner)
                .await
                .unwrap();
            assert_eq!(receipt.ranges[0].first_index, 1);
            assert_eq!(receipt.ranges[1].first_index, 0);
            assert_eq!(receipt.receipt_index, 0);
            assert_eq!(tails(&store, &id).await, vec![1, 0, 0]);
            assert!(
                store
                    .stream_info(&id, SESSION_LINES_STREAM)
                    .await
                    .unwrap()
                    .done
            );
            request.expected_receipt_tail = 99;
            assert_eq!(
                store
                    .publish_owned(&id, request.clone(), &owner)
                    .await
                    .unwrap(),
                receipt
            );
            request.transition = Bytes::from_static(b"conflict");
            assert!(store.publish_owned(&id, request, &owner).await.is_err());
            assert_eq!(tails(&store, &id).await, vec![1, 0, 0]);
        }
    }

    #[tokio::test]
    async fn publication_preconditions_and_closed_projection_leave_every_stream_untouched() {
        for (store, _directory) in stores().await {
            let (id, owner, request) = running(&store).await;
            for invalid in [
                OwnedPublication {
                    expected_receipt_tail: 0,
                    ..request.clone()
                },
                OwnedPublication {
                    original_step_input: json!({"forged":true}),
                    ..request.clone()
                },
                OwnedPublication {
                    key: PublicationKey {
                        step_id: "foreign".into(),
                        ..request.key.clone()
                    },
                    ..request.clone()
                },
            ] {
                assert!(store.publish_owned(&id, invalid, &owner).await.is_err());
            }
            for invalid_owner in [
                ExecutionOwner {
                    step: None,
                    ..owner.clone()
                },
                ExecutionOwner {
                    lease: RunLease {
                        generation: "foreign".into(),
                        ..owner.lease.clone()
                    },
                    ..owner.clone()
                },
            ] {
                assert!(
                    store
                        .publish_owned(&id, request.clone(), &invalid_owner)
                        .await
                        .is_err()
                );
            }
            assert_eq!(tails(&store, &id).await, vec![-1, -1, -1]);
            store.stream_close(&id, SESSION_LINES_STREAM).await.unwrap();
            assert!(store.publish_owned(&id, request, &owner).await.is_err());
            assert_eq!(tails(&store, &id).await, vec![-1, -1, -1]);
            assert!(
                store
                    .stream_write(&id, PUBLICATION_RECEIPTS_STREAM, vec![Bytes::new()])
                    .await
                    .is_err()
            );
            assert!(
                store
                    .stream_write_owned(&id, PUBLICATION_RECEIPTS_STREAM, vec![], &owner)
                    .await
                    .is_err()
            );
            assert!(
                store
                    .stream_close(&id, PUBLICATION_RECEIPTS_STREAM)
                    .await
                    .is_err()
            );
            assert!(
                store
                    .stream_close_owned(&id, PUBLICATION_RECEIPTS_STREAM, &owner)
                    .await
                    .is_err()
            );
        }
    }

    #[tokio::test]
    async fn competing_publications_share_one_private_tail_cas() {
        for (store, _directory) in stores().await {
            let (id, owner, request) = running(&store).await;
            let mut competing = request.clone();
            competing.key.ordinal = 1;
            let (first, second) = futures::join!(
                store.publish_owned(&id, request, &owner),
                store.publish_owned(&id, competing, &owner)
            );
            assert_ne!(first.is_ok(), second.is_ok());
            assert_eq!(tails(&store, &id).await, vec![0, 0, 0]);
        }
    }
    #[tokio::test]
    async fn sqlite_retry_refuses_changed_backend_range_bytes() {
        let directory = tempfile::tempdir().unwrap();
        let sqlite = Arc::new(
            SqliteStore::open(directory.path().join("corrupt.sqlite"))
                .await
                .unwrap(),
        );
        let store: SharedStore = sqlite.clone();
        let (id, owner, request) = running(&store).await;
        store
            .publish_owned(&id, request.clone(), &owner)
            .await
            .unwrap();
        sqlx::query("UPDATE stream_chunks SET bytes = ? WHERE run_id = ? AND name = ? AND idx = 0")
            .bind(b"changed".as_slice())
            .bind(&id)
            .bind(SESSION_LINES_STREAM)
            .execute(sqlite.pool())
            .await
            .unwrap();
        assert!(matches!(
            store.publish_owned(&id, request, &owner).await,
            Err(WorldError::Storage(_))
        ));
        assert_eq!(tails(&store, &id).await, vec![0, 0, 0]);
    }
    async fn session(store: &SharedStore, initial: bool) -> String {
        session_with_retention(store, initial, RunRetention::Default).await
    }

    async fn session_with_retention(
        store: &SharedStore,
        initial: bool,
        retention: RunRetention,
    ) -> String {
        let id = "session-publication-fixture";
        let input = if initial {
            json!({"input":{"message":"initial"},"serializedContext":{}})
        } else {
            json!({"input":{},"serializedContext":{}})
        };
        let result = store
            .create_session_event(
                None,
                CreateEvent::new(
                    None,
                    EventData::RunCreated {
                        deployment_id: "publication-tests".into(),
                        workflow_name: "workflow//test//session-publication".into(),
                        input: input.clone(),
                        attributes: Some(BTreeMap::from([(
                            RETENTION_ATTRIBUTE.to_string(),
                            retention.attribute_value().to_string(),
                        )])),
                        allow_reserved_attributes: true,
                        execution_context: None,
                    },
                ),
                CreateEventParams {
                    run_id: Some(id.into()),
                    start_hook: Some(StartHook {
                        token: "native-session-inbox".into(),
                        purpose: HookPurpose::SessionInbox,
                        metadata: Some(json!({"sessionId":id})),
                    }),
                    ..Default::default()
                },
                NativeSessionEventProjection::Start(SessionPublicationStart {
                    original_input: input,
                    initial: if initial {
                        vec![SessionProjectionItem {
                            payload_ordinal: 0,
                            delivery_id: None,
                            kind: SessionProjectionKind::Send,
                            principal: None,
                            channel: None,
                        }]
                    } else {
                        vec![]
                    },
                }),
            )
            .await
            .unwrap();
        result.run.run_id
    }

    #[tokio::test]
    async fn sqlite_current_publication_cost_is_independent_of_audit_after_reopen() {
        use std::sync::atomic::Ordering;
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("current-publication.sqlite");
        let mut sqlite = Arc::new(SqliteStore::open(&path).await.unwrap());
        let id = session(&(sqlite.clone() as SharedStore), false).await;
        sqlite
            .create_event(
                Some(&id),
                CreateEvent::new(None, EventData::RunStarted {}),
                CreateEventParams::default(),
            )
            .await
            .unwrap();
        let lease = sqlite
            .claim_run(&id, "current-test", Utc::now(), 60_000)
            .await
            .unwrap()
            .unwrap();
        let transition = Bytes::from(
            serde_json::to_vec(&SessionPublicationTransition {
                terminal: SessionTerminalDelta::default(),
                source: json!({}),
            })
            .unwrap(),
        );
        let mut previous_bytes = 0_i64;
        let mut maximum_growth = 0;
        for index in 0..128 {
            if index % 8 == 0 {
                drop(sqlite);
                sqlite = Arc::new(SqliteStore::open(&path).await.unwrap());
            }
            let step_id = format!("publisher-{index:04}");
            for event in [
                EventData::StepCreated {
                    step_name: "publish".into(),
                    input: json!({"index":index}),
                },
                EventData::StepStarted {
                    step_name: Some("publish".into()),
                    attempt: Some(1),
                    owner_message_id: None,
                },
            ] {
                sqlite
                    .create_event(
                        Some(&id),
                        CreateEvent::new(Some(&step_id), event),
                        CreateEventParams::default(),
                    )
                    .await
                    .unwrap();
            }
            let owner = ExecutionOwner {
                lease: lease.clone(),
                step: Some(StepAttempt {
                    step_id: step_id.clone(),
                    attempt: 1,
                }),
            };
            let request = OwnedPublication {
                original_step_input: json!({"index":index}),
                key: PublicationKey {
                    step_id,
                    attempt: Some(1),
                    ordinal: 0,
                },
                expected_receipt_tail: index,
                binding: Bytes::from_static(b"{}"),
                transition: transition.clone(),
                appends: vec![PublicationAppend {
                    name: "default".into(),
                    chunks: vec![Bytes::from(format!("{{\"content\":\"{:0<4096}\"}}", index))],
                }],
                close: vec![],
            };
            let started = std::time::Instant::now();
            let receipt = sqlite
                .publish_owned(&id, request.clone(), &owner)
                .await
                .unwrap();
            let micros = started.elapsed().as_micros();
            assert_eq!(receipt.receipt_index, index as u64 + 1);
            assert_eq!(
                sqlite.publication_replay_reads.load(Ordering::Relaxed),
                0,
                "a current publication must not read its audit, even on a cold store"
            );
            // Exact lost-ACK lookup also reads just this receipt and its ranges.
            assert_eq!(
                sqlite.publish_owned(&id, request, &owner).await.unwrap(),
                receipt
            );
            let bytes: i64 = sqlx::query_scalar("SELECT COALESCE(SUM(length(data)),0) FROM session_terminal_projection WHERE run_id=?")
                .bind(&id).fetch_one(sqlite.pool()).await.unwrap();
            if index > 0 {
                maximum_growth = maximum_growth.max(bytes - previous_bytes);
            }
            previous_bytes = bytes;
            eprintln!(
                "PUBLICATION_STEP step={} micros={micros} current_bytes={bytes} audit_replays=0",
                index + 1
            );
        }
        assert!(
            maximum_growth < 16,
            "the current head must not accumulate audit history"
        );
        assert!(previous_bytes < 1024);
    }

    async fn cancel(store: &SharedStore, id: &str) -> StoreResult<EventResult> {
        store
            .create_event(
                Some(id),
                CreateEvent::new(
                    None,
                    EventData::RunCancelled {
                        cancel_reason: Some("private cancellation reason".into()),
                    },
                ),
                CreateEventParams::default(),
            )
            .await
    }

    async fn final_facts(store: &SharedStore, id: &str) -> Vec<JsonValue> {
        let chunks = store
            .stream_chunks(id, SESSION_LINES_STREAM, 0, 100)
            .await
            .unwrap();
        assert_eq!(chunks.chunks.len(), 1);
        let line: adam_protocol::CommitLine = serde_json::from_slice(&chunks.chunks[0]).unwrap();
        line.facts
    }

    #[tokio::test]
    async fn native_cancel_before_boot_admits_and_ignores_only_actual_initial_source() {
        for (store, _directory) in stores().await {
            let id = session(&store, true).await;
            store
                .stream_write(&id, "default", vec![Bytes::from_static(b"legacy-position")])
                .await
                .unwrap();
            let terminal = cancel(&store, &id).await.unwrap();
            assert_eq!(terminal.event.event_type(), EventType::RunCancelled);
            store
                .verify_session_terminal_publication(&id)
                .await
                .unwrap();
            let facts = final_facts(&store, &id).await;
            assert_eq!(facts[0]["type"], "session.started");
            assert_eq!(facts[1]["data"], json!({"deliveryId":id}));
            assert_eq!(facts[2]["data"]["outcome"], "ignored");
            assert_eq!(facts[3]["type"], "session.ended");
            assert!(
                !serde_json::to_string(&facts)
                    .unwrap()
                    .contains("private cancellation reason")
            );
            assert!(
                store
                    .stream_info(&id, SESSION_LINES_STREAM)
                    .await
                    .unwrap()
                    .done
            );
            assert_eq!(
                store
                    .stream_chunks(&id, "default", 0, 100)
                    .await
                    .unwrap()
                    .chunks,
                vec![Bytes::from_static(b"legacy-position")]
            );
            assert!(!store.stream_info(&id, "default").await.unwrap().done);
            assert!(cancel(&store, &id).await.is_err());
            store
                .verify_session_terminal_publication(&id)
                .await
                .unwrap();
            assert_eq!(final_facts(&store, &id).await, facts);
        }
    }

    #[tokio::test]
    async fn unrelated_hook_does_not_extend_session_publication() {
        for (store, _directory) in stores().await {
            let id = session(&store, false).await;
            let before = tails(&store, &id).await;
            let created = store
                .create_event(
                    Some(&id),
                    CreateEvent::new(
                        Some("remote-reply"),
                        EventData::HookCreated {
                            token: "native-remote-reply".into(),
                            purpose: Some(HookPurpose::RemoteReply),
                            token_retention_until: None,
                            metadata: None,
                            is_webhook: false,
                            is_system: false,
                        },
                    ),
                    CreateEventParams::default(),
                )
                .await
                .unwrap();
            let hook = created.hook.unwrap();
            let resumed = store
                .create_event(
                    Some(&id),
                    CreateEvent::new(
                        Some(hook.hook_id.as_str()),
                        EventData::HookReceived {
                            token: Some(hook.token.clone()),
                            expected_purpose: Some(HookPurpose::RemoteReply),
                            payload: json!({"kind":"subagent-input-request"}),
                        },
                    ),
                    CreateEventParams::default(),
                )
                .await
                .unwrap();
            assert_eq!(tails(&store, &id).await, before);
            assert!(!may_publish_session_native_record(
                &resumed.event,
                Some(&hook),
                None
            ));
            assert!(may_publish_session_native_record(
                &resumed.event,
                None,
                None
            ));
            let inbox = Hook {
                purpose: Some(HookPurpose::SessionInbox),
                ..hook.clone()
            };
            assert!(may_publish_session_native_record(
                &resumed.event,
                Some(&inbox),
                None
            ));
            let explicit = NativeSessionEventProjection::Ingress(SessionIngressProjection {
                original_payload: JsonValue::Null,
                deliveries: Vec::new(),
            });
            assert!(may_publish_session_native_record(
                &resumed.event,
                Some(&hook),
                Some(&explicit)
            ));
            for data in [
                EventData::RunCompleted { output: None },
                EventData::RunFailed {
                    error: crate::error::StructuredError::new("failed"),
                    error_code: None,
                },
                EventData::RunCancelled {
                    cancel_reason: None,
                },
            ] {
                let terminal = Event {
                    data,
                    ..resumed.event.clone()
                };
                assert!(may_publish_session_native_record(
                    &terminal,
                    Some(&hook),
                    None
                ));
            }
        }
    }

    async fn receive_control(
        store: &SharedStore,
        id: &str,
        payload: JsonValue,
    ) -> StoreResult<EventResult> {
        let hook = store.get_hook_by_token("native-session-inbox").await?;
        store
            .create_event(
                Some(id),
                CreateEvent::new(
                    Some(hook.hook_id.as_str()),
                    EventData::HookReceived {
                        token: Some(hook.token),
                        expected_purpose: Some(HookPurpose::SessionInbox),
                        payload,
                    },
                ),
                CreateEventParams::default(),
            )
            .await
    }

    #[tokio::test]
    async fn unsupported_native_control_registers_and_fails_with_original_name_on_cancel() {
        for (store, _directory) in stores().await {
            let id = session(&store, false).await;
            let payload = json!({"kind":"from-the-future","deliveryId":"bare-public-id","auth":{"attributes":{},"authenticator":"native-host","principalId":"alice","principalType":"user"}});
            let accepted = receive_control(&store, &id, payload.clone()).await.unwrap();
            let journal = store
                .stream_chunks(&id, PUBLICATION_RECEIPTS_STREAM, 0, 100)
                .await
                .unwrap();
            let SessionJournalRecord::NativeIngress(record) =
                SessionJournalRecord::decode(&journal.chunks[1], 1).unwrap()
            else {
                panic!("actual ingress");
            };
            assert_eq!(record.event_id, accepted.event.event_id);
            assert_eq!(record.registered[0].delivery_id, "bare-public-id");
            assert_eq!(
                record.registered[0].kind,
                SessionProjectionKind::UnsupportedControl
            );
            let before = store.get_run(&id).await.unwrap().event_count;
            let mut conflict = payload.clone();
            conflict["auth"]["authenticator"] = json!("another-host");
            assert!(receive_control(&store, &id, conflict).await.is_err());
            assert_eq!(store.get_run(&id).await.unwrap().event_count, before);
            receive_control(&store, &id, payload).await.unwrap();
            cancel(&store, &id).await.unwrap();
            let facts = final_facts(&store, &id).await;
            assert_eq!(facts[0]["type"], "session.started");
            assert_eq!(
                facts[1]["data"],
                json!({"deliveryId":"bare-public-id","principal":{"id":"alice","type":"user"},"source":{"control":"from-the-future"}})
            );
            assert_eq!(
                facts[2]["data"],
                json!({"deliveryId":"bare-public-id","outcome":"failed","reason":"This session does not support the \"from-the-future\" command."})
            );
            assert_eq!(facts.last().unwrap()["type"], "session.ended");
            assert_eq!(
                facts
                    .iter()
                    .filter(|fact| fact["type"] == "delivery.admitted")
                    .count(),
                1
            );
            store
                .verify_session_terminal_publication(&id)
                .await
                .unwrap();
        }
    }

    #[tokio::test]
    async fn unrecognizable_and_reserved_controls_do_not_get_generated_public_receipts() {
        for (store, _directory) in stores().await {
            let id = session(&store, false).await;
            for payload in [
                json!({"kind":"future"}),
                json!({"kind":"future","deliveryId":""}),
                json!({"kind":"future","deliveryId":7}),
                json!({"kind":"authorization-callback","deliveryId":"internal","payloads":[]}),
            ] {
                receive_control(&store, &id, payload).await.unwrap();
                assert_eq!(
                    store
                        .stream_info(&id, PUBLICATION_RECEIPTS_STREAM)
                        .await
                        .unwrap()
                        .tail_index,
                    0
                );
            }
            cancel(&store, &id).await.unwrap();
            let facts = final_facts(&store, &id).await;
            assert!(facts.iter().all(|fact| !matches!(
                fact["type"].as_str(),
                Some("delivery.admitted" | "delivery.settled")
            )));
        }
    }

    #[tokio::test]
    async fn malformed_control_keeps_public_identity_and_native_failure_reason() {
        for (store, _directory) in stores().await {
            let id = session(&store, false).await;
            let payload = json!({"kind":"cancel","turnId":9,"deliveryId":"transport","delivery":{"deliveryId":"public","channelKind":"http"}});
            assert!(adam_protocol::decode_session_inbox_payload(&payload).is_err());
            receive_control(&store, &id, payload.clone()).await.unwrap();
            let mut alias = payload.clone();
            alias["deliveryId"] = json!("another-transport");
            receive_control(&store, &id, alias).await.unwrap();
            store
                .create_event(
                    Some(&id),
                    CreateEvent::new(
                        None,
                        EventData::RunFailed {
                            error: crate::error::StructuredError::new("private native failure"),
                            error_code: None,
                        },
                    ),
                    CreateEventParams::default(),
                )
                .await
                .unwrap();
            let facts = final_facts(&store, &id).await;
            let settled = facts
                .iter()
                .find(|fact| fact["type"] == "delivery.settled")
                .unwrap();
            assert_eq!(
                settled["data"],
                json!({"deliveryId":"public","outcome":"failed","reason":"This session does not support the \"cancel\" command."})
            );
            assert_eq!(facts[1]["data"]["source"], json!({"control":"cancel"}));
            assert!(
                !serde_json::to_string(settled)
                    .unwrap()
                    .contains("private native failure")
            );
            store
                .verify_session_terminal_publication(&id)
                .await
                .unwrap();
        }
    }

    #[tokio::test]
    async fn ordinary_guarded_ingress_registers_before_ack_and_conflicting_alias_rolls_back() {
        for (store, _directory) in stores().await {
            let id = session(&store, false).await;
            let hook = store
                .get_hook_by_token("native-session-inbox")
                .await
                .unwrap();
            let payload = json!({"kind":"send","deliveryId":"transport-domain","payload":{"message":"one"},"delivery":{"channelKind":"http","channelName":"eve","deliveryId":"public-domain"},"auth":{"attributes":{},"authenticator":"native-host","principalId":"alice","principalType":"user"}});
            let event = |payload| {
                CreateEvent::new(
                    Some(hook.hook_id.as_str()),
                    EventData::HookReceived {
                        token: Some(hook.token.clone()),
                        expected_purpose: Some(HookPurpose::SessionInbox),
                        payload,
                    },
                )
            };
            let accepted = store
                .create_event(
                    Some(&id),
                    event(payload.clone()),
                    CreateEventParams::default(),
                )
                .await
                .unwrap();
            let before = store.get_run(&id).await.unwrap().event_count;
            let mut conflict = payload.clone();
            conflict["payload"]["message"] = json!("changed");
            assert!(
                store
                    .create_event(Some(&id), event(conflict), CreateEventParams::default())
                    .await
                    .is_err()
            );
            assert_eq!(store.get_run(&id).await.unwrap().event_count, before);
            let mut conflict = payload.clone();
            conflict["auth"]["authenticator"] = json!("different-native-host");
            assert!(
                store
                    .create_event(Some(&id), event(conflict), CreateEventParams::default())
                    .await
                    .is_err()
            );
            assert_eq!(store.get_run(&id).await.unwrap().event_count, before);
            store
                .create_event(Some(&id), event(payload), CreateEventParams::default())
                .await
                .unwrap();
            cancel(&store, &id).await.unwrap();
            let facts = final_facts(&store, &id).await;
            assert_eq!(
                facts
                    .iter()
                    .filter(|fact| fact["type"] == "delivery.admitted")
                    .count(),
                1
            );
            assert_eq!(
                facts[1]["data"],
                json!({
                    "deliveryId":"public-domain",
                    "principal":{"id":"alice","type":"user"},
                    "source":{"channel":"http"},
                })
            );
            assert!(
                !serde_json::to_string(&facts)
                    .unwrap()
                    .contains("transport-domain")
            );
            let journal = store
                .stream_chunks(&id, PUBLICATION_RECEIPTS_STREAM, 0, 100)
                .await
                .unwrap();
            let registered = SessionJournalRecord::decode(&journal.chunks[1], 1).unwrap();
            let SessionJournalRecord::NativeIngress(registered) = registered else {
                panic!("actual ingress receipt")
            };
            assert_eq!(registered.event_id, accepted.event.event_id);
            store
                .verify_session_terminal_publication(&id)
                .await
                .unwrap();
        }
    }

    #[tokio::test]
    async fn failed_native_completed_precondition_leaves_run_and_projection_open() {
        for (store, _directory) in stores().await {
            let id = session(&store, true).await;
            let before = store.get_run(&id).await.unwrap();
            let result = store
                .create_event(
                    Some(&id),
                    CreateEvent::new(
                        None,
                        EventData::RunCompleted {
                            output: Some(json!({"unverified":true})),
                        },
                    ),
                    CreateEventParams::default(),
                )
                .await;
            assert!(matches!(result, Err(WorldError::Storage(_))));
            assert_eq!(store.get_run(&id).await.unwrap(), before);
            assert_eq!(
                store.stream_info(&id, SESSION_LINES_STREAM).await.unwrap(),
                StreamInfo {
                    tail_index: -1,
                    done: false
                }
            );
            store
                .create_event(
                    Some(&id),
                    CreateEvent::new(
                        None,
                        EventData::RunFailed {
                            error: crate::StructuredError::new("secret internal cause"),
                            error_code: Some("NATIVE_FAILURE".into()),
                        },
                    ),
                    CreateEventParams::default(),
                )
                .await
                .unwrap();
            let facts = final_facts(&store, &id).await;
            assert_eq!(facts[2]["data"]["outcome"], "failed");
            assert_eq!(
                facts.last().unwrap()["data"]["error"]["code"],
                "NATIVE_FAILURE"
            );
            assert!(
                !serde_json::to_string(&facts)
                    .unwrap()
                    .contains("secret internal cause")
            );
            store
                .verify_session_terminal_publication(&id)
                .await
                .unwrap();
        }
    }
    async fn consume_initial(store: &SharedStore, id: &str) -> (ExecutionOwner, JsonValue) {
        let input = json!({"native":"selected-initial"});
        for event in [
            CreateEvent::new(None, EventData::RunStarted {}),
            CreateEvent::new(
                Some("turn"),
                EventData::StepCreated {
                    step_name: "turnStep".into(),
                    input: input.clone(),
                },
            ),
            CreateEvent::new(
                Some("turn"),
                EventData::StepStarted {
                    step_name: Some("turnStep".into()),
                    attempt: Some(1),
                    owner_message_id: None,
                },
            ),
        ] {
            store
                .create_event(Some(id), event, CreateEventParams::default())
                .await
                .unwrap();
        }
        let lease = store
            .claim_run(id, "session-owner", Utc::now(), 60_000)
            .await
            .unwrap()
            .unwrap();
        let owner = ExecutionOwner {
            lease,
            step: Some(StepAttempt {
                step_id: "turn".into(),
                attempt: 1,
            }),
        };
        let line = adam_protocol::StoredSessionLine::Commit(adam_protocol::CommitLine {
            at: Utc::now().to_rfc3339(),
            facts: vec![
                json!({"type":"session.started","data":{}}),
                json!({"type":"delivery.admitted","data":{"deliveryId":id}}),
                json!({"type":"delivery.consumed","data":{"deliveryId":id,"turnId":"turn","parts":[]}}),
            ],
        });
        let transition = SessionPublicationTransition {
            terminal: SessionTerminalDelta {
                started: true,
                admitted: vec![id.into()],
                consumed: vec![SessionDeliveryConsumption {
                    delivery_id: id.into(),
                    turn_id: "turn".into(),
                }],
                ..Default::default()
            },
            source: json!({"nativeTurn":"turn"}),
        };
        store
            .publish_owned(
                id,
                OwnedPublication {
                    original_step_input: input.clone(),
                    key: PublicationKey {
                        step_id: "turn".into(),
                        attempt: Some(1),
                        ordinal: 0,
                    },
                    expected_receipt_tail: 0,
                    binding: Bytes::from_static(b"actual-initial"),
                    transition: Bytes::from(serde_json::to_vec(&transition).unwrap()),
                    appends: vec![PublicationAppend {
                        name: SESSION_LINES_STREAM.into(),
                        chunks: vec![Bytes::from(
                            adam_protocol::encode_session_line(&line).unwrap(),
                        )],
                    }],
                    close: vec![],
                },
                &owner,
            )
            .await
            .unwrap();
        (owner, input)
    }

    #[tokio::test]
    async fn cancellation_of_consumed_native_turn_is_cancelled_in_same_final_line() {
        for (store, _directory) in stores().await {
            let id = session(&store, true).await;
            let (owner, input) = consume_initial(&store, &id).await;
            cancel(&store, &id).await.unwrap();
            let chunks = store
                .stream_chunks(&id, SESSION_LINES_STREAM, 0, 100)
                .await
                .unwrap();
            assert_eq!(chunks.chunks.len(), 2);
            let mut projection = adam_protocol::DeliveryProjection::new(&id);
            for (index, bytes) in chunks.chunks.iter().enumerate() {
                let line: adam_protocol::StoredSessionLine = serde_json::from_slice(bytes).unwrap();
                projection.apply_line(index as u64, &line).unwrap();
            }
            let result = projection
                .result::<JsonValue>(&adam_protocol::DeliveryReceipt {
                    session_id: id.clone(),
                    delivery_id: id.clone(),
                })
                .unwrap();
            assert_eq!(result.outcome, adam_protocol::DeliveryOutcome::Handled);
            assert_eq!(result.status, adam_protocol::RequestStatus::Cancelled);
            assert!(result.session_ended);
            assert!(result.reply.is_none());
            assert!(matches!(
                store
                    .publish_owned(
                        &id,
                        OwnedPublication {
                            original_step_input: input,
                            key: PublicationKey {
                                step_id: "turn".into(),
                                attempt: Some(1),
                                ordinal: 1
                            },
                            expected_receipt_tail: 2,
                            binding: Bytes::new(),
                            transition: Bytes::new(),
                            appends: vec![],
                            close: vec![]
                        },
                        &owner
                    )
                    .await,
                Err(WorldError::ExecutionOwnershipLost)
            ));
            store
                .verify_session_terminal_publication(&id)
                .await
                .unwrap();
        }
    }

    #[tokio::test]
    async fn completed_ready_waits_for_actual_native_terminal_commit_and_preserves_null() {
        for (store, _directory) in stores().await {
            let id = session(&store, true).await;
            let (owner, input) = consume_initial(&store, &id).await;
            let raw = json!({"output":null});
            store
                .create_event(
                    Some(&id),
                    CreateEvent::new(
                        Some("turn"),
                        EventData::StepCompleted {
                            step_name: Some("turnStep".into()),
                            result: raw.clone(),
                        },
                    ),
                    CreateEventParams::default(),
                )
                .await
                .unwrap();
            let publish_input = json!({"completed":"turn"});
            for event in [
                CreateEvent::new(
                    Some("settle"),
                    EventData::StepCreated {
                        step_name: "settleDeliveries".into(),
                        input: publish_input.clone(),
                    },
                ),
                CreateEvent::new(
                    Some("settle"),
                    EventData::StepStarted {
                        step_name: Some("settleDeliveries".into()),
                        attempt: Some(1),
                        owner_message_id: None,
                    },
                ),
            ] {
                store
                    .create_event(Some(&id), event, CreateEventParams::default())
                    .await
                    .unwrap();
            }
            let owner = ExecutionOwner {
                step: Some(StepAttempt {
                    step_id: "settle".into(),
                    attempt: 1,
                }),
                ..owner
            };
            let entry = json!({"output":null});
            let ready = SessionTerminalReady {
                sources: vec![SessionCompletedSource {
                    proof: None,
                    step_id: "turn".into(),
                    input,
                    output: raw,
                }],
                expected_entry_result: entry.clone(),
                outcome: SessionTerminalOutcome::Completed,
                decisions: vec![SessionDeliverySettlement {
                    delivery_id: id.clone(),
                    outcome: adam_protocol::DeliveryOutcome::Handled,
                    turn_id: Some("turn".into()),
                    reason: None,
                    error: None,
                }],
                turns: vec![SessionTurnSettlement {
                    turn_id: "turn".into(),
                    outcome: SessionTurnOutcome::Completed,
                    reply: vec!["actual-result".into()],
                    error: None,
                }],
                parts: vec![SessionReplyPart::Result {
                    part_id: "actual-result".into(),
                    turn_id: "turn".into(),
                    value: JsonValue::Null,
                }],
                error: None,
            };
            let transition = SessionPublicationTransition {
                terminal: SessionTerminalDelta {
                    ready: Some(ready),
                    ..Default::default()
                },
                source: json!({"completed":"turn"}),
            };
            store
                .publish_owned(
                    &id,
                    OwnedPublication {
                        original_step_input: publish_input,
                        key: PublicationKey {
                            step_id: "settle".into(),
                            attempt: None,
                            ordinal: 0,
                        },
                        expected_receipt_tail: 1,
                        binding: Bytes::new(),
                        transition: Bytes::from(serde_json::to_vec(&transition).unwrap()),
                        appends: vec![],
                        close: vec![],
                    },
                    &owner,
                )
                .await
                .unwrap();
            assert_eq!(
                store.stream_info(&id, SESSION_LINES_STREAM).await.unwrap(),
                StreamInfo {
                    tail_index: 0,
                    done: false
                }
            );
            let chaos = ChaosStore::new(store.clone(), 1, ChaosMode::BeforeCommit);
            let complete = || {
                CreateEvent::new(
                    None,
                    EventData::RunCompleted {
                        output: Some(entry.clone()),
                    },
                )
            };
            assert!(
                chaos
                    .create_event(Some(&id), complete(), CreateEventParams::default())
                    .await
                    .is_err()
            );
            assert_eq!(
                store.stream_info(&id, SESSION_LINES_STREAM).await.unwrap(),
                StreamInfo {
                    tail_index: 0,
                    done: false
                }
            );
            let chaos = ChaosStore::new(store.clone(), 1, ChaosMode::AfterCommit);
            assert!(
                chaos
                    .create_event(Some(&id), complete(), CreateEventParams::default())
                    .await
                    .is_err()
            );
            store
                .verify_session_terminal_publication(&id)
                .await
                .unwrap();
            let mut projection = adam_protocol::DeliveryProjection::new(&id);
            let chunks = store
                .stream_chunks(&id, SESSION_LINES_STREAM, 0, 100)
                .await
                .unwrap();
            assert_eq!(chunks.chunks.len(), 2);
            for (index, bytes) in chunks.chunks.iter().enumerate() {
                projection
                    .apply_line(index as u64, &serde_json::from_slice(bytes).unwrap())
                    .unwrap();
            }
            let result = projection
                .result::<Option<String>>(&adam_protocol::DeliveryReceipt {
                    session_id: id.clone(),
                    delivery_id: id,
                })
                .unwrap();
            assert_eq!(result.data, adam_protocol::OutputPresence::Value(None));
            assert!(result.session_ended);
        }
    }
    #[tokio::test]
    async fn explicit_zero_terminal_commit_keeps_no_public_or_private_payload_sidecar() {
        for (store, _directory) in stores().await {
            let id = session_with_retention(&store, true, RunRetention::Zero).await;
            cancel(&store, &id).await.unwrap();
            store
                .verify_session_terminal_publication(&id)
                .await
                .unwrap();
            assert!(matches!(
                store.get_run(&id).await,
                Err(WorldError::RunExpired(_))
            ));
            assert!(store.list_streams(&id).await.unwrap().is_empty());
            for name in [SESSION_LINES_STREAM, PUBLICATION_RECEIPTS_STREAM] {
                assert!(matches!(
                    store.stream_chunks(&id, name, 0, 100).await,
                    Err(WorldError::StreamExpired { .. })
                ));
            }
        }
    }
    #[tokio::test]
    async fn persisted_null_completed_source_requires_actual_native_event_and_status() {
        let mut saw_persisted_none = false;
        for (store, _directory) in stores().await {
            let id = session(&store, true).await;
            let (_, input) = consume_initial(&store, &id).await;
            store
                .create_event(
                    Some(&id),
                    CreateEvent::new(
                        Some("turn"),
                        EventData::StepCompleted {
                            step_name: Some("turnStep".into()),
                            result: JsonValue::Null,
                        },
                    ),
                    CreateEventParams::default(),
                )
                .await
                .unwrap();
            let steps = store.list_steps(&id).await.unwrap();
            let events = load_all_events(store.as_ref(), &id).await.unwrap();
            let native = steps.iter().find(|step| step.step_id == "turn").unwrap();
            saw_persisted_none |= native.output.is_none();
            let source = SessionCompletedSource {
                proof: None,
                step_id: "turn".into(),
                input,
                output: JsonValue::Null,
            };
            let ready = SessionTerminalReady {
                sources: vec![source.clone()],
                expected_entry_result: JsonValue::Null,
                outcome: SessionTerminalOutcome::Completed,
                decisions: Vec::new(),
                turns: Vec::new(),
                parts: Vec::new(),
                error: None,
            };
            assert!(verify_completed(&ready, &id, &events, &steps).is_ok());
            assert!(verify_completed(&ready, &id, &[], &steps).is_err());
            let running = steps
                .iter()
                .map(|step| {
                    if step.step_id == "turn" {
                        Step {
                            status: StepStatus::Running,
                            ..step.clone()
                        }
                    } else {
                        step.clone()
                    }
                })
                .collect::<Vec<_>>();
            assert!(verify_completed(&ready, &id, &events, &running).is_err());
            let nonnull = SessionTerminalReady {
                sources: vec![SessionCompletedSource {
                    proof: None,
                    output: json!("not-null"),
                    ..source.clone()
                }],
                ..ready.clone()
            };
            assert!(verify_completed(&nonnull, &id, &events, &steps).is_err());
            let foreign = SessionTerminalReady {
                sources: vec![SessionCompletedSource {
                    proof: None,
                    input: json!({"foreign":"input"}),
                    ..source
                }],
                ..ready
            };
            assert!(verify_completed(&foreign, &id, &events, &steps).is_err());
        }
        assert!(
            saw_persisted_none,
            "the real SQLite roundtrip retains Null as None"
        );
    }
}

/// Removes payloads replay does not need until a particular completed step is delivered.
pub(crate) fn compact_replay_event(event: &mut Event) {
    match &mut event.data {
        EventData::StepCreated { input, .. } => *input = JsonValue::Null,
        EventData::StepCompleted { result, .. } => *result = JsonValue::Null,
        _ => {}
    }
}
