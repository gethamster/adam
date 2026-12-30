//! Source-checked private publication state. Serialized selectors are never capabilities.
use crate::error::{SessionError, SessionResult};
use adam_harness::usage_handoff::{
    ProviderCallDescriptor, ProviderCallLookup, ProviderCallOwner, ProviderCallSource,
};
use adam_protocol::{
    ActionResultError, ActionResultStatus, JsonValue, RuntimeActionRequest, RuntimeActionResult,
    StreamEvent, StreamEventBody,
};
use adam_workflow::store::{
    PUBLICATION_RECEIPTS_STREAM, SessionJournalRecord, SessionTerminalState,
};
use adam_workflow::{Event, EventData, SharedStore, Step, StepStatus};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeliveryOrigin {
    pub event_id: String,
    pub payload_index: usize,
    /// Position in the selected payload vector, retained explicitly across coalescing.
    pub selected_index: usize,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub response_indices: Vec<Option<usize>>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct SourceBinding {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current: Option<adam_workflow::store::SessionProjectionBatch>,
    /// 1: the publisher step's whole input (legacy records and small current steps).
    /// 2: native content-addressed input identity, persisted without whole-history copies.
    pub schema: u32,
    pub run_id: String,
    pub publisher_step_id: String,
    /// Schema 1: the publisher step's whole input, as stored. Present even when `null`.
    #[serde(
        default,
        deserialize_with = "present_value",
        skip_serializing_if = "Option::is_none"
    )]
    pub original_input: Option<JsonValue>,
    /// Schema 2 uses the native journal value identity, without copying the full input.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input_digest: Option<String>,
    pub completed: Vec<adam_workflow::store::SessionCompletedSource>,
    pub detail: SourceDetail,
}

fn present_value<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<JsonValue>, D::Error> {
    JsonValue::deserialize(deserializer).map(Some)
}

impl SourceBinding {
    /// The publisher step's input this binding carries: the whole input in schema 1, `null` in
    /// schema 2, which only verified turn step records take in memory.
    pub(crate) fn input(&self) -> &JsonValue {
        static NULL: JsonValue = JsonValue::Null;
        self.original_input.as_ref().unwrap_or(&NULL)
    }

    /// Whether this binding names `input` as its publisher step's input, in either schema.
    pub(crate) fn input_matches(&self, input: &JsonValue) -> bool {
        match (self.schema, &self.original_input, &self.input_digest) {
            (1, Some(original), None) => original == input,
            (2, None, Some(digest)) => {
                adam_workflow::store::session_value_identity(input)
                    .ok()
                    .as_ref()
                    == Some(digest)
            }
            _ => false,
        }
    }
}

/// Output bodies remain in the public stream and current session history. Publication folds
/// need only tool identity/status, so verified cached records do not retain another copy.
fn compact_tool_output(
    binding: &mut SourceBinding,
    record: &mut adam_workflow::store::PublicationRecord,
) {
    fn result(value: &mut RuntimeActionResult) {
        if let RuntimeActionResult::ToolResult(tool) = value {
            tool.output = JsonValue::Null;
        }
    }
    let calls = match &mut binding.detail {
        SourceDetail::Normalized { event, calls, .. } => {
            match &mut event.body {
                StreamEventBody::ActionResult(data) => result(&mut data.result),
                StreamEventBody::ActionPartial(data) => data.result.output = JsonValue::Null,
                _ => return,
            }
            // This comparison was proved against the actual stream before compaction. Keep
            // the small corresponding bytes for prefix coverage and leave stored bytes intact.
            for append in &mut record.appends {
                if append.name == "default" {
                    append.chunks =
                        vec![adam_protocol::encode_message_stream_event(event).to_vec()];
                }
            }
            calls.as_deref_mut()
        }
        SourceDetail::CallSuppressed { calls } => Some(calls.as_mut()),
        _ => None,
    };
    if let Some(calls) = calls
        && let NativeCallEvent::Result { result: value, .. } = &mut calls.original
    {
        result(value);
    }
}

/// Rewrites a verified publication record in memory so it holds `compact` (its binding with the
/// step input replaced by the input's digest) in both its binding and its transition's source.
/// Its terminal transition is kept exactly.
fn compact_record(
    record: &mut adam_workflow::store::PublicationRecord,
    compact: &SourceBinding,
) -> SessionResult<()> {
    // An unknown field is refused, never dropped by the rewrite.
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Parts<'a> {
        #[serde(borrow)]
        terminal: &'a serde_json::value::RawValue,
        #[serde(rename = "source")]
        _source: serde::de::IgnoredAny,
    }
    let binding = serde_json::to_vec(compact)?;
    let parts: Parts<'_> = serde_json::from_slice(&record.transition).map_err(|_| invalid())?;
    let mut transition = Vec::with_capacity(parts.terminal.get().len() + binding.len() + 24);
    transition.extend_from_slice(b"{\"terminal\":");
    transition.extend_from_slice(parts.terminal.get().as_bytes());
    transition.extend_from_slice(b",\"source\":");
    transition.extend_from_slice(&binding);
    transition.push(b'}');
    record.binding = binding;
    record.transition = transition;
    Ok(())
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct TransitionSource<'a> {
    #[serde(rename = "terminal")]
    _terminal: serde::de::IgnoredAny,
    #[serde(borrow)]
    source: &'a serde_json::value::RawValue,
}

// Core folding already validates the complete terminal transition. Compare its source against
// the same canonical typed binding without allocating a second tree of private source values.
fn transition_source_matches(
    binding: &SourceBinding,
    _binding_bytes: &[u8],
    transition: &[u8],
) -> SessionResult<bool> {
    let source: TransitionSource<'_> = serde_json::from_slice(transition).map_err(|_| invalid())?;
    // Equal raw copies are not enough: typed omitted fields and floating-point values may
    // normalize differently. Compare the same semantic values the original verifier checked.
    // Schema-2 bindings contain input identities, so this never expands session history.
    let actual: JsonValue = serde_json::from_str(source.source.get()).map_err(|_| invalid())?;
    let expected = serde_json::to_value(binding)?;
    Ok(actual == expected)
}

#[path = "current_working_set.rs"]
pub(crate) mod current_working_set;

#[path = "provider_current.rs"]
mod provider_current;

#[path = "delivery_state_cache.rs"]
pub mod cache;

#[path = "checked_records.rs"]
mod checked_records;
pub(crate) use checked_records::CheckedRecords;

pub(crate) struct DeliveryState {
    pub accounted_sources: BTreeSet<String>,
    pub pending_outcomes: Vec<super::turn_outcome_current::PendingOutcome>,
    pub terminal: SessionTerminalState,
    pub sources: Vec<adam_workflow::store::SessionStepSource>,
    /// Shared with the kept prefix, so a load never copies the run's journal records.
    pub records: std::sync::Arc<Vec<SessionJournalRecord>>,
    /// Shared with the kept prefix, so a load never copies the run's events.
    pub events: std::sync::Arc<Vec<Event>>,
    /// Shared with the store's step memo, so a load never clones whole-history step inputs.
    pub steps: Vec<std::sync::Arc<Step>>,
    parsed_bindings: cache::ParsedBindings,
    pub(crate) model_turns: Option<std::sync::Arc<BTreeMap<String, bool>>>,
    pub(crate) current_models: bool,
    pub(crate) current_calls: bool,
    native_calls: Option<std::sync::Arc<NativeCallProjection>>,
    current_native_calls: bool,
    pub(crate) call_rows: Option<
        std::sync::Arc<BTreeMap<String, super::delivery_publication::call_publication::CallRow>>,
    >,
    pub(crate) model_rows: Option<
        std::sync::Arc<BTreeMap<String, super::delivery_publication::model_publication::ModelRow>>,
    >,
}

/// Parses one publication's source binding and verifies it against the run's actual steps and
/// events, exactly as a full rebuild checks it.
fn verified_binding(
    run_id: &str,
    record: &adam_workflow::store::PublicationRecord,
    _events: &[Event],
    sources: &[adam_workflow::store::SessionStepSource],
) -> SessionResult<SourceBinding> {
    let binding: SourceBinding = serde_json::from_slice(&record.binding).map_err(|_| invalid())?;
    if binding.run_id != run_id || binding.publisher_step_id != record.key.step_id {
        return Err(invalid());
    }
    let native = sources
        .iter()
        .find(|source| {
            source.step.step_id == binding.publisher_step_id && source.step.run_id == run_id
        })
        .ok_or_else(|| invalid())?;
    let matched = match (
        binding.schema,
        &binding.original_input,
        &binding.input_digest,
    ) {
        (1, Some(input), None) => {
            adam_workflow::store::session_value_identity(input)? == native.proof.input
        }
        (2, None, Some(digest)) => *digest == native.proof.input,
        _ => false,
    };
    if !matched {
        return Err(invalid());
    }
    if let SourceDetail::Normalized { event, .. } = &binding.detail {
        let expected = adam_protocol::encode_message_stream_event(event);
        if !record.appends.iter().any(|append| {
            append.name == "default"
                && append.chunks.len() == 1
                && append.chunks[0].as_slice() == expected.as_ref()
        }) {
            return Err(invalid());
        }
    }
    for completed in &binding.completed {
        if !sources
            .iter()
            .any(|native| native.step.run_id == run_id && native.matches(completed))
        {
            return Err(invalid());
        }
    }
    if !transition_source_matches(&binding, &record.binding, &record.transition)? {
        return Err(invalid());
    }
    Ok(binding)
}

/// Loads a session's delivery state as a turn step does, returning its fold and record count.
#[cfg(feature = "test-seams")]
pub async fn load_for_test(
    store: &SharedStore,
    run_id: &str,
) -> SessionResult<Option<(SessionTerminalState, usize)>> {
    Ok(DeliveryState::load(store, run_id)
        .await?
        .map(|state| (state.terminal, state.records.len())))
}

/// Saved records that loads of a current state read and checked in this process, one by one.
#[cfg(feature = "test-seams")]
static RECORDS_READ: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

/// The checked records of a step that a test plays.
#[cfg(feature = "test-seams")]
pub struct StepForTest(CheckedRecords);

/// What one load in such a step returned, and what it cost.
#[cfg(feature = "test-seams")]
#[derive(Debug)]
pub struct LoadForTest {
    /// Everything the loaded state holds, as text.
    pub state: String,
    pub records: usize,
    /// How many of the records this load read from the journal.
    pub read: usize,
    /// How many records the step keeps now, and their bytes.
    pub kept: (usize, usize),
}

#[cfg(feature = "test-seams")]
impl StepForTest {
    #[allow(clippy::new_without_default)]
    pub fn new() -> Self {
        Self(CheckedRecords::new())
    }

    /// Loads the state as this step does. Nothing else may load a state meanwhile.
    pub async fn load(&self, store: &SharedStore, run_id: &str) -> SessionResult<LoadForTest> {
        let before = RECORDS_READ.load(std::sync::atomic::Ordering::SeqCst);
        let state = DeliveryState::load_in_step(store, run_id, Some(&self.0))
            .await?
            .ok_or_else(invalid)?;
        Ok(LoadForTest {
            state: state.described()?,
            records: state.records.len(),
            read: RECORDS_READ.load(std::sync::atomic::Ordering::SeqCst) - before,
            kept: self.0.held(),
        })
    }
}

/// Drops the verified prefix kept for `run_id`, so the next load rebuilds it from the start.
#[cfg(feature = "test-seams")]
pub fn forget_for_test(run_id: &str) {
    cache::forget(run_id);
}

/// Times a read of the current state starts again because a publication moved it meanwhile.
const MOVED_READS: u32 = 400;
/// The longest pause before such a read starts again.
const MOVED_READ_PAUSE: std::time::Duration = std::time::Duration::from_millis(25);

/// Journal records a load reads, verifies and compacts at a time.
const RECORDS_PER_PAGE: u64 = 16;

/// One lock per run with a load in progress, so loads of a run take turns.
fn load_lock(run_id: &str) -> std::sync::Arc<tokio::sync::Mutex<()>> {
    use std::collections::HashMap;
    use std::sync::{Arc, LazyLock, Weak};
    static LOCKS: LazyLock<parking_lot::Mutex<HashMap<String, Weak<tokio::sync::Mutex<()>>>>> =
        LazyLock::new(Default::default);
    let mut locks = LOCKS.lock();
    if let Some(lock) = locks.get(run_id).and_then(Weak::upgrade) {
        return lock;
    }
    locks.retain(|_, lock| lock.strong_count() > 0);
    let lock = Arc::new(tokio::sync::Mutex::new(()));
    locks.insert(run_id.to_string(), Arc::downgrade(&lock));
    lock
}

/// A refusal that names the place which refused, because hundreds of checks share this error.
#[track_caller]
pub(crate) fn invalid() -> SessionError {
    let place = std::panic::Location::caller();
    let file = std::path::Path::new(place.file()).file_stem();
    SessionError::message(format!(
        "{REFUSAL}{}:{}).",
        file.unwrap_or_default().display(),
        place.line()
    ))
}

const REFUSAL: &str = "The native Session delivery publication could not be verified (";

/// The place a refusal names, for a log. Any other error may repeat private content, so it
/// names nothing.
pub(crate) fn refusal_place(error: &SessionError) -> Option<String> {
    let text = error.to_string();
    let (_, place) = text.split_once(REFUSAL)?;
    place.split_once(')').map(|(place, _)| place.to_owned())
}

pub(crate) fn journal_position(record: &SessionJournalRecord) -> usize {
    match record {
        SessionJournalRecord::Publication(record) => record.receipt.receipt_index as usize,
        SessionJournalRecord::NativeStart(record)
        | SessionJournalRecord::NativeIngress(record)
        | SessionJournalRecord::NativeTerminal(record) => record.receipt_index as usize,
    }
}

impl DeliveryState {
    #[cfg(feature = "test-seams")]
    fn described(&self) -> SessionResult<String> {
        let bindings: Vec<_> = self
            .parsed_bindings
            .iter()
            .map(|(key, entry)| (key, &entry.0, &entry.1, entry.2))
            .collect();
        let calls: Option<Vec<_>> = self.call_rows.as_ref().map(|rows| {
            rows.iter()
                .map(|(id, row)| (id, serde_json::to_value(row)))
                .collect()
        });
        let models: Option<Vec<_>> = self.model_rows.as_ref().map(|rows| {
            rows.iter()
                .map(|(id, row)| (id, serde_json::to_value(row)))
                .collect()
        });
        Ok(format!(
            "{:#?}",
            (
                (
                    &self.accounted_sources,
                    &self.terminal,
                    &self.sources,
                    &self.events
                ),
                (&self.records, &self.steps, bindings),
                (&self.model_turns, models, calls),
                (
                    self.current_models,
                    self.current_calls,
                    self.current_native_calls
                ),
            )
        ))
    }

    pub(crate) fn next_receipt(&self) -> usize {
        (self.terminal.private_tail + 1) as usize
    }
    pub(crate) fn records_before(
        &self,
        before: usize,
    ) -> impl Iterator<Item = &SessionJournalRecord> {
        self.records
            .iter()
            .filter(move |record| journal_position(record) < before)
    }
    // Exact bytes key the parsed evidence. A binding is kept with the verified journal prefix
    // (see `cache`), never used to skip source or ownership validation of a new record.
    pub(crate) fn source_binding<'a>(
        &'a self,
        record: &adam_workflow::store::PublicationRecord,
    ) -> SessionResult<std::borrow::Cow<'a, SourceBinding>> {
        match self.parsed_bindings.get(&(
            record.key.step_id.clone(),
            record.key.attempt,
            record.key.ordinal,
        )) {
            Some(entry) if entry.0 == record.binding => Ok(std::borrow::Cow::Borrowed(&entry.1)),
            _ => Ok(std::borrow::Cow::Owned(
                serde_json::from_slice(&record.binding).map_err(|_| invalid())?,
            )),
        }
    }
    /// Compares the persisted identity with native metadata, without expanding history.
    pub(crate) fn step_input_matches(
        &self,
        binding: &SourceBinding,
        step: &std::sync::Arc<Step>,
    ) -> bool {
        if binding.schema == 2 && !self.sources.is_empty() {
            return binding.original_input.is_none()
                && self.sources.iter().any(|source| {
                    source.step.step_id == step.step_id
                        && source.step.run_id == step.run_id
                        && binding.input_digest.as_ref() == Some(&source.proof.input)
                });
        }
        binding.input_matches(&step.input)
    }

    /// Whether nothing was saved in the session since this state was read: no message, no stop
    /// and no record. A store that keeps no position for it says no.
    pub(crate) async fn is_current(&self, store: &SharedStore) -> SessionResult<bool> {
        let position = store
            .session_projection_tail(&self.terminal.session_run_id)
            .await?;
        Ok(position == Some(self.terminal.private_tail))
    }

    /// Whether this state was read with all of these steps.
    pub(crate) fn selects(&self, steps: &[String]) -> bool {
        steps
            .iter()
            .all(|id| self.sources.iter().any(|source| source.step.step_id == *id))
    }

    pub(crate) async fn load(store: &SharedStore, run_id: &str) -> SessionResult<Option<Self>> {
        Self::load_in_step(store, run_id, None).await
    }

    /// Loads the state for a running step, which reads and checks each saved record only once.
    pub(crate) async fn load_in_step(
        store: &SharedStore,
        run_id: &str,
        checked: Option<&CheckedRecords>,
    ) -> SessionResult<Option<Self>> {
        // Loads of one run take turns, so concurrent steps (such as those respawned at startup)
        // share one rebuild through the kept prefix instead of each rebuilding the journal.
        let lock = load_lock(run_id);
        let _turn = lock.lock().await;
        // Boxed: the paged rebuild is a large future, kept off its callers' stacks.
        let loaded = Box::pin(Self::load_with_prefix(store, run_id, checked)).await;
        if !matches!(loaded, Ok(Some(_))) {
            cache::forget(run_id);
        }
        loaded
    }

    pub(crate) async fn load_selected(
        store: &SharedStore,
        run_id: &str,
        extra: &[String],
        include_completed: bool,
    ) -> SessionResult<Option<Self>> {
        Self::load_selected_in_step(store, run_id, extra, include_completed, None).await
    }

    /// As [`Self::load_selected`], for a running step: see [`Self::load_in_step`].
    pub(crate) async fn load_selected_in_step(
        store: &SharedStore,
        run_id: &str,
        extra: &[String],
        include_completed: bool,
        checked: Option<&CheckedRecords>,
    ) -> SessionResult<Option<Self>> {
        if let Some(state) = Box::pin(Self::load_current(
            store,
            run_id,
            extra,
            include_completed,
            checked,
        ))
        .await?
        {
            return Ok(Some(state));
        }
        Self::load_in_step(store, run_id, checked).await
    }

    /// Reads the current state at one publication position. The read takes several queries, and
    /// a new message or another step can publish between them. That moves the position; it does
    /// not make the state invalid, so the read starts again. Only a failure at a position that
    /// did not move is reported.
    async fn load_current(
        store: &SharedStore,
        run_id: &str,
        extra: &[String],
        include_completed: bool,
        checked: Option<&CheckedRecords>,
    ) -> SessionResult<Option<Self>> {
        let mut pause = std::time::Duration::from_millis(1);
        for _ in 0..MOVED_READS {
            let position = store.session_projection_tail(run_id).await?;
            let read = Box::pin(Self::read_current(
                store,
                run_id,
                extra,
                include_completed,
                checked,
            ))
            .await;
            if read.is_ok() || store.session_projection_tail(run_id).await? == position {
                return read;
            }
            tokio::time::sleep(pause).await;
            pause = (pause * 2).min(MOVED_READ_PAUSE);
        }
        Err(SessionError::message(
            "The Session state kept changing while it was read.",
        ))
    }

    async fn read_current(
        store: &SharedStore,
        run_id: &str,
        extra: &[String],
        include_completed: bool,
        checked: Option<&CheckedRecords>,
    ) -> SessionResult<Option<Self>> {
        let Some(mut view) = store
            .session_delivery_view(run_id, extra, include_completed)
            .await?
        else {
            return Ok(None);
        };
        let mut records = BTreeMap::new();
        let mut bindings = cache::ParsedBindings::new();
        let mut interaction_sources = BTreeSet::new();
        // An approved call that waits for the rest of its batch still needs the records that
        // opened and settled its approval.
        let mut interactions = view
            .terminal
            .interactions
            .iter()
            .map(|interaction| interaction.interaction_id.clone())
            .collect::<BTreeSet<_>>();
        for (entry, value) in current_working_set::entries(
            store,
            run_id,
            current_working_set::APPROVED_CALL_SOURCE,
            &[],
        )
        .await?
        {
            let key: adam_workflow::store::PublicationKey = serde_json::from_value(value)?;
            interaction_sources.insert(key.step_id);
            interactions.insert(entry.key);
        }
        for interaction in &interactions {
            let Some((entry, value)) =
                current_working_set::entry(store, run_id, "interaction-source", interaction)
                    .await?
            else {
                return Err(invalid());
            };
            if entry.partition != *interaction || entry.active {
                return Err(invalid());
            }
            let key: adam_workflow::store::PublicationKey = serde_json::from_value(value)?;
            interaction_sources.insert(key.step_id);
        }
        for (entry, value) in
            current_working_set::entries(store, run_id, "approval-admission-source", &[]).await?
        {
            if !entry.active {
                return Err(invalid());
            }
            let key: adam_workflow::store::PublicationKey = serde_json::from_value(value)?;
            interaction_sources.insert(key.step_id);
        }
        interaction_sources
            .retain(|id| !view.sources.iter().any(|source| &source.step.step_id == id));
        if !interaction_sources.is_empty() {
            let extra = extra
                .iter()
                .cloned()
                .chain(interaction_sources)
                .collect::<Vec<_>>();
            view = store
                .session_delivery_view(run_id, &extra, include_completed)
                .await?
                .ok_or_else(|| invalid())?;
        }
        let partitions = view
            .sources
            .iter()
            .map(|source| (source.step.step_id.clone(), source.proof.input.clone()))
            .collect::<Vec<_>>();
        for (partition, input) in partitions {
            let mut after = None;
            loop {
                let page = store
                    .session_projection_entries(
                        run_id,
                        "source-record",
                        Some(&partition),
                        false,
                        after.as_deref(),
                        128,
                    )
                    .await?;
                if page.is_empty() {
                    break;
                }
                for entry in page {
                    if entry.group != "source-record"
                        || entry.partition != partition
                        || after.as_ref().is_some_and(|key| key >= &entry.key)
                    {
                        return Err(invalid());
                    }
                    after = Some(entry.key.clone());
                    if let Some((record, parsed)) =
                        checked.and_then(|checked| checked.get(&entry, &input))
                    {
                        checked_records::insert(&mut bindings, &record, parsed);
                        records.insert(record.receipt.receipt_index, record);
                        continue;
                    }
                    #[cfg(feature = "test-seams")]
                    RECORDS_READ.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    let key: adam_workflow::store::PublicationKey = serde_json::from_value(
                        store.get_journal_value(run_id, &entry.value).await?,
                    )?;
                    let mut record = store
                        .session_publication(run_id, &key)
                        .await?
                        .ok_or_else(|| invalid())?;
                    if record.key.step_id != partition
                        || entry.key != format!("{:020}", record.receipt.receipt_index)
                    {
                        return Err(invalid());
                    }
                    let binding: SourceBinding = serde_json::from_slice(&record.binding)?;
                    let needed = binding
                        .completed
                        .iter()
                        .map(|source| source.step_id.clone())
                        .filter(|id| !view.sources.iter().any(|source| &source.step.step_id == id))
                        .collect::<BTreeSet<_>>();
                    for ids in needed.into_iter().collect::<Vec<_>>().chunks(500) {
                        view.sources
                            .extend(store.session_step_sources_by_id(run_id, ids).await?);
                    }
                    let mut binding =
                        verified_binding(run_id, &record, &view.events, &view.sources)?;
                    // Release the full public tool body before reading the next source, even
                    // when one settlement selects many previously completed steps.
                    compact_tool_output(&mut binding, &mut record);
                    compact_record(&mut record, &binding)?;
                    let parsed = checked_records::parsed(&record, binding);
                    if let Some(checked) = checked {
                        checked.keep(&entry, &input, &record, &parsed);
                    }
                    checked_records::insert(&mut bindings, &record, parsed);
                    records.insert(record.receipt.receipt_index, record);
                }
            }
        }
        let mut kept = view.native_records;
        kept.extend(records.into_values().map(SessionJournalRecord::Publication));
        kept.sort_by_key(journal_position);
        let steps = view
            .sources
            .iter()
            .map(|source| source.step.clone())
            .collect();
        let mut state = Self {
            pending_outcomes: if include_completed {
                super::turn_outcome_current::load(store, run_id).await?
            } else {
                Vec::new()
            },
            accounted_sources: view.accounted_sources,
            terminal: view.terminal,
            sources: view.sources,
            events: std::sync::Arc::new(view.events),
            records: std::sync::Arc::new(kept),
            steps,
            parsed_bindings: bindings,
            model_rows: None,
            model_turns: None,
            current_models: false,
            current_calls: false,
            native_calls: None,
            current_native_calls: false,
            call_rows: None,
        };
        if !super::delivery_publication::model_publication::load_current(&mut state, store).await?
            || !super::delivery_publication::call_publication::load_current(&mut state, store)
                .await?
        {
            return Err(invalid());
        }
        NativeCallProjection::load_current(&mut state, store).await?;
        if !state.current_native_calls
            || store.session_projection_tail(run_id).await? != Some(state.terminal.private_tail)
        {
            return Err(invalid());
        }
        Ok(Some(state))
    }

    async fn load_with_prefix(
        store: &SharedStore,
        run_id: &str,
        checked: Option<&CheckedRecords>,
    ) -> SessionResult<Option<Self>> {
        if let Some(state) =
            Box::pin(Self::load_current(store, run_id, &[], false, checked)).await?
        {
            cache::forget(run_id);
            return Ok(Some(state));
        }
        let info = store
            .stream_info(run_id, PUBLICATION_RECEIPTS_STREAM)
            .await?;
        if info.tail_index < 0 {
            return Ok(None);
        }
        let end = u64::try_from(info.tail_index + 1).map_err(|_| invalid())?;
        // Reuse the verified prefix only while the journal still holds exactly its last record.
        let mut reused = None;
        if let Some(prefix) = cache::take(store, run_id) {
            let count = prefix.records.len() as u64;
            if count <= end {
                let page = store
                    .stream_chunks(run_id, PUBLICATION_RECEIPTS_STREAM, count - 1, 1)
                    .await?;
                if page.start_index == count - 1
                    && page.chunks.len() == 1
                    && cache::sha256_bytes(page.chunks[0].as_ref()) == prefix.last_record_sha256
                {
                    reused = Some(prefix);
                }
            }
        }
        let mut kept_events = None;
        if let Some(prefix) = reused.as_mut() {
            let events = std::mem::take(&mut prefix.events);
            kept_events = cache::extend_events(store, run_id, events)
                .await?
                .map(|(events, added)| (events, prefix.events_bytes + added));
            if kept_events.is_none() {
                reused = None;
            }
        }
        if reused.is_none() {
            cache::note_full_rebuild();
        }
        // Events and steps are read after the journal's length and before its records: every
        // record below `end` committed its events and steps first, so they are all present.
        let (events, events_bytes) = match kept_events {
            Some(kept) => kept,
            None => {
                let mut events = Vec::new();
                loop {
                    let after = events.last().map_or(0, |event: &Event| event.slot);
                    let page = store.list_session_events(run_id, after, 500).await?;
                    if page.is_empty() {
                        break;
                    }
                    events.extend(page);
                }
                let bytes = cache::events_bytes(&events);
                (std::sync::Arc::new(events), bytes)
            }
        };
        let sources = store.session_step_sources(run_id).await?;
        let steps = sources
            .iter()
            .map(|source| source.step.clone())
            .collect::<Vec<_>>();
        let start = reused
            .as_ref()
            .map_or(0, |prefix| prefix.records.len() as u64);
        let (mut records, mut last_record_sha256, mut terminal, mut bindings) = match reused {
            Some(prefix) => (
                prefix.records,
                prefix.last_record_sha256,
                prefix.terminal,
                prefix.bindings,
            ),
            None => (
                std::sync::Arc::new(Vec::new()),
                [0u8; 32],
                None,
                cache::ParsedBindings::new(),
            ),
        };
        // Read, verify and compact the new records a page at a time, so a rebuild holds at most
        // one page of records as stored; verified records keep only their compact form.
        let mut next = start;
        while next < end {
            let page = store
                .stream_chunks(
                    run_id,
                    PUBLICATION_RECEIPTS_STREAM,
                    next,
                    (end - next).min(RECORDS_PER_PAGE) as usize,
                )
                .await?;
            if page.start_index != next || page.chunks.is_empty() {
                return Err(invalid());
            }
            let records_mut = std::sync::Arc::make_mut(&mut records);
            let page_start = records_mut.len();
            for bytes in page.chunks {
                let record = SessionJournalRecord::decode(&bytes, next)?;
                for (append, range) in record.appends().iter().zip(record.ranges()) {
                    let actual = store
                        .stream_chunks(
                            run_id,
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
                            .any(|(actual, expected)| actual.as_ref() != expected.as_slice())
                    {
                        return Err(invalid());
                    }
                }
                records_mut.push(record);
                last_record_sha256 = cache::sha256_bytes(bytes.as_ref());
                next += 1;
                if next > end {
                    return Err(invalid());
                }
            }
            terminal = Some(Self::verify_records(
                run_id,
                records_mut,
                page_start,
                terminal,
                &mut bindings,
                &events,
                &sources,
            )?);
        }
        let terminal = terminal.ok_or_else(|| invalid())?;
        let mut state = Self {
            accounted_sources: BTreeSet::new(),
            pending_outcomes: Vec::new(),
            model_rows: None,
            model_turns: None,
            current_models: false,
            current_calls: false,
            native_calls: None,
            current_native_calls: false,
            call_rows: None,
            sources,
            parsed_bindings: bindings,
            terminal,
            records,
            events,
            steps,
        };
        if !super::delivery_publication::model_publication::load_current(&mut state, store).await? {
            super::delivery_publication::validate_model_publications(&mut state)?;
        }
        if !super::delivery_publication::call_publication::load_current(&mut state, store).await? {
            super::delivery_publication::validate_call_publications(&mut state)?;
        }
        NativeCallProjection::load_current(&mut state, store).await?;
        cache::keep(
            store,
            run_id,
            std::sync::Arc::clone(&state.records),
            last_record_sha256,
            Some(state.terminal.clone()),
            state.parsed_bindings.clone(),
            state.events.clone(),
            events_bytes,
        );
        Ok(Some(state))
    }

    /// Folds and verifies `records[start..]` onto the already verified prefix `records[..start]`
    /// (its fold `terminal` and parsed `bindings`), with the same checks a full rebuild applies
    /// to each record. Each verified publication is then kept in its compact form: its step
    /// input is replaced by the input's digest, in memory only.
    #[allow(clippy::too_many_arguments)]
    fn verify_records(
        run_id: &str,
        records: &mut [SessionJournalRecord],
        start: usize,
        terminal: Option<SessionTerminalState>,
        parsed_bindings: &mut cache::ParsedBindings,
        events: &[Event],
        sources: &[adam_workflow::store::SessionStepSource],
    ) -> SessionResult<SessionTerminalState> {
        let Some(terminal) = SessionTerminalState::fold_from_sources(
            run_id,
            terminal,
            start,
            &records[start..],
            events,
            sources,
        )?
        else {
            return Err(invalid());
        };
        for record in &mut records[start..] {
            if let SessionJournalRecord::Publication(record) = record {
                let mut binding = verified_binding(run_id, record, events, sources)?;
                if let Some(native) = sources.iter().find(|source| {
                    source.step.step_id == binding.publisher_step_id
                        && adam_workflow::store::compact_session_step(&source.step.step_name)
                }) {
                    binding.schema = 2;
                    binding.original_input = None;
                    binding.input_digest = Some(native.proof.input.clone());
                }
                compact_tool_output(&mut binding, record);
                compact_record(record, &binding)?;
                parsed_bindings.insert(
                    (
                        record.key.step_id.clone(),
                        record.key.attempt,
                        record.key.ordinal,
                    ),
                    std::sync::Arc::new({
                        let bytes = cache::binding_bytes(&record.binding, &binding);
                        (record.binding.clone(), binding, bytes)
                    }),
                );
            }
        }
        Ok(terminal)
    }

    #[track_caller]
    pub(crate) fn verify_completed(
        &self,
        source: &adam_workflow::store::SessionCompletedSource,
    ) -> SessionResult<()> {
        if self.sources.is_empty() {
            return verify_completed(
                &self.terminal.session_run_id,
                source,
                &self.steps,
                &self.events,
            );
        }
        if self.sources.iter().any(|native| {
            native.step.run_id == self.terminal.session_run_id && native.matches(source)
        }) {
            Ok(())
        } else {
            Err(invalid())
        }
    }

    /// Adds the deliveries of answers that the session still holds. A delivery settles as soon
    /// as its turn waits, and the current view then leaves it out, but its answer may be decided
    /// later: after a sign-in, or together with the other answers of its batch.
    pub(crate) async fn include_held_answers(
        &mut self,
        store: &SharedStore,
        held: &[adam_protocol::SessionDeliveryCarrier],
    ) -> SessionResult<()> {
        let missing = held
            .iter()
            .filter(|carrier| {
                self.origin_ids(&[DeliveryOrigin {
                    event_id: carrier.source_event_id.clone(),
                    payload_index: carrier.payload_index,
                    selected_index: 0,
                    response_indices: Vec::new(),
                }])
                .is_err()
            })
            .map(|carrier| carrier.source_event_id.clone())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect::<Vec<_>>();
        for ids in missing.chunks(500) {
            let found = store
                .session_registered_sources(&self.terminal.session_run_id, ids)
                .await?;
            for delivery in found.deliveries {
                if !self
                    .terminal
                    .deliveries
                    .iter()
                    .any(|known| known.delivery_id == delivery.delivery_id)
                {
                    self.terminal.deliveries.push(delivery);
                }
            }
            let events = std::sync::Arc::make_mut(&mut self.events);
            for event in found.events {
                if !events.iter().any(|known| known.slot == event.slot) {
                    events.push(event);
                }
            }
            events.sort_by_key(|event| event.slot);
        }
        Ok(())
    }

    pub(crate) fn origin_ids(&self, origins: &[DeliveryOrigin]) -> SessionResult<Vec<String>> {
        let mut ids = Vec::new();
        for origin in origins {
            let event = self
                .events
                .iter()
                .find(|event| {
                    event.event_id == origin.event_id
                        && event.run_id == self.terminal.session_run_id
                })
                .ok_or_else(|| invalid())?;
            if !matches!(
                event.data,
                EventData::RunCreated { .. } | EventData::HookReceived { .. }
            ) {
                return Err(invalid());
            }
            let delivery = self
                .terminal
                .deliveries
                .iter()
                .find(|delivery| {
                    delivery.sources.iter().any(|source| match source {
                        adam_workflow::store::SessionNativeSource::Initial {
                            event_id,
                            payload_ordinal,
                        }
                        | adam_workflow::store::SessionNativeSource::Inbox {
                            event_id,
                            payload_ordinal,
                            ..
                        } => {
                            event_id == &origin.event_id && *payload_ordinal == origin.payload_index
                        }
                    })
                })
                .ok_or_else(|| invalid())?;
            if !ids.contains(&delivery.delivery_id) {
                ids.push(delivery.delivery_id.clone());
            }
        }
        Ok(ids)
    }
}

#[track_caller]
pub(crate) fn verify_completed<S: std::borrow::Borrow<Step>>(
    run_id: &str,
    source: &adam_workflow::store::SessionCompletedSource,
    steps: &[S],
    events: &[Event],
) -> SessionResult<()> {
    let step = steps
        .iter()
        .map(std::borrow::Borrow::borrow)
        .find(|step| step.run_id == run_id && step.step_id == source.step_id)
        .ok_or_else(|| invalid())?;
    if source.proof.is_some() {
        let output = step.output.as_ref().unwrap_or(&JsonValue::Null);
        let native = adam_workflow::store::SessionStepSource {
            step: std::sync::Arc::new(step.clone()),
            proof: adam_workflow::store::SessionSourceProof {
                input: adam_workflow::store::session_value_identity(&step.input)?,
                output: adam_workflow::store::session_value_identity(output)?,
            },
            completed: events.iter().any(|event| event.run_id == run_id && event.correlation_id.as_deref() == Some(&step.step_id)
                && matches!(&event.data, EventData::StepCompleted {result,..} if result == output)),
        };
        return if native.matches(source) {
            Ok(())
        } else {
            Err(invalid())
        };
    }
    let matches_output = match &step.output {
        Some(output) => output == &source.output,
        None => source.output.is_null(),
    };
    if step.status != StepStatus::Completed || step.input != source.input || !matches_output
        || !events.iter().any(|event| event.run_id == run_id && event.correlation_id.as_deref() == Some(source.step_id.as_str()) && matches!(&event.data, EventData::StepCompleted { result, .. } if result == &source.output)) {
        return Err(invalid());
    }
    Ok(())
}

pub(crate) fn projection_item(
    payload: &JsonValue,
    initial: bool,
    ordinal: usize,
) -> SessionResult<adam_workflow::SessionProjectionItem> {
    use adam_workflow::{SessionProjectionItem, SessionProjectionKind, SessionProjectionPrincipal};
    let context = payload.get("serializedContext");
    let auth = if initial {
        context.and_then(|context| context.get("eve.auth"))
    } else {
        payload.get("auth")
    }
    .filter(|auth| !auth.is_null());
    let principal = auth
        .map(|auth| -> SessionResult<_> {
            let auth: adam_protocol::SessionAuthContext = serde_json::from_value(auth.clone())?;
            Ok(SessionProjectionPrincipal {
                id: auth.principal_id,
                principal_type: auth.principal_type,
                issuer: auth.issuer,
            })
        })
        .transpose()?;
    let kind = payload
        .get("kind")
        .and_then(JsonValue::as_str)
        .unwrap_or("");
    let body = if initial {
        payload.get("input")
    } else if kind == "deliver" {
        payload
            .get("payloads")
            .and_then(JsonValue::as_array)
            .and_then(|entries| entries.get(ordinal))
    } else {
        payload.get("payload")
    };
    let metadata = if initial {
        context.and_then(|context| context.get("eve.channelDelivery"))
    } else if kind == "deliver" {
        payload
            .get("deliveryMetadata")
            .and_then(JsonValue::as_array)
            .and_then(|entries| {
                entries.iter().find(|entry| {
                    entry.get("payloadIndex").and_then(JsonValue::as_u64) == Some(ordinal as u64)
                })
            })
            .and_then(|entry| entry.get("metadata").or(Some(entry)))
    } else {
        payload.get("delivery")
    };
    let kind = match kind {
        "cancel" => SessionProjectionKind::Cancel,
        "clear" => SessionProjectionKind::Clear,
        "compact" => SessionProjectionKind::Compact,
        "reset" | "end" => SessionProjectionKind::End,
        _ => {
            if body
                .and_then(|body| body.get("inputResponses"))
                .and_then(JsonValue::as_array)
                .is_some_and(|entries| !entries.is_empty())
            {
                SessionProjectionKind::Respond
            } else {
                SessionProjectionKind::Send
            }
        }
    };
    Ok(SessionProjectionItem {
        payload_ordinal: ordinal,
        delivery_id: metadata
            .and_then(|metadata| metadata.get("deliveryId"))
            .and_then(JsonValue::as_str)
            .map(str::to_owned),
        kind,
        principal,
        channel: metadata
            .and_then(|metadata| metadata.get("channelKind"))
            .and_then(JsonValue::as_str)
            .map(str::to_owned),
    })
}

pub(crate) fn ingress_projection(
    payload: &JsonValue,
) -> SessionResult<adam_workflow::SessionIngressProjection> {
    let count = if payload.get("kind").and_then(JsonValue::as_str) == Some("deliver") {
        payload
            .get("payloads")
            .and_then(JsonValue::as_array)
            .map_or(0, Vec::len)
    } else {
        1
    };
    Ok(adam_workflow::SessionIngressProjection {
        original_payload: payload.clone(),
        deliveries: (0..count)
            .map(|ordinal| projection_item(payload, false, ordinal))
            .collect::<SessionResult<_>>()?,
    })
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "kebab-case", deny_unknown_fields)]
pub(crate) enum SourceDetail {
    NativeWorkflowChild,
    WorkflowStarted {
        call_id: String,
        input: Box<crate::tools::workflow::types::WorkflowToolRunInput>,
    },
    WorkflowEnded {
        call_id: String,
    },
    TaskStarted {
        entry: Box<adam_tasks::workflow_tool_runs::WorkflowToolRun>,
        run_input: Box<crate::tools::workflow::types::WorkflowToolRunInput>,
    },
    TaskEnded {
        task_id: String,
    },
    NativeCall {
        transition: Box<adam_harness::native_call_publication::NativeCallTransition>,
        decision: Option<Box<adam_harness::usage_handoff::SessionDeliveryDecision>>,
    },
    ModelStarted {
        owner_turn: String,
        model: adam_harness::usage_handoff::NativeModelStartSource,
    },
    ModelTerminals {
        models: Vec<adam_harness::usage_handoff::ModelAttemptFact>,
    },
    Transition,
    Normalized {
        event: Box<adam_protocol::StreamEvent>,
        owner_turn: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        calls: Option<Box<NativeCallBinding>>,
    },
    CallSuppressed {
        calls: Box<NativeCallBinding>,
    },
    CallAcknowledged {
        owner: ProviderCallOwner,
        ordinal: u64,
    },
    CallCoverage {
        owner: ProviderCallOwner,
    },
    Maintenance {
        decision: adam_harness::usage_handoff::SessionMaintenanceDecision,
    },
    SkippedCarriers {
        origins: Vec<DeliveryOrigin>,
        reason: String,
    },
    Decisions {
        decisions: Vec<adam_harness::usage_handoff::SessionDeliveryDecision>,
    },
}

/// Persisted native data; only the private prefix and original step can validate ownership.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct NativeProviderCall {
    pub source: ProviderCallSource,
    pub owner: ProviderCallOwner,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct NativeCallBinding {
    pub provider: Vec<NativeProviderCall>,
    pub original: NativeCallEvent,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(
    tag = "kind",
    rename_all = "kebab-case",
    rename_all_fields = "camelCase",
    deny_unknown_fields
)]
pub(crate) enum NativeCallEvent {
    Requested {
        actions: Vec<RuntimeActionRequest>,
        sequence: u64,
        step_index: u64,
        turn_id: String,
    },
    Result {
        result: RuntimeActionResult,
        status: ActionResultStatus,
        error: Option<ActionResultError>,
        sequence: u64,
        step_index: u64,
        turn_id: String,
    },
}

impl NativeCallEvent {
    pub(crate) fn from_event(event: &StreamEventBody) -> Option<Self> {
        match event {
            StreamEventBody::ActionsRequested(data) => Some(Self::Requested {
                actions: data.actions.clone(),
                sequence: data.sequence,
                step_index: data.step_index,
                turn_id: data.turn_id.clone(),
            }),
            StreamEventBody::ActionResult(data) => Some(Self::Result {
                result: data.result.clone(),
                status: data.status,
                error: data.error.clone(),
                sequence: data.sequence,
                step_index: data.step_index,
                turn_id: data.turn_id.clone(),
            }),
            _ => None,
        }
    }
    fn coordinates(&self) -> (u64, u64, &str) {
        match self {
            Self::Requested {
                sequence,
                step_index,
                turn_id,
                ..
            }
            | Self::Result {
                sequence,
                step_index,
                turn_id,
                ..
            } => (*sequence, *step_index, turn_id),
        }
    }
    fn ids(&self) -> Vec<&str> {
        match self {
            Self::Requested { actions, .. } => {
                actions.iter().map(RuntimeActionRequest::call_id).collect()
            }
            Self::Result { result, .. } => vec![result.call_id()],
        }
    }
}

#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ProviderEntry {
    call: NativeProviderCall,
    terminal: bool,
    suppressed: bool,
}
#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct PartialCall {
    owner: ProviderCallOwner,
    tool: String,
    sequence: u64,
    step_index: u64,
    turn_id: String,
}

#[derive(Clone)]
pub(crate) struct NativeCallProjection {
    coverage: bool,
    provider: BTreeMap<String, ProviderEntry>,
    unbound: BTreeSet<String>,
    partial: BTreeMap<String, PartialCall>,
    publications: BTreeMap<(String, u32, u64), bool>,
}

fn request_tool(request: &RuntimeActionRequest) -> Option<&str> {
    match request {
        RuntimeActionRequest::ToolCall { tool_name, .. } => Some(tool_name),
        _ => None,
    }
}
fn result_identity(a: &RuntimeActionResult, b: &RuntimeActionResult) -> bool {
    a.call_id() == b.call_id()
        && a.parent_call_id() == b.parent_call_id()
        && a.kind() == b.kind()
        && match (a, b) {
            (RuntimeActionResult::ToolResult(a), RuntimeActionResult::ToolResult(b)) => {
                a.tool_name == b.tool_name
            }
            _ => true,
        }
}
fn descriptor(call: &NativeProviderCall) -> ProviderCallDescriptor {
    ProviderCallDescriptor::from_native(call.source.clone(), call.owner.clone())
}

pub(crate) fn publication_owner(
    state: &DeliveryState,
    binding: &SourceBinding,
    record: &adam_workflow::store::PublicationRecord,
) -> SessionResult<ProviderCallOwner> {
    let owner = ProviderCallOwner {
        run_id: binding.run_id.clone(),
        step_id: binding.publisher_step_id.clone(),
        attempt: record.receipt.committed_attempt,
    };
    let step = state
        .steps
        .iter()
        .find(|step| step.run_id == owner.run_id && step.step_id == owner.step_id)
        .ok_or_else(|| invalid())?;
    if !matches!(binding.schema, 1 | 2)
        || owner.run_id != state.terminal.session_run_id
        || record.key.step_id != owner.step_id
        || record.key.attempt != Some(owner.attempt)
        || record.receipt.key != record.key
        || owner.attempt == 0
        || owner.attempt > step.attempt
        || step.step_name != "turnStep"
        || !state.step_input_matches(binding, step)
    {
        return Err(invalid());
    }
    Ok(owner)
}

impl NativeCallProjection {
    pub(crate) fn acknowledged(
        &self,
        owner: &ProviderCallOwner,
        ordinal: u64,
    ) -> SessionResult<bool> {
        self.publications
            .get(&(owner.step_id.clone(), owner.attempt, ordinal))
            .copied()
            .ok_or_else(|| invalid())
    }
    pub(crate) fn covered(&self) -> bool {
        self.coverage
    }
    pub(crate) fn fold(state: &DeliveryState) -> SessionResult<std::sync::Arc<Self>> {
        if let Some(projection) = &state.native_calls {
            return Ok(projection.clone());
        }
        Self::legacy(state).map(std::sync::Arc::new)
    }
    fn empty() -> Self {
        Self {
            coverage: false,
            provider: BTreeMap::new(),
            unbound: BTreeSet::new(),
            partial: BTreeMap::new(),
            publications: BTreeMap::new(),
        }
    }
    fn legacy(state: &DeliveryState) -> SessionResult<Self> {
        let mut projection = Self::empty();
        for record in state.records.iter() {
            projection.apply_record(state, record)?;
        }
        Ok(projection)
    }
    fn apply_record(
        &mut self,
        state: &DeliveryState,
        entry: &SessionJournalRecord,
    ) -> SessionResult<()> {
        let SessionJournalRecord::Publication(record) = entry else {
            return Ok(());
        };
        let binding = state.source_binding(record)?;
        match &binding.detail {
            SourceDetail::CallCoverage { owner } => {
                let first = state
                    .events
                    .iter()
                    .filter(|event| event.run_id == state.terminal.session_run_id)
                    .filter_map(|event| match &event.data {
                        EventData::StepCreated { step_name, .. } if step_name == "turnStep" => {
                            event.correlation_id.as_ref().map(|id| (event.slot, id))
                        }
                        _ => None,
                    })
                    .min_by_key(|(slot, _)| *slot)
                    .map(|(_, id)| id);
                if self.coverage
                    || publication_owner(state, &binding, record)? != *owner
                    || owner.attempt != 1
                    || first != Some(&owner.step_id)
                {
                    return Err(invalid());
                }
                self.coverage = true;
            }
            SourceDetail::CallAcknowledged { owner, ordinal } => {
                if publication_owner(state, &binding, record)? != *owner
                    || !self.publications.contains_key(&(
                        owner.step_id.clone(),
                        owner.attempt,
                        *ordinal,
                    ))
                    || self
                        .publications
                        .insert((owner.step_id.clone(), owner.attempt, *ordinal), true)
                        != Some(false)
                {
                    return Err(invalid());
                }
            }
            SourceDetail::Normalized {
                event,
                calls: Some(calls),
                ..
            } => {
                let owner = publication_owner(state, &binding, record)?;
                self.validate(&owner, calls, Some(event))?;
                self.apply(&owner, calls, Some(event))?;
                self.publications
                    .insert((owner.step_id, owner.attempt, record.key.ordinal), false);
            }
            SourceDetail::CallSuppressed { calls } => {
                let owner = publication_owner(state, &binding, record)?;
                if !record
                    .appends
                    .iter()
                    .all(|append| append.name != "default" || append.chunks.is_empty())
                {
                    return Err(invalid());
                }
                self.validate(&owner, calls, None)?;
                self.apply(&owner, calls, None)?;
                self.publications
                    .insert((owner.step_id, owner.attempt, record.key.ordinal), false);
            }
            SourceDetail::Normalized {
                event, calls: None, ..
            } => {
                if let Some(call) = NativeCallEvent::from_event(&event.body) {
                    self.unbound
                        .extend(call.ids().into_iter().map(str::to_owned));
                }
                if let StreamEventBody::ActionInputAppended(data) = &event.body {
                    let owner = publication_owner(state, &binding, record)?;
                    if let Some(prior) = self.partial.get(&data.call_id) {
                        if prior.owner != owner
                            || prior.tool != data.tool_name
                            || (prior.sequence, prior.step_index, prior.turn_id.as_str())
                                != (data.sequence, data.step_index, data.turn_id.as_str())
                        {
                            self.unbound.insert(data.call_id.clone());
                        }
                    } else {
                        self.partial.insert(
                            data.call_id.clone(),
                            PartialCall {
                                owner,
                                tool: data.tool_name.clone(),
                                sequence: data.sequence,
                                step_index: data.step_index,
                                turn_id: data.turn_id.clone(),
                            },
                        );
                    }
                }
                if let StreamEventBody::ActionPartial(data) = &event.body
                    && !self.provider.contains_key(&data.result.call_id)
                {
                    self.unbound.insert(data.result.call_id.clone());
                }
            }
            _ => {}
        }
        Ok(())
    }
    pub(crate) fn lookup(
        &self,
        call_id: &str,
        parent: Option<&str>,
        tool: &str,
    ) -> SessionResult<ProviderCallLookup> {
        if self.unbound.contains(call_id) {
            return Ok(ProviderCallLookup::Unavailable);
        }
        let Some(entry) = self.provider.get(call_id) else {
            return Ok(if !self.coverage || self.partial.contains_key(call_id) {
                ProviderCallLookup::Unavailable
            } else {
                ProviderCallLookup::Absent
            });
        };
        if entry.call.source.request.parent_call_id() != parent
            || request_tool(&entry.call.source.request) != Some(tool)
        {
            return Err(invalid());
        }
        Ok(if !self.coverage || (entry.suppressed && !entry.terminal) {
            ProviderCallLookup::Unavailable
        } else if entry.terminal {
            ProviderCallLookup::Settled(descriptor(&entry.call))
        } else {
            ProviderCallLookup::Pending(descriptor(&entry.call))
        })
    }
    pub(crate) fn validate(
        &self,
        owner: &ProviderCallOwner,
        binding: &NativeCallBinding,
        normalized: Option<&StreamEvent>,
    ) -> SessionResult<()> {
        if !self.coverage && !binding.provider.is_empty() {
            return Err(invalid());
        }
        if let Some(normalized) = normalized {
            let actual = NativeCallEvent::from_event(&normalized.body).ok_or_else(|| invalid())?;
            if actual.coordinates() != binding.original.coordinates() {
                return Err(invalid());
            }
            let same = match (&binding.original, &actual) {
                (
                    NativeCallEvent::Requested { actions: a, .. },
                    NativeCallEvent::Requested { actions: b, .. },
                ) => a == b,
                (
                    NativeCallEvent::Result { result: a, .. },
                    NativeCallEvent::Result { result: b, .. },
                ) => result_identity(a, b),
                _ => false,
            };
            if !same {
                return Err(invalid());
            }
        }
        let mut ids = BTreeSet::new();
        for id in binding.original.ids() {
            if id.is_empty() || !ids.insert(id) {
                return Err(invalid());
            }
        }
        let mut provider = BTreeSet::new();
        for call in &binding.provider {
            let source = &call.source;
            let id = source.request.call_id();
            if request_tool(&source.request).is_none()
                || !provider.insert(id)
                || self.unbound.contains(id)
                || (source.sequence, source.step_index, source.turn_id.as_str())
                    != binding.original.coordinates()
            {
                return Err(invalid());
            }
            match &binding.original {
                NativeCallEvent::Requested { actions, .. } => {
                    if call.owner != *owner
                        || self.provider.contains_key(id)
                        || !actions.iter().any(|action| action == &source.request)
                    {
                        return Err(invalid());
                    }
                    if let Some(partial) = self.partial.get(id)
                        && (partial.owner != *owner
                            || request_tool(&source.request) != Some(partial.tool.as_str())
                            || (
                                partial.sequence,
                                partial.step_index,
                                partial.turn_id.as_str(),
                            ) != binding.original.coordinates())
                    {
                        return Err(invalid());
                    }
                }
                NativeCallEvent::Result { result, .. } => {
                    let Some(entry) = self.provider.get(id) else {
                        return Err(invalid());
                    };
                    let RuntimeActionResult::ToolResult(result) = result else {
                        return Err(invalid());
                    };
                    if binding.provider.len() != 1
                        || entry.terminal
                        || entry.call != *call
                        || result.call_id != id
                        || result.parent_call_id.as_deref() != source.request.parent_call_id()
                        || Some(result.tool_name.as_str()) != request_tool(&source.request)
                        || (entry.suppressed && normalized.is_some())
                    {
                        return Err(invalid());
                    }
                }
            }
        }
        Ok(())
    }
    fn apply(
        &mut self,
        _owner: &ProviderCallOwner,
        binding: &NativeCallBinding,
        normalized: Option<&StreamEvent>,
    ) -> SessionResult<()> {
        let provider: BTreeSet<_> = binding
            .provider
            .iter()
            .map(|call| call.source.request.call_id())
            .collect();
        for id in binding.original.ids() {
            if !provider.contains(id) {
                self.unbound.insert(id.to_owned());
            }
        }
        match binding.original {
            NativeCallEvent::Requested { .. } => {
                for call in &binding.provider {
                    self.partial.remove(call.source.request.call_id());
                    self.provider.insert(
                        call.source.request.call_id().to_owned(),
                        ProviderEntry {
                            call: call.clone(),
                            terminal: false,
                            suppressed: normalized.is_none(),
                        },
                    );
                }
            }
            NativeCallEvent::Result { .. } => {
                for call in &binding.provider {
                    self.provider
                        .get_mut(call.source.request.call_id())
                        .ok_or_else(|| invalid())?
                        .terminal = true;
                }
            }
        }
        Ok(())
    }
    pub(crate) fn abandoned(
        &self,
        state: &DeliveryState,
        current: &ProviderCallOwner,
    ) -> SessionResult<Vec<ProviderCallDescriptor>> {
        if !self.coverage {
            return Ok(Vec::new());
        }
        if current.run_id != state.terminal.session_run_id
            || !state.steps.iter().any(|step| {
                step.run_id == current.run_id
                    && step.step_id == current.step_id
                    && step.attempt == current.attempt
                    && step.status == StepStatus::Running
            })
        {
            return Err(invalid());
        }
        let mut abandoned = Vec::new();
        for (id, entry) in &self.provider {
            if entry.terminal || entry.suppressed || self.unbound.contains(id) {
                continue;
            }
            let owner = &entry.call.owner;
            let older = owner.step_id == current.step_id && owner.attempt < current.attempt;
            let mut attempt = None;
            let mut starts = 0;
            let mut failed = false;
            for event in state.events.iter().filter(|event| {
                event.run_id == owner.run_id
                    && event.correlation_id.as_deref() == Some(owner.step_id.as_str())
            }) {
                match &event.data {
                    EventData::StepStarted {
                        attempt: actual, ..
                    } => {
                        starts += 1;
                        attempt = actual.or((starts == 1).then_some(1));
                    }
                    EventData::StepFailed { .. } if attempt == Some(owner.attempt) => failed = true,
                    _ => {}
                }
            }
            if older || failed {
                abandoned.push(descriptor(&entry.call));
            }
        }
        Ok(abandoned)
    }
}

impl DeliveryState {
    /// Public/default bytes can deny completeness, but never create a native call owner.
    pub(crate) fn provider_call_prefix_complete<'a>(
        &'a self,
        store: &'a SharedStore,
    ) -> futures::future::BoxFuture<'a, SessionResult<bool>> {
        Box::pin(async move {
            if let Some(covered) = store
                .session_call_stream_coverage(&self.terminal.session_run_id)
                .await?
            {
                return Ok(covered);
            }
            let info = store
                .stream_info(&self.terminal.session_run_id, "default")
                .await?;
            let end = u64::try_from(info.tail_index + 1).map_err(|_| invalid())?;
            let mut covered = BTreeSet::new();
            for row in self.records.iter() {
                let SessionJournalRecord::Publication(record) = row else {
                    continue;
                };
                let binding = self.source_binding(record)?;
                if let SourceDetail::Normalized { event, .. } = &binding.detail
                    && (NativeCallEvent::from_event(&event.body).is_some()
                        || matches!(
                            event.body,
                            StreamEventBody::ActionInputAppended(_)
                                | StreamEventBody::ActionPartial(_)
                        ))
                {
                    for (append, range) in record.appends.iter().zip(&record.receipt.ranges) {
                        if append.name == "default"
                            && range.name == "default"
                            && append.chunks.len() == 1
                            && range.chunk_count == 1
                            && append.chunks[0].as_slice()
                                == adam_protocol::encode_message_stream_event(event).as_ref()
                        {
                            covered.insert(range.first_index);
                        }
                    }
                }
            }
            let mut next = 0;
            while next < end {
                let page = store
                    .stream_chunks(
                        &self.terminal.session_run_id,
                        "default",
                        next,
                        (end - next).min(128) as usize,
                    )
                    .await?;
                if page.start_index != next || page.chunks.is_empty() {
                    return Ok(false);
                }
                for bytes in page.chunks {
                    if next >= end {
                        return Ok(false);
                    }
                    let value: JsonValue = match serde_json::from_slice(&bytes) {
                        Ok(value) => value,
                        Err(_) => return Ok(false),
                    };
                    if matches!(
                        value.get("type").and_then(JsonValue::as_str),
                        Some(
                            "actions.requested"
                                | "action.result"
                                | "action.input.appended"
                                | "action.partial"
                        )
                    ) && !covered.contains(&next)
                    {
                        return Ok(false);
                    }
                    next += 1;
                }
            }
            Ok(store
                .stream_info(&self.terminal.session_run_id, "default")
                .await?
                .tail_index
                == info.tail_index)
        })
    }
}

pub(crate) fn route_origins(
    origins: &[DeliveryOrigin],
    indices: Option<&[crate::child_session_runtime::RoutedPayloadIndices]>,
) -> SessionResult<Vec<DeliveryOrigin>> {
    if origins.is_empty() {
        return Ok(Vec::new());
    }
    let indices = indices.ok_or_else(|| invalid())?;
    indices
        .iter()
        .enumerate()
        .map(|(selected_index, index)| {
            let Some(prior) = origins
                .iter()
                .find(|origin| origin.selected_index == index.payload_index)
            else {
                return Err(invalid());
            };
            let response_indices = index
                .response_indices
                .iter()
                .map(|index| match index {
                    Some(index) => prior
                        .response_indices
                        .get(*index)
                        .copied()
                        .ok_or_else(|| invalid()),
                    None => Ok(None),
                })
                .collect::<SessionResult<Vec<_>>>()?;
            Ok(DeliveryOrigin {
                event_id: prior.event_id.clone(),
                payload_index: prior.payload_index,
                selected_index,
                response_indices,
            })
        })
        .collect()
}

#[cfg(test)]
mod coordinate_tests {
    use super::*;
    use crate::child_session_runtime::RoutedPayloadIndices;
    #[test]
    fn a_refusal_names_the_place_that_refused() {
        let (first, line) = (invalid().to_string(), line!());
        let missing = None::<()>.ok_or_else(|| invalid()).unwrap_err().to_string();
        assert!(
            first.ends_with(&format!("(delivery_state:{line}).")),
            "{first}"
        );
        assert_ne!(first, missing);
        assert_eq!(
            refusal_place(&SessionError::message(first)),
            Some(format!("delivery_state:{line}"))
        );
        let other = SessionError::message("a person's answer (secret)");
        assert_eq!(refusal_place(&other), None);
    }

    #[test]
    fn routing_retains_original_carriers_without_content_identity() {
        let origins = vec![
            DeliveryOrigin {
                event_id: "native-a".into(),
                payload_index: 3,
                selected_index: 0,
                response_indices: vec![Some(2), Some(0)],
            },
            DeliveryOrigin {
                event_id: "native-b".into(),
                payload_index: 7,
                selected_index: 1,
                response_indices: vec![Some(4)],
            },
        ];
        let mapped = route_origins(
            &origins,
            Some(&[
                RoutedPayloadIndices {
                    payload_index: 1,
                    response_indices: vec![Some(0)],
                },
                RoutedPayloadIndices {
                    payload_index: 0,
                    response_indices: vec![Some(1)],
                },
            ]),
        )
        .unwrap();
        assert_eq!(
            mapped[0],
            DeliveryOrigin {
                event_id: "native-b".into(),
                payload_index: 7,
                selected_index: 0,
                response_indices: vec![Some(4)]
            }
        );
        assert_eq!(
            mapped[1],
            DeliveryOrigin {
                event_id: "native-a".into(),
                payload_index: 3,
                selected_index: 1,
                response_indices: vec![Some(0)]
            }
        );
        assert!(route_origins(&origins, None).is_err());
        assert!(
            route_origins(
                &origins,
                Some(&[RoutedPayloadIndices {
                    payload_index: 0,
                    response_indices: vec![Some(9)]
                }])
            )
            .is_err()
        );
    }
}

impl adam_harness::usage_handoff::SessionDeliveryDecisionSink
    for super::delivery_publication::DeliveryCapture
{
    fn begin_model_attempt<'a>(
        &'a self,
        observation: &'a adam_harness::model_call::AttemptUsage,
    ) -> futures::future::BoxFuture<'a, adam_harness::HarnessResult<()>> {
        self.native_begin_model(observation)
    }
    fn end_model_attempt<'a>(
        &'a self,
        observation: &'a adam_harness::model_call::AttemptUsage,
    ) -> futures::future::BoxFuture<'a, adam_harness::HarnessResult<()>> {
        self.native_end_model(observation)
    }
    fn native_call_publication_enabled(&self) -> bool {
        true
    }
    fn publish_native_call<'a>(
        &'a self,
        observation: &'a adam_harness::native_call_publication::NativeCallObservation,
    ) -> futures::future::BoxFuture<'a, adam_harness::HarnessResult<()>> {
        self.native_publish_ordinary_call(observation)
    }
    fn provider_call_owner(&self) -> Option<ProviderCallOwner> {
        self.native_provider_available()
            .then(|| self.native_provider_owner())
    }
    fn mint_provider_call(
        &self,
        source: ProviderCallSource,
    ) -> adam_harness::HarnessResult<ProviderCallDescriptor> {
        self.native_mint_provider(source)
    }
    fn lookup_provider_call<'a>(
        &'a self,
        call_id: &'a str,
        parent: Option<&'a str>,
        tool: &'a str,
    ) -> futures::future::BoxFuture<'a, adam_harness::HarnessResult<ProviderCallLookup>> {
        self.native_lookup_provider(call_id, parent, tool)
    }
    fn bind_provider_call_emitter(
        &self,
        emitter: adam_harness::usage_handoff::WeakProviderCallEmitFn,
    ) -> adam_harness::HarnessResult<()> {
        self.native_bind_provider(emitter)
    }
    fn emit_provider_call(
        &self,
        descriptors: Vec<ProviderCallDescriptor>,
        event: StreamEventBody,
        messages: Option<Vec<adam_protocol::ModelMessage>>,
    ) -> futures::future::BoxFuture<'static, adam_harness::HarnessResult<()>> {
        self.native_emit_provider(descriptors, event, messages)
    }
    fn publish_call_event<'a>(
        &'a self,
        descriptors: &'a [ProviderCallDescriptor],
        original: &'a StreamEventBody,
        normalized: Option<&'a StreamEvent>,
        bytes: Option<bytes::Bytes>,
    ) -> futures::future::BoxFuture<
        'a,
        adam_harness::HarnessResult<Option<adam_harness::usage_handoff::ProviderCallCommit>>,
    > {
        self.native_publish_call(descriptors, original, normalized, bytes)
    }
    fn acknowledge_call_event<'a>(
        &'a self,
        commit: adam_harness::usage_handoff::ProviderCallCommit,
    ) -> futures::future::BoxFuture<'a, adam_harness::HarnessResult<()>> {
        self.native_ack_call(commit)
    }
    fn abandoned_provider_calls<'a>(
        &'a self,
    ) -> futures::future::BoxFuture<'a, adam_harness::HarnessResult<Vec<ProviderCallDescriptor>>>
    {
        self.native_abandoned_calls()
    }
    fn ensure_publication_live(&self) -> adam_harness::HarnessResult<()> {
        self.ensure_live()
            .map_err(|error| self.harness_failure(error))
    }
    fn publish_normalized<'a>(
        &'a self,
        event: &'a adam_protocol::StreamEvent,
        bytes: bytes::Bytes,
    ) -> futures::future::BoxFuture<'a, adam_harness::HarnessResult<Option<u64>>> {
        Box::pin(futures::FutureExt::map(
            self.publish_normalized(event, bytes),
            move |result| {
                result
                    .map(Some)
                    .map_err(|error| self.harness_failure(error))
            },
        ))
    }
    fn record_skipped_delivery(
        &self,
        source_event_id: &str,
        payload_index: usize,
    ) -> adam_harness::HarnessResult<()> {
        let origin = DeliveryOrigin {
            event_id: source_event_id.into(),
            payload_index,
            selected_index: 0,
            response_indices: Vec::new(),
        };
        self.0
            .state
            .origin_ids(std::slice::from_ref(&origin))
            .map_err(|_| {
                adam_harness::HarnessError::message(
                    "The skipped delivery has no actual native source.",
                )
            })?;
        self.skipped(origin);
        Ok(())
    }
    fn consume_deliveries<'a>(
        &'a self,
        content: &'a [adam_harness::usage_handoff::SessionDeliveryContent],
    ) -> futures::future::BoxFuture<'a, adam_harness::HarnessResult<()>> {
        self.native_consume_deliveries(content)
    }
    fn record_maintenance(
        &self,
        decision: adam_harness::usage_handoff::SessionMaintenanceDecision,
    ) -> adam_harness::HarnessResult<()> {
        let actual = self
            .0
            .input
            .get("input")
            .and_then(|input| input.get("control"))
            .and_then(JsonValue::as_str);
        let expected = match decision.kind {
            adam_harness::usage_handoff::SessionMaintenanceKind::Clear => "clear",
            adam_harness::usage_handoff::SessionMaintenanceKind::Compact => "compact",
        };
        if actual != Some(expected) {
            return Err(adam_harness::HarnessError::message(
                "Native maintenance observation has a different source control.",
            ));
        }
        let mut current = self.0.maintenance.lock();
        if current.as_ref().is_some_and(|prior| prior != &decision) {
            return Err(adam_harness::HarnessError::message(
                "Native maintenance outcome changed.",
            ));
        }
        *current = Some(decision);
        Ok(())
    }
    fn record(
        &self,
        input: &adam_protocol::StepInput,
        decision: adam_harness::usage_handoff::SessionDeliveryDecision,
    ) -> adam_harness::HarnessResult<()> {
        let Some(selector) = decision.selector.as_ref() else {
            return Ok(());
        };
        let selected = match &decision.carrier {
            adam_harness::usage_handoff::SessionDeliveryCarrierSelection::PlainResponse {
                index,
            } => input
                .session_delivery_carriers
                .as_ref()
                .and_then(|carriers| carriers.plain_responses.get(*index))
                .and_then(Option::as_ref),
            adam_harness::usage_handoff::SessionDeliveryCarrierSelection::AttributedResponse {
                index,
            } => input
                .session_delivery_carriers
                .as_ref()
                .and_then(|carriers| carriers.attributed_responses.get(*index))
                .and_then(Option::as_ref),
            adam_harness::usage_handoff::SessionDeliveryCarrierSelection::Message => input
                .session_delivery_carriers
                .as_ref()
                .and_then(|carriers| carriers.message.as_ref()),
            adam_harness::usage_handoff::SessionDeliveryCarrierSelection::ApprovalCandidate {
                ..
            } => Some(selector),
        };
        if selected != Some(selector) {
            return Err(adam_harness::HarnessError::message(
                "The selected delivery carrier changed.",
            ));
        }
        let origins = vec![super::delivery_state::DeliveryOrigin {
            event_id: selector.source_event_id.clone(),
            payload_index: selector.payload_index,
            selected_index: 0,
            response_indices: Vec::new(),
        }];
        self.0.state.origin_ids(&origins).map_err(|_| {
            adam_harness::HarnessError::message(
                "Native delivery selector has no registered source.",
            )
        })?;
        let event = self
            .0
            .state
            .events
            .iter()
            .find(|event| event.event_id == selector.source_event_id)
            .ok_or_else(|| {
                adam_harness::HarnessError::message("Native delivery source is unavailable.")
            })?;
        let body = match &event.data {
            adam_workflow::EventData::RunCreated { input, .. } => input.get("input"),
            adam_workflow::EventData::HookReceived { payload, .. } => {
                if payload.get("kind").and_then(JsonValue::as_str) == Some("deliver") {
                    payload
                        .get("payloads")
                        .and_then(JsonValue::as_array)
                        .and_then(|payloads| payloads.get(selector.payload_index))
                } else if selector.payload_index == 0 {
                    payload.get("payload")
                } else {
                    None
                }
            }
            _ => None,
        }
        .ok_or_else(|| {
            adam_harness::HarnessError::message("Native payload ordinal is unavailable.")
        })?;
        let exists = match selector.kind {
            adam_protocol::SessionDeliveryCarrierKind::Message => {
                selector.response_index.is_none()
                    && body
                        .get("message")
                        .is_some_and(|message| !message.is_null())
            }
            adam_protocol::SessionDeliveryCarrierKind::InputResponse => {
                selector.response_index.is_some_and(|index| {
                    body.get("inputResponses")
                        .and_then(JsonValue::as_array)
                        .and_then(|responses| responses.get(index))
                        .is_some()
                })
            }
        };
        if !exists {
            return Err(adam_harness::HarnessError::message(
                "Native carrier ordinal is unavailable.",
            ));
        }
        if selector.kind == adam_protocol::SessionDeliveryCarrierKind::InputResponse {
            let native_response = selector
                .response_index
                .and_then(|index| {
                    body.get("inputResponses")
                        .and_then(JsonValue::as_array)
                        .and_then(|responses| responses.get(index))
                })
                .cloned()
                .map(serde_json::from_value::<adam_protocol::InputResponse>)
                .transpose()
                .map_err(|_| {
                    adam_harness::HarnessError::message("Native answer source is malformed.")
                })?;
            if decision.response.is_some() && decision.response != native_response {
                return Err(adam_harness::HarnessError::message(
                    "The native answer changed at its selected source coordinate.",
                ));
            }
        }
        if let adam_harness::usage_handoff::SessionDeliveryCarrierSelection::ApprovalCandidate {
            candidate_id,
        } = &decision.carrier
        {
            let admitted = |prior: &adam_harness::usage_handoff::SessionDeliveryDecision| {
                prior.selector.as_ref() == Some(selector)
                    && matches!(&prior.outcome,adam_harness::usage_handoff::SessionDeliveryDecisionOutcome::ApprovalAdmitted{candidate_id:Some(id)} if id==candidate_id)
            };
            let local = self.0.decisions.lock().iter().any(admitted);
            let durable=self.0.state.records.iter().any(|record|{let adam_workflow::store::SessionJournalRecord::Publication(record)=record else{return false;};if !self.0.state.steps.iter().any(|step|step.step_id==record.key.step_id && step.status==adam_workflow::StepStatus::Completed && step.attempt==record.receipt.committed_attempt){return false;}let Ok(binding)=serde_json::from_slice::<SourceBinding>(&record.binding)else{return false;};matches!(binding.detail,SourceDetail::Decisions{decisions} if decisions.iter().any(admitted))});
            if !local && !durable {
                return Err(adam_harness::HarnessError::message(
                    "The approval candidate has no completed native deciding source.",
                ));
            }
        }
        let source_auth = match &event.data {
            adam_workflow::EventData::RunCreated { input, .. } => input
                .get("serializedContext")
                .and_then(|context| context.get("eve.auth")),
            adam_workflow::EventData::HookReceived { payload, .. } => payload.get("auth"),
            _ => None,
        };
        if let Some(actual) = carried_auth(input, selector)
            && serde_json::to_value(actual)
                .ok()
                .as_ref()
                .filter(|auth| !auth.is_null())
                != source_auth.filter(|auth| !auth.is_null())
        {
            return Err(adam_harness::HarnessError::message(
                "Native delivery responder differs from its source.",
            ));
        }
        self.0.decisions.lock().push(decision);
        Ok(())
    }
}

/// The sign-in recorded with the carrier `selector` names. An answer never takes the sign-in of
/// text that joined the same step: one person's details may change between the two deliveries.
fn carried_auth<'a>(
    input: &'a adam_protocol::StepInput,
    selector: &adam_protocol::SessionDeliveryCarrier,
) -> Option<&'a Option<adam_protocol::SessionAuthContext>> {
    input
        .session_delivery_carriers
        .iter()
        .flat_map(|carriers| &carriers.attributed_responses)
        .zip(input.attributed_input_responses.iter().flatten())
        .find(|(carrier, _)| carrier.as_ref() == Some(selector))
        .map(|(_, entry)| &entry.auth)
        .or_else(|| {
            (selector.kind == adam_protocol::SessionDeliveryCarrierKind::Message)
                .then_some(input.message_auth.as_ref())
                .flatten()
        })
}

#[cfg(test)]
mod carried_auth_tests {
    use super::*;
    use adam_protocol::{
        AttributedInputResponse, InputResponse, SessionAuthContext, SessionDeliveryCarrier,
        SessionDeliveryCarrierKind, SessionDeliveryCarriers, StepInput,
    };

    fn signed(revision: &str) -> Option<SessionAuthContext> {
        serde_json::from_value(serde_json::json!({
            "attributes": {"revision": revision}, "authenticator": "test",
            "principalId": "alice", "principalType": "user"
        }))
        .unwrap()
    }

    fn carrier(
        event: &str,
        kind: SessionDeliveryCarrierKind,
        response_index: Option<usize>,
    ) -> SessionDeliveryCarrier {
        SessionDeliveryCarrier {
            source_event_id: event.into(),
            payload_index: 0,
            response_index,
            kind,
        }
    }

    #[test]
    fn an_answer_keeps_its_own_sign_in_beside_text_signed_later() {
        let text = carrier("text", SessionDeliveryCarrierKind::Message, None);
        let answer = carrier("answer", SessionDeliveryCarrierKind::InputResponse, Some(0));
        let response = InputResponse {
            request_id: "question".into(),
            option_id: Some("yes".into()),
            text: None,
        };
        let input = StepInput {
            message: Some("also check the tests".into()),
            message_auth: Some(signed("new")),
            input_responses: Some(vec![response.clone()]),
            attributed_input_responses: Some(vec![AttributedInputResponse {
                auth: signed("old"),
                source_delivery_id: None,
                response,
            }]),
            session_delivery_carriers: Some(Box::new(SessionDeliveryCarriers {
                plain_responses: vec![Some(answer.clone())],
                attributed_responses: vec![Some(answer.clone())],
                message: Some(text.clone()),
            })),
            ..Default::default()
        };
        assert_eq!(carried_auth(&input, &answer), Some(&signed("old")));
        assert_eq!(carried_auth(&input, &text), Some(&signed("new")));
        // An approval's answer has left the step input before the approval is decided.
        let decided = StepInput {
            input_responses: None,
            attributed_input_responses: None,
            session_delivery_carriers: Some(Box::new(SessionDeliveryCarriers {
                message: Some(text),
                ..Default::default()
            })),
            ..input
        };
        assert_eq!(carried_auth(&decided, &answer), None);
    }
}

/// Resolves aliases from the backend's actual registered source list, including aliases
/// delivered before their canonical carrier has been processed. No payload ID is consulted.
pub(crate) async fn ingress_aliases(
    workflow: &adam_workflow::WorkflowCtx,
    event_id: &str,
) -> SessionResult<Vec<usize>> {
    let input = serde_json::json!({"eventId":event_id});
    let value = workflow
        .step(
            "classifySessionIngressSource",
            input,
            |step, input| async move {
                let state = DeliveryState::load(step.engine.store(), &step.run_id)
                    .await
                    .map_err(super::delivery_publication::step_error)?
                    .ok_or_else(|| super::delivery_publication::step_error(invalid()))?;
                let event_id = input["eventId"]
                    .as_str()
                    .ok_or_else(|| super::delivery_publication::step_error(invalid()))?;
                let native = state.records.iter().find_map(|record| match record {
                    SessionJournalRecord::NativeIngress(native) if native.event_id == event_id => {
                        Some(native)
                    }
                    _ => None,
                });
                let Some(native) = native else {
                    // Internal workflow/timer sources intentionally have no public registration.
                    if state.events.iter().any(|event| {
                        event.event_id == event_id
                            && event.run_id == step.run_id
                            && matches!(event.data, EventData::HookReceived { .. })
                    }) {
                        return Ok(serde_json::json!([]));
                    }
                    return Err(super::delivery_publication::step_error(invalid()));
                };
                let mut aliases = Vec::new();
                for registered in &native.registered {
                    let delivery = state
                        .terminal
                        .deliveries
                        .iter()
                        .find(|delivery| delivery.delivery_id == registered.delivery_id)
                        .ok_or_else(|| super::delivery_publication::step_error(invalid()))?;
                    if delivery.sources.first() != Some(&registered.source) {
                        let ordinal = match &registered.source {
                            adam_workflow::store::SessionNativeSource::Inbox {
                                event_id: source,
                                payload_ordinal,
                                ..
                            } if source == event_id => *payload_ordinal,
                            _ => return Err(super::delivery_publication::step_error(invalid())),
                        };
                        aliases.push(ordinal);
                    }
                }
                Ok(serde_json::json!(aliases))
            },
        )
        .await?;
    Ok(serde_json::from_value(value)?)
}

#[cfg(test)]
mod normalized_source_tests {
    use super::*;

    #[test]
    fn source_comparison_preserves_semantics_and_refuses_noncanonical_default_claims() {
        let binding = SourceBinding {
            current: None,
            schema: 1,
            run_id: "run".into(),
            publisher_step_id: "step".into(),
            original_input: Some(serde_json::json!({"input":"original"})),
            input_digest: None,
            completed: Vec::new(),
            detail: SourceDetail::Normalized {
                event: Box::new(adam_protocol::StreamEvent {
                    body: adam_protocol::create_session_waiting_event("token"),
                    meta: None,
                }),
                owner_turn: Some("turn".into()),
                calls: None,
            },
        };
        let canonical = serde_json::to_value(&binding).unwrap();
        let mut changed = canonical.clone();
        changed["original_input"] = serde_json::json!({"input":"changed"});
        let mut default_claim = canonical.clone();
        default_claim["detail"]["calls"] = JsonValue::Null;
        assert_eq!(
            serde_json::from_value::<SourceBinding>(default_claim.clone()).unwrap(),
            binding
        );
        let mut extra = canonical.clone();
        extra["unexpected"] = serde_json::json!(true);
        for source in [canonical.clone(), changed, default_claim, extra] {
            let expected = source == canonical;
            let transition = adam_workflow::store::SessionPublicationTransition {
                terminal: Default::default(),
                source,
            };
            for bytes in [
                serde_json::to_vec(&transition).unwrap(),
                serde_json::to_vec_pretty(&transition).unwrap(),
            ] {
                assert_eq!(
                    transition_source_matches(
                        &binding,
                        &serde_json::to_vec(&binding).unwrap(),
                        &bytes
                    )
                    .unwrap(),
                    expected
                );
            }
        }
        // Matching raw copies still cannot bypass a typed omitted-field normalization.
        let mut nullable = canonical.clone();
        nullable["detail"]["calls"] = JsonValue::Null;
        let raw_binding = serde_json::to_vec(&nullable).unwrap();
        let normalized: SourceBinding = serde_json::from_slice(&raw_binding).unwrap();
        let transition = serde_json::to_vec(&adam_workflow::store::SessionPublicationTransition {
            terminal: Default::default(),
            source: nullable,
        })
        .unwrap();
        assert!(!transition_source_matches(&normalized, &raw_binding, &transition).unwrap());
        // Retain the former comparison's exact floating-point interpretation as well.
        for number in [
            0.0,
            1.0,
            0.1,
            1.2345678901234567,
            0.8455124082255701,
            1e-300,
            1e300,
        ] {
            let mut value = canonical.clone();
            value["original_input"] = serde_json::json!({"number":number});
            let raw_binding = serde_json::to_vec(&value).unwrap();
            let normalized: SourceBinding = serde_json::from_slice(&raw_binding).unwrap();
            for source in [value, serde_json::to_value(&normalized).unwrap()] {
                let bytes =
                    serde_json::to_vec(&adam_workflow::store::SessionPublicationTransition {
                        terminal: Default::default(),
                        source,
                    })
                    .unwrap();
                let old: adam_workflow::store::SessionPublicationTransition =
                    serde_json::from_slice(&bytes).unwrap();
                assert_eq!(
                    transition_source_matches(&normalized, &raw_binding, &bytes).unwrap(),
                    old.source == serde_json::to_value(&normalized).unwrap()
                );
            }
        }
        let mut fields = canonical.as_object().unwrap().clone();
        let schema = fields.shift_remove("schema").unwrap();
        fields.insert("schema".into(), schema);
        let reordered=serde_json::to_vec(&serde_json::json!({"source":fields,"terminal":adam_workflow::store::SessionTerminalDelta::default()})).unwrap();
        assert!(
            transition_source_matches(&binding, &serde_json::to_vec(&binding).unwrap(), &reordered)
                .unwrap()
        );
        for bytes in [
            b"{}".as_slice(),
            b"null",
            b"{\"source\":{},\"terminal\":{},\"source\":{}}",
            b"{\"source\":{},\"terminal\":{},\"unexpected\":true}",
        ] {
            assert!(
                transition_source_matches(&binding, &serde_json::to_vec(&binding).unwrap(), bytes)
                    .is_err()
            );
        }
    }

    #[test]
    fn normalized_source_keeps_canonical_event_bytes() {
        let event = adam_protocol::StreamEvent {
            body: adam_protocol::create_session_waiting_event("token"),
            meta: None,
        };
        let expected = serde_json::json!({
            "schema": 1, "run_id": "run", "publisher_step_id": "step",
            "original_input": {"input": "original"}, "completed": [],
            "detail": {"kind": "normalized", "event": serde_json::to_value(&event).unwrap(),
                "owner_turn": "turn"}
        });
        let binding = SourceBinding {
            current: None,
            schema: 1,
            run_id: "run".into(),
            publisher_step_id: "step".into(),
            original_input: Some(serde_json::json!({"input": "original"})),
            input_digest: None,
            completed: Vec::new(),
            detail: SourceDetail::Normalized {
                event: Box::new(event),
                owner_turn: Some("turn".into()),
                calls: None,
            },
        };
        let bytes = serde_json::to_vec(&binding).unwrap();
        assert_eq!(serde_json::to_value(&binding).unwrap(), expected);
        let decoded: SourceBinding = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(decoded, binding);
        assert_eq!(serde_json::to_vec(&decoded).unwrap(), bytes);
        eprintln!(
            "normalized_source_layout event={} detail={} binding={} canonical={}",
            std::mem::size_of::<adam_protocol::StreamEvent>(),
            std::mem::size_of::<SourceDetail>(),
            std::mem::size_of::<SourceBinding>(),
            String::from_utf8(bytes).unwrap()
        );
    }
}

#[cfg(test)]
mod completed_source_tests {
    use super::*;
    use adam_workflow::store::SessionCompletedSource;
    use serde_json::json;

    #[test]
    fn persisted_null_source_requires_exact_completed_event_and_status() {
        // Constructed persisted wire views; actual SQLite creation is covered by the store test.
        let step: Step = serde_json::from_value(json!({
            "runId":"null-run", "stepId":"finalizer", "stepName":"emitTerminalSessionCompletion",
            "status":"completed", "input":{"owned":"input"}, "output":null, "attempt":1,
            "createdAt":"2026-11-20T00:00:00Z", "updatedAt":"2026-11-20T00:00:00Z"
        }))
        .unwrap();
        assert!(step.output.is_none());
        let event: Event = serde_json::from_value(json!({
            "runId":"null-run", "eventId":"native-completed", "slot":1,
            "correlationId":"finalizer", "createdAt":"2026-11-20T00:00:00Z",
            "eventType":"step_completed", "stepName":"emitTerminalSessionCompletion",
            "result":null, "specVersion":7
        }))
        .unwrap();
        let source = SessionCompletedSource {
            proof: None,
            step_id: step.step_id.clone(),
            input: step.input.clone(),
            output: JsonValue::Null,
        };
        assert!(
            verify_completed(
                "null-run",
                &source,
                std::slice::from_ref(&step),
                std::slice::from_ref(&event)
            )
            .is_ok()
        );
        assert!(verify_completed("null-run", &source, std::slice::from_ref(&step), &[]).is_err());
        let running = Step {
            status: StepStatus::Running,
            ..step.clone()
        };
        assert!(
            verify_completed(
                "null-run",
                &source,
                &[running],
                std::slice::from_ref(&event)
            )
            .is_err()
        );
        let nonnull = SessionCompletedSource {
            proof: None,
            output: json!("not-null"),
            ..source.clone()
        };
        assert!(
            verify_completed(
                "null-run",
                &nonnull,
                std::slice::from_ref(&step),
                std::slice::from_ref(&event)
            )
            .is_err()
        );
        let foreign = SessionCompletedSource {
            proof: None,
            input: json!({"foreign":"input"}),
            ..source.clone()
        };
        assert!(
            verify_completed(
                "null-run",
                &foreign,
                std::slice::from_ref(&step),
                std::slice::from_ref(&event)
            )
            .is_err()
        );
        let wrong = Event {
            data: EventData::StepCompleted {
                step_name: Some(step.step_name.clone()),
                result: json!(false),
            },
            ..event
        };
        assert!(verify_completed("null-run", &source, &[step], &[wrong]).is_err());
    }

    #[test]
    fn relay_parent_requires_exact_completed_native_admission_and_refuses_ambiguous_owners() {
        let request:crate::child_session_runtime::NativeRelayRequest=serde_json::from_value(json!({
            "request":{"requestId":"a","kind":"question","prompt":"Continue?","action":{"kind":"tool-call","callId":"ask","toolName":"ask","input":{}}},
            "route":{"childContinuationToken":"child-inbox","kind":"question","requestOwner":{"callId":"delegate","childSessionId":"child","turnId":"child-turn"},"inputSource":"alice"},
            "event":{"sequence":2,"stepIndex":3,"turnId":"child-turn"}
        })).unwrap();
        let output = json!({"nativeStepId":"publisher","relayAdmission":{"sessionId":"relay-run","parentTurnId":"actual-parent","requests":[request.clone()],"resolutions":[]},"ok":{}});
        let step:Step=serde_json::from_value(json!({"runId":"relay-run","stepId":"publisher","stepName":"runProxySubagentEvent","status":"completed","attempt":1,"input":{"actual":"native-input"},"output":output,"createdAt":"2026-11-21T00:00:00Z","updatedAt":"2026-11-21T00:00:00Z"})).unwrap();
        let event:Event=serde_json::from_value(json!({"runId":"relay-run","eventId":"event-completed","slot":1,"correlationId":"publisher","createdAt":"2026-11-21T00:00:00Z","eventType":"step_completed","stepName":"runProxySubagentEvent","result":output,"specVersion":7})).unwrap();
        assert_eq!(
            native_relay_parent(
                "relay-run",
                &request,
                std::slice::from_ref(&step),
                std::slice::from_ref(&event)
            )
            .unwrap(),
            Some("actual-parent".into())
        );
        assert!(
            native_relay_parent("relay-run", &request, std::slice::from_ref(&step), &[]).is_err()
        );
        let running = Step {
            status: StepStatus::Running,
            ..step.clone()
        };
        assert_eq!(
            native_relay_parent(
                "relay-run",
                &request,
                &[running],
                std::slice::from_ref(&event)
            )
            .unwrap(),
            None
        );
        let mut foreign = request.clone();
        foreign.route.input_source = Some("bob".into());
        assert_eq!(
            native_relay_parent(
                "relay-run",
                &foreign,
                std::slice::from_ref(&step),
                std::slice::from_ref(&event)
            )
            .unwrap(),
            None
        );
        let mut other = step.clone();
        other.step_id = "second-publisher".into();
        let value = other.output.as_mut().unwrap();
        value["nativeStepId"] = json!("second-publisher");
        value["relayAdmission"]["parentTurnId"] = json!("other-parent");
        let other_event = Event {
            event_id: "other-completed".into(),
            slot: 2,
            correlation_id: Some(other.step_id.clone()),
            data: EventData::StepCompleted {
                step_name: Some(other.step_name.clone()),
                result: other.output.clone().unwrap(),
            },
            ..event.clone()
        };
        assert!(
            native_relay_parent("relay-run", &request, &[step, other], &[event, other_event])
                .is_err()
        );
    }
}

#[cfg(test)]
mod native_call_projection_tests {
    use super::*;
    use adam_workflow::store::{
        PublicationKey, PublicationRange, PublicationReceipt, PublicationRecord,
        PublicationStoredAppend,
    };
    use serde_json::json;

    fn owner() -> ProviderCallOwner {
        ProviderCallOwner {
            run_id: "run".into(),
            step_id: "native-a".into(),
            attempt: 1,
        }
    }
    fn call() -> NativeProviderCall {
        NativeProviderCall {
            owner: owner(),
            source: ProviderCallSource {
                request: RuntimeActionRequest::ToolCall {
                    call_id: "provider-call".into(),
                    parent_call_id: Some("provider-parent".into()),
                    tool_name: "provider-search".into(),
                    input: json!({"query":"original"}).as_object().unwrap().clone(),
                },
                sequence: 7,
                step_index: 3,
                turn_id: "original-turn".into(),
            },
        }
    }
    fn requested() -> (NativeCallBinding, StreamEvent) {
        let call = call();
        let event = StreamEvent {
            body: StreamEventBody::ActionsRequested(adam_protocol::ActionsRequestedData {
                actions: vec![call.source.request.clone()],
                presentation: None,
                sequence: 7,
                step_index: 3,
                turn_id: "original-turn".into(),
            }),
            meta: None,
        };
        (
            NativeCallBinding {
                provider: vec![call],
                original: NativeCallEvent::from_event(&event.body).unwrap(),
            },
            event,
        )
    }
    fn result() -> (NativeCallBinding, StreamEvent) {
        let event = StreamEvent {
            body: StreamEventBody::ActionResult(adam_protocol::ActionResultData {
                task: None,
                result: RuntimeActionResult::ToolResult(adam_protocol::ToolResultActionResult {
                    call_id: "provider-call".into(),
                    parent_call_id: Some("provider-parent".into()),
                    tool_name: "provider-search".into(),
                    output: json!({"answer":"native"}),
                    is_error: None,
                    kind: Default::default(),
                }),
                status: ActionResultStatus::Completed,
                error: None,
                presentation: None,
                sequence: 7,
                step_index: 3,
                turn_id: "original-turn".into(),
            }),
            meta: None,
        };
        (
            NativeCallBinding {
                provider: vec![call()],
                original: NativeCallEvent::from_event(&event.body).unwrap(),
            },
            event,
        )
    }
    // Serialized persisted views test the projection's validation. Actual private-transaction
    // authority and physical SQLite writes are covered by the owning integration fixture.
    fn row(
        ordinal: u64,
        detail: SourceDetail,
        event: Option<&StreamEvent>,
    ) -> SessionJournalRecord {
        let owner = owner();
        let key = PublicationKey {
            step_id: owner.step_id.clone(),
            attempt: Some(1),
            ordinal,
        };
        let binding = SourceBinding {
            current: None,
            schema: 1,
            run_id: owner.run_id,
            publisher_step_id: owner.step_id,
            original_input: Some(json!({"native":"original-input"})),
            input_digest: None,
            completed: vec![],
            detail,
        };
        let appends = event
            .map(|event| {
                vec![PublicationStoredAppend {
                    name: "default".into(),
                    chunks: vec![adam_protocol::encode_message_stream_event(event).to_vec()],
                }]
            })
            .unwrap_or_default();
        let ranges = event
            .map(|_| {
                vec![PublicationRange {
                    name: "default".into(),
                    first_index: ordinal,
                    chunk_count: 1,
                }]
            })
            .unwrap_or_default();
        SessionJournalRecord::Publication(PublicationRecord {
            version: 1,
            key: key.clone(),
            binding: serde_json::to_vec(&binding).unwrap(),
            transition: vec![],
            appends,
            close: vec![],
            receipt: PublicationReceipt {
                key,
                committed_attempt: 1,
                receipt_index: ordinal,
                ranges,
            },
        })
    }
    fn state(records: Vec<SessionJournalRecord>) -> DeliveryState {
        let step:Step=serde_json::from_value(json!({"runId":"run","stepId":"native-a","stepName":"turnStep","status":"running","attempt":1,"input":{"native":"original-input"},"createdAt":"2026-11-20T00:00:00Z","updatedAt":"2026-11-20T00:00:00Z"})).unwrap();
        let event = Event {
            event_id: "created-step".into(),
            slot: 2,
            run_id: "run".into(),
            correlation_id: Some("native-a".into()),
            created_at: "2026-11-20T00:00:00Z".parse().unwrap(),
            data: EventData::StepCreated {
                step_name: "turnStep".into(),
                input: step.input.clone(),
            },
            resume_id: None,
            spec_version: 1,
        };
        DeliveryState {
            accounted_sources: BTreeSet::new(),
            pending_outcomes: Vec::new(),
            model_rows: None,
            model_turns: None,
            current_models: false,
            current_calls: false,
            native_calls: None,
            current_native_calls: false,
            call_rows: None,
            sources: Vec::new(),
            parsed_bindings: Default::default(),
            terminal: SessionTerminalState {
                schema: 1,
                session_run_id: "run".into(),
                run_created_event_id: "created-run".into(),
                started: true,
                closed: false,
                deliveries: vec![],
                turns: vec![],
                interactions: vec![],
                ready: None,
                private_tail: records.len() as i64 - 1,
            },
            records: std::sync::Arc::new(records),
            events: std::sync::Arc::new(vec![event]),
            steps: vec![std::sync::Arc::new(step)],
        }
    }
    fn coverage() -> SessionJournalRecord {
        row(0, SourceDetail::CallCoverage { owner: owner() }, None)
    }
    fn introduction() -> SessionJournalRecord {
        let (calls, event) = requested();
        row(
            1,
            SourceDetail::Normalized {
                event: Box::new(event.clone()),
                owner_turn: None,
                calls: Some(Box::new(calls)),
            },
            Some(&event),
        )
    }

    #[test]
    fn covered_private_records_keep_original_owner_and_terminal_tombstone() {
        let mut state = state(vec![coverage(), introduction()]);
        let projection = NativeCallProjection::fold(&state).unwrap();
        assert!(projection.covered());
        let ProviderCallLookup::Pending(original) = projection
            .lookup("provider-call", Some("provider-parent"), "provider-search")
            .unwrap()
        else {
            panic!("validated pending provider");
        };
        assert_eq!(original.source(), &call().source);
        assert_eq!(original.owner(), &owner());
        assert!(
            projection
                .lookup("provider-call", None, "provider-search")
                .is_err()
        );
        assert!(
            projection
                .lookup("provider-call", Some("provider-parent"), "other")
                .is_err()
        );
        let (calls, event) = result();
        std::sync::Arc::make_mut(&mut state.records).push(row(
            2,
            SourceDetail::Normalized {
                event: Box::new(event.clone()),
                owner_turn: None,
                calls: Some(Box::new(calls)),
            },
            Some(&event),
        ));
        let projection = NativeCallProjection::fold(&state).unwrap();
        assert!(matches!(
            projection
                .lookup("provider-call", Some("provider-parent"), "provider-search")
                .unwrap(),
            ProviderCallLookup::Settled(_)
        ));
        assert!(
            projection
                .validate(&owner(), &requested().0, Some(&requested().1))
                .is_err()
        );
    }
    #[test]
    fn requested_normalization_cannot_change_identity_input_or_source_coordinates() {
        let state = state(vec![coverage()]);
        let projection = NativeCallProjection::fold(&state).unwrap();
        let (calls, event) = requested();
        projection.validate(&owner(), &calls, Some(&event)).unwrap();
        for field in ["call", "parent", "tool", "input", "coordinates"] {
            let mut changed = event.clone();
            let StreamEventBody::ActionsRequested(data) = &mut changed.body else {
                unreachable!()
            };
            let RuntimeActionRequest::ToolCall {
                call_id,
                parent_call_id,
                tool_name,
                input,
            } = &mut data.actions[0]
            else {
                unreachable!()
            };
            match field {
                "call" => *call_id = "other-call".into(),
                "parent" => *parent_call_id = None,
                "tool" => *tool_name = "other-tool".into(),
                "input" => {
                    input.insert("query".into(), json!("rewritten"));
                }
                _ => data.step_index += 1,
            }
            assert!(
                projection
                    .validate(&owner(), &calls, Some(&changed))
                    .is_err(),
                "changed {field}"
            );
        }
        let mut wrong = calls;
        wrong.provider[0].owner.step_id = "foreign-step".into();
        assert!(projection.validate(&owner(), &wrong, Some(&event)).is_err());
    }
    #[test]
    fn missing_coverage_and_untagged_calls_never_supply_provider_ownership() {
        let projection = NativeCallProjection::fold(&state(vec![])).unwrap();
        assert!(matches!(
            projection.lookup("unused", None, "tool").unwrap(),
            ProviderCallLookup::Unavailable
        ));
        let (_, event) = requested();
        let projection = NativeCallProjection::fold(&state(vec![
            coverage(),
            row(
                1,
                SourceDetail::Normalized {
                    event: Box::new(event.clone()),
                    owner_turn: None,
                    calls: None,
                },
                Some(&event),
            ),
        ]))
        .unwrap();
        assert!(matches!(
            projection
                .lookup("provider-call", Some("provider-parent"), "provider-search")
                .unwrap(),
            ProviderCallLookup::Unavailable
        ));
        assert!(
            projection
                .validate(&owner(), &requested().0, Some(&event))
                .is_err()
        );
        let mut wrong = owner();
        wrong.attempt = 2;
        assert!(
            NativeCallProjection::fold(&state(vec![row(
                0,
                SourceDetail::CallCoverage { owner: wrong },
                None
            )]))
            .is_err()
        );
    }
    #[test]
    fn suppressed_pending_is_unavailable_but_suppressed_terminal_is_a_tombstone() {
        let (intro, _) = requested();
        let mut state = state(vec![
            coverage(),
            row(
                1,
                SourceDetail::CallSuppressed {
                    calls: Box::new(intro),
                },
                None,
            ),
        ]);
        assert!(matches!(
            NativeCallProjection::fold(&state)
                .unwrap()
                .lookup("provider-call", Some("provider-parent"), "provider-search")
                .unwrap(),
            ProviderCallLookup::Unavailable
        ));
        std::sync::Arc::make_mut(&mut state.records).push(row(
            2,
            SourceDetail::CallSuppressed {
                calls: Box::new(result().0),
            },
            None,
        ));
        assert!(matches!(
            NativeCallProjection::fold(&state)
                .unwrap()
                .lookup("provider-call", Some("provider-parent"), "provider-search")
                .unwrap(),
            ProviderCallLookup::Settled(_)
        ));
        std::sync::Arc::make_mut(&mut state.records).push(row(
            3,
            SourceDetail::CallAcknowledged {
                owner: owner(),
                ordinal: 2,
            },
            None,
        ));
        NativeCallProjection::fold(&state).unwrap();
        std::sync::Arc::make_mut(&mut state.records).push(row(
            4,
            SourceDetail::CallAcknowledged {
                owner: owner(),
                ordinal: 9,
            },
            None,
        ));
        assert!(NativeCallProjection::fold(&state).is_err());
    }
    #[test]
    fn partials_only_allow_same_native_owner_completion_and_do_not_authorize_results() {
        let partial = StreamEvent {
            body: StreamEventBody::ActionInputAppended(adam_protocol::ActionInputAppendedData {
                call_id: "provider-call".into(),
                tool_name: "provider-search".into(),
                input_text_delta: "{".into(),
                sequence: 7,
                step_index: 3,
                turn_id: "original-turn".into(),
            }),
            meta: None,
        };
        let state = state(vec![
            coverage(),
            row(
                1,
                SourceDetail::Normalized {
                    event: Box::new(partial.clone()),
                    owner_turn: None,
                    calls: None,
                },
                Some(&partial),
            ),
        ]);
        let projection = NativeCallProjection::fold(&state).unwrap();
        assert!(matches!(
            projection
                .lookup("provider-call", Some("provider-parent"), "provider-search")
                .unwrap(),
            ProviderCallLookup::Unavailable
        ));
        projection
            .validate(&owner(), &requested().0, Some(&requested().1))
            .unwrap();
        assert!(
            projection
                .validate(&owner(), &result().0, Some(&result().1))
                .is_err()
        );
        let mut foreign = requested().0;
        let mut foreign_owner = owner();
        foreign_owner.step_id = "native-b".into();
        foreign.provider[0].owner = foreign_owner.clone();
        assert!(
            projection
                .validate(&foreign_owner, &foreign, Some(&requested().1))
                .is_err()
        );
    }
    #[test]
    fn abandoned_requires_current_older_attempt_or_actual_failed_source() {
        let mut state = state(vec![coverage(), introduction()]);
        std::sync::Arc::make_mut(&mut state.steps[0]).attempt = 2;
        let projection = NativeCallProjection::fold(&state).unwrap();
        let mut current = owner();
        current.attempt = 2;
        assert_eq!(projection.abandoned(&state, &current).unwrap().len(), 1);
        std::sync::Arc::make_mut(&mut state.steps[0]).status = StepStatus::Completed;
        let mut next = (*state.steps[0]).clone();
        next.step_id = "native-b".into();
        next.attempt = 1;
        next.status = StepStatus::Running;
        state.steps.push(std::sync::Arc::new(next));
        current.step_id = "native-b".into();
        current.attempt = 1;
        assert!(
            projection.abandoned(&state, &current).unwrap().is_empty(),
            "completed earlier source can await a later provider result"
        );
        let mut started = state.events[0].clone();
        started.slot = 3;
        started.data = EventData::StepStarted {
            step_name: Some("turnStep".into()),
            attempt: Some(1),
            owner_message_id: None,
        };
        let mut failed = started.clone();
        failed.slot = 4;
        failed.data = EventData::StepFailed {
            step_name: Some("turnStep".into()),
            error: adam_workflow::error::StructuredError::new("attempt failed"),
        };
        std::sync::Arc::make_mut(&mut state.events).extend([started, failed]);
        assert_eq!(projection.abandoned(&state, &current).unwrap().len(), 1);
    }
}

/// A sibling publisher accepts only the actual owning step's immutable input, output and
/// StepCompleted event. A typed envelope alone is not native completion evidence.
pub(crate) async fn verify_relay_source(
    step: &adam_workflow::StepCtx,
    source: &adam_workflow::store::SessionCompletedSource,
    expected_names: &[&str],
) -> SessionResult<Vec<adam_workflow::Event>> {
    verify_relay_source_for_run(step.engine.store(), &step.run_id, source, expected_names).await
}

pub(crate) async fn verify_relay_source_for_run(
    store: &adam_workflow::SharedStore,
    run_id: &str,
    source: &adam_workflow::store::SessionCompletedSource,
    expected_names: &[&str],
) -> SessionResult<Vec<adam_workflow::Event>> {
    let native = store.get_step(run_id, &source.step_id).await?;
    let mut events = Vec::new();
    loop {
        let after = events.last().map_or(0, |event: &Event| event.slot);
        let page = store.list_session_events(run_id, after, 500).await?;
        if page.is_empty() {
            break;
        }
        events.extend(page);
    }
    if !expected_names.contains(&native.step_name.as_str())
        || source
            .output
            .get("nativeStepId")
            .and_then(JsonValue::as_str)
            != Some(source.step_id.as_str())
    {
        return Err(invalid());
    }
    verify_completed(run_id, source, &[native], &events)?;
    Ok(events)
}

/// Resolve the harness owner through a verified original native publication, never the latest
/// turn or a client's awaiting view. Modern turn IDs name actual turn-step sources.
pub(crate) fn relay_owner_turn(
    state: &DeliveryState,
    harness_turn: &str,
) -> SessionResult<Option<String>> {
    if harness_turn.is_empty() {
        return Ok(None);
    }
    let mut matched = BTreeSet::new();
    for record in state.records.iter() {
        let SessionJournalRecord::Publication(record) = record else {
            continue;
        };
        let binding: SourceBinding =
            serde_json::from_slice(&record.binding).map_err(|_| invalid())?;
        let SourceDetail::Normalized {
            event,
            owner_turn: Some(owner),
            ..
        } = binding.detail
        else {
            continue;
        };
        let event_turn = match &event.body {
            StreamEventBody::TurnStarted(data) => &data.turn_id,
            StreamEventBody::StepStarted(data) => &data.turn_id,
            _ => continue,
        };
        if event_turn == harness_turn {
            matched.insert(owner);
        }
    }
    if matched.len() > 1 {
        return Err(invalid());
    }
    Ok(matched.into_iter().next())
}

pub(crate) fn validate_relay_request(
    request: &crate::child_session_runtime::NativeRelayRequest,
) -> SessionResult<()> {
    let owner_valid = match request.route.request_owner.as_ref() {
        Some(owner) => {
            !owner.call_id.is_empty()
                && !owner.child_session_id.is_empty()
                && owner.turn_id == request.event.turn_id
        }
        None => {
            request
                .route
                .task_id
                .as_ref()
                .is_some_and(|id| !id.is_empty())
                && request.request.kind == adam_protocol::InputRequestKind::Question
        }
    };
    if request.request.request_id.is_empty()
        || request.route.kind != request.request.kind
        || !owner_valid
        || request.route.child_continuation_token.is_empty()
        || request.route.remote_interaction.is_some()
        || request
            .route
            .input_source
            .as_deref()
            .is_some_and(str::is_empty)
    {
        return Err(invalid());
    }
    Ok(())
}

/// Match an admitted interaction to its original typed native relay descriptor, not its ID
/// alone. This also preserves the original owner when a later turn publishes a withdrawal.
pub(crate) fn relay_interaction_owner(
    state: &DeliveryState,
    request: &crate::child_session_runtime::NativeRelayRequest,
) -> SessionResult<Option<String>> {
    validate_relay_request(request)?;
    if let Some(owner) = super::task_interactions::request_owner(state, request, false)? {
        return Ok(state
            .terminal
            .interactions
            .iter()
            .any(|i| {
                i.interaction_id == request.request.request_id
                    && i.task_id.as_ref() == Some(&owner.task_id)
                    && i.turn_id == owner.turn_id
                    && !i.settled
            })
            .then_some(owner.turn_id));
    }
    let mut owners = BTreeSet::new();
    for record in state.records.iter() {
        let SessionJournalRecord::Publication(record) = record else {
            continue;
        };
        let binding: SourceBinding =
            serde_json::from_slice(&record.binding).map_err(|_| invalid())?;
        for source in binding.completed {
            if !state.steps.iter().any(|step| {
                step.step_id == source.step_id
                    && matches!(
                        step.step_name.as_str(),
                        "runProxySubagentEvent"
                            | "emitRecordedTaskInputRequest"
                            | "observeNativeTaskQuestions"
                    )
            }) {
                continue;
            }
            if source
                .output
                .get("nativeStepId")
                .and_then(JsonValue::as_str)
                != Some(source.step_id.as_str())
            {
                return Err(invalid());
            }
            let Some(value) = source
                .output
                .get("relayAdmission")
                .filter(|value| !value.is_null())
            else {
                continue;
            };
            let admission: crate::child_session_runtime::NativeRelayAdmission =
                serde_json::from_value(value.clone())?;
            if admission.session_id != state.terminal.session_run_id {
                return Err(invalid());
            }
            if admission.requests.contains(request)
                && let Some(owner) = relay_owner_turn(state, &admission.parent_turn_id)?
            {
                owners.insert(owner);
            }
        }
    }
    if owners.len() > 1 {
        return Err(invalid());
    }
    let Some(owner) = owners.into_iter().next() else {
        return Ok(None);
    };
    Ok(state
        .terminal
        .interactions
        .iter()
        .any(|interaction| {
            interaction.interaction_id == request.request.request_id
                && interaction.turn_id == owner
                && !interaction.settled
        })
        .then_some(owner))
}

/// The original parent binding comes from the actual completed native publication operation,
/// including legacy-profile operations. A standing proxy or equal child counter is insufficient.
pub(crate) fn native_relay_parent(
    run_id: &str,
    request: &crate::child_session_runtime::NativeRelayRequest,
    steps: &[Step],
    events: &[Event],
) -> SessionResult<Option<String>> {
    let mut owners = BTreeSet::new();
    for native in steps.iter().filter(|step| {
        step.run_id == run_id
            && step.status == StepStatus::Completed
            && matches!(
                step.step_name.as_str(),
                "runProxySubagentEvent"
                    | "emitRecordedTaskInputRequest"
                    | "observeNativeTaskQuestions"
            )
    }) {
        let Some(output) = native.output.as_ref() else {
            continue;
        };
        let Some(value) = output
            .get("relayAdmission")
            .filter(|value| !value.is_null())
        else {
            continue;
        };
        if output.get("nativeStepId").and_then(JsonValue::as_str) != Some(native.step_id.as_str()) {
            return Err(invalid());
        }
        let source = adam_workflow::store::SessionCompletedSource {
            proof: None,
            step_id: native.step_id.clone(),
            input: native.input.clone(),
            output: output.clone(),
        };
        verify_completed(run_id, &source, steps, events)?;
        let admission: crate::child_session_runtime::NativeRelayAdmission =
            serde_json::from_value(value.clone())?;
        if admission.session_id != run_id {
            return Err(invalid());
        }
        if admission.requests.contains(request) {
            owners.insert(admission.parent_turn_id);
        }
    }
    if owners.len() > 1 {
        return Err(invalid());
    }
    Ok(owners.into_iter().next())
}

#[cfg(test)]
mod compact_record_tests {
    use super::*;
    use adam_workflow::store::{PublicationKey, PublicationReceipt, PublicationRecord};

    fn record(transition: &[u8]) -> PublicationRecord {
        let key = PublicationKey {
            step_id: "step".into(),
            attempt: Some(1),
            ordinal: 0,
        };
        PublicationRecord {
            version: 1,
            key: key.clone(),
            binding: b"{}".to_vec(),
            transition: transition.to_vec(),
            appends: Vec::new(),
            close: Vec::new(),
            receipt: PublicationReceipt {
                key,
                committed_attempt: 1,
                receipt_index: 0,
                ranges: Vec::new(),
            },
        }
    }

    fn compact() -> SourceBinding {
        SourceBinding {
            current: None,
            schema: 2,
            run_id: "run".into(),
            publisher_step_id: "step".into(),
            original_input: None,
            input_digest: Some(
                adam_workflow::store::session_value_identity(
                    &serde_json::json!({"input": "whole"}),
                )
                .unwrap(),
            ),
            completed: Vec::new(),
            detail: SourceDetail::Transition,
        }
    }

    #[test]
    fn compaction_keeps_the_terminal_and_refuses_unknown_transition_fields() {
        let mut known = record(br#"{"terminal":{"started":true},"source":{"whole":1}}"#);
        compact_record(&mut known, &compact()).unwrap();
        let rewritten: serde_json::Value = serde_json::from_slice(&known.transition).unwrap();
        assert_eq!(rewritten["terminal"], serde_json::json!({"started": true}));
        assert_eq!(rewritten["source"]["schema"], 2);
        assert_eq!(known.binding, serde_json::to_vec(&compact()).unwrap());

        let unknown = record(br#"{"terminal":{},"source":{},"extra":1}"#);
        let mut refused = unknown.clone();
        assert!(compact_record(&mut refused, &compact()).is_err());
        assert_eq!(refused, unknown, "an unknown field is never dropped");
    }
}
