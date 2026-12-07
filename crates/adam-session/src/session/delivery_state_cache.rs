//! The verified, folded prefix of each session's private delivery journal, kept between loads.
//!
//! Every acknowledgement and publication loads the session's delivery state. Rebuilding it
//! re-parses and re-verifies every journal record, so a long session paid more on every call.
//! The journal is append-only: once a record, its completed source step and its events are
//! verified, they do not change. A load therefore reuses the prefix it already verified and
//! checks only the records appended since, with the same checks.
//!
//! A cached prefix is used only for the same store instance, only while the journal is at
//! least that long, and only while the journal's record at the end of the prefix still has
//! exactly the bytes that were verified. Anything else (a purge, a reopened store, another
//! writer, a truncated or rewritten journal) drops the prefix and rebuilds from the start.
//!
//! A prefix holds its records compacted (a turn step's input replaced by its digest), so a run
//! waiting between turns keeps little, and its next turn reads only the records written since.
//! The session releases it when the run ends. Prefixes stay within a byte budget measured as
//! held in memory, parsed bindings included; a process without one rebuilds from the database.
use super::{SessionJournalRecord, SourceBinding};
use adam_workflow::retained::RetainedRuns;
use adam_workflow::store::SessionTerminalState;
use adam_workflow::{SharedStore, WorldStore};
use parking_lot::Mutex;
use std::collections::BTreeMap;
use std::sync::{Arc, LazyLock, Weak};

/// Parsed source bindings by `(step_id, attempt, ordinal)`, each with its exact binding bytes and
/// the bytes the entry holds in memory (see [`binding_bytes`]). Shared, so reusing a verified
/// prefix copies no binding data.
pub(crate) type ParsedBindings =
    BTreeMap<(String, Option<u32>, u64), Arc<(Vec<u8>, SourceBinding, usize)>>;

/// What one parsed binding entry holds: its exact bytes and its parsed form, whose step input is
/// the turn's whole input as a JSON tree.
pub(crate) fn binding_bytes(bytes: &[u8], binding: &SourceBinding) -> usize {
    bytes.len() + adam_workflow::retained::json_value_bytes(binding.input())
}

/// Runs whose prefix is kept. Beyond this, the least recently kept run's prefix is dropped.
const MAX_RUNS: usize = 256;

/// The most journal bytes all kept prefixes may hold together. Each record of a long session
/// repeats its turn's step input, so one run's journal can reach hundreds of MB; without a
/// byte bound the kept prefixes alone outgrow a workspace sandbox's memory.
const MAX_RETAINED_BYTES: usize = if cfg!(test) { 1 << 20 } else { 256 << 20 };

pub(crate) struct VerifiedPrefix {
    store: Weak<dyn WorldStore>,
    /// The verified records, in journal order; never empty.
    pub(crate) records: Vec<SessionJournalRecord>,
    /// The exact bytes of the last verified record, compared against the journal on reuse.
    pub(crate) last_record: Vec<u8>,
    /// The fold of `records`.
    pub(crate) terminal: Option<SessionTerminalState>,
    pub(crate) bindings: ParsedBindings,
    /// The run's events as of that load, shared with the loaded state; the log is append-only.
    pub(crate) events: Arc<Vec<adam_workflow::Event>>,
    /// What `events` holds in memory (see [`events_bytes`]).
    pub(crate) events_bytes: usize,
}

/// What a prefix holds in memory: its records, the last record's bytes, the parsed bindings and
/// the events.
fn retained_bytes(
    records: &[SessionJournalRecord],
    last_record: &[u8],
    bindings: &ParsedBindings,
    events_bytes: usize,
) -> usize {
    records
        .iter()
        .map(SessionJournalRecord::retained_bytes)
        .sum::<usize>()
        + last_record.len()
        + bindings.values().map(|entry| entry.2).sum::<usize>()
        + events_bytes
}

/// Keyed by the store instance's address and the run: two open stores over one database each
/// keep their own prefix. The kept weak reference confirms the address still names that store.
type Key = (usize, String);

static PREFIXES: LazyLock<Mutex<RetainedRuns<Key, VerifiedPrefix>>> =
    LazyLock::new(|| Mutex::new(RetainedRuns::new(MAX_RUNS, MAX_RETAINED_BYTES)));

fn key(store: &SharedStore, run_id: &str) -> Key {
    (Arc::as_ptr(store).cast::<()>() as usize, run_id.to_string())
}

#[cfg(any(test, feature = "test-seams"))]
static FULL_REBUILDS: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

/// How many loads rebuilt a delivery state from the start of its journal.
#[cfg(any(test, feature = "test-seams"))]
pub fn full_rebuilds() -> usize {
    FULL_REBUILDS.load(std::sync::atomic::Ordering::SeqCst)
}

pub(crate) fn note_full_rebuild() {
    #[cfg(any(test, feature = "test-seams"))]
    FULL_REBUILDS.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
}

fn same_store(kept: &Weak<dyn WorldStore>, store: &SharedStore) -> bool {
    kept.upgrade()
        .is_some_and(|kept| std::ptr::addr_eq(Arc::as_ptr(&kept), Arc::as_ptr(store)))
}

/// Takes out the prefix kept for `run_id` on this same store instance, if any. The load that
/// takes it keeps the extended prefix again, so it is never copied.
pub(crate) fn take(store: &SharedStore, run_id: &str) -> Option<VerifiedPrefix> {
    PREFIXES
        .lock()
        .take(&key(store, run_id))
        .map(|(prefix, _)| prefix)
        .filter(|prefix| same_store(&prefix.store, store))
}

/// Runs with a kept prefix, and the bytes they hold together. For tests.
#[cfg(any(test, feature = "test-seams"))]
pub fn kept_runs() -> (usize, usize) {
    let prefixes = PREFIXES.lock();
    (prefixes.len(), prefixes.held_bytes())
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn keep(
    store: &SharedStore,
    run_id: &str,
    records: Vec<SessionJournalRecord>,
    last_record: Vec<u8>,
    terminal: Option<SessionTerminalState>,
    bindings: ParsedBindings,
    events: Arc<Vec<adam_workflow::Event>>,
    events_bytes: usize,
) {
    if ENDED.lock().get(&run_id.to_string()).is_some() {
        return;
    }
    let key = key(store, run_id);
    let mut prefixes = PREFIXES.lock();
    if records.is_empty() {
        prefixes.remove(&key);
        return;
    }
    let bytes = retained_bytes(&records, &last_record, &bindings, events_bytes);
    // A prefix over the budget on its own is not kept: its run rebuilds on each load.
    prefixes.keep(
        key,
        VerifiedPrefix {
            store: Arc::downgrade(store),
            records,
            last_record,
            terminal,
            bindings,
            events,
            events_bytes,
        },
        bytes,
    );
}

/// Drops every prefix kept for `run_id`, on any store instance.
pub(crate) fn forget(run_id: &str) {
    PREFIXES.lock().retain(|(_, kept)| kept != run_id);
}

/// Runs that ended, so a load that took a prefix before the end does not keep it again.
static ENDED: LazyLock<Mutex<RetainedRuns<String, ()>>> =
    LazyLock::new(|| Mutex::new(RetainedRuns::new(4096, usize::MAX)));

/// Drops `run_id`'s prefix for good: its run ended, and nothing reads it again.
pub(crate) fn end(run_id: &str) {
    ENDED.lock().keep(run_id.to_string(), (), 0);
    forget(run_id);
}

/// Publication bindings in the prefix kept for `run_id`: (compacted, whole). For tests.
#[cfg(any(test, feature = "test-seams"))]
pub fn kept_bindings(run_id: &str) -> (usize, usize) {
    let mut counts = (0, 0);
    let prefixes = PREFIXES.lock();
    for key in prefixes.keys() {
        if key.1 != run_id {
            continue;
        }
        let Some((prefix, _)) = prefixes.get(key) else {
            continue;
        };
        for record in &prefix.records {
            if let SessionJournalRecord::Publication(record) = record {
                match serde_json::from_slice::<SourceBinding>(&record.binding) {
                    Ok(binding) if binding.input_digest.is_some() => counts.0 += 1,
                    Ok(_) => counts.1 += 1,
                    Err(_) => {}
                }
            }
        }
    }
    counts
}

/// What `events` hold in memory: each event's parsed form, payload values included.
pub(crate) fn events_bytes(events: &[adam_workflow::Event]) -> usize {
    adam_workflow::retained::parsed_json_bytes(events)
}

/// The run's full event log, reading only events after the kept ones, while the last kept
/// event is still present unchanged at its slot, with the bytes the added events hold (see
/// [`events_bytes`]). `None` when it is not: rebuild everything.
pub(crate) async fn extend_events(
    store: &SharedStore,
    run_id: &str,
    kept: Arc<Vec<adam_workflow::Event>>,
) -> adam_workflow::store::StoreResult<Option<(Arc<Vec<adam_workflow::Event>>, usize)>> {
    let Some(last) = kept.last() else {
        return Ok(None);
    };
    let mut after = last.slot.saturating_sub(1);
    let mut fresh = Vec::new();
    loop {
        let page = store.list_events(run_id, after, 500).await?;
        let Some(tail) = page.last() else { break };
        after = tail.slot;
        fresh.extend(page);
    }
    if fresh.first() != Some(last) {
        return Ok(None);
    }
    let added = events_bytes(fresh.get(1..).unwrap_or_default());
    let mut events = kept;
    // The kept prefix was taken out of the cache, so this extends in place unless a loaded
    // state still shares the list.
    Arc::make_mut(&mut events).extend(fresh.into_iter().skip(1));
    Ok(Some((events, added)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use adam_workflow::MemoryStore;
    use adam_workflow::store::{PublicationKey, PublicationReceipt, PublicationRecord};

    /// One verified publication record whose source binding holds `bytes` bytes, as a long
    /// session's records carry the turn's whole step input.
    fn record(bytes: usize) -> SessionJournalRecord {
        let key = PublicationKey {
            step_id: "step".into(),
            attempt: Some(1),
            ordinal: 0,
        };
        SessionJournalRecord::Publication(PublicationRecord {
            version: 1,
            key: key.clone(),
            binding: vec![b'x'; bytes],
            transition: Vec::new(),
            appends: Vec::new(),
            close: Vec::new(),
            receipt: PublicationReceipt {
                key,
                committed_attempt: 1,
                receipt_index: 0,
                ranges: Vec::new(),
            },
        })
    }

    fn keep_run(store: &SharedStore, run_id: &str, bytes: usize) {
        keep(
            store,
            run_id,
            vec![record(bytes)],
            b"last".to_vec(),
            None,
            ParsedBindings::new(),
            Arc::new(Vec::new()),
            0,
        );
    }

    #[test]
    fn kept_prefixes_stay_within_the_byte_budget() {
        let store: SharedStore = Arc::new(MemoryStore::new());
        let half = MAX_RETAINED_BYTES / 2 + 1;
        keep_run(&store, "budget-older", half);
        keep_run(&store, "budget-newer", half);
        // Two prefixes over the budget together: the least recently kept one goes.
        assert!(take(&store, "budget-older").is_none());
        // A prefix over the budget on its own is not kept; its run rebuilds on each load.
        keep_run(&store, "budget-huge", MAX_RETAINED_BYTES + 1);
        assert!(take(&store, "budget-huge").is_none());
        assert!(PREFIXES.lock().held_bytes() <= MAX_RETAINED_BYTES);
    }
}
