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

/// Cached canonical SHA-256 digests of immutable `Arc<Step>` inputs, keyed by `step_id` and
/// verified by `Weak::ptr_eq` against the current `Arc<Step>` so `input_digest` runs once per
/// step instead of once per historical record on every `DeliveryState::load`.
pub(crate) type StepDigests =
    std::collections::HashMap<String, (Weak<adam_workflow::Step>, String)>;

pub(crate) struct VerifiedPrefix {
    store: Weak<dyn WorldStore>,
    /// The verified records, in journal order; never empty. Shared with the loaded state so
    /// reusing a prefix never clones the whole journal.
    pub(crate) records: Arc<Vec<SessionJournalRecord>>,
    /// The SHA-256 digest of the last verified record, compared against the journal on reuse.
    pub(crate) last_record_sha256: [u8; 32],
    /// The fold of `records`.
    pub(crate) terminal: Option<SessionTerminalState>,
    pub(crate) bindings: ParsedBindings,
    /// The run's events as of that load, shared with the loaded state; the log is append-only.
    pub(crate) events: Arc<Vec<adam_workflow::Event>>,
    /// What `events` holds in memory (see [`events_bytes`]).
    pub(crate) events_bytes: usize,
    pub(crate) step_digests: StepDigests,
}

pub(crate) fn sha256_bytes(bytes: &[u8]) -> [u8; 32] {
    use sha2::Digest;
    let digest = sha2::Sha256::digest(bytes);
    let mut out = [0u8; 32];
    out.copy_from_slice(&digest);
    out
}

/// What a prefix holds in memory: its records, the last record's digest, the parsed bindings and
/// the events.
fn retained_bytes(
    records: &[SessionJournalRecord],
    bindings: &ParsedBindings,
    events_bytes: usize,
) -> usize {
    records
        .iter()
        .map(SessionJournalRecord::retained_bytes)
        .sum::<usize>()
        + 32
        + bindings.values().map(|entry| entry.2).sum::<usize>()
        + events_bytes
}

/// Keyed by the store instance's address and the run: two open stores over one database each
/// keep their own prefix. The kept weak reference confirms the address still names that store.
type Key = (usize, String);

/// Ended runs remembered so their prefix is not kept again.
const MAX_ENDED_RUNS: usize = 4096;

/// The kept prefixes and the runs that ended, under one lock: whether a run ended is read by the
/// same holder that keeps its prefix, so a run ending in between cannot let the prefix back in.
struct Kept {
    prefixes: RetainedRuns<Key, VerifiedPrefix>,
    /// Runs that reached a terminal state (see [`end`]). Never set for a run that may still be
    /// retried or resumed: such a run keeps its prefix again on its next load.
    ended: RetainedRuns<String, ()>,
}

static KEPT: LazyLock<Mutex<Kept>> = LazyLock::new(|| {
    Mutex::new(Kept {
        prefixes: RetainedRuns::new(MAX_RUNS, MAX_RETAINED_BYTES),
        ended: RetainedRuns::new(MAX_ENDED_RUNS, usize::MAX),
    })
});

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
    KEPT.lock()
        .prefixes
        .take(&key(store, run_id))
        .map(|(prefix, _)| prefix)
        .filter(|prefix| same_store(&prefix.store, store))
}

/// Runs with a kept prefix, and the bytes they hold together. For tests.
#[cfg(any(test, feature = "test-seams"))]
pub fn kept_runs() -> (usize, usize) {
    let kept = KEPT.lock();
    (kept.prefixes.len(), kept.prefixes.held_bytes())
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn keep(
    store: &SharedStore,
    run_id: &str,
    records: Arc<Vec<SessionJournalRecord>>,
    last_record_sha256: [u8; 32],
    terminal: Option<SessionTerminalState>,
    bindings: ParsedBindings,
    events: Arc<Vec<adam_workflow::Event>>,
    events_bytes: usize,
    step_digests: StepDigests,
) {
    let key = key(store, run_id);
    let bytes = retained_bytes(&records, &bindings, events_bytes);
    let mut kept = KEPT.lock();
    // An ended run keeps nothing, even when this load took its prefix before the end.
    if records.is_empty() || kept.ended.get(&run_id.to_string()).is_some() {
        kept.prefixes.remove(&key);
        return;
    }
    kept.prefixes.keep(
        key,
        VerifiedPrefix {
            store: Arc::downgrade(store),
            records,
            last_record_sha256,
            terminal,
            bindings,
            events,
            events_bytes,
            step_digests,
        },
        bytes,
    );
}

/// Drops every prefix kept for `run_id`, on any store instance. The run may load again, as a
/// run whose session loop returned an error and is retried or resumed does: it then rebuilds
/// once and keeps its prefix again.
pub(crate) fn forget(run_id: &str) {
    KEPT.lock().prefixes.retain(|(_, kept)| kept != run_id);
}

/// Drops `run_id`'s prefix for good. Only for a run that reached a terminal state: nothing
/// reads it again, and a load still in flight does not keep its prefix again.
pub(crate) fn end(run_id: &str) {
    let mut kept = KEPT.lock();
    kept.ended.keep(run_id.to_string(), (), 0);
    kept.prefixes.retain(|(_, kept)| kept != run_id);
}

/// Publication bindings in the prefix kept for `run_id`: (compacted, whole). For tests.
#[cfg(any(test, feature = "test-seams"))]
pub fn kept_bindings(run_id: &str) -> (usize, usize) {
    let mut counts = (0, 0);
    let kept = KEPT.lock();
    for key in kept.prefixes.keys() {
        if key.1 != run_id {
            continue;
        }
        let Some((prefix, _)) = kept.prefixes.get(key) else {
            continue;
        };
        for record in prefix.records.iter() {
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
            Arc::new(vec![record(bytes)]),
            sha256_bytes(b"last"),
            None,
            ParsedBindings::new(),
            Arc::new(Vec::new()),
            0,
            StepDigests::new(),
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
        // A single active run over the budget evicts other runs instead of dropping to zero.
        keep_run(&store, "budget-huge", MAX_RETAINED_BYTES + 1);
        assert!(take(&store, "budget-newer").is_none());
        assert!(take(&store, "budget-huge").is_some());
        assert_eq!(KEPT.lock().prefixes.held_bytes(), 0);
    }

    #[test]
    fn only_an_ended_run_stops_keeping_its_prefix() {
        let store: SharedStore = Arc::new(MemoryStore::new());
        // A run whose prefix was dropped without ending (its loop returned an error and it is
        // retried or resumed) keeps its prefix again.
        keep_run(&store, "errored", 10);
        forget("errored");
        keep_run(&store, "errored", 10);
        assert!(take(&store, "errored").is_some());

        // A load takes the prefix, the run ends, and the load finishes: nothing is kept.
        keep_run(&store, "ended", 10);
        let taken = take(&store, "ended");
        assert!(taken.is_some());
        end("ended");
        keep_run(&store, "ended", 10);
        assert!(take(&store, "ended").is_none());
        // Ending after the load kept its prefix drops it too.
        keep_run(&store, "ended-later", 10);
        end("ended-later");
        assert!(take(&store, "ended-later").is_none());
    }
}
