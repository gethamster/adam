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
use super::{SessionJournalRecord, SourceBinding};
use adam_workflow::store::SessionTerminalState;
use adam_workflow::{SharedStore, WorldStore};
use parking_lot::Mutex;
use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, LazyLock, Weak};

/// Parsed source bindings by `(step_id, attempt, ordinal)`, each with its exact binding bytes.
/// Shared, so reusing a verified prefix copies no binding data.
pub(crate) type ParsedBindings =
    BTreeMap<(String, Option<u32>, u64), Arc<(Vec<u8>, SourceBinding)>>;

/// Runs whose prefix is kept. Beyond this, the least recently kept run's prefix is dropped.
const MAX_RUNS: usize = 256;

/// The most journal bytes all kept prefixes may hold together. Each record of a long session
/// repeats its turn's step input, so one run's journal can reach hundreds of MB; without a
/// byte bound the kept prefixes alone outgrow a workspace sandbox's memory.
const MAX_RETAINED_BYTES: usize = if cfg!(test) { 1 << 20 } else { 256 << 20 };

/// Orders kept prefixes by when they were last kept, for eviction.
static CLOCK: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

#[derive(Clone)]
pub(crate) struct VerifiedPrefix {
    store: Weak<dyn WorldStore>,
    /// The verified records, in journal order; never empty.
    pub(crate) records: Vec<SessionJournalRecord>,
    /// The exact bytes of the last verified record, compared against the journal on reuse.
    pub(crate) last_record: Vec<u8>,
    /// The fold of `records`.
    pub(crate) terminal: Option<SessionTerminalState>,
    pub(crate) bindings: ParsedBindings,
    /// The run's events as of that load; the log is append-only.
    pub(crate) events: Vec<adam_workflow::Event>,
    /// The journal bytes the prefix holds (see [`retained_bytes`]).
    bytes: usize,
    /// When the prefix was last kept; the smallest is evicted first.
    used: u64,
}

/// The journal bytes a prefix holds: its records and the binding bytes kept with their parsed
/// form.
fn retained_bytes(
    records: &[SessionJournalRecord],
    last_record: &[u8],
    bindings: &ParsedBindings,
) -> usize {
    records
        .iter()
        .map(SessionJournalRecord::retained_bytes)
        .sum::<usize>()
        + last_record.len()
        + bindings.values().map(|entry| entry.0.len()).sum::<usize>()
}

/// Keyed by the store instance's address and the run: two open stores over one database each
/// keep their own prefix. The kept weak reference confirms the address still names that store.
type Key = (usize, String);

static PREFIXES: LazyLock<Mutex<HashMap<Key, VerifiedPrefix>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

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

/// The prefix kept for `run_id` on this same store instance, if any.
pub(crate) fn kept(store: &SharedStore, run_id: &str) -> Option<VerifiedPrefix> {
    let prefixes = PREFIXES.lock();
    prefixes
        .get(&key(store, run_id))
        .filter(|prefix| same_store(&prefix.store, store))
        .cloned()
}

pub(crate) fn keep(
    store: &SharedStore,
    run_id: &str,
    records: Vec<SessionJournalRecord>,
    last_record: Vec<u8>,
    terminal: Option<SessionTerminalState>,
    bindings: ParsedBindings,
    events: Vec<adam_workflow::Event>,
) {
    let key = key(store, run_id);
    let bytes = retained_bytes(&records, &last_record, &bindings);
    let mut prefixes = PREFIXES.lock();
    prefixes.remove(&key);
    // A prefix over the budget on its own is not kept: its run rebuilds on each load.
    if records.is_empty() || bytes > MAX_RETAINED_BYTES {
        return;
    }
    let mut held: usize = prefixes.values().map(|prefix| prefix.bytes).sum();
    while prefixes.len() >= MAX_RUNS || held + bytes > MAX_RETAINED_BYTES {
        let Some(oldest) = prefixes
            .iter()
            .min_by_key(|(_, prefix)| prefix.used)
            .map(|(key, _)| key.clone())
        else {
            break;
        };
        held -= prefixes.remove(&oldest).map_or(0, |prefix| prefix.bytes);
    }
    let used = CLOCK.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    prefixes.insert(
        key,
        VerifiedPrefix {
            store: Arc::downgrade(store),
            records,
            last_record,
            terminal,
            bindings,
            events,
            bytes,
            used,
        },
    );
}

/// Drops every prefix kept for `run_id`, on any store instance.
pub(crate) fn forget(run_id: &str) {
    PREFIXES.lock().retain(|(_, kept), _| kept != run_id);
}

/// The run's full event log, reading only events after the kept ones, while the last kept
/// event is still present unchanged at its slot. `None` when it is not: rebuild everything.
pub(crate) async fn extend_events(
    store: &SharedStore,
    run_id: &str,
    kept: &[adam_workflow::Event],
) -> adam_workflow::store::StoreResult<Option<Vec<adam_workflow::Event>>> {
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
    let mut events = kept.to_vec();
    events.extend(fresh.into_iter().skip(1));
    Ok(Some(events))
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
            Vec::new(),
        );
    }

    #[test]
    fn kept_prefixes_stay_within_the_byte_budget() {
        let store: SharedStore = Arc::new(MemoryStore::new());
        let half = MAX_RETAINED_BYTES / 2 + 1;
        keep_run(&store, "budget-older", half);
        keep_run(&store, "budget-newer", half);
        // Two prefixes over the budget together: the least recently kept one goes.
        assert!(kept(&store, "budget-older").is_none());
        // A prefix over the budget on its own is not kept; its run rebuilds on each load.
        keep_run(&store, "budget-huge", MAX_RETAINED_BYTES + 1);
        assert!(kept(&store, "budget-huge").is_none());
        let held: usize = PREFIXES.lock().values().map(|prefix| prefix.bytes).sum();
        assert!(held <= MAX_RETAINED_BYTES);
    }
}
