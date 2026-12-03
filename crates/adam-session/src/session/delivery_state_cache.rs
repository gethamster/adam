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

/// Runs whose prefix is kept. Beyond this, an arbitrary run's prefix is dropped.
const MAX_RUNS: usize = 256;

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
    let mut prefixes = PREFIXES.lock();
    if records.is_empty() {
        prefixes.remove(&key);
        return;
    }
    if prefixes.len() >= MAX_RUNS && !prefixes.contains_key(&key) {
        if let Some(evicted) = prefixes.keys().next().cloned() {
            prefixes.remove(&evicted);
        }
    }
    prefixes.insert(
        key,
        VerifiedPrefix {
            store: Arc::downgrade(store),
            records,
            last_record,
            terminal,
            bindings,
            events,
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
