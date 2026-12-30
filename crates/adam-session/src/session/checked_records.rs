//! The saved records one running step has already checked.
//!
//! Every publication of a turn step loads the session's current state, and each load used to read
//! and check all records of the running step, and of the step that opened its turn, again. The
//! journal is append-only: a record that was checked once stays what it was. A step therefore
//! keeps its checked records and reads only the ones it has not seen.
//!
//! Only records are kept. What a session can still change (its open turns, messages, questions,
//! calls, and the state of its steps) is read again by every load.
//!
//! The records belong to one attempt of one step and are dropped with it. A new attempt, a new
//! owner and the next step start with none and read, and check, every record themselves.
use super::cache::ParsedBindings;
use super::{SourceBinding, cache};
use adam_workflow::JournalValueRef;
use adam_workflow::store::{PublicationRecord, SessionProjectionEntry};
use parking_lot::Mutex;
use std::collections::HashMap;
use std::sync::Arc;

/// The most one step keeps. A record that no longer fits is read again by every load.
const MAX_BYTES: usize = 4 << 20;

type Parsed = Arc<(Vec<u8>, SourceBinding, usize)>;

struct Checked {
    /// The step that wrote the record, and the identity of that step's input.
    partition: String,
    input: String,
    /// The index names the record by its content: another record has another reference.
    reference: JournalValueRef,
    record: PublicationRecord,
    binding: Parsed,
}

#[derive(Default)]
struct Held {
    /// By the position in the journal, as the index spells it.
    records: HashMap<String, Checked>,
    bytes: usize,
}

pub(crate) struct CheckedRecords {
    held: Mutex<Held>,
    limit: usize,
}

impl CheckedRecords {
    pub(crate) fn new() -> Self {
        Self::with_limit(MAX_BYTES)
    }

    fn with_limit(limit: usize) -> Self {
        Self {
            held: Mutex::default(),
            limit,
        }
    }

    /// The record `entry` names, if this step checked exactly that record at that position, for
    /// a step whose input is still `input`.
    pub(super) fn get(
        &self,
        entry: &SessionProjectionEntry,
        input: &str,
    ) -> Option<(PublicationRecord, Parsed)> {
        let held = self.held.lock();
        let checked = held.records.get(&entry.key)?;
        (checked.partition == entry.partition
            && checked.input == input
            && checked.reference == entry.value)
            .then(|| (checked.record.clone(), checked.binding.clone()))
    }

    /// Keeps a record that was just checked. A record that accounts for other steps is not kept:
    /// its check also depends on those steps.
    pub(super) fn keep(
        &self,
        entry: &SessionProjectionEntry,
        input: &str,
        record: &PublicationRecord,
        binding: &Parsed,
    ) {
        if !binding.1.completed.is_empty() {
            return;
        }
        let bytes = record_bytes(record) + binding.2;
        let mut held = self.held.lock();
        if held.records.contains_key(&entry.key) || held.bytes + bytes > self.limit {
            return;
        }
        held.bytes += bytes;
        held.records.insert(
            entry.key.clone(),
            Checked {
                partition: entry.partition.clone(),
                input: input.to_owned(),
                reference: entry.value.clone(),
                record: record.clone(),
                binding: binding.clone(),
            },
        );
    }

    /// How many records are kept, and the bytes they hold. For tests.
    #[cfg(any(test, feature = "test-seams"))]
    pub(crate) fn held(&self) -> (usize, usize) {
        let held = self.held.lock();
        (held.records.len(), held.bytes)
    }
}

/// What a kept record holds in memory beside its parsed binding.
fn record_bytes(record: &PublicationRecord) -> usize {
    let appends: usize = record
        .appends
        .iter()
        .flat_map(|append| &append.chunks)
        .map(Vec::len)
        .sum();
    record.binding.len() + record.transition.len() + appends
}

/// Adds a parsed binding to those of a loaded state.
pub(super) fn insert(bindings: &mut ParsedBindings, record: &PublicationRecord, parsed: Parsed) {
    bindings.insert(
        (
            record.key.step_id.clone(),
            record.key.attempt,
            record.key.ordinal,
        ),
        parsed,
    );
}

/// A binding with the exact bytes it was read from and what both hold in memory.
pub(super) fn parsed(record: &PublicationRecord, binding: SourceBinding) -> Parsed {
    let bytes = cache::binding_bytes(&record.binding, &binding);
    Arc::new((record.binding.clone(), binding, bytes))
}

#[cfg(test)]
mod tests {
    use super::super::SourceDetail;
    use super::*;
    use adam_protocol::JsonValue;
    use adam_workflow::store::{
        PublicationKey, PublicationReceipt, SessionCompletedSource, session_value_identity,
    };

    const INPUT: &str = "input-of-the-step";

    fn reference(value: &str) -> JournalValueRef {
        JournalValueRef {
            version: 2,
            digest: session_value_identity(&JsonValue::from(value)).unwrap(),
        }
    }

    fn entry() -> SessionProjectionEntry {
        SessionProjectionEntry {
            group: "source-record".into(),
            key: format!("{:020}", 7),
            partition: "step".into(),
            active: true,
            value: reference("the record's key"),
        }
    }

    fn record(completed: Vec<SessionCompletedSource>) -> (PublicationRecord, Parsed) {
        let binding = SourceBinding {
            current: None,
            schema: 2,
            run_id: "run".into(),
            publisher_step_id: "step".into(),
            original_input: None,
            input_digest: Some(INPUT.into()),
            completed,
            detail: SourceDetail::Transition,
        };
        let key = PublicationKey {
            step_id: "step".into(),
            attempt: Some(1),
            ordinal: 3,
        };
        let record = PublicationRecord {
            version: 1,
            key: key.clone(),
            binding: serde_json::to_vec(&binding).unwrap(),
            transition: b"{}".to_vec(),
            appends: Vec::new(),
            close: Vec::new(),
            receipt: PublicationReceipt {
                key,
                committed_attempt: 1,
                receipt_index: 7,
                ranges: Vec::new(),
            },
        };
        let parsed = parsed(&record, binding);
        (record, parsed)
    }

    #[test]
    fn a_kept_record_serves_only_the_index_entry_it_was_checked_for() {
        let checked = CheckedRecords::new();
        let (record, binding) = record(Vec::new());
        checked.keep(&entry(), INPUT, &record, &binding);
        assert_eq!(checked.get(&entry(), INPUT).unwrap().0, record);

        // Settling a step only marks its entries as done; the record stays the same.
        let settled = SessionProjectionEntry {
            active: false,
            ..entry()
        };
        assert!(checked.get(&settled, INPUT).is_some());

        let another_position = SessionProjectionEntry {
            key: format!("{:020}", 8),
            ..entry()
        };
        let another_record = SessionProjectionEntry {
            value: reference("another record's key"),
            ..entry()
        };
        let another_step = SessionProjectionEntry {
            partition: "another".into(),
            ..entry()
        };
        for other in [another_position, another_record, another_step] {
            assert!(checked.get(&other, INPUT).is_none(), "{other:?}");
        }
        assert!(checked.get(&entry(), "another input").is_none());
    }

    #[test]
    fn a_record_that_does_not_fit_is_not_kept() {
        let (record, binding) = record(Vec::new());
        let size = record_bytes(&record) + binding.2;
        let second = SessionProjectionEntry {
            key: format!("{:020}", 8),
            ..entry()
        };

        let checked = CheckedRecords::with_limit(2 * size - 1);
        checked.keep(&entry(), INPUT, &record, &binding);
        checked.keep(&entry(), INPUT, &record, &binding);
        assert_eq!(checked.held(), (1, size), "a kept record counts once");
        checked.keep(&second, INPUT, &record, &binding);
        assert_eq!(checked.held(), (1, size));
        assert!(checked.get(&second, INPUT).is_none());
        assert!(checked.get(&entry(), INPUT).is_some());

        let checked = CheckedRecords::with_limit(2 * size);
        checked.keep(&entry(), INPUT, &record, &binding);
        checked.keep(&second, INPUT, &record, &binding);
        assert_eq!(checked.held(), (2, 2 * size));
    }

    #[test]
    fn a_record_that_accounts_for_other_steps_is_not_kept() {
        let checked = CheckedRecords::new();
        let (record, binding) = record(vec![SessionCompletedSource {
            proof: None,
            step_id: "finished".into(),
            input: JsonValue::Null,
            output: JsonValue::Null,
        }]);
        checked.keep(&entry(), INPUT, &record, &binding);
        assert_eq!(checked.held(), (0, 0));
    }
}
