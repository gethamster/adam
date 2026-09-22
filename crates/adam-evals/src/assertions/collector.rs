//! Collects and finalizes the assertions recorded by one eval (`evals/assertions/collector.ts`).

use std::fmt;
use std::sync::{Arc, Mutex};

use adam_protocol::JsonValue;
use futures::future::BoxFuture;

use crate::abort::{EvalSignal, run_until_aborted};
use crate::assertions::run::AssertionSubject;
use crate::diagnostics::format_assertion_name;
use crate::types::{
    AssertionEvaluation, AssertionHandle, AssertionResult, AssertionSeverity, EvalTaskResult,
};

/// A scoped assertion evaluated lazily after `test(t)` returns. The selected subject may be the
/// aggregate run, one session, or one immutable turn (`RunAssertion`).
#[derive(Clone)]
pub struct RunAssertion {
    pub name: String,
    pub evaluate: Arc<dyn Fn(&AssertionSubject) -> AssertionEvaluation + Send + Sync>,
}

impl fmt::Debug for RunAssertion {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RunAssertion")
            .field("name", &self.name)
            .finish_non_exhaustive()
    }
}

impl RunAssertion {
    pub fn new(
        name: impl Into<String>,
        evaluate: impl Fn(&AssertionSubject) -> AssertionEvaluation + Send + Sync + 'static,
    ) -> Self {
        Self {
            name: name.into(),
            evaluate: Arc::new(evaluate),
        }
    }

    /// eve renames a derived assertion by spreading the base spec (`loadedSkill`).
    pub fn rename(mut self, name: impl Into<String>) -> Self {
        self.name = name.into();
        self
    }
}

/// Which captured scope a deferred assertion evaluates against.
#[derive(Clone)]
pub enum SubjectSource {
    /// eve's `timing: "snapshot"`: the subject was captured when the assertion was recorded.
    Snapshot(Arc<AssertionSubject>),
    /// eve's `timing: "final"`: the subject is derived from the completed task result.
    Final,
}

enum EntryKind {
    Deferred {
        spec: RunAssertion,
        subject: SubjectSource,
    },
    Resolved,
}

struct Entry {
    base_name: String,
    name: String,
    severity: AssertionSeverity,
    threshold: Option<f64>,
    kind: EntryKind,
    score: f64,
    message: Option<String>,
    metadata: Option<adam_protocol::JsonObject>,
    /// A model/value assertion that failed hard — a failure regardless of severity.
    failed: bool,
}

type PendingValue = (
    usize,
    BoxFuture<'static, Result<AssertionEvaluation, String>>,
);

/// Collects the assertions recorded by an eval's `test(t)`.
///
/// Run-level assertions register a deferred spec; value/judge assertions register a pending
/// future. [`AssertionCollector::finalize`] resolves everything against the final result and
/// produces the ordered [`AssertionResult`] list the verdict reads.
///
/// eve's value/judge assertions start evaluating the instant they are recorded because a JS
/// promise is eager. Rust futures are lazy, so adam stores the future and drives every pending
/// assertion concurrently in `finalize`; the recorded outcomes are identical, only the moment
/// the work starts differs.
#[derive(Default)]
pub struct AssertionCollector {
    entries: Mutex<Vec<Entry>>,
    pending: Mutex<Vec<PendingValue>>,
}

impl fmt::Debug for AssertionCollector {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AssertionCollector")
            .field(
                "entries",
                &self.entries.lock().map(|e| e.len()).unwrap_or(0),
            )
            .finish_non_exhaustive()
    }
}

impl AssertionCollector {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    fn lock_entries(&self) -> std::sync::MutexGuard<'_, Vec<Entry>> {
        self.entries.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Whether the eval has already recorded an assertion.
    pub fn has_entries(&self) -> bool {
        !self.lock_entries().is_empty()
    }

    /// Register a deferred assertion against a run, turn, or session scope.
    pub fn record_scoped(
        self: &Arc<Self>,
        spec: RunAssertion,
        subject: SubjectSource,
    ) -> AssertionHandle {
        self.record_scoped_with(spec, subject, AssertionSeverity::Gate)
    }

    /// [`AssertionCollector::record_scoped`] with an explicit starting severity.
    pub fn record_scoped_with(
        self: &Arc<Self>,
        spec: RunAssertion,
        subject: SubjectSource,
        severity: AssertionSeverity,
    ) -> AssertionHandle {
        let mut entries = self.lock_entries();
        let index = entries.len();
        entries.push(Entry {
            base_name: spec.name.clone(),
            name: spec.name.clone(),
            severity,
            threshold: None,
            kind: EntryKind::Deferred { spec, subject },
            score: 0.0,
            message: None,
            metadata: None,
            failed: false,
        });
        drop(entries);
        AssertionHandle {
            collector: Arc::clone(self),
            index,
        }
    }

    /// Register a value/judge assertion, whose evaluation of the captured value is driven by
    /// [`AssertionCollector::finalize`].
    pub fn record_value(
        self: &Arc<Self>,
        name: impl Into<String>,
        severity: AssertionSeverity,
        threshold: Option<f64>,
        score: BoxFuture<'static, Result<AssertionEvaluation, String>>,
    ) -> AssertionHandle {
        let name = name.into();
        let mut entries = self.lock_entries();
        let index = entries.len();
        entries.push(Entry {
            base_name: name.clone(),
            name,
            severity,
            threshold,
            kind: EntryKind::Resolved,
            score: 0.0,
            message: None,
            metadata: None,
            failed: false,
        });
        drop(entries);
        self.pending
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push((index, score));
        AssertionHandle {
            collector: Arc::clone(self),
            index,
        }
    }

    /// Record an already-computed assertion outcome and return whether it passed.
    pub fn record_outcome(&self, name: impl Into<String>, outcome: AssertionEvaluation) -> bool {
        let name = name.into();
        let mut entries = self.lock_entries();
        entries.push(Entry {
            base_name: name.clone(),
            name,
            severity: AssertionSeverity::Gate,
            threshold: None,
            kind: EntryKind::Resolved,
            score: outcome.score,
            message: outcome.message,
            metadata: outcome.metadata,
            failed: false,
        });
        let entry = entries.last().expect("just pushed");
        compute_passed(entry.severity, entry.threshold, entry.score, entry.failed)
    }

    /// Record and await a required value assertion, returning whether it passed.
    pub async fn record_requirement(
        &self,
        name: impl Into<String>,
        threshold: Option<f64>,
        score: BoxFuture<'_, Result<AssertionEvaluation, String>>,
    ) -> bool {
        let name = name.into();
        let index = {
            let mut entries = self.lock_entries();
            let index = entries.len();
            entries.push(Entry {
                base_name: name.clone(),
                name,
                severity: AssertionSeverity::Gate,
                threshold,
                kind: EntryKind::Resolved,
                score: 0.0,
                message: None,
                metadata: None,
                failed: false,
            });
            index
        };
        let outcome = score.await;
        let mut entries = self.lock_entries();
        settle_entry(&mut entries[index], outcome);
        let entry = &entries[index];
        compute_passed(entry.severity, entry.threshold, entry.score, entry.failed)
    }

    pub(crate) fn set_severity(
        &self,
        index: usize,
        severity: AssertionSeverity,
        threshold: Option<f64>,
    ) {
        let mut entries = self.lock_entries();
        if let Some(entry) = entries.get_mut(index) {
            entry.severity = severity;
            entry.threshold = threshold;
        }
    }

    pub(crate) fn set_label(&self, index: usize, label: &str) {
        let mut entries = self.lock_entries();
        if let Some(entry) = entries.get_mut(index) {
            match format_assertion_name(&entry.base_name, label) {
                Ok(name) => entry.name = name,
                // eve throws on a blank label; a blank label here leaves the family name and
                // records the complaint where the assertion's own failure detail shows it.
                Err(message) => {
                    entry.message = Some(match entry.message.take() {
                        None => message,
                        Some(existing) => format!("{existing}\n{message}"),
                    });
                    entry.failed = true;
                    entry.severity = AssertionSeverity::Gate;
                    entry.threshold = None;
                }
            }
        }
    }

    /// Awaits every pending value/judge assertion, evaluates the deferred run-level assertions
    /// against `result`, and returns the recorded results in record order.
    pub async fn finalize(&self, result: &EvalTaskResult) -> Vec<AssertionResult> {
        self.finalize_within(result, &EvalSignal::never()).await
    }

    /// [`AssertionCollector::finalize`], with every pending value/judge assertion bounded by
    /// `deadline`.
    ///
    /// eve's judge promises run eagerly under the eval's `AbortSignal`, so they can never
    /// outlive it. adam drives them lazily here, so the runner passes the eval deadline (or, once
    /// that has fired, the cleanup deadline): an assertion still pending when it fires settles
    /// as a hard failure instead of holding the eval open.
    pub async fn finalize_within(
        &self,
        result: &EvalTaskResult,
        deadline: &EvalSignal,
    ) -> Vec<AssertionResult> {
        let pending = std::mem::take(&mut *self.pending.lock().unwrap_or_else(|e| e.into_inner()));
        let settled =
            futures::future::join_all(pending.into_iter().map(|(index, score)| async move {
                let outcome = run_until_aborted(score, deadline).await.unwrap_or_else(|| {
                    Err("The eval timed out before this assertion settled.".to_string())
                });
                (index, outcome)
            }))
            .await;
        for (index, outcome) in settled {
            let mut entries = self.lock_entries();
            if let Some(entry) = entries.get_mut(index) {
                settle_entry(entry, outcome);
            }
        }

        let final_subject = Arc::new(AssertionSubject::from_task_result(result));
        let mut results = Vec::new();
        // Evaluation is synchronous, so the deferred pass can run entirely under the lock.
        let mut entries = self.lock_entries();
        for entry in entries.iter_mut() {
            if let EntryKind::Deferred { spec, subject } = &entry.kind {
                let subject = match subject {
                    SubjectSource::Snapshot(snapshot) => Arc::clone(snapshot),
                    SubjectSource::Final => Arc::clone(&final_subject),
                };
                let outcome = (spec.evaluate)(&subject);
                entry.score = outcome.score;
                entry.message = outcome.message;
                entry.metadata = outcome.metadata;
            }
            results.push(AssertionResult {
                name: entry.name.clone(),
                score: entry.score,
                severity: entry.severity,
                threshold: entry.threshold,
                passed: compute_passed(entry.severity, entry.threshold, entry.score, entry.failed),
                message: entry.message.clone(),
                metadata: entry.metadata.clone(),
            });
        }
        results
    }
}

/// Whether an assertion meets its bar. A gate defaults to threshold 1; a soft assertion with no
/// threshold is tracked-only and always "passes". A hard failure never passes.
pub fn compute_passed(
    severity: AssertionSeverity,
    threshold: Option<f64>,
    score: f64,
    failed: bool,
) -> bool {
    if failed {
        return false;
    }
    let min = threshold.or(match severity {
        AssertionSeverity::Gate => Some(1.0),
        AssertionSeverity::Soft => None,
    });
    match min {
        None => true,
        Some(min) => score >= min,
    }
}

fn settle_entry(entry: &mut Entry, outcome: Result<AssertionEvaluation, String>) {
    match outcome {
        Ok(outcome) => {
            entry.score = outcome.score;
            entry.message = outcome.message;
            entry.metadata = outcome.metadata;
        }
        // A judge/value assertion that fails hard (e.g. a judge model error) is a failure,
        // surfaced as a failed gate rather than aborting the run.
        Err(message) => {
            entry.score = 0.0;
            entry.severity = AssertionSeverity::Gate;
            entry.threshold = None;
            entry.message = Some(message);
            entry.failed = true;
        }
    }
}

/// Helper used by the judge and `expect` bridges to build a pending value future.
pub fn pending_value(
    future: impl std::future::Future<Output = Result<AssertionEvaluation, String>> + Send + 'static,
) -> BoxFuture<'static, Result<AssertionEvaluation, String>> {
    Box::pin(future)
}

/// Helper used by artifacts and reporters to render an assertion's metadata as JSON.
pub fn metadata_value(metadata: &Option<adam_protocol::JsonObject>) -> JsonValue {
    match metadata {
        None => JsonValue::Null,
        Some(map) => JsonValue::Object(map.clone()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::EvalOutcome;

    fn subject() -> Arc<AssertionSubject> {
        Arc::new(AssertionSubject {
            derived: Default::default(),
            events: Vec::new(),
            output: JsonValue::Null,
            status: EvalOutcome::Completed,
        })
    }

    #[tokio::test]
    async fn finalizes_deferred_assertions_in_record_order() {
        let collector = AssertionCollector::new();
        collector.record_scoped(
            RunAssertion::new("first", |_| AssertionEvaluation::pass()),
            SubjectSource::Snapshot(subject()),
        );
        collector.record_scoped(
            RunAssertion::new("second", |_| AssertionEvaluation::fail("nope")),
            SubjectSource::Snapshot(subject()),
        );

        let results = collector.finalize(&EvalTaskResult::default()).await;
        assert_eq!(
            results.iter().map(|r| r.name.as_str()).collect::<Vec<_>>(),
            ["first", "second"]
        );
        assert!(results[0].passed);
        assert!(!results[1].passed);
        assert_eq!(results[1].message.as_deref(), Some("nope"));
    }

    #[tokio::test]
    async fn a_soft_assertion_without_a_threshold_is_tracked_only() {
        let collector = AssertionCollector::new();
        let handle = collector.record_scoped(
            RunAssertion::new("similarity", |_| AssertionEvaluation {
                score: 0.4,
                message: None,
                metadata: None,
            }),
            SubjectSource::Snapshot(subject()),
        );
        handle.soft(None);
        let results = collector.finalize(&EvalTaskResult::default()).await;
        assert!(results[0].passed);

        let collector = AssertionCollector::new();
        let handle = collector.record_scoped(
            RunAssertion::new("similarity", |_| AssertionEvaluation {
                score: 0.4,
                message: None,
                metadata: None,
            }),
            SubjectSource::Snapshot(subject()),
        );
        handle.at_least(0.8);
        let results = collector.finalize(&EvalTaskResult::default()).await;
        assert!(!results[0].passed);
        assert_eq!(results[0].threshold, Some(0.8));
    }

    #[tokio::test]
    async fn a_value_assertion_that_fails_hard_becomes_a_failed_gate() {
        let collector = AssertionCollector::new();
        collector.record_value(
            "judge.boolean",
            AssertionSeverity::Soft,
            None,
            pending_value(async { Err("judge model unavailable".to_string()) }),
        );
        let results = collector.finalize(&EvalTaskResult::default()).await;
        assert_eq!(results[0].severity, AssertionSeverity::Gate);
        assert!(!results[0].passed);
        assert_eq!(
            results[0].message.as_deref(),
            Some("judge model unavailable")
        );
    }

    #[tokio::test]
    async fn a_value_assertion_still_pending_at_the_deadline_fails_instead_of_hanging() {
        let collector = AssertionCollector::new();
        collector.record_value(
            "judge.boolean",
            AssertionSeverity::Gate,
            None,
            pending_value(std::future::pending()),
        );
        collector.record_value(
            "judge.score",
            AssertionSeverity::Gate,
            None,
            pending_value(async { Ok(AssertionEvaluation::pass()) }),
        );
        let deadline = EvalSignal::new();
        deadline.abort();
        let results = collector
            .finalize_within(&EvalTaskResult::default(), &deadline)
            .await;
        assert!(!results[0].passed);
        assert_eq!(
            results[0].message.as_deref(),
            Some("The eval timed out before this assertion settled.")
        );
        assert!(!results[1].passed, "an aborted deadline settles nothing");
    }

    #[tokio::test]
    async fn labels_rename_without_losing_the_family_name() {
        let collector = AssertionCollector::new();
        let handle = collector.record_scoped(
            RunAssertion::new("calledTool(x)", |_| AssertionEvaluation::pass()),
            SubjectSource::Snapshot(subject()),
        );
        handle.label("first");
        handle.label("second");
        let results = collector.finalize(&EvalTaskResult::default()).await;
        assert_eq!(results[0].name, "calledTool(x) [second]");
    }

    #[tokio::test]
    async fn record_outcome_reports_whether_it_passed() {
        let collector = AssertionCollector::new();
        assert!(collector.record_outcome("requireToolCall", AssertionEvaluation::pass()));
        assert!(!collector.record_outcome("requireToolCall", AssertionEvaluation::fail("no")));
        assert!(collector.has_entries());
    }

    #[tokio::test]
    async fn record_requirement_awaits_before_reporting() {
        let collector = AssertionCollector::new();
        let passed = collector
            .record_requirement(
                "includes(x)",
                None,
                Box::pin(async { Ok(AssertionEvaluation::pass()) }),
            )
            .await;
        assert!(passed);
    }
}
