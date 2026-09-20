//! Binds the shared assertion vocabulary to one aggregate, session, or turn scope
//! (`evals/assertions/scoped.ts`).
//!
//! eve mixes the vocabulary into each scope with `Object.assign`. Rust has no dynamic mixins,
//! so the vocabulary is a trait with default methods over one abstract recorder; every scope
//! implements just that recorder. `create_scoped_assertions` becomes [`EvalAssertions`] and
//! `create_output_assertions` becomes [`EvalOutputAssertions`].

use std::sync::Arc;

use adam_protocol::JsonValue;
use adam_protocol::message::StreamEvent;
use regex::Regex;

use crate::assertions::collector::{AssertionCollector, RunAssertion, SubjectSource};
use crate::assertions::run;
use crate::assertions::run::AssertionSubject;
use crate::expect::OutputSchema;
use crate::r#match::{
    EventMatch, SkillLoadMatchOptions, SubagentCallMatchOptions, ToolCallMatchOptions,
};
use crate::types::AssertionHandle;

/// One scope's recorder: the collector plus the subject its assertions evaluate against.
#[derive(Clone)]
pub struct ScopedRecorder {
    collector: Arc<AssertionCollector>,
    subject: SubjectSource,
}

impl ScopedRecorder {
    /// eve's `timing: "final"`: the subject is the completed task result.
    pub fn final_scope(collector: Arc<AssertionCollector>) -> Self {
        Self {
            collector,
            subject: SubjectSource::Final,
        }
    }

    /// eve's `timing: "snapshot"`: the subject was captured when the scope was built.
    pub fn snapshot(collector: Arc<AssertionCollector>, subject: AssertionSubject) -> Self {
        Self {
            collector,
            subject: SubjectSource::Snapshot(Arc::new(subject)),
        }
    }

    pub fn collector(&self) -> &Arc<AssertionCollector> {
        &self.collector
    }

    pub fn record(&self, spec: RunAssertion) -> AssertionHandle {
        self.collector.record_scoped(spec, self.subject.clone())
    }
}

/// Recorded assertions shared by the aggregate, session, and turn scopes (`EveEvalAssertions`).
pub trait EvalAssertions {
    /// The scope these assertions record against.
    fn assertion_recorder(&self) -> ScopedRecorder;

    fn succeeded(&self) -> AssertionHandle {
        self.assertion_recorder().record(run::succeeded())
    }

    fn parked(&self) -> AssertionHandle {
        self.assertion_recorder().record(run::parked())
    }

    fn message_includes(&self, token: impl Into<String>) -> AssertionHandle {
        self.assertion_recorder()
            .record(run::message_includes(token))
    }

    /// `messageIncludes` with a regular expression instead of a substring.
    fn message_matches(&self, pattern: Regex) -> AssertionHandle {
        self.assertion_recorder()
            .record(run::message_matches(pattern))
    }

    fn called_tool(
        &self,
        name: impl Into<String>,
        options: ToolCallMatchOptions,
    ) -> AssertionHandle {
        self.assertion_recorder()
            .record(run::called_tool(name, options))
    }

    /// Sugar for `called_tool("load_skill", { input: { skill }, .. })`.
    fn loaded_skill(
        &self,
        skill: impl Into<String>,
        options: SkillLoadMatchOptions,
    ) -> AssertionHandle {
        self.assertion_recorder()
            .record(run::loaded_skill(skill, options))
    }

    fn not_called_tool(&self, name: impl Into<String>) -> AssertionHandle {
        self.assertion_recorder().record(run::not_called_tool(name))
    }

    /// Asserts that tool requests appeared in order, allowing unrelated requests between them.
    fn tool_order(&self, names: impl IntoIterator<Item = impl Into<String>>) -> AssertionHandle {
        let names = names.into_iter().map(Into::into).collect();
        self.assertion_recorder().record(run::tool_order(names))
    }

    fn used_no_tools(&self) -> AssertionHandle {
        self.assertion_recorder().record(run::used_no_tools())
    }

    fn max_tool_calls(&self, max: usize) -> AssertionHandle {
        self.assertion_recorder().record(run::max_tool_calls(max))
    }

    fn called_subagent(
        &self,
        name: impl Into<String>,
        options: SubagentCallMatchOptions,
    ) -> AssertionHandle {
        self.assertion_recorder()
            .record(run::called_subagent(name, options))
    }

    fn no_failed_actions(&self) -> AssertionHandle {
        self.assertion_recorder().record(run::no_failed_actions())
    }

    fn event(&self, matcher: EventMatch) -> AssertionHandle {
        self.assertion_recorder().record(run::typed_event(matcher))
    }

    fn not_event(&self, matcher: EventMatch) -> AssertionHandle {
        self.assertion_recorder().record(run::not_event(matcher))
    }

    fn event_order(&self, matchers: impl IntoIterator<Item = EventMatch>) -> AssertionHandle {
        self.assertion_recorder()
            .record(run::event_order(matchers.into_iter().collect()))
    }

    fn events_satisfy(
        &self,
        label: impl Into<String>,
        predicate: impl Fn(&[StreamEvent]) -> bool + Send + Sync + 'static,
    ) -> AssertionHandle {
        self.assertion_recorder()
            .record(run::events_satisfy(label, predicate))
    }
}

/// Assertions over the final output captured by one session or immutable turn
/// (`EveEvalOutputAssertions`).
pub trait EvalOutputAssertions: EvalAssertions {
    fn output_equals(&self, value: JsonValue) -> AssertionHandle {
        self.assertion_recorder().record(run::output_equals(value))
    }

    fn output_matches(&self, schema: Arc<dyn OutputSchema>) -> AssertionHandle {
        self.assertion_recorder()
            .record(run::output_matches(schema))
    }
}
