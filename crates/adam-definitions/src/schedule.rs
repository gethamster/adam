//! Schedules (`shared/schedule-definition.ts`, `public/definitions/schedule.ts`).

use std::sync::Arc;

use adam_protocol::{RunMode, SessionAuthContext, TaskDeliveryPolicy, TurnPolicy, UserContent};
use serde::{Deserialize, Serialize};

use crate::channel::ChannelExport;
use crate::{BoxError, BoxFuture};

/// Production replicas may suppress authored schedules without changing their build.
pub const SCHEDULES_DISABLED_ENV: &str = "ADAM_SCHEDULES_DISABLED";

/// Eve #5056 accepts exactly `1` or case-insensitive `true`; other values leave schedules on.
pub fn schedules_disabled_value(value: Option<&str>) -> bool {
    value.is_some_and(|value| value == "1" || value.eq_ignore_ascii_case("true"))
}

/// Options for a proactive `to(channel, target).send(message, options)`.
#[derive(Default)]
pub struct ProactiveSendOptions {
    /// Stable send key; dynamic occurrences derive a key when this is omitted.
    pub idempotency_key: Option<String>,
    pub auth: Option<SessionAuthContext>,
    pub initiator_auth: Option<SessionAuthContext>,
    pub context: Option<Vec<String>>,
    pub mode: Option<RunMode>,
    pub output_schema: Option<serde_json::Map<String, serde_json::Value>>,
    pub title: Option<String>,
    pub turn_policy: Option<TurnPolicy>,
    /// Updates the session policy; omission preserves it. Schedule-created sessions default to
    /// `cohort`.
    pub task_delivery_policy: Option<TaskDeliveryPolicy>,
    /// Initial channel state, required when the target channel declares state.
    pub state: Option<serde_json::Value>,
}

/// Handle to a session started by a proactive send.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProactiveSessionHandle {
    pub session_id: String,
}

/// A proactive target on another channel.
pub trait ProactiveTarget: Send + Sync {
    fn send(
        &self,
        message: UserContent,
        options: ProactiveSendOptions,
    ) -> BoxFuture<'_, Result<ProactiveSessionHandle, BoxError>>;
}

/// Arguments passed to a schedule's `run` handler.
pub trait ScheduleHandlerArgs: Send + Sync {
    /// Selects a proactive target on another channel.
    fn to(
        &self,
        channel: &dyn ChannelExport,
        target: serde_json::Value,
    ) -> Box<dyn ProactiveTarget>;
    /// Extends the cron task's lifetime past handler return.
    fn wait_until(&self, task: BoxFuture<'static, ()>);
    /// Pre-built APP auth context for schedules that run on behalf of the agent itself.
    fn app_auth(&self) -> SessionAuthContext;
}

pub type ScheduleRunFn = Arc<
    dyn Fn(Box<dyn ScheduleHandlerArgs>) -> BoxFuture<'static, Result<(), BoxError>> + Send + Sync,
>;

/// Body of a schedule: a fire-and-forget prompt or a full handler.
#[derive(Clone)]
pub enum ScheduleBody {
    Markdown(String),
    Run(ScheduleRunFn),
}

impl std::fmt::Debug for ScheduleBody {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ScheduleBody::Markdown(m) => f.debug_tuple("Markdown").field(m).finish(),
            ScheduleBody::Run(_) => f.write_str("Run(<fn>)"),
        }
    }
}

/// Public definition for a schedule: a required 5-field `cron` plus exactly one body.
#[derive(Clone, Debug)]
pub struct ScheduleDefinition {
    pub cron: String,
    pub body: ScheduleBody,
}

impl ScheduleDefinition {
    pub fn markdown(cron: impl Into<String>, markdown: impl Into<String>) -> Self {
        Self {
            cron: cron.into(),
            body: ScheduleBody::Markdown(markdown.into()),
        }
    }
    pub fn run(cron: impl Into<String>, run: ScheduleRunFn) -> Self {
        Self {
            cron: cron.into(),
            body: ScheduleBody::Run(run),
        }
    }
    pub fn has_run(&self) -> bool {
        matches!(self.body, ScheduleBody::Run(_))
    }
}

/// Markdown-lowered schedule definition (the `.md` form), as stored in the discovery manifest.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MarkdownScheduleDefinition {
    pub cron: String,
    pub markdown: String,
}

#[cfg(test)]
mod schedule_tests {
    use super::schedules_disabled_value;

    #[test]
    fn only_one_and_true_disable_schedules() {
        for value in ["1", "true", "TRUE", "TrUe"] {
            assert!(schedules_disabled_value(Some(value)), "{value}");
        }
        for value in ["", "0", "false", "yes", " true", "true ", "2"] {
            assert!(!schedules_disabled_value(Some(value)), "{value}");
        }
        assert!(!schedules_disabled_value(None));
    }
}
