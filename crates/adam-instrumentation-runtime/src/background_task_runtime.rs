//! Background-task instrumentation bound to one session
//! (`instrumentation/background-task-runtime.ts`).
//!
//! The settlement publisher lives on [`crate::runtime::ExecutionInstrumentation`] (it needs the
//! bound hooks); this module owns the call-id -> task-id correlation the settlement later reads
//! back, recorded inside the session's own ambient context scope.

use adam_context::SharedContext;
use adam_context::container::scoped;
use adam_instrumentation::state::remember_instrumentation_background_task_for_call;

/// Remembers which background task each admitted call produced
/// (`rememberInstrumentationBackgroundTaskForCall`), inside the session's context scope.
///
/// `tasks` is `(call_id, task_id)`; a task with no originating call id is skipped, matching eve's
/// `if (task.callId === undefined) continue`.
pub fn remember_background_tasks(
    ctx: &SharedContext,
    session_id: &str,
    tasks: &[(Option<String>, String)],
) {
    let run = async {
        for (call_id, task_id) in tasks {
            let Some(call_id) = call_id else { continue };
            remember_instrumentation_background_task_for_call(session_id, call_id, task_id);
        }
    };
    // `scoped` only wraps the ambient-context stack; the body never awaits anything real, so
    // driving it to completion here is not a blocking call.
    futures::executor::block_on(scoped(ctx.clone(), run));
}

#[cfg(test)]
mod tests {
    use super::*;
    use adam_context::container::{ContextContainer, share};
    use adam_instrumentation::state::take_instrumentation_action_scope_for_task;

    #[test]
    fn a_task_without_a_call_id_is_skipped() {
        let ctx = share(ContextContainer::new());
        remember_background_tasks(
            &ctx,
            "session-without-calls",
            &[(None, "task_unattached".to_string())],
        );
        assert!(take_instrumentation_action_scope_for_task("task_unattached").is_none());
    }
}
