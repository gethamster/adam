//! Adapted from `internal/testing/app-harness.integration.test.ts` ("AppHarness").
//!
//! As of the current eve source, this file has exactly 2 cases, both testing the
//! per-session/per-tenant isolation of `createTestRuntime(...).run(async () => ...)`, which scopes
//! a fresh compiled-artifacts snapshot to the callback via `AsyncLocalStorage`: outside `run()`
//! `runtime.session.compiledArtifacts` is `null` and is populated only inside it, and two
//! `createTestRuntime()` calls can run concurrently with independent bundle caches.
//!
//! [`TestRuntime`] models this differently: the compiled bundle, the model resolver and the
//! subagent tier are process-wide in adam (as they are in a served deployment — see the crate
//! doc comment), so `TestRuntime::start` installs the compiled snapshot onto the process-default
//! runtime session directly and holds a process-wide lock for its lifetime rather than scoping
//! the snapshot to a task-local session. Both eve cases are therefore adapted, not ported:
//! "keeps compiled artifacts scoped to the test runtime session" (there is no unscoped/scoped
//! session pair to compare — `TestRuntime` has one process-wide snapshot for its whole lifetime)
//! and "isolates two concurrent test runtimes without cache crosstalk" (a second
//! `TestRuntime::start` call blocks on the first `TestRuntime`'s process lock until it is
//! dropped, so two test runtimes can never observably run at once).
//!
//! The test below, `runs_a_task_mode_turn_end_to_end_against_an_in_memory_test_runtime`, is a
//! general `TestRuntime` end-to-end smoke test kept for coverage. It is not a port of a current
//! eve case: eve's file previously had a matching "runs a task-mode turn end-to-end against an
//! in-memory test runtime" title, but that case has since been removed upstream and no title in
//! the current eve source matches it.

use adam_channel::adapter::ChannelAdapter;
use adam_channel::runtime::{RunInput, RunInputMessage};
use adam_protocol::{RunMode, UserContent};
use adam_test_runtime::{TestApp, TestRuntime};

#[tokio::test(flavor = "multi_thread")]
async fn runs_a_task_mode_turn_end_to_end_against_an_in_memory_test_runtime() {
    let runtime = TestRuntime::start(TestApp::named("pilot-agent")).await;
    let input = RunInput::new(
        ChannelAdapter::bare("http"),
        None,
        RunInputMessage {
            local_allowance: None,
            message: Some(UserContent::text("hello pilot harness")),
            ..Default::default()
        },
        RunMode::Task,
    );
    let session = runtime.create_session(input).await;
    let output = runtime.return_value(&session.session_id).await;
    assert!(
        output["output"]
            .as_str()
            .is_some_and(|text| text.contains("hello pilot harness")),
        "{output}"
    );
}
