//! Real linked servers, not a fake health responder. Run only after the native owner prepares
//! matching test-owned binaries/roots; no build or bootstrap happens inside this fixture.
//!
//! Required: ADAM_EVAL_STATE_APP_ROOT + ADAM_EVAL_STATE_BINARY for a current
//! `agent-basic-runtime-agent`, and ADAM_EVAL_STATE_WORKSPACE_ROOT +
//! ADAM_EVAL_STATE_WORKSPACE_BINARY for a linked two-member `research`/`support` workspace.
//! The workspace members use mock names `eval-state-research`/`eval-state-support`.
//! Each app root must be owned by this native test task and have no preexisting default journal.
//! The current binary's absolute linked source paths must match the supplied roots. A copied
//! authored tree with a binary linked elsewhere is not a supported preparation shortcut.
//!
//! Native preparation uses the existing shared target once; source authoring does not execute it.
#![cfg(unix)]
#![allow(clippy::disallowed_methods)]

#[path = "eval_runtime_state_isolation/fixture.rs"]
mod fixture;
#[path = "eval_runtime_state_isolation/journeys.rs"]
mod journeys;

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires native-owner prepared real linked standalone and two-member workspace binaries"]
async fn real_eval_servers_isolate_owned_state_from_dev_and_each_other() {
    if std::env::var_os(fixture::ABANDONED_RUNNER_ENV).is_some() {
        fixture::abandoned_runner().await;
        return;
    }
    let fixture = fixture::Fixture::prepared();
    journeys::coexist_with_dev(&fixture).await;
    eprintln!("CASE_COMPLETED real dev plus two owned evals and generation replacement");
    journeys::workspace(&fixture).await;
    eprintln!("CASE_COMPLETED real workspace per-member isolation");
    journeys::startup_and_abandoned(&fixture).await;
    eprintln!("CASE_COMPLETED owned startup/shutdown/Drop and abandoned runner controls");
}
