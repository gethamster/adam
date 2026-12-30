//! Eve #3763: actual process exit must discard connection callbacks before SQLite resumption.
//! This is a test-only proposal; no custom harness resolver or registry hydration is installed.
//!
//! `approval_resource_process_cold_missing` and `approval_resource_process_cold_followthrough` run
//! more cases on the same fixture, each in a program of its own so that they run side by side.

#[path = "approval_resource_process_cold/cells.rs"]
mod cells;
#[path = "support/drive_limit.rs"]
mod drive_limit;
#[path = "approval_resource_process_cold/process.rs"]
mod process;
#[path = "approval_resource_process_cold/support.rs"]
mod support;

use support::Case;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_approval_reconstructs_origin_connections_after_os_process_exit() {
    cells::check(Case::Same).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_rejected_approval_can_be_answered_again_after_os_process_exit() {
    cells::check(Case::Rejected).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_replaced_connection_never_runs_the_original_call_after_os_process_exit() {
    cells::check(Case::ChangedInstance).await;
}

#[test]
#[ignore = "called only by the owning parent with explicit private phase inputs"]
fn process_child() {
    let (root, phase) = process::child_inputs();
    cells::process_child(&root, &phase);
}
