//! Eve #3763: a connection or a policy that is gone after the process exit refuses the answer, and
//! the same call can be answered once it is back.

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
async fn a_missing_connection_refuses_the_answer_after_os_process_exit() {
    cells::check(Case::MissingConnection).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_missing_policy_refuses_the_answer_after_os_process_exit() {
    cells::check(Case::MissingPolicy).await;
}

#[test]
#[ignore = "called only by the owning parent with explicit private phase inputs"]
fn process_child() {
    let (root, phase) = process::child_inputs();
    cells::process_child(&root, &phase);
}
