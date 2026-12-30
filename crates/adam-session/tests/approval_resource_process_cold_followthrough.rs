//! Eve #3763: session-scoped and discovered connections, and a sign-in, across a process exit.

#[path = "support/drive_limit.rs"]
mod drive_limit;
#[path = "approval_resource_process_cold/process.rs"]
mod process;
#[path = "approval_resource_process_cold/support.rs"]
mod support;
#[path = "approval_resource_process_cold/whole_followthrough.rs"]
mod whole_followthrough;

#[test]
#[ignore = "called only by the owning parent with explicit private phase inputs"]
fn process_child() {
    let (root, phase) = process::child_inputs();
    whole_followthrough::process_child(&root, &phase);
}
