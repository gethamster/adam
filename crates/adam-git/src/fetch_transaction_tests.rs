use super::*;
use std::process::Command;

fn python_case(name: &str) {
    let source=["__name__ = 'adam_fetch_fixture'",crate::PRIVATE_GIT_COMMON,HELPER,include_str!("fetch_private_tests.py"),
        &format!("suite=unittest.TestSuite([FetchPrivateTests({name:?})]); result=unittest.TextTestRunner(verbosity=2).run(suite); sys.exit(not result.wasSuccessful())")].join("\n");
    let result = Command::new("/usr/bin/python3")
        .args(["-I", "-c", &source])
        .output()
        .expect("the fetch source proof requires local Python and Git");
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
}
#[test]
fn fetch_graph_import_preserves_branch_index_and_worktree() {
    python_case("test_complete_graph_import_preserves_source_and_updates_only_fetch_head");
}
#[test]
fn fetch_wal_repairs_uncertain_rename_without_refetch() {
    python_case("test_each_uncertain_rename_repairs_original_exact_bytes_and_never_refetches");
}
#[test]
fn fetch_wal_repairs_partial_object_and_absent_fetch_head() {
    python_case("test_absent_fetch_head_and_partial_owned_object_writes_repair");
}
#[test]
fn fetch_source_drift_refuses_before_write() {
    python_case("test_drift_refuses_before_wal_or_source_write");
}
#[test]
fn fetch_unknown_repair_preserves_foreign_bytes() {
    python_case("test_unknown_repair_preserves_pause_required_state_and_foreign_bytes");
}
#[test]
fn fetch_graph_and_traversal_bounds_precede_import() {
    python_case("test_object_and_traversal_limits_fail_before_source_mutation");
}
#[test]
fn fetch_private_bound_and_corruption_precede_import() {
    python_case("test_private_size_and_compressed_corruption_are_refused");
}
#[test]
fn fetch_same_call_cannot_repeat_or_change_target() {
    python_case("test_same_call_requested_fence_survives_a_new_private_root_and_changed_target");
}
#[test]
fn fetch_torn_journal_retains_unknown_outcome() {
    python_case("test_torn_wal_never_assumes_no_effect");
}

#[test]
fn fetch_missing_parent_and_unsafe_tree_never_enter_source() {
    python_case("test_missing_parent_and_unsafe_tree_are_rejected_before_import");
}
