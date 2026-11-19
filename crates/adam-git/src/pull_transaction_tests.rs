use super::*;
use std::process::Command;

fn python_case(name: &str) {
    let body = [include_str!("fetch_private_tests.py"), include_str!("pull_private_tests.py"),
        &format!("suite=unittest.TestSuite([PullPrivateTests({name:?})]); result=unittest.TextTestRunner(verbosity=2).run(suite); sys.exit(not result.wasSuccessful())")].join("\n");
    let result = Command::new("/usr/bin/python3")
        .args(["-I", "-c", &source(&body)])
        .output()
        .expect("pull source proof requires local Python and trusted Git");
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
}

#[test]
fn pull_grammar_preserves_exact_target_and_rejects_other_modes() {
    let argv = crate::parse_command(
        "git pull --ff-only https://github.com/acme/widgets.git refs/heads/topic/work",
    )
    .unwrap();
    let command = crate::git_pull_input::validate(&argv).unwrap();
    assert_eq!(command.argv, argv);
    assert_eq!(command.reference, "refs/heads/topic/work");
    assert_eq!(command.repository, "acme/widgets");
    for input in [
        "git pull origin main",
        "git pull https://github.com/acme/widgets.git refs/heads/main",
        "git pull --rebase https://github.com/acme/widgets.git refs/heads/main",
        "git pull --ff-only https://github.com/other/widgets.git refs/heads/main --autostash",
        "git pull --ff-only https://token@github.com/acme/widgets.git refs/heads/main",
        "git pull --ff-only https://github.com/acme/widgets.git refs/heads/main:refs/heads/other",
        "git pull --ff-only https://github.com/acme/widgets.git main",
    ] {
        assert!(
            crate::git_pull_input::validate(&crate::parse_command(input).unwrap()).is_err(),
            "{input}"
        );
    }
}

#[test]
fn pull_clean_fast_forward_changes_tree_index_ref_and_preserves_untracked() {
    python_case("test_clean_fast_forward_changes_tree_index_ref_and_preserves_untracked");
}

#[test]
fn pull_nested_success_preserves_root_and_sibling_identities() {
    python_case("test_nested_success_preserves_root_and_sibling_identities");
}

#[test]
fn pull_dirty_snapshot_refuses_without_source_effects() {
    python_case("test_dirty_snapshot_refuses_without_source_effects");
}

#[test]
fn pull_divergence_refuses_before_wal() {
    python_case("test_divergence_refuses_before_wal");
}

#[test]
fn pull_source_drift_refuses_without_partial_import() {
    python_case("test_source_drift_refuses_without_partial_import");
}

#[test]
fn pull_lost_rename_ack_repairs_forward_without_fetch() {
    python_case("test_lost_rename_ack_repairs_forward_without_fetch");
}

#[test]
fn pull_commit_reply_loss_preserves_known_new_state() {
    python_case("test_commit_reply_loss_preserves_known_new_state");
}

#[test]
fn pull_foreign_replacement_and_torn_wal_never_repeat_source_writes() {
    python_case("test_foreign_replacement_and_torn_wal_never_repeat_source_writes");
}

#[test]
fn pull_unconfirmed_preparation_is_unknown_not_adopted() {
    python_case("test_unconfirmed_preparation_is_unknown_not_adopted");
}

#[test]
fn pull_operation_binding_cannot_retarget_fetch_or_pull() {
    python_case("test_operation_binding_cannot_retarget_fetch_or_pull");
}

#[test]
fn pull_untracked_collision_refuses_without_source_writes() {
    python_case("test_untracked_collision_refuses_without_source_writes");
}

#[test]
fn pull_incoming_attributes_refuse_without_source_writes() {
    python_case("test_incoming_attributes_refuse_without_source_writes");
}

#[test]
fn pull_incoming_executable_refuses_without_source_writes() {
    python_case("test_incoming_executable_refuses_without_source_writes");
}

#[test]
fn pull_noop_preserves_index_and_ref_identity() {
    python_case("test_noop_preserves_index_and_ref_identity");
}

#[test]
fn pull_tracked_update_and_delete_keep_index_consistent() {
    python_case("test_tracked_update_and_delete_keep_index_consistent");
}

#[test]
fn pull_tracked_delete_keeps_index_consistent() {
    python_case("test_tracked_delete_keeps_index_consistent");
}

#[test]
fn pull_every_rename_reply_loss_reconciles_without_refetch() {
    python_case("test_every_rename_reply_loss_reconciles_without_refetch");
}

#[test]
fn pull_staged_and_hidden_index_state_refuse_without_source_writes() {
    python_case("test_staged_and_hidden_index_state_refuse_without_source_writes");
}
