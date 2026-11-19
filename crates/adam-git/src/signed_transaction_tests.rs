use super::*;
use std::process::Command;

fn python_case(name: &str) {
    let source = ["__name__='adam_signed_fixture'", crate::PRIVATE_GIT_COMMON, HELPER,
        include_str!("signed_private_tests.py"),
        &format!("suite=unittest.TestSuite([SignedPrivateTests({name:?})]); result=unittest.TextTestRunner(verbosity=2).run(suite); sys.exit(not result.wasSuccessful())")].join("\n");
    let result = Command::new("/usr/bin/python3")
        .args(["-I", "-c", &source])
        .output()
        .unwrap();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
}
#[test]
fn nested_signed_apply_preserves_root_sibling_index_and_private_cwd() {
    python_case("test_nested_signed_apply_changes_only_selected_ref_and_keeps_private_cwd");
}
#[test]
fn signed_dispatch_binds_selected_source_input_chain_and_once_only_publication() {
    python_case("test_signed_dispatch_rejects_retarget_input_chain_legacy_and_repeat");
}
#[test]
fn signed_ancestor_checkout_and_metadata_replacements_refuse_before_wal() {
    python_case("test_signed_replaced_ancestor_or_git_refuses_before_wal");
}
#[test]
fn signed_partial_ref_repair_preserves_foreign_replacement_and_original_owner() {
    python_case("test_signed_partial_ref_repair_is_exact_and_replacement_remains_unknown");
}
#[test]
fn signed_source_layout_and_old_unbound_stage_fail_closed() {
    python_case("test_signed_unsupported_source_and_old_stage_fail_closed");
}
