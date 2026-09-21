//! Snapshot-tests `--help` for every command (`cargo test -p adam-cli`; review new/changed
//! snapshots with `cargo insta review` after running with `INSTA_UPDATE=always`).
//!
//! One process spawn per command is the cost of testing the *actual* rendered help text (wrapping,
//! flag ordering, `after_help` notes) rather than re-deriving it from the clap definitions.

use std::process::Command;

fn help_for(args: &[&str]) -> String {
    let mut command = Command::new(env!("CARGO_BIN_EXE_adam"));
    command
        .args(args)
        .arg("--help")
        .env_remove("COLUMNS")
        .env_remove("LINES");
    let output = command.output().expect("adam --help runs");
    assert!(
        output.status.success(),
        "{} --help exited with {}: {}",
        args.join(" "),
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8_lossy(&output.stdout).into_owned()
}

macro_rules! help_snapshot_test {
    ($test_name:ident, [$($arg:expr),* $(,)?]) => {
        #[test]
        fn $test_name() {
            insta::assert_snapshot!(stringify!($test_name), help_for(&[$($arg),*]));
        }
    };
}

help_snapshot_test!(help_root, []);
help_snapshot_test!(help_init, ["init"]);
help_snapshot_test!(help_dev, ["dev"]);
help_snapshot_test!(help_build, ["build"]);
help_snapshot_test!(help_deploy, ["deploy"]);
help_snapshot_test!(help_link, ["link"]);
help_snapshot_test!(help_eval, ["eval"]);
help_snapshot_test!(help_acp, ["acp"]);
help_snapshot_test!(help_logs, ["logs"]);
help_snapshot_test!(help_logs_ls, ["logs", "ls"]);
help_snapshot_test!(help_traces, ["traces"]);
help_snapshot_test!(help_traces_ls, ["traces", "ls"]);
help_snapshot_test!(help_info, ["info"]);
help_snapshot_test!(help_set, ["set"]);
help_snapshot_test!(help_start, ["start"]);
help_snapshot_test!(help_channels, ["channels"]);
help_snapshot_test!(help_channels_list, ["channels", "list"]);
help_snapshot_test!(help_extension, ["extension"]);
help_snapshot_test!(help_extension_init, ["extension", "init"]);
help_snapshot_test!(help_extension_build, ["extension", "build"]);
help_snapshot_test!(help_add, ["add"]);
help_snapshot_test!(help_registry, ["registry"]);
help_snapshot_test!(help_registry_add_mapping, ["registry", "add-mapping"]);
help_snapshot_test!(help_registry_list, ["registry", "list"]);
help_snapshot_test!(help_registry_search, ["registry", "search"]);
help_snapshot_test!(help_registry_show, ["registry", "show"]);
help_snapshot_test!(help_integration, ["integration"]);
help_snapshot_test!(help_integration_setup, ["integration", "setup"]);
help_snapshot_test!(help_integration_list, ["integration", "list"]);
help_snapshot_test!(help_invoke, ["invoke"]);
help_snapshot_test!(help_telemetry, ["telemetry"]);
help_snapshot_test!(help_telemetry_status, ["telemetry", "status"]);
help_snapshot_test!(help_telemetry_enable, ["telemetry", "enable"]);
help_snapshot_test!(help_telemetry_disable, ["telemetry", "disable"]);
help_snapshot_test!(help_telemetry_flush, ["telemetry", "flush"]);
