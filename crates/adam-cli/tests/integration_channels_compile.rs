//! Every channel module `adam integration setup <kind>` can scaffold compiles in a project
//! created by `adam init`.
//!
//! The setups themselves need vendor accounts, so this test writes each module through the same
//! renderer the setup calls (`adam_setup::integrations::scaffolded_channels`), enables the facade
//! channel feature the setup would (a no-op for the default-features `adam` dependency `adam init`
//! writes: modules name their channel as `adam::channels::<name>`), and runs `adam build`.
//! Ignored by default because it compiles the full adam crate graph; run it with
//! `cargo test -p adam-cli --test integration_channels_compile -- --ignored`.

use std::collections::BTreeSet;
use std::path::Path;
use std::process::Command;

use adam_setup::codegen::ensure_channel_feature;
use adam_setup::integrations::scaffolded_channels::scaffolded_channels;

const CHECKOUT: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../..");

#[test]
#[ignore = "compiles the full adam crate graph"]
fn every_scaffolded_channel_compiles_in_a_generated_project() {
    let dir = tempfile::tempdir().expect("tempdir");
    let target = dir.path().join("channels-agent");
    let init = Command::new(env!("CARGO_BIN_EXE_adam"))
        .arg("init")
        .arg(&target)
        .arg("--model")
        .arg("anthropic/claude-sonnet-5")
        .arg("-y")
        .env("ADAM_LOCAL_PATH", CHECKOUT)
        .output()
        .expect("run adam init");
    assert!(
        init.status.success(),
        "{}",
        String::from_utf8_lossy(&init.stderr)
    );

    let mut written = BTreeSet::new();
    for channel in scaffolded_channels().expect("renders") {
        // Two templates of one setup share a path; the second goes next to the first.
        let relative = if written.insert(channel.relative_path.to_string()) {
            channel.relative_path.to_string()
        } else {
            channel
                .relative_path
                .replace(".rs", &format!("-{}.rs", channel.variant))
        };
        let path = target.join(&relative);
        std::fs::create_dir_all(path.parent().expect("parent")).expect("mkdir");
        std::fs::write(&path, &channel.source).expect("write module");
        if let Some(feature) = channel.channel_feature {
            ensure_channel_feature(&target, feature).expect("enable the channel feature");
        }
    }

    let target_dir = std::env::var_os("CARGO_TARGET_DIR")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| Path::new(CHECKOUT).join("target"));
    let built = Command::new(env!("CARGO_BIN_EXE_adam"))
        .arg("--cwd")
        .arg(&target)
        .arg("build")
        .env("CARGO_TARGET_DIR", target_dir)
        .output()
        .expect("run adam build");
    assert!(
        built.status.success(),
        "adam build: {}{}",
        String::from_utf8_lossy(&built.stdout),
        String::from_utf8_lossy(&built.stderr)
    );
}
