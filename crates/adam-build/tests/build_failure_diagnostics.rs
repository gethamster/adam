//! "prints discovery diagnostics to stderr when build fails" from eve's
//! `test/scenarios/bin-build-output.scenario.test.ts` (the other cases are in
//! `adam-cli/tests/bin_build_output_scenario.rs`).
//!
//! In adam, discovery runs in the agent crate's build script: [`adam_build::agent`] panics with the
//! discovery report, which cargo prints on stderr and `adam build` passes through. This checks the
//! report the build script fails with for an agent missing its instructions: eve's wording, the
//! source path, and no durable diagnostics-artifact pointer.

use adam_build::{BuildOptions, agent_with};

#[test]
fn prints_discovery_diagnostics_to_stderr_when_build_fails() {
    let root = std::env::temp_dir().join(format!(
        "adam-build-failure-diagnostics-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(root.join("agent")).unwrap();
    std::fs::write(
        root.join("Cargo.toml"),
        "[package]\nname = \"weather\"\nversion = \"0.1.0\"\nedition = \"2024\"\n\n[package.metadata.adam]\n",
    )
    .unwrap();
    std::fs::write(root.join("agent/agent.rs"), "").unwrap();
    let root = root.canonicalize().unwrap();

    let error = agent_with(BuildOptions {
        manifest_dir: Some(root.clone()),
        out_dir: Some(root.clone()),
        quiet: true,
        ..Default::default()
    })
    .expect_err("discovery fails without instructions")
    .to_string();
    let _ = std::fs::remove_dir_all(&root);

    assert!(
        error.contains("Discovery failed with 1 error(s) and 0 warning(s)."),
        "{error}"
    );
    assert!(!error.contains("Diagnostics artifact:"), "{error}");
    assert!(error.contains("Discovery diagnostics:"), "{error}");
    assert!(
        error.contains("Expected authored instructions at \"instructions.md\""),
        "{error}"
    );
    assert!(error.contains("or \"instructions/\" directory."), "{error}");
    assert!(
        error.contains(&format!("source: {}", root.join("agent").display())),
        "{error}"
    );
}
