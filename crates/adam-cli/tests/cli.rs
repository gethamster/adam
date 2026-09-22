use std::process::Command;

fn adam() -> Command {
    Command::new(env!("CARGO_BIN_EXE_adam"))
}

#[test]
fn init_then_set_edits_the_scaffold() {
    let dir = tempfile::tempdir().unwrap();
    let target = dir.path().join("my-agent");
    let output = adam()
        .arg("init")
        .arg(&target)
        // adam is not on crates.io; point the scaffold's dependencies at this checkout so the
        // install step (`cargo fetch`) resolves.
        .arg("--adam-path")
        .arg(concat!(env!("CARGO_MANIFEST_DIR"), "/../.."))
        .arg("--model")
        .arg("anthropic/claude-sonnet-5")
        .arg("--reasoning")
        .arg("medium")
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let agent = std::fs::read_to_string(target.join("agent/agent.rs")).unwrap();
    assert_eq!(
        agent,
        "adam::agent! {\n    model: \"anthropic/claude-sonnet-5\",\n    reasoning: \"medium\",\n}\n"
    );
    for file in [
        "Cargo.toml",
        "build.rs",
        "src/main.rs",
        "agent/instructions.md",
        "AGENTS.md",
        ".gitignore",
    ] {
        assert!(target.join(file).exists(), "{file} missing");
    }
    assert!(
        std::fs::read_to_string(target.join("Cargo.toml"))
            .unwrap()
            .contains("[package.metadata.adam]")
    );

    let output = adam()
        .arg("--cwd")
        .arg(&target)
        .arg("set")
        .arg("--model")
        .arg("chatgpt/gpt-5.6")
        .arg("--reasoning")
        .arg("provider-default")
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        stdout
            .contains("Model settings updated: model chatgpt/gpt-5.6, reasoning provider default.")
    );
    let agent = std::fs::read_to_string(target.join("agent/agent.rs")).unwrap();
    assert_eq!(
        agent,
        "adam::agent! {\n    model: adam::models::chatgpt(\"gpt-5.6\"),\n}\n"
    );

    let output = adam()
        .arg("--cwd")
        .arg(&target)
        .arg("set")
        .arg("--model")
        .arg("bare")
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("isn't a provider/model id"));

    // Re-running init refuses to clobber the agent.
    let output = adam().arg("init").arg(&target).output().unwrap();
    assert!(!output.status.success());
}

#[test]
fn init_adds_agent_to_existing_project() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("Cargo.toml"),
        "[package]\nname = \"host\"\nversion = \"0.1.0\"\n",
    )
    .unwrap();
    let output = adam().arg("init").arg(dir.path()).output().unwrap();
    assert!(output.status.success());
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("Updated existing project:"));
    assert!(dir.path().join("agent/agent.rs").exists());
    assert!(dir.path().join("build.rs").exists());
    assert!(!dir.path().join("src/main.rs").exists());
}
