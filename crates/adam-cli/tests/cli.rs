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
    // eve's `kind: "existing"` path (`addAgentToProject` + `reportExistingProjectChanges` +
    // install, no git init).
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("Cargo.toml"),
        "[package]\nname = \"host\"\nversion = \"0.1.0\"\nedition = \"2024\"\n",
    )
    .unwrap();
    std::fs::create_dir_all(dir.path().join("src")).unwrap();
    std::fs::write(dir.path().join("src/main.rs"), "fn main() {}\n").unwrap();
    let output = adam()
        .arg("init")
        .arg(dir.path())
        // adam is not on crates.io; the install step (`cargo fetch`) needs path dependencies.
        .arg("--adam-path")
        .arg(concat!(env!("CARGO_MANIFEST_DIR"), "/../.."))
        .arg("--model")
        .arg("anthropic/claude-sonnet-5")
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("Updated existing project:"), "{stdout}");
    assert!(stdout.contains("  Created agent/agent.rs"), "{stdout}");
    assert!(stdout.contains("  Created build.rs"), "{stdout}");
    assert!(
        stdout.contains(
            "  Added dependencies: adam, adam-build, anyhow, schemars, serde, serde_json"
        ),
        "{stdout}"
    );
    assert!(
        stdout.contains("  Next: Start the agent binary with `adam::main!();`."),
        "{stdout}"
    );
    assert!(stdout.contains("Added an adam agent to"), "{stdout}");

    assert_eq!(
        std::fs::read_to_string(dir.path().join("agent/agent.rs")).unwrap(),
        "adam::agent! {\n    model: \"anthropic/claude-sonnet-5\",\n}\n"
    );
    assert!(dir.path().join("agent/instructions.md").exists());
    assert_eq!(
        std::fs::read_to_string(dir.path().join("build.rs")).unwrap(),
        "fn main() {\n    adam_build::agent();\n}\n"
    );
    // The host's own binary is left alone, and an existing project gets no git init.
    assert_eq!(
        std::fs::read_to_string(dir.path().join("src/main.rs")).unwrap(),
        "fn main() {}\n"
    );
    assert!(!dir.path().join(".git").exists());
    let manifest: toml::Value =
        toml::from_str(&std::fs::read_to_string(dir.path().join("Cargo.toml")).unwrap()).unwrap();
    assert!(
        manifest["dependencies"]["adam"]["path"]
            .as_str()
            .unwrap()
            .ends_with("crates/adam")
    );
    assert!(
        manifest["build-dependencies"]["adam-build"]["path"]
            .as_str()
            .unwrap()
            .ends_with("crates/adam-build")
    );
    // `cargo fetch` resolved the merged manifest.
    assert!(dir.path().join("Cargo.lock").exists());

    // Adding again refuses (eve: the agent files already exist) and changes nothing.
    let output = adam()
        .arg("init")
        .arg(dir.path())
        .arg("--adam-path")
        .arg(concat!(env!("CARGO_MANIFEST_DIR"), "/../.."))
        .output()
        .unwrap();
    assert!(!output.status.success());
}
