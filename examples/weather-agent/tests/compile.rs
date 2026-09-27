use std::path::Path;
use std::process::Command;

/// Replaces the framework version inside every `adam@<version>:compiled-manifest-vN` source
/// revision with `<version>`, so a workspace version bump does not invalidate the snapshot (the
/// manifest schema suffix is kept).
fn versionless_framework_revisions(text: &str) -> String {
    const PREFIX: &str = "adam@";
    const SUFFIX: &str = ":compiled-manifest-v";
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(start) = rest.find(PREFIX) {
        let after = &rest[start + PREFIX.len()..];
        match after.find(SUFFIX) {
            Some(end) if !after[..end].contains(['"', '\n']) => {
                out.push_str(&rest[..start]);
                out.push_str("adam@<version>");
                rest = &after[end..];
            }
            _ => {
                out.push_str(&rest[..start + PREFIX.len()]);
                rest = after;
            }
        }
    }
    out.push_str(rest);
    out
}

/// Runs the built agent binary's `adam-compile` and snapshots the compiled manifest.
#[test]
fn adam_compile_writes_artifacts() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let output = Command::new(env!("CARGO_BIN_EXE_weather-agent"))
        .arg("adam-compile")
        .arg(root)
        .output()
        .expect("run adam-compile");
    assert!(
        output.status.success(),
        "adam-compile failed:\n{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let manifest_path = root.join(".adam/compile/compiled-agent-manifest.json");
    let raw = std::fs::read_to_string(&manifest_path).expect("compiled manifest");
    let root_text = root.to_string_lossy().replace('\\', "/");
    let normalized = versionless_framework_revisions(&raw.replace(&root_text, "<app>"));
    let manifest: serde_json::Value = serde_json::from_str(&normalized).unwrap();
    assert_eq!(manifest["kind"], "eve-agent-compiled-manifest");
    insta::assert_snapshot!("compiled_manifest", normalized);
    assert!(
        root.join(".adam/discovery/agent-discovery-manifest.json")
            .exists()
    );
    assert!(root.join(".adam/compile/compile-metadata.json").exists());

    let info = Command::new(env!("CARGO_BIN_EXE_weather-agent"))
        .arg("adam-info")
        .output()
        .expect("run adam-info");
    let text = String::from_utf8_lossy(&info.stdout);
    assert!(text.contains("tools/get_weather.rs\ttool"));
    assert!(text.contains("subagents/researcher"));
}
