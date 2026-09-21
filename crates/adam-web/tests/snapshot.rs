//! insta snapshot of the static HTML shell `index.html` serves before the wasm bundle boots
//! (`app::main` removes `#loading` and mounts the reactive `AgentChat` tree in its place — see
//! that function's doc comment). This is the "rendered initial HTML shell" a native test can
//! check without a wasm32 target or a browser: the page as it exists prior to any Leptos
//! reactivity running at all.

#[test]
fn initial_html_shell_snapshot() {
    let shell = std::fs::read_to_string(concat!(env!("CARGO_MANIFEST_DIR"), "/index.html"))
        .expect("index.html must exist next to Cargo.toml");
    insta::assert_snapshot!(shell);
}
