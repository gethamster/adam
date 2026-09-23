//! Port of eve's `internal/testing/mocks/mocks.test.ts` (`mockTool`, `mockSandbox`).
//!
//! Adapted: "rejects producer metadata outside the input response contract" (`mockChannelContext`)
//! — adam's `ChannelSource::respond` takes typed `InputResponse`s (`deny_unknown_fields`), so a
//! response carrying a channel-local `kind` cannot reach a channel source at all; the wire-level
//! rejection is ported as "rejects channel-local metadata" in `adam-protocol/src/input.rs`.

use std::sync::Arc;

use adam_definitions::sandbox::{
    SandboxCommandResult, SandboxReadTextFileOptions, SandboxRunOptions, SandboxSession,
};
use adam_definitions::tool::{ToolExecuteFn, ToolOutcome};
use serde_json::json;

use super::*;

fn read(path: &str) -> SandboxReadTextFileOptions {
    SandboxReadTextFileOptions {
        path: path.into(),
        ..Default::default()
    }
}

fn result(exit_code: i32, stdout: &str, stderr: &str) -> SandboxCommandResult {
    SandboxCommandResult {
        exit_code,
        stdout: stdout.into(),
        stderr: stderr.into(),
    }
}

fn tool(name: &str) -> MockToolInput {
    MockToolInput {
        name: name.into(),
        ..Default::default()
    }
}

/// eve: "assigns deterministic defaults from the tool name".
#[test]
fn assigns_deterministic_defaults_from_the_tool_name() {
    let execute: ToolExecuteFn =
        Arc::new(|_input, _ctx| Box::pin(async { Ok(ToolOutcome::from(json!(42))) }));
    let tool = mock_tool(MockToolInput {
        execute: Some(execute),
        ..tool("get_weather")
    });
    assert_eq!(tool.name, "get_weather");
    assert_eq!(tool.compiled.logical_path, "tools/get_weather.ts");
    assert_eq!(tool.compiled.source_id, "tools/get_weather.ts");
    assert_eq!(tool.source.logical_path, "tools/get_weather.ts");
    assert_eq!(tool.description, "get_weather mock tool.");
    assert_eq!(tool.input_schema(), None);
    assert_eq!(
        serde_json::to_value(&tool.source).unwrap()["sourceKind"],
        json!("module")
    );
}

/// eve: "omits execute when the descriptor does not define one".
#[test]
fn omits_execute_when_the_descriptor_does_not_define_one() {
    let tool = mock_tool(tool("get_weather"));
    assert!(tool.definition.is_none());
    assert!(!tool.compiled.has_execute);
}

/// eve: "sanitizes characters that are not valid in a logical path".
#[test]
fn sanitizes_characters_that_are_not_valid_in_a_logical_path() {
    assert_eq!(
        mock_tool(tool("weird name!")).compiled.logical_path,
        "tools/weird-name-.ts"
    );
}

/// eve: "honours explicit logical path overrides".
#[test]
fn honours_explicit_logical_path_overrides() {
    let tool = mock_tool(MockToolInput {
        logical_path: Some("custom/tools/hello.ts".into()),
        ..tool("hello")
    });
    assert_eq!(tool.compiled.logical_path, "custom/tools/hello.ts");
    assert_eq!(tool.compiled.source_id, "custom/tools/hello.ts");
}

/// eve: "seeds initial files anchored under /workspace".
#[tokio::test]
async fn seeds_initial_files_anchored_under_workspace() {
    let sandbox = mock_sandbox(MockSandboxInput {
        initial_files: [
            ("note.txt".to_string(), "seeded".to_string()),
            (
                "/workspace/absolute.txt".to_string(),
                "absolute".to_string(),
            ),
        ]
        .into(),
        ..Default::default()
    });
    let files = sandbox.files();
    assert_eq!(files["/workspace/note.txt"], "seeded");
    assert_eq!(files["/workspace/absolute.txt"], "absolute");
    assert_eq!(
        sandbox
            .session
            .read_text_file(read("note.txt"))
            .await
            .unwrap()
            .as_deref(),
        Some("seeded")
    );
}

/// eve: "records command invocations in order".
#[tokio::test]
async fn records_command_invocations_in_order() {
    let sandbox = mock_sandbox(MockSandboxInput::default());
    sandbox
        .session
        .run(SandboxRunOptions::shell("echo first"))
        .await
        .unwrap();
    sandbox
        .session
        .run(SandboxRunOptions::shell("echo second"))
        .await
        .unwrap();
    assert_eq!(sandbox.command_log(), ["echo first", "echo second"]);
}

/// eve: "prefers the commands map over the run fallback".
#[tokio::test]
async fn prefers_the_commands_map_over_the_run_fallback() {
    let fallback: MockRunFn = Arc::new(|_| Box::pin(async { Ok(result(9, "", "fallback")) }));
    let sandbox = mock_sandbox(MockSandboxInput {
        commands: [("ls -1".to_string(), result(0, "README.md\n", ""))].into(),
        run: Some(fallback),
        ..Default::default()
    });
    let matched = sandbox
        .session
        .run(SandboxRunOptions::shell("ls -1"))
        .await
        .unwrap();
    let fallback = sandbox
        .session
        .run(SandboxRunOptions::shell("cat README.md"))
        .await
        .unwrap();
    assert_eq!(matched.stdout, "README.md\n");
    assert_eq!(fallback.stderr, "fallback");
}

/// eve: "writes UTF-8 payloads and reads them back through the session".
#[tokio::test]
async fn writes_utf_8_payloads_and_reads_them_back_through_the_session() {
    let sandbox = mock_sandbox(MockSandboxInput::default());
    sandbox
        .session
        .write_text_file("note.txt", "hello".into())
        .await
        .unwrap();
    assert_eq!(
        sandbox
            .session
            .read_text_file(read("note.txt"))
            .await
            .unwrap()
            .as_deref(),
        Some("hello")
    );
}

/// eve: "supports line-range reads on stored files".
#[tokio::test]
async fn supports_line_range_reads_on_stored_files() {
    let sandbox = mock_sandbox(MockSandboxInput {
        initial_files: [(
            "multiline.txt".to_string(),
            "one\ntwo\nthree\nfour".to_string(),
        )]
        .into(),
        ..Default::default()
    });
    let text = sandbox
        .session
        .read_text_file(SandboxReadTextFileOptions {
            path: "multiline.txt".into(),
            start_line: Some(2),
            end_line: Some(3),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(text.as_deref(), Some("two\nthree"));
}

/// eve: "returns null for missing files".
#[tokio::test]
async fn returns_null_for_missing_files() {
    let sandbox = mock_sandbox(MockSandboxInput::default());
    assert_eq!(
        sandbox
            .session
            .read_text_file(read("missing.txt"))
            .await
            .unwrap(),
        None
    );
}

/// eve: "resolves relative paths against /workspace and preserves absolute paths".
#[test]
fn resolves_relative_paths_against_workspace_and_preserves_absolute_paths() {
    let sandbox = mock_sandbox(MockSandboxInput::default());
    assert_eq!(
        sandbox.session.resolve_path("a/b.txt"),
        "/workspace/a/b.txt"
    );
    assert_eq!(sandbox.session.resolve_path("/tmp/x"), "/tmp/x");
}
