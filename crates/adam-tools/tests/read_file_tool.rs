//! 1:1 port of eve's `packages/eve/test/read-file-tool.test.ts` (`executeReadFileOnSandbox`).
//!
//! eve runs each case inside a context holding a fake `SandboxAccess` and an empty
//! `ReadFileStateKey`; here [`common::scope_with_sandbox`] builds the same scope around the
//! shared [`common::FakeSandbox`] (whose `readTextFile` serves an in-memory file map and whose
//! shell answers the `$HOME` probe), and the durable stamps are read back from that scope.
//! No case is adapted.

mod common;

use std::sync::Arc;

use adam_context::{SharedContext, scoped};
use adam_tools::file_state::{READ_FILE_STATE_KEY, ReadFileState};
use adam_tools::tools::{ReadFileInput, ReadFileResult, execute_read_file_on_sandbox};
use common::{FakeSandbox, scope_with_sandbox};

fn sandbox(files: &[(&str, &str)]) -> Arc<FakeSandbox> {
    files.iter().fold(
        FakeSandbox::new("test-read-file-sandbox"),
        |sandbox, (path, content)| sandbox.with_file(path, content),
    )
}

fn input(file_path: &str) -> ReadFileInput {
    ReadFileInput {
        file_path: file_path.into(),
        limit: None,
        offset: None,
    }
}

fn at_offset(file_path: &str, offset: u64) -> ReadFileInput {
    ReadFileInput {
        offset: Some(offset),
        ..input(file_path)
    }
}

fn limited(file_path: &str, limit: u64) -> ReadFileInput {
    ReadFileInput {
        limit: Some(limit),
        ..input(file_path)
    }
}

/// Runs a read inside a fresh scope and returns the result plus the scope (for its state).
async fn read_in(
    files: &[(&str, &str)],
    input: ReadFileInput,
) -> (Result<ReadFileResult, String>, SharedContext) {
    let sandbox = sandbox(files);
    let ctx = scope_with_sandbox(sandbox.clone());
    let result = scoped(ctx.clone(), async move {
        execute_read_file_on_sandbox(&*sandbox, &input)
            .await
            .map_err(|error| error.to_string())
    })
    .await;
    (result, ctx)
}

async fn read(files: &[(&str, &str)], input: ReadFileInput) -> ReadFileResult {
    read_in(files, input).await.0.expect("read succeeds")
}

async fn read_err(files: &[(&str, &str)], input: ReadFileInput) -> String {
    read_in(files, input).await.0.expect_err("read fails")
}

fn state(ctx: &SharedContext) -> ReadFileState {
    ctx.lock()
        .get_cloned(&READ_FILE_STATE_KEY)
        .unwrap_or_default()
}

// Basic read

#[tokio::test]
async fn reads_a_small_text_file_successfully() {
    let result = read(
        &[("/workspace/foo.ts", "hello\nworld\n")],
        input("/workspace/foo.ts"),
    )
    .await;
    assert_eq!(result.total_lines, 2);
    assert!(result.content.contains("1: hello"));
    assert!(result.content.contains("2: world"));
    assert_eq!(result.path, "/workspace/foo.ts");
    assert!(!result.truncated);
    assert_eq!(result.next_offset, None);
    let wire = serde_json::to_value(&result).unwrap();
    assert!(wire.get("nextOffset").is_none());
}

// Offset and limit

#[tokio::test]
async fn default_offset_1() {
    let result = read(
        &[("/workspace/foo.ts", "a\nb\nc\n")],
        input("/workspace/foo.ts"),
    )
    .await;
    assert!(result.content.starts_with("1: a"));
}

#[tokio::test]
async fn explicit_offset() {
    let result = read(
        &[("/workspace/foo.ts", "a\nb\nc\n")],
        at_offset("/workspace/foo.ts", 2),
    )
    .await;
    assert!(result.content.starts_with("2: b"));
    assert!(!result.content.contains("1: a"));
}

#[tokio::test]
async fn explicit_limit() {
    let result = read(
        &[("/workspace/foo.ts", "a\nb\nc\nd\n")],
        limited("/workspace/foo.ts", 2),
    )
    .await;
    assert!(result.content.contains("1: a"));
    assert!(result.content.contains("2: b"));
    assert!(!result.content.contains("3: c"));
    assert!(result.truncated);
    assert_eq!(result.next_offset, Some(3));
}

// Error cases

#[tokio::test]
async fn offset_less_than_1_errors() {
    let error = read_err(
        &[("/workspace/foo.ts", "a\n")],
        at_offset("/workspace/foo.ts", 0),
    )
    .await;
    assert!(error.contains("offset must be >= 1"), "{error}");
}

#[tokio::test]
async fn offset_past_eof_errors() {
    let error = read_err(
        &[("/workspace/foo.ts", "a\nb\n")],
        at_offset("/workspace/foo.ts", 5),
    )
    .await;
    assert!(
        error.contains("offset 5 is past the end of the file (2 lines)"),
        "{error}"
    );
}

// Empty file

#[tokio::test]
async fn empty_file_at_default_offset_succeeds() {
    let result = read(&[("/workspace/empty.ts", "")], input("/workspace/empty.ts")).await;
    assert_eq!(result.total_lines, 0);
    assert_eq!(result.content, "");
    assert!(!result.truncated);
}

#[tokio::test]
async fn empty_file_with_offset_greater_than_1_errors() {
    let (result, ctx) = read_in(
        &[("/workspace/empty.ts", "")],
        at_offset("/workspace/empty.ts", 2),
    )
    .await;
    let error = result.expect_err("read fails");
    assert!(
        error.contains("offset 2 is past the end of the file (0 lines)"),
        "{error}"
    );
    assert!(state(&ctx).by_target.is_empty());
}

// Line numbering and truncation

#[tokio::test]
async fn lines_are_numbered_correctly() {
    let result = read(
        &[("/workspace/foo.ts", "alpha\nbeta\ngamma\n")],
        input("/workspace/foo.ts"),
    )
    .await;
    let lines: Vec<&str> = result.content.split('\n').collect();
    assert_eq!(lines[0], "1: alpha");
    assert_eq!(lines[1], "2: beta");
    assert_eq!(lines[2], "3: gamma");
}

#[tokio::test]
async fn long_lines_truncate_at_2000_characters() {
    let content = format!("{}\n", "x".repeat(3000));
    let result = read(
        &[("/workspace/long.ts", &content)],
        input("/workspace/long.ts"),
    )
    .await;
    let output_line = result.content.split('\n').next().unwrap_or("");
    assert!(output_line.contains("[truncated]"));
    assert!(output_line.len() < 3000);
}

#[tokio::test]
async fn output_caps_at_50_kib() {
    let lines: Vec<String> = (1..=5000)
        .map(|i| format!("Line {i} {}", "x".repeat(20)))
        .collect();
    let content = format!("{}\n", lines.join("\n"));
    let result = read(
        &[("/workspace/big.ts", &content)],
        input("/workspace/big.ts"),
    )
    .await;
    assert!(result.truncated);
    assert!(result.next_offset.is_some());
    assert!(result.content.len() <= 52 * 1024);
}

#[tokio::test]
async fn next_offset_is_returned_when_truncated_by_limit() {
    let result = read(
        &[("/workspace/foo.ts", "a\nb\nc\nd\ne\n")],
        limited("/workspace/foo.ts", 2),
    )
    .await;
    assert!(result.truncated);
    assert_eq!(result.next_offset, Some(3));
}

// Path validation

#[tokio::test]
async fn rejects_relative_paths() {
    let error = read_err(&[("/workspace/foo.ts", "content")], input("foo.ts")).await;
    assert!(
        error.contains("filePath must be an absolute path"),
        "{error}"
    );
}

#[tokio::test]
async fn reads_skill_files_through_the_model_facing_home_path() {
    let file_path = "/home/agent/.agents/skills/research/references/catalog.md";
    let result = read(
        &[(file_path, "catalog\n")],
        input("$HOME/.agents/skills/research/references/catalog.md"),
    )
    .await;
    assert_eq!(result.content, "1: catalog");
    assert_eq!(result.path, file_path);
}

// Missing file

#[tokio::test]
async fn missing_file_errors_clearly() {
    let error = read_err(&[], input("/workspace/missing.ts")).await;
    assert!(
        error.contains("File not found: /workspace/missing.ts"),
        "{error}"
    );
}

// Binary file

#[tokio::test]
async fn nul_containing_file_is_rejected() {
    let error = read_err(
        &[("/workspace/binary.bin", "hello\0world")],
        input("/workspace/binary.bin"),
    )
    .await;
    assert!(error.contains("contains NUL bytes"), "{error}");
}

// Durable stamp

#[tokio::test]
async fn successful_read_writes_a_durable_stamp() {
    let (result, ctx) = read_in(
        &[("/workspace/foo.ts", "hello\n")],
        input("/workspace/foo.ts"),
    )
    .await;
    result.expect("read succeeds");
    let state = state(&ctx);
    let stamp = state
        .by_target
        .get("/workspace/foo.ts")
        .expect("stamp recorded");
    assert_eq!(stamp.file_path, "/workspace/foo.ts");
    assert!(!stamp.content_hash.is_empty());
    assert!(stamp.byte_length > 0);
}

// Path canonicalization

#[tokio::test]
async fn canonicalizes_paths_with_dot_segments() {
    let (result, ctx) = read_in(
        &[("/workspace/./foo.ts", "hello\n")],
        input("/workspace/./foo.ts"),
    )
    .await;
    result.expect("read succeeds");
    // The stamp is keyed by the normalized path.
    assert!(state(&ctx).by_target.contains_key("/workspace/foo.ts"));
}

#[tokio::test]
async fn supported_media_is_metadata_until_verified_model_projection() {
    use adam_definitions::tool::ToolModelOutput;
    let pdf = "%PDF-1.7\n1 0 obj << /Type /Page >> endobj\n";
    let gif = "GIF89a\x02\0\x03\0";
    let sandbox = sandbox(&[
        ("/workspace/document.pdf", pdf),
        ("/workspace/image.gif", gif),
    ]);
    let context = scope_with_sandbox(sandbox.clone());
    let definition = adam_tools::tools::read_file();
    for (path, media_type) in [
        ("/workspace/document.pdf", "application/pdf"),
        ("/workspace/image.gif", "image/gif"),
    ] {
        let result = scoped(
            context.clone(),
            execute_read_file_on_sandbox(&*sandbox, &input(path)),
        )
        .await
        .unwrap();
        let metadata = result.file.as_ref().expect("identified binary media");
        assert_eq!(metadata.media_type, media_type);
        assert!(metadata.can_inline());
        assert_eq!(result.total_lines, 0);
        let output = serde_json::to_value(&result).unwrap();
        assert!(
            output["file"].get("data").is_none(),
            "public raw tool output contains metadata only"
        );
        let projected = scoped(
            context.clone(),
            definition.to_model_output.as_ref().unwrap()(output.clone()),
        )
        .await
        .unwrap();
        assert!(matches!(projected, ToolModelOutput::Content { ref value } if value.len() == 2));
        let unbound = definition.to_model_output.as_ref().unwrap()(output)
            .await
            .unwrap();
        assert!(
            matches!(unbound, ToolModelOutput::Text { value } if value.contains("could not be loaded"))
        );
    }
    let output = scoped(
        context.clone(),
        execute_read_file_on_sandbox(&*sandbox, &input("/workspace/document.pdf")),
    )
    .await
    .unwrap();
    let replacement = "x".repeat(pdf.len());
    sandbox
        .files
        .lock()
        .insert("/workspace/document.pdf".into(), replacement);
    let projected = scoped(
        context,
        definition.to_model_output.as_ref().unwrap()(serde_json::to_value(output).unwrap()),
    )
    .await
    .unwrap();
    assert!(
        matches!(projected, ToolModelOutput::Text { value } if value.contains("changed after it was read")),
        "same-size invalid replacement is never sent to the model"
    );
}
