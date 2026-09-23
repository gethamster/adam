//! 1:1 port of eve's `packages/eve/test/write-file-tool.test.ts` (`executeWriteFileOnSandbox`).
//!
//! Each case runs inside [`common::scope_with_sandbox`] (a fake `SandboxAccess` whose in-memory
//! file map serves `readTextFile`/`writeTextFile` and whose shell answers the `$HOME` probe with
//! `/home/agent`), seeded with the same read-file stamps eve puts under `ReadFileStateKey`. No case
//! is adapted.

mod common;

use std::sync::Arc;

use adam_context::{SharedContext, scoped};
use adam_tools::file_state::{READ_FILE_STATE_KEY, ReadFileState, create_read_file_stamp};
use adam_tools::tools::{
    ReadFileInput, WriteFileInput, WriteFileResult, execute_read_file_on_sandbox,
    execute_write_file_on_sandbox,
};
use common::{FakeSandbox, scope_with_sandbox};

fn sandbox(files: &[(&str, &str)]) -> Arc<FakeSandbox> {
    files.iter().fold(
        FakeSandbox::new("test-write-file-sandbox"),
        |sandbox, (path, content)| sandbox.with_file(path, content),
    )
}

/// A scope around `sandbox` whose read-file state holds `stamps` (path, content read).
fn scope(sandbox: &Arc<FakeSandbox>, stamps: &[(&str, &str)]) -> SharedContext {
    let ctx = scope_with_sandbox(sandbox.clone());
    let mut state = ReadFileState::default();
    for (path, content) in stamps {
        state
            .by_target
            .insert((*path).to_string(), create_read_file_stamp(content, path));
    }
    ctx.lock().set(&READ_FILE_STATE_KEY, state);
    ctx
}

fn write_input(file_path: &str, content: &str) -> WriteFileInput {
    WriteFileInput {
        content: content.into(),
        file_path: file_path.into(),
    }
}

fn read_input(file_path: &str) -> ReadFileInput {
    ReadFileInput {
        file_path: file_path.into(),
        limit: None,
        offset: None,
    }
}

async fn write(
    ctx: &SharedContext,
    sandbox: &Arc<FakeSandbox>,
    file_path: &str,
    content: &str,
) -> Result<WriteFileResult, String> {
    let sandbox = sandbox.clone();
    let input = write_input(file_path, content);
    scoped(ctx.clone(), async move {
        execute_write_file_on_sandbox(&*sandbox, &input)
            .await
            .map_err(|error| error.to_string())
    })
    .await
}

async fn read(ctx: &SharedContext, sandbox: &Arc<FakeSandbox>, file_path: &str) {
    let sandbox = sandbox.clone();
    let input = read_input(file_path);
    scoped(ctx.clone(), async move {
        execute_read_file_on_sandbox(&*sandbox, &input)
            .await
            .expect("read succeeds");
    })
    .await;
}

fn file(sandbox: &FakeSandbox, path: &str) -> Option<String> {
    sandbox.files.lock().get(path).cloned()
}

fn state(ctx: &SharedContext) -> ReadFileState {
    ctx.lock()
        .get_cloned(&READ_FILE_STATE_KEY)
        .unwrap_or_default()
}

#[tokio::test]
async fn creates_a_new_file_without_prior_read() {
    let sandbox = sandbox(&[]);
    let ctx = scope(&sandbox, &[]);
    let result = write(&ctx, &sandbox, "/workspace/new.ts", "hello")
        .await
        .unwrap();
    assert!(!result.existed);
    assert_eq!(result.path, "/workspace/new.ts");
    assert_eq!(
        file(&sandbox, "/workspace/new.ts").as_deref(),
        Some("hello")
    );
}

#[tokio::test]
async fn overwrites_an_existing_file_after_prior_read() {
    let sandbox = sandbox(&[("/workspace/foo.ts", "original")]);
    let ctx = scope(&sandbox, &[("/workspace/foo.ts", "original")]);
    let result = write(&ctx, &sandbox, "/workspace/foo.ts", "updated")
        .await
        .unwrap();
    assert!(result.existed);
    assert_eq!(
        file(&sandbox, "/workspace/foo.ts").as_deref(),
        Some("updated")
    );
}

#[tokio::test]
async fn overwrites_an_empty_existing_file_after_reading_it() {
    let sandbox = sandbox(&[("/workspace/empty.ts", "")]);
    let ctx = scope(&sandbox, &[]);
    read(&ctx, &sandbox, "/workspace/empty.ts").await;
    let result = write(&ctx, &sandbox, "/workspace/empty.ts", "updated")
        .await
        .unwrap();
    assert!(result.existed);
    assert_eq!(
        file(&sandbox, "/workspace/empty.ts").as_deref(),
        Some("updated")
    );
}

#[tokio::test]
async fn rejects_overwrite_without_prior_read() {
    let sandbox = sandbox(&[("/workspace/foo.ts", "original")]);
    let ctx = scope(&sandbox, &[]);
    let error = write(&ctx, &sandbox, "/workspace/foo.ts", "new content")
        .await
        .unwrap_err();
    assert!(
        error.contains(
            "You must read file /workspace/foo.ts before overwriting it. Use the read_file tool first."
        ),
        "{error}"
    );
    assert_eq!(
        file(&sandbox, "/workspace/foo.ts").as_deref(),
        Some("original")
    );
}

#[tokio::test]
async fn rejects_overwrite_after_external_modification() {
    let sandbox = sandbox(&[("/workspace/foo.ts", "externally-modified")]);
    // The stamp was taken when the file had different content.
    let ctx = scope(&sandbox, &[("/workspace/foo.ts", "original")]);
    let error = write(&ctx, &sandbox, "/workspace/foo.ts", "new content")
        .await
        .unwrap_err();
    assert!(
        error.contains(
            "File /workspace/foo.ts has been modified since it was last read. Please read the file again before modifying it."
        ),
        "{error}"
    );
    assert_eq!(
        file(&sandbox, "/workspace/foo.ts").as_deref(),
        Some("externally-modified")
    );
}

#[tokio::test]
async fn refreshes_stamp_after_successful_write() {
    let sandbox = sandbox(&[("/workspace/foo.ts", "original")]);
    let ctx = scope(&sandbox, &[("/workspace/foo.ts", "original")]);
    let original = create_read_file_stamp("original", "/workspace/foo.ts");
    write(&ctx, &sandbox, "/workspace/foo.ts", "updated")
        .await
        .unwrap();
    let stamp = state(&ctx)
        .by_target
        .get("/workspace/foo.ts")
        .cloned()
        .expect("stamp refreshed");
    assert_ne!(stamp.content_hash, original.content_hash);
    assert_eq!(
        stamp,
        create_read_file_stamp("updated", "/workspace/foo.ts")
    );
}

#[tokio::test]
async fn allows_a_second_write_after_the_first_write_without_another_read() {
    let sandbox = sandbox(&[("/workspace/foo.ts", "original")]);
    let ctx = scope(&sandbox, &[("/workspace/foo.ts", "original")]);
    write(&ctx, &sandbox, "/workspace/foo.ts", "first update")
        .await
        .unwrap();
    let result = write(&ctx, &sandbox, "/workspace/foo.ts", "second update")
        .await
        .unwrap();
    assert!(result.existed);
    assert_eq!(
        file(&sandbox, "/workspace/foo.ts").as_deref(),
        Some("second update")
    );
}

#[tokio::test]
async fn rejects_relative_paths() {
    let sandbox = sandbox(&[]);
    let ctx = scope(&sandbox, &[]);
    let error = write(&ctx, &sandbox, "foo.ts", "hello").await.unwrap_err();
    assert!(
        error.contains("filePath must be an absolute path"),
        "{error}"
    );
    // Nothing was written, not even under the sandbox's resolved workspace path.
    assert!(sandbox.files.lock().is_empty());
}

#[tokio::test]
async fn shares_read_before_write_state_with_the_resolved_form_of_a_home_path() {
    let file_path = "/home/agent/.agents/skills/research/references/catalog.md";
    let sandbox = sandbox(&[(file_path, "original")]);
    let ctx = scope(&sandbox, &[]);
    read(&ctx, &sandbox, file_path).await;
    let result = write(
        &ctx,
        &sandbox,
        "$HOME/.agents/skills/research/references/catalog.md",
        "updated",
    )
    .await
    .unwrap();
    assert_eq!(
        result,
        WriteFileResult {
            existed: true,
            path: file_path.into()
        }
    );
    assert_eq!(file(&sandbox, file_path).as_deref(), Some("updated"));
}

#[tokio::test]
async fn absolute_path_canonicalization_shares_stamp() {
    // Both executors normalize the model-supplied path before keying the stamp, so dot-segment
    // variants collapse to the same key. The fake file system holds both spellings.
    let sandbox = sandbox(&[
        ("/workspace/foo.ts", "original"),
        ("/workspace/./foo.ts", "original"),
    ]);
    let ctx = scope(&sandbox, &[]);
    read(&ctx, &sandbox, "/workspace/./foo.ts").await;
    let result = write(&ctx, &sandbox, "/workspace/foo.ts", "updated")
        .await
        .unwrap();
    assert!(result.existed);
    assert_eq!(
        file(&sandbox, "/workspace/foo.ts").as_deref(),
        Some("updated")
    );
}

#[tokio::test]
async fn stores_stamp_after_creating_a_new_file() {
    let sandbox = sandbox(&[]);
    let ctx = scope(&sandbox, &[]);
    write(&ctx, &sandbox, "/workspace/new.ts", "hello")
        .await
        .unwrap();
    let stamp = state(&ctx)
        .by_target
        .get("/workspace/new.ts")
        .cloned()
        .expect("stamp stored");
    assert_eq!(stamp.file_path, "/workspace/new.ts");
}
