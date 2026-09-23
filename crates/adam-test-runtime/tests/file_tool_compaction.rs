//! Port of eve's `test/file-tool-compaction.test.ts` ("read_file compaction").
//!
//! eve runs the file tools inside a context holding a fake sandbox and an empty
//! `ReadFileStateKey`; here the same scope holds an empty read-file state, the sandbox is this
//! crate's in-memory [`mock_sandbox`], and compaction is the framework hook the tool loop installs
//! (`adam_runtime::lifecycles::compaction::preserve_framework_state_on_compaction`).

use std::collections::BTreeMap;

use adam_context::{ContextContainer, SharedContext, scoped, share};
use adam_runtime::lifecycles::compaction::preserve_framework_state_on_compaction;
use adam_test_runtime::mocks::{MockSandboxInput, mock_sandbox};
use adam_tools::file_state::{READ_FILE_STATE_KEY, ReadFileStamp, ReadFileState};
use adam_tools::tools::{
    ReadFileInput, WriteFileInput, execute_read_file_on_sandbox, execute_write_file_on_sandbox,
};

const FILE: &str = "/workspace/foo.ts";

fn scope(state: ReadFileState) -> SharedContext {
    let mut container = ContextContainer::default();
    container.set(&READ_FILE_STATE_KEY, state);
    share(container)
}

fn stamps(ctx: &SharedContext) -> ReadFileState {
    ctx.lock()
        .get_cloned(&READ_FILE_STATE_KEY)
        .expect("read-file state is present")
}

fn read_input() -> ReadFileInput {
    ReadFileInput {
        file_path: FILE.into(),
        limit: None,
        offset: None,
    }
}

fn write_input(content: &str) -> WriteFileInput {
    WriteFileInput {
        content: content.into(),
        file_path: FILE.into(),
    }
}

#[tokio::test]
async fn preserve_framework_state_on_compaction_clears_read_file_state() {
    let stamp = ReadFileStamp {
        byte_length: 8,
        content_hash: "hash".into(),
        file_path: FILE.into(),
    };
    let ctx = scope(ReadFileState {
        by_target: [(FILE.to_string(), stamp)].into_iter().collect(),
    });

    scoped(ctx.clone(), async {
        preserve_framework_state_on_compaction()
    })
    .await;

    assert!(stamps(&ctx).by_target.is_empty());
}

#[tokio::test]
async fn after_compaction_a_previously_read_file_must_be_read_again_before_overwrite() {
    let sandbox = mock_sandbox(MockSandboxInput {
        initial_files: BTreeMap::from([(FILE.to_string(), "original".to_string())]),
        ..Default::default()
    });
    let session = sandbox.session.clone();
    let ctx = scope(ReadFileState::default());

    // Read the file first; its stamp is recorded.
    scoped(ctx.clone(), async {
        execute_read_file_on_sandbox(&*session, &read_input()).await
    })
    .await
    .unwrap();
    assert!(stamps(&ctx).by_target.contains_key(FILE));

    // Compaction resets read-before-write tracking.
    scoped(ctx.clone(), async {
        preserve_framework_state_on_compaction()
    })
    .await;
    assert!(!stamps(&ctx).by_target.contains_key(FILE));

    // A write now fails...
    let error = scoped(ctx.clone(), async {
        execute_write_file_on_sandbox(&*session, &write_input("updated")).await
    })
    .await
    .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("You must read file /workspace/foo.ts before overwriting it."),
        "{error}"
    );

    // ...but succeeds after re-reading.
    scoped(ctx.clone(), async {
        execute_read_file_on_sandbox(&*session, &read_input()).await
    })
    .await
    .unwrap();
    scoped(ctx.clone(), async {
        execute_write_file_on_sandbox(&*session, &write_input("updated after re-read")).await
    })
    .await
    .unwrap();
    assert_eq!(
        sandbox.files().get(FILE).map(String::as_str),
        Some("updated after re-read")
    );
}
