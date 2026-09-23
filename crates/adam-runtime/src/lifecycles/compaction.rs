//! Framework state preserved across a harness compaction pass (`execution/compaction.ts`).

use std::sync::Arc;

use adam_protocol::ModelMessage;
use adam_tools::file_state::clear_read_file_state;
use adam_tools::tools::todo::get_todo_compaction_message;

/// Re-applies framework-owned state preservation after the harness compacts message history,
/// returning any messages to append to the compacted history.
///
/// - resets read-before-write tracking, so a write after compaction re-reads the file whose read
///   evidence was summarized away;
/// - re-injects the todo list (when present), so the model keeps its task list.
///
/// Must run inside the harness step's context scope; both steps read durable context state.
pub fn preserve_framework_state_on_compaction() -> Vec<ModelMessage> {
    let _ = clear_read_file_state();
    get_todo_compaction_message().into_iter().collect()
}

/// The [`adam_harness::types::OnCompactionFn`] the tool loop installs.
pub fn create_on_compaction_fn() -> adam_harness::types::OnCompactionFn {
    Arc::new(|| Ok(preserve_framework_state_on_compaction()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use adam_context::{ContextContainer, ContextReaderExt, scoped, share};
    use adam_tools::file_state::{READ_FILE_STATE_KEY, ReadFileStamp, ReadFileState};
    use adam_tools::tools::todo::{TODO_STATE_KEY, TodoItem, TodoPriority, TodoState, TodoStatus};
    use indexmap::IndexMap;

    async fn run(
        setup: impl FnOnce(&mut ContextContainer),
    ) -> (adam_context::SharedContext, Vec<ModelMessage>) {
        let mut container = ContextContainer::default();
        setup(&mut container);
        let ctx = share(container);
        let messages = scoped(ctx.clone(), async {
            preserve_framework_state_on_compaction()
        })
        .await;
        (ctx, messages)
    }

    #[tokio::test]
    async fn clears_read_before_write_stamps_so_a_post_compaction_write_must_re_read() {
        let (ctx, _) = run(|container| {
            let mut by_target = IndexMap::new();
            by_target.insert(
                "/workspace/foo.rs".to_string(),
                ReadFileStamp {
                    byte_length: 3,
                    content_hash: "abc".into(),
                    file_path: "/workspace/foo.rs".into(),
                },
            );
            container.set(&READ_FILE_STATE_KEY, ReadFileState { by_target });
        })
        .await;
        assert!(
            ctx.lock()
                .get(&READ_FILE_STATE_KEY)
                .expect("the key is reset, not removed")
                .by_target
                .is_empty()
        );
    }

    #[tokio::test]
    async fn re_injects_the_todo_list_when_present() {
        let (_, messages) = run(|container| {
            container.set(
                &TODO_STATE_KEY,
                TodoState {
                    items: vec![TodoItem {
                        content: "Ship it".into(),
                        priority: TodoPriority::High,
                        status: TodoStatus::InProgress,
                    }],
                },
            );
        })
        .await;
        assert_eq!(messages.len(), 1);
        let rendered = format!("{:?}", messages[0]);
        assert!(rendered.contains("Ship it"), "{rendered}");
    }

    #[tokio::test]
    async fn returns_no_messages_when_there_is_no_todo_list() {
        let (_, messages) = run(|_| {}).await;
        assert!(messages.is_empty());
    }
}
