//! Framework-owned state preservation across a compaction (`execution/compaction.ts`).
//!
//! The harness owns compaction itself; this is the framework's re-application of the state that
//! the summary cannot carry: read-before-write evidence is reset so a write after compaction
//! re-reads its file, and the todo list is re-injected so the model keeps its task list.

use adam_protocol::ModelMessage;
use adam_tools::file_state::clear_read_file_state;
use adam_tools::tools::todo::get_todo_compaction_message;

/// Re-applies framework-owned state after the harness compacts history, returning the messages
/// to append to the compacted history. Must run inside the step's context scope.
pub fn preserve_framework_state_on_compaction() -> Vec<ModelMessage> {
    // A cleared-state failure means there is no context to clear; compaction still proceeds.
    let _ = clear_read_file_state();
    match get_todo_compaction_message() {
        None => Vec::new(),
        Some(message) => vec![message],
    }
}
