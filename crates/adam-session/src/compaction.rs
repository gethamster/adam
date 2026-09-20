//! Framework-owned state preservation across a compaction (`execution/compaction.ts`).
//!
//! The harness owns compaction itself; the framework's re-application of the state a summary
//! cannot carry (read-before-write evidence, the todo list) lives in
//! [`adam_runtime::lifecycles::compaction`], beside the other runtime lifecycles. This is the
//! session tier's name for it.

use adam_protocol::ModelMessage;

/// Re-applies framework-owned state after the harness compacts history, returning the messages
/// to append to the compacted history. Must run inside the step's context scope.
pub fn preserve_framework_state_on_compaction() -> Vec<ModelMessage> {
    adam_runtime::lifecycles::compaction::preserve_framework_state_on_compaction()
}
