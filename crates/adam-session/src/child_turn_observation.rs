//! Step-local recording of the actual native caller result, never a public receipt.
use adam_protocol::{SubagentChildResult, TurnCaller};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use std::{future::Future, sync::Arc};

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct ChildTurnResult {
    pub(crate) session_id: String,
    pub(crate) caller: TurnCaller,
    pub(crate) result: SubagentChildResult,
}

#[derive(Clone, Default)]
pub(crate) struct Recorder(Arc<Mutex<Vec<ChildTurnResult>>>);
tokio::task_local! { static RECORDER: Recorder; }

impl Recorder {
    pub(crate) async fn scope<T>(&self, future: impl Future<Output = T>) -> T {
        RECORDER.scope(self.clone(), future).await
    }
    pub(crate) fn take(&self) -> Vec<ChildTurnResult> {
        std::mem::take(&mut *self.0.lock())
    }
}

/// Records the result computed by the installed native runtime after caller delivery.
/// A caller outside the enclosing native step cannot produce a recorded observation.
#[doc(hidden)]
pub fn observe_native_child_turn_result(
    session_id: &str,
    caller: &TurnCaller,
    result: &SubagentChildResult,
) {
    let _ = RECORDER.try_with(|recorder| {
        recorder.0.lock().push(ChildTurnResult {
            session_id: session_id.into(),
            caller: caller.clone(),
            result: result.clone(),
        });
    });
}
