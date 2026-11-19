//! Default-channel prompt display bookkeeping. This state never authorizes an answer.
use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;

use serde::{Deserialize, Serialize};

use crate::BoxError;
use crate::adapter_context::SharedAdapterState;
use crate::define_channel::ChannelContext;
use crate::next_prompt::{PromptEventCoordinates, PromptViewEntry};

const KEY: &str = "promptQueue";

/// Default-handler state retained by typed channel state roundtrips.
#[doc(hidden)]
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PromptQueueState {
    current_head: Option<String>,
    shown_prompt_owner: Option<String>,
    #[serde(default)]
    attempts: BTreeMap<String, PromptAttempt>,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct PromptAttempt {
    id: String,
    in_flight: bool,
    #[serde(default)]
    chunks: Vec<String>,
}

/// Only the sender can distinguish a confirmed display from a proven no-effect rejection.
/// Ordinary errors are uncertain and retain the in-flight record rather than blind retrying.
#[doc(hidden)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PromptShowOutcome {
    Shown,
    NotShown,
}

/// One actual display attempt, bound to its original native prompt owner and adapter state.
/// It is not serializable and confers no answer or receipt authority.
#[doc(hidden)]
#[derive(Clone)]
pub struct PromptShow {
    entry: PromptViewEntry,
    attempt_id: String,
    state: SharedAdapterState,
    chunks: usize,
}
impl PromptShow {
    pub fn request(&self) -> &adam_protocol::InputRequest {
        &self.entry.request
    }
    pub fn owner_key(&self) -> &str {
        &self.entry.owner_key
    }
    pub fn event(&self) -> Option<&PromptEventCoordinates> {
        self.entry.event.as_ref()
    }
    pub fn acknowledged_chunks(&self) -> usize {
        self.chunks
    }
    /// Commit only a positive acknowledgement from the actual prompt sender. A resumed send
    /// starts at the next chunk; it never repeats a previously acknowledged chunk.
    pub fn acknowledge_chunk(&self, index: usize, id: String) -> Result<(), BoxError> {
        if id.is_empty() {
            return Err("Prompt chunk acknowledgement is missing.".into());
        }
        let mut state = self.state.lock();
        let mut queue = read(&state)?;
        let attempt = queue
            .attempts
            .get_mut(&self.entry.owner_key)
            .filter(|a| a.id == self.attempt_id && a.in_flight)
            .ok_or("The prompt display attempt is no longer current.")?;
        if index != attempt.chunks.len() {
            return Err("Prompt chunk acknowledgement is out of order.".into());
        }
        attempt.chunks.push(id);
        write(&mut state, &queue)
    }
}
fn read(state: &adam_protocol::JsonObject) -> Result<PromptQueueState, BoxError> {
    match state.get(KEY) {
        None | Some(serde_json::Value::Null) => Ok(PromptQueueState::default()),
        Some(value) => serde_json::from_value(value.clone()).map_err(Into::into),
    }
}
fn write(state: &mut adam_protocol::JsonObject, queue: &PromptQueueState) -> Result<(), BoxError> {
    state.insert(KEY.into(), serde_json::to_value(queue)?);
    Ok(())
}

/// Retire display bookkeeping only at an actual native Clear or terminal session boundary.
#[doc(hidden)]
pub fn clear(state: &SharedAdapterState) {
    state.lock().remove(KEY);
}

/// Show the same native head typed intake will select. A changed head can be shown again,
/// including after a budget interruption, but an uncertain earlier attempt remains held.
#[doc(hidden)]
pub async fn refresh<C, F, Fut>(channel: &ChannelContext<C>, show: F) -> Result<(), BoxError>
where
    C: Send + Sync,
    F: FnOnce(PromptShow) -> Fut,
    Fut: Future<Output = Result<PromptShowOutcome, BoxError>>,
{
    let (head, live) = {
        let context = channel.ctx.lock();
        let head = crate::next_prompt::next_prompt_entry(&*context)?;
        let live = crate::next_prompt::live_prompt_entries(&*context)?
            .into_iter()
            .map(|e| e.owner_key)
            .collect::<BTreeSet<_>>();
        (head, live)
    };
    let attempt = {
        let mut state = channel.state.lock();
        let mut queue = read(&state)?;
        queue.attempts.retain(|owner, _| live.contains(owner));
        queue.current_head = head.as_ref().map(|entry| entry.owner_key.clone());
        let Some(head) = head else {
            queue.shown_prompt_owner = None;
            write(&mut state, &queue)?;
            return Ok(());
        };
        if queue.shown_prompt_owner.as_ref() == Some(&head.owner_key)
            || queue
                .attempts
                .get(&head.owner_key)
                .is_some_and(|a| a.in_flight)
        {
            write(&mut state, &queue)?;
            return Ok(());
        }
        let chunks = queue
            .attempts
            .remove(&head.owner_key)
            .map(|a| a.chunks)
            .unwrap_or_default();
        let attempt_id = uuid::Uuid::new_v4().to_string();
        let acknowledged = chunks.len();
        queue.attempts.insert(
            head.owner_key.clone(),
            PromptAttempt {
                id: attempt_id.clone(),
                in_flight: true,
                chunks,
            },
        );
        // Recorded before any outbound await. A returned generic error may have committed.
        write(&mut state, &queue)?;
        PromptShow {
            entry: head,
            attempt_id,
            state: channel.state.clone(),
            chunks: acknowledged,
        }
    };
    let outcome = show(attempt.clone()).await;
    let mut state = channel.state.lock();
    let mut queue = read(&state)?;
    let Some(current) = queue
        .attempts
        .get_mut(attempt.owner_key())
        .filter(|a| a.id == attempt.attempt_id)
    else {
        // Native retirement or Clear won the race; this completion cannot rewrite its state.
        return outcome.map(|_| ());
    };
    match outcome {
        Ok(PromptShowOutcome::Shown) => {
            queue.attempts.remove(attempt.owner_key());
            if queue.current_head.as_deref() == Some(attempt.owner_key()) {
                queue.shown_prompt_owner = Some(attempt.owner_key().into());
            }
        }
        Ok(PromptShowOutcome::NotShown) => current.in_flight = false,
        Err(error) => return Err(error),
    }
    write(&mut state, &queue)
}

#[cfg(test)]
#[path = "prompt_queue_tests.rs"]
mod tests;
