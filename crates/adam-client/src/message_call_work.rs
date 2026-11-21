//! Minimal reducer-owned facts from typed work events, not tool output or optimistic text.
use std::collections::{BTreeMap, BTreeSet};

use adam_protocol::{RuntimeActionResult, StreamEventBody, SubagentResult};

type CallKey = (String, Option<String>, String);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum State {
    Running,
    Task,
    Settled,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct CallWork {
    calls: BTreeMap<CallKey, State>,
    tasks: BTreeMap<CallKey, adam_protocol::TaskCallLifecycle>,
    pending: BTreeMap<(String, String), CallKey>,
    ended: BTreeSet<String>,
}

impl CallWork {
    pub(crate) fn accepts_result(&self, result: &adam_protocol::ActionResultData) -> bool {
        let key = (
            result.turn_id.clone(),
            result.result.parent_call_id().map(str::to_owned),
            result.result.call_id().into(),
        );
        match (&result.task, self.tasks.get(&key)) {
            (None, None) => true,
            (None, Some(_)) => false,
            (Some(next), previous) => {
                next.matches_result(result)
                    && previous.is_none_or(|previous| {
                        previous.same_owner(next)
                            && previous.phase == adam_protocol::TaskCallPhase::Receipt
                            && next.phase == adam_protocol::TaskCallPhase::Outcome
                    })
            }
        }
    }

    pub(crate) fn observe(&mut self, event: &StreamEventBody) {
        match event {
            StreamEventBody::ActionInputAppended(data) => {
                self.calls
                    .entry((data.turn_id.clone(), None, data.call_id.clone()))
                    .or_insert(State::Running);
            }
            StreamEventBody::ActionsRequested(data) => {
                for action in &data.actions {
                    self.calls
                        .entry((
                            data.turn_id.clone(),
                            action.parent_call_id().map(str::to_owned),
                            action.call_id().into(),
                        ))
                        .or_insert(State::Running);
                }
            }
            StreamEventBody::InputRequested(data) => {
                for request in &data.requests {
                    let key = (
                        data.turn_id.clone(),
                        request.action.parent_call_id.clone(),
                        request.action.call_id.clone(),
                    );
                    self.calls.entry(key.clone()).or_insert(State::Running);
                    self.pending
                        .insert((data.turn_id.clone(), request.request_id.clone()), key);
                }
            }
            StreamEventBody::InputResolved(data) => {
                for resolution in &data.resolutions {
                    self.pending
                        .remove(&(data.turn_id.clone(), resolution.request_id.clone()));
                }
            }
            StreamEventBody::ApprovalSettled(data) => {
                self.pending
                    .remove(&(data.turn_id.clone(), data.request_id.clone()));
            }
            StreamEventBody::SubagentCalled(data) => {
                self.calls.insert(
                    (data.turn_id.clone(), None, data.call_id.clone()),
                    State::Task,
                );
            }
            StreamEventBody::SubagentCompleted(data) => {
                let matches: Vec<_> = self
                    .calls
                    .keys()
                    .filter(|(_, _, call)| call == &data.call_id)
                    .take(2)
                    .cloned()
                    .collect();
                // This older event has no turn/parent identity. Ambiguity is not completion.
                if let [key] = matches.as_slice() {
                    if data.background_task.is_some() {
                        // Older streams used this event as admission, not completion.
                        // A late admission marker cannot undo an actual settled result.
                        if self.calls.get(key) != Some(&State::Settled) {
                            self.calls.insert(key.clone(), State::Task);
                        }
                    } else {
                        self.calls.insert(key.clone(), State::Settled);
                        self.pending.retain(|_, pending| pending != key);
                    }
                }
            }
            StreamEventBody::ActionResult(data) => {
                if !self.accepts_result(data) {
                    return;
                }
                let key = (
                    data.turn_id.clone(),
                    data.result.parent_call_id().map(str::to_owned),
                    data.result.call_id().into(),
                );
                if let Some(task) = data.task.as_deref() {
                    self.tasks.insert(key.clone(), task.clone());
                    let state = if task.phase == adam_protocol::TaskCallPhase::Receipt {
                        State::Task
                    } else {
                        State::Settled
                    };
                    if state == State::Settled {
                        self.pending.retain(|_, pending| pending != &key);
                    }
                    self.calls.insert(key, state);
                    return;
                }
                let task_receipt = matches!(&data.result, RuntimeActionResult::SubagentResult(SubagentResult::Child(result)) if result.background_task.is_some());
                // A late start receipt must not replace a task's definitive completion.
                let prior = self.calls.get(&key).copied();
                let state = if task_receipt && prior != Some(State::Settled)
                    || prior == Some(State::Task)
                {
                    State::Task
                } else {
                    State::Settled
                };
                if state == State::Settled {
                    self.pending.retain(|_, pending| pending != &key);
                }
                self.calls.insert(key, state);
            }
            _ => {}
        }
    }

    pub(crate) fn retire(&mut self, event: &StreamEventBody, messages: &[super::EveMessage]) {
        match event {
            StreamEventBody::TurnCompleted(data) => {
                self.ended.insert(data.turn_id.clone());
            }
            StreamEventBody::TurnCancelled(data) => {
                self.ended.insert(data.turn_id.clone());
            }
            StreamEventBody::TurnFailed(data) => {
                self.ended.insert(data.turn_id.clone());
            }
            StreamEventBody::SessionFailed(_) => {
                self.ended
                    .extend(self.calls.keys().map(|key| key.0.clone()));
            }
            StreamEventBody::ActionResult(_)
            | StreamEventBody::SubagentCompleted(_)
            | StreamEventBody::InputResolved(_)
            | StreamEventBody::ApprovalSettled(_) => {}
            _ => return,
        }
        self.calls.retain(|key, state| {
            !self.ended.contains(&key.0)
                || *state == State::Task
                || self.pending.values().any(|pending| pending == key)
        });
        self.tasks.retain(|key, task| {
            task.phase == adam_protocol::TaskCallPhase::Receipt
                || messages
                    .iter()
                    .any(|message| message.metadata.turn_id.as_ref() == Some(&key.0))
        });
        // Terminal identities follow retained message history, so late start/result receipts
        // cannot resurrect finished call facts. Live owners survive even if a view is trimmed.
        self.ended.retain(|turn| {
            messages
                .iter()
                .any(|message| message.metadata.turn_id.as_ref() == Some(turn))
                || self.calls.keys().any(|key| &key.0 == turn)
        });
    }

    pub(crate) fn live(&self, turn: &str, parent: Option<&str>, call: &str) -> bool {
        let key = (turn.into(), parent.map(str::to_owned), call.into());
        self.calls.get(&key) == Some(&State::Task)
            || self.pending.values().any(|pending| pending == &key)
    }

    pub(crate) fn unresolved(&self, turn: &str, parent: Option<&str>, call: &str) -> bool {
        let key = (turn.into(), parent.map(str::to_owned), call.into());
        self.calls.get(&key) == Some(&State::Running)
            && !self.pending.values().any(|pending| pending == &key)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ended_call_facts_do_not_accumulate_beyond_retained_history_or_live_owners() {
        let mut work = CallWork::default();
        for index in 0..100 {
            let turn = format!("turn-{index}");
            let event:StreamEventBody=serde_json::from_value(serde_json::json!({"type":"actions.requested","data":{
                "actions":[{"kind":"tool-call","callId":"one-call","toolName":"effect","input":{}}],
                "sequence":index,"stepIndex":0,"turnId":turn,
            }})).unwrap();
            work.observe(&event);
            let terminal = StreamEventBody::TurnCompleted(adam_protocol::TurnCompletedData {
                sequence: index,
                turn_id: turn,
            });
            work.retire(&terminal, &[]);
            assert!(work.calls.is_empty());
            assert!(work.pending.is_empty());
            assert!(work.ended.is_empty());
        }
    }
}
