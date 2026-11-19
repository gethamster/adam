//! Private terminal sign-in reasons scoped to one native turn. Forks share observations for
//! that turn; entering a later turn replaces the parent's handle without modifying old forks.
use std::collections::BTreeMap;
use std::sync::Arc;

use adam_context::keys::SESSION_KEY;
use adam_context::{ContextContainer, ContextReaderExt, current_context};
use parking_lot::Mutex;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

#[derive(Clone, Default)]
struct TerminalSignInFailures {
    turn_id: String,
    reasons: Arc<Mutex<BTreeMap<String, Option<String>>>>,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct PersistedFailures {
    turn_id: String,
    reasons: BTreeMap<String, Option<String>>,
}

impl Serialize for TerminalSignInFailures {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        PersistedFailures {
            turn_id: self.turn_id.clone(),
            reasons: self.reasons.lock().clone(),
        }
        .serialize(serializer)
    }
}
impl<'de> Deserialize<'de> for TerminalSignInFailures {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let state = PersistedFailures::deserialize(deserializer)?;
        Ok(Self {
            turn_id: state.turn_id,
            reasons: Arc::new(Mutex::new(state.reasons)),
        })
    }
}

adam_context::context_key!(static TERMINAL_SIGN_IN_FAILURES: TerminalSignInFailures = "eve.internal.terminalSignInFailures");

adam_context::context_key!(transient static RESUMED_EXECUTION_FAILURES: TerminalSignInFailures = "eve.internal.resumedSignInFailures");

/// Only the verified captured-call owner installs this after original resource preparation.
/// The authored session stays on its original turn; the safe failure memo belongs to the
/// actual turn executing the resumed call and shares that parent's existing Arc.
pub(crate) fn bind_execution_turn(
    parent: &ContextContainer,
    fork: &mut ContextContainer,
    turn_id: &str,
) -> crate::HarnessResult<()> {
    let memo = parent
        .get(&TERMINAL_SIGN_IN_FAILURES)
        .filter(|memo| !turn_id.is_empty() && memo.turn_id == turn_id)
        .ok_or_else(|| {
            crate::HarnessError::type_error("The resumed sign-in execution turn is unavailable.")
        })?;
    fork.set_virtual_context(&RESUMED_EXECUTION_FAILURES, memo.clone());
    Ok(())
}

/// Must run before requester execution forks are made. Replacing the value leaves old-turn
/// forks attached to their own memo, including when a delayed callback fails after a new turn.
pub fn prepare_terminal_sign_in_turn(ctx: &mut ContextContainer, turn_id: &str) {
    if ctx
        .get(&TERMINAL_SIGN_IN_FAILURES)
        .is_none_or(|memo| memo.turn_id != turn_id)
    {
        ctx.set(
            &TERMINAL_SIGN_IN_FAILURES,
            TerminalSignInFailures {
                turn_id: turn_id.into(),
                ..Default::default()
            },
        );
    }
}

fn current_memo() -> Option<TerminalSignInFailures> {
    let ctx = current_context()?;
    let mut guard = ctx.lock();
    if let Some(memo) = guard.get(&RESUMED_EXECUTION_FAILURES) {
        return Some(memo.clone());
    }
    let turn_id = guard.get(&SESSION_KEY)?.turn.id.clone();
    if turn_id.is_empty() {
        return None;
    }
    prepare_terminal_sign_in_turn(&mut guard, &turn_id);
    guard.get(&TERMINAL_SIGN_IN_FAILURES).cloned()
}

/// A present null is a terminal failure without a machine reason. No messages, auth claims or
/// credentials are retained. The grant/principal tuple is encoded by its owning connection API.
pub fn terminal_sign_in_reason(identity: &str) -> Option<Option<String>> {
    current_memo()?.reasons.lock().get(identity).cloned()
}

pub fn remember_terminal_sign_in_reason(identity: String, reason: Option<String>) {
    if let Some(memo) = current_memo() {
        memo.reasons.lock().entry(identity).or_insert(reason);
    }
}
