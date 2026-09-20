//! Which subagent call dispatched the running session (`instrumentation/parent-lineage.ts`).
//!
//! eve reads the subagent name off the channel adapter's own state
//! (`isSubagentAdapterState`), a type owned by the subagents tier this crate must not depend on
//! (see the crate's module docs). Callers pass that lookup's result as `subagent` instead.

use adam_protocol::session::{SessionCallback, SessionParent};

use crate::lifecycle::InstrumentationParentLineage;

/// The two fields eve reads off the channel adapter's subagent state
/// (`SubagentAdapterState`, trimmed to what `resolveParentLineage` needs).
#[derive(Clone, Debug)]
pub struct SubagentAdapterRef {
    pub call_id: String,
    pub subagent_name: String,
}

/// Resolves the dispatch that created the running session, if any. Dispatch splits the lineage
/// across two owners -- the identifiers onto [`SessionParent`], the subagent name onto the
/// adapter state -- so both are read here rather than either being duplicated onto the other.
pub fn resolve_parent_lineage(
    parent: Option<&SessionParent>,
    subagent: Option<&SubagentAdapterRef>,
    callback: Option<&SessionCallback>,
) -> Option<InstrumentationParentLineage> {
    let parent = parent?;
    Some(InstrumentationParentLineage {
        call_id: callback
            .map(|c| c.call_id.clone())
            .or_else(|| subagent.map(|s| s.call_id.clone()))
            .unwrap_or_else(|| parent.call_id.clone()),
        session_id: parent.session_id.clone(),
        subagent_name: callback
            .map(|c| c.subagent_name.clone())
            .or_else(|| subagent.map(|s| s.subagent_name.clone())),
        turn_id: parent.turn.id.clone(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use adam_protocol::session::SessionTurn;

    fn parent() -> SessionParent {
        SessionParent {
            call_id: "parent-call".into(),
            root_session_id: "root".into(),
            session_id: "parent-session".into(),
            turn: SessionTurn {
                id: "parent-turn".into(),
                sequence: 1,
            },
        }
    }

    #[test]
    fn absent_parent_has_no_lineage() {
        assert!(resolve_parent_lineage(None, None, None).is_none());
    }

    #[test]
    fn callback_call_id_wins_over_subagent_and_parent() {
        let callback = SessionCallback {
            call_id: "callback-call".into(),
            subagent_name: "researcher".into(),
            task_id: None,
            token: "tok".into(),
            url: "https://example".into(),
        };
        let lineage = resolve_parent_lineage(Some(&parent()), None, Some(&callback)).unwrap();
        assert_eq!(lineage.call_id, "callback-call");
        assert_eq!(lineage.subagent_name.as_deref(), Some("researcher"));
        assert_eq!(lineage.session_id, "parent-session");
        assert_eq!(lineage.turn_id, "parent-turn");
    }

    #[test]
    fn falls_back_to_the_parent_call_id_with_no_subagent_name() {
        let lineage = resolve_parent_lineage(Some(&parent()), None, None).unwrap();
        assert_eq!(lineage.call_id, "parent-call");
        assert_eq!(lineage.subagent_name, None);
    }
}
