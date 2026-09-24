//! Child work identities for the private activity collector (`execution/activity-work.ts`,
//! `execution/activity-work-id.ts`), for the half a dispatching parent derives.

use adam_harness::handles::operation_id::derive_agent_operation_id;
use adam_protocol::activity::{ActivityWorkIdentityV1, ActivityWorkKind};
use adam_protocol::{ActivityObserverConfig, JsonValue};
use sha2::{Digest, Sha256};

/// `root:<sha256(JSON.stringify([sessionId, turnId]))>`.
pub fn derive_root_turn_activity_work_id(session_id: &str, turn_id: &str) -> String {
    let tuple = JsonValue::Array(vec![
        JsonValue::String(session_id.to_string()),
        JsonValue::String(turn_id.to_string()),
    ]);
    let mut hasher = Sha256::new();
    hasher.update(
        serde_json::to_string(&tuple)
            .expect("serializes")
            .as_bytes(),
    );
    format!("root:{}", hex::encode(hasher.finalize()))
}

/// The work identity a root turn reports under (`deriveRootTurnWorkIdentity`).
pub fn derive_root_turn_work_identity(session_id: &str, turn_id: &str) -> ActivityWorkIdentityV1 {
    ActivityWorkIdentityV1 {
        extra: Default::default(),
        call_id: None,
        id: derive_root_turn_activity_work_id(session_id, turn_id),
        kind: ActivityWorkKind::RootTurn,
        label: None,
        name: None,
        parent_id: None,
        root_session_id: session_id.to_string(),
        root_turn_id: turn_id.to_string(),
        session_id: Some(session_id.to_string()),
        turn_id: Some(turn_id.to_string()),
    }
}

/// `work:<agent operation id>` — the same parent-controlled tuple that names the dispatch.
pub fn derive_child_activity_work_id(
    call_id: &str,
    parent_session_id: &str,
    parent_turn_id: &str,
) -> String {
    format!(
        "work:{}",
        derive_agent_operation_id(call_id, parent_session_id, parent_turn_id)
    )
}

/// The work identity one dispatched child reports under.
pub fn derive_child_work_identity(
    call_id: &str,
    kind: ActivityWorkKind,
    label: Option<String>,
    name: &str,
    parent_session_id: &str,
    parent_turn_id: &str,
    parent_work: &ActivityWorkIdentityV1,
) -> ActivityWorkIdentityV1 {
    ActivityWorkIdentityV1 {
        extra: Default::default(),
        call_id: Some(call_id.to_string()),
        id: derive_child_activity_work_id(call_id, parent_session_id, parent_turn_id),
        kind,
        label,
        name: Some(name.to_string()),
        parent_id: Some(parent_work.id.clone()),
        root_session_id: parent_work.root_session_id.clone(),
        root_turn_id: parent_work.root_turn_id.clone(),
        session_id: None,
        turn_id: None,
    }
}

/// The observer config a dispatched child inherits, or `None` when the parent is not observed.
pub fn derive_child_activity_observer_config(
    activity_observer: Option<&ActivityObserverConfig>,
    call_id: &str,
    kind: ActivityWorkKind,
    name: &str,
    parent_session_id: &str,
    parent_turn_id: &str,
) -> Option<ActivityObserverConfig> {
    let observer = activity_observer?;
    let parent_work = observer.work_identity.as_ref()?;
    Some(ActivityObserverConfig {
        sink: observer.sink.clone(),
        work_identity: Some(derive_child_work_identity(
            call_id,
            kind,
            None,
            name,
            parent_session_id,
            parent_turn_id,
            parent_work,
        )),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use adam_protocol::{ActivitySinkV1, activity::ActivityVersion1};

    fn parent_work() -> ActivityWorkIdentityV1 {
        ActivityWorkIdentityV1 {
            extra: Default::default(),
            call_id: None,
            id: "root:abc".into(),
            kind: ActivityWorkKind::RootTurn,
            label: None,
            name: None,
            parent_id: None,
            root_session_id: "root-session".into(),
            root_turn_id: "root-turn".into(),
            session_id: Some("root-session".into()),
            turn_id: Some("root-turn".into()),
        }
    }

    #[test]
    fn a_child_work_id_is_the_dispatch_operation() {
        assert_eq!(
            derive_child_activity_work_id("call-1", "parent", "turn-1"),
            format!(
                "work:{}",
                derive_agent_operation_id("call-1", "parent", "turn-1")
            )
        );
    }

    #[test]
    fn an_unobserved_parent_derives_no_child_observer() {
        assert_eq!(
            derive_child_activity_observer_config(
                None,
                "call-1",
                ActivityWorkKind::Subagent,
                "writer",
                "parent",
                "turn-1"
            ),
            None
        );
        let observer = ActivityObserverConfig {
            sink: ActivitySinkV1 {
                url: "https://collector.example/eve/v1/activity/t".into(),
                version: ActivityVersion1,
            },
            work_identity: None,
        };
        assert_eq!(
            derive_child_activity_observer_config(
                Some(&observer),
                "call-1",
                ActivityWorkKind::Subagent,
                "writer",
                "parent",
                "turn-1"
            ),
            None
        );
    }

    #[test]
    fn an_observed_parent_derives_a_child_under_its_root() {
        let observer = ActivityObserverConfig {
            sink: ActivitySinkV1 {
                url: "https://collector.example/eve/v1/activity/t".into(),
                version: ActivityVersion1,
            },
            work_identity: Some(parent_work()),
        };
        let derived = derive_child_activity_observer_config(
            Some(&observer),
            "call-1",
            ActivityWorkKind::Subagent,
            "writer",
            "parent",
            "turn-1",
        )
        .expect("observer");
        let identity = derived.work_identity.expect("identity");
        assert_eq!(identity.parent_id.as_deref(), Some("root:abc"));
        assert_eq!(identity.root_session_id, "root-session");
        assert_eq!(identity.root_turn_id, "root-turn");
        assert_eq!(identity.name.as_deref(), Some("writer"));
        assert_eq!(identity.call_id.as_deref(), Some("call-1"));
    }

    fn is_sha256_hex(value: &str) -> bool {
        value.len() == 64
            && value
                .chars()
                .all(|c| c.is_ascii_hexdigit() && !c.is_uppercase())
    }

    /// `derives root work from the active root turn`.
    #[test]
    fn derives_root_work_from_the_active_root_turn() {
        let identity = derive_root_turn_work_identity("root", "turn-1");
        let hex = identity.id.strip_prefix("root:").expect("root: prefix");
        assert!(is_sha256_hex(hex), "{}", identity.id);
        assert_eq!(identity.kind, ActivityWorkKind::RootTurn);
        assert_eq!(identity.root_session_id, "root");
        assert_eq!(identity.root_turn_id, "turn-1");
        assert_eq!(identity.session_id.as_deref(), Some("root"));
        assert_eq!(identity.turn_id.as_deref(), Some("turn-1"));
    }

    /// `preserves immediate parent and root-turn lineage for nested work`.
    #[test]
    fn preserves_immediate_parent_and_root_turn_lineage_for_nested_work() {
        let root = ActivityWorkIdentityV1 {
            extra: Default::default(),
            call_id: None,
            id: "root:fixture".into(),
            kind: ActivityWorkKind::RootTurn,
            label: None,
            name: None,
            parent_id: None,
            root_session_id: "root".into(),
            root_turn_id: "turn-1".into(),
            session_id: Some("root".into()),
            turn_id: Some("turn-1".into()),
        };
        let child = derive_child_work_identity(
            "call-a",
            ActivityWorkKind::Subagent,
            None,
            "research",
            "root",
            "turn-1",
            &root,
        );
        let grandchild = derive_child_work_identity(
            "call-b",
            ActivityWorkKind::Subagent,
            None,
            "tester",
            "child-a",
            "child-turn",
            &child,
        );

        let hex = grandchild.id.strip_prefix("work:").expect("work: prefix");
        assert!(is_sha256_hex(hex), "{}", grandchild.id);
        assert_eq!(grandchild.parent_id.as_deref(), Some(child.id.as_str()));
        assert_eq!(grandchild.root_session_id, "root");
        assert_eq!(grandchild.root_turn_id, "turn-1");
    }

    /// `keeps colon-containing root tuples distinct`.
    #[test]
    fn keeps_colon_containing_root_tuples_distinct() {
        let first = derive_root_turn_work_identity("a:b", "c");
        let second = derive_root_turn_work_identity("a", "b:c");
        assert_ne!(first.id, second.id);
    }

    /// `keeps colon-containing child tuples distinct`.
    #[test]
    fn keeps_colon_containing_child_tuples_distinct() {
        let parent_work = ActivityWorkIdentityV1 {
            extra: Default::default(),
            call_id: None,
            id: "root:fixture".into(),
            kind: ActivityWorkKind::RootTurn,
            label: None,
            name: None,
            parent_id: None,
            root_session_id: "root".into(),
            root_turn_id: "turn".into(),
            session_id: None,
            turn_id: None,
        };
        let first = derive_child_work_identity(
            "d",
            ActivityWorkKind::Subagent,
            None,
            "first",
            "a:b",
            "c",
            &parent_work,
        );
        let second = derive_child_work_identity(
            "d",
            ActivityWorkKind::Subagent,
            None,
            "second",
            "a",
            "b:c",
            &parent_work,
        );
        assert_ne!(first.id, second.id);
    }
}
