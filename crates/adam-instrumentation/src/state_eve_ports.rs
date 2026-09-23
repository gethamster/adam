//! 1:1 ports of eve's `instrumentation/state.test.ts`.
//!
//! Not ported here:
//! - "rejects values that cannot survive serialization": a slot stores a `serde_json::Value`, so
//!   a `Date` or other non-JSON value is a Rust type error.
//! - "preserves state from a discarded step" and "preserves only observability state owned by
//!   committed background tasks": both cover `shared/serialized-observability-state.ts`, which
//!   adam implements in `adam-session` (`cancelled_model_call_batch.rs`,
//!   `session/turn_step_result.rs`), not in this crate.

use adam_context::container::{ContextContainer, SharedContext, scoped, share};
use adam_context::serialize::{deserialize_context, serialize_context};
use serde_json::{Value, json};

use crate::lifecycle::{InstrumentationAttemptScope, action_idempotency_key};
use crate::state::*;

fn fresh() -> SharedContext {
    share(ContextContainer::new())
}

async fn restore(context: &SharedContext) -> SharedContext {
    let data = serialize_context(&context.lock()).expect("context serializes");
    share(
        deserialize_context(data)
            .await
            .expect("context deserializes"),
    )
}

fn slot(provider: &str, key: &str) -> InstrumentationStateSlot {
    instrumentation_state_slot(provider, key, InstrumentationStateOwner::default())
}

fn attempt_owner(attempt_id: &str) -> InstrumentationStateOwner {
    InstrumentationStateOwner {
        attempt_id: Some(attempt_id.to_string()),
        ..Default::default()
    }
}

fn scope() -> InstrumentationAttemptScope {
    serde_json::from_value(json!({
        "attemptId": "session-1:turn-1:0:0",
        "attemptIndex": 0,
        "sessionId": "session-1",
        "stepIndex": 0,
        "turnId": "turn-1",
    }))
    .expect("scope deserializes")
}

#[tokio::test]
async fn survives_a_serialized_step_boundary() {
    let context = fresh();
    scoped(context.clone(), async {
        instrumentation_state_slot("sink", "model:1", attempt_owner("attempt-1"))
            .set(Some(json!({ "rowId": "row-1" })));
    })
    .await;
    let restored = restore(&context).await;
    scoped(restored, async {
        assert_eq!(
            slot("sink", "model:1").get(),
            Some(json!({ "rowId": "row-1" }))
        );
    })
    .await;
}

#[tokio::test]
async fn isolates_providers_and_operations() {
    scoped(fresh(), async {
        slot("a", "turn:1").set(Some(json!("a-1")));
        slot("b", "turn:1").set(Some(json!("b-1")));
        slot("a", "turn:2").set(Some(json!("a-2")));
        assert_eq!(slot("a", "turn:1").get(), Some(json!("a-1")));
        assert_eq!(slot("b", "turn:1").get(), Some(json!("b-1")));
        assert_eq!(slot("a", "turn:2").get(), Some(json!("a-2")));
    })
    .await;
}

#[tokio::test]
async fn correlates_same_turn_actions_with_their_stored_attempt_scopes() {
    let first = scope();
    let second = InstrumentationAttemptScope {
        attempt_id: "session-1:turn-1:1:0".into(),
        step_index: 1,
        ..scope()
    };
    let first_key = action_idempotency_key(&first.session_id, &first.turn_id, "call-1");
    let second_key = action_idempotency_key(&second.session_id, &second.turn_id, "call-2");
    scoped(fresh(), async {
        remember_instrumentation_action_scope(&first_key, first.clone());
        remember_instrumentation_action_scope(&second_key, second.clone());

        let taken = take_instrumentation_action_scope_for_call(&second.session_id, "call-2")
            .expect("second correlation");
        assert_eq!(taken.idempotency_key, second_key);
        assert_eq!(taken.scope, second);
        let taken = take_instrumentation_action_scope_for_call(&first.session_id, "call-1")
            .expect("first correlation");
        assert_eq!(taken.idempotency_key, first_key);
        assert_eq!(taken.scope, first);
    })
    .await;
}

#[tokio::test]
async fn keeps_a_background_action_across_turn_cleanup_until_its_task_settles() {
    let action_key = action_idempotency_key("session-1", "turn-1", "call-1");
    let scope = scope();
    let context = fresh();
    scoped(context.clone(), async {
        remember_instrumentation_action_scope(&action_key, scope.clone());
        remember_instrumentation_background_task_for_call(&scope.session_id, "call-1", "task-1");
        instrumentation_state_slot(
            "sink",
            &action_key,
            InstrumentationStateOwner {
                session_id: Some(scope.session_id.clone()),
                turn_id: Some(scope.turn_id.clone()),
                ..Default::default()
            },
        )
        .set(Some(json!("open")));
    })
    .await;

    let serialized = serialize_context(&context.lock()).expect("context serializes");
    assert_eq!(
        serialized["eve.harness.instrumentationActionScopes"],
        json!({ action_key.clone(): { "scope": scope, "taskId": "task-1" } })
    );
    assert!(!serialized.contains_key("eve.harness.instrumentationBackgroundTasks"));
    let restored = share(
        deserialize_context(serialized)
            .await
            .expect("context deserializes"),
    );
    scoped(restored, async {
        assert!(
            take_instrumentation_action_scopes(&scope.session_id, Some(&scope.turn_id)).is_empty()
        );
        release_all_instrumentation_turn_state(&scope.session_id, Some(&scope.turn_id));
        assert_eq!(slot("sink", &action_key).get(), Some(json!("open")));
        assert!(find_instrumentation_action_scope_for_call(&scope.session_id, "call-1").is_some());
        let taken = take_instrumentation_action_scope_for_task("task-1").expect("task correlation");
        assert_eq!(taken.idempotency_key, action_key);
        assert_eq!(taken.scope, scope);
        assert!(find_instrumentation_action_scope_for_call(&scope.session_id, "call-1").is_none());
    })
    .await;
}

#[tokio::test]
async fn deserializes_the_previous_scope_only_action_state() {
    let scope = scope();
    let action_key = action_idempotency_key(&scope.session_id, &scope.turn_id, "call-1");
    let data = json!({ "eve.harness.instrumentationActionScopes": { action_key.clone(): scope } });
    let Value::Object(data) = data else {
        unreachable!()
    };
    let restored = share(
        deserialize_context(data)
            .await
            .expect("context deserializes"),
    );
    scoped(restored, async {
        let found = find_instrumentation_action_scope_for_call(&scope.session_id, "call-1")
            .expect("scope-only record restores");
        assert_eq!(found.idempotency_key, action_key);
        assert_eq!(found.scope, scope);
    })
    .await;
}

#[tokio::test]
async fn revokes_late_reads_and_writes() {
    scoped(fresh(), async {
        let mut lease = slot("sink", "turn:1");
        lease.set(Some(json!("before")));
        lease.revoke();
        lease.set(Some(json!("after")));
        assert_eq!(lease.get(), None);
        assert_eq!(slot("sink", "turn:1").get(), Some(json!("before")));
    })
    .await;
}

#[tokio::test]
async fn does_not_expose_mutable_durable_state_through_a_retained_read() {
    // eve freezes the retained read; in Rust `get` hands back an owned copy, so mutating either
    // the value that was set or the value that was read never reaches durable state.
    scoped(fresh(), async {
        let mut original = json!({ "nested": { "count": 1 } });
        let mut lease = slot("sink", "turn:1");
        lease.set(Some(original.clone()));
        original["nested"]["count"] = json!(2);

        let mut retained = lease.get().expect("retained read");
        lease.revoke();
        retained["nested"]["count"] = json!(3);

        assert_eq!(
            slot("sink", "turn:1").get(),
            Some(json!({ "nested": { "count": 1 } }))
        );
    })
    .await;
}

#[tokio::test]
async fn releases_exact_and_attempt_owned_state() {
    scoped(fresh(), async {
        instrumentation_state_slot("sink", "model:1", attempt_owner("attempt-1"))
            .set(Some(json!("one")));
        instrumentation_state_slot("sink", "model:2", attempt_owner("attempt-2"))
            .set(Some(json!("two")));
        release_all_instrumentation_state("model:2");
        release_all_instrumentation_attempt_state("attempt-1");
        assert_eq!(slot("sink", "model:1").get(), None);
        assert_eq!(slot("sink", "model:2").get(), None);
    })
    .await;
}

#[tokio::test]
async fn persists_abandonment_across_serialization() {
    let context = fresh();
    scoped(context.clone(), async {
        abandon_instrumentation_state("sink", "model:1", attempt_owner("attempt-1"));
    })
    .await;
    let restored = restore(&context).await;
    scoped(restored, async {
        assert!(is_instrumentation_state_abandoned("sink", "model:1"));
    })
    .await;
}
