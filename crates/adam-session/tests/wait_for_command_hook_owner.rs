//! The `waitForCommandHookOwner` cases of eve's `execution/workflow-runtime.test.ts`, against
//! adam's [`wait_for_task_command_owner`] (the only command-owner lookup adam has; it runs as a
//! journaled step of the parent).
//!
//! eve mocks `getHookByToken`; here the owner is a real run parked on the command token, and the
//! storage outage is an [`support::observed_store::ObservedStore`] hook-read fault. adam's hooks
//! carry no encrypted metadata, so "without hydrating hook metadata" holds by construction: the
//! lookup returns the owning run id alone.

#[path = "support/mod.rs"]
mod support;

use adam_session::tasks::parent::run_parent::wait_for_task_command_owner;
use serde_json::{Value as JsonValue, json};

async fn owner_of(world: &support::World, run_id: &str, token: &'static str) -> JsonValue {
    let handle = support::start_ctx(&world.engine, run_id, move |ctx| async move {
        Ok(match wait_for_task_command_owner(&ctx, token).await {
            Ok(owner) => json!({ "owner": owner }),
            Err(error) => json!({ "error": error.to_string() }),
        })
    })
    .await;
    world.drive(handle.run_id(), 400).await;
    handle
        .return_value()
        .await
        .expect("the lookup run completes")
}

#[tokio::test]
async fn resolves_the_winning_run_without_hydrating_hook_metadata() {
    let world = support::World::new();
    support::seed_hook_gated_run(&world.engine, "winning-run", "task:token").await;

    let result = owner_of(&world, "lookup", "task:token").await;

    assert_eq!(result, json!({ "owner": "winning-run" }));
}

#[tokio::test]
async fn does_not_turn_storage_failures_into_missing_ownership() {
    let world = support::World::new();
    support::seed_hook_gated_run(&world.engine, "winning-run", "task:token").await;
    world.store.fail_hook_reads("backing store unavailable");

    let result = owner_of(&world, "lookup", "task:token").await;

    let error = result["error"].as_str().unwrap_or_else(|| {
        panic!("a storage failure must not read as missing ownership: {result}")
    });
    assert!(error.contains("backing store unavailable"), "{error}");
}
