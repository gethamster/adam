//! Real authenticated native Schedules management, configured HTTP pull, creator revalidation
//! and file-SQLite reopen. Remote service records/leases are fixture-owned; native state is not.
#[path = "native_schedule_collections/host.rs"]
mod host;
#[path = "native_schedule_collections/model.rs"]
mod model;
#[path = "native_schedule_collections/provider.rs"]
mod provider;
#[path = "native_schedule_collections/scenarios.rs"]
mod scenarios;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_schedule_collection_creator_and_pull_contract() {
    scenarios::run().await;
}

#[path = "native_schedule_collections/idempotent_sends.rs"]
mod idempotent_sends;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_schedule_occurrence_send_identity_survives_retry_and_cold_reopen() {
    idempotent_sends::run().await;
}

#[cfg(feature = "channel-slack")]
#[path = "native_schedule_collections/keyed_threadless_sends.rs"]
mod keyed_threadless_sends;

#[cfg(feature = "channel-slack")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_signed_generic_and_static_keyed_slack_sends_share_native_owners() {
    keyed_threadless_sends::run().await;
}

#[path = "native_schedule_collections/named_scopes.rs"]
mod named_scopes;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_named_schedule_scopes_isolate_policy_namespace_and_queue_loading() {
    named_scopes::run().await;
}
