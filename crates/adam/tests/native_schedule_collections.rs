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
