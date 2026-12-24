//! Two prompts of one step that a person answers one after the other.
#[path = "held_request_admission/answers_apart.rs"]
mod answers_apart;
#[path = "held_request_admission/fixture.rs"]
mod fixture;
use fixture::*;

#[tokio::test]
async fn answers_that_arrive_one_after_the_other_all_count() {
    let (audit, gates) = installed().await;
    answers_apart::check(audit, gates).await;
}
