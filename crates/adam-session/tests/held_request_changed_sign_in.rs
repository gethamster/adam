//! Text and an answer that reach a held request together, from one person whose sign-in changed.
#[path = "held_request_admission/changed_sign_in.rs"]
mod changed_sign_in;
#[path = "held_request_admission/fixture.rs"]
mod fixture;
use fixture::*;

#[tokio::test]
async fn text_and_answer_both_count_when_the_sign_in_changed_and_earlier_sessions_go_on() {
    let (audit, gates) = installed().await;
    changed_sign_in::check(audit, gates).await;
}
