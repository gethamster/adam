//! Conversations from before each speaker had turns of their own, taken over by an updated host.
#[path = "held_request_admission/earlier_speakers.rs"]
mod earlier_speakers;
#[path = "held_request_admission/fixture.rs"]
mod fixture;
use fixture::*;

#[tokio::test]
async fn conversations_from_before_each_speaker_had_turns_go_on() {
    let (audit, gates) = installed().await;
    earlier_speakers::check(audit, gates).await;
}
