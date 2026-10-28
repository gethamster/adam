//! Exercise the emitted event, not a second implementation of author selection.
use std::sync::Arc;

use adam_context::{ContextContainer, keys::AUTH_KEY, scoped, share};
use adam_harness::{
    emission::emit_turn_preamble,
    emission_state::HarnessEmissionState,
    types::{HarnessEmitFn, StepInput},
};
use adam_protocol::{SessionAuthContext, StreamEventBody};
use parking_lot::Mutex;
use serde_json::json;

#[tokio::test]
async fn studio_messages_keep_the_verified_actor_as_their_author() {
    for (authenticator, expected) in [
        ("studio-service", Some("verified-member")),
        ("another-service", None),
    ] {
        let auth: SessionAuthContext = serde_json::from_value(json!({
            "authenticator": authenticator,
            "issuer": "studio",
            "principalType": "service",
            "principalId": "studio:organization:conversation",
            "attributes": { "studio_actor_id": "verified-member" },
        }))
        .unwrap();
        let mut context = ContextContainer::new();
        context.set(&AUTH_KEY, Some(auth));
        let events = Arc::new(Mutex::new(Vec::new()));
        let recorded = events.clone();
        let emit: HarnessEmitFn = Arc::new(move |event, _| {
            recorded.lock().push(event);
            Box::pin(async { Ok(()) })
        });
        let input: StepInput = serde_json::from_value(json!({ "message": "hello" })).unwrap();
        scoped(
            share(context),
            emit_turn_preamble(
                &emit,
                &input,
                &HarnessEmissionState::default(),
                Vec::new(),
                None,
                None,
            ),
        )
        .await
        .unwrap();
        let events = events.lock();
        let messages: Vec<_> = events
            .iter()
            .filter_map(|event| match event {
                StreamEventBody::MessageReceived(message) => Some(message),
                _ => None,
            })
            .collect();
        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0].author_id.as_deref(), expected);
    }
}
