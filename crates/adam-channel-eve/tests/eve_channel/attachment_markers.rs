//! Public create and continue routes reject normalized private markers before authored delivery.
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use adam_channel_eve::EveMessageResult;
use adam_protocol::{FileData, UserContent, UserContentPart};
use http::{Method, StatusCode};
use serde_json::{Value, json};

use crate::support::{Harness, error_of, json_request, none_input};

fn marker_variants() -> Vec<String> {
    ["eve-url", "eve-sandbox", "eve-attachment", "telegram-file"]
        .into_iter()
        .flat_map(|scheme| {
            let mixed: String = scheme
                .chars()
                .enumerate()
                .map(|(i, c)| {
                    if i % 2 == 0 {
                        c.to_ascii_uppercase()
                    } else {
                        c
                    }
                })
                .collect();
            [scheme.to_string(), scheme.to_uppercase(), mixed]
                .into_iter()
                .flat_map(|scheme| {
                    [
                        "",
                        " ",
                        "\t\r\n",
                        "\u{a0}",
                        "\u{2003}",
                        "\u{feff}",
                        "\u{2028}\u{2029}",
                    ]
                    .into_iter()
                    .map(move |prefix| format!("{prefix}{scheme}:opaque-private-ref"))
                })
        })
        .collect()
}
fn ordinary_data() -> Vec<&'static str> {
    vec![
        "aGk=",
        "data:text/plain;base64,aGk=",
        "https://files.example/document.txt",
        "http://files.example/eve-url:document",
        "literal eve-url: in a document",
        "eve-url-other:opaque",
        "eve-url :opaque",
        "chat-sdk-file:opaque",
        "linq-file:opaque",
        "💾eve-url:opaque",
    ]
}
fn payload(data: &str) -> Value {
    json!({"message":[{"type":"file","data":data,"filename":"document.txt","mediaType":"text/plain"}]})
}
fn harness() -> (Harness, Arc<AtomicUsize>) {
    let calls = Arc::new(AtomicUsize::new(0));
    let input = none_input().on_message({
        let calls = calls.clone();
        move |_, _| {
            calls.fetch_add(1, Ordering::SeqCst);
            async { Ok(EveMessageResult::default()) }
        }
    });
    (Harness::new(input), calls)
}
fn assert_data(message: &UserContent, expected: &str) {
    let UserContent::Parts(parts) = message else {
        panic!("file parts")
    };
    assert!(
        matches!(&parts[0],UserContentPart::File{data:FileData::Text(data),..}if data==expected),
        "ordinary file data must stay unchanged: {message:?}"
    );
}

#[tokio::test]
async fn public_create_rejects_private_marker_variants_and_preserves_ordinary_data() {
    let (harness, calls) = harness();
    for data in marker_variants() {
        let response = harness
            .fire(
                Method::POST,
                "/eve/v1/session",
                json_request(
                    "https://eve.test/eve/v1/session",
                    &payload(&data).to_string(),
                ),
            )
            .await;
        assert_eq!(response.status, StatusCode::BAD_REQUEST, "{data:?}");
        assert!(error_of(&response).contains("internal ref scheme"));
        assert!(!error_of(&response).contains("opaque-private-ref"));
    }
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert!(harness.created().is_empty());
    assert!(harness.runtime.commands().is_empty());
    for (index, data) in ordinary_data().into_iter().enumerate() {
        let response = harness
            .fire(
                Method::POST,
                "/eve/v1/session",
                json_request(
                    "https://eve.test/eve/v1/session",
                    &payload(data).to_string(),
                ),
            )
            .await;
        assert_eq!(
            response.status,
            StatusCode::ACCEPTED,
            "{data:?}: {}",
            error_of(&response)
        );
        assert_data(
            harness.created()[index].input.message.as_ref().unwrap(),
            data,
        );
    }
    assert_eq!(calls.load(Ordering::SeqCst), ordinary_data().len());
}

#[tokio::test]
async fn public_continue_rejects_private_marker_variants_and_preserves_ordinary_data() {
    let (harness, calls) = harness();
    for data in marker_variants() {
        let response = harness.continue_session(payload(&data)).await;
        assert_eq!(response.status, StatusCode::BAD_REQUEST, "{data:?}");
        assert!(error_of(&response).contains("internal ref scheme"));
        assert!(!error_of(&response).contains("opaque-private-ref"));
    }
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert!(harness.runtime.commands().is_empty());
    assert!(harness.created().is_empty());
    for (index, data) in ordinary_data().into_iter().enumerate() {
        let response = harness.continue_session(payload(data)).await;
        assert_eq!(
            response.status,
            StatusCode::ACCEPTED,
            "{data:?}: {}",
            error_of(&response)
        );
        assert_data(
            harness.runtime.sends()[index]
                .payload
                .message
                .as_ref()
                .unwrap(),
            data,
        );
    }
    assert_eq!(calls.load(Ordering::SeqCst), ordinary_data().len());
    assert!(harness.created().is_empty());
}
