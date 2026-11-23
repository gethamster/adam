//! `describe("eveChannel — create session idempotency")`, `"… create session (text)"`,
//! `"… create session (UserContent array)"`, `"… uploadPolicy enforcement"`, and
//! `"… auth array shape"`.

use std::sync::Arc;

use adam_channel::upload_policy::{AllowedMediaTypes, UploadPolicyInput};
use adam_channel_auth::AuthFn;
use adam_channel_eve::EveChannelInput;
use adam_protocol::{RunMode, SessionCapabilities, UserContent};
use base64::Engine;
use http::StatusCode;
use parking_lot::Mutex;
use serde_json::{Value as JsonValue, json};

use crate::support::{
    Harness, SESSION_ID, accepted_auth, assert_matches, auth_context, body_json, error_of,
    none_input, returning, skipping,
};

fn b64(bytes: &[u8]) -> String {
    base64::engine::general_purpose::STANDARD.encode(bytes)
}

fn file_part(data: &str, filename: Option<&str>, media_type: &str) -> JsonValue {
    let mut part = json!({ "data": data, "mediaType": media_type, "type": "file" });
    if let Some(filename) = filename {
        part["filename"] = json!(filename);
    }
    part
}

fn message_json(harness: &Harness) -> JsonValue {
    let created = harness.created();
    assert_eq!(created.len(), 1, "exactly one session was created");
    serde_json::to_value(created[0].input.message.as_ref().expect("message")).unwrap()
}

fn is_op_token(token: &str) -> bool {
    token
        .strip_prefix("eve:op:")
        .is_some_and(|hex| hex.len() == 32 && hex.bytes().all(|b| b.is_ascii_hexdigit()))
}

async fn rejects_create(body: JsonValue) -> (Harness, StatusCode, String) {
    let harness = Harness::new(none_input());
    let response = harness.create(body).await;
    let status = response.status;
    let error = error_of(&response);
    assert!(harness.created().is_empty(), "nothing was dispatched");
    (harness, status, error)
}

// ---------------------------------------------------------------------------------------------
// create session idempotency

/// "creates once for an operation id and uses it as the continuation token"
#[tokio::test]
async fn creates_once_for_an_operation_id_and_uses_it_as_the_continuation_token() {
    let harness = Harness::new(EveChannelInput::new(vec![returning(accepted_auth())]));
    let response = harness
        .create(json!({ "message": "hi", "operationId": "operation-1" }))
        .await;
    assert_eq!(response.status, StatusCode::ACCEPTED);
    assert_eq!(body_json(&response)["operationId"], "operation-1");
    let token = harness.created()[0].continuation_token.clone().unwrap();
    assert!(is_op_token(&token), "{token}");
    let resolved = harness.runtime.resolved.lock().clone();
    assert_eq!(resolved.len(), 1);
    assert!(resolved[0].ends_with(&token), "{resolved:?}");
}

/// "returns the existing child for a replayed operation without dispatching again"
#[tokio::test]
async fn returns_the_existing_child_for_a_replayed_operation_without_dispatching_again() {
    let harness = Harness::new(EveChannelInput::new(vec![returning(accepted_auth())]))
        .with_active_session("child-1");
    let response = harness
        .create(json!({ "message": "hi", "operationId": "operation-1" }))
        .await;
    assert_eq!(response.status, StatusCode::ACCEPTED);
    assert_matches(
        &body_json(&response),
        &json!({ "ok": true, "sessionId": "child-1" }),
    );
    assert_eq!(body_json(&response)["operationId"], "operation-1");
    assert!(harness.created().is_empty());
}

/// "scopes the operation token to the complete authenticated principal"
#[tokio::test]
async fn scopes_the_operation_token_to_the_complete_authenticated_principal() {
    async fn token_for(identity: JsonValue) -> Option<String> {
        let mut context = json!({
            "attributes": {},
            "authenticator": "test",
            "principalId": identity.get("principalId").cloned().unwrap_or(json!("caller")),
            "principalType": identity.get("principalType").cloned().unwrap_or(json!("service")),
        });
        for key in ["issuer", "subject"] {
            if let Some(value) = identity.get(key) {
                context[key] = value.clone();
            }
        }
        let harness = Harness::new(EveChannelInput::new(vec![returning(auth_context(context))]));
        harness
            .create(json!({ "message": "hi", "operationId": "operation-1" }))
            .await;
        harness.created()[0].continuation_token.clone()
    }

    let original = token_for(json!({ "issuer": "issuer-a" })).await;
    assert!(original.is_some());
    assert_ne!(token_for(json!({ "issuer": "issuer-b" })).await, original);
    assert_ne!(
        token_for(json!({ "issuer": "issuer-a", "principalType": "user" })).await,
        original
    );
    assert_ne!(
        token_for(json!({ "issuer": "issuer-a", "principalId": "other" })).await,
        original
    );
    assert_eq!(
        token_for(json!({ "issuer": "issuer-a", "subject": "different-provenance" })).await,
        original
    );
}

/// "rejects operation ids for anonymous callers"
#[tokio::test]
async fn rejects_operation_ids_for_anonymous_callers() {
    let (_, status, _) =
        rejects_create(json!({ "message": "hi", "operationId": "operation-1" })).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
}

/// "rejects a non-string operation id"
#[tokio::test]
async fn rejects_a_non_string_operation_id() {
    let (_, status, _) = rejects_create(json!({ "message": "hi", "operationId": 42 })).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
}

/// "passes no continuation token when no operation id is supplied"
#[tokio::test]
async fn passes_no_continuation_token_when_no_operation_id_is_supplied() {
    let harness = Harness::new(none_input());
    harness.create(json!({ "message": "hi" })).await;
    assert_eq!(harness.created()[0].continuation_token, None);
    assert!(harness.runtime.resolved.lock().is_empty());
}

// ---------------------------------------------------------------------------------------------
// create session (text)

/// "returns a structured 500 when session creation fails"
#[tokio::test]
async fn returns_a_structured_500_when_session_creation_fails() {
    let harness = Harness::new(none_input());
    *harness.create_error.lock() = Some("backing store outage");
    let response = harness.create(json!({ "message": "hi" })).await;
    assert_eq!(response.status, StatusCode::INTERNAL_SERVER_ERROR);
    assert_matches(
        &body_json(&response),
        &json!({ "error": "Failed to create the session.", "ok": false }),
    );
}

/// "accepts a plain-string message and opens a new session"
#[tokio::test]
async fn accepts_a_plain_string_message_and_opens_a_new_session() {
    let harness = Harness::new(none_input());
    let response = harness.create(json!({ "message": "hi" })).await;
    assert_eq!(response.status, StatusCode::ACCEPTED);
    assert_eq!(message_json(&harness), json!("hi"));
}

/// Extra coverage of the `mode: "task"` request field; eve's current `eve.test.ts` HEAD has no
/// dedicated case for this (its `mode` field has no test of its own).
#[tokio::test]
async fn accepts_task_mode_for_callback_driven_session_creation() {
    let harness = Harness::new(none_input());
    let response = harness
        .create(json!({ "message": "hi", "mode": "task" }))
        .await;
    assert_eq!(response.status, StatusCode::ACCEPTED);
    assert_eq!(harness.created()[0].mode, RunMode::Task);
}

/// "accepts an explicit empty capability set for conversation sessions"
#[tokio::test]
async fn accepts_an_explicit_empty_capability_set_for_conversation_sessions() {
    let harness = Harness::new(none_input());
    let response = harness
        .create(json!({ "capabilities": {}, "message": "hi", "mode": "conversation" }))
        .await;
    assert_eq!(response.status, StatusCode::ACCEPTED);
    let run = &harness.created()[0];
    assert_eq!(
        run.capabilities,
        Some(SessionCapabilities {
            request_input: None
        })
    );
    assert_eq!(run.mode, RunMode::Conversation);
}

/// "accepts remote-agent callback metadata for conversation sessions"
#[tokio::test]
async fn accepts_remote_agent_callback_metadata_for_conversation_sessions() {
    let harness = Harness::new(none_input());
    let callback = json!({
        "callId": "call-1",
        "subagentName": "research",
        "token": "tok123",
        "url": "https://caller.example.com/eve/v1/callback/tok123",
    });
    let response = harness
        .create(json!({ "callback": callback, "message": "hi", "mode": "conversation" }))
        .await;
    assert_eq!(response.status, StatusCode::ACCEPTED);
    let run = &harness.created()[0];
    assert_matches(
        &serde_json::to_value(run.callback.as_ref().unwrap()).unwrap(),
        &callback,
    );
    assert_eq!(run.mode, RunMode::Conversation);
}

/// "accepts callback metadata whose URL is mounted behind a public route prefix"
#[tokio::test]
async fn accepts_callback_metadata_whose_url_is_mounted_behind_a_public_route_prefix() {
    let harness = Harness::new(none_input());
    let response = harness
        .create(json!({
            "callback": {
                "callId": "call-1",
                "subagentName": "research",
                "token": "tok123",
                "url": "https://caller.example.com/eve/support/v1/callback/tok123",
            },
            "message": "hi",
            "mode": "task",
        }))
        .await;
    assert_eq!(response.status, StatusCode::ACCEPTED);
    assert_eq!(harness.created().len(), 1);
}

/// "rejects callback metadata without a call id"
#[tokio::test]
async fn rejects_callback_metadata_without_a_call_id() {
    let (_, status, error) = rejects_create(json!({
        "callback": {
            "subagentName": "research",
            "token": "tok123",
            "url": "https://caller.example.com/eve/v1/callback/tok123",
        },
        "message": "hi",
        "mode": "task",
    }))
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(error.contains("callId"), "{error}");
}

/// "rejects callback metadata whose URL token does not match the token field"
#[tokio::test]
async fn rejects_callback_metadata_whose_url_token_does_not_match_the_token_field() {
    let (_, status, error) = rejects_create(json!({
        "callback": {
            "callId": "call-1",
            "subagentName": "research",
            "token": "tok123",
            "url": "https://caller.example.com/eve/v1/callback/other-token",
        },
        "message": "hi",
        "mode": "task",
    }))
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(
        error.contains("Callback url token must match callback token"),
        "{error}"
    );
}

/// "rejects callback metadata with extra fields"
#[tokio::test]
async fn rejects_callback_metadata_with_extra_fields() {
    let (_, status, error) = rejects_create(json!({
        "callback": {
            "callId": "call-1",
            "extra": true,
            "subagentName": "research",
            "token": "tok123",
            "url": "https://caller.example.com/eve/v1/callback/tok123",
        },
        "message": "hi",
        "mode": "task",
    }))
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(error.contains("Unrecognized key"), "{error}");
}

/// Extra coverage of the `mode` request field's validation; eve's current `eve.test.ts` HEAD has
/// no dedicated case for this (its `mode` field has no test of its own).
#[tokio::test]
async fn rejects_invalid_create_session_modes() {
    let (_, status, error) = rejects_create(json!({ "message": "hi", "mode": "background" })).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(error.contains("mode"), "{error}");
}

/// "converts clientContext with a create-session message"
#[tokio::test]
async fn converts_clientcontext_with_a_create_session_message() {
    let harness = Harness::new(none_input());
    let response = harness
        .create(json!({
            "clientContext": { "selectedWord": "jazz" },
            "message": "What word is selected?",
        }))
        .await;
    assert_eq!(response.status, StatusCode::ACCEPTED);
    let run = &harness.created()[0];
    assert_eq!(
        run.input.message,
        Some(UserContent::text("What word is selected?"))
    );
    assert_eq!(
        run.input.client_context,
        Some(vec![
            "Client context:\n{\"selectedWord\":\"jazz\"}".to_string()
        ])
    );
}

/// "forwards outputSchema with a create-session message"
#[tokio::test]
async fn forwards_outputschema_with_a_create_session_message() {
    let harness = Harness::new(none_input());
    let output_schema = json!({
        "properties": { "title": { "type": "string" } },
        "required": ["title"],
        "type": "object",
    });
    let response = harness
        .create(json!({ "message": "Summarize", "outputSchema": output_schema }))
        .await;
    assert_eq!(response.status, StatusCode::ACCEPTED);
    let run = &harness.created()[0];
    assert_eq!(run.input.message, Some(UserContent::text("Summarize")));
    assert_eq!(
        run.input.output_schema.clone().map(JsonValue::Object),
        Some(output_schema)
    );
    assert_eq!(run.input.context, None);
    assert_eq!(run.input.client_context, None);
}

/// "rejects invalid create-session outputSchema values"
#[tokio::test]
async fn rejects_invalid_create_session_outputschema_values() {
    let (_, status, error) =
        rejects_create(json!({ "message": "Summarize", "outputSchema": [] })).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(error.contains("outputSchema"), "{error}");
}

/// "converts string-array clientContext into ordered context strings"
#[tokio::test]
async fn converts_string_array_clientcontext_into_ordered_context_strings() {
    let harness = Harness::new(none_input());
    let response = harness
        .create(json!({
            "clientContext": ["route: /editor", "selection: jazz"],
            "message": "What word is selected?",
        }))
        .await;
    assert_eq!(response.status, StatusCode::ACCEPTED);
    assert_eq!(
        harness.created()[0].input.client_context,
        Some(vec![
            "Client context:\nroute: /editor".to_string(),
            "Client context:\nselection: jazz".to_string(),
        ])
    );
}

/// "rejects invalid create-session clientContext"
#[tokio::test]
async fn rejects_invalid_create_session_clientcontext() {
    let (_, status, error) =
        rejects_create(json!({ "clientContext": [42], "message": "hi" })).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(error.contains("clientContext"), "{error}");
}

/// "treats an empty string as a missing message"
#[tokio::test]
async fn treats_an_empty_string_as_a_missing_message() {
    let (_, status, _) = rejects_create(json!({ "message": "" })).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
}

/// "rejects invalid JSON bodies with 400"
#[tokio::test]
async fn rejects_invalid_json_bodies_with_400() {
    let harness = Harness::new(none_input());
    let response = harness
        .fire(
            http::Method::POST,
            "/eve/v1/session",
            crate::support::json_request("https://example.com/eve/v1/session", "not-json"),
        )
        .await;
    assert_eq!(response.status, StatusCode::BAD_REQUEST);
    assert!(harness.created().is_empty());
}

/// "rejects non-object payloads with 400"
#[tokio::test]
async fn rejects_non_object_payloads_with_400() {
    let (_, status, _) = rejects_create(json!(42)).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
}

// ---------------------------------------------------------------------------------------------
// create session (UserContent array)

/// "accepts a text+file UserContent array and forwards it to send"
#[tokio::test]
async fn accepts_a_text_file_usercontent_array_and_forwards_it_to_send() {
    let harness = Harness::new(none_input());
    let base64 = b64(b"id,name\n1,alpha\n");
    let response = harness
        .create(json!({
            "message": [
                { "type": "text", "text": "summarize this csv" },
                file_part(&base64, Some("report.csv"), "text/csv"),
            ],
        }))
        .await;
    assert_eq!(response.status, StatusCode::ACCEPTED);
    let message = message_json(&harness);
    let parts = message.as_array().expect("array content");
    assert_eq!(parts.len(), 2);
    assert_eq!(
        parts[0],
        json!({ "type": "text", "text": "summarize this csv" })
    );
    assert_eq!(parts[1]["type"], "file");
    assert_eq!(parts[1]["mediaType"], "text/csv");
    assert_eq!(parts[1]["filename"], "report.csv");
    assert_eq!(parts[1]["data"], json!(base64));
}

/// "accepts a data-URL payload and preserves it verbatim for the harness"
#[tokio::test]
async fn accepts_a_data_url_payload_and_preserves_it_verbatim_for_the_harness() {
    let harness = Harness::new(none_input());
    let data_url = "data:text/plain;base64,SGVsbG8=";
    let response = harness
        .create(json!({ "message": [file_part(data_url, None, "text/plain")] }))
        .await;
    assert_eq!(response.status, StatusCode::ACCEPTED);
    assert_eq!(message_json(&harness)[0]["data"], json!(data_url));
}

/// "treats an empty UserContent array as missing"
#[tokio::test]
async fn treats_an_empty_usercontent_array_as_missing() {
    let (_, status, _) = rejects_create(json!({ "message": [] })).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
}

/// "rejects a text part with an empty string"
#[tokio::test]
async fn rejects_a_text_part_with_an_empty_string() {
    let (_, status, error) =
        rejects_create(json!({ "message": [{ "type": "text", "text": "" }] })).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(error.contains("text"), "{error}");
}

/// "rejects a file part missing mediaType"
#[tokio::test]
async fn rejects_a_file_part_missing_mediatype() {
    let (_, status, error) =
        rejects_create(json!({ "message": [{ "type": "file", "data": "aGk=" }] })).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(error.contains("mediaType"), "{error}");
}

/// "rejects a file part whose data is not a string"
#[tokio::test]
async fn rejects_a_file_part_whose_data_is_not_a_string() {
    let (_, status, error) = rejects_create(json!({
        "message": [{ "type": "file", "mediaType": "text/csv", "data": { "oops": true } }],
    }))
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(error.contains("data"), "{error}");
}

/// "rejects a file part whose data carries a framework-internal ref scheme"
#[tokio::test]
async fn rejects_a_file_part_whose_data_carries_a_framework_internal_ref_scheme() {
    // The `eve-url:eve-sandbox:` gadget would otherwise be reconstituted by the staging
    // pipeline into an arbitrary sandbox file read before the model call.
    let (_, status, error) = rejects_create(json!({
        "message": [file_part(
            "eve-url:eve-sandbox:?path=/etc/passwd&size=1&type=image/png",
            None,
            "image/png",
        )],
    }))
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(error.contains("internal ref scheme"), "{error}");
}

/// "rejects a file part whose data is a bare internal sandbox ref"
#[tokio::test]
async fn rejects_a_file_part_whose_data_is_a_bare_internal_sandbox_ref() {
    let (_, status, _) = rejects_create(json!({
        "message": [file_part("eve-sandbox:?path=/etc/passwd", None, "image/png")],
    }))
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
}

/// "rejects unknown part types with a helpful error"
#[tokio::test]
async fn rejects_unknown_part_types_with_a_helpful_error() {
    let (_, status, error) = rejects_create(json!({ "message": [{ "type": "bogus" }] })).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(error.contains("bogus"), "{error}");
}

/// "rejects non-object message parts"
#[tokio::test]
async fn rejects_non_object_message_parts() {
    let (_, status, _) = rejects_create(json!({ "message": ["not-an-object"] })).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
}

/// "rejects a message field that is neither string nor array"
#[tokio::test]
async fn rejects_a_message_field_that_is_neither_string_nor_array() {
    let (_, status, error) = rejects_create(json!({ "message": 42 })).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(error.contains("string or an array"), "{error}");
}

// ---------------------------------------------------------------------------------------------
// uploadPolicy enforcement

fn policy(max_bytes: Option<u64>, allowed: Option<Vec<&str>>) -> UploadPolicyInput {
    UploadPolicyInput::Partial {
        max_bytes,
        allowed_media_types: allowed
            .map(|list| AllowedMediaTypes::List(list.into_iter().map(str::to_string).collect())),
    }
}

/// "rejects oversized attachments with 413 and a structured body"
#[tokio::test]
async fn rejects_oversized_attachments_with_413_and_a_structured_body() {
    let harness = Harness::new(none_input().upload_policy(policy(Some(4), None)));
    let response = harness
        .create(json!({
            "message": [
                { "type": "text", "text": "summarize" },
                file_part(&b64(b"hello world"), Some("big.txt"), "text/plain"),
            ],
        }))
        .await;
    assert_eq!(response.status, StatusCode::PAYLOAD_TOO_LARGE);
    assert!(harness.created().is_empty());
    let body = body_json(&response);
    let violations = body["violations"].as_array().unwrap();
    assert_eq!(violations.len(), 1);
    assert_matches(
        &violations[0],
        &json!({ "byteLength": 11, "filename": "big.txt", "kind": "too-large", "limit": 4 }),
    );
}

/// "rejects disallowed media types with 415 and the allowed list"
#[tokio::test]
async fn rejects_disallowed_media_types_with_415_and_the_allowed_list() {
    let harness = Harness::new(none_input().upload_policy(policy(None, Some(vec!["text/csv"]))));
    let response = harness
        .create(json!({ "message": [file_part("aGk=", Some("photo.png"), "image/png")] }))
        .await;
    assert_eq!(response.status, StatusCode::UNSUPPORTED_MEDIA_TYPE);
    assert_matches(
        &body_json(&response)["violations"][0],
        &json!({
            "allowedMediaTypes": ["text/csv"],
            "kind": "disallowed-media-type",
            "mediaType": "image/png",
        }),
    );
}

/// "accepts uploads that fit within the framework default (25 MB)"
#[tokio::test]
async fn accepts_uploads_that_fit_within_the_framework_default_25_mb() {
    let harness = Harness::new(none_input());
    let response = harness
        .create(json!({
            "message": [file_part(&b64(&vec![0u8; 16 * 1024]), Some("ok.bin"), "application/octet-stream")],
        }))
        .await;
    assert_eq!(response.status, StatusCode::ACCEPTED);
    assert_eq!(harness.created().len(), 1);
}

/// "enforces upload policy on ID-addressed follow-up requests as well"
#[tokio::test]
async fn enforces_upload_policy_on_id_addressed_follow_up_requests_as_well() {
    let harness = Harness::new(none_input().upload_policy(policy(Some(4), None)));
    let response = harness
        .continue_session(json!({
            "message": [file_part(&b64(b"too-big-for-policy"), Some("big.txt"), "text/plain")],
        }))
        .await;
    assert_eq!(response.status, StatusCode::PAYLOAD_TOO_LARGE);
    assert!(harness.runtime.commands().is_empty());
}

/// "checks media type before size when both fail"
#[tokio::test]
async fn checks_media_type_before_size_when_both_fail() {
    let harness = Harness::new(none_input().upload_policy(policy(Some(1), Some(vec!["text/csv"]))));
    let response = harness
        .create(json!({
            "message": [file_part(&b64(b"hello world"), Some("photo.png"), "image/png")],
        }))
        .await;
    assert_eq!(response.status, StatusCode::UNSUPPORTED_MEDIA_TYPE);
    assert_eq!(
        body_json(&response)["violations"][0]["kind"],
        "disallowed-media-type"
    );
}

// ---------------------------------------------------------------------------------------------
// auth array shape

fn plain_accepted() -> adam_protocol::SessionAuthContext {
    auth_context(json!({
        "attributes": {},
        "authenticator": "test-fixture",
        "principalId": "user-1",
        "principalType": "user",
    }))
}

fn recording(order: &Arc<Mutex<Vec<&'static str>>>, name: &'static str, accept: bool) -> AuthFn {
    let order = order.clone();
    AuthFn::new(move |_| {
        order.lock().push(name);
        async move { Ok(accept.then(plain_accepted)) }
    })
}

/// "walks the array in order, halting on the first SessionAuthContext"
#[tokio::test]
async fn walks_the_array_in_order_halting_on_the_first_sessionauthcontext() {
    let order = Arc::new(Mutex::new(Vec::new()));
    let harness = Harness::new(EveChannelInput::new(vec![
        recording(&order, "skip-null", false),
        recording(&order, "skip-undefined", false),
        recording(&order, "accept", true),
        recording(&order, "never", true),
    ]));
    let response = harness.create(json!({ "message": "hi" })).await;
    assert_eq!(response.status, StatusCode::ACCEPTED);
    assert_eq!(*order.lock(), vec!["skip-null", "skip-undefined", "accept"]);
    assert_eq!(harness.created()[0].auth, Some(plain_accepted()));
}

/// "rejects with 401 when an empty array is supplied"
#[tokio::test]
async fn rejects_with_401_when_an_empty_array_is_supplied() {
    let harness = Harness::new(EveChannelInput::new(Vec::new()));
    let response = harness.create(json!({ "message": "hi" })).await;
    assert_eq!(response.status, StatusCode::UNAUTHORIZED);
    assert_eq!(response.header("www-authenticate"), Some("Bearer"));
    assert!(harness.created().is_empty());
}

/// "rejects with 401 when every entry skips"
#[tokio::test]
async fn rejects_with_401_when_every_entry_skips() {
    let harness = Harness::new(EveChannelInput::new(vec![
        skipping(),
        skipping(),
        skipping(),
    ]));
    let response = harness.create(json!({ "message": "hi" })).await;
    assert_eq!(response.status, StatusCode::UNAUTHORIZED);
    assert!(harness.created().is_empty());
}

/// "still accepts a single AuthFn (not in an array)"
#[tokio::test]
async fn still_accepts_a_single_authfn_not_in_an_array() {
    let harness = Harness::new(EveChannelInput::new(vec![returning(plain_accepted())]));
    let response = harness.create(json!({ "message": "hi" })).await;
    assert_eq!(response.status, StatusCode::ACCEPTED);
    assert_eq!(harness.created()[0].auth, Some(plain_accepted()));
}

/// "propagates the resolved auth context onto send() for the continue route"
#[tokio::test]
async fn propagates_the_resolved_auth_context_onto_send_for_the_continue_route() {
    let harness = Harness::new(EveChannelInput::new(vec![
        skipping(),
        returning(plain_accepted()),
    ]));
    let response = harness
        .continue_session(json!({ "message": "follow-up" }))
        .await;
    assert_eq!(response.status, StatusCode::ACCEPTED);
    assert_eq!(
        harness.runtime.sends()[0].auth,
        Some(Some(plain_accepted()))
    );
    assert_eq!(harness.runtime.commands()[0].0, SESSION_ID);
}

#[tokio::test]
async fn declared_remote_protocol_refuses_before_any_native_create_side_effect() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    for version in [
        json!(1),
        json!(2),
        json!(3),
        json!(3.0),
        json!(4),
        json!(-1),
        json!(2.5),
    ] {
        let messages = Arc::new(AtomicUsize::new(0));
        let observed = messages.clone();
        let forwarders = Arc::new(AtomicUsize::new(0));
        let trusted = forwarders.clone();
        let mut input =
            EveChannelInput::new(vec![returning(accepted_auth())]).on_message(move |_, _| {
                observed.fetch_add(1, Ordering::SeqCst);
                async { Ok(Default::default()) }
            });
        input.trusted_forwarders = Some(Arc::new(move |_, _| {
            trusted.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Ok(true) })
        }));
        let harness = Harness::new(input);
        let response=harness.create(json!({"message":"hi","operationId":"same-operation","protocolVersion":version,"forwardedPrincipal":{"current":accepted_auth()},"callback":{"callId":"call-1","subagentName":"remote","token":"private-callback","url":"https://parent.example/eve/v1/callback/private-callback"}})).await;
        assert_eq!(response.status, StatusCode::CONFLICT, "declared {version}");
        let body = body_json(&response);
        assert_eq!(body["ok"], false);
        assert_eq!(body["code"], "REMOTE_AGENT_PROTOCOL_MISMATCH");
        assert!(body.get("sessionId").is_none());
        assert!(
            body.get("protocolVersion").is_none(),
            "do not advertise an unimplemented supported receiver version"
        );
        assert_eq!(messages.load(Ordering::SeqCst), 0);
        assert_eq!(forwarders.load(Ordering::SeqCst), 0);
        assert!(harness.created().is_empty());
        assert!(harness.runtime.resolved.lock().is_empty());
    }
}

#[tokio::test]
async fn malformed_declared_remote_protocol_refuses_without_admission() {
    for version in [json!(null), json!("3"), json!(true), json!({}), json!([])] {
        let harness = Harness::new(EveChannelInput::new(vec![returning(accepted_auth())]));
        let response=harness.create(json!({"message":"hi","protocolVersion":version,"callback":{"callId":"call-1","subagentName":"remote","token":"private-callback","url":"https://parent.example/eve/v1/callback/private-callback"}})).await;
        assert_eq!(response.status, StatusCode::BAD_REQUEST, "{version}");
        assert!(harness.created().is_empty());
        assert!(harness.runtime.resolved.lock().is_empty());
    }
}

#[tokio::test]
async fn a_versioned_callback_marker_cannot_enter_the_unversioned_native_create_path() {
    let harness = Harness::new(none_input());
    let response=harness.create(json!({"message":"hi","callback":{"callId":"call-1","subagentName":"remote","token":"private-callback","url":"https://parent.example/eve/v1/callback/private-callback?eveRemoteProtocol=3"}})).await;
    assert_eq!(response.status, StatusCode::CONFLICT);
    assert_eq!(
        body_json(&response)["code"],
        "REMOTE_AGENT_PROTOCOL_MISMATCH"
    );
    assert!(harness.created().is_empty());
    assert!(harness.runtime.resolved.lock().is_empty());
}
