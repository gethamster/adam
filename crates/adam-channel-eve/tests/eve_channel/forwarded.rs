//! `describe("eveChannel — forwarded principal")`.
//!
//! Also hand-checks `eve/test/scenarios/remote-agent-principal-forwarding.scenario.test.ts`'s
//! only case, "asserts the forwarded principal across the hop and rejects untrusted forwarders
//! and assertions" (`asserts_the_forwarded_principal_and_rejects_untrusted_forwarders_and_assertions`
//! below): its `trustedForwarders` predicate reads `assertion.principal` (not just the transport
//! forwarder) to limit the router to Slack-authenticated identities, which is what
//! [`ForwardedAssertion`] exists for. The scenario's real two-hop HTTP round trip (`startEveDev`
//! driving a live receiver dev server) has no adam harness, per `HANDOFF.md`'s "Known gaps" #5, so
//! this drives the same gate through [`EveChannelInput`]/`resolve_forwarded_principal` the route
//! handler uses instead.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use adam_channel::forwarded_principal::{ForwardedAssertion, trusted_forwarders};
use adam_channel_eve::{EveChannelInput, EveMessageResult, default_eve_auth};
use adam_protocol::{AuthAttributeValue, RunMode, SessionAuthContext};
use http::StatusCode;
use parking_lot::Mutex;
use serde_json::{Value as JsonValue, json};

use crate::support::{Harness, assert_matches, auth_context, body_json, error_of, returning};

fn router_caller() -> SessionAuthContext {
    auth_context(json!({
        "attributes": {},
        "authenticator": "oidc",
        "issuer": "https://oidc.vercel.com/acme",
        "principalId": "https://oidc.vercel.com/acme:owner:acme:project:router:environment:production",
        "principalType": "service",
        "subject": "owner:acme:project:router:environment:production",
    }))
}

fn forwarded_current() -> JsonValue {
    json!({
        "attributes": { "user_id": "U123" },
        "authenticator": "slack-webhook",
        "issuer": "slack",
        "principalId": "slack:U123",
        "principalType": "user",
        "subject": "U123",
    })
}

fn forwarded_initiator() -> JsonValue {
    json!({
        "attributes": {},
        "authenticator": "slack-webhook",
        "issuer": "slack",
        "principalId": "slack:U999",
        "principalType": "user",
        "subject": "U999",
    })
}

/// `principal` with `eve:forwarded-by` stamped to the router's principal id.
fn stamped(principal: JsonValue) -> SessionAuthContext {
    let mut principal = principal;
    principal["attributes"]["eve:forwarded-by"] = json!(router_caller().principal_id);
    auth_context(principal)
}

fn router_input() -> EveChannelInput {
    EveChannelInput::new(vec![returning(router_caller())])
}

fn stranger_caller() -> SessionAuthContext {
    auth_context(json!({
        "attributes": {},
        "authenticator": "oidc",
        "issuer": "https://oidc.vercel.com/acme",
        "principalId": "stranger-app",
        "principalType": "service",
    }))
}

fn stranger_input() -> EveChannelInput {
    EveChannelInput::new(vec![returning(stranger_caller())])
}

fn app_principal() -> JsonValue {
    json!({
        "attributes": {},
        "authenticator": "app",
        "principalId": "app",
        "principalType": "service",
    })
}

fn trusting_all(input: EveChannelInput) -> EveChannelInput {
    input.trusted_forwarders(trusted_forwarders(|_, _| async { Ok(true) }))
}

fn trusting_router(input: EveChannelInput) -> EveChannelInput {
    input.trusted_forwarders(trusted_forwarders(
        |forwarder: SessionAuthContext, _assertion| async move {
            Ok(forwarder.principal_id == router_caller().principal_id)
        },
    ))
}

/// Restricts the router to asserting only Slack-authenticated principals, as
/// `remote-agent-principal-forwarding.scenario.test.ts`'s `trustedForwarders` does.
fn trusting_router_for_slack_only(input: EveChannelInput) -> EveChannelInput {
    input.trusted_forwarders(trusted_forwarders(
        |forwarder: SessionAuthContext, assertion: ForwardedAssertion| async move {
            let Some(principal) = assertion.principal else {
                return Ok(false);
            };
            Ok(forwarder.principal_id == router_caller().principal_id
                && principal.current.authenticator == "slack-webhook"
                && principal.initiator.authenticator == "slack-webhook")
        },
    ))
}

/// eve's `PASSPORT_USER`.
fn passport_user() -> JsonValue {
    json!({
        "attributes": {},
        "authenticator": "vercel-passport",
        "issuer": "router",
        "principalId": "user-1",
        "principalType": "user",
    })
}

/// Restricts the router to asserting only its own Passport users, as eve's `routerMayAssert` does.
fn trusting_router_may_assert(input: EveChannelInput) -> EveChannelInput {
    input.trusted_forwarders(trusted_forwarders(
        |forwarder: SessionAuthContext, assertion: ForwardedAssertion| async move {
            if forwarder.principal_id != router_caller().principal_id {
                return Ok(false);
            }
            let Some(principal) = assertion.principal else {
                return Ok(false);
            };
            Ok(principal.current.authenticator == "vercel-passport"
                && principal.initiator.authenticator == "vercel-passport")
        },
    ))
}

async fn forwarded_create(harness: &Harness, forwarded_principal: JsonValue) -> http::StatusCode {
    harness
        .create(
            json!({ "forwardedPrincipal": forwarded_principal, "message": "hi", "mode": "task" }),
        )
        .await
        .status
}

/// "rejects a forwarded body when the channel has no trustedForwarders"
#[tokio::test]
async fn rejects_a_forwarded_body_when_the_channel_has_no_trustedforwarders() {
    let harness = Harness::new(router_input());
    let response = harness
        .create(json!({
            "forwardedPrincipal": { "current": forwarded_current() },
            "message": "hi",
            "mode": "task",
        }))
        .await;
    assert_eq!(response.status, StatusCode::FORBIDDEN);
    assert!(harness.created().is_empty());
    assert_matches(
        &body_json(&response),
        &json!({ "error": "This deployment does not accept a forwarded principal.", "ok": false }),
    );
}

/// "rejects a caller the predicate refuses"
#[tokio::test]
async fn rejects_a_caller_the_predicate_refuses() {
    let seen = Arc::new(Mutex::new(Vec::<SessionAuthContext>::new()));
    let input = router_input().trusted_forwarders(trusted_forwarders({
        let seen = seen.clone();
        move |caller: SessionAuthContext, _assertion| {
            seen.lock().push(caller.clone());
            async move { Ok(caller.principal_id == "someone-else") }
        }
    }));
    let harness = Harness::new(input);
    let response = harness
        .create(json!({
            "forwardedPrincipal": { "current": forwarded_current() },
            "message": "hi",
            "mode": "task",
        }))
        .await;
    assert_eq!(response.status, StatusCode::FORBIDDEN);
    assert_eq!(*seen.lock(), vec![router_caller()]);
    assert!(harness.created().is_empty());
    assert_matches(
        &body_json(&response),
        &json!({ "error": "Caller is not authorized to assert a forwarded principal.", "ok": false }),
    );
}

/// "rejects a trusted forwarder asserting $name it may not assert" (it.each, both cases looped)
#[tokio::test]
async fn rejects_a_trusted_forwarder_asserting_a_principal_it_may_not_assert() {
    for forwarded in [
        json!({ "current": forwarded_current() }),
        json!({ "current": passport_user(), "initiator": forwarded_initiator() }),
    ] {
        let harness = Harness::new(trusting_router_may_assert(router_input()));
        let response = harness
            .create(json!({ "forwardedPrincipal": forwarded, "message": "hi" }))
            .await;
        assert_eq!(response.status, StatusCode::FORBIDDEN, "{forwarded}");
        assert!(harness.created().is_empty(), "{forwarded}");
    }
}

/// "accepts a trusted forwarder asserting a principal it may assert"
#[tokio::test]
async fn accepts_a_trusted_forwarder_asserting_a_principal_it_may_assert() {
    let harness = Harness::new(trusting_router_may_assert(router_input()));
    let response = harness
        .create(json!({ "forwardedPrincipal": { "current": passport_user() }, "message": "hi" }))
        .await;
    assert_eq!(response.status, StatusCode::ACCEPTED);
    let run = &harness.created()[0];
    assert_eq!(run.auth, Some(stamped(passport_user())));
    assert_eq!(run.initiator_auth, Some(Some(stamped(passport_user()))));
}

/// "rejects a malformed forwarded payload with 400"
#[tokio::test]
async fn rejects_a_malformed_forwarded_payload_with_400() {
    let harness = Harness::new(trusting_all(router_input()));
    let mut current = forwarded_current();
    current["token"] = json!("secret");
    let response = harness
        .create(json!({ "forwardedPrincipal": { "current": current }, "message": "hi", "mode": "task" }))
        .await;
    assert_eq!(response.status, StatusCode::BAD_REQUEST);
    assert!(harness.created().is_empty());
    let error = error_of(&response);
    assert!(
        error.contains("Invalid forwardedPrincipal metadata"),
        "{error}"
    );
    assert_eq!(body_json(&response)["ok"], false);
}

/// "returns 500 when the authored predicate throws"
#[tokio::test]
async fn returns_500_when_the_authored_predicate_throws() {
    let input =
        router_input().trusted_forwarders(trusted_forwarders(|_, _| async { Err("boom".into()) }));
    let harness = Harness::new(input);
    let status = forwarded_create(&harness, json!({ "current": forwarded_current() })).await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    assert!(harness.created().is_empty());
}

/// "replaces the session principal when the forwarder is accepted"
#[tokio::test]
async fn replaces_the_session_principal_when_the_forwarder_is_accepted() {
    let harness = Harness::new(trusting_router(router_input()));
    let response = harness
        .create(json!({
            "forwardedPrincipal": { "current": forwarded_current(), "initiator": forwarded_initiator() },
            "message": "hi",
            "mode": "task",
        }))
        .await;
    assert_eq!(response.status, StatusCode::ACCEPTED);
    assert_matches(
        &body_json(&response),
        &json!({ "ok": true, "sessionId": "test-session-id" }),
    );
    let run = &harness.created()[0];
    assert_eq!(run.auth, Some(stamped(forwarded_current())));
    assert_eq!(
        run.initiator_auth,
        Some(Some(stamped(forwarded_initiator())))
    );
    assert_eq!(run.mode, RunMode::Task);
}

/// "scopes create-once operations to the forwarded principal"
#[tokio::test]
async fn scopes_create_once_operations_to_the_forwarded_principal() {
    let mut other_user = forwarded_current();
    other_user["attributes"] = json!({ "user_id": "U456" });
    other_user["principalId"] = json!("slack:U456");
    other_user["subject"] = json!("U456");
    let first = Harness::new(trusting_all(router_input()));
    let second = Harness::new(trusting_all(router_input()));

    let first_response = first
        .create(json!({
            "forwardedPrincipal": { "current": forwarded_current() },
            "message": "hi",
            "operationId": "shared-operation",
        }))
        .await;
    let second_response = second
        .create(json!({
            "forwardedPrincipal": { "current": other_user },
            "message": "hi",
            "operationId": "shared-operation",
        }))
        .await;

    assert_eq!(first_response.status, StatusCode::ACCEPTED);
    assert_eq!(second_response.status, StatusCode::ACCEPTED);
    let first_token = first.created()[0].continuation_token.clone().unwrap();
    let second_token = second.created()[0].continuation_token.clone().unwrap();
    assert!(first_token.starts_with("eve:op:") && first_token.len() == "eve:op:".len() + 32);
    assert!(second_token.starts_with("eve:op:") && second_token.len() == "eve:op:".len() + 32);
    assert_ne!(first_token, second_token);
    assert_matches(
        &body_json(&second_response),
        &json!({ "sessionId": "test-session-id" }),
    );
    let resolved = second.runtime.resolved.lock().clone();
    assert!(resolved.iter().any(|token| token.ends_with(&second_token)));
    assert!(!resolved.iter().any(|token| token.ends_with(&first_token)));
}

/// "rejects create-once operations for a forwarded anonymous principal"
#[tokio::test]
async fn rejects_create_once_operations_for_a_forwarded_anonymous_principal() {
    let harness = Harness::new(trusting_all(router_input()));
    let response = harness
        .create(json!({
            "forwardedPrincipal": {
                "current": {
                    "attributes": {},
                    "authenticator": "none",
                    "principalId": "anonymous",
                    "principalType": "anonymous",
                },
            },
            "message": "hi",
            "operationId": "shared-operation",
        }))
        .await;
    assert_eq!(response.status, StatusCode::BAD_REQUEST);
    assert!(harness.runtime.resolved.lock().is_empty());
    assert!(harness.created().is_empty());
}

/// "defaults the initiator to the forwarded current principal"
#[tokio::test]
async fn defaults_the_initiator_to_the_forwarded_current_principal() {
    let harness = Harness::new(trusting_all(router_input()));
    forwarded_create(&harness, json!({ "current": forwarded_current() })).await;
    let run = &harness.created()[0];
    assert_eq!(run.initiator_auth, Some(run.auth.clone()));
}

/// "overwrites a sender-supplied eve:forwarded-by attribute"
#[tokio::test]
async fn overwrites_a_sender_supplied_eve_forwarded_by_attribute() {
    let harness = Harness::new(trusting_all(router_input()));
    let mut current = forwarded_current();
    current["attributes"] = json!({ "eve:forwarded-by": "forged-value" });
    forwarded_create(&harness, json!({ "current": current })).await;
    let run = &harness.created()[0];
    assert_eq!(
        run.auth
            .as_ref()
            .unwrap()
            .attributes
            .get("eve:forwarded-by"),
        Some(&AuthAttributeValue::One(router_caller().principal_id))
    );
}

/// "exposes the stamped forwarded principal to onMessage as the caller"
#[tokio::test]
async fn exposes_the_stamped_forwarded_principal_to_onmessage_as_the_caller() {
    let calls = Arc::new(AtomicUsize::new(0));
    let input = trusting_all(router_input()).on_message({
        let calls = calls.clone();
        move |ctx, _| {
            calls.fetch_add(1, Ordering::SeqCst);
            async move {
                let caller = ctx.eve.caller.clone().expect("caller");
                assert_eq!(caller.principal_id, "slack:U123");
                assert_eq!(
                    caller.attributes.get("eve:forwarded-by"),
                    Some(&AuthAttributeValue::One(router_caller().principal_id))
                );
                Ok(EveMessageResult {
                    history: None,
                    auth: default_eve_auth(&ctx),
                    ..Default::default()
                })
            }
        }
    });
    let harness = Harness::new(input);
    let status = forwarded_create(&harness, json!({ "current": forwarded_current() })).await;
    assert_eq!(status, StatusCode::ACCEPTED);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        harness.created()[0].auth.as_ref().unwrap().principal_id,
        "slack:U123"
    );
}

/// "keeps the transport principal and omits initiatorAuth without a forwarded body"
#[tokio::test]
async fn keeps_the_transport_principal_and_omits_initiatorauth_without_a_forwarded_body() {
    let harness = Harness::new(trusting_all(router_input()));
    let response = harness.create(json!({ "message": "hi" })).await;
    assert_eq!(response.status, StatusCode::ACCEPTED);
    let run = &harness.created()[0];
    assert_eq!(run.auth, Some(router_caller()));
    assert_eq!(run.initiator_auth, None);
}

/// "replaces only the current principal on a trusted continuation"
#[tokio::test]
async fn replaces_only_the_current_principal_on_a_trusted_continuation() {
    let callers = Arc::new(Mutex::new(Vec::<String>::new()));
    let input = trusting_router(router_input()).on_message({
        let callers = callers.clone();
        move |ctx, _| {
            callers.lock().push(
                ctx.eve
                    .caller
                    .clone()
                    .map(|c| c.principal_id)
                    .unwrap_or_default(),
            );
            async move {
                Ok(EveMessageResult {
                    history: None,
                    auth: default_eve_auth(&ctx),
                    ..Default::default()
                })
            }
        }
    });
    let harness = Harness::new(input);
    let response = harness
        .continue_session(json!({
            "forwardedPrincipal": { "current": forwarded_current(), "initiator": forwarded_initiator() },
            "message": "hi",
        }))
        .await;
    assert_eq!(response.status, StatusCode::ACCEPTED);
    let sends = harness.runtime.sends();
    assert_eq!(sends[0].auth, Some(Some(stamped(forwarded_current()))));
    // A continuation carries no initiator: the session's initiator is fixed at creation.
    let send_json = serde_json::to_value(&sends[0]).unwrap();
    assert!(send_json.get("initiatorAuth").is_none());
    assert_eq!(*callers.lock(), vec!["slack:U123".to_string()]);
}

/// "rejects a continuation asserting a principal the forwarder may not assert"
#[tokio::test]
async fn rejects_a_continuation_asserting_a_principal_the_forwarder_may_not_assert() {
    let harness = Harness::new(trusting_router_may_assert(router_input()));
    let response = harness
        .continue_session(json!({
            "forwardedPrincipal": { "current": forwarded_current() },
            "message": "hi",
        }))
        .await;
    assert_eq!(response.status, StatusCode::FORBIDDEN);
    assert!(harness.runtime.commands().is_empty());
}

/// "rejects a forwarded continuation when the channel has no trustedForwarders"
#[tokio::test]
async fn rejects_a_forwarded_continuation_when_the_channel_has_no_trustedforwarders() {
    let harness = Harness::new(router_input());
    let response = harness
        .continue_session(json!({
            "forwardedPrincipal": { "current": forwarded_current() },
            "message": "hi",
        }))
        .await;
    assert_eq!(response.status, StatusCode::FORBIDDEN);
    assert!(harness.runtime.commands().is_empty());
}

/// "asserts the forwarded principal across the hop and rejects untrusted forwarders and
/// assertions" (`remote-agent-principal-forwarding.scenario.test.ts`)
#[tokio::test]
async fn asserts_the_forwarded_principal_and_rejects_untrusted_forwarders_and_assertions() {
    // Accepted: the trusted transport principal asserts a forwarded Slack user. The stamped
    // principal — not the transport caller — becomes the effective session caller.
    let harness = Harness::new(trusting_router_for_slack_only(router_input()));
    let response = harness
        .create(json!({
            "forwardedPrincipal": {
                "current": forwarded_current(),
                "initiator": forwarded_current(),
            },
            "message": "check the site status",
        }))
        .await;
    assert_eq!(response.status, StatusCode::ACCEPTED);
    let run = &harness.created()[0];
    assert_eq!(run.auth, Some(stamped(forwarded_current())));

    // Mismatch: an authenticated caller outside the forwarder allow-list fails loud at the hop.
    let harness = Harness::new(trusting_router_for_slack_only(stranger_input()));
    let response = harness
        .create(json!({
            "forwardedPrincipal": {
                "current": forwarded_current(),
                "initiator": forwarded_current(),
            },
            "message": "check the site status",
        }))
        .await;
    assert_eq!(response.status, StatusCode::FORBIDDEN);
    assert!(harness.created().is_empty());

    // Over-reach: the trusted router asserts an identity type it may not speak for, so the
    // receiver refuses what is asserted even though the transport forwarder is trusted.
    let harness = Harness::new(trusting_router_for_slack_only(router_input()));
    let response = harness
        .create(json!({
            "forwardedPrincipal": {
                "current": app_principal(),
                "initiator": app_principal(),
            },
            "message": "check the site status",
        }))
        .await;
    assert_eq!(response.status, StatusCode::FORBIDDEN);
    assert!(harness.created().is_empty());
}
