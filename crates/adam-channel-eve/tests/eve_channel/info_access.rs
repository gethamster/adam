//! Inspection authorization never grants conversation identity or returns denied configuration.
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use adam_channel::http::{ChannelRequest, ChannelResponse};
use adam_channel::route_context::AgentInfoRouteResponse;
use adam_channel::routes::RouteDefinition;
use adam_channel_auth::{AuthFn, OAuthResourceOptions, local_dev, oauth_resource};
use adam_channel_eve::EveChannelInput;
use adam_protocol::routes::{AGENT_INFO_FORBIDDEN_CODE, AGENT_INFO_FORBIDDEN_MESSAGE};
use http::{Method, StatusCode};
use serde_json::json;

use super::support::{Harness, auth_context, body_json, returning};

fn caller(kind: &str) -> adam_protocol::SessionAuthContext {
    auth_context(json!({
        "principalType":kind,"principalId":"verified-caller","authenticator":"verified-fixture",
        "attributes":{"allowAgentInfo":"true","principalType":"service"}
    }))
}

async fn inspect(harness: &Harness, request: ChannelRequest) -> (ChannelResponse, usize) {
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = calls.clone();
    let mut args = harness.args(BTreeMap::new());
    args.extensions.insert(AgentInfoRouteResponse::new(move || {
        counter.fetch_add(1, Ordering::SeqCst);
        async {
            Ok(ChannelResponse::ok_json(
                &json!({"agent":{"source":"private-source","config":"private-config"}}),
            ))
        }
    }));
    let route = harness
        .channel
        .routes
        .iter()
        .find_map(|route| match route {
            RouteDefinition::Http(route) if route.path == "/eve/v1/info" => Some(route),
            _ => None,
        })
        .unwrap();
    let response = (route.handler)(request, args).await.unwrap();
    (response, calls.load(Ordering::SeqCst))
}

fn request() -> ChannelRequest {
    ChannelRequest::new(
        Method::GET,
        "http://127.0.0.1/eve/v1/info?allowAgentInfo=true&principalType=service"
            .parse()
            .unwrap(),
    )
    .with_header("x-principal-type", "service")
}

#[tokio::test]
async fn inspection_requires_operator_or_explicit_request_permission_before_rendering_details() {
    for kind in [
        "anonymous",
        "user",
        "agent",
        "service",
        "runtime",
        "local-dev",
        "other",
    ] {
        for permission in [None, Some(false), Some(true)] {
            let auth = returning(caller(kind));
            let auth = permission.map_or(auth.clone(), |allow| auth.allow_agent_info(allow));
            let harness = Harness::new(EveChannelInput::new(vec![auth]));
            let (response, calls) = inspect(&harness, request()).await;
            let allowed = permission.unwrap_or(matches!(kind, "service" | "runtime" | "local-dev"));
            assert_eq!(calls, usize::from(allowed), "{kind}/{permission:?}");
            if allowed {
                assert_eq!(response.status, StatusCode::OK);
            } else {
                assert_eq!(response.status, StatusCode::FORBIDDEN);
                assert_eq!(response.headers["cache-control"], "no-store");
                assert_eq!(
                    body_json(&response),
                    json!({"ok":false,"code":AGENT_INFO_FORBIDDEN_CODE,"error":AGENT_INFO_FORBIDDEN_MESSAGE})
                );
                assert!(!String::from_utf8_lossy(&response.body_bytes()).contains("private-"));
            }
            // Inspection override is absent from the session creator's identity.
            let created = harness.create(json!({"message":"hello"})).await;
            assert_eq!(created.status, StatusCode::ACCEPTED);
            let inputs = harness.created();
            let identity = serde_json::to_value(&inputs[0].auth).unwrap();
            assert!(identity.get("allowAgentInfo").is_none());
        }
    }
    let harness = Harness::new(EveChannelInput::new(vec![]));
    let (response, calls) = inspect(&harness, request()).await;
    assert_eq!(response.status, StatusCode::UNAUTHORIZED);
    assert_eq!(calls, 0);
    assert_eq!(
        harness
            .fire(Method::GET, "/eve/v1/health", request())
            .await
            .status,
        StatusCode::OK
    );
}

#[tokio::test]
async fn inspection_permission_follows_first_winning_auth_even_through_oauth_wrapping() {
    let later = Arc::new(AtomicUsize::new(0));
    let calls = later.clone();
    let second = AuthFn::new(move |_| {
        calls.fetch_add(1, Ordering::SeqCst);
        async { Ok(Some(caller("service"))) }
    })
    .allow_agent_info(true);
    let auth = oauth_resource(
        vec![returning(caller("service")).allow_agent_info(false), second],
        OAuthResourceOptions::issuer("https://auth.example"),
    )
    .unwrap();
    let harness = Harness::new(EveChannelInput::new(vec![auth]));
    let (response, calls) = inspect(&harness, request()).await;
    assert_eq!(response.status, StatusCode::FORBIDDEN);
    assert_eq!(calls, 0);
    assert_eq!(later.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn inspection_permission_is_request_local_and_does_not_run_for_conversation_auth() {
    let calls = Arc::new(AtomicUsize::new(0));
    let count = calls.clone();
    let auth = returning(caller("user")).with_agent_info_access(move |request, _| {
        count.fetch_add(1, Ordering::SeqCst);
        async move {
            Ok(Some(
                request.header("x-inspection-access") == Some("allowed"),
            ))
        }
    });
    let harness = Harness::new(EveChannelInput::new(vec![auth]));
    assert_eq!(
        harness.create(json!({"message":"hello"})).await.status,
        StatusCode::ACCEPTED
    );
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert_eq!(
        inspect(
            &harness,
            request().with_header("x-inspection-access", "allowed")
        )
        .await
        .0
        .status,
        StatusCode::OK
    );
    assert_eq!(
        inspect(&harness, request()).await.0.status,
        StatusCode::FORBIDDEN
    );
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

#[tokio::test]
#[expect(
    clippy::disallowed_methods,
    reason = "The OS-process test driver reads its mode before any durable workflow body."
)]
async fn configured_local_dev_inspection_requires_actual_request_admission() {
    const CHILD: &str = "ADAM_INFO_ACCESS_CHILD";
    let Ok(mode) = std::env::var(CHILD) else {
        for mode in ["development", "production"] {
            let mut command = std::process::Command::new(std::env::current_exe().unwrap());
            command.args(["--exact","info_access::configured_local_dev_inspection_requires_actual_request_admission","--nocapture"])
                .env(CHILD,mode).env_remove("ADAM_DEV").env_remove("EVE_DEV").env_remove("ADAM_ENV").env_remove("VERCEL_ENV").env_remove("VERCEL");
            if mode == "development" {
                command.env("ADAM_DEV", "1");
            }
            assert!(command.status().unwrap().success(), "{mode}");
        }
        return;
    };
    let harness = Harness::new(EveChannelInput::new(vec![
        returning(caller("user")),
        local_dev(),
    ]));
    let (response, _) = inspect(&harness, request()).await;
    assert_eq!(
        response.status,
        if mode == "development" {
            StatusCode::OK
        } else {
            StatusCode::FORBIDDEN
        }
    );
    let response = inspect(
        &harness,
        request().with_header("origin", "https://foreign.example"),
    )
    .await
    .0;
    assert_eq!(response.status, StatusCode::FORBIDDEN);
    let harness = Harness::new(EveChannelInput::new(vec![
        returning(caller("user")).allow_agent_info(false),
        local_dev(),
    ]));
    assert_eq!(
        inspect(&harness, request()).await.0.status,
        StatusCode::FORBIDDEN
    );
}
