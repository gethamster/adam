use adam_client::transport::{
    HttpTransport, ScriptedResponse, ScriptedTransport, TransportRequest,
};
use adam_web::browser_auth::{AuthState, BrowserTransport, load_session};
use std::sync::{Arc, Mutex};

#[tokio::test]
async fn validates_session_before_mutation_and_attaches_current_csrf() {
    let inner = Arc::new(ScriptedTransport::with_handler(|r| {
        if r.url == "/auth/session" {
            ScriptedResponse::json(
                200,
                serde_json::json!({"subject":"alice","csrf_token":"test-csrf"}),
            )
        } else {
            ScriptedResponse::json(200, serde_json::json!({"ok":true}))
        }
    }));
    let transport = BrowserTransport::new(inner.clone(), Arc::new(|_| {}), "alice".into());
    transport
        .send(TransportRequest::post("/eve/v1/session"))
        .await
        .unwrap();
    let requests = inner.requests.lock().await;
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[0].url, "/auth/session");
    assert!(
        requests[1]
            .headers
            .contains(&("X-Adam-CSRF".into(), "test-csrf".into()))
    );
}

#[tokio::test]
async fn expired_session_stops_request_without_replaying_it() {
    let inner = Arc::new(ScriptedTransport::with_handler(|_| {
        ScriptedResponse::json(403, serde_json::json!({}))
    }));
    let seen = Arc::new(Mutex::new(Vec::new()));
    let observed = seen.clone();
    let transport = BrowserTransport::new(
        inner.clone(),
        Arc::new(move |s| observed.lock().unwrap().push(s)),
        "alice".into(),
    );
    assert!(
        transport
            .send(TransportRequest::post("/eve/v1/session"))
            .await
            .is_err()
    );
    assert_eq!(inner.requests.lock().await.len(), 1);
    assert_eq!(*seen.lock().unwrap(), vec![AuthState::SignedOut]);
}

#[tokio::test]
async fn anonymous_401_shows_sign_in_and_blocks_mutation() {
    let inner = Arc::new(ScriptedTransport::with_handler(|_| {
        ScriptedResponse::json(
            401,
            serde_json::json!({"error":"browser authentication failed"}),
        )
    }));
    assert_eq!(load_session(inner.as_ref()).await, AuthState::SignedOut);
    let seen = Arc::new(Mutex::new(Vec::new()));
    let observed = seen.clone();
    let transport = BrowserTransport::new(
        inner.clone(),
        Arc::new(move |state| {
            observed.lock().unwrap().push(state);
        }),
        "alice".into(),
    );
    assert!(
        transport
            .send(TransportRequest::post("/eve/v1/session"))
            .await
            .is_err()
    );
    assert_eq!(inner.requests.lock().await.len(), 2);
    assert!(
        inner
            .requests
            .lock()
            .await
            .iter()
            .all(|r| r.url == "/auth/session")
    );
    assert_eq!(*seen.lock().unwrap(), vec![AuthState::SignedOut]);
}

#[tokio::test]
async fn service_failure_is_not_treated_as_signed_out() {
    let inner =
        ScriptedTransport::with_handler(|_| ScriptedResponse::json(503, serde_json::json!({})));
    assert_eq!(load_session(&inner).await, AuthState::Unavailable);
}

#[tokio::test]
async fn malformed_session_is_rejected() {
    let inner = ScriptedTransport::with_handler(|_| {
        ScriptedResponse::json(200, serde_json::json!({"subject":"alice","csrf_token":""}))
    });
    assert_eq!(load_session(&inner).await, AuthState::Unavailable);
}

#[tokio::test]
async fn credentials_never_go_to_an_external_origin_or_auth_login() {
    let inner = Arc::new(ScriptedTransport::with_handler(|_| {
        panic!("must reject before fetching")
    }));
    let transport = BrowserTransport::new(inner.clone(), Arc::new(|_| {}), "alice".into());
    for path in [
        "https://other.example/eve/v1/session",
        "//other.example/eve/v1/session",
        "/auth/login",
    ] {
        assert!(transport.send(TransportRequest::post(path)).await.is_err());
    }
    assert!(inner.requests.lock().await.is_empty());
}

#[tokio::test]
async fn changed_person_prevents_mutation_in_the_old_conversation() {
    let inner = Arc::new(ScriptedTransport::with_handler(|_| {
        ScriptedResponse::json(
            200,
            serde_json::json!({"subject":"bob","csrf_token":"bob-csrf"}),
        )
    }));
    let transport = BrowserTransport::new(inner.clone(), Arc::new(|_| {}), "alice".into());
    assert!(
        transport
            .send(TransportRequest::post("/eve/v1/session"))
            .await
            .is_err()
    );
    assert_eq!(inner.requests.lock().await.len(), 1);
}
