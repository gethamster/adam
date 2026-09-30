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

#[tokio::test]
async fn browser_review_routes_share_auth_and_csrf_but_reject_unrelated_routes() {
    let inner = Arc::new(ScriptedTransport::with_handler(|r| {
        if r.url == "/auth/session" {
            ScriptedResponse::json(
                200,
                serde_json::json!({"subject":"alice","csrf_token":"csrf"}),
            )
        } else {
            ScriptedResponse::json(200, serde_json::json!({}))
        }
    }));
    let transport = BrowserTransport::new(inner.clone(), Arc::new(|_| {}), "alice".into());
    transport
        .send(TransportRequest::post("/browser/v1/sessions/s1/accept"))
        .await
        .unwrap();
    assert!(
        inner
            .requests
            .lock()
            .await
            .last()
            .unwrap()
            .headers
            .contains(&("X-Adam-CSRF".into(), "csrf".into()))
    );
    for path in [
        "/browser/v1/../../auth/login",
        "/browser/v1/sessions/s1/%2f%2fevil",
        "/browser/v1/arbitrary",
    ] {
        assert!(transport.send(TransportRequest::post(path)).await.is_err());
    }
}

#[tokio::test]
async fn restored_chat_creation_uses_original_operation_body_and_route() {
    let inner = Arc::new(ScriptedTransport::with_handler(|r| {
        if r.url == "/auth/session" {
            ScriptedResponse::json(
                200,
                serde_json::json!({"subject":"alice","csrf_token":"csrf"}),
            )
        } else {
            ScriptedResponse::json(
                202,
                serde_json::json!({"ok":true,"sessionId":"s1","status":"accepted","operationId":"op1"}),
            )
        }
    }));
    let transport = BrowserTransport::new(inner.clone(), Arc::new(|_| {}), "alice".into());
    transport
        .send(
            TransportRequest::post("/eve/v1/session/s1")
                .header("X-Adam-Operation", "op1")
                .header("X-Adam-Initial", "1")
                .body(
                    serde_json::to_vec(&serde_json::json!({"message":"Change Hello"}))
                        .unwrap()
                        .into(),
                ),
        )
        .await
        .unwrap();
    let requests = inner.requests.lock().await;
    assert_eq!(requests[1].url, "/eve/v1/session");
    let body: serde_json::Value =
        serde_json::from_slice(requests[1].body.as_ref().unwrap()).unwrap();
    assert_eq!(body["operationId"], "op1");
    assert_eq!(body["message"], "Change Hello");
}

#[tokio::test]
async fn creation_confirms_the_real_channel_receipt_without_a_delivery_id() {
    let receipt =
        serde_json::json!({"ok":true,"sessionId":"s1","status":"accepted","operationId":"op1"});
    let expected = receipt.clone();
    let inner = Arc::new(ScriptedTransport::with_handler(move |request| {
        if request.url == "/auth/session" {
            ScriptedResponse::json(
                200,
                serde_json::json!({"subject":"alice","csrf_token":"csrf"}),
            )
        } else {
            ScriptedResponse::json(202, receipt.clone())
        }
    }));
    let confirmed = Arc::new(Mutex::new(Vec::new()));
    let observer = confirmed.clone();
    let transport = BrowserTransport::new(inner, Arc::new(|_| {}), "alice".into())
        .with_command_observer(Some(Arc::new(move |key| {
            observer.lock().unwrap().push(key)
        })));
    let response = transport
        .send(
            TransportRequest::post("/eve/v1/session")
                .header("X-Adam-Operation", "op1")
                .body(
                    serde_json::to_vec(&serde_json::json!({"message":"Hello"}))
                        .unwrap()
                        .into(),
                ),
        )
        .await
        .unwrap();
    assert_eq!(response.status, 202);
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&response.text().await.unwrap()).unwrap(),
        expected
    );
    assert_eq!(*confirmed.lock().unwrap(), vec!["op1"]);
}

#[tokio::test]
async fn only_a_valid_server_receipt_confirms_a_durable_chat_operation() {
    for body in ["{", "{}", "{\"sessionId\":\"s1\"}"] {
        let body = body.to_string();
        let inner = Arc::new(ScriptedTransport::with_handler(move |r| {
            if r.url == "/auth/session" {
                ScriptedResponse::json(
                    200,
                    serde_json::json!({"subject":"alice","csrf_token":"csrf"}),
                )
            } else {
                ScriptedResponse::text(200, body.clone())
            }
        }));
        let seen = Arc::new(Mutex::new(Vec::new()));
        let observer = seen.clone();
        let transport = BrowserTransport::new(inner, Arc::new(|_| {}), "alice".into())
            .with_command_observer(Some(Arc::new(move |key| {
                observer.lock().unwrap().push(key)
            })));
        assert!(
            transport
                .send(
                    TransportRequest::post("/eve/v1/session")
                        .header("X-Adam-Operation", "op1")
                        .body(
                            serde_json::to_vec(&serde_json::json!({"message":"Hello"}))
                                .unwrap()
                                .into()
                        )
                )
                .await
                .is_err()
        );
        assert!(seen.lock().unwrap().is_empty());
    }
    let inner = Arc::new(ScriptedTransport::with_handler(|r| {
        if r.url == "/auth/session" {
            ScriptedResponse::json(
                200,
                serde_json::json!({"subject":"alice","csrf_token":"csrf"}),
            )
        } else {
            ScriptedResponse::json(
                200,
                serde_json::json!({"sessionId":"s1","deliveryId":"op1"}),
            )
        }
    }));
    let seen = Arc::new(Mutex::new(Vec::new()));
    let observer = seen.clone();
    let transport = BrowserTransport::new(inner.clone(), Arc::new(|_| {}), "alice".into())
        .with_command_observer(Some(Arc::new(move |key| {
            observer.lock().unwrap().push(key)
        })));
    let response = transport
        .send(
            TransportRequest::post("/eve/v1/session/s1")
                .header("X-Adam-Operation", "op1")
                .body(
                    serde_json::to_vec(&serde_json::json!({"message":"Hello"}))
                        .unwrap()
                        .into(),
                ),
        )
        .await
        .unwrap();
    assert_eq!(*seen.lock().unwrap(), vec!["op1"]);
    assert!(response.text().await.unwrap().contains("op1"));
    let requests = inner.requests.lock().await;
    let body: serde_json::Value =
        serde_json::from_slice(requests[1].body.as_ref().unwrap()).unwrap();
    assert_eq!(body["deliveryId"], "op1");
}

#[tokio::test]
async fn durable_chat_receipts_must_match_the_original_operation_and_session() {
    for (route, receipt) in [
        (
            "/eve/v1/session",
            serde_json::json!({"sessionId":"s1","operationId":"wrong"}),
        ),
        ("/eve/v1/session", serde_json::json!({"sessionId":"s1"})),
        (
            "/eve/v1/session",
            serde_json::json!({"sessionId":"s1","operationId":""}),
        ),
        (
            "/eve/v1/session",
            serde_json::json!({"sessionId":"s1","operationId":17}),
        ),
        (
            "/eve/v1/session",
            serde_json::json!({"sessionId":"","operationId":"op1"}),
        ),
        ("/eve/v1/session", serde_json::json!({"operationId":"op1"})),
        (
            "/eve/v1/session",
            serde_json::json!({"sessionId":17,"operationId":"op1"}),
        ),
        (
            "/eve/v1/session/s1",
            serde_json::json!({"sessionId":"s1","deliveryId":"wrong"}),
        ),
        (
            "/eve/v1/session/s1",
            serde_json::json!({"sessionId":"wrong","deliveryId":"op1"}),
        ),
        (
            "/eve/v1/session/s1",
            serde_json::json!({"sessionId":"s1","deliveryId":""}),
        ),
        (
            "/eve/v1/session/s1",
            serde_json::json!({"sessionId":"s1","deliveryId":17}),
        ),
        (
            "/eve/v1/session/s1",
            serde_json::json!({"sessionId":"s1","operationId":"op1"}),
        ),
    ] {
        let inner = Arc::new(ScriptedTransport::with_handler(move |request| {
            if request.url == "/auth/session" {
                ScriptedResponse::json(
                    200,
                    serde_json::json!({"subject":"alice","csrf_token":"csrf"}),
                )
            } else {
                ScriptedResponse::json(202, receipt.clone())
            }
        }));
        let seen = Arc::new(Mutex::new(Vec::new()));
        let observer = seen.clone();
        let transport = BrowserTransport::new(inner, Arc::new(|_| {}), "alice".into())
            .with_command_observer(Some(Arc::new(move |key| {
                observer.lock().unwrap().push(key)
            })));
        let request = TransportRequest::post(route)
            .header("X-Adam-Operation", "op1")
            .body(
                serde_json::to_vec(&serde_json::json!({"message":"Hello"}))
                    .unwrap()
                    .into(),
            );
        assert!(transport.send(request).await.is_err(), "{route}");
        assert!(seen.lock().unwrap().is_empty());
    }
}
