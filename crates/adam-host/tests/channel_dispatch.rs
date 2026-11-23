//! Port of eve's `internal/nitro/routes/channel-dispatch.test.ts` against the axum dispatcher
//! (`adam_host::dispatch::mount`), driven through `tower::ServiceExt::oneshot`.
//!
//! Not ported, with reasons:
//! - Vercel platform cases — "supplies the current linked project to Vercel OIDC during local
//!   development", "tags route sends with Vercel's request id", "tags route sends with the Vercel
//!   deployment that accepted them", "tags dev-worker sends with the generation that accepted
//!   them": adam is self-hosted; there is no `x-vercel-id`, `VERCEL_DEPLOYMENT_ID`, linked
//!   project, or Nitro dev-worker generation to read (PARITY.md **adapted**).
//! - "logs rejected background tasks instead of silently swallowing them": a `wait_until` task is
//!   a `Future<Output = ()>`, so it cannot reject; there is nothing to settle and log.
//!
//! The 14 request-tracing cases (`dispatchChannelRequest tracing`, `… without an OTel provider`,
//! `… with request tracing not enabled`) live in `channel_request_tracing.rs`, their own test
//! binary, because they install process-global OTel state.

mod support;

use support::*;

#[tokio::test]
async fn supplies_the_resolved_channel_name_to_each_route_handler() {
    let route = |path| {
        post_channel(path, |_, args| async move {
            let name = args
                .extensions
                .get::<adam_channel::route_context::RouteChannelName>()
                .ok_or("host route channel name is missing")?;
            Ok(ChannelResponse::text(StatusCode::OK, name.0.clone()))
        })
    };
    let mut channels = resolve("native_routines", route("/routine-dispatch"));
    channels.extend(resolve("browser", route("/browser-dispatch")));
    let state = test_state(Arc::default(), channels);
    for (path, expected) in [
        ("/routine-dispatch", "native_routines"),
        ("/browser-dispatch", "browser"),
    ] {
        let (status, body) = post_to(state.clone(), path).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, expected.as_bytes());
    }
}

/// "returns the response before background work settles when Nitro provides waitUntil"
#[tokio::test]
async fn returns_the_response_before_background_work_settles_when_nitro_provides_waituntil() {
    let (release, released) = tokio::sync::oneshot::channel::<()>();
    let released = Arc::new(Mutex::new(Some(released)));
    let channel = post_channel("/slack", move |_, args| {
        let released = released.lock().take();
        async move {
            if let Some(released) = released {
                args.wait_until(async move {
                    let _ = released.await;
                });
            }
            Ok(ChannelResponse::text(StatusCode::OK, "ok"))
        }
    });
    let state = test_state(Arc::default(), resolve("slack", channel));
    let (status, body) = post_to(state.clone(), "/slack").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, b"ok");
    // The response resolved while the background task is still pending.
    assert_eq!(state.wait_until_tracker.len(), 1);
    release.send(()).unwrap();
    state.wait_until_tracker.close();
    state.wait_until_tracker.wait().await;
    assert!(state.wait_until_tracker.is_empty());
}

/// "hands the route handler a ctx.to() that hits another channel's receive"
#[tokio::test]
async fn hands_the_route_handler_a_ctx_to_that_hits_another_channel_s_receive() {
    let runtime = Arc::new(RecordingRuntime {
        modern_receive: true,
        ..Default::default()
    });
    let received: Arc<Mutex<Vec<(JsonValue, JsonValue)>>> = Arc::default();
    let target = define_channel(
        ChannelDefinition::<()>::new(vec![post("/target", |_, _| async {
            Ok(ChannelResponse::text(StatusCode::OK, "ok"))
        })])
        .kind_hint("channel:target")
        .receive({
            let received = received.clone();
            move |input, _ctx| {
                received.lock().push((
                    serde_json::to_value(&input.message).unwrap(),
                    input.target.clone(),
                ));
                let session = adam_channel::delivery::create_delivery(
                    adam_channel::delivery::AcceptedCommand {
                        receipt: adam_protocol::DeliveryReceipt {
                            session_id: "sess_target".into(),
                            delivery_id: "fixture-delivery".into(),
                        },
                        acknowledgement: None,
                    },
                    Arc::new(RecordingRuntime::default()),
                )
                .unwrap();
                async move { Ok(session) }
            }
        }),
    );
    let target_for_handler = target.clone();
    let source = post_channel("/webhook", move |_, args| {
        let target = target_for_handler.clone();
        async move {
            (args.to)(&*target, json!({ "foo": "bar" }))?
                .send(
                    "handoff",
                    CrossChannelSendOptions {
                        history: None,
                        context: None,
                        title: None,
                        output_schema: None,
                        idempotency_key: None,
                        task_delivery_policy: None,
                        auth: Some(app_auth()),
                        turn_policy: None,
                    },
                )
                .await?;
            Ok(ChannelResponse::text(StatusCode::OK, "ok"))
        }
    });
    let mut channels = resolve("webhook", source);
    channels.extend(resolve("target", target));
    let state = test_state(runtime, channels);
    let (status, _) = post_to(state, "/webhook").await;
    assert_eq!(status, StatusCode::OK);
    let received = received.lock().clone();
    assert_eq!(received.len(), 1);
    assert_eq!(received[0].0, json!("handoff"));
    assert_eq!(received[0].1, json!({ "foo": "bar" }));
}

/// "supplies a channel-scoped reset helper"
#[tokio::test]
async fn supplies_a_channel_scoped_reset_helper() {
    let runtime = Arc::new(RecordingRuntime::default());
    *runtime.answer.lock() = Some(SessionCommandResult::Reset(ResetSessionResult::Reset {
        previous_session_id: "sess_previous".into(),
    }));
    let channel = post_channel("/imessage", |_, args| async move {
        let result = (args.from)("direct:+15551234567:+15557654321")?
            .reset(Some("User requested /new".into()))
            .await?;
        Ok(ChannelResponse::ok_json(&result))
    });
    let state = test_state(runtime.clone(), resolve("imessage", channel));
    let (status, body) = post_to(state, "/imessage").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        serde_json::from_slice::<JsonValue>(&body).unwrap(),
        json!({ "previousSessionId": "sess_previous", "status": "reset" })
    );
    let calls = runtime.continuations.lock().clone();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].0, "imessage:direct:+15551234567:+15557654321");
    assert_eq!(
        serde_json::to_value(&calls[0].1).unwrap(),
        json!({ "kind": "reset", "reason": "User requested /new" })
    );
}

/// "supplies a channel-scoped clear helper"
#[tokio::test]
async fn supplies_a_channel_scoped_clear_helper() {
    let runtime = Arc::new(RecordingRuntime::default());
    *runtime.answer.lock() = Some(SessionCommandResult::Clear(
        SessionMaintenanceResult::Accepted {
            session_id: "sess_active".into(),
        },
    ));
    let channel = post_channel("/imessage", |_, args| async move {
        let result = (args.from)("direct:+15551234567:+15557654321")?
            .clear()
            .await?;
        Ok(ChannelResponse::ok_json(&result))
    });
    let state = test_state(runtime.clone(), resolve("imessage", channel));
    let (_, body) = post_to(state, "/imessage").await;
    assert_eq!(
        serde_json::from_slice::<JsonValue>(&body).unwrap(),
        json!({ "sessionId": "sess_active", "status": "accepted" })
    );
    let calls = runtime.continuations.lock().clone();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].0, "imessage:direct:+15551234567:+15557654321");
    assert_eq!(
        serde_json::to_value(&calls[0].1).unwrap(),
        json!({ "kind": "clear" })
    );
}

/// "does not invent a channel request id when Vercel did not send one"
#[tokio::test]
async fn does_not_invent_a_channel_request_id_when_vercel_did_not_send_one() {
    let runtime = Arc::new(RecordingRuntime::default());
    *runtime.answer.lock() = Some(SessionCommandResult::Send(
        SessionSendCommandResult::Accepted {
            receipt: None,
            session_id: "sess_route".into(),
            delivery_id: None,
        },
    ));
    let channel = post_channel("/webhook", |_, args| async move {
        (args.from)("route-token")?
            .send("hello", Default::default())
            .await?;
        Ok(ChannelResponse::text(StatusCode::OK, "ok"))
    });
    let state = test_state(runtime.clone(), resolve("webhook", channel));
    let (status, _) = post_to(state, "/webhook").await;
    assert_eq!(status, StatusCode::OK);
    let calls = runtime.continuations.lock().clone();
    assert_eq!(calls.len(), 1);
    let SessionCommand::Send(send) = &calls[0].1 else {
        panic!("expected a send command");
    };
    assert_eq!(send.request_id, None);
}

/// "hands websocket route handlers the same route args"
#[tokio::test]
async fn hands_websocket_route_handlers_the_same_route_args() {
    let captured: Arc<Mutex<Option<Option<String>>>> = Arc::default();
    let channel = define_channel(ChannelDefinition::<()>::new(vec![ws("/voice", {
        let captured = captured.clone();
        move |_request, args: RouteHandlerArgs| {
            *captured.lock() = Some(args.request_ip.clone());
            // `from`, `attach_session`, and `to` are the same route args HTTP handlers get.
            assert!((args.from)("voice-token").is_ok());
            let _session = (args.attach_session)("sess_voice");
            args.wait_until(async {});
            async { Ok(WebSocketRouteHooks::default()) }
        }
    })]));
    let state = test_state(Arc::default(), resolve("voice", channel));
    let router = adam_host::dispatch::mount(state.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        axum::serve(
            listener,
            router.into_make_service_with_connect_info::<SocketAddr>(),
        )
        .await
        .unwrap();
    });

    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
    let request = format!(
        "GET /voice HTTP/1.1\r\nHost: {addr}\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\
         Sec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n"
    );
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut status_line = String::new();
    BufReader::new(stream)
        .read_line(&mut status_line)
        .await
        .unwrap();
    assert!(status_line.starts_with("HTTP/1.1 101"), "{status_line:?}");
    assert_eq!(*captured.lock(), Some(Some("127.0.0.1".to_string())));
    state.wait_until_tracker.close();
    state.wait_until_tracker.wait().await;
    server.abort();
}

/// "rejects websocket upgrades when no websocket channel matches"
#[tokio::test]
async fn rejects_websocket_upgrades_when_no_websocket_channel_matches() {
    let state = test_state(Arc::default(), Vec::new());
    let router = adam_host::dispatch::mount(state);
    let response = router
        .oneshot(
            Request::get("/missing")
                .header("connection", "upgrade")
                .header("upgrade", "websocket")
                .header("sec-websocket-version", "13")
                .header("sec-websocket-key", "dGhlIHNhbXBsZSBub25jZQ==")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
}

/// "logs and returns a 500 with an errorId when a handler throws"
#[tokio::test]
async fn logs_and_returns_a_500_with_an_errorid_when_a_handler_throws() {
    let channel = post_channel("/slack", |_, _| async { Err("handler exploded".into()) });
    let state = test_state(Arc::default(), resolve("slack", channel));
    let (status, body) = post_to(state, "/slack").await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    let body: JsonValue = serde_json::from_slice(&body).unwrap();
    assert_eq!(body["ok"], false);
    assert!(body["errorId"].is_string(), "{body}");
    assert_eq!(body["error"], "Channel handler failed.");
    // The handler's own error text stays in the server log.
    assert!(!body.to_string().contains("handler exploded"));
}

/// "does not call waitUntil when no background work is registered"
#[tokio::test]
async fn does_not_call_waituntil_when_no_background_work_is_registered() {
    let channel = post_channel("/slack", |_, _| async {
        Ok(ChannelResponse::text(StatusCode::OK, "ok"))
    });
    let state = test_state(Arc::default(), resolve("slack", channel));
    let (_, body) = post_to(state.clone(), "/slack").await;
    assert_eq!(body, b"ok");
    assert!(state.wait_until_tracker.is_empty());
}
