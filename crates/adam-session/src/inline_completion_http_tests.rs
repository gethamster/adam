use super::*;

use std::collections::BTreeMap;
use std::time::Duration;

use ::http::{Method, StatusCode};
use adam_channel::channel_address::ChannelAddressInput;
use adam_channel::channel_operations::create_channel_operations;
use adam_channel::cross_channel_receive::create_cross_channel_to_fn;
use adam_channel::http::{ChannelRequest, ResponseBody};
use adam_channel::route_context::TypeMap;
use adam_channel::routes::{RouteDefinition, RouteHandlerArgs};
use adam_channel::runtime::Runtime;
use adam_channel::session::{SessionHandleMetadata, create_attach_session_fn};
use adam_channel_eve::{EveChannelInput, eve_channel};
use adam_protocol::{StreamEvent, create_message_completed_event, encode_message_stream_event};
use futures::TryStreamExt;

#[tokio::test]
async fn public_http_stream_cannot_select_the_private_namespace() {
    let store: SharedStore = Arc::new(MemoryStore::new());
    let engine = Engine::new(
        store.clone(),
        WorkflowRegistry::new(),
        EngineConfig::for_deployment("inline-journal-http"),
    );
    engine.registry().register_fn("journal-http", |_, _| {
        Box::pin(async { Ok(serde_json::Value::Null) })
    });
    let run = engine
        .start(
            "journal-http",
            serde_json::Value::Null,
            adam_workflow::StartOptions {
                run_id: Some("http-session".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(run.run_id(), "http-session");
    let log = log(store, "http-session");
    log.append(Record::Begin {
        binding: binding("http-session", "private-completion-marker"),
    })
    .await
    .unwrap();
    let public = engine.writable("http-session", None);
    public
        .write(encode_message_stream_event(&StreamEvent {
            body: create_message_completed_event(None, Some("public-message".into()), 0, 0, "t"),
            meta: None,
        }))
        .await
        .unwrap();
    public.close().await.unwrap();
    let channel = eve_channel(EveChannelInput::new(vec![adam_channel_auth::none()]));
    let runtime: Arc<dyn Runtime> = crate::workflow_runtime::SessionRuntime::new(
        engine,
        crate::workflow_runtime::SessionRuntimeConfig::default(),
    );
    let operations = create_channel_operations(ChannelAddressInput {
        task_delivery_policy: None,
        adapter: channel.adapter.clone(),
        channel_name: "journal-http".into(),
        metadata: None,
        runtime: runtime.clone(),
        turn_policy: channel.turn_policy,
    });
    let args = RouteHandlerArgs {
        from: operations.from,
        resolve_session: operations.resolve_session,
        attach_session: create_attach_session_fn(runtime.clone(), SessionHandleMetadata::default()),
        to: create_cross_channel_to_fn(runtime, Vec::new()),
        params: BTreeMap::from([("sessionId".into(), "http-session".into())]),
        wait_until: Arc::new(|_| {}),
        request_ip: Some("127.0.0.1".into()),
        extensions: TypeMap::default(),
    };
    let route = channel
        .routes
        .iter()
        .find_map(|route| match route {
            RouteDefinition::Http(route) if route.path == "/eve/v1/session/:sessionId/stream" => {
                Some(route)
            }
            _ => None,
        })
        .expect("public session stream route");
    let request = ChannelRequest::new(
        Method::GET,
        format!(
            "http://localhost/eve/v1/session/http-session/stream?namespace={NAMESPACE}&stream={NAMESPACE}&streamName={NAMESPACE}"
        )
        .parse()
        .unwrap(),
    );
    let response = (route.handler)(request, args).await.unwrap();
    assert_eq!(response.status, StatusCode::OK);
    let ResponseBody::Stream(stream) = response.body else {
        panic!("expected public event stream");
    };
    let chunks = tokio::time::timeout(Duration::from_secs(5), stream.try_collect::<Vec<_>>())
        .await
        .expect("closed public stream")
        .unwrap();
    let body = chunks
        .iter()
        .map(|chunk| std::str::from_utf8(chunk).unwrap())
        .collect::<String>();
    assert!(body.contains("public-message"), "{body}");
    for private in [
        "private-completion-marker",
        NAMESPACE,
        "mount_a__gh",
        "call-1",
    ] {
        assert!(
            !body.contains(private),
            "private value {private} entered HTTP: {body}"
        );
    }
    assert!(log.check_admission().await.unwrap_err().is_boundary_hook());
}
