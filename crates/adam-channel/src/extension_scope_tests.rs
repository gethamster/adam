use super::*;
use crate::adapter::{DeliveryInputIndices, FetchFileResult};
use crate::compiled_channel::CompiledChannel;
use crate::http::{ChannelRequest, ChannelResponse};
use crate::routes::{WebSocketUpgradeResult, route_handler};
use crate::testing::{RecordingRuntime, WaitUntilCollector};
use adam_definitions::channel::ChannelMethod;
use adam_definitions::extension::BoundExtensionConfig;
use parking_lot::Mutex;
use serde_json::json;

fn scope(value: &str) -> ExtensionConfigScope {
    ExtensionConfigScope::default().with_mount(
        value.into(),
        "package".into(),
        BoundExtensionConfig {
            package_name: "package".into(),
            config_json: json!({"value":value}),
            config: Arc::new(()),
        },
    )
}
fn current() -> Option<String> {
    ExtensionConfigScope::current()
        .and_then(|s| s.for_package("package"))
        .map(|c| c.config_json["value"].as_str().unwrap().into())
}
fn request() -> ChannelRequest {
    ChannelRequest::new(http::Method::GET, "https://example.test/".parse().unwrap())
}

#[tokio::test]
async fn interleaved_http_and_deferred_tasks_keep_each_mount_and_restore_caller() {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let record = seen.clone();
    let handler = route_handler(move |_, args| {
        let owner = current().expect("construction scope");
        let record = record.clone();
        async move {
            assert_eq!(current().as_ref(), Some(&owner));
            tokio::task::yield_now().await;
            assert_eq!(current().as_ref(), Some(&owner));
            let expected = owner.clone();
            args.wait_until(async move {
                tokio::task::yield_now().await;
                assert_eq!(current().as_ref(), Some(&expected));
                record.lock().push(expected);
            });
            Ok(ChannelResponse::text(http::StatusCode::OK, owner))
        }
    });
    let original = CompiledChannel::new(
        vec![RouteDefinition::Http(HttpRouteDefinition {
            method: ChannelMethod::Get,
            path: "/".into(),
            handler,
        })],
        ChannelAdapter::bare("scope-test"),
        None,
        None,
        None,
    );
    let first = original.with_extension_config_scope(&scope("first"));
    let second = original.with_extension_config_scope(&scope("second"));
    let collector = WaitUntilCollector::default();
    let runtime = Arc::new(RecordingRuntime::default());
    let args_first = crate::testing::route_args(&first, "first", runtime.clone(), &collector);
    let args_second = crate::testing::route_args(&second, "second", runtime, &collector);
    let first_handler = first.routes[0].as_http().unwrap().handler.clone();
    let second_handler = second.routes[0].as_http().unwrap().handler.clone();
    scope("caller")
        .call_future(|| {
            Box::pin(async {
                let one = first_handler(request(), args_first);
                assert_eq!(current().as_deref(), Some("caller"));
                let two = second_handler(request(), args_second);
                assert_eq!(current().as_deref(), Some("caller"));
                let (one, two) = tokio::join!(one, two);
                assert_eq!(
                    String::from_utf8(one.unwrap().body_bytes().to_vec()).unwrap(),
                    "first"
                );
                assert_eq!(
                    String::from_utf8(two.unwrap().body_bytes().to_vec()).unwrap(),
                    "second"
                );
                collector.drain().await;
                assert_eq!(current().as_deref(), Some("caller"));
            })
        })
        .await;
    let mut values = seen.lock().clone();
    values.sort();
    assert_eq!(values, ["first", "second"]);
    assert_eq!(current(), None);
}

#[tokio::test]
async fn websocket_hooks_keep_the_mount_after_route_future_returns() {
    let original = CompiledChannel::new(
        vec![RouteDefinition::WebSocket(WebSocketRouteDefinition {
            path: "/".into(),
            handler: Arc::new(|_, _| {
                Box::pin(async {
                    Ok(WebSocketRouteHooks {
                        upgrade: Some(Arc::new(|_| {
                            let expected = current().expect("hook construction scope");
                            Box::pin(async move {
                                tokio::task::yield_now().await;
                                assert_eq!(current(), Some(expected));
                                Ok(WebSocketUpgradeResult::Proceed)
                            })
                        })),
                        ..Default::default()
                    })
                })
            }),
        })],
        ChannelAdapter::bare("websocket-scope"),
        None,
        None,
        None,
    );
    let channel = original.with_extension_config_scope(&scope("websocket"));
    let collector = WaitUntilCollector::default();
    let args = crate::testing::route_args(
        &channel,
        "websocket",
        Arc::new(RecordingRuntime::default()),
        &collector,
    );
    let wrapped = (channel.routes[0].as_websocket().unwrap().handler)(request(), args)
        .await
        .unwrap();
    assert_eq!(current(), None);
    let response = (wrapped.upgrade.unwrap())(request()).await.unwrap();
    assert!(matches!(response, WebSocketUpgradeResult::Proceed));
    assert_eq!(current(), None);
}

struct ProbeBehavior;
impl AdapterBehavior for ProbeBehavior {
    fn deliver_with_source_indices<'a>(
        &'a self,
        _: &'a DeliverPayload,
        _: &'a AdapterContext,
    ) -> BoxFuture<'a, Result<AdapterDelivery, BoxError>> {
        let expected = current().expect("delivery construction scope");
        Box::pin(async move {
            tokio::task::yield_now().await;
            assert_eq!(current(), Some(expected));
            Ok(AdapterDelivery {
                input: None,
                source_indices: Some(DeliveryInputIndices {
                    message: true,
                    input_responses: vec![None, Some(7)],
                }),
            })
        })
    }
    fn fetch_file(&self) -> Option<FetchFileFn> {
        let expected = current().expect("file factory scope");
        Some(Arc::new(move |_, _| {
            let expected = expected.clone();
            Box::pin(async move {
                tokio::task::yield_now().await;
                assert_eq!(current(), Some(expected.clone()));
                Ok(Some(FetchFileResult::from(bytes::Bytes::from(expected))))
            })
        }))
    }
    fn instrumentation(&self) -> AdapterInstrumentation {
        let expected = current().expect("instrumentation factory scope");
        AdapterInstrumentation {
            metadata: Some(Arc::new(move |_| {
                assert_eq!(current(), Some(expected.clone()));
                Ok(json!(expected))
            })),
            audience: None,
        }
    }
}

#[tokio::test]
async fn adapter_factories_and_delivery_coordinates_retain_their_original_mount() {
    let original = ChannelAdapter {
        behavior: Arc::new(ProbeBehavior),
        ..ChannelAdapter::bare("scope-test")
    };
    let context = AdapterContext::new(
        Default::default(),
        adam_context::share(adam_context::ContextContainer::new()),
    );
    for owner in ["first", "second"] {
        let scoped = adapter(&original, &scope(owner));
        let delivery = scoped
            .behavior
            .deliver_with_source_indices(&DeliverPayload::default(), &context)
            .await
            .unwrap();
        let indices = delivery.source_indices.unwrap();
        assert!(indices.message);
        assert_eq!(indices.input_responses, vec![None, Some(7)]);
        let file = scoped.behavior.fetch_file().unwrap()("ignored".into(), None)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(file.bytes.as_ref(), owner.as_bytes());
        let projector = scoped.behavior.instrumentation().metadata.unwrap();
        assert_eq!(projector(None).unwrap(), json!(owner));
        assert_eq!(current(), None);
    }
}
