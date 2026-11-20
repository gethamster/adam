use super::*;
use adam_channel::cross_channel_receive::{create_cross_channel_to_fn, to_cross_channel_targets};
use adam_channel::resolved::ResolvedChannelDefinition;
use adam_channel::routes::RouteDefinition;
use adam_channel::session::{SessionHandleMetadata, create_attach_session_fn};
use adam_channel_eve::framework_routes::FrameworkRouteHandlers;
use adam_host::config::{HostConfig, HostMode};
use adam_host::state::AppState;
use axum::body::Body;
use axum::extract::Request;
use axum::middleware::Next;

#[derive(Clone, Default)]
pub(super) struct Traffic(pub Arc<Mutex<Vec<(String, Value)>>>);

pub(super) struct HttpHost {
    stop: tokio_util::sync::CancellationToken,
    task: tokio::task::JoinHandle<()>,
}

impl HttpHost {
    pub async fn start(
        listener: tokio::net::TcpListener,
        fixture: &Fixture,
        traffic: Traffic,
    ) -> Self {
        let source = RuntimeCompiledArtifactsSource::bundled();
        let bundle =
            adam_runtime::compiled_agent_cache::get_compiled_runtime_agent_bundle(&source, None)
                .await
                .unwrap();
        let channel = eve_channel();
        let channels = Arc::new(
            channel
                .routes
                .iter()
                .filter_map(|route| match route {
                    RouteDefinition::Http(http) => Some(ResolvedChannelDefinition {
                        name: "eve".into(),
                        method: http.method.into(),
                        url_path: http.path.clone(),
                        cors: channel.cors.clone(),
                        fetch: http.handler.clone(),
                        handler: Some(http.handler.clone()),
                        websocket: None,
                        receive: channel.receive.clone(),
                        definition: Some(channel.clone()),
                        adapter: Some(channel.adapter.clone()),
                        turn_policy: channel.turn_policy,
                        logical_path: "channels/eve.ts".into(),
                        source_id: "channels/eve".into(),
                        export_name: None,
                    }),
                    _ => None,
                })
                .collect::<Vec<_>>(),
        );
        let runtime: adam_channel::runtime::SharedRuntime = fixture.runtime.clone();
        let origin = format!("http://{}", listener.local_addr().unwrap());
        let state = Arc::new(AppState {
            manifest: adam_runtime::loaders::load_compiled_manifest(
                &adam_runtime::runtime_session::get_active_runtime_session(),
                &source,
            )
            .unwrap(),
            module_map: bundle.module_map.clone(),
            cross_channel_to: create_cross_channel_to_fn(
                runtime.clone(),
                to_cross_channel_targets(&channels),
            ),
            attach_session: create_attach_session_fn(
                runtime.clone(),
                SessionHandleMetadata::default(),
            ),
            all_channels: channels,
            preflight: vec![],
            wait_until_tracker: tokio_util::task::TaskTracker::new(),
            cron_token: "unused-fixture-cron-token".into(),
            agent_name: "nested-parent-proof".into(),
            config: HostConfig::new(
                source,
                runtime,
                listener.local_addr().unwrap(),
                fixture.clock.clone(),
            )
            .with_engine(fixture.engine.clone())
            .with_public_url(origin)
            .with_mode(HostMode::Development)
            .with_sweeper_interval(None)
            .with_framework_route_handlers(FrameworkRouteHandlers {
                session_callback: Some(
                    adam_subagents::callback_route::session_callback_route_handler(
                        fixture.engine.clone(),
                    ),
                ),
                task_input: Some(adam_subagents::task_input_route::task_input_route_handler(
                    fixture.engine.clone(),
                )),
                ..Default::default()
            }),
        });
        let router = adam_host::dispatch::mount(state).layer(axum::middleware::from_fn(
            move |request: Request, next: Next| {
                let traffic = traffic.clone();
                async move {
                    if request.method() == http::Method::POST
                        && request.uri().path().contains("/callback/")
                    {
                        let (parts, body) = request.into_parts();
                        let bytes = axum::body::to_bytes(body, 1024 * 1024).await.unwrap();
                        traffic.0.lock().unwrap().push((
                            parts.uri.path().into(),
                            serde_json::from_slice(&bytes).unwrap(),
                        ));
                        next.run(Request::from_parts(parts, Body::from(bytes)))
                            .await
                    } else {
                        next.run(request).await
                    }
                }
            },
        ));
        let stop = tokio_util::sync::CancellationToken::new();
        let stopping = stop.clone();
        let task = tokio::spawn(async move {
            axum::serve(listener, router)
                .with_graceful_shutdown(stopping.cancelled_owned())
                .await
                .unwrap();
        });
        Self { stop, task }
    }
    pub async fn close(self) {
        self.stop.cancel();
        self.task.await.unwrap();
    }
}
