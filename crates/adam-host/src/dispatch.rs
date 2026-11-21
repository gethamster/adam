//! Mounts the resolved channel route plan onto an axum [`Router`]
//! (`internal/nitro/routes/channel-dispatch.ts`, `routes/channel-route-context.ts`,
//! `host/application-route-registry.ts`, `host/channel-routes.ts`).
//!
//! One axum route is registered per distinct path pattern; the handler picks the matching
//! [`adam_channel::resolved::ResolvedChannelDefinition`] by method itself (mirroring how a single
//! Nitro virtual handler answers every verb eve registered at that path), so a path can carry an
//! HTTP route, a WebSocket route, or both without fighting axum's per-method routing table.
//!
//! `internal/nitro/host/channel-routes.test.ts` (`registerChannelVirtualHandlers`) is ported at
//! `adam-host/tests/host.rs`: "wraps CORS-enabled HTTP routes and registers preflight handlers" →
//! `preflight_route_answers_derived_cors_headers`, "registers one preflight handler per
//! CORS-enabled path" → `one_preflight_route_serves_every_method_sharing_its_path`, "registers
//! websocket routes with the websocket dispatcher" → `websocket_only_route_rejects_plain_get` +
//! `websocket_route_completes_the_upgrade_handshake` (behavioral half only; eve's virtual-module
//! source-text assertions have no adam equivalent — see that test's doc comment).

use std::collections::{BTreeMap, HashMap};
use std::net::SocketAddr;
use std::sync::Arc;

use adam_channel::adapter::ChannelAdapter;
use adam_channel::channel_address::ChannelAddressInput;
use adam_channel::channel_operations::create_channel_operations;
use adam_channel::compiled_channel::get_channel_instrumentation_kind;
use adam_channel::delivery_metadata::ChannelDeliverySource;
use adam_channel::http::{ChannelResponse, json_error, json_error_with_id};
use adam_channel::http_adapter::http_adapter;
use adam_channel::resolved::ResolvedChannelDefinition;
use adam_channel::route_context::TypeMap;
use adam_channel::route_context::{
    AgentInfoRouteResponse, RouteChannelName, RouteInvocationRuns, RouteSessionCreator,
    RouteSessionInput,
};
use adam_channel::routes::{RouteHandlerArgs, WaitUntilFn};
use adam_channel::session::{SessionHandleMetadata, create_attach_session_fn};
use adam_definitions::channel::ChannelRouteMethod;
use adam_protocol::SessionTraceContext;
use axum::Router;
use axum::extract::{ConnectInfo, FromRequestParts, Path, Request};
use axum::response::Response;
use axum::routing::{any, get};
use http::{Method, StatusCode, header};

use crate::bridge::{to_axum_response, to_channel_request};
use crate::path_pattern::to_axum_path;
use crate::request_tracing::{ChannelRequestSpan, current_request_trace_context};
use crate::state::AppState;
use crate::websocket::handle_websocket_upgrade;
use crate::{agent_info, cors, cron, dev_routes, home};

/// Builds the full router for one resolved bundle: every effective channel route, derived CORS
/// preflight, the home page, health/info (both served by the resolved `channels/eve`/`channels/home`
/// nodes when present, with a host-side fallback below when they are not), the cron trigger, and
/// dev routes in development mode.
pub fn mount(state: Arc<AppState>) -> Router {
    let mut router = Router::new();
    let mut groups: HashMap<String, Vec<ResolvedChannelDefinition>> = HashMap::new();
    let mut order: Vec<String> = Vec::new();
    for channel in state.all_channels.iter() {
        let axum_path = to_axum_path(&channel.url_path);
        if !groups.contains_key(&axum_path) {
            order.push(axum_path.clone());
        }
        groups.entry(axum_path).or_default().push(channel.clone());
    }

    let has_home = groups
        .get("/")
        .is_some_and(|group| group.iter().any(|c| c.method == ChannelRouteMethod::Get));

    for path in order {
        let Some(group) = groups.remove(&path) else {
            continue;
        };
        let group = Arc::new(group);
        let state = state.clone();
        router = router.route(
            &path,
            any(
                move |Path(params): Path<HashMap<String, String>>, request: Request| {
                    let state = state.clone();
                    let group = group.clone();
                    async move { dispatch_group(state, group, params, request).await }
                },
            ),
        );
    }

    for preflight in &state.preflight {
        let axum_path = to_axum_path(&preflight.url_path);
        let cors_options = preflight.cors.clone();
        router = router.route(
            &axum_path,
            axum::routing::options(move |request: Request| {
                let cors_options = cors_options.clone();
                async move {
                    match to_channel_request(request, crate::bridge::MAX_BODY_BYTES).await {
                        Ok(channel_request) => to_axum_response(cors::preflight_response(
                            &cors_options,
                            &channel_request,
                        )),
                        Err(response) => to_axum_response(response),
                    }
                }
            }),
        );
    }

    if !has_home {
        let state = state.clone();
        router = router.route(
            "/",
            get(move |request: Request| {
                let state = state.clone();
                async move {
                    match to_channel_request(request, crate::bridge::MAX_BODY_BYTES).await {
                        Ok(channel_request) => to_axum_response(home::build_home_page_response(
                            &state.agent_name,
                            &channel_request,
                        )),
                        Err(response) => to_axum_response(response),
                    }
                }
            }),
        );
    }

    let cron_path = to_axum_path(adam_protocol::routes::EVE_PRODUCTION_CRON_ROUTE_PATTERN);
    router = router.route(
        &cron_path,
        axum::routing::post({
            let state = state.clone();
            move |axum::extract::Path(token): axum::extract::Path<String>, request: Request| {
                let state = state.clone();
                async move {
                    match to_channel_request(request, crate::bridge::MAX_BODY_BYTES).await {
                        Ok(channel_request) => {
                            to_axum_response(cron::cron_route(state, token, &channel_request).await)
                        }
                        Err(response) => to_axum_response(response),
                    }
                }
            }
        }),
    );

    if state.config.mode.is_development() {
        router = mount_dev_routes(router, state.clone());
    }

    router
}

fn mount_dev_routes(router: Router, state: Arc<AppState>) -> Router {
    use adam_protocol::routes::{
        EVE_DEV_RUNTIME_ARTIFACTS_REBUILD_ROUTE_PATH, EVE_DEV_RUNTIME_ARTIFACTS_RESUME_ROUTE_PATH,
        EVE_DEV_RUNTIME_ARTIFACTS_ROUTE_PATH, EVE_DEV_RUNTIME_ARTIFACTS_SUSPEND_ROUTE_PATH,
    };
    let router = router.route(
        EVE_DEV_RUNTIME_ARTIFACTS_ROUTE_PATH,
        get({
            let state = state.clone();
            move || {
                let state = state.clone();
                async move { to_axum_response(dev_routes::runtime_artifacts_response(&state).await) }
            }
        }),
    );
    let router = router.route(
        EVE_DEV_RUNTIME_ARTIFACTS_REBUILD_ROUTE_PATH,
        axum::routing::post(|| async {
            to_axum_response(dev_routes::runtime_artifacts_not_implemented())
        })
        .get(|| async { to_axum_response(dev_routes::runtime_artifacts_not_implemented()) }),
    );
    let router = router.route(
        EVE_DEV_RUNTIME_ARTIFACTS_SUSPEND_ROUTE_PATH,
        axum::routing::post(|| async {
            to_axum_response(dev_routes::runtime_artifacts_not_implemented())
        }),
    );
    let router = router.route(
        EVE_DEV_RUNTIME_ARTIFACTS_RESUME_ROUTE_PATH,
        axum::routing::post(|| async {
            to_axum_response(dev_routes::runtime_artifacts_not_implemented())
        }),
    );
    router.route(
        &to_axum_path(adam_protocol::routes::EVE_DEV_DISPATCH_SCHEDULE_ROUTE_PATTERN),
        axum::routing::post({
            let state = state.clone();
            move |axum::extract::Path(schedule_id): axum::extract::Path<String>,
                  request: Request| {
                let state = state.clone();
                async move {
                    match to_channel_request(request, crate::bridge::MAX_BODY_BYTES).await {
                        Ok(channel_request) => to_axum_response(
                            dev_routes::dispatch_schedule_route(
                                &state,
                                &schedule_id,
                                &channel_request,
                            )
                            .await,
                        ),
                        Err(response) => to_axum_response(response),
                    }
                }
            }
        }),
    )
}

async fn dispatch_group(
    state: Arc<AppState>,
    group: Arc<Vec<ResolvedChannelDefinition>>,
    params: HashMap<String, String>,
    request: Request,
) -> Response {
    let is_upgrade = request
        .headers()
        .get(header::UPGRADE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.eq_ignore_ascii_case("websocket"));

    let request_ip = request
        .extensions()
        .get::<ConnectInfo<SocketAddr>>()
        .map(|info| info.0.ip().to_string())
        .or_else(|| crate::bridge::forwarded_client_ip(request.headers()));

    let params: BTreeMap<String, String> = params.into_iter().collect();

    if is_upgrade
        && let Some(entry) = group
            .iter()
            .find(|c| c.method == ChannelRouteMethod::Websocket)
    {
        let Some(handler) = entry.websocket.clone() else {
            return to_axum_response(json_error(
                StatusCode::NOT_IMPLEMENTED,
                "This route declares a WebSocket method with no handler.",
            ));
        };
        let (mut parts, body) = request.into_parts();
        let upgrade =
            match axum::extract::WebSocketUpgrade::from_request_parts(&mut parts, &()).await {
                Ok(upgrade) => upgrade,
                Err(rejection) => {
                    return to_axum_response(json_error(
                        StatusCode::BAD_REQUEST,
                        rejection.to_string(),
                    ));
                }
            };
        let request = Request::from_parts(parts, body);
        let channel_request = match to_channel_request(request, crate::bridge::MAX_BODY_BYTES).await
        {
            Ok(channel_request) => channel_request,
            Err(response) => return to_axum_response(response),
        };
        let args =
            build_route_handler_args(&state, entry, params, request_ip, channel_kind(entry), None);
        let scope = local_dev_request_scope(&state, &channel_request);
        let upgraded = scope.run(handle_websocket_upgrade(
            handler,
            channel_request,
            args,
            upgrade,
        ));
        return match upgraded.await {
            Ok(response) => response,
            Err(response) => to_axum_response(response),
        };
    }

    let method = request.method().clone();
    let headers = request.headers().clone();
    let route_key = format!(
        "{} {}",
        method.as_str().to_ascii_uppercase(),
        group.first().map_or("", |entry| entry.url_path.as_str())
    );
    crate::request_tracing::trace_channel_request(&method, &headers, &route_key, |span| {
        dispatch_http(state, group, params, request, request_ip, span)
    })
    .await
}

/// The HTTP half of [`dispatch_group`], run inside the (optional) request span
/// (`dispatchChannelRequest`'s `traceChannelRequest` callback).
async fn dispatch_http(
    state: Arc<AppState>,
    group: Arc<Vec<ResolvedChannelDefinition>>,
    params: BTreeMap<String, String>,
    request: Request,
    request_ip: Option<String>,
    span: Option<ChannelRequestSpan>,
) -> Response {
    // Correlation does not require an eve-owned request span: preserve any active platform span.
    let request_trace_context = current_request_trace_context(span.as_ref());
    let method = request.method().clone();
    let matched = group.iter().find(|entry| {
        entry.method != ChannelRouteMethod::Websocket && matches_method(entry.method, &method)
    });
    let Some(entry) = matched else {
        let allowed: Vec<&str> = group
            .iter()
            .filter(|c| c.method != ChannelRouteMethod::Websocket)
            .map(|c| c.method.as_str())
            .collect();
        return to_axum_response(json_error(
            StatusCode::METHOD_NOT_ALLOWED,
            format!("Allowed methods: {}", allowed.join(", ")),
        ));
    };
    let Some(handler) = entry.handler.clone() else {
        return to_axum_response(json_error(
            StatusCode::NOT_FOUND,
            "No matching route handler.",
        ));
    };
    // Channel identity is known only after resolution; a 404/405 span carries just the route.
    // The stamped instrumentation kind (`channel:<name>`) wins over the raw adapter kind, since
    // behaviorless authored channels keep adapter kind `"http"`.
    let channel_kind = channel_kind(entry);
    if let Some(span) = &span {
        span.set_attribute("eve.channel.name", entry.name.clone());
        span.set_attribute("eve.channel.kind", channel_kind.clone());
    }
    let channel_request = match to_channel_request(request, state.config.max_body_bytes).await {
        Ok(channel_request) => channel_request,
        Err(response) => return to_axum_response(response),
    };
    let cors = entry.cors.clone();
    let args = build_route_handler_args(
        &state,
        entry,
        params,
        request_ip,
        channel_kind,
        request_trace_context,
    );
    let scope = local_dev_request_scope(&state, &channel_request);
    let response = match scope.run(handler(channel_request.clone(), args)).await {
        Ok(response) => response,
        Err(error) => {
            // eve's `logError(log, "channel handler threw", …)`: the details stay in the log,
            // the client only gets an opaque error id to correlate with it.
            // `logError` also marks the active request span failed, under its error-content
            // policy (request spans never record exception content).
            let error_id = adam_tracing::logging::log_error(
                &adam_tracing::logging::create_logger("channel.dispatch"),
                "channel handler threw",
                adam_tracing::logging::Throwable::from_error(&*error),
                Some(vec![
                    (
                        "routeKey".into(),
                        format!("{} {}", entry.method.as_str(), entry.url_path)
                            .as_str()
                            .into(),
                    ),
                    ("channel".into(), entry.name.as_str().into()),
                ]),
            );
            json_error_with_id(
                StatusCode::INTERNAL_SERVER_ERROR,
                "Channel handler failed.",
                error_id,
            )
        }
    };
    let response = match &cors {
        Some(cors) => cors::apply_cors_headers(response, cors, &channel_request),
        None => response,
    };
    // Ties a leased NDJSON stream's lifetime (or any other streaming route response) to the
    // real connection: if the client disconnects mid-stream, hyper drops the response body
    // without exhausting it, and `cancel_stream_on_drop` turns that drop into the same
    // `ChannelRequest.abort` cancellation `adam-channel-eve`'s `serialize_as_ndjson` is already
    // racing against. A no-op for buffered (non-streaming) responses.
    let response = crate::bridge::cancel_stream_on_drop(response, channel_request.abort.clone());
    to_axum_response(response)
}

/// The local-dev request scope a channel handler runs in (`withDevelopmentVercelOidcContext`'s
/// `withLocalDevRequestScope`): only a development host seeds one, from the client address the
/// `adam dev` host stamped and signed. A production host runs handlers in the caller's scope,
/// so forged dev headers there reach nothing.
struct LocalDevRequestScope {
    /// `Some` in development: the address/signature/interactive headers and the secret.
    development: Option<(HashMap<&'static str, String>, Option<String>)>,
}

fn local_dev_request_scope(
    state: &AppState,
    request: &adam_channel::http::ChannelRequest,
) -> LocalDevRequestScope {
    if !state.config.mode.is_development() {
        return LocalDevRequestScope { development: None };
    }
    let headers = [
        adam_runtime::DEVELOPMENT_CLIENT_ADDRESS_HEADER,
        adam_runtime::DEVELOPMENT_CLIENT_ADDRESS_SIGNATURE_HEADER,
        adam_runtime::LOCAL_DEV_INTERACTIVE_CLIENT_HEADER,
    ]
    .into_iter()
    .filter_map(|name| Some((name, request.header(name)?.to_string())))
    .collect();
    LocalDevRequestScope {
        development: Some((headers, state.config.local_dev_transport_secret.clone())),
    }
}

impl LocalDevRequestScope {
    async fn run<F: std::future::Future>(self, callback: F) -> F::Output {
        match self.development {
            None => callback.await,
            Some((headers, secret)) => {
                adam_runtime::with_local_dev_request_scope(
                    |name| headers.get(name).cloned(),
                    secret.as_deref(),
                    callback,
                )
                .await
            }
        }
    }
}

/// The channel kind stamped on spans and delivery metadata: the instrumentation kind, else the
/// adapter kind (`getChannelInstrumentationKind(definition) ?? adapter?.kind ?? "channel"`).
fn channel_kind(channel: &ResolvedChannelDefinition) -> String {
    channel
        .definition
        .as_deref()
        .and_then(get_channel_instrumentation_kind)
        .or_else(|| channel.adapter.as_ref().map(|adapter| adapter.kind.clone()))
        .unwrap_or_else(|| http_adapter().kind)
}

fn matches_method(entry: ChannelRouteMethod, method: &Method) -> bool {
    entry.as_str().eq_ignore_ascii_case(method.as_str())
}

fn build_route_handler_args(
    state: &Arc<AppState>,
    channel: &ResolvedChannelDefinition,
    params: BTreeMap<String, String>,
    request_ip: Option<String>,
    channel_kind: String,
    request_trace_context: Option<SessionTraceContext>,
) -> RouteHandlerArgs {
    let adapter: ChannelAdapter = channel.adapter.clone().unwrap_or_else(http_adapter);
    // The channel's own delivery identity (`createChannelDeliveryMetadata`'s source half): every
    // route on this channel mints a fresh delivery id from it per send, which is what
    // `SessionSendCommandResult::Accepted::delivery_id` — and therefore the `deliveryId` the eve
    // channel's send route and `adam-client` require — actually carries. A bare
    // `SessionHandleMetadata::default()` (no channel kind/name) silently mints none.
    let delivery_source = ChannelDeliverySource {
        accepted_deployment_id: None,
        channel_kind,
        channel_name: channel.name.clone(),
        request_id: None,
        request_trace_context,
    };
    let ops = create_channel_operations(ChannelAddressInput {
        task_delivery_policy: None,
        adapter: adapter.clone(),
        channel_name: channel.name.clone(),
        metadata: Some(delivery_source.clone()),
        runtime: state.config.runtime.clone(),
        turn_policy: channel.turn_policy,
    });
    let attach_session = create_attach_session_fn(
        state.config.runtime.clone(),
        SessionHandleMetadata::from_source(Some(&delivery_source), channel.turn_policy),
    );

    let mut extensions = TypeMap::default();
    extensions.insert(RouteChannelName(channel.name.clone()));
    extensions.insert(adam_channel::route_context::RouteDeliveryRuntime {
        runtime: state.config.runtime.clone(),
        source: delivery_source.clone(),
    });
    extensions.insert(state.config.framework_route_handlers.clone());
    if let Some(resolver) = state.config.remote_agent_stream_headers_resolver.clone() {
        extensions.insert(resolver);
    }
    extensions.insert(build_agent_info_extension(state.clone()));
    // Durable agent invocations (the MCP channel's `agent_*` tools) read their workflow runs
    // through this seam; a host without an engine (fake-runtime tests) has none to offer.
    if let Some(engine) = state.config.engine.clone() {
        extensions.insert(RouteInvocationRuns(Arc::new(
            crate::invocation_runs::EngineInvocationRuns::new(engine),
        )));
    }

    let runtime = state.config.runtime.clone();
    let channel_name = channel.name.clone();
    let session_adapter = adapter.clone();
    extensions.insert(RouteSessionCreator::new(move |input: RouteSessionInput| {
        let runtime = runtime.clone();
        let channel_name = channel_name.clone();
        let adapter = session_adapter.clone();
        async move {
            let request_id = adam_protocol::ulid::create_ulid();
            runtime
                .create_session(input.into_run_input(adapter, Some(channel_name), Some(request_id)))
                .await
        }
    }));

    if let Some(owner) = adam_channel::invoke_tool::AuthoredToolRouteOwner::from_route(channel) {
        let describe_runtime = state.config.runtime.clone();
        let invoke_runtime = state.config.runtime.clone();
        let describe_owner = owner.clone();
        extensions.insert(adam_channel::route_context::RouteAuthoredTools::new(
            move || {
                let runtime = describe_runtime.clone();
                let owner = describe_owner.clone();
                async move { runtime.describe_authored_tools(owner).await }
            },
            move |name, input, options| {
                let runtime = invoke_runtime.clone();
                let owner = owner.clone();
                async move {
                    runtime
                        .invoke_authored_tool(owner, name, input, options)
                        .await
                }
            },
        ));
    }

    let tracker = state.wait_until_tracker.clone();
    let wait_until: WaitUntilFn = Arc::new(move |task| {
        tracker.spawn(task);
    });

    RouteHandlerArgs {
        from: ops.from,
        resolve_session: ops.resolve_session,
        attach_session,
        to: state.cross_channel_to.clone(),
        params,
        wait_until,
        request_ip,
        extensions,
    }
}

fn build_agent_info_extension(state: Arc<AppState>) -> AgentInfoRouteResponse {
    AgentInfoRouteResponse::new(move || {
        let state = state.clone();
        async move {
            Ok(ChannelResponse::ok_json(
                &agent_info::build_agent_info_response(&state.manifest, state.config.mode).await,
            )
            .with_header("cache-control", "no-store")
            // eve's `handleAgentInfoRequest` names the charset.
            .with_header("content-type", "application/json; charset=utf-8"))
        }
    })
}
