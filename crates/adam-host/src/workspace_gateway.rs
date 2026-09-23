//! The public front of a multi-agent workspace deployment (eve
//! `internal/vercel/build-agent-workspace.ts`, `build-multi-agent-landing-page.ts`,
//! `eve-service-contribution.ts`'s route transforms).
//!
//! eve deploys an `agents/` workspace as one Vercel Services project: every member is its own
//! service, the project routes `^/eve/<name>/v1/(.*)$` to that member with the request path
//! rewritten to `/eve/v1/$1` and `^/eve/<name>/?$` to the member's `/`, and a static `/` landing
//! page reports how many agents are up. The member itself never sees its public prefix on a
//! request; it learns it from `EVE_PUBLIC_ROUTE_PREFIX` to mint callback URLs.
//!
//! adam's self-hosted twin keeps that shape: each member runs as its own `serve` process (its own
//! app root, store, globals and `EVE_PUBLIC_ROUTE_PREFIX`), and this gateway is the Vercel
//! routing layer in front of them — the same two rewrites per member, the landing page at `/`,
//! and a 404 for everything else. Bodies stream in both directions, so NDJSON session streams
//! pass through unbuffered, and a WebSocket upgrade (a channel's `ws()` route under `/eve/v1`)
//! is relayed: when the member answers `101 Switching Protocols`, the gateway splices the two
//! upgraded connections together byte for byte, the way Vercel's edge proxies an upgrade to the
//! member's service.

use std::future::Future;
use std::net::SocketAddr;
use std::sync::Arc;

use axum::Router;
use axum::body::Body;
use axum::extract::{Request, State};
use axum::response::{IntoResponse, Response};
use http::{HeaderValue, Method, StatusCode, Uri, header};
use hyper_util::client::legacy::Client;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::{TokioExecutor, TokioIo};

use crate::BoxError;
use crate::home::build_home_page_html;

/// The route namespace every member is mounted under (`/eve/<name>`).
pub const WORKSPACE_ROUTE_NAMESPACE: &str = "/eve";

/// One workspace member behind the gateway.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WorkspaceMount {
    /// The `agents/<name>` member name, which is also its public URL segment.
    pub name: String,
    /// Where the member's own `serve` process listens.
    pub upstream: SocketAddr,
}

impl WorkspaceMount {
    /// The member's public route prefix (`/eve/<name>`, eve's `publicRoutePrefix`).
    pub fn route_prefix(&self) -> String {
        workspace_route_prefix(&self.name)
    }
}

/// `/eve/<name>`: the public route prefix of workspace member `name`.
pub fn workspace_route_prefix(name: &str) -> String {
    format!("{WORKSPACE_ROUTE_NAMESPACE}/{name}")
}

/// `buildMultiAgentLandingPage`: the static root page of a multi-agent deployment.
pub fn build_multi_agent_landing_page(agent_count: usize) -> String {
    let detail = format!(
        "{agent_count} {} up and accepting messages.",
        if agent_count == 1 {
            "agent is"
        } else {
            "agents are"
        }
    );
    build_home_page_html("eve agents", &detail, None)
}

/// Where a public request path goes (the Vercel route table eve's workspace build emits).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum GatewayRoute {
    /// `/`: the landing page.
    Landing,
    /// A member route, with the path the member itself serves.
    Member {
        index: usize,
        path: String,
    },
    NotFound,
}

/// Resolves `path` against the mounts: `^/eve/<name>/?$` → the member's `/`, and
/// `^/eve/<name>/v1/(.*)$` → the member's `/eve/v1/$1` (`createEveHomePathRoute`,
/// `createEveServiceRouteSrc` and their `request.path` transforms).
pub fn resolve_gateway_route(mounts: &[WorkspaceMount], path: &str) -> GatewayRoute {
    if path == "/" {
        return GatewayRoute::Landing;
    }
    for (index, mount) in mounts.iter().enumerate() {
        let prefix = mount.route_prefix();
        let Some(rest) = path.strip_prefix(&prefix) else {
            continue;
        };
        if rest.is_empty() || rest == "/" {
            return GatewayRoute::Member {
                index,
                path: "/".to_string(),
            };
        }
        if let Some(tail) = rest.strip_prefix("/v1/") {
            return GatewayRoute::Member {
                index,
                path: format!("/eve/v1/{tail}"),
            };
        }
    }
    GatewayRoute::NotFound
}

struct GatewayState {
    mounts: Vec<WorkspaceMount>,
    landing_page: String,
    client: Client<HttpConnector, Body>,
}

/// The gateway router: the landing page at `/`, each member under `/eve/<name>`, 404 otherwise.
pub fn workspace_gateway_router(mounts: Vec<WorkspaceMount>) -> Router {
    let landing_page = build_multi_agent_landing_page(mounts.len());
    let client = Client::builder(TokioExecutor::new()).build_http();
    let state = Arc::new(GatewayState {
        mounts,
        landing_page,
        client,
    });
    Router::new().fallback(route_request).with_state(state)
}

async fn route_request(State(state): State<Arc<GatewayState>>, request: Request) -> Response {
    match resolve_gateway_route(&state.mounts, request.uri().path()) {
        GatewayRoute::Landing if matches!(*request.method(), Method::GET | Method::HEAD) => (
            [
                (header::CONTENT_TYPE, "text/html; charset=utf-8"),
                (header::CACHE_CONTROL, "no-store"),
            ],
            state.landing_page.clone(),
        )
            .into_response(),
        GatewayRoute::Landing => StatusCode::METHOD_NOT_ALLOWED.into_response(),
        GatewayRoute::NotFound => (StatusCode::NOT_FOUND, "Not Found").into_response(),
        GatewayRoute::Member { index, path } => {
            let mount = &state.mounts[index];
            match forward(&state.client, mount, &path, request).await {
                Ok(response) => response,
                Err(error) => {
                    tracing::warn!(agent = %mount.name, %error, "workspace gateway upstream failed");
                    (
                        StatusCode::BAD_GATEWAY,
                        format!("The {} agent is not reachable.", mount.name),
                    )
                        .into_response()
                }
            }
        }
    }
}

async fn forward(
    client: &Client<HttpConnector, Body>,
    mount: &WorkspaceMount,
    path: &str,
    mut request: Request,
) -> Result<Response, BoxError> {
    let query = request
        .uri()
        .query()
        .map(|query| format!("?{query}"))
        .unwrap_or_default();
    let uri: Uri = format!("http://{}{path}{query}", mount.upstream).parse()?;
    // The member renders its home page hint and resolves its public origin from the forwarded
    // headers, exactly as it would behind Vercel's edge.
    let headers = request.headers_mut();
    if !headers.contains_key("x-forwarded-host")
        && let Some(host) = headers.get(header::HOST).cloned()
    {
        headers.insert("x-forwarded-host", host);
    }
    if !headers.contains_key("x-forwarded-proto") {
        headers.insert("x-forwarded-proto", HeaderValue::from_static("http"));
    }
    *request.uri_mut() = uri;
    // An upgrade keeps its hop-by-hop `Connection`/`Upgrade` headers so the member can accept it;
    // the client side of the upgrade is claimed before the request moves upstream.
    let client_upgrade =
        is_upgrade_request(request.headers()).then(|| hyper::upgrade::on(&mut request));
    let mut response = client.request(request).await?;
    if let Some(client_upgrade) = client_upgrade
        && response.status() == StatusCode::SWITCHING_PROTOCOLS
    {
        let upstream_upgrade = hyper::upgrade::on(&mut response);
        let agent = mount.name.clone();
        tokio::spawn(async move {
            match tokio::try_join!(client_upgrade, upstream_upgrade) {
                Ok((client, upstream)) => {
                    let mut client = TokioIo::new(client);
                    let mut upstream = TokioIo::new(upstream);
                    if let Err(error) =
                        tokio::io::copy_bidirectional(&mut client, &mut upstream).await
                    {
                        tracing::debug!(%agent, %error, "workspace gateway upgrade relay ended");
                    }
                }
                Err(error) => {
                    tracing::warn!(%agent, %error, "workspace gateway upgrade failed");
                }
            }
        });
    }
    Ok(response.map(Body::new))
}

/// Whether `headers` ask to switch protocols (`Connection: upgrade` plus an `Upgrade` token).
fn is_upgrade_request(headers: &http::HeaderMap) -> bool {
    headers.contains_key(header::UPGRADE)
        && headers
            .get_all(header::CONNECTION)
            .iter()
            .filter_map(|value| value.to_str().ok())
            .flat_map(|value| value.split(','))
            .any(|token| token.trim().eq_ignore_ascii_case("upgrade"))
}

/// Serves the gateway on `listener` until `shutdown` resolves.
pub async fn serve_workspace_gateway(
    listener: tokio::net::TcpListener,
    mounts: Vec<WorkspaceMount>,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> Result<(), BoxError> {
    let router = workspace_gateway_router(mounts);
    axum::serve(listener, router.into_make_service())
        .with_graceful_shutdown(shutdown)
        .await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mounts() -> Vec<WorkspaceMount> {
        ["research", "support", "support2"]
            .iter()
            .enumerate()
            .map(|(index, name)| WorkspaceMount {
                name: (*name).to_string(),
                upstream: SocketAddr::from(([127, 0, 0, 1], 4000 + index as u16)),
            })
            .collect()
    }

    fn member(index: usize, path: &str) -> GatewayRoute {
        GatewayRoute::Member {
            index,
            path: path.to_string(),
        }
    }

    #[test]
    fn routes_each_member_under_its_canonical_prefix() {
        let mounts = mounts();
        assert_eq!(resolve_gateway_route(&mounts, "/"), GatewayRoute::Landing);
        assert_eq!(
            resolve_gateway_route(&mounts, "/eve/research/v1/session"),
            member(0, "/eve/v1/session")
        );
        assert_eq!(
            resolve_gateway_route(&mounts, "/eve/support/v1/session/s1/stream"),
            member(1, "/eve/v1/session/s1/stream")
        );
        assert_eq!(
            resolve_gateway_route(&mounts, "/eve/support"),
            member(1, "/")
        );
        assert_eq!(
            resolve_gateway_route(&mounts, "/eve/support/"),
            member(1, "/")
        );
        // Digit-bearing names keep their public segment and never match a shorter peer.
        assert_eq!(
            resolve_gateway_route(&mounts, "/eve/support2/v1/health"),
            member(2, "/eve/v1/health")
        );
    }

    #[test]
    fn everything_outside_the_member_routes_is_not_found() {
        let mounts = mounts();
        for path in [
            "/eve/v1/health",
            "/eve/unknown/v1/health",
            "/eve/support/v2/health",
            "/eve/support/v1",
            "/eve/supportx/v1/health",
            "/index.html",
        ] {
            assert_eq!(
                resolve_gateway_route(&mounts, path),
                GatewayRoute::NotFound,
                "{path}"
            );
        }
    }

    #[test]
    fn the_landing_page_counts_the_agents() {
        let page = build_multi_agent_landing_page(2);
        assert!(page.contains("2 agents are up and accepting messages."));
        assert!(page.contains("eve agents"));
        assert!(!page.contains("terminal-cmd\""));
        assert!(
            build_multi_agent_landing_page(1).contains("1 agent is up and accepting messages.")
        );
    }

    #[tokio::test]
    async fn forwards_rewritten_paths_and_queries_to_the_member() {
        let upstream = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream_addr = upstream.local_addr().unwrap();
        let echo = Router::new().fallback(|request: Request| async move {
            let forwarded = request
                .headers()
                .get("x-forwarded-host")
                .and_then(|value| value.to_str().ok())
                .unwrap_or("")
                .to_string();
            format!("{} {}", request.uri(), forwarded)
        });
        tokio::spawn(async move {
            axum::serve(upstream, echo).await.unwrap();
        });
        let gateway = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let gateway_addr = gateway.local_addr().unwrap();
        let mounts = vec![WorkspaceMount {
            name: "a".to_string(),
            upstream: upstream_addr,
        }];
        tokio::spawn(serve_workspace_gateway(
            gateway,
            mounts,
            std::future::pending(),
        ));

        let client: Client<HttpConnector, Body> =
            Client::builder(TokioExecutor::new()).build_http();
        let get = |path: &str| {
            let uri: Uri = format!("http://{gateway_addr}{path}").parse().unwrap();
            let client = client.clone();
            async move {
                let response = client.get(uri).await.unwrap();
                let status = response.status();
                let body = axum::body::to_bytes(Body::new(response.into_body()), usize::MAX)
                    .await
                    .unwrap();
                (status, String::from_utf8(body.to_vec()).unwrap())
            }
        };
        let (status, body) = get("/eve/a/v1/session/s1/stream?startIndex=2").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            body,
            format!("/eve/v1/session/s1/stream?startIndex=2 {gateway_addr}")
        );
        let (_, body) = get("/eve/a").await;
        assert!(body.starts_with("/ "), "{body}");
        let (status, body) = get("/").await;
        assert_eq!(status, StatusCode::OK);
        assert!(body.contains("1 agent is up and accepting messages."));
        let (status, _) = get("/eve/b/v1/health").await;
        assert_eq!(status, StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn relays_websocket_upgrades_to_the_member() {
        use axum::extract::ws::{Message, WebSocketUpgrade};
        use futures::{SinkExt, StreamExt};
        use tokio_tungstenite::tungstenite;

        let upstream = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream_addr = upstream.local_addr().unwrap();
        let echo = Router::new().route(
            "/eve/v1/voice",
            axum::routing::get(|ws: WebSocketUpgrade| async move {
                ws.on_upgrade(|mut socket| async move {
                    while let Some(Ok(message)) = socket.recv().await {
                        if let Message::Text(text) = message {
                            let reply = format!("echo: {}", text.as_str());
                            if socket.send(Message::Text(reply.into())).await.is_err() {
                                break;
                            }
                        }
                    }
                })
            }),
        );
        tokio::spawn(async move {
            axum::serve(upstream, echo).await.unwrap();
        });
        let gateway = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let gateway_addr = gateway.local_addr().unwrap();
        tokio::spawn(serve_workspace_gateway(
            gateway,
            vec![WorkspaceMount {
                name: "a".to_string(),
                upstream: upstream_addr,
            }],
            std::future::pending(),
        ));

        let stream = tokio::net::TcpStream::connect(gateway_addr).await.unwrap();
        let (mut socket, response) =
            tokio_tungstenite::client_async(format!("ws://{gateway_addr}/eve/a/v1/voice"), stream)
                .await
                .expect("the upgrade is relayed");
        assert_eq!(response.status(), StatusCode::SWITCHING_PROTOCOLS);
        for text in ["hello", "again"] {
            socket.send(tungstenite::Message::text(text)).await.unwrap();
            let reply = socket.next().await.unwrap().unwrap();
            assert_eq!(reply.into_text().unwrap().as_str(), format!("echo: {text}"));
        }
        socket.close(None).await.unwrap();

        // Only the member's `/eve/<name>/v1/*` routes are reachable, upgrades included.
        let stream = tokio::net::TcpStream::connect(gateway_addr).await.unwrap();
        match tokio_tungstenite::client_async(format!("ws://{gateway_addr}/eve/v1/voice"), stream)
            .await
        {
            Err(tungstenite::Error::Http(response)) => {
                assert_eq!(response.status(), StatusCode::NOT_FOUND);
            }
            other => panic!("expected a 404 handshake, got {:?}", other.map(|_| ())),
        }
    }

    #[test]
    fn detects_upgrade_requests() {
        let mut headers = http::HeaderMap::new();
        assert!(!is_upgrade_request(&headers));
        headers.insert(header::UPGRADE, HeaderValue::from_static("websocket"));
        assert!(!is_upgrade_request(&headers));
        headers.insert(
            header::CONNECTION,
            HeaderValue::from_static("keep-alive, Upgrade"),
        );
        assert!(is_upgrade_request(&headers));
    }
}
