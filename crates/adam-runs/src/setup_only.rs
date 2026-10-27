//! Private, fail-closed health reporting before tenant identity is configured.

use std::env;
use std::io;
use std::net::SocketAddr;

use axum::extract::State;
use axum::http::{Method, StatusCode, Uri, header};
use axum::response::{IntoResponse, Response};
use axum::{Json, Router};
use serde::Serialize;

/// Native services that can wait for tenant enrollment without admitting work.
#[derive(Clone, Copy, Debug)]
pub enum Component {
    Discovery,
    Runs,
}

impl Component {
    fn name(self) -> &'static str {
        match self {
            Self::Discovery => "discovery",
            Self::Runs => "runs",
        }
    }
}

/// Read the explicit host enrollment flag. Invalid values fail closed.
#[allow(clippy::disallowed_methods)] // Process bootstrap, outside durable workflow bodies.
pub fn enabled_from_env() -> io::Result<bool> {
    match env::var("SYSTEM_SETUP_ONLY") {
        Ok(value) => parse_enabled(Some(&value)),
        Err(env::VarError::NotPresent) => parse_enabled(None),
        Err(env::VarError::NotUnicode(_)) => Err(invalid("SYSTEM_SETUP_ONLY must be 0 or 1")),
    }
}

fn parse_enabled(value: Option<&str>) -> io::Result<bool> {
    match value {
        None | Some("0") => Ok(false),
        Some("1") => Ok(true),
        Some(_) => Err(invalid("SYSTEM_SETUP_ONLY must be 0 or 1")),
    }
}

/// Setup status must never become a public substitute for the configured API.
pub fn validate_bind(bind: SocketAddr) -> io::Result<SocketAddr> {
    if !bind.ip().is_loopback() {
        return Err(invalid(
            "setup-only services require a loopback bind address",
        ));
    }
    Ok(bind)
}

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}

#[derive(Serialize)]
struct SetupStatus {
    component: &'static str,
    status: &'static str,
    configured: bool,
    execution_enabled: bool,
}

fn router(component: Component) -> Router {
    // No application router, identity, database, or provider is constructed here.
    Router::new().fallback(status).with_state(component)
}

async fn status(State(component): State<Component>, method: Method, uri: Uri) -> Response {
    let healthy = matches!(method, Method::GET | Method::HEAD)
        && matches!(uri.path(), "/" | "/healthz" | "/setup/status");
    let code = if healthy {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    let response = (
        code,
        [(header::CACHE_CONTROL, "no-store")],
        Json(SetupStatus {
            component: component.name(),
            status: "setup_required",
            configured: false,
            execution_enabled: false,
        }),
    )
        .into_response();
    if method == Method::HEAD {
        let (parts, _) = response.into_parts();
        Response::from_parts(parts, axum::body::Body::empty())
    } else {
        response
    }
}

/// Serve private health only, stopping gracefully on SIGTERM or Ctrl-C.
///
/// This must be called before any configured runtime is initialized. Enrollment
/// requires removing the flag and restarting with valid ordinary configuration.
pub async fn serve(bind: SocketAddr, component: Component) -> io::Result<()> {
    let bind = validate_bind(bind)?;
    let shutdown = shutdown_signal()?;
    let listener = tokio::net::TcpListener::bind(bind).await?;
    axum::serve(listener, router(component))
        .with_graceful_shutdown(shutdown)
        .await
}

#[cfg(unix)]
fn shutdown_signal() -> io::Result<impl Future<Output = ()> + Send + 'static> {
    use tokio::signal::unix::{SignalKind, signal};
    let mut interrupt = signal(SignalKind::interrupt())?;
    let mut terminate = signal(SignalKind::terminate())?;
    Ok(async move {
        tokio::select! {
            _ = interrupt.recv() => {},
            _ = terminate.recv() => {},
        }
    })
}

#[cfg(not(unix))]
fn shutdown_signal() -> io::Result<impl Future<Output = ()> + Send + 'static> {
    Ok(async {
        if let Err(error) = tokio::signal::ctrl_c().await {
            tracing::error!(%error, "setup-only shutdown signal unavailable");
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::http::{Method, Request, StatusCode};
    use http_body_util::BodyExt;
    use tower::ServiceExt;

    #[test]
    fn setup_mode_requires_an_explicit_flag() {
        assert!(!parse_enabled(None).unwrap());
        assert!(!parse_enabled(Some("0")).unwrap());
        assert!(parse_enabled(Some("1")).unwrap());
        for value in ["", "true", "false", "yes", " 1", "2"] {
            assert!(parse_enabled(Some(value)).is_err(), "{value}");
        }
    }

    #[test]
    fn only_loopback_addresses_are_accepted() {
        for address in ["127.0.0.1:17400", "127.0.0.2:0", "[::1]:17415"] {
            assert!(validate_bind(address.parse().unwrap()).is_ok());
        }
        for address in ["0.0.0.0:8080", "[::]:8080", "10.0.0.1:8080", "8.8.8.8:80"] {
            assert!(validate_bind(address.parse().unwrap()).is_err());
        }
    }

    #[tokio::test]
    async fn health_reports_the_real_unconfigured_state() {
        for component in [Component::Discovery, Component::Runs] {
            for path in ["/", "/healthz", "/setup/status"] {
                let response = router(component)
                    .oneshot(Request::builder().uri(path).body(Body::empty()).unwrap())
                    .await
                    .unwrap();
                assert_eq!(response.status(), StatusCode::OK);
                assert_eq!(response.headers()["cache-control"], "no-store");
                let body = response.into_body().collect().await.unwrap().to_bytes();
                let value: serde_json::Value = serde_json::from_slice(&body).unwrap();
                assert_eq!(value["status"], "setup_required");
                assert_eq!(value["configured"], false);
                assert_eq!(value["execution_enabled"], false);
                assert_eq!(value["component"], component.name());
            }
        }
    }

    #[tokio::test]
    async fn head_is_healthy_without_a_body() {
        let response = router(Component::Runs)
            .oneshot(
                Request::builder()
                    .method(Method::HEAD)
                    .uri("/healthz")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert!(
            response
                .into_body()
                .collect()
                .await
                .unwrap()
                .to_bytes()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn every_work_request_is_denied_even_with_an_authorization_header() {
        for method in [
            Method::GET,
            Method::POST,
            Method::PUT,
            Method::PATCH,
            Method::DELETE,
            Method::OPTIONS,
        ] {
            for path in [
                "/runs",
                "/invoke",
                "/api/projects",
                "/auth/google",
                "/unknown",
            ] {
                let response = router(Component::Discovery)
                    .oneshot(
                        Request::builder()
                            .method(method.clone())
                            .uri(path)
                            .header("authorization", "Bearer not-a-real-identity")
                            .body(Body::from("{}"))
                            .unwrap(),
                    )
                    .await
                    .unwrap();
                assert_eq!(
                    response.status(),
                    StatusCode::SERVICE_UNAVAILABLE,
                    "{method} {path}"
                );
            }
        }
        for path in ["/", "/healthz", "/setup/status"] {
            let response = router(Component::Runs)
                .oneshot(
                    Request::builder()
                        .method(Method::POST)
                        .uri(path)
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        }
    }
}
