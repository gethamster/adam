//! Serves a `rust-embed` bundle (currently `adam-web`'s `trunk`-built chat UI, but this is
//! generic over any [`RustEmbed`] type) at a mount path, additively — nothing else in this crate
//! calls it; a binary wires it in with `.merge(serve_static_bundle::<adam_web::assets::Assets>("/"))`
//! alongside [`crate::build_router`]'s own `Router`.
//!
//! adam-web cannot depend on this crate (`adam-web` is scoped to `adam-protocol` + `adam-client`
//! only), so the embedding lives on adam-web's side (`adam_web::assets::Assets`) and this is
//! just a generic "serve an embedded directory, falling back to `index.html` for any path that
//! isn't a real file" helper — the SPA-shell pattern a Leptos CSR app needs, since
//! `/s/<sessionId>` is a client-side "route" `adam-web`'s own `web_sys::window().location()` read
//! resolves, not a server one.

use axum::Router;
use axum::body::Body;
use axum::extract::Path;
use axum::http::{HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use rust_embed::RustEmbed;

/// Builds a [`Router`] serving every file `E` embeds under `mount_path`, with any path that
/// doesn't match a real embedded file falling back to `index.html` (a missing `index.html` in
/// the bundle itself is a 404 — that only happens if `trunk build` was never run, since
/// `adam-web`'s `dist/` starts out holding just a `.gitkeep` placeholder).
///
/// `mount_path` is normalized: a trailing `/` is stripped (`"/"` and `""` both mean "serve at the
/// root"). The returned router has its own literal routes (not built with `.nest`), so callers
/// `.merge()` it directly into a larger `Router` — see [`crate::build_router`].
pub fn serve_static_bundle<E: RustEmbed + Send + Sync + 'static>(mount_path: &str) -> Router {
    let trimmed = mount_path.trim_end_matches('/');
    let index_path = if trimmed.is_empty() {
        "/".to_string()
    } else {
        trimmed.to_string()
    };
    let wildcard_path = format!("{trimmed}/{{*path}}");

    Router::new()
        .route(&index_path, get(serve_index::<E>))
        .route(&wildcard_path, get(serve_asset::<E>))
}

async fn serve_index<E: RustEmbed>() -> Response {
    serve_embedded::<E>("index.html")
}

async fn serve_asset<E: RustEmbed>(Path(path): Path<String>) -> Response {
    // A real embedded file (the wasm-bindgen glue, the `.wasm` binary, `style-<hash>.css`, ...)
    // is served as itself; anything else (an unknown sub-path, or a client-side "route" like
    // `s/<sessionId>`) falls back to `index.html`, the SPA-shell pattern this exists for.
    if E::get(&path).is_some() {
        serve_embedded::<E>(&path)
    } else {
        serve_embedded::<E>("index.html")
    }
}

fn serve_embedded<E: RustEmbed>(path: &str) -> Response {
    match E::get(path) {
        Some(file) => {
            let mut response = Response::builder().status(StatusCode::OK);
            if let Some(headers) = response.headers_mut() {
                let mime = file.metadata.mimetype();
                if let Ok(value) = HeaderValue::from_str(mime) {
                    headers.insert(header::CONTENT_TYPE, value);
                }
            }
            response
                .body(Body::from(file.data.into_owned()))
                .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
        }
        None => StatusCode::NOT_FOUND.into_response(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::to_bytes;
    use rust_embed::RustEmbed;
    use tower::ServiceExt;

    #[derive(RustEmbed)]
    #[folder = "tests/fixtures/static_bundle"]
    struct FixtureAssets;

    #[tokio::test]
    async fn serves_a_real_embedded_file_at_the_mount_path() {
        let app = serve_static_bundle::<FixtureAssets>("/ui");
        let response = app
            .oneshot(
                axum::http::Request::builder()
                    .uri("/ui/app.js")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        assert_eq!(&body[..], b"console.log('hi');\n");
    }

    #[tokio::test]
    async fn falls_back_to_index_html_for_an_unknown_sub_path() {
        let app = serve_static_bundle::<FixtureAssets>("/ui");
        let response = app
            .oneshot(
                axum::http::Request::builder()
                    .uri("/ui/s/abc123")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        assert!(String::from_utf8_lossy(&body).contains("<!doctype html>"));
    }

    #[tokio::test]
    async fn serves_index_html_at_the_bare_mount_path() {
        let app = serve_static_bundle::<FixtureAssets>("/ui/");
        let response = app
            .oneshot(
                axum::http::Request::builder()
                    .uri("/ui")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
    }
}
