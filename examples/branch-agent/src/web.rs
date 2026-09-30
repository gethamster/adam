//! Serves the existing Adam chat bundle without replacing the host lifecycle.
use adam::channel::http::ChannelResponse;
use http::StatusCode;

pub fn bundle_response(path: &str) -> ChannelResponse {
    let asset = if path.starts_with("/assets/") {
        path.trim_start_matches("/assets/")
    } else {
        "index.html"
    };
    if asset.contains(['/', '\\']) || asset.starts_with('.') {
        return ChannelResponse::new(StatusCode::NOT_FOUND);
    }
    let Some(file) = adam_web::assets::Assets::get(asset) else {
        return ChannelResponse::new(StatusCode::NOT_FOUND);
    };
    embedded_response(
        asset,
        &file.data,
        file.metadata.mimetype(),
        crate::browser::local_login_enabled(),
    )
}

fn embedded_response(asset: &str, data: &[u8], mime: &str, local_login: bool) -> ChannelResponse {
    if asset == "index.html" {
        let Ok(html) = std::str::from_utf8(data) else {
            return ChannelResponse::new(StatusCode::INTERNAL_SERVER_ERROR);
        };
        // Host-specific opt-in keeps the framework's standalone anonymous UI unchanged.
        let login_method = if local_login {
            "local-token"
        } else {
            "google-oidc"
        };
        let html = html.replace(
            "</head>",
            &format!("<meta id=\"adam-browser-auth\" content=\"required\" data-login-method=\"{login_method}\" /></head>"),
        );
        return ChannelResponse::html(StatusCode::OK, html)
            .with_header("cache-control", "no-store");
    }
    ChannelResponse::new(StatusCode::OK)
        .with_header("content-type", mime)
        .with_header("x-content-type-options", "nosniff")
        .with_header("cache-control", "public, max-age=31536000, immutable")
        .with_body(data.to_vec())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn shell_opts_in_without_caching_session_state() {
        for (local_login, method) in [(true, "local-token"), (false, "google-oidc")] {
            let response = embedded_response(
                "index.html",
                b"<head></head><body></body>",
                "text/html",
                local_login,
            );
            assert_eq!(response.status, StatusCode::OK);
            let body = response.body_bytes();
            let html = std::str::from_utf8(&body).unwrap();
            assert!(html.contains("id=\"adam-browser-auth\" content=\"required\""));
            assert!(html.contains(&format!("data-login-method=\"{method}\"")));
            assert_eq!(response.headers["cache-control"], "no-store");
        }
    }
    #[test]
    fn invalid_shell_encoding_returns_server_error() {
        assert_eq!(
            embedded_response("index.html", &[0xff], "text/html", false).status,
            StatusCode::INTERNAL_SERVER_ERROR
        );
    }
    #[test]
    fn wasm_uses_its_real_mime_type() {
        let response = embedded_response("app-hash.wasm", b"wasm", "application/wasm", false);
        assert_eq!(response.headers["content-type"], "application/wasm");
        assert_eq!(response.headers["x-content-type-options"], "nosniff");
        assert_eq!(response.body_bytes().as_ref(), b"wasm");
    }
    #[test]
    fn root_and_session_routes_embed_the_auth_marker() {
        for path in ["/", "/s/example-session", "/assets/index.html"] {
            let response = bundle_response(path);
            assert_eq!(response.status, StatusCode::OK);
            assert_eq!(response.headers["cache-control"], "no-store");
            let body = response.body_bytes();
            let html = std::str::from_utf8(&body).unwrap();
            assert!(
                html.contains("id=\"adam-browser-auth\" content=\"required\" data-login-method=\"")
            );
        }
        assert_eq!(
            bundle_response("/assets/absent.wasm").status,
            StatusCode::NOT_FOUND
        );
    }
    #[test]
    fn rejects_nested_or_internal_assets() {
        for path in ["/assets/../index.html", "/assets/.gitkeep", "/assets/a/b"] {
            assert_eq!(bundle_response(path).status, StatusCode::NOT_FOUND);
        }
    }
}
