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
    embedded_response(asset, &file.data, file.metadata.mimetype())
}

fn embedded_response(asset: &str, data: &[u8], mime: &str) -> ChannelResponse {
    if asset == "index.html" {
        let Ok(html) = std::str::from_utf8(data) else {
            return ChannelResponse::new(StatusCode::INTERNAL_SERVER_ERROR);
        };
        // Host-specific opt-in keeps the framework's standalone anonymous UI unchanged.
        let html = html.replace(
            "</head>",
            "<meta id=\"adam-browser-auth\" content=\"required\" /></head>",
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
        let response = embedded_response("index.html", b"<head></head><body></body>", "text/html");
        assert_eq!(response.status, StatusCode::OK);
        assert!(
            std::str::from_utf8(&response.body_bytes())
                .unwrap()
                .contains("id=\"adam-browser-auth\"")
        );
        assert_eq!(response.headers["cache-control"], "no-store");
    }
    #[test]
    fn wasm_uses_its_real_mime_type() {
        let response = embedded_response("app-hash.wasm", b"wasm", "application/wasm");
        assert_eq!(response.headers["content-type"], "application/wasm");
        assert_eq!(response.headers["x-content-type-options"], "nosniff");
        assert_eq!(response.body_bytes().as_ref(), b"wasm");
    }
    #[test]
    fn rejects_nested_or_internal_assets() {
        for path in ["/assets/../index.html", "/assets/.gitkeep", "/assets/a/b"] {
            assert_eq!(bundle_response(path).status, StatusCode::NOT_FOUND);
        }
    }
}
