//! Applies a channel's normalized CORS policy to outgoing responses, and answers the derived
//! `OPTIONS` preflight routes (`internal/nitro/host/channel-routes.ts`'s `addChannelCorsPreflightHandler`,
//! which in eve delegates to Nitro's H3 `handleCors`).

use adam_channel::http::{ChannelRequest, ChannelResponse};
use adam_definitions::channel::{
    CorsOrigin, NormalizedChannelCorsOptions, NormalizedMaxAge, WildcardOrList,
};
use http::StatusCode;

fn allowed_origin<'a>(
    cors: &'a NormalizedChannelCorsOptions,
    request_origin: Option<&str>,
) -> Option<&'a str> {
    match cors.origin.as_ref() {
        None => None,
        Some(CorsOrigin::Any(_)) => Some("*"),
        Some(CorsOrigin::Null(_)) => Some("null"),
        Some(CorsOrigin::List(list)) => request_origin.and_then(|origin| {
            list.iter()
                .find(|allowed| allowed.as_str() == origin)
                .map(String::as_str)
        }),
    }
}

fn methods_header(cors: &NormalizedChannelCorsOptions) -> Option<String> {
    match cors.methods.as_ref()? {
        WildcardOrList::Wildcard(_) => Some("*".to_string()),
        WildcardOrList::List(methods) => Some(methods.join(",")),
    }
}

fn headers_header(cors: &NormalizedChannelCorsOptions, requested: Option<&str>) -> Option<String> {
    match cors.allow_headers.as_ref()? {
        WildcardOrList::Wildcard(_) => Some(requested.unwrap_or("*").to_string()),
        WildcardOrList::List(headers) => Some(headers.join(",")),
    }
}

fn expose_header(cors: &NormalizedChannelCorsOptions) -> Option<String> {
    match cors.expose_headers.as_ref()? {
        WildcardOrList::Wildcard(_) => Some("*".to_string()),
        WildcardOrList::List(headers) => Some(headers.join(",")),
    }
}

/// Decorates a non-preflight response with the simple-request CORS headers.
pub fn apply_cors_headers(
    mut response: ChannelResponse,
    cors: &NormalizedChannelCorsOptions,
    request: &ChannelRequest,
) -> ChannelResponse {
    let request_origin = request.header("origin");
    if let Some(origin) = allowed_origin(cors, request_origin) {
        response = response.with_header("access-control-allow-origin", origin);
        if origin != "*" {
            response = response.with_header("vary", "Origin");
        }
    }
    if cors.credentials == Some(true) {
        response = response.with_header("access-control-allow-credentials", "true");
    }
    if let Some(expose) = expose_header(cors) {
        response = response.with_header("access-control-expose-headers", &expose);
    }
    response
}

/// Builds the `OPTIONS` preflight response for one derived preflight route
/// (`compile/channel-cors-conflict`-checked at compile time, so every effective route sharing a
/// path here already agrees on one policy).
pub fn preflight_response(
    cors: &NormalizedChannelCorsOptions,
    request: &ChannelRequest,
) -> ChannelResponse {
    let status = cors
        .preflight
        .as_ref()
        .and_then(|p| p.status_code)
        .and_then(|code| StatusCode::from_u16(code).ok())
        .unwrap_or(StatusCode::NO_CONTENT);
    let mut response = ChannelResponse::new(status).with_header("cache-control", "no-store");
    let request_origin = request.header("origin");
    if let Some(origin) = allowed_origin(cors, request_origin) {
        response = response.with_header("access-control-allow-origin", origin);
        if origin != "*" {
            response = response.with_header("vary", "Origin");
        }
    }
    if cors.credentials == Some(true) {
        response = response.with_header("access-control-allow-credentials", "true");
    }
    if let Some(methods) = methods_header(cors) {
        response = response.with_header("access-control-allow-methods", &methods);
    }
    let requested_headers = request.header("access-control-request-headers");
    if let Some(headers) = headers_header(cors, requested_headers) {
        response = response.with_header("access-control-allow-headers", &headers);
    }
    match cors.max_age.as_ref() {
        Some(NormalizedMaxAge::Text(seconds)) => {
            response = response.with_header("access-control-max-age", seconds);
        }
        Some(NormalizedMaxAge::Off(_)) | None => {}
    }
    response
}

#[cfg(test)]
mod tests {
    use super::*;
    use adam_definitions::channel::{CorsPreflight, Star};
    use url::Url;

    fn cors_any() -> NormalizedChannelCorsOptions {
        NormalizedChannelCorsOptions {
            origin: Some(CorsOrigin::Any(Star)),
            methods: Some(WildcardOrList::List(vec!["GET".into(), "POST".into()])),
            allow_headers: Some(WildcardOrList::Wildcard(Star)),
            expose_headers: None,
            credentials: None,
            max_age: None,
            preflight: Some(CorsPreflight {
                status_code: Some(204),
            }),
        }
    }

    #[test]
    fn preflight_answers_with_derived_headers() {
        let request = ChannelRequest::new(http::Method::OPTIONS, Url::parse("http://x/y").unwrap())
            .with_header("origin", "https://app.example")
            .with_header("access-control-request-headers", "x-eve-session-id");
        let response = preflight_response(&cors_any(), &request);
        assert_eq!(response.status, StatusCode::NO_CONTENT);
        assert_eq!(response.header("access-control-allow-origin"), Some("*"));
        assert_eq!(
            response.header("access-control-allow-methods"),
            Some("GET,POST")
        );
        assert_eq!(
            response.header("access-control-allow-headers"),
            Some("x-eve-session-id")
        );
    }
}
