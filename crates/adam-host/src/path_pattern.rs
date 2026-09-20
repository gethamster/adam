//! Converts eve's route path syntax (`:param`, `[param]`) to axum 0.8's (`{param}`).
//!
//! `adam-compiler`'s `route_patterns_overlap` (`compiler/channel-route-plan.rs`) already accepts
//! both eve's colon params and Next.js-style bracket params (`[id]`) as parameter segments; this
//! module is the host-side counterpart that makes either spelling routable on axum.

/// Rewrites one eve/Next-style path pattern into axum's `{param}` syntax.
pub fn to_axum_path(path: &str) -> String {
    path.split('/')
        .map(rewrite_segment)
        .collect::<Vec<_>>()
        .join("/")
}

fn rewrite_segment(segment: &str) -> String {
    if let Some(name) = segment.strip_prefix(':') {
        return format!("{{{name}}}");
    }
    if segment.len() >= 3
        && let Some(inner) = segment.strip_prefix('[').and_then(|s| s.strip_suffix(']'))
        && !inner.contains(']')
    {
        return format!("{{{inner}}}");
    }
    segment.to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rewrites_colon_and_bracket_params() {
        assert_eq!(
            to_axum_path("/eve/v1/session/:sessionId/stream"),
            "/eve/v1/session/{sessionId}/stream"
        );
        assert_eq!(
            to_axum_path("/eve/v1/connections/:name/callback/:attemptId/:token"),
            "/eve/v1/connections/{name}/callback/{attemptId}/{token}"
        );
        assert_eq!(to_axum_path("/api/[id]/edit"), "/api/{id}/edit");
        assert_eq!(to_axum_path("/eve/v1/health"), "/eve/v1/health");
    }
}
