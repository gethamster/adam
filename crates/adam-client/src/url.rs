//! Builds a fetchable URL from a caller-provided host and an eve route path (`client/url.ts`).

use adam_protocol::routes::join_eve_route_path;
use url::Url;

/// `host` may be an absolute origin (`https://agent.example.com`) or a same-origin prefix
/// (`/api`). `route_path` may carry its own query string (`/path?a=1`); it is split off before
/// path joining. Explicit `search_params` win over same-named embedded query params.
pub fn create_client_url(
    host: &str,
    route_path: &str,
    search_params: Option<&[(&str, &str)]>,
) -> String {
    let (path_only, embedded_query) = match route_path.find('?') {
        Some(index) => (&route_path[..index], &route_path[index + 1..]),
        None => (route_path, ""),
    };
    let normalized_route = if path_only.starts_with('/') {
        path_only.to_string()
    } else {
        format!("/{path_only}")
    };

    if is_absolute_url(host) {
        let mut url = Url::parse(host).expect("caller-provided absolute host must parse");
        let base_path = trim_trailing_slash(url.path());
        let joined = join_eve_route_path(base_path, &normalized_route);
        url.set_path(&joined);
        merge_query(&mut url, embedded_query, search_params);
        url.set_fragment(None);
        return url.to_string();
    }

    // Relative host: resolve against a throwaway base, then strip it back off so the result
    // stays a path-only string (mirrors `new URL(host, "http://eve.local")` in eve).
    let base = Url::parse("http://eve.local").unwrap();
    let mut url = base.join(host).unwrap_or(base.clone());
    let base_path = trim_trailing_slash(url.path()).to_string();
    merge_query(&mut url, embedded_query, search_params);
    let joined = join_eve_route_path(&base_path, &normalized_route);
    let search = format_search(url.query());
    format!("{joined}{search}")
}

fn merge_query(url: &mut Url, embedded_query: &str, search_params: Option<&[(&str, &str)]>) {
    if embedded_query.is_empty() && search_params.is_none() {
        return;
    }
    let mut pairs: Vec<(String, String)> = url
        .query_pairs()
        .map(|(k, v)| (k.into_owned(), v.into_owned()))
        .collect();
    if !embedded_query.is_empty() {
        let embedded = Url::parse(&format!("http://x/?{embedded_query}")).unwrap();
        for (k, v) in embedded.query_pairs() {
            pairs.push((k.into_owned(), v.into_owned()));
        }
    }
    if let Some(params) = search_params {
        for (name, value) in params {
            pairs.retain(|(k, _)| k != name);
            pairs.push((name.to_string(), value.to_string()));
        }
    }
    if pairs.is_empty() {
        url.set_query(None);
    } else {
        let mut serializer = url::form_urlencoded::Serializer::new(String::new());
        for (k, v) in &pairs {
            serializer.append_pair(k, v);
        }
        url.set_query(Some(&serializer.finish()));
    }
}

fn is_absolute_url(value: &str) -> bool {
    let mut chars = value.chars();
    match chars.next() {
        Some(c) if c.is_ascii_alphabetic() => {}
        _ => return false,
    }
    let rest: String = chars.take_while(|c| *c != ':').collect();
    let has_colon = value.contains(':');
    has_colon
        && rest
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '+' | '-' | '.'))
}

fn trim_trailing_slash(value: &str) -> &str {
    if value == "/" {
        ""
    } else {
        value.strip_suffix('/').unwrap_or(value)
    }
}

fn format_search(query: Option<&str>) -> String {
    match query {
        Some(q) if !q.is_empty() => format!("?{q}"),
        _ => String::new(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn joins_an_absolute_host_and_route_path() {
        assert_eq!(
            create_client_url("https://agent.example.com", "/eve/v1/session", None),
            "https://agent.example.com/eve/v1/session"
        );
    }

    #[test]
    fn joins_a_same_origin_prefix() {
        assert_eq!(
            create_client_url("/api", "/eve/v1/health", None),
            "/api/eve/v1/health"
        );
        assert_eq!(
            create_client_url("", "/eve/v1/health", None),
            "/eve/v1/health"
        );
    }

    #[test]
    fn splits_an_embedded_query_string_off_the_path() {
        assert_eq!(
            create_client_url(
                "https://a.example.com",
                "/eve/v1/session/s1/stream?startIndex=-1",
                None
            ),
            "https://a.example.com/eve/v1/session/s1/stream?startIndex=-1"
        );
    }

    #[test]
    fn explicit_search_params_win_over_embedded_query() {
        assert_eq!(
            create_client_url(
                "https://a.example.com",
                "/eve/v1/session/s1/stream?startIndex=-1",
                Some(&[("startIndex", "5")]),
            ),
            "https://a.example.com/eve/v1/session/s1/stream?startIndex=5"
        );
    }

    #[test]
    fn named_agent_mounts_collapse_the_protocol_prefix() {
        assert_eq!(
            create_client_url("/eve/billing", "/eve/v1/session", None),
            "/eve/billing/v1/session"
        );
    }
}

/// Ports of eve `client/url.test.ts`.
#[cfg(test)]
mod eve_ports {
    use super::*;

    #[test]
    fn preserves_absolute_origins() {
        assert_eq!(
            create_client_url("https://agent.example.com", "/eve/v1/session", None),
            "https://agent.example.com/eve/v1/session"
        );
    }

    #[test]
    fn preserves_absolute_base_paths_for_proxied_agents() {
        assert_eq!(
            create_client_url("https://app.example.com/api", "/eve/v1/session", None),
            "https://app.example.com/api/eve/v1/session"
        );
    }

    #[test]
    fn maps_internal_routes_onto_an_absolute_compact_named_agent_mount() {
        assert_eq!(
            create_client_url(
                "https://app.example.com/eve/support",
                "/eve/v1/session",
                None
            ),
            "https://app.example.com/eve/support/v1/session"
        );
    }

    #[test]
    fn preserves_host_query_parameters_on_agent_routes() {
        assert_eq!(
            create_client_url(
                "https://agent.example.com?x-vercel-protection-bypass=secret",
                "/eve/v1/session",
                None
            ),
            "https://agent.example.com/eve/v1/session?x-vercel-protection-bypass=secret"
        );
    }

    #[test]
    fn merges_route_query_parameters_over_host_query_parameters() {
        assert_eq!(
            create_client_url(
                "https://agent.example.com?token=secret&startIndex=stale",
                "/eve/v1/session/123/stream",
                Some(&[("startIndex", "4")])
            ),
            "https://agent.example.com/eve/v1/session/123/stream?token=secret&startIndex=4"
        );
    }

    #[test]
    fn supports_same_origin_proxy_prefixes() {
        assert_eq!(
            create_client_url("/api", "/eve/v1/session", None),
            "/api/eve/v1/session"
        );
    }

    #[test]
    fn maps_internal_routes_onto_a_same_origin_compact_named_agent_mount() {
        assert_eq!(
            create_client_url("/eve/support", "/eve/v1/session", None),
            "/eve/support/v1/session"
        );
    }

    #[test]
    fn adds_query_parameters_without_forcing_an_absolute_url() {
        assert_eq!(
            create_client_url(
                "/api",
                "/eve/v1/session/123/stream",
                Some(&[("startIndex", "4")])
            ),
            "/api/eve/v1/session/123/stream?startIndex=4"
        );
    }

    #[test]
    fn preserves_query_parameters_on_same_origin_proxy_prefixes() {
        assert_eq!(
            create_client_url("/api?token=secret", "/eve/v1/session", None),
            "/api/eve/v1/session?token=secret"
        );
    }

    #[test]
    fn splits_a_query_string_embedded_in_the_route_path_instead_of_encoding_it() {
        assert_eq!(
            create_client_url(
                "https://agent.example.com",
                "/eve/v1/connections/auth-probe/callback/attempt_1/wrun_1%3Aauth?code=ok",
                None
            ),
            "https://agent.example.com/eve/v1/connections/auth-probe/callback/attempt_1/wrun_1%3Aauth?code=ok"
        );
    }

    #[test]
    fn splits_embedded_route_queries_on_same_origin_proxy_prefixes() {
        assert_eq!(
            create_client_url("/api", "/eve/v1/session/123/stream?startIndex=4", None),
            "/api/eve/v1/session/123/stream?startIndex=4"
        );
    }

    #[test]
    fn prefers_explicit_search_parameters_over_embedded_route_queries() {
        assert_eq!(
            create_client_url(
                "https://agent.example.com",
                "/eve/v1/session/123/stream?startIndex=stale",
                Some(&[("startIndex", "4")])
            ),
            "https://agent.example.com/eve/v1/session/123/stream?startIndex=4"
        );
    }
}
