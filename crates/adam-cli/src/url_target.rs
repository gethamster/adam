//! URL targets for `adam invoke --url` and `adam acp <url>` (`cli/dev/url.ts`,
//! `cli/dev/url-target.ts`, `services/dev-client/local-host.ts`).
//!
//! A server URL is normalized once, at argument-parse time: it must be an absolute `http(s)` URL,
//! plain `http` is only accepted for loopback development hosts (credentials must never target an
//! `http` origin), and the fragment is dropped. URL userinfo (`https://user:pass@host`) becomes a
//! Basic `Authorization` header and is stripped from the server URL; explicit `-H` headers win
//! over it, case-insensitively.

use adam_client::types::HeadersValue;
use base64::Engine;

/// Hostnames treated as local development hosts (`isLocalEveServerUrl`).
const LOCAL_HOSTNAMES: [&str; 5] = ["localhost", "127.0.0.1", "0.0.0.0", "::1", "[::1]"];

/// Whether `url` targets a recognized local development host (`isLocalEveServerUrl`).
pub fn is_local_server_url(url: &url::Url) -> bool {
    url.host_str()
        .is_some_and(|host| LOCAL_HOSTNAMES.contains(&host))
}

fn invalid_url(value: &str) -> String {
    format!("Expected an absolute http(s) URL, received {value:?}.")
}

/// Parses and normalizes a server URL (`parseDevelopmentServerUrl`). Used as a clap value parser.
pub fn parse_development_server_url(value: &str) -> Result<String, String> {
    let mut url = url::Url::parse(value.trim()).map_err(|_| invalid_url(value))?;
    if url.scheme() != "http" && url.scheme() != "https" {
        return Err(invalid_url(value));
    }
    if url.scheme() == "http" && !is_local_server_url(&url) {
        return Err(format!(
            "Remote servers must use https://; received {value:?}. Only local hosts may use http://."
        ));
    }
    url.set_fragment(None);
    Ok(url.to_string())
}

/// A resolved remote target: the credential-free server URL plus the request headers to send.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UrlTarget {
    pub server_url: String,
    pub headers: Vec<(String, String)>,
}

impl UrlTarget {
    /// The headers as the client's static header value, or `None` when there are none.
    pub fn headers_value(&self) -> Option<HeadersValue> {
        (!self.headers.is_empty()).then(|| HeadersValue::Static(self.headers.clone()))
    }
}

/// Resolves a (normalized) server URL plus explicit `-H` headers into a [`UrlTarget`]
/// (`resolveDevelopmentUrlTarget`): URL userinfo becomes a Basic `Authorization` header, and
/// explicit headers override it by name, case-insensitively.
pub fn resolve_development_url_target(
    url: &str,
    explicit_headers: &[(String, String)],
) -> Result<UrlTarget, String> {
    let mut parsed = url::Url::parse(url).map_err(|_| invalid_url(url))?;
    let mut headers = Vec::new();
    if !parsed.username().is_empty() || parsed.password().is_some() {
        let username = decode_userinfo(parsed.username(), "username")?;
        let password = decode_userinfo(parsed.password().unwrap_or(""), "password")?;
        // Clearing userinfo cannot fail on an http(s) URL, which always has a host.
        let _ = parsed.set_username("");
        let _ = parsed.set_password(None);
        let encoded =
            base64::engine::general_purpose::STANDARD.encode(format!("{username}:{password}"));
        headers.push(("Authorization".to_string(), format!("Basic {encoded}")));
    }
    headers.retain(|(name, _)| {
        !explicit_headers
            .iter()
            .any(|(explicit, _)| explicit.eq_ignore_ascii_case(name))
    });
    headers.extend(explicit_headers.iter().cloned());
    Ok(UrlTarget {
        server_url: parsed.to_string(),
        headers,
    })
}

fn decode_userinfo(value: &str, label: &str) -> Result<String, String> {
    percent_decode(value)
        .ok_or_else(|| format!("Expected a valid URL-encoded {label} in URL userinfo."))
}

/// `decodeURIComponent`: `%XX` escapes decoded as UTF-8; a malformed escape or invalid UTF-8
/// fails.
fn percent_decode(value: &str) -> Option<String> {
    let bytes = value.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'%' {
            let hex = value.get(index + 1..index + 3)?;
            out.push(u8::from_str_radix(hex, 16).ok()?);
            index += 3;
        } else {
            out.push(bytes[index]);
            index += 1;
        }
    }
    String::from_utf8(out).ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_https_remote_urls_preserves_query_parameters_and_strips_the_hash() {
        assert_eq!(
            parse_development_server_url("https://my-app.vercel.app/path?token=1#frag").unwrap(),
            "https://my-app.vercel.app/path?token=1"
        );
    }

    #[test]
    fn keeps_http_for_loopback_development_hosts() {
        for (input, normalized) in [
            ("http://localhost:3000", "http://localhost:3000/"),
            ("http://127.0.0.1:2000", "http://127.0.0.1:2000/"),
            ("http://[::1]:2000", "http://[::1]:2000/"),
        ] {
            assert_eq!(parse_development_server_url(input).unwrap(), normalized);
        }
    }

    #[test]
    fn rejects_http_for_remote_hosts_so_credentials_can_never_target_an_http_origin() {
        let error = parse_development_server_url("http://my-app.vercel.app").unwrap_err();
        assert!(error.contains("https"), "{error}");
    }

    /// Consolidates eve's `cli/dev/url.test.ts` "rejects non-http(s) protocols" and "rejects
    /// malformed input": both assert `InvalidArgumentError`, which adam represents as `Err`.
    #[test]
    fn rejects_non_http_protocols_and_malformed_input() {
        assert!(parse_development_server_url("ftp://example.com").is_err());
        assert!(parse_development_server_url("not a url").is_err());
    }

    #[test]
    fn url_credentials_become_a_basic_authorization_header_and_are_stripped() {
        let target =
            resolve_development_url_target("https://user:p%40ss@agent.example.com/", &[]).unwrap();
        assert_eq!(target.server_url, "https://agent.example.com/");
        assert_eq!(
            target.headers,
            vec![(
                "Authorization".to_string(),
                format!(
                    "Basic {}",
                    base64::engine::general_purpose::STANDARD.encode("user:p@ss")
                )
            )]
        );
    }

    #[test]
    fn explicit_headers_override_url_credentials_case_insensitively() {
        let explicit = vec![("authorization".to_string(), "Bearer t".to_string())];
        let target =
            resolve_development_url_target("https://user:pass@agent.example.com/", &explicit)
                .unwrap();
        assert_eq!(target.server_url, "https://agent.example.com/");
        assert_eq!(target.headers, explicit);
    }

    #[test]
    fn malformed_userinfo_escapes_are_rejected() {
        let error = resolve_development_url_target("https://us%ZZer:pass@agent.example.com/", &[])
            .unwrap_err();
        assert!(error.contains("username"), "{error}");
    }
}
