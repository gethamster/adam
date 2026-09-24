//! Port of eve's `services/dev-client/client-options.ts`: builds [`ClientOptions`] for the three
//! development targets — anonymous, the local `eve dev` TUI server, and a verified remote
//! deployment.
//!
//! All 8 cases of `services/dev-client/client-options.test.ts` are ported below as `eve_ports`
//! tests. None are adapted: every case exercises client/session logic this crate already owns.
//!
//! eve's `resolveRemoteDevelopmentClientOptions` proves `options.headers` is the *same function
//! reference* as `credentials.resolveBypassHeaders` (`expect(options.headers).toBe(...)`) when no
//! explicit headers are given. Rust closures have no such identity to assert on; the port instead
//! asserts the behavioral property that identity implies — calling the returned resolver yields
//! exactly what `credentials.resolve_bypass_headers()` yields — because the implementation below
//! literally calls that one method with nothing else invoked.

use std::sync::Arc;

use adam_protocol::dev_client_address::LOCAL_DEV_INTERACTIVE_CLIENT_HEADER;

use crate::dev_credential_gate::DevelopmentCredentialGate;
use crate::transport::RedirectPolicy;
use crate::types::{
    ClientAuth, ClientOptions, HeadersValue, TokenValue, VERCEL_TRUSTED_OIDC_IDP_TOKEN_HEADER,
};

type DevelopmentClientHeaders = Vec<(String, String)>;

/// Returns whether development request headers explicitly own HTTP authorization.
pub fn has_development_authorization_header(headers: Option<&[(String, String)]>) -> bool {
    headers.is_some_and(|headers| {
        headers
            .iter()
            .any(|(name, _)| name.eq_ignore_ascii_case("authorization"))
    })
}

/// Builds anonymous [`ClientOptions`] for a development target. Locality is not an authorization
/// decision, so remote URLs receive no ambient Vercel credentials through this default path.
pub fn resolve_development_client_options(server_url: &str) -> ClientOptions {
    ClientOptions::new(server_url)
}

/// Input for [`resolve_local_development_client_options`].
pub struct LocalDevelopmentClientOptionsInput {
    pub headers: Option<DevelopmentClientHeaders>,
    pub interactive_client: bool,
    pub server_url: String,
    /// Explicit per-request bearer for the local TUI server.
    pub token: TokenValue,
}

/// Builds a non-redirecting local client, using ambient bearer auth only when it owns
/// Authorization.
pub fn resolve_local_development_client_options(
    input: LocalDevelopmentClientOptionsInput,
) -> ClientOptions {
    let headers = if input.interactive_client {
        let mut headers = input.headers.unwrap_or_default();
        set_header(
            &mut headers,
            LOCAL_DEV_INTERACTIVE_CLIENT_HEADER,
            "1".to_string(),
        );
        Some(headers)
    } else {
        input.headers
    };

    let mut options = ClientOptions {
        host: input.server_url,
        auth: None,
        headers: None,
        redirect: Some(RedirectPolicy::Manual),
    };

    if has_development_authorization_header(headers.as_deref()) {
        options.headers = headers.map(HeadersValue::Static);
        return options;
    }

    options.auth = Some(ClientAuth::Bearer(input.token));
    options.headers = headers.map(HeadersValue::Static);
    options
}

/// Input for [`resolve_remote_development_client_options`].
pub struct RemoteDevelopmentClientOptionsInput {
    pub credentials: Arc<dyn DevelopmentCredentialGate>,
    pub headers: Option<DevelopmentClientHeaders>,
    pub server_url: String,
}

/// Builds non-redirecting client options backed by one verified credential gate.
///
/// Fails when `credentials`'s bound origin does not match `server_url`'s origin (eve throws
/// synchronously for the same mismatch).
pub fn resolve_remote_development_client_options(
    input: RemoteDevelopmentClientOptionsInput,
) -> Result<ClientOptions, String> {
    let server_origin = url::Url::parse(&input.server_url)
        .map_err(|error| format!("{} is not a valid URL: {error}", input.server_url))?
        .origin()
        .ascii_serialization();
    if input.credentials.server_origin() != server_origin {
        return Err(format!(
            "Credential gate origin {} does not match client origin {}.",
            input.credentials.server_origin(),
            server_origin
        ));
    }

    if has_development_authorization_header(input.headers.as_deref()) {
        let credentials = Arc::clone(&input.credentials);
        let headers = input.headers;
        return Ok(ClientOptions {
            host: input.server_url,
            auth: None,
            headers: Some(HeadersValue::Resolver(Arc::new(move || {
                let credentials = Arc::clone(&credentials);
                let headers = headers.clone();
                Box::pin(async move { resolve_remote_headers(&*credentials, headers, true).await })
            }))),
            redirect: Some(RedirectPolicy::Manual),
        });
    }

    let auth_credentials = Arc::clone(&input.credentials);
    let auth = ClientAuth::VercelOidc {
        token: TokenValue::Resolver(Arc::new(move || {
            let credentials = Arc::clone(&auth_credentials);
            Box::pin(async move { credentials.resolve_token().await })
        })),
    };

    let headers = match input.headers {
        None => {
            let credentials = Arc::clone(&input.credentials);
            HeadersValue::Resolver(Arc::new(move || {
                let credentials = Arc::clone(&credentials);
                Box::pin(async move { credentials.resolve_bypass_headers().await })
            }))
        }
        Some(explicit_headers) => {
            let credentials = Arc::clone(&input.credentials);
            HeadersValue::Resolver(Arc::new(move || {
                let credentials = Arc::clone(&credentials);
                let explicit_headers = explicit_headers.clone();
                Box::pin(async move {
                    resolve_remote_headers(&*credentials, Some(explicit_headers), false).await
                })
            }))
        }
    };

    Ok(ClientOptions {
        host: input.server_url,
        auth: Some(auth),
        headers: Some(headers),
        redirect: Some(RedirectPolicy::Manual),
    })
}

async fn resolve_remote_headers(
    credentials: &dyn DevelopmentCredentialGate,
    headers: Option<DevelopmentClientHeaders>,
    include_trusted_oidc_header: bool,
) -> DevelopmentClientHeaders {
    if !include_trusted_oidc_header {
        let mut merged = credentials.resolve_bypass_headers().await;
        merge_headers(&mut merged, headers.unwrap_or_default());
        return merged;
    }

    let (bypass_headers, token) = futures::join!(
        credentials.resolve_bypass_headers(),
        credentials.resolve_token()
    );
    let mut merged = bypass_headers;
    merge_headers(&mut merged, headers.unwrap_or_default());
    let trimmed_token = token.trim();
    if !trimmed_token.is_empty() {
        merge_headers(
            &mut merged,
            vec![(
                VERCEL_TRUSTED_OIDC_IDP_TOKEN_HEADER.to_string(),
                trimmed_token.to_string(),
            )],
        );
    }
    merged
}

fn set_header(headers: &mut DevelopmentClientHeaders, name: &str, value: String) {
    headers.retain(|(key, _)| !key.eq_ignore_ascii_case(name));
    headers.push((name.to_string(), value));
}

fn merge_headers(base: &mut DevelopmentClientHeaders, overrides: DevelopmentClientHeaders) {
    for (name, value) in overrides {
        set_header(base, &name, value);
    }
}

/// Ports of eve `services/dev-client/client-options.test.ts` ("resolveDevelopmentClientOptions").
#[cfg(test)]
mod eve_ports {
    use super::*;
    use crate::client::Client;
    use crate::clock::TokioSleeper;
    use crate::dev_credential_gate::{DevelopmentCredentialGrant, DevelopmentOidcTokenFailure};
    use crate::dev_request_headers::DevelopmentHeaderEnv;
    use crate::dev_routes::is_local_development_server_url;
    use crate::transport::{Method, ScriptedResponse, ScriptedTransport};
    use futures::executor::block_on;
    use std::collections::BTreeMap;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn header<'a>(headers: &'a [(String, String)], name: &str) -> Option<&'a str> {
        headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }

    #[test]
    fn targets_the_given_host_without_inferring_credentials_from_locality() {
        let options = resolve_development_client_options("http://localhost:3000");
        assert_eq!(options.host, "http://localhost:3000");
        assert!(options.auth.is_none());
        assert!(options.headers.is_none());

        let remote = resolve_development_client_options("https://arbitrary.example.com");
        assert!(remote.auth.is_none());
        assert!(remote.headers.is_none());
    }

    #[test]
    fn skips_the_oidc_bearer_for_local_hosts() {
        for url in [
            "http://localhost:3000",
            "http://127.0.0.1:3000",
            "http://[::1]:3000",
        ] {
            assert!(is_local_development_server_url(url), "{url}");
            assert!(resolve_development_client_options(url).auth.is_none());
        }
    }

    #[test]
    fn uses_an_explicit_per_request_bearer_for_the_local_tui_server() {
        let options =
            resolve_local_development_client_options(LocalDevelopmentClientOptionsInput {
                headers: None,
                interactive_client: false,
                server_url: "http://127.0.0.1:3000".to_string(),
                token: TokenValue::Resolver(Arc::new(|| {
                    Box::pin(async { "user-oidc-token".to_string() })
                })),
            });

        assert_eq!(options.host, "http://127.0.0.1:3000");
        assert_eq!(options.redirect, Some(RedirectPolicy::Manual));
        match &options.auth {
            Some(ClientAuth::Bearer(token)) => {
                assert_eq!(block_on(token.resolve()), "user-oidc-token");
            }
            other => panic!(
                "expected a bearer auth, got a different auth kind: {}",
                other.is_some()
            ),
        }
    }

    fn client_with(
        options: ClientOptions,
        responses: Vec<ScriptedResponse>,
    ) -> (Client, Arc<ScriptedTransport>) {
        let transport = Arc::new(ScriptedTransport::new(responses));
        (
            Client::with_transport(options, transport.clone(), Arc::new(TokioSleeper)),
            transport,
        )
    }

    #[tokio::test]
    async fn marks_requests_from_an_attached_local_tui_as_interactive() {
        let options =
            resolve_local_development_client_options(LocalDevelopmentClientOptionsInput {
                headers: Some(vec![(
                    "x-eve-dev-interactive-client".to_string(),
                    "0".to_string(),
                )]),
                interactive_client: true,
                server_url: "http://127.0.0.1:3000".to_string(),
                token: TokenValue::Resolver(Arc::new(|| {
                    Box::pin(async { "user-oidc-token".to_string() })
                })),
            });

        let (client, transport) = client_with(options, vec![ScriptedResponse::text(200, "")]);
        client
            .fetch("/eve/v1/info", Method::Get, None, None, None)
            .await
            .unwrap();
        let requests = transport.requests.lock().await;
        assert_eq!(
            header(&requests[0].headers, "x-eve-dev-interactive-client"),
            Some("1")
        );
    }

    #[tokio::test]
    async fn does_not_override_explicit_local_authorization_with_the_linked_vercel_bearer() {
        let calls = Arc::new(AtomicUsize::new(0));
        let calls_for_token = calls.clone();
        let options =
            resolve_local_development_client_options(LocalDevelopmentClientOptionsInput {
                headers: Some(vec![
                    (
                        "Authorization".to_string(),
                        "Basic dGVzdDpzZWNyZXQ=".to_string(),
                    ),
                    ("x-tenant".to_string(), "acme".to_string()),
                ]),
                interactive_client: false,
                server_url: "http://127.0.0.1:3000".to_string(),
                token: TokenValue::Resolver(Arc::new(move || {
                    calls_for_token.fetch_add(1, Ordering::SeqCst);
                    Box::pin(async { "user-oidc-token".to_string() })
                })),
            });
        assert!(options.auth.is_none());

        let (client, transport) = client_with(options, vec![ScriptedResponse::text(200, "")]);
        client
            .fetch("/eve/v1/info", Method::Get, None, None, None)
            .await
            .unwrap();
        let requests = transport.requests.lock().await;
        assert_eq!(
            header(&requests[0].headers, "authorization"),
            Some("Basic dGVzdDpzZWNyZXQ=")
        );
        assert_eq!(header(&requests[0].headers, "x-tenant"), Some("acme"));
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn keeps_the_linked_vercel_bearer_for_local_headers_without_authorization() {
        let calls = Arc::new(AtomicUsize::new(0));
        let calls_for_token = calls.clone();
        let options =
            resolve_local_development_client_options(LocalDevelopmentClientOptionsInput {
                headers: Some(vec![("x-tenant".to_string(), "acme".to_string())]),
                interactive_client: false,
                server_url: "http://127.0.0.1:3000".to_string(),
                token: TokenValue::Resolver(Arc::new(move || {
                    calls_for_token.fetch_add(1, Ordering::SeqCst);
                    Box::pin(async { "user-oidc-token".to_string() })
                })),
            });

        let (client, transport) = client_with(options, vec![ScriptedResponse::text(200, "")]);
        client
            .fetch("/eve/v1/info", Method::Get, None, None, None)
            .await
            .unwrap();
        let requests = transport.requests.lock().await;
        assert_eq!(
            header(&requests[0].headers, "authorization"),
            Some("Bearer user-oidc-token")
        );
        assert_eq!(header(&requests[0].headers, "x-tenant"), Some("acme"));
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn binds_an_authorized_credential_gate_to_a_non_redirecting_client() {
        let credentials = crate::dev_credential_gate::create_development_credential_gate(
            "https://verified.example.com",
            DevelopmentHeaderEnv::default(),
        );

        let options =
            resolve_remote_development_client_options(RemoteDevelopmentClientOptionsInput {
                credentials: credentials.clone(),
                headers: None,
                server_url: "https://verified.example.com".to_string(),
            })
            .unwrap();

        assert_eq!(options.host, "https://verified.example.com");
        assert_eq!(options.redirect, Some(RedirectPolicy::Manual));
        // See the module doc comment: `options.headers` is asserted to behave exactly like
        // `credentials.resolve_bypass_headers()` (the closest Rust equivalent of eve's
        // `toBe(credentials.resolveBypassHeaders)` reference-identity assertion).
        let via_options = match &options.headers {
            Some(HeadersValue::Resolver(resolver)) => block_on(resolver()),
            other => panic!(
                "expected a dynamic headers resolver, got {}",
                other.is_some()
            ),
        };
        let via_gate = block_on(credentials.resolve_bypass_headers());
        assert_eq!(via_options, via_gate);
        match &options.auth {
            Some(ClientAuth::VercelOidc { token }) => {
                assert_eq!(block_on(token.resolve()), "");
            }
            other => panic!("expected vercelOidc auth, got {}", other.is_some()),
        }
    }

    #[tokio::test]
    async fn keeps_explicit_remote_authorization_while_adding_vercel_bypass_and_trusted_headers() {
        struct FakeGate;

        #[async_trait::async_trait]
        impl DevelopmentCredentialGate for FakeGate {
            fn server_origin(&self) -> &str {
                "https://verified.example.com"
            }
            fn authorize(
                &self,
                _grant: DevelopmentCredentialGrant,
            ) -> Result<Box<dyn FnOnce() + Send>, String> {
                Ok(Box::new(|| {}))
            }
            async fn resolve_token(&self) -> String {
                "oidc-token".to_string()
            }
            async fn resolve_bypass_headers(&self) -> Vec<(String, String)> {
                vec![
                    ("x-explicit".to_string(), "from-bypass".to_string()),
                    (
                        "x-vercel-protection-bypass".to_string(),
                        "from-env".to_string(),
                    ),
                ]
            }
            fn last_token_failure(&self) -> Option<DevelopmentOidcTokenFailure> {
                None
            }
        }
        // `authorize`/`last_token_failure` are unused by `resolveRemoteDevelopmentClientOptions`
        // (only `server_origin`/`resolve_token`/`resolve_bypass_headers` are), matching eve's
        // fake in the same test — it satisfies the interface without either being called.
        let credentials: Arc<dyn DevelopmentCredentialGate> = Arc::new(FakeGate);
        let options =
            resolve_remote_development_client_options(RemoteDevelopmentClientOptionsInput {
                credentials,
                headers: Some(vec![
                    (
                        "authorization".to_string(),
                        "Basic dGVzdDpzZWNyZXQ=".to_string(),
                    ),
                    ("x-explicit".to_string(), "from-cli".to_string()),
                ]),
                server_url: "https://verified.example.com".to_string(),
            })
            .unwrap();

        assert!(options.auth.is_none());
        let resolved = match &options.headers {
            Some(HeadersValue::Resolver(resolver)) => resolver().await,
            other => panic!("expected dynamic headers, got {}", other.is_some()),
        };
        let resolved: BTreeMap<_, _> = resolved.into_iter().collect();
        let expected: BTreeMap<String, String> = [
            ("authorization", "Basic dGVzdDpzZWNyZXQ="),
            ("x-explicit", "from-cli"),
            ("x-vercel-protection-bypass", "from-env"),
            ("x-vercel-trusted-oidc-idp-token", "oidc-token"),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
        assert_eq!(resolved, expected);
    }
}
