//! Ports eve's `public/channels/github/verify.ts`.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use adam_channel::http::ChannelRequest;
use hmac::{Hmac, Mac};
use sha2::Sha256;

use crate::BoxError;
use crate::auth::{GitHubWebhookSecret, resolve_github_webhook_secret};
use crate::env::{SharedEnv, process_env};

type HmacSha256 = Hmac<Sha256>;

/// Result of a caller-supplied [`GitHubWebhookVerifier`]: mirrors eve's contract where a thrown
/// error, a falsy return, a truthy non-string return, and a string return are all distinct
/// outcomes.
pub enum GitHubWebhookVerifierOutcome {
    /// Falsy (`null` / `undefined` / `false` / `""` / `0`): the channel responds 401.
    Rejected,
    /// Truthy, non-string: verification accepted, the original body is used.
    Accepted,
    /// A string: verification accepted, and the string replaces the raw body for downstream
    /// parsing.
    AcceptedWithBody(String),
}

/// Caller-supplied inbound webhook verifier. Use it as an alternative to HMAC verification. For
/// example, an integration can supply a verifier that authenticates forwarded webhooks with its
/// own OIDC check instead of GitHub's webhook secret.
///
/// Contract (matches the other channels' `webhookVerifier`):
/// - **Err** -> the channel responds 401 to GitHub.
/// - **Ok(Rejected)** -> the channel responds 401 to GitHub.
/// - **Ok(Accepted)** / **Ok(AcceptedWithBody(_))** -> verification accepted.
pub type GitHubWebhookVerifier = Arc<
    dyn Fn(
            ChannelRequest,
            String,
        )
            -> Pin<Box<dyn Future<Output = Result<GitHubWebhookVerifierOutcome, BoxError>> + Send>>
        + Send
        + Sync,
>;

/// Options for [`verify_github_request`].
#[derive(Clone)]
pub struct GitHubVerifyOptions {
    pub webhook_secret: Option<GitHubWebhookSecret>,
    pub webhook_verifier: Option<GitHubWebhookVerifier>,
    /// Environment seam; `resolve_github_webhook_secret` falls back to
    /// `env.var("GITHUB_WEBHOOK_SECRET")` when `webhook_secret` is `None`.
    pub env: SharedEnv,
}

impl Default for GitHubVerifyOptions {
    fn default() -> Self {
        Self {
            webhook_secret: None,
            webhook_verifier: None,
            env: process_env(),
        }
    }
}

/// Verifies a GitHub webhook request and returns its raw body. The raw body is required because
/// GitHub signs the exact bytes it delivered.
///
/// When a [`GitHubWebhookVerifier`] is supplied, it replaces the built-in HMAC check: GitHub's
/// webhook secret is never read and the verifier owns the accept/reject decision.
pub async fn verify_github_request(
    request: &ChannelRequest,
    body: String,
    options: &GitHubVerifyOptions,
) -> Result<String, BoxError> {
    if let Some(verifier) = &options.webhook_verifier {
        let outcome = verifier(request.clone(), body.clone()).await?;
        return match outcome {
            GitHubWebhookVerifierOutcome::Rejected => {
                Err("githubChannel: inbound webhook verifier rejected the request.".into())
            }
            GitHubWebhookVerifierOutcome::Accepted => Ok(body),
            GitHubWebhookVerifierOutcome::AcceptedWithBody(replacement) => Ok(replacement),
        };
    }

    let secret =
        resolve_github_webhook_secret(options.webhook_secret.as_ref(), &options.env).await?;
    let signature_header = request.header("x-hub-signature-256").unwrap_or_default();
    if signature_header.is_empty() {
        return Err("githubChannel: inbound request missing X-Hub-Signature-256.".into());
    }
    let expected = sign_github_webhook_body(&body, &secret);
    if !constant_time_compare(&expected, signature_header) {
        return Err("githubChannel: inbound request signature mismatch.".into());
    }
    Ok(body)
}

/// Signs a raw GitHub webhook body for tests and local fixtures.
pub fn sign_github_webhook_body(body: &str, secret: &str) -> String {
    let mut mac =
        HmacSha256::new_from_slice(secret.as_bytes()).expect("HMAC accepts any key length");
    mac.update(body.as_bytes());
    format!("sha256={}", hex::encode(mac.finalize().into_bytes()))
}

/// Constant-time byte comparison (`node:crypto`'s `timingSafeEqual`, length-gated first like
/// eve's wrapper).
fn constant_time_compare(a: &str, b: &str) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff: u8 = 0;
    for (x, y) in a.as_bytes().iter().zip(b.as_bytes()) {
        diff |= x ^ y;
    }
    diff == 0
}

#[cfg(test)]
mod tests {
    use super::*;
    use http::Method;
    use pretty_assertions::assert_eq;
    use url::Url;

    const SECRET: &str = "github-secret";

    fn request() -> ChannelRequest {
        ChannelRequest::new(
            Method::POST,
            Url::parse("https://example.com/eve/v1/github").unwrap(),
        )
    }

    fn signed_request(body: &str, signature: Option<&str>) -> ChannelRequest {
        let signature =
            signature.map_or_else(|| sign_github_webhook_body(body, SECRET), str::to_string);
        request().with_header("x-hub-signature-256", &signature)
    }

    fn json_request() -> ChannelRequest {
        request().with_header("content-type", "application/json")
    }

    #[tokio::test]
    async fn accepts_a_valid_sha256_signature() {
        let body = serde_json::json!({ "zen": "Keep it logically awesome." }).to_string();
        let options = GitHubVerifyOptions {
            webhook_secret: Some(GitHubWebhookSecret::value(SECRET)),
            ..Default::default()
        };
        let result = verify_github_request(&signed_request(&body, None), body.clone(), &options)
            .await
            .unwrap();
        assert_eq!(result, body);
    }

    #[tokio::test]
    async fn rejects_an_invalid_signature() {
        let body = serde_json::json!({ "action": "created" }).to_string();
        let options = GitHubVerifyOptions {
            webhook_secret: Some(GitHubWebhookSecret::value(SECRET)),
            ..Default::default()
        };
        let error = verify_github_request(
            &signed_request(&body, Some("sha256=bad")),
            body.clone(),
            &options,
        )
        .await
        .unwrap_err();
        assert!(error.to_string().contains("signature mismatch"));
    }

    #[tokio::test]
    async fn rejects_when_no_verifier_or_secret_is_configured() {
        let error = verify_github_request(
            &signed_request("{}", None),
            "{}".to_string(),
            &GitHubVerifyOptions::default(),
        )
        .await
        .unwrap_err();
        assert!(error.to_string().contains("GITHUB_WEBHOOK_SECRET"));
    }

    #[tokio::test]
    async fn verifies_the_raw_form_encoded_body() {
        let body = url::form_urlencoded::Serializer::new(String::new())
            .append_pair(
                "payload",
                &serde_json::json!({"action": "created", "body": "a=b"}).to_string(),
            )
            .finish();
        let options = GitHubVerifyOptions {
            webhook_secret: Some(GitHubWebhookSecret::value(SECRET)),
            ..Default::default()
        };
        let result = verify_github_request(&signed_request(&body, None), body.clone(), &options)
            .await
            .unwrap();
        assert_eq!(result, body);
    }

    #[tokio::test]
    async fn delegates_to_webhook_verifier_and_skips_the_hmac_check() {
        let calls = Arc::new(parking_lot::Mutex::new(0));
        let calls_clone = calls.clone();
        let verifier: GitHubWebhookVerifier = Arc::new(move |_req, _body| {
            let calls = calls_clone.clone();
            Box::pin(async move {
                *calls.lock() += 1;
                Ok(GitHubWebhookVerifierOutcome::Accepted)
            })
        });
        let body = serde_json::json!({ "action": "created" }).to_string();
        let options = GitHubVerifyOptions {
            webhook_verifier: Some(verifier),
            ..Default::default()
        };
        let result = verify_github_request(&json_request(), body.clone(), &options)
            .await
            .unwrap();
        assert_eq!(result, body);
        assert_eq!(*calls.lock(), 1);
    }

    #[tokio::test]
    async fn propagates_the_rejection_when_webhook_verifier_errors() {
        let verifier: GitHubWebhookVerifier =
            Arc::new(|_req, _body| Box::pin(async move { Err("not authorized".into()) }));
        let options = GitHubVerifyOptions {
            webhook_verifier: Some(verifier),
            ..Default::default()
        };
        let error = verify_github_request(&json_request(), "{}".to_string(), &options)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("not authorized"));
    }

    #[tokio::test]
    async fn rejects_when_webhook_verifier_returns_rejected() {
        let verifier: GitHubWebhookVerifier = Arc::new(|_req, _body| {
            Box::pin(async move { Ok(GitHubWebhookVerifierOutcome::Rejected) })
        });
        let options = GitHubVerifyOptions {
            webhook_verifier: Some(verifier),
            ..Default::default()
        };
        let error = verify_github_request(&json_request(), "{}".to_string(), &options)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("verifier rejected"));
    }

    #[tokio::test]
    async fn substitutes_the_body_when_webhook_verifier_returns_a_string() {
        let canonicalized = r#"{"action":"created","canonicalized":true}"#.to_string();
        let expected = canonicalized.clone();
        let verifier: GitHubWebhookVerifier = Arc::new(move |_req, _body| {
            let canonicalized = canonicalized.clone();
            Box::pin(async move {
                Ok(GitHubWebhookVerifierOutcome::AcceptedWithBody(
                    canonicalized,
                ))
            })
        });
        let options = GitHubVerifyOptions {
            webhook_verifier: Some(verifier),
            ..Default::default()
        };
        let result = verify_github_request(
            &json_request(),
            r#"{"action":"created"}"#.to_string(),
            &options,
        )
        .await
        .unwrap();
        assert_eq!(result, expected);
    }

    #[tokio::test]
    async fn prefers_the_verifier_over_an_available_webhook_secret_and_never_reads_it() {
        let verifier: GitHubWebhookVerifier = Arc::new(|_req, _body| {
            Box::pin(async move { Ok(GitHubWebhookVerifierOutcome::Accepted) })
        });
        let body = "{}".to_string();
        let options = GitHubVerifyOptions {
            webhook_secret: Some(GitHubWebhookSecret::value(SECRET)),
            webhook_verifier: Some(verifier),
            ..Default::default()
        };
        // Signature is wrong for SECRET, but the verifier path must not HMAC.
        let result = verify_github_request(
            &signed_request(&body, Some("sha256=bad")),
            body.clone(),
            &options,
        )
        .await
        .unwrap();
        assert_eq!(result, body);
    }
}
