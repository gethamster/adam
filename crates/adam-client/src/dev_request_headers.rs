//! Development-client credentials for Vercel-fronted targets: the claim-checked local Vercel
//! OIDC token (`services/dev-client/request-headers.ts`) and the development request headers the
//! live-fixture harness attaches (`test/dev-client-harness/request-headers.ts`).
//!
//! eve mints tokens with `@vercel/oidc`'s `getVercelOidcToken` and reads the project link from
//! `.vercel/project.json`; both are injected here ([`OidcTokenSource`], [`ProjectLinkReader`]) so
//! the resolution rules are testable. [`AmbientOidcTokenSource`] and [`FileProjectLinkReader`]
//! are the plain implementations: the ambient `VERCEL_OIDC_TOKEN` and the on-disk link.

use std::path::Path;

use adam_protocol::routes::EVE_ROUTE_PREFIX;
use async_trait::async_trait;
use base64::Engine as _;
use serde_json::Value;

use crate::dev_routes::is_local_development_server_url;
use crate::types::VERCEL_TRUSTED_OIDC_IDP_TOKEN_HEADER;

/// Vercel header used to bypass preview protection for framework-owned routes during local CLI
/// development, paired with a Protection Bypass for Automation token.
pub const VERCEL_PROTECTION_BYPASS_HEADER: &str = "x-vercel-protection-bypass";

/// The header a Vercel runtime forwards its own OIDC token in.
pub const VERCEL_OIDC_TOKEN_HEADER: &str = "x-vercel-oidc-token";

/// eve's `getVercelOidcToken` options.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OidcTokenRequest {
    /// The Vercel team (owner) id.
    pub team: String,
    /// The Vercel project id.
    pub project: String,
    /// `Some(u64::MAX)` forces a refresh past any cached token (eve's
    /// `expirationBufferMs: Number.MAX_SAFE_INTEGER`).
    pub expiration_buffer_ms: Option<u64>,
}

/// Mints (or returns a cached) Vercel OIDC token (eve's `getVercelOidcToken`).
#[async_trait]
pub trait OidcTokenSource: Send + Sync {
    /// The token, or why it could not be resolved.
    async fn get_vercel_oidc_token(&self, request: OidcTokenRequest) -> Result<String, String>;
}

/// A local directory's Vercel project link (eve's `readVercelProjectLink` result).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProjectLink {
    pub org_id: String,
    pub project_id: String,
}

/// Reads a directory's project link (eve's `readVercelProjectLink`).
#[async_trait]
pub trait ProjectLinkReader: Send + Sync {
    /// The link, or `None` when the directory is unlinked.
    async fn read_project_link(&self, workspace_root: &Path) -> Option<ProjectLink>;
}

/// The ambient `VERCEL_OIDC_TOKEN`, as `@vercel/oidc` returns an unexpired one. It cannot mint
/// a token for another project, so a mismatched link falls back to no bearer.
#[derive(Clone, Debug, Default)]
pub struct AmbientOidcTokenSource {
    /// The environment's `VERCEL_OIDC_TOKEN`.
    pub token: Option<String>,
}

#[async_trait]
impl OidcTokenSource for AmbientOidcTokenSource {
    async fn get_vercel_oidc_token(&self, _request: OidcTokenRequest) -> Result<String, String> {
        self.token
            .clone()
            .filter(|token| !token.trim().is_empty())
            .ok_or_else(|| "VERCEL_OIDC_TOKEN is not set.".to_string())
    }
}

/// Reads `.vercel/project.json`'s `orgId`/`projectId`.
#[derive(Clone, Copy, Debug, Default)]
pub struct FileProjectLinkReader;

#[async_trait]
impl ProjectLinkReader for FileProjectLinkReader {
    async fn read_project_link(&self, workspace_root: &Path) -> Option<ProjectLink> {
        let text =
            std::fs::read_to_string(workspace_root.join(".vercel").join("project.json")).ok()?;
        let value: Value = serde_json::from_str(&text).ok()?;
        let field = |name: &str| {
            value
                .get(name)
                .and_then(Value::as_str)
                .filter(|text| !text.is_empty())
                .map(str::to_string)
        };
        Some(ProjectLink {
            org_id: field("orgId")?,
            project_id: field("projectId")?,
        })
    }
}

/// Vercel owner and project expected to have minted an OIDC token (`DevelopmentOidcTarget`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DevelopmentOidcTarget {
    pub owner_id: String,
    pub project_id: String,
    /// Ignore an ambient token and ask Vercel for this exact project.
    pub force_refresh: bool,
}

/// Why a locally resolved token's JWT could not be read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MalformedTokenReason {
    /// `missing-payload`.
    MissingPayload,
    /// `invalid-json-payload`.
    InvalidJsonPayload,
}

/// A claim the Vercel OIDC schema requires (or `claims` for a non-object payload).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OidcClaim {
    OwnerId,
    ProjectId,
    Claims,
}

impl OidcClaim {
    /// eve's claim name.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::OwnerId => "owner_id",
            Self::ProjectId => "project_id",
            Self::Claims => "claims",
        }
    }
}

/// Result of resolving and checking a Vercel OIDC token for one target
/// (`DevelopmentOidcTokenResolution`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DevelopmentOidcTokenResolution {
    Resolved { token: String },
    ResolutionFailed { message: String },
    MalformedToken { reason: MalformedTokenReason },
    InvalidClaims { invalid_claims: Vec<OidcClaim> },
    TargetMismatch { mismatched_claims: Vec<OidcClaim> },
}

/// eve's `resolveDevelopmentOidcToken`: resolves and claim-checks the local Vercel OIDC token for
/// a verified target. It does not authorize a destination; callers verify the exact origin first.
pub async fn resolve_development_oidc_token(
    source: &dyn OidcTokenSource,
    target: &DevelopmentOidcTarget,
) -> DevelopmentOidcTokenResolution {
    let request = OidcTokenRequest {
        team: target.owner_id.clone(),
        project: target.project_id.clone(),
        expiration_buffer_ms: target.force_refresh.then_some(u64::MAX),
    };
    match source.get_vercel_oidc_token(request).await {
        Ok(token) => validate_development_oidc_token(token.trim(), target),
        Err(message) => DevelopmentOidcTokenResolution::ResolutionFailed { message },
    }
}

/// eve's `resolveLinkedDevelopmentOidcToken`: the current linked project's token for a local TUI
/// request, or `""` (no bearer) when the directory is unlinked or no development user token is
/// available. A stale or non-user candidate is retried once with an explicit refresh.
pub async fn resolve_linked_development_oidc_token(
    links: &dyn ProjectLinkReader,
    source: &dyn OidcTokenSource,
    workspace_root: &Path,
) -> String {
    let Some(link) = links.read_project_link(workspace_root).await else {
        return String::new();
    };
    let mut target = DevelopmentOidcTarget {
        owner_id: link.org_id,
        project_id: link.project_id,
        force_refresh: false,
    };
    match resolve_development_oidc_token(source, &target).await {
        DevelopmentOidcTokenResolution::Resolved { token } => {
            if is_local_development_user_token(&token) {
                return token;
            }
        }
        DevelopmentOidcTokenResolution::TargetMismatch { .. } => {}
        _ => return String::new(),
    }
    target.force_refresh = true;
    match resolve_development_oidc_token(source, &target).await {
        DevelopmentOidcTokenResolution::Resolved { token }
            if is_local_development_user_token(&token) =>
        {
            token
        }
        _ => String::new(),
    }
}

fn decode_oidc_payload(token: &str) -> Option<Value> {
    let payload = token
        .split('.')
        .nth(1)
        .filter(|payload| !payload.is_empty())?;
    let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(payload.trim_end_matches('='))
        .ok()?;
    serde_json::from_slice(&bytes).ok()
}

fn non_empty_claim<'a>(claims: &'a Value, name: &str) -> Option<&'a str> {
    claims
        .get(name)
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
}

fn is_local_development_user_token(token: &str) -> bool {
    decode_oidc_payload(token).is_some_and(|claims| {
        non_empty_claim(&claims, "owner_id").is_some()
            && non_empty_claim(&claims, "project_id").is_some()
            && claims.get("environment").and_then(Value::as_str) == Some("development")
            && non_empty_claim(&claims, "user_id").is_some()
    })
}

fn validate_development_oidc_token(
    token: &str,
    target: &DevelopmentOidcTarget,
) -> DevelopmentOidcTokenResolution {
    let Some(claims) = decode_oidc_payload(token) else {
        let has_payload = token.split('.').nth(1).is_some_and(|part| !part.is_empty());
        return DevelopmentOidcTokenResolution::MalformedToken {
            reason: if has_payload {
                MalformedTokenReason::InvalidJsonPayload
            } else {
                MalformedTokenReason::MissingPayload
            },
        };
    };
    if !claims.is_object() {
        return DevelopmentOidcTokenResolution::InvalidClaims {
            invalid_claims: vec![OidcClaim::Claims],
        };
    }
    let owner = non_empty_claim(&claims, "owner_id");
    let project = non_empty_claim(&claims, "project_id");
    let mut invalid_claims = Vec::new();
    if owner.is_none() {
        invalid_claims.push(OidcClaim::OwnerId);
    }
    if project.is_none() {
        invalid_claims.push(OidcClaim::ProjectId);
    }
    if !invalid_claims.is_empty() {
        return DevelopmentOidcTokenResolution::InvalidClaims { invalid_claims };
    }
    let mut mismatched_claims = Vec::new();
    if owner != Some(target.owner_id.as_str()) {
        mismatched_claims.push(OidcClaim::OwnerId);
    }
    if project != Some(target.project_id.as_str()) {
        mismatched_claims.push(OidcClaim::ProjectId);
    }
    if !mismatched_claims.is_empty() {
        return DevelopmentOidcTokenResolution::TargetMismatch { mismatched_claims };
    }
    DevelopmentOidcTokenResolution::Resolved {
        token: token.to_string(),
    }
}

/// The process environment the development headers read (injected so callers own env access).
#[derive(Clone, Debug, Default)]
pub struct DevelopmentHeaderEnv {
    /// `VERCEL_AUTOMATION_BYPASS_SECRET`.
    pub automation_bypass_secret: Option<String>,
    /// `VERCEL_OIDC_TOKEN`, the fixture fallback when no token can be minted.
    pub vercel_oidc_token: Option<String>,
}

fn header<'a>(headers: &'a [(String, String)], name: &str) -> Option<&'a str> {
    headers
        .iter()
        .find(|(key, _)| key.eq_ignore_ascii_case(name))
        .map(|(_, value)| value.as_str())
}

fn set_header(headers: &mut Vec<(String, String)>, name: &str, value: String) {
    headers.retain(|(key, _)| !key.eq_ignore_ascii_case(name));
    headers.push((name.to_string(), value));
}

fn is_eve_route_url(url: &url::Url) -> bool {
    let path = url.path();
    path.ends_with(EVE_ROUTE_PREFIX) || path.contains(&format!("{EVE_ROUTE_PREFIX}/"))
}

/// eve's `createDevelopmentRequestHeadersAsync` (the live-fixture harness): for an eve route,
/// the protection-bypass secret, then — for a non-local target — the forwarded runtime OIDC
/// token or a freshly resolved one as the bearer (unless `authorization` is explicit) and the
/// trusted-OIDC header.
pub async fn create_development_request_headers(
    headers: Vec<(String, String)>,
    resource_url: &str,
    env: &DevelopmentHeaderEnv,
    source: &dyn OidcTokenSource,
) -> Vec<(String, String)> {
    let mut headers = headers;
    let Ok(url) = url::Url::parse(resource_url) else {
        return headers;
    };
    if !is_eve_route_url(&url) {
        return headers;
    }
    if let Some(secret) = env
        .automation_bypass_secret
        .as_deref()
        .map(str::trim)
        .filter(|secret| !secret.is_empty())
    {
        set_header(
            &mut headers,
            VERCEL_PROTECTION_BYPASS_HEADER,
            secret.to_string(),
        );
    }
    if is_local_development_server_url(resource_url) {
        return headers;
    }
    let forwarded = header(&headers, VERCEL_OIDC_TOKEN_HEADER)
        .map(str::trim)
        .filter(|token| !token.is_empty())
        .map(str::to_string);
    let token = match forwarded {
        Some(token) => token,
        None => resolve_test_oidc_token(env, source).await,
    };
    if token.is_empty() {
        return headers;
    }
    if header(&headers, "authorization").is_none() {
        set_header(&mut headers, "authorization", format!("Bearer {token}"));
    }
    set_header(&mut headers, VERCEL_TRUSTED_OIDC_IDP_TOKEN_HEADER, token);
    headers
}

async fn resolve_test_oidc_token(
    env: &DevelopmentHeaderEnv,
    source: &dyn OidcTokenSource,
) -> String {
    // The harness asks for the ambient token (eve calls `getVercelOidcToken()` with no target).
    let request = OidcTokenRequest {
        team: String::new(),
        project: String::new(),
        expiration_buffer_ms: None,
    };
    if let Ok(token) = source.get_vercel_oidc_token(request).await {
        let token = token.trim();
        if !token.is_empty() {
            return token.to_string();
        }
    }
    env.vercel_oidc_token
        .as_deref()
        .map(str::trim)
        .unwrap_or_default()
        .to_string()
}

#[cfg(test)]
mod tests;
