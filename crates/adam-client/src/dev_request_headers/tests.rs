//! 1:1 ports of eve's `services/dev-client/request-headers.test.ts` and
//! `test/dev-request-headers.test.ts`.

use std::collections::VecDeque;
use std::sync::Mutex;

use serde_json::json;

use super::*;

/// eve's `createFakeVercelOidcToken`: an unsigned token carrying `claims`.
fn token(claims: Value) -> String {
    let encode =
        |value: &Value| base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(value.to_string());
    format!(
        "{}.{}.signature",
        encode(&json!({"alg": "none"})),
        encode(&claims)
    )
}

/// eve's mocked `getVercelOidcToken`: queued answers (the last repeats), recorded calls.
#[derive(Default)]
struct ScriptedSource {
    answers: Mutex<VecDeque<Result<String, String>>>,
    calls: Mutex<Vec<OidcTokenRequest>>,
}

impl ScriptedSource {
    fn new(answers: Vec<Result<String, String>>) -> Self {
        Self {
            answers: Mutex::new(answers.into()),
            calls: Mutex::default(),
        }
    }

    fn calls(&self) -> Vec<OidcTokenRequest> {
        self.calls.lock().expect("lock").clone()
    }
}

#[async_trait]
impl OidcTokenSource for ScriptedSource {
    async fn get_vercel_oidc_token(&self, request: OidcTokenRequest) -> Result<String, String> {
        self.calls.lock().expect("lock").push(request);
        let mut answers = self.answers.lock().expect("lock");
        if answers.len() > 1 {
            answers.pop_front().expect("answer")
        } else {
            answers
                .front()
                .cloned()
                .unwrap_or_else(|| Err("no token".into()))
        }
    }
}

/// eve's mocked `readVercelProjectLink`: queued links (the last repeats).
struct ScriptedLinks(Mutex<VecDeque<Option<ProjectLink>>>);

impl ScriptedLinks {
    fn new(links: Vec<Option<ProjectLink>>) -> Self {
        Self(Mutex::new(links.into()))
    }
}

#[async_trait]
impl ProjectLinkReader for ScriptedLinks {
    async fn read_project_link(&self, _workspace_root: &Path) -> Option<ProjectLink> {
        let mut links = self.0.lock().expect("lock");
        if links.len() > 1 {
            links.pop_front().flatten()
        } else {
            links.front().cloned().flatten()
        }
    }
}

const OWNER: &str = "team_expected";
const PROJECT: &str = "prj_expected";

fn target() -> DevelopmentOidcTarget {
    DevelopmentOidcTarget {
        owner_id: OWNER.into(),
        project_id: PROJECT.into(),
        force_refresh: false,
    }
}

fn request(team: &str, project: &str, refresh: bool) -> OidcTokenRequest {
    OidcTokenRequest {
        team: team.into(),
        project: project.into(),
        expiration_buffer_ms: refresh.then_some(u64::MAX),
    }
}

fn link(org: &str, project: &str) -> Option<ProjectLink> {
    Some(ProjectLink {
        org_id: org.into(),
        project_id: project.into(),
    })
}

fn user_token(owner: &str, project: &str) -> String {
    token(json!({
        "environment": "development",
        "owner_id": owner,
        "project_id": project,
        "user_id": "user_ada",
    }))
}

// ---- services/dev-client/request-headers.test.ts ---------------------------------------------

/// "returns a token whose owner and project match the verified target"
#[tokio::test]
async fn returns_a_token_whose_owner_and_project_match_the_verified_target() {
    let expected = token(json!({"owner_id": OWNER, "project_id": PROJECT}));
    let source = ScriptedSource::new(vec![Ok(expected.clone())]);
    assert_eq!(
        resolve_development_oidc_token(&source, &target()).await,
        DevelopmentOidcTokenResolution::Resolved { token: expected }
    );
    assert_eq!(source.calls(), vec![request(OWNER, PROJECT, false)]);
}

/// "forces a refresh for an explicitly selected project"
#[tokio::test]
async fn forces_a_refresh_for_an_explicitly_selected_project() {
    let expected = token(json!({"owner_id": OWNER, "project_id": PROJECT}));
    let source = ScriptedSource::new(vec![Ok(expected.clone())]);
    let forced = DevelopmentOidcTarget {
        force_refresh: true,
        ..target()
    };
    assert_eq!(
        resolve_development_oidc_token(&source, &forced).await,
        DevelopmentOidcTokenResolution::Resolved { token: expected }
    );
    assert_eq!(source.calls(), vec![request(OWNER, PROJECT, true)]);
}

/// "reports a token minted for a different project"
#[tokio::test]
async fn reports_a_token_minted_for_a_different_project() {
    let source = ScriptedSource::new(vec![Ok(token(
        json!({"owner_id": OWNER, "project_id": "prj_other"}),
    ))]);
    assert_eq!(
        resolve_development_oidc_token(&source, &target()).await,
        DevelopmentOidcTokenResolution::TargetMismatch {
            mismatched_claims: vec![OidcClaim::ProjectId]
        }
    );
}

/// "reports claims that do not match the Vercel OIDC schema"
#[tokio::test]
async fn reports_claims_that_do_not_match_the_vercel_oidc_schema() {
    let source = ScriptedSource::new(vec![Ok(token(json!({"subject": "user"})))]);
    let DevelopmentOidcTokenResolution::InvalidClaims { invalid_claims } =
        resolve_development_oidc_token(&source, &target()).await
    else {
        panic!("expected invalid claims");
    };
    assert!(invalid_claims.contains(&OidcClaim::OwnerId));
    assert!(invalid_claims.contains(&OidcClaim::ProjectId));
}

/// "reports a token without a JWT payload"
#[tokio::test]
async fn reports_a_token_without_a_jwt_payload() {
    let source = ScriptedSource::new(vec![Ok("not-a-jwt".into())]);
    assert_eq!(
        resolve_development_oidc_token(&source, &target()).await,
        DevelopmentOidcTokenResolution::MalformedToken {
            reason: MalformedTokenReason::MissingPayload
        }
    );
}

/// "reports a JWT payload that is not valid JSON"
#[tokio::test]
async fn reports_a_jwt_payload_that_is_not_valid_json() {
    let payload = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode("not json");
    let source = ScriptedSource::new(vec![Ok(format!("header.{payload}.signature"))]);
    assert_eq!(
        resolve_development_oidc_token(&source, &target()).await,
        DevelopmentOidcTokenResolution::MalformedToken {
            reason: MalformedTokenReason::InvalidJsonPayload
        }
    );
}

/// "reports why token resolution failed"
#[tokio::test]
async fn reports_why_token_resolution_failed() {
    let source = ScriptedSource::new(vec![Err("refresh failed".into())]);
    assert_eq!(
        resolve_development_oidc_token(&source, &target()).await,
        DevelopmentOidcTokenResolution::ResolutionFailed {
            message: "refresh failed".into()
        }
    );
}

/// "uses the current local project link to resolve the request bearer"
#[tokio::test]
async fn uses_the_current_local_project_link_to_resolve_the_request_bearer() {
    let expected = user_token(OWNER, PROJECT);
    let source = ScriptedSource::new(vec![Ok(expected.clone())]);
    let links = ScriptedLinks::new(vec![link(OWNER, PROJECT)]);
    assert_eq!(
        resolve_linked_development_oidc_token(&links, &source, Path::new("/workspace")).await,
        expected
    );
    assert_eq!(source.calls(), vec![request(OWNER, PROJECT, false)]);
}

/// "refreshes a stale token after the linked project changes"
#[tokio::test]
async fn refreshes_a_stale_token_after_the_linked_project_changes() {
    let stale = user_token(OWNER, "prj_previous");
    let refreshed = user_token(OWNER, PROJECT);
    let source = ScriptedSource::new(vec![Ok(stale), Ok(refreshed.clone())]);
    let links = ScriptedLinks::new(vec![link(OWNER, PROJECT)]);
    assert_eq!(
        resolve_linked_development_oidc_token(&links, &source, Path::new("/workspace")).await,
        refreshed
    );
    assert_eq!(
        source.calls(),
        vec![
            request(OWNER, PROJECT, false),
            request(OWNER, PROJECT, true)
        ]
    );
}

/// "refreshes a matching token that cannot authenticate a local user"
#[tokio::test]
async fn refreshes_a_matching_token_that_cannot_authenticate_a_local_user() {
    let deployment =
        token(json!({"environment": "preview", "owner_id": OWNER, "project_id": PROJECT}));
    let refreshed = user_token(OWNER, PROJECT);
    let source = ScriptedSource::new(vec![Ok(deployment), Ok(refreshed.clone())]);
    let links = ScriptedLinks::new(vec![link(OWNER, PROJECT)]);
    assert_eq!(
        resolve_linked_development_oidc_token(&links, &source, Path::new("/workspace")).await,
        refreshed
    );
    assert_eq!(source.calls()[1], request(OWNER, PROJECT, true));
}

/// "does not send a bearer when the local directory is unlinked"
#[tokio::test]
async fn does_not_send_a_bearer_when_the_local_directory_is_unlinked() {
    let source = ScriptedSource::new(vec![Ok(user_token(OWNER, PROJECT))]);
    let links = ScriptedLinks::new(vec![None]);
    assert_eq!(
        resolve_linked_development_oidc_token(&links, &source, Path::new("/workspace")).await,
        ""
    );
    assert!(source.calls().is_empty());
}

/// "falls back to no bearer when the local OIDC token is unavailable"
#[tokio::test]
async fn falls_back_to_no_bearer_when_the_local_oidc_token_is_unavailable() {
    let source = ScriptedSource::new(vec![Err("not logged in".into())]);
    let links = ScriptedLinks::new(vec![link(OWNER, PROJECT)]);
    assert_eq!(
        resolve_linked_development_oidc_token(&links, &source, Path::new("/workspace")).await,
        ""
    );
}

/// "reads the current project link for every request"
#[tokio::test]
async fn reads_the_current_project_link_for_every_request() {
    let first = user_token("team_first", "prj_first");
    let second = user_token("team_second", "prj_second");
    let source = ScriptedSource::new(vec![Ok(first.clone()), Ok(second.clone())]);
    let links = ScriptedLinks::new(vec![
        link("team_first", "prj_first"),
        link("team_second", "prj_second"),
    ]);
    let root = Path::new("/workspace");
    assert_eq!(
        resolve_linked_development_oidc_token(&links, &source, root).await,
        first
    );
    assert_eq!(
        resolve_linked_development_oidc_token(&links, &source, root).await,
        second
    );
    assert_eq!(
        source.calls(),
        vec![
            request("team_first", "prj_first", false),
            request("team_second", "prj_second", false),
        ]
    );
}

/// The on-disk link reader reads `.vercel/project.json`.
#[tokio::test]
async fn reads_the_project_link_from_the_vercel_directory() {
    let dir = std::env::temp_dir().join(format!("adam-link-{}", std::process::id()));
    std::fs::create_dir_all(dir.join(".vercel")).expect("mkdir");
    std::fs::write(
        dir.join(".vercel/project.json"),
        r#"{"orgId":"team_1","projectId":"prj_1"}"#,
    )
    .expect("write");
    assert_eq!(
        FileProjectLinkReader.read_project_link(&dir).await,
        link("team_1", "prj_1")
    );
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(FileProjectLinkReader.read_project_link(&dir).await, None);
}

// ---- test/dev-request-headers.test.ts --------------------------------------------------------

fn bypass_env() -> DevelopmentHeaderEnv {
    DevelopmentHeaderEnv {
        automation_bypass_secret: Some("secret_123".into()),
        vercel_oidc_token: None,
    }
}

fn get<'a>(headers: &'a [(String, String)], name: &str) -> Option<&'a str> {
    header(headers, name)
}

/// "adds the Vercel protection bypass header for preview-scoped eve routes"
#[tokio::test]
async fn adds_the_vercel_protection_bypass_header_for_preview_scoped_eve_routes() {
    let source = ScriptedSource::new(vec![Err("not linked".into())]);
    let headers = create_development_request_headers(
        vec![("content-type".into(), "application/json".into())],
        "https://example.com/preview/eve/v1",
        &bypass_env(),
        &source,
    )
    .await;
    assert_eq!(get(&headers, "content-type"), Some("application/json"));
    assert_eq!(
        get(&headers, VERCEL_PROTECTION_BYPASS_HEADER),
        Some("secret_123")
    );
}

/// "skips the bypass header for non-eve routes"
#[tokio::test]
async fn skips_the_bypass_header_for_non_eve_routes() {
    let source = ScriptedSource::new(vec![Err("not linked".into())]);
    let headers = create_development_request_headers(
        Vec::new(),
        "https://example.com/preview/api/messages",
        &bypass_env(),
        &source,
    )
    .await;
    assert_eq!(get(&headers, VERCEL_PROTECTION_BYPASS_HEADER), None);
}

/// "prefers the forwarded Vercel runtime OIDC header when Authorization is absent"
#[tokio::test]
async fn prefers_the_forwarded_vercel_runtime_oidc_header_when_authorization_is_absent() {
    let source = ScriptedSource::new(vec![Ok("unused".into())]);
    let headers = create_development_request_headers(
        vec![(VERCEL_OIDC_TOKEN_HEADER.into(), "runtime_token_123".into())],
        "https://example.com/eve/v1",
        &DevelopmentHeaderEnv::default(),
        &source,
    )
    .await;
    assert_eq!(
        get(&headers, "authorization"),
        Some("Bearer runtime_token_123")
    );
}

/// "preserves explicit Authorization headers when a runtime OIDC header is also present"
#[tokio::test]
async fn preserves_explicit_authorization_headers_when_a_runtime_oidc_header_is_also_present() {
    let source = ScriptedSource::new(vec![Ok("unused".into())]);
    let headers = create_development_request_headers(
        vec![
            ("authorization".into(), "Basic dGVzdDpzZWNyZXQ=".into()),
            (VERCEL_OIDC_TOKEN_HEADER.into(), "runtime_token_123".into()),
        ],
        "https://example.com/eve/v1",
        &DevelopmentHeaderEnv::default(),
        &source,
    )
    .await;
    assert_eq!(
        get(&headers, "authorization"),
        Some("Basic dGVzdDpzZWNyZXQ=")
    );
    assert_eq!(
        get(&headers, VERCEL_TRUSTED_OIDC_IDP_TOKEN_HEADER),
        Some("runtime_token_123")
    );
}

/// "skips the OIDC bearer for 127.0.0.1 targets too"
#[tokio::test]
async fn skips_the_oidc_bearer_for_127_0_0_1_targets_too() {
    let source = ScriptedSource::new(vec![Ok("oidc_token_123".into())]);
    let headers = create_development_request_headers(
        Vec::new(),
        "http://127.0.0.1:3000/eve/v1",
        &DevelopmentHeaderEnv::default(),
        &source,
    )
    .await;
    assert_eq!(get(&headers, "authorization"), None);
}

/// "hydrates Authorization from the linked local Vercel project when needed"
#[tokio::test]
async fn hydrates_authorization_from_the_linked_local_vercel_project_when_needed() {
    let source = ScriptedSource::new(vec![Ok("oidc_token_456".into())]);
    let headers = create_development_request_headers(
        Vec::new(),
        "https://example.com/eve/v1",
        &DevelopmentHeaderEnv::default(),
        &source,
    )
    .await;
    assert_eq!(
        get(&headers, "authorization"),
        Some("Bearer oidc_token_456")
    );
    assert_eq!(source.calls().len(), 1);
}

/// "attaches the trusted OIDC IDP bypass header from a linked Vercel project"
#[tokio::test]
async fn attaches_the_trusted_oidc_idp_bypass_header_from_a_linked_vercel_project() {
    let source = ScriptedSource::new(vec![Ok("oidc_token_456".into())]);
    let headers = create_development_request_headers(
        Vec::new(),
        "https://example.com/eve/v1",
        &DevelopmentHeaderEnv::default(),
        &source,
    )
    .await;
    assert_eq!(
        get(&headers, VERCEL_TRUSTED_OIDC_IDP_TOKEN_HEADER),
        Some("oidc_token_456")
    );
}

/// "prefers the refreshed local Vercel OIDC token over the existing environment value"
#[tokio::test]
async fn prefers_the_refreshed_local_vercel_oidc_token_over_the_existing_environment_value() {
    let source = ScriptedSource::new(vec![Ok("fresh_token".into())]);
    let env = DevelopmentHeaderEnv {
        automation_bypass_secret: None,
        vercel_oidc_token: Some("stale_token".into()),
    };
    let headers =
        create_development_request_headers(Vec::new(), "https://example.com/eve/v1", &env, &source)
            .await;
    assert_eq!(get(&headers, "authorization"), Some("Bearer fresh_token"));
}

/// "keeps explicit Authorization headers untouched while still attaching the OIDC bypass"
#[tokio::test]
async fn keeps_explicit_authorization_headers_untouched_while_still_attaching_the_oidc_bypass() {
    let source = ScriptedSource::new(vec![Ok("oidc_token_456".into())]);
    let headers = create_development_request_headers(
        vec![("authorization".into(), "Basic dGVzdDpzZWNyZXQ=".into())],
        "https://example.com/eve/v1",
        &DevelopmentHeaderEnv::default(),
        &source,
    )
    .await;
    assert_eq!(
        get(&headers, "authorization"),
        Some("Basic dGVzdDpzZWNyZXQ=")
    );
    assert_eq!(
        get(&headers, VERCEL_TRUSTED_OIDC_IDP_TOKEN_HEADER),
        Some("oidc_token_456")
    );
    assert_eq!(source.calls().len(), 1);
}

/// "falls back to unauthenticated headers when local OIDC resolution is unavailable"
#[tokio::test]
async fn falls_back_to_unauthenticated_headers_when_local_oidc_resolution_is_unavailable() {
    let source = ScriptedSource::new(vec![Err("not linked".into())]);
    let headers = create_development_request_headers(
        Vec::new(),
        "https://example.com/eve/v1",
        &DevelopmentHeaderEnv::default(),
        &source,
    )
    .await;
    assert_eq!(get(&headers, "authorization"), None);
}

/// "does not call getVercelOidcToken when the target eve route is on localhost"
#[tokio::test]
async fn does_not_call_get_vercel_oidc_token_when_the_target_eve_route_is_on_localhost() {
    let source = ScriptedSource::new(vec![Ok("oidc_token_456".into())]);
    let headers = create_development_request_headers(
        Vec::new(),
        "http://localhost:3000/eve/v1",
        &DevelopmentHeaderEnv::default(),
        &source,
    )
    .await;
    assert_eq!(get(&headers, "authorization"), None);
    assert_eq!(get(&headers, VERCEL_TRUSTED_OIDC_IDP_TOKEN_HEADER), None);
    assert!(source.calls().is_empty());
}
