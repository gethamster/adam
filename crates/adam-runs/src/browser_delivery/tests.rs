use super::*;
use crate::auth::Grant;
use crate::store::{CreateRun, HeadUpdate, PreviewInput, ValidationInput};
async fn fixture() -> (tempfile::TempDir, RunApi, Association) {
    let tmp = tempfile::tempdir().unwrap();
    let store = crate::RunStore::open(tmp.path().join("db")).await.unwrap();
    let grants = vec![Grant {
        subject: "alice".into(),
        tenant_id: "tenant".into(),
        project_id: "hello".into(),
        roles: vec!["contributor".into(), "approver".into(), "release".into()],
    }];
    let auth =
        crate::local_auth::LocalAuthorizer::new("alice".into(), "u".repeat(32), grants).unwrap();
    let api = RunApi::new(store, std::sync::Arc::new(auth))
        .with_acceptance_key(vec![3; 32])
        .with_project_repositories(vec![crate::http::ProjectRepository {
            tenant_id: "tenant".into(),
            project_id: "hello".into(),
            repo: "/approved/hello".into(),
        }])
        .unwrap();
    let mut a = api
        .browser_bind("alice", "session-1", "tenant", "hello")
        .await
        .unwrap();
    a.run_id = Some("run-1".into());
    let scope = scope(&a);
    api.store
        .create(&CreateRun {
            tenant_id: a.tenant_id.clone(),
            project_id: a.project_id.clone(),
            run_id: "run-1".into(),
            thread_id: a.thread_id.clone(),
            brief_id: a.brief_id.clone(),
            branch_ref: "refs/heads/horde/run-1".into(),
            commit_sha: "a".repeat(40),
            idempotency_key: "create-1".into(),
        })
        .await
        .unwrap();
    sqlx::query("UPDATE browser_conversations SET run_id='run-1' WHERE session_id='session-1'")
        .execute(&api.store.pool)
        .await
        .unwrap();
    api.store
        .set_validation(
            &scope,
            &ValidationInput {
                tenant_id: a.tenant_id.clone(),
                project_id: a.project_id.clone(),
                idempotency_key: "validate-1".into(),
                commit_sha: "a".repeat(40),
                validation_id: "validation-1".into(),
            },
        )
        .await
        .unwrap();
    api.store
        .set_preview(
            &scope,
            &PreviewInput {
                tenant_id: a.tenant_id.clone(),
                project_id: a.project_id.clone(),
                idempotency_key: "preview-key-1".into(),
                commit_sha: "a".repeat(40),
                preview_id: "preview-1".into(),
                artifact_digest: format!("registry.example/hello@sha256:{}", "d".repeat(64)),
                url: "https://private.example/".into(),
            },
        )
        .await
        .unwrap();
    let summary = json!({"run":{"tenant_id":a.tenant_id,"project_id":a.project_id,"run_id":a.run_id,"thread_id":a.thread_id,"brief_id":a.brief_id,"branch_ref":"refs/heads/horde/run-1","head_commit_sha":"a".repeat(40),"checkpoint":{"current":true,"commit_sha":"a".repeat(40),"validation_id":"validation-1"},"preview_pipeline":{"enabled":true,"phase":"succeeded","commit_sha":"a".repeat(40)}}});
    let api = api.with_horde(mock_horde(summary).await);
    (tmp, api, a)
}
fn scope(a: &Association) -> RunScope {
    RunScope {
        tenant_id: a.tenant_id.clone(),
        project_id: a.project_id.clone(),
        run_id: a.run_id.clone().unwrap(),
    }
}
fn request(key: &str) -> Value {
    json!({"idempotency_key":key,"commit_sha":"a".repeat(40),"validation_id":"validation-1","preview_id":"preview-1","artifact_digest":format!("registry.example/hello@sha256:{}","d".repeat(64)),"message":"Please revise"})
}
async fn pending(api: &RunApi, a: &Association, kind: &str, v: &Value) {
    sqlx::query("INSERT INTO browser_operations(session_id,operation_key,kind,request,state) VALUES(?,?,?,?,'unknown')").bind(&a.session_id).bind(v["idempotency_key"].as_str().unwrap()).bind(kind).bind(v.to_string()).execute(&api.store.pool).await.unwrap();
}
async fn advance(api: &RunApi, a: &Association) {
    api.store
        .advance_head(
            &scope(a),
            &HeadUpdate {
                tenant_id: a.tenant_id.clone(),
                project_id: a.project_id.clone(),
                expected_sha: "a".repeat(40),
                commit_sha: "b".repeat(40),
                idempotency_key: "advance-1".into(),
            },
        )
        .await
        .unwrap();
}
#[tokio::test]
async fn acceptance_lost_response_recovers_after_head_changes_without_resigning() {
    let (_tmp, api, a) = fixture().await;
    let v = request("accept-1");
    pending(&api, &a, "accept", &v).await;
    effect(&api, "alice", &a, "accept", &v).await.unwrap();
    advance(&api, &a).await;
    let state = snapshot(&api, "alice", &a.session_id).await.unwrap();
    assert_eq!(state["operations"][0]["state"], "succeeded");
    assert_eq!(state["acceptance"]["commit_sha"], "a".repeat(40));
    assert!(
        effect(&api, "alice", &a, "accept", &request("new-accept"))
            .await
            .is_err()
    );
    assert!(
        state["operations"][0]["result"]
            .get("signature_hex")
            .is_none()
    );
}
#[tokio::test]
async fn feedback_lost_response_recovers_original_delivered_item_after_head_changes() {
    let (_tmp, api, a) = fixture().await;
    let v = request("feedback-1");
    pending(&api, &a, "feedback", &v).await;
    assert!(effect(&api, "alice", &a, "feedback", &v).await.is_err());
    let feedback_id = format!("browser-{}", &digest("feedback-1")[..32]);
    api.store
        .mark_feedback_delivered(&scope(&a), &feedback_id)
        .await
        .unwrap();
    advance(&api, &a).await;
    let state = snapshot(&api, "alice", &a.session_id).await.unwrap();
    assert_eq!(state["operations"][0]["state"], "succeeded");
    assert_eq!(
        state["operations"][0]["result"]["feedback"][0]["feedback_id"],
        feedback_id
    );
    assert!(
        effect(&api, "alice", &a, "feedback", &request("new-feedback"))
            .await
            .is_err()
    );
}
#[tokio::test]
async fn new_effects_recheck_actor_and_exact_checkpoint_identity() {
    let (_tmp, api, a) = fixture().await;
    assert!(
        effect(&api, "bob", &a, "accept", &request("accept-1"))
            .await
            .is_err()
    );
    for field in [
        "commit_sha",
        "validation_id",
        "preview_id",
        "artifact_digest",
    ] {
        let mut v = request("accept-1");
        v[field] = json!("wrong");
        assert!(effect(&api, "alice", &a, "accept", &v).await.is_err())
    }
    let state = snapshot(&api, "alice", &a.session_id).await.unwrap();
    assert_eq!(state["permissions"]["accept"], true);
    assert_eq!(state["run"]["preview"]["url"], "");
    assert_eq!(state["run"]["preview"]["access_state"], "held");
    assert!(snapshot(&api, "bob", &a.session_id).await.unwrap()["association"].is_null());
}
#[tokio::test]
async fn association_cannot_be_rebound_or_read_across_actors() {
    let (_tmp, api, a) = fixture().await;
    assert!(
        api.browser_bind("bob", &a.session_id, "tenant", "hello")
            .await
            .is_err()
    );
    let again = api
        .browser_bind("alice", &a.session_id, "tenant", "hello")
        .await
        .unwrap();
    assert_eq!(again.thread_id, a.thread_id);
    assert_eq!(again.brief_id, a.brief_id);
    assert!(
        api.browser_bind("alice", "../invalid", "tenant", "hello")
            .await
            .is_err()
    );
}

async fn browser(api: &RunApi) -> (BrowserApi, HeaderMap, String) {
    use http_body_util::BodyExt;
    use tower::ServiceExt;
    let identity = crate::local_auth::LocalAuthorizer::new(
        "alice".into(),
        "u".repeat(32),
        vec![Grant {
            subject: "alice".into(),
            tenant_id: "tenant".into(),
            project_id: "hello".into(),
            roles: vec!["contributor".into(), "approver".into(), "release".into()],
        }],
    )
    .unwrap();
    let auth = crate::local_auth::LocalBrowser::new(
        identity,
        "http://local.localhost:17400".into(),
        "s".repeat(32),
        api.store.pool.clone(),
    )
    .await
    .unwrap();
    let response = crate::local_auth::router(auth.clone())
        .oneshot(
            axum::http::Request::post("/internal/browser/login")
                .header("authorization", format!("Bearer {}", "s".repeat(32)))
                .header("content-type", "application/json")
                .body(axum::body::Body::from(
                    json!({"token":"u".repeat(32),"origin":"http://local.localhost:17400"})
                        .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    let cookie = response.headers()["set-cookie"]
        .to_str()
        .unwrap()
        .split(';')
        .next()
        .unwrap()
        .to_owned();
    let body: Value =
        serde_json::from_slice(&response.into_body().collect().await.unwrap().to_bytes()).unwrap();
    let mut headers = HeaderMap::new();
    headers.insert(
        "authorization",
        format!("Bearer {}", "s".repeat(32)).parse().unwrap(),
    );
    headers.insert("cookie", cookie.parse().unwrap());
    (
        BrowserApi {
            api: api.clone(),
            identity: auth.into(),
        },
        headers,
        body["csrf_token"].as_str().unwrap().to_owned(),
    )
}
fn browser_request(method: &str, csrf: &str, data: Value) -> Request {
    Request {
        method: method.into(),
        origin: Some("http://local.localhost:17400".into()),
        csrf_token: Some(csrf.into()),
        session_id: "session-1".into(),
        data,
    }
}
#[tokio::test]
async fn browser_projects_and_chat_claims_enforce_scope_and_immutable_payload() {
    let (_tmp, api, _a) = fixture().await;
    let (s, h, csrf) = browser(&api).await;
    let projects = dispatch_request(&s, "projects", &h, browser_request("GET", &csrf, json!({})))
        .await
        .unwrap()
        .1;
    assert_eq!(projects["projects"][0]["display_name"], "Hello");
    assert!(!projects.to_string().contains("/approved"));
    let payload = json!({"idempotency_key":"chat-op-1","tenant_id":"tenant","project_id":"hello","payload":{"message":"change"},"path":"/eve/v1/session"});
    for _ in 0..2 {
        assert_eq!(
            dispatch_request(
                &s,
                "chatclaim",
                &h,
                browser_request("POST", &csrf, payload.clone())
            )
            .await
            .unwrap()
            .0,
            StatusCode::OK
        )
    }
    let mut different = payload.clone();
    different["payload"]["message"] = json!("different");
    assert!(matches!(
        dispatch_request(
            &s,
            "chatclaim",
            &h,
            browser_request("POST", &csrf, different)
        )
        .await,
        Err(ApiError::Mismatch)
    ));
    let mut bad_origin = browser_request("POST", &csrf, payload.clone());
    bad_origin.origin = Some("https://foreign.example".into());
    assert!(matches!(
        dispatch_request(&s, "chatclaim", &h, bad_origin).await,
        Err(ApiError::Auth(AuthError::Forbidden))
    ));
    let mut missing = browser_request("POST", &csrf, payload);
    missing.csrf_token = None;
    assert!(matches!(
        dispatch_request(&s, "chatclaim", &h, missing).await,
        Err(ApiError::Auth(AuthError::Forbidden))
    ));
    assert!(
        dispatch_request(
            &s,
            "projects",
            &HeaderMap::new(),
            browser_request("GET", &csrf, json!({}))
        )
        .await
        .is_err()
    );
    sqlx::query("UPDATE local_browser_sessions SET expires=0")
        .execute(&api.store.pool)
        .await
        .unwrap();
    assert!(matches!(
        dispatch_request(&s, "snapshot", &h, browser_request("GET", &csrf, json!({}))).await,
        Err(ApiError::Auth(AuthError::Unauthenticated))
    ));
}
#[tokio::test]
async fn browser_mutation_receipt_survives_lost_response_and_rejects_rewritten_key() {
    let (_tmp, api, a) = fixture().await;
    let (s, h, csrf) = browser(&api).await;
    let v = request("accept-1");
    assert_eq!(
        dispatch_request(&s, "accept", &h, browser_request("POST", &csrf, v.clone()))
            .await
            .unwrap()
            .0,
        StatusCode::ACCEPTED
    );
    let mut succeeded = false;
    for _ in 0..100 {
        let state = snapshot(&api, "alice", &a.session_id).await.unwrap();
        if state["operations"][0]["state"] == "succeeded" {
            succeeded = true;
            break;
        }
        tokio::task::yield_now().await;
    }
    assert!(succeeded);
    advance(&api, &a).await;
    sqlx::query("UPDATE browser_operations SET state='unknown',result=NULL")
        .execute(&api.store.pool)
        .await
        .unwrap();
    let restored = dispatch_request(&s, "accept", &h, browser_request("POST", &csrf, v.clone()))
        .await
        .unwrap();
    assert_eq!(restored.0, StatusCode::OK);
    assert_eq!(restored.1["commit_sha"], "a".repeat(40));
    let mut different = v;
    different["preview_id"] = json!("different");
    assert!(matches!(
        dispatch_request(&s, "accept", &h, browser_request("POST", &csrf, different)).await,
        Err(ApiError::Mismatch)
    ));
    let events = dispatch_request(
        &s,
        "events",
        &h,
        browser_request("GET", &csrf, json!({"after":0})),
    )
    .await
    .unwrap();
    assert_eq!(events.0, StatusCode::OK);
    assert!(
        dispatch_request(&s, "events", &h, browser_request("POST", &csrf, json!({})))
            .await
            .is_err()
    );
    assert!(
        dispatch_request(&s, "unknown", &h, browser_request("GET", &csrf, json!({})))
            .await
            .is_err()
    );
}
#[test]
fn pipeline_projection_suppresses_private_controller_details() {
    let v = safe_pipeline(
        &json!({"phase":"held","error":"admission unavailable token=PRIVATE /private/publisher","generation":"generation-1","recipe_hash":"a".repeat(64),"publisher_path":"/private/helper","checkpoint":{"validation_id":"validation-1","signature_hex":"PRIVATE"}}),
    );
    assert_eq!(v["phase"], "held");
    assert_eq!(v["policy_generation"], "generation-1");
    assert_eq!(v["validation_id"], "validation-1");
    assert!(!v.to_string().contains("PRIVATE"));
    assert!(!v.to_string().contains("/private"));
    assert_eq!(
        safe_pipeline(&json!({"phase":"unexpected"}))["phase"],
        "held"
    );
}
#[tokio::test]
async fn submission_claim_precedes_effect_and_rejects_altered_objective_or_new_key() {
    let (_tmp, mut api, _a) = fixture().await;
    api = api.with_agent_lookup_token("s".repeat(32));
    api.horde = None;
    let mut h = HeaderMap::new();
    h.insert(
        "authorization",
        format!("Bearer {}", "s".repeat(32)).parse().unwrap(),
    );
    let submit = |objective: &str, key: &str| Submit {
        subject: "alice".into(),
        session_id: "fresh-session".into(),
        tenant_id: "tenant".into(),
        project_id: "hello".into(),
        objective: objective.into(),
        idempotency_key: key.into(),
    };
    assert!(matches!(
        conversation_submit(
            State(api.clone()),
            h.clone(),
            Json(submit("first", "submit-1"))
        )
        .await,
        Err(ApiError::PromotionUnavailable)
    ));
    assert!(matches!(
        conversation_submit(
            State(api.clone()),
            h.clone(),
            Json(submit("altered", "submit-1"))
        )
        .await,
        Err(ApiError::Mismatch)
    ));
    assert!(matches!(
        conversation_submit(
            State(api.clone()),
            h.clone(),
            Json(submit("first", "submit-2"))
        )
        .await,
        Err(ApiError::Mismatch)
    ));
    assert!(matches!(
        conversation_submit(
            State(api.clone()),
            h.clone(),
            Json(submit("first", "submit-1"))
        )
        .await,
        Err(ApiError::PromotionUnavailable)
    ));
    assert!(matches!(
        conversation_submit(
            State(api),
            HeaderMap::new(),
            Json(submit("first", "submit-1"))
        )
        .await,
        Err(ApiError::Auth(AuthError::Unauthenticated))
    ));
}

async fn mock_horde(summary: Value) -> std::sync::Arc<crate::HordeClient> {
    let app = Router::new().route(
        "/v1/projects/{project}/operations/{method}",
        post(move |Path((_project, method)): Path<(String, String)>| {
            let summary = summary.clone();
            async move {
                Json(if method == "summary" {
                    summary
                } else {
                    json!({})
                })
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    std::sync::Arc::new(
        crate::HordeClient::new(
            &format!("http://{addr}"),
            std::collections::HashMap::from([("hello".into(), "token".into())]),
        )
        .unwrap(),
    )
}

#[tokio::test]
async fn live_head_or_held_pipeline_prevents_acceptance_when_store_lags() {
    let (_tmp, mut api, a) = fixture().await;
    let run = api.store.get(&scope(&a)).await.unwrap();
    for (head, phase) in [
        ("b".repeat(40), "succeeded"),
        ("a".repeat(40), "held"),
        ("a".repeat(40), "validating"),
        ("a".repeat(40), "superseded"),
    ] {
        let summary = json!({"run":{"tenant_id":run.tenant_id,"project_id":run.project_id,"run_id":run.run_id,"thread_id":run.thread_id,"brief_id":run.brief_id,"branch_ref":run.branch_ref,"head_commit_sha":head,"checkpoint":{"current":true,"commit_sha":run.commit_sha,"validation_id":run.validation_id},"preview_pipeline":{"enabled":true,"phase":phase,"commit_sha":run.commit_sha}}});
        api.horde = Some(mock_horde(summary).await);
        assert!(matches!(
            effect(&api, "alice", &a, "accept", &request("accept-1")).await,
            Err(ApiError::Mismatch)
        ));
        assert!(matches!(
            effect(&api, "alice", &a, "feedback", &request("feedback-1")).await,
            Err(ApiError::Mismatch)
        ));
    }
    assert!(
        api.store
            .get_acceptance(&scope(&a), "accept-1")
            .await
            .is_err()
    );
    assert!(api.store.get(&scope(&a)).await.unwrap().feedback.is_empty());
}
#[test]
fn blocked_delivery_reports_a_safe_hold_before_any_preview_job_exists() {
    let state = safe_delivery_progress(
        &json!({"status":"blocked","error":"providersecret=PRIVATE","run":{"preview_pipeline":{"enabled":true,"phase":"waiting_for_review"}}}),
    );
    assert_eq!(state["phase"], "held");
    assert_eq!(state["task_status"], "blocked");
    assert!(
        state["error"]
            .as_str()
            .unwrap()
            .contains("provider capacity")
    );
    assert!(!state.to_string().contains("PRIVATE"));
}
#[tokio::test]
async fn held_pipeline_prevents_a_new_promotion_even_at_the_old_validated_head() {
    let (_tmp, mut api, a) = fixture().await;
    let run = api.store.get(&scope(&a)).await.unwrap();
    api.horde=Some(mock_horde(json!({"run":{"tenant_id":run.tenant_id,"project_id":run.project_id,"run_id":run.run_id,"thread_id":run.thread_id,"brief_id":run.brief_id,"branch_ref":run.branch_ref,"head_commit_sha":run.commit_sha,"checkpoint":{"current":true,"commit_sha":run.commit_sha,"validation_id":run.validation_id},"preview_pipeline":{"enabled":true,"phase":"held","commit_sha":run.commit_sha}}})).await);
    let request = json!({"idempotency_key":"promote-1","acceptance_idempotency_key":"accept-1","expected_main_head":"a".repeat(40)});
    assert!(matches!(
        effect(&api, "alice", &a, "promote", &request).await,
        Err(ApiError::Mismatch)
    ));
}
#[tokio::test]
async fn delivered_feedback_on_displayed_head_still_requires_a_distinct_revision_before_accept_or_release()
 {
    let (_tmp, api, a) = fixture().await;
    let v = request("feedback-1");
    assert!(effect(&api, "alice", &a, "feedback", &v).await.is_err());
    api.store
        .mark_feedback_delivered(
            &scope(&a),
            &format!("browser-{}", &digest("feedback-1")[..32]),
        )
        .await
        .unwrap();
    assert!(matches!(
        effect(&api, "alice", &a, "accept", &request("accept-1")).await,
        Err(ApiError::Mismatch)
    ));
    assert!(matches!(effect(&api,"alice",&a,"promote",&json!({"idempotency_key":"promote-1","acceptance_idempotency_key":"accept-1","expected_main_head":"a".repeat(40)})).await,Err(ApiError::Mismatch)));
    assert!(
        api.store
            .get_acceptance(&scope(&a), "accept-1")
            .await
            .is_err()
    );
}
#[test]
fn operation_success_requires_business_completion_instead_of_http_success() {
    assert_eq!(
        operation_state("promote", "key", &json!({"state":"retryable_failure"})),
        "unknown"
    );
    assert_eq!(
        operation_state("promote", "key", &json!({"state":"running"})),
        "pending"
    );
    assert_eq!(
        operation_state("promote", "key", &json!({"state":"succeeded"})),
        "succeeded"
    );
    let id = format!("browser-{}", &digest("feedback-1")[..32]);
    assert_eq!(
        operation_state(
            "feedback",
            "feedback-1",
            &json!({"feedback":[{"feedback_id":id,"delivery_state":"pending"}]})
        ),
        "pending"
    );
    assert_eq!(
        operation_state(
            "feedback",
            "feedback-1",
            &json!({"feedback":[{"feedback_id":id,"delivery_state":"delivered"}]})
        ),
        "succeeded"
    );
}

#[path = "review_tests.rs"]
mod review_regressions;

#[tokio::test]
async fn github_sync_is_session_scoped_and_retry_requires_csrf() {
    let (_tmp, mut api, _a) = fixture().await;
    let (s, h, csrf) = browser(&api).await;
    let read = dispatch_request(
        &s,
        "sync",
        &h,
        browser_request(
            "GET",
            &csrf,
            json!({"tenant_id":"foreign","project_id":"foreign"}),
        ),
    )
    .await;
    assert!(matches!(read, Err(ApiError::PromotionUnavailable)));
    use axum::routing::get;
    let remote = axum::Router::new().route("/v1/sync", get(|Query(q): Query<std::collections::HashMap<String,String>>| async move {
        assert_eq!(q["tenant_id"], "tenant");
        assert_eq!(q["project_id"], "hello");
        Json(json!({"schema_version":1,"tenant_id":"tenant","project_id":"hello","observations":[],"publications":[]}))
    })).route("/v1/sync/{release_id}/retry", axum::routing::post(|Path(id): Path<String>, Query(q): Query<std::collections::HashMap<String,String>>| async move {
        assert_eq!(id, "release-1");
        assert_eq!(q["tenant_id"], "tenant");
        assert_eq!(q["project_id"], "hello");
        (StatusCode::ACCEPTED, Json(json!({"schema_version":1,"tenant_id":"tenant","project_id":"hello","observations":[],"publications":[{"release_id":id,"state":"pending"}]})))
    }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, remote).await.unwrap() });
    api = api.with_releases(std::sync::Arc::new(
        crate::reconcile::ReleasesClient::new(format!("http://{address}"), "s".repeat(32)).unwrap(),
    ));
    let (s, h, csrf) = browser(&api).await;
    let read = dispatch_request(
        &s,
        "sync",
        &h,
        browser_request(
            "GET",
            &csrf,
            json!({"tenant_id":"foreign","project_id":"foreign"}),
        ),
    )
    .await
    .unwrap();
    assert_eq!(read.1["project_id"], "hello");
    let accepted = dispatch_request(
        &s,
        "sync-retry",
        &h,
        browser_request(
            "POST",
            &csrf,
            json!({"release_id":"release-1","tenant_id":"foreign","project_id":"foreign"}),
        ),
    )
    .await
    .unwrap();
    assert_eq!(accepted.1["publications"][0]["state"], "pending");
    server.abort();
    let mut retry = browser_request("POST", &csrf, json!({"release_id":"release-1"}));
    retry.csrf_token = None;
    assert!(matches!(
        dispatch_request(&s, "sync-retry", &h, retry).await,
        Err(ApiError::Auth(AuthError::Forbidden))
    ));
    let wrong_method = browser_request("GET", &csrf, json!({"release_id":"release-1"}));
    assert!(
        dispatch_request(&s, "sync-retry", &h, wrong_method)
            .await
            .is_err()
    );
}
