use super::*;

#[tokio::test]
#[allow(clippy::disallowed_methods)] // Bounded transport polling outside workflow execution.
async fn stale_preflight_is_terminal_rejected_and_replay_preserves_the_original_key() {
    let (_tmp, mut api, a) = fixture().await;
    let run = api.store.get(&scope(&a)).await.unwrap();
    api.horde=Some(mock_horde(json!({"run":{"tenant_id":run.tenant_id,"project_id":run.project_id,"run_id":run.run_id,"thread_id":run.thread_id,"brief_id":run.brief_id,"branch_ref":run.branch_ref,"head_commit_sha":"b".repeat(40),"checkpoint":{"current":true,"commit_sha":run.commit_sha,"validation_id":run.validation_id}}})).await);
    let (s, h, csrf) = browser(&api).await;
    let mut body = browser_request("POST", &csrf, request("stale-accept"));
    body.session_id = a.session_id.clone();
    assert_eq!(
        dispatch_request(&s, "accept", &h, body).await.unwrap().0,
        StatusCode::ACCEPTED
    );
    for _ in 0..30 {
        let state: String = sqlx::query_scalar(
            "SELECT state FROM browser_operations WHERE operation_key='stale-accept'",
        )
        .fetch_one(&api.store.pool)
        .await
        .unwrap();
        if state == "rejected" {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    let replay = dispatch_request(
        &s,
        "accept",
        &h,
        browser_request("POST", &csrf, request("stale-accept")),
    )
    .await
    .unwrap();
    assert_eq!(replay.0, StatusCode::OK);
    assert_eq!(replay.1["state"], "rejected");
    let mut changed = request("stale-accept");
    changed["commit_sha"] = json!("b".repeat(40));
    assert!(matches!(
        dispatch_request(&s, "accept", &h, browser_request("POST", &csrf, changed)).await,
        Err(ApiError::Mismatch)
    ));
    assert!(
        api.store
            .get_acceptance(&scope(&a), "stale-accept")
            .await
            .is_err()
    );
}

#[tokio::test]
async fn feedback_delivered_during_live_summary_cannot_authorize_old_checkpoint() {
    let (_tmp, mut api, a) = fixture().await;
    let scope = scope(&a);
    let run = api.store.get(&scope).await.unwrap();
    let waiting = std::sync::Arc::new(tokio::sync::Notify::new());
    let release = std::sync::Arc::new(tokio::sync::Notify::new());
    let (arrived, resume) = (waiting.clone(), release.clone());
    let summary = json!({"run":{"tenant_id":run.tenant_id,"project_id":run.project_id,"run_id":run.run_id,"thread_id":run.thread_id,"brief_id":run.brief_id,"branch_ref":run.branch_ref,"head_commit_sha":run.commit_sha,"checkpoint":{"current":true,"commit_sha":run.commit_sha,"validation_id":run.validation_id},"preview_pipeline":{"enabled":true,"phase":"succeeded","commit_sha":run.commit_sha}}});
    let app = Router::new().route(
        "/v1/projects/{project}/operations/summary",
        post(move || {
            let (arrived, resume, summary) = (arrived.clone(), resume.clone(), summary.clone());
            async move {
                arrived.notify_one();
                resume.notified().await;
                Json(summary)
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    api.horde = Some(std::sync::Arc::new(
        crate::HordeClient::new(
            &format!("http://{addr}"),
            std::collections::HashMap::from([("hello".into(), "token".into())]),
        )
        .unwrap(),
    ));
    let accepting = api.clone();
    let association = a.clone();
    let handle = tokio::spawn(async move {
        effect(
            &accepting,
            "alice",
            &association,
            "accept",
            &request("race-accept"),
        )
        .await
    });
    waiting.notified().await;
    api.store
        .add_feedback(
            &scope,
            "alice",
            &crate::store::FeedbackInput {
                tenant_id: a.tenant_id.clone(),
                project_id: a.project_id.clone(),
                feedback_id: "race-feedback".into(),
                idempotency_key: "race-feedback".into(),
                commit_sha: run.commit_sha,
                body: "revise".into(),
                path: None,
                line: None,
            },
        )
        .await
        .unwrap();
    api.store
        .mark_feedback_delivered(&scope, "race-feedback")
        .await
        .unwrap();
    release.notify_one();
    assert!(matches!(
        handle.await.unwrap(),
        Err(ApiError::Run(RunError::Conflict))
    ));
    assert!(
        api.store
            .get_acceptance(&scope, "race-accept")
            .await
            .is_err()
    );
}
#[tokio::test]
async fn promotion_intent_serializes_new_feedback_and_preserves_original_replay() {
    let (_tmp, api, a) = fixture().await;
    let scope = scope(&a);
    effect(&api, "alice", &a, "accept", &request("accept-race"))
        .await
        .unwrap();
    let acceptance = api
        .store
        .get_acceptance(&scope, "accept-race")
        .await
        .unwrap();
    api.store
        .begin_promotion(&scope, "release-race", &acceptance)
        .await
        .unwrap();
    let input = crate::store::FeedbackInput {
        tenant_id: a.tenant_id.clone(),
        project_id: a.project_id.clone(),
        feedback_id: "later-feedback".into(),
        idempotency_key: "later-feedback".into(),
        commit_sha: "a".repeat(40),
        body: "new request".into(),
        path: None,
        line: None,
    };
    assert!(matches!(
        api.store.add_feedback(&scope, "alice", &input).await,
        Err(RunError::Conflict)
    ));
    api.store
        .begin_promotion(&scope, "release-race", &acceptance)
        .await
        .unwrap();
    assert!(matches!(
        api.store
            .begin_promotion(&scope, "another-release", &acceptance)
            .await,
        Err(RunError::Conflict)
    ));
    api.store
        .clear_promotion(&scope, "release-race")
        .await
        .unwrap();
    api.store
        .add_feedback(&scope, "alice", &input)
        .await
        .unwrap();
    api.store
        .mark_feedback_delivered(&scope, &input.feedback_id)
        .await
        .unwrap();
    assert!(matches!(
        api.store
            .begin_promotion(&scope, "release-race", &acceptance)
            .await,
        Err(RunError::Conflict)
    ));
}
#[tokio::test]
async fn existing_conversation_restores_with_read_permission_and_new_work_still_requires_submit() {
    let (_tmp, mut api, a) = fixture().await;
    api.authorizer = std::sync::Arc::new(
        crate::local_auth::LocalAuthorizer::new(
            "alice".into(),
            "u".repeat(32),
            vec![Grant {
                subject: "alice".into(),
                tenant_id: "tenant".into(),
                project_id: "hello".into(),
                roles: vec!["reader".into()],
            }],
        )
        .unwrap(),
    );
    assert_eq!(
        api.browser_bind("alice", &a.session_id, &a.tenant_id, &a.project_id)
            .await
            .unwrap()
            .run_id,
        a.run_id
    );
    assert!(matches!(
        api.browser_bind("alice", "new-session", &a.tenant_id, &a.project_id)
            .await,
        Err(ApiError::Auth(AuthError::Forbidden))
    ));
}
#[test]
fn browser_history_projection_stays_bounded_and_preserves_pending_original_request() {
    let operation = |i| json!({"idempotency_key":format!("feedback-{i}"),"kind":"feedback","state":"succeeded","request":{"idempotency_key":format!("feedback-{i}"),"message":"x".repeat(8000),"commit_sha":"a".repeat(40)},"result":{"feedback":vec![json!({"body":"x".repeat(8000)});16]}});
    let mut operations: Vec<_> = (0..100).map(operation).collect();
    let pending = json!({"idempotency_key":"original-pending","kind":"feedback","state":"unknown","request":{"idempotency_key":"original-pending","message":"original","commit_sha":"b".repeat(40)},"result":null});
    operations.push(pending.clone());
    let value = bounded_snapshot(
        json!({"operations":operations,"run":{"feedback":(0..100).map(|_|json!({"body":"x".repeat(8000)})).collect::<Vec<_>>()},"association":{"run_id":"run"}}),
    );
    assert!(value.to_string().len() < 64000);
    assert!(
        value["operations"]
            .as_array()
            .unwrap()
            .iter()
            .any(|v| v["idempotency_key"] == pending["idempotency_key"]
                && v["request"] == pending["request"])
    );
    assert_eq!(value["association"]["run_id"], "run");
    assert_eq!(value["operation_history_truncated"], true);
}

#[tokio::test]
async fn feedback_arriving_during_promotion_preflight_prevents_release_dispatch() {
    let (_tmp, mut api, a) = fixture().await;
    effect(&api, "alice", &a, "accept", &request("accept-race"))
        .await
        .unwrap();
    let posts = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counter = posts.clone();
    let releases = Router::new()
        .route(
            "/v1/releases/{key}",
            get(|| async { StatusCode::NOT_FOUND }),
        )
        .route(
            "/v1/releases",
            post(move || {
                let counter = counter.clone();
                async move {
                    counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    Json(json!({}))
                }
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, releases).await.unwrap() });
    api.releases = Some(std::sync::Arc::new(
        crate::reconcile::ReleasesClient::new(format!("http://{address}"), "r".repeat(32)).unwrap(),
    ));
    let waiting = std::sync::Arc::new(tokio::sync::Notify::new());
    let release = std::sync::Arc::new(tokio::sync::Notify::new());
    let (arrived, resume) = (waiting.clone(), release.clone());
    let run = api.store.get(&scope(&a)).await.unwrap();
    let summary = json!({"run":{"tenant_id":run.tenant_id,"project_id":run.project_id,"run_id":run.run_id,"thread_id":run.thread_id,"brief_id":run.brief_id,"branch_ref":run.branch_ref,"head_commit_sha":run.commit_sha,"checkpoint":{"current":true,"commit_sha":run.commit_sha,"validation_id":run.validation_id,"attestation":{"payload_b64":"dGVzdA==","signature_hex":"f".repeat(64)}},"preview_pipeline":{"enabled":true,"phase":"succeeded","commit_sha":run.commit_sha}}});
    let horde=Router::new().route("/v1/projects/{project}/operations/{operation}",post(move|Path((_project,operation)):Path<(String,String)>|{let(arrived,resume,summary)=(arrived.clone(),resume.clone(),summary.clone());async move{if operation=="summary"{Json(summary)}else{arrived.notify_one();resume.notified().await;Json(json!({"project_id":"hello","run_id":"run-1","expected_main_head":"c".repeat(40)}))}}}));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, horde).await.unwrap() });
    api.horde = Some(std::sync::Arc::new(
        crate::HordeClient::new(
            &format!("http://{address}"),
            std::collections::HashMap::from([("hello".into(), "token".into())]),
        )
        .unwrap(),
    ));
    let promoting = api.clone();
    let scope = scope(&a);
    let handle = tokio::spawn(async move {
        crate::http::promote_for(
            &promoting,
            "run-1".into(),
            PromotionInput {
                tenant_id: "tenant".into(),
                project_id: "hello".into(),
                idempotency_key: "release-race".into(),
                acceptance_idempotency_key: "accept-race".into(),
                expected_main_head: "c".repeat(40),
            },
        )
        .await
    });
    waiting.notified().await;
    api.store
        .add_feedback(
            &scope,
            "alice",
            &crate::store::FeedbackInput {
                tenant_id: a.tenant_id,
                project_id: a.project_id,
                feedback_id: "race-feedback".into(),
                idempotency_key: "race-feedback".into(),
                commit_sha: run.commit_sha,
                body: "revise".into(),
                path: None,
                line: None,
            },
        )
        .await
        .unwrap();
    api.store
        .mark_feedback_delivered(&scope, "race-feedback")
        .await
        .unwrap();
    release.notify_one();
    assert!(matches!(
        handle.await.unwrap(),
        Err(ApiError::Run(RunError::Conflict))
    ));
    assert_eq!(posts.load(std::sync::atomic::Ordering::SeqCst), 0);
}
