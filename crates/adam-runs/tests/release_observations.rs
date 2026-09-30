use adam_runs::{RunStore, observations::ObservationPublisher};
use axum::{
    Json, Router,
    http::{HeaderMap, StatusCode},
    routing::post,
};
use serde_json::{Value, json};
use std::sync::{Arc, Mutex};
#[tokio::test]
async fn release_observation_survives_outage_restart_and_lost_response() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("runs.db");
    let store = RunStore::open(&path).await.unwrap();
    let pool = sqlx::SqlitePool::connect(&format!("sqlite:{}", path.display()))
        .await
        .unwrap();
    let payload = json!({"release_id":"release-1","artifact_digest":format!("registry/app@sha256:{}","d".repeat(64)),"association":{"built_commit_sha":"a".repeat(40),"validated_tree_sha":"b".repeat(40),"merge_commit_sha":"c".repeat(40),"expected_main_head":"e".repeat(40),"actor_id":"alice","validation_id":"v1","preview_id":"p1"}});
    sqlx::query("INSERT INTO events (tenant_id,project_id,thread_id,brief_id,run_id,branch_ref,commit_sha,event_type,idempotency_key,occurred_at,payload) VALUES ('tenant','project','thread','brief','run','refs/heads/run','aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa','run.released','release-1','2026-09-29T00:00:00Z',?)").bind(payload.to_string()).execute(&pool).await.unwrap();
    let received = Arc::new(Mutex::new(Vec::<(String, Value)>::new()));
    let capture = received.clone();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let app = Router::new().route(
        "/v1/observations",
        post(move |h: HeaderMap, Json(body): Json<Value>| {
            let capture = capture.clone();
            async move {
                assert_eq!(h["x-tenant-id"], "tenant");
                assert_eq!(h["authorization"], format!("Bearer {}", "t".repeat(32)));
                let mut seen = capture.lock().unwrap();
                seen.push((h["idempotency-key"].to_str().unwrap().into(), body));
                if seen.len() == 1 {
                    (
                        StatusCode::SERVICE_UNAVAILABLE,
                        Json(json!({"error":"lost after durable effect"})),
                    )
                } else {
                    (StatusCode::ACCEPTED, Json(json!({"id":"observed"})))
                }
            }
        }),
    );
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let publisher = ObservationPublisher::new(
        &format!("http://{addr}"),
        std::collections::HashMap::from([("tenant".into(), "t".repeat(32))]),
        true,
    )
    .unwrap();
    assert_eq!(publisher.reconcile_once(&store).await.unwrap(), 0);
    let reopened = RunStore::open(&path).await.unwrap();
    assert_eq!(publisher.reconcile_once(&reopened).await.unwrap(), 1);
    assert_eq!(publisher.reconcile_once(&reopened).await.unwrap(), 0);
    let received = received.lock().unwrap();
    assert_eq!(received.len(), 2);
    assert_eq!(received[0], received[1]);
    let observation = &received[0].1;
    assert_eq!(observation["kind"], "discovery.run.released");
    let message: Value = serde_json::from_str(observation["message"].as_str().unwrap()).unwrap();
    assert_eq!(message["module"], "Discovery");
    assert_eq!(message["commit_sha"], "a".repeat(40));
    assert_eq!(message["validated_tree_sha"], "b".repeat(40));
    assert_eq!(message["merge_commit_sha"], "c".repeat(40));
    assert_eq!(message["release_id"], "release-1");
    assert_eq!(observation["run_id"], "run");
}
#[test]
fn observation_transport_rejects_public_plaintext_redirects_and_bad_credentials() {
    for url in [
        "http://example.com",
        "http://signals:8080/other",
        "http://u:p@signals:8080",
        "http://signals:8080/?q=1",
    ] {
        assert!(
            ObservationPublisher::new(
                url,
                std::collections::HashMap::from([("tenant".into(), "t".repeat(32))]),
                true
            )
            .is_err()
        )
    }
    assert!(
        ObservationPublisher::new(
            "http://signals:8080",
            std::collections::HashMap::from([("tenant".into(), "short".into())]),
            true
        )
        .is_err()
    );
}

#[tokio::test]
async fn unavailable_tenants_do_not_starve_other_verified_release_observations() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("runs.db");
    let store = RunStore::open(&path).await.unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let app = Router::new().route(
        "/v1/observations",
        post(|| async { Json(json!({"id":"observed"})) }),
    );
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let publisher = ObservationPublisher::new(
        &format!("http://{address}"),
        std::collections::HashMap::from([("configured".into(), "t".repeat(32))]),
        true,
    )
    .unwrap();
    publisher.reconcile_once(&store).await.unwrap();
    let pool = sqlx::SqlitePool::connect(&format!("sqlite:{}", path.display()))
        .await
        .unwrap();
    for seq in 1..=11 {
        sqlx::query("INSERT INTO release_observation_outbox (event_seq,tenant_id,operation_key,body,state) VALUES (?,?,?,'{}','pending')").bind(seq).bind(if seq==11{"configured"}else{"unavailable"}).bind(format!("operation-{seq}")).execute(&pool).await.unwrap();
    }
    assert_eq!(publisher.reconcile_once(&store).await.unwrap(), 0);
    assert_eq!(publisher.reconcile_once(&store).await.unwrap(), 1);
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT COUNT(*) FROM release_observation_outbox WHERE state='delivered'"
        )
        .fetch_one(&pool)
        .await
        .unwrap(),
        1
    );
}
