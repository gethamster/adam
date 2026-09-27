use std::collections::HashMap;

use adam_runs::{HordeClient, HordeError};
use axum::extract::Path;
use axum::http::{HeaderMap, StatusCode};
use axum::routing::post;
use axum::{Json, Router};
use serde_json::{Value, json};

#[tokio::test]
async fn private_bridge_binds_project_and_sends_bearer_token() {
    let app = Router::new().route(
        "/v1/projects/{project}/operations/{method}",
        post(
            |Path((project, method)): Path<(String, String)>,
             headers: HeaderMap,
             Json(body): Json<Value>| async move {
                assert_eq!(project, "project-a");
                assert_eq!(method, "submit_task");
                assert_eq!(headers.get("authorization").unwrap(), "Bearer secret-a");
                assert_eq!(body["request_id"], "request-1");
                assert_eq!(body["thread_id"], "thread-1");
                assert_eq!(body["brief_id"], "brief-1");
                assert!(body.get("on").is_none());
                (StatusCode::OK, Json(json!({"id": "run-1"})))
            },
        ),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let client = HordeClient::new(
        &format!("http://{address}"),
        HashMap::from([("project-a".into(), "secret-a".into())]),
    )
    .unwrap();
    let result = client
        .submit(
            "project-a",
            "Build it",
            "/repo",
            "request-1",
            "thread-1",
            "brief-1",
        )
        .await
        .unwrap();
    assert_eq!(result["id"], "run-1");
    assert!(matches!(
        client
            .submit(
                "project-b",
                "Build it",
                "/repo",
                "request-2",
                "thread-1",
                "brief-1"
            )
            .await,
        Err(HordeError::MissingGrant)
    ));
    server.abort();
}

#[test]
fn bridge_rejects_plaintext_network_targets() {
    assert!(matches!(
        HordeClient::new("http://horde.internal:8090", HashMap::new()),
        Err(HordeError::InvalidUrl)
    ));
    assert!(HordeClient::new("http://horde.work.svc.cluster.local:8090", HashMap::new()).is_ok());
    assert!(HordeClient::new("http://horde.work.svc:8090", HashMap::new()).is_ok());
    assert!(matches!(
        HordeClient::new("http://horde.bad..svc.cluster.local:8090", HashMap::new()),
        Err(HordeError::InvalidUrl)
    ));
}

#[tokio::test]
async fn submission_retains_uncertain_outcome_from_the_http_contract() {
    let app = Router::new().route("/v1/projects/{project}/operations/{method}", post(|| async {
        (StatusCode::GATEWAY_TIMEOUT, Json(json!({"schema_version":1,"error":{"code":"outcome_unknown","message":"reconcile","retryable":false}})))
    }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let client = HordeClient::new(
        &format!("http://{address}"),
        HashMap::from([("project".into(), "token".into())]),
    )
    .unwrap();
    assert!(matches!(
        client
            .submit("project", "Build it", "/repo", "key", "thread", "brief")
            .await,
        Err(HordeError::OutcomeUnknown)
    ));
    server.abort();
}
