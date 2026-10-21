//! Native GitLab subject consumer for Chat #967 and the #1006 subject hook.
use crate::*;
use adam_chat_adapter::{Chat, ChatAdapter, ChatConfig, Concurrency, MemoryState, Message};
use serde_json::{Value, json};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use wiremock::{
    Mock, MockServer, Request, ResponseTemplate,
    matchers::{method, path},
};
pub(super) fn adapter(server: &MockServer, token: &str) -> Arc<GitLabAdapter> {
    Arc::new(
        GitLabAdapter::new(GitLabAdapterConfig {
            token: token.into(),
            api_url: Some(server.uri() + "/api/v4"),
            user_name: Some("helper".into()),
            bot_user_id: Some(7),
            verification: GitLabWebhookVerification::Secret("webhook-fixture".into()),
        })
        .unwrap(),
    )
}
pub(super) fn owner(adapter: Arc<dyn ChatAdapter>) -> Chat {
    Chat::new(ChatConfig {
        user_name: "helper".into(),
        adapters: [("gitlabAlias".into(), adapter)].into(),
        state: Arc::new(MemoryState::new()),
        concurrency: Concurrency::Sequential,
    })
}
pub(super) fn raw(id: u64) -> Value {
    json!({"projectId":42,"noteableType":"issue","noteableIid":3,"discussionId":"abc123","note":{"id":id,"body":"hello","internal":false,"confidential":false,"author":{"id":11,"username":"alice"}}})
}
pub(super) fn public(title: &str) -> Value {
    json!({"iid":3,"project_id":42,"title":title,"description":"Details","state":"opened","web_url":"https://gitlab.example/team/project/-/issues/3","confidential":false,"author":{"id":11,"username":"alice"},"assignees":[{"id":12,"username":"bob"}],"labels":["bug","triage"]})
}
#[tokio::test]
async fn populated_subject_cache_revalidates_current_visibility_credentials_and_receiver() {
    let server = MockServer::start().await;
    let phase = Arc::new(AtomicUsize::new(0));
    Mock::given(method("GET")).and(path("/api/v4/projects/42/issues/3")).respond_with({let phase=phase.clone();move|request:&Request|{
        let bearer=request.headers.get("authorization").unwrap().to_str().unwrap();
        if bearer=="Bearer token-B" {return ResponseTemplate::new(200).set_body_json(public("Owner B"));}
        assert_eq!(bearer,"Bearer token-A");
        match phase.load(Ordering::SeqCst) {0=>ResponseTemplate::new(200).set_body_json(public("Owner A")),1=>ResponseTemplate::new(200).set_body_json(json!({"iid":3,"project_id":42,"confidential":true,"title":"private changed parent"})),2=>ResponseTemplate::new(401).set_body_json(json!({"message":"private revoked-token diagnostic"})),_=>ResponseTemplate::new(200).set_body_json(public("Updated A"))}
    }}).mount(&server).await;
    let a = adapter(&server, "token-A");
    let b = adapter(&server, "token-B");
    let bot_a = owner(a.clone());
    let message = a.parse_message(&raw(9)).unwrap();
    let bound = bot_a.restore_message("gitlabAlias", &message).unwrap();
    let initial = bound.subject().await.unwrap();
    assert_eq!(initial.kind, "issue");
    assert_eq!(initial.id, "3");
    assert_eq!(initial.title, Some("Owner A".into()));
    assert_eq!(initial.author.unwrap().name, "alice");
    assert_eq!(initial.assignee.unwrap().id, "12");
    assert_eq!(initial.labels, Some(vec!["bug".into(), "triage".into()]));
    let wire = serde_json::to_value(&bound).unwrap();
    assert_eq!(wire, message.to_json());
    assert!(!wire.to_string().contains("Owner A"));
    let bot_b = owner(b.clone());
    assert!(
        bot_a
            .restore_message_with_adapter(b.clone(), &message)
            .is_err()
    );
    let rebound = bot_b
        .restore_message("gitlabAlias", &Message::from_json(wire).unwrap())
        .unwrap();
    assert_eq!(
        rebound.subject().await.unwrap().title,
        Some("Owner B".into())
    );
    phase.store(1, Ordering::SeqCst);
    assert!(bound.subject().await.is_none());
    phase.store(2, Ordering::SeqCst);
    assert!(bound.subject().await.is_none());
    phase.store(3, Ordering::SeqCst);
    assert_eq!(
        bound.subject().await.unwrap().title,
        Some("Updated A".into())
    );
    assert_eq!(
        rebound.subject().await.unwrap().title,
        Some("Owner B".into())
    );
    assert_eq!(server.received_requests().await.unwrap().len(), 6);
}
#[tokio::test]
async fn subject_lookup_checks_raw_note_and_thread_identity_before_provider_access() {
    let server = MockServer::start().await;
    let adapter = adapter(&server, "token-A");
    let bot = owner(adapter.clone());
    for mutate in [0, 1, 2, 3, 4, 5] {
        let mut message = adapter.parse_message(&raw(9)).unwrap();
        match mutate {
            0 => message.raw["noteableIid"] = json!(4),
            1 => message.raw["note"]["id"] = json!(10),
            2 => message.raw["note"]["internal"] = json!(true),
            3 => message.raw["note"]["confidential"] = json!(true),
            4 => message.raw["note"]["internal"] = json!("false"),
            _ => message.raw["note"]["confidential"] = json!("false"),
        }
        assert!(
            bot.restore_message("gitlabAlias", &message)
                .unwrap()
                .subject()
                .await
                .is_none()
        );
    }
    assert!(server.received_requests().await.unwrap().is_empty());
}
#[tokio::test]
async fn foreign_parent_identity_and_failures_never_return_a_subject() {
    for (status, body) in [
        (
            200,
            json!({"iid":99,"project_id":42,"confidential":false,"title":"foreign"}),
        ),
        (
            200,
            json!({"iid":3,"project_id":99,"confidential":false,"title":"foreign"}),
        ),
        (404, json!({"message":"missing"})),
        (500, json!({"message":"private failure"})),
        (
            200,
            json!({"iid":3,"project_id":42,"confidential":"false","title":"malformed visibility"}),
        ),
    ] {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .respond_with(ResponseTemplate::new(status).set_body_json(body))
            .mount(&server)
            .await;
        let adapter = adapter(&server, "token-A");
        let message = adapter.parse_message(&raw(9)).unwrap();
        assert!(
            owner(adapter)
                .restore_message("gitlabAlias", &message)
                .unwrap()
                .subject()
                .await
                .is_none()
        );
    }
}

#[tokio::test]
async fn merge_request_subject_maps_optional_fields_without_changing_legacy_subject_identity() {
    let server = MockServer::start().await;
    Mock::given(method("GET")).and(path("/api/v4/projects/42/merge_requests/3"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"iid":3,"project_id":42,"title":"Review","state":"merged","description":null,"web_url":"https://gitlab.example/mr/3","author":null,"assignees":[],"labels":[]})))
        .expect(2).mount(&server).await;
    let provider = adapter(&server, "token-A");
    let mut value = raw(9);
    value["noteableType"] = json!("merge_request");
    let message = provider.parse_message(&value).unwrap();
    let subject = owner(provider.clone())
        .restore_message("gitlabAlias", &message)
        .unwrap()
        .subject()
        .await
        .unwrap();
    assert_eq!(subject.kind, "merge_request");
    assert_eq!(subject.id, "3");
    assert_eq!(subject.status, Some("merged".into()));
    assert_eq!(subject.description, None);
    assert_eq!(subject.author, None);
    assert_eq!(subject.assignee, None);
    assert_eq!(subject.labels, Some(vec![]));
    assert_eq!(
        provider.fetch_subject(&message.thread_id).await.unwrap().id,
        "gitlab:42:mr:3"
    );
}

#[tokio::test]
async fn subject_body_rejects_advertised_oversize_before_json_decode() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(json!({"title":"x".repeat(1024 * 1024 + 1)})),
        )
        .mount(&server)
        .await;
    assert!(matches!(
        adapter(&server, "token-A")
            .fetch_subject("gitlab:42:issue:3")
            .await,
        Err(GitLabError::InvalidResponse)
    ));
}

#[tokio::test]
async fn subject_body_rejects_actual_chunked_oversize_before_json_decode() {
    use std::io::{Read, Write};
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let sender = std::thread::spawn(move || {
        let (mut socket, _) = listener.accept().unwrap();
        socket
            .set_read_timeout(Some(std::time::Duration::from_secs(5)))
            .unwrap();
        let mut request = [0; 4096];
        let received = socket.read(&mut request).unwrap();
        assert!(received > 0, "subject lookup sent no HTTP request");
        socket
            .write_all(
                b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n",
            )
            .unwrap();
        // Valid JSON without Content-Length. The old unbounded JSON reader accepts it.
        socket.write_all(b"A\r\n{\"title\":\"\r\n").unwrap();
        for _ in 0..17 {
            if socket
                .write_all(b"10000\r\n")
                .and_then(|_| socket.write_all(&vec![b'x'; 65536]))
                .and_then(|_| socket.write_all(b"\r\n"))
                .is_err()
            {
                return;
            }
        }
        let _ = socket.write_all(b"2\r\n\"}\r\n0\r\n\r\n");
    });
    let provider = GitLabAdapter::new(GitLabAdapterConfig {
        token: "token-A".into(),
        api_url: Some(format!("http://{address}/api/v4")),
        user_name: Some("helper".into()),
        bot_user_id: Some(7),
        verification: GitLabWebhookVerification::Secret("fixture".into()),
    })
    .unwrap();
    let result = provider.fetch_subject("gitlab:42:issue:3").await;
    assert!(matches!(result, Err(GitLabError::InvalidResponse)));
    assert_eq!(
        result.err().unwrap().to_string(),
        "GitLab response is invalid"
    );
    sender.join().unwrap();
}
