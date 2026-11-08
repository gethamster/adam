//! Host-selected Chat Completions transport applies to streaming and JSON requests.
use adam_model::{LanguageModel, ModelRequest, providers::OpenAiChatModel};
use adam_protocol::ModelMessage;
use reqwest::{Client, header, redirect::Policy};
use wiremock::{Mock, MockServer, ResponseTemplate, matchers::method};

#[tokio::test]
async fn supplied_client_preserves_host_headers_and_redirect_policy() {
    let origin = MockServer::start().await;
    let foreign = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(
            ResponseTemplate::new(307)
                .insert_header("location", format!("{}/other", foreign.uri())),
        )
        .mount(&origin)
        .await;
    let mut headers = header::HeaderMap::new();
    headers.insert(
        "x-host-transport",
        header::HeaderValue::from_static("fixture"),
    );
    let client = Client::builder()
        .default_headers(headers)
        .redirect(Policy::none())
        .build()
        .unwrap();
    let model = OpenAiChatModel::new("model", "fixture-secret")
        .with_base_url(origin.uri())
        .with_http_client(client);
    for streaming in [true, false] {
        let request = ModelRequest::new(vec![ModelMessage::user_text("private message")]);
        let error = if streaming {
            model.stream(request).await.err()
        } else {
            model.generate_nonstream(request).await.err()
        };
        assert_eq!(error.and_then(|error| error.status_code()), Some(307));
    }
    let requests = origin.received_requests().await.unwrap();
    assert_eq!(requests.len(), 2);
    for request in requests {
        assert_eq!(request.headers["x-host-transport"], "fixture");
        assert_eq!(request.headers["authorization"], "Bearer fixture-secret");
    }
    assert!(foreign.received_requests().await.unwrap().is_empty());
}
