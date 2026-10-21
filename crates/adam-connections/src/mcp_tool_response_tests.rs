use super::*;
use wiremock::{Mock, MockServer, ResponseTemplate, matchers::method};

async fn tool_response(status: u16, body: String) -> Result<StreamableHttpPostResponse, Error> {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(status).set_body_raw(body, "text/plain"))
        .mount(&server)
        .await;
    post_tool_message(&reqwest_mcp::Client::new(), server.uri().into(),
        serde_json::from_value(json!({"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"echo","arguments":{}}})).unwrap(),
        None, None, HashMap::new(), 1024).await
}

#[tokio::test]
async fn untrusted_error_body_is_never_reflected_to_the_model() {
    let error = tool_response(500, "private-input-reflected-by-server".into())
        .await
        .unwrap_err();
    assert!(!error.to_string().contains("private-input"));
    assert!(error.to_string().contains("500"));
}

#[tokio::test]
async fn oversized_error_body_is_rejected_with_no_reflected_content() {
    let error = tool_response(500, "private-data".repeat(MAX_TOOL_ERROR_RESPONSE_BYTES))
        .await
        .unwrap_err();
    assert!(error.to_string().contains("body size limit"));
    assert!(!error.to_string().contains("private-data"));
}

#[tokio::test]
async fn json_body_limit_stops_before_an_unterminated_stream_finishes() {
    use futures::stream;
    let prefix = stream::iter([
        Ok::<_, reqwest_mcp::Error>(Bytes::from_static(b"{\"content\":")),
        Ok(Bytes::from_static(b"[123456789")),
    ]);
    let never_read = stream::once(async {
        panic!("must reject before reading another unbounded chunk");
        #[allow(unreachable_code)]
        Ok(Bytes::new())
    });
    let error = collect_body_limited(prefix.chain(never_read), 12)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("body size limit"));
}

#[tokio::test]
async fn json_body_accepts_the_exact_limit() {
    let body = collect_body_limited(
        futures::stream::iter([Ok::<_, reqwest_mcp::Error>(Bytes::from_static(b"null"))]),
        4,
    )
    .await
    .unwrap();
    assert_eq!(body, b"null");
}
