//! Actual native Anthropic HTTP adapter through the harness and recovered session codec.
use super::*;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

pub(super) async fn receive_post(socket: &mut tokio::net::TcpStream) -> (String, JsonValue) {
    let mut bytes = Vec::new();
    let header_end = loop {
        let mut buffer = [0u8; 4096];
        let read = socket.read(&mut buffer).await.unwrap();
        assert!(read > 0);
        bytes.extend_from_slice(&buffer[..read]);
        if let Some(index) = bytes.windows(4).position(|part| part == b"\r\n\r\n") {
            break index + 4;
        }
        assert!(bytes.len() < 65536);
    };
    let headers = String::from_utf8(bytes[..header_end].to_vec()).unwrap();
    let len: usize = headers
        .lines()
        .find_map(|line| {
            line.split_once(':')
                .filter(|(name, _)| name.eq_ignore_ascii_case("content-length"))
                .map(|(_, value)| value.trim().parse().unwrap())
        })
        .unwrap();
    assert!(len < 1024 * 1024);
    while bytes.len() < header_end + len {
        let mut buffer = [0u8; 4096];
        let read = socket.read(&mut buffer).await.unwrap();
        assert!(read > 0);
        bytes.extend_from_slice(&buffer[..read]);
    }
    (
        headers,
        serde_json::from_slice(&bytes[header_end..header_end + len]).unwrap(),
    )
}

#[tokio::test]
async fn native_anthropic_signed_fallback_survives_harness_serialization_and_http_replay() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let mut posts = Vec::new();
        for index in 0..2 {
            let (mut socket, _) = listener.accept().await.unwrap();
            posts.push(receive_post(&mut socket).await);
            let mut frames = vec![
                json!({"type":"message_start","message":{"id":"m","model":"primary","usage":{"input_tokens":7,"output_tokens":0}}}),
            ];
            if index == 0 {
                for (i, text, sig) in [(0, "first", "sig-a"), (2, "second", "sig-b")] {
                    frames.extend([
                        json!({"type":"content_block_start","index":i,"content_block":{"type":"thinking","thinking":""}}),
                        json!({"type":"content_block_delta","index":i,"delta":{"type":"thinking_delta","thinking":text}}),
                        json!({"type":"content_block_delta","index":i,"delta":{"type":"signature_delta","signature":sig}}),
                        json!({"type":"content_block_stop","index":i}),
                    ]);
                    if i == 0 {
                        frames.extend([json!({"type":"content_block_start","index":1,"content_block":{"type":"fallback","from":{"model":"primary"},"to":{"model":"rescue"}}}),json!({"type":"content_block_stop","index":1})]);
                    }
                }
            }
            frames.extend([
                json!({"type":"content_block_start","index":3,"content_block":{"type":"text","text":""}}),
                json!({"type":"content_block_delta","index":3,"delta":{"type":"text_delta","text":"Done"}}),
                json!({"type":"content_block_stop","index":3}),
                json!({"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":3}}),
                json!({"type":"message_stop"})]);
            let body: String = frames
                .into_iter()
                .map(|frame| format!("data: {frame}\n\n"))
                .collect();
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            socket.write_all(response.as_bytes()).await.unwrap();
        }
        posts
    });
    let native: SharedModel = Arc::new(
        adam_model::providers::AnthropicModel::new("primary", "fixture").with_base_url(url),
    );
    let resolver: ResolveModelFn = Arc::new(move |_, _| {
        let model = native.clone();
        Box::pin(async move { Ok(model) })
    });
    let config = ToolLoopHarnessConfig::new(RunMode::Conversation, HarnessToolMap::new(), resolver);
    let harness = ToolLoopHarness::new(config);
    let first = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        harness.run_step(test_session(), Some(user_input("Start"))),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(first.session.compaction.last_known_input_tokens, Some(7));
    let serialized = serde_json::to_vec(&first.session).unwrap();
    let recovered: HarnessSession = serde_json::from_slice(&serialized).unwrap();
    tokio::time::timeout(
        std::time::Duration::from_secs(10),
        harness.run_step(recovered, Some(user_input("Continue"))),
    )
    .await
    .unwrap()
    .unwrap();
    let posts = server.await.unwrap();
    assert_eq!(posts.len(), 2);
    assert!(
        posts[1]
            .0
            .to_lowercase()
            .contains("anthropic-beta: server-side-fallback-2026-06-01")
    );
    let content = posts[1].1["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|message| message["role"] == "assistant")
        .unwrap()["content"]
        .as_array()
        .unwrap();
    assert_eq!(
        content,
        json!([
            {"type":"thinking","thinking":"first","signature":"sig-a"},
            {"type":"fallback","from":{"model":"primary"},"to":{"model":"rescue"}},
            {"type":"thinking","thinking":"second","signature":"sig-b"},
            {"type":"text","text":"Done","cache_control":{"type":"ephemeral"}}
        ])
        .as_array()
        .unwrap()
    );
}
