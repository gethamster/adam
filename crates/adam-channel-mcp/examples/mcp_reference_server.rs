//! Loopback-only interoperability fixture for pinned, external MCP reference clients.
//! It requires an explicitly supplied synthetic test bearer and owns no production state.
use std::sync::Arc;

use adam_channel::http::{ChannelRequest, ChannelResponse, Outcome};
use adam_channel_mcp::{
    McpStreamableHttpServer, McpStreamableHttpServerOptions, create_mcp_streamable_http_server,
    define_mcp_tool,
};
use adam_protocol::SessionAuthContext;
use http::{HeaderName, HeaderValue, Method, StatusCode};
use rmcp::model::{CallToolResult, ContentBlock, Tool};
use serde_json::json;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

#[allow(
    clippy::disallowed_methods,
    reason = "Standalone fixture startup, not durable workflow execution"
)]
#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let bearer = format!("Bearer {}", std::env::var("ADAM_MCP_TEST_BEARER")?);
    let echo = define_mcp_tool(Tool::new("echo", "Returns the authenticated caller and arguments", Arc::new(json!({"type":"object","properties":{"value":{"type":"integer"}},"required":["value"],"additionalProperties":false}).as_object().unwrap().clone())), |arguments, context| async move {
        let principal = context.auth.as_ref().map(|auth| auth.principal_id.as_str());
        let mut result = CallToolResult::success(vec![ContentBlock::text("echo")]);
        result.structured_content = Some(json!({"value":arguments["value"],"principal":principal}));
        Ok(result)
    });
    let server = Arc::new(create_mcp_streamable_http_server(
        McpStreamableHttpServerOptions {
            name: "adam-reference-fixture".into(),
            version: env!("CARGO_PKG_VERSION").into(),
            instructions: None,
            tools: vec![echo],
            authenticate: Arc::new(move |request| {
                let accepted = request.header("authorization") == Some(bearer.as_str());
                Box::pin(async move {
                    if accepted {
                        Outcome::Value(Some(SessionAuthContext {
                            attributes: Default::default(),
                            authenticator: "synthetic-test-bearer".into(),
                            issuer: None,
                            principal_id: "interop-caller".into(),
                            principal_type: "user".into(),
                            subject: None,
                        }))
                    } else {
                        Outcome::Response(
                            ChannelResponse::new(StatusCode::UNAUTHORIZED)
                                .with_header("www-authenticate", "Bearer"),
                        )
                    }
                })
            }),
        },
    )?);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    println!("http://{address}/mcp");
    loop {
        let (stream, _) = listener.accept().await?;
        let server = server.clone();
        tokio::spawn(async move {
            if let Err(error) = exchange(stream, server).await {
                eprintln!("Fixture request failed: {error}");
            }
        });
    }
}

async fn exchange(
    mut stream: tokio::net::TcpStream,
    server: Arc<McpStreamableHttpServer>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let mut buffer = Vec::new();
    let head_end = loop {
        if let Some(end) = buffer.windows(4).position(|bytes| bytes == b"\r\n\r\n") {
            break end;
        }
        if buffer.len() > 16384 {
            return Err("Fixture request head too large".into());
        }
        let mut bytes = [0; 4096];
        let size = stream.read(&mut bytes).await?;
        if size == 0 {
            return Ok(());
        }
        buffer.extend_from_slice(&bytes[..size]);
    };
    let head = String::from_utf8(buffer[..head_end].to_vec())?;
    let mut lines = head.split("\r\n");
    let method = lines
        .next()
        .and_then(|line| line.split(' ').next())
        .ok_or("Missing method")?;
    let mut request = ChannelRequest::new(
        Method::from_bytes(method.as_bytes())?,
        url::Url::parse("http://127.0.0.1/mcp")?,
    );
    for line in lines {
        let (name, value) = line.split_once(':').ok_or("Invalid header")?;
        request.headers.insert(
            HeaderName::from_bytes(name.as_bytes())?,
            HeaderValue::from_str(value.trim())?,
        );
    }
    let length: usize = request.header("content-length").unwrap_or("0").parse()?;
    if length > adam_channel_mcp::MCP_REQUEST_BODY_MAX_BYTES {
        return Err("Fixture body too large".into());
    }
    while buffer.len() - head_end - 4 < length {
        let mut bytes = [0; 4096];
        let size = stream.read(&mut bytes).await?;
        if size == 0 {
            return Err("Incomplete request".into());
        }
        buffer.extend_from_slice(&bytes[..size]);
    }
    request.body = buffer[head_end + 4..head_end + 4 + length].to_vec().into();
    let response = server.handle(request).await;
    let status = response.status;
    let headers = response.headers.clone();
    let body = response.collect_body().await?;
    let mut head = format!(
        "HTTP/1.1 {} {}\r\ncontent-length: {}\r\nconnection: close\r\n",
        status.as_u16(),
        status.canonical_reason().unwrap_or(""),
        body.len()
    );
    for (name, value) in &headers {
        head.push_str(&format!("{}: {}\r\n", name, value.to_str()?));
    }
    head.push_str("\r\n");
    stream.write_all(head.as_bytes()).await?;
    stream.write_all(&body).await?;
    Ok(())
}
