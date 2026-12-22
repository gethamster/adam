//! What a real OTLP receiver sees when hostile `OTEL_*` variables are set. One test in its own
//! binary, because it sets process environment variables and takes the global tracer provider.

use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::mpsc;
use std::time::Duration;

use adam_tracing::exporters::{otlp_http_proto_span_processor, redact_content_export_policy};
use adam_tracing::otel_declaration::{
    OtelIntegrationOptions, OtelOptions, ResourceAttributeValue, collect_otel_pipeline, otel,
    otel_integration,
};
use adam_tracing::otel_registration::register_otel_pipeline;
use opentelemetry::KeyValue;
use opentelemetry::trace::{Span, Tracer};

/// Accepts one OTLP request and returns its body.
fn receive_one(listener: &TcpListener) -> Vec<u8> {
    let (mut stream, _) = listener.accept().expect("accept");
    let mut request = Vec::new();
    let mut chunk = [0u8; 8192];
    loop {
        let read = stream.read(&mut chunk).expect("read");
        request.extend_from_slice(&chunk[..read]);
        let Some(end) = request.windows(4).position(|window| window == b"\r\n\r\n") else {
            assert!(read > 0, "connection closed before the headers ended");
            continue;
        };
        let headers = String::from_utf8_lossy(&request[..end]).to_ascii_lowercase();
        let length: usize = headers
            .lines()
            .find_map(|line| line.strip_prefix("content-length:"))
            .and_then(|value| value.trim().parse().ok())
            .expect("content-length");
        if request.len() >= end + 4 + length {
            stream
                .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\nconnection: close\r\n\r\n")
                .expect("respond");
            return request[end + 4..].to_vec();
        }
        assert!(read > 0, "connection closed before the body ended");
    }
}

/// The protobuf bytes of the `service.name` string attribute.
fn service_name_attribute(name: &str) -> Vec<u8> {
    let length = name.len() as u8;
    let mut bytes = b"\x0a\x0cservice.name\x12".to_vec();
    bytes.extend([length + 2, 0x0a, length]);
    bytes.extend(name.as_bytes());
    bytes
}

fn exported_body(service_name: Option<&str>) -> Vec<u8> {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let url = format!("http://{}/v1/traces", listener.local_addr().expect("addr"));
    let (sender, receiver) = mpsc::channel();
    std::thread::spawn(move || sender.send(receive_one(&listener)));

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("runtime");
    runtime.block_on(async {
        // The declaration stays alive across registration, as it does in the module cache.
        let resource = service_name
            .map(|name| {
                (
                    "service.name".into(),
                    ResourceAttributeValue::String(name.into()),
                )
            })
            .into_iter()
            .collect();
        let settings = otel(OtelOptions {
            resource,
            ..Default::default()
        });
        let destination = otel_integration(
            "receiver",
            OtelIntegrationOptions {
                export_policy: vec![redact_content_export_policy()],
                span_processors: vec![otlp_http_proto_span_processor(url, []).expect("processor")],
                ..Default::default()
            },
        );
        let exports = [settings, destination];
        let collected = collect_otel_pipeline(&exports).expect("pipeline");
        let registered = register_otel_pipeline(&collected.pipeline, "agent-name");
        let mut span = registered.tracer("test", "0").start("work");
        span.set_attribute(KeyValue::new("span.attribute", 1));
        span.end();
        registered.force_flush().await.expect("flush");
    });
    receiver
        .recv_timeout(Duration::from_secs(10))
        .expect("the receiver got a request")
}

#[test]
fn only_the_app_decides_what_a_receiver_sees() {
    for (key, value) in [
        ("OTEL_SERVICE_NAME", "from-variable"),
        (
            "OTEL_RESOURCE_ATTRIBUTES",
            "service.name=from-variable,leak=from-variable",
        ),
        ("OTEL_TRACES_SAMPLER", "always_off"),
        ("OTEL_SPAN_ATTRIBUTE_COUNT_LIMIT", "0"),
    ] {
        // SAFETY: the only test in this binary, before it starts any thread.
        unsafe { std::env::set_var(key, value) };
    }

    for (authored, expected) in [(None, "agent-name"), (Some("from-otel"), "from-otel")] {
        let body = exported_body(authored);
        let contains = |bytes: &[u8]| body.windows(bytes.len()).any(|window| window == bytes);
        let text = String::from_utf8_lossy(&body);
        assert!(
            contains(&service_name_attribute(expected)),
            "expected service.name {expected}, got {text}"
        );
        assert!(contains(b"span.attribute"), "span attribute lost: {text}");
        assert!(!contains(b"from-variable"), "a variable leaked: {text}");
    }
}
