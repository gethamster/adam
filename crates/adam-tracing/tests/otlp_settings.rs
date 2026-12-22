//! What a real OTLP receiver sees when hostile `OTEL_*` variables are set: only the app configures
//! its telemetry. One test in its own binary, because it sets process environment variables and
//! takes the global tracer provider.

use std::io::{ErrorKind, Read, Write};
use std::net::TcpListener;
use std::sync::mpsc;
use std::time::Duration;

use adam_definitions::Export;
use adam_tracing::exporters::{OtlpSettings, otlp_http_proto_span_processor, otlp_integration};
use adam_tracing::otel_declaration::{
    OtelIntegrationOptions, OtelOptions, ResourceAttributeValue, collect_otel_pipeline, otel,
    otel_integration,
};
use adam_tracing::otel_registration::register_otel_pipeline;
use opentelemetry::KeyValue;
use opentelemetry::trace::{Span, Tracer};

struct Request {
    headers: String,
    body: Vec<u8>,
}

impl Request {
    fn contains(&self, bytes: &[u8]) -> bool {
        self.body.windows(bytes.len()).any(|window| window == bytes)
    }

    fn assert_service_name(&self, name: &str) {
        // The protobuf bytes of the `service.name` string attribute.
        let length = name.len() as u8;
        let mut attribute = b"\x0a\x0cservice.name\x12".to_vec();
        attribute.extend([length + 2, 0x0a, length]);
        attribute.extend(name.as_bytes());
        assert!(
            self.contains(&attribute),
            "expected service.name {name}, got {}",
            String::from_utf8_lossy(&self.body)
        );
    }
}

/// Accepts one OTLP request.
fn receive_one(listener: &TcpListener) -> Request {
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
        let headers = String::from_utf8_lossy(&request[..end]).into_owned();
        let length: usize = headers
            .lines()
            .find_map(|line| {
                line.split_once(':')
                    .filter(|(name, _)| name.eq_ignore_ascii_case("content-length"))
            })
            .and_then(|(_, value)| value.trim().parse().ok())
            .expect("content-length");
        if request.len() >= end + 4 + length {
            stream
                .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\nconnection: close\r\n\r\n")
                .expect("respond");
            return Request {
                headers,
                body: request[end + 4..].to_vec(),
            };
        }
        assert!(read > 0, "connection closed before the body ended");
    }
}

/// Records one span with these declarations and exports it.
fn export_one_span(declare: impl FnOnce() -> Vec<Export>) {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("runtime");
    runtime.block_on(async {
        // The declarations stay alive across registration, as they do in the module cache.
        let exports = declare();
        let collected = collect_otel_pipeline(&exports).expect("pipeline");
        let registered = register_otel_pipeline(&collected.pipeline, "agent-name");
        let mut span = registered.tracer("test", "0").start("work");
        span.set_attribute(KeyValue::new("span.attribute", 1));
        span.set_attribute(KeyValue::new("gen_ai.tool.call.arguments", "private-input"));
        span.end();
        registered.force_flush().await.expect("flush");
    });
}

fn received(declare: impl FnOnce(String) -> Vec<Export>) -> Request {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let url = format!("http://{}/v1/traces", listener.local_addr().expect("addr"));
    let (sender, receiver) = mpsc::channel();
    std::thread::spawn(move || sender.send(receive_one(&listener)));
    export_one_span(|| declare(url));
    receiver
        .recv_timeout(Duration::from_secs(10))
        .expect("the receiver got a request")
}

fn settings(url: &str, service_name: Option<&str>) -> OtlpSettings {
    OtlpSettings {
        service_name: service_name.map(Into::into),
        endpoint: Some(url.into()),
        headers: vec![("authorization".into(), "Bearer app%2Btoken".into())],
    }
}

fn named_by_otel() -> Export {
    otel(OtelOptions {
        resource: [(
            "service.name".to_string(),
            ResourceAttributeValue::String("from-otel".into()),
        )]
        .into(),
        ..Default::default()
    })
}

#[test]
fn only_the_app_decides_what_is_exported_and_where() {
    let trap = TcpListener::bind("127.0.0.1:0").expect("bind");
    trap.set_nonblocking(true).expect("nonblocking");
    let trap_url = format!("http://{}", trap.local_addr().expect("addr"));
    for (key, value) in [
        ("OTEL_EXPORTER_OTLP_ENDPOINT", trap_url.as_str()),
        (
            "OTEL_EXPORTER_OTLP_HEADERS",
            "authorization=Bearer variable,x-leak=variable,content-type=text/plain",
        ),
        ("OTEL_EXPORTER_OTLP_COMPRESSION", "gzip"),
        ("OTEL_SERVICE_NAME", "from-variable"),
        (
            "OTEL_RESOURCE_ATTRIBUTES",
            "service.name=from-variable,leak=from-variable",
        ),
        ("OTEL_TRACES_SAMPLER", "always_off"),
        ("OTEL_SPAN_ATTRIBUTE_COUNT_LIMIT", "0"),
        ("OTEL_BSP_MAX_QUEUE_SIZE", "0"),
    ] {
        // SAFETY: the only test in this binary, before it starts any thread.
        unsafe { std::env::set_var(key, value) };
    }

    // The name is the app's own, then the one in `otel()`, then the agent name.
    let requests = [
        received(|url| {
            vec![
                named_by_otel(),
                otlp_integration("otlp", settings(&url, Some("from-app"))),
            ]
        }),
        received(|url| {
            vec![
                named_by_otel(),
                otlp_integration("otlp", settings(&url, Some(" "))),
            ]
        }),
        received(|url| vec![otlp_integration("otlp", settings(&url, None))]),
    ];
    for (request, name) in requests.iter().zip(["from-app", "from-otel", "agent-name"]) {
        request.assert_service_name(name);
        let headers = request.headers.to_ascii_lowercase();
        assert!(headers.starts_with("post /v1/traces "), "{headers}");
        assert!(headers.contains("content-type: application/x-protobuf"));
        assert!(!headers.contains("content-encoding"), "{headers}");
        assert!(!headers.contains("variable") && !headers.contains("x-leak"));
        assert!(
            request.headers.contains("Bearer app%2Btoken"),
            "the token was changed: {}",
            request.headers
        );
        assert!(request.contains(b"span.attribute"));
        assert!(!request.contains(b"private-input"), "content was exported");
        assert!(!request.contains(b"from-variable"), "a variable leaked");
    }

    // Without a usable endpoint nothing is declared, although a variable names one.
    for endpoint in [None, Some(""), Some(" "), Some("localhost:4318")] {
        let export = otlp_integration(
            "otlp",
            OtlpSettings {
                endpoint: endpoint.map(Into::into),
                ..Default::default()
            },
        );
        assert!(
            !collect_otel_pipeline(&[export])
                .expect("collected")
                .declared,
            "{endpoint:?} declared a destination"
        );
    }
    // Registry files already in apps pass an unset vendor variable as an empty URL.
    export_one_span(|| {
        vec![otel_integration(
            "vendor",
            OtelIntegrationOptions {
                span_processors: vec![
                    otlp_http_proto_span_processor("", [("api-key".into(), "vendor-key".into())])
                        .expect("an empty endpoint still starts"),
                ],
                ..Default::default()
            },
        )]
    });
    assert_eq!(
        trap.accept().expect_err("nothing was sent").kind(),
        ErrorKind::WouldBlock
    );
}
