//! Flushing the real batch processor from a runtime worker, as an agent step does.

#![allow(clippy::disallowed_methods)]

use std::net::TcpListener;
use std::sync::{Arc, mpsc};
use std::time::{Duration, Instant};

use adam_tracing::exporters::{OtlpSettings, otlp_integration};
use adam_tracing::otel_declaration::collect_otel_pipeline;
use adam_tracing::otel_registration::register_otel_pipeline;
use opentelemetry::trace::{Span, Tracer};
use opentelemetry_sdk::error::OTelSdkResult;
use otlp_receiver::{Request, receive_one};

mod otlp_receiver;

fn listen() -> (TcpListener, String) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let url = format!("http://{}/v1/traces", listener.local_addr().expect("addr"));
    (listener, url)
}

/// An endpoint that answers one request.
fn healthy() -> (mpsc::Receiver<Request>, String) {
    let (listener, url) = listen();
    let (sender, requests) = mpsc::channel();
    std::thread::spawn(move || sender.send(receive_one(&listener)));
    (requests, url)
}

/// Ends one span and flushes it inside `tokio::spawn`. Returns the result and how long it took.
fn flush_from_a_worker(urls: Vec<String>) -> (OTelSdkResult, Duration) {
    let (sender, flushed) = mpsc::channel();
    // Its own thread: a runtime with a blocked worker never shuts down.
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .expect("runtime");
        runtime.block_on(async {
            let exports: Vec<_> = urls
                .into_iter()
                .enumerate()
                .map(|(index, url)| {
                    otlp_integration(
                        format!("destination-{index}"),
                        OtlpSettings {
                            endpoint: Some(url),
                            ..Default::default()
                        },
                    )
                })
                .collect();
            let collected = collect_otel_pipeline(&exports).expect("pipeline");
            let registered = Arc::new(register_otel_pipeline(&collected.pipeline, "agent"));
            // Dropping the last provider also flushes; only the call below is under test.
            std::mem::forget(Arc::clone(&registered));
            // Let the batch task go idle, as it is between steps.
            tokio::time::sleep(Duration::from_millis(100)).await;
            let step = tokio::spawn(async move {
                registered.tracer("test", "0").start("work").end();
                let started = Instant::now();
                (registered.force_flush().await, started.elapsed())
            });
            let _ = sender.send(step.await.expect("step"));
        });
    });
    flushed
        .recv_timeout(Duration::from_secs(8))
        .expect("the flush returned")
}

#[test]
fn a_healthy_endpoint_has_the_spans_when_the_flush_returns() {
    let (requests, url) = healthy();
    flush_from_a_worker(vec![url]).0.expect("flushed");
    let request = requests.try_recv().expect("a request");
    assert!(request.headers.starts_with("POST /v1/traces "));
    assert!(request.body.windows(4).any(|bytes| bytes == b"work"));
}

#[test]
fn a_silent_endpoint_does_not_hold_the_step() {
    // Connections are accepted by the system, but nothing answers.
    let (_listener, url) = listen();
    let (result, elapsed) = flush_from_a_worker(vec![url]);
    result.expect_err("nothing was confirmed");
    assert!(elapsed < Duration::from_secs(5), "{elapsed:?}");
}

#[test]
fn a_dead_destination_does_not_keep_spans_from_the_others() {
    let (listener, dead) = listen();
    drop(listener);
    let (requests, url) = healthy();
    flush_from_a_worker(vec![dead, url])
        .0
        .expect_err("the dead destination is reported");
    requests.try_recv().expect("the healthy one has the spans");
}
