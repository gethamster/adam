#![allow(clippy::disallowed_methods)]

use std::net::IpAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use adam_definitions::BoxFuture;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

use super::*;

struct Dns {
    answers: Vec<IpAddr>,
    calls: AtomicUsize,
}
impl Dns {
    fn new(answers: &[&str]) -> Arc<Self> {
        Arc::new(Self {
            answers: answers
                .iter()
                .map(|address| address.parse().unwrap())
                .collect(),
            calls: AtomicUsize::new(0),
        })
    }
}
impl HostLookup for Dns {
    fn lookup<'a>(&'a self, _hostname: &'a str) -> BoxFuture<'a, std::io::Result<Vec<IpAddr>>> {
        let calls = self.calls.fetch_add(1, Ordering::SeqCst);
        let addresses = if calls == 0 {
            self.answers.clone()
        } else {
            vec!["169.254.169.254".parse().unwrap()]
        };
        Box::pin(async move { Ok(addresses) })
    }
}

async fn server(response: String) -> (String, tokio::task::JoinHandle<String>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let task = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut buffer = [0; 8192];
        let count = socket.read(&mut buffer).await.unwrap();
        // The client may close the socket as soon as it observes an excessive declaration.
        let _ = socket.write_all(response.as_bytes()).await;
        String::from_utf8_lossy(&buffer[..count]).into_owned()
    });
    (
        format!("http://callback.test:{port}/eve/v1/callback/secret-token?credential=private"),
        task,
    )
}

#[test]
fn only_actual_development_process_flags_allow_loopback() {
    for (entries, expected) in [
        (vec![], false),
        (vec![("ADAM_ENV", "development")], false),
        (vec![("VERCEL_ENV", "development")], false),
        (vec![("ADAM_DEV", "true")], false),
        (vec![("EVE_DEV", "1")], true),
        (vec![("ADAM_DEV", "1")], true),
        (vec![("VERCEL", "1"), ("VERCEL_ENV", "development")], true),
        (vec![("VERCEL", "1"), ("VERCEL_ENV", "production")], false),
    ] {
        assert_eq!(
            local_development_server(|name| entries
                .iter()
                .find(|(key, _)| *key == name)
                .map(|(_, value)| value.to_string())),
            expected,
            "{entries:?}"
        );
    }
    for host in ["localhost", "127.0.0.1", "[::1]", "[::ffff:7f00:1]"] {
        assert!(
            validate_url(&format!("http://{host}/secret"), false)
                .unwrap_err()
                .is_unsafe_destination()
        );
        assert!(validate_url(&format!("http://{host}/secret"), true).is_ok());
    }
    for host in [
        "10.0.0.1",
        "169.254.169.254",
        "192.168.0.1",
        "[fc00::1]",
        "[::ffff:a00:1]",
    ] {
        assert!(
            validate_url(&format!("http://{host}/secret"), true)
                .unwrap_err()
                .is_unsafe_destination()
        );
    }
    for url in ["ftp://public.test/secret", "file:///secret", "not a URL"] {
        let error = validate_url(url, true).unwrap_err();
        assert!(error.is_unsafe_destination());
        assert!(!error.to_string().contains("secret"));
    }
}

#[tokio::test]
async fn rejects_every_unsafe_dns_answer_before_connecting() {
    for (answers, allow_loopback) in [
        (vec!["8.8.8.8", "127.0.0.1"], false),
        (vec!["127.0.0.1", "169.254.169.254"], true),
        (vec!["8.8.8.8", "::ffff:10.0.0.1"], false),
    ] {
        let dns = Dns::new(&answers);
        let request =
            HttpRequest::post("http://callback.test:1/callback/secret-token").for_callback();
        let error = tokio::time::timeout(
            Duration::from_secs(2),
            send(request, allow_loopback, dns.clone()),
        )
        .await
        .unwrap()
        .unwrap_err();
        assert!(error.is_unsafe_destination(), "{answers:?}: {error}");
        assert!(!error.to_string().contains("callback.test"));
        assert!(!error.to_string().contains("secret-token"));
        assert_eq!(dns.calls.load(Ordering::SeqCst), 1);
    }
}

#[tokio::test]
async fn connects_using_the_one_validated_lookup_and_preserves_hostname() {
    let (url, server) =
        server("HTTP/1.1 202 Accepted\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok".into())
            .await;
    let dns = Dns::new(&["127.0.0.1"]);
    let response = send(
        HttpRequest::post(url)
            .for_callback()
            .with_json_body(&serde_json::json!({"kind":"session.completed"}))
            .unwrap(),
        true,
        dns.clone(),
    )
    .await
    .unwrap();
    assert_eq!(
        response,
        HttpResponse {
            status: 202,
            body: "ok".into()
        }
    );
    let received = server.await.unwrap();
    assert!(
        received
            .to_ascii_lowercase()
            .contains("host: callback.test:"),
        "{received}"
    );
    assert!(received.starts_with("POST /eve/v1/callback/secret-token?credential=private"));
    assert_eq!(
        dns.calls.load(Ordering::SeqCst),
        1,
        "no second lookup may rebind the socket"
    );
}

#[tokio::test]
async fn caps_declared_and_streamed_responses_and_accepts_exact_limit() {
    for (response, oversized) in [
        (
            "HTTP/1.1 200 OK\r\nContent-Encoding: gzip\r\nContent-Length: 65537\r\nConnection: close\r\n\r\n".into(),
            true,
        ),
        (
            "HTTP/1.1 200 OK\r\nContent-Length: 65537\r\nConnection: close\r\n\r\n".into(),
            true,
        ),
        (
            format!(
                "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n10001\r\n{}\r\n0\r\n\r\n",
                "x".repeat(MAX_CALLBACK_RESPONSE_BYTES + 1)
            ),
            true,
        ),
        (
            format!(
                "HTTP/1.1 200 OK\r\nContent-Length: 65536\r\nConnection: close\r\n\r\n{}",
                "x".repeat(MAX_CALLBACK_RESPONSE_BYTES)
            ),
            false,
        ),
    ] {
        let (url, task) = server(response).await;
        let result = send(
            HttpRequest::post(url).for_callback(),
            true,
            Dns::new(&["127.0.0.1"]),
        )
        .await;
        if oversized {
            let error = result.unwrap_err().to_string();
            assert_eq!(error, "Response too large (exceeds 65536 bytes).");
        } else {
            assert_eq!(result.unwrap().body.len(), MAX_CALLBACK_RESPONSE_BYTES);
        }
        task.await.unwrap();
    }
}

#[tokio::test]
async fn transport_errors_do_not_disclose_the_callback_capability() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    drop(listener);
    let error = send(
        HttpRequest::post(format!(
            "http://callback.test:{port}/secret-token?private=credential"
        ))
        .for_callback(),
        true,
        Dns::new(&["127.0.0.1"]),
    )
    .await
    .unwrap_err();
    assert!(!error.is_unsafe_destination());
    for secret in ["callback.test", "secret-token", "credential"] {
        assert!(!error.to_string().contains(secret), "{error}");
    }
}
