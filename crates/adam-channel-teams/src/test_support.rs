//! Local TLS termination for wiremock Connector fixtures. Production still validates HTTPS.

use std::ops::Deref;
use std::sync::{Arc, LazyLock};

use tokio::net::{TcpListener, TcpStream};
use tokio::task::{JoinHandle, JoinSet};
use tokio_rustls::TlsAcceptor;
use tokio_rustls::rustls::{ServerConfig, pki_types::PrivatePkcs8KeyDer};
use wiremock::MockServer;

// Connector fixtures must outlive the runtime whose client connection is being tested.
#[allow(clippy::disallowed_methods)]
static TLS_RUNTIME: LazyLock<tokio::runtime::Runtime> = LazyLock::new(|| {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap()
});

static CERTIFICATE: LazyLock<rcgen::CertifiedKey<rcgen::KeyPair>> =
    LazyLock::new(|| rcgen::generate_simple_self_signed(vec!["127.0.0.1".into()]).unwrap());

pub(crate) fn connector_certificate() -> reqwest::Certificate {
    reqwest::Certificate::from_der(CERTIFICATE.cert.der()).unwrap()
}

pub(crate) struct ConnectorServer {
    server: MockServer,
    uri: String,
    task: JoinHandle<()>,
}

impl ConnectorServer {
    pub(crate) async fn start() -> Self {
        let server = MockServer::builder().start().await;
        let destination = *server.address();
        let listener = TLS_RUNTIME
            .spawn(TcpListener::bind("127.0.0.1:0"))
            .await
            .unwrap()
            .unwrap();
        let uri = format!("https://{}", listener.local_addr().unwrap());
        let config = ServerConfig::builder_with_provider(Arc::new(
            tokio_rustls::rustls::crypto::ring::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(
            vec![CERTIFICATE.cert.der().clone()],
            PrivatePkcs8KeyDer::from(CERTIFICATE.signing_key.serialize_der()).into(),
        )
        .unwrap();
        let acceptor = TlsAcceptor::from(Arc::new(config));
        let task = TLS_RUNTIME.spawn(async move {
            let mut connections = JoinSet::new();
            loop {
                tokio::select! {
                    accepted = listener.accept() => {
                        let (stream, _) = accepted.unwrap();
                        let acceptor = acceptor.clone();
                        connections.spawn(async move {
                            let mut tls = acceptor.accept(stream).await.unwrap();
                            let mut upstream = TcpStream::connect(destination).await.unwrap();
                            let _ = tokio::io::copy_bidirectional(&mut tls, &mut upstream).await;
                        });
                    }
                    _ = connections.join_next(), if !connections.is_empty() => {}
                }
            }
        });
        Self { server, uri, task }
    }

    pub(crate) fn uri(&self) -> String {
        self.uri.clone()
    }
}

impl Deref for ConnectorServer {
    type Target = MockServer;

    fn deref(&self) -> &Self::Target {
        &self.server
    }
}

impl Drop for ConnectorServer {
    fn drop(&mut self) {
        self.task.abort();
    }
}
