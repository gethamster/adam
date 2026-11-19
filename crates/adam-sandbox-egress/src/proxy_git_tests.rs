//! Local Git smart-HTTP qualification through the actual TLS credential proxy.
//! Docker isolation, the fixed GitHub URL and private checkout/CAS have separate fixtures.

use std::collections::BTreeMap;
use std::convert::Infallible;
#[cfg(unix)]
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::process::{Output, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use adam_definitions::sandbox::{
    DomainRule, HeaderTransform, SandboxCredentialOverlay, SandboxNetworkHeaderMatch,
    SandboxNetworkMatch, SandboxNetworkMatcher,
};
use base64::Engine as _;
use bytes::Bytes;
use http_body_util::{BodyExt, Full, Limited};
use hyper::{Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpListener;
use tokio::process::Command;
use tokio::task::JoinSet;

use super::{EgressProxy, EgressProxyOptions, SandboxNetworkPolicy};
use crate::ca::CertificateAuthority;
use crate::cert_resolver::DynamicCertResolver;

const GIT: &str = "/usr/bin/git";
const OWNER: &str = "native-git-http-fixture";
const LEASE: &str = "native-ephemeral-generation";
const PLACEHOLDER: &str = "synthetic-native-placeholder";
const SECRET: &str = "synthetic-native-server-secret";
const CONTENT: &str = "Fetched through real Git smart-HTTP and the credential proxy.\n";
const MAX_HTTP_BODY: usize = 4 * 1024 * 1024;

struct Git {
    home: PathBuf,
    exec: PathBuf,
}

impl Git {
    async fn required(root: &Path) -> Self {
        let home = root.join("home");
        std::fs::create_dir(&home).unwrap();
        trusted_executable(Path::new(GIT));
        let initial = Self {
            home,
            exec: PathBuf::new(),
        };
        let output = initial.run(None, ["--exec-path"]).await;
        assert!(output.status.success(), "required local Git must execute");
        let exec = PathBuf::from(String::from_utf8(output.stdout).unwrap().trim());
        assert!(
            exec.is_absolute(),
            "required Git helper path must be absolute"
        );
        trusted_executable(&exec.join("git-http-backend"));
        trusted_executable(&exec.join("git-remote-https"));
        Self {
            home: initial.home,
            exec,
        }
    }

    fn command(&self, executable: &Path) -> Command {
        let mut command = Command::new(executable);
        command
            .env_clear()
            .env("PATH", "/usr/bin:/bin")
            .env("HOME", &self.home)
            .env("XDG_CONFIG_HOME", &self.home)
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env("GIT_CONFIG_SYSTEM", "/dev/null")
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .env("GIT_TERMINAL_PROMPT", "0")
            .env("GIT_ASKPASS", "/usr/bin/false")
            .env("SSH_ASKPASS", "/usr/bin/false")
            .env("GIT_TRACE", "0")
            .env("GIT_TRACE_PACKET", "0")
            .env("GIT_TRACE_CURL", "0")
            .env("GIT_CURL_VERBOSE", "0")
            .env("GIT_AUTHOR_NAME", "Native fixture")
            .env("GIT_AUTHOR_EMAIL", "fixture@example.invalid")
            .env("GIT_COMMITTER_NAME", "Native fixture")
            .env("GIT_COMMITTER_EMAIL", "fixture@example.invalid")
            .kill_on_drop(true);
        if !self.exec.as_os_str().is_empty() {
            command.env("GIT_EXEC_PATH", &self.exec);
        }
        command
    }

    async fn run<I, S>(&self, directory: Option<&Path>, args: I) -> Output
    where
        I: IntoIterator<Item = S>,
        S: AsRef<std::ffi::OsStr>,
    {
        let mut command = self.command(Path::new(GIT));
        command.args(args);
        if let Some(directory) = directory {
            command.current_dir(directory);
        }
        let output = tokio::time::timeout(Duration::from_secs(20), command.output())
            .await
            .expect("native Git command deadline")
            .expect("required local Git is unavailable");
        for private in [PLACEHOLDER, SECRET, &basic(PLACEHOLDER), &basic(SECRET)] {
            assert!(!String::from_utf8_lossy(&output.stdout).contains(private));
            assert!(!String::from_utf8_lossy(&output.stderr).contains(private));
        }
        output
    }

    async fn successful<I, S>(&self, directory: Option<&Path>, args: I) -> Output
    where
        I: IntoIterator<Item = S>,
        S: AsRef<std::ffi::OsStr>,
    {
        let output = self.run(directory, args).await;
        assert!(output.status.success(), "trusted native Git command failed");
        output
    }
}

#[cfg(unix)]
fn trusted_executable(path: &Path) {
    let actual = std::fs::canonicalize(path).expect("required trusted Git executable is absent");
    for ancestor in actual.ancestors() {
        let info = std::fs::metadata(ancestor).unwrap();
        assert_eq!(
            info.uid(),
            0,
            "native Git executable must have a trusted host owner"
        );
        assert_eq!(
            info.mode() & 0o022,
            0,
            "native Git executable ancestry must not be writable by other users"
        );
    }
    let info = std::fs::metadata(actual).unwrap();
    assert!(
        info.is_file() && info.mode() & 0o111 != 0,
        "required Git helper must be executable"
    );
}

#[cfg(not(unix))]
fn trusted_executable(_path: &Path) {
    panic!("native Git qualification requires a Unix host with trusted Git executables");
}

fn basic(value: &str) -> String {
    format!(
        "Basic {}",
        base64::engine::general_purpose::STANDARD.encode(format!("x-access-token:{value}"))
    )
}

fn overlay() -> SandboxCredentialOverlay {
    SandboxCredentialOverlay {
        owner: OWNER.into(),
        lease_id: LEASE.into(),
        rules: BTreeMap::from([(
            "localhost".into(),
            vec![DomainRule {
                match_: Some(SandboxNetworkMatch {
                    headers: Some(vec![SandboxNetworkHeaderMatch {
                        key: Some(SandboxNetworkMatcher::Exact("authorization".into())),
                        value: Some(SandboxNetworkMatcher::Exact(basic(PLACEHOLDER))),
                    }]),
                }),
                transform: Some(vec![HeaderTransform {
                    headers: BTreeMap::from([("authorization".into(), basic(SECRET))]),
                }]),
            }],
        )]),
    }
}

#[derive(Default)]
struct Observed {
    authenticated_advertisements: AtomicUsize,
    authenticated_packs: AtomicUsize,
    denied: AtomicUsize,
    leaked_proxy_auth: AtomicBool,
}

struct Server {
    port: u16,
    tasks: Vec<tokio::task::JoinHandle<()>>,
    observed: Arc<Observed>,
}

impl Server {
    async fn start(git: Arc<Git>, repositories: PathBuf, ca: Arc<CertificateAuthority>) -> Self {
        let ipv4 = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = ipv4.local_addr().unwrap().port();
        let ipv6 = TcpListener::bind(("::1", port)).await.ok();
        let tls = Arc::new(
            rustls::ServerConfig::builder()
                .with_no_client_auth()
                .with_cert_resolver(Arc::new(DynamicCertResolver::new(ca))),
        );
        let observed = Arc::new(Observed::default());
        let mut tasks = Vec::new();
        for listener in std::iter::once(ipv4).chain(ipv6) {
            let (git, repositories, tls, observed) = (
                git.clone(),
                repositories.clone(),
                tls.clone(),
                observed.clone(),
            );
            tasks.push(tokio::spawn(async move {
                let mut connections=JoinSet::new();
                loop {
                    tokio::select! {
                        accepted=listener.accept() => {
                            let (stream,_)=accepted.unwrap();
                            let (git,repositories,tls,observed)=(git.clone(),repositories.clone(),tls.clone(),observed.clone());
                            connections.spawn(async move {
                                let Ok(stream)=tokio_rustls::TlsAcceptor::from(tls).accept(stream).await else {return;};
                                let service=hyper::service::service_fn(move |request| {
                                    let (git,repositories,observed)=(git.clone(),repositories.clone(),observed.clone());
                                    async move {Ok::<_,Infallible>(serve(request,&git,&repositories,&observed).await)}
                                });
                                let _=hyper::server::conn::http1::Builder::new().serve_connection(TokioIo::new(stream),service).await;
                            });
                        }
                        finished=connections.join_next(),if !connections.is_empty() => { finished.unwrap().unwrap(); }
                    }
                }
            }));
        }
        Self {
            port,
            tasks,
            observed,
        }
    }

    async fn close(mut self) {
        for task in &self.tasks {
            task.abort();
        }
        for task in self.tasks.drain(..) {
            let _ = task.await;
        }
    }
}
impl Drop for Server {
    fn drop(&mut self) {
        for task in &self.tasks {
            task.abort();
        }
    }
}

async fn serve(
    request: Request<hyper::body::Incoming>,
    git: &Git,
    repositories: &Path,
    observed: &Observed,
) -> Response<Full<Bytes>> {
    if request.headers().contains_key("proxy-authorization") {
        observed.leaked_proxy_auth.store(true, Ordering::SeqCst);
    }
    if request
        .headers()
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        != Some(basic(SECRET).as_str())
    {
        observed.denied.fetch_add(1, Ordering::SeqCst);
        return Response::builder()
            .status(StatusCode::UNAUTHORIZED)
            .header("www-authenticate", "Basic realm=\"native-git-fixture\"")
            .body(Full::new(Bytes::new()))
            .unwrap();
    }
    let advertisement = request.method() == hyper::Method::GET
        && request.uri().path() == "/fixture.git/info/refs"
        && request.uri().query() == Some("service=git-upload-pack");
    let pack = request.method() == hyper::Method::POST
        && request.uri().path() == "/fixture.git/git-upload-pack";
    if !advertisement && !pack {
        return response(StatusCode::FORBIDDEN, Bytes::new());
    }
    let (parts, body) = request.into_parts();
    let Ok(body) = Limited::new(body, MAX_HTTP_BODY).collect().await else {
        return response(StatusCode::BAD_REQUEST, Bytes::new());
    };
    let body = body.to_bytes();
    let mut command = git.command(&git.exec.join("git-http-backend"));
    command
        .env("GIT_PROJECT_ROOT", repositories)
        .env("GIT_HTTP_EXPORT_ALL", "1")
        .env("REQUEST_METHOD", parts.method.as_str())
        .env("PATH_INFO", parts.uri.path())
        .env("QUERY_STRING", parts.uri.query().unwrap_or_default())
        .env("REMOTE_USER", "synthetic-fixture")
        .env("REMOTE_ADDR", "127.0.0.1")
        .env("SERVER_NAME", "localhost")
        .env("SERVER_PROTOCOL", "HTTP/1.1")
        .env("GATEWAY_INTERFACE", "CGI/1.1")
        .env("CONTENT_LENGTH", body.len().to_string())
        .env(
            "CONTENT_TYPE",
            parts
                .headers
                .get("content-type")
                .and_then(|v| v.to_str().ok())
                .unwrap_or_default(),
        )
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut child = command
        .spawn()
        .expect("required git http-backend must spawn");
    child.stdin.take().unwrap().write_all(&body).await.unwrap();
    let output = tokio::time::timeout(Duration::from_secs(20), child.wait_with_output())
        .await
        .expect("Git HTTP backend deadline")
        .unwrap();
    assert!(output.status.success(), "standard Git HTTP backend failed");
    assert!(
        output.stdout.len() <= MAX_HTTP_BODY,
        "synthetic pack exceeded fixture bound"
    );
    let split = output
        .stdout
        .windows(4)
        .position(|v| v == b"\r\n\r\n")
        .expect("CGI response headers");
    let headers = std::str::from_utf8(&output.stdout[..split]).unwrap();
    let mut result = Response::builder();
    for line in headers.lines() {
        let (key, value) = line.split_once(':').expect("CGI response header");
        if key.eq_ignore_ascii_case("status") {
            result = result.status(
                value
                    .split_whitespace()
                    .next()
                    .unwrap()
                    .parse::<u16>()
                    .unwrap(),
            );
        } else {
            result = result.header(key, value.trim());
        }
    }
    if advertisement {
        observed
            .authenticated_advertisements
            .fetch_add(1, Ordering::SeqCst);
    }
    if pack {
        observed.authenticated_packs.fetch_add(1, Ordering::SeqCst);
    }
    result
        .body(Full::new(Bytes::copy_from_slice(
            &output.stdout[split + 4..],
        )))
        .unwrap()
}

fn response(status: StatusCode, body: Bytes) -> Response<Full<Bytes>> {
    Response::builder()
        .status(status)
        .body(Full::new(body))
        .unwrap()
}

async fn fetch(
    git: &Git,
    root: &Path,
    label: &str,
    url: &str,
    proxy: &str,
    ca: &Path,
    authorization: Option<&str>,
) -> (Output, PathBuf) {
    let client = root.join(label);
    std::fs::create_dir(&client).unwrap();
    git.successful(
        Some(&client),
        [
            "init",
            "--quiet",
            "--bare",
            "--object-format=sha1",
            "--template=",
        ],
    )
    .await;
    let mut args = transport_arguments(proxy, ca, authorization);
    args.extend([
        "fetch".into(),
        "--no-tags".into(),
        "--no-recurse-submodules".into(),
        "--depth=1".into(),
        "--".into(),
        url.into(),
        "HEAD".into(),
    ]);
    (git.run(Some(&client), args).await, client)
}

fn transport_arguments(proxy: &str, ca: &Path, authorization: Option<&str>) -> Vec<String> {
    let mut args = vec![
        "-c".into(),
        "protocol.version=0".into(),
        "-c".into(),
        "credential.helper=".into(),
        "-c".into(),
        "core.hooksPath=/dev/null".into(),
        "-c".into(),
        "http.sslVerify=true".into(),
        "-c".into(),
        format!("http.sslCAInfo={}", ca.display()),
        "-c".into(),
        format!("http.proxy={proxy}"),
    ];
    if let Some(value) = authorization {
        args.extend([
            "-c".into(),
            format!("http.extraHeader=Authorization: {value}"),
        ]);
    }
    args
}

async fn remote_refs(
    git: &Git,
    root: &Path,
    url: &str,
    proxy: &str,
    ca: &Path,
    authorization: Option<&str>,
) -> Output {
    let mut args = transport_arguments(proxy, ca, authorization);
    args.extend([
        "ls-remote".into(),
        "--heads".into(),
        "--refs".into(),
        url.into(),
    ]);
    git.run(Some(root), args).await
}

/// Explicit native qualification. Missing local Git/helpers fails before creating a server;
/// the ordinary unit suite leaves this local-tool dependency visibly ignored.
#[tokio::test]
#[ignore = "requires Unix trusted /usr/bin/git with git-http-backend and git-remote-https"]
async fn real_smart_http_pack_fetch_requires_matched_basic_and_revocation_denies_later_fetch() {
    crate::ensure_crypto_provider();
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path();
    let git = Arc::new(Git::required(root).await);
    let work = root.join("seed");
    std::fs::create_dir(&work).unwrap();
    git.successful(
        Some(&work),
        ["init", "--quiet", "--object-format=sha1", "--template="],
    )
    .await;
    std::fs::write(work.join("README"), CONTENT).unwrap();
    git.successful(Some(&work), ["add", "--", "README"]).await;
    git.successful(
        Some(&work),
        [
            "-c",
            "core.hooksPath=/dev/null",
            "-c",
            "commit.gpgsign=false",
            "commit",
            "--quiet",
            "-m",
            "fixture",
        ],
    )
    .await;
    let expected = git
        .successful(Some(&work), ["rev-parse", "HEAD"])
        .await
        .stdout;
    let repositories = root.join("repositories");
    std::fs::create_dir(&repositories).unwrap();
    git.successful(
        None,
        [
            "clone".as_ref(),
            "--quiet".as_ref(),
            "--bare".as_ref(),
            "--no-hardlinks".as_ref(),
            work.as_os_str(),
            repositories.join("fixture.git").as_os_str(),
        ],
    )
    .await;
    let upstream_ca = Arc::new(CertificateAuthority::generate().unwrap());
    let server = Server::start(git.clone(), repositories, upstream_ca.clone()).await;
    let proxy_ca = Arc::new(CertificateAuthority::generate().unwrap());
    let ca = root.join("proxy-ca.pem");
    std::fs::write(&ca, proxy_ca.ca_cert_pem()).unwrap();
    let proxy_password = crate::random_token().unwrap();
    let proxy = EgressProxy::spawn_with_options(
        "127.0.0.1:0".parse().unwrap(),
        SandboxNetworkPolicy::Allow {
            allow: BTreeMap::from([("localhost".into(), vec![])]),
        },
        proxy_ca,
        None,
        Some(upstream_ca.ca_cert_pem()),
        EgressProxyOptions {
            proxy_password: Some(proxy_password.clone()),
            credential_ports: vec![server.port],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    proxy.install_credential_overlay(overlay()).unwrap();
    let proxy_url = format!("http://adam:{proxy_password}@{}", proxy.local_addr());
    let url = format!("https://localhost:{}/fixture.git", server.port);
    let denied_before = server.observed.denied.load(Ordering::SeqCst);
    for authorization in [None, Some(basic("wrong-placeholder"))].iter() {
        let result = remote_refs(&git, root, &url, &proxy_url, &ca, authorization.as_deref()).await;
        assert!(!result.status.success());
    }
    let advertised =
        remote_refs(&git, root, &url, &proxy_url, &ca, Some(&basic(PLACEHOLDER))).await;
    assert!(
        advertised.status.success(),
        "matching synthetic Basic must permit actual ref advertisement"
    );
    let advertised = String::from_utf8(advertised.stdout).unwrap();
    assert!(advertised.lines().any(|line| {
        line.split_once('\t').is_some_and(|(oid, name)| {
            format!("{oid}\n").as_bytes() == expected.as_slice() && name.starts_with("refs/heads/")
        })
    }));
    assert_eq!(
        server.observed.authenticated_packs.load(Ordering::SeqCst),
        0,
        "ref inspection must not request a pack"
    );
    assert!(server.observed.denied.load(Ordering::SeqCst) >= denied_before + 2);
    let (missing, _) = fetch(&git, root, "missing", &url, &proxy_url, &ca, None).await;
    assert!(!missing.status.success());
    let (wrong, _) = fetch(
        &git,
        root,
        "wrong",
        &url,
        &proxy_url,
        &ca,
        Some(&basic("wrong-placeholder")),
    )
    .await;
    assert!(!wrong.status.success());
    assert_eq!(
        server.observed.authenticated_packs.load(Ordering::SeqCst),
        0
    );
    let (accepted, client) = fetch(
        &git,
        root,
        "accepted",
        &url,
        &proxy_url,
        &ca,
        Some(&basic(PLACEHOLDER)),
    )
    .await;
    assert!(
        accepted.status.success(),
        "matched synthetic credential must permit real Git smart-HTTP fetch"
    );
    assert_eq!(
        git.successful(Some(&client), ["rev-parse", "FETCH_HEAD"])
            .await
            .stdout,
        expected
    );
    assert_eq!(
        git.successful(Some(&client), ["show", "FETCH_HEAD:README"])
            .await
            .stdout,
        CONTENT.as_bytes()
    );
    let packs = server.observed.authenticated_packs.load(Ordering::SeqCst);
    assert!(packs > 0);
    assert!(
        server
            .observed
            .authenticated_advertisements
            .load(Ordering::SeqCst)
            > 0
    );
    let base = serde_json::to_string(&proxy.current_base_policy()).unwrap();
    for private in [PLACEHOLDER, SECRET, &basic(PLACEHOLDER), &basic(SECRET)] {
        assert!(!base.contains(private));
    }
    proxy.remove_credential_overlay(OWNER, LEASE);
    assert!(!proxy.has_credential_overlays());
    let advertisements = server
        .observed
        .authenticated_advertisements
        .load(Ordering::SeqCst);
    let revoked_refs =
        remote_refs(&git, root, &url, &proxy_url, &ca, Some(&basic(PLACEHOLDER))).await;
    assert!(!revoked_refs.status.success());
    assert_eq!(
        server
            .observed
            .authenticated_advertisements
            .load(Ordering::SeqCst),
        advertisements
    );
    let (revoked, _) = fetch(
        &git,
        root,
        "revoked",
        &url,
        &proxy_url,
        &ca,
        Some(&basic(PLACEHOLDER)),
    )
    .await;
    assert!(!revoked.status.success());
    assert_eq!(
        server.observed.authenticated_packs.load(Ordering::SeqCst),
        packs
    );
    assert!(server.observed.denied.load(Ordering::SeqCst) >= 3);
    assert!(!server.observed.leaked_proxy_auth.load(Ordering::SeqCst));
    proxy.shutdown().await;
    server.close().await;
}
