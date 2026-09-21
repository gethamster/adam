//! The SSH deploy target: push the built binary to a host over SSH.
//!
//! The transport is `russh`, so adam never shells out to `ssh`/`scp` and never
//! depends on an OpenSSH client being installed. Authentication is the user's
//! ssh-agent first (the common case, and the only one that supports hardware
//! keys), then an explicit private key file. Host keys are checked against
//! `~/.ssh/known_hosts`: an unknown host is a [`crate::human_action::HumanAction`],
//! never a silent trust-on-first-use, because this deploy hands the host a
//! binary.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use async_trait::async_trait;
use russh::client::{self, Handle};
use russh::keys::{PrivateKeyWithHashAlg, load_secret_key};
use russh::{ChannelMsg, Disconnect};
use serde_json::Value;

use crate::ask::Question;
use crate::deploy::driver::{
    DEFAULT_AGENT_PORT, DeployDriver, DeployOutcome, DeployPreflight, DeployRequest, PreparedFiles,
    run_tool,
};
use crate::deploy::{DeployConfig, DeployTargetKind};
use crate::human_action::HumanAction;
use crate::{SetupError, SetupResult};

/// The question key that names the host, as `user@host`.
pub const HOST_KEY: &str = "deploy.ssh.host";
/// The question key that names the remote install path.
pub const PATH_KEY: &str = "deploy.ssh.path";
/// The question key that names the port.
pub const PORT_KEY: &str = "deploy.ssh.port";

/// The default SSH port.
pub const DEFAULT_SSH_PORT: u16 = 22;

#[derive(Debug, Default, Clone, Copy)]
pub struct SshDriver;

/// `user@host` split into its parts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SshTarget {
    pub user: String,
    pub host: String,
    pub port: u16,
}

/// A plausible hostname or IPv4 literal: letters, digits, dots and hyphens
/// only, so a stray space or punctuation (e.g. a pasted sentence) refuses
/// instead of being treated as a one-label host.
fn looks_like_host(host: &str) -> bool {
    !host.is_empty()
        && host
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '.' || c == '-')
}

/// Parses `user@host`, `user@host:port` or a bare `host`.
pub fn parse_ssh_target(value: &str, default_port: u16) -> Option<SshTarget> {
    let value = value.trim();
    if value.is_empty() {
        return None;
    }
    let (user, rest) = match value.split_once('@') {
        Some((user, rest)) if !user.is_empty() && !rest.is_empty() => (user.to_string(), rest),
        Some(_) => return None,
        None => ("root".to_string(), value),
    };
    let (host, port) = match rest.rsplit_once(':') {
        Some((host, port)) if !host.is_empty() => match port.parse::<u16>() {
            Ok(port) => (host.to_string(), port),
            Err(_) => return None,
        },
        _ => (rest.to_string(), default_port),
    };
    looks_like_host(&host).then_some(SshTarget { user, host, port })
}

/// Quotes one argument for a remote `sh -c` command line.
pub fn shell_quote(value: &str) -> String {
    format!("'{}'", value.replace('\'', "'\\''"))
}

/// The host-key policy: verified against `known_hosts`, and nothing else.
struct KnownHostsHandler {
    host: String,
    port: u16,
    unknown: Arc<AtomicBool>,
}

impl client::Handler for KnownHostsHandler {
    type Error = russh::Error;

    async fn check_server_key(
        &mut self,
        server_public_key: &russh::keys::PublicKeyOrCertificate,
    ) -> Result<bool, Self::Error> {
        // A certificate-bearing host is checked by the key it carries, which is
        // what `known_hosts` records.
        let public_key = match server_public_key {
            russh::keys::PublicKeyOrCertificate::PublicKey { key, .. } => key.clone(),
            russh::keys::PublicKeyOrCertificate::Certificate(certificate) => {
                russh::keys::PublicKey::from(certificate.public_key().clone())
            }
        };
        match russh::keys::check_known_hosts(&self.host, self.port, &public_key) {
            Ok(known) => {
                if !known {
                    self.unknown.store(true, Ordering::SeqCst);
                }
                Ok(known)
            }
            Err(_) => {
                self.unknown.store(true, Ordering::SeqCst);
                Ok(false)
            }
        }
    }
}

/// A connected SSH session.
pub struct SshSession {
    handle: Handle<KnownHostsHandler>,
}

/// One remote command's result.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemoteExit {
    pub code: u32,
    pub stdout: String,
    pub stderr: String,
}

impl RemoteExit {
    pub fn success(&self) -> bool {
        self.code == 0
    }
}

fn unknown_host_action(target: &SshTarget) -> SetupError {
    SetupError::HumanActionRequired(Box::new(HumanAction::new(
        "ssh-known-host",
        format!(
            "ssh-keyscan -p {} {} >> ~/.ssh/known_hosts",
            target.port, target.host
        ),
        format!(
            "The host key for {} is not in ~/.ssh/known_hosts, and adam will not trust it on first use before handing it a binary.",
            target.host
        ),
    )))
}

impl SshSession {
    /// Connects and authenticates: ssh-agent first, then `key_path`.
    pub async fn connect(target: &SshTarget, key_path: Option<PathBuf>) -> SetupResult<Self> {
        let unknown = Arc::new(AtomicBool::new(false));
        let config = Arc::new(client::Config::default());
        let handler = KnownHostsHandler {
            host: target.host.clone(),
            port: target.port,
            unknown: Arc::clone(&unknown),
        };
        let mut handle = client::connect(config, (target.host.clone(), target.port), handler)
            .await
            .map_err(|error| {
                if unknown.load(Ordering::SeqCst) {
                    unknown_host_action(target)
                } else {
                    SetupError::message(format!(
                        "Could not connect to {}:{}: {error}",
                        target.host, target.port
                    ))
                }
            })?;

        if let Some(path) = key_path {
            let key = load_secret_key(&path, None).map_err(|error| {
                SetupError::message(format!("Could not read {}: {error}", path.display()))
            })?;
            let authenticated = handle
                .authenticate_publickey(
                    target.user.clone(),
                    PrivateKeyWithHashAlg::new(Arc::new(key), None),
                )
                .await
                .map_err(|error| {
                    SetupError::message(format!("SSH authentication failed: {error}"))
                })?;
            if !authenticated.success() {
                return Err(SetupError::message(format!(
                    "SSH key authentication was refused for {}@{}.",
                    target.user, target.host
                )));
            }
            return Ok(Self { handle });
        }

        // No explicit key: try the agent's identities in order, which is what
        // OpenSSH does and what hardware keys require.
        let mut agent = russh::keys::agent::client::AgentClient::connect_env()
            .await
            .map_err(|error| {
                SetupError::message(format!(
                    "No SSH key was configured and the ssh-agent is unavailable ({error}). Set [deploy].path's key with `adam link`, or start an agent."
                ))
            })?;
        let identities = agent.request_identities().await.map_err(|error| {
            SetupError::message(format!("Could not list ssh-agent identities: {error}"))
        })?;
        for identity in identities {
            let russh::keys::agent::AgentIdentity::PublicKey { key, .. } = identity else {
                // Certificate identities need the certificate authentication
                // path, which this target does not offer.
                continue;
            };
            let public_key = key;
            let authenticated = handle
                .authenticate_publickey_with(target.user.clone(), public_key, None, &mut agent)
                .await
                .map_err(|error| {
                    SetupError::message(format!("SSH authentication failed: {error}"))
                })?;
            if authenticated.success() {
                return Ok(Self { handle });
            }
        }
        Err(SetupError::message(format!(
            "No ssh-agent identity was accepted by {}@{}.",
            target.user, target.host
        )))
    }

    /// Runs one command on the host and collects its output.
    pub async fn exec(&self, command: &str) -> SetupResult<RemoteExit> {
        let mut channel = self.handle.channel_open_session().await.map_err(|error| {
            SetupError::message(format!("Could not open an SSH channel: {error}"))
        })?;
        channel
            .exec(true, command)
            .await
            .map_err(|error| SetupError::message(format!("Could not run `{command}`: {error}")))?;
        let mut exit = RemoteExit {
            code: 0,
            stdout: String::new(),
            stderr: String::new(),
        };
        while let Some(message) = channel.wait().await {
            match message {
                ChannelMsg::Data { data } => {
                    exit.stdout.push_str(&String::from_utf8_lossy(&data));
                }
                ChannelMsg::ExtendedData { data, .. } => {
                    exit.stderr.push_str(&String::from_utf8_lossy(&data));
                }
                ChannelMsg::ExitStatus { exit_status } => exit.code = exit_status,
                ChannelMsg::Close | ChannelMsg::Eof => {}
                _ => {}
            }
        }
        Ok(exit)
    }

    /// Streams `contents` into `remote_path`, creating its directory.
    pub async fn upload(
        &self,
        remote_path: &str,
        contents: Vec<u8>,
        mode: &str,
    ) -> SetupResult<()> {
        let directory = remote_path
            .rsplit_once('/')
            .map(|(directory, _)| directory.to_string())
            .unwrap_or_else(|| ".".to_string());
        let prepared = self
            .exec(&format!("mkdir -p {}", shell_quote(&directory)))
            .await?;
        if !prepared.success() {
            return Err(SetupError::message(format!(
                "Could not create {directory} on the host: {}",
                prepared.stderr.trim()
            )));
        }
        let mut channel = self.handle.channel_open_session().await.map_err(|error| {
            SetupError::message(format!("Could not open an SSH channel: {error}"))
        })?;
        channel
            .exec(true, format!("cat > {}", shell_quote(remote_path)))
            .await
            .map_err(|error| {
                SetupError::message(format!("Could not write {remote_path}: {error}"))
            })?;
        channel.data_bytes(contents).await.map_err(|error| {
            SetupError::message(format!("Could not stream {remote_path}: {error}"))
        })?;
        channel.eof().await.map_err(|error| {
            SetupError::message(format!("Could not finish {remote_path}: {error}"))
        })?;
        while let Some(message) = channel.wait().await {
            if let ChannelMsg::ExitStatus { exit_status } = message
                && exit_status != 0
            {
                return Err(SetupError::message(format!(
                    "Writing {remote_path} exited with {exit_status}."
                )));
            }
        }
        let chmod = self
            .exec(&format!("chmod {mode} {}", shell_quote(remote_path)))
            .await?;
        if !chmod.success() {
            return Err(SetupError::message(format!(
                "Could not chmod {remote_path}: {}",
                chmod.stderr.trim()
            )));
        }
        Ok(())
    }

    /// Closes the session.
    pub async fn disconnect(self) {
        let _ = self
            .handle
            .disconnect(Disconnect::ByApplication, "", "en")
            .await;
    }
}

fn answer_string(answers: &BTreeMap<String, Value>, key: &str) -> Option<String> {
    match answers.get(key)? {
        Value::String(text) if !text.is_empty() => Some(text.clone()),
        Value::Null => None,
        other => Some(other.to_string()),
    }
}

impl SshDriver {
    /// The link config this driver defaults to for `agent_name`.
    pub fn default_config(agent_name: &str) -> DeployConfig {
        DeployConfig {
            path: Some(format!("/opt/adam/{agent_name}")),
            port: Some(DEFAULT_SSH_PORT),
            ..DeployConfig::default()
        }
    }

    fn target(request: &DeployRequest<'_>) -> SetupResult<SshTarget> {
        let host = request.link.config.host.as_deref().ok_or_else(|| {
            SetupError::message("The ssh target needs a host. Run `adam link` and set it.")
        })?;
        parse_ssh_target(host, request.link.config.port.unwrap_or(DEFAULT_SSH_PORT))
            .ok_or_else(|| SetupError::message(format!("`{host}` is not a valid user@host.")))
    }

    fn remote_path(request: &DeployRequest<'_>) -> String {
        request
            .link
            .config
            .path
            .clone()
            .unwrap_or_else(|| format!("/opt/adam/{}", request.link.name))
    }
}

#[async_trait]
impl DeployDriver for SshDriver {
    fn kind(&self) -> DeployTargetKind {
        DeployTargetKind::Ssh
    }

    fn link_questions(&self, agent_name: &str) -> Vec<Question> {
        let agent_name = agent_name.to_string();
        vec![
            Question::text(HOST_KEY, "Host to deploy to (user@host)")
                .placeholder("deploy@example.com")
                .validate(|value| {
                    parse_ssh_target(value, DEFAULT_SSH_PORT)
                        .is_none()
                        .then(|| {
                            "Enter the host as user@host, optionally user@host:port.".to_string()
                        })
                })
                .required(true),
            Question::text(PATH_KEY, "Install path on the host")
                .recommended(format!("/opt/adam/{agent_name}"))
                .validate(|value| {
                    if value.trim().is_empty() {
                        return Some("An install path is required.".to_string());
                    }
                    (!value.starts_with('/'))
                        .then(|| "The install path must be absolute.".to_string())
                }),
        ]
    }

    fn config_from_answers(&self, answers: &BTreeMap<String, Value>) -> SetupResult<DeployConfig> {
        let host = answer_string(answers, HOST_KEY);
        let port = answers
            .get(PORT_KEY)
            .and_then(Value::as_u64)
            .and_then(|port| u16::try_from(port).ok())
            .or_else(|| {
                host.as_deref()
                    .and_then(|host| parse_ssh_target(host, DEFAULT_SSH_PORT))
                    .map(|target| target.port)
            });
        Ok(DeployConfig {
            host,
            path: answer_string(answers, PATH_KEY),
            port,
            ..DeployConfig::default()
        })
    }

    async fn prepare(&self, request: &DeployRequest<'_>) -> SetupResult<PreparedFiles> {
        // The host runs the binary under systemd, so the unit is the artifact
        // this target needs on disk.
        super::systemd::SystemdDriver.prepare(request).await
    }

    async fn preflight(&self, request: &DeployRequest<'_>) -> SetupResult<DeployPreflight> {
        let target = match Self::target(request) {
            Ok(target) => target,
            Err(error) => {
                return Ok(DeployPreflight::Unavailable {
                    reason: error.to_string(),
                });
            }
        };
        match SshSession::connect(&target, None).await {
            Ok(session) => {
                session.disconnect().await;
                Ok(DeployPreflight::Ready)
            }
            Err(SetupError::HumanActionRequired(action)) => Ok(DeployPreflight::LoggedOut {
                tool: "ssh".to_string(),
                command: action.command.clone(),
            }),
            Err(error) => Ok(DeployPreflight::Unavailable {
                reason: error.to_string(),
            }),
        }
    }

    async fn deploy(&self, request: &DeployRequest<'_>) -> SetupResult<DeployOutcome> {
        let target = Self::target(request)?;
        let remote_path = Self::remote_path(request);
        self.prepare(request).await?;

        let built = run_tool(
            "cargo",
            &[
                "build".to_string(),
                "--release".to_string(),
                "--locked".to_string(),
                "--bin".to_string(),
                request.binary(),
            ],
            request,
        )
        .await?;
        if !built {
            return Ok(DeployOutcome {
                deployed: false,
                production_url: None,
                detail: Some(
                    "`cargo build --release` failed. The build output above shows the cause; fix it, then retry.".to_string(),
                ),
            });
        }
        let binary_path = request
            .project_root
            .join("target/release")
            .join(request.binary());
        let binary = tokio::fs::read(&binary_path)
            .await
            .map_err(|error| SetupError::io(format!("read {}", binary_path.display()), error))?;

        let session = SshSession::connect(&target, None).await?;
        let unit_name =
            super::systemd::SystemdDriver::unit_name(&request.link.config, &request.link.name);
        let unit = super::systemd::SystemdDriver::render_unit(request)?;
        let result = async {
            session
                .upload(
                    &format!("{remote_path}/bin/{}", request.binary()),
                    binary,
                    "0755",
                )
                .await?;
            session
                .upload(
                    &format!("{remote_path}/{unit_name}"),
                    unit.into_bytes(),
                    "0644",
                )
                .await?;
            // Installing the unit and restarting it needs root on the host, so
            // it runs there through `sudo`, never by adam escalating locally.
            let installed = session
                .exec(&format!(
                    "sudo install -m 0644 {unit} /etc/systemd/system/{name} && sudo systemctl daemon-reload && sudo systemctl enable --now {name} && sudo systemctl restart {name}",
                    unit = shell_quote(&format!("{remote_path}/{unit_name}")),
                    name = unit_name
                ))
                .await?;
            Ok::<_, SetupError>(installed)
        }
        .await;
        let installed = match result {
            Ok(installed) => installed,
            Err(error) => {
                session.disconnect().await;
                return Err(error);
            }
        };
        session.disconnect().await;
        if !installed.success() {
            return Ok(DeployOutcome {
                deployed: false,
                production_url: None,
                detail: Some(format!(
                    "Installing {unit_name} on {} failed: {}",
                    target.host,
                    installed.stderr.trim()
                )),
            });
        }
        Ok(DeployOutcome {
            deployed: true,
            production_url: self.production_url(request).await,
            detail: None,
        })
    }

    async fn production_url(&self, request: &DeployRequest<'_>) -> Option<String> {
        if let Some(url) = &request.link.config.url {
            return Some(url.clone());
        }
        let target = Self::target(request).ok()?;
        Some(format!(
            "http://{}:{}",
            target.host,
            request.link.config.port.unwrap_or(DEFAULT_AGENT_PORT)
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_user_host_and_port() {
        assert_eq!(
            parse_ssh_target("deploy@example.com", 22),
            Some(SshTarget {
                user: "deploy".to_string(),
                host: "example.com".to_string(),
                port: 22
            })
        );
        assert_eq!(
            parse_ssh_target("deploy@example.com:2222", 22),
            Some(SshTarget {
                user: "deploy".to_string(),
                host: "example.com".to_string(),
                port: 2222
            })
        );
    }

    #[test]
    fn defaults_the_user_to_root_for_a_bare_host() {
        assert_eq!(
            parse_ssh_target("example.com", 22).expect("parsed").user,
            "root"
        );
    }

    #[test]
    fn refuses_a_malformed_host() {
        assert_eq!(parse_ssh_target("", 22), None);
        assert_eq!(parse_ssh_target("@example.com", 22), None);
        assert_eq!(parse_ssh_target("deploy@", 22), None);
        assert_eq!(parse_ssh_target("deploy@example.com:notaport", 22), None);
    }

    #[test]
    fn quotes_shell_arguments_safely() {
        assert_eq!(shell_quote("/opt/adam"), "'/opt/adam'");
        assert_eq!(shell_quote("a'b"), "'a'\\''b'");
        assert_eq!(shell_quote("a; rm -rf /"), "'a; rm -rf /'");
    }

    #[test]
    fn asks_for_a_host_and_a_path() {
        let questions = SshDriver.link_questions("agent");
        assert_eq!(questions[0].key, HOST_KEY);
        assert!(questions[0].required);
        assert_eq!(questions[1].key, PATH_KEY);
    }

    #[test]
    fn refuses_a_malformed_host_answer() {
        let questions = SshDriver.link_questions("agent");
        let crate::ask::QuestionKind::Text { validate, .. } = &questions[0].kind else {
            panic!("expected a text question");
        };
        let validate = validate.as_ref().expect("validator");
        assert!(validate("not a host!").is_some());
        assert!(validate("deploy@example.com").is_none());
    }

    #[test]
    fn folds_answers_into_a_config_and_keeps_the_port() {
        let answers = BTreeMap::from([
            (
                HOST_KEY.to_string(),
                Value::String("deploy@example.com:2222".to_string()),
            ),
            (PATH_KEY.to_string(), Value::String("/srv/a".to_string())),
        ]);
        let config = SshDriver.config_from_answers(&answers).expect("config");
        assert_eq!(config.host.as_deref(), Some("deploy@example.com:2222"));
        assert_eq!(config.path.as_deref(), Some("/srv/a"));
        assert_eq!(config.port, Some(2222));
    }

    #[tokio::test]
    async fn preflight_reports_a_missing_host_instead_of_failing() {
        let dir = tempfile::tempdir().expect("tempdir");
        let link = crate::deploy::DeployLink {
            target: DeployTargetKind::Ssh,
            name: "agent".to_string(),
            config: DeployConfig::default(),
        };
        let signal = crate::step::Signal::none();
        let request = DeployRequest {
            project_root: dir.path(),
            link: &link,
            headless: true,
            on_output: None,
            signal: &signal,
        };
        let preflight = SshDriver.preflight(&request).await.expect("preflight");
        assert!(matches!(preflight, DeployPreflight::Unavailable { .. }));
    }
}
