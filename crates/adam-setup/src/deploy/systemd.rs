//! The systemd deploy target: a unit file installed on a Linux host.
//!
//! The artifact is the release binary plus the agent directory, copied into
//! `[deploy].path`, with a generated unit that runs it. When the host is not
//! this machine the copy goes over SSH ([`super::ssh`] owns that transport),
//! so this driver owns the unit and the `systemctl` lifecycle only.

use std::collections::BTreeMap;

use async_trait::async_trait;
use serde_json::Value;

use crate::ask::Question;
use crate::deploy::driver::{
    DEFAULT_AGENT_PORT, DeployDriver, DeployOutcome, DeployPreflight, DeployRequest, PreparedFiles,
    render_template, run_tool, tool_available, write_once,
};
use crate::deploy::{DeployConfig, DeployTargetKind};
use crate::{SetupError, SetupResult};

const UNIT_TEMPLATE: &str = include_str!("../../templates/deploy/adam.service.jinja");

/// The question key that names the unit.
pub const UNIT_KEY: &str = "deploy.systemd.unit";
/// The question key that names the install path.
pub const PATH_KEY: &str = "deploy.systemd.path";
/// The question key that names the service user.
pub const USER_KEY: &str = "deploy.systemd.user";

/// Where a generated unit is written inside the project before install.
pub const UNIT_OUTPUT_DIRECTORY: &str = "deploy/systemd";

#[derive(Debug, Default, Clone, Copy)]
pub struct SystemdDriver;

fn answer_string(answers: &BTreeMap<String, Value>, key: &str) -> Option<String> {
    match answers.get(key)? {
        Value::String(text) if !text.is_empty() => Some(text.clone()),
        Value::Null => None,
        other => Some(other.to_string()),
    }
}

fn required(value: &str, message: &str) -> Option<String> {
    value.trim().is_empty().then(|| message.to_string())
}

impl SystemdDriver {
    /// The unit file name for a link.
    pub fn unit_name(config: &DeployConfig, name: &str) -> String {
        config
            .unit
            .clone()
            .unwrap_or_else(|| format!("adam-{name}.service"))
    }

    /// The link config this driver defaults to for `agent_name`.
    pub fn default_config(agent_name: &str) -> DeployConfig {
        DeployConfig {
            unit: Some(format!("adam-{agent_name}.service")),
            path: Some(format!("/opt/adam/{agent_name}")),
            port: Some(DEFAULT_AGENT_PORT),
            ..DeployConfig::default()
        }
    }

    /// The unit text for a link, without touching the filesystem.
    pub fn render_unit(request: &DeployRequest<'_>) -> SetupResult<String> {
        render_template(
            "adam.service",
            UNIT_TEMPLATE,
            serde_json::json!({
                "workspace": !request.workspace_agents().is_empty(),
                "name": request.link.name,
                "binary": request.binary(),
                "port": request.port(),
                "user": request.link.config.host.clone().unwrap_or_else(|| "adam".to_string()),
                "path": request
                    .link
                    .config
                    .path
                    .clone()
                    .unwrap_or_else(|| format!("/opt/adam/{}", request.link.name)),
            }),
        )
    }
}

#[async_trait]
impl DeployDriver for SystemdDriver {
    fn kind(&self) -> DeployTargetKind {
        DeployTargetKind::Systemd
    }

    fn link_questions(&self, agent_name: &str) -> Vec<Question> {
        let agent_name = agent_name.to_string();
        vec![
            Question::text(UNIT_KEY, "systemd unit name")
                .recommended(format!("adam-{agent_name}.service"))
                .validate(|value| required(value, "A unit name is required.")),
            Question::text(PATH_KEY, "Install path on the host")
                .recommended(format!("/opt/adam/{agent_name}"))
                .validate(|value| {
                    if value.trim().is_empty() {
                        return Some("An install path is required.".to_string());
                    }
                    (!value.starts_with('/'))
                        .then(|| "The install path must be absolute.".to_string())
                }),
            Question::text(USER_KEY, "Service user")
                .recommended("adam")
                .validate(|value| required(value, "A service user is required.")),
        ]
    }

    fn config_from_answers(&self, answers: &BTreeMap<String, Value>) -> SetupResult<DeployConfig> {
        Ok(DeployConfig {
            unit: answer_string(answers, UNIT_KEY),
            path: answer_string(answers, PATH_KEY),
            // The unit's `User=` rides in `host`, which is where every
            // host-shaped answer lives across the four targets.
            host: answer_string(answers, USER_KEY),
            port: Some(DEFAULT_AGENT_PORT),
            ..DeployConfig::default()
        })
    }

    async fn prepare(&self, request: &DeployRequest<'_>) -> SetupResult<PreparedFiles> {
        let mut files = PreparedFiles::default();
        let unit = Self::render_unit(request)?;
        let relative = format!(
            "{UNIT_OUTPUT_DIRECTORY}/{}",
            Self::unit_name(&request.link.config, &request.link.name)
        );
        write_once(request.project_root, &relative, &unit, &mut files).await?;
        Ok(files)
    }

    async fn preflight(&self, _request: &DeployRequest<'_>) -> SetupResult<DeployPreflight> {
        if tool_available("systemctl").await {
            return Ok(DeployPreflight::Ready);
        }
        Ok(DeployPreflight::ToolMissing {
            tool: "systemctl".to_string(),
            command:
                "Run this deploy from the Linux host that will run the unit, or use the ssh target."
                    .to_string(),
        })
    }

    async fn deploy(&self, request: &DeployRequest<'_>) -> SetupResult<DeployOutcome> {
        let files = self.prepare(request).await?;
        let unit_name = Self::unit_name(&request.link.config, &request.link.name);
        let Some(path) = request.link.config.path.clone() else {
            return Err(SetupError::message(
                "The systemd target needs an install path. Run `adam link` and set it.",
            ));
        };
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
        // Installing the unit needs root, so it is always the operator's own
        // step; adam prints exactly what to run rather than escalating.
        if !files.written.is_empty() || !tool_available("systemctl").await {
            return Ok(DeployOutcome {
                deployed: false,
                production_url: None,
                detail: Some(format!(
                    "Install the unit, then start it:\n  sudo install -D -m 0755 target/release/{} {path}/bin/{}\n  sudo cp -R {agent_dir} {path}/{agent_dir}\n  sudo cp {UNIT_OUTPUT_DIRECTORY}/{unit_name} /etc/systemd/system/{unit_name}\n  sudo systemctl daemon-reload && sudo systemctl enable --now {unit_name}",
                    request.binary(),
                    request.binary(),
                    agent_dir = if request.workspace_agents().is_empty() {
                        "agent"
                    } else {
                        "agents"
                    },
                )),
            });
        }
        let restarted = run_tool(
            "systemctl",
            &["restart".to_string(), unit_name.clone()],
            request,
        )
        .await?;
        if !restarted {
            return Ok(DeployOutcome {
                deployed: false,
                production_url: None,
                detail: Some(format!("`systemctl restart {unit_name}` failed.")),
            });
        }
        Ok(DeployOutcome {
            deployed: true,
            production_url: self.production_url(request).await,
            detail: None,
        })
    }

    async fn production_url(&self, request: &DeployRequest<'_>) -> Option<String> {
        request
            .link
            .config
            .url
            .clone()
            .or_else(|| Some(format!("http://localhost:{}", request.port())))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::deploy::DeployLink;
    use crate::step::Signal;

    fn link() -> DeployLink {
        DeployLink {
            target: DeployTargetKind::Systemd,
            name: "agent".to_string(),
            config: SystemdDriver::default_config("agent"),
        }
    }

    #[test]
    fn asks_for_the_unit_path_and_user() {
        let keys: Vec<String> = SystemdDriver
            .link_questions("agent")
            .into_iter()
            .map(|question| question.key)
            .collect();
        assert_eq!(
            keys,
            vec![
                UNIT_KEY.to_string(),
                PATH_KEY.to_string(),
                USER_KEY.to_string()
            ]
        );
    }

    #[test]
    fn refuses_a_relative_install_path() {
        let questions = SystemdDriver.link_questions("agent");
        let crate::ask::QuestionKind::Text { validate, .. } = &questions[1].kind else {
            panic!("expected a text question");
        };
        let validate = validate.as_ref().expect("validator");
        assert!(validate("opt/adam").is_some());
        assert!(validate("/opt/adam").is_none());
        assert!(validate("").is_some());
    }

    #[test]
    fn folds_answers_into_a_config() {
        let answers = BTreeMap::from([
            (UNIT_KEY.to_string(), Value::String("a.service".to_string())),
            (PATH_KEY.to_string(), Value::String("/srv/a".to_string())),
            (USER_KEY.to_string(), Value::String("svc".to_string())),
        ]);
        let config = SystemdDriver.config_from_answers(&answers).expect("config");
        assert_eq!(config.unit.as_deref(), Some("a.service"));
        assert_eq!(config.path.as_deref(), Some("/srv/a"));
        assert_eq!(config.host.as_deref(), Some("svc"));
    }

    #[tokio::test]
    async fn renders_a_hardened_unit() {
        let dir = tempfile::tempdir().expect("tempdir");
        let link = link();
        let signal = Signal::none();
        let request = DeployRequest {
            project_root: dir.path(),
            link: &link,
            headless: true,
            on_output: None,
            signal: &signal,
        };
        let unit = SystemdDriver::render_unit(&request).expect("render");
        assert!(unit.contains("ExecStart=/opt/adam/agent/bin/agent serve"));
        assert!(unit.contains("NoNewPrivileges=true"));
        assert!(unit.contains("ProtectSystem=strict"));
        assert!(unit.contains("WantedBy=multi-user.target"));
        assert!(unit.contains("ExecStart=/opt/adam/agent/bin/agent serve\n"));
    }

    #[tokio::test]
    async fn a_workspace_unit_serves_every_agent() {
        let dir = tempfile::tempdir().expect("tempdir");
        std::fs::create_dir_all(dir.path().join("agents/support/agent")).expect("mkdir");
        let link = link();
        let signal = Signal::none();
        let request = DeployRequest {
            project_root: dir.path(),
            link: &link,
            headless: true,
            on_output: None,
            signal: &signal,
        };
        let unit = SystemdDriver::render_unit(&request).expect("render");
        assert!(
            unit.contains("ExecStart=/opt/adam/agent/bin/agent serve --workspace\n"),
            "{unit}"
        );
    }

    #[tokio::test]
    async fn prepare_writes_the_unit_once() {
        let dir = tempfile::tempdir().expect("tempdir");
        let link = link();
        let signal = Signal::none();
        let request = DeployRequest {
            project_root: dir.path(),
            link: &link,
            headless: true,
            on_output: None,
            signal: &signal,
        };
        let first = SystemdDriver.prepare(&request).await.expect("prepare");
        assert_eq!(
            first.written,
            vec!["deploy/systemd/adam-agent.service".to_string()]
        );
        let second = SystemdDriver.prepare(&request).await.expect("prepare");
        assert!(second.written.is_empty());
    }
}
