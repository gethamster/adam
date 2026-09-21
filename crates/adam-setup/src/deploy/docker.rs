//! The docker deploy target: a `Dockerfile` plus a `compose.yaml`.
//!
//! This is adam's default target and the one eve's Vercel project maps onto
//! most directly: the artifact is built from the repository and then run, and
//! the "production URL" is the port the compose service publishes.

use std::collections::BTreeMap;

use async_trait::async_trait;
use serde_json::Value;

use crate::ask::{Question, SelectOption};
use crate::deploy::driver::{
    DEFAULT_AGENT_PORT, DeployDriver, DeployOutcome, DeployPreflight, DeployRequest, PreparedFiles,
    capture_tool, render_template, run_tool, tool_available, write_once,
};
use crate::deploy::{DeployConfig, DeployTargetKind};
use crate::{SetupError, SetupResult};

const DOCKERFILE_TEMPLATE: &str = include_str!("../../templates/deploy/Dockerfile.jinja");
const COMPOSE_TEMPLATE: &str = include_str!("../../templates/deploy/compose.yaml.jinja");

/// The question key that names the image tag.
pub const IMAGE_KEY: &str = "deploy.docker.image";
/// The question key that names the published port.
pub const PORT_KEY: &str = "deploy.docker.port";

#[derive(Debug, Default, Clone, Copy)]
pub struct DockerDriver;

fn answer_string(answers: &BTreeMap<String, Value>, key: &str) -> Option<String> {
    match answers.get(key)? {
        Value::String(text) if !text.is_empty() => Some(text.clone()),
        Value::Null => None,
        other => Some(other.to_string()),
    }
}

#[async_trait]
impl DeployDriver for DockerDriver {
    fn kind(&self) -> DeployTargetKind {
        DeployTargetKind::Docker
    }

    fn link_questions(&self, agent_name: &str) -> Vec<Question> {
        vec![
            Question::text(IMAGE_KEY, "Image tag for the agent")
                .recommended(format!("{agent_name}:latest"))
                .placeholder("name:tag")
                .validate(|value| {
                    (!value.trim().is_empty())
                        .then_some(())
                        .map_or(Some("An image tag is required.".to_string()), |()| None)
                }),
            Question::select(
                PORT_KEY,
                "Port the agent listens on",
                vec![
                    SelectOption::new("8080", "8080", DEFAULT_AGENT_PORT),
                    SelectOption::new("3000", "3000", 3000_u16),
                    SelectOption::new("8000", "8000", 8000_u16),
                ],
            )
            .recommended(DEFAULT_AGENT_PORT),
        ]
    }

    fn config_from_answers(&self, answers: &BTreeMap<String, Value>) -> SetupResult<DeployConfig> {
        Ok(DeployConfig {
            image: answer_string(answers, IMAGE_KEY),
            port: answers
                .get(PORT_KEY)
                .and_then(Value::as_u64)
                .and_then(|port| u16::try_from(port).ok()),
            ..DeployConfig::default()
        })
    }

    async fn prepare(&self, request: &DeployRequest<'_>) -> SetupResult<PreparedFiles> {
        let mut files = PreparedFiles::default();
        let context = serde_json::json!({
            "name": request.link.name,
            "binary": request.binary(),
            "port": request.port(),
            "rust_version": crate::toolchain::REQUIRED_RUST_VERSION,
            "image": request
                .link
                .config
                .image
                .clone()
                .unwrap_or_else(|| format!("{}:latest", request.link.name)),
        });
        write_once(
            request.project_root,
            "Dockerfile",
            &render_template("Dockerfile", DOCKERFILE_TEMPLATE, context.clone())?,
            &mut files,
        )
        .await?;
        write_once(
            request.project_root,
            "compose.yaml",
            &render_template("compose.yaml", COMPOSE_TEMPLATE, context)?,
            &mut files,
        )
        .await?;
        Ok(files)
    }

    async fn preflight(&self, _request: &DeployRequest<'_>) -> SetupResult<DeployPreflight> {
        if tool_available("docker").await {
            return Ok(DeployPreflight::Ready);
        }
        Ok(DeployPreflight::ToolMissing {
            tool: "docker".to_string(),
            command: "https://docs.docker.com/get-docker/".to_string(),
        })
    }

    async fn deploy(&self, request: &DeployRequest<'_>) -> SetupResult<DeployOutcome> {
        self.prepare(request).await?;
        let built = run_tool(
            "docker",
            &[
                "compose".to_string(),
                "build".to_string(),
                "--pull".to_string(),
            ],
            request,
        )
        .await?;
        if !built {
            return Ok(DeployOutcome {
                deployed: false,
                production_url: None,
                detail: Some(
                    "`docker compose build` failed. The build output above shows the cause; fix it, then retry.".to_string(),
                ),
            });
        }
        let started = run_tool(
            "docker",
            &[
                "compose".to_string(),
                "up".to_string(),
                "--detach".to_string(),
                "--remove-orphans".to_string(),
            ],
            request,
        )
        .await?;
        if !started {
            return Ok(DeployOutcome {
                deployed: false,
                production_url: None,
                detail: Some("`docker compose up` failed. Deployment did not start.".to_string()),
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
        // `docker compose port` answers with `0.0.0.0:8080` for the published
        // port, which is the closest thing this target has to a production URL.
        let captured = capture_tool(
            "docker",
            &[
                "compose".to_string(),
                "port".to_string(),
                request.link.name.clone(),
                request.port().to_string(),
            ],
            request,
        )
        .await
        .ok()?;
        let published = captured.stdout().trim();
        let port = published
            .rsplit(':')
            .next()
            .filter(|port| !port.is_empty())?;
        Some(format!("http://localhost:{port}"))
    }
}

/// Renders the Dockerfile without touching the filesystem (test helper and the
/// `adam deploy --print` path).
pub fn render_dockerfile(name: &str, binary: &str, port: u16) -> SetupResult<String> {
    render_template(
        "Dockerfile",
        DOCKERFILE_TEMPLATE,
        serde_json::json!({
            "name": name,
            "binary": binary,
            "port": port,
            "rust_version": crate::toolchain::REQUIRED_RUST_VERSION,
        }),
    )
}

/// Renders the compose file without touching the filesystem.
pub fn render_compose(name: &str, image: &str, port: u16) -> SetupResult<String> {
    render_template(
        "compose.yaml",
        COMPOSE_TEMPLATE,
        serde_json::json!({ "name": name, "image": image, "port": port }),
    )
}

impl DockerDriver {
    /// The link config this driver defaults to for `agent_name`.
    pub fn default_config(agent_name: &str) -> DeployConfig {
        DeployConfig {
            image: Some(format!("{agent_name}:latest")),
            port: Some(DEFAULT_AGENT_PORT),
            ..DeployConfig::default()
        }
    }
}

impl From<SetupError> for DeployOutcome {
    fn from(error: SetupError) -> Self {
        Self {
            deployed: false,
            production_url: None,
            detail: Some(error.to_string()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::deploy::DeployLink;
    use crate::step::Signal;

    fn link() -> DeployLink {
        DeployLink {
            target: DeployTargetKind::Docker,
            name: "agent".to_string(),
            config: DockerDriver::default_config("agent"),
        }
    }

    #[test]
    fn asks_for_an_image_and_a_port() {
        let questions = DockerDriver.link_questions("agent");
        assert_eq!(questions[0].key, IMAGE_KEY);
        assert_eq!(questions[1].key, PORT_KEY);
        assert_eq!(
            questions[0].recommended,
            Some(Value::String("agent:latest".to_string()))
        );
    }

    #[test]
    fn folds_answers_into_a_config() {
        let answers = BTreeMap::from([
            (IMAGE_KEY.to_string(), Value::String("a:1".to_string())),
            (PORT_KEY.to_string(), Value::from(3000)),
        ]);
        let config = DockerDriver.config_from_answers(&answers).expect("config");
        assert_eq!(config.image.as_deref(), Some("a:1"));
        assert_eq!(config.port, Some(3000));
    }

    #[test]
    fn renders_a_dockerfile_that_builds_and_runs_the_binary() {
        let rendered = render_dockerfile("agent", "agent", 8080).expect("render");
        assert!(rendered.contains("cargo build --release --locked --bin agent"));
        assert!(rendered.contains("EXPOSE 8080"));
        assert!(rendered.contains(crate::toolchain::REQUIRED_RUST_VERSION));
    }

    #[test]
    fn renders_a_compose_service_that_publishes_the_port() {
        let rendered = render_compose("agent", "agent:latest", 8080).expect("render");
        assert!(rendered.contains("image: agent:latest"));
        assert!(rendered.contains("\"8080:8080\""));
    }

    #[tokio::test]
    async fn prepare_is_idempotent() {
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
        let first = DockerDriver.prepare(&request).await.expect("prepare");
        assert_eq!(
            first.written,
            vec!["Dockerfile".to_string(), "compose.yaml".to_string()]
        );
        let second = DockerDriver.prepare(&request).await.expect("prepare");
        assert!(second.written.is_empty());
        assert_eq!(second.skipped.len(), 2);
    }
}
