//! The Fly.io deploy target: a `fly.toml` driven through `flyctl`.
//!
//! This is the target closest in spirit to eve's Vercel project: a hosted
//! platform with its own CLI, its own login, and a public URL it hands back.
//! So this driver is where eve's `vercel` CLI behaviours survive most
//! literally — the login gate, `--yes` in both modes, and reading the
//! deployment's hostname back out of the platform after a successful deploy.

use std::collections::BTreeMap;

use async_trait::async_trait;
use serde_json::Value;

use crate::SetupResult;
use crate::ask::{Question, SelectOption};
use crate::deploy::driver::{
    DEFAULT_AGENT_PORT, DeployDriver, DeployOutcome, DeployPreflight, DeployRequest, PreparedFiles,
    authored_service_graph_error, capture_tool, render_template, run_tool, tool_available,
    write_once,
};
use crate::deploy::{DeployConfig, DeployTargetKind};
use crate::deploy_failure::CaptureResult;

const FLY_TOML_TEMPLATE: &str = include_str!("../../templates/deploy/fly.toml.jinja");

/// The question key that names the Fly application.
pub const APP_KEY: &str = "deploy.fly.app";
/// The question key that names the primary region.
pub const REGION_KEY: &str = "deploy.fly.region";

/// Regions offered by the picker, in the order Fly documents them.
pub const REGIONS: &[(&str, &str)] = &[
    ("iad", "Ashburn, Virginia (US)"),
    ("sjc", "San Jose, California (US)"),
    ("ord", "Chicago, Illinois (US)"),
    ("lhr", "London, United Kingdom"),
    ("fra", "Frankfurt, Germany"),
    ("syd", "Sydney, Australia"),
    ("nrt", "Tokyo, Japan"),
    ("gru", "Sao Paulo, Brazil"),
];

#[derive(Debug, Default, Clone, Copy)]
pub struct FlyDriver;

fn answer_string(answers: &BTreeMap<String, Value>, key: &str) -> Option<String> {
    match answers.get(key)? {
        Value::String(text) if !text.is_empty() => Some(text.clone()),
        Value::Null => None,
        other => Some(other.to_string()),
    }
}

impl FlyDriver {
    /// The link config this driver defaults to for `agent_name`.
    pub fn default_config(agent_name: &str) -> DeployConfig {
        DeployConfig {
            app: Some(agent_name.to_string()),
            region: Some("iad".to_string()),
            port: Some(DEFAULT_AGENT_PORT),
            ..DeployConfig::default()
        }
    }

    /// The `fly.toml` text for a link, without touching the filesystem.
    pub fn render_fly_toml(request: &DeployRequest<'_>) -> SetupResult<String> {
        render_template(
            "fly.toml",
            FLY_TOML_TEMPLATE,
            serde_json::json!({
                "name": request.link.name,
                "app": request
                    .link
                    .config
                    .app
                    .clone()
                    .unwrap_or_else(|| request.link.name.clone()),
                "region": request
                    .link
                    .config
                    .region
                    .clone()
                    .unwrap_or_else(|| "iad".to_string()),
                "port": request.port(),
                // A deployed agent holds durable state, so it must not scale to
                // zero machines: one always-running machine keeps schedules and
                // in-flight sessions alive.
                "min_machines": 1,
            }),
        )
    }

    fn app_name(request: &DeployRequest<'_>) -> String {
        request
            .link
            .config
            .app
            .clone()
            .unwrap_or_else(|| request.link.name.clone())
    }

    /// Extracts the deployment hostname from `flyctl status --json`.
    pub fn hostname_from_status(stdout: &str) -> Option<String> {
        let status: Value = serde_json::from_str(stdout).ok()?;
        let hostname = status
            .get("Hostname")
            .or_else(|| status.get("hostname"))
            .and_then(Value::as_str)?;
        (!hostname.is_empty()).then(|| format!("https://{hostname}"))
    }
}

#[async_trait]
impl DeployDriver for FlyDriver {
    fn kind(&self) -> DeployTargetKind {
        DeployTargetKind::Fly
    }

    fn link_questions(&self, agent_name: &str) -> Vec<Question> {
        vec![
            Question::text(APP_KEY, "Fly application name")
                .recommended(agent_name)
                .validate(|value| {
                    let trimmed = value.trim();
                    if trimmed.is_empty() {
                        return Some("An application name is required.".to_string());
                    }
                    (!trimmed
                        .chars()
                        .all(|ch| ch.is_ascii_lowercase() || ch.is_ascii_digit() || ch == '-'))
                    .then(|| {
                        "A Fly application name may only contain lowercase letters, digits and '-'."
                            .to_string()
                    })
                }),
            Question::select(
                REGION_KEY,
                "Primary region",
                REGIONS
                    .iter()
                    .map(|(code, label)| SelectOption::new(*code, *label, *code))
                    .collect(),
            )
            .search(true)
            .recommended("iad"),
        ]
    }

    fn config_from_answers(&self, answers: &BTreeMap<String, Value>) -> SetupResult<DeployConfig> {
        Ok(DeployConfig {
            app: answer_string(answers, APP_KEY),
            region: answer_string(answers, REGION_KEY),
            port: Some(DEFAULT_AGENT_PORT),
            ..DeployConfig::default()
        })
    }

    async fn prepare(&self, request: &DeployRequest<'_>) -> SetupResult<PreparedFiles> {
        let mut files = PreparedFiles::default();
        // A workspace deploy runs every agent in one machine process (`serve --workspace`); a
        // fly.toml that already splits the app into its own `[processes]` is an authored graph.
        if !request.workspace_agents().is_empty()
            && let Ok(existing) =
                tokio::fs::read_to_string(request.project_root.join("fly.toml")).await
            && declares_processes(&existing)
        {
            return Err(authored_service_graph_error("fly.toml"));
        }
        // Fly builds from the Dockerfile, so the docker target's artifact is a
        // prerequisite rather than a duplicate.
        files
            .written
            .extend(super::docker::DockerDriver.prepare(request).await?.written);
        write_once(
            request.project_root,
            "fly.toml",
            &Self::render_fly_toml(request)?,
            &mut files,
        )
        .await?;
        Ok(files)
    }

    async fn preflight(&self, request: &DeployRequest<'_>) -> SetupResult<DeployPreflight> {
        if !tool_available("flyctl").await {
            return Ok(DeployPreflight::ToolMissing {
                tool: "flyctl".to_string(),
                command: "curl -L https://fly.io/install.sh | sh".to_string(),
            });
        }
        let captured = capture_tool(
            "flyctl",
            &["auth".to_string(), "whoami".to_string()],
            request,
        )
        .await?;
        if captured.is_ok() {
            return Ok(DeployPreflight::Ready);
        }
        Ok(DeployPreflight::LoggedOut {
            tool: "flyctl".to_string(),
            command: "flyctl auth login".to_string(),
        })
    }

    async fn deploy(&self, request: &DeployRequest<'_>) -> SetupResult<DeployOutcome> {
        self.prepare(request).await?;
        let app = Self::app_name(request);
        // Creating the app is idempotent from adam's side: an "already exists"
        // failure is the success case for a re-deploy.
        let created = capture_tool(
            "flyctl",
            &[
                "apps".to_string(),
                "create".to_string(),
                app.clone(),
                "--json".to_string(),
            ],
            request,
        )
        .await?;
        if let CaptureResult::Failed { failure } = &created
            && !crate::deploy_failure::is_conflict_failure(failure)
            && !failure.stderr.is_empty()
        {
            return Ok(DeployOutcome {
                deployed: false,
                production_url: None,
                detail: Some(format!("Could not create the Fly app: {}", failure.message)),
            });
        }
        // `--yes` in both modes: setup already made the deploy decision, exactly
        // as eve passes `--yes` to `vercel deploy`.
        let mut args = vec![
            "deploy".to_string(),
            "--yes".to_string(),
            "--app".to_string(),
            app.clone(),
        ];
        if request.headless {
            args.push("--now".to_string());
        }
        if !run_tool("flyctl", &args, request).await? {
            return Ok(DeployOutcome {
                deployed: false,
                production_url: None,
                detail: Some(
                    "`flyctl deploy` failed. The deploy output above shows the cause; fix it, then retry.".to_string(),
                ),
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
        let app = Self::app_name(request);
        let captured = capture_tool(
            "flyctl",
            &[
                "status".to_string(),
                "--app".to_string(),
                app.clone(),
                "--json".to_string(),
            ],
            request,
        )
        .await
        .ok()?;
        Self::hostname_from_status(captured.stdout())
            .or_else(|| Some(format!("https://{app}.fly.dev")))
    }
}

impl From<&FlyDriver> for DeployTargetKind {
    fn from(_driver: &FlyDriver) -> Self {
        Self::Fly
    }
}

/// A convenience for callers that only need the rendered manifest.
/// Whether a `fly.toml` declares its own `[processes]` table.
pub fn declares_processes(fly_toml: &str) -> bool {
    toml::from_str::<toml::Value>(fly_toml)
        .ok()
        .and_then(|value| value.get("processes").cloned())
        .is_some()
}

pub fn render_fly_toml_for(name: &str, app: &str, region: &str, port: u16) -> SetupResult<String> {
    render_template(
        "fly.toml",
        FLY_TOML_TEMPLATE,
        serde_json::json!({
            "name": name,
            "app": app,
            "region": region,
            "port": port,
            "min_machines": 1,
        }),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::deploy::DeployLink;
    use crate::step::Signal;

    fn link() -> DeployLink {
        DeployLink {
            target: DeployTargetKind::Fly,
            name: "agent".to_string(),
            config: FlyDriver::default_config("agent"),
        }
    }

    #[test]
    fn asks_for_an_app_and_a_region() {
        let questions = FlyDriver.link_questions("agent");
        assert_eq!(questions[0].key, APP_KEY);
        assert_eq!(questions[1].key, REGION_KEY);
        assert_eq!(questions[1].options().len(), REGIONS.len());
    }

    #[test]
    fn refuses_an_invalid_app_name() {
        let questions = FlyDriver.link_questions("agent");
        let crate::ask::QuestionKind::Text { validate, .. } = &questions[0].kind else {
            panic!("expected a text question");
        };
        let validate = validate.as_ref().expect("validator");
        assert!(validate("My App").is_some());
        assert!(validate("my-app-1").is_none());
        assert!(validate("").is_some());
    }

    #[test]
    fn renders_a_manifest_that_never_scales_to_zero() {
        let rendered = render_fly_toml_for("agent", "agent", "lhr", 8080).expect("render");
        assert!(rendered.contains("app = \"agent\""));
        assert!(rendered.contains("primary_region = \"lhr\""));
        assert!(rendered.contains("internal_port = 8080"));
        assert!(rendered.contains("min_machines_running = 1"));
        assert!(rendered.contains("[[mounts]]"));
    }

    #[test]
    fn reads_the_hostname_out_of_a_status_payload() {
        assert_eq!(
            FlyDriver::hostname_from_status(r#"{"Hostname":"agent.fly.dev"}"#),
            Some("https://agent.fly.dev".to_string())
        );
        assert_eq!(FlyDriver::hostname_from_status("{}"), None);
        assert_eq!(FlyDriver::hostname_from_status("not json"), None);
    }

    #[tokio::test]
    async fn a_workspace_deploy_refuses_authored_processes() {
        let dir = tempfile::tempdir().expect("tempdir");
        std::fs::create_dir_all(dir.path().join("agents/support/agent")).expect("mkdir");
        std::fs::write(
            dir.path().join("fly.toml"),
            "app = \"x\"\n[processes]\n  web = \"agent serve\"\n",
        )
        .expect("write");
        let link = link();
        let signal = Signal::none();
        let request = DeployRequest {
            project_root: dir.path(),
            link: &link,
            headless: true,
            on_output: None,
            signal: &signal,
        };
        let error = FlyDriver.prepare(&request).await.unwrap_err();
        assert!(
            error
                .to_string()
                .contains("defines its service graph in fly.toml"),
            "{error}"
        );
        std::fs::remove_file(dir.path().join("fly.toml")).expect("remove");
        FlyDriver.prepare(&request).await.expect("prepare");
        let dockerfile =
            std::fs::read_to_string(dir.path().join("Dockerfile")).expect("dockerfile");
        assert!(dockerfile.contains("\"--workspace\""), "{dockerfile}");
        assert!(!declares_processes(
            &std::fs::read_to_string(dir.path().join("fly.toml")).expect("fly.toml")
        ));
    }

    #[tokio::test]
    async fn prepare_writes_the_dockerfile_and_the_manifest() {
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
        let files = FlyDriver.prepare(&request).await.expect("prepare");
        assert!(files.written.contains(&"Dockerfile".to_string()));
        assert!(files.written.contains(&"fly.toml".to_string()));
    }
}
