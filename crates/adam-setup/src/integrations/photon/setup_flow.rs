//! The Photon setup flow (eve `setup/integrations/photon/setup-flow.ts`).
//!
//! Photon is the richest of the integrations: it picks a credential path,
//! creates or adopts a Photon project, resolves a dedicated line or asks for a
//! phone number, drives a browser authorization for a new project, and cleans
//! the project up if anything after it fails. All of that is eve's; the
//! credential path's managed branch runs through the `adam-oauth` broker and
//! the generated module is **`agent/channels/photon.rs`**.

use std::sync::Arc;

use crate::SetupResult;
use crate::ask::{EditableSelectQuestion, EditableSpec, Question, SelectOption, ask_as};
use crate::codegen::{
    ChannelCodegen, ChannelField, WriteOutcome, ensure_provider_dependency, render_channel,
    write_rendered_file,
};
use crate::connection_connector::ConnectPrincipalType;
use crate::env_file::{AppendEnvOptions, append_env};
use crate::integrations::connector::{
    ProvisionConnectorInput, provision_connector, unconfigured_connector_deps,
};
use crate::integrations::shared::environment::IntegrationSetupEnvironment;
use crate::integrations::shared::scaffold::report_overwritten_files;
use crate::integrations::types::{SetupApplyContext, SetupPrepareContext};
use crate::prompter::NoteTone;
use crate::registry_setup::protocol::{
    RegistrySetupCompletion, RegistrySetupFact, RegistrySetupFactKind,
};

use super::management::{
    PhotonManagedProject, find_dedicated_photon_line, photon_dashboard_url,
    validate_photon_phone_number,
};

/// The generated module's path inside the agent crate.
pub const PHOTON_CHANNEL_RELATIVE_PATH: &str = "agent/channels/photon.rs";
/// The provider crate the scaffolded channel module names.
pub const PHOTON_PROVIDER_CRATE: &str = "adam-channel-photon";

/// Photon project environment variables.
pub const IMESSAGE_PROJECT_ID_ENV: &str = "IMESSAGE_PROJECT_ID";
pub const IMESSAGE_PROJECT_SECRET_ENV: &str = "IMESSAGE_PROJECT_SECRET";
pub const IMESSAGE_WEBHOOK_SECRET_ENV: &str = "IMESSAGE_WEBHOOK_SECRET";

/// Which credential path the interview chose.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PhotonCredentials {
    /// Brokered credentials, resolved at runtime.
    Managed,
    /// Credentials the agent reads from its environment.
    Environment,
}

/// Which Photon project to use.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PhotonProjectChoice {
    Create,
    Existing {
        project_id: String,
        project_secret: String,
    },
}

/// eve `PhotonSetupPlan`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PhotonSetupPlan {
    pub agent_name: String,
    pub credentials: PhotonCredentials,
    pub photon_project: PhotonProjectChoice,
    pub photon_project_name: Option<String>,
    pub dedicated_line: Option<String>,
    pub phone_number: Option<String>,
}

/// The default project name eve derives from the agent directory.
pub fn default_project_name(agent_name: &str) -> String {
    let name = if agent_name.is_empty() {
        "agent"
    } else {
        agent_name
    };
    format!("adam \u{b7} {name}")
}

/// The credential question. The managed path is recommended only when the
/// agent has a deploy target to receive the webhook.
pub fn photon_credentials_question(environment: &IntegrationSetupEnvironment) -> Question {
    let recommended = if matches!(environment, IntegrationSetupEnvironment::Available { .. }) {
        "managed"
    } else {
        "environment"
    };
    Question::select(
        "photon-credentials",
        "How would you like to configure Photon?",
        vec![
            SelectOption::new("managed", "Use brokered credentials", "managed")
                .hint("Resolve the Photon credential through the adam OAuth broker"),
            SelectOption::new("portable", "Use portable credentials", "environment")
                .hint("Configure the Photon webhook manually after deployment"),
        ],
    )
    .recommended(recommended)
    .required(true)
}

/// The project-source question, whose "create" row carries an editable name.
pub fn photon_project_source_question(default_name: &str) -> EditableSelectQuestion {
    EditableSelectQuestion {
        key: "photon-project-source".to_string(),
        message: "Photon project".to_string(),
        options: vec![
            SelectOption::new("create", "Create a new Photon project", "create")
                .hint(format!("Name: {default_name}")),
            SelectOption::new("existing", "Use an existing Photon project", "existing")
                .hint("Enter its project credentials"),
        ],
        recommended: Some(serde_json::Value::String("create".to_string())),
        required: true,
        editable: EditableSpec {
            key: "photon-project-name".to_string(),
            value: serde_json::Value::String("create".to_string()),
            label: "Name".to_string(),
            recommended: default_name.to_string(),
            validate: Some(Arc::new(|value: &str| {
                value
                    .trim()
                    .is_empty()
                    .then(|| "Project name cannot be empty.".to_string())
            })),
        },
    }
}

/// The existing-project id question.
pub fn photon_project_id_question() -> Question {
    Question::text("photon-project-id", "Photon project ID").required(true)
}

/// The existing-project secret question.
pub fn photon_project_secret_question() -> Question {
    Question::secret(
        "photon-project-secret",
        "Photon project secret",
        IMESSAGE_PROJECT_SECRET_ENV,
    )
    .required(true)
}

/// The phone-number question, asked only when no dedicated line was found.
pub fn photon_phone_number_question() -> Question {
    Question::text("photon-phone-number", "Your iMessage phone number")
        .placeholder("+15551234567")
        .required(true)
        .validate(validate_photon_phone_number)
}

/// Renders the brokered `agent/channels/photon.rs` (eve `connectTemplate`).
///
/// adam has no connector-backed Photon credential, so the module reads the same environment
/// variables as the portable one and names the broker scope the setup authorized.
pub fn render_photon_managed_channel(uid: &str) -> SetupResult<String> {
    render_photon_channel(vec![format!(
        "Credentials are read from the environment; `adam integration setup` authorized broker scope {uid:?}."
    )])
}

/// Renders the portable `agent/channels/photon.rs` (eve `PORTABLE_TEMPLATE`).
pub fn render_photon_portable_channel() -> SetupResult<String> {
    render_photon_channel(Vec::new())
}

fn render_photon_channel(notes: Vec<String>) -> SetupResult<String> {
    render_channel(&ChannelCodegen {
        slug: "photon".to_string(),
        provider_crate: "adam_channel_photon".to_string(),
        constructor: "photon_imessage_channel".to_string(),
        config_type: "adam_channel_photon::PhotonIMessageChannelConfig".to_string(),
        fields: vec![
            ChannelField::new(
                "credentials",
                format!(
                    "adam_channel_photon::photon_static_credentials(
        std::env::var({IMESSAGE_PROJECT_ID_ENV:?}).unwrap_or_default(),
        std::env::var({IMESSAGE_PROJECT_SECRET_ENV:?}).unwrap_or_default(),
    )"
                ),
            ),
            ChannelField::new("on_message", "None"),
            ChannelField::new("route", "None"),
            ChannelField::new("turn_policy", "None"),
            ChannelField::new("user_name", "None"),
            ChannelField::new(
                "webhook_secret",
                format!("std::env::var({IMESSAGE_WEBHOOK_SECRET_ENV:?}).ok()"),
            ),
            ChannelField::new("webhook_verifier", "None"),
            ChannelField::new("base_url", "None"),
        ],
        struct_update: false,
        imports: Vec::new(),
        notes,
    })
    .map_err(|error| crate::SetupError::message(format!("rendering photon channel: {error}")))
}

/// eve `preparePhotonSetup`.
pub async fn prepare_photon_setup(context: &SetupPrepareContext) -> SetupResult<PhotonSetupPlan> {
    let agent_name = context
        .app_root
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or_default()
        .to_string();
    let credentials = ask_as::<String>(
        context.asker.as_ref(),
        &photon_credentials_question(&context.environment),
    )
    .await?;
    let credentials = if credentials == "managed" {
        PhotonCredentials::Managed
    } else {
        PhotonCredentials::Environment
    };

    let default_name = default_project_name(&agent_name);
    let project = context
        .asker
        .ask_editable(&photon_project_source_question(&default_name))
        .await?;
    let chose_create = project.value == serde_json::Value::String("create".to_string());
    let photon_project = if chose_create {
        PhotonProjectChoice::Create
    } else {
        let project_id =
            ask_as::<String>(context.asker.as_ref(), &photon_project_id_question()).await?;
        let project_secret =
            ask_as::<String>(context.asker.as_ref(), &photon_project_secret_question()).await?;
        PhotonProjectChoice::Existing {
            project_id: project_id.trim().to_string(),
            project_secret: project_secret.trim().to_string(),
        }
    };

    let dedicated_line = match &photon_project {
        PhotonProjectChoice::Create => None,
        existing => find_dedicated_photon_line(existing, &context.signal).await?,
    };
    let phone_number = match dedicated_line {
        Some(_) => None,
        None => {
            Some(ask_as::<String>(context.asker.as_ref(), &photon_phone_number_question()).await?)
        }
    };

    Ok(PhotonSetupPlan {
        agent_name,
        credentials,
        photon_project,
        photon_project_name: chose_create.then(|| project.text.clone().unwrap_or(default_name)),
        dedicated_line,
        phone_number,
    })
}

/// eve `resolvePhotonProject`.
async fn resolve_photon_project(
    plan: &PhotonSetupPlan,
    context: &SetupApplyContext,
) -> SetupResult<PhotonManagedProject> {
    if let PhotonProjectChoice::Existing {
        project_id,
        project_secret,
    } = &plan.photon_project
    {
        return super::management::use_photon_project(
            project_id,
            project_secret,
            plan.dedicated_line.as_deref(),
            plan.phone_number.as_deref(),
            &context.signal,
        )
        .await;
    }
    let Some(phone_number) = plan.phone_number.as_deref() else {
        return Err(crate::SetupError::message(
            "Photon phone number is required.",
        ));
    };
    super::management::provision_photon_project(
        plan.photon_project_name
            .clone()
            .unwrap_or_else(|| default_project_name(&plan.agent_name))
            .as_str(),
        phone_number,
        Arc::clone(&context.presenter),
        &context.signal,
    )
    .await
}

/// eve `applyPhotonSetup`.
pub async fn apply_photon_setup(
    plan: PhotonSetupPlan,
    context: &SetupApplyContext,
) -> SetupResult<RegistrySetupCompletion> {
    let managed = resolve_photon_project(&plan, context).await?;
    // eve cleans the freshly provisioned project up when anything after it
    // fails, so a half-finished setup never leaves an orphan behind.
    match apply_with_project(&plan, context, &managed).await {
        Ok(completion) => Ok(completion),
        Err(error) => {
            let _ = managed.cleanup().await;
            Err(error)
        }
    }
}

async fn apply_with_project(
    plan: &PhotonSetupPlan,
    context: &SetupApplyContext,
    managed: &PhotonManagedProject,
) -> SetupResult<RegistrySetupCompletion> {
    let contents = match plan.credentials {
        PhotonCredentials::Managed => {
            let connector = provision_connector(
                ProvisionConnectorInput {
                    presenter: Arc::clone(&context.presenter),
                    project_root: context.project_root.clone(),
                    slug: "photon".to_string(),
                    service: "Photon".to_string(),
                    principal_type: ConnectPrincipalType::App,
                    signal: context.signal.clone(),
                },
                unconfigured_connector_deps("Photon").as_ref(),
            )
            .await?;
            render_photon_managed_channel(&connector.uid)?
        }
        PhotonCredentials::Environment => {
            append_env(
                &context.project_root.join(".env.local"),
                &[
                    (
                        IMESSAGE_PROJECT_ID_ENV.to_string(),
                        managed.project_id.clone(),
                    ),
                    (
                        IMESSAGE_PROJECT_SECRET_ENV.to_string(),
                        managed.project_secret.clone(),
                    ),
                ],
                AppendEnvOptions::default(),
            )
            .await?;
            context.presenter.next_steps(&[
                "Deploy the agent, then create a Photon webhook pointing to https://<your-host>/eve/v1/photon.".to_string(),
                format!(
                    "Copy the webhook signing secret into {IMESSAGE_WEBHOOK_SECRET_ENV}, alongside {IMESSAGE_PROJECT_ID_ENV} and {IMESSAGE_PROJECT_SECRET_ENV}, in your host's encrypted environment variables."
                ),
            ]);
            render_photon_portable_channel()?
        }
    };

    let written = write_rendered_file(
        &context.app_root,
        PHOTON_CHANNEL_RELATIVE_PATH,
        &contents,
        context.force,
    )?;
    ensure_provider_dependency(&context.app_root, PHOTON_PROVIDER_CRATE)?;
    if written.action == WriteOutcome::Overwritten {
        report_overwritten_files(
            context.presenter.log(),
            &[written.path.display().to_string()],
        );
    }
    context
        .presenter
        .log()
        .success("Scaffolded channel: photon");
    if let Some(number) = &managed.assigned_phone_number {
        context
            .presenter
            .note(number, Some("Text your agent"), NoteTone::Success);
    }
    let dashboard_url = photon_dashboard_url(&managed.project_id);
    context
        .presenter
        .note(&dashboard_url, Some("Photon project"), NoteTone::Success);

    let mut facts = vec![RegistrySetupFact {
        label: "Photon project dashboard".to_string(),
        value: dashboard_url,
        kind: Some(RegistrySetupFactKind::Url),
    }];
    if let Some(number) = &managed.assigned_phone_number {
        facts.push(RegistrySetupFact {
            label: "Agent phone number".to_string(),
            value: number.clone(),
            kind: Some(RegistrySetupFactKind::Phone),
        });
    }
    Ok(RegistrySetupCompletion {
        facts,
        deployment_required: true,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::deploy::{DeployResolution, DeployTargetKind};

    fn available() -> IntegrationSetupEnvironment {
        IntegrationSetupEnvironment::Available {
            resolution: DeployResolution::Linked {
                target: DeployTargetKind::Docker,
                name: "agent".to_string(),
            },
        }
    }

    #[test]
    fn the_default_project_name_falls_back_to_agent() {
        assert_eq!(default_project_name("my-agent"), "adam \u{b7} my-agent");
        assert_eq!(default_project_name(""), "adam \u{b7} agent");
    }

    #[test]
    fn a_deploy_target_recommends_the_brokered_path() {
        assert_eq!(
            photon_credentials_question(&available()).recommended,
            Some(serde_json::Value::String("managed".to_string()))
        );
    }

    #[test]
    fn the_project_source_question_makes_the_create_row_editable() {
        let question = photon_project_source_question("adam \u{b7} a");
        assert_eq!(question.editable.key, "photon-project-name");
        assert_eq!(
            question.editable.value,
            serde_json::Value::String("create".to_string())
        );
        assert_eq!(question.editable.recommended, "adam \u{b7} a");
        let validate = question.editable.validate.as_ref().expect("validator");
        assert!(validate("  ").is_some());
        assert!(validate("Name").is_none());
    }

    #[test]
    fn the_project_secret_question_is_environment_backed() {
        let question = photon_project_secret_question();
        assert!(question.is_sensitive());
        assert_eq!(question.environment(), Some(IMESSAGE_PROJECT_SECRET_ENV));
    }

    #[test]
    fn the_brokered_module_names_the_broker_scope() {
        let rendered = render_photon_managed_channel("photon").expect("render");
        assert!(rendered.contains("adam::export!"));
        assert!(rendered.contains("photon_imessage_channel"));
        assert!(rendered.contains("broker scope \"photon\""));
        assert!(!rendered.contains("import "));
    }

    #[test]
    fn the_portable_module_reads_every_photon_environment_variable() {
        let rendered = render_photon_portable_channel().expect("render");
        assert!(rendered.contains(IMESSAGE_PROJECT_ID_ENV));
        assert!(rendered.contains(IMESSAGE_PROJECT_SECRET_ENV));
        assert!(rendered.contains(IMESSAGE_WEBHOOK_SECRET_ENV));
        assert!(!rendered.contains("process.env"));
    }
}
