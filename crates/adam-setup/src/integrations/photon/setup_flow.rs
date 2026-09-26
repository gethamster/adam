//! The Photon setup flow (eve `setup/integrations/photon/setup-flow.ts`).
//!
//! Photon is the richest of the integrations: it picks a credential path,
//! creates or adopts a Photon project, resolves a dedicated line or asks for a
//! phone number, drives a browser authorization for a new project, and cleans
//! the project up if anything after it fails. All of that is eve's; the
//! generated module is **`agent/channels/photon.rs`**.
//!
//! eve's managed branch hands the project credentials to a Vercel Connect
//! connector. adam has no connector service, so its managed branch stores the
//! (already validated) project id and secret in the agent's encrypted vault
//! ([`crate::integrations::shared::channel_credentials`]) and the module reads
//! them back through `adam::channels::credential("photon")`. With
//! `ADAM_SETUP_SKIP_CREDENTIAL_VALIDATION` set, an existing project is adopted
//! without calling Photon.
//!
//! `setup-flow.test.ts`'s "requires a linked project for Connect" and "routes unavailable
//! Connect setup through the project resolver" are **adapted**: both exercise eve's
//! `credentials: "vercel"` path through `resolveVercelProject`, but [`PhotonCredentials`] has
//! only `Managed` and `Environment` — there is no "vercel" credential id to reach, since adam's
//! managed path resolves through the OAuth broker/vault instead of a linked Vercel project.

use std::sync::Arc;

use crate::SetupResult;
use crate::ask::{EditableSelectQuestion, EditableSpec, Question, SelectOption, ask_as};
use crate::codegen::{
    ChannelCodegen, ChannelField, WriteOutcome, ensure_channel_feature, render_channel,
    write_rendered_file,
};
use crate::env::SystemEnv;
use crate::env_file::{AppendEnvOptions, append_env};
use crate::integrations::shared::channel_credentials::{
    VaultChannelCredentialStore, channel_credentials, credential_secret_expr,
    skip_credential_validation, store_channel_credentials, stored_credentials_note,
    warn_validation_skipped,
};
use crate::integrations::shared::environment::IntegrationSetupEnvironment;
use crate::integrations::shared::scaffold::report_overwritten_files;
use crate::integrations::types::{SetupApplyContext, SetupPrepareContext};
use crate::prompter::NoteTone;
use crate::registry_setup::protocol::{
    RegistrySetupCompletion, RegistrySetupFact, RegistrySetupFactKind,
};

use super::management::{
    PhotonApi, PhotonManagedProject, find_dedicated_photon_line, photon_dashboard_url,
    register_photon_webhook, validate_photon_phone_number,
};
use crate::integrations::types::ExternalActionInput;

/// The generated module's path inside the agent crate.
pub const PHOTON_CHANNEL_RELATIVE_PATH: &str = "agent/channels/photon.rs";
/// The `adam` facade feature that builds this channel (`adam::channels::photon`).
pub const PHOTON_CHANNEL_FEATURE: &str = "channel-photon";

/// Photon project environment variables.
pub const IMESSAGE_PROJECT_ID_ENV: &str = "IMESSAGE_PROJECT_ID";
pub const IMESSAGE_PROJECT_SECRET_ENV: &str = "IMESSAGE_PROJECT_SECRET";
pub const IMESSAGE_WEBHOOK_SECRET_ENV: &str = "IMESSAGE_WEBHOOK_SECRET";
/// The provider name the credentials are stored under (`adam::channels::credential("photon")`).
pub const PHOTON_CREDENTIAL_PROVIDER: &str = "photon";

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
    /// The deployed agent's Photon route, when the deploy target already has a public URL. The
    /// setup then registers the webhook itself and stores its signing secret (adam-only: eve
    /// leaves the webhook as a manual step).
    pub webhook_url: Option<String>,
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
/// The channel resolves the project credentials the setup stored on each use (eve
/// `connectPhotonCredentials(uid)`, which resolves at call time), and the webhook secret the
/// same way, each falling back to the environment variable of the same name.
pub fn render_photon_managed_channel() -> SetupResult<String> {
    render_photon_channel(
        vec![stored_credentials_note(PHOTON_CREDENTIAL_PROVIDER)],
        format!(
            "adam::channels::credential({PHOTON_CREDENTIAL_PROVIDER:?}).photon_credentials(
        {IMESSAGE_PROJECT_ID_ENV:?},
        {IMESSAGE_PROJECT_SECRET_ENV:?},
    )"
        ),
        credential_secret_expr(PHOTON_CREDENTIAL_PROVIDER, IMESSAGE_WEBHOOK_SECRET_ENV),
    )
}

/// Renders the portable `agent/channels/photon.rs` (eve `PORTABLE_TEMPLATE`).
pub fn render_photon_portable_channel() -> SetupResult<String> {
    render_photon_channel(
        Vec::new(),
        format!(
            "adam::channels::photon::photon_static_credentials(
        std::env::var({IMESSAGE_PROJECT_ID_ENV:?}).unwrap_or_default(),
        std::env::var({IMESSAGE_PROJECT_SECRET_ENV:?}).unwrap_or_default(),
    )"
        ),
        format!("std::env::var({IMESSAGE_WEBHOOK_SECRET_ENV:?}).ok().map(Into::into)"),
    )
}

fn render_photon_channel(
    notes: Vec<String>,
    credentials: String,
    webhook_secret: String,
) -> SetupResult<String> {
    render_channel(&ChannelCodegen {
        slug: "photon".to_string(),
        provider_path: "adam::channels::photon".to_string(),
        constructor: "photon_imessage_channel".to_string(),
        config_type: "adam::channels::photon::PhotonIMessageChannelConfig".to_string(),
        fields: vec![
            ChannelField::new("credentials", credentials),
            ChannelField::new("on_message", "None"),
            ChannelField::new("route", "None"),
            ChannelField::new("turn_policy", "None"),
            ChannelField::new("user_name", "None"),
            ChannelField::new("webhook_secret", webhook_secret),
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
pub async fn prepare_photon_setup(
    context: &SetupPrepareContext,
    api: &PhotonApi,
) -> SetupResult<PhotonSetupPlan> {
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

    let skip = skip_credential_validation(&SystemEnv);
    let dedicated_line = match &photon_project {
        PhotonProjectChoice::Create => None,
        _ if skip => None,
        PhotonProjectChoice::Existing {
            project_id,
            project_secret,
        } => {
            context.signal.throw_if_aborted()?;
            find_dedicated_photon_line(api, project_id, project_secret).await?
        }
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
        webhook_url: context
            .environment
            .resolution()
            .and_then(super::connect::photon_webhook_url),
    })
}

/// eve `resolvePhotonProject`.
async fn resolve_photon_project(
    plan: &PhotonSetupPlan,
    context: &SetupApplyContext,
    api: &PhotonApi,
) -> SetupResult<PhotonManagedProject> {
    if let PhotonProjectChoice::Existing {
        project_id,
        project_secret,
    } = &plan.photon_project
    {
        if skip_credential_validation(&SystemEnv) {
            warn_validation_skipped(context.presenter.as_ref(), "Photon");
            return Ok(PhotonManagedProject::adopted(
                project_id.clone(),
                project_secret.clone(),
                None,
            ));
        }
        return super::management::use_photon_project(
            api,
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
    // eve opens the external action from `onAuthorization` and completes it once
    // the project is provisioned.
    let presenter = Arc::clone(&context.presenter);
    let mut authorization_action = None;
    let project = super::management::provision_photon_project(
        api,
        plan.photon_project_name
            .clone()
            .unwrap_or_else(|| default_project_name(&plan.agent_name))
            .as_str(),
        phone_number,
        &mut |authorization| {
            authorization_action = Some(presenter.begin_external_action(ExternalActionInput {
                message: "Authorize Photon".to_string(),
                url: authorization.verification_url.clone(),
                user_code: Some(authorization.user_code.clone()),
            }));
            api.open_authorization_url(&authorization.verification_url);
        },
        &context.signal,
    )
    .await;
    if let Some(action) = authorization_action {
        action.complete();
    }
    project
}

/// eve `applyPhotonSetup`.
pub async fn apply_photon_setup(
    plan: PhotonSetupPlan,
    context: &SetupApplyContext,
    api: &PhotonApi,
) -> SetupResult<RegistrySetupCompletion> {
    let managed = resolve_photon_project(&plan, context, api).await?;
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
    let webhook_secret = register_webhook(plan, context, managed).await?;
    let contents = match plan.credentials {
        PhotonCredentials::Managed => {
            let mut stored = vec![
                (IMESSAGE_PROJECT_ID_ENV, managed.project_id.as_str()),
                (IMESSAGE_PROJECT_SECRET_ENV, managed.project_secret.as_str()),
            ];
            if let Some(secret) = &webhook_secret {
                stored.push((IMESSAGE_WEBHOOK_SECRET_ENV, secret.as_str()));
            }
            store_channel_credentials(
                &VaultChannelCredentialStore::default(),
                context.presenter.as_ref(),
                &context.app_root,
                PHOTON_CREDENTIAL_PROVIDER,
                "Photon",
                &channel_credentials(stored),
            )
            .await?;
            context.signal.throw_if_aborted()?;
            if webhook_secret.is_none() {
                context.presenter.next_steps(&[
                    "Deploy the agent, then create a Photon webhook pointing to https://<your-host>/eve/v1/photon.".to_string(),
                    format!(
                        "Set {IMESSAGE_WEBHOOK_SECRET_ENV} to the webhook signing secret in your host's encrypted environment variables, or run `adam integration setup photon` again with the existing project once the agent is deployed to register the webhook and store its secret automatically."
                    ),
                ]);
            }
            render_photon_managed_channel()?
        }
        PhotonCredentials::Environment => {
            let mut entries = vec![
                (
                    IMESSAGE_PROJECT_ID_ENV.to_string(),
                    managed.project_id.clone(),
                ),
                (
                    IMESSAGE_PROJECT_SECRET_ENV.to_string(),
                    managed.project_secret.clone(),
                ),
            ];
            if let Some(secret) = &webhook_secret {
                entries.push((IMESSAGE_WEBHOOK_SECRET_ENV.to_string(), secret.clone()));
            }
            append_env(
                &context.project_root.join(".env.local"),
                &entries,
                AppendEnvOptions::default(),
            )
            .await?;
            if webhook_secret.is_some() {
                context.presenter.next_steps(&[format!(
                    "Copy {IMESSAGE_PROJECT_ID_ENV}, {IMESSAGE_PROJECT_SECRET_ENV} and {IMESSAGE_WEBHOOK_SECRET_ENV} from .env.local into your host's encrypted environment variables."
                )]);
            } else {
                context.presenter.next_steps(&[
                    "Deploy the agent, then create a Photon webhook pointing to https://<your-host>/eve/v1/photon.".to_string(),
                    format!(
                        "Copy the webhook signing secret into {IMESSAGE_WEBHOOK_SECRET_ENV}, alongside {IMESSAGE_PROJECT_ID_ENV} and {IMESSAGE_PROJECT_SECRET_ENV}, in your host's encrypted environment variables."
                    ),
                ]);
            }
            render_photon_portable_channel()?
        }
    };

    let written = write_rendered_file(
        &context.app_root,
        PHOTON_CHANNEL_RELATIVE_PATH,
        &contents,
        context.force,
    )?;
    ensure_channel_feature(&context.app_root, PHOTON_CHANNEL_FEATURE)?;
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

/// Registers the deployed agent's webhook with Photon and returns its signing secret, when the
/// deploy target has a public URL and provider calls are not skipped. A registration failure is
/// reported as a warning with the manual steps, never a failed setup: the project and its
/// credentials are still good.
async fn register_webhook(
    plan: &PhotonSetupPlan,
    context: &SetupApplyContext,
    managed: &PhotonManagedProject,
) -> SetupResult<Option<String>> {
    let Some(webhook_url) = plan.webhook_url.as_deref() else {
        return Ok(None);
    };
    if skip_credential_validation(&SystemEnv) {
        return Ok(None);
    }
    context.signal.throw_if_aborted()?;
    match register_photon_webhook(
        &managed.project_id,
        &managed.project_secret,
        webhook_url,
        &context.signal,
    )
    .await
    {
        Ok(secret) => {
            context
                .presenter
                .log()
                .success(&format!("Registered Photon webhook: {webhook_url}"));
            Ok(Some(secret))
        }
        Err(error) => {
            context.signal.throw_if_aborted()?;
            context.presenter.log().warning(&format!(
                "Could not register the Photon webhook automatically: {error}"
            ));
            Ok(None)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ask::{headless_asker, with_answers};
    use crate::deploy::{DeployResolution, DeployTargetKind};
    use crate::env::MapEnv;
    use crate::integrations::shared::ui::{CreateSetupContextsInput, create_setup_contexts};
    use crate::prompter::PlainPrompter;
    use crate::step::Signal;
    use std::collections::BTreeMap;
    use std::time::Duration;
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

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
    fn the_managed_module_reads_the_stored_credentials() {
        let rendered = render_photon_managed_channel().expect("render");
        assert!(rendered.contains("adam::export!"));
        assert!(rendered.contains("photon_imessage_channel"));
        // The project credentials and the webhook secret resolve on each use.
        assert!(rendered.contains(&format!(
            "adam::channels::credential(\"photon\").photon_credentials(
        \"{IMESSAGE_PROJECT_ID_ENV}\",
        \"{IMESSAGE_PROJECT_SECRET_ENV}\",
    )"
        )));
        assert!(rendered.contains(&format!(
            "adam::channels::credential(\"photon\").secret(\"{IMESSAGE_WEBHOOK_SECRET_ENV}\").map(Into::into)"
        )));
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

    // ---- prepare/apply integration (eve setup/integrations/photon/setup-flow.test.ts) -------

    fn contexts(
        answers: BTreeMap<String, serde_json::Value>,
        environment: IntegrationSetupEnvironment,
    ) -> crate::integrations::types::SetupContexts {
        let dir = tempfile::tempdir().expect("tempdir");
        let app_root = dir.keep();
        let (plain, _out) = PlainPrompter::scripted::<_, String>([]);
        let asker = with_answers(headless_asker(), answers, Arc::new(MapEnv::new()));
        create_setup_contexts(CreateSetupContextsInput {
            app_root,
            project_root: None,
            asker,
            environment,
            prompter: Arc::new(plain),
            resolve_deploy_target: Arc::new(|_kind| {
                Box::pin(async { Ok(DeployResolution::Unresolved) })
            }),
            signal: Signal::none(),
            force: false,
            begin_external_action: None,
        })
    }

    /// A [`PhotonApi`] against a mock server for both hosts, with the device-token poll delay
    /// skipped instead of slept (eve's `delay: vi.fn(async () => {})`).
    fn mock_api(server: &MockServer) -> PhotonApi {
        PhotonApi::new(&server.uri(), &server.uri())
            .with_delay(Arc::new(|_duration: Duration| Box::pin(async {})))
            .with_open_url(Arc::new(|_| panic!("unexpected Photon browser handoff")))
    }

    async fn mount_device_code_and_token(server: &MockServer) {
        Mock::given(method("POST"))
            .and(path("/api/auth/device/code"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "device_code": "device-code",
                "user_code": "ABCD-1234",
                "verification_uri_complete": "https://app.photon.codes/device?code=ABCD-1234",
                "expires_in": 600,
                "interval": 1,
            })))
            .expect(1)
            .mount(server)
            .await;
        Mock::given(method("POST"))
            .and(path("/api/auth/device/token"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(serde_json::json!({ "access_token": "dashboard-token" })),
            )
            .expect(1)
            .mount(server)
            .await;
    }

    async fn mount_project_and_secret(server: &MockServer, project_id: &str, secret: &str) {
        Mock::given(method("POST"))
            .and(path("/api/projects"))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(serde_json::json!({ "id": project_id })),
            )
            .expect(1)
            .mount(server)
            .await;
        Mock::given(method("POST"))
            .and(path(format!(
                "/api/projects/{project_id}/regenerate-secret"
            )))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(serde_json::json!({ "projectSecret": secret })),
            )
            .expect(1)
            .mount(server)
            .await;
    }

    async fn mount_register_user(server: &MockServer, project_id: &str, assigned: &str) {
        Mock::given(method("POST"))
            .and(path(format!("/projects/{project_id}/users/")))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "succeed": true,
                "data": { "assignedPhoneNumber": assigned },
            })))
            .expect(1)
            .mount(server)
            .await;
    }

    fn portable_and_unresolved() -> IntegrationSetupEnvironment {
        IntegrationSetupEnvironment::available(DeployResolution::Unresolved)
    }

    /// eve: "collects all decisions before mutation".
    #[tokio::test]
    async fn collects_all_decisions_before_mutation() {
        let mut answers = BTreeMap::new();
        answers.insert(
            "photon-credentials".to_string(),
            serde_json::json!("portable"),
        );
        answers.insert(
            "photon-project-source".to_string(),
            serde_json::json!("create"),
        );
        let contexts = contexts(answers, portable_and_unresolved());

        // No mock server is running, so a real Photon call would fail with a connection
        // error, not `InteractionRequired` — this proves `provision_photon_project` (eve
        // `provisionProject`) and the channel write (eve `writeTextFile`) are never reached.
        let error = prepare_photon_setup(&contexts.prepare, &PhotonApi::default())
            .await
            .expect_err("interaction required before any mutation");
        assert!(matches!(error, crate::SetupError::InteractionRequired(_)));
    }

    /// eve: "applies a portable plan".
    #[tokio::test]
    async fn applies_a_portable_plan() {
        let server = MockServer::start().await;
        mount_device_code_and_token(&server).await;
        mount_project_and_secret(&server, "photon", "secret").await;
        mount_register_user(&server, "photon", "+15550000000").await;
        let opened = Arc::new(std::sync::Mutex::new(Vec::new()));
        let recorded = Arc::clone(&opened);
        let api = mock_api(&server).with_open_url(Arc::new(move |url| {
            recorded.lock().expect("lock").push(url.to_string());
        }));

        let mut answers = BTreeMap::new();
        answers.insert(
            "photon-credentials".to_string(),
            serde_json::json!("portable"),
        );
        answers.insert(
            "photon-project-source".to_string(),
            serde_json::json!("create"),
        );
        answers.insert(
            "photon-project-name".to_string(),
            serde_json::json!("Agent Messages"),
        );
        answers.insert(
            "photon-phone-number".to_string(),
            serde_json::json!("+15551234567"),
        );
        let contexts = contexts(answers, portable_and_unresolved());

        let plan = prepare_photon_setup(&contexts.prepare, &api)
            .await
            .expect("prepares");
        assert_eq!(plan.photon_project_name.as_deref(), Some("Agent Messages"));

        apply_photon_setup(plan, &contexts.apply, &api)
            .await
            .expect("applies");

        assert_eq!(
            *opened.lock().expect("lock"),
            ["https://app.photon.codes/device?code=ABCD-1234"]
        );

        let env_text = std::fs::read_to_string(contexts.apply.project_root.join(".env.local"))
            .expect("read .env.local");
        assert!(env_text.contains("IMESSAGE_PROJECT_ID=photon"));
        assert!(env_text.contains("IMESSAGE_PROJECT_SECRET=secret"));
    }

    /// eve: "uses an existing dedicated project without asking for an operator number".
    #[tokio::test]
    async fn uses_an_existing_dedicated_project_without_asking_for_an_operator_number() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/projects/project-id/lines/route"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "succeed": true,
                "data": { "line": { "phoneNumber": "+15550000000" } },
            })))
            .expect(1)
            .mount(&server)
            .await;
        let api = mock_api(&server);

        let mut answers = BTreeMap::new();
        answers.insert(
            "photon-credentials".to_string(),
            serde_json::json!("portable"),
        );
        answers.insert(
            "photon-project-source".to_string(),
            serde_json::json!("existing"),
        );
        answers.insert(
            "photon-project-id".to_string(),
            serde_json::json!("project-id"),
        );
        answers.insert(
            "photon-project-secret".to_string(),
            serde_json::json!("project-secret"),
        );
        let contexts = contexts(answers, portable_and_unresolved());

        let plan = prepare_photon_setup(&contexts.prepare, &api)
            .await
            .expect("prepares");
        assert_eq!(plan.dedicated_line.as_deref(), Some("+15550000000"));
        assert_eq!(plan.phone_number, None);

        // No register-user mock is mounted, so if `apply` asked Photon to register an
        // operator number, this would fail loudly instead of silently passing.
        apply_photon_setup(plan, &contexts.apply, &api)
            .await
            .expect("applies without registering an operator number");
    }
}
