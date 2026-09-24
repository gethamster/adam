//! `registry_add` (`extension/subagents/agent/tools/registry_add.ts`).
//!
//! Local installation mutates the developer's project through `adam dev`. It may hand
//! setup-bearing items to the TUI or terminal, supports the configured registry, and reports any
//! local files that could not be restored on failure.
//!
//! Production installation mutates only the disposable proposal checkout. It is restricted to the
//! official registry, supports resumable non-secret setup and external authorization boundaries,
//! and reports paths destined for the draft pull request rather than claiming that those changes
//! are deployed.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use adam_definitions::BoxFuture;
use adam_definitions::approval::Approval;
use adam_definitions::context::CancelToken;
use adam_definitions::tool::{ToolDefinition, ToolError, ToolOutcome};
use adam_protocol::{JsonObject, JsonValue};
use adam_sandbox::env::SandboxEnv;
use adam_tools::schema::{
    array, boolean, described, loose_object, optional, required, schema_object, strict_object,
    string, string_enum,
};
use serde::{Deserialize, Serialize};

use crate::SelfModificationError;
use crate::config::{ResolvedDeployedSelfModificationConfig, ResolvedSelfModificationConfig};
use crate::extension::adam_add::{
    AdamAddOutcome, AddRunner, ProcessAddRunner, RunAdamAddInput, run_adam_add,
};
use crate::extension::classify_registry_item::{
    CatalogEntryClassification, classify_catalog_entry,
};
use crate::extension::production_registry_add::{
    InstallProductionRegistryItemInput, ProductionRegistryInstallResult,
    assert_official_registry_address, install_production_registry_item,
};
use crate::extension::subagents::agent::tools::search_registry::{
    CatalogEntry, configured_registry_index_url, load_registry_index, official_registry_index_url,
};
use crate::git::{CommandSandbox, SandboxSessionSurface};
use crate::git_workspace::read_prepared_self_modification_workspace;
use crate::mode::{SelfModificationMode, resolve_self_modification_mode};
use crate::workspace_lock::with_self_modification_workspace_lock;

/// What `adam dev` exposes to the installer (eve's `LocalDevCapability`).
pub trait LocalDevCapability: Send + Sync {
    fn app_root(&self) -> PathBuf;
    /// Whether the client can open a setup panel itself.
    fn interactive_client(&self) -> bool;
    /// Suspends the authored-source watcher (`withSuspendedSource`'s acquisition). An error
    /// means the watcher could not be paused and the authored tree must not be touched.
    fn suspend_source(&self) -> BoxFuture<'_, Result<Box<dyn SourceSuspension>, String>>;
}

/// One held suspension of the authored-source watcher.
pub trait SourceSuspension: Send {
    /// Releases the suspension. An error means the watcher could not be resumed.
    fn resume(self: Box<Self>) -> BoxFuture<'static, Result<(), String>>;
}

/// What local registry installation reports back.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LocalRegistryAddResult {
    pub address: String,
    /// `failed` carries an explicit mutation outcome instead of implying nothing changed.
    pub status: LocalRegistryAddStatus,
    pub message: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub env_vars: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_command: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub changed: Option<Vec<String>>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum LocalRegistryAddStatus {
    Installed,
    NeedsTerminal,
    Failed,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProductionRegistryAddResult {
    pub address: String,
    pub status: ProductionRegistryAddStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub completed_items: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub changed_paths: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deployment_required: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub installed: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub question: Option<JsonValue>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub user_code: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ProductionRegistryAddStatus {
    Completed,
    InputRequired,
    ExternalActionRequired,
    Failed,
    Cancelled,
}

const LOCAL_STATUSES: [&str; 3] = ["installed", "needs-terminal", "failed"];
const PRODUCTION_STATUSES: [&str; 5] = [
    "completed",
    "input-required",
    "external-action-required",
    "failed",
    "cancelled",
];

pub const LOCAL_DESCRIPTION: &str = "Install an item from the configured adam registry into this project. Items that need setup are handed to the local setup flow instead. Search first, then call this with the exact item address.";
pub const PRODUCTION_DESCRIPTION: &str = "Install an exact item from the official adam registry into the current production change proposal. If setup pauses, call this tool again with the non-secret answers and the installed state from its result. External authorization and secret binding must be completed by the developer.";

pub fn local_input_schema() -> JsonObject {
    schema_object(strict_object(&[required(
        "address",
        described(
            serde_json::json!({ "type": "string", "minLength": 1, "maxLength": 200 }),
            "Exact address of an item in the configured adam registry, for example `channel/slack` or `extension/browserbase`.",
        ),
    )]))
}

pub fn local_output_schema() -> JsonObject {
    schema_object(strict_object(&[
        required("status", string_enum(&LOCAL_STATUSES)),
        required("address", string()),
        optional("title", string()),
        optional(
            "envVars",
            described(
                array(string()),
                "Environment variables the item needs that are not set. The item is installed but will not work until the developer sets them. Never ask for or repeat their values.",
            ),
        ),
        optional(
            "reason",
            described(string(), "Why the item was not installed here."),
        ),
        optional(
            "changed",
            described(
                array(string()),
                "Project-relative paths a failed install could not restore.",
            ),
        ),
        optional(
            "nextCommand",
            described(
                string(),
                "The command that completes a `needs-terminal` item.",
            ),
        ),
        required(
            "message",
            described(string(), "One-line summary to relay to the developer."),
        ),
    ]))
}

pub fn production_input_schema() -> JsonObject {
    schema_object(strict_object(&[
        required(
            "address",
            described(
                serde_json::json!({ "type": "string", "minLength": 1, "maxLength": 200 }),
                "Exact official adam registry address, for example `channel/slack` or `extension/browserbase`.",
            ),
        ),
        optional(
            "answers",
            described(
                loose_object(&[]),
                "Non-secret answers to the setup question returned by the previous call.",
            ),
        ),
        optional(
            "installed",
            described(
                boolean(),
                "Set to true with answers when the previous input-required result installed the source.",
            ),
        ),
    ]))
}

pub fn production_output_schema() -> JsonObject {
    schema_object(strict_object(&[
        required("status", string_enum(&PRODUCTION_STATUSES)),
        required("address", string()),
        optional(
            "changedPaths",
            described(
                array(string()),
                "Repository-relative paths installed into the proposal.",
            ),
        ),
        optional("completedItems", array(string())),
        optional("deploymentRequired", boolean()),
        optional(
            "installed",
            described(
                boolean(),
                "Whether source installation completed before setup paused.",
            ),
        ),
        optional(
            "question",
            described(
                loose_object(&[]),
                "The current setup question. Supply only its non-secret answer on the next call.",
            ),
        ),
        optional("message", string()),
        optional(
            "url",
            described(
                string(),
                "External authorization URL the developer must open.",
            ),
        ),
        optional("userCode", string()),
    ]))
}

/// Names the item's declared environment variables that are not set. Naming a required variable
/// is not a secret; values are never read.
pub fn unset_env_vars(entry: &CatalogEntry, env: &dyn SandboxEnv) -> Vec<String> {
    entry
        .env_vars
        .clone()
        .unwrap_or_default()
        .into_iter()
        .filter(|name| env.var(name).is_none_or(|value| value.is_empty()))
        .collect()
}

/// The handoff a `needs-terminal` item carries. An interactive client opens the setup panel
/// itself, so its result deliberately carries no command for the model to repeat.
pub fn handoff_message(
    address: &str,
    interactive_client: bool,
    reason: &str,
    title: &str,
) -> (String, Option<String>) {
    if interactive_client {
        return (
            format!(
                "{title} was not installed by this tool. {reason} Continue in the setup panel that opens here; do not ask the developer to run another command."
            ),
            None,
        );
    }
    let next_command = format!("adam add {address}");
    (
        format!(
            "{title} was not installed. {reason} Run `{next_command}` in a terminal to finish it."
        ),
        Some(next_command),
    )
}

/// Dependencies of [`add_local_registry_item`], injectable for tests.
pub struct LocalRegistryAddDependencies<'a> {
    pub capability: Option<&'a dyn LocalDevCapability>,
    pub runner: &'a dyn AddRunner,
    pub env: &'a dyn SandboxEnv,
    pub index_url: String,
    pub now_ms: u64,
    pub abort: Option<CancelToken>,
}

/// Exported for tests; the tool's executor delegates here.
pub async fn add_local_registry_item(
    address: &str,
    dependencies: LocalRegistryAddDependencies<'_>,
) -> Result<LocalRegistryAddResult, SelfModificationError> {
    let Some(capability) = dependencies.capability else {
        return Err(SelfModificationError::new(
            "Registry items can only be installed while `adam dev` is running. Report the item address to the developer instead of installing it.",
        ));
    };

    // Shares the catalog fetch and its five-minute cache with `search_registry`, rather than
    // reading the registry index twice.
    let abort = dependencies.abort.clone().unwrap_or_default();
    let entries = load_registry_index(&dependencies.index_url, dependencies.now_ms, &abort).await?;
    let Some(entry) = entries.iter().find(|entry| entry.address == address) else {
        return Err(SelfModificationError::new(format!(
            "No item in the configured adam registry is published at \"{address}\". Check the address before trying again."
        )));
    };

    if let CatalogEntryClassification::NeedsTerminal { reason } = classify_catalog_entry(entry) {
        let (message, next_command) = handoff_message(
            address,
            capability.interactive_client(),
            &reason,
            &entry.title,
        );
        return Ok(LocalRegistryAddResult {
            address: address.to_string(),
            reason: Some(reason),
            status: LocalRegistryAddStatus::NeedsTerminal,
            title: Some(entry.title.clone()),
            message,
            next_command,
            env_vars: None,
            changed: None,
        });
    }

    let app_root = capability.app_root();
    let lock_key = format!("local:{}", app_root.display());
    let outcome = with_self_modification_workspace_lock(&lock_key, || async {
        let suspension = capability
            .suspend_source()
            .await
            .map_err(SelfModificationError::new)?;
        let outcome = run_adam_add(RunAdamAddInput {
            address,
            app_root: &app_root,
            abort: dependencies.abort.clone(),
            runner: dependencies.runner,
        })
        .await;
        suspension
            .resume()
            .await
            .map_err(SelfModificationError::new)?;
        Ok::<_, SelfModificationError>(outcome)
    })
    .await?;

    Ok(match outcome {
        AdamAddOutcome::Blocked { message } => {
            let (relay, next_command) = handoff_message(
                address,
                capability.interactive_client(),
                &message,
                &entry.title,
            );
            LocalRegistryAddResult {
                address: address.to_string(),
                reason: Some(message),
                status: LocalRegistryAddStatus::NeedsTerminal,
                title: Some(entry.title.clone()),
                message: relay,
                next_command,
                env_vars: None,
                changed: None,
            }
        }
        AdamAddOutcome::Failed { message, changed } => LocalRegistryAddResult {
            address: address.to_string(),
            status: LocalRegistryAddStatus::Failed,
            title: Some(entry.title.clone()),
            reason: Some(message.clone()),
            message,
            changed,
            env_vars: None,
            next_command: None,
        },
        AdamAddOutcome::Installed => {
            let env_vars = unset_env_vars(entry, dependencies.env);
            let message = if env_vars.is_empty() {
                format!("Installed {}.", entry.title)
            } else {
                format!(
                    "Installed {}. It will not work until {} {} set.",
                    entry.title,
                    env_vars.join(", "),
                    if env_vars.len() == 1 { "is" } else { "are" }
                )
            };
            LocalRegistryAddResult {
                address: address.to_string(),
                env_vars: Some(env_vars),
                message,
                status: LocalRegistryAddStatus::Installed,
                title: Some(entry.title.clone()),
                reason: None,
                next_command: None,
                changed: None,
            }
        }
    })
}

/// Inputs to [`add_production_registry_item`].
pub struct ProductionRegistryAddInput<'a> {
    pub address: &'a str,
    pub deployed: &'a ResolvedDeployedSelfModificationConfig,
    pub sandbox: &'a dyn CommandSandbox,
    pub workspace_key: &'a str,
    pub answers: Option<serde_json::Map<String, JsonValue>>,
    pub installed: bool,
    pub now_ms: u64,
    pub abort: Option<CancelToken>,
}

/// Installs one official item into the deployed proposal.
pub async fn add_production_registry_item(
    input: ProductionRegistryAddInput<'_>,
) -> Result<ProductionRegistryAddResult, SelfModificationError> {
    let address = input.address;
    assert_official_registry_address(address)?;
    let abort = input.abort.clone().unwrap_or_default();
    let entries = load_registry_index(&official_registry_index_url(), input.now_ms, &abort).await?;
    if !entries.iter().any(|entry| entry.address == address) {
        return Err(SelfModificationError::new(format!(
            "No official adam registry item is published at \"{address}\"."
        )));
    }
    let (deployed, sandbox) = (input.deployed, input.sandbox);
    let result = with_self_modification_workspace_lock(input.workspace_key, || async {
        let workspace = read_prepared_self_modification_workspace(
            sandbox,
            &deployed.directory,
            deployed.repository.clone(),
            &deployed.target_branch,
        )
        .await?;
        install_production_registry_item(InstallProductionRegistryItemInput {
            address,
            answers: input.answers,
            installed: input.installed,
            sandbox,
            abort: input.abort,
            workspace: &workspace,
        })
        .await
    })
    .await?;
    Ok(production_result(address, result))
}

fn production_result(
    address: &str,
    result: ProductionRegistryInstallResult,
) -> ProductionRegistryAddResult {
    let base = ProductionRegistryAddResult {
        address: address.to_string(),
        status: ProductionRegistryAddStatus::Failed,
        completed_items: None,
        changed_paths: None,
        deployment_required: None,
        installed: None,
        question: None,
        message: None,
        url: None,
        user_code: None,
    };
    match result {
        ProductionRegistryInstallResult::Completed {
            completed_items,
            changed_paths,
            deployment_required,
        } => ProductionRegistryAddResult {
            status: ProductionRegistryAddStatus::Completed,
            completed_items: Some(completed_items),
            changed_paths: Some(changed_paths),
            deployment_required: Some(deployment_required),
            ..base
        },
        ProductionRegistryInstallResult::InputRequired {
            installed,
            question,
        } => ProductionRegistryAddResult {
            status: ProductionRegistryAddStatus::InputRequired,
            installed: Some(installed),
            question: Some(question),
            ..base
        },
        ProductionRegistryInstallResult::ExternalActionRequired {
            installed,
            message,
            url,
            user_code,
        } => ProductionRegistryAddResult {
            status: ProductionRegistryAddStatus::ExternalActionRequired,
            installed: Some(installed),
            message: Some(message),
            url: Some(url),
            user_code,
            ..base
        },
        ProductionRegistryInstallResult::Failed { message } => ProductionRegistryAddResult {
            status: ProductionRegistryAddStatus::Failed,
            message: Some(message),
            ..base
        },
        ProductionRegistryInstallResult::Cancelled { message } => ProductionRegistryAddResult {
            status: ProductionRegistryAddStatus::Cancelled,
            message: Some(message),
            ..base
        },
    }
}

#[derive(Clone, Debug, Default, Deserialize)]
pub struct RegistryAddInput {
    pub address: String,
    #[serde(default)]
    pub answers: Option<serde_json::Map<String, JsonValue>>,
    #[serde(default)]
    pub installed: Option<bool>,
}

fn local_registry_add_tool(env: Arc<dyn SandboxEnv>) -> ToolDefinition {
    let mut definition = ToolDefinition::new(
        LOCAL_DESCRIPTION,
        local_input_schema(),
        Arc::new(move |input, ctx| {
            let env = env.clone();
            Box::pin(async move {
                let input: RegistryAddInput = adam_tools::parse_input(input)?;
                if input.address.is_empty() {
                    return Err(ToolError::message(
                        "address must be an exact item address from the configured adam registry.",
                    ));
                }
                let capability = crate::extension::local_dev_capability();
                let result = add_local_registry_item(
                    &input.address,
                    LocalRegistryAddDependencies {
                        capability: capability.as_deref(),
                        runner: &ProcessAddRunner,
                        env: env.as_ref(),
                        index_url: configured_registry_index_url(env.as_ref())
                            .map_err(|error| ToolError::message(error.to_string()))?,
                        now_ms: crate::extension::now_ms(),
                        abort: Some(ctx.abort().clone()),
                    },
                )
                .await
                .map_err(|error| ToolError::message(error.to_string()))?;
                Ok(ToolOutcome::Value(adam_tools::to_output(&result)?))
            })
        }),
    );
    definition.approval = Some(Approval::once());
    definition.output_schema = Some(local_output_schema());
    definition
}

fn production_registry_add_tool(
    deployed: ResolvedDeployedSelfModificationConfig,
) -> ToolDefinition {
    let mut definition = ToolDefinition::new(
        PRODUCTION_DESCRIPTION,
        production_input_schema(),
        Arc::new(move |input, ctx| {
            let deployed = deployed.clone();
            Box::pin(async move {
                let input: RegistryAddInput = adam_tools::parse_input(input)?;
                if input.address.is_empty() {
                    return Err(ToolError::message(
                        "address must be an exact item address from the official adam registry.",
                    ));
                }
                let session = ctx.get_sandbox().await.map_err(ToolError::Other)?;
                let sandbox = SandboxSessionSurface::new(session);
                let workspace_key = format!("sandbox:{}", sandbox.id());
                let result = add_production_registry_item(ProductionRegistryAddInput {
                    address: &input.address,
                    deployed: &deployed,
                    sandbox: &sandbox,
                    workspace_key: &workspace_key,
                    answers: input.answers,
                    installed: input.installed == Some(true),
                    now_ms: crate::extension::now_ms(),
                    abort: Some(ctx.abort().clone()),
                })
                .await
                .map_err(|error| ToolError::message(error.to_string()))?;
                Ok(ToolOutcome::Value(adam_tools::to_output(&result)?))
            })
        }),
    );
    definition.approval = Some(Approval::once());
    definition.output_schema = Some(production_output_schema());
    definition
}

/// The mode-appropriate `registry_add` tool, or nothing when self-modification is disabled.
pub fn resolve_registry_add_tool(
    config: &ResolvedSelfModificationConfig,
    dev: bool,
    env: Arc<dyn SandboxEnv>,
) -> Option<ToolDefinition> {
    match resolve_self_modification_mode(config, dev) {
        SelfModificationMode::Local => Some(local_registry_add_tool(env)),
        SelfModificationMode::Deployed => config.deployed.clone().map(production_registry_add_tool),
        SelfModificationMode::Disabled => None,
    }
}

/// eve's `appRoot`-keyed local lock, exposed for callers that need the same key.
pub fn local_workspace_key(app_root: &Path) -> String {
    format!("local:{}", app_root.display())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::test_support::{allow_all, deployed as deployed_config};
    use crate::config::{
        CredentialsValue, ResolvedGitHubCredentials, SelfModificationConfig,
        resolve_self_modification_config,
    };
    use crate::credentials::test_support::MapEnv;
    use crate::extension::adam_add::test_support::{COMPLETED, FakeRunner, app_root};
    use crate::extension::subagents::agent::tools::search_registry::{
        CACHE_TEST_LOCK, clear_registry_index_cache,
    };
    use parking_lot::Mutex;
    use serde_json::json;
    use std::sync::Arc as StdArc;
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    fn index() -> JsonValue {
        json!({
          "items": [
            {
              "name": "extension/browserbase",
              "title": "Browserbase",
              "envVars": { "BROWSERBASE_API_KEY": "", "BROWSERBASE_PROJECT_ID": "" },
              "files": [{ "target": "agent/extensions/browserbase.rs" }]
            },
            { "name": "channel/slack", "title": "Slack", "meta": { "adam": { "setup": { "bin": "adam" } } } },
            { "name": "channel/linear", "title": "Linear Agent", "meta": { "adam": { "setup": { "bin": "adam" } } } },
            { "name": "connection/linear", "title": "Linear MCP", "meta": { "adam": { "setup": { "bin": "adam" } } } },
            { "name": "@acme/widget", "title": "Acme Widget" }
          ]
        })
    }

    async fn index_server() -> MockServer {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/registry.json"))
            .respond_with(ResponseTemplate::new(200).set_body_json(index()))
            .mount(&server)
            .await;
        server
    }

    struct FakeCapability {
        app_root: PathBuf,
        interactive_client: bool,
        events: StdArc<Mutex<Vec<&'static str>>>,
    }

    struct SuspensionGuard(StdArc<Mutex<Vec<&'static str>>>);

    impl SourceSuspension for SuspensionGuard {
        fn resume(self: Box<Self>) -> BoxFuture<'static, Result<(), String>> {
            self.0.lock().push("resume");
            Box::pin(async { Ok(()) })
        }
    }

    impl LocalDevCapability for FakeCapability {
        fn app_root(&self) -> PathBuf {
            self.app_root.clone()
        }
        fn interactive_client(&self) -> bool {
            self.interactive_client
        }
        fn suspend_source(&self) -> BoxFuture<'_, Result<Box<dyn SourceSuspension>, String>> {
            self.events.lock().push("suspend");
            let events = self.events.clone();
            Box::pin(
                async move { Ok(Box::new(SuspensionGuard(events)) as Box<dyn SourceSuspension>) },
            )
        }
    }

    struct Harness {
        // Held for the test's lifetime; released after `Drop` clears the cache.
        _cache: tokio::sync::MutexGuard<'static, ()>,
        server: MockServer,
        root: tempfile::TempDir,
        events: StdArc<Mutex<Vec<&'static str>>>,
    }

    impl Harness {
        async fn new() -> Self {
            let cache = CACHE_TEST_LOCK.lock().await;
            clear_registry_index_cache();
            Self {
                _cache: cache,
                server: index_server().await,
                root: app_root().await,
                events: StdArc::new(Mutex::new(Vec::new())),
            }
        }

        fn capability(&self, interactive_client: bool) -> FakeCapability {
            FakeCapability {
                app_root: self.root.path().to_path_buf(),
                interactive_client,
                events: self.events.clone(),
            }
        }

        fn url(&self) -> String {
            format!("{}/registry.json", self.server.uri())
        }
    }

    impl Drop for Harness {
        fn drop(&mut self) {
            clear_registry_index_cache();
        }
    }

    #[tokio::test]
    async fn resolves_the_local_lifecycle_with_only_local_arguments_and_outcomes() {
        let config = resolve_self_modification_config(&SelfModificationConfig::default()).unwrap();
        let tool = resolve_registry_add_tool(&config, true, Arc::new(MapEnv::default())).unwrap();
        assert!(tool.description.contains("configured adam registry"));
        let input = serde_json::to_value(&tool.input_schema).unwrap();
        assert_eq!(
            input["properties"]
                .as_object()
                .unwrap()
                .keys()
                .collect::<Vec<_>>(),
            vec!["address"]
        );
        assert_eq!(input["required"], json!(["address"]));
        assert!(tool.requires_approval());
        let output = serde_json::to_value(tool.output_schema.unwrap()).unwrap();
        assert_eq!(
            output["properties"]["status"]["enum"],
            json!(LOCAL_STATUSES)
        );
    }

    #[tokio::test]
    async fn resolves_the_deployed_lifecycle_with_continuation_arguments_and_outcomes() {
        let config = resolve_self_modification_config(&SelfModificationConfig {
            deployed: Some(deployed_config()),
            ..Default::default()
        })
        .unwrap();
        let tool = resolve_registry_add_tool(&config, false, Arc::new(MapEnv::default())).unwrap();
        assert!(tool.description.contains("production change proposal"));
        let input = serde_json::to_value(&tool.input_schema).unwrap();
        let properties = input["properties"].as_object().unwrap();
        assert!(properties.contains_key("address"));
        assert!(properties.contains_key("answers"));
        assert!(properties.contains_key("installed"));
        assert_eq!(input["required"], json!(["address"]));
        let output = serde_json::to_value(tool.output_schema.unwrap()).unwrap();
        assert_eq!(
            output["properties"]["status"]["enum"],
            json!(PRODUCTION_STATUSES)
        );
    }

    #[tokio::test]
    async fn resolves_no_tool_when_self_modification_is_disabled() {
        let config = resolve_self_modification_config(&SelfModificationConfig {
            local: Some(crate::config::LocalSelfModificationConfig {
                enabled: Some(false),
            }),
            ..Default::default()
        })
        .unwrap();
        assert!(resolve_registry_add_tool(&config, true, Arc::new(MapEnv::default())).is_none());
    }

    #[tokio::test]
    async fn refuses_to_run_without_the_development_capability() {
        let harness = Harness::new().await;
        let runner = FakeRunner::new(0, COMPLETED);
        let error = add_local_registry_item(
            "extension/browserbase",
            LocalRegistryAddDependencies {
                capability: None,
                runner: &runner,
                env: &MapEnv::default(),
                index_url: harness.url(),
                now_ms: 0,
                abort: None,
            },
        )
        .await
        .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("only be installed while `adam dev` is running"),
            "{error}"
        );
    }

    #[tokio::test]
    async fn hands_a_setup_bearing_item_over_without_installing_anything() {
        let harness = Harness::new().await;
        let runner = FakeRunner::new(0, COMPLETED);
        let capability = harness.capability(false);
        let result = add_local_registry_item(
            "channel/slack",
            LocalRegistryAddDependencies {
                capability: Some(&capability),
                runner: &runner,
                env: &MapEnv::default(),
                index_url: harness.url(),
                now_ms: 0,
                abort: None,
            },
        )
        .await
        .unwrap();
        assert_eq!(result.status, LocalRegistryAddStatus::NeedsTerminal);
        assert_eq!(result.title.as_deref(), Some("Slack"));
        assert_eq!(
            result.next_command.as_deref(),
            Some("adam add channel/slack")
        );
        assert!(runner.calls().is_empty());
    }

    #[tokio::test]
    async fn returns_the_exact_installation_command_for_a_headless_handoff() {
        let harness = Harness::new().await;
        let runner = FakeRunner::new(0, COMPLETED);
        let capability = harness.capability(false);
        let result = add_local_registry_item(
            "connection/linear",
            LocalRegistryAddDependencies {
                capability: Some(&capability),
                runner: &runner,
                env: &MapEnv::default(),
                index_url: harness.url(),
                now_ms: 0,
                abort: None,
            },
        )
        .await
        .unwrap();
        assert_eq!(result.status, LocalRegistryAddStatus::NeedsTerminal);
        assert_eq!(
            result.next_command.as_deref(),
            Some("adam add connection/linear")
        );
        assert!(result.message.contains("`adam add connection/linear`"));
    }

    #[tokio::test]
    async fn leaves_the_automatically_queued_setup_to_an_interactive_client() {
        let harness = Harness::new().await;
        let runner = FakeRunner::new(0, COMPLETED);
        let capability = harness.capability(true);
        let result = add_local_registry_item(
            "channel/slack",
            LocalRegistryAddDependencies {
                capability: Some(&capability),
                runner: &runner,
                env: &MapEnv::default(),
                index_url: harness.url(),
                now_ms: 0,
                abort: None,
            },
        )
        .await
        .unwrap();
        assert_eq!(result.next_command, None);
        assert!(result.message.contains("setup panel"));
        assert!(
            result
                .message
                .contains("do not ask the developer to run another command")
        );
    }

    #[tokio::test]
    async fn installs_an_exact_item_from_a_configured_registry_without_restricting_its_address() {
        let harness = Harness::new().await;
        let runner = FakeRunner::new(
            0,
            &json!({ "version": 1, "type": "completed", "item": "@acme/widget" }).to_string(),
        );
        let capability = harness.capability(false);
        let result = add_local_registry_item(
            "@acme/widget",
            LocalRegistryAddDependencies {
                capability: Some(&capability),
                runner: &runner,
                env: &MapEnv::default(),
                index_url: harness.url(),
                now_ms: 0,
                abort: None,
            },
        )
        .await
        .unwrap();
        assert_eq!(result.status, LocalRegistryAddStatus::Installed);
        assert!(runner.calls()[0].1.contains(&"@acme/widget".to_string()));
    }

    #[tokio::test]
    async fn rejects_an_address_the_registry_does_not_publish() {
        let harness = Harness::new().await;
        let runner = FakeRunner::new(0, COMPLETED);
        let capability = harness.capability(false);
        let error = add_local_registry_item(
            "channel/nonexistent",
            LocalRegistryAddDependencies {
                capability: Some(&capability),
                runner: &runner,
                env: &MapEnv::default(),
                index_url: harness.url(),
                now_ms: 0,
                abort: None,
            },
        )
        .await
        .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("No item in the configured adam registry is published"),
            "{error}"
        );
    }

    #[tokio::test]
    async fn installs_a_no_setup_item_with_a_fixed_argv_and_reports_unset_env_vars() {
        let harness = Harness::new().await;
        let runner = FakeRunner::new(0, &format!("Something from the registry\n{COMPLETED}\n"));
        let capability = harness.capability(false);
        let result = add_local_registry_item(
            "extension/browserbase",
            LocalRegistryAddDependencies {
                capability: Some(&capability),
                runner: &runner,
                env: &MapEnv::default(),
                index_url: harness.url(),
                now_ms: 0,
                abort: None,
            },
        )
        .await
        .unwrap();
        assert_eq!(result.status, LocalRegistryAddStatus::Installed);
        assert_eq!(
            result.env_vars.as_deref(),
            Some(
                [
                    "BROWSERBASE_API_KEY".to_string(),
                    "BROWSERBASE_PROJECT_ID".to_string()
                ]
                .as_slice()
            )
        );
        assert!(result.message.contains("BROWSERBASE_API_KEY"));
        assert_eq!(harness.events.lock().as_slice(), &["suspend", "resume"]);
        let calls = runner.calls();
        assert_eq!(calls.len(), 1);
        assert_eq!(
            calls[0].1,
            vec![
                "add",
                "extension/browserbase",
                "--non-interactive",
                "--skip-setup"
            ]
        );
        assert_eq!(calls[0].2, harness.root.path());
    }

    #[tokio::test]
    async fn does_not_relay_child_output_when_the_child_does_not_report_completion() {
        let harness = Harness::new().await;
        let runner = FakeRunner::new(1, "secret-child-output\n");
        let capability = harness.capability(false);
        let result = add_local_registry_item(
            "extension/browserbase",
            LocalRegistryAddDependencies {
                capability: Some(&capability),
                runner: &runner,
                env: &MapEnv::default(),
                index_url: harness.url(),
                now_ms: 0,
                abort: None,
            },
        )
        .await
        .unwrap();
        assert_eq!(result.status, LocalRegistryAddStatus::Failed);
        assert!(
            result
                .message
                .contains("may have partially changed the project")
        );
        assert!(!result.message.contains("secret-child-output"));
    }

    #[tokio::test]
    async fn hands_over_an_install_the_child_reports_as_blocked() {
        let harness = Harness::new().await;
        let runner = FakeRunner::new(
            2,
            &json!({
                "version": 1,
                "type": "blocked",
                "item": "extension/browserbase",
                "message": "Setup needs an answer."
            })
            .to_string(),
        );
        let capability = harness.capability(false);
        let result = add_local_registry_item(
            "extension/browserbase",
            LocalRegistryAddDependencies {
                capability: Some(&capability),
                runner: &runner,
                env: &MapEnv::default(),
                index_url: harness.url(),
                now_ms: 0,
                abort: None,
            },
        )
        .await
        .unwrap();
        assert_eq!(result.status, LocalRegistryAddStatus::NeedsTerminal);
        assert_eq!(
            result.reason.as_deref(),
            Some(
                "Installing extension/browserbase stopped for input that only a terminal can supply."
            )
        );
        assert!(!result.message.contains("Setup needs an answer."));
    }

    #[test]
    fn names_only_the_variables_that_are_not_set() {
        let entry = CatalogEntry {
            address: "extension/browserbase".into(),
            env_vars: Some(vec!["A".into(), "B".into()]),
            title: "Browserbase".into(),
            ..Default::default()
        };
        assert_eq!(
            unset_env_vars(&entry, &MapEnv::with("A", "value")),
            vec!["B".to_string()]
        );
        let mut both = MapEnv::with("A", "value");
        both.0.insert("B".into(), "value".into());
        assert!(unset_env_vars(&entry, &both).is_empty());
        let mut empty_a = MapEnv::with("A", "");
        empty_a.0.insert("B".into(), "value".into());
        assert_eq!(unset_env_vars(&entry, &empty_a), vec!["A".to_string()]);
        assert!(
            unset_env_vars(
                &CatalogEntry {
                    address: "channel/linear".into(),
                    title: "Linear Agent".into(),
                    ..Default::default()
                },
                &MapEnv::default()
            )
            .is_empty()
        );
    }

    #[test]
    fn names_the_shell_command_with_no_interactive_client() {
        let (message, next_command) =
            handoff_message("channel/slack", false, "It declares a setup flow.", "Slack");
        assert!(message.contains("`adam add channel/slack`"));
        assert_eq!(next_command.as_deref(), Some("adam add channel/slack"));
    }

    #[test]
    fn directs_an_interactive_client_to_the_automatically_opened_setup_panel() {
        let (message, next_command) =
            handoff_message("channel/slack", true, "It declares a setup flow.", "Slack");
        assert!(message.contains("setup panel"));
        assert_eq!(next_command, None);
    }

    #[test]
    fn projects_every_production_outcome_shape() {
        let completed = production_result(
            "channel/slack",
            ProductionRegistryInstallResult::Completed {
                completed_items: vec!["channel/slack".into()],
                changed_paths: vec!["agent/channels/slack.rs".into()],
                deployment_required: true,
            },
        );
        assert_eq!(completed.status, ProductionRegistryAddStatus::Completed);
        assert_eq!(completed.deployment_required, Some(true));

        let external = production_result(
            "channel/slack",
            ProductionRegistryInstallResult::ExternalActionRequired {
                installed: true,
                message: "Authorize.".into(),
                url: "https://example.com".into(),
                user_code: Some("ABCD".into()),
            },
        );
        assert_eq!(
            external.status,
            ProductionRegistryAddStatus::ExternalActionRequired
        );
        assert_eq!(external.user_code.as_deref(), Some("ABCD"));

        let cancelled = production_result(
            "channel/slack",
            ProductionRegistryInstallResult::Cancelled {
                message: "cancelled".into(),
            },
        );
        assert_eq!(cancelled.status, ProductionRegistryAddStatus::Cancelled);
    }

    #[test]
    fn keeps_the_local_workspace_key_stable() {
        assert_eq!(
            local_workspace_key(Path::new("/workspace/agent")),
            "local:/workspace/agent"
        );
    }

    #[test]
    fn the_pat_credential_shape_is_still_reachable() {
        // Guards the resolved-credential projection the production tool clones.
        let deployed = ResolvedDeployedSelfModificationConfig {
            authorize: allow_all(),
            credentials: ResolvedGitHubCredentials::Pat,
            directory: ".".into(),
            repository: crate::config::GitHubRepository {
                owner: "acme".into(),
                repo: "agent".into(),
            },
            target_branch: "main".into(),
        };
        assert!(deployed.credentials.is_pat());
        assert!(matches!(CredentialsValue::pat(), CredentialsValue::Pat(_)));
    }
}
