//! The packaged `adam/self-modification` extension (`extension/extension.ts` and its tree).
//!
//! `self_modification(config)` is what a consumer's `agent/extensions/self-modification.rs`
//! exports. It validates the mount configuration eagerly — like `defineExtension({ config })`
//! does through zod — and returns a [`MountedSelfModification`], the bound mount every other
//! module in this crate reads its policy from.

use std::sync::{Arc, LazyLock};

use adam_definitions::extension::{ExtensionPackage, MountedExtension};
use adam_definitions::instructions::InstructionsDefinition;
use adam_definitions::sandbox::{SandboxBackend, SandboxDefinition};
use adam_definitions::subagent::DynamicSubagentResult;
use adam_definitions::tool::ToolDefinition;
use adam_protocol::{JsonObject, JsonValue};
use adam_sandbox::env::{ProcessSandboxEnv, SandboxEnv};
use adam_tools::schema::{
    boolean, described, optional, schema_object, strict_object, string, string_enum,
};
use parking_lot::Mutex;

use crate::SelfModificationError;
use crate::config::{
    ResolvedSelfModificationConfig, SelfModificationConfig, SelfModificationConfigError,
    resolve_self_modification_config,
};
use crate::mode::{SelfModificationMode, is_self_modification_dev, resolve_self_modification_mode};

pub mod adam_add;
pub mod classify_registry_item;
pub mod production_registry_add;
pub mod subagents;

use subagents::agent::agent::{SelfModificationAgentOptions, define_self_modification_agent};
use subagents::agent::instructions::{
    InvocationKind, TraceReference, render_self_modification_instructions,
};
use subagents::agent::sandbox::define_self_modification_sandbox;
use subagents::agent::tools::{edit_file, publish, registry_add, search_models, search_registry};

/// The mount namespace every contributed tool is qualified with.
pub const SELF_MODIFICATION_EXTENSION_NAMESPACE: &str = "self-modification";

/// Wall-clock milliseconds. The one place this crate reads the clock outside an injected seam;
/// every function that needs a timestamp takes it as an argument so tests stay deterministic.
pub fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|elapsed| elapsed.as_millis() as u64)
        .unwrap_or_default()
}

type SharedCapability = Arc<dyn registry_add::LocalDevCapability>;

static LOCAL_DEV_CAPABILITY: LazyLock<Mutex<Option<SharedCapability>>> =
    LazyLock::new(|| Mutex::new(None));

/// Installs the development capability (`adam dev` calls this at startup). eve reads the same
/// handle through `getLocalDevCapability()`.
pub fn set_local_dev_capability(capability: Option<SharedCapability>) {
    *LOCAL_DEV_CAPABILITY.lock() = capability;
}

/// The installed development capability, if `adam dev` is running.
pub fn local_dev_capability() -> Option<SharedCapability> {
    LOCAL_DEV_CAPABILITY.lock().clone()
}

/// The JSON Schema of the mount configuration (eve's `selfModificationConfigSchema`). The two
/// function-valued fields — `deployed.authorize` and a credential provider — cannot be JSON and
/// are validated by [`resolve_self_modification_config`] instead.
pub fn self_modification_config_schema() -> JsonObject {
    schema_object(strict_object(&[
        optional(
            "model",
            described(
                string(),
                "Model used by the self-modification subagent; defaults to the effective parent model.",
            ),
        ),
        optional(
            "reasoning",
            described(
                string_enum(&[
                    "provider-default",
                    "none",
                    "minimal",
                    "low",
                    "medium",
                    "high",
                    "xhigh",
                ]),
                "Reasoning effort used by the self-modification subagent.",
            ),
        ),
        optional("local", strict_object(&[optional("enabled", boolean())])),
        optional(
            "deployed",
            strict_object(&[
                optional(
                    "source",
                    strict_object(&[optional(
                        "git",
                        strict_object(&[
                            optional("repository", string()),
                            optional("directory", string()),
                        ]),
                    )]),
                ),
                optional("target", strict_object(&[optional("branch", string())])),
            ]),
        ),
    ]))
}

/// A validated mount: the authored configuration plus its resolved policy.
#[derive(Clone)]
pub struct MountedSelfModification {
    pub config: SelfModificationConfig,
    pub resolved: ResolvedSelfModificationConfig,
    env: Arc<dyn SandboxEnv>,
}

impl std::fmt::Debug for MountedSelfModification {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MountedSelfModification")
            .field("config", &self.config)
            .field("resolved", &self.resolved)
            .finish()
    }
}

impl MountedSelfModification {
    /// Overrides the injected environment (tests, and any host that does not read `std::env`).
    pub fn with_env(mut self, env: Arc<dyn SandboxEnv>) -> Self {
        self.env = env;
        self
    }

    pub fn env(&self) -> &Arc<dyn SandboxEnv> {
        &self.env
    }

    pub fn mode(&self) -> SelfModificationMode {
        resolve_self_modification_mode(&self.resolved, is_self_modification_dev(self.env.as_ref()))
    }

    /// The tools this mount contributes, by their eve names. `publish` is deployed-only and
    /// `registry_add` changes shape between modes; the other three are identical in both.
    pub fn tools(&self) -> Vec<(&'static str, ToolDefinition)> {
        let mut tools: Vec<(&'static str, ToolDefinition)> = Vec::new();
        match self.mode() {
            SelfModificationMode::Disabled => return tools,
            SelfModificationMode::Local | SelfModificationMode::Deployed => {}
        }
        tools.push(("edit_file", edit_file::edit_file()));
        tools.push((
            "search_registry",
            search_registry::search_registry(self.env.clone()),
        ));
        tools.push(("search_models", search_models::search_models()));
        if let Some(tool) = registry_add::resolve_registry_add_tool(
            &self.resolved,
            is_self_modification_dev(self.env.as_ref()),
            self.env.clone(),
        ) {
            tools.push(("registry_add", tool));
        }
        if self.mode() == SelfModificationMode::Deployed
            && let Some(deployed) = self.resolved.deployed.clone()
        {
            tools.push(("publish", publish::publish(deployed, self.env.clone())));
        }
        tools
    }

    /// The subagent's instructions for one `session.started` event.
    pub fn instructions(
        &self,
        invocation: InvocationKind,
        trace: Option<&TraceReference>,
    ) -> Option<InstructionsDefinition> {
        render_self_modification_instructions(self.mode(), invocation, trace)
    }

    /// The dynamic subagent this mount contributes.
    pub fn subagent(&self) -> adam_definitions::dynamic::DynamicDefinition<DynamicSubagentResult> {
        define_self_modification_agent(
            self.resolved.clone(),
            SelfModificationAgentOptions {
                model: self.config.model.clone(),
                reasoning: self.config.reasoning.clone(),
            },
            self.env.clone(),
        )
    }

    /// The subagent's sandbox.
    pub fn sandbox(
        &self,
        backend: Option<Arc<dyn SandboxBackend>>,
        app_root: Option<std::path::PathBuf>,
    ) -> Result<SandboxDefinition, SelfModificationError> {
        define_self_modification_sandbox(self.resolved.clone(), backend, app_root, self.env.clone())
    }

    /// The JSON half of the mount configuration, as `MountedExtension::config_json` carries it.
    pub fn config_json(&self) -> JsonValue {
        let mut value = serde_json::Map::new();
        if let Some(model) = &self.config.model {
            value.insert("model".into(), JsonValue::String(model.clone()));
        }
        if let Some(reasoning) = &self.config.reasoning {
            value.insert("reasoning".into(), JsonValue::String(reasoning.clone()));
        }
        if let Some(local) = &self.config.local {
            value.insert(
                "local".into(),
                serde_json::to_value(local).unwrap_or(JsonValue::Null),
            );
        }
        if let Some(deployed) = &self.config.deployed {
            let mut block = serde_json::Map::new();
            if let Some(source) = &deployed.source {
                block.insert(
                    "source".into(),
                    serde_json::to_value(source).unwrap_or(JsonValue::Null),
                );
            }
            if let Some(target) = &deployed.target {
                block.insert(
                    "target".into(),
                    serde_json::to_value(target).unwrap_or(JsonValue::Null),
                );
            }
            value.insert("deployed".into(), JsonValue::Object(block));
        }
        JsonValue::Object(value)
    }

    /// Bridges to the compiler-facing mount value. The `ExtensionPackage` (discovery manifest,
    /// linked nodes) is produced by the build tier; this attaches the bound configuration to it.
    pub fn into_mounted_extension(self, package: &'static ExtensionPackage) -> MountedExtension {
        MountedExtension {
            package,
            config_json: self.config_json(),
            config: Arc::new(self),
        }
    }
}

/// Mounts the packaged self-modification extension. Validates eagerly, exactly as
/// `defineExtension({ config })` does.
pub fn self_modification(
    config: SelfModificationConfig,
) -> Result<MountedSelfModification, SelfModificationConfigError> {
    let resolved = resolve_self_modification_config(&config)?;
    Ok(MountedSelfModification {
        config,
        resolved,
        env: Arc::new(ProcessSandboxEnv),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::test_support::{StaticProvider, allow_all, deployed as deployed_config};
    use crate::config::{
        CredentialsValue, DeployedSelfModificationConfig, GitHubCredentialCapability,
        GitHubCredentialRequest, GitHubRepository, LocalSelfModificationConfig,
        ResolvedGitHubCredentials,
    };
    use crate::credentials::test_support::MapEnv;
    use crate::mode::SELF_MODIFICATION_DEV_ENV;

    fn dev() -> Arc<dyn SandboxEnv> {
        Arc::new(MapEnv::with(SELF_MODIFICATION_DEV_ENV, "1"))
    }

    #[test]
    fn accepts_the_same_static_model_and_reasoning_values_as_agent_configuration() {
        let mount = self_modification(SelfModificationConfig {
            model: Some("provider/model".into()),
            reasoning: Some("high".into()),
            ..Default::default()
        })
        .unwrap();
        assert_eq!(mount.config.model.as_deref(), Some("provider/model"));
        assert_eq!(mount.config.reasoning.as_deref(), Some("high"));
        assert_eq!(
            mount.config_json()["model"],
            JsonValue::String("provider/model".into())
        );
    }

    #[test]
    fn rejects_invalid_deployed_configuration_at_mount_time() {
        let mut block = deployed_config();
        block.credentials = None;
        let error = self_modification(SelfModificationConfig {
            deployed: Some(block),
            ..Default::default()
        })
        .unwrap_err();
        assert!(error.to_string().contains("must explicitly configure"));
    }

    #[tokio::test]
    async fn preserves_application_supplied_credential_providers() {
        let mount = self_modification(SelfModificationConfig {
            deployed: Some(DeployedSelfModificationConfig::new(
                "github.com/acme/agent",
                ".",
                "main",
                allow_all(),
                CredentialsValue::provider(Arc::new(StaticProvider("github-token".into()))),
            )),
            ..Default::default()
        })
        .unwrap();
        let ResolvedGitHubCredentials::Provider(provider) =
            &mount.resolved.deployed.as_ref().unwrap().credentials
        else {
            panic!("expected a credential provider");
        };
        assert_eq!(
            provider
                .resolve(GitHubCredentialRequest {
                    capability: GitHubCredentialCapability::Publish,
                    repository: GitHubRepository {
                        owner: "acme".into(),
                        repo: "agent".into()
                    },
                })
                .await
                .unwrap(),
            "github-token"
        );
    }

    #[test]
    fn contributes_eves_tool_names_in_local_mode() {
        let mount = self_modification(SelfModificationConfig::default())
            .unwrap()
            .with_env(dev());
        assert_eq!(mount.mode(), SelfModificationMode::Local);
        let names: Vec<&str> = mount.tools().iter().map(|(name, _)| *name).collect();
        assert_eq!(
            names,
            vec![
                "edit_file",
                "search_registry",
                "search_models",
                "registry_add"
            ]
        );
    }

    #[test]
    fn contributes_publish_only_in_deployed_mode() {
        let mount = self_modification(SelfModificationConfig {
            deployed: Some(deployed_config()),
            ..Default::default()
        })
        .unwrap()
        .with_env(Arc::new(MapEnv::default()));
        assert_eq!(mount.mode(), SelfModificationMode::Deployed);
        let names: Vec<&str> = mount.tools().iter().map(|(name, _)| *name).collect();
        assert_eq!(
            names,
            vec![
                "edit_file",
                "search_registry",
                "search_models",
                "registry_add",
                "publish"
            ]
        );
    }

    #[test]
    fn contributes_nothing_when_disabled() {
        let mount = self_modification(SelfModificationConfig {
            local: Some(LocalSelfModificationConfig {
                enabled: Some(false),
            }),
            ..Default::default()
        })
        .unwrap()
        .with_env(dev());
        assert_eq!(mount.mode(), SelfModificationMode::Disabled);
        assert!(mount.tools().is_empty());
        assert!(mount.instructions(InvocationKind::Subagent, None).is_none());
    }

    #[test]
    fn rejects_an_invalid_reasoning_value_in_the_published_schema() {
        // eve's `it.each` "rejects invalid agent options: %j" also covers `{ model: 42 }`,
        // `{ model: {...} }`, and `{ reasoning: {} }`; those are shape violations `zod` rejects
        // at parse time but adam's typed `SelfModificationConfig` (plain `Option<String>` fields)
        // already makes unrepresentable at compile time, so only the closed-enum case ports.
        let schema = serde_json::to_value(self_modification_config_schema()).unwrap();
        let reasoning_enum = schema["properties"]["reasoning"]["enum"]
            .as_array()
            .unwrap();
        let values: Vec<&str> = reasoning_enum
            .iter()
            .map(|value| value.as_str().unwrap())
            .collect();
        assert_eq!(
            values,
            vec![
                "provider-default",
                "none",
                "minimal",
                "low",
                "medium",
                "high",
                "xhigh",
            ]
        );
        assert!(!values.contains(&"maximum"));
    }

    #[test]
    fn publishes_a_json_schema_for_the_serializable_configuration() {
        let schema = serde_json::to_value(self_modification_config_schema()).unwrap();
        let properties = schema["properties"].as_object().unwrap();
        assert!(properties.contains_key("model"));
        assert!(properties.contains_key("local"));
        assert!(properties.contains_key("deployed"));
        // `authorize` and the credential provider are functions; they are never JSON.
        assert!(
            !schema["properties"]["deployed"]["properties"]
                .as_object()
                .unwrap()
                .contains_key("authorize")
        );
    }

    #[test]
    fn projects_the_deployed_configuration_into_config_json() {
        let mount = self_modification(SelfModificationConfig {
            deployed: Some(deployed_config()),
            ..Default::default()
        })
        .unwrap();
        let json = mount.config_json();
        assert_eq!(
            json["deployed"]["source"]["git"]["repository"],
            JsonValue::String("github.com/vercel/eve".into())
        );
        assert_eq!(
            json["deployed"]["target"]["branch"],
            JsonValue::String("main".into())
        );
        assert!(json["deployed"].get("credentials").is_none());
    }

    #[test]
    fn exposes_the_development_capability_through_a_process_handle() {
        assert!(local_dev_capability().is_none());
        set_local_dev_capability(None);
        assert!(local_dev_capability().is_none());
    }
}
