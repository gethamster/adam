//! Builds and (un)installs Buzz's custom harness definition for adam
//! (`eve-buzz-acp-adapter/src/harness.ts`).

use std::path::{Path, PathBuf};

use serde::Serialize;
use serde_json::{Map, Value as JsonValue};

use crate::environment::SHARED_PRINCIPAL_OPT_IN;

/// One Buzz custom harness definition: how Buzz launches this adapter for a given agent.
#[derive(Debug, Clone, Serialize)]
pub struct HarnessDefinition {
    pub id: String,
    pub label: String,
    pub command: String,
    pub args: Vec<String>,
    pub env: Map<String, JsonValue>,
    #[serde(rename = "installInstructionsUrl")]
    pub install_instructions_url: String,
    #[serde(rename = "installHint")]
    pub install_hint: String,
}

/// Options for [`build_harness_definition`].
pub struct BuildHarnessDefinitionOptions<'a> {
    pub buzz_cli: &'a str,
    pub cli_path: &'a str,
    pub model_id: &'a str,
    pub exe_path: &'a str,
    pub target: Option<&'a str>,
    pub app_directory: Option<&'a str>,
    pub allow_shared_principal: bool,
}

/// Builds the harness definition Buzz stores and later launches, matching eve's
/// `buildHarnessDefinition`. Renamed from eve's `id: "eve-buzz-acp-adapter"` / `label: "eve"`:
/// these are adapter-defined identifiers Buzz displays and stores, not `/eve/v1` wire names.
pub fn build_harness_definition(options: BuildHarnessDefinitionOptions<'_>) -> HarnessDefinition {
    let mut env = Map::new();
    env.insert(
        "BUZZ_CLI".to_string(),
        JsonValue::String(options.buzz_cli.to_string()),
    );
    env.insert(
        "ADAM_MODEL_ID".to_string(),
        JsonValue::String(options.model_id.to_string()),
    );
    if let Some(app_directory) = options.app_directory {
        env.insert(
            "ADAM_APP_DIR".to_string(),
            JsonValue::String(app_directory.to_string()),
        );
    }
    if options.allow_shared_principal {
        env.insert(
            SHARED_PRINCIPAL_OPT_IN.to_string(),
            JsonValue::String("1".to_string()),
        );
    }

    let mut args = vec![options.cli_path.to_string()];
    if let Some(target) = options.target {
        args.push(target.to_string());
    }

    HarnessDefinition {
        id: "adam-acp-buzz".to_string(),
        label: "adam".to_string(),
        command: options.exe_path.to_string(),
        args,
        env,
        install_instructions_url:
            "https://github.com/andrewsomervell/adam/tree/main/crates/adam-acp-buzz#readme"
                .to_string(),
        install_hint: "Install adam-acp-buzz, then run `adam-acp-buzz install`.".to_string(),
    }
}

/// Where Buzz looks for custom harness definitions, matching eve's `defaultHarnessDirectory`.
pub fn default_harness_directory(
    environment: &std::collections::HashMap<String, String>,
    platform: &str,
) -> Result<PathBuf, String> {
    if let Some(directory) = environment.get("BUZZ_CUSTOM_HARNESS_DIR") {
        return Ok(PathBuf::from(directory));
    }
    if platform == "macos" {
        let home = std::env::var("HOME").map_err(|_| "HOME is not set".to_string())?;
        return Ok(PathBuf::from(home)
            .join("Library")
            .join("Application Support")
            .join("xyz.block.buzz.app")
            .join("custom_harnesses"));
    }
    Err("Set BUZZ_CUSTOM_HARNESS_DIR to the Buzz custom_harnesses directory".to_string())
}

/// Writes `definition` under `directory`, matching eve's `installHarness` (0o600 permissions on
/// Unix — the file may carry a shared-principal opt-in flag, never a credential, but is kept
/// private regardless).
pub async fn install_harness(
    directory: &Path,
    definition: &HarnessDefinition,
) -> Result<PathBuf, crate::BoxError> {
    tokio::fs::create_dir_all(directory).await?;
    let path = directory.join(format!("{}.json", definition.id));
    let contents = format!("{}\n", serde_json::to_string_pretty(definition)?);
    tokio::fs::write(&path, contents.as_bytes()).await?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let permissions = std::fs::Permissions::from_mode(0o600);
        tokio::fs::set_permissions(&path, permissions).await?;
    }
    Ok(path)
}

/// Removes the installed harness definition, matching eve's `uninstallHarness`.
pub async fn uninstall_harness(directory: &Path) -> Result<PathBuf, crate::BoxError> {
    let path = directory.join("adam-acp-buzz.json");
    let _ = tokio::fs::remove_file(&path).await;
    Ok(path)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn uses_absolute_launch_metadata_and_stores_no_credentials() {
        let definition = build_harness_definition(BuildHarnessDefinitionOptions {
            buzz_cli: "/Applications/Buzz.app/Contents/MacOS/buzz",
            cli_path: "/opt/adam-acp-buzz/bin/adam-acp-buzz",
            model_id: "anthropic/claude-sonnet-5",
            exe_path: "/opt/adam-acp-buzz/bin/adam-acp-buzz",
            target: Some("https://agent.example.com"),
            app_directory: None,
            allow_shared_principal: false,
        });

        assert_eq!(definition.id, "adam-acp-buzz");
        assert_eq!(definition.label, "adam");
        assert_eq!(definition.command, "/opt/adam-acp-buzz/bin/adam-acp-buzz");
        assert_eq!(
            definition.args,
            vec![
                "/opt/adam-acp-buzz/bin/adam-acp-buzz".to_string(),
                "https://agent.example.com".to_string()
            ]
        );
        assert_eq!(
            definition.env.get("BUZZ_CLI").unwrap(),
            "/Applications/Buzz.app/Contents/MacOS/buzz"
        );
        assert_eq!(
            definition.env.get("ADAM_MODEL_ID").unwrap(),
            "anthropic/claude-sonnet-5"
        );
        let serialized = serde_json::to_string(&definition).unwrap();
        assert!(!serialized.to_uppercase().contains("PRIVATE"));
        assert!(!serialized.to_uppercase().contains("TOKEN"));
        assert!(!serialized.to_uppercase().contains("AUTH"));
    }

    #[test]
    fn records_an_explicit_shared_principal_opt_in() {
        let definition = build_harness_definition(BuildHarnessDefinitionOptions {
            buzz_cli: "buzz",
            cli_path: "/connector",
            model_id: "model",
            exe_path: "/connector",
            target: None,
            app_directory: None,
            allow_shared_principal: true,
        });
        assert_eq!(definition.env.get(SHARED_PRINCIPAL_OPT_IN).unwrap(), "1");
    }

    #[test]
    fn pins_a_local_application_directory() {
        let definition = build_harness_definition(BuildHarnessDefinitionOptions {
            buzz_cli: "buzz",
            cli_path: "/connector",
            model_id: "model",
            exe_path: "/connector",
            target: None,
            app_directory: Some("/workspace/weather"),
            allow_shared_principal: false,
        });
        assert_eq!(definition.env.len(), 3);
        assert_eq!(
            definition.env.get("ADAM_APP_DIR").unwrap(),
            "/workspace/weather"
        );
    }
}
