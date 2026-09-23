//! Scaffolds `agent/connections/<slug>.rs` (eve
//! `setup/scaffold/update/connections.ts`).
//!
//! eve's `renderMcpTemplate`/`renderOpenApiTemplate` inline string templates
//! have no direct port here: rendering a connection module's Rust source is
//! `crate::codegen::render_connection`'s job — it renders the MCP/OpenAPI
//! Jinja templates (`adam::connection!` macro body plus auth shims) via
//! `minijinja` (see this module's [`RenderConnectionModule`] doc for how it's
//! wired in here). This module keeps everything around that call: which file
//! to write, whether to skip an existing one, which env placeholders a
//! static-key connection needs seeded, and — per
//! `crate::scaffold::version_tokens`'s doc comment — that adam-oauth-broker
//! connections need no `@vercel/connect`-style dependency addition, unlike
//! eve's `ensureConnectDependency`.

use std::path::{Path, PathBuf};

use crate::path_exists::path_exists;
use crate::scaffold::connections::catalog::{
    ConnectionAuthSpec, ConnectionEndpoint, ConnectionProtocol, ConnectionSource,
    endpoint_for_protocol,
};
use crate::scaffold::files::{WriteFileOptions, write_text_file};
use crate::scaffold::update::channels::ManifestMutation;
use crate::scaffold::update::module_files::{
    get_supported_module_base_name, matches_supported_module_base_name,
};
use crate::{SetupError, SetupResult};

const USER_AUTHORED_CONNECTION_DIR: &str = "agent/connections";
const ENV_LOCAL_FILE: &str = ".env.local";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConnectionMutationAction {
    Created,
    Overwritten,
    Skipped,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConnectionMutationResult {
    pub slug: String,
    pub protocol: ConnectionProtocol,
    pub action: ConnectionMutationAction,
    /// Absolute path of the connection module.
    pub file_path: PathBuf,
    pub files_written: Vec<PathBuf>,
    pub files_overwritten: Vec<PathBuf>,
    pub files_skipped: Vec<PathBuf>,
    pub manifest_updated: Vec<ManifestMutation>,
    /// Env keys appended to `.env.local` (empty when none were added).
    pub env_keys_added: Vec<String>,
    /// Env keys the user must populate for this connection.
    pub env_keys_required: Vec<String>,
}

/// What a connection module renderer needs to know.
pub struct ConnectionRenderInput<'a> {
    pub protocol: ConnectionProtocol,
    pub endpoint: &'a ConnectionEndpoint,
    pub description: &'a str,
    pub auth: &'a ConnectionAuthSpec,
}

/// Renders `agent/connections/<slug>.rs`'s Rust source. The real
/// implementation is `crate::codegen::render_connection`; its signature
/// (`&ConnectionCodegen -> Result<String, minijinja::Error>`) doesn't match
/// this type, so callers adapt it and inject it here as a function pointer
/// rather than this module calling it directly — that keeps this module
/// decoupled from `crate::codegen`'s own dependencies and lets
/// [`ensure_connection`] be unit-tested with a fake renderer.
pub type RenderConnectionModule = fn(&ConnectionRenderInput<'_>) -> SetupResult<String>;

/// Options for [`ensure_connection`].
pub struct EnsureConnectionOptions<'a> {
    pub project_root: &'a Path,
    /// File name / connection name. Defaults to `entry.slug()`.
    pub slug: Option<&'a str>,
    /// Protocol resolved by the flow before scaffolding.
    pub protocol: ConnectionProtocol,
    pub entry: &'a dyn ConnectionSource,
    pub force: bool,
    pub render_connection: RenderConnectionModule,
}

fn env_keys_for_auth(auth: &ConnectionAuthSpec) -> Vec<String> {
    match auth {
        ConnectionAuthSpec::BearerEnv { env_var } => vec![env_var.clone()],
        ConnectionAuthSpec::Header { headers } => headers
            .iter()
            .map(|header| header.env_var.clone())
            .collect(),
        ConnectionAuthSpec::Connect { .. } | ConnectionAuthSpec::None => Vec::new(),
    }
}

fn env_key_present(source: &str, key: &str) -> bool {
    source.lines().any(|line| {
        let trimmed = line
            .trim_start()
            .strip_prefix("export ")
            .unwrap_or(line.trim_start());
        trimmed
            .strip_prefix(key)
            .is_some_and(|rest| rest.trim_start().starts_with('='))
    })
}

async fn seed_env_placeholders(env_path: &Path, keys: &[String]) -> SetupResult<Vec<String>> {
    if keys.is_empty() {
        return Ok(Vec::new());
    }
    let current = if path_exists(env_path).await {
        tokio::fs::read_to_string(env_path)
            .await
            .map_err(|error| SetupError::io(format!("read {}", env_path.display()), error))?
    } else {
        String::new()
    };
    let missing: Vec<String> = keys
        .iter()
        .filter(|key| !env_key_present(&current, key))
        .cloned()
        .collect();
    if missing.is_empty() {
        return Ok(Vec::new());
    }
    let needs_newline = !current.is_empty() && !current.ends_with('\n');
    let mut appended = String::new();
    if needs_newline {
        appended.push('\n');
    }
    for key in &missing {
        appended.push_str(key);
        appended.push_str("=\n");
    }
    let next = format!("{current}{appended}");
    tokio::fs::write(env_path, next)
        .await
        .map_err(|error| SetupError::io(format!("write {}", env_path.display()), error))?;
    Ok(missing)
}

/// Scaffolds `agent/connections/<slug>.rs` from a catalog entry or custom
/// input (eve `ensureConnection`).
pub async fn ensure_connection(
    options: EnsureConnectionOptions<'_>,
) -> SetupResult<ConnectionMutationResult> {
    let slug = options.slug.unwrap_or(options.entry.slug()).to_string();
    let auth = options.entry.auth();
    let endpoint = endpoint_for_protocol(options.entry, options.protocol).ok_or_else(|| {
        let missing = if options.protocol == ConnectionProtocol::Mcp {
            "mcp.url"
        } else {
            "openapi.spec"
        };
        SetupError::message(format!(
            "Connection \"{slug}\" is missing a {missing} endpoint for its \"{:?}\" protocol.",
            options.protocol
        ))
    })?;

    let file_path = options
        .project_root
        .join(USER_AUTHORED_CONNECTION_DIR)
        .join(format!("{slug}.rs"));
    let env_keys_required = env_keys_for_auth(auth);
    let file_already_exists = path_exists(&file_path).await;

    if !options.force && file_already_exists {
        return Ok(ConnectionMutationResult {
            slug,
            protocol: options.protocol,
            action: ConnectionMutationAction::Skipped,
            file_path: file_path.clone(),
            files_written: Vec::new(),
            files_overwritten: Vec::new(),
            files_skipped: vec![file_path],
            manifest_updated: Vec::new(),
            env_keys_added: Vec::new(),
            env_keys_required,
        });
    }

    let content = (options.render_connection)(&ConnectionRenderInput {
        protocol: options.protocol,
        endpoint: &endpoint,
        description: options.entry.description(),
        auth,
    })?;
    write_text_file(&file_path, &content, WriteFileOptions { force: true }).await?;

    let env_keys_added = seed_env_placeholders(
        &options.project_root.join(ENV_LOCAL_FILE),
        &env_keys_required,
    )
    .await?;

    Ok(ConnectionMutationResult {
        slug,
        protocol: options.protocol,
        action: if file_already_exists {
            ConnectionMutationAction::Overwritten
        } else {
            ConnectionMutationAction::Created
        },
        file_path: file_path.clone(),
        files_overwritten: if file_already_exists {
            vec![file_path.clone()]
        } else {
            Vec::new()
        },
        files_written: vec![file_path],
        files_skipped: Vec::new(),
        manifest_updated: Vec::new(),
        env_keys_added,
        env_keys_required,
    })
}

/// Lists authored connection names under `agent/connections/` (file and
/// folder form).
pub async fn list_authored_connections(project_root: &Path) -> SetupResult<Vec<String>> {
    let connections_dir = project_root.join(USER_AUTHORED_CONNECTION_DIR);
    let mut entries = match tokio::fs::read_dir(&connections_dir).await {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => {
            return Err(SetupError::io(
                format!("read {}", connections_dir.display()),
                error,
            ));
        }
    };

    let mut connections = Vec::new();
    while let Some(entry) = entries
        .next_entry()
        .await
        .map_err(|error| SetupError::io(format!("read {}", connections_dir.display()), error))?
    {
        let file_type = entry
            .file_type()
            .await
            .map_err(|error| SetupError::io("read file type", error))?;
        let name = entry.file_name().to_string_lossy().into_owned();
        if file_type.is_file() {
            if let Some(base_name) = get_supported_module_base_name(&name) {
                connections.push(base_name.to_string());
            }
            continue;
        }
        if file_type.is_dir() {
            let mut inner = match tokio::fs::read_dir(entry.path()).await {
                Ok(inner) => inner,
                Err(_) => continue,
            };
            let mut has_connection_module = false;
            while let Ok(Some(inner_entry)) = inner.next_entry().await {
                let inner_name = inner_entry.file_name().to_string_lossy().into_owned();
                if matches_supported_module_base_name(&inner_name, "connection") {
                    has_connection_module = true;
                    break;
                }
            }
            if has_connection_module {
                connections.push(name);
            }
        }
    }
    connections.sort();
    Ok(connections)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::scaffold::connections::catalog::McpEndpoint;

    struct FakeEntry {
        slug: String,
        description: String,
        mcp: Option<McpEndpoint>,
        auth: ConnectionAuthSpec,
    }

    impl ConnectionSource for FakeEntry {
        fn slug(&self) -> &str {
            &self.slug
        }
        fn description(&self) -> &str {
            &self.description
        }
        fn mcp(&self) -> Option<&McpEndpoint> {
            self.mcp.as_ref()
        }
        fn openapi(&self) -> Option<&crate::scaffold::connections::catalog::OpenApiEndpoint> {
            None
        }
        fn auth(&self) -> &ConnectionAuthSpec {
            &self.auth
        }
    }

    fn fake_render(input: &ConnectionRenderInput<'_>) -> SetupResult<String> {
        Ok(format!("// {}\n", input.description))
    }

    fn entry(slug: &str, auth: ConnectionAuthSpec) -> FakeEntry {
        FakeEntry {
            slug: slug.to_string(),
            description: format!("{slug} connection"),
            mcp: Some(McpEndpoint {
                url: format!("https://mcp.{slug}.example/mcp"),
            }),
            auth,
        }
    }

    #[tokio::test]
    async fn scaffolds_a_new_connection() {
        let dir = tempfile::tempdir().expect("tempdir");
        let entry = entry(
            "linear",
            ConnectionAuthSpec::Connect {
                connector: "linear".to_string(),
                service: Some("mcp.linear.app".to_string()),
            },
        );
        let result = ensure_connection(EnsureConnectionOptions {
            project_root: dir.path(),
            slug: None,
            protocol: ConnectionProtocol::Mcp,
            entry: &entry,
            force: false,
            render_connection: fake_render,
        })
        .await
        .expect("ensure");
        assert_eq!(result.action, ConnectionMutationAction::Created);
        assert!(dir.path().join("agent/connections/linear.rs").exists());
        assert!(result.env_keys_required.is_empty());
    }

    #[tokio::test]
    async fn seeds_env_placeholders_for_static_key_auth() {
        let dir = tempfile::tempdir().expect("tempdir");
        let entry = entry(
            "browser-use",
            ConnectionAuthSpec::Header {
                headers: vec![crate::scaffold::connections::catalog::EnvHeader {
                    header: "x-browser-use-api-key".to_string(),
                    env_var: "BROWSER_USE_API_KEY".to_string(),
                }],
            },
        );
        let result = ensure_connection(EnsureConnectionOptions {
            project_root: dir.path(),
            slug: None,
            protocol: ConnectionProtocol::Mcp,
            entry: &entry,
            force: false,
            render_connection: fake_render,
        })
        .await
        .expect("ensure");
        assert_eq!(
            result.env_keys_required,
            vec!["BROWSER_USE_API_KEY".to_string()]
        );
        assert_eq!(
            result.env_keys_added,
            vec!["BROWSER_USE_API_KEY".to_string()]
        );
        let env_local = std::fs::read_to_string(dir.path().join(".env.local")).expect("read");
        assert!(env_local.contains("BROWSER_USE_API_KEY=\n"));
    }

    #[tokio::test]
    async fn skips_an_existing_connection_without_force() {
        let dir = tempfile::tempdir().expect("tempdir");
        std::fs::create_dir_all(dir.path().join("agent/connections")).expect("mkdir");
        std::fs::write(
            dir.path().join("agent/connections/linear.rs"),
            "// existing\n",
        )
        .expect("seed");
        let entry = entry("linear", ConnectionAuthSpec::None);
        let result = ensure_connection(EnsureConnectionOptions {
            project_root: dir.path(),
            slug: None,
            protocol: ConnectionProtocol::Mcp,
            entry: &entry,
            force: false,
            render_connection: fake_render,
        })
        .await
        .expect("ensure");
        assert_eq!(result.action, ConnectionMutationAction::Skipped);
        let text = std::fs::read_to_string(dir.path().join("agent/connections/linear.rs")).unwrap();
        assert_eq!(text, "// existing\n");
    }

    #[tokio::test]
    async fn refuses_a_missing_endpoint_for_the_requested_protocol() {
        let dir = tempfile::tempdir().expect("tempdir");
        let entry = FakeEntry {
            slug: "custom".to_string(),
            description: "custom".to_string(),
            mcp: None,
            auth: ConnectionAuthSpec::None,
        };
        let error = ensure_connection(EnsureConnectionOptions {
            project_root: dir.path(),
            slug: None,
            protocol: ConnectionProtocol::Mcp,
            entry: &entry,
            force: false,
            render_connection: fake_render,
        })
        .await
        .expect_err("refused");
        assert!(error.to_string().contains("mcp.url"));
    }

    #[tokio::test]
    async fn lists_authored_connections() {
        let dir = tempfile::tempdir().expect("tempdir");
        std::fs::create_dir_all(dir.path().join("agent/connections")).expect("mkdir");
        std::fs::write(dir.path().join("agent/connections/linear.rs"), "").expect("seed");
        std::fs::write(dir.path().join("agent/connections/notes.txt"), "").expect("seed");
        let connections = list_authored_connections(dir.path()).await.expect("list");
        assert_eq!(connections, vec!["linear".to_string()]);
    }

    #[tokio::test]
    async fn lists_nothing_for_a_missing_directory() {
        let dir = tempfile::tempdir().expect("tempdir");
        let connections = list_authored_connections(dir.path()).await.expect("list");
        assert!(connections.is_empty());
    }
}
