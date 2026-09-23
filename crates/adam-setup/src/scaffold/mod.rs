//! `scaffold` — what `adam init` writes (eve `setup/scaffold/index.ts`). See
//! each submodule for the eve file it ports.

pub mod channels_catalog;
pub mod connections;
pub mod create;
pub mod create_in_place;
pub mod distribution;
pub mod files;
pub mod git_init;
pub mod update;
pub mod version_tokens;
pub mod workspace_glob;
pub mod workspace_root;

pub use channels_catalog::{SCAFFOLDABLE_CHANNELS, ScaffoldableChannel};
pub use connections::catalog::{
    CONNECTION_CATALOG, CUSTOM_CONNECTION_SLUG, ConnectionAuthSpec, ConnectionCatalogEntry,
    ConnectionEndpoint, ConnectionProtocol, ConnectionSource, CustomConnectionInput, EnvHeader,
    McpEndpoint, OpenApiEndpoint, SUPPORTED_PROTOCOLS, canonical_connector_name_for_entry,
    catalog_slugs, connector_service_for_entry, effective_protocols, endpoint_for_protocol,
    get_catalog_entry, is_valid_connection_slug, mcp_service_host,
};
pub use create::add_to_project::{
    AddAgentToProjectOptions, AddAgentToProjectResult, add_agent_to_project,
};
pub use create::extension::{ScaffoldExtensionProjectOptions, scaffold_extension_project};
pub use create::project::{
    CURRENT_DIRECTORY_PROJECT_NAME, ScaffoldBaseProjectOptions, byok_provider_env_var,
    is_adam_project, model_provider_slug, scaffold_base_project,
};
pub use create::web_template::{
    WEB_CARGO_TOML_PATH, WEB_INDEX_HTML_PATH, WEB_LIB_RS_PATH, web_app_template_file_map,
    web_app_template_files,
};
pub use files::WriteFileExistsError;
pub use git_init::{GitInitResult, GitInitSkipReason, GitInitStage, try_initialize_git};
pub use update::channels::{
    ChannelMutationAction, ChannelMutationResult, DEFAULT_SLACK_CONNECTOR_SLUG,
    EnsureChannelOptions, ManifestMutation, RenderSlackChannelModule, SLACK_CHANNEL_DEFAULT_ROUTE,
    SlackChannelRenderInput, SlackConnectorSlug, SlackCredentials, derive_slack_connector_slug,
    ensure_channel, normalize_slack_connector_slug,
};
pub use update::connections::{
    ConnectionMutationAction, ConnectionMutationResult, EnsureConnectionOptions,
    RenderConnectionModule, ensure_connection, list_authored_connections,
};
pub use update::dependencies::{
    EnsurePackageDependenciesOptions, PackageDependencyMutation, ensure_package_dependencies,
};
