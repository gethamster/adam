//! Compiles one authored connection module (`compiler/normalize-connection.ts`).

use adam_definitions::Export;
use adam_definitions::connection::{
    ConnectionAuthDefinition, ConnectionDefinition, OpenApiSpecSource,
};
use adam_definitions::dynamic::ALLOWED_DYNAMIC_CONNECTION_EVENTS;
use adam_discover::manifest::ConnectionSourceRef;

use crate::error::CompileResult;
use crate::manifest::{
    CompiledConnectionDefinition, CompiledDynamicConnectionDefinition, CompiledVercelConnectMarker,
};
use crate::normalize_helpers::{
    LoadModuleBackedDefinitionInput, ModuleBackedDefinitionLoadOptions, event_names,
    load_module_backed_definition, shape_message,
};

pub enum CompiledConnectionEntry {
    Connection(CompiledConnectionDefinition),
    Dynamic(CompiledDynamicConnectionDefinition),
}

pub fn compile_connection_definition(
    _agent_root: &str,
    source: &ConnectionSourceRef,
    options: &ModuleBackedDefinitionLoadOptions<'_>,
) -> CompileResult<CompiledConnectionEntry> {
    let module = &source.module;
    let loaded = load_module_backed_definition(LoadModuleBackedDefinitionInput {
        binding: options.binding,
        display_path: None,
        kind: "connection",
        load_namespace: options.load_namespace,
        source: module,
    })?;
    let message = shape_message("connection", module);

    match loaded {
        Some(Export::DynamicConnections(definition)) => {
            if let Some(unsupported) = definition
                .events
                .keys()
                .find(|event| !ALLOWED_DYNAMIC_CONNECTION_EVENTS.contains(event))
            {
                return Err(compile_err!(
                    "{message} Dynamic connections support only \"session.started\" and \"turn.started\" handlers. Unsupported event: \"{}\".",
                    unsupported.as_str()
                ));
            }
            Ok(CompiledConnectionEntry::Dynamic(
                CompiledDynamicConnectionDefinition {
                    event_names: event_names(&definition),
                    export_name: module.export_name.clone(),
                    logical_path: module.logical_path.clone(),
                    slug: source.connection_name.clone(),
                    source_id: module.source_id.clone(),
                    source_kind: Default::default(),
                    extension_namespace: None,
                },
            ))
        }
        Some(Export::Connection(definition)) => {
            validate_connection_definition(&definition, &message)?;
            let (protocol, url) = match &*definition {
                ConnectionDefinition::OpenApi(openapi) => (
                    adam_definitions::connection::ConnectionProtocol::OpenApi,
                    openapi.base_url.clone().unwrap_or_default(),
                ),
                ConnectionDefinition::Mcp(mcp) => (
                    adam_definitions::connection::ConnectionProtocol::Mcp,
                    mcp.url.clone(),
                ),
            };
            let vercel_connect = match definition.auth() {
                Some(ConnectionAuthDefinition::Provider(provider)) => provider
                    .connector()
                    .filter(|connector| !connector.is_empty())
                    .map(|connector| CompiledVercelConnectMarker {
                        connector: connector.to_string(),
                    }),
                _ => None,
            };
            Ok(CompiledConnectionEntry::Connection(
                CompiledConnectionDefinition {
                    connection_name: source.connection_name.clone(),
                    export_name: module.export_name.clone(),
                    logical_path: module.logical_path.clone(),
                    source_id: module.source_id.clone(),
                    source_kind: Default::default(),
                    description: definition.description().to_string(),
                    protocol,
                    url,
                    vercel_connect,
                },
            ))
        }
        _ => Err(compile_err!("{message}")),
    }
}

fn validate_connection_definition(
    definition: &ConnectionDefinition,
    message: &str,
) -> CompileResult<()> {
    if definition.description().is_empty() {
        return Err(compile_err!(
            "{message} The \"description\" field must be a non-empty string."
        ));
    }
    if let Some(key) = definition.instance_key()
        && key.is_empty()
    {
        return Err(compile_err!(
            "{message} The \"instanceKey\" field must be a non-empty string."
        ));
    }
    match definition {
        ConnectionDefinition::Mcp(mcp) => validate_http_url(&mcp.url, "url", message, true)?,
        ConnectionDefinition::OpenApi(openapi) => {
            if let OpenApiSpecSource::Url(url) = &openapi.spec {
                validate_spec_url(url, message)?;
            }
            if let Some(base_url) = &openapi.base_url {
                validate_http_url(base_url, "baseUrl", message, false)?;
            }
        }
    }
    let headers = match definition {
        ConnectionDefinition::Mcp(mcp) => mcp.headers.as_ref(),
        ConnectionDefinition::OpenApi(openapi) => openapi.headers.as_ref(),
    };
    if definition.auth().is_some()
        && let Some(adam_definitions::connection::HeadersDefinition::Map(map)) = headers
        && map
            .keys()
            .any(|key| key.eq_ignore_ascii_case("authorization"))
    {
        return Err(compile_err!(
            "{message} \"headers\" must not include an \"Authorization\" key when \"auth\" is also provided."
        ));
    }
    Ok(())
}

fn scheme_of(url: &str) -> Option<&str> {
    let (scheme, rest) = url.split_once(':')?;
    if scheme.is_empty()
        || !scheme
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '+' || c == '-' || c == '.')
        || !scheme
            .chars()
            .next()
            .is_some_and(|c| c.is_ascii_alphabetic())
        || rest.is_empty()
    {
        return None;
    }
    Some(scheme)
}

fn validate_http_url(url: &str, field: &str, message: &str, required: bool) -> CompileResult<()> {
    let Some(scheme) = scheme_of(url) else {
        return Err(if required {
            compile_err!("{message} The \"{field}\" field must be a valid URL.")
        } else {
            compile_err!("{message} The \"{field}\" field must be a valid URL when provided.")
        });
    };
    if scheme != "http" && scheme != "https" {
        return Err(compile_err!(
            "{message} The \"{field}\" field must use the http or https protocol, got \"{scheme}:\"."
        ));
    }
    Ok(())
}

fn validate_spec_url(url: &str, message: &str) -> CompileResult<()> {
    let Some(scheme) = scheme_of(url) else {
        return Err(compile_err!(
            "{message} The \"spec\" field must be a valid URL when provided as a string."
        ));
    };
    if scheme != "http" && scheme != "https" {
        return Err(compile_err!(
            "{message} The \"spec\" URL must use the http or https protocol, got \"{scheme}:\"."
        ));
    }
    Ok(())
}
