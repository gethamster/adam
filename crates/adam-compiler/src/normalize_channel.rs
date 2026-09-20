//! Compiles one authored channel module (`compiler/normalize-channel.ts`).

use adam_definitions::Export;
use adam_definitions::source_ref::ModuleSourceRef;
use adam_discover::filesystem::strip_logical_path_extension;

use crate::error::CompileResult;
use crate::manifest::{ChannelEntryKind, CompiledChannelDefinition};
use crate::normalize_helpers::{
    LoadModuleBackedDefinitionInput, ModuleBackedDefinitionLoadOptions,
    load_module_backed_definition, shape_message,
};

pub enum CompiledChannelEntry {
    Disabled {
        name: String,
    },
    Channel {
        definitions: Vec<CompiledChannelDefinition>,
    },
}

pub fn compile_channel_definition(
    _agent_root: &str,
    source: &ModuleSourceRef,
    options: &ModuleBackedDefinitionLoadOptions<'_>,
) -> CompileResult<CompiledChannelEntry> {
    let raw = load_module_backed_definition(LoadModuleBackedDefinitionInput {
        binding: options.binding,
        display_path: None,
        kind: "channel",
        load_namespace: options.load_namespace,
        source,
    })?;
    let channel_name = strip_logical_path_extension(&source.logical_path);
    let channel_name = channel_name
        .strip_prefix("channels/")
        .unwrap_or(&channel_name)
        .to_string();

    match raw {
        Some(Export::DisabledRoute) => Ok(CompiledChannelEntry::Disabled { name: channel_name }),
        Some(Export::Channel(channel)) => {
            let descriptor = channel.describe();
            Ok(CompiledChannelEntry::Channel {
                definitions: descriptor
                    .routes
                    .iter()
                    .map(|route| CompiledChannelDefinition {
                        kind: ChannelEntryKind,
                        name: channel_name.clone(),
                        logical_path: source.logical_path.clone(),
                        method: route.method,
                        url_path: route.path.clone(),
                        source_id: source.source_id.clone(),
                        source_kind: Default::default(),
                        export_name: source.export_name.clone(),
                        adapter_kind: (!descriptor.adapter_kind.is_empty())
                            .then(|| descriptor.adapter_kind.clone()),
                        cors: descriptor.cors.clone(),
                    })
                    .collect(),
            })
        }
        _ => Err(compile_err!(
            "{} Use `defineChannel({{ routes, ... }})` (or a wrapper like `slackChannel` / `eveChannel`) — bare `{{ fetch, receive? }}` channel objects are no longer supported.",
            shape_message("channel", source)
        )),
    }
}
