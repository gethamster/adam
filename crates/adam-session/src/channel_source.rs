//! One retained channel source authority shared by guarded sandbox access and native effects.

use std::sync::Arc;

use adam_channel::adapter::ChannelAdapter;
use adam_definitions::source_ref::ModuleSourceRef;
use adam_runtime::types::ResolvedChannelDefinition;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ChannelOrigin {
    pub(crate) source: ModuleSourceRef,
    pub(crate) native_kind: String,
}

pub(crate) fn resolve_channel_origin(
    channels: &[ResolvedChannelDefinition],
    adapter: &ChannelAdapter,
) -> Option<ChannelOrigin> {
    let mut matching = channels.iter().filter(|channel| {
        channel.adapter.as_ref().is_some_and(|resolved| {
            resolved.kind == adapter.kind && Arc::ptr_eq(&resolved.behavior, &adapter.behavior)
        })
    });
    let origin = origin(matching.next()?)?;
    if matching.any(|channel| self::origin(channel).as_ref() != Some(&origin)) {
        return None;
    }
    Some(origin)
}

fn origin(channel: &ResolvedChannelDefinition) -> Option<ChannelOrigin> {
    let native_kind = channel.definition.as_ref()?.adapter.kind.clone();
    if native_kind.is_empty() || channel.source_id.is_empty() || channel.logical_path.is_empty() {
        return None;
    }
    let mut source = ModuleSourceRef::new(&channel.source_id, &channel.logical_path);
    source.export_name = channel.export_name.clone();
    Some(ChannelOrigin {
        source,
        native_kind,
    })
}
