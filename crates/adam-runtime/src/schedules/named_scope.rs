//! Materializes only a declared child of the actual source-bound schedule root.

use std::sync::Arc;

use adam_compiler::manifest::CompiledScheduleCollectionDefinition;
use adam_definitions::schedule_collection::{
    DynamicSchedulesDefinition, SchedulePreparePayloadFn, ScheduleScopeContext, ScheduleScopeFn,
};
use adam_discover::filesystem::strip_logical_path_extension;

use crate::BoxError;

/// Returns the source-defined root name, not an identity inferred from a child ID.
pub(crate) fn root_name(root: &DynamicSchedulesDefinition, logical_path: &str) -> String {
    root.id.clone().unwrap_or_else(|| {
        let path = strip_logical_path_extension(logical_path);
        path.strip_prefix("schedules/").unwrap_or(&path).to_string()
    })
}

/// The caller already loaded this exact source/export from the active compiled node.
/// A serialized child selector alone cannot supply a declaration or a callback.
pub(crate) fn materialize(
    root: &Arc<DynamicSchedulesDefinition>,
    compiled: &CompiledScheduleCollectionDefinition,
) -> Result<Arc<DynamicSchedulesDefinition>, BoxError> {
    let name = root_name(root, &compiled.logical_path);
    let Some(selected) = &compiled.named_scope else {
        if root.scopes.is_some() || name != compiled.name {
            return Err("The live schedule root does not match its compiled declaration.".into());
        }
        return Ok(root.clone());
    };
    if name != selected.definition {
        return Err("The named schedule root changed after compilation.".into());
    }
    let entry = root
        .scopes
        .as_ref()
        .and_then(|scopes| scopes.get(&selected.name))
        .ok_or("The selected schedule scope is not declared by the current root.")?;
    let stored_name = entry
        .id
        .clone()
        .unwrap_or_else(|| format!("{name}/{}", selected.name));
    if compiled.name != stored_name
        || compiled.description
            != entry
                .description
                .clone()
                .or_else(|| root.description.clone())
    {
        return Err("The named schedule child changed after compilation.".into());
    }
    let mut child = root.as_ref().clone();
    // The compiled descriptor owns the stored ID; the callback overlay is not a new root.
    child.id = None;
    child.scopes = None;
    let resolve = entry.resolve.clone();
    let scope_name = selected.name.clone();
    child.scope = Some(Arc::new(move |mut context: ScheduleScopeContext| {
        context.scope_name = Some(scope_name.clone());
        resolve(context)
    }) as ScheduleScopeFn);
    child.prepare_payload = entry
        .prepare_payload
        .clone()
        .or_else(|| root.prepare_payload.clone())
        .map(|prepare| {
            let scope_name = selected.name.clone();
            Arc::new(move |payload, mut context: adam_definitions::schedule_collection::SchedulePreparePayloadContext| {
                context.caller.scope_name = Some(scope_name.clone());
                prepare(payload, context)
            }) as SchedulePreparePayloadFn
        });
    child.run = entry.run.clone().unwrap_or_else(|| root.run.clone());
    child.approval.extend(entry.approval.clone());
    // Provider identity, auth, schema and events stay the actual root's shared values.
    Ok(Arc::new(child))
}
