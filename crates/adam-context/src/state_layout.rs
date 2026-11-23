//! Admission of durable mounted state against the current compiled ownership layout.

use adam_protocol::JsonObject;

use crate::error::{ContextError, ContextResult};
use crate::key::resolve_key;
use crate::key_names::BUNDLE_CONTEXT_KEY_NAME;
use crate::state::{MOUNTED_STATE_PREFIX, mounted_state_key_name};

/// Saved context metadata identifying the supported mounted-state layout version.
pub const STATE_LAYOUT_KEY: &str = "eve.stateLayout";

/// One current logical mount and its former package-scoped state namespace.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StateMount {
    pub mount_id: String,
    pub legacy_namespace: String,
}

pub(crate) fn incompatible(key: Option<&str>) -> ContextError {
    let key = key
        .map(|key| format!(" for key {key:?}"))
        .unwrap_or_default();
    ContextError::new(format!(
        "Incompatible context state layout{key}. This deployment cannot read the saved state."
    ))
}

pub(crate) fn validate_marker(data: &JsonObject) -> ContextResult<()> {
    match data.get(STATE_LAYOUT_KEY) {
        Some(version) if version.as_u64() == Some(1) => Ok(()),
        Some(_) => Err(incompatible(None)),
        None if data
            .keys()
            .any(|name| name.starts_with(MOUNTED_STATE_PREFIX)) =>
        {
            Err(incompatible(None))
        }
        None => Ok(()),
    }
}

pub(crate) fn validate_mounted_owners(
    data: &JsonObject,
    mounts: &[StateMount],
) -> ContextResult<()> {
    for name in data
        .keys()
        .filter(|name| name.starts_with(MOUNTED_STATE_PREFIX))
    {
        if !mounts
            .iter()
            .any(|mount| name.starts_with(&mounted_state_key_name(&mount.mount_id, "")))
        {
            return Err(incompatible(Some(name)));
        }
    }
    Ok(())
}

pub(crate) fn adopt_legacy(data: JsonObject, mounts: &[StateMount]) -> ContextResult<JsonObject> {
    let mut adopted = JsonObject::new();
    for (name, value) in data {
        if name == BUNDLE_CONTEXT_KEY_NAME || resolve_key(&name).is_some() {
            adopted.insert(name, value);
            continue;
        }
        let owners: Vec<_> = mounts
            .iter()
            .filter_map(|mount| {
                let local = name.strip_prefix(&format!("{}.", mount.legacy_namespace))?;
                let key = mounted_state_key_name(&mount.mount_id, local);
                resolve_key(&key).map(|_| key)
            })
            .collect();
        if owners.len() > 1 || (owners.is_empty() && name.starts_with("eve.")) {
            return Err(incompatible(Some(&name)));
        }
        let target = owners.into_iter().next().unwrap_or(name);
        if adopted.insert(target.clone(), value).is_some() {
            return Err(incompatible(Some(&target)));
        }
    }
    Ok(adopted)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::key::ContextKey;
    use serde_json::json;

    fn owner(id: &str) -> StateMount {
        let mount = StateMount {
            mount_id: format!("layout-test:{id}"),
            legacy_namespace: "layout-test-package".into(),
        };
        ContextKey::<u32>::dynamic(mounted_state_key_name(&mount.mount_id, "count")).unwrap();
        mount
    }

    #[test]
    fn unique_legacy_owner_is_adopted_and_removed_authored_values_remain_for_warning() {
        let mount = owner("unique");
        let data = json!({"layout-test-package.count":7,"removed-authored":8})
            .as_object()
            .unwrap()
            .clone();
        let admitted = adopt_legacy(data, std::slice::from_ref(&mount)).unwrap();
        assert_eq!(
            admitted[&mounted_state_key_name(&mount.mount_id, "count")],
            7
        );
        assert_eq!(admitted["removed-authored"], 8);
        assert!(!admitted.contains_key("layout-test-package.count"));
    }

    #[test]
    fn ambiguous_owners_and_unknown_framework_keys_are_rejected() {
        let a = owner("ambiguous-a");
        let b = owner("ambiguous-b");
        let data = json!({"layout-test-package.count":7})
            .as_object()
            .unwrap()
            .clone();
        assert!(
            adopt_legacy(data, &[a, b])
                .unwrap_err()
                .message()
                .contains("Incompatible")
        );
        assert!(
            adopt_legacy(
                json!({"eve.removed-framework":7})
                    .as_object()
                    .unwrap()
                    .clone(),
                &[]
            )
            .is_err()
        );
    }

    #[test]
    fn reserved_mount_keys_require_current_layout_and_unknown_versions_fail() {
        for data in [
            json!({"eve:mount.v1:unknown:count":1}),
            json!({"eve.stateLayout":2}),
            json!({"eve.stateLayout":null}),
        ] {
            assert!(validate_marker(data.as_object().unwrap()).is_err());
        }
        validate_marker(
            json!({"eve.stateLayout":1,"eve:mount.v1:unknown:count":1})
                .as_object()
                .unwrap(),
        )
        .unwrap();
    }
}
