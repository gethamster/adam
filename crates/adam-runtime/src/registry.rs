//! Map-backed registry primitive with a uniform collision error (`internal/runtime-registry.ts`).

use std::collections::{BTreeSet, HashMap};

/// Source location for one registered entry.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RuntimeRegistryEntryLocation {
    pub logical_path: Option<String>,
    pub source_id: Option<String>,
}

/// Error raised when a runtime-owned subsystem rejects an entry.
#[derive(Clone, Debug, thiserror::Error, PartialEq, Eq)]
#[error("{message}")]
pub struct RuntimeRegistryError {
    pub registry: &'static str,
    pub message: String,
    pub entry_name: Option<String>,
    pub logical_path: Option<String>,
    pub source_id: Option<String>,
}

impl RuntimeRegistryError {
    pub fn new(
        registry: &'static str,
        message: impl Into<String>,
        location: &RuntimeRegistryEntryLocation,
        entry_name: Option<&str>,
    ) -> Self {
        Self {
            registry,
            message: message.into(),
            entry_name: entry_name.map(str::to_string),
            logical_path: location.logical_path.clone(),
            source_id: location.source_id.clone(),
        }
    }
}

/// Options accepted by [`RuntimeRegistry::register`].
#[derive(Clone, Debug, Default)]
pub struct RuntimeRegistryRegisterOptions {
    pub location: RuntimeRegistryEntryLocation,
    pub duplicate_message: Option<String>,
    pub reserved_message: Option<String>,
}

/// Indexes entries by unique name and surfaces a consistent error on collision. Names
/// registered once are reserved for later passes.
#[derive(Clone, Debug)]
pub struct RuntimeRegistry<T> {
    registry: &'static str,
    entries: HashMap<String, T>,
    order: Vec<String>,
    reserved: BTreeSet<String>,
}

impl<T> RuntimeRegistry<T> {
    pub fn new(registry: &'static str, reserved: impl IntoIterator<Item = String>) -> Self {
        Self {
            registry,
            entries: HashMap::new(),
            order: Vec::new(),
            reserved: reserved.into_iter().collect(),
        }
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
    pub fn has(&self, name: &str) -> bool {
        self.entries.contains_key(name)
    }
    pub fn get(&self, name: &str) -> Option<&T> {
        self.entries.get(name)
    }
    /// Entries in registration order.
    pub fn iter(&self) -> impl Iterator<Item = (&str, &T)> {
        self.order
            .iter()
            .filter_map(|name| self.entries.get(name).map(|entry| (name.as_str(), entry)))
    }
    pub fn into_map(self) -> HashMap<String, T> {
        self.entries
    }

    /// Adds an entry; errors when `name` is already registered or reserved.
    pub fn register(
        &mut self,
        name: &str,
        entry: T,
        options: RuntimeRegistryRegisterOptions,
    ) -> Result<(), RuntimeRegistryError> {
        if self.entries.contains_key(name) {
            return Err(RuntimeRegistryError::new(
                self.registry,
                options
                    .duplicate_message
                    .unwrap_or_else(|| format!("Duplicate {} name \"{name}\".", self.registry)),
                &options.location,
                Some(name),
            ));
        }
        if self.reserved.contains(name) {
            return Err(RuntimeRegistryError::new(
                self.registry,
                options.reserved_message.unwrap_or_else(|| {
                    format!(
                        "{} \"{name}\" collides with another runtime-visible name.",
                        capitalize(self.registry)
                    )
                }),
                &options.location,
                Some(name),
            ));
        }
        self.set(name, entry);
        Ok(())
    }

    /// Adds or replaces an entry without uniqueness or reservation checks.
    pub fn set(&mut self, name: &str, entry: T) {
        if !self.entries.contains_key(name) {
            self.order.push(name.to_string());
        }
        self.entries.insert(name.to_string(), entry);
        self.reserved.insert(name.to_string());
    }
}

fn capitalize(value: &str) -> String {
    let mut chars = value.chars();
    match chars.next() {
        None => String::new(),
        Some(first) => first.to_uppercase().collect::<String>() + chars.as_str(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_duplicates_and_reserved_names() {
        let mut registry = RuntimeRegistry::new("tool", vec!["load_skill".to_string()]);
        registry
            .register("bash", 1, RuntimeRegistryRegisterOptions::default())
            .unwrap();
        let duplicate = registry
            .register("bash", 2, RuntimeRegistryRegisterOptions::default())
            .unwrap_err();
        assert_eq!(duplicate.message, "Duplicate tool name \"bash\".");
        let reserved = registry
            .register("load_skill", 3, RuntimeRegistryRegisterOptions::default())
            .unwrap_err();
        assert_eq!(
            reserved.message,
            "Tool \"load_skill\" collides with another runtime-visible name."
        );
        assert_eq!(
            registry.iter().map(|(n, _)| n).collect::<Vec<_>>(),
            vec!["bash"]
        );
    }
}
