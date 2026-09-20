//! Reading package manifests through the project source: `package.json` under the Node layout and
//! `Cargo.toml` under the Cargo layout, exposed through one shape.

use adam_definitions::extension::{
    ExtensionPackageRoots, parse_built_in_extension_package_roots, parse_extension_package_roots,
};
use serde_json::Value;

use crate::module_grammar::{ModuleGrammar, PackageLayout};

/// Removes the npm scope prefix from a package name when present (`shared/package-name.ts`).
pub fn strip_npm_package_scope(package_name: &str) -> String {
    match package_name.rfind('/') {
        None => package_name.to_string(),
        Some(index) => package_name[index + 1..].to_string(),
    }
}

/// A parsed package manifest with layout-neutral accessors.
#[derive(Clone, Debug, PartialEq)]
pub struct PackageManifest {
    layout_is_cargo: bool,
    value: Value,
}

impl PackageManifest {
    /// Parses manifest text according to the grammar's layout. Errors carry the parser message.
    pub fn parse(grammar: &ModuleGrammar, text: &str) -> Result<Self, String> {
        match grammar.layout {
            PackageLayout::Node => serde_json::from_str::<Value>(text)
                .map(|value| Self {
                    layout_is_cargo: false,
                    value,
                })
                .map_err(|error| error.to_string()),
            PackageLayout::Cargo { .. } => toml::from_str::<toml::Value>(text)
                .map(|value| Self {
                    layout_is_cargo: true,
                    value: toml_to_json(value),
                })
                .map_err(|error| error.to_string()),
        }
    }

    /// Whether the manifest is a JSON/TOML object at the top level.
    pub fn is_object(&self) -> bool {
        self.value.is_object()
    }

    /// The package name (`name` / `package.name`).
    pub fn name(&self) -> Option<&str> {
        if self.layout_is_cargo {
            self.value.pointer("/package/name")?.as_str()
        } else {
            self.value.get("name")?.as_str()
        }
    }

    /// Whether the package depends on the framework (`dependencies.eve` / `dependencies.adam`, or
    /// `[package.metadata.adam]`).
    pub fn declares_framework(&self) -> bool {
        if self.layout_is_cargo {
            let has_dependency = self
                .value
                .pointer("/dependencies/adam")
                .is_some_and(|dep| dep.is_string() || dep.is_object());
            has_dependency
                || self
                    .value
                    .pointer("/package/metadata/adam")
                    .is_some_and(Value::is_object)
        } else {
            self.value
                .get("dependencies")
                .and_then(Value::as_object)
                .and_then(|dependencies| dependencies.get("eve"))
                .is_some_and(Value::is_string)
        }
    }

    /// The extension roots contract (`eve.extension` / `package.metadata.adam.extension`).
    pub fn extension_roots(&self) -> Option<ExtensionPackageRoots> {
        let value = if self.layout_is_cargo {
            self.value.pointer("/package/metadata/adam/extension")?
        } else {
            self.value.pointer("/eve/extension")?
        };
        parse_extension_package_roots(value)
    }

    /// Package-local built-in extension roots keyed by export subpath.
    pub fn built_in_extension_roots(&self, subpath: &str) -> Option<ExtensionPackageRoots> {
        let value = if self.layout_is_cargo {
            self.value
                .pointer("/package/metadata/adam/builtInExtensions")?
        } else {
            self.value.pointer("/eve/builtInExtensions")?
        };
        parse_built_in_extension_package_roots(value, subpath)
    }
}

fn toml_to_json(value: toml::Value) -> Value {
    match value {
        toml::Value::String(s) => Value::String(s),
        toml::Value::Integer(i) => Value::from(i),
        toml::Value::Float(f) => Value::from(f),
        toml::Value::Boolean(b) => Value::Bool(b),
        toml::Value::Datetime(d) => Value::String(d.to_string()),
        toml::Value::Array(items) => Value::Array(items.into_iter().map(toml_to_json).collect()),
        toml::Value::Table(table) => Value::Object(
            table
                .into_iter()
                .map(|(k, v)| (k, toml_to_json(v)))
                .collect(),
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn strips_scopes() {
        assert_eq!(strip_npm_package_scope("@org/my-agent"), "my-agent");
        assert_eq!(strip_npm_package_scope("plain"), "plain");
    }

    #[test]
    fn reads_node_and_cargo_manifests() {
        let node = PackageManifest::parse(
            &ModuleGrammar::eve(),
            r#"{"name":"@acme/crm","dependencies":{"eve":"*"},"eve":{"extension":{"dist":"dist/extension"}}}"#,
        )
        .unwrap();
        assert_eq!(node.name(), Some("@acme/crm"));
        assert!(node.declares_framework());
        assert_eq!(node.extension_roots().unwrap().dist, "dist/extension");

        let cargo = PackageManifest::parse(
            &ModuleGrammar::rust(),
            "[package]\nname = \"acme-crm\"\n[dependencies]\nadam = \"0.1\"\n[package.metadata.adam.extension]\ndist = \"dist/extension\"\nsource = \"extension\"\n",
        )
        .unwrap();
        assert_eq!(cargo.name(), Some("acme-crm"));
        assert!(cargo.declares_framework());
        assert_eq!(
            cargo.extension_roots().unwrap().source.as_deref(),
            Some("extension")
        );
    }
}
