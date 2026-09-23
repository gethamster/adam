//! The official registry, served without a network.
//!
//! eve fetches its official registry from a hosted site. adam builds the registry into the binary
//! instead: the crate's `registry/` directory (an index, `registry/registry.json`, plus the source
//! files its items install) is embedded at compile time, and its items are addressed under
//! [`EMBEDDED_REGISTRY_BASE`], so `adam add`, `adam registry` and `adam init` resolve official
//! items offline and always at the version matching the CLI.
//!
//! [`crate::address::ADAM_DEV_OFFICIAL_REGISTRY_URL_ENV`] overrides this with a hosted registry
//! (an HTTP(S) URL, fetched over the network) or a local registry directory in the same source
//! layout as the embedded one (served by [`serve`] as `file://` addresses), for developing
//! registry items without rebuilding adam.
//!
//! Registry layout: `registry.json` is a shadcn `registry.json` document whose `items` are full
//! item manifests; a `files[].path` is relative to the registry directory and is inlined as the
//! file's `content` when the item is served.

use std::path::Path;

use serde_json::Value;

use crate::error::IoError;

mod generated {
    include!(concat!(env!("OUT_DIR"), "/embedded_registry.rs"));
}

/// Base address of the registry embedded in this binary. Official item addresses are
/// `{base}/{name}.json` and the catalog is `{base}/registry.json`, exactly as for a hosted
/// registry.
pub const EMBEDDED_REGISTRY_BASE: &str = "adam://registry";

/// The file name of a registry's index document.
pub const REGISTRY_INDEX_FILE: &str = "registry.json";

/// Scheme prefix of a local registry directory's base address.
pub const LOCAL_REGISTRY_SCHEME: &str = "file://";

/// Reads one source file of a registry, by registry-relative path.
trait SourceFiles {
    fn read(&self, relative: &str) -> Result<String, IoError>;
}

struct Embedded;

impl SourceFiles for Embedded {
    fn read(&self, relative: &str) -> Result<String, IoError> {
        embedded_file(relative)
            .map(str::to_string)
            .ok_or_else(|| not_found(relative))
    }
}

struct Directory<'a>(&'a Path);

impl SourceFiles for Directory<'_> {
    fn read(&self, relative: &str) -> Result<String, IoError> {
        if relative.split('/').any(|segment| segment == "..") {
            return Err(IoError::Other(format!(
                "Registry file paths must stay inside the registry: {relative}"
            )));
        }
        match std::fs::read_to_string(self.0.join(relative)) {
            Ok(contents) => Ok(contents),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Err(not_found(relative)),
            Err(error) => Err(IoError::Other(format!("read {relative}: {error}"))),
        }
    }
}

fn not_found(what: &str) -> IoError {
    IoError::Http {
        status: 404,
        message: format!("{what} is not in the registry."),
    }
}

/// One embedded registry file's contents, by registry-relative path.
pub fn embedded_file(relative: &str) -> Option<&'static str> {
    generated::FILES
        .iter()
        .find(|(path, _)| *path == relative)
        .map(|(_, contents)| *contents)
}

/// The embedded registry's index document (`registry.json`).
pub fn embedded_index() -> Value {
    let raw = embedded_file(REGISTRY_INDEX_FILE).expect("the registry index is embedded");
    serde_json::from_str(raw).expect("the embedded registry index is valid JSON")
}

/// Serves one document of a source-layout registry: the index for `registry.json`, otherwise the
/// item `<name>` for `<name>.json`, with every `files[].path` inlined as `content`.
fn serve_document(files: &dyn SourceFiles, document: &str) -> Result<Value, IoError> {
    let index: Value = serde_json::from_str(&files.read(REGISTRY_INDEX_FILE)?)
        .map_err(|error| IoError::Other(format!("invalid {REGISTRY_INDEX_FILE}: {error}")))?;
    if document == REGISTRY_INDEX_FILE {
        return Ok(index);
    }
    let name = document
        .strip_suffix(".json")
        .ok_or_else(|| not_found(document))?;
    let mut item = index
        .get("items")
        .and_then(Value::as_array)
        .and_then(|items| {
            items
                .iter()
                .find(|item| item.get("name").and_then(Value::as_str) == Some(name))
        })
        .cloned()
        .ok_or_else(|| not_found(name))?;
    if let Some(entries) = item.get_mut("files").and_then(Value::as_array_mut) {
        for entry in entries {
            if entry.get("content").is_some() {
                continue;
            }
            let Some(path) = entry.get("path").and_then(Value::as_str) else {
                continue;
            };
            let contents = files.read(path)?;
            entry["content"] = Value::String(contents);
        }
    }
    Ok(item)
}

/// Serves `url` when it addresses the embedded registry (always) or the local registry directory
/// named by `local_base` (a `file://` base address from
/// [`crate::address::resolve_official_registry_url`]); `None` for any other address, which the
/// caller fetches over the network.
pub fn serve(url: &str, local_base: Option<&str>) -> Option<Result<Value, IoError>> {
    if let Some(document) = url
        .strip_prefix(EMBEDDED_REGISTRY_BASE)
        .and_then(|rest| rest.strip_prefix('/'))
    {
        return Some(serve_document(&Embedded, document));
    }
    let base = local_base?;
    let root = base.strip_prefix(LOCAL_REGISTRY_SCHEME)?;
    let document = url.strip_prefix(base)?.strip_prefix('/')?;
    Some(serve_document(&Directory(Path::new(root)), document))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_embedded_item_resolves_with_its_files_inlined() {
        let index = embedded_index();
        let items = index["items"].as_array().expect("items");
        assert!(!items.is_empty());
        for entry in items {
            let name = entry["name"].as_str().expect("name");
            let item = serve(&format!("{EMBEDDED_REGISTRY_BASE}/{name}.json"), None)
                .expect("embedded address")
                .unwrap_or_else(|error| panic!("{name}: {error}"));
            let parsed: crate::RegistryItem = serde_json::from_value(item).expect("item manifest");
            assert_eq!(parsed.name, name);
            for file in &parsed.files {
                assert!(
                    file.content
                        .as_deref()
                        .is_some_and(|content| !content.is_empty()),
                    "{name}: {} has no content",
                    file.target
                );
            }
        }
    }

    #[test]
    fn an_unknown_item_is_a_not_found() {
        let error = serve(&format!("{EMBEDDED_REGISTRY_BASE}/channel/nope.json"), None)
            .expect("embedded address")
            .expect_err("missing");
        assert!(matches!(error, IoError::Http { status: 404, .. }));
    }

    #[test]
    fn other_addresses_are_left_to_the_network() {
        assert!(serve("https://example.com/r/channel/slack.json", None).is_none());
        assert!(serve("file:///elsewhere/x.json", Some("file:///registry")).is_none());
    }

    #[test]
    fn serves_a_local_registry_directory_in_the_source_layout() {
        let dir = tempfile::tempdir().expect("tempdir");
        std::fs::create_dir_all(dir.path().join("tools")).expect("mkdir");
        std::fs::write(dir.path().join("tools/echo.rs"), "// echo\n").expect("source");
        std::fs::write(
            dir.path().join(REGISTRY_INDEX_FILE),
            serde_json::json!({"items": [{
                "name": "tool/echo",
                "type": "registry:item",
                "files": [{"path": "tools/echo.rs", "target": "agent/tools/echo.rs"}]
            }]})
            .to_string(),
        )
        .expect("index");
        let base = format!("{LOCAL_REGISTRY_SCHEME}{}", dir.path().display());
        let item = serve(&format!("{base}/tool/echo.json"), Some(&base))
            .expect("local address")
            .expect("item");
        assert_eq!(item["files"][0]["content"], "// echo\n");
        let index = serve(&format!("{base}/registry.json"), Some(&base))
            .expect("local address")
            .expect("index");
        assert_eq!(index["items"][0]["name"], "tool/echo");
    }
}
