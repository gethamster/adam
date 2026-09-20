//! Read-file stamps for stale-write detection (`execution/tools/file-state.ts`).

use adam_context::ContextResult;
use adam_context::{context_key, load_context, set_context};
use indexmap::IndexMap;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

/// Per-file fingerprint stored after a successful `read_file` call.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReadFileStamp {
    pub byte_length: u64,
    pub content_hash: String,
    pub file_path: String,
}

/// Durable session state holding read-file stamps keyed by normalized absolute path.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReadFileState {
    pub by_target: IndexMap<String, ReadFileStamp>,
}

context_key!(
    /// Durable context key for read-file stamps.
    pub static READ_FILE_STATE_KEY: ReadFileState = "eve.readFile"
);

/// Normalizes an absolute model-facing path by collapsing dot segments and duplicate separators
/// (`posix.normalize`). The path must already be absolute.
pub fn normalize_model_path(path: &str) -> String {
    if path.is_empty() {
        return ".".to_string();
    }
    let is_absolute = path.starts_with('/');
    let trailing_slash = path.ends_with('/');
    let mut segments: Vec<&str> = Vec::new();
    for segment in path.split('/') {
        match segment {
            "" | "." => {}
            ".." => {
                if matches!(segments.last(), Some(last) if *last != "..") {
                    segments.pop();
                } else if !is_absolute {
                    segments.push("..");
                }
            }
            other => segments.push(other),
        }
    }
    let mut normalized = segments.join("/");
    if normalized.is_empty() && !is_absolute {
        normalized.push('.');
    }
    if trailing_slash && !normalized.is_empty() {
        normalized.push('/');
    }
    if is_absolute {
        format!("/{normalized}")
    } else {
        normalized
    }
}

/// Builds the durable state key used to index a read-file stamp.
pub fn build_read_file_target_key(normalized_path: &str) -> String {
    normalized_path.to_string()
}

/// Creates a read-file stamp from file content: SHA-256 hash plus UTF-8 byte length.
pub fn create_read_file_stamp(content: &str, file_path: &str) -> ReadFileStamp {
    ReadFileStamp {
        byte_length: content.len() as u64,
        content_hash: hex::encode(Sha256::digest(content.as_bytes())),
        file_path: file_path.to_string(),
    }
}

/// Persists one read-file stamp into the durable context state.
pub fn set_read_file_stamp(target_key: &str, stamp: ReadFileStamp) -> ContextResult<()> {
    let ctx = load_context()?;
    let mut guard = ctx.lock();
    guard.update(&READ_FILE_STATE_KEY, |current| {
        let mut state = current.cloned().unwrap_or_default();
        state.by_target.insert(target_key.to_string(), stamp);
        state
    });
    Ok(())
}

/// The stored stamp for a target, if any.
pub fn get_read_file_stamp(target_key: &str) -> ContextResult<Option<ReadFileStamp>> {
    let ctx = load_context()?;
    let guard = ctx.lock();
    Ok(guard
        .get_cloned(&READ_FILE_STATE_KEY)
        .and_then(|state| state.by_target.get(target_key).cloned()))
}

/// Clears all read-file stamps; the framework calls this on context compaction.
pub fn clear_read_file_state() -> ContextResult<()> {
    set_context(&READ_FILE_STATE_KEY, ReadFileState::default())?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalizes_paths() {
        assert_eq!(
            normalize_model_path("/workspace/./foo.ts"),
            "/workspace/foo.ts"
        );
        assert_eq!(
            normalize_model_path("/tmp/project/../project/foo.ts"),
            "/tmp/project/foo.ts"
        );
        assert_eq!(normalize_model_path("/a//b/"), "/a/b/");
        assert_eq!(normalize_model_path("/../x"), "/x");
        assert_eq!(normalize_model_path("a/../.."), "..");
    }

    #[test]
    fn stamps_content() {
        let stamp = create_read_file_stamp("héllo", "/w/f");
        assert_eq!(stamp.byte_length, 6);
        assert_eq!(stamp.content_hash.len(), 64);
    }
}
