//! Port of eve's `cli/dev/tui/file-content-cache.ts`.
//!
//! Session-local knowledge of file contents, so the write block can show a real diff without
//! any protocol addition. Two feeds keep it current: every `write_file` input is a full
//! replacement (exact), and every full-file `read_file` result reconstructs to the file's exact
//! lines. Files touched outside these two paths (e.g. by `bash`) are invisible here — a write
//! over unknown prior content renders plain rather than pretending to be a diff.

use std::collections::HashMap;

use adam_protocol::json::JsonValue;
use regex::Regex;
use std::sync::OnceLock;

/// Contents past this size are not cached or diffed (eve's `MAX_CACHED_CONTENT_CHARS`).
///
/// eve counts UTF-16 code units (`string.length`); this counts Unicode scalar values
/// (`str::chars().count()`), which agree for the BMP text these caches actually hold and avoids
/// pulling in a UTF-16 counter for a size guard.
const MAX_CACHED_CONTENT_CHARS: usize = 200_000;

struct FileSnapshot {
    content: String,
    /// What `content` replaced, kept while `writer_call_id`'s call re-renders.
    previous: Option<String>,
    writer_call_id: Option<String>,
}

/// eve's `FileContentCache` class.
#[derive(Default)]
pub struct FileContentCache {
    by_path: HashMap<String, FileSnapshot>,
}

impl FileContentCache {
    /// An empty cache.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Records one write and returns the content it replaced. Tool blocks re-render on every
    /// lifecycle event of the same call, so a repeated observation of `call_id` keeps returning
    /// the original previous content instead of diffing the write against itself.
    pub fn observe_write(&mut self, path: &str, content: &str, call_id: &str) -> Option<String> {
        if let Some(entry) = self.by_path.get(path)
            && entry.writer_call_id.as_deref() == Some(call_id)
        {
            return entry.previous.clone();
        }

        if content.chars().count() > MAX_CACHED_CONTENT_CHARS {
            self.by_path.remove(path);
            return None;
        }

        let previous = self.by_path.get(path).map(|entry| entry.content.clone());
        self.by_path.insert(
            path.to_string(),
            FileSnapshot {
                content: content.to_string(),
                previous: previous.clone(),
                writer_call_id: Some(call_id.to_string()),
            },
        );
        previous
    }

    /// Forgets everything. A new conversation runs against a fresh session — possibly a fresh
    /// sandbox — so stale bases would produce confidently wrong diffs.
    pub fn clear(&mut self) {
        self.by_path.clear();
    }

    /// Records a read result when it provably covers the whole file: not truncated, starting at
    /// line 1, with exactly `total_lines` numbered lines. Partial or truncated reads are
    /// ignored — caching them would produce confidently wrong diffs later.
    pub fn observe_read(&mut self, output: &JsonValue) {
        let Some(result) = read_file_result_shape(output) else {
            return;
        };
        if result.truncated {
            return;
        }
        if result.content.chars().count() > MAX_CACHED_CONTENT_CHARS {
            return;
        }

        let Some(lines) = reconstruct_numbered_lines(result.content) else {
            return;
        };
        if lines.len() as u64 != result.total_lines {
            return;
        }

        self.by_path.insert(
            result.path.to_string(),
            FileSnapshot {
                content: lines.join("\n"),
                previous: None,
                writer_call_id: None,
            },
        );
    }
}

struct ReadFileResult<'a> {
    content: &'a str,
    path: &'a str,
    total_lines: u64,
    truncated: bool,
}

/// Duck-types the shared read-file result, whatever the tool was named.
fn read_file_result_shape(output: &JsonValue) -> Option<ReadFileResult<'_>> {
    let object = output.as_object()?;
    let content = object.get("content")?.as_str()?;
    let path = object.get("path")?.as_str()?;
    let total_lines = object.get("totalLines")?.as_u64()?;
    let truncated = object.get("truncated")?.as_bool()?;
    Some(ReadFileResult {
        content,
        path,
        total_lines,
        truncated,
    })
}

fn numbered_line_pattern() -> &'static Regex {
    static PATTERN: OnceLock<Regex> = OnceLock::new();
    PATTERN.get_or_init(|| Regex::new(r"(?s)^(\d+): (.*)$").expect("static pattern is valid"))
}

/// Strips the `N: ` prefixes of a read result. Returns `None` unless the numbering is
/// contiguous from 1 — anything else means a windowed read.
fn reconstruct_numbered_lines(content: &str) -> Option<Vec<String>> {
    if content.is_empty() {
        return Some(Vec::new());
    }
    let pattern = numbered_line_pattern();
    let mut lines = Vec::new();
    for (index, raw) in content.split('\n').enumerate() {
        let captures = pattern.captures(raw)?;
        let number: usize = captures[1].parse().ok()?;
        if number != index + 1 {
            return None;
        }
        lines.push(captures[2].to_string());
    }
    Some(lines)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn returns_what_a_write_replaced_fed_by_an_earlier_write() {
        let mut cache = FileContentCache::new();
        assert_eq!(cache.observe_write("/w/a.txt", "one", "c1"), None);
        assert_eq!(
            cache.observe_write("/w/a.txt", "two", "c2"),
            Some("one".to_string())
        );
    }

    #[test]
    fn keeps_the_same_previous_content_across_re_observations_of_one_call() {
        let mut cache = FileContentCache::new();
        cache.observe_write("/w/a.txt", "one", "c1");

        // The tool block re-renders on the call's result event; the write must not diff
        // against itself.
        assert_eq!(
            cache.observe_write("/w/a.txt", "two", "c2"),
            Some("one".to_string())
        );
        assert_eq!(
            cache.observe_write("/w/a.txt", "two", "c2"),
            Some("one".to_string())
        );
    }

    #[test]
    fn reconstructs_a_full_read_result_into_exact_file_content() {
        let mut cache = FileContentCache::new();
        cache.observe_read(&json!({
            "content": "1: alpha\n2: beta",
            "path": "/w/read.txt",
            "totalLines": 2,
            "truncated": false,
        }));

        assert_eq!(
            cache.observe_write("/w/read.txt", "alpha\ngamma", "c1"),
            Some("alpha\nbeta".to_string())
        );
    }

    #[test]
    fn ignores_truncated_and_windowed_reads() {
        let mut cache = FileContentCache::new();
        cache.observe_read(&json!({
            "content": "1: alpha",
            "path": "/w/read.txt",
            "totalLines": 5,
            "truncated": true,
        }));
        cache.observe_read(&json!({
            "content": "3: gamma\n4: delta",
            "path": "/w/read.txt",
            "totalLines": 4,
            "truncated": false,
        }));

        assert_eq!(cache.observe_write("/w/read.txt", "next", "c1"), None);
    }

    #[test]
    fn ignores_outputs_that_are_not_read_file_results() {
        let mut cache = FileContentCache::new();
        cache.observe_read(&json!({"existed": true, "path": "/w/a.txt"}));
        cache.observe_read(&JsonValue::Null);
        cache.observe_read(&json!("plain text"));

        assert_eq!(cache.observe_write("/w/a.txt", "x", "c1"), None);
    }

    #[test]
    fn handles_an_empty_file_read() {
        let mut cache = FileContentCache::new();
        cache.observe_read(&json!({
            "content": "",
            "path": "/w/empty.txt",
            "totalLines": 0,
            "truncated": false,
        }));

        assert_eq!(
            cache.observe_write("/w/empty.txt", "filled", "c1"),
            Some(String::new())
        );
    }

    #[test]
    fn a_write_larger_than_the_cache_limit_is_not_cached() {
        let mut cache = FileContentCache::new();
        cache.observe_write("/w/a.txt", "one", "c1");
        let huge = "x".repeat(MAX_CACHED_CONTENT_CHARS + 1);
        // eve's `observeWrite` checks the size *before* reading `previous`, so an oversized
        // write reports no previous content even though `/w/a.txt` had one a moment ago — it
        // just evicts the entry.
        assert_eq!(cache.observe_write("/w/a.txt", &huge, "c2"), None);
        // The oversized write evicted the entry; the next write has no prior content either.
        assert_eq!(cache.observe_write("/w/a.txt", "three", "c3"), None);
    }
}
