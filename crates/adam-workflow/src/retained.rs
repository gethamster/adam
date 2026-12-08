//! Per-run caches bounded by what they hold.
//!
//! The journal, event and step caches keep a run's already verified or decoded data, in compact
//! form, so later reads apply only what is new. They hold nothing for a run after it ends (see
//! [`crate::WorldStore::release_run_caches`]). Each cache keeps its runs within a byte budget,
//! measured on the data as held in memory, and drops the least recently kept run first. If a
//! single active run exceeds the byte budget on its own, all other runs are evicted first and
//! the active run is still kept so it does not fall off a cache cliff back to zero bytes on
//! every read; it is evicted as soon as another run is kept.
use std::collections::HashMap;
use std::hash::Hash;

/// Runs and the bytes they hold, within a run count and a byte budget.
pub struct RetainedRuns<K, V> {
    entries: HashMap<K, Retained<V>>,
    held: usize,
    clock: u64,
    max_runs: usize,
    max_bytes: usize,
}

struct Retained<V> {
    value: V,
    bytes: usize,
    used: u64,
}

impl<K: Eq + Hash + Clone, V> RetainedRuns<K, V> {
    pub fn new(max_runs: usize, max_bytes: usize) -> Self {
        Self {
            entries: HashMap::new(),
            held: 0,
            clock: 0,
            max_runs,
            max_bytes,
        }
    }

    /// The kept value for `key`, with the bytes it was kept with.
    pub fn get(&self, key: &K) -> Option<(&V, usize)> {
        self.entries.get(key).map(|kept| (&kept.value, kept.bytes))
    }

    /// Keeps `value` for `key` in place of what it held, evicting the least recently kept runs
    /// until it fits. If `value` exceeds `max_bytes` on its own, all other runs are evicted first
    /// and `value` is still retained as the sole entry so a single active long run never drops its
    /// own cache to zero bytes.
    pub fn keep(&mut self, key: K, value: V, bytes: usize) {
        self.remove(&key);
        if self.max_runs == 0 {
            return;
        }
        while !self.entries.is_empty()
            && (self.entries.len() >= self.max_runs || self.held + bytes > self.max_bytes)
        {
            let Some(oldest) = self
                .entries
                .iter()
                .min_by_key(|(_, kept)| kept.used)
                .map(|(key, _)| key.clone())
            else {
                break;
            };
            self.remove(&oldest);
        }
        self.clock += 1;
        self.held += bytes;
        self.entries.insert(
            key,
            Retained {
                value,
                bytes,
                used: self.clock,
            },
        );
    }

    /// Takes the kept value for `key` out, with its bytes; the caller keeps it again when done.
    pub fn take(&mut self, key: &K) -> Option<(V, usize)> {
        let kept = self.entries.remove(key)?;
        self.held -= kept.bytes;
        Some((kept.value, kept.bytes))
    }

    pub fn remove(&mut self, key: &K) {
        if let Some(kept) = self.entries.remove(key) {
            self.held -= kept.bytes;
        }
    }

    /// Keeps only the runs whose key passes `keep`.
    pub fn retain(&mut self, mut keep: impl FnMut(&K) -> bool) {
        let dropped: Vec<K> = self
            .entries
            .keys()
            .filter(|key| !keep(key))
            .cloned()
            .collect();
        for key in dropped {
            self.remove(&key);
        }
    }

    /// The kept runs' keys.
    pub fn keys(&self) -> impl Iterator<Item = &K> {
        self.entries.keys()
    }

    /// The bytes all kept runs hold together.
    pub fn held_bytes(&self) -> usize {
        self.held
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
}

/// Approximate heap bytes of a parsed JSON value: each node, each string and each object key.
pub fn json_value_bytes(value: &serde_json::Value) -> usize {
    const NODE: usize = std::mem::size_of::<serde_json::Value>();
    // A map entry also carries its key's String and the map's own per-entry overhead.
    const ENTRY: usize = std::mem::size_of::<String>() + 2 * std::mem::size_of::<usize>();
    NODE + match value {
        serde_json::Value::String(text) => text.len(),
        serde_json::Value::Array(items) => items.iter().map(json_value_bytes).sum(),
        serde_json::Value::Object(map) => map
            .iter()
            .map(|(key, item)| ENTRY + key.len() + json_value_bytes(item))
            .sum(),
        serde_json::Value::Null | serde_json::Value::Bool(_) | serde_json::Value::Number(_) => 0,
    }
}

/// Approximate heap bytes of typed values that hold JSON payloads, such as events, as their
/// parsed form holds them, so a cache's byte budget counts what it holds in memory. Estimated
/// from each value's JSON text as it is written, without building the text or its tree.
pub fn parsed_json_bytes<T: serde::Serialize>(items: &[T]) -> usize {
    items.iter().map(parsed_estimate).sum()
}

/// What [`json_value_bytes`] counts on `value`'s JSON tree, estimated from its JSON text: the
/// text itself for the strings and keys, a node for every value and an entry for every key. It
/// runs a little high (punctuation and digits count as text), which suits a budget.
fn parsed_estimate<T: serde::Serialize + ?Sized>(value: &T) -> usize {
    let mut shape = JsonShape::default();
    let _ = serde_json::to_writer(&mut shape, value);
    shape.text
        + (1 + shape.values) * std::mem::size_of::<serde_json::Value>()
        + shape.keys * ENTRY_BYTES
}

/// A map entry also carries its key's String and the map's own per-entry overhead.
const ENTRY_BYTES: usize = std::mem::size_of::<String>() + 2 * std::mem::size_of::<usize>();

/// Counts JSON text as it is written: its bytes, and outside strings the commas and opening
/// brackets (one per value after the first) and the colons (one per key).
#[derive(Default)]
struct JsonShape {
    text: usize,
    values: usize,
    keys: usize,
    in_string: bool,
    escaped: bool,
}

impl std::io::Write for JsonShape {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.text += bytes.len();
        for &byte in bytes {
            if self.in_string {
                if self.escaped {
                    self.escaped = false;
                } else if byte == b'\\' {
                    self.escaped = true;
                } else if byte == b'"' {
                    self.in_string = false;
                }
            } else {
                match byte {
                    b'"' => self.in_string = true,
                    b',' | b'{' | b'[' => self.values += 1,
                    b':' => self.keys += 1,
                    _ => {}
                }
            }
        }
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Bytes of `value` as JSON text, counted without building the text.
pub fn json_text_bytes<T: serde::Serialize + ?Sized>(value: &T) -> usize {
    struct Count(usize);
    impl std::io::Write for Count {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0 += bytes.len();
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut count = Count(0);
    let _ = serde_json::to_writer(&mut count, value);
    count.0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn runs_stay_within_the_byte_budget_least_recently_kept_first() {
        let mut runs = RetainedRuns::new(8, 100);
        runs.keep("a", (), 40);
        runs.keep("b", (), 40);
        runs.keep("a", (), 40);
        runs.keep("c", (), 40);
        assert!(
            runs.get(&"b").is_none(),
            "the least recently kept run goes first"
        );
        assert!(runs.get(&"a").is_some() && runs.get(&"c").is_some());
        assert_eq!(runs.held_bytes(), 80);
        runs.keep("huge", (), 101);
        assert!(
            runs.get(&"huge").is_some(),
            "a single active run over the budget evicts other runs instead of dropping to zero"
        );
        assert!(runs.get(&"a").is_none() && runs.get(&"c").is_none());
        assert_eq!(runs.len(), 1);
        assert_eq!(runs.held_bytes(), 101);
        runs.keep("small", (), 40);
        assert!(
            runs.get(&"huge").is_none(),
            "an oversized run is evicted as soon as another run arrives"
        );
        assert!(runs.get(&"small").is_some());
        assert_eq!(runs.held_bytes(), 40);
        runs.remove(&"small");
        runs.retain(|key| *key != "c");
        assert!(runs.is_empty());
        assert_eq!(runs.held_bytes(), 0);
    }

    #[test]
    fn runs_stay_within_the_run_count() {
        let mut runs = RetainedRuns::new(2, usize::MAX);
        for key in ["a", "b", "c"] {
            runs.keep(key, (), 1);
        }
        assert_eq!(runs.len(), 2);
        assert!(runs.get(&"a").is_none());
    }

    #[test]
    fn parsed_json_counts_more_than_its_text() {
        let value = serde_json::json!({"messages": vec![serde_json::json!({"role": "user", "content": "x".repeat(1000)}); 50]});
        let text = serde_json::to_vec(&value).unwrap().len();
        assert_eq!(json_text_bytes(&value), text);
        assert!(json_value_bytes(&value) > text);
    }

    #[test]
    fn the_estimate_from_json_text_tracks_the_parsed_tree() {
        // Long strings, as a turn's messages are, and many small values, as a step's metadata
        // is: the estimate stays at or a little above the tree's size for both.
        let long = serde_json::json!({"messages": vec![serde_json::json!({"role": "user", "content": "a \"quoted\" line, with {braces}: and commas\n".repeat(200)}); 20]});
        let small =
            serde_json::json!({"a": [1, 2.5, null, true, {}, []], "b": {"c": {"d": "e"}}, "f": ""});
        for value in [long, small] {
            let tree = json_value_bytes(&value);
            let estimate = parsed_json_bytes(std::slice::from_ref(&value));
            assert!(
                tree <= estimate && estimate <= tree + tree / 5,
                "{estimate} for a tree of {tree}"
            );
        }
    }
}
