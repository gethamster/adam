//! 1:1 port of eve's `shared/atomic-write-file.integration.test.ts` against
//! [`adam_tracing::atomic_write_file`], which already implements the write-temp-then-rename
//! semantics of eve's `atomicWriteFile` (see `src/local_trace_span_processor.rs`, which has its
//! own unit-level `atomic_write_leaves_no_temp_file_behind`; these are the integration-boundary
//! ports of the same three eve cases). adam ships no Windows target (see `release.yml`'s
//! macOS/Linux matrix), so eve's `it.skipIf(process.platform === "win32")` guard on the
//! concurrent-reader case does not apply here.

use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};

use adam_tracing::atomic_write_file;

static NEXT_DIR_ID: AtomicU32 = AtomicU32::new(0);

fn temp_dir() -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "adam-atomic-write-integration-{}-{}",
        std::process::id(),
        NEXT_DIR_ID.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

#[test]
fn writes_the_requested_contents_to_the_target_path() {
    let dir = temp_dir();
    let target = dir.join("output.txt");

    atomic_write_file(&target, b"hello").unwrap();
    assert_eq!(std::fs::read_to_string(&target).unwrap(), "hello");

    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn replaces_an_existing_file_without_leaving_a_tmp_artifact_behind() {
    let dir = temp_dir();
    let target = dir.join("output.txt");

    atomic_write_file(&target, b"first").unwrap();
    atomic_write_file(&target, b"second").unwrap();
    assert_eq!(std::fs::read_to_string(&target).unwrap(), "second");

    let leftovers: Vec<_> = std::fs::read_dir(&dir)
        .unwrap()
        .filter_map(|entry| entry.ok())
        .filter(|entry| {
            entry
                .file_name()
                .to_string_lossy()
                .contains("output.txt.tmp-")
        })
        .collect();
    assert!(leftovers.is_empty());

    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn never_exposes_a_partial_file_to_a_concurrent_reader() {
    let dir = temp_dir();
    let target = dir.join("workflows.mjs");

    let payload_a = format!("{}\nexport const POST = \"A\";\n", "a".repeat(64 * 1024));
    let payload_b = format!("{}\nexport const POST = \"B\";\n", "b".repeat(64 * 1024));
    let allowed_lengths: HashSet<usize> = [payload_a.len(), payload_b.len()].into_iter().collect();

    atomic_write_file(&target, payload_a.as_bytes()).unwrap();

    let stop = std::sync::Arc::new(AtomicBool::new(false));
    let reader_stop = stop.clone();
    let reader_target = target.clone();
    let reader = std::thread::spawn(move || {
        let mut observed_lengths: HashSet<i64> = HashSet::new();
        while !reader_stop.load(Ordering::Relaxed) {
            match std::fs::read_to_string(&reader_target) {
                Ok(contents) => {
                    observed_lengths.insert(contents.len() as i64);
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                    observed_lengths.insert(-1);
                }
                Err(error) => panic!("unexpected read error: {error}"),
            }
        }
        observed_lengths
    });

    for i in 0..50 {
        let payload = if i % 2 == 0 { &payload_b } else { &payload_a };
        atomic_write_file(&target, payload.as_bytes()).unwrap();
    }
    stop.store(true, Ordering::Relaxed);
    let observed_lengths = reader.join().unwrap();

    for length in observed_lengths {
        assert!(
            length == -1 || allowed_lengths.contains(&(length as usize)),
            "unexpected observed length {length}"
        );
    }
    let final_length = std::fs::metadata(&target).unwrap().len() as usize;
    assert!(allowed_lengths.contains(&final_length));
    assert_eq!(target.parent().unwrap(), dir);

    std::fs::remove_dir_all(&dir).ok();
}
