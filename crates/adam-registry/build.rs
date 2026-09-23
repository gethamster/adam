//! Embeds the official registry (`registry/`) into the crate: `registry/registry.json` is the index
//! (a shadcn `registry.json` document) and every other file under `registry/` is an item source
//! file its `files[].path` entries point at. The generated table maps each source file's
//! registry-relative path to its contents through `include_str!`, so the binary serves the whole
//! registry without a network round trip.

// A build script reads its inputs from cargo's environment (`CARGO_MANIFEST_DIR`, `OUT_DIR`); the
// workspace-wide ban on `std::env::var` targets durable workflow bodies, which this is not.
#![allow(clippy::disallowed_methods)]

use std::fmt::Write as _;
use std::path::{Path, PathBuf};

fn collect(dir: &Path, root: &Path, out: &mut Vec<(String, PathBuf)>) {
    let mut entries: Vec<_> = std::fs::read_dir(dir)
        .unwrap_or_else(|error| panic!("read {}: {error}", dir.display()))
        .map(|entry| entry.expect("registry directory entry").path())
        .collect();
    entries.sort();
    for path in entries {
        if path.is_dir() {
            collect(&path, root, out);
        } else {
            let relative = path
                .strip_prefix(root)
                .expect("registry file under the registry root")
                .components()
                .map(|component| component.as_os_str().to_string_lossy().into_owned())
                .collect::<Vec<_>>()
                .join("/");
            out.push((relative, path));
        }
    }
}

fn main() {
    let manifest_dir = PathBuf::from(std::env::var("CARGO_MANIFEST_DIR").expect("manifest dir"));
    let root = manifest_dir.join("registry");
    println!("cargo:rerun-if-changed={}", root.display());

    let mut files = Vec::new();
    collect(&root, &root, &mut files);

    let mut generated = String::from(
        "/// Every file under `registry/`, keyed by its registry-relative path.\n\
         pub static FILES: &[(&str, &str)] = &[\n",
    );
    for (relative, path) in &files {
        println!("cargo:rerun-if-changed={}", path.display());
        writeln!(
            generated,
            "    ({relative:?}, include_str!({:?})),",
            path.display().to_string()
        )
        .expect("write to a String");
    }
    generated.push_str("];\n");

    let out =
        PathBuf::from(std::env::var("OUT_DIR").expect("out dir")).join("embedded_registry.rs");
    std::fs::write(&out, generated).expect("write the embedded registry table");
}
