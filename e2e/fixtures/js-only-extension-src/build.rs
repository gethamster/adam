//! Links js-only-extension-src, building its gitignored `dist/extension` first when it is missing.
//!
//! Consumers resolve this extension through its `dist` root, so `adam_build::extension()` scans
//! `dist/extension`. `cargo run -p xtask -- prepare-extensions` normally writes it (eve's
//! `pnpm run build` before any consuming fixture builds). A fresh checkout that runs
//! `cargo check --workspace --tests` directly would otherwise panic on the missing directory, so
//! this script runs the same in-process `adam extension build` itself. Only a missing `dist` is
//! built here: rebuilding an existing one after edits to `extension/` stays the job of
//! `prepare-extensions`, which also keeps this script from rewriting a directory it watches.

use std::path::PathBuf;

fn main() {
    let crate_root = PathBuf::from(
        std::env::var_os("CARGO_MANIFEST_DIR")
            .expect("CARGO_MANIFEST_DIR is set for build scripts"),
    );
    if !crate_root.join("dist/extension").is_dir() {
        println!(
            "cargo:warning=js-only-extension-src: dist/extension is missing; building it now \
             (same as `cargo run -p xtask -- prepare-extensions`)"
        );
        if let Err(error) = adam_extension::build_extension(&crate_root) {
            panic!(
                "js-only-extension-src: dist/extension is missing and `adam extension build` failed: \
                 {error}\nFix the extension source, then run \
                 `cargo run -p xtask -- prepare-extensions`."
            );
        }
    }
    adam_build::extension();
}
