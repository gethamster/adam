# Managed Adam builds

Linux ARM64 uses the pinned x86_64 Rust toolchain and GNU AArch64 cross tools on
Ubuntu 22.04. The CLI library tests execute the ARM64 binaries through QEMU, and
the completed CLI runs in an ARM64 container before packaging. This avoids
running the C compiler under emulation while preserving the target ABI and checks.

The tests and binary build share their target cache. System assembly consumes the
retained release archive and does not compile Adam again.

The Linux AMD64 build also runs the `cargo xtask ci test` group (extension
fixtures, then `cargo test --workspace` in the dev profile) as a report, not a gate.
Its Releases project requires no checks, so the recipe's `test` check does not
run there. After the binary is built, `scripts/test-report.py` runs the workspace
tests for up to 40 minutes (less when a slow binary build leaves less of the
worker's time limit, skipped under a minute) and publishes `adam-test-report.json` (pass, fail and
ignored test names with counts) and `adam-test-report.log` beside the archive.
The test binaries build without debug info in their own cache; the run is
skipped when the disk lacks room for them, and that cache is emptied when it
leaves the disk low. Failures, compile errors, a timeout and a skip are recorded
in the report; the build still publishes. Making `test` a required check is a Releases configuration change.

`release.json` lists every managed build input in `source_paths`: the workspace
manifests, `crates/`, `vendor/`, the packaging script and its packaged files, and
this recipe. A merge that changes none of them reuses the retained build. Add a
new path there when the build or its check starts reading one; a change under an
unlisted path is not rebuilt.
