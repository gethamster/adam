# Managed Adam builds

Linux ARM64 uses the pinned x86_64 Rust toolchain and GNU AArch64 cross tools on
Ubuntu 22.04. The CLI library tests execute the ARM64 binaries through QEMU, and
the completed CLI runs in an ARM64 container before packaging. This avoids
running the C compiler under emulation while preserving the target ABI and checks.

The tests and binary build share their target cache. System assembly consumes the
retained release archive and does not compile Adam again.

`release.json` lists every managed build input in `source_paths`: the workspace
manifests, `crates/`, `vendor/`, the packaging script and its packaged files, and
this recipe. A merge that changes none of them reuses the retained build. Add a
new path there when the build or its check starts reading one; a change under an
unlisted path is not rebuilt.
