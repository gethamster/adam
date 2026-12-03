# Managed Adam builds

Linux ARM64 uses the pinned x86_64 Rust toolchain and GNU AArch64 cross tools on
Ubuntu 22.04. The CLI library tests execute the ARM64 binaries through QEMU, and
the completed CLI runs in an ARM64 container before packaging. This avoids
running the C compiler under emulation while preserving the target ABI and checks.

The tests and binary build share their target cache. System assembly consumes the
retained release archive and does not compile Adam again.

The cargo registry, Git and target caches persist between builds of the same
project and branch: `dagger.json` declares `"releases": {"caches": "freshness-guarded"}`,
and Releases then keys this module's cache volumes by the recipe and that scope
instead of by each commit. Every cargo run goes through `scripts/cache-guard.sh`.
It holds a lock on the caches, empties any over its bound (registry 8 GiB, Git
4 GiB, each target 40 GiB), and stamps the source newer than every cached output
before cargo runs. Git checkouts carry a 1970 mtime and cargo judges workspace
crates by mtime, so without that stamp a changed crate would look fresh and the
previous commit's binary would ship. The build also fails unless `adam` was
written by this run. Targets are named by platform, toolchain and profile.
`scripts/cache-guard-test.sh` shows the failure and the guard in a Rust container.

The Linux AMD64 build also runs the `cargo xtask ci test` group (extension
fixtures, then `cargo test --workspace` in the dev profile), and the build fails
unless they are green: `scripts/test-report-merge.py` names every failed test and
every failed, timed-out or unrun test target and exits non-zero.
Its Releases project requires no checks, so the recipe's `test` check does not
run there. After the binary is built, `scripts/test-report.py` runs the workspace
tests for up to 40 minutes (less when a slow binary build leaves less of the
worker's time limit, skipped under a minute) and publishes `adam-test-report.json` (pass, fail and
ignored test names with counts) and `adam-test-report.log` beside the archive.
The test binaries build once (`cargo test --no-run`) and `scripts/test-runner.py`
runs six at a time, each stopped after 120 s; the report lists every stopped
binary under `timed_out_targets`, and any the deadline left out under `not_run`.
Binaries listed in `scripts/test-serial.txt` share a port or cargo's lock with
each other, so they run one at a time in their own lane, each stopped after 300 s.
Doc tests are not part of this run.
The test output goes only to that log (cut at 64 MiB); the build log gets a
summary of a few KB. The Releases worker stops a build call whose log passes
4 MiB or that runs past 3540 s, so the tests end 2700 s after the build function
starts, which leaves room for module load, the export and a margin.
The report lists failed test targets as well as failed tests, since a target
can fail without naming a test. Tests run with a 16 MiB minimum thread stack:
unoptimised futures otherwise overflow tokio's default and abort whole binaries.
The shell sandbox's own tests and the two runtime tests that use it (`bounded_grep`,
`sandbox_workspace_folders_scenario`) need an unprivileged user namespace, which the
default container refuses. They re-run after the workspace run in a separate step with
root capabilities, the only privileged step, and `scripts/test-report-merge.py` puts
their results in place of the unprivileged ones (`adam-test-report-main` and
`adam-test-report-shell` are published too).
The test binaries build without debug info in their own persistent cache, under
the same guard; the run is skipped when the disk's free space plus what that
cache holds is under 60 GiB, or when another build holds the cache lock for 10 minutes. Failures, compile errors, a timeout and a skip are recorded
in the report; the build still publishes. Making `test` a required check is a Releases configuration change.

`release.json` lists every managed build input in `source_paths`: the workspace
manifests, `crates/`, `vendor/`, the packaging script and its packaged files, and
this recipe. A merge that changes none of them reuses the retained build. Add a
new path there when the build or its check starts reading one; a change under an
unlisted path is not rebuilt.
