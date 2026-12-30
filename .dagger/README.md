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

The Linux AMD64 build then checks what it is about to publish.

**Its tests pass.** It runs the `cargo xtask ci test` group: extension fixtures, then the workspace tests in the dev profile, without doc tests. The Releases
project requires no checks, so the recipe's `test` check does not run there.
`scripts/test-gate.py` decides, and names its reason when it stops the build:

- A run that was skipped, stopped or did not compile is no pass, and neither is a test
  program that did not run or did not finish.
- A failed test that is not on the list of known failures runs once more, alone, after
  everything else, and counts as failed only when it fails again. A program that was
  stopped or broke off runs once more as a whole. The report names all that needed the
  second run.
- Builds of other projects share the machine. While it is crowded, the second runs wait, up
  to 12 minutes in all, but never so long that they would lack time. What was stopped at its
  time limit gets at least twice that limit in its second run. The report says how busy the machine
  was, what ran again although it was still crowded, what needed longer than its limit and
  what had no time left.
- The list comes from the setting `KNOWN_TEST_FAILURES` of the Releases project, a JSON
  object of `<package>.<target>.<kind>` to test names. This source holds no such list: it
  is public. Without a readable list the build stops.
- A listed test that passes stops nothing. The report names it, so that its line can go.

**It starts.** Before the tests, `scripts/start-check.sh` lets the packaged `adam` create and build an agent
with a scripted model. After them it starts both on an Ubuntu without a compiler, Python or curl.
The agent must answer one message there. The agent is built with the release profile.

`adam-test-report.json`, its log and one report for each run are kept beside the archive.

`scripts/test-runner.py` compiles the test programs once and runs ten at a time, each for at
most 120 s. `scripts/test-caps.txt` gives long ones their own limit and can split one into a
process for each test. `scripts/test-serial.txt` names those that share a port or cargo's
lock; they run one at a time. The programs in `scripts/test-privileged.txt` need an
unprivileged user namespace, which the default container refuses. They run last, in the
only step with root capabilities, from what the first run compiled.

The Releases worker stops a build call whose log passes 4 MiB or that runs past 3540 s. So
the test output goes only to the report's log (cut at 64 MiB), and the tests end 3120 s after
the build function starts, with everything else that takes minutes before them. Tests run with a 16 MiB minimum thread stack: unoptimised futures
otherwise overflow tokio's default and abort whole programs. The test programs build without
debug info in their own persistent cache, under the same guard. The run needs 60 GiB, free
or already in that cache; with less, or when another build holds the cache lock for 10
minutes, the build stops with that reason.

`release.json` lists every managed build input in `source_paths`: the workspace
manifests, `crates/`, `vendor/`, the packaging script and its packaged files, and
this recipe. A merge that changes none of them reuses the retained build. Add a
new path there when the build or its check starts reading one; a change under an
unlisted path is not rebuilt.
