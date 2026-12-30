"""Build Adam once and package that executable for managed publication."""
import json
import time
from typing import Annotated
import dagger
from dagger import DefaultPath, dag, function, object_type

RUST = "rust@sha256:620dbcd124499c59e2406d3741574b5c5838cf9eb9656f0c3a03948f79b02959"
UBUNTU = "ubuntu@sha256:076e7bf82319619f28dd0aa9c02ab34b055ad37100395b4f49a2ffba04fb5e11"
TARGETS = {"linux/amd64": "x86_64-unknown-linux-gnu", "linux/arm64": "aarch64-unknown-linux-gnu"}
TOOLCHAIN = "1.98.0"
# Every cargo run holds scripts/cache-guard.sh's lock on the cache volumes, stamps
# the source newer than any cached output (Git checkouts carry a 1970 mtime, which
# would make cargo reuse the previous commit's workspace crates) and keeps each
# volume under its bound. Targets are keyed by platform, toolchain and profile.
CACHE_LOCK = "/usr/local/cargo/registry/.cache-guard.lock"
CACHE_BOUNDS = ["--bound", "/usr/local/cargo/registry", "8", "--bound", "/usr/local/cargo/git", "4"]
RELEASE_TARGET_GIB = "40"
# The linux/amd64 build also runs the workspace tests, and scripts/test-gate.py stops it,
# naming the reason, unless every test program ran to its end and each failed test is on the
# list of known failures or passed when it was repeated alone. A run that was skipped is no
# pass. The list comes as the setting KNOWN_TEST_FAILURES of the Releases project; without
# it the build stops. Its project requires no checks, so Releases never calls `test` there.
# The report is kept beside the archive.
# This is the `cargo xtask ci test` group: extension fixtures first, then the
# dev-profile suite (its doc tests are not run here). Release-profile test binaries each take a thin-LTO link
# and did not finish compiling within the budget.
# The test binaries build once and scripts/test-runner.py runs them TEST_JOBS at a
# time, each stopped after TEST_BINARY_SECONDS (the ones in scripts/test-serial.txt,
# which share a port or cargo's lock, one at a time after TEST_SERIAL_SECONDS; the ones in
# scripts/test-caps.txt, which pass but run longer, after their own listed cap).
# Run one after another, a few binaries waiting out failing tests' own timeouts
# used the whole budget (build 76dcbb01: 16 of about 411 binaries ran).
TEST_JOBS = 10  # the engine has 14.5 CPUs, and a program uses about one
TEST_BINARY_SECONDS = 120
TEST_SERIAL_SECONDS = 300
# Builds of other projects run on the same engine. What failed by chance runs once more when
# the machine is calm again, or crowded after this wait; the runner keeps the time it needs.
TEST_CALM_WAIT_SECONDS = 720
KNOWN_FAILURES = "/known-failures.json"
RUNNER = (f"python3 scripts/test-runner.py --jobs {TEST_JOBS} --binary-timeout {TEST_BINARY_SECONDS} "
          f"--serial-file scripts/test-serial.txt --serial-timeout {TEST_SERIAL_SECONDS} "
          f"--caps-file scripts/test-caps.txt --known {KNOWN_FAILURES} ")
# Beside the report and not in the shared cache, where another build could replace it.
TEST_PLAN = "/test-report/privileged-tests.json"
WORKSPACE_TESTS = ["sh", "-ec", "cargo run --locked --quiet -p xtask -- prepare-extensions && "
                   f"{RUNNER} --calm-wait {TEST_CALM_WAIT_SECONDS} --results /test-report/adam-test-report-main-results.json "
                   f"--privileged scripts/test-privileged.txt --plan {TEST_PLAN} -- "
                   "cargo test --workspace --locked --no-fail-fast --no-run"]
# The programs in scripts/test-privileged.txt need root capabilities. They run once, in
# their own step after the others, from what the first run compiled.
SHELL_TESTS = ["sh", "-ec", f"{RUNNER} --results /test-report/adam-test-report-shell-results.json "
               f"--from-plan {TEST_PLAN}"]
SHELL_TEST_SECONDS = 300  # measured 99 s on a crowded engine; it also gets what the first step leaves
# The Releases worker stops the whole build call at 3540 s, counted from before
# the engine connects and this module loads until the output is exported, and
# when the call's log passes 4 MiB. The tests get what the binary build, packaging and
# the agent of the start check left until TEST_DEADLINE_SECONDS after this function's
# start; with under a minute left they are skipped, and the build stops with that reason.
# That is a point in time, and all that takes minutes comes before it, so waiting for a calm
# machine does not make the build end later. The 420 s after it cover module load, the
# report merge, the start and the export, which took under 80 s together.
# scripts/test-report.py keeps the test output out of the log.
TEST_DEADLINE_SECONDS = 3120
# The dev-profile test binaries are statically linked and large, so they build
# without debug info in their own cache. That cache persists like the release
# target, emptied by the guard once it holds more than TEST_TARGET_GIB; the run is
# skipped when the disk lacks room for it beyond what the cache already holds. A run
# from an empty cache was measured to write 45 GiB.
TEST_TARGET = "/test-target"
TEST_TARGET_GIB = "40"
TEST_MIN_FREE_GB = 60
# A busy lock (another build of this project on the engine) costs the tests their time.
TEST_LOCK_WAIT_SECONDS = 600


@object_type
class AdamBuild:
    def container(self, platform: str, source: dagger.Directory, variables: str) -> dagger.Container:
        if platform not in TARGETS:
            raise ValueError("Use the native worker for macOS artifacts")
        host = dagger.Platform("linux/amd64")
        toolchain = dag.container(platform=host).from_(RUST)
        # curl and ripgrep are tools the workspace tests run (agent example HTTP sessions, the
        # grep tool's ripgrep path).
        packages = "build-essential clang ca-certificates git python3 cmake ninja-build pkg-config libclang-dev libssl-dev curl ripgrep"
        if platform == "linux/arm64":
            packages += " gcc-aarch64-linux-gnu g++-aarch64-linux-gnu libc6-dev-arm64-cross qemu-user"
        result = (dag.container(platform=host).from_(UBUNTU)
                  .with_exec(["sh", "-ec", "apt-get update && apt-get install -y --no-install-recommends " + packages + " && rm -rf /var/lib/apt/lists/*"])
                  .with_directory("/usr/local/rustup", toolchain.directory("/usr/local/rustup"))
                  .with_directory("/usr/local/cargo", toolchain.directory("/usr/local/cargo"))
                  .with_env_variable("PATH", "/usr/local/cargo/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin")
                  .with_env_variable("RUSTUP_HOME", "/usr/local/rustup")
                  .with_env_variable("CARGO_HOME", "/usr/local/cargo")
                  .with_mounted_cache("/usr/local/cargo/registry", dag.cache_volume("adam-cargo-registry"))
                  .with_mounted_cache("/usr/local/cargo/git", dag.cache_volume("adam-cargo-git"))
                  .with_mounted_cache("/target", dag.cache_volume(f"adam-target-{platform.replace('/', '-')}-{TOOLCHAIN}-release"))
                  .with_env_variable("CARGO_TARGET_DIR", "/target")
                  .with_env_variable("RUSTUP_TOOLCHAIN", TOOLCHAIN)
                  .with_env_variable("CARGO_INCREMENTAL", "0")
                  .with_env_variable("CC", "clang"))
        if platform == "linux/arm64":
            result = (result.with_exec(["rustup", "target", "add", TARGETS[platform]])
                      .with_env_variable("CARGO_BUILD_TARGET", TARGETS[platform])
                      .with_env_variable("CARGO_TARGET_AARCH64_UNKNOWN_LINUX_GNU_LINKER", "aarch64-linux-gnu-gcc")
                      .with_env_variable("CC_aarch64_unknown_linux_gnu", "aarch64-linux-gnu-gcc")
                      .with_env_variable("CXX_aarch64_unknown_linux_gnu", "aarch64-linux-gnu-g++")
                      .with_env_variable("CARGO_TARGET_AARCH64_UNKNOWN_LINUX_GNU_RUNNER", "qemu-aarch64 -L /usr/aarch64-linux-gnu"))
        # The source comes last so a merge reuses every toolchain layer above it.
        result = result.with_directory("/source", source, exclude=["target", ".git", "dist"]).with_workdir("/source")
        for name, value in json.loads(variables).items():
            if name in {"CARGO_TARGET_DIR", "CARGO_HOME", "RUSTUP_TOOLCHAIN", "RUSTUP_HOME", "CARGO_BUILD_JOBS", "CARGO_INCREMENTAL", "PATH", "HOME", "CC", "CARGO_BUILD_TARGET", "CARGO_TARGET_AARCH64_UNKNOWN_LINUX_GNU_LINKER", "CC_aarch64_unknown_linux_gnu", "CXX_aarch64_unknown_linux_gnu", "CARGO_TARGET_AARCH64_UNKNOWN_LINUX_GNU_RUNNER"}:
                raise ValueError("Build variable conflicts with the pinned worker settings")
            result = result.with_env_variable(name, value)
        return result

    @staticmethod
    def guarded(command: list[str], *fresh: str) -> list[str]:
        """COMMAND under the cache guard on the release target; each FRESH file must come from this run."""
        checks = [arg for path in fresh for arg in ("--fresh", path)]
        return ["sh", "scripts/cache-guard.sh", "--lock", CACHE_LOCK, *CACHE_BOUNDS,
                "--bound", "/target", RELEASE_TARGET_GIB, *checks, "--", *command]

    def test_report(self, name: str, until: float, tests: list[str], *bound: str) -> list[str]:
        return ["python3", "scripts/test-report.py", "--output", "/test-report", "--name", name,
                "--until", str(int(until)), "--target-dir", TEST_TARGET, "--min-free-gb", str(TEST_MIN_FREE_GB), "--",
                "sh", "scripts/cache-guard.sh", "--lock", CACHE_LOCK, "--wait", str(TEST_LOCK_WAIT_SECONDS),
                *CACHE_BOUNDS, *bound, "--", *tests]

    @function
    async def test(self, platform: str, source: Annotated[dagger.Directory, DefaultPath("/")], variables: str = "{}") -> str:
        return await self.container(platform, source, variables).with_exec(self.guarded(["cargo", "test", "--locked", "--release", "-p", "adam-cli", "--lib"])).stdout()

    def start_agent(self, testing: dagger.Container) -> dagger.Directory:
        """An agent that the released program creates and builds, for start_check."""
        return (testing.with_exec(["sh", "scripts/cache-guard.sh", "--lock", CACHE_LOCK, *CACHE_BOUNDS,
                                    "--bound", TEST_TARGET, TEST_TARGET_GIB, "--",
                                    "bash", "scripts/start-check.sh", "build", "/retained/adam", "/source", "/started"])
                .directory("/started"))

    async def start_check(self, testing: dagger.Container, adam: dagger.File, agent: dagger.Directory) -> None:
        """The released program starts on a plain Ubuntu, and an agent it built answers a message there."""
        await (dag.container(platform=dagger.Platform("linux/amd64")).from_(UBUNTU)
               .with_file("/usr/local/bin/adam", adam).with_directory("/started", agent)
               .with_file("/start-check.sh", testing.file("/source/scripts/start-check.sh"))
               .with_exec(["bash", "/start-check.sh", "run", "adam", "/started"]).sync())

    @function
    async def build(self, platform: str, source: Annotated[dagger.Directory, DefaultPath("/")], variables: str = "{}") -> dagger.Directory:
        tests_end = time.time() + TEST_DEADLINE_SECONDS
        settings = json.loads(variables)
        known = settings.pop("KNOWN_TEST_FAILURES", "")
        if platform == "linux/amd64" and not known:
            raise ValueError("The build has no KNOWN_TEST_FAILURES setting, so it cannot judge its tests")
        variables = json.dumps(settings)
        binary = "/target/" + (TARGETS[platform] + "/" if platform == "linux/arm64" else "") + "release/adam"
        compiled = (self.container(platform, source, variables)
                    .with_exec(self.guarded(["cargo", "build", "--locked", "--release", "-p", "adam-cli", "--bin", "adam"], binary))
                    .with_exec(["sh", "-ec", "mkdir -p /retained && cp " + binary + " /retained/adam"]))
        await (dag.container(platform=dagger.Platform(platform)).from_(UBUNTU)
               .with_file("/usr/local/bin/adam", compiled.file("/retained/adam"))
               .with_exec(["adam", "--version"]).sync())
        output = compiled.with_exec(["python3", "scripts/package-release.py", "--binary", "/retained/adam", "--target", TARGETS[platform], "--output", "/output"]).directory("/output")
        if platform != "linux/amd64":
            return output
        output = await output.sync()
        testing = (compiled.with_mounted_cache(TEST_TARGET, dag.cache_volume(f"adam-test-target-linux-amd64-{TOOLCHAIN}-dev"))
                   .with_env_variable("CARGO_TARGET_DIR", TEST_TARGET)
                   .with_env_variable("CARGO_PROFILE_DEV_DEBUG", "0")
                   .with_env_variable("CARGO_PROFILE_TEST_DEBUG", "0"))
        # Before the tests: it takes minutes, more on a crowded engine, and the tests end in time.
        agent = await self.start_agent(testing).sync()
        report = (testing.with_new_file(KNOWN_FAILURES, known)
                  # A new value each time: a build that is tried again must run its tests again, and
                  # not get the engine's stored result of the earlier try.
                  .with_env_variable("TESTS_STARTED_AT", str(time.time_ns()))
                  .with_exec(["python3", "scripts/test-gate-test.py"])
                  # A Linux host has a machine id; the shared Docker credential authority reads it as
                  # the host identity, and container images ship without one.
                  .with_exec(["sh", "-ec", "test -s /etc/machine-id || python3 -c 'import uuid; print(uuid.uuid4().hex)' > /etc/machine-id"])
                  # Unoptimised futures overflow the default 2 MiB thread stack and
                  # abort whole test binaries; release builds don't, so report the
                  # tests themselves.
                  .with_env_variable("RUST_MIN_STACK", "16777216")
                  .with_exec(self.test_report("adam-test-report-main", tests_end - SHELL_TEST_SECONDS, WORKSPACE_TESTS,
                                              "--bound", TEST_TARGET, TEST_TARGET_GIB))
                  # Without the bound: it would empty the cache with the programs this step runs.
                  .with_exec(self.test_report("adam-test-report-shell", tests_end, SHELL_TESTS),
                             insecure_root_capabilities=True)
                  .with_exec(["python3", "scripts/test-gate.py", "--output", "/test-report",
                              "--known", KNOWN_FAILURES,
                              "/test-report/adam-test-report-main.json", "/test-report/adam-test-report-shell.json"])
                  .directory("/test-report"))
        report = await report.sync()
        await self.start_check(testing, compiled.file("/retained/adam"), agent)
        return output.with_directory(".", report)
