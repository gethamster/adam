"""Build Adam once and package that executable for managed publication."""
import json
from typing import Annotated
import dagger
from dagger import DefaultPath, dag, function, object_type

RUST = "rust@sha256:620dbcd124499c59e2406d3741574b5c5838cf9eb9656f0c3a03948f79b02959"
UBUNTU = "ubuntu@sha256:076e7bf82319619f28dd0aa9c02ab34b055ad37100395b4f49a2ffba04fb5e11"
TARGETS = {"linux/amd64": "x86_64-unknown-linux-gnu", "linux/arm64": "aarch64-unknown-linux-gnu"}


@object_type
class AdamBuild:
    def container(self, platform: str, source: dagger.Directory, variables: str) -> dagger.Container:
        if platform not in TARGETS:
            raise ValueError("Use the native worker for macOS artifacts")
        toolchain = dag.container(platform=dagger.Platform(platform)).from_(RUST)
        result = (dag.container(platform=dagger.Platform(platform)).from_(UBUNTU)
                  .with_exec(["sh", "-ec", "apt-get update && apt-get install -y --no-install-recommends build-essential clang ca-certificates git python3 cmake ninja-build pkg-config libclang-dev libssl-dev && rm -rf /var/lib/apt/lists/*"])
                  .with_directory("/usr/local/rustup", toolchain.directory("/usr/local/rustup"))
                  .with_directory("/usr/local/cargo", toolchain.directory("/usr/local/cargo"))
                  .with_env_variable("PATH", "/usr/local/cargo/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin")
                  .with_env_variable("RUSTUP_HOME", "/usr/local/rustup")
                  .with_env_variable("CARGO_HOME", "/usr/local/cargo")
                  .with_mounted_cache("/usr/local/cargo/registry", dag.cache_volume("adam-cargo-registry"))
                  .with_mounted_cache("/usr/local/cargo/git", dag.cache_volume("adam-cargo-git"))
                  .with_mounted_cache("/target", dag.cache_volume("adam-target-" + platform.replace("/", "-")))
                  .with_env_variable("CARGO_TARGET_DIR", "/target")
                  .with_env_variable("RUSTUP_TOOLCHAIN", "1.98.0")
                  .with_env_variable("CARGO_BUILD_JOBS", "2")
                  .with_env_variable("CARGO_INCREMENTAL", "0")
                  .with_env_variable("CC", "clang")
                  .with_directory("/source", source, exclude=["target", ".git", "dist"])
                  .with_workdir("/source"))
        for name, value in json.loads(variables).items():
            if name in {"CARGO_TARGET_DIR", "CARGO_HOME", "RUSTUP_TOOLCHAIN", "RUSTUP_HOME", "CARGO_BUILD_JOBS", "CARGO_INCREMENTAL", "PATH", "HOME", "CC"}:
                raise ValueError("Build variable conflicts with the pinned worker settings")
            result = result.with_env_variable(name, value)
        return result

    @function
    async def test(self, platform: str, source: Annotated[dagger.Directory, DefaultPath("/")], variables: str = "{}") -> str:
        return await self.container(platform, source, variables).with_exec(["cargo", "test", "--locked", "--release", "-p", "adam-cli", "--lib"]).stdout()

    @function
    async def build(self, platform: str, source: Annotated[dagger.Directory, DefaultPath("/")], variables: str = "{}") -> dagger.Directory:
        compiled = (self.container(platform, source, variables)
                    .with_exec(["cargo", "build", "--locked", "--release", "-p", "adam-cli", "--bin", "adam"])
                    .with_exec(["sh", "-ec", "mkdir -p /retained && cp /target/release/adam /retained/adam"]))
        await (dag.container(platform=dagger.Platform(platform)).from_(UBUNTU)
               .with_file("/usr/local/bin/adam", compiled.file("/retained/adam"))
               .with_exec(["adam", "--version"]).sync())
        return compiled.with_exec(["python3", "scripts/package-release.py", "--binary", "/retained/adam", "--target", TARGETS[platform], "--output", "/output"]).directory("/output")
