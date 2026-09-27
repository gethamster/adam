# syntax=docker/dockerfile:1.7
# Standalone Runs build. Whole-system publication uses the adam-runs target in
# examples/branch-agent/Dockerfile to reuse its native compilation.
FROM rust:1.98.1-bookworm@sha256:93ce27a88655056a51dbdd8f5f2d7ddc071c7b0070fb288a37b5a285fc83971e AS build
ENV RUSTUP_TOOLCHAIN=1.98.1
ARG TARGETARCH
ARG SOURCE_DATE_EPOCH
ENV CARGO_TARGET_DIR=/src/target
WORKDIR /src
COPY . .
RUN --mount=type=cache,id=adam-cargo-registry,target=/usr/local/cargo/registry,sharing=locked \
    --mount=type=cache,id=adam-cargo-git,target=/usr/local/cargo/git,sharing=locked \
    --mount=type=cache,id=adam-target-1.98.1-${TARGETARCH},target=/src/target,sharing=locked \
    cargo build --locked --release -p adam-runs --bin adam-runs-server \
    && mkdir /out && cp target/release/adam-runs-server /out/

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && mkdir /runs && chown 10001:10001 /runs
COPY --from=build /out/adam-runs-server /usr/local/bin/adam-runs-server
USER 10001:10001
ENV ADAM_RUNS_DATABASE=/runs/runs.db ADAM_RUNS_BIND=0.0.0.0:8080
EXPOSE 8080
CMD ["/usr/local/bin/adam-runs-server"]
