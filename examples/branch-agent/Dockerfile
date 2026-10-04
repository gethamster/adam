# syntax=docker/dockerfile:1.7
# Both deployment images share the toolchain and native compilation. Build the
# `adam-runs` and `branch-agent` targets with one persistent BuildKit builder.
FROM rust:1.98.1-bookworm@sha256:93ce27a88655056a51dbdd8f5f2d7ddc071c7b0070fb288a37b5a285fc83971e AS tools
RUN rustup target add wasm32-unknown-unknown \
    && cargo install trunk --version 0.21.14 --locked

FROM tools AS build
# Override the source repository stable channel with the installed compiler.
ENV RUSTUP_TOOLCHAIN=1.98.1
ARG TARGETARCH
ARG SOURCE_DATE_EPOCH
ARG ADAM_MODEL_PROVIDER=anthropic
ENV CARGO_TARGET_DIR=/src/target
WORKDIR /src
COPY . .
RUN --mount=type=cache,id=adam-cargo-registry,target=/usr/local/cargo/registry,sharing=locked \
    --mount=type=cache,id=adam-cargo-git,target=/usr/local/cargo/git,sharing=locked \
    --mount=type=cache,id=adam-target-1.98.1-${TARGETARCH},target=/src/target,sharing=locked \
    cd crates/adam-web && trunk build --release --locked --public-url /assets/
RUN --mount=type=cache,id=adam-cargo-registry,target=/usr/local/cargo/registry,sharing=locked \
    --mount=type=cache,id=adam-cargo-git,target=/usr/local/cargo/git,sharing=locked \
    --mount=type=cache,id=adam-target-1.98.1-${TARGETARCH},target=/src/target,sharing=locked \
    test -f crates/adam-web/dist/index.html \
    && cargo build --locked --release -p branch-agent -p adam-runs --bins \
    && ADAM_MODEL_PROVIDER="$ADAM_MODEL_PROVIDER" ./target/release/branch-agent adam-compile /src/examples/branch-agent \
    && mkdir /out \
    && cp target/release/branch-agent target/release/adam-runs-server /out/

FROM debian:bookworm-slim@sha256:3783cc01769c7b2b1b83a5c5ad96c815348e28ed7da68e2e3687004faa906251 AS runtime
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/*

FROM runtime AS adam-runs
RUN mkdir /runs && chown 10001:10001 /runs
COPY --from=build /out/adam-runs-server /usr/local/bin/adam-runs-server
USER 10001:10001
ENV ADAM_RUNS_DATABASE=/runs/runs.db ADAM_RUNS_BIND=0.0.0.0:8080
EXPOSE 8080
CMD ["/usr/local/bin/adam-runs-server"]

FROM runtime AS branch-agent
COPY --from=build /out/branch-agent /usr/local/bin/branch-agent
# Runtime discovery resolves the actual authored Cargo project at ADAM_APP_ROOT.
# Keep this explicit allowlist aligned with the source linked into the binary;
# do not synthesize a marker or include tests, plugins, or the workspace checkout.
COPY --from=build /src/examples/branch-agent/Cargo.toml /src/examples/branch-agent/build.rs /app/
COPY --from=build /src/examples/branch-agent/src /app/src
COPY --from=build /src/examples/branch-agent/ui /app/ui
COPY --from=build /src/examples/branch-agent/agent /app/agent
COPY --from=build /src/examples/branch-agent/.adam /app/.adam
RUN mkdir -p /data && chown -R 10001:10001 /data /app
USER 10001:10001
ENV ADAM_APP_ROOT=/app ADAM_DB=/data/adam.db ADAM_RUNS_API_URL=http://127.0.0.1:8080
EXPOSE 3000
CMD ["branch-agent", "serve", "--bind", "0.0.0.0:3000"]
