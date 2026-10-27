FROM rust@sha256:114c7a4425406451c2866b6aafe69fe29b1b298832db1277d411ac73c82d04d6 AS builder
WORKDIR /src
COPY . .
ENV RUSTUP_TOOLCHAIN=1.99.0
RUN cargo build --locked -p local-knowledge-agent -p adam-sandbox-openshell --bin local-knowledge-agent --bin adam-openshell-file
RUN target/debug/local-knowledge-agent adam-compile /src/examples/local-knowledge-agent
RUN find crates examples -type f \( -name "*.rs" -o -name "Cargo.toml" \) -print0 | sort -z | xargs -0 sha256sum > /src/source.sha256
RUN sha256sum Cargo.toml Cargo.lock rust-toolchain.toml >> /src/source.sha256

FROM nvcr.io/nvidia/base/ubuntu@sha256:d9461f428eea54e553add3a5158a0f245c6e1ea73efc59fff8e98e3d4a38e378
COPY --from=builder /src/target/debug/adam-openshell-file /usr/local/bin/adam-openshell-file
COPY --from=builder /src/target/debug/local-knowledge-agent /usr/local/bin/adam
COPY --from=builder --chown=1000:1000 /src/examples/local-knowledge-agent/.adam/ /sandbox/.adam/
COPY --from=builder /src/source.sha256 /usr/local/share/adam-source.sha256
WORKDIR /sandbox
CMD ["/bin/sleep", "infinity"]
