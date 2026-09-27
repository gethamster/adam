FROM rust:1-bookworm AS build
WORKDIR /src
COPY . .
RUN rustup target add wasm32-unknown-unknown && cargo install trunk --version 0.21.14 --locked
RUN cd crates/adam-web && trunk build --release --locked --public-url /assets/
RUN test -f crates/adam-web/dist/index.html && cargo build --locked --release -p branch-agent
RUN ./target/release/branch-agent adam-compile /src/examples/branch-agent

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates && rm -rf /var/lib/apt/lists/*
COPY --from=build /src/target/release/branch-agent /usr/local/bin/branch-agent
COPY --from=build /src/examples/branch-agent/agent /app/agent
COPY --from=build /src/examples/branch-agent/.adam /app/.adam
RUN mkdir -p /data && chown -R 10001:10001 /data /app
USER 10001:10001
ENV ADAM_APP_ROOT=/app ADAM_DB=/data/adam.db ADAM_RUNS_API_URL=http://127.0.0.1:8080
EXPOSE 3000
CMD ["branch-agent", "serve", "--bind", "0.0.0.0:3000"]
