FROM rust:1.98-bookworm AS build
WORKDIR /src
COPY . .
RUN cargo build --locked --release -p adam-runs --bin adam-runs-server

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && mkdir /runs && chown 10001:10001 /runs
COPY --from=build /src/target/release/adam-runs-server /usr/local/bin/adam-runs-server
USER 10001:10001
ENV ADAM_RUNS_DATABASE=/runs/runs.db ADAM_RUNS_BIND=0.0.0.0:8080
EXPOSE 8080
CMD ["/usr/local/bin/adam-runs-server"]
