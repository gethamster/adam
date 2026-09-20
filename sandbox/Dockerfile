# adam-sandbox-base: the image adam-sandbox-docker starts sandbox sessions from.
#
# Mirrors what eve's Docker sandbox backend expects on PATH (`sandbox/backends/docker.ts`): a
# POSIX shell, coreutils, git, curl, and python3 for authored tooling; no Node.js runtime (adam
# carries zero JavaScript). `ripgrep` is intentionally absent so `adam_tools::ripgrep_probe`
# exercises its "rg not on PATH" fallback path the same way a from-scratch container does.
FROM debian:bookworm-slim

RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        bash \
        coreutils \
        git \
        curl \
        ca-certificates \
        python3 \
    && rm -rf /var/lib/apt/lists/*

# The live working directory every backend anchors relative paths to (`SandboxSession.resolvePath`).
RUN mkdir -p /workspace
WORKDIR /workspace

# Sandbox sessions stay alive for repeated `docker exec` calls across a durable session's steps;
# the container's own PID 1 just idles.
CMD ["sleep", "infinity"]
