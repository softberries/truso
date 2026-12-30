# syntax=docker/dockerfile:1
# Images of the demo. Build context: the repository root (compose.yml sets it);
# what is sent is in Dockerfile.dockerignore. Targets: app (nodes, gateway,
# feeder, world, CLI), driver (Python), portal (Node).

FROM rust:1.99.1-bookworm AS build
WORKDIR /repo
COPY Cargo.toml Cargo.lock ./
COPY crates crates
COPY examples examples
COPY benches benches
COPY proto proto
# The registry and target directory are cache mounts: a rebuild compiles only
# what changed. The binaries are copied out in the same RUN, as the target
# directory is not part of the layer. v2 is built first: both builds write
# target/release/dispute-node.
RUN --mount=type=cache,id=truso-demo-cargo-registry,target=/usr/local/cargo/registry,sharing=locked \
    --mount=type=cache,id=truso-demo-target,target=/repo/target,sharing=locked \
    cargo build --release --locked -p dispute-agent --features v2 --bin dispute-node \
    && install -D target/release/dispute-node /out/dispute-node-v2 \
    && cargo build --release --locked -p dispute-agent -p truso-cli --bins \
    && install -t /out target/release/dispute-node target/release/feeder \
        target/release/world target/release/truso

FROM debian:bookworm-slim AS app
# Certificates for TLS to a real LLM provider.
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/*
RUN useradd --system --uid 10001 --no-create-home truso \
    && mkdir -p /data/state /data/blobs /data/wipe/node-1 /data/wipe/node-2 /data/wipe/node-3 \
    && chown -R truso /data
COPY --from=build /out/ /usr/local/bin/
USER truso

FROM python:3.13-slim-bookworm AS driver
# The docker client only: the driver talks to the host's daemon.
COPY --from=docker:29-cli /usr/local/bin/docker /usr/local/bin/docker
COPY examples/dispute-agent/demo/driver/requirements.txt /tmp/requirements.txt
COPY sdks/python /tmp/sdk
RUN pip install --no-cache-dir --disable-pip-version-check -r /tmp/requirements.txt /tmp/sdk \
    && rm -rf /tmp/sdk /tmp/requirements.txt \
    && mkdir -p /run/client-tokens /run/gateway-tokens
COPY examples/dispute-agent/demo/driver /app
COPY examples/dispute-agent/demo/tokens.example.json /app/tokens.example.json
WORKDIR /app
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1

FROM node:24-bookworm-slim AS portal-build
RUN npm install --global pnpm@10.28.2
# The repository's layout, so that the portal's file: dependency resolves.
WORKDIR /repo/sdks/typescript
COPY sdks/typescript/package.json sdks/typescript/pnpm-lock.yaml ./
RUN pnpm install --frozen-lockfile
COPY sdks/typescript ./
RUN pnpm build
WORKDIR /repo/examples/dispute-agent/demo/portal
COPY examples/dispute-agent/demo/portal ./
RUN npm install --no-audit --no-fund --no-package-lock \
    && npx tsc \
    && npm prune --omit=dev --no-audit --no-fund --no-package-lock

FROM node:24-bookworm-slim AS portal
COPY --from=portal-build /repo/sdks/typescript/package.json /repo/sdks/typescript/package.json
COPY --from=portal-build /repo/sdks/typescript/dist /repo/sdks/typescript/dist
COPY --from=portal-build /repo/examples/dispute-agent/demo/portal /repo/examples/dispute-agent/demo/portal
WORKDIR /repo/examples/dispute-agent/demo/portal
USER node
