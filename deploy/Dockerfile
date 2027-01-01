# syntax=docker/dockerfile:1
# An image with one node binary of this repository and the `truso` CLI, which
# is also the gateway. The build context is the repository root:
#
#   docker build -f deploy/Dockerfile --build-arg PACKAGE=starter \
#     --build-arg BIN=starter-node -t my-node:1 .
#
# PACKAGE is a package of the Cargo workspace, BIN a binary of it. What is sent
# to the builder is in Dockerfile.dockerignore. Pass no secret as a build
# argument: `docker history` shows them.

FROM rust:1.99.1-bookworm AS build
ARG PACKAGE
ARG BIN
WORKDIR /repo
COPY Cargo.toml Cargo.lock ./
COPY crates crates
COPY examples examples
COPY benches benches
COPY proto proto
# The registry and target directory are cache mounts, so a rebuild does not
# compile the dependencies again. The binaries are copied out in the same RUN,
# as the target directory is not part of the layer. `touch`: Cargo compares
# file times, and sources from another checkout can be older than the cached
# build although they differ from it.
RUN --mount=type=cache,id=truso-deploy-cargo-registry,target=/usr/local/cargo/registry,sharing=locked \
    --mount=type=cache,id=truso-deploy-target,target=/repo/target,sharing=locked \
    : "${PACKAGE:?give --build-arg PACKAGE=<package>}" "${BIN:?give --build-arg BIN=<binary>}" \
    && find crates examples benches proto -type f -exec touch {} + \
    && cargo build --release --locked -p "$PACKAGE" --bin "$BIN" -p truso-cli --bin truso \
    && install -D -t /out "target/release/$BIN" target/release/truso

FROM debian:bookworm-slim
# Certificates for TLS to an LLM provider.
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/*
# A volume first mounted on /data/state takes over its owner.
RUN groupadd --system --gid 10001 truso \
    && useradd --system --uid 10001 --gid truso --no-create-home truso \
    && mkdir -p /data/state \
    && chown -R truso:truso /data
COPY --from=build /out/ /usr/local/bin/
# By number, so that Kubernetes can tell that it is not root.
USER 10001:10001
