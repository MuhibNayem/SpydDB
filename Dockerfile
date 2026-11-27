# Build the standalone SpydDB server in a pinned Rust image.
#
# `protoc` is in the build stage because `spyd-server`'s build script compiles
# `crates/spyd-server/proto/spyddb/v1/spyddb.proto` for the gRPC surface.
# The `.proto` lives inside the crate, so copying `crates/` brings it along; what
# the image was missing was the compiler, and the build failed with a
# missing-tool error.
# `1.97`, not the `rust-version` the manifest declares: the dependency tree the
# lockfile pins requires it (`wasmtime-internal-core` and its neighbour both
# declare 1.97.0), so a 1.89 image fails at `cargo build` with an MSRV error
# before it reaches any of this repository's code.
#
# The Web Studio is a Svelte app embedded in the binary. It is built once in its
# own Node stage and handed to Cargo through `SPYD_STUDIO_DIST`, so the Rust
# stage needs no Node toolchain.
FROM node:22-bookworm-slim AS studio

ENV COREPACK_ENABLE_DOWNLOAD_PROMPT=0
RUN corepack enable
WORKDIR /studio
COPY crates/spyd-server/studio/package.json crates/spyd-server/studio/pnpm-lock.yaml ./
RUN pnpm install --frozen-lockfile
COPY crates/spyd-server/studio/ ./
RUN SPYD_STUDIO_OUT=/studio/dist pnpm run build

FROM rust:1.97-bookworm AS build

RUN apt-get update \
    && apt-get install --no-install-recommends -y protobuf-compiler \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY benches ./benches
COPY crates ./crates
COPY --from=studio /studio/dist /src/studio-dist
ENV SPYD_STUDIO_DIST=/src/studio-dist
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target \
    cargo build --release --locked -p spyd-server --bin spyd-server --bin spyddb-operator \
    && cp /src/target/release/spyd-server /src/spyd-server \
    && cp /src/target/release/spyddb-operator /src/spyddb-operator

FROM debian:bookworm-slim

RUN apt-get update \
    && apt-get install --no-install-recommends -y ca-certificates curl \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --system --gid 999 spyd \
    && useradd --system --uid 999 --gid 999 --home-dir /var/lib/spyd --create-home spyd

COPY --from=build /src/spyd-server /usr/local/bin/spyd-server
COPY --from=build /src/spyddb-operator /usr/local/bin/spyddb-operator
COPY docker/server.json.example /etc/spyd/server.json

RUN mkdir -p /var/lib/spyd /etc/spyd/tls \
    && chown -R 999:999 /var/lib/spyd /etc/spyd

USER 999:999
VOLUME ["/var/lib/spyd"]
EXPOSE 5432 5433 8080 9090
HEALTHCHECK --interval=10s --timeout=3s --retries=6 \
    CMD curl -fsS http://127.0.0.1:9090/readyz || exit 1
ENTRYPOINT ["spyd-server"]
CMD ["--config", "/etc/spyd/server.json"]
