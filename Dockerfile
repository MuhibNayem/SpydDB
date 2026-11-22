# Build the standalone SonicDB server in a pinned Rust image.
FROM rust:1.89-bookworm AS build

WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY benches ./benches
COPY crates ./crates
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target \
    cargo build --release --locked -p sonic-server --bin sonic-server \
    && cp /src/target/release/sonic-server /src/sonic-server

FROM debian:bookworm-slim

RUN apt-get update \
    && apt-get install --no-install-recommends -y ca-certificates curl \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --system --home-dir /var/lib/sonic --create-home sonic

COPY --from=build /src/sonic-server /usr/local/bin/sonic-server
COPY docker/server.json.example /etc/sonic/server.json

RUN mkdir -p /var/lib/sonic /etc/sonic/tls \
    && chown -R sonic:sonic /var/lib/sonic /etc/sonic

USER sonic
VOLUME ["/var/lib/sonic"]
EXPOSE 5432 5433 8080 9090
HEALTHCHECK --interval=10s --timeout=3s --retries=6 \
    CMD curl -fsS http://127.0.0.1:9090/readyz || exit 1
ENTRYPOINT ["sonic-server", "--config", "/etc/sonic/server.json"]
