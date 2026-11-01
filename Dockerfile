# Build the standalone SonicDB server in a pinned Rust image.
FROM rust:1.89-bookworm AS build

WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY benches ./benches
COPY crates ./crates
RUN cargo build --release --locked -p sonic-server --bin sonic-server

FROM debian:bookworm-slim

RUN apt-get update \
    && apt-get install --no-install-recommends -y ca-certificates curl \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --system --home-dir /var/lib/sonic --create-home sonic

COPY --from=build /src/target/release/sonic-server /usr/local/bin/sonic-server
COPY docker/server.json.example /etc/sonic/server.json

RUN mkdir -p /var/lib/sonic /etc/sonic/tls \
    && chown -R sonic:sonic /var/lib/sonic /etc/sonic

USER sonic
VOLUME ["/var/lib/sonic"]
EXPOSE 5433 9090
ENTRYPOINT ["sonic-server", "--config", "/etc/sonic/server.json"]
