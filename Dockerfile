# rust-toolchain.toml is not copied: it selects floating stable, and this image stays on 1.95.
FROM rust:1.95-bookworm AS builder
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY src ./src
RUN cargo build --release --features server --bin iceberg-rest-server

FROM debian:bookworm-slim
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --uid 10001 --create-home --shell /usr/sbin/nologin iceberg
COPY --from=builder /src/target/release/iceberg-rest-server /usr/local/bin/iceberg-rest-server
USER iceberg
EXPOSE 8080
ENTRYPOINT ["iceberg-rest-server", "--config", "/etc/iceberg-rest/config.yaml"]
