FROM rust:1.95-bookworm AS builder
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY src ./src
COPY load-test/init ./load-test/init
RUN cargo build --release --manifest-path load-test/init/Cargo.toml --target-dir /src/load-test/init/target

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates curl && rm -rf /var/lib/apt/lists/*
COPY --from=builder /src/load-test/init/target/release/load-test-init /usr/local/bin/load-test-init
ENTRYPOINT ["/usr/local/bin/load-test-init"]
