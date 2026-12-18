FROM rust:1.90-bookworm AS builder

WORKDIR /build

RUN apt-get update \
    && apt-get install -y --no-install-recommends cmake \
    && rm -rf /var/lib/apt/lists/*

COPY Cargo.toml Cargo.lock ./
COPY crates ./crates
COPY apps ./apps

RUN cargo build --locked --release -p order-gateway

FROM debian:bookworm-slim

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/*

COPY --from=builder /build/target/release/order-gateway /usr/local/bin/order-gateway

ENV ORDER_GATEWAY_ADDR=0.0.0.0:8081

EXPOSE 8081

ENTRYPOINT ["order-gateway"]
