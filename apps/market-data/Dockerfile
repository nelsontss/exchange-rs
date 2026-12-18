FROM rust:1.90-bookworm AS builder

WORKDIR /build

RUN apt-get update \
    && apt-get install -y --no-install-recommends cmake \
    && rm -rf /var/lib/apt/lists/*

COPY Cargo.toml Cargo.lock ./
COPY crates ./crates
COPY apps ./apps

RUN cargo build --locked --release -p market-data

FROM debian:bookworm-slim

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/*

COPY --from=builder /build/target/release/market-data /usr/local/bin/market-data

ENV MARKET_DATA_ADDR=0.0.0.0:8082

EXPOSE 8082

ENTRYPOINT ["market-data"]
