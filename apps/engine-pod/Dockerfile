FROM rust:1.90-bookworm AS builder

WORKDIR /build

RUN apt-get update \
    && apt-get install -y --no-install-recommends cmake \
    && rm -rf /var/lib/apt/lists/*

COPY Cargo.toml Cargo.lock ./
COPY crates ./crates
COPY apps ./apps

RUN cargo build --locked --release -p engine-pod

FROM debian:bookworm-slim

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/*

COPY --from=builder /build/target/release/engine-pod /usr/local/bin/engine-pod

ENV ENGINE_POD_ADDR=0.0.0.0:50051 \
    ENGINE_POD_DATA_DIR=/var/lib/engine-pod/data

VOLUME /var/lib/engine-pod/data
EXPOSE 50051

ENTRYPOINT ["engine-pod"]
