FROM rust:1.90-bookworm AS builder

WORKDIR /build

RUN apt-get update \
    && apt-get install -y --no-install-recommends cmake \
    && rm -rf /var/lib/apt/lists/*

COPY Cargo.toml Cargo.lock ./
COPY crates ./crates
COPY apps ./apps

RUN cargo build --locked --release -p identity

FROM debian:bookworm-slim

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl \
    && rm -rf /var/lib/apt/lists/*

COPY --from=builder /build/target/release/identity /usr/local/bin/identity

ENV IDENTITY_ADDR=0.0.0.0:8084 \
    IDENTITY_DATA_DIR=/var/lib/identity

VOLUME /var/lib/identity
EXPOSE 8084

ENTRYPOINT ["identity"]
