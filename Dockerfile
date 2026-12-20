FROM rust:1.94-bookworm AS builder

WORKDIR /build

RUN apt-get update \
    && apt-get install -y --no-install-recommends cmake \
    && rm -rf /var/lib/apt/lists/*

COPY Cargo.toml Cargo.lock ./
COPY crates ./crates
COPY apps ./apps
COPY tests ./tests

RUN cargo build --locked --release \
    -p engine-pod \
    -p order-gateway \
    -p market-data \
    -p private-market-data \
    -p identity \
    -p market-simulator

FROM debian:bookworm-slim AS runtime

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl \
    && rm -rf /var/lib/apt/lists/*

FROM runtime AS engine-pod
COPY --from=builder /build/target/release/engine-pod /usr/local/bin/engine-pod
ENV ENGINE_POD_ADDR=0.0.0.0:50051 \
    ENGINE_POD_DATA_DIR=/var/lib/engine-pod/data
VOLUME /var/lib/engine-pod/data
EXPOSE 50051
ENTRYPOINT ["engine-pod"]

FROM runtime AS identity
COPY --from=builder /build/target/release/identity /usr/local/bin/identity
ENV IDENTITY_ADDR=0.0.0.0:8084 \
    IDENTITY_DATA_DIR=/var/lib/identity
VOLUME /var/lib/identity
EXPOSE 8084
ENTRYPOINT ["identity"]

FROM runtime AS order-gateway
COPY --from=builder /build/target/release/order-gateway /usr/local/bin/order-gateway
ENV ORDER_GATEWAY_ADDR=0.0.0.0:8081
EXPOSE 8081
ENTRYPOINT ["order-gateway"]

FROM runtime AS market-data
COPY --from=builder /build/target/release/market-data /usr/local/bin/market-data
ENV MARKET_DATA_ADDR=0.0.0.0:8082
EXPOSE 8082
ENTRYPOINT ["market-data"]

FROM runtime AS private-market-data
COPY --from=builder /build/target/release/private-market-data /usr/local/bin/private-market-data
ENV PRIVATE_DATA_ADDR=0.0.0.0:8083
EXPOSE 8083
ENTRYPOINT ["private-market-data"]

FROM runtime AS market-simulator
COPY --from=builder /build/target/release/market-simulator /usr/local/bin/market-simulator
ENTRYPOINT ["market-simulator"]
