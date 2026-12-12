# exchange-rs

A mock exchange in Rust, built on [`matching-engine-rs`](https://crates.io/crates/matching-engine-rs).

Status: exploratory. The use cases are not decided yet, so nothing here assumes a
shape beyond "something that wraps the matching engine".

## What the engine gives us

`matching-engine-rs` 0.1.0 provides price-time matching for limit orders with
GTC, post-only, IOC and FOK, an ordered event stream over a bounded broadcast
ring, a read-only L2 book, and in-memory checkpoint/restore.

It deliberately has no persistence, accounts, balances, fees, risk or
networking. Those are this repository's problem, if the use cases need them.

## Open questions

- What is the mock exchange for: simulation, backtesting, paper trading, a
  latency harness, teaching, or a test venue for other services?
- What wraps the engine: an account/ledger layer, an order gateway, market data
  fan-out, an admin API?
- What is the smallest version that is useful?
