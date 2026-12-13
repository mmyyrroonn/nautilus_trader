# Arcus

Native Rust market data and execution adapter for Arcus perpetual futures, with
Python configuration and LiveNode factories.

The protocol implementation follows the [official Arcus API](https://docs.arcus.xyz/).
It uses `nautilus-network` HTTP (`hyper`) and WebSocket (`sockudo-ws`) transports,
exact decimal prices and quantities, reusable Ed25519 signing keys, and bounded
internal queues.

Run the focused Rust tests with `cargo test -p nautilus-arcus` and the protocol
microbenchmarks with `cargo bench -p nautilus-arcus --bench protocol`.
