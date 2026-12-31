# Changelog

All notable changes to this project are documented in this file. The format
is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this
project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [nats 0.1.1] - 2027-01-01

Released as `nats/v0.1.1`.

### Security

- Module `nats` requires `klauspost/compress` v1.21.0. Versions before v1.20.2 can panic on malformed zstd frames.

## [nats 0.1.0, redis 0.1.0] - 2026-12-23

Released as `nats/v0.1.0`, `redis/v0.1.0`.

### Added

- Module `redis`: a store on Redis with atomic Lua scripts, whose tokens keep rising with the server's clock when data is lost.
- Module `nats`: a store on a NATS JetStream key-value bucket, with revisions as tokens and per-message TTLs.

## [0.1.0] - 2026-12-23

Released as `v0.1.0`.

### Added

- `Client` with `TryLock`, `Lock`, `Do`, `TryDo` and `Lead`: leases on names in a shared store, waiting with jittered backoff, functions that run while holding a name, and leader election that stops the function before it campaigns again.
- `Lease`, which renews itself in the background, ends its `Context` a safety margin before the store may give the name away, counted on the local monotonic clock from the last confirmed request, and carries a fencing `Token` that rises with every lease on the name.
- `Store`, the contract of the stores, with `Memory` for one process and `SQL` for PostgreSQL and SQLite by the database's clock, with `Schema` and `CreateTables`.
- `locktest.Run`, the contract test suite every store passes.
