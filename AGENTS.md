# Zettuce Agent Guide

Zettuce (Zero-Copy Lettuce) is a multi-language Valkey-over-RDMA client suite backed by a single language-neutral C11 RDMA engine (`zettuce-c`).

## Repository Layout

- `zettuce-c/` — C11 Valkey-over-RDMA transport, zero-alloc RESP2/3 engine, batching, Cluster (`MOVED`/`ASK`), Pub/Sub, Sentinel, mock Nemesis server, C bench, and C accuracy/fault tests (`make -C zettuce-c check`).
- `zettuce-java/` — Zero-dependency Java 22+ FFM client (`mvn -f zettuce-java/pom.xml package`).
- `zettuce-observability/` — Optional Micrometer & OpenTelemetry module (`mvn test -pl zettuce-observability`).
- `zettuce-spring/` — Optional Spring Data Redis (`RedisTemplate`, `@Cacheable`) & Spring Boot AutoConfiguration module (`mvn test -pl zettuce-spring`).
- `zettuce-micronaut/` — Optional Micronaut Cache (`@Cacheable`, `SyncCache`/`AsyncCache`) & `ZettuceTemplate` module (`mvn test -pl zettuce-micronaut`).
- `pom.xml` — Root multi-module Maven reactor (`mvn test`).
- `zettuce-rs/` — Zero-dependency Rust FFI crate (`cargo test --manifest-path zettuce-rs/Cargo.toml`).
- `py-zettuce/` — Native CPython `METH_FASTCALL` GIL-releasing C-extension + `asyncio` (`make -C py-zettuce test`).
- `tests-jepsen/` — Exact Wing & Gong linearizability checker and 5-scenario live RDMA & cross-language Jepsen chaos suite (`python3 tests-jepsen/jepsen_rdma_suite.py`).

## Coding & Documentation Standards

- **C11 (`zettuce-c/`, `py-zettuce/csrc/`)**: Compile cleanly under `-std=c11 -O3 -Wall -Wextra -Werror -fPIC`.
- **PostgreSQL-style comments**: Every C header and source file must start with a `/*-------------------------------------------------------------------------` big-picture banner explaining protocol invariants, memory ownership, and concurrency rules, plus function headers and concise small-picture invariant comments.
- **Language-neutral C ABI**: Never add JVM-, Rust-, or Python-specific types or callbacks into `zettuce-c/include/`.
- **Valkey-over-RDMA wire invariants**:
  - `RegisterXferMemory` (opcode 3) must only be sent on establishment and when `recv_offset == recv_length`.
  - When consuming the final bytes of `recv_buf`, copy any returned scalar string into the C arena *before* calling `valkey_rdma_rx_consume()`.
  - Keep pure userspace metadata accessors and `valkey_rdma_key_slot` zero-syscall and lock-free so Java FFM `Linker.Option.critical(false)` remains safe; never mark I/O, locking, or verbs downcalls as `critical`.
- **Testing**: Run `make test` (all four language suites + Jepsen chaos & linearizability suite) on RDMA hardware before finalizing changes.
