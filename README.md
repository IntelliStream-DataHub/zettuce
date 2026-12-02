# Zettuce (Zero-Copy Lettuce)

Ultra-low-latency, zero-copy **Valkey-over-RDMA** client family built on a shared, PostgreSQL-style documented C11 RDMA engine (`zettuce-c`) with first-class bindings for **C**, **Java 22+ FFM**, **Rust**, and **Python 3.10+ (`METH_FASTCALL`)** — zero external runtime dependencies across all four languages.

## Modules

| Module | Language / Binding | Key Features |
|---|---|---|
| [`zettuce-c/`](zettuce-c/) | C11 (`libzettuce.so` / `libvalkey_rdma_ffm.so`) | Valkey-over-RDMA RC QP (`IBV_WR_RDMA_WRITE_WITH_IMM`, `IBV_SEND_INLINE`, 64-WR batched RQ, zero-alloc RESP2/3 engine, single-doorbell batching, 16,384-slot Cluster + `MOVED`/`ASK`, Pub/Sub, Sentinel, runtime `dlopen` of `librdmacm.so.1`/`libibverbs.so.1`) |
| [`zettuce-java/`](zettuce-java/) | Java 22+ FFM (`io.zettuce:zettuce-java`) | Zero-dependency (~85 KB JAR) Panama FFM client (`Zettuce`, `ValkeyRdmaConnection`, `ValkeyRdmaBatch`, `ValkeyRdmaPool`, `ValkeyRdmaClusterClient`, `ValkeyRdmaPubSub`, `ValkeyRdmaSentinel`) |
| [`zettuce-rs/`](zettuce-rs/) | Rust (`zettuce-rs` / `use zettuce::*`) | Zero-dependency safe FFI crate (`Client`, `Connection`, `Batch`, `Send + Sync` `Pool`, `ClusterClient`, `PubSub`, `Sentinel`, `auto_reconnect`) |
| [`py-zettuce/`](py-zettuce/) | Python 3.10+ (`py-zettuce` / `import zettuce`) | Native CPython `METH_FASTCALL` C-extension releasing the GIL on every RDMA RTT + `asyncio` support (`AsyncValkeyRdmaConnection`, `AsyncValkeyRdmaPool`) |
| [`tests-jepsen/`](tests-jepsen/) | Jepsen Chaos & Linearizability | Exact Wing & Gong linearizability checker (`Register`, `AtomicCounter`, `MutexLock`), Nemesis fault injection (`DROP_ALL`, 1B/3B/7B RX fragmentation, latency jitter, `SIGKILL`/restart, live `MOVED`/`ASK` flips), and cross-language consistency verification |

## Prerequisites (Linux RDMA Host)

- Linux with active InfiniBand / RoCE / SoftRoCE NIC (`libibverbs.so.1`, `librdmacm.so.1`, `/usr/include/infiniband/verbs.h`; `librdmacm-dev` is optional thanks to `rdma_cma_compat.h` + `dlopen`).
- `gcc` (C11) & `make` for `zettuce-c`
- JDK 22+ & Maven for `zettuce-java`
- Rust (`rustc`/`cargo`) for `zettuce-rs`
- Python 3.10+ dev headers (`python3-dev`) for `py-zettuce`

## Quick Start

```bash
# Build all 4 modules (zettuce-c, zettuce-java, zettuce-rs, py-zettuce)
make

# Run all accuracy, chaos, and Jepsen linearizability suites on local RDMA NIC
make test

# Target a specific RDMA interface IP (auto-detected from /sys/class/infiniband if unset)
VALKEY_RDMA_HOST=192.168.100.50 make test
```

## Multi-Server Valkey RDMA Benchmarking

Start `valkey-server` with `valkey-rdma.so` on Server A (`<server-rdma-ip>`):

```bash
valkey-server --loadmodule /path/to/valkey-rdma.so \
  --rdma-bind <server-rdma-ip> --rdma-port 6379 \
  --bind <server-rdma-ip> --port 6380 \
  --protected-mode no --save "" --appendonly no
```

Then benchmark from Server B across C, Rust, and Python:

```bash
# Pure C RDMA benchmark
./zettuce-c/build/rdma_c_bench <server-rdma-ip> 6379 100000

# Rust RDMA vs TCP benchmark
cargo run --release --manifest-path zettuce-rs/Cargo.toml --example bench -- <server-rdma-ip> 6379 100000 6380

# Python C-extension RDMA vs TCP benchmark
PYTHONPATH=py-zettuce python3 py-zettuce/benchmarks/bench.py <server-rdma-ip> 6379 100000 6380
```

## Measured Performance (Mellanox ConnectX-3 `mlx4_0`)

| Client | RDMA PING pipe=1 (p50 / ops/s) | RDMA GET 64B pipe=1 (p50 / ops/s) | RDMA Pipelined pipe=16 (ops/s) | Same-Host TCP pipe=1 (p50 / ops/s) |
|---|---:|---:|---:|---:|
| **zettuce-c** | **2.77 µs** / 341k | — | **3.32M ops/s** | 10.32 µs / 93k |
| **zettuce-rs** | **2.82 µs** / 346k | **3.24 µs** / 300k | **2.77M ops/s** | 10.00 µs / 99k |
| **zettuce-java** (FFM) | **2.87 µs** / 339k | — | **2.94M ops/s** | 11.09 µs / 87k |
| **py-zettuce** (`METH_FASTCALL`) | **3.01 µs** / 315k | **3.46 µs** / 276k | **2.57M ops/s** | 11.32 µs / 85k |

## License

Apache License 2.0 (see `LICENSE`).
