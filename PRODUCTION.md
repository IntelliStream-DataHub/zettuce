# Zettuce Production Operations & Hardening Guide

## Transport Modes
All four bindings (`zettuce-c`, `zettuce-java`, `zettuce-rs`, `py-zettuce`) share the unified C11 engine supporting three transport modes:
- **`RDMA`** (`VALKEY_TRANSPORT_RDMA = 0`): Pure Valkey-over-RDMA (InfiniBand / RoCE / SoftRoCE). Zero-copy TX/RX MRs, `IBV_SEND_INLINE`, 64-WR batched RQ replenishment.
- **`TCP`** (`VALKEY_TRANSPORT_TCP = 1`): Non-blocking `TCP_NODELAY` + `SO_KEEPALIVE` + `epoll` using the exact same zero-alloc RESP2/3 engine, batching, Cluster, Pub/Sub, and Sentinel layers.
- **`AUTO`** (`VALKEY_TRANSPORT_AUTO = 2`): Attempts RDMA on the primary port first and transparently falls back to TCP on `tcp_fallback_port` (or the same port) if no RDMA HCA/runtime is available.

## Security & Network Isolation
- **Wire Encryption (No Built-In TLS Yet)**: **Both** Valkey-over-RDMA and Zettuce's TCP transport send credentials (`AUTH`/`HELLO`) and data in **cleartext** — native TLS over TCP is not yet implemented. Always run RDMA and TCP traffic on an isolated private VLAN/VPC, InfiniBand partition, or encrypted link/tunnel (IPsec, WireGuard, MACsec, or a local TLS sidecar proxy such as `stunnel`/Envoy for untrusted TCP networks). For single-host deployments, prefer Unix domain sockets (`AF_UNIX`) protected by filesystem permissions.
- **ACL & Session Replay**: Configure `username` + `password`, `database`, `respVersion`, and `clientName` in connection options (or via `AUTH`/`SELECT`/`HELLO 3`/`CLIENT SETNAME`). Zettuce stores session state in C and replays `HELLO` → `AUTH` → `SELECT` → `CLIENT SETNAME` automatically on every `reconnect()` (and zeros password buffers on `close()`).

## Retry Safety & Transactions
- **`SAFE_ONLY` (default)**: Reconnects automatically before issuing a command on a dropped connection (outside transactions), and only retries *mid-flight* drops for read-only/idempotent operations (`PING`, `GET`, `HGET`). Write commands (`SET`, `INCR`, `DEL`, `HSET`, `LPUSH`, and generic `execute`) raise an error on mid-flight drops rather than risking duplicate or out-of-order execution. Cluster redirects (`MOVED`, `ASK`, `TRYAGAIN`) are always retried because the server did not execute the command.
- **Transaction Guard (`MULTI`/`WATCH`)**: On dedicated connections, Zettuce tracks `MULTI` and `WATCH` state in C and the pure-Java fallback. If a connection drops inside `MULTI` or after `WATCH`, the client never reconnects silently or replays `EXEC`/`DISCARD`: every subsequent command fails until the caller sends `EXEC` or `DISCARD` (which returns an error and clears the broken transaction state) or calls `reconnect()`. Pools automatically evict any connection left in `MULTI` state.
- **Backoff + Full Jitter**: Reconnect retries apply exponential backoff with full jitter to prevent thundering herds during server restarts.

## Connection Pool Sizing (HCA Resource Protection)
Each RDMA connection pins a Queue Pair (QP), Completion Queue (CQ), Protection Domain (PD), and TX/RX Memory Regions (default 1 MiB RX). Always use bounded pools:
- Set `maxTotal` / `max_size` according to your HCA MR/QP budget and worker concurrency (typically `1–2×` CPU cores per client process).
- Configure `borrowTimeout` (default `5s`) and `idleTimeout` (default `60s`) for clean backpressure and automatic idle eviction.
- Set `ulimit -l unlimited` (or `LimitMEMLOCK=infinity` in systemd) on RDMA hosts.

## Valkey Cluster & Sentinel in Production
- **Multi-Seed Bootstrap**: Pass comma-separated seeds (`"10.99.99.41:6379,10.99.99.42:6379"`) via `clusterSeeds` / `connect_seeds` / `from_seeds`.
- **Thread-Safe Failover**: `valkey_rdma_cluster_t` is internally mutex-protected and automatically refreshes `CLUSTER SLOTS` from any healthy peer/seed when a master dies, plus retries `TRYAGAIN`/`CLUSTERDOWN` with exponential backoff.
- **RDMA Port Mapping**: If Valkey Cluster advertises TCP ports in `MOVED`/`CLUSTER SLOTS` while RDMA listens at an offset (e.g., TCP `6380`, RDMA `6379`), set `rdmaPortOffset = -1`.
- **Sentinel**: `valkey_rdma_sentinel_get_master()` uses `AUTO` transport so it works with standard TCP Valkey Sentinel and hands off to RDMA for the data plane.

## Observability & Verification
- **Metrics**: Query `conn.metrics()` (and `pool.metrics()`) to export `tx_bytes`, `rx_bytes`, `tx_ops`, `rx_wraps`, `cq_errors`, `commands_total`, `commands_failed`, `reconnects`, `retries`, and `active_transport` to Prometheus/Micrometer/OpenTelemetry.
- **Sanitizers & Fuzzing**: Run `make -C zettuce-c check-asan` in CI to execute both the 100,000-iteration RESP2/3 fuzzer and the C test suite under AddressSanitizer, UndefinedBehaviorSanitizer, and LeakSanitizer.
