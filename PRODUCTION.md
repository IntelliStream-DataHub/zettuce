# Zettuce Production Operations & Hardening Guide

## Transport Modes
All four bindings (`zettuce-c`, `zettuce-java`, `zettuce-rs`, `py-zettuce`) share the unified C11 engine supporting four transport modes:
- **`RDMA`** (`VALKEY_TRANSPORT_RDMA = 0`): Pure Valkey-over-RDMA (InfiniBand / RoCE / SoftRoCE). Zero-copy TX/RX MRs, `IBV_SEND_INLINE`, 64-WR batched RQ replenishment.
- **`TCP`** (`VALKEY_TRANSPORT_TCP = 1`): Non-blocking `TCP_NODELAY` + `SO_KEEPALIVE` + Linux `io_uring` (with automatic `epoll` fallback) using the exact same zero-alloc RESP2/3 engine, batching, Cluster, Pub/Sub, and Sentinel layers.
- **`AUTO`** (`VALKEY_TRANSPORT_AUTO = 2`): Attempts RDMA on the primary port first and transparently falls back to TCP on `tcp_fallback_port` (or the same port) if no RDMA HCA/runtime is available.
- **`UNIX`** (`VALKEY_TRANSPORT_UNIX = 3`): Local `AF_UNIX` Unix domain sockets using the same `io_uring` / `epoll` engine, ideal for single-host / sidecar deployments with filesystem-permission isolation.

## Security & Network Isolation
- **TLS 1.2 / 1.3 & mTLS over TCP**: Configure `TlsOptions` (`verifyMode = FULL` [default] / `CA_ONLY` / `NONE`, `minVersion = TLS_1_2` / `TLS_1_3`, `caCertFile` / `caCertDir`, `clientCertFile` + `clientKeyFile`, `sniHost`) across standalone, pool, Cluster, and Sentinel connections. The C11 engine loads system `libssl.so.3`/`libcrypto.so.3` (or `1.1`) dynamically via `dlopen` (zero link-time OpenSSL dependency), and the pure-Java fallback uses JSSE with zero external dependencies. Enabling TLS refuses cleartext downgrade to `RDMA` or `UNIX` transports and routes `AUTO` directly to TLS-TCP on `tcp_fallback_port` (falling back to `port` when unset).
- **RDMA Cleartext Notice**: Valkey-over-RDMA (`VALKEY_TRANSPORT_RDMA`) itself transmits credentials and data in **cleartext** (matching upstream `valkey-rdma`). Always run RDMA traffic on an isolated private VLAN/VPC, InfiniBand partition, or encrypted link/tunnel (IPsec, WireGuard, MACsec). For single-host deployments, prefer Unix domain sockets (`AF_UNIX`) protected by filesystem permissions.
- **ACL, Session Replay & Dynamic Credential Rotation**: Configure static `username` + `password` OR supply a dynamic `CredentialsProvider` (`valkey_rdma_cred_cb_t` in C, `CredentialsProvider` in Java/Rust, callable `credentials_provider` in Python) for rotating secrets and short-lived IAM / Vault / OIDC tokens. Zettuce invokes the provider on every initial connect and `reconnect()`, replays `AUTH` → `HELLO 3` → `SELECT` → `CLIENT SETNAME`, and scrubs temporary/stored password buffers with `explicit_bzero()` on exit/close. Session mutations queued inside `MULTI` are deferred and only recorded once `EXEC` commits.

## Retry Safety, Transactions & Batch Errors
- **`SAFE_ONLY` (default)**: Reconnects automatically before issuing a command on a dropped connection (outside transactions), and only retries *mid-flight* drops for read-only/idempotent operations (`PING`, `GET`, `HGET`). Write commands (`SET`, `INCR`, `DEL`, `HSET`, `LPUSH`, and generic `execute`) raise an error on mid-flight drops rather than risking duplicate or out-of-order execution. Cluster redirects (`MOVED`, `ASK`, `TRYAGAIN`) are always retried because the server did not execute the command.
- **Transaction Guard (`MULTI`/`WATCH`)**: Always run `MULTI`/`WATCH` on a dedicated connection—never on a shared Cluster client or concurrently across threads. Zettuce tracks `MULTI` and `WATCH` state in C and the pure-Java fallback: if a connection drops inside `MULTI` or after `WATCH`, the client never reconnects silently or replays `EXEC`/`DISCARD`; every subsequent command fails until the caller sends `EXEC` or `DISCARD` (which returns an error and clears the broken transaction state) or calls `reconnect()`.
- **Batch & `EXEC` Error Values**: When one command inside a pipelined batch or `MULTI`/`EXEC` returns a server error (`-ERR` / `-WRONGTYPE`), Zettuce returns that error as a per-element value (Java `ValkeyCommandException`, Rust `Value::Error(String)`, Python `ValkeyCommandError`) instead of aborting the whole reply array and hiding sibling results.
- **Backoff + Full Jitter**: Reconnect retries apply exponential backoff with full jitter to prevent thundering herds during server restarts.

## Thread Safety & Connection Pool Sizing (HCA Resource Protection)
Each `ValkeyRdmaConnection` / `Connection` / `valkey_rdma_engine_t` is **single-owner** (never share one raw connection concurrently across threads without external locking). Each RDMA connection pins a Queue Pair (QP), Completion Queue (CQ), Protection Domain (PD), and TX/RX Memory Regions (default 1 MiB RX). Always use bounded pools for multi-threaded workloads:
- Set `maxTotal` / `max_size` according to your HCA MR/QP budget and worker concurrency (typically `1–2×` CPU cores per client process).
- Configure `borrowTimeout` (default `5s`) and `idleTimeout` (default `60s`) for clean backpressure and automatic idle eviction.
- **Session-Change Eviction & Single-Use Leases**: On release, pools automatically close and discard any connection whose session state changed (`SELECT`, `AUTH`, `HELLO`, `CLIENT SETNAME`) or that was left in `MULTI`/`WATCH`, opening a fresh connection for the next borrower. In Java, `pool.borrow()` returns a single-use lease (`try (var c = pool.borrow())`) that releases the permit back to the pool once.
- **Java `pool.async()`**: Defaults to a bounded daemon platform-thread pool sized to `maxTotal` (not virtual threads) so blocking native FFM I/O calls never pin virtual-thread carriers.
- Set `ulimit -l unlimited` (or `LimitMEMLOCK=infinity` in systemd) on RDMA hosts.

## Valkey Cluster & Sentinel in Production
- **Multi-Seed Bootstrap**: Pass comma-separated seeds (`"10.99.99.41:6379,10.99.99.42:6379"`) via `clusterSeeds` / `connect_seeds` / `from_seeds`.
- **Thread-Safe Failover & Per-Node Concurrency**: `valkey_rdma_cluster_t` uses **per-node I/O locks** (a stalled shard does not block concurrent commands or slot refreshes on healthy shards) and returns **caller-owned heap replies** (`valkey_rdma_reply_free()` in C) so concurrent readers never race on shared buffers. It automatically refreshes `CLUSTER SLOTS` from any healthy peer/seed when a master dies and retries `TRYAGAIN`/`CLUSTERDOWN` with exponential backoff.
- **RDMA Port Mapping**: If Valkey Cluster advertises TCP ports in `MOVED`/`CLUSTER SLOTS` while RDMA listens at an offset (e.g., TCP `6380`, RDMA `6379`), set `rdmaPortOffset = -1`.
- **Sentinel**: `valkey_rdma_sentinel_get_master()` uses `AUTO` transport so it works with standard TCP Valkey Sentinel and hands off to RDMA for the data plane.

## Packaging & Runtime Dependencies
- **Rust (`zettuce-rs`) & Python (`py-zettuce`)**: Both statically link the vendored C11 `zettuce-c` engine with hidden symbol visibility (`-fvisibility=hidden`), so packaged artifacts require **no** external `libvalkey_rdma_ffm.so` and **no** `LD_LIBRARY_PATH` / rpath. Rust users who prefer linking a custom prebuilt `libvalkey_rdma_ffm.{a,so}` can opt in via `ZETTUCE_LIB_DIR`.
- **RDMA Headers vs. Runtime**: Compiling from source requires `libibverbs-dev` (Debian/Ubuntu) or `rdma-core-devel` (RHEL/AlmaLinux/Fedora). At runtime, `libibverbs.so.1` and `librdmacm.so.1` are loaded via `dlopen`, so `TCP`, `UNIX`, and `AUTO` fallback work on machines without RDMA libraries (and prebuilt Maven Central JARs—as well as Linux `x86_64`/`aarch64` wheels built in CI—need neither a compiler nor RDMA headers).

## Observability & Verification
- **Metrics**: Query `conn.metrics()` (and `pool.metrics()`) to export `tx_bytes`, `rx_bytes`, `tx_ops`, `rx_wraps`, `cq_errors`, `commands_total`, `commands_failed`, `reconnects`, `retries`, and `active_transport` to Prometheus/Micrometer/OpenTelemetry.
- **Sanitizers, Fuzzing & Packaging**: Run `make -C zettuce-c check-asan` (100,000-iteration RESP2/3 fuzzer + C tests under ASan/UBSan/LSan) and `bash tests/test_packaging.sh` (out-of-repo Rust crate & Python sdist/wheel static-link tests) in CI.
