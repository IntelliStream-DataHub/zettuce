# Changelog

## Unreleased (Hardening, Performance & Packaging Release)

### Behaviour & API Changes

Applications upgrading from `0.9.2` should review the following intentional behaviour changes:

- **Connection failure & parse error isolation (`CE-1`)**: Failed writes, unexpected/corrupt RESP frames, and protocol framing errors now immediately mark the connection disconnected so subsequent commands cannot read stale or out-of-sync replies.
- **Strict retry policy enforcement (`RT-1`, `RT-2`)**:
  - `SAFE_ONLY` (default) only retries mid-flight drops for idempotent read commands (`PING`, `GET`, `HGET`). Writes (`SET`, `INCR`, `DEL`, `HSET`, `LPUSH`, generic `execute`) and pipelined batches never silently retry mid-flight.
  - `RETRY_NONE` performs zero reconnects or retries; `RETRY_SAFE_ONLY` applies consistently across standalone connections and Cluster clients across C, Java, Rust, and Python.
- **`MULTI` / `WATCH` drop protection (`RT-3`)**: If a connection drops inside `MULTI` or after `WATCH`, Zettuce never silently reconnects or replays commands. Every subsequent command fails until the caller issues `EXEC` or `DISCARD` (which fails and clears broken transaction state) or explicitly calls `reconnect()`.
- **Strict expiry validation (`SE-4`)**: Zero, negative, `NaN`, infinite, or overflowing `EX`/`PX` TTL values are now rejected with an error instead of silently turning into keys with no expiry or truncated durations.
- **Pool session-state eviction (`PL-1`)**: On release, connection pools across Java, Rust, and Python now close and discard any connection whose session state changed (`SELECT`, `AUTH`, `HELLO`, `CLIENT SETNAME`) or that was left in `MULTI`/`WATCH`, opening a clean connection for the next borrower. In Java, `pool.borrow()` also returns a single-use lease (`PL-2`).
- **Typed server errors vs. transport errors (`CB-3`)**: Server errors (`-ERR`, `-WRONGTYPE`, etc.) now return a dedicated C status code (`VALKEY_RDMA_FFM_SERVER_ERR = -6`) and map to `ValkeyCommandException` (Java), `Error::Server` (Rust), and `ValkeyCommandError` (Python) rather than transport errors.
- **Per-element error values in batches and `EXEC` (`CB-4`)**: When a command inside a pipelined batch or `MULTI`/`EXEC` returns a server error, Zettuce now returns it as an error value in the reply list (`ValkeyCommandException` in Java, `Value::Error(String)` in Rust, `ValkeyCommandError` in Python) instead of aborting the whole reply array and hiding sibling results.
- **Bounded platform-thread async executor (`PF-5`)**: Java `ValkeyRdmaPool.async()` now defaults to a bounded daemon platform-thread pool sized to `maxTotal` (with submission-time `borrowTimeout` enforcement) rather than virtual threads, preventing native FFM I/O from pinning JVM virtual-thread carriers.
- **Static C11 linking for Rust and Python (`PK-1`, `PK-2`)**:
  - `zettuce-rs` now compiles and statically links the bundled `zettuce-c` engine with hidden symbol visibility (`-fvisibility=hidden`, `links = "valkey_rdma_ffm"`, `cc` build dependency, zero runtime crate dependencies, zero rpath or runtime `libvalkey_rdma_ffm.so` dependency). Linking a custom prebuilt `libvalkey_rdma_ffm.{a,so}` remains available as an opt-in via `ZETTUCE_LIB_DIR`.
  - `py-zettuce` now compiles and statically links `zettuce-c` directly into `zettuce._zettuce_ext` with hidden symbol visibility (no bundled `.so` or rpath).
  - Building from source requires RDMA development headers (`libibverbs-dev` on Debian/Ubuntu or `rdma-core-devel` on RHEL/AlmaLinux/Fedora); RDMA runtime libraries (`libibverbs.so.1`, `librdmacm.so.1`) remain dynamically loaded via `dlopen` so TCP and Unix transports work on machines without RDMA libraries.

### Additional Fixes & Improvements

- **C Engine Integrity (`CE-2..CE-10`)**: Fixed batch leftover-byte desync, 64-bit oversized command framing, partial-frame RDMA/TCP timeout budgets, locale-independent RESP3 double parsing, deferred in-`MULTI` session state tracking, arbitrary-length credentials/seeds, `AF_UNIX` backlog retries, and `tcp_src_addr` bind errors.
- **Cluster Concurrency & Failover (`CL-1..CL-3`, `PF-4`)**: Deep-copied caller-owned Cluster replies (`valkey_rdma_reply_free`), per-node I/O locks with non-blocking `trylock` topology refresh and retired-node interrupt tracking, empty/null host rejection, and stale-node pruning.
- **Lifecycle & Cancellation (`LC-1..LC-4`)**: Interrupt-safe closing across `io_uring`, `epoll`, RDMA, and Cluster; safe Python `asyncio` cancellation and native handle guards; automatic abandoned-batch cleanup.
- **Security (`SE-1..SE-6`)**: Fixed Java UTF-16 surrogate leaks, removed CWD `.so` loading, added argument/length overflow checks, zeroed credential buffers on close, documented cleartext TCP/RDMA transport expectations, and added Sentinel auth support.
- **Client Fixes (`CB-1`, `CB-2`, `CB-5`, `CB-6`, `PL-3`, `PL-4`)**: Bounded Pub/Sub message buffering during subscribe/unsubscribe, instant zero-timeout `poll(0)`, PEP 3118 buffer-protocol pinning and strict `TypeError` validation in Python, pure-Java fallback parity (`SELECT`/deferred `MULTI`/Unix timeouts/parse bounds), Python pool `Condition` wakeup, and Java arena cleanup on connect failure.
- **Performance (`PF-1..PF-3`, `PF-6`, `PF-7`)**: Linear `rx_boundary` read cursor, incremental zero-alloc RESP frame scanner, removed FFM `critical` from potentially blocking downcalls and switched CRC16 to a compile-time table, released Python GIL during `batch_add*`, and bulk-copied ASCII strings in Java.
- **Verification**: Added deterministic fault-injection harnesses (`fake_resp_server.py`, RDMA stub CQ suite, stateful reader fuzzer), out-of-repo packaging & no-RDMA CI checks, and verified the full C, Java 25, Rust, Python, ASan/UBSan/LSan, and 5-scenario Jepsen chaos/linearizability suites on live InfiniBand RDMA hardware.
