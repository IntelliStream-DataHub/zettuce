/*-------------------------------------------------------------------------
 *
 * valkey_rdma_ffm.h
 *      Flat, zero-copy C RDMA client ABI designed for Java FFM (Project Panama).
 *
 * BIG PICTURE
 * -----------
 * This library implements a Linux userspace client for the Valkey-over-RDMA
 * transport protocol (matching Valkey 8.0+ src/rdma.c and libvalkey's rdma.c)
 * while exposing a deliberately flat, handle-based C ABI tuned for Java's
 * Foreign Function & Memory (FFM) API (JEP 454, JDK 22+).
 *
 * Why a dedicated C library instead of JNI or raw libvalkey bindings?
 *   1. Shared-Memory Cursor Block (valkey_rdma_state_t): The first 64-byte
 *      cache line of every valkey_rdma_conn_t is a documented ABI struct
 *      holding tx_offset, tx_length, rx_offset, recv_offset, recv_length,
 *      connected, and MR generation counters. Java maps it once as a 64-byte
 *      MemorySegment, eliminating FFM calls for cursor reads and non-wrapping
 *      RX consumes.
 *   2. Fused TX + Bounded CQ Spin: valkey_rdma_tx_commit_and_poll() fuses
 *      ibv_post_send() and bounded userspace CQ polling into a SINGLE C call
 *      per Valkey round-trip. Only pure userspace field accessors (and
 *      valkey_rdma_key_slot) may be bound with Java FFM Linker.Option.critical;
 *      all I/O, locking, and verbs functions use regular downcalls so JVM
 *      safepoints and GC are never blocked on any transport.
 *   3. Zero-Copy MR Exposure: Java encodes RESP commands straight into the
 *      pinned TX MR (send_buf) and decodes RESP replies straight out of the
 *      pinned RX MR (recv_buf) via MemorySegments with zero extra copies.
 *   4. Batched Recv WR Replenishment: Incoming completions accumulate
 *      consumed receive WRs and re-post them in batches of 64, eliminating
 *      98%+ of ibv_post_recv() calls and RX PCIe MMIO doorbells.
 *   5. Runtime dlopen() of librdmacm.so.1 and libibverbs.so.1 lets a single
 *      JAR/shared library load gracefully on hosts without RDMA hardware or
 *      development packages installed.
 *
 * WIRE PROTOCOL SUMMARY (Valkey-over-RDMA)
 * ----------------------------------------
 *   - Transport: Reliable Connection (IBV_QPT_RC) established via RDMA CM
 *     (RDMA_PS_TCP).
 *   - Control plane: 32-byte valkey_rdma_cmd_t frames exchanged via two-sided
 *     IBV_WR_SEND / ibv_post_recv (pre-posted depth = 1024). On connection
 *     establishment, each peer sends RegisterXferMemory (opcode 3) advertising
 *     the virtual address, length, and rkey of its pinned RX buffer.
 *   - Data plane: Senders stream bytes into the peer's advertised RX buffer
 *     sequentially via one-sided IBV_WR_RDMA_WRITE_WITH_IMM, encoding the chunk
 *     byte count in imm_data (network byte order). When a receiver has consumed
 *     its entire RX buffer (recv_offset == recv_length), it sends a fresh
 *     RegisterXferMemory command, resetting offsets to 0 and granting the peer
 *     credit for the next buffer cycle.
 *
 * CONCURRENCY & OWNERSHIP MODEL
 * -----------------------------
 *   - A valkey_rdma_conn_t is owned by a single I/O thread at a time (either the
 *     caller's thread in RdmaFastConnection or a single Netty RdmaEventLoop
 *     thread). No internal mutexes are taken on the data path.
 *   - All DMA buffers (cmd_buf, recv_buf, send_buf) are allocated and owned by
 *     this C library for the lifetime of the connection. Java wraps rx_base,
 *     tx_base, and state_ptr in MemorySegments and must never access them after
 *     valkey_rdma_close().
 *   - tx_base may change if the server sends a RegisterXferMemory with a
 *     different buffer size; tx_generation increments whenever that happens.
 *
 *-------------------------------------------------------------------------
 */
#ifndef VALKEY_RDMA_FFM_H
#define VALKEY_RDMA_FFM_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

/*
 * Standard return codes across the FFM ABI.
 * Non-negative values indicate success or byte/event counts; negative values
 * distinguish fatal transport errors from peer EOF, timeouts, and unavailable
 * RDMA runtimes.
 */
#define VALKEY_RDMA_FFM_OK          0
#define VALKEY_RDMA_FFM_ERR        -1
#define VALKEY_RDMA_FFM_EOF        -2
#define VALKEY_RDMA_FFM_TIMEOUT    -3
#define VALKEY_RDMA_FFM_AGAIN      -4
#define VALKEY_RDMA_FFM_UNAVAIL    -5
#define VALKEY_RDMA_FFM_SERVER_ERR -6

/* Default local RX Memory Region size (1 MiB, matching Valkey's rdma.c). */
#define VALKEY_RDMA_DEFAULT_RX_LEN (1024U * 1024U)

/* Transport selection modes for valkey_rdma_connect_ex() / engine_connect_ex(). */
#define VALKEY_TRANSPORT_RDMA 0 /* Pure Valkey-over-RDMA (IB/RoCE/SoftRoCE) */
#define VALKEY_TRANSPORT_TCP  1 /* Pure TCP (TCP_NODELAY, Linux io_uring / epoll) */
#define VALKEY_TRANSPORT_AUTO 2 /* Try RDMA first, fall back cleanly to TCP */
#define VALKEY_TRANSPORT_UNIX 3 /* Linux Unix domain socket (AF_UNIX, io_uring / epoll) */

/* TLS peer verification modes for valkey_rdma_tls_config_t.verify_mode. */
#define VK_TLS_VERIFY_FULL 0 /* Verify peer certificate chain and hostname/IP SAN (default) */
#define VK_TLS_VERIFY_CA   1 /* Verify peer certificate chain only (skip hostname check) */
#define VK_TLS_VERIFY_NONE 2 /* Disable peer verification (testing/dev only) */

/* Minimum TLS protocol version constants (0 -> default TLS 1.2). */
#define VK_TLS_VERSION_DEFAULT 0
#define VK_TLS_VERSION_1_2     0x0303
#define VK_TLS_VERSION_1_3     0x0304

/*
 * Flat 56-byte TLS/mTLS configuration descriptor for TCP connections.
 * OpenSSL (libssl/libcrypto .so.4, .so.3, or .so.1.1) is loaded dynamically via dlopen()
 * only when enabled != 0, keeping zero link-time OpenSSL dependency.
 *
 * Byte layout (x86_64 / aarch64 LP64):
 *   offset  0: int32_t     enabled
 *   offset  4: int32_t     verify_mode
 *   offset  8: int32_t     min_version
 *   offset 12: int32_t     reserved (must be 0)
 *   offset 16: const char *ca_cert_file
 *   offset 24: const char *ca_cert_dir
 *   offset 32: const char *client_cert_file
 *   offset 40: const char *client_key_file
 *   offset 48: const char *sni_host
 */
typedef struct valkey_rdma_tls_config {
    int32_t enabled;
    int32_t verify_mode;
    int32_t min_version;
    int32_t reserved;
    const char *ca_cert_file;
    const char *ca_cert_dir;
    const char *client_cert_file;
    const char *client_key_file;
    const char *sni_host;
} valkey_rdma_tls_config_t;

_Static_assert(sizeof(valkey_rdma_tls_config_t) == 56, "valkey_rdma_tls_config_t must be 56 bytes");

/*
 * Flat 80-byte transport + command observability metrics struct.
 * Layout (LP64):
 *   offset  0: uint64_t tx_bytes
 *   offset  8: uint64_t rx_bytes
 *   offset 16: uint64_t tx_ops
 *   offset 24: uint64_t rx_wraps
 *   offset 32: uint64_t cq_errors
 *   offset 40: uint64_t commands_total
 *   offset 48: uint64_t commands_failed
 *   offset 56: uint64_t reconnects
 *   offset 64: uint64_t retries
 *   offset 72: int32_t  active_transport (VALKEY_TRANSPORT_RDMA or _TCP)
 *   offset 76: int32_t  reserved
 */
typedef struct valkey_rdma_metrics {
    uint64_t tx_bytes;
    uint64_t rx_bytes;
    uint64_t tx_ops;
    uint64_t rx_wraps;
    uint64_t cq_errors;
    uint64_t commands_total;
    uint64_t commands_failed;
    uint64_t reconnects;
    uint64_t retries;
    int32_t active_transport;
    int32_t reserved;
} valkey_rdma_metrics_t;

_Static_assert(sizeof(valkey_rdma_metrics_t) == 80, "valkey_rdma_metrics_t must be 80 bytes");

/*
 * Shared 64-byte cache-line-aligned state header placed at offset 0 of
 * valkey_rdma_conn_t. Java FFM maps this block directly to avoid per-field
 * downcalls on the hot path.
 *
 * Invariants:
 *   - 0 <= tx_offset <= tx_length
 *   - 0 <= recv_offset <= rx_offset <= recv_length
 *   - Java may advance recv_offset directly ONLY while (recv_offset + n) < recv_length;
 *     when (recv_offset + n) == recv_length, Java MUST call valkey_rdma_rx_consume()
 *     so C sends RegisterXferMemory and resets rx_offset = recv_offset = 0.
 *   - tx_generation increments whenever send_buf is allocated/reallocated.
 */
typedef struct valkey_rdma_state {
    uint32_t tx_offset;         /* offset  0: next write offset in send_buf */
    uint32_t tx_length;         /* offset  4: remote peer RX capacity */
    uint32_t rx_offset;         /* offset  8: high-water mark written by peer */
    uint32_t recv_offset;       /* offset 12: read cursor consumed by caller */
    uint32_t recv_length;       /* offset 16: local RX MR capacity */
    int32_t  connected;         /* offset 20: 1 while connected, 0 otherwise */
    uint64_t tx_generation;     /* offset 24: bumped when send_buf changes */
    uint64_t rx_generation;     /* offset 32: bumped when recv_buf changes */
    uint64_t reserved[3];       /* offset 40..63: pad to 64 bytes */
} valkey_rdma_state_t;

/* Opaque connection handle owned by the C layer (starts with valkey_rdma_state_t). */
typedef struct valkey_rdma_conn valkey_rdma_conn_t;

/* Opaque multi-connection epoll selector for Netty RdmaEventLoop. */
typedef struct valkey_rdma_selector valkey_rdma_selector_t;

/*
 * -------------------------------------------------------------------------
 * Library initialization & capability probing
 * -------------------------------------------------------------------------
 */

int32_t valkey_rdma_init(void);
int32_t valkey_rdma_is_available(void);
int32_t valkey_rdma_tls_is_available(void);

/*
 * -------------------------------------------------------------------------
 * Connection lifecycle
 * -------------------------------------------------------------------------
 */

valkey_rdma_conn_t *valkey_rdma_connect(const char *host,
                                        int32_t port,
                                        const char *src_addr,
                                        uint32_t rx_buf_size,
                                        int32_t timeout_ms,
                                        int32_t busy_poll,
                                        char *err_buf,
                                        uint32_t err_buf_len);

/*
 * valkey_rdma_connect_ex
 *      Extended connect supporting VALKEY_TRANSPORT_RDMA, VALKEY_TRANSPORT_TCP,
 *      and VALKEY_TRANSPORT_AUTO (try RDMA on `port`, fall back to TCP on
 *      `tcp_fallback_port > 0 ? tcp_fallback_port : port`).
 */
valkey_rdma_conn_t *valkey_rdma_connect_ex(const char *host,
                                           int32_t port,
                                           const char *src_addr,
                                           uint32_t rx_buf_size,
                                           int32_t timeout_ms,
                                           int32_t busy_poll,
                                           int32_t transport,
                                           int32_t tcp_fallback_port,
                                           char *err_buf,
                                           uint32_t err_buf_len);

/*
 * valkey_rdma_connect_tls
 *      Extended connect supporting optional TLS/mTLS over TCP via runtime
 *      dlopen() of OpenSSL. When tls_cfg != NULL && tls_cfg->enabled != 0,
 *      RDMA and UNIX transports are rejected (never silently downgraded to
 *      cleartext) and VALKEY_TRANSPORT_AUTO connects directly over TLS-TCP.
 */
valkey_rdma_conn_t *valkey_rdma_connect_tls(const char *host,
                                            int32_t port,
                                            const char *src_addr,
                                            uint32_t rx_buf_size,
                                            int32_t timeout_ms,
                                            int32_t busy_poll,
                                            int32_t transport,
                                            int32_t tcp_fallback_port,
                                            const valkey_rdma_tls_config_t *tls_cfg,
                                            char *err_buf,
                                            uint32_t err_buf_len);

void valkey_rdma_close(valkey_rdma_conn_t *conn);

/*
 * valkey_rdma_conn_interrupt
 *      Thread-safely wake any in-flight blocking I/O on `conn` (TCP/Unix
 *      socket shutdown + eventfd kick) without freeing `conn`. Safe to invoke
 *      from another thread during concurrent close() or task cancellation
 *      (LC-1, LC-2).
 */
void valkey_rdma_conn_interrupt(valkey_rdma_conn_t *conn);

void valkey_rdma_mark_disconnected(valkey_rdma_conn_t *conn);
int32_t valkey_rdma_is_connected(valkey_rdma_conn_t *conn);
int32_t valkey_rdma_conn_transport(valkey_rdma_conn_t *conn);
int32_t valkey_rdma_conn_is_tls(valkey_rdma_conn_t *conn);
int32_t valkey_rdma_conn_uses_iouring(valkey_rdma_conn_t *conn);
void valkey_rdma_conn_set_io_timeout(valkey_rdma_conn_t *conn, int32_t timeout_ms);
int32_t valkey_rdma_conn_get_metrics(valkey_rdma_conn_t *conn, valkey_rdma_metrics_t *out);
const char *valkey_rdma_last_error(valkey_rdma_conn_t *conn);

/*
 * valkey_rdma_tcp_send_and_recv
 *      Fused TCP transmit + receive in a single io_uring_enter() syscall
 *      (IOSQE_IO_LINK SEND + RECV + LINK_TIMEOUT) when Linux io_uring is
 *      available, falling back cleanly to send() + epoll_wait() + recv().
 *
 * Returns unread RX bytes (> 0), 0 if none yet, or negative error/timeout/EOF.
 */
int64_t valkey_rdma_tcp_send_and_recv(valkey_rdma_conn_t *conn,
                                      uint32_t length,
                                      int32_t timeout_ms);

/*
 * valkey_rdma_tcp_rx_wait_more
 *      Wait until unread TCP RX bytes exceed `previous_avail` using io_uring
 *      (single syscall) or epoll fallback.
 */
int64_t valkey_rdma_tcp_rx_wait_more(valkey_rdma_conn_t *conn,
                                     uint32_t previous_avail,
                                     int32_t timeout_ms);

/*
 * valkey_rdma_rx_wait_more
 *      Wait until unread RX bytes exceed `previous_avail` over RDMA or TCP/Unix,
 *      honouring a single deadline of `timeout_ms` ms (CE-4).
 */
int64_t valkey_rdma_rx_wait_more(valkey_rdma_conn_t *conn,
                                 uint32_t previous_avail,
                                 int32_t timeout_ms,
                                 int32_t spin_us);

/*
 * -------------------------------------------------------------------------
 * Zero-copy TX & fused TX+RX hot-path API
 * -------------------------------------------------------------------------
 */

int64_t valkey_rdma_tx_acquire(valkey_rdma_conn_t *conn,
                               void **out_ptr,
                               int32_t timeout_ms);

/*
 * valkey_rdma_tx_commit
 *      Zero-copy transmit doorbell (bind as regular downcall; may invoke
 *      syscalls on TCP/Unix or eventfd_kick on RDMA).
 */
int32_t valkey_rdma_tx_commit(valkey_rdma_conn_t *conn, uint32_t length);

/*
 * valkey_rdma_tx_commit_and_poll
 *      Fused transmit + bounded userspace CQ spin (regular downcall).
 *
 * Posts IBV_WR_RDMA_WRITE_WITH_IMM for `length` bytes written at send_buf +
 * tx_offset, then immediately polls the CQ in userspace up to `max_spins`
 * iterations until unread RX bytes arrive (or error/EOF occurs).
 *
 * Returns:
 *   > 0 : unread RX byte count ready at (rx_base + recv_offset)
 *     0 : send succeeded, no RX bytes arrived within max_spins
 *   < 0 : negative error code (send failure, EOF, or WC error)
 */
int64_t valkey_rdma_tx_commit_and_poll(valkey_rdma_conn_t *conn,
                                       uint32_t length,
                                       int32_t max_spins);

int64_t valkey_rdma_write(valkey_rdma_conn_t *conn,
                          const void *data,
                          uint32_t length,
                          int32_t timeout_ms);

/*
 * -------------------------------------------------------------------------
 * Zero-copy RX path
 * -------------------------------------------------------------------------
 */

/* Single non-blocking CQ/socket drain (regular downcall; calls recv() on TCP/Unix). */
int64_t valkey_rdma_rx_poll(valkey_rdma_conn_t *conn);

/*
 * valkey_rdma_rx_poll_spin
 *      Bounded userspace CQ spin (regular downcall; calls recv() on TCP/Unix).
 *
 * Polls ibv_poll_cq() up to `max_spins` iterations with CPU_RELAX(), returning
 * immediately as soon as unread RX bytes are available or an error/EOF occurs.
 * Keeping `max_spins` bounded (e.g. 512..2048) preserves JVM safepoint
 * responsiveness while avoiding hundreds of FFM crossings per RDMA RTT.
 */
int64_t valkey_rdma_rx_poll_spin(valkey_rdma_conn_t *conn, int32_t max_spins);

int64_t valkey_rdma_rx_wait(valkey_rdma_conn_t *conn,
                            int32_t timeout_ms,
                            int32_t spin_us);

int32_t valkey_rdma_rx_consume(valkey_rdma_conn_t *conn, uint32_t consumed);
int64_t valkey_rdma_process_events(valkey_rdma_conn_t *conn);

/*
 * -------------------------------------------------------------------------
 * Direct zero-copy MR & state accessors (all FFM critical-safe)
 * -------------------------------------------------------------------------
 */
void *valkey_rdma_rx_base(valkey_rdma_conn_t *conn);
uint32_t valkey_rdma_rx_capacity(valkey_rdma_conn_t *conn);
uint32_t valkey_rdma_rx_pos(valkey_rdma_conn_t *conn);
uint32_t valkey_rdma_rx_available(valkey_rdma_conn_t *conn);

void *valkey_rdma_tx_base(valkey_rdma_conn_t *conn);
uint32_t valkey_rdma_tx_capacity(valkey_rdma_conn_t *conn);
uint32_t valkey_rdma_tx_pos(valkey_rdma_conn_t *conn);
uint32_t valkey_rdma_tx_available(valkey_rdma_conn_t *conn);

int32_t valkey_rdma_epoll_fd(valkey_rdma_conn_t *conn);
int32_t valkey_rdma_arm_cq(valkey_rdma_conn_t *conn);

/*
 * -------------------------------------------------------------------------
 * Multi-connection epoll selector (for Netty RdmaEventLoop)
 * -------------------------------------------------------------------------
 */
valkey_rdma_selector_t *valkey_rdma_selector_create(void);
void valkey_rdma_selector_destroy(valkey_rdma_selector_t *sel);
int32_t valkey_rdma_selector_add(valkey_rdma_selector_t *sel,
                                 valkey_rdma_conn_t *conn,
                                 uint64_t tag);
int32_t valkey_rdma_selector_remove(valkey_rdma_selector_t *sel,
                                    valkey_rdma_conn_t *conn);
int32_t valkey_rdma_selector_wakeup(valkey_rdma_selector_t *sel);
int32_t valkey_rdma_selector_poll(valkey_rdma_selector_t *sel,
                                  uint64_t *out_tags,
                                  int32_t max_events,
                                  int32_t timeout_ms);

#ifdef __cplusplus
}
#endif

#endif /* VALKEY_RDMA_FFM_H */
