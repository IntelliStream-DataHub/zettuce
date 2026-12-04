/*-------------------------------------------------------------------------
 *
 * valkey_rdma_resp.h
 *      C-side zero-copy RESP2/RESP3 command & pipelined batch engine over RDMA.
 *
 * BIG PICTURE
 * -----------
 * Moving RESP encoding, RDMA TX/RX buffer management, reply parsing, and
 * pipelined batching into C lets Java invoke complete Valkey operations in a
 * SINGLE Foreign Function & Memory (FFM) downcall:
 *
 *   Java caller ──(1 FFM call)──► valkey_rdma_cmd_* / valkey_rdma_batch_exec
 *                                      ├── encode RESP directly into send_buf
 *                                      ├── post RDMA_WRITE_WITH_IMM doorbell
 *                                      ├── poll CQ (spin or hybrid spin+epoll)
 *                                      ├── parse RESP2/RESP3 directly from recv_buf
 *                                      └── return flat valkey_rdma_reply_t
 *
 * Memory & Lifetime Rules:
 *   - Every valkey_rdma_engine_t owns a reusable bump arena (`reply_arena`) for
 *     parsed reply arrays/strings when replies span RX buffer boundaries or
 *     contain nested arrays/maps.
 *   - Returned string pointers (out_ptr / reply.ptr) remain valid until the
 *     NEXT command or batch call on the same valkey_rdma_engine_t (or close).
 *     Java copies strings/bytes out immediately on return — zero C malloc/free
 *     per command!
 *   - Like valkey_rdma_conn_t, an engine is single-threaded; multi-threaded
 *     Java callers use ValkeyRdmaPool or synchronize externally.
 *
 *-------------------------------------------------------------------------
 */
#ifndef VALKEY_RDMA_RESP_H
#define VALKEY_RDMA_RESP_H

#include "valkey_rdma_ffm.h"
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

/* Reply type tags for valkey_rdma_reply_t.type */
typedef enum valkey_rdma_reply_type {
    VK_REPLY_NIL = 0,
    VK_REPLY_STRING = 1,    /* + simple string or $ bulk string */
    VK_REPLY_INTEGER = 2,   /* : integer */
    VK_REPLY_ERROR = 3,     /* - error */
    VK_REPLY_DOUBLE = 4,    /* , RESP3 double */
    VK_REPLY_BOOL = 5,      /* # RESP3 boolean (integer = 0 or 1) */
    VK_REPLY_ARRAY = 6,     /* * array or ~ set */
    VK_REPLY_MAP = 7,       /* % RESP3 map (str_len = pair count; ptr holds 2*pair_count elements) */
    VK_REPLY_PUSH = 8,      /* > RESP3 push array */
} valkey_rdma_reply_type_t;

/*
 * Flat 32-byte RESP reply descriptor designed for direct Java FFM struct reads.
 *
 * Byte layout (x86_64 / aarch64 LP64):
 *   offset  0: int32_t  type
 *   offset  4: uint32_t str_len   (byte len for STRING/ERROR; element/pair count for ARRAY/MAP/PUSH)
 *   offset  8: int64_t  integer   (value for INTEGER/BOOL)
 *   offset 16: void    *ptr       (const char* for STRING/ERROR; valkey_rdma_reply_t* for containers)
 *   offset 24: double   dbl       (value for DOUBLE)
 */
typedef struct valkey_rdma_reply {
    int32_t type;
    uint32_t str_len;
    int64_t integer;
    const void *ptr;
    double dbl;
} valkey_rdma_reply_t;

_Static_assert(sizeof(valkey_rdma_reply_t) == 32, "valkey_rdma_reply_t must be 32 bytes");

/* SET command conditional flags */
#define VK_SET_FLAG_NONE 0
#define VK_SET_FLAG_NX   1
#define VK_SET_FLAG_XX   2

/* Reconnect / retry safety policies */
#define VK_RETRY_NONE      0 /* Never auto-retry on transport drop */
#define VK_RETRY_SAFE_ONLY 1 /* Auto-reconnect when disconnected; retry mid-flight only if idempotent & not in MULTI */
#define VK_RETRY_ALWAYS    2 /* Auto-reconnect and retry mid-flight drops (still never inside MULTI) */

typedef struct valkey_rdma_engine valkey_rdma_engine_t;

/*-------------------------------------------------------------------------
 * Engine Lifecycle
 *-------------------------------------------------------------------------
 */

valkey_rdma_engine_t *valkey_rdma_engine_connect(const char *host,
                                                 int32_t port,
                                                 const char *src_addr,
                                                 uint32_t rx_buf_size,
                                                 int32_t connect_timeout_ms,
                                                 int32_t io_timeout_ms,
                                                 int32_t busy_poll,
                                                 int32_t spin_us,
                                                 char *err_buf,
                                                 uint32_t err_buf_len);

/*
 * valkey_rdma_engine_connect_ex
 *      Extended engine connect supporting RDMA, TCP, or AUTO fallback
 *      (try RDMA on `port`, fall back to TCP on `tcp_fallback_port > 0 ? tcp_fallback_port : port`).
 */
valkey_rdma_engine_t *valkey_rdma_engine_connect_ex(const char *host,
                                                    int32_t port,
                                                    const char *src_addr,
                                                    uint32_t rx_buf_size,
                                                    int32_t connect_timeout_ms,
                                                    int32_t io_timeout_ms,
                                                    int32_t busy_poll,
                                                    int32_t spin_us,
                                                    int32_t transport,
                                                    int32_t tcp_fallback_port,
                                                    char *err_buf,
                                                    uint32_t err_buf_len);

/*
 * valkey_rdma_engine_connect_tls
 *      Extended engine connect with optional TLS/mTLS configuration (deep-copied
 *      so valkey_rdma_engine_reconnect() transparently re-establishes TLS).
 */
valkey_rdma_engine_t *valkey_rdma_engine_connect_tls(const char *host,
                                                     int32_t port,
                                                     const char *src_addr,
                                                     uint32_t rx_buf_size,
                                                     int32_t connect_timeout_ms,
                                                     int32_t io_timeout_ms,
                                                     int32_t busy_poll,
                                                     int32_t spin_us,
                                                     int32_t transport,
                                                     int32_t tcp_fallback_port,
                                                     const valkey_rdma_tls_config_t *tls_cfg,
                                                     char *err_buf,
                                                     uint32_t err_buf_len);

void valkey_rdma_engine_close(valkey_rdma_engine_t *eng);

/*
 * valkey_rdma_engine_interrupt
 *      Thread-safely interrupt any blocking command or Pub/Sub poll currently
 *      executing on `eng` without freeing `eng`. The caller MUST wait for all
 *      in-flight calls to return before calling valkey_rdma_engine_close().
 */
void valkey_rdma_engine_interrupt(valkey_rdma_engine_t *eng);

int32_t valkey_rdma_engine_is_connected(valkey_rdma_engine_t *eng);
int32_t valkey_rdma_engine_transport(valkey_rdma_engine_t *eng);
int32_t valkey_rdma_engine_is_tls(valkey_rdma_engine_t *eng);
int32_t valkey_rdma_engine_in_transaction(valkey_rdma_engine_t *eng);
int32_t valkey_rdma_engine_has_watch(valkey_rdma_engine_t *eng);
void valkey_rdma_engine_clear_tx_state(valkey_rdma_engine_t *eng);
int32_t valkey_rdma_engine_is_subscribed(valkey_rdma_engine_t *eng);
int32_t valkey_rdma_engine_session_changed(valkey_rdma_engine_t *eng);
void valkey_rdma_engine_clear_session_changed(valkey_rdma_engine_t *eng);
const char *valkey_rdma_engine_last_error(valkey_rdma_engine_t *eng);
valkey_rdma_conn_t *valkey_rdma_engine_conn(valkey_rdma_engine_t *eng);

/*-------------------------------------------------------------------------
 * Session State Replay, Reconnect, Retry Policy & Observability
 *-------------------------------------------------------------------------
 */

/* Configure credentials replayed automatically on valkey_rdma_engine_reconnect(). */
int32_t valkey_rdma_engine_set_auth(valkey_rdma_engine_t *eng,
                                    const char *username,
                                    const char *password);

/*
 * Dynamic credential provider callback invoked before AUTH on initial session
 * setup and every valkey_rdma_engine_reconnect() (CRED-1).
 *
 * Writes optional ACL username into user_buf (set *out_user_len = 0 for
 * password-only AUTH) and password/token into pass_buf (*out_pass_len = 0 skips
 * AUTH). Temporary buffers are securely wiped with explicit_bzero immediately
 * after AUTH completes.
 *
 * Return VALKEY_RDMA_FFM_OK (0) on success, or negative on credential fetch error.
 */
typedef int32_t (*valkey_rdma_cred_cb_t)(void *ctx,
                                         char *user_buf,
                                         uint32_t user_buf_cap,
                                         uint32_t *out_user_len,
                                         char *pass_buf,
                                         uint32_t pass_buf_cap,
                                         uint32_t *out_pass_len);

int32_t valkey_rdma_engine_set_cred_cb(valkey_rdma_engine_t *eng,
                                       valkey_rdma_cred_cb_t cb,
                                       void *ctx);

/*
 * valkey_rdma_engine_replay_session
 *      Execute AUTH (fetching fresh credentials from cred_cb if configured, or
 *      static auth) -> HELLO 3 -> SELECT -> CLIENT SETNAME on an already
 *      connected engine. Used for initial session handshake and reconnects.
 */
int32_t valkey_rdma_engine_replay_session(valkey_rdma_engine_t *eng);

/* Configure logical database index replayed via SELECT on reconnect. */
int32_t valkey_rdma_engine_set_db(valkey_rdma_engine_t *eng, int32_t db_index);

/* Configure RESP protocol version (2 or 3) replayed via HELLO on reconnect. */
int32_t valkey_rdma_engine_set_resp_version(valkey_rdma_engine_t *eng, int32_t proto_version);

/* Configure client name replayed via CLIENT SETNAME on reconnect. */
int32_t valkey_rdma_engine_set_client_name(valkey_rdma_engine_t *eng, const char *client_name);

/* Configure Cluster replica READONLY mode replayed automatically on reconnect (REPL-1). */
int32_t valkey_rdma_engine_set_readonly(valkey_rdma_engine_t *eng, int32_t readonly);

/* Configure retry policy (VK_RETRY_*), max retries, and exponential backoff base (ms). */
int32_t valkey_rdma_engine_set_retry_policy(valkey_rdma_engine_t *eng,
                                            int32_t policy,
                                            int32_t max_retries,
                                            int32_t base_backoff_ms);

/*
 * valkey_rdma_engine_reconnect
 *      Re-establish the underlying transport connection with exponential
 *      backoff + jitter and replay HELLO -> AUTH -> SELECT -> CLIENT SETNAME.
 */
int32_t valkey_rdma_engine_reconnect(valkey_rdma_engine_t *eng);

/* Read cumulative transport + command observability metrics. */
int32_t valkey_rdma_engine_get_metrics(valkey_rdma_engine_t *eng, valkey_rdma_metrics_t *out);

/*
 * Optional callback invoked whenever an unsolicited RESP3 Push frame ('>')
 * arrives during normal command execution (e.g., CLIENT TRACKING invalidate).
 */
typedef void (*valkey_rdma_push_cb_t)(const valkey_rdma_reply_t *push_frame, void *ctx);
void valkey_rdma_engine_set_push_cb(valkey_rdma_engine_t *eng, valkey_rdma_push_cb_t cb, void *ctx);

/*
 * valkey_rdma_engine_poll_push
 *      Wait up to `timeout_ms` for the next unsolicited RESP3 Push frame (or
 *      other server-initiated frame such as CLIENT TRACKING invalidations) on
 *      a dedicated tracking connection.
 *
 * Returns:
 *    1  : a frame was decoded into `out_reply` (valid until next call on `eng`)
 *    0  : `timeout_ms` elapsed with no complete frame available
 *   < 0 : transport EOF, interrupt, or protocol error (caller must flush
 *         client-side cache and reconnect)
 */
int32_t valkey_rdma_engine_poll_push(valkey_rdma_engine_t *eng,
                                     int32_t timeout_ms,
                                     valkey_rdma_reply_t *out_reply);

/*
 * valkey_rdma_engine_send_ping
 *      Transmit a raw RESP PING command without reading the reply. Used by
 *      dedicated RESP3 tracking/push connections to perform application-level
 *      liveness heartbeats (detecting silent RDMA/TCP peer loss) while reading
 *      both PONG and any interleaved invalidation push frames via
 *      valkey_rdma_engine_poll_push().
 */
int32_t valkey_rdma_engine_send_ping(valkey_rdma_engine_t *eng);

/* Standalone RESP2/3 parser fuzz entry point (parses arbitrary untrusted bytes). */
int32_t valkey_rdma_resp_fuzz_one(const uint8_t *buf, size_t len);

/*
 * valkey_rdma_reply_free / valkey_rdma_buffer_free
 *      Free caller-owned heap memory returned by thread-safe cluster calls
 *      (valkey_rdma_cluster_exec / valkey_rdma_cluster_get). Safe on NULL or
 *      scalar/nil replies with no heap payload.
 *
 *      IMPORTANT: NEVER call valkey_rdma_reply_free() on replies returned by
 *      valkey_rdma_cmd_exec() or valkey_rdma_batch_exec(); those point into
 *      engine-owned arena memory and freeing them would be an invalid free.
 */
void valkey_rdma_reply_free(valkey_rdma_reply_t *reply);
void valkey_rdma_buffer_free(void *ptr);

/*-------------------------------------------------------------------------
 * Single-Call Fast Commands (1 FFM call = encode + RDMA RTT + decode)
 *
 * Error convention (CB-3):
 *   - Server RESP error replies (e.g. WRONGTYPE, NOAUTH) populate
 *     valkey_rdma_engine_last_error() and return VALKEY_RDMA_FFM_SERVER_ERR
 *     (-6) while leaving the connection open and synchronized.
 *   - Transport / protocol / timeout failures return other negative codes
 *     (VALKEY_RDMA_FFM_ERR, _EOF, _TIMEOUT) and mark the connection dead.
 *-------------------------------------------------------------------------
 */

/* Returns 0 on PONG, VALKEY_RDMA_FFM_SERVER_ERR on server error, or < 0 on transport failure. */
int32_t valkey_rdma_cmd_ping(valkey_rdma_engine_t *eng);

/*
 * valkey_rdma_cmd_get
 *      Execute GET <key>.
 *      Returns 1 if key exists (writing *out_ptr and *out_len), 0 if nil,
 *      VALKEY_RDMA_FFM_SERVER_ERR on server error (connection stays usable),
 *      or other negative error code on transport failure.
 */
int32_t valkey_rdma_cmd_get(valkey_rdma_engine_t *eng,
                            const void *key,
                            uint32_t key_len,
                            const void **out_ptr,
                            uint32_t *out_len);

/*
 * valkey_rdma_cmd_set
 *      Execute SET <key> <val> [PX <px_ms>] [NX|XX].
 *      px_ms == 0 means no expiry; px_ms < 0 returns VALKEY_RDMA_FFM_ERR.
 *      Returns 1 on OK, 0 on nil (NX/XX condition not met),
 *      VALKEY_RDMA_FFM_SERVER_ERR on server error (connection stays usable),
 *      or other negative error code on transport failure.
 */
int32_t valkey_rdma_cmd_set(valkey_rdma_engine_t *eng,
                            const void *key,
                            uint32_t key_len,
                            const void *val,
                            uint32_t val_len,
                            int64_t px_ms,
                            int32_t set_flags);

/* Returns deleted count (0 or 1), VALKEY_RDMA_FFM_SERVER_ERR on server error, or < 0. */
int32_t valkey_rdma_cmd_del(valkey_rdma_engine_t *eng,
                            const void *key,
                            uint32_t key_len);

/* Execute INCRBY <key> <delta>. Returns 0 on success (*out_val set), VALKEY_RDMA_FFM_SERVER_ERR on server error, or < 0. */
int32_t valkey_rdma_cmd_incrby(valkey_rdma_engine_t *eng,
                               const void *key,
                               uint32_t key_len,
                               int64_t delta,
                               int64_t *out_val);

/* Execute HGET <key> <field>. Returns 1 found, 0 nil, VALKEY_RDMA_FFM_SERVER_ERR on server error, or < 0. */
int32_t valkey_rdma_cmd_hget(valkey_rdma_engine_t *eng,
                             const void *key,
                             uint32_t key_len,
                             const void *field,
                             uint32_t field_len,
                             const void **out_ptr,
                             uint32_t *out_len);

/* Execute HSET <key> <field> <val>. Returns added count (0/1), VALKEY_RDMA_FFM_SERVER_ERR on server error, or < 0. */
int32_t valkey_rdma_cmd_hset(valkey_rdma_engine_t *eng,
                             const void *key,
                             uint32_t key_len,
                             const void *field,
                             uint32_t field_len,
                             const void *val,
                             uint32_t val_len);

/*
 * valkey_rdma_cmd_exec
 *      Generic zero-copy command executor supporting any Valkey command and
 *      any RESP2/RESP3 reply type (scalars, nested arrays, maps, errors).
 *
 * Returns VALKEY_RDMA_FFM_OK on success (including server error replies, which
 * are returned with out_reply->type == VK_REPLY_ERROR), or negative error code
 * on transport failure.
 */
int32_t valkey_rdma_cmd_exec(valkey_rdma_engine_t *eng,
                             int32_t argc,
                             const void *const *argv,
                             const uint32_t *argv_lens,
                             valkey_rdma_reply_t *out_reply);

/*-------------------------------------------------------------------------
 * C-Side Zero-Copy Pipelined Batch API
 *-------------------------------------------------------------------------
 */

void valkey_rdma_batch_reset(valkey_rdma_engine_t *eng);

int32_t valkey_rdma_batch_add(valkey_rdma_engine_t *eng,
                              int32_t argc,
                              const void *const *argv,
                              const uint32_t *argv_lens);

int32_t valkey_rdma_batch_add_ping(valkey_rdma_engine_t *eng);

int32_t valkey_rdma_batch_add_get(valkey_rdma_engine_t *eng,
                                  const void *key,
                                  uint32_t key_len);

int32_t valkey_rdma_batch_add_set(valkey_rdma_engine_t *eng,
                                  const void *key,
                                  uint32_t key_len,
                                  const void *val,
                                  uint32_t val_len);

/*
 * valkey_rdma_batch_exec
 *      Flush all queued batch commands in ONE RDMA WRITE WITH IMM doorbell,
 *      poll CQ, and parse all replies in C into out_replies[0..count-1].
 *      If out_replies is NULL, parses/validates replies without storing them.
 *
 * Returns number of replies decoded (>= 0), or negative error code.
 */
int32_t valkey_rdma_batch_exec(valkey_rdma_engine_t *eng,
                               valkey_rdma_reply_t *out_replies,
                               int32_t max_replies);

/*
 * valkey_rdma_batch_ping_exec
 *      Single-call pipelined PING burst (queues `count` PINGs, sends in one
 *      doorbell, reads and validates all `count` PONGs). Returns `count` or < 0.
 */
int32_t valkey_rdma_batch_ping_exec(valkey_rdma_engine_t *eng, int32_t count);

/* Internal helpers shared with cluster & pubsub modules */
int32_t valkey_rdma_engine_read_one_reply(valkey_rdma_engine_t *eng,
                                          int32_t timeout_ms,
                                          valkey_rdma_reply_t *out_reply);
int32_t valkey_rdma_engine_send_raw(valkey_rdma_engine_t *eng,
                                    const void *data,
                                    uint32_t len);
void valkey_rdma_engine_reset_arena(valkey_rdma_engine_t *eng);

#ifdef __cplusplus
}
#endif

#endif /* VALKEY_RDMA_RESP_H */
