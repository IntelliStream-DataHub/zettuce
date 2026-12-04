/*-------------------------------------------------------------------------
 *
 * valkey_rdma_cluster.h
 *      C-side Valkey Cluster RDMA client with CRC16 slot routing and
 *      automatic MOVED / ASK redirect handling.
 *
 * BIG PICTURE
 * -----------
 * Maintains a 16384-slot routing table (`slot_to_node[16384]`), per-slot
 * replica tables (`slot_replicas[16384]`), and a pool of persistent RDMA/TCP
 * engine connections (masters and replicas) completely in C.
 * Language bindings invoke cluster commands through a single FFM/FFI call:
 *
 *   1. Compute CRC16-CCITT (XMODEM) hash slot with `{hash-tag}` extraction.
 *   2. Select the target node in O(1): writes, MULTI/WATCH, and cursor SCANs
 *      always route to `slot_to_node[slot]` (master); read-only commands route
 *      according to `ReadFrom` (`VK_READ_FROM_*`), sending `READONLY` on
 *      replica connections and `READWRITE` if a replica is promoted.
 *   3. Execute the command on that node's `valkey_rdma_engine_t`.
 *   4. If the server replies `-MOVED <slot> <ip>:<port>`, transparently update
 *      the slot table, open a connection to `<ip>:<port>` if needed, and retry.
 *   5. If the server replies `-ASK <slot> <ip>:<port>`, transparently send
 *      `ASKING` followed by the command to `<ip>:<port>`.
 *
 *-------------------------------------------------------------------------
 */
#ifndef VALKEY_RDMA_CLUSTER_H
#define VALKEY_RDMA_CLUSTER_H

#include "valkey_rdma_resp.h"
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

#define VALKEY_CLUSTER_SLOTS 16384

typedef struct valkey_rdma_cluster valkey_rdma_cluster_t;

/*
 * valkey_rdma_key_slot
 *      Compute the Valkey Cluster hash slot (0..16383) for `key[0..key_len)`.
 *      Respects `{hash-tag}` semantics identically to Valkey's keyHashSlot().
 *      FFM critical-safe (pure computation, zero syscalls).
 */
uint16_t valkey_rdma_key_slot(const void *key, uint32_t key_len);

/*
 * valkey_rdma_cluster_connect
 *      Connect to a cluster seed node over RDMA and discover the initial
 *      16384-slot topology via CLUSTER SLOTS. Falls back to mapping all
 *      16384 slots to the seed node if the target is standalone.
 */
valkey_rdma_cluster_t *valkey_rdma_cluster_connect(const char *seed_host,
                                                   int32_t seed_port,
                                                   uint32_t rx_buf_size,
                                                   int32_t connect_timeout_ms,
                                                   int32_t io_timeout_ms,
                                                   int32_t busy_poll,
                                                   int32_t spin_us,
                                                   char *err_buf,
                                                   uint32_t err_buf_len);

/*
 * valkey_rdma_cluster_connect_ex
 *      Production cluster bootstrap supporting comma-separated multi-seed
 *      endpoints ("host1:port1,host2:port2"), RDMA/TCP/AUTO transport,
 *      RDMA port offset mapping (e.g. -1 when CLUSTER SLOTS/MOVED announce
 *      TCP ports while RDMA listens on tcp_port + offset), and ACL auth.
 *      All operations on valkey_rdma_cluster_t are internally thread-safe.
 */
valkey_rdma_cluster_t *valkey_rdma_cluster_connect_ex(const char *seed_endpoints,
                                                      uint32_t rx_buf_size,
                                                      int32_t connect_timeout_ms,
                                                      int32_t io_timeout_ms,
                                                      int32_t busy_poll,
                                                      int32_t spin_us,
                                                      int32_t transport,
                                                      int32_t rdma_port_offset,
                                                      const char *username,
                                                      const char *password,
                                                      char *err_buf,
                                                      uint32_t err_buf_len);

/*
 * valkey_rdma_cluster_connect_tls
 *      Production cluster bootstrap supporting optional TLS/mTLS over TCP and
 *      optional dynamic credential rotation callback (`cred_cb`, invoked on
 *      every node connect and reconnect).
 */
valkey_rdma_cluster_t *valkey_rdma_cluster_connect_tls(const char *seed_endpoints,
                                                       uint32_t rx_buf_size,
                                                       int32_t connect_timeout_ms,
                                                       int32_t io_timeout_ms,
                                                       int32_t busy_poll,
                                                       int32_t spin_us,
                                                       int32_t transport,
                                                       int32_t rdma_port_offset,
                                                       const char *username,
                                                       const char *password,
                                                       const valkey_rdma_tls_config_t *tls_cfg,
                                                       valkey_rdma_cred_cb_t cred_cb,
                                                       void *cred_ctx,
                                                       char *err_buf,
                                                       uint32_t err_buf_len);

void valkey_rdma_cluster_close(valkey_rdma_cluster_t *cluster);

/*
 * valkey_rdma_cluster_interrupt
 *      Thread-safely interrupt all active node connections inside `cluster`
 *      and stop redirect/backoff loops without freeing `cluster`. The caller
 *      MUST wait for all in-flight calls to return before calling
 *      valkey_rdma_cluster_close().
 */
void valkey_rdma_cluster_interrupt(valkey_rdma_cluster_t *cluster);

int32_t valkey_rdma_cluster_refresh_slots(valkey_rdma_cluster_t *cluster);

/* Read-from-replicas routing policies (REPL-1). */
#define VK_READ_FROM_MASTER            0 /* Always route to slot master (default) */
#define VK_READ_FROM_MASTER_PREFERRED  1 /* Master first; fall back to replica on transport error */
#define VK_READ_FROM_REPLICA_PREFERRED 2 /* Round-robin replica first; fall back to master */
#define VK_READ_FROM_REPLICA           3 /* Strictly replicas only (error if none available) */
#define VK_READ_FROM_ANY               4 /* Round-robin across master and replicas */
#define VK_READ_FROM_LOWEST_LATENCY    5 /* Node among {master, replicas} with lowest EWMA RTT */

/*
 * valkey_rdma_cluster_set_read_from / valkey_rdma_cluster_get_read_from
 *      Configure read routing policy for read-only commands. Write commands
 *      always route to the slot master. Replica connections automatically
 *      issue READONLY on connect and reconnect.
 */
int32_t valkey_rdma_cluster_set_read_from(valkey_rdma_cluster_t *cluster, int32_t read_from);
int32_t valkey_rdma_cluster_get_read_from(valkey_rdma_cluster_t *cluster);

/*
 * valkey_rdma_cluster_set_retry_policy
 *      Configure the mid-flight retry policy (VK_RETRY_NONE, VK_RETRY_SAFE_ONLY
 *      [default], or VK_RETRY_ALWAYS) for transport drops/timeouts. Cluster
 *      redirects (MOVED, ASK, TRYAGAIN, CLUSTERDOWN) always remain retryable.
 */
int32_t valkey_rdma_cluster_set_retry_policy(valkey_rdma_cluster_t *cluster, int32_t policy);

/*
 * valkey_rdma_cluster_set_connections_per_node / get_connections_per_node
 *      Configure bounded per-node connection pool size (1..16, default 1) so
 *      concurrent callers hitting the same shard execute in parallel without
 *      serializing on a single socket/QP. MULTI/WATCH always pin to slot 0.
 */
int32_t valkey_rdma_cluster_set_connections_per_node(valkey_rdma_cluster_t *cluster, int32_t count);
int32_t valkey_rdma_cluster_get_connections_per_node(valkey_rdma_cluster_t *cluster);

/*
 * valkey_rdma_cluster_set_topology_refresh_ms
 *      Enable (interval_ms > 0) or disable (interval_ms == 0) periodic
 *      background CLUSTER SLOTS topology refresh. Coalesces with reactive
 *      MOVED refreshes via `topo_gen` and stops cleanly on cluster close.
 */
int32_t valkey_rdma_cluster_set_topology_refresh_ms(valkey_rdma_cluster_t *cluster, int32_t interval_ms);

/* Return total active cluster node count (masters and replicas). */
int32_t valkey_rdma_cluster_node_count(valkey_rdma_cluster_t *cluster);

/*
 * valkey_rdma_cluster_last_error
 *      Return the calling thread's most recent cluster error message (stored
 *      in thread-local storage so concurrent callers never race), falling back
 *      to the cluster handle's last error if the calling thread has none.
 *      For valkey_rdma_cluster_exec(), prefer reading the error text directly
 *      from `out_reply` on rc < 0 (safe even across virtual-thread migrations).
 */
const char *valkey_rdma_cluster_last_error(valkey_rdma_cluster_t *cluster);

/*
 * valkey_rdma_cluster_exec
 *      Execute a cluster-routed command and deep-copy the entire reply (or
 *      transport error text on rc < 0) into a single caller-owned heap block
 *      in `out_reply` before releasing internal locks. The caller MUST release
 *      `out_reply` with valkey_rdma_reply_free() on both success and failure.
 */
int32_t valkey_rdma_cluster_exec(valkey_rdma_cluster_t *cluster,
                                 const void *routing_key,
                                 uint32_t routing_key_len,
                                 int32_t argc,
                                 const void *const *argv,
                                 const uint32_t *argv_lens,
                                 valkey_rdma_reply_t *out_reply);

/*
 * valkey_rdma_cluster_get
 *      Execute cluster-routed GET. On rc == 1, `*out_ptr` receives a
 *      caller-owned NUL-terminated buffer that MUST be freed with
 *      valkey_rdma_buffer_free().
 */
int32_t valkey_rdma_cluster_get(valkey_rdma_cluster_t *cluster,
                                const void *key,
                                uint32_t key_len,
                                const void **out_ptr,
                                uint32_t *out_len);

/* px_ms == 0 means no expiry; px_ms < 0 returns VALKEY_RDMA_FFM_ERR. */
int32_t valkey_rdma_cluster_set(valkey_rdma_cluster_t *cluster,
                                const void *key,
                                uint32_t key_len,
                                const void *val,
                                uint32_t val_len,
                                int64_t px_ms,
                                int32_t set_flags);

int32_t valkey_rdma_cluster_del(valkey_rdma_cluster_t *cluster,
                                const void *key,
                                uint32_t key_len);

int32_t valkey_rdma_cluster_incrby(valkey_rdma_cluster_t *cluster,
                                   const void *key,
                                   uint32_t key_len,
                                   int64_t delta,
                                   int64_t *out_val);

/*-------------------------------------------------------------------------
 * Cluster Pipelining (CLU-2) & Multi-Key Scatter-Gather (CLU-3)
 *-------------------------------------------------------------------------
 */

typedef struct valkey_rdma_cluster_batch valkey_rdma_cluster_batch_t;

/*
 * valkey_rdma_cluster_batch_create / free / reset / count / add / exec
 *      Shard-aware pipelined batch builder for Valkey Cluster. Queued commands
 *      are grouped by target shard, flushed in one pipelined batch per shard,
 *      retried individually on MOVED/ASK/TRYAGAIN/CLUSTERDOWN/LOADING, and
 *      returned as caller-owned deep-copied replies in exact submission order.
 *
 *      `batch` borrows `cluster`; the caller MUST free `batch` before closing
 *      `cluster`. Every reply written to `out_replies[0..rc)` MUST be released
 *      via valkey_rdma_cluster_batch_free_replies() (or valkey_rdma_reply_free()).
 */
valkey_rdma_cluster_batch_t *valkey_rdma_cluster_batch_create(valkey_rdma_cluster_t *cluster);
void valkey_rdma_cluster_batch_free(valkey_rdma_cluster_batch_t *batch);
void valkey_rdma_cluster_batch_reset(valkey_rdma_cluster_batch_t *batch);
int32_t valkey_rdma_cluster_batch_count(const valkey_rdma_cluster_batch_t *batch);
int32_t valkey_rdma_cluster_batch_add(valkey_rdma_cluster_batch_t *batch,
                                      const void *routing_key,
                                      uint32_t routing_key_len,
                                      int32_t argc,
                                      const void *const *argv,
                                      const uint32_t *argv_lens);
int32_t valkey_rdma_cluster_batch_exec(valkey_rdma_cluster_batch_t *batch,
                                       valkey_rdma_reply_t *out_replies,
                                       int32_t max_replies);
void valkey_rdma_cluster_batch_free_replies(valkey_rdma_reply_t *replies, int32_t count);

/*
 * valkey_rdma_cluster_mget
 *      Scatter-gather MGET across arbitrary keys (any slots/shards) using
 *      per-shard pipelining. Writes `key_count` caller-owned replies into
 *      `out_replies` in exact input key order. Caller MUST free via
 *      valkey_rdma_cluster_batch_free_replies(out_replies, key_count).
 */
int32_t valkey_rdma_cluster_mget(valkey_rdma_cluster_t *cluster,
                                 int32_t key_count,
                                 const void *const *keys,
                                 const uint32_t *key_lens,
                                 valkey_rdma_reply_t *out_replies);

/*
 * valkey_rdma_cluster_mset
 *      Scatter-gather MSET across arbitrary key/value pairs (any slots/shards).
 *      Returns VALKEY_RDMA_FFM_OK if every SET succeeded, else < 0.
 */
int32_t valkey_rdma_cluster_mset(valkey_rdma_cluster_t *cluster,
                                 int32_t pair_count,
                                 const void *const *keys,
                                 const uint32_t *key_lens,
                                 const void *const *vals,
                                 const uint32_t *val_lens);

/*
 * valkey_rdma_cluster_del_multi
 *      Scatter-gather DEL across arbitrary keys (any slots/shards).
 *      Returns total deleted key count (>= 0) or < 0 on error.
 */
int64_t valkey_rdma_cluster_del_multi(valkey_rdma_cluster_t *cluster,
                                      int32_t key_count,
                                      const void *const *keys,
                                      const uint32_t *key_lens);

#ifdef __cplusplus
}
#endif

#endif /* VALKEY_RDMA_CLUSTER_H */
