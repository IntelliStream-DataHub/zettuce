/*-------------------------------------------------------------------------
 *
 * valkey_rdma_cluster.c
 *      C-side Valkey Cluster RDMA client (CRC16 routing + MOVED/ASK redirects).
 *
 * BIG PICTURE
 * -----------
 * Keeps the entire Valkey Cluster topology table and per-node RDMA connections
 * inside C so routed GET/SET/DEL/INCR/exec calls incur zero Java slot math or
 * redirect-parsing allocations.
 *
 * Slot calculation uses standard CRC-16/XMODEM (polynomial 0x1021, initial
 * value 0x0000) over the first non-empty `{...}` substring if present, else
 * the full key, modulo 16384.
 *
 * MEMORY OWNERSHIP & CONCURRENCY (CL-1 / D1 / PF-4)
 * -------------------------------------------------
 * Each cluster node owns its own heap-allocated, reference-counted
 * `cluster_node_t` with a per-node `io_lock`. Callers look up and retain the
 * target node under `cl->lock`, release `cl->lock` immediately, and perform
 * connects, commands, and reply cloning under `node->io_lock` only so a slow
 * or stalled shard never blocks callers targeting other nodes.
 *
 * Strict lock hierarchy (deadlock-free total order):
 *   1. `cl->refresh_lock` — serializes CLUSTER SLOTS topology refreshes
 *   2. `node->io_lock`    — serializes I/O on one node (at most one held)
 *   3. `cl->lock`         — protects `nodes[]`, `slot_to_node[]`, `retry_policy`
 *                           (never held across network I/O or sleeps)
 *   4. `node->eng_mu` / `cl->int_mu` — tiny leaf locks for `interrupt()` & `last_error`
 *
 * Because a node engine's reply arena is overwritten on the next call to that
 * engine, `valkey_rdma_cluster_exec()` deep-copies the entire reply tree into
 * a single caller-owned `malloc()` block BEFORE releasing `node->io_lock`.
 * Callers release the entire tree in one call via `valkey_rdma_reply_free()`,
 * and `valkey_rdma_cluster_get()` callers release `*out_ptr` via
 * `valkey_rdma_buffer_free()`. Error messages are stored both in thread-local
 * storage (`g_cluster_tls_error`) and in `out_reply` on failure so concurrent
 * callers (including virtual threads that may hop OS threads) never race on
 * shared error buffers.
 *
 *-------------------------------------------------------------------------
 */

#define _GNU_SOURCE
#include "valkey_rdma_cluster.h"
#include "valkey_rdma_internal.h"

#include <ctype.h>
#include <pthread.h>
#include <stdarg.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

#define MAX_CLUSTER_NODES  256
#define MAX_REDIRECTS      6
#define MAX_REPLY_DEPTH    64

/* Thread-local error buffer so concurrent callers never overwrite each other's error. */
static _Thread_local char g_cluster_tls_error[256];

/*-------------------------------------------------------------------------
 * CRC-16/XMODEM (polynomial 0x1021, init 0x0000), compile-time constant
 * table so valkey_rdma_key_slot() is 100% lock-free & FFM critical-safe (PF-3)
 *-------------------------------------------------------------------------
 */

static const uint16_t g_crc16_table[256] = {
    0x0000U, 0x1021U, 0x2042U, 0x3063U, 0x4084U, 0x50A5U, 0x60C6U, 0x70E7U,
    0x8108U, 0x9129U, 0xA14AU, 0xB16BU, 0xC18CU, 0xD1ADU, 0xE1CEU, 0xF1EFU,
    0x1231U, 0x0210U, 0x3273U, 0x2252U, 0x52B5U, 0x4294U, 0x72F7U, 0x62D6U,
    0x9339U, 0x8318U, 0xB37BU, 0xA35AU, 0xD3BDU, 0xC39CU, 0xF3FFU, 0xE3DEU,
    0x2462U, 0x3443U, 0x0420U, 0x1401U, 0x64E6U, 0x74C7U, 0x44A4U, 0x5485U,
    0xA56AU, 0xB54BU, 0x8528U, 0x9509U, 0xE5EEU, 0xF5CFU, 0xC5ACU, 0xD58DU,
    0x3653U, 0x2672U, 0x1611U, 0x0630U, 0x76D7U, 0x66F6U, 0x5695U, 0x46B4U,
    0xB75BU, 0xA77AU, 0x9719U, 0x8738U, 0xF7DFU, 0xE7FEU, 0xD79DU, 0xC7BCU,
    0x48C4U, 0x58E5U, 0x6886U, 0x78A7U, 0x0840U, 0x1861U, 0x2802U, 0x3823U,
    0xC9CCU, 0xD9EDU, 0xE98EU, 0xF9AFU, 0x8948U, 0x9969U, 0xA90AU, 0xB92BU,
    0x5AF5U, 0x4AD4U, 0x7AB7U, 0x6A96U, 0x1A71U, 0x0A50U, 0x3A33U, 0x2A12U,
    0xDBFDU, 0xCBDCU, 0xFBBFU, 0xEB9EU, 0x9B79U, 0x8B58U, 0xBB3BU, 0xAB1AU,
    0x6CA6U, 0x7C87U, 0x4CE4U, 0x5CC5U, 0x2C22U, 0x3C03U, 0x0C60U, 0x1C41U,
    0xEDAEU, 0xFD8FU, 0xCDECU, 0xDDCDU, 0xAD2AU, 0xBD0BU, 0x8D68U, 0x9D49U,
    0x7E97U, 0x6EB6U, 0x5ED5U, 0x4EF4U, 0x3E13U, 0x2E32U, 0x1E51U, 0x0E70U,
    0xFF9FU, 0xEFBEU, 0xDFDDU, 0xCFFCU, 0xBF1BU, 0xAF3AU, 0x9F59U, 0x8F78U,
    0x9188U, 0x81A9U, 0xB1CAU, 0xA1EBU, 0xD10CU, 0xC12DU, 0xF14EU, 0xE16FU,
    0x1080U, 0x00A1U, 0x30C2U, 0x20E3U, 0x5004U, 0x4025U, 0x7046U, 0x6067U,
    0x83B9U, 0x9398U, 0xA3FBU, 0xB3DAU, 0xC33DU, 0xD31CU, 0xE37FU, 0xF35EU,
    0x02B1U, 0x1290U, 0x22F3U, 0x32D2U, 0x4235U, 0x5214U, 0x6277U, 0x7256U,
    0xB5EAU, 0xA5CBU, 0x95A8U, 0x8589U, 0xF56EU, 0xE54FU, 0xD52CU, 0xC50DU,
    0x34E2U, 0x24C3U, 0x14A0U, 0x0481U, 0x7466U, 0x6447U, 0x5424U, 0x4405U,
    0xA7DBU, 0xB7FAU, 0x8799U, 0x97B8U, 0xE75FU, 0xF77EU, 0xC71DU, 0xD73CU,
    0x26D3U, 0x36F2U, 0x0691U, 0x16B0U, 0x6657U, 0x7676U, 0x4615U, 0x5634U,
    0xD94CU, 0xC96DU, 0xF90EU, 0xE92FU, 0x99C8U, 0x89E9U, 0xB98AU, 0xA9ABU,
    0x5844U, 0x4865U, 0x7806U, 0x6827U, 0x18C0U, 0x08E1U, 0x3882U, 0x28A3U,
    0xCB7DU, 0xDB5CU, 0xEB3FU, 0xFB1EU, 0x8BF9U, 0x9BD8U, 0xABBBU, 0xBB9AU,
    0x4A75U, 0x5A54U, 0x6A37U, 0x7A16U, 0x0AF1U, 0x1AD0U, 0x2AB3U, 0x3A92U,
    0xFD2EU, 0xED0FU, 0xDD6CU, 0xCD4DU, 0xBDAAU, 0xAD8BU, 0x9DE8U, 0x8DC9U,
    0x7C26U, 0x6C07U, 0x5C64U, 0x4C45U, 0x3CA2U, 0x2C83U, 0x1CE0U, 0x0CC1U,
    0xEF1FU, 0xFF3EU, 0xCF5DU, 0xDF7CU, 0xAF9BU, 0xBFBAU, 0x8FD9U, 0x9FF8U,
    0x6E17U, 0x7E36U, 0x4E55U, 0x5E74U, 0x2E93U, 0x3EB2U, 0x0ED1U, 0x1EF0U,
};

static uint16_t crc16_xmodem(const uint8_t *buf, uint32_t len) {
    uint16_t crc = 0;
    for (uint32_t i = 0; i < len; i++) {
        crc = (uint16_t)((crc << 8) ^ g_crc16_table[((crc >> 8) ^ buf[i]) & 0xFFU]);
    }
    return crc;
}

/*
 * valkey_rdma_key_slot
 *      Extract optional `{hash-tag}` and compute CRC16 % 16384.
 */
uint16_t valkey_rdma_key_slot(const void *key, uint32_t key_len) {
    const uint8_t *k = (const uint8_t *)key;
    uint32_t s = 0;
    for (; s < key_len; s++) {
        if (k[s] == '{') {
            break;
        }
    }
    if (s == key_len) {
        return crc16_xmodem(k, key_len) & 16383U;
    }
    uint32_t e = s + 1;
    for (; e < key_len; e++) {
        if (k[e] == '}') {
            break;
        }
    }
    /* Empty `{}` or missing `}` hashes the entire key per Valkey Cluster spec. */
    if (e == key_len || e == s + 1) {
        return crc16_xmodem(k, key_len) & 16383U;
    }
    return crc16_xmodem(k + s + 1, e - s - 1) & 16383U;
}

/*-------------------------------------------------------------------------
 * Single-Block Deep Copy for Thread-Safe Caller-Owned Replies (CL-1 / D1)
 *-------------------------------------------------------------------------
 */

static inline size_t reply_child_count(const valkey_rdma_reply_t *r) {
    if (r->type == VK_REPLY_MAP) {
        return (size_t)r->str_len * 2U;
    }
    if (r->type == VK_REPLY_ARRAY || r->type == VK_REPLY_PUSH) {
        return (size_t)r->str_len;
    }
    return 0;
}

/*
 * reply_measure_children
 *      Pass 1: compute total descendant `valkey_rdma_reply_t` slots and string
 *      bytes (with NUL terminators) needed to pack `src`'s children into a
 *      single contiguous heap block.
 */
static int reply_measure_children(const valkey_rdma_reply_t *src,
                                  size_t *total_nodes,
                                  size_t *total_str_bytes,
                                  int depth) {
    if (depth > MAX_REPLY_DEPTH) {
        return -1;
    }
    size_t n = reply_child_count(src);
    if (n == 0) {
        return 0;
    }
    if (!src->ptr) {
        return -1;
    }
    if (n > SIZE_MAX - *total_nodes) {
        return -1;
    }
    *total_nodes += n;

    const valkey_rdma_reply_t *children = (const valkey_rdma_reply_t *)src->ptr;
    for (size_t i = 0; i < n; i++) {
        const valkey_rdma_reply_t *c = &children[i];
        if (c->type == VK_REPLY_STRING || c->type == VK_REPLY_ERROR) {
            size_t need = (size_t)c->str_len + 1U;
            if (need == 0 || need > SIZE_MAX - *total_str_bytes) {
                return -1;
            }
            *total_str_bytes += need;
        } else if (c->type == VK_REPLY_ARRAY || c->type == VK_REPLY_MAP || c->type == VK_REPLY_PUSH) {
            if (reply_measure_children(c, total_nodes, total_str_bytes, depth + 1) != 0) {
                return -1;
            }
        }
    }
    return 0;
}

/*
 * reply_pack_children
 *      Pass 2: copy `src`'s child array at the current `*node_cursor` (so the
 *      root container's children always start at offset 0 of the malloc block)
 *      and pack all nested strings into `*str_cursor`.
 */
static valkey_rdma_reply_t *reply_pack_children(const valkey_rdma_reply_t *src,
                                                valkey_rdma_reply_t **node_cursor,
                                                char **str_cursor) {
    size_t n = reply_child_count(src);
    if (n == 0) {
        return NULL;
    }
    valkey_rdma_reply_t *dst_children = *node_cursor;
    *node_cursor += n;

    const valkey_rdma_reply_t *src_children = (const valkey_rdma_reply_t *)src->ptr;
    for (size_t i = 0; i < n; i++) {
        const valkey_rdma_reply_t *sc = &src_children[i];
        valkey_rdma_reply_t *dc = &dst_children[i];
        *dc = *sc;
        dc->ptr = NULL;
        if (sc->type == VK_REPLY_STRING || sc->type == VK_REPLY_ERROR) {
            char *dst_s = *str_cursor;
            if (sc->str_len > 0 && sc->ptr) {
                memcpy(dst_s, sc->ptr, sc->str_len);
            }
            dst_s[sc->str_len] = '\0';
            *str_cursor += (size_t)sc->str_len + 1U;
            dc->ptr = dst_s;
        } else if (sc->type == VK_REPLY_ARRAY || sc->type == VK_REPLY_MAP || sc->type == VK_REPLY_PUSH) {
            dc->ptr = reply_pack_children(sc, node_cursor, str_cursor);
        }
    }
    return dst_children;
}

/*
 * cluster_reply_clone
 *      Deep-copy `src` into a single caller-owned heap allocation stored in
 *      `dst->ptr` so `valkey_rdma_reply_free(dst)` frees the entire tree with
 *      a single `free()`.
 */
static int cluster_reply_clone(const valkey_rdma_reply_t *src, valkey_rdma_reply_t *dst) {
    *dst = *src;
    dst->ptr = NULL;

    if (src->type == VK_REPLY_STRING || src->type == VK_REPLY_ERROR) {
        size_t need = (size_t)src->str_len + 1U;
        char *buf = (char *)malloc(need);
        if (!buf) {
            dst->type = VK_REPLY_NIL;
            dst->str_len = 0;
            return -1;
        }
        if (src->str_len > 0 && src->ptr) {
            memcpy(buf, src->ptr, src->str_len);
        }
        buf[src->str_len] = '\0';
        dst->ptr = buf;
        return 0;
    }

    if (src->type == VK_REPLY_ARRAY || src->type == VK_REPLY_MAP || src->type == VK_REPLY_PUSH) {
        size_t n = reply_child_count(src);
        if (n == 0) {
            dst->ptr = NULL;
            return 0;
        }
        size_t total_nodes = 0;
        size_t total_str_bytes = 0;
        if (reply_measure_children(src, &total_nodes, &total_str_bytes, 0) != 0) {
            dst->type = VK_REPLY_NIL;
            dst->str_len = 0;
            return -1;
        }
        if (total_nodes > SIZE_MAX / sizeof(valkey_rdma_reply_t)) {
            dst->type = VK_REPLY_NIL;
            dst->str_len = 0;
            return -1;
        }
        size_t nodes_bytes = total_nodes * sizeof(valkey_rdma_reply_t);
        if (total_str_bytes > SIZE_MAX - nodes_bytes) {
            dst->type = VK_REPLY_NIL;
            dst->str_len = 0;
            return -1;
        }
        uint8_t *block = (uint8_t *)malloc(nodes_bytes + total_str_bytes);
        if (!block) {
            dst->type = VK_REPLY_NIL;
            dst->str_len = 0;
            return -1;
        }
        valkey_rdma_reply_t *nc = (valkey_rdma_reply_t *)block;
        char *sc = (char *)(block + nodes_bytes);
        dst->ptr = reply_pack_children(src, &nc, &sc);
        return 0;
    }

    /* NIL, INTEGER, DOUBLE, BOOL have no heap payload. */
    dst->ptr = NULL;
    return 0;
}

/*
 * cluster_populate_error_reply
 *      Store a caller-owned copy of an error message inside `out_reply` on
 *      rc < 0 returns so callers can read thread-safe error text directly from
 *      `out_reply` (even across virtual-thread migrations) and release it via
 *      valkey_rdma_reply_free().
 */
static void cluster_populate_error_reply(valkey_rdma_reply_t *out_reply, const char *msg) {
    if (!out_reply) return;
    memset(out_reply, 0, sizeof(*out_reply));
    const char *m = (msg && msg[0]) ? msg : "cluster error";
    size_t mlen = strlen(m);
    if (mlen > UINT32_MAX - 1U) {
        mlen = UINT32_MAX - 1U;
    }
    char *copy = (char *)malloc(mlen + 1U);
    if (!copy) {
        out_reply->type = VK_REPLY_NIL;
        return;
    }
    memcpy(copy, m, mlen);
    copy[mlen] = '\0';
    out_reply->type = VK_REPLY_ERROR;
    out_reply->str_len = (uint32_t)mlen;
    out_reply->ptr = copy;
}

/*-------------------------------------------------------------------------
 * Cluster Topology & Node Connection Management
 *-------------------------------------------------------------------------
 */

#define MAX_SLOT_REPLICAS 8

typedef struct cluster_node {
    pthread_mutex_t io_lock;
    pthread_mutex_t eng_mu;
    _Atomic uint32_t refs;
    _Atomic int32_t in_tx_or_watch; /* Atomic mirror of eng tx/watch state (avoids data race during prune) */
    _Atomic int32_t is_replica;     /* 1 if node currently serves only as a replica in CLUSTER SLOTS */
    _Atomic int64_t ewma_rtt_us;    /* Exponential moving average RTT in microseconds (0 = unmeasured) */
    int32_t readonly_sent;          /* Protected by io_lock: 1 if READONLY is active on eng */
    int in_retired;                 /* Protected by cl->lock: 1 while linked on cl->retired_head */
    struct cluster_node *next_retired;
    char *host;
    int32_t port;
    valkey_rdma_engine_t *eng;
} cluster_node_t;

typedef struct cluster_seed {
    char *host;
    int32_t port;
} cluster_seed_t;

struct valkey_rdma_cluster {
    pthread_mutex_t refresh_lock; /* Level 1: serializes CLUSTER SLOTS refreshes */
    pthread_mutex_t lock;         /* Level 3: topology table (never held across I/O or sleeps) */
    pthread_mutex_t int_mu;       /* Level 4: leaf lock for temp_eng & last_error */
    _Atomic int interrupted;
    _Atomic uint64_t topo_gen;    /* Incremented on each applied topology refresh to coalesce storms */
    _Atomic int32_t read_from;    /* VK_READ_FROM_* routing policy for read-only commands */
    _Atomic uint64_t rr_counter;  /* Round-robin counter for replica / ANY selection */
    cluster_node_t *nodes[MAX_CLUSTER_NODES];
    int32_t node_count;
    cluster_node_t *retired_head; /* Pruned nodes still held by in-flight calls (walked by interrupt()) */
    cluster_seed_t *seeds;
    int32_t seed_count;
    uint16_t slot_to_node[VALKEY_CLUSTER_SLOTS];
    uint16_t slot_replicas[VALKEY_CLUSTER_SLOTS][MAX_SLOT_REPLICAS];
    uint8_t slot_replica_count[VALKEY_CLUSTER_SLOTS];
    valkey_rdma_engine_t *temp_eng;

    uint32_t rx_buf_size;
    int32_t connect_timeout_ms;
    int32_t io_timeout_ms;
    int32_t busy_poll;
    int32_t spin_us;
    int32_t transport;
    int32_t rdma_port_offset;
    vk_tls_owned_t tls;
    char *auth_user;
    size_t auth_user_len;
    char *auth_pass;
    size_t auth_pass_len;
    int32_t has_auth;
    valkey_rdma_cred_cb_t cred_cb;
    void *cred_ctx;
    int32_t retry_policy;

    char last_error[256];
};

static inline int cluster_is_interrupted(const valkey_rdma_cluster_t *cl) {
    return cl && atomic_load_explicit(&cl->interrupted, memory_order_acquire) != 0;
}

static cluster_node_t *cluster_node_create(const char *host, int32_t port) {
    cluster_node_t *node = (cluster_node_t *)calloc(1, sizeof(*node));
    if (!node) {
        return NULL;
    }
    node->host = strdup(host);
    if (!node->host) {
        free(node);
        return NULL;
    }
    node->port = port;
    node->eng = NULL;
    pthread_mutex_init(&node->io_lock, NULL);
    pthread_mutex_init(&node->eng_mu, NULL);
    atomic_init(&node->refs, 1U);
    atomic_init(&node->in_tx_or_watch, 0);
    atomic_init(&node->is_replica, 0);
    atomic_init(&node->ewma_rtt_us, 0);
    node->readonly_sent = 0;
    return node;
}

static inline void cluster_node_retain(cluster_node_t *node) {
    if (node) {
        atomic_fetch_add_explicit(&node->refs, 1U, memory_order_relaxed);
    }
}

/*
 * cluster_node_release
 *      Drop one reference to `node` (MUST NOT hold `cl->lock` or `node->io_lock`).
 *      When the last reference drops, unlinks `node` from `cl->retired_head`
 *      under `cl->lock` if it was retired while in-flight, then frees `node`.
 */
static void cluster_node_release(valkey_rdma_cluster_t *cl, cluster_node_t *node) {
    if (!node) {
        return;
    }
    if (atomic_fetch_sub_explicit(&node->refs, 1U, memory_order_acq_rel) == 1U) {
        if (cl) {
            pthread_mutex_lock(&cl->lock);
            if (node->in_retired) {
                cluster_node_t **pp = &cl->retired_head;
                while (*pp) {
                    if (*pp == node) {
                        *pp = node->next_retired;
                        break;
                    }
                    pp = &(*pp)->next_retired;
                }
                node->next_retired = NULL;
                node->in_retired = 0;
            }
            pthread_mutex_unlock(&cl->lock);
        }
        if (node->eng) {
            valkey_rdma_engine_close(node->eng);
            node->eng = NULL;
        }
        free(node->host);
        pthread_mutex_destroy(&node->eng_mu);
        pthread_mutex_destroy(&node->io_lock);
        free(node);
    }
}

/* Caller must hold node->io_lock. */
static void cluster_node_replace_eng(cluster_node_t *node, valkey_rdma_engine_t *new_eng) {
    pthread_mutex_lock(&node->eng_mu);
    valkey_rdma_engine_t *old = node->eng;
    node->eng = new_eng;
    pthread_mutex_unlock(&node->eng_mu);
    if (!new_eng) {
        atomic_store_explicit(&node->in_tx_or_watch, 0, memory_order_release);
    }
    if (old && old != new_eng) {
        valkey_rdma_engine_close(old);
    }
}

static void cluster_sleep_ms(const valkey_rdma_cluster_t *cl, int ms) {
    if (ms <= 0 || cluster_is_interrupted(cl)) return;
    int remaining = ms;
    while (remaining > 0 && !cluster_is_interrupted(cl)) {
        int step = remaining > 20 ? 20 : remaining;
        struct timespec ts;
        ts.tv_sec = step / 1000;
        ts.tv_nsec = (long)(step % 1000) * 1000000L;
        nanosleep(&ts, NULL);
        remaining -= step;
    }
}

static inline void cluster_clear_tls_error(void) {
    g_cluster_tls_error[0] = '\0';
}

static void cluster_set_tls_error(const char *fmt, ...) {
    va_list ap;
    va_start(ap, fmt);
    vsnprintf(g_cluster_tls_error, sizeof(g_cluster_tls_error), fmt, ap);
    va_end(ap);
}

static void cluster_set_error(valkey_rdma_cluster_t *cl, const char *fmt, ...) {
    va_list ap;
    va_start(ap, fmt);
    vsnprintf(g_cluster_tls_error, sizeof(g_cluster_tls_error), fmt, ap);
    va_end(ap);
    if (cl) {
        pthread_mutex_lock(&cl->int_mu);
        snprintf(cl->last_error, sizeof(cl->last_error), "%s", g_cluster_tls_error);
        pthread_mutex_unlock(&cl->int_mu);
    }
}

static valkey_rdma_engine_t *cluster_open_node_eng(valkey_rdma_cluster_t *cl, const char *host, int32_t port) {
    char err[256] = {0};
    valkey_rdma_tls_config_t tls_cfg;
    vk_tls_owned_to_cfg(&cl->tls, &tls_cfg);
    valkey_rdma_engine_t *eng = valkey_rdma_engine_connect_tls(
        host, port, NULL, cl->rx_buf_size, cl->connect_timeout_ms,
        cl->io_timeout_ms, cl->busy_poll, cl->spin_us,
        cl->transport, port, cl->tls.enabled ? &tls_cfg : NULL, err, sizeof(err));
    if (!eng) {
        cluster_set_error(cl, "cluster connect %s:%d failed: %s", host, port, err);
        return NULL;
    }
    if (cl->cred_cb) {
        (void)valkey_rdma_engine_set_cred_cb(eng, cl->cred_cb, cl->cred_ctx);
        if (valkey_rdma_engine_replay_session(eng) != VALKEY_RDMA_FFM_OK) {
            cluster_set_error(cl, "cluster dynamic AUTH on %s:%d failed: %s",
                              host, port, valkey_rdma_engine_last_error(eng));
            valkey_rdma_engine_close(eng);
            return NULL;
        }
    } else if (cl->has_auth && cl->auth_pass && cl->auth_pass_len > 0) {
        if (valkey_rdma_engine_set_auth(eng, (cl->auth_user && cl->auth_user_len > 0) ? cl->auth_user : NULL, cl->auth_pass) != VALKEY_RDMA_FFM_OK) {
            cluster_set_error(cl, "cluster: failed to store AUTH credentials");
            valkey_rdma_engine_close(eng);
            return NULL;
        }
        valkey_rdma_reply_t rep;
        int32_t rc;
        if (cl->auth_user && cl->auth_user_len > 0) {
            const void *argv[3] = {"AUTH", cl->auth_user, cl->auth_pass};
            uint32_t lens[3] = {4, (uint32_t)cl->auth_user_len, (uint32_t)cl->auth_pass_len};
            rc = valkey_rdma_cmd_exec(eng, 3, argv, lens, &rep);
        } else {
            const void *argv[2] = {"AUTH", cl->auth_pass};
            uint32_t lens[2] = {4, (uint32_t)cl->auth_pass_len};
            rc = valkey_rdma_cmd_exec(eng, 2, argv, lens, &rep);
        }
        if (rc != VALKEY_RDMA_FFM_OK || rep.type == VK_REPLY_ERROR) {
            cluster_set_error(cl, "cluster AUTH on %s:%d failed", host, port);
            valkey_rdma_engine_close(eng);
            return NULL;
        }
    }
    return eng;
}

/*
 * cluster_node_ensure_connected_locked
 *      Ensure `node->eng` is connected. Caller must hold `node->io_lock` and
 *      must NOT hold `cl->lock`.
 */
static valkey_rdma_engine_t *cluster_node_ensure_connected_locked(valkey_rdma_cluster_t *cl, cluster_node_t *node) {
    if (cluster_is_interrupted(cl)) {
        cluster_set_error(cl, "cluster interrupted");
        return NULL;
    }
    if (!node->eng || !valkey_rdma_engine_is_connected(node->eng)) {
        cluster_node_replace_eng(node, NULL);
        node->readonly_sent = 0;
        valkey_rdma_engine_t *opened = cluster_open_node_eng(cl, node->host, node->port);
        if (!opened) {
            return NULL;
        }
        cluster_node_replace_eng(node, opened);
        if (cluster_is_interrupted(cl)) {
            cluster_node_replace_eng(node, NULL);
            cluster_set_error(cl, "cluster interrupted");
            return NULL;
        }
    }
    int want_ro = atomic_load_explicit(&node->is_replica, memory_order_acquire) != 0;
    /* Never inject READONLY/READWRITE inside an open MULTI transaction (would reply +QUEUED). */
    if (!valkey_rdma_engine_in_transaction(node->eng)) {
        if (want_ro && !node->readonly_sent) {
            (void)valkey_rdma_engine_set_readonly(node->eng, 1);
            const void *ro_argv[1] = {"READONLY"};
            uint32_t ro_lens[1] = {8};
            valkey_rdma_reply_t ro_rep;
            int32_t rrc = valkey_rdma_cmd_exec(node->eng, 1, ro_argv, ro_lens, &ro_rep);
            if (rrc != VALKEY_RDMA_FFM_OK || ro_rep.type == VK_REPLY_ERROR) {
                cluster_set_error(cl, "cluster READONLY on replica %s:%d failed", node->host, node->port);
                cluster_node_replace_eng(node, NULL);
                return NULL;
            }
            node->readonly_sent = 1;
        } else if (!want_ro && node->readonly_sent) {
            (void)valkey_rdma_engine_set_readonly(node->eng, 0);
            const void *rw_argv[1] = {"READWRITE"};
            uint32_t rw_lens[1] = {9};
            valkey_rdma_reply_t rw_rep;
            int32_t rwrc = valkey_rdma_cmd_exec(node->eng, 1, rw_argv, rw_lens, &rw_rep);
            if (rwrc == VALKEY_RDMA_FFM_OK && rw_rep.type != VK_REPLY_ERROR) {
                node->readonly_sent = 0;
            } else if (rwrc != VALKEY_RDMA_FFM_OK && !valkey_rdma_engine_is_connected(node->eng)) {
                /* Drop dead engine before returning so caller knows no user command was sent. */
                cluster_set_error(cl, "cluster READWRITE on %s:%d failed: %s",
                                  node->host, node->port, valkey_rdma_engine_last_error(node->eng));
                cluster_node_replace_eng(node, NULL);
                return NULL;
            }
        }
    }
    return node->eng;
}

/* Caller must hold cl->lock. Never performs network I/O. */
static int32_t find_or_add_node_locked(valkey_rdma_cluster_t *cl, const char *host, int32_t port) {
    for (int32_t i = 0; i < cl->node_count; i++) {
        if (cl->nodes[i] && cl->nodes[i]->port == port && strcmp(cl->nodes[i]->host, host) == 0) {
            return i;
        }
    }
    if (cl->node_count >= MAX_CLUSTER_NODES) {
        cluster_set_error(cl, "cluster node limit reached (%d)", MAX_CLUSTER_NODES);
        return -1;
    }
    cluster_node_t *node = cluster_node_create(host, port);
    if (!node) {
        cluster_set_error(cl, "cluster: out of memory allocating node");
        return -1;
    }
    int32_t idx = cl->node_count++;
    cl->nodes[idx] = node;
    return idx;
}

/* Retain the node currently mapped to `slot` under cl->lock honoring ReadFrom policy (nanoseconds, no I/O). */
static cluster_node_t *cluster_retain_node_for_slot_ex(valkey_rdma_cluster_t *cl,
                                                       uint16_t slot,
                                                       int is_read_cmd,
                                                       int force_master,
                                                       int prefer_replica_override,
                                                       int32_t *out_retry_policy,
                                                       int *out_is_replica,
                                                       int *out_no_replica_err) {
    if (out_is_replica) *out_is_replica = 0;
    if (out_no_replica_err) *out_no_replica_err = 0;
    pthread_mutex_lock(&cl->lock);
    if (out_retry_policy) {
        *out_retry_policy = cl->retry_policy;
    }
    cluster_node_t *node = NULL;
    if (cl->node_count > 0) {
        int32_t master_idx = cl->slot_to_node[slot];
        if (master_idx < 0 || master_idx >= cl->node_count) {
            master_idx = 0;
        }
        uint8_t rcnt = cl->slot_replica_count[slot];
        int32_t rf = atomic_load_explicit(&cl->read_from, memory_order_acquire);
        int32_t chosen_idx = master_idx;
        int picked_rep = 0;

        /* Never route reads away from the slot master while MULTI or WATCH is active on it. */
        int master_in_tx = (cl->nodes[master_idx] != NULL &&
                            atomic_load_explicit(&cl->nodes[master_idx]->in_tx_or_watch, memory_order_acquire) != 0);

        if (is_read_cmd && !force_master && !master_in_tx) {
            if (prefer_replica_override && rcnt > 0) {
                uint64_t rr = atomic_fetch_add_explicit(&cl->rr_counter, 1ULL, memory_order_relaxed);
                uint16_t ridx = cl->slot_replicas[slot][rr % rcnt];
                if (ridx < (uint16_t)cl->node_count && cl->nodes[ridx]) {
                    chosen_idx = (int32_t)ridx;
                    picked_rep = 1;
                }
            } else if (rf == VK_READ_FROM_REPLICA_PREFERRED) {
                if (rcnt > 0) {
                    uint64_t rr = atomic_fetch_add_explicit(&cl->rr_counter, 1ULL, memory_order_relaxed);
                    uint16_t ridx = cl->slot_replicas[slot][rr % rcnt];
                    if (ridx < (uint16_t)cl->node_count && cl->nodes[ridx]) {
                        chosen_idx = (int32_t)ridx;
                        picked_rep = 1;
                    }
                }
            } else if (rf == VK_READ_FROM_REPLICA) {
                if (rcnt == 0) {
                    if (out_no_replica_err) *out_no_replica_err = 1;
                    pthread_mutex_unlock(&cl->lock);
                    return NULL;
                }
                uint64_t rr = atomic_fetch_add_explicit(&cl->rr_counter, 1ULL, memory_order_relaxed);
                uint16_t ridx = cl->slot_replicas[slot][rr % rcnt];
                if (ridx < (uint16_t)cl->node_count && cl->nodes[ridx]) {
                    chosen_idx = (int32_t)ridx;
                    picked_rep = 1;
                } else {
                    if (out_no_replica_err) *out_no_replica_err = 1;
                    pthread_mutex_unlock(&cl->lock);
                    return NULL;
                }
            } else if (rf == VK_READ_FROM_ANY && rcnt > 0) {
                uint64_t rr = atomic_fetch_add_explicit(&cl->rr_counter, 1ULL, memory_order_relaxed);
                uint64_t pick = rr % (uint64_t)(1U + rcnt);
                if (pick > 0) {
                    uint16_t ridx = cl->slot_replicas[slot][pick - 1U];
                    if (ridx < (uint16_t)cl->node_count && cl->nodes[ridx]) {
                        chosen_idx = (int32_t)ridx;
                        picked_rep = 1;
                    }
                }
            } else if (rf == VK_READ_FROM_LOWEST_LATENCY && rcnt > 0) {
                uint64_t tick = atomic_fetch_add_explicit(&cl->rr_counter, 1ULL, memory_order_relaxed);
                uint64_t total = (uint64_t)(1U + rcnt);
                if ((tick & 15ULL) == 0ULL) {
                    /* Rotate periodic probe across ALL candidates so penalized or slow nodes recover fairly. */
                    uint64_t probe = (tick >> 4) % total;
                    if (probe == 0ULL) {
                        chosen_idx = master_idx;
                        picked_rep = 0;
                    } else {
                        uint16_t ridx = cl->slot_replicas[slot][probe - 1ULL];
                        if (ridx < (uint16_t)cl->node_count && cl->nodes[ridx]) {
                            chosen_idx = (int32_t)ridx;
                            picked_rep = 1;
                        }
                    }
                } else {
                    int32_t best_idx = master_idx;
                    int best_rep = 0;
                    int64_t best_rtt = cl->nodes[master_idx]
                                           ? atomic_load_explicit(&cl->nodes[master_idx]->ewma_rtt_us, memory_order_relaxed)
                                           : INT64_MAX;
                    if (best_rtt > 0) {
                        for (uint8_t i = 0; i < rcnt; i++) {
                            uint16_t ridx = cl->slot_replicas[slot][i];
                            if (ridx >= (uint16_t)cl->node_count || !cl->nodes[ridx]) continue;
                            int64_t rtt = atomic_load_explicit(&cl->nodes[ridx]->ewma_rtt_us, memory_order_relaxed);
                            if (rtt == 0) {
                                /* Probe unmeasured candidate once so EWMA converges quickly. */
                                best_idx = (int32_t)ridx;
                                best_rep = 1;
                                break;
                            }
                            if (rtt < best_rtt) {
                                best_rtt = rtt;
                                best_idx = (int32_t)ridx;
                                best_rep = 1;
                            }
                        }
                    }
                    chosen_idx = best_idx;
                    picked_rep = best_rep;
                }
            }
        }

        node = cl->nodes[chosen_idx];
        cluster_node_retain(node);
        if (out_is_replica) *out_is_replica = picked_rep;
    }
    pthread_mutex_unlock(&cl->lock);
    return node;
}

/* Find or insert host:port under cl->lock and return a retained node handle. */
static cluster_node_t *cluster_find_or_add_node_retained(valkey_rdma_cluster_t *cl,
                                                         const char *host,
                                                         int32_t port,
                                                         int update_slot,
                                                         uint16_t slot_to_set) {
    pthread_mutex_lock(&cl->lock);
    int32_t idx = find_or_add_node_locked(cl, host, port);
    cluster_node_t *node = NULL;
    if (idx >= 0) {
        if (update_slot) {
            cl->slot_to_node[slot_to_set] = (uint16_t)idx;
        }
        node = cl->nodes[idx];
        cluster_node_retain(node);
    }
    pthread_mutex_unlock(&cl->lock);
    return node;
}

/*
 * parse_redirect
 *      Parse `-MOVED <slot> <host>:<port>` or `-ASK <slot> <host>:<port>`.
 *      Allocates `*out_host` on the heap (caller must free) so DNS names of any
 *      length are preserved without truncation (CE-8). An empty host before
 *      `:port` (e.g. `MOVED 42 :6380`) is accepted and returned as `""` so the
 *      caller substitutes the answering node's host (CL-2).
 *      Returns 1 for MOVED, 2 for ASK, 0 otherwise.
 */
static int parse_redirect(const char *err,
                          uint32_t err_len,
                          uint16_t *out_slot,
                          char **out_host,
                          int32_t *out_port) {
    /* Shortest valid form: "ASK 0 :1" (8 bytes). */
    if (!err || err_len < 8 || !out_host) return 0;
    *out_host = NULL;
    int kind = 0;
    const char *p = NULL;
    if (err_len > 6 && memcmp(err, "MOVED ", 6) == 0) {
        kind = 1;
        p = err + 6;
    } else if (err_len > 4 && memcmp(err, "ASK ", 4) == 0) {
        kind = 2;
        p = err + 4;
    } else {
        return 0;
    }

    const char *end = err + err_len;
    const char *sp = (const char *)memchr(p, ' ', (size_t)(end - p));
    if (!sp || sp == p) return 0;

    long slot = 0;
    for (const char *c = p; c < sp; c++) {
        if (*c < '0' || *c > '9') return 0;
        slot = slot * 10L + (long)(*c - '0');
        if (slot >= VALKEY_CLUSTER_SLOTS) return 0;
    }

    const char *hostport = sp + 1;
    if (hostport >= end) return 0;
    /* Find last ':' separating host from port. */
    const char *colon = NULL;
    for (const char *c = end - 1; c >= hostport; c--) {
        if (*c == ':') {
            colon = c;
            break;
        }
    }
    if (!colon || colon + 1 >= end) return 0;

    long port = 0;
    for (const char *c = colon + 1; c < end; c++) {
        if (*c < '0' || *c > '9') return 0;
        port = port * 10L + (long)(*c - '0');
        if (port > 65535L) return 0;
    }
    if (port <= 0) return 0;

    const char *hstart = hostport;
    const char *hend = colon;
    if (hend - hstart >= 2 && hstart[0] == '[' && hend[-1] == ']') {
        hstart++;
        hend--;
    }
    size_t hlen = (size_t)(hend - hstart);
    char *hcopy = (char *)malloc(hlen + 1U);
    if (!hcopy) return 0;
    if (hlen > 0) {
        memcpy(hcopy, hstart, hlen);
    }
    hcopy[hlen] = '\0';

    *out_slot = (uint16_t)slot;
    *out_host = hcopy;
    *out_port = (int32_t)port;
    return kind;
}

/*
 * contains_ascii_ci
 *      Case-insensitive ASCII substring search within `hay[0..hay_len)`.
 */
static int contains_ascii_ci(const char *hay, uint32_t hay_len, const char *needle) {
    size_t nlen = strlen(needle);
    if (!hay || nlen == 0 || hay_len < nlen) {
        return 0;
    }
    for (size_t i = 0; i + nlen <= hay_len; i++) {
        size_t j = 0;
        for (; j < nlen; j++) {
            unsigned char a = (unsigned char)hay[i + j];
            unsigned char b = (unsigned char)needle[j];
            if (tolower(a) != tolower(b)) {
                break;
            }
        }
        if (j == nlen) {
            return 1;
        }
    }
    return 0;
}

/*
 * is_standalone_cluster_error
 *      Return 1 only for permanent standalone-mode errors from `CLUSTER SLOTS`
 *      (cluster disabled or command unknown). Temporary errors like LOADING,
 *      BUSY, TRYAGAIN, or CLUSTERDOWN return 0 so existing topology is kept.
 */
static int is_standalone_cluster_error(const char *msg, uint32_t len) {
    return contains_ascii_ci(msg, len, "cluster support disabled") ||
           contains_ascii_ci(msg, len, "unknown command") ||
           contains_ascii_ci(msg, len, "unknown subcommand");
}

typedef struct parsed_master {
    char *host;
    int32_t port;
    int32_t is_replica;
} parsed_master_t;

typedef struct parsed_slot_range {
    int32_t start_slot;
    int32_t end_slot;
    uint16_t master_idx;
    uint8_t replica_count;
    uint16_t replicas[MAX_SLOT_REPLICAS];
} parsed_slot_range_t;

static int32_t parsed_master_find_or_add_ex(parsed_master_t *masters,
                                            int32_t *count,
                                            const char *host,
                                            int32_t port,
                                            int32_t is_replica) {
    for (int32_t i = 0; i < *count; i++) {
        if (masters[i].port == port && strcmp(masters[i].host, host) == 0) {
            if (!is_replica) {
                masters[i].is_replica = 0;
            }
            return i;
        }
    }
    if (*count >= MAX_CLUSTER_NODES) {
        return -1;
    }
    char *hcopy = strdup(host);
    if (!hcopy) {
        return -1;
    }
    int32_t idx = (*count)++;
    masters[idx].host = hcopy;
    masters[idx].port = port;
    masters[idx].is_replica = is_replica ? 1 : 0;
    return idx;
}

static int32_t parsed_master_find_or_add(parsed_master_t *masters,
                                         int32_t *count,
                                         const char *host,
                                         int32_t port) {
    return parsed_master_find_or_add_ex(masters, count, host, port, 0);
}

/*
 * cluster_record_seed
 *      Persist a configured seed endpoint separately from `cl->nodes[]` so
 *      pruning departed cluster nodes never discards failover/recovery seeds.
 */
static int cluster_record_seed(valkey_rdma_cluster_t *cl, const char *host, int32_t port) {
    for (int32_t i = 0; i < cl->seed_count; i++) {
        if (cl->seeds[i].port == port && strcmp(cl->seeds[i].host, host) == 0) {
            return 0;
        }
    }
    char *hcopy = strdup(host);
    if (!hcopy) {
        return -1;
    }
    cluster_seed_t *grown = (cluster_seed_t *)realloc(cl->seeds, (size_t)(cl->seed_count + 1) * sizeof(*grown));
    if (!grown) {
        free(hcopy);
        return -1;
    }
    cl->seeds = grown;
    cl->seeds[cl->seed_count].host = hcopy;
    cl->seeds[cl->seed_count].port = port;
    cl->seed_count++;
    return 0;
}

typedef struct parsed_topology {
    int is_standalone;
    parsed_master_t masters[MAX_CLUSTER_NODES];
    int32_t master_count;
    parsed_slot_range_t *ranges;
    uint32_t range_count;
} parsed_topology_t;

static void parsed_topology_free(parsed_topology_t *topo) {
    if (!topo) return;
    for (int32_t m = 0; m < topo->master_count; m++) {
        free(topo->masters[m].host);
        topo->masters[m].host = NULL;
    }
    free(topo->ranges);
    topo->ranges = NULL;
    topo->master_count = 0;
    topo->range_count = 0;
}

/*
 * cluster_query_slots_on_engine
 *      Execute `CLUSTER SLOTS` on `eng` (caller holds `node->io_lock` or owns
 *      a private seed `eng`; MUST NOT hold `cl->lock`) and extract the topology
 *      out of `eng`'s reply arena into `out_topo`.
 */
static int32_t cluster_query_slots_on_engine(valkey_rdma_cluster_t *cl,
                                             valkey_rdma_engine_t *eng,
                                             const char *answering_host,
                                             int32_t answering_port,
                                             parsed_topology_t *out_topo) {
    memset(out_topo, 0, sizeof(*out_topo));
    const void *argv[2] = {"CLUSTER", "SLOTS"};
    uint32_t lens[2] = {7, 5};
    valkey_rdma_reply_t rep;

    int32_t rc = valkey_rdma_cmd_exec(eng, 2, argv, lens, &rep);
    if (rc != VALKEY_RDMA_FFM_OK) {
        cluster_set_error(cl, "cluster: CLUSTER SLOTS on %s:%d failed: %s",
                          answering_host, answering_port, valkey_rdma_engine_last_error(eng));
        return VALKEY_RDMA_FFM_ERR;
    }

    if (rep.type == VK_REPLY_ERROR) {
        const char *emsg = rep.ptr ? (const char *)rep.ptr : "";
        if (is_standalone_cluster_error(emsg, rep.str_len)) {
            out_topo->is_standalone = 1;
            return VALKEY_RDMA_FFM_OK;
        }
        /* Temporary error (LOADING, BUSY, TRYAGAIN, etc.): preserve existing slot table. */
        cluster_set_error(cl, "cluster: CLUSTER SLOTS on %s:%d returned error: %.*s",
                          answering_host, answering_port, (int)rep.str_len, emsg);
        return VALKEY_RDMA_FFM_ERR;
    }

    if (rep.type != VK_REPLY_ARRAY || rep.str_len == 0 || !rep.ptr) {
        cluster_set_error(cl, "cluster: CLUSTER SLOTS on %s:%d returned empty topology",
                          answering_host, answering_port);
        return VALKEY_RDMA_FFM_ERR;
    }

    uint32_t num_entries = rep.str_len;
    out_topo->ranges = (parsed_slot_range_t *)malloc((size_t)num_entries * sizeof(*out_topo->ranges));
    if (!out_topo->ranges) {
        cluster_set_error(cl, "cluster: out of memory parsing CLUSTER SLOTS");
        return VALKEY_RDMA_FFM_ERR;
    }

    const valkey_rdma_reply_t *ranges = (const valkey_rdma_reply_t *)rep.ptr;
    int32_t port_off = cl->tls.enabled ? 0 : cl->rdma_port_offset;

    /* Pass 1: register ALL masters first so replicas never crowd out masters in >256-node clusters. */
    uint32_t *range_src_idx = (uint32_t *)malloc((size_t)num_entries * sizeof(*range_src_idx));
    if (!range_src_idx) {
        parsed_topology_free(out_topo);
        cluster_set_error(cl, "cluster: out of memory parsing CLUSTER SLOTS");
        return VALKEY_RDMA_FFM_ERR;
    }

    for (uint32_t r = 0; r < num_entries; r++) {
        if (ranges[r].type != VK_REPLY_ARRAY || ranges[r].str_len < 3 || !ranges[r].ptr) continue;
        const valkey_rdma_reply_t *entry = (const valkey_rdma_reply_t *)ranges[r].ptr;
        if (entry[0].type != VK_REPLY_INTEGER || entry[1].type != VK_REPLY_INTEGER) continue;
        int64_t start_slot = entry[0].integer;
        int64_t end_slot = entry[1].integer;
        if (start_slot < 0) start_slot = 0;
        if (end_slot >= VALKEY_CLUSTER_SLOTS) end_slot = VALKEY_CLUSTER_SLOTS - 1;
        if (start_slot > end_slot) continue;

        if (entry[2].type != VK_REPLY_ARRAY || entry[2].str_len < 2 || !entry[2].ptr) continue;
        const valkey_rdma_reply_t *master = (const valkey_rdma_reply_t *)entry[2].ptr;
        if ((master[0].type != VK_REPLY_STRING && master[0].type != VK_REPLY_NIL) ||
            master[1].type != VK_REPLY_INTEGER) {
            continue;
        }

        /* Validate 64-bit port range BEFORE applying rdma_port_offset (avoid signed overflow). */
        int64_t raw_port64 = master[1].integer;
        if (raw_port64 <= 0 || raw_port64 > 65535) {
            continue;
        }
        int64_t mapped_port64 = raw_port64 + (int64_t)port_off;
        int32_t mport = (mapped_port64 > 0 && mapped_port64 <= 65535) ? (int32_t)mapped_port64 : (int32_t)raw_port64;

        char *mhost = NULL;
        if (master[0].type == VK_REPLY_NIL || master[0].str_len == 0 || !master[0].ptr) {
            /* CL-2: empty or null host means the node that answered CLUSTER SLOTS. */
            mhost = strdup(answering_host);
        } else {
            size_t hlen = master[0].str_len;
            mhost = (char *)malloc(hlen + 1U);
            if (mhost) {
                memcpy(mhost, master[0].ptr, hlen);
                mhost[hlen] = '\0';
            }
        }
        if (!mhost) continue;

        int32_t midx = parsed_master_find_or_add_ex(out_topo->masters, &out_topo->master_count, mhost, mport, 0);
        free(mhost);
        if (midx < 0) continue;

        uint32_t out_idx = out_topo->range_count++;
        parsed_slot_range_t *dst_range = &out_topo->ranges[out_idx];
        dst_range->start_slot = (int32_t)start_slot;
        dst_range->end_slot = (int32_t)end_slot;
        dst_range->master_idx = (uint16_t)midx;
        dst_range->replica_count = 0;
        range_src_idx[out_idx] = r;
    }

    /* Pass 2: register optional replica entries [3..], reserving headroom for ASK/pinned nodes. */
    const int32_t replica_node_cap = MAX_CLUSTER_NODES - 16;
    for (uint32_t out_idx = 0; out_idx < out_topo->range_count && out_topo->master_count < replica_node_cap; out_idx++) {
        uint32_t r = range_src_idx[out_idx];
        const valkey_rdma_reply_t *entry = (const valkey_rdma_reply_t *)ranges[r].ptr;
        parsed_slot_range_t *dst_range = &out_topo->ranges[out_idx];
        for (uint32_t eidx = 3;
             eidx < ranges[r].str_len && dst_range->replica_count < MAX_SLOT_REPLICAS &&
                 out_topo->master_count < replica_node_cap;
             eidx++) {
            if (entry[eidx].type != VK_REPLY_ARRAY || entry[eidx].str_len < 2 || !entry[eidx].ptr) continue;
            const valkey_rdma_reply_t *rep_ep = (const valkey_rdma_reply_t *)entry[eidx].ptr;
            if ((rep_ep[0].type != VK_REPLY_STRING && rep_ep[0].type != VK_REPLY_NIL) ||
                rep_ep[1].type != VK_REPLY_INTEGER) {
                continue;
            }
            int64_t rraw64 = rep_ep[1].integer;
            if (rraw64 <= 0 || rraw64 > 65535) continue;
            int64_t rmapped64 = rraw64 + (int64_t)port_off;
            int32_t rport = (rmapped64 > 0 && rmapped64 <= 65535) ? (int32_t)rmapped64 : (int32_t)rraw64;
            char *rhost = NULL;
            if (rep_ep[0].type == VK_REPLY_NIL || rep_ep[0].str_len == 0 || !rep_ep[0].ptr) {
                rhost = strdup(answering_host);
            } else {
                rhost = (char *)malloc(rep_ep[0].str_len + 1U);
                if (rhost) {
                    memcpy(rhost, rep_ep[0].ptr, rep_ep[0].str_len);
                    rhost[rep_ep[0].str_len] = '\0';
                }
            }
            if (!rhost) continue;
            int32_t ridx = parsed_master_find_or_add_ex(out_topo->masters, &out_topo->master_count, rhost, rport, 1);
            free(rhost);
            if (ridx >= 0 && ridx != (int32_t)dst_range->master_idx) {
                dst_range->replicas[dst_range->replica_count++] = (uint16_t)ridx;
            }
        }
    }
    free(range_src_idx);

    if (out_topo->range_count == 0 || out_topo->master_count == 0) {
        parsed_topology_free(out_topo);
        cluster_set_error(cl, "cluster: CLUSTER SLOTS on %s:%d had no valid slot ranges",
                          answering_host, answering_port);
        return VALKEY_RDMA_FFM_ERR;
    }

    return VALKEY_RDMA_FFM_OK;
}

/*
 * cluster_apply_topology
 *      Swap `cl->nodes[]` and `cl->slot_to_node[]` atomically under `cl->lock`
 *      (never holding any `node->io_lock`), preserving surviving refcounted
 *      nodes and releasing pruned nodes outside `cl->lock` (CL-3, PF-4).
 */
static int32_t cluster_apply_topology(valkey_rdma_cluster_t *cl,
                                      parsed_topology_t *topo,
                                      const char *answering_host,
                                      int32_t answering_port,
                                      valkey_rdma_engine_t *seed_eng,
                                      const char *pin_host,
                                      int32_t pin_port,
                                      int *seed_adopted_out) {
    if (seed_adopted_out) *seed_adopted_out = 0;

    if (topo->is_standalone) {
        pthread_mutex_lock(&cl->lock);
        int32_t prev_count = cl->node_count;
        int32_t target_idx = find_or_add_node_locked(cl, answering_host, answering_port);
        if (target_idx < 0) {
            pthread_mutex_unlock(&cl->lock);
            return VALKEY_RDMA_FFM_ERR;
        }
        /* Only adopt seed_eng into a brand-new node (never into an existing node whose io_lock we don't hold). */
        if (seed_eng && cl->node_count > prev_count) {
            cl->nodes[target_idx]->eng = seed_eng;
            if (seed_adopted_out) *seed_adopted_out = 1;
        }
        for (int s = 0; s < VALKEY_CLUSTER_SLOTS; s++) {
            cl->slot_to_node[s] = (uint16_t)target_idx;
            cl->slot_replica_count[s] = 0;
        }
        atomic_store_explicit(&cl->nodes[target_idx]->is_replica, 0, memory_order_release);
        atomic_fetch_add_explicit(&cl->topo_gen, 1ULL, memory_order_release);
        pthread_mutex_unlock(&cl->lock);
        return VALKEY_RDMA_FFM_OK;
    }

    if (pin_host && pin_host[0] != '\0' && pin_port > 0 && pin_port <= 65535) {
        (void)parsed_master_find_or_add(topo->masters, &topo->master_count, pin_host, pin_port);
    }

    cluster_node_t *removed_nodes[MAX_CLUSTER_NODES];
    int32_t removed_count = 0;

    pthread_mutex_lock(&cl->lock);

    /*
     * Never silently drop a node that has an open MULTI transaction or active
     * WATCH state (or an in-flight MULTI/WATCH command) during topology pruning (RT-3 / D2).
     * Uses atomic `in_tx_or_watch` so reading here never races with command I/O.
     */
    for (int32_t o = 0; o < cl->node_count; o++) {
        cluster_node_t *old_n = cl->nodes[o];
        if (!old_n) continue;
        if (atomic_load_explicit(&old_n->in_tx_or_watch, memory_order_acquire) != 0) {
            (void)parsed_master_find_or_add(topo->masters, &topo->master_count, old_n->host, old_n->port);
        }
    }

    cluster_node_t *new_nodes[MAX_CLUSTER_NODES];
    memset(new_nodes, 0, sizeof(new_nodes));
    int32_t old_to_new[MAX_CLUSTER_NODES];
    uint8_t old_kept[MAX_CLUSTER_NODES];
    memset(old_kept, 0, sizeof(old_kept));
    for (int32_t o = 0; o < cl->node_count; o++) {
        old_to_new[o] = -1;
    }

    int alloc_failed = 0;
    for (int32_t m = 0; m < topo->master_count; m++) {
        int found_old = -1;
        for (int32_t o = 0; o < cl->node_count; o++) {
            if (!old_kept[o] && cl->nodes[o] != NULL &&
                cl->nodes[o]->port == topo->masters[m].port &&
                strcmp(cl->nodes[o]->host, topo->masters[m].host) == 0) {
                found_old = o;
                break;
            }
        }
        if (found_old >= 0) {
            new_nodes[m] = cl->nodes[found_old];
            atomic_store_explicit(&new_nodes[m]->is_replica, topo->masters[m].is_replica, memory_order_release);
            old_kept[found_old] = 1;
            old_to_new[found_old] = m;
        } else {
            new_nodes[m] = cluster_node_create(topo->masters[m].host, topo->masters[m].port);
            if (!new_nodes[m]) {
                alloc_failed = 1;
                break;
            }
            atomic_store_explicit(&new_nodes[m]->is_replica, topo->masters[m].is_replica, memory_order_release);
            if (seed_eng && seed_adopted_out && !*seed_adopted_out &&
                new_nodes[m]->port == answering_port &&
                strcmp(new_nodes[m]->host, answering_host) == 0) {
                new_nodes[m]->eng = seed_eng;
                *seed_adopted_out = 1;
            }
        }
    }

    if (alloc_failed) {
        for (int32_t m = 0; m < topo->master_count; m++) {
            if (!new_nodes[m]) continue;
            int was_old = 0;
            for (int32_t o = 0; o < cl->node_count; o++) {
                if (old_kept[o] && cl->nodes[o] == new_nodes[m]) {
                    was_old = 1;
                    break;
                }
            }
            if (!was_old) {
                if (seed_eng && new_nodes[m]->eng == seed_eng) {
                    new_nodes[m]->eng = NULL;
                    if (seed_adopted_out) *seed_adopted_out = 0;
                }
                cluster_node_release(NULL, new_nodes[m]);
            }
        }
        pthread_mutex_unlock(&cl->lock);
        cluster_set_error(cl, "cluster: out of memory updating topology");
        return VALKEY_RDMA_FFM_ERR;
    }

    for (int32_t o = 0; o < cl->node_count; o++) {
        if (!old_kept[o] && cl->nodes[o]) {
            cluster_node_t *pruned = cl->nodes[o];
            /*
             * If any caller currently holds a ref to this pruned node (e.g.
             * blocked inside cmd_exec), keep it on `retired_head` so
             * valkey_rdma_cluster_interrupt() still wakes its engine (LC-1 / PF-4).
             */
            if (atomic_load_explicit(&pruned->refs, memory_order_acquire) > 1U && !pruned->in_retired) {
                pruned->next_retired = cl->retired_head;
                cl->retired_head = pruned;
                pruned->in_retired = 1;
            }
            removed_nodes[removed_count++] = pruned;
        }
    }
    int32_t old_node_count = cl->node_count;
    memcpy(cl->nodes, new_nodes, sizeof(new_nodes));
    cl->node_count = topo->master_count;

    /* Remap any uncovered slots safely to surviving indices (or node 0), clearing stale replica lists. */
    memset(cl->slot_replica_count, 0, sizeof(cl->slot_replica_count));
    for (int s = 0; s < VALKEY_CLUSTER_SLOTS; s++) {
        uint16_t prev = cl->slot_to_node[s];
        if (prev < (uint16_t)old_node_count && old_to_new[prev] >= 0) {
            cl->slot_to_node[s] = (uint16_t)old_to_new[prev];
        } else {
            cl->slot_to_node[s] = 0;
        }
    }
    for (uint32_t r = 0; r < topo->range_count; r++) {
        uint8_t rcnt = topo->ranges[r].replica_count;
        for (int32_t s = topo->ranges[r].start_slot; s <= topo->ranges[r].end_slot; s++) {
            cl->slot_to_node[s] = topo->ranges[r].master_idx;
            cl->slot_replica_count[s] = rcnt;
            for (uint8_t k = 0; k < rcnt; k++) {
                cl->slot_replicas[s][k] = topo->ranges[r].replicas[k];
            }
        }
    }

    atomic_fetch_add_explicit(&cl->topo_gen, 1ULL, memory_order_release);
    pthread_mutex_unlock(&cl->lock);

    /* Release table references to pruned nodes outside all locks (safe while in-flight calls hold refs). */
    for (int32_t o = 0; o < removed_count; o++) {
        cluster_node_release(cl, removed_nodes[o]);
    }
    return VALKEY_RDMA_FFM_OK;
}

static void cluster_set_temp_eng(valkey_rdma_cluster_t *cl, valkey_rdma_engine_t *eng) {
    pthread_mutex_lock(&cl->int_mu);
    cl->temp_eng = eng;
    pthread_mutex_unlock(&cl->int_mu);
}

/*
 * cluster_refresh_slots
 *      Query `CLUSTER SLOTS`, update the 16384-slot map, and prune nodes that
 *      have left the cluster (CL-2, CL-3, PF-4).
 *
 *      - Acquires `cl->refresh_lock` (Level 1) and coalesces concurrent callers
 *        via `expected_gen` (if non-zero and `cl->topo_gen` already advanced,
 *        returns immediately without redundant CLUSTER SLOTS RPCs).
 *      - Pass 0a queries `preferred_node` (blocking) if idle/connected; Pass 0b
 *        uses non-blocking `trylock` on idle connected nodes so a stalled shard
 *        never blocks topology refresh for healthy shards.
 *      - Pass 1a uses non-blocking `trylock` to reconnect idle untried nodes
 *        (marking each locked node tried whether connect succeeds or fails so
 *        unreachable nodes are never retried twice).
 *      - Pass 1b falls back to blocking `io_lock` for any remaining untried
 *        nodes (e.g. nodes that were busy during Pass 0b/1a).
 *      - Pass 2 falls back to persistent configured seed endpoints.
 */
static int32_t cluster_refresh_slots(valkey_rdma_cluster_t *cl,
                                     cluster_node_t *preferred_node,
                                     const char *pin_host,
                                     int32_t pin_port,
                                     uint64_t expected_gen) {
    if (!cl) return VALKEY_RDMA_FFM_ERR;
    pthread_mutex_lock(&cl->refresh_lock);

    if (expected_gen != 0ULL &&
        atomic_load_explicit(&cl->topo_gen, memory_order_acquire) != expected_gen) {
        pthread_mutex_unlock(&cl->refresh_lock);
        return VALKEY_RDMA_FFM_OK;
    }

    /* Snapshot current nodes under cl->lock (Level 3) with retained references. */
    cluster_node_t *snap[MAX_CLUSTER_NODES];
    uint8_t tried[MAX_CLUSTER_NODES];
    memset(tried, 0, sizeof(tried));
    int32_t snap_count = 0;
    pthread_mutex_lock(&cl->lock);
    snap_count = cl->node_count;
    for (int32_t i = 0; i < snap_count; i++) {
        snap[i] = cl->nodes[i];
        cluster_node_retain(snap[i]);
    }
    pthread_mutex_unlock(&cl->lock);

    if (snap_count <= 0 && cl->seed_count <= 0) {
        pthread_mutex_unlock(&cl->refresh_lock);
        return VALKEY_RDMA_FFM_ERR;
    }

    int32_t result = VALKEY_RDMA_FFM_ERR;
    parsed_topology_t topo;
    memset(&topo, 0, sizeof(topo));

    /* Pass 0a: preferred_node first (blocking lock is fine since caller explicitly targeted it). */
    if (preferred_node) {
        if (cluster_is_interrupted(cl)) {
            cluster_set_error(cl, "cluster interrupted");
            goto done;
        }
        pthread_mutex_lock(&preferred_node->io_lock);
        int32_t qrc = VALKEY_RDMA_FFM_ERR;
        if (preferred_node->eng && valkey_rdma_engine_is_connected(preferred_node->eng) &&
            !valkey_rdma_engine_in_transaction(preferred_node->eng)) {
            qrc = cluster_query_slots_on_engine(cl, preferred_node->eng, preferred_node->host,
                                                preferred_node->port, &topo);
            /* Mark tried only if the connection stayed alive (e.g. LOADING/ERR reply);
             * if the cached socket was stale and dropped, leave untried so Pass 1 reconnects it. */
            if (valkey_rdma_engine_is_connected(preferred_node->eng)) {
                for (int32_t i = 0; i < snap_count; i++) {
                    if (snap[i] == preferred_node) tried[i] = 1;
                }
            }
        }
        pthread_mutex_unlock(&preferred_node->io_lock);
        if (qrc == VALKEY_RDMA_FFM_OK) {
            result = cluster_apply_topology(cl, &topo, preferred_node->host, preferred_node->port,
                                            NULL, pin_host, pin_port, NULL);
            parsed_topology_free(&topo);
            if (result == VALKEY_RDMA_FFM_OK) goto done;
        }
    }

    /* Pass 0b: non-blocking trylock sweep over idle connected nodes (never stall on a slow shard). */
    for (int32_t i = 0; i < snap_count && result != VALKEY_RDMA_FFM_OK; i++) {
        cluster_node_t *cand = snap[i];
        if (!cand || tried[i]) continue;
        if (cluster_is_interrupted(cl)) {
            cluster_set_error(cl, "cluster interrupted");
            goto done;
        }
        if (pthread_mutex_trylock(&cand->io_lock) != 0) {
            continue; /* Busy/stalled node: defer to Pass 1 if no idle node answers. */
        }
        int32_t qrc = VALKEY_RDMA_FFM_ERR;
        if (cand->eng && valkey_rdma_engine_is_connected(cand->eng) &&
            !valkey_rdma_engine_in_transaction(cand->eng)) {
            qrc = cluster_query_slots_on_engine(cl, cand->eng, cand->host, cand->port, &topo);
            /* Only mark tried if the socket stayed connected (stale sockets must reconnect in Pass 1). */
            tried[i] = valkey_rdma_engine_is_connected(cand->eng) ? 1 : 0;
        }
        pthread_mutex_unlock(&cand->io_lock);
        if (qrc == VALKEY_RDMA_FFM_OK) {
            result = cluster_apply_topology(cl, &topo, cand->host, cand->port, NULL, pin_host, pin_port, NULL);
            parsed_topology_free(&topo);
            if (result == VALKEY_RDMA_FFM_OK) goto done;
        }
    }

    /* Pass 1a: non-blocking trylock reconnect sweep over idle untried nodes so a
     * stalled shard A never delays reconnecting an idle dropped shard B (PF-4). */
    for (int32_t i = 0; i < snap_count && result != VALKEY_RDMA_FFM_OK; i++) {
        cluster_node_t *cand = snap[i];
        if (!cand || tried[i]) continue;
        if (cluster_is_interrupted(cl)) {
            cluster_set_error(cl, "cluster interrupted");
            goto done;
        }
        if (pthread_mutex_trylock(&cand->io_lock) != 0) {
            continue;
        }
        tried[i] = 1;
        int32_t qrc = VALKEY_RDMA_FFM_ERR;
        valkey_rdma_engine_t *eng = cluster_node_ensure_connected_locked(cl, cand);
        if (eng && !valkey_rdma_engine_in_transaction(eng)) {
            qrc = cluster_query_slots_on_engine(cl, eng, cand->host, cand->port, &topo);
        }
        pthread_mutex_unlock(&cand->io_lock);
        if (qrc == VALKEY_RDMA_FFM_OK) {
            result = cluster_apply_topology(cl, &topo, cand->host, cand->port, NULL, pin_host, pin_port, NULL);
            parsed_topology_free(&topo);
            if (result == VALKEY_RDMA_FFM_OK) goto done;
        }
    }

    /* Pass 1b: blocking sweep over any remaining nodes (e.g. busy during Pass 0b/1a). */
    for (int32_t i = 0; i < snap_count && result != VALKEY_RDMA_FFM_OK; i++) {
        cluster_node_t *cand = snap[i];
        if (!cand || tried[i]) continue;
        if (cluster_is_interrupted(cl)) {
            cluster_set_error(cl, "cluster interrupted");
            goto done;
        }
        pthread_mutex_lock(&cand->io_lock);
        int32_t qrc = VALKEY_RDMA_FFM_ERR;
        valkey_rdma_engine_t *eng = cluster_node_ensure_connected_locked(cl, cand);
        if (eng && !valkey_rdma_engine_in_transaction(eng)) {
            tried[i] = 1;
            qrc = cluster_query_slots_on_engine(cl, eng, cand->host, cand->port, &topo);
        }
        pthread_mutex_unlock(&cand->io_lock);
        if (qrc == VALKEY_RDMA_FFM_OK) {
            result = cluster_apply_topology(cl, &topo, cand->host, cand->port, NULL, pin_host, pin_port, NULL);
            parsed_topology_free(&topo);
            if (result == VALKEY_RDMA_FFM_OK) goto done;
        }
    }

    /* Pass 2: fall back to persistent configured seed endpoints (immutable after connect). */
    for (int32_t s = 0; s < cl->seed_count && result != VALKEY_RDMA_FFM_OK; s++) {
        if (cluster_is_interrupted(cl)) {
            cluster_set_error(cl, "cluster interrupted");
            goto done;
        }
        const char *shost = cl->seeds[s].host;
        int32_t sport = cl->seeds[s].port;
        int already_in_snap = 0;
        for (int32_t i = 0; i < snap_count; i++) {
            if (snap[i] && snap[i]->port == sport && strcmp(snap[i]->host, shost) == 0) {
                already_in_snap = 1;
                break;
            }
        }
        if (already_in_snap) continue;

        valkey_rdma_engine_t *eng = cluster_open_node_eng(cl, shost, sport);
        if (!eng) continue;
        cluster_set_temp_eng(cl, eng);
        if (cluster_is_interrupted(cl)) {
            cluster_set_temp_eng(cl, NULL);
            valkey_rdma_engine_close(eng);
            cluster_set_error(cl, "cluster interrupted");
            goto done;
        }
        int32_t qrc = cluster_query_slots_on_engine(cl, eng, shost, sport, &topo);
        cluster_set_temp_eng(cl, NULL);
        int adopted = 0;
        if (qrc == VALKEY_RDMA_FFM_OK) {
            result = cluster_apply_topology(cl, &topo, shost, sport, eng, pin_host, pin_port, &adopted);
            parsed_topology_free(&topo);
        }
        if (!adopted) {
            valkey_rdma_engine_close(eng);
        }
    }

done:
    for (int32_t i = 0; i < snap_count; i++) {
        cluster_node_release(cl, snap[i]);
    }
    if (result != VALKEY_RDMA_FFM_OK && g_cluster_tls_error[0] == '\0') {
        cluster_set_error(cl, "cluster: no node available for CLUSTER SLOTS refresh");
    }
    pthread_mutex_unlock(&cl->refresh_lock);
    return result;
}

int32_t valkey_rdma_cluster_refresh_slots(valkey_rdma_cluster_t *cl) {
    cluster_clear_tls_error();
    if (!cl) {
        cluster_set_error(NULL, "null cluster");
        return VALKEY_RDMA_FFM_ERR;
    }
    return cluster_refresh_slots(cl, NULL, NULL, 0, 0ULL);
}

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
                                                       uint32_t err_buf_len) {
    cluster_clear_tls_error();
    if (!seed_endpoints || seed_endpoints[0] == '\0') {
        if (err_buf && err_buf_len > 0) snprintf(err_buf, err_buf_len, "empty seed endpoints");
        return NULL;
    }

    valkey_rdma_cluster_t *cl = calloc(1, sizeof(*cl));
    if (!cl) {
        if (err_buf && err_buf_len > 0) snprintf(err_buf, err_buf_len, "out of memory");
        return NULL;
    }

    pthread_mutex_init(&cl->refresh_lock, NULL);
    pthread_mutex_init(&cl->lock, NULL);
    pthread_mutex_init(&cl->int_mu, NULL);
    atomic_init(&cl->interrupted, 0);
    atomic_init(&cl->topo_gen, 1ULL);
    atomic_init(&cl->read_from, VK_READ_FROM_MASTER);
    atomic_init(&cl->rr_counter, 0ULL);
    cl->rx_buf_size = rx_buf_size;
    cl->connect_timeout_ms = connect_timeout_ms;
    cl->io_timeout_ms = io_timeout_ms;
    cl->busy_poll = busy_poll;
    cl->spin_us = spin_us;
    cl->transport = transport;
    cl->rdma_port_offset = rdma_port_offset;
    cl->retry_policy = VK_RETRY_SAFE_ONLY;
    cl->cred_cb = cred_cb;
    cl->cred_ctx = cred_ctx;
    if (vk_tls_owned_copy(&cl->tls, tls_cfg) != 0) {
        if (err_buf && err_buf_len > 0) snprintf(err_buf, err_buf_len, "out of memory");
        valkey_rdma_cluster_close(cl);
        return NULL;
    }
    if (password && password[0] != '\0') {
        size_t plen = strlen(password);
        cl->auth_pass = (char *)malloc(plen + 1U);
        if (!cl->auth_pass) {
            if (err_buf && err_buf_len > 0) snprintf(err_buf, err_buf_len, "out of memory");
            valkey_rdma_cluster_close(cl);
            return NULL;
        }
        memcpy(cl->auth_pass, password, plen + 1U);
        cl->auth_pass_len = plen;
        if (username && username[0] != '\0') {
            size_t ulen = strlen(username);
            cl->auth_user = (char *)malloc(ulen + 1U);
            if (!cl->auth_user) {
                if (err_buf && err_buf_len > 0) snprintf(err_buf, err_buf_len, "out of memory");
                valkey_rdma_cluster_close(cl);
                return NULL;
            }
            memcpy(cl->auth_user, username, ulen + 1U);
            cl->auth_user_len = ulen;
        }
        cl->has_auth = 1;
    }

    /* Parse comma-separated seed list of arbitrary length ("host1:port1,host2:port2") (CE-8). */
    char *seeds_copy = strdup(seed_endpoints);
    if (!seeds_copy) {
        if (err_buf && err_buf_len > 0) snprintf(err_buf, err_buf_len, "out of memory");
        valkey_rdma_cluster_close(cl);
        return NULL;
    }
    int connected_any = 0;
    int32_t first_connected_idx = 0;
    cluster_node_t *first_node = NULL;
    char *saveptr = NULL;
    for (char *tok = strtok_r(seeds_copy, ",", &saveptr); tok != NULL; tok = strtok_r(NULL, ",", &saveptr)) {
        while (*tok == ' ' || *tok == '\t') tok++;
        char *colon = strrchr(tok, ':');
        if (!colon) continue;
        *colon = '\0';
        int32_t sport = atoi(colon + 1);
        if (sport <= 0 || sport > 65535) continue;
        /* Persist every configured seed separately so topology pruning never drops failover seeds. */
        if (cluster_record_seed(cl, tok, sport) != 0) {
            free(seeds_copy);
            if (err_buf && err_buf_len > 0) snprintf(err_buf, err_buf_len, "out of memory");
            valkey_rdma_cluster_close(cl);
            return NULL;
        }
        int32_t idx = find_or_add_node_locked(cl, tok, sport);
        if (idx >= 0 && !connected_any) {
            valkey_rdma_engine_t *eng = cluster_open_node_eng(cl, tok, sport);
            if (eng) {
                cl->nodes[idx]->eng = eng;
                first_connected_idx = idx;
                first_node = cl->nodes[idx];
                connected_any = 1;
            }
        }
    }
    free(seeds_copy);

    if (!connected_any) {
        if (err_buf && err_buf_len > 0) snprintf(err_buf, err_buf_len, "%s", cl->last_error[0] ? cl->last_error : "no reachable cluster seeds");
        valkey_rdma_cluster_close(cl);
        return NULL;
    }

    /* Default all slots to the connected seed until CLUSTER SLOTS populates the topology. */
    for (int s = 0; s < VALKEY_CLUSTER_SLOTS; s++) {
        cl->slot_to_node[s] = (uint16_t)first_connected_idx;
    }
    cluster_node_retain(first_node);
    (void)cluster_refresh_slots(cl, first_node, NULL, 0, 0ULL);
    cluster_node_release(cl, first_node);
    return cl;
}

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
                                                      uint32_t err_buf_len) {
    return valkey_rdma_cluster_connect_tls(seed_endpoints, rx_buf_size, connect_timeout_ms,
                                           io_timeout_ms, busy_poll, spin_us, transport,
                                           rdma_port_offset, username, password,
                                           NULL, NULL, NULL, err_buf, err_buf_len);
}

valkey_rdma_cluster_t *valkey_rdma_cluster_connect(const char *seed_host,
                                                   int32_t seed_port,
                                                   uint32_t rx_buf_size,
                                                   int32_t connect_timeout_ms,
                                                   int32_t io_timeout_ms,
                                                   int32_t busy_poll,
                                                   int32_t spin_us,
                                                   char *err_buf,
                                                   uint32_t err_buf_len) {
    const char *h = seed_host ? seed_host : "";
    size_t need = strlen(h) + 24U;
    char *seed_ep = (char *)malloc(need);
    if (!seed_ep) {
        if (err_buf && err_buf_len > 0) snprintf(err_buf, err_buf_len, "out of memory");
        return NULL;
    }
    snprintf(seed_ep, need, "%s:%d", h, seed_port);
    valkey_rdma_cluster_t *cl = valkey_rdma_cluster_connect_ex(
        seed_ep, rx_buf_size, connect_timeout_ms,
        io_timeout_ms, busy_poll, spin_us,
        VALKEY_TRANSPORT_RDMA, 0, NULL, NULL,
        err_buf, err_buf_len);
    free(seed_ep);
    return cl;
}

void valkey_rdma_cluster_interrupt(valkey_rdma_cluster_t *cl) {
    if (!cl) return;
    atomic_store_explicit(&cl->interrupted, 1, memory_order_release);
    /* cl->lock is never held across I/O or sleeps, so interrupt() never stalls (PF-4).
     * Walk BOTH active cl->nodes[] AND cl->retired_head so in-flight calls on pruned
     * nodes also wake up immediately (LC-1). */
    pthread_mutex_lock(&cl->lock);
    for (int32_t i = 0; i < cl->node_count; i++) {
        cluster_node_t *node = cl->nodes[i];
        if (!node) continue;
        pthread_mutex_lock(&node->eng_mu);
        if (node->eng) {
            valkey_rdma_engine_interrupt(node->eng);
        }
        pthread_mutex_unlock(&node->eng_mu);
    }
    for (cluster_node_t *r = cl->retired_head; r != NULL; r = r->next_retired) {
        pthread_mutex_lock(&r->eng_mu);
        if (r->eng) {
            valkey_rdma_engine_interrupt(r->eng);
        }
        pthread_mutex_unlock(&r->eng_mu);
    }
    pthread_mutex_unlock(&cl->lock);

    pthread_mutex_lock(&cl->int_mu);
    if (cl->temp_eng) {
        valkey_rdma_engine_interrupt(cl->temp_eng);
    }
    pthread_mutex_unlock(&cl->int_mu);
}

void valkey_rdma_cluster_close(valkey_rdma_cluster_t *cl) {
    if (!cl) return;
    cluster_node_t *to_release[MAX_CLUSTER_NODES];
    int32_t n = 0;
    pthread_mutex_lock(&cl->lock);
    for (int32_t i = 0; i < cl->node_count; i++) {
        if (cl->nodes[i]) {
            to_release[n++] = cl->nodes[i];
            cl->nodes[i] = NULL;
        }
    }
    cl->node_count = 0;
    while (cl->retired_head) {
        cluster_node_t *r = cl->retired_head;
        cl->retired_head = r->next_retired;
        r->next_retired = NULL;
        r->in_retired = 0;
    }
    pthread_mutex_unlock(&cl->lock);

    for (int32_t i = 0; i < n; i++) {
        cluster_node_release(NULL, to_release[i]);
    }
    for (int32_t s = 0; s < cl->seed_count; s++) {
        free(cl->seeds[s].host);
        cl->seeds[s].host = NULL;
    }
    free(cl->seeds);
    cl->seeds = NULL;
    cl->seed_count = 0;
    if (cl->auth_pass) {
        explicit_bzero(cl->auth_pass, cl->auth_pass_len);
        free(cl->auth_pass);
        cl->auth_pass = NULL;
        cl->auth_pass_len = 0;
    }
    if (cl->auth_user) {
        explicit_bzero(cl->auth_user, cl->auth_user_len);
        free(cl->auth_user);
        cl->auth_user = NULL;
        cl->auth_user_len = 0;
    }
    vk_tls_owned_free(&cl->tls);
    pthread_mutex_destroy(&cl->int_mu);
    pthread_mutex_destroy(&cl->lock);
    pthread_mutex_destroy(&cl->refresh_lock);
    free(cl);
}

/*
 * valkey_rdma_cluster_set_read_from / valkey_rdma_cluster_get_read_from
 *      Configure read routing policy for replica-routable read-only commands.
 */
int32_t valkey_rdma_cluster_set_read_from(valkey_rdma_cluster_t *cl, int32_t read_from) {
    cluster_clear_tls_error();
    if (!cl || read_from < VK_READ_FROM_MASTER || read_from > VK_READ_FROM_LOWEST_LATENCY) {
        cluster_set_error(NULL, "invalid cluster read_from policy");
        return VALKEY_RDMA_FFM_ERR;
    }
    atomic_store_explicit(&cl->read_from, read_from, memory_order_release);
    return VALKEY_RDMA_FFM_OK;
}

int32_t valkey_rdma_cluster_get_read_from(valkey_rdma_cluster_t *cl) {
    if (!cl) return VK_READ_FROM_MASTER;
    return atomic_load_explicit(&cl->read_from, memory_order_acquire);
}

/*
 * valkey_rdma_cluster_set_retry_policy
 *      Configure the mid-flight retry policy (VK_RETRY_NONE, VK_RETRY_SAFE_ONLY,
 *      or VK_RETRY_ALWAYS) for cluster node transport failures. Cluster redirects
 *      (MOVED, ASK, TRYAGAIN, CLUSTERDOWN) always remain retryable.
 */
int32_t valkey_rdma_cluster_set_retry_policy(valkey_rdma_cluster_t *cl, int32_t policy) {
    cluster_clear_tls_error();
    if (!cl || policy < VK_RETRY_NONE || policy > VK_RETRY_ALWAYS) {
        cluster_set_error(NULL, "invalid cluster retry policy");
        return VALKEY_RDMA_FFM_ERR;
    }
    pthread_mutex_lock(&cl->lock);
    cl->retry_policy = policy;
    pthread_mutex_unlock(&cl->lock);
    return VALKEY_RDMA_FFM_OK;
}

int32_t valkey_rdma_cluster_node_count(valkey_rdma_cluster_t *cl) {
    if (!cl) return 0;
    pthread_mutex_lock(&cl->lock);
    int32_t n = cl->node_count;
    pthread_mutex_unlock(&cl->lock);
    return n;
}

const char *valkey_rdma_cluster_last_error(valkey_rdma_cluster_t *cl) {
    if (g_cluster_tls_error[0] != '\0') {
        return g_cluster_tls_error;
    }
    if (!cl) return "null cluster";
    pthread_mutex_lock(&cl->int_mu);
    snprintf(g_cluster_tls_error, sizeof(g_cluster_tls_error), "%s", cl->last_error);
    pthread_mutex_unlock(&cl->int_mu);
    return g_cluster_tls_error;
}

/*
 * is_cluster_cmd_replica_routable
 *      Return 1 for stateless read-only commands safe to route to replicas.
 *      Excludes stateful cursor iteration (SCAN/HSCAN/SSCAN/ZSCAN) whose
 *      cursors are only valid on the node that issued them.
 */
static int is_cluster_cmd_replica_routable(int32_t argc, const void *const *argv, const uint32_t *argv_lens) {
    if (argc <= 0 || !argv || !argv[0] || !argv_lens) {
        return 0;
    }
    const char *c = (const char *)argv[0];
    uint32_t n = argv_lens[0];
    static const char *const ro_cmds[] = {
        "PING", "ECHO", "GET", "MGET", "STRLEN", "EXISTS", "TTL", "PTTL",
        "TYPE", "HGET", "HMGET", "HGETALL", "HEXISTS", "HLEN", "HKEYS", "HVALS",
        "LLEN", "LRANGE", "LINDEX", "SCARD", "SMEMBERS", "SISMEMBER",
        "ZCARD", "ZSCORE", "ZRANGE", "ZREVRANGE", "ZRANGEBYSCORE", "ZRANK",
        "ZREVRANK", "ZCOUNT", "GETRANGE", "BITCOUNT", "GETBIT", "BITPOS",
        "PFCOUNT", "GEOPOS", "GEODIST", "GEOSEARCH", "XRANGE", "XREVRANGE",
        "XLEN", "DBSIZE", "FCALL_RO", "EVAL_RO", "EVALSHA_RO"
    };
    for (size_t i = 0; i < sizeof(ro_cmds) / sizeof(ro_cmds[0]); i++) {
        size_t slen = strlen(ro_cmds[i]);
        if (n == slen && strncasecmp(c, ro_cmds[i], slen) == 0) {
            return 1;
        }
    }
    return 0;
}

/*
 * is_cluster_cmd_idempotent
 *      Return 1 only for read-only / idempotent commands safe to replay after
 *      a mid-flight transport drop or timeout under VK_RETRY_SAFE_ONLY.
 */
static int is_cluster_cmd_idempotent(int32_t argc, const void *const *argv, const uint32_t *argv_lens) {
    if (is_cluster_cmd_replica_routable(argc, argv, argv_lens)) {
        return 1;
    }
    if (argc <= 0 || !argv || !argv[0] || !argv_lens) {
        return 0;
    }
    const char *c = (const char *)argv[0];
    uint32_t n = argv_lens[0];
    static const char *const scan_cmds[] = {"SCAN", "HSCAN", "SSCAN", "ZSCAN"};
    for (size_t i = 0; i < sizeof(scan_cmds) / sizeof(scan_cmds[0]); i++) {
        size_t slen = strlen(scan_cmds[i]);
        if (n == slen && strncasecmp(c, scan_cmds[i], slen) == 0) {
            return 1;
        }
    }
    return 0;
}

/*
 * cluster_can_retry_after_send
 *      Decide whether a command that failed mid-flight (after wire transmit)
 *      may be replayed according to `retry_policy`.
 */
static int cluster_can_retry_after_send(int32_t retry_policy,
                                        int32_t argc,
                                        const void *const *argv,
                                        const uint32_t *argv_lens) {
    if (retry_policy == VK_RETRY_NONE) {
        return 0;
    }
    if (retry_policy == VK_RETRY_ALWAYS) {
        return 1;
    }
    return is_cluster_cmd_idempotent(argc, argv, argv_lens);
}

static inline int64_t cluster_now_us(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (int64_t)ts.tv_sec * 1000000LL + (int64_t)(ts.tv_nsec / 1000LL);
}

int32_t valkey_rdma_cluster_exec(valkey_rdma_cluster_t *cl,
                                 const void *routing_key,
                                 uint32_t routing_key_len,
                                 int32_t argc,
                                 const void *const *argv,
                                 const uint32_t *argv_lens,
                                 valkey_rdma_reply_t *out_reply) {
    cluster_clear_tls_error();
    if (out_reply) {
        memset(out_reply, 0, sizeof(*out_reply));
    }
    if (!cl || argc <= 0 || !argv || !argv_lens) {
        cluster_set_error(NULL, "invalid cluster_exec arguments");
        cluster_populate_error_reply(out_reply, g_cluster_tls_error);
        return VALKEY_RDMA_FFM_ERR;
    }

    uint16_t slot = (routing_key && routing_key_len > 0)
                        ? valkey_rdma_key_slot(routing_key, routing_key_len)
                        : 0;
    int32_t retry_policy = VK_RETRY_SAFE_ONLY;
    int is_read_cmd = is_cluster_cmd_replica_routable(argc, argv, argv_lens);
    int force_master = 0;
    int prefer_replica_override = 0;
    int picked_replica = 0;
    int no_replica_err = 0;
    int cmd_starts_tx = (argv[0] && argv_lens[0] == 5 &&
                         (strncasecmp((const char *)argv[0], "MULTI", 5) == 0 ||
                          strncasecmp((const char *)argv[0], "WATCH", 5) == 0));
    uint64_t seen_gen = atomic_load_explicit(&cl->topo_gen, memory_order_acquire);
    cluster_node_t *node = cluster_retain_node_for_slot_ex(
        cl, slot, is_read_cmd, force_master, prefer_replica_override,
        &retry_policy, &picked_replica, &no_replica_err);
    if (!node && no_replica_err) {
        cluster_set_error(cl, "cluster: no replica available for slot %u under VK_READ_FROM_REPLICA", (unsigned)slot);
        cluster_populate_error_reply(out_reply, g_cluster_tls_error);
        return VALKEY_RDMA_FFM_ERR;
    }
    int send_asking = 0;
    int is_ask_target = 0;

    for (int attempt = 0; attempt <= MAX_REDIRECTS; attempt++) {
        if (cluster_is_interrupted(cl)) {
            cluster_node_release(cl, node);
            cluster_set_error(cl, "cluster interrupted");
            cluster_populate_error_reply(out_reply, g_cluster_tls_error);
            return VALKEY_RDMA_FFM_EOF;
        }
        if (!node) {
            seen_gen = atomic_load_explicit(&cl->topo_gen, memory_order_acquire);
            node = cluster_retain_node_for_slot_ex(
                cl, slot, is_read_cmd, force_master, prefer_replica_override,
                &retry_policy, &picked_replica, &no_replica_err);
            if (!node) {
                cluster_set_error(cl, no_replica_err
                                          ? "cluster: no replica available for slot under VK_READ_FROM_REPLICA"
                                          : "cluster: no nodes available");
                cluster_populate_error_reply(out_reply, g_cluster_tls_error);
                return VALKEY_RDMA_FFM_ERR;
            }
        }

        /* Acquire ONLY this node's I/O mutex so other shards proceed concurrently (PF-4). */
        pthread_mutex_lock(&node->io_lock);

        valkey_rdma_engine_t *eng = cluster_node_ensure_connected_locked(cl, node);
        if (!eng) {
            /* Penalize failed node EWMA so LOWEST_LATENCY stops picking dead nodes. */
            atomic_store_explicit(&node->ewma_rtt_us, 10000000LL, memory_order_relaxed);
            pthread_mutex_unlock(&node->io_lock);
            cluster_node_release(cl, node);
            node = NULL;
            /* Nothing was sent to the server: fallback or refreshing slots and retrying is always safe. */
            is_ask_target = 0;
            send_asking = 0;
            int32_t rf = atomic_load_explicit(&cl->read_from, memory_order_acquire);
            if (!cluster_is_interrupted(cl) && attempt < MAX_REDIRECTS) {
                if (picked_replica && rf != VK_READ_FROM_REPLICA) {
                    /* Refresh topology in case the replica departed, then fall back to slot master. */
                    (void)cluster_refresh_slots(cl, NULL, NULL, 0, seen_gen);
                    seen_gen = atomic_load_explicit(&cl->topo_gen, memory_order_acquire);
                    force_master = 1;
                    prefer_replica_override = 0;
                    continue;
                }
                if (!picked_replica && is_read_cmd &&
                    (rf == VK_READ_FROM_MASTER_PREFERRED || rf == VK_READ_FROM_ANY || rf == VK_READ_FROM_LOWEST_LATENCY) &&
                    !prefer_replica_override) {
                    /* Master unreachable: try replica before failing. */
                    prefer_replica_override = 1;
                    continue;
                }
                if (cluster_refresh_slots(cl, NULL, NULL, 0, seen_gen) == VALKEY_RDMA_FFM_OK) {
                    cluster_sleep_ms(cl, 10 << (attempt < 4 ? attempt : 4));
                    seen_gen = atomic_load_explicit(&cl->topo_gen, memory_order_acquire);
                    node = cluster_retain_node_for_slot_ex(
                        cl, slot, is_read_cmd, force_master, prefer_replica_override,
                        &retry_policy, &picked_replica, &no_replica_err);
                    continue;
                }
            }
            cluster_populate_error_reply(out_reply, g_cluster_tls_error);
            return VALKEY_RDMA_FFM_ERR;
        }

        if (send_asking) {
            const void *ask_argv[1] = {"ASKING"};
            uint32_t ask_lens[1] = {6};
            valkey_rdma_reply_t ask_rep;
            int32_t arc = valkey_rdma_cmd_exec(eng, 1, ask_argv, ask_lens, &ask_rep);
            if (arc != VALKEY_RDMA_FFM_OK) {
                cluster_set_error(cl, "%s", valkey_rdma_engine_last_error(eng));
                if (!valkey_rdma_engine_is_connected(eng)) {
                    cluster_node_replace_eng(node, NULL);
                }
                pthread_mutex_unlock(&node->io_lock);
                cluster_node_release(cl, node);
                node = NULL;
                is_ask_target = 0;
                send_asking = 0;
                if (!cluster_is_interrupted(cl) && attempt < MAX_REDIRECTS &&
                    cluster_refresh_slots(cl, NULL, NULL, 0, seen_gen) == VALKEY_RDMA_FFM_OK) {
                    seen_gen = atomic_load_explicit(&cl->topo_gen, memory_order_acquire);
                    node = cluster_retain_node_for_slot_ex(
                        cl, slot, is_read_cmd, force_master, prefer_replica_override,
                        &retry_policy, &picked_replica, &no_replica_err);
                    continue;
                }
                cluster_populate_error_reply(out_reply, g_cluster_tls_error);
                return arc;
            }
            send_asking = 0;
        }

        int was_in_tx = valkey_rdma_engine_in_transaction(eng) || valkey_rdma_engine_has_watch(eng);
        if (cmd_starts_tx) {
            /* Prevent concurrent topology pruning while MULTI/WATCH is in flight (RT-3). */
            atomic_store_explicit(&node->in_tx_or_watch, 1, memory_order_release);
        }
        valkey_rdma_reply_t rep;
        int measure_rtt = (atomic_load_explicit(&cl->read_from, memory_order_relaxed) == VK_READ_FROM_LOWEST_LATENCY);
        int64_t rtt_t0 = measure_rtt ? cluster_now_us() : 0;
        int32_t rc = valkey_rdma_cmd_exec(eng, argc, argv, argv_lens, &rep);
        if (rc == VALKEY_RDMA_FFM_OK && rep.type != VK_REPLY_ERROR) {
            int64_t prev = atomic_load_explicit(&node->ewma_rtt_us, memory_order_relaxed);
            if (measure_rtt) {
                int64_t sample = cluster_now_us() - rtt_t0;
                if (sample < 1) sample = 1;
                int64_t next = (prev == 0 || prev >= 10000000LL) ? sample : ((prev * 7 + sample) / 8);
                atomic_store_explicit(&node->ewma_rtt_us, next, memory_order_relaxed);
            } else if (prev >= 10000000LL) {
                /* Node recovered from an earlier failure penalty: allow fresh probing. */
                atomic_store_explicit(&node->ewma_rtt_us, 0, memory_order_relaxed);
            }
        }
        int now_in_tx = valkey_rdma_engine_in_transaction(eng) || valkey_rdma_engine_has_watch(eng);
        atomic_store_explicit(&node->in_tx_or_watch, now_in_tx, memory_order_release);
        if (rc != VALKEY_RDMA_FFM_OK) {
            cluster_set_error(cl, "%s", valkey_rdma_engine_last_error(eng));
            int still_connected = valkey_rdma_engine_is_connected(eng);
            if (!still_connected) {
                cluster_node_replace_eng(node, NULL);
                atomic_store_explicit(&node->ewma_rtt_us, 10000000LL, memory_order_relaxed);
            }
            pthread_mutex_unlock(&node->io_lock);
            cluster_node_release(cl, node);
            node = NULL;
            /*
             * If the engine is still connected, the failure occurred locally
             * before any wire transmit (e.g. oversized command rejection).
             * Return immediately without closing the node or retrying.
             */
            if (still_connected) {
                cluster_populate_error_reply(out_reply, g_cluster_tls_error);
                return rc;
            }
            /*
             * Mid-flight drop or timeout: the server may already have applied
             * the command. Honour the configured retry policy and never replay
             * dropped transaction/WATCH state (RT-2, RT-3).
             */
            if (cluster_is_interrupted(cl) || was_in_tx ||
                !cluster_can_retry_after_send(retry_policy, argc, argv, argv_lens)) {
                cluster_populate_error_reply(out_reply, g_cluster_tls_error);
                return rc;
            }
            is_ask_target = 0;
            send_asking = 0;
            int32_t rf = atomic_load_explicit(&cl->read_from, memory_order_acquire);
            if (attempt < MAX_REDIRECTS) {
                if (picked_replica && rf != VK_READ_FROM_REPLICA) {
                    /* Replica dropped mid-read: refresh topology and fall back to master. */
                    (void)cluster_refresh_slots(cl, NULL, NULL, 0, seen_gen);
                    seen_gen = atomic_load_explicit(&cl->topo_gen, memory_order_acquire);
                    force_master = 1;
                    prefer_replica_override = 0;
                    continue;
                }
                if (!picked_replica && is_read_cmd &&
                    (rf == VK_READ_FROM_MASTER_PREFERRED || rf == VK_READ_FROM_ANY || rf == VK_READ_FROM_LOWEST_LATENCY) &&
                    !prefer_replica_override) {
                    prefer_replica_override = 1;
                    continue;
                }
                if (cluster_refresh_slots(cl, NULL, NULL, 0, seen_gen) == VALKEY_RDMA_FFM_OK) {
                    cluster_sleep_ms(cl, 10 << (attempt < 4 ? attempt : 4));
                    seen_gen = atomic_load_explicit(&cl->topo_gen, memory_order_acquire);
                    node = cluster_retain_node_for_slot_ex(
                        cl, slot, is_read_cmd, force_master, prefer_replica_override,
                        &retry_policy, &picked_replica, &no_replica_err);
                    continue;
                }
            }
            cluster_populate_error_reply(out_reply, g_cluster_tls_error);
            return rc;
        }

        /* Check for cluster redirect / transient cluster errors while reply arena is live. */
        int redir_kind = 0;
        uint16_t redir_slot = 0;
        char *redir_host = NULL;
        int32_t redir_port = 0;
        int is_tryagain = 0;
        int is_clusterdown = 0;
        int is_replica_unavail = 0;

        if (rep.type == VK_REPLY_ERROR) {
            const char *emsg = rep.ptr ? (const char *)rep.ptr : "";
            redir_kind = parse_redirect(emsg, rep.str_len, &redir_slot, &redir_host, &redir_port);
            if (redir_kind == 1 || redir_kind == 2) {
                /* CL-2: empty host in MOVED/ASK means the answering node's host. */
                if (redir_host[0] == '\0') {
                    free(redir_host);
                    redir_host = strdup(node->host);
                    if (!redir_host) {
                        pthread_mutex_unlock(&node->io_lock);
                        cluster_node_release(cl, node);
                        cluster_set_error(cl, "cluster: out of memory resolving redirect host");
                        cluster_populate_error_reply(out_reply, g_cluster_tls_error);
                        return VALKEY_RDMA_FFM_ERR;
                    }
                }
            } else if (rep.str_len >= 8 && memcmp(emsg, "TRYAGAIN", 8) == 0) {
                is_tryagain = 1;
            } else if (rep.str_len >= 11 && memcmp(emsg, "CLUSTERDOWN", 11) == 0) {
                is_clusterdown = 1;
            } else if (picked_replica &&
                       ((rep.str_len >= 7 && memcmp(emsg, "LOADING", 7) == 0) ||
                        (rep.str_len >= 10 && memcmp(emsg, "MASTERDOWN", 10) == 0))) {
                is_replica_unavail = 1;
            }
        }

        if (redir_kind == 0 &&
            !(attempt < MAX_REDIRECTS && !cluster_is_interrupted(cl) &&
              (is_tryagain || is_clusterdown || is_replica_unavail))) {
            /* CL-1 (D1): deep-copy reply into caller-owned heap block BEFORE releasing node->io_lock. */
            int clone_rc = 0;
            if (out_reply) {
                clone_rc = cluster_reply_clone(&rep, out_reply);
            }
            pthread_mutex_unlock(&node->io_lock);
            cluster_node_release(cl, node);
            if (clone_rc != 0) {
                cluster_set_error(cl, "cluster: out of memory cloning reply");
                cluster_populate_error_reply(out_reply, g_cluster_tls_error);
                return VALKEY_RDMA_FFM_ERR;
            }
            return VALKEY_RDMA_FFM_OK;
        }

        /* Release node->io_lock BEFORE sleeping, connecting to redirect target, or refreshing topology. */
        pthread_mutex_unlock(&node->io_lock);

        if (is_replica_unavail) {
            atomic_store_explicit(&node->ewma_rtt_us, 10000000LL, memory_order_relaxed);
            cluster_node_release(cl, node);
            node = NULL;
            if (atomic_load_explicit(&cl->read_from, memory_order_acquire) != VK_READ_FROM_REPLICA) {
                force_master = 1;
                prefer_replica_override = 0;
            }
            continue;
        }

        if (redir_kind == 1 || redir_kind == 2) {
            cluster_node_release(cl, node);
            node = NULL;

            int32_t port_off = cl->tls.enabled ? 0 : cl->rdma_port_offset;
            int64_t mapped_port64 = (int64_t)redir_port + (int64_t)port_off;
            int32_t mapped_port = (mapped_port64 > 0 && mapped_port64 <= 65535)
                                      ? (int32_t)mapped_port64
                                      : redir_port;

            cluster_node_t *target = cluster_find_or_add_node_retained(
                cl, redir_host, mapped_port, redir_kind == 1, redir_slot);
            int target_ok = 0;
            if (target) {
                pthread_mutex_lock(&target->io_lock);
                target_ok = (cluster_node_ensure_connected_locked(cl, target) != NULL);
                pthread_mutex_unlock(&target->io_lock);
            }
            if (!target_ok) {
                /*
                 * CL-3: if the redirect target is unreachable, refresh the
                 * cluster topology and retry instead of failing immediately.
                 */
                cluster_node_release(cl, target);
                free(redir_host);
                is_ask_target = 0;
                send_asking = 0;
                if (!cluster_is_interrupted(cl) && attempt < MAX_REDIRECTS &&
                    cluster_refresh_slots(cl, NULL, NULL, 0, seen_gen) == VALKEY_RDMA_FFM_OK) {
                    cluster_sleep_ms(cl, 10 << (attempt < 4 ? attempt : 4));
                    seen_gen = atomic_load_explicit(&cl->topo_gen, memory_order_acquire);
                    node = cluster_retain_node_for_slot_ex(
                        cl, slot, is_read_cmd, force_master, prefer_replica_override,
                        &retry_policy, &picked_replica, &no_replica_err);
                    continue;
                }
                cluster_populate_error_reply(out_reply, g_cluster_tls_error);
                return VALKEY_RDMA_FFM_ERR;
            }

            if (redir_kind == 1) {
                /*
                 * MOVED: refresh the full slot table from the MOVED target first
                 * so failover/gossip lag does not revert newly learned mappings
                 * (CL-3). Pin the MOVED target across refresh to reuse its engine.
                 */
                is_ask_target = 0;
                send_asking = 0;
                (void)cluster_refresh_slots(cl, target, redir_host, mapped_port, seen_gen);
                cluster_node_release(cl, target);
                seen_gen = atomic_load_explicit(&cl->topo_gen, memory_order_acquire);
                node = cluster_find_or_add_node_retained(cl, redir_host, mapped_port, 1, redir_slot);
                free(redir_host);
                if (!node) {
                    cluster_populate_error_reply(out_reply, g_cluster_tls_error);
                    return VALKEY_RDMA_FFM_ERR;
                }
            } else {
                /* ASK: one-shot redirect prefixed with ASKING. */
                free(redir_host);
                send_asking = 1;
                is_ask_target = 1;
                node = target;
            }
            continue;
        }

        /* TRYAGAIN / CLUSTERDOWN backoff outside all locks (PF-4). */
        cluster_sleep_ms(cl, 15 << (attempt < 4 ? attempt : 4));
        if (is_clusterdown) {
            cluster_node_release(cl, node);
            node = NULL;
            is_ask_target = 0;
            send_asking = 0;
            (void)cluster_refresh_slots(cl, NULL, NULL, 0, seen_gen);
            seen_gen = atomic_load_explicit(&cl->topo_gen, memory_order_acquire);
            node = cluster_retain_node_for_slot_ex(
                cl, slot, is_read_cmd, force_master, prefer_replica_override,
                &retry_policy, &picked_replica, &no_replica_err);
        } else if (is_ask_target) {
            /* CL-3: re-send ASKING when an ASK target answers TRYAGAIN. */
            send_asking = 1;
        }
    }

    cluster_node_release(cl, node);
    cluster_set_error(cl, "cluster: exceeded max redirects (%d)", MAX_REDIRECTS);
    cluster_populate_error_reply(out_reply, g_cluster_tls_error);
    return VALKEY_RDMA_FFM_ERR;
}

int32_t valkey_rdma_cluster_get(valkey_rdma_cluster_t *cl,
                                const void *key,
                                uint32_t key_len,
                                const void **out_ptr,
                                uint32_t *out_len) {
    if (out_ptr) *out_ptr = NULL;
    if (out_len) *out_len = 0;
    const void *argv[2] = {"GET", key};
    uint32_t lens[2] = {3, key_len};
    valkey_rdma_reply_t rep;
    int32_t rc = valkey_rdma_cluster_exec(cl, key, key_len, 2, argv, lens, &rep);
    if (rc != VALKEY_RDMA_FFM_OK) {
        valkey_rdma_reply_free(&rep);
        return rc;
    }
    if (rep.type == VK_REPLY_NIL) {
        valkey_rdma_reply_free(&rep);
        return 0;
    }
    if (rep.type == VK_REPLY_ERROR) {
        cluster_set_tls_error("%.*s", (int)rep.str_len, rep.ptr ? (const char *)rep.ptr : "");
        valkey_rdma_reply_free(&rep);
        return VALKEY_RDMA_FFM_SERVER_ERR;
    }
    if (rep.type != VK_REPLY_STRING) {
        cluster_set_tls_error("cluster GET: unexpected reply type %d", rep.type);
        valkey_rdma_reply_free(&rep);
        return VALKEY_RDMA_FFM_ERR;
    }
    if (out_ptr) {
        *out_ptr = rep.ptr; /* Transfer ownership to caller (free via valkey_rdma_buffer_free). */
    } else {
        valkey_rdma_reply_free(&rep);
    }
    if (out_len) *out_len = rep.str_len;
    return 1;
}

int32_t valkey_rdma_cluster_set(valkey_rdma_cluster_t *cl,
                                const void *key,
                                uint32_t key_len,
                                const void *val,
                                uint32_t val_len,
                                int64_t px_ms,
                                int32_t set_flags) {
    if (px_ms < 0) {
        cluster_set_tls_error("cluster SET: invalid negative expiry (px_ms=%lld)", (long long)px_ms);
        return VALKEY_RDMA_FFM_ERR;
    }
    const void *argv[6];
    uint32_t lens[6];
    int32_t argc = 3;
    argv[0] = "SET"; lens[0] = 3;
    argv[1] = key;   lens[1] = key_len;
    argv[2] = val;   lens[2] = val_len;
    char px_buf[32];
    if (px_ms > 0) {
        int n = snprintf(px_buf, sizeof(px_buf), "%lld", (long long)px_ms);
        argv[argc] = "PX";   lens[argc] = 2; argc++;
        argv[argc] = px_buf; lens[argc] = (uint32_t)n; argc++;
    }
    if (set_flags == VK_SET_FLAG_NX) {
        argv[argc] = "NX"; lens[argc] = 2; argc++;
    } else if (set_flags == VK_SET_FLAG_XX) {
        argv[argc] = "XX"; lens[argc] = 2; argc++;
    }
    valkey_rdma_reply_t rep;
    int32_t rc = valkey_rdma_cluster_exec(cl, key, key_len, argc, argv, lens, &rep);
    if (rc != VALKEY_RDMA_FFM_OK) {
        valkey_rdma_reply_free(&rep);
        return rc;
    }
    if (rep.type == VK_REPLY_NIL) {
        valkey_rdma_reply_free(&rep);
        return 0;
    }
    if (rep.type == VK_REPLY_ERROR) {
        cluster_set_tls_error("%.*s", (int)rep.str_len, rep.ptr ? (const char *)rep.ptr : "");
        valkey_rdma_reply_free(&rep);
        return VALKEY_RDMA_FFM_SERVER_ERR;
    }
    valkey_rdma_reply_free(&rep);
    return 1;
}

int32_t valkey_rdma_cluster_del(valkey_rdma_cluster_t *cl, const void *key, uint32_t key_len) {
    const void *argv[2] = {"DEL", key};
    uint32_t lens[2] = {3, key_len};
    valkey_rdma_reply_t rep;
    int32_t rc = valkey_rdma_cluster_exec(cl, key, key_len, 2, argv, lens, &rep);
    if (rc != VALKEY_RDMA_FFM_OK) {
        valkey_rdma_reply_free(&rep);
        return rc;
    }
    if (rep.type == VK_REPLY_ERROR) {
        cluster_set_tls_error("%.*s", (int)rep.str_len, rep.ptr ? (const char *)rep.ptr : "");
        valkey_rdma_reply_free(&rep);
        return VALKEY_RDMA_FFM_SERVER_ERR;
    }
    int32_t res = (int32_t)rep.integer;
    valkey_rdma_reply_free(&rep);
    return res;
}

int32_t valkey_rdma_cluster_incrby(valkey_rdma_cluster_t *cl,
                                   const void *key,
                                   uint32_t key_len,
                                   int64_t delta,
                                   int64_t *out_val) {
    char dbuf[32];
    int n = snprintf(dbuf, sizeof(dbuf), "%lld", (long long)delta);
    const void *argv[3] = {"INCRBY", key, dbuf};
    uint32_t lens[3] = {6, key_len, (uint32_t)n};
    valkey_rdma_reply_t rep;
    int32_t rc = valkey_rdma_cluster_exec(cl, key, key_len, 3, argv, lens, &rep);
    if (rc != VALKEY_RDMA_FFM_OK) {
        valkey_rdma_reply_free(&rep);
        return rc;
    }
    if (rep.type == VK_REPLY_ERROR) {
        cluster_set_tls_error("%.*s", (int)rep.str_len, rep.ptr ? (const char *)rep.ptr : "");
        valkey_rdma_reply_free(&rep);
        return VALKEY_RDMA_FFM_SERVER_ERR;
    }
    if (out_val) *out_val = rep.integer;
    valkey_rdma_reply_free(&rep);
    return VALKEY_RDMA_FFM_OK;
}
