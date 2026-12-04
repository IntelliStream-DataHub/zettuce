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
 * MEMORY OWNERSHIP & CONCURRENCY (CL-1 / D1)
 * ------------------------------------------
 * Every public cluster call serializes access to internal node engines under
 * `cl->lock`. Because a node engine's reply arena is overwritten on the next
 * call to that engine, `valkey_rdma_cluster_exec()` deep-copies the entire
 * reply tree into a single caller-owned `malloc()` block BEFORE unlocking.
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
 * CRC-16/XMODEM (polynomial 0x1021, init 0x0000), lazily initialized once
 *-------------------------------------------------------------------------
 */

static uint16_t g_crc16_table[256];
static pthread_once_t g_crc16_once = PTHREAD_ONCE_INIT;

static void init_crc16_table(void) {
    for (uint32_t i = 0; i < 256; i++) {
        uint16_t crc = (uint16_t)(i << 8);
        for (int b = 0; b < 8; b++) {
            if (crc & 0x8000U) {
                crc = (uint16_t)((crc << 1) ^ 0x1021U);
            } else {
                crc = (uint16_t)(crc << 1);
            }
        }
        g_crc16_table[i] = crc;
    }
}

static uint16_t crc16_xmodem(const uint8_t *buf, uint32_t len) {
    pthread_once(&g_crc16_once, init_crc16_table);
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

typedef struct cluster_node {
    char *host;
    int32_t port;
    valkey_rdma_engine_t *eng;
} cluster_node_t;

typedef struct cluster_seed {
    char *host;
    int32_t port;
} cluster_seed_t;

struct valkey_rdma_cluster {
    pthread_mutex_t lock;
    pthread_mutex_t int_mu;
    _Atomic int interrupted;
    cluster_node_t nodes[MAX_CLUSTER_NODES];
    int32_t node_count;
    cluster_seed_t *seeds;
    int32_t seed_count;
    uint16_t slot_to_node[VALKEY_CLUSTER_SLOTS];

    uint32_t rx_buf_size;
    int32_t connect_timeout_ms;
    int32_t io_timeout_ms;
    int32_t busy_poll;
    int32_t spin_us;
    int32_t transport;
    int32_t rdma_port_offset;
    char *auth_user;
    size_t auth_user_len;
    char *auth_pass;
    size_t auth_pass_len;
    int32_t has_auth;
    int32_t retry_policy;

    char last_error[256];
};

static inline int cluster_is_interrupted(const valkey_rdma_cluster_t *cl) {
    return cl && atomic_load_explicit(&cl->interrupted, memory_order_acquire) != 0;
}

static void cluster_replace_node_eng(valkey_rdma_cluster_t *cl, int32_t idx, valkey_rdma_engine_t *new_eng) {
    pthread_mutex_lock(&cl->int_mu);
    valkey_rdma_engine_t *old = cl->nodes[idx].eng;
    cl->nodes[idx].eng = new_eng;
    pthread_mutex_unlock(&cl->int_mu);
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
        snprintf(cl->last_error, sizeof(cl->last_error), "%s", g_cluster_tls_error);
    }
}

static valkey_rdma_engine_t *cluster_open_node_eng(valkey_rdma_cluster_t *cl, const char *host, int32_t port) {
    char err[256] = {0};
    valkey_rdma_engine_t *eng = valkey_rdma_engine_connect_ex(
        host, port, NULL, cl->rx_buf_size, cl->connect_timeout_ms,
        cl->io_timeout_ms, cl->busy_poll, cl->spin_us,
        cl->transport, port, err, sizeof(err));
    if (!eng) {
        cluster_set_error(cl, "cluster connect %s:%d failed: %s", host, port, err);
        return NULL;
    }
    if (cl->has_auth && cl->auth_pass && cl->auth_pass_len > 0) {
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

static int32_t find_or_add_node(valkey_rdma_cluster_t *cl, const char *host, int32_t port, int connect_now) {
    for (int32_t i = 0; i < cl->node_count; i++) {
        if (cl->nodes[i].port == port && strcmp(cl->nodes[i].host, host) == 0) {
            if (connect_now && (!cl->nodes[i].eng || !valkey_rdma_engine_is_connected(cl->nodes[i].eng))) {
                cluster_replace_node_eng(cl, i, NULL);
                if (cluster_is_interrupted(cl)) {
                    cluster_set_error(cl, "cluster interrupted");
                    return -1;
                }
                valkey_rdma_engine_t *opened = cluster_open_node_eng(cl, host, port);
                if (!opened) {
                    return -1;
                }
                if (cluster_is_interrupted(cl)) {
                    valkey_rdma_engine_close(opened);
                    cluster_set_error(cl, "cluster interrupted");
                    return -1;
                }
                cluster_replace_node_eng(cl, i, opened);
                if (cluster_is_interrupted(cl)) {
                    cluster_replace_node_eng(cl, i, NULL);
                    cluster_set_error(cl, "cluster interrupted");
                    return -1;
                }
            }
            return i;
        }
    }

    if (cl->node_count >= MAX_CLUSTER_NODES) {
        cluster_set_error(cl, "cluster node limit reached (%d)", MAX_CLUSTER_NODES);
        return -1;
    }

    int32_t idx = cl->node_count;
    char *hcopy = strdup(host);
    if (!hcopy) {
        cluster_set_error(cl, "cluster: out of memory duplicating node host");
        return -1;
    }
    valkey_rdma_engine_t *opened = NULL;
    if (connect_now) {
        if (cluster_is_interrupted(cl)) {
            free(hcopy);
            cluster_set_error(cl, "cluster interrupted");
            return -1;
        }
        opened = cluster_open_node_eng(cl, host, port);
        if (!opened) {
            free(hcopy);
            return -1;
        }
    }

    pthread_mutex_lock(&cl->int_mu);
    if (connect_now && cluster_is_interrupted(cl)) {
        pthread_mutex_unlock(&cl->int_mu);
        valkey_rdma_engine_close(opened);
        free(hcopy);
        cluster_set_error(cl, "cluster interrupted");
        return -1;
    }
    cl->nodes[idx].host = hcopy;
    cl->nodes[idx].port = port;
    cl->nodes[idx].eng = opened;
    cl->node_count++;
    pthread_mutex_unlock(&cl->int_mu);
    return idx;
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
} parsed_master_t;

typedef struct parsed_slot_range {
    int32_t start_slot;
    int32_t end_slot;
    uint16_t master_idx;
} parsed_slot_range_t;

static int32_t parsed_master_find_or_add(parsed_master_t *masters,
                                         int32_t *count,
                                         const char *host,
                                         int32_t port) {
    for (int32_t i = 0; i < *count; i++) {
        if (masters[i].port == port && strcmp(masters[i].host, host) == 0) {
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
    return idx;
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

/*
 * cluster_try_refresh_on_engine
 *      Execute `CLUSTER SLOTS` on `eng` (at `answering_host:answering_port`),
 *      parse and apply the updated topology, and prune departed nodes.
 *      When `is_seed_eng != 0`, `eng` is a temporary connection opened to a
 *      saved seed; `*seed_adopted_out` is set to 1 if `eng` was moved into
 *      `cl->nodes[]` (so caller must not close it).
 *      Returns VALKEY_RDMA_FFM_OK on success, VALKEY_RDMA_FFM_ERR to try next node.
 */
static int32_t cluster_try_refresh_on_engine(valkey_rdma_cluster_t *cl,
                                             valkey_rdma_engine_t *eng,
                                             const char *answering_host,
                                             int32_t answering_port,
                                             int32_t answering_idx,
                                             int is_seed_eng,
                                             const char *pin_host,
                                             int32_t pin_port,
                                             int *seed_adopted_out) {
    if (seed_adopted_out) *seed_adopted_out = 0;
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
            int32_t target_idx = answering_idx;
            if (is_seed_eng) {
                /* Adopt the standalone seed engine as node 0 if all old nodes died. */
                target_idx = find_or_add_node(cl, answering_host, answering_port, 0);
                if (target_idx < 0) {
                    return VALKEY_RDMA_FFM_ERR;
                }
                cluster_replace_node_eng(cl, target_idx, eng);
                if (seed_adopted_out) *seed_adopted_out = 1;
            }
            for (int s = 0; s < VALKEY_CLUSTER_SLOTS; s++) {
                cl->slot_to_node[s] = (uint16_t)target_idx;
            }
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

    /*
     * Extract all masters and slot ranges out of `eng`'s reply arena
     * BEFORE mutating `cl->nodes[]` or closing removed node engines.
     */
    parsed_master_t masters[MAX_CLUSTER_NODES];
    int32_t master_count = 0;
    uint32_t num_entries = rep.str_len;
    parsed_slot_range_t *ranges_out = (parsed_slot_range_t *)malloc((size_t)num_entries * sizeof(*ranges_out));
    if (!ranges_out) {
        cluster_set_error(cl, "cluster: out of memory parsing CLUSTER SLOTS");
        return VALKEY_RDMA_FFM_ERR;
    }
    uint32_t parsed_range_count = 0;

    const valkey_rdma_reply_t *ranges = (const valkey_rdma_reply_t *)rep.ptr;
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
        int64_t mapped_port64 = raw_port64 + (int64_t)cl->rdma_port_offset;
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

        int32_t midx = parsed_master_find_or_add(masters, &master_count, mhost, mport);
        free(mhost);
        if (midx < 0) continue;

        ranges_out[parsed_range_count].start_slot = (int32_t)start_slot;
        ranges_out[parsed_range_count].end_slot = (int32_t)end_slot;
        ranges_out[parsed_range_count].master_idx = (uint16_t)midx;
        parsed_range_count++;
    }

    if (parsed_range_count == 0 || master_count == 0) {
        for (int32_t m = 0; m < master_count; m++) {
            free(masters[m].host);
        }
        free(ranges_out);
        cluster_set_error(cl, "cluster: CLUSTER SLOTS on %s:%d had no valid slot ranges",
                          answering_host, answering_port);
        return VALKEY_RDMA_FFM_ERR;
    }

    if (pin_host && pin_host[0] != '\0' && pin_port > 0 && pin_port <= 65535) {
        (void)parsed_master_find_or_add(masters, &master_count, pin_host, pin_port);
    }

    /*
     * Never silently close a node engine that has an open MULTI transaction or
     * active WATCH state during topology pruning (RT-3 / D2); keep it in
     * `cl->nodes[]` until the transaction/WATCH ends so a subsequent refresh
     * can prune it cleanly.
     */
    for (int32_t o = 0; o < cl->node_count; o++) {
        if (cl->nodes[o].host != NULL && cl->nodes[o].eng != NULL &&
            (valkey_rdma_engine_in_transaction(cl->nodes[o].eng) ||
             valkey_rdma_engine_has_watch(cl->nodes[o].eng))) {
            (void)parsed_master_find_or_add(masters, &master_count, cl->nodes[o].host, cl->nodes[o].port);
        }
    }

    /*
     * Rebuild `cl->nodes[]` keeping live engines for surviving masters
     * and closing/freeing nodes that left the cluster (CL-3).
     */
    cluster_node_t new_nodes[MAX_CLUSTER_NODES];
    memset(new_nodes, 0, sizeof(new_nodes));
    int32_t old_to_new[MAX_CLUSTER_NODES];
    uint8_t old_kept[MAX_CLUSTER_NODES];
    memset(old_kept, 0, sizeof(old_kept));
    for (int32_t o = 0; o < cl->node_count; o++) {
        old_to_new[o] = -1;
    }

    for (int32_t m = 0; m < master_count; m++) {
        int found_old = -1;
        for (int32_t o = 0; o < cl->node_count; o++) {
            if (!old_kept[o] && cl->nodes[o].host != NULL &&
                cl->nodes[o].port == masters[m].port &&
                strcmp(cl->nodes[o].host, masters[m].host) == 0) {
                found_old = o;
                break;
            }
        }
        if (found_old >= 0) {
            new_nodes[m] = cl->nodes[found_old];
            old_kept[found_old] = 1;
            old_to_new[found_old] = m;
            free(masters[m].host);
            masters[m].host = NULL;
        } else {
            new_nodes[m].host = masters[m].host; /* transfer ownership */
            new_nodes[m].port = masters[m].port;
            new_nodes[m].eng = NULL;
            masters[m].host = NULL;
        }
        if (is_seed_eng && seed_adopted_out && !*seed_adopted_out &&
            new_nodes[m].eng == NULL &&
            new_nodes[m].port == answering_port &&
            strcmp(new_nodes[m].host, answering_host) == 0) {
            new_nodes[m].eng = eng;
            *seed_adopted_out = 1;
        }
    }

    /* Swap `cl->nodes[]` under `int_mu` so concurrent interrupt() never races or sees a freed engine. */
    cluster_node_t removed_nodes[MAX_CLUSTER_NODES];
    int32_t removed_count = 0;
    pthread_mutex_lock(&cl->int_mu);
    for (int32_t o = 0; o < cl->node_count; o++) {
        if (!old_kept[o] && (cl->nodes[o].eng || cl->nodes[o].host)) {
            removed_nodes[removed_count++] = cl->nodes[o];
        }
    }
    int32_t old_node_count = cl->node_count;
    memcpy(cl->nodes, new_nodes, sizeof(new_nodes));
    cl->node_count = master_count;
    pthread_mutex_unlock(&cl->int_mu);

    /* Close and free any nodes that are no longer part of the cluster. */
    for (int32_t o = 0; o < removed_count; o++) {
        if (removed_nodes[o].eng) {
            valkey_rdma_engine_close(removed_nodes[o].eng);
        }
        free(removed_nodes[o].host);
    }

    /* Remap any uncovered slots safely to surviving indices (or node 0). */
    for (int s = 0; s < VALKEY_CLUSTER_SLOTS; s++) {
        uint16_t prev = cl->slot_to_node[s];
        if (prev < (uint16_t)old_node_count && old_to_new[prev] >= 0) {
            cl->slot_to_node[s] = (uint16_t)old_to_new[prev];
        } else {
            cl->slot_to_node[s] = 0;
        }
    }

    for (uint32_t r = 0; r < parsed_range_count; r++) {
        for (int32_t s = ranges_out[r].start_slot; s <= ranges_out[r].end_slot; s++) {
            cl->slot_to_node[s] = ranges_out[r].master_idx;
        }
    }

    free(ranges_out);
    return VALKEY_RDMA_FFM_OK;
}

/*
 * cluster_refresh_slots_locked
 *      Query `CLUSTER SLOTS`, update the 16384-slot map, and prune nodes that
 *      have left the cluster (CL-2, CL-3).
 *
 *      - Pass 0: try `preferred_idx` first (e.g. a MOVED redirect target), then
 *        any other already-connected node not currently inside MULTI.
 *      - Pass 1: reconnect disconnected nodes in `cl->nodes[]`.
 *      - Pass 2: fall back to the persistent configured seed list `cl->seeds[]`
 *        so failover succeeds even when every previously known master died or
 *        was pruned.
 */
static int32_t cluster_refresh_slots_locked(valkey_rdma_cluster_t *cl,
                                            int32_t preferred_idx,
                                            const char *pin_host,
                                            int32_t pin_port) {
    if (!cl || (cl->node_count <= 0 && cl->seed_count <= 0)) return VALKEY_RDMA_FFM_ERR;

    /* Pass 0: already-connected non-transaction nodes (preferred_idx first). */
    if (preferred_idx >= 0 && preferred_idx < cl->node_count) {
        valkey_rdma_engine_t *eng = cl->nodes[preferred_idx].eng;
        if (eng && valkey_rdma_engine_is_connected(eng) && !valkey_rdma_engine_in_transaction(eng)) {
            if (cluster_try_refresh_on_engine(cl, eng, cl->nodes[preferred_idx].host,
                                              cl->nodes[preferred_idx].port, preferred_idx, 0,
                                              pin_host, pin_port, NULL) == VALKEY_RDMA_FFM_OK) {
                return VALKEY_RDMA_FFM_OK;
            }
        }
    }
    for (int32_t i = 0; i < cl->node_count; i++) {
        if (i == preferred_idx) continue;
        valkey_rdma_engine_t *eng = cl->nodes[i].eng;
        if (!eng || !valkey_rdma_engine_is_connected(eng) || valkey_rdma_engine_in_transaction(eng)) {
            continue;
        }
        if (cluster_try_refresh_on_engine(cl, eng, cl->nodes[i].host, cl->nodes[i].port, i, 0,
                                          pin_host, pin_port, NULL) == VALKEY_RDMA_FFM_OK) {
            return VALKEY_RDMA_FFM_OK;
        }
    }

    /* Pass 1: try reconnecting any disconnected node in `cl->nodes[]`. */
    for (int32_t i = 0; i < cl->node_count; i++) {
        if (cluster_is_interrupted(cl)) {
            cluster_set_error(cl, "cluster interrupted");
            return VALKEY_RDMA_FFM_ERR;
        }
        valkey_rdma_engine_t *eng = cl->nodes[i].eng;
        if (eng && valkey_rdma_engine_is_connected(eng)) continue;
        cluster_replace_node_eng(cl, i, NULL);
        eng = cluster_open_node_eng(cl, cl->nodes[i].host, cl->nodes[i].port);
        if (!eng) continue;
        cluster_replace_node_eng(cl, i, eng);
        if (cluster_try_refresh_on_engine(cl, eng, cl->nodes[i].host, cl->nodes[i].port, i, 0,
                                          pin_host, pin_port, NULL) == VALKEY_RDMA_FFM_OK) {
            return VALKEY_RDMA_FFM_OK;
        }
    }

    /* Pass 2: fall back to persistent configured seed endpoints (never pruned). */
    for (int32_t s = 0; s < cl->seed_count; s++) {
        if (cluster_is_interrupted(cl)) {
            cluster_set_error(cl, "cluster interrupted");
            return VALKEY_RDMA_FFM_ERR;
        }
        const char *shost = cl->seeds[s].host;
        int32_t sport = cl->seeds[s].port;
        int already_in_nodes = 0;
        for (int32_t i = 0; i < cl->node_count; i++) {
            if (cl->nodes[i].port == sport && strcmp(cl->nodes[i].host, shost) == 0) {
                already_in_nodes = 1;
                break;
            }
        }
        if (already_in_nodes) continue;

        valkey_rdma_engine_t *eng = cluster_open_node_eng(cl, shost, sport);
        if (!eng) continue;
        int adopted = 0;
        int32_t rc = cluster_try_refresh_on_engine(cl, eng, shost, sport, -1, 1,
                                                   pin_host, pin_port, &adopted);
        if (!adopted) {
            valkey_rdma_engine_close(eng);
        }
        if (rc == VALKEY_RDMA_FFM_OK) {
            return VALKEY_RDMA_FFM_OK;
        }
    }

    if (g_cluster_tls_error[0] == '\0') {
        cluster_set_error(cl, "cluster: no node available for CLUSTER SLOTS refresh");
    }
    return VALKEY_RDMA_FFM_ERR;
}

int32_t valkey_rdma_cluster_refresh_slots(valkey_rdma_cluster_t *cl) {
    cluster_clear_tls_error();
    if (!cl) {
        cluster_set_error(NULL, "null cluster");
        return VALKEY_RDMA_FFM_ERR;
    }
    pthread_mutex_lock(&cl->lock);
    int32_t rc = cluster_refresh_slots_locked(cl, -1, NULL, 0);
    pthread_mutex_unlock(&cl->lock);
    return rc;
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

    pthread_mutex_init(&cl->lock, NULL);
    pthread_mutex_init(&cl->int_mu, NULL);
    atomic_init(&cl->interrupted, 0);
    cl->rx_buf_size = rx_buf_size;
    cl->connect_timeout_ms = connect_timeout_ms;
    cl->io_timeout_ms = io_timeout_ms;
    cl->busy_poll = busy_poll;
    cl->spin_us = spin_us;
    cl->transport = transport;
    cl->rdma_port_offset = rdma_port_offset;
    cl->retry_policy = VK_RETRY_SAFE_ONLY;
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
        /* Register seed node; connect immediately if we don't have one yet. */
        int32_t idx = find_or_add_node(cl, tok, sport, !connected_any);
        if (idx >= 0 && cl->nodes[idx].eng != NULL) {
            if (!connected_any) {
                first_connected_idx = idx;
            }
            connected_any = 1;
        } else if (idx < 0) {
            /* Keep unreachable seed in node table for initial bootstrap; cl->seeds preserves it permanently. */
            (void)find_or_add_node(cl, tok, sport, 0);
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
    (void)cluster_refresh_slots_locked(cl, first_connected_idx, NULL, 0);
    return cl;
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
    pthread_mutex_lock(&cl->int_mu);
    for (int32_t i = 0; i < cl->node_count; i++) {
        if (cl->nodes[i].eng) {
            valkey_rdma_engine_interrupt(cl->nodes[i].eng);
        }
    }
    pthread_mutex_unlock(&cl->int_mu);
}

void valkey_rdma_cluster_close(valkey_rdma_cluster_t *cl) {
    if (!cl) return;
    pthread_mutex_lock(&cl->lock);
    for (int32_t i = 0; i < cl->node_count; i++) {
        cluster_replace_node_eng(cl, i, NULL);
        free(cl->nodes[i].host);
        cl->nodes[i].host = NULL;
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
    pthread_mutex_unlock(&cl->lock);
    pthread_mutex_destroy(&cl->int_mu);
    pthread_mutex_destroy(&cl->lock);
    free(cl);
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
    return cl ? cl->last_error : "null cluster";
}

static valkey_rdma_engine_t *ensure_node_connected(valkey_rdma_cluster_t *cl, int32_t node_idx) {
    if (cluster_is_interrupted(cl)) {
        cluster_set_error(cl, "cluster interrupted");
        return NULL;
    }
    if (node_idx < 0 || node_idx >= cl->node_count) {
        node_idx = 0;
    }
    cluster_node_t *node = &cl->nodes[node_idx];
    if (!node->eng || !valkey_rdma_engine_is_connected(node->eng)) {
        cluster_replace_node_eng(cl, node_idx, NULL);
        valkey_rdma_engine_t *opened = cluster_open_node_eng(cl, node->host, node->port);
        if (!opened) {
            return NULL;
        }
        cluster_replace_node_eng(cl, node_idx, opened);
        if (cluster_is_interrupted(cl)) {
            cluster_replace_node_eng(cl, node_idx, NULL);
            cluster_set_error(cl, "cluster interrupted");
            return NULL;
        }
    }
    return node->eng;
}

/*
 * is_cluster_cmd_idempotent
 *      Return 1 only for read-only / idempotent commands safe to replay after
 *      a mid-flight transport drop or timeout under VK_RETRY_SAFE_ONLY.
 */
static int is_cluster_cmd_idempotent(int32_t argc, const void *const *argv, const uint32_t *argv_lens) {
    if (argc <= 0 || !argv || !argv[0] || !argv_lens) {
        return 0;
    }
    const char *c = (const char *)argv[0];
    uint32_t n = argv_lens[0];
    static const char *const safe_cmds[] = {
        "PING", "ECHO", "GET", "MGET", "STRLEN", "EXISTS", "TTL", "PTTL",
        "TYPE", "HGET", "HMGET", "HGETALL", "HEXISTS", "HLEN", "HKEYS", "HVALS",
        "LLEN", "LRANGE", "LINDEX", "SCARD", "SMEMBERS", "SISMEMBER",
        "ZCARD", "ZSCORE", "ZRANGE", "ZRANK", "ZCOUNT", "GETRANGE", "BITCOUNT", "GETBIT"
    };
    for (size_t i = 0; i < sizeof(safe_cmds) / sizeof(safe_cmds[0]); i++) {
        size_t slen = strlen(safe_cmds[i]);
        if (n == slen && strncasecmp(c, safe_cmds[i], slen) == 0) {
            return 1;
        }
    }
    return 0;
}

/*
 * cluster_can_retry_after_send
 *      Decide whether a command that failed mid-flight (after wire transmit)
 *      may be replayed according to `cl->retry_policy`.
 */
static int cluster_can_retry_after_send(const valkey_rdma_cluster_t *cl,
                                        int32_t argc,
                                        const void *const *argv,
                                        const uint32_t *argv_lens) {
    if (cl->retry_policy == VK_RETRY_NONE) {
        return 0;
    }
    if (cl->retry_policy == VK_RETRY_ALWAYS) {
        return 1;
    }
    return is_cluster_cmd_idempotent(argc, argv, argv_lens);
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

    pthread_mutex_lock(&cl->lock);
    uint16_t slot = (routing_key && routing_key_len > 0)
                        ? valkey_rdma_key_slot(routing_key, routing_key_len)
                        : 0;
    int32_t node_idx = cl->slot_to_node[slot];
    int send_asking = 0;
    int is_ask_target = 0;

    for (int attempt = 0; attempt <= MAX_REDIRECTS; attempt++) {
        if (cluster_is_interrupted(cl)) {
            cluster_set_error(cl, "cluster interrupted");
            cluster_populate_error_reply(out_reply, g_cluster_tls_error);
            pthread_mutex_unlock(&cl->lock);
            return VALKEY_RDMA_FFM_EOF;
        }
        if (node_idx < 0 || node_idx >= cl->node_count) {
            node_idx = 0;
        }
        valkey_rdma_engine_t *eng = ensure_node_connected(cl, node_idx);
        if (!eng) {
            /* Nothing was sent to the server: refreshing slots and retrying is always safe. */
            is_ask_target = 0;
            send_asking = 0;
            if (!cluster_is_interrupted(cl) && attempt < MAX_REDIRECTS &&
                cluster_refresh_slots_locked(cl, -1, NULL, 0) == VALKEY_RDMA_FFM_OK) {
                node_idx = cl->slot_to_node[slot];
                cluster_sleep_ms(cl, 10 << (attempt < 4 ? attempt : 4));
                continue;
            }
            cluster_populate_error_reply(out_reply, g_cluster_tls_error);
            pthread_mutex_unlock(&cl->lock);
            return VALKEY_RDMA_FFM_ERR;
        }

        if (send_asking) {
            const void *ask_argv[1] = {"ASKING"};
            uint32_t ask_lens[1] = {6};
            valkey_rdma_reply_t ask_rep;
            int32_t arc = valkey_rdma_cmd_exec(eng, 1, ask_argv, ask_lens, &ask_rep);
            if (arc != VALKEY_RDMA_FFM_OK) {
                cluster_set_error(cl, "%s", valkey_rdma_engine_last_error(eng));
                is_ask_target = 0;
                send_asking = 0;
                if (attempt < MAX_REDIRECTS && cluster_refresh_slots_locked(cl, -1, NULL, 0) == VALKEY_RDMA_FFM_OK) {
                    node_idx = cl->slot_to_node[slot];
                    continue;
                }
                cluster_populate_error_reply(out_reply, g_cluster_tls_error);
                pthread_mutex_unlock(&cl->lock);
                return arc;
            }
            send_asking = 0;
        }

        int was_in_tx = valkey_rdma_engine_in_transaction(eng) || valkey_rdma_engine_has_watch(eng);
        valkey_rdma_reply_t rep;
        int32_t rc = valkey_rdma_cmd_exec(eng, argc, argv, argv_lens, &rep);
        if (rc != VALKEY_RDMA_FFM_OK) {
            cluster_set_error(cl, "%s", valkey_rdma_engine_last_error(eng));
            /*
             * If the engine is still connected, the failure occurred locally
             * before any wire transmit (e.g. oversized command rejection).
             * Return immediately without closing the node or retrying.
             */
            if (valkey_rdma_engine_is_connected(eng)) {
                cluster_populate_error_reply(out_reply, g_cluster_tls_error);
                pthread_mutex_unlock(&cl->lock);
                return rc;
            }
            cluster_replace_node_eng(cl, node_idx, NULL);
            /*
             * Mid-flight drop or timeout: the server may already have applied
             * the command. Honour the configured retry policy and never replay
             * dropped transaction/WATCH state (RT-2, RT-3).
             */
            if (cluster_is_interrupted(cl) || was_in_tx || !cluster_can_retry_after_send(cl, argc, argv, argv_lens)) {
                cluster_populate_error_reply(out_reply, g_cluster_tls_error);
                pthread_mutex_unlock(&cl->lock);
                return rc;
            }
            is_ask_target = 0;
            send_asking = 0;
            if (attempt < MAX_REDIRECTS && cluster_refresh_slots_locked(cl, -1, NULL, 0) == VALKEY_RDMA_FFM_OK) {
                node_idx = cl->slot_to_node[slot];
                cluster_sleep_ms(cl, 10 << (attempt < 4 ? attempt : 4));
                continue;
            }
            cluster_populate_error_reply(out_reply, g_cluster_tls_error);
            pthread_mutex_unlock(&cl->lock);
            return rc;
        }

        if (rep.type == VK_REPLY_ERROR) {
            const char *emsg = rep.ptr ? (const char *)rep.ptr : "";
            uint16_t redir_slot = 0;
            char *redir_host = NULL;
            int32_t redir_port = 0;
            int kind = parse_redirect(emsg, rep.str_len, &redir_slot, &redir_host, &redir_port);
            if (kind == 1 || kind == 2) {
                /* CL-2: empty host in MOVED/ASK means the answering node's host. */
                if (redir_host[0] == '\0') {
                    free(redir_host);
                    redir_host = strdup(cl->nodes[node_idx].host);
                    if (!redir_host) {
                        cluster_set_error(cl, "cluster: out of memory resolving redirect host");
                        cluster_populate_error_reply(out_reply, g_cluster_tls_error);
                        pthread_mutex_unlock(&cl->lock);
                        return VALKEY_RDMA_FFM_ERR;
                    }
                }
                int64_t mapped_port64 = (int64_t)redir_port + (int64_t)cl->rdma_port_offset;
                int32_t mapped_port = (mapped_port64 > 0 && mapped_port64 <= 65535)
                                          ? (int32_t)mapped_port64
                                          : redir_port;

                int32_t target = find_or_add_node(cl, redir_host, mapped_port, 1);
                if (target < 0) {
                    /*
                     * CL-3: if the redirect target is unreachable, refresh the
                     * cluster topology and retry instead of failing immediately.
                     */
                    free(redir_host);
                    is_ask_target = 0;
                    send_asking = 0;
                    if (!cluster_is_interrupted(cl) && attempt < MAX_REDIRECTS &&
                        cluster_refresh_slots_locked(cl, -1, NULL, 0) == VALKEY_RDMA_FFM_OK) {
                        node_idx = cl->slot_to_node[slot];
                        cluster_sleep_ms(cl, 10 << (attempt < 4 ? attempt : 4));
                        continue;
                    }
                    cluster_populate_error_reply(out_reply, g_cluster_tls_error);
                    pthread_mutex_unlock(&cl->lock);
                    return VALKEY_RDMA_FFM_ERR;
                }

                if (kind == 1) {
                    /*
                     * MOVED: update the redirected slot and refresh the full
                     * slot table from the MOVED target first so failover/gossip
                     * lag does not revert newly learned mappings (CL-3). Pin
                     * the MOVED target across refresh to reuse its connection.
                     */
                    is_ask_target = 0;
                    send_asking = 0;
                    cl->slot_to_node[redir_slot] = (uint16_t)target;
                    (void)cluster_refresh_slots_locked(cl, target, redir_host, mapped_port);
                    target = find_or_add_node(cl, redir_host, mapped_port, 1);
                    free(redir_host);
                    if (target < 0) {
                        cluster_populate_error_reply(out_reply, g_cluster_tls_error);
                        pthread_mutex_unlock(&cl->lock);
                        return VALKEY_RDMA_FFM_ERR;
                    }
                    cl->slot_to_node[redir_slot] = (uint16_t)target;
                    node_idx = target;
                } else {
                    /* ASK: one-shot redirect prefixed with ASKING. */
                    free(redir_host);
                    send_asking = 1;
                    is_ask_target = 1;
                    node_idx = target;
                }
                continue;
            }
            if ((rep.str_len >= 8 && memcmp(emsg, "TRYAGAIN", 8) == 0) ||
                (rep.str_len >= 11 && memcmp(emsg, "CLUSTERDOWN", 11) == 0)) {
                if (!cluster_is_interrupted(cl) && attempt < MAX_REDIRECTS) {
                    cluster_sleep_ms(cl, 15 << (attempt < 4 ? attempt : 4));
                    if (rep.str_len >= 11 && memcmp(emsg, "CLUSTERDOWN", 11) == 0) {
                        is_ask_target = 0;
                        send_asking = 0;
                        (void)cluster_refresh_slots_locked(cl, -1, NULL, 0);
                        node_idx = cl->slot_to_node[slot];
                    } else if (is_ask_target) {
                        /* CL-3: re-send ASKING when an ASK target answers TRYAGAIN. */
                        send_asking = 1;
                    }
                    continue;
                }
            }
        }

        /* CL-1 (D1): deep-copy reply into caller-owned heap block before unlocking. */
        if (out_reply) {
            if (cluster_reply_clone(&rep, out_reply) != 0) {
                cluster_set_error(cl, "cluster: out of memory cloning reply");
                cluster_populate_error_reply(out_reply, g_cluster_tls_error);
                pthread_mutex_unlock(&cl->lock);
                return VALKEY_RDMA_FFM_ERR;
            }
        }
        pthread_mutex_unlock(&cl->lock);
        return VALKEY_RDMA_FFM_OK;
    }

    cluster_set_error(cl, "cluster: exceeded max redirects (%d)", MAX_REDIRECTS);
    cluster_populate_error_reply(out_reply, g_cluster_tls_error);
    pthread_mutex_unlock(&cl->lock);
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
