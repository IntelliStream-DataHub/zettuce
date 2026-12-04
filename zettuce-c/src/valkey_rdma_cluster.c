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
 *-------------------------------------------------------------------------
 */

#define _GNU_SOURCE
#include "valkey_rdma_cluster.h"

#include <pthread.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

#define MAX_CLUSTER_NODES 256
#define MAX_REDIRECTS     6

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
 * Cluster Topology & Node Connection Management
 *-------------------------------------------------------------------------
 */

typedef struct cluster_node {
    char *host;
    int32_t port;
    valkey_rdma_engine_t *eng;
} cluster_node_t;

struct valkey_rdma_cluster {
    pthread_mutex_t lock;
    cluster_node_t nodes[MAX_CLUSTER_NODES];
    int32_t node_count;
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

static void cluster_sleep_ms(int ms) {
    if (ms <= 0) return;
    struct timespec ts;
    ts.tv_sec = ms / 1000;
    ts.tv_nsec = (long)(ms % 1000) * 1000000L;
    nanosleep(&ts, NULL);
}

static void cluster_set_error(valkey_rdma_cluster_t *cl, const char *fmt, ...) {
    if (!cl) return;
    va_list ap;
    va_start(ap, fmt);
    vsnprintf(cl->last_error, sizeof(cl->last_error), fmt, ap);
    va_end(ap);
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
                if (cl->nodes[i].eng) {
                    valkey_rdma_engine_close(cl->nodes[i].eng);
                    cl->nodes[i].eng = NULL;
                }
                cl->nodes[i].eng = cluster_open_node_eng(cl, host, port);
                if (!cl->nodes[i].eng) {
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
    cl->nodes[idx].host = hcopy;
    cl->nodes[idx].port = port;
    cl->nodes[idx].eng = NULL;

    if (connect_now) {
        cl->nodes[idx].eng = cluster_open_node_eng(cl, host, port);
        if (!cl->nodes[idx].eng) {
            free(cl->nodes[idx].host);
            cl->nodes[idx].host = NULL;
            return -1;
        }
    }

    cl->node_count++;
    return idx;
}

/*
 * Parse `-MOVED <slot> <host>:<port>` or `-ASK <slot> <host>:<port>`.
 * Allocates `*out_host` on the heap (caller must free) so DNS names of any
 * length are preserved without truncation (CE-8).
 * Returns 1 for MOVED, 2 for ASK, 0 otherwise.
 */
static int parse_redirect(const char *err,
                          uint32_t err_len,
                          uint16_t *out_slot,
                          char **out_host,
                          int32_t *out_port) {
    if (!err || err_len < 10 || !out_host) return 0;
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

    size_t hlen = (size_t)(colon - hostport);
    char *hcopy = (char *)malloc(hlen + 1U);
    if (!hcopy) return 0;
    if (hlen > 0) {
        memcpy(hcopy, hostport, hlen);
    }
    hcopy[hlen] = '\0';

    *out_slot = (uint16_t)slot;
    *out_host = hcopy;
    *out_port = (int32_t)port;
    return kind;
}

static int32_t cluster_refresh_slots_locked(valkey_rdma_cluster_t *cl) {
    if (!cl || cl->node_count <= 0) return VALKEY_RDMA_FFM_ERR;

    const void *argv[2] = {"CLUSTER", "SLOTS"};
    uint32_t lens[2] = {7, 5};
    valkey_rdma_reply_t rep;
    int got_reply = 0;

    /* Try any already-connected node first, then try connecting to any known/seed node. */
    for (int pass = 0; pass < 2 && !got_reply; pass++) {
        for (int32_t i = 0; i < cl->node_count; i++) {
            valkey_rdma_engine_t *eng = cl->nodes[i].eng;
            if (pass == 0) {
                if (!eng || !valkey_rdma_engine_is_connected(eng)) continue;
            } else {
                if (eng && valkey_rdma_engine_is_connected(eng)) continue;
                if (eng) {
                    valkey_rdma_engine_close(eng);
                    cl->nodes[i].eng = NULL;
                }
                eng = cluster_open_node_eng(cl, cl->nodes[i].host, cl->nodes[i].port);
                if (!eng) continue;
                cl->nodes[i].eng = eng;
            }
            int32_t rc = valkey_rdma_cmd_exec(eng, 2, argv, lens, &rep);
            if (rc == VALKEY_RDMA_FFM_OK) {
                got_reply = 1;
                break;
            }
            cluster_set_error(cl, "cluster: CLUSTER SLOTS on %s:%d failed: %s",
                              cl->nodes[i].host, cl->nodes[i].port, valkey_rdma_engine_last_error(eng));
        }
    }
    if (!got_reply) {
        return VALKEY_RDMA_FFM_ERR;
    }

    /* Standalone servers return an error for CLUSTER SLOTS -> keep all slots mapped to node 0. */
    if (rep.type != VK_REPLY_ARRAY || rep.str_len == 0) {
        for (int s = 0; s < VALKEY_CLUSTER_SLOTS; s++) {
            cl->slot_to_node[s] = 0;
        }
        return VALKEY_RDMA_FFM_OK;
    }

    const valkey_rdma_reply_t *ranges = (const valkey_rdma_reply_t *)rep.ptr;
    for (uint32_t r = 0; r < rep.str_len; r++) {
        if (ranges[r].type != VK_REPLY_ARRAY || ranges[r].str_len < 3) continue;
        const valkey_rdma_reply_t *entry = (const valkey_rdma_reply_t *)ranges[r].ptr;
        int64_t start_slot = entry[0].integer;
        int64_t end_slot = entry[1].integer;
        if (entry[2].type != VK_REPLY_ARRAY || entry[2].str_len < 2) continue;

        const valkey_rdma_reply_t *master = (const valkey_rdma_reply_t *)entry[2].ptr;
        if (master[0].type != VK_REPLY_STRING || master[1].type != VK_REPLY_INTEGER) continue;

        size_t hlen = master[0].str_len;
        char *mhost = (char *)malloc(hlen + 1U);
        if (!mhost) continue;
        if (hlen > 0 && master[0].ptr) {
            memcpy(mhost, master[0].ptr, hlen);
        }
        mhost[hlen] = '\0';
        int32_t mport = (int32_t)master[1].integer + cl->rdma_port_offset;
        if (mport <= 0 || mport > 65535) mport = (int32_t)master[1].integer;

        int32_t node_idx = find_or_add_node(cl, mhost, mport, 0);
        free(mhost);
        if (node_idx < 0) continue;

        if (start_slot < 0) start_slot = 0;
        if (end_slot >= VALKEY_CLUSTER_SLOTS) end_slot = VALKEY_CLUSTER_SLOTS - 1;
        for (int64_t s = start_slot; s <= end_slot; s++) {
            cl->slot_to_node[s] = (uint16_t)node_idx;
        }
    }

    return VALKEY_RDMA_FFM_OK;
}

int32_t valkey_rdma_cluster_refresh_slots(valkey_rdma_cluster_t *cl) {
    if (!cl) return VALKEY_RDMA_FFM_ERR;
    pthread_mutex_lock(&cl->lock);
    int32_t rc = cluster_refresh_slots_locked(cl);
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
    char *saveptr = NULL;
    for (char *tok = strtok_r(seeds_copy, ",", &saveptr); tok != NULL; tok = strtok_r(NULL, ",", &saveptr)) {
        while (*tok == ' ' || *tok == '\t') tok++;
        char *colon = strrchr(tok, ':');
        if (!colon) continue;
        *colon = '\0';
        int32_t sport = atoi(colon + 1);
        if (sport <= 0 || sport > 65535) continue;
        /* Register seed node; connect immediately if we don't have one yet. */
        int32_t idx = find_or_add_node(cl, tok, sport, !connected_any);
        if (idx >= 0 && cl->nodes[idx].eng != NULL) {
            connected_any = 1;
        } else if (idx < 0) {
            /* Keep unreachable seed in node table for future failover attempts. */
            (void)find_or_add_node(cl, tok, sport, 0);
        }
    }
    free(seeds_copy);

    if (!connected_any) {
        if (err_buf && err_buf_len > 0) snprintf(err_buf, err_buf_len, "%s", cl->last_error[0] ? cl->last_error : "no reachable cluster seeds");
        valkey_rdma_cluster_close(cl);
        return NULL;
    }

    (void)cluster_refresh_slots_locked(cl);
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

void valkey_rdma_cluster_close(valkey_rdma_cluster_t *cl) {
    if (!cl) return;
    pthread_mutex_lock(&cl->lock);
    for (int32_t i = 0; i < cl->node_count; i++) {
        if (cl->nodes[i].eng) {
            valkey_rdma_engine_close(cl->nodes[i].eng);
            cl->nodes[i].eng = NULL;
        }
        free(cl->nodes[i].host);
        cl->nodes[i].host = NULL;
    }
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
    if (!cl || policy < VK_RETRY_NONE || policy > VK_RETRY_ALWAYS) {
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
    return cl ? cl->last_error : "null cluster";
}

static valkey_rdma_engine_t *ensure_node_connected(valkey_rdma_cluster_t *cl, int32_t node_idx) {
    if (node_idx < 0 || node_idx >= cl->node_count) {
        node_idx = 0;
    }
    cluster_node_t *node = &cl->nodes[node_idx];
    if (!node->eng || !valkey_rdma_engine_is_connected(node->eng)) {
        if (node->eng) {
            valkey_rdma_engine_close(node->eng);
            node->eng = NULL;
        }
        node->eng = cluster_open_node_eng(cl, node->host, node->port);
        if (!node->eng) {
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
    if (!cl || argc <= 0 || !argv || !argv_lens) return VALKEY_RDMA_FFM_ERR;

    pthread_mutex_lock(&cl->lock);
    uint16_t slot = (routing_key && routing_key_len > 0)
                        ? valkey_rdma_key_slot(routing_key, routing_key_len)
                        : 0;
    int32_t node_idx = cl->slot_to_node[slot];
    int send_asking = 0;

    for (int attempt = 0; attempt <= MAX_REDIRECTS; attempt++) {
        valkey_rdma_engine_t *eng = ensure_node_connected(cl, node_idx);
        if (!eng) {
            /* Nothing was sent to the server: refreshing slots and retrying is always safe. */
            if (attempt < MAX_REDIRECTS && cluster_refresh_slots_locked(cl) == VALKEY_RDMA_FFM_OK) {
                node_idx = cl->slot_to_node[slot];
                cluster_sleep_ms(10 << (attempt < 4 ? attempt : 4));
                continue;
            }
            pthread_mutex_unlock(&cl->lock);
            return VALKEY_RDMA_FFM_ERR;
        }

        if (send_asking) {
            const void *ask_argv[1] = {"ASKING"};
            uint32_t ask_lens[1] = {6};
            valkey_rdma_reply_t ask_rep;
            int32_t arc = valkey_rdma_cmd_exec(eng, 1, ask_argv, ask_lens, &ask_rep);
            if (arc != VALKEY_RDMA_FFM_OK) {
                if (attempt < MAX_REDIRECTS && cluster_refresh_slots_locked(cl) == VALKEY_RDMA_FFM_OK) {
                    node_idx = cl->slot_to_node[slot];
                    continue;
                }
                pthread_mutex_unlock(&cl->lock);
                return arc;
            }
            send_asking = 0;
        }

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
                pthread_mutex_unlock(&cl->lock);
                return rc;
            }
            if (cl->nodes[node_idx].eng) {
                valkey_rdma_engine_close(cl->nodes[node_idx].eng);
                cl->nodes[node_idx].eng = NULL;
            }
            /*
             * Mid-flight drop or timeout: the server may already have applied
             * the command. Honour the configured retry policy before resending.
             */
            if (!cluster_can_retry_after_send(cl, argc, argv, argv_lens)) {
                pthread_mutex_unlock(&cl->lock);
                return rc;
            }
            if (attempt < MAX_REDIRECTS && cluster_refresh_slots_locked(cl) == VALKEY_RDMA_FFM_OK) {
                node_idx = cl->slot_to_node[slot];
                cluster_sleep_ms(10 << (attempt < 4 ? attempt : 4));
                continue;
            }
            pthread_mutex_unlock(&cl->lock);
            return rc;
        }

        if (rep.type == VK_REPLY_ERROR) {
            const char *emsg = (const char *)rep.ptr;
            uint16_t redir_slot = 0;
            char *redir_host = NULL;
            int32_t redir_port = 0;
            int kind = parse_redirect(emsg, rep.str_len, &redir_slot, &redir_host, &redir_port);
            if (kind == 1 || kind == 2) {
                int32_t mapped_port = redir_port + cl->rdma_port_offset;
                if (mapped_port <= 0 || mapped_port > 65535) mapped_port = redir_port;
                int32_t target = find_or_add_node(cl, redir_host, mapped_port, 1);
                free(redir_host);
                if (target < 0) {
                    pthread_mutex_unlock(&cl->lock);
                    return VALKEY_RDMA_FFM_ERR;
                }
                if (kind == 1) {
                    /* MOVED: permanently update the local slot table. */
                    cl->slot_to_node[redir_slot] = (uint16_t)target;
                } else {
                    /* ASK: one-shot redirect prefixed with ASKING. */
                    send_asking = 1;
                }
                node_idx = target;
                continue;
            }
            if ((rep.str_len >= 8 && memcmp(emsg, "TRYAGAIN", 8) == 0) ||
                (rep.str_len >= 11 && memcmp(emsg, "CLUSTERDOWN", 11) == 0)) {
                if (attempt < MAX_REDIRECTS) {
                    cluster_sleep_ms(15 << (attempt < 4 ? attempt : 4));
                    if (rep.str_len >= 11 && memcmp(emsg, "CLUSTERDOWN", 11) == 0) {
                        (void)cluster_refresh_slots_locked(cl);
                        node_idx = cl->slot_to_node[slot];
                    }
                    continue;
                }
            }
        }

        if (out_reply) {
            *out_reply = rep;
        }
        pthread_mutex_unlock(&cl->lock);
        return VALKEY_RDMA_FFM_OK;
    }

    cluster_set_error(cl, "cluster: exceeded max redirects (%d)", MAX_REDIRECTS);
    pthread_mutex_unlock(&cl->lock);
    return VALKEY_RDMA_FFM_ERR;
}

int32_t valkey_rdma_cluster_get(valkey_rdma_cluster_t *cl,
                                const void *key,
                                uint32_t key_len,
                                const void **out_ptr,
                                uint32_t *out_len) {
    const void *argv[2] = {"GET", key};
    uint32_t lens[2] = {3, key_len};
    valkey_rdma_reply_t rep;
    int32_t rc = valkey_rdma_cluster_exec(cl, key, key_len, 2, argv, lens, &rep);
    if (rc != VALKEY_RDMA_FFM_OK) return rc;
    if (rep.type == VK_REPLY_NIL) {
        if (out_ptr) *out_ptr = NULL;
        if (out_len) *out_len = 0;
        return 0;
    }
    if (rep.type == VK_REPLY_ERROR) {
        cluster_set_error(cl, "%.*s", (int)rep.str_len, (const char *)rep.ptr);
        return VALKEY_RDMA_FFM_ERR;
    }
    if (out_ptr) *out_ptr = rep.ptr;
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
    if (rc != VALKEY_RDMA_FFM_OK) return rc;
    if (rep.type == VK_REPLY_NIL) return 0;
    if (rep.type == VK_REPLY_ERROR) {
        cluster_set_error(cl, "%.*s", (int)rep.str_len, (const char *)rep.ptr);
        return VALKEY_RDMA_FFM_ERR;
    }
    return 1;
}

int32_t valkey_rdma_cluster_del(valkey_rdma_cluster_t *cl, const void *key, uint32_t key_len) {
    const void *argv[2] = {"DEL", key};
    uint32_t lens[2] = {3, key_len};
    valkey_rdma_reply_t rep;
    int32_t rc = valkey_rdma_cluster_exec(cl, key, key_len, 2, argv, lens, &rep);
    if (rc != VALKEY_RDMA_FFM_OK) return rc;
    if (rep.type == VK_REPLY_ERROR) {
        cluster_set_error(cl, "%.*s", (int)rep.str_len, (const char *)rep.ptr);
        return VALKEY_RDMA_FFM_ERR;
    }
    return (int32_t)rep.integer;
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
    if (rc != VALKEY_RDMA_FFM_OK) return rc;
    if (rep.type == VK_REPLY_ERROR) {
        cluster_set_error(cl, "%.*s", (int)rep.str_len, (const char *)rep.ptr);
        return VALKEY_RDMA_FFM_ERR;
    }
    if (out_val) *out_val = rep.integer;
    return VALKEY_RDMA_FFM_OK;
}
