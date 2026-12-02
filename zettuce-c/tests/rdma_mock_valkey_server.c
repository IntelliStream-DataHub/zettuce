/*-------------------------------------------------------------------------
 *
 * rdma_mock_valkey_server.c
 *      Standalone Valkey-over-RDMA test & benchmark server.
 *
 * BIG PICTURE
 * -----------
 * Implements the exact server-side Valkey-over-RDMA wire protocol (matching
 * Valkey src/rdma.c) over real InfiniBand / RoCE hardware (via librdmacm +
 * libibverbs) along with a minimal RESP2/RESP3 command processor (PING, ECHO,
 * SET, GET, DEL, INCR, MGET, HELLO, CLIENT, SELECT, AUTH, QUIT).
 *
 * Architecture:
 *   - Main thread runs an epoll loop on the RDMA CM listen event channel.
 *   - On RDMA_CM_EVENT_CONNECT_REQUEST, accept_client() creates a dedicated
 *     PD, CQ, RC QP, control MR (pre-posting 1024 recv WRs), and 1 MiB RX MR,
 *     then calls rdma_accept().
 *   - On RDMA_CM_EVENT_ESTABLISHED, a detached worker pthread runs
 *     client_thread(), sending the server's initial RegisterXferMemory and
 *     processing pipelined RESP batches straight out of the pinned RX MR.
 *   - Responses for all complete commands parsed in one RX wake are coalesced
 *     into a single outbuf_t and streamed back via RDMA_WRITE_WITH_IMM.
 *
 * Usage:
 *   rdma_mock_valkey_server <bind_ip> <port> [--busy-poll]
 *
 *-------------------------------------------------------------------------
 */
#define _GNU_SOURCE
#include "rdma_cma_compat.h"

#include <arpa/inet.h>
#include <dlfcn.h>
#include <endian.h>
#include <errno.h>
#include <fcntl.h>
#include <infiniband/verbs.h>
#ifdef ibv_reg_mr
#undef ibv_reg_mr
#endif
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <pthread.h>
#include <signal.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <unistd.h>

#if defined(__x86_64__) || defined(__i386__)
#include <immintrin.h>
#define CPU_RELAX() _mm_pause()
#else
#define CPU_RELAX() ((void)0)
#endif

typedef struct {
    uint16_t opcode;
    uint16_t select;
    uint8_t rsvd[20];
    uint64_t features;
} rdma_feature_t;

typedef struct {
    uint16_t opcode;
    uint8_t rsvd[30];
} rdma_keepalive_t;

typedef struct {
    uint16_t opcode;
    uint8_t rsvd[14];
    uint64_t addr;
    uint32_t length;
    uint32_t key;
} rdma_memory_t;

typedef union {
    rdma_feature_t feature;
    rdma_keepalive_t keepalive;
    rdma_memory_t memory;
} rdma_cmd_t;

#define OP_REGISTER_XFER_MEMORY 3
#define OP_KEEPALIVE            2
#define MAX_WQE                 1024
#define INVALID_OP              0xffff
#define DEFAULT_RX_LEN          (1024U * 1024U)

static volatile sig_atomic_t g_stop = 0;
static int g_busy_poll = 0;
static char g_bind_ip[64] = "127.0.0.1";
static int g_rdma_port = 6379;
static pthread_mutex_t g_nemesis_mu = PTHREAD_MUTEX_INITIALIZER;
static char g_moved_target[96] = "";
static char g_ask_target[96] = "";
static volatile int g_nemesis_fragment_bytes = 0;
static volatile int g_nemesis_delay_us = 0;
static volatile int g_nemesis_drop_epoch = 0;

/* CRC-16/XMODEM (poly 0x1021) matching Valkey cluster keyHashSlot() */
static uint16_t calc_key_slot(const char *key, size_t len) {
    size_t s = 0, e = 0;
    for (s = 0; s < len; s++) {
        if (key[s] == '{') break;
    }
    if (s != len) {
        for (e = s + 1; e < len; e++) {
            if (key[e] == '}') break;
        }
        if (e != len && e != s + 1) {
            key += s + 1;
            len = e - s - 1;
        }
    }
    uint16_t crc = 0;
    for (size_t i = 0; i < len; i++) {
        crc ^= (uint16_t)((uint8_t)key[i] << 8);
        for (int b = 0; b < 8; b++) {
            if (crc & 0x8000U) {
                crc = (uint16_t)((crc << 1) ^ 0x1021U);
            } else {
                crc = (uint16_t)(crc << 1);
            }
        }
    }
    return crc & 0x3FFFU;
}

static void on_signal(int sig) {
    (void)sig;
    g_stop = 1;
}

/* Dynamic RDMA symbols */
static struct {
    struct rdma_event_channel *(*rdma_create_event_channel)(void);
    void (*rdma_destroy_event_channel)(struct rdma_event_channel *);
    int (*rdma_create_id)(struct rdma_event_channel *, struct rdma_cm_id **, void *, enum rdma_port_space);
    int (*rdma_destroy_id)(struct rdma_cm_id *);
    int (*rdma_bind_addr)(struct rdma_cm_id *, struct sockaddr *);
    int (*rdma_listen)(struct rdma_cm_id *, int);
    int (*rdma_accept)(struct rdma_cm_id *, struct rdma_conn_param *);
    int (*rdma_disconnect)(struct rdma_cm_id *);
    int (*rdma_create_qp)(struct rdma_cm_id *, struct ibv_pd *, struct ibv_qp_init_attr *);
    int (*rdma_get_cm_event)(struct rdma_event_channel *, struct rdma_cm_event **);
    int (*rdma_ack_cm_event)(struct rdma_cm_event *);
    int (*rdma_getaddrinfo)(const char *, const char *, const struct rdma_addrinfo *, struct rdma_addrinfo **);
    void (*rdma_freeaddrinfo)(struct rdma_addrinfo *);
    struct ibv_pd *(*ibv_alloc_pd)(struct ibv_context *);
    int (*ibv_dealloc_pd)(struct ibv_pd *);
    struct ibv_comp_channel *(*ibv_create_comp_channel)(struct ibv_context *);
    int (*ibv_destroy_comp_channel)(struct ibv_comp_channel *);
    struct ibv_cq *(*ibv_create_cq)(struct ibv_context *, int, void *, struct ibv_comp_channel *, int);
    int (*ibv_destroy_cq)(struct ibv_cq *);
    struct ibv_mr *(*ibv_reg_mr)(struct ibv_pd *, void *, size_t, int);
    int (*ibv_dereg_mr)(struct ibv_mr *);
    int (*ibv_get_cq_event)(struct ibv_comp_channel *, struct ibv_cq **, void **);
    void (*ibv_ack_cq_events)(struct ibv_cq *, unsigned int);
    int (*ibv_destroy_qp)(struct ibv_qp *);
} s_rdma;

static int load_syms(void) {
    void *cm = dlopen("librdmacm.so.1", RTLD_NOW);
    void *vb = dlopen("libibverbs.so.1", RTLD_NOW);
    if (!cm || !vb) {
        fprintf(stderr, "Failed to dlopen librdmacm.so.1 / libibverbs.so.1\n");
        return -1;
    }
#define L(h, n) do { *(void **)(&s_rdma.n) = dlsym((h), #n); if (!s_rdma.n) { fprintf(stderr, "Missing %s\n", #n); return -1; } } while (0)
    L(cm, rdma_create_event_channel);
    L(cm, rdma_destroy_event_channel);
    L(cm, rdma_create_id);
    L(cm, rdma_destroy_id);
    L(cm, rdma_bind_addr);
    L(cm, rdma_listen);
    L(cm, rdma_accept);
    L(cm, rdma_disconnect);
    L(cm, rdma_create_qp);
    L(cm, rdma_get_cm_event);
    L(cm, rdma_ack_cm_event);
    L(cm, rdma_getaddrinfo);
    L(cm, rdma_freeaddrinfo);
    L(vb, ibv_alloc_pd);
    L(vb, ibv_dealloc_pd);
    L(vb, ibv_create_comp_channel);
    L(vb, ibv_destroy_comp_channel);
    L(vb, ibv_create_cq);
    L(vb, ibv_destroy_cq);
    L(vb, ibv_reg_mr);
    L(vb, ibv_dereg_mr);
    L(vb, ibv_get_cq_event);
    L(vb, ibv_ack_cq_events);
    L(vb, ibv_destroy_qp);
#undef L
    return 0;
}

/* Simple thread-safe in-memory KV table */
#define KV_BUCKETS 4096
typedef struct kv_entry {
    char *key;
    size_t key_len;
    char *val;
    size_t val_len;
    struct kv_entry *next;
} kv_entry_t;

static pthread_mutex_t g_kv_mu = PTHREAD_MUTEX_INITIALIZER;
static kv_entry_t *g_kv[KV_BUCKETS];

static uint32_t fnv1a(const char *s, size_t n) {
    uint32_t h = 2166136261U;
    for (size_t i = 0; i < n; i++) {
        h ^= (uint8_t)s[i];
        h *= 16777619U;
    }
    return h & (KV_BUCKETS - 1);
}

static void kv_set(const char *k, size_t kl, const char *v, size_t vl) {
    pthread_mutex_lock(&g_kv_mu);
    uint32_t b = fnv1a(k, kl);
    for (kv_entry_t *e = g_kv[b]; e; e = e->next) {
        if (e->key_len == kl && memcmp(e->key, k, kl) == 0) {
            char *nv = malloc(vl + 1);
            memcpy(nv, v, vl);
            nv[vl] = '\0';
            free(e->val);
            e->val = nv;
            e->val_len = vl;
            pthread_mutex_unlock(&g_kv_mu);
            return;
        }
    }
    kv_entry_t *e = calloc(1, sizeof(*e));
    e->key = malloc(kl + 1);
    memcpy(e->key, k, kl);
    e->key[kl] = '\0';
    e->key_len = kl;
    e->val = malloc(vl + 1);
    memcpy(e->val, v, vl);
    e->val[vl] = '\0';
    e->val_len = vl;
    e->next = g_kv[b];
    g_kv[b] = e;
    pthread_mutex_unlock(&g_kv_mu);
}

static int kv_get(const char *k, size_t kl, char **out, size_t *out_len) {
    pthread_mutex_lock(&g_kv_mu);
    uint32_t b = fnv1a(k, kl);
    for (kv_entry_t *e = g_kv[b]; e; e = e->next) {
        if (e->key_len == kl && memcmp(e->key, k, kl) == 0) {
            *out = malloc(e->val_len + 1);
            memcpy(*out, e->val, e->val_len);
            (*out)[e->val_len] = '\0';
            *out_len = e->val_len;
            pthread_mutex_unlock(&g_kv_mu);
            return 1;
        }
    }
    pthread_mutex_unlock(&g_kv_mu);
    return 0;
}

static int kv_del(const char *k, size_t kl) {
    pthread_mutex_lock(&g_kv_mu);
    uint32_t b = fnv1a(k, kl);
    kv_entry_t **pp = &g_kv[b];
    while (*pp) {
        kv_entry_t *e = *pp;
        if (e->key_len == kl && memcmp(e->key, k, kl) == 0) {
            *pp = e->next;
            free(e->key);
            free(e->val);
            free(e);
            pthread_mutex_unlock(&g_kv_mu);
            return 1;
        }
        pp = &e->next;
    }
    pthread_mutex_unlock(&g_kv_mu);
    return 0;
}

/* Atomic SET with optional NX/XX check under g_kv_mu (strictly linearizable). */
static int kv_set_cond(const char *k, size_t kl, const char *v, size_t vl, int nx, int xx) {
    pthread_mutex_lock(&g_kv_mu);
    uint32_t b = fnv1a(k, kl);
    for (kv_entry_t *e = g_kv[b]; e; e = e->next) {
        if (e->key_len == kl && memcmp(e->key, k, kl) == 0) {
            if (nx) {
                pthread_mutex_unlock(&g_kv_mu);
                return 0;
            }
            char *nv = malloc(vl + 1);
            memcpy(nv, v, vl);
            nv[vl] = '\0';
            free(e->val);
            e->val = nv;
            e->val_len = vl;
            pthread_mutex_unlock(&g_kv_mu);
            return 1;
        }
    }
    if (xx) {
        pthread_mutex_unlock(&g_kv_mu);
        return 0;
    }
    kv_entry_t *e = calloc(1, sizeof(*e));
    e->key = malloc(kl + 1);
    memcpy(e->key, k, kl);
    e->key[kl] = '\0';
    e->key_len = kl;
    e->val = malloc(vl + 1);
    memcpy(e->val, v, vl);
    e->val[vl] = '\0';
    e->val_len = vl;
    e->next = g_kv[b];
    g_kv[b] = e;
    pthread_mutex_unlock(&g_kv_mu);
    return 1;
}

/* Atomic INCR / INCRBY / DECR under g_kv_mu (strictly linearizable). */
static long long kv_incrby(const char *k, size_t kl, long long delta) {
    pthread_mutex_lock(&g_kv_mu);
    uint32_t b = fnv1a(k, kl);
    kv_entry_t *found = NULL;
    long long n = 0;
    for (kv_entry_t *e = g_kv[b]; e; e = e->next) {
        if (e->key_len == kl && memcmp(e->key, k, kl) == 0) {
            found = e;
            n = strtoll(e->val, NULL, 10);
            break;
        }
    }
    n += delta;
    char nbuf[32];
    int nl = snprintf(nbuf, sizeof(nbuf), "%lld", n);
    if (found) {
        char *nv = malloc((size_t)nl + 1);
        memcpy(nv, nbuf, (size_t)nl + 1);
        free(found->val);
        found->val = nv;
        found->val_len = (size_t)nl;
    } else {
        kv_entry_t *e = calloc(1, sizeof(*e));
        e->key = malloc(kl + 1);
        memcpy(e->key, k, kl);
        e->key[kl] = '\0';
        e->key_len = kl;
        e->val = malloc((size_t)nl + 1);
        memcpy(e->val, nbuf, (size_t)nl + 1);
        e->val_len = (size_t)nl;
        e->next = g_kv[b];
        g_kv[b] = e;
    }
    pthread_mutex_unlock(&g_kv_mu);
    return n;
}

static void kv_flushall(void) {
    pthread_mutex_lock(&g_kv_mu);
    for (int i = 0; i < KV_BUCKETS; i++) {
        kv_entry_t *e = g_kv[i];
        while (e) {
            kv_entry_t *next = e->next;
            free(e->key);
            free(e->val);
            free(e);
            e = next;
        }
        g_kv[i] = NULL;
    }
    pthread_mutex_unlock(&g_kv_mu);
}

/* Per-client RDMA session */
typedef struct {
    struct rdma_cm_id *cm_id;
    struct ibv_pd *pd;
    struct ibv_comp_channel *comp_ch;
    struct ibv_cq *cq;
    uint32_t max_inline;
    volatile int disconnected;

    uint64_t remote_tx_addr;
    uint32_t tx_length;
    uint32_t tx_offset;
    uint32_t tx_rkey;
    uint8_t *send_buf;
    uint32_t send_length;
    uint32_t send_ops;
    struct ibv_mr *send_mr;

    uint8_t *recv_buf;
    uint32_t recv_length;
    uint32_t rx_offset;
    uint32_t recv_offset;
    struct ibv_mr *recv_mr;

    rdma_cmd_t *cmd_buf;
    struct ibv_mr *cmd_mr;
    uint32_t cmd_cursor;

    /* Partial RESP accumulator across RX buffer wrap */
    uint8_t *acc;
    size_t acc_len;
    size_t acc_cap;
    int resp_proto; /* 2 or 3 */

    /* Pending Pub/Sub push messages queued by PUBLISH on other client threads */
    pthread_mutex_t push_mu;
    uint8_t *push_buf;
    size_t push_len;
    size_t push_cap;
    int active_subs;
    int graceful_close;
    int drop_countdown; /* >0: abruptly drop QP when it reaches 0 */
    int drop_epoch_seen;
} client_sess_t;

/* Pub/Sub subscriber registry */
typedef struct pubsub_sub {
    client_sess_t *sess;
    char channel[128];
    int is_pattern;
    struct pubsub_sub *next;
} pubsub_sub_t;

static pthread_mutex_t g_ps_mu = PTHREAD_MUTEX_INITIALIZER;
static pubsub_sub_t *g_subs = NULL;

static int glob_match(const char *pat, const char *str) {
    while (*pat) {
        if (*pat == '*') {
            pat++;
            if (!*pat) return 1;
            while (*str) {
                if (glob_match(pat, str)) return 1;
                str++;
            }
            return 0;
        }
        if (*pat == '?' || *pat == *str) {
            if (!*str) return 0;
            pat++;
            str++;
        } else {
            return 0;
        }
    }
    return *str == '\0';
}

static void pubsub_add_sub(client_sess_t *s, const char *ch, size_t len, int is_pattern) {
    pthread_mutex_lock(&g_ps_mu);
    pubsub_sub_t *sub = calloc(1, sizeof(*sub));
    sub->sess = s;
    sub->is_pattern = is_pattern;
    size_t cl = len < sizeof(sub->channel) - 1 ? len : sizeof(sub->channel) - 1;
    memcpy(sub->channel, ch, cl);
    sub->channel[cl] = '\0';
    sub->next = g_subs;
    g_subs = sub;
    s->active_subs++;
    pthread_mutex_unlock(&g_ps_mu);
}

static void pubsub_remove_sub(client_sess_t *s, const char *ch, size_t len) {
    pthread_mutex_lock(&g_ps_mu);
    pubsub_sub_t **pp = &g_subs;
    while (*pp) {
        pubsub_sub_t *cur = *pp;
        if (cur->sess == s && (ch == NULL || (strlen(cur->channel) == len && memcmp(cur->channel, ch, len) == 0))) {
            *pp = cur->next;
            free(cur);
            if (s->active_subs > 0) s->active_subs--;
            if (ch != NULL) break;
        } else {
            pp = &cur->next;
        }
    }
    pthread_mutex_unlock(&g_ps_mu);
}

static void sess_queue_push(client_sess_t *s, const void *data, size_t len) {
    pthread_mutex_lock(&s->push_mu);
    if (s->push_len + len > s->push_cap) {
        size_t ncap = s->push_cap ? s->push_cap * 2 : 4096;
        while (ncap < s->push_len + len) ncap *= 2;
        s->push_buf = realloc(s->push_buf, ncap);
        s->push_cap = ncap;
    }
    memcpy(s->push_buf + s->push_len, data, len);
    s->push_len += len;
    pthread_mutex_unlock(&s->push_mu);
}

static int pubsub_publish_msg(const char *ch, size_t ch_len, const char *msg, size_t msg_len) {
    char ch_str[128];
    size_t cl = ch_len < sizeof(ch_str) - 1 ? ch_len : sizeof(ch_str) - 1;
    memcpy(ch_str, ch, cl);
    ch_str[cl] = '\0';

    int delivered = 0;
    pthread_mutex_lock(&g_ps_mu);
    for (pubsub_sub_t *sub = g_subs; sub; sub = sub->next) {
        if (sub->sess->disconnected) continue;
        int match = sub->is_pattern ? glob_match(sub->channel, ch_str) : (strcmp(sub->channel, ch_str) == 0);
        if (!match) continue;

        char hdr[512];
        int n;
        if (sub->is_pattern) {
            size_t plen = strlen(sub->channel);
            n = snprintf(hdr, sizeof(hdr), "*4\r\n$8\r\npmessage\r\n$%zu\r\n%s\r\n$%zu\r\n%.*s\r\n$%zu\r\n",
                         plen, sub->channel, ch_len, (int)ch_len, ch, msg_len);
        } else {
            n = snprintf(hdr, sizeof(hdr), "*3\r\n$7\r\nmessage\r\n$%zu\r\n%.*s\r\n$%zu\r\n",
                         ch_len, (int)ch_len, ch, msg_len);
        }
        sess_queue_push(sub->sess, hdr, (size_t)n);
        sess_queue_push(sub->sess, msg, msg_len);
        sess_queue_push(sub->sess, "\r\n", 2);
        delivered++;
    }
    pthread_mutex_unlock(&g_ps_mu);
    return delivered;
}

static int post_recv(client_sess_t *s, rdma_cmd_t *cmd) {
    struct ibv_sge sge = {.addr = (uint64_t)(uintptr_t)cmd, .length = sizeof(*cmd), .lkey = s->cmd_mr->lkey};
    struct ibv_recv_wr wr = {.wr_id = (uint64_t)(uintptr_t)cmd, .sg_list = &sge, .num_sge = 1};
    struct ibv_recv_wr *bad = NULL;
    return ibv_post_recv(s->cm_id->qp, &wr, &bad);
}

static int send_cmd(client_sess_t *s, const rdma_cmd_t *cmd) {
    rdma_cmd_t *slot = NULL;
    for (int i = 0; i < MAX_WQE; i++) {
        uint32_t idx = MAX_WQE + ((s->cmd_cursor + (uint32_t)i) % MAX_WQE);
        if (s->cmd_buf[idx].keepalive.opcode == INVALID_OP) {
            slot = &s->cmd_buf[idx];
            s->cmd_cursor = (s->cmd_cursor + (uint32_t)i + 1U) % MAX_WQE;
            break;
        }
    }
    if (!slot) return -1;
    memcpy(slot, cmd, sizeof(*cmd));
    struct ibv_sge sge = {.addr = (uint64_t)(uintptr_t)slot, .length = sizeof(*cmd), .lkey = s->cmd_mr->lkey};
    struct ibv_send_wr wr;
    struct ibv_send_wr *bad = NULL;
    memset(&wr, 0, sizeof(wr));
    wr.wr_id = (uint64_t)(uintptr_t)slot;
    wr.sg_list = &sge;
    wr.num_sge = 1;
    wr.opcode = IBV_WR_SEND;
    wr.send_flags = IBV_SEND_SIGNALED | (sizeof(*cmd) <= s->max_inline ? IBV_SEND_INLINE : 0);
    return ibv_post_send(s->cm_id->qp, &wr, &bad);
}

static int send_register_rx(client_sess_t *s) {
    rdma_cmd_t cmd;
    memset(&cmd, 0, sizeof(cmd));
    cmd.memory.opcode = htons(OP_REGISTER_XFER_MEMORY);
    cmd.memory.addr = htobe64((uint64_t)(uintptr_t)s->recv_buf);
    cmd.memory.length = htonl(s->recv_length);
    cmd.memory.key = htonl(s->recv_mr->rkey);
    s->rx_offset = 0;
    s->recv_offset = 0;
    return send_cmd(s, &cmd);
}

static int ensure_send_buf(client_sess_t *s, uint32_t len) {
    if (s->send_length == len && s->send_buf) return 0;
    if (s->send_mr) s_rdma.ibv_dereg_mr(s->send_mr);
    free(s->send_buf);
    s->send_buf = NULL;
    s->send_mr = NULL;
    if (posix_memalign((void **)&s->send_buf, 4096, len) != 0) return -1;
    s->send_mr = s_rdma.ibv_reg_mr(s->pd, s->send_buf, len,
                                   IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_READ | IBV_ACCESS_REMOTE_WRITE);
    if (!s->send_mr) return -1;
    s->send_length = len;
    return 0;
}

static int poll_cq(client_sess_t *s) {
    struct ibv_wc wcs[32];
    for (;;) {
        int n = ibv_poll_cq(s->cq, 32, wcs);
        if (n == 0) return 0;
        if (n < 0) return -1;
        for (int i = 0; i < n; i++) {
            struct ibv_wc *wc = &wcs[i];
            if (wc->status != IBV_WC_SUCCESS) {
                s->disconnected = 1;
                return -1;
            }
            switch (wc->opcode) {
            case IBV_WC_RECV_RDMA_WITH_IMM: {
                uint32_t len = ntohl(wc->imm_data);
                s->rx_offset += len;
                if (post_recv(s, (rdma_cmd_t *)(uintptr_t)wc->wr_id) != 0) return -1;
                break;
            }
            case IBV_WC_RECV: {
                rdma_cmd_t *cmd = (rdma_cmd_t *)(uintptr_t)wc->wr_id;
                if (ntohs(cmd->keepalive.opcode) == OP_REGISTER_XFER_MEMORY) {
                    s->remote_tx_addr = be64toh(cmd->memory.addr);
                    s->tx_length = ntohl(cmd->memory.length);
                    s->tx_rkey = ntohl(cmd->memory.key);
                    s->tx_offset = 0;
                    if (ensure_send_buf(s, s->tx_length) != 0) return -1;
                }
                if (post_recv(s, cmd) != 0) return -1;
                break;
            }
            case IBV_WC_SEND: {
                rdma_cmd_t *cmd = (rdma_cmd_t *)(uintptr_t)wc->wr_id;
                cmd->keepalive.opcode = INVALID_OP;
                break;
            }
            case IBV_WC_RDMA_WRITE:
            default:
                break;
            }
        }
        if (n < 32) return 0;
    }
}

static int rdma_write_all(client_sess_t *s, const void *data, size_t len) {
    const uint8_t *p = (const uint8_t *)data;
    size_t sent = 0;
    while (sent < len) {
        while (s->tx_offset >= s->tx_length) {
            if (s->disconnected || g_stop) return -1;
            if (poll_cq(s) != 0) return -1;
            CPU_RELAX();
        }
        uint32_t avail = s->tx_length - s->tx_offset;
        uint32_t chunk = (len - sent < avail) ? (uint32_t)(len - sent) : avail;
        int frag = g_nemesis_fragment_bytes;
        if (frag > 0 && chunk > (uint32_t)frag) {
            chunk = (uint32_t)frag;
        }
        memcpy(s->send_buf + s->tx_offset, p + sent, chunk);

        struct ibv_sge sge = {
            .addr = (uint64_t)(uintptr_t)(s->send_buf + s->tx_offset),
            .length = chunk,
            .lkey = s->send_mr->lkey
        };
        struct ibv_send_wr wr;
        struct ibv_send_wr *bad = NULL;
        memset(&wr, 0, sizeof(wr));
        wr.sg_list = &sge;
        wr.num_sge = 1;
        wr.opcode = IBV_WR_RDMA_WRITE_WITH_IMM;
        wr.imm_data = htonl(chunk);
        wr.wr.rdma.remote_addr = s->remote_tx_addr + s->tx_offset;
        wr.wr.rdma.rkey = s->tx_rkey;
        wr.send_flags = ((++s->send_ops & 63U) == 0 ? IBV_SEND_SIGNALED : 0) |
                        (chunk <= s->max_inline ? IBV_SEND_INLINE : 0);

        if (ibv_post_send(s->cm_id->qp, &wr, &bad) != 0) {
            return -1;
        }
        s->tx_offset += chunk;
        sent += chunk;
    }
    return 0;
}

/* Output batch buffer for pipelined responses */
typedef struct {
    uint8_t *buf;
    size_t len;
    size_t cap;
} outbuf_t;

static void out_append(outbuf_t *ob, const void *data, size_t n) {
    if (ob->len + n > ob->cap) {
        size_t ncap = ob->cap ? ob->cap * 2 : 65536;
        while (ncap < ob->len + n) ncap *= 2;
        ob->buf = realloc(ob->buf, ncap);
        ob->cap = ncap;
    }
    memcpy(ob->buf + ob->len, data, n);
    ob->len += n;
}

static void out_str(outbuf_t *ob, const char *s) {
    out_append(ob, s, strlen(s));
}

static void out_bulk(outbuf_t *ob, const char *data, size_t len) {
    char hdr[32];
    int hlen = snprintf(hdr, sizeof(hdr), "$%zu\r\n", len);
    out_append(ob, hdr, (size_t)hlen);
    out_append(ob, data, len);
    out_append(ob, "\r\n", 2);
}

/* Parse one RESP array or inline command from buf[0..len]. Returns bytes consumed, 0 if incomplete, -1 on error */
typedef struct {
    const char *ptr;
    size_t len;
} arg_t;

static ssize_t parse_resp_cmd(const uint8_t *buf, size_t len, arg_t *args, int max_args, int *out_argc) {
    if (len == 0) return 0;
    if (buf[0] != '*') {
        /* Inline command */
        const uint8_t *nl = memchr(buf, '\n', len);
        if (!nl) return 0;
        size_t line_len = (size_t)(nl - buf);
        size_t end = (line_len > 0 && buf[line_len - 1] == '\r') ? line_len - 1 : line_len;
        int argc = 0;
        size_t i = 0;
        while (i < end && argc < max_args) {
            while (i < end && buf[i] == ' ') i++;
            if (i >= end) break;
            size_t start = i;
            while (i < end && buf[i] != ' ') i++;
            args[argc].ptr = (const char *)(buf + start);
            args[argc].len = i - start;
            argc++;
        }
        *out_argc = argc;
        return (ssize_t)(line_len + 1);
    }

    const uint8_t *crlf = memmem(buf, len, "\r\n", 2);
    if (!crlf) return 0;
    int argc = (int)strtol((const char *)(buf + 1), NULL, 10);
    if (argc <= 0 || argc > max_args) return -1;
    size_t pos = (size_t)(crlf - buf) + 2;

    for (int i = 0; i < argc; i++) {
        if (pos >= len) return 0;
        if (buf[pos] != '$') return -1;
        const uint8_t *ec = memmem(buf + pos, len - pos, "\r\n", 2);
        if (!ec) return 0;
        long blen = strtol((const char *)(buf + pos + 1), NULL, 10);
        if (blen < 0) return -1;
        pos = (size_t)(ec - buf) + 2;
        if (pos + (size_t)blen + 2 > len) return 0;
        args[i].ptr = (const char *)(buf + pos);
        args[i].len = (size_t)blen;
        pos += (size_t)blen + 2;
    }
    *out_argc = argc;
    return (ssize_t)pos;
}

static int arg_eq(arg_t a, const char *lit) {
    size_t n = strlen(lit);
    return a.len == n && strncasecmp(a.ptr, lit, n) == 0;
}

static int maybe_redirect_key(const arg_t *key, outbuf_t *ob) {
    char moved[96];
    char ask[96];
    pthread_mutex_lock(&g_nemesis_mu);
    memcpy(moved, g_moved_target, sizeof(moved));
    memcpy(ask, g_ask_target, sizeof(ask));
    pthread_mutex_unlock(&g_nemesis_mu);

    if (moved[0] != '\0' && key->len >= 6 && memcmp(key->ptr, "moved:", 6) == 0) {
        uint16_t slot = calc_key_slot(key->ptr, key->len);
        char resp[160];
        snprintf(resp, sizeof(resp), "-MOVED %u %s\r\n", (unsigned)slot, moved);
        out_str(ob, resp);
        return 1;
    }
    if (ask[0] != '\0' && key->len >= 4 && memcmp(key->ptr, "ask:", 4) == 0) {
        uint16_t slot = calc_key_slot(key->ptr, key->len);
        char resp[160];
        snprintf(resp, sizeof(resp), "-ASK %u %s\r\n", (unsigned)slot, ask);
        out_str(ob, resp);
        return 1;
    }
    return 0;
}

static void exec_cmd(client_sess_t *s, arg_t *args, int argc, outbuf_t *ob) {
    if (argc == 0) return;

    /* Jepsen Nemesis fault-injection control plane */
    if (arg_eq(args[0], "NEMESIS") && argc >= 2) {
        if (arg_eq(args[1], "FRAGMENT") && argc >= 3) {
            g_nemesis_fragment_bytes = atoi(args[2].ptr);
            out_str(ob, "+OK\r\n");
            return;
        } else if (arg_eq(args[1], "DELAY") && argc >= 3) {
            g_nemesis_delay_us = atoi(args[2].ptr);
            out_str(ob, "+OK\r\n");
            return;
        } else if (arg_eq(args[1], "DROP_NEXT") && argc >= 3) {
            s->drop_countdown = atoi(args[2].ptr);
            out_str(ob, "+OK\r\n");
            return;
        } else if (arg_eq(args[1], "DROP_ALL")) {
            g_nemesis_drop_epoch++;
            /* Keep the nemesis control connection alive! */
            s->drop_epoch_seen = g_nemesis_drop_epoch;
            out_str(ob, "+OK\r\n");
            return;
        } else if (arg_eq(args[1], "MOVED") && argc >= 3) {
            pthread_mutex_lock(&g_nemesis_mu);
            size_t n = args[2].len < sizeof(g_moved_target) - 1 ? args[2].len : sizeof(g_moved_target) - 1;
            memcpy(g_moved_target, args[2].ptr, n);
            g_moved_target[n] = '\0';
            pthread_mutex_unlock(&g_nemesis_mu);
            out_str(ob, "+OK\r\n");
            return;
        } else if (arg_eq(args[1], "ASK") && argc >= 3) {
            pthread_mutex_lock(&g_nemesis_mu);
            size_t n = args[2].len < sizeof(g_ask_target) - 1 ? args[2].len : sizeof(g_ask_target) - 1;
            memcpy(g_ask_target, args[2].ptr, n);
            g_ask_target[n] = '\0';
            pthread_mutex_unlock(&g_nemesis_mu);
            out_str(ob, "+OK\r\n");
            return;
        } else if (arg_eq(args[1], "CLEAR_REDIRECT")) {
            pthread_mutex_lock(&g_nemesis_mu);
            g_moved_target[0] = '\0';
            g_ask_target[0] = '\0';
            pthread_mutex_unlock(&g_nemesis_mu);
            out_str(ob, "+OK\r\n");
            return;
        } else if (arg_eq(args[1], "FLUSHALL")) {
            kv_flushall();
            out_str(ob, "+OK\r\n");
            return;
        }
    }

    if (s->drop_countdown > 0) {
        s->drop_countdown--;
        if (s->drop_countdown == 0) {
            /* Abrupt mid-flight QP sever WITHOUT sending a reply! */
            s->disconnected = 1;
            return;
        }
    }

    if (g_nemesis_delay_us > 0) {
        usleep((useconds_t)g_nemesis_delay_us);
    }

    if (argc >= 2 &&
        (arg_eq(args[0], "GET") || arg_eq(args[0], "SET") || arg_eq(args[0], "DEL") ||
         arg_eq(args[0], "INCR") || arg_eq(args[0], "INCRBY") || arg_eq(args[0], "HSET") ||
         arg_eq(args[0], "HGET"))) {
        if (maybe_redirect_key(&args[1], ob)) {
            return;
        }
    }

    if (arg_eq(args[0], "PING")) {
        if (argc >= 2) {
            out_bulk(ob, args[1].ptr, args[1].len);
        } else {
            out_str(ob, "+PONG\r\n");
        }
    } else if (arg_eq(args[0], "ECHO") && argc >= 2) {
        out_bulk(ob, args[1].ptr, args[1].len);
    } else if (arg_eq(args[0], "SET") && argc >= 3) {
        int nx = 0, xx = 0;
        for (int i = 3; i < argc; i++) {
            if (arg_eq(args[i], "NX")) nx = 1;
            else if (arg_eq(args[i], "XX")) xx = 1;
        }
        if (kv_set_cond(args[1].ptr, args[1].len, args[2].ptr, args[2].len, nx, xx)) {
            out_str(ob, "+OK\r\n");
        } else {
            out_str(ob, s->resp_proto == 3 ? "_\r\n" : "$-1\r\n");
        }
    } else if (arg_eq(args[0], "MSET") && argc >= 3 && (argc % 2) == 1) {
        for (int i = 1; i < argc; i += 2) {
            kv_set(args[i].ptr, args[i].len, args[i + 1].ptr, args[i + 1].len);
        }
        out_str(ob, "+OK\r\n");
    } else if (arg_eq(args[0], "EXISTS") && argc >= 2) {
        int cnt = 0;
        for (int i = 1; i < argc; i++) {
            char *cur = NULL;
            size_t clen = 0;
            if (kv_get(args[i].ptr, args[i].len, &cur, &clen)) {
                cnt++;
                free(cur);
            }
        }
        char tmp[32];
        snprintf(tmp, sizeof(tmp), ":%d\r\n", cnt);
        out_str(ob, tmp);
    } else if ((arg_eq(args[0], "INCRBY") && argc >= 3) || (arg_eq(args[0], "DECR") && argc >= 2)) {
        long long delta = arg_eq(args[0], "DECR") ? -1 : strtoll(args[2].ptr, NULL, 10);
        long long n = kv_incrby(args[1].ptr, args[1].len, delta);
        char rbuf[40];
        snprintf(rbuf, sizeof(rbuf), ":%lld\r\n", n);
        out_str(ob, rbuf);
    } else if (arg_eq(args[0], "HSET") && argc >= 4) {
        int added = 0;
        for (int i = 2; i + 1 < argc; i += 2) {
            size_t cklen = 2 + args[1].len + 1 + args[i].len;
            char *ck = malloc(cklen);
            ck[0] = 'H'; ck[1] = ':';
            memcpy(ck + 2, args[1].ptr, args[1].len);
            ck[2 + args[1].len] = '\x1f';
            memcpy(ck + 3 + args[1].len, args[i].ptr, args[i].len);
            char *old = NULL;
            size_t olen = 0;
            int ex = kv_get(ck, cklen, &old, &olen);
            free(old);
            kv_set(ck, cklen, args[i + 1].ptr, args[i + 1].len);
            free(ck);
            if (!ex) added++;
        }
        char tmp[32];
        snprintf(tmp, sizeof(tmp), ":%d\r\n", added);
        out_str(ob, tmp);
    } else if (arg_eq(args[0], "HGET") && argc >= 3) {
        size_t cklen = 2 + args[1].len + 1 + args[2].len;
        char *ck = malloc(cklen);
        ck[0] = 'H'; ck[1] = ':';
        memcpy(ck + 2, args[1].ptr, args[1].len);
        ck[2 + args[1].len] = '\x1f';
        memcpy(ck + 3 + args[1].len, args[2].ptr, args[2].len);
        char *val = NULL;
        size_t vlen = 0;
        int ex = kv_get(ck, cklen, &val, &vlen);
        free(ck);
        if (ex) {
            out_bulk(ob, val, vlen);
            free(val);
        } else {
            out_str(ob, s->resp_proto == 3 ? "_\r\n" : "$-1\r\n");
        }
    } else if (arg_eq(args[0], "HDEL") && argc >= 3) {
        int del = 0;
        for (int i = 2; i < argc; i++) {
            size_t cklen = 2 + args[1].len + 1 + args[i].len;
            char *ck = malloc(cklen);
            ck[0] = 'H'; ck[1] = ':';
            memcpy(ck + 2, args[1].ptr, args[1].len);
            ck[2 + args[1].len] = '\x1f';
            memcpy(ck + 3 + args[1].len, args[i].ptr, args[i].len);
            del += kv_del(ck, cklen);
            free(ck);
        }
        char tmp[32];
        snprintf(tmp, sizeof(tmp), ":%d\r\n", del);
        out_str(ob, tmp);
    } else if (arg_eq(args[0], "CLUSTER") && argc >= 2 && arg_eq(args[1], "SLOTS")) {
        char resp[256];
        snprintf(resp, sizeof(resp), "*1\r\n*3\r\n:0\r\n:16383\r\n*2\r\n$%zu\r\n%s\r\n:%d\r\n",
                 strlen(g_bind_ip), g_bind_ip, g_rdma_port);
        out_str(ob, resp);
    } else if (arg_eq(args[0], "SENTINEL") && argc >= 3 && arg_eq(args[1], "get-master-addr-by-name")) {
        char pbuf[16];
        int plen = snprintf(pbuf, sizeof(pbuf), "%d", g_rdma_port);
        char resp[256];
        snprintf(resp, sizeof(resp), "*2\r\n$%zu\r\n%s\r\n$%d\r\n%s\r\n",
                 strlen(g_bind_ip), g_bind_ip, plen, pbuf);
        out_str(ob, resp);
    } else if (arg_eq(args[0], "SUBSCRIBE") && argc >= 2) {
        for (int i = 1; i < argc; i++) {
            pubsub_add_sub(s, args[i].ptr, args[i].len, 0);
            out_str(ob, "*3\r\n$9\r\nsubscribe\r\n");
            out_bulk(ob, args[i].ptr, args[i].len);
            char cnt[32];
            snprintf(cnt, sizeof(cnt), ":%d\r\n", s->active_subs);
            out_str(ob, cnt);
        }
    } else if (arg_eq(args[0], "PSUBSCRIBE") && argc >= 2) {
        for (int i = 1; i < argc; i++) {
            pubsub_add_sub(s, args[i].ptr, args[i].len, 1);
            out_str(ob, "*3\r\n$10\r\npsubscribe\r\n");
            out_bulk(ob, args[i].ptr, args[i].len);
            char cnt[32];
            snprintf(cnt, sizeof(cnt), ":%d\r\n", s->active_subs);
            out_str(ob, cnt);
        }
    } else if (arg_eq(args[0], "UNSUBSCRIBE") && argc >= 2) {
        for (int i = 1; i < argc; i++) {
            pubsub_remove_sub(s, args[i].ptr, args[i].len);
            out_str(ob, "*3\r\n$11\r\nunsubscribe\r\n");
            out_bulk(ob, args[i].ptr, args[i].len);
            char cnt[32];
            snprintf(cnt, sizeof(cnt), ":%d\r\n", s->active_subs);
            out_str(ob, cnt);
        }
    } else if (arg_eq(args[0], "PUBLISH") && argc >= 3) {
        int delivered = pubsub_publish_msg(args[1].ptr, args[1].len, args[2].ptr, args[2].len);
        char tmp[32];
        snprintf(tmp, sizeof(tmp), ":%d\r\n", delivered);
        out_str(ob, tmp);
    } else if (arg_eq(args[0], "EXPIRE") && argc >= 3) {
        out_str(ob, ":1\r\n");
    } else if (arg_eq(args[0], "TTL") && argc >= 2) {
        out_str(ob, ":-1\r\n");
    } else if (arg_eq(args[0], "ASKING") || arg_eq(args[0], "MULTI") || arg_eq(args[0], "DISCARD")) {
        out_str(ob, "+OK\r\n");
    } else if (arg_eq(args[0], "EXEC")) {
        out_str(ob, "*0\r\n");
    } else if (arg_eq(args[0], "GET") && argc >= 2) {
        char *val = NULL;
        size_t vlen = 0;
        if (kv_get(args[1].ptr, args[1].len, &val, &vlen)) {
            out_bulk(ob, val, vlen);
            free(val);
        } else {
            out_str(ob, s->resp_proto == 3 ? "_\r\n" : "$-1\r\n");
        }
    } else if (arg_eq(args[0], "DEL") && argc >= 2) {
        int deleted = 0;
        for (int i = 1; i < argc; i++) {
            deleted += kv_del(args[i].ptr, args[i].len);
        }
        char tmp[32];
        snprintf(tmp, sizeof(tmp), ":%d\r\n", deleted);
        out_str(ob, tmp);
    } else if (arg_eq(args[0], "INCR") && argc >= 2) {
        long long n = kv_incrby(args[1].ptr, args[1].len, 1);
        char rbuf[40];
        snprintf(rbuf, sizeof(rbuf), ":%lld\r\n", n);
        out_str(ob, rbuf);
    } else if (arg_eq(args[0], "MGET") && argc >= 2) {
        char hdr[32];
        snprintf(hdr, sizeof(hdr), "*%d\r\n", argc - 1);
        out_str(ob, hdr);
        for (int i = 1; i < argc; i++) {
            char *val = NULL;
            size_t vlen = 0;
            if (kv_get(args[i].ptr, args[i].len, &val, &vlen)) {
                out_bulk(ob, val, vlen);
                free(val);
            } else {
                out_str(ob, s->resp_proto == 3 ? "_\r\n" : "$-1\r\n");
            }
        }
    } else if (arg_eq(args[0], "HELLO")) {
        int proto = 2;
        if (argc >= 2 && args[1].len == 1 && args[1].ptr[0] == '3') {
            proto = 3;
        }
        s->resp_proto = proto;
        if (proto == 3) {
            out_str(ob,
                    "%7\r\n"
                    "$6\r\nserver\r\n$6\r\nvalkey\r\n"
                    "$7\r\nversion\r\n$5\r\n9.0.0\r\n"
                    "$5\r\nproto\r\n:3\r\n"
                    "$2\r\nid\r\n:1\r\n"
                    "$4\r\nmode\r\n$10\r\nstandalone\r\n"
                    "$4\r\nrole\r\n$6\r\nmaster\r\n"
                    "$7\r\nmodules\r\n*0\r\n");
        } else {
            out_str(ob,
                    "*14\r\n"
                    "$6\r\nserver\r\n$6\r\nvalkey\r\n"
                    "$7\r\nversion\r\n$5\r\n9.0.0\r\n"
                    "$5\r\nproto\r\n:2\r\n"
                    "$2\r\nid\r\n:1\r\n"
                    "$4\r\nmode\r\n$10\r\nstandalone\r\n"
                    "$4\r\nrole\r\n$6\r\nmaster\r\n"
                    "$7\r\nmodules\r\n*0\r\n");
        }
    } else if (arg_eq(args[0], "CLIENT") || arg_eq(args[0], "SELECT") || arg_eq(args[0], "AUTH")) {
        out_str(ob, "+OK\r\n");
    } else if (arg_eq(args[0], "QUIT")) {
        out_str(ob, "+OK\r\n");
        s->graceful_close = 1;
        s->disconnected = 1;
    } else {
        out_str(ob, "-ERR unknown command\r\n");
    }
}

static void *client_thread(void *arg) {
    client_sess_t *s = (client_sess_t *)arg;
    outbuf_t ob = {0};
    arg_t args[64];

    if (send_register_rx(s) != 0) {
        goto cleanup;
    }

    int epfd = epoll_create1(EPOLL_CLOEXEC);
    int flags = fcntl(s->comp_ch->fd, F_GETFL);
    fcntl(s->comp_ch->fd, F_SETFL, flags | O_NONBLOCK);
    struct epoll_event ev = {.events = EPOLLIN, .data.fd = s->comp_ch->fd};
    epoll_ctl(epfd, EPOLL_CTL_ADD, s->comp_ch->fd, &ev);

    while (!s->disconnected && !g_stop) {
        if (s->drop_epoch_seen != g_nemesis_drop_epoch) {
            s->disconnected = 1;
            break;
        }
        if (poll_cq(s) != 0) break;

        /* Flush any Pub/Sub push messages queued by PUBLISH on other connections */
        if (s->push_len > 0) {
            pthread_mutex_lock(&s->push_mu);
            size_t plen = s->push_len;
            uint8_t *pbuf = NULL;
            if (plen > 0) {
                pbuf = malloc(plen);
                memcpy(pbuf, s->push_buf, plen);
                s->push_len = 0;
            }
            pthread_mutex_unlock(&s->push_mu);
            if (pbuf) {
                int wrc = rdma_write_all(s, pbuf, plen);
                free(pbuf);
                if (wrc != 0) break;
            }
        }

        if (s->recv_offset < s->rx_offset) {
            const uint8_t *data = s->recv_buf + s->recv_offset;
            size_t avail = s->rx_offset - s->recv_offset;
            size_t consumed_all = avail;

            /* Fast path: no leftover bytes in accumulator */
            const uint8_t *parse_buf = data;
            size_t parse_len = avail;
            int using_acc = 0;
            if (s->acc_len > 0) {
                if (s->acc_len + avail > s->acc_cap) {
                    s->acc_cap = (s->acc_len + avail) * 2;
                    s->acc = realloc(s->acc, s->acc_cap);
                }
                memcpy(s->acc + s->acc_len, data, avail);
                s->acc_len += avail;
                parse_buf = s->acc;
                parse_len = s->acc_len;
                using_acc = 1;
            }

            ob.len = 0;
            size_t pos = 0;
            while (pos < parse_len) {
                int argc = 0;
                ssize_t n = parse_resp_cmd(parse_buf + pos, parse_len - pos, args, 64, &argc);
                if (n == 0) break;
                if (n < 0) {
                    s->disconnected = 1;
                    break;
                }
                exec_cmd(s, args, argc, &ob);
                pos += (size_t)n;
            }

            size_t leftover = parse_len - pos;
            if (using_acc) {
                if (leftover > 0 && pos > 0) {
                    memmove(s->acc, s->acc + pos, leftover);
                }
                s->acc_len = leftover;
            } else if (leftover > 0) {
                if (leftover > s->acc_cap) {
                    s->acc_cap = leftover * 2;
                    s->acc = realloc(s->acc, s->acc_cap);
                }
                memcpy(s->acc, parse_buf + pos, leftover);
                s->acc_len = leftover;
            }

            s->recv_offset += (uint32_t)consumed_all;
            if (s->recv_offset == s->recv_length) {
                if (send_register_rx(s) != 0) break;
            }

            if (ob.len > 0) {
                if (rdma_write_all(s, ob.buf, ob.len) != 0) break;
            }
            continue;
        }

        if (g_busy_poll) {
            CPU_RELAX();
        } else {
            /* Brief spin (50 us) before parking in epoll */
            int got = 0;
            for (int k = 0; k < 500; k++) {
                if (poll_cq(s) != 0) {
                    s->disconnected = 1;
                    break;
                }
                if (s->recv_offset < s->rx_offset) {
                    got = 1;
                    break;
                }
                CPU_RELAX();
            }
            if (got || s->disconnected) continue;

            ibv_req_notify_cq(s->cq, 0);
            if (poll_cq(s) != 0) break;
            if (s->recv_offset < s->rx_offset) continue;

            struct epoll_event out_ev;
            int ne = epoll_wait(epfd, &out_ev, 1, s->active_subs > 0 ? 1 : 50);
            if (ne > 0) {
                struct ibv_cq *ev_cq = NULL;
                void *ev_ctx = NULL;
                unsigned int cnt = 0;
                while (s_rdma.ibv_get_cq_event(s->comp_ch, &ev_cq, &ev_ctx) == 0) cnt++;
                if (cnt > 0) s_rdma.ibv_ack_cq_events(s->cq, cnt);
            }
        }
    }

    close(epfd);
cleanup:
    if (s->graceful_close) {
        usleep(2000);
    }
    pubsub_remove_sub(s, NULL, 0);
    pthread_mutex_destroy(&s->push_mu);
    free(s->push_buf);
    free(ob.buf);
    free(s->acc);
    s_rdma.rdma_disconnect(s->cm_id);
    if (s->cm_id->qp) s_rdma.ibv_destroy_qp(s->cm_id->qp);
    if (s->cq) s_rdma.ibv_destroy_cq(s->cq);
    if (s->recv_mr) s_rdma.ibv_dereg_mr(s->recv_mr);
    if (s->send_mr) s_rdma.ibv_dereg_mr(s->send_mr);
    if (s->cmd_mr) s_rdma.ibv_dereg_mr(s->cmd_mr);
    free(s->recv_buf);
    free(s->send_buf);
    free(s->cmd_buf);
    if (s->comp_ch) s_rdma.ibv_destroy_comp_channel(s->comp_ch);
    if (s->pd) s_rdma.ibv_dealloc_pd(s->pd);
    s_rdma.rdma_destroy_id(s->cm_id);
    free(s);
    return NULL;
}

static client_sess_t *accept_client(struct rdma_cm_id *cm_id) {
    client_sess_t *s = calloc(1, sizeof(*s));
    pthread_mutex_init(&s->push_mu, NULL);
    s->cm_id = cm_id;
    s->resp_proto = 2;
    s->drop_epoch_seen = g_nemesis_drop_epoch;
    s->pd = s_rdma.ibv_alloc_pd(cm_id->verbs);
    s->comp_ch = s_rdma.ibv_create_comp_channel(cm_id->verbs);
    s->cq = s_rdma.ibv_create_cq(cm_id->verbs, MAX_WQE * 2, s, s->comp_ch, 0);
    ibv_req_notify_cq(s->cq, 0);

    struct ibv_qp_init_attr attr;
    memset(&attr, 0, sizeof(attr));
    attr.send_cq = s->cq;
    attr.recv_cq = s->cq;
    attr.qp_type = IBV_QPT_RC;
    attr.cap.max_send_wr = MAX_WQE;
    attr.cap.max_recv_wr = MAX_WQE;
    attr.cap.max_send_sge = 1;
    attr.cap.max_recv_sge = 1;
    attr.cap.max_inline_data = 256;
    if (s_rdma.rdma_create_qp(cm_id, s->pd, &attr) != 0) {
        attr.cap.max_inline_data = 0;
        if (s_rdma.rdma_create_qp(cm_id, s->pd, &attr) != 0) {
            fprintf(stderr, "Server: rdma_create_qp failed\n");
            free(s);
            return NULL;
        }
    }
    s->max_inline = attr.cap.max_inline_data;

    size_t cmd_sz = sizeof(rdma_cmd_t) * MAX_WQE * 2;
    if (posix_memalign((void **)&s->cmd_buf, 4096, cmd_sz) != 0) {
        fprintf(stderr, "Server: failed to allocate cmd_buf\n");
        free(s);
        return NULL;
    }
    memset(s->cmd_buf, 0, cmd_sz);
    s->cmd_mr = s_rdma.ibv_reg_mr(s->pd, s->cmd_buf, cmd_sz, IBV_ACCESS_LOCAL_WRITE);
    for (int i = 0; i < MAX_WQE; i++) post_recv(s, s->cmd_buf + i);
    for (int i = MAX_WQE; i < MAX_WQE * 2; i++) s->cmd_buf[i].keepalive.opcode = INVALID_OP;

    s->recv_length = DEFAULT_RX_LEN;
    if (posix_memalign((void **)&s->recv_buf, 4096, s->recv_length) != 0) {
        fprintf(stderr, "Server: failed to allocate recv_buf\n");
        free(s);
        return NULL;
    }
    memset(s->recv_buf, 0, s->recv_length);
    s->recv_mr = s_rdma.ibv_reg_mr(s->pd, s->recv_buf, s->recv_length,
                                   IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_READ | IBV_ACCESS_REMOTE_WRITE);

    cm_id->context = s;

    struct rdma_conn_param cp;
    memset(&cp, 0, sizeof(cp));
    cp.responder_resources = 1;
    cp.initiator_depth = 1;
    cp.retry_count = 7;
    cp.rnr_retry_count = 7;
    if (s_rdma.rdma_accept(cm_id, &cp) != 0) {
        fprintf(stderr, "Server: rdma_accept failed: %s\n", strerror(errno));
        return NULL;
    }
    return s;
}

static void *tcp_client_thread(void *arg) {
    int fd = *(int *)arg;
    free(arg);
    int one = 1;
    setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));

    /* Reuse the exact same RESP parser/executor as the RDMA path. */
    client_sess_t dummy;
    memset(&dummy, 0, sizeof(dummy));
    dummy.resp_proto = 2;

    uint8_t *buf = malloc(65536);
    size_t buf_len = 0;
    size_t buf_cap = 65536;
    outbuf_t ob = {0};
    arg_t args[64];

    while (!g_stop && !dummy.disconnected) {
        if (buf_cap - buf_len < 4096) {
            buf_cap *= 2;
            buf = realloc(buf, buf_cap);
        }
        ssize_t r = recv(fd, buf + buf_len, buf_cap - buf_len, 0);
        if (r <= 0) {
            break;
        }
        buf_len += (size_t)r;

        ob.len = 0;
        size_t pos = 0;
        while (pos < buf_len) {
            int argc = 0;
            ssize_t n = parse_resp_cmd(buf + pos, buf_len - pos, args, 64, &argc);
            if (n == 0) break;
            if (n < 0) {
                dummy.disconnected = 1;
                break;
            }
            exec_cmd(&dummy, args, argc, &ob);
            pos += (size_t)n;
        }

        if (pos > 0) {
            size_t rem = buf_len - pos;
            if (rem > 0) memmove(buf, buf + pos, rem);
            buf_len = rem;
        }

        if (ob.len > 0) {
            size_t sent = 0;
            while (sent < ob.len) {
                ssize_t w = send(fd, ob.buf + sent, ob.len - sent, MSG_NOSIGNAL);
                if (w <= 0) {
                    dummy.disconnected = 1;
                    break;
                }
                sent += (size_t)w;
            }
        }
    }

    free(ob.buf);
    free(buf);
    close(fd);
    return NULL;
}

typedef struct {
    char ip[64];
    int port;
} tcp_listen_cfg_t;

static void *tcp_accept_thread(void *arg) {
    tcp_listen_cfg_t *cfg = (tcp_listen_cfg_t *)arg;
    int lfd = socket(AF_INET, SOCK_STREAM, 0);
    if (lfd < 0) {
        free(cfg);
        return NULL;
    }
    int one = 1;
    setsockopt(lfd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));

    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_port = htons((uint16_t)cfg->port);
    inet_pton(AF_INET, cfg->ip, &addr.sin_addr);

    if (bind(lfd, (struct sockaddr *)&addr, sizeof(addr)) != 0 || listen(lfd, 64) != 0) {
        fprintf(stderr, "Server: TCP bind/listen(%s:%d) failed: %s\n", cfg->ip, cfg->port, strerror(errno));
        close(lfd);
        free(cfg);
        return NULL;
    }

    int flags = fcntl(lfd, F_GETFL);
    fcntl(lfd, F_SETFL, flags | O_NONBLOCK);
    int epfd = epoll_create1(EPOLL_CLOEXEC);
    struct epoll_event ev = {.events = EPOLLIN, .data.fd = lfd};
    epoll_ctl(epfd, EPOLL_CTL_ADD, lfd, &ev);

    while (!g_stop) {
        struct epoll_event out;
        if (epoll_wait(epfd, &out, 1, 200) <= 0) continue;
        for (;;) {
            int cfd = accept(lfd, NULL, NULL);
            if (cfd < 0) break;
            int *pfd = malloc(sizeof(int));
            *pfd = cfd;
            pthread_t tid;
            pthread_create(&tid, NULL, tcp_client_thread, pfd);
            pthread_detach(tid);
        }
    }

    close(epfd);
    close(lfd);
    free(cfg);
    return NULL;
}

int main(int argc, char **argv) {
    if (argc < 3) {
        fprintf(stderr, "Usage: %s <bind_ip> <port> [--busy-poll] [--tcp-port <port>]\n", argv[0]);
        return 1;
    }
    const char *bind_ip = argv[1];
    const char *port_str = argv[2];
    snprintf(g_bind_ip, sizeof(g_bind_ip), "%s", bind_ip);
    g_rdma_port = atoi(port_str);
    int tcp_port = 0;
    for (int i = 3; i < argc; i++) {
        if (strcmp(argv[i], "--busy-poll") == 0) g_busy_poll = 1;
        else if (strcmp(argv[i], "--tcp-port") == 0 && i + 1 < argc) tcp_port = atoi(argv[++i]);
        else if (strcmp(argv[i], "--moved-target") == 0 && i + 1 < argc) snprintf(g_moved_target, sizeof(g_moved_target), "%s", argv[++i]);
        else if (strcmp(argv[i], "--ask-target") == 0 && i + 1 < argc) snprintf(g_ask_target, sizeof(g_ask_target), "%s", argv[++i]);
    }

    if (tcp_port > 0) {
        tcp_listen_cfg_t *cfg = calloc(1, sizeof(*cfg));
        snprintf(cfg->ip, sizeof(cfg->ip), "%s", bind_ip);
        cfg->port = tcp_port;
        pthread_t tid;
        pthread_create(&tid, NULL, tcp_accept_thread, cfg);
        pthread_detach(tid);
    }

    signal(SIGINT, on_signal);
    signal(SIGTERM, on_signal);
    signal(SIGPIPE, SIG_IGN);

    if (load_syms() != 0) return 1;

    struct rdma_event_channel *ec = s_rdma.rdma_create_event_channel();
    struct rdma_cm_id *listen_id = NULL;
    if (!ec || s_rdma.rdma_create_id(ec, &listen_id, NULL, RDMA_PS_TCP) != 0) {
        fprintf(stderr, "Server: failed to create CM channel/id\n");
        return 1;
    }

    struct rdma_addrinfo hints, *res = NULL;
    memset(&hints, 0, sizeof(hints));
    hints.ai_flags = RAI_PASSIVE;
    hints.ai_port_space = RDMA_PS_TCP;
    if (s_rdma.rdma_getaddrinfo(bind_ip, port_str, &hints, &res) != 0) {
        fprintf(stderr, "Server: rdma_getaddrinfo(%s:%s) failed: %s\n", bind_ip, port_str, strerror(errno));
        return 1;
    }
    if (s_rdma.rdma_bind_addr(listen_id, res->ai_src_addr) != 0) {
        fprintf(stderr, "Server: rdma_bind_addr(%s:%s) failed: %s\n", bind_ip, port_str, strerror(errno));
        return 1;
    }
    s_rdma.rdma_freeaddrinfo(res);

    if (s_rdma.rdma_listen(listen_id, 64) != 0) {
        fprintf(stderr, "Server: rdma_listen failed: %s\n", strerror(errno));
        return 1;
    }

    int flags = fcntl(ec->fd, F_GETFL);
    fcntl(ec->fd, F_SETFL, flags | O_NONBLOCK);
    int epfd = epoll_create1(EPOLL_CLOEXEC);
    struct epoll_event ev = {.events = EPOLLIN, .data.fd = ec->fd};
    epoll_ctl(epfd, EPOLL_CTL_ADD, ec->fd, &ev);

    printf("RDMA_VALKEY_SERVER_READY %s:%s busy_poll=%d\n", bind_ip, port_str, g_busy_poll);
    fflush(stdout);

    while (!g_stop) {
        struct epoll_event out;
        int n = epoll_wait(epfd, &out, 1, 200);
        if (n <= 0) continue;

        struct rdma_cm_event *cm_ev = NULL;
        while (s_rdma.rdma_get_cm_event(ec, &cm_ev) == 0) {
            enum rdma_cm_event_type type = cm_ev->event;
            struct rdma_cm_id *id = cm_ev->id;
            s_rdma.rdma_ack_cm_event(cm_ev);

            if (type == RDMA_CM_EVENT_CONNECT_REQUEST) {
                accept_client(id);
            } else if (type == RDMA_CM_EVENT_ESTABLISHED) {
                client_sess_t *s = (client_sess_t *)id->context;
                if (s) {
                    pthread_t tid;
                    pthread_create(&tid, NULL, client_thread, s);
                    pthread_detach(tid);
                }
            } else if (type == RDMA_CM_EVENT_DISCONNECTED) {
                client_sess_t *s = (client_sess_t *)id->context;
                if (s) s->disconnected = 1;
            }
        }
    }

    close(epfd);
    s_rdma.rdma_destroy_id(listen_id);
    s_rdma.rdma_destroy_event_channel(ec);
    return 0;
}
