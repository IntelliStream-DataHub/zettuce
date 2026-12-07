/*-------------------------------------------------------------------------
 *
 * valkey_rdma_resp.c
 *      C-side zero-copy RESP2/RESP3 command & pipelined batch engine over RDMA.
 *
 * BIG PICTURE
 * -----------
 * This module sits directly on top of valkey_rdma_ffm.c and performs all RESP
 * wire encoding, RDMA TX/RX buffer management, boundary reassembly, and RESP
 * reply parsing in C. Java callers interact through flat 32-byte
 * valkey_rdma_reply_t structs and zero-copy MemorySegment slices.
 *
 * Key design choices:
 *   1. Zero per-command heap allocation: Every valkey_rdma_engine_t owns a
 *      reusable bump allocator (`arena_buf`) for container arrays/maps and
 *      stable copies of replies that span RX MR wraps. The arena resets to
 *      offset 0 at the start of every command or batch.
 *   2. Direct TX MR encoding: Commands encode straight into send_buf + tx_offset
 *      whenever contiguous space suffices, falling back transparently to a
 *      reusable overflow staging buffer (`tx_staging`) for commands crossing
 *      the end of the remote RX buffer.
 *   3. Direct RX MR parsing: Replies are parsed in-place from recv_buf without
 *      copying when a reply fits cleanly in recv_buf; boundary-spanning replies
 *      automatically spill trailing bytes into `rx_boundary` so
 *      valkey_rdma_rx_consume() can trigger RegisterXferMemory and resume.
 *   4. Single-doorbell pipelining: batch_add_* appends directly into send_buf
 *      (updating pending_tx_bytes) and batch_exec() flushes the entire batch
 *      in ONE valkey_rdma_tx_commit_and_poll() doorbell.
 *
 *-------------------------------------------------------------------------
 */

#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include "valkey_rdma_resp.h"
#include "valkey_rdma_internal.h"

#include <errno.h>
#include <limits.h>
#include <locale.h>
#include <pthread.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>
#include <sys/epoll.h>
#include <time.h>
#include <unistd.h>

#ifndef LIKELY
#define LIKELY(x)   __builtin_expect(!!(x), 1)
#endif
#ifndef UNLIKELY
#define UNLIKELY(x) __builtin_expect(!!(x), 0)
#endif

#define FAST_SPIN_ITERS      2048
#define INITIAL_ARENA_CAP    (64U * 1024U)
#define INITIAL_STAGING_CAP  (64U * 1024U)
#define INITIAL_BOUNDARY_CAP (64U * 1024U)
#define MAX_RESP_DEPTH       64
#define MAX_BULK_LEN         (512U * 1024U * 1024U)
#define MAX_CMD_BYTES        (512ULL * 1024ULL * 1024ULL)
#define MAX_CONTAINER_ELEMS  (4U * 1024U * 1024U)

static inline int64_t resp_monotonic_ms(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (int64_t)ts.tv_sec * 1000LL + (int64_t)(ts.tv_nsec / 1000000LL);
}

/*
 * Cached POSIX "C" locale for locale-independent RESP3 double parsing (CE-6).
 * Calling strtod() directly breaks whenever a host runtime (e.g. JVM) sets a
 * comma-decimal locale such as nb_NO.utf8 or de_DE.utf8.
 */
static pthread_once_t g_resp_c_locale_once = PTHREAD_ONCE_INIT;
static locale_t g_resp_c_locale = (locale_t)0;

static void resp_init_c_locale(void) {
    g_resp_c_locale = newlocale(LC_NUMERIC_MASK, "C", (locale_t)0);
}

static double resp_parse_double_c_locale(const char *s) {
    pthread_once(&g_resp_c_locale_once, resp_init_c_locale);
    if (g_resp_c_locale != (locale_t)0) {
        return strtod_l(s, NULL, g_resp_c_locale);
    }
    return strtod(s, NULL);
}

/*
 * Saved command copy for deferred session tracking (inside a pipelined batch
 * or queued inside MULTI before EXEC commits).
 */
typedef struct tracked_cmd {
    uint32_t index;     /* batch index (for batch) or EXEC reply index (for MULTI) */
    int32_t argc;
    char **argv;
    uint32_t *lens;
} tracked_cmd_t;

typedef struct tracked_cmd_list {
    tracked_cmd_t *items;
    size_t count;
    size_t cap;
} tracked_cmd_list_t;

/*
 * Pointer-stable slab chunk for the reusable bump arena.
 * Existing chunks are NEVER realloc'd, so pointers returned into earlier
 * allocations (e.g. parent array elements while parsing nested children)
 * remain valid for the lifetime of the command or batch.
 */
typedef struct arena_chunk {
    struct arena_chunk *next;
    size_t cap;
    size_t used;
    uint8_t data[];
} arena_chunk_t;

typedef struct arena_mark {
    arena_chunk_t *chunk;
    size_t used;
} arena_mark_t;

struct valkey_rdma_engine {
    valkey_rdma_conn_t *conn;
    pthread_mutex_t interrupt_mu;
    uint64_t interrupt_epoch;
    int32_t io_timeout_ms;
    int32_t busy_poll;
    int32_t spin_us;

    /* Pointer-stable reusable bump arena (head chunk kept across commands). */
    arena_chunk_t *arena_head;
    arena_chunk_t *arena_cur;

    /* Fallback staging buffer when a command overflows contiguous TX MR space. */
    uint8_t *tx_staging;
    size_t tx_staging_cap;

    /* Boundary buffer when a single RESP reply straddles recv_buf[recv_length]. */
    uint8_t *rx_boundary;
    size_t rx_boundary_pos;
    size_t rx_boundary_len;
    size_t rx_boundary_cap;

    /* Active batch/pipeline state. */
    uint32_t batch_count;
    uint32_t batch_tx_bytes;
    int32_t batch_flushed;
    tracked_cmd_list_t batch_tracked;
    valkey_rdma_reply_t *batch_replies_out;
    uint32_t batch_replies_parsed;
    uint32_t batch_replies_copied;

    /* Reconnect endpoint & transport configuration (heap-owned, no silent truncation). */
    char *host;
    int32_t port;
    char *src_addr;
    uint32_t rx_buf_size;
    int32_t connect_timeout_ms;
    int32_t transport;
    int32_t tcp_fallback_port;
    vk_tls_owned_t tls;

    /* Session state automatically replayed on valkey_rdma_engine_reconnect(). */
    char *auth_user;
    size_t auth_user_len;
    char *auth_pass;
    size_t auth_pass_len;
    int32_t has_auth;
    valkey_rdma_cred_cb_t cred_cb;
    void *cred_ctx;
    int32_t db_index;
    int32_t resp_version;
    char *client_name;
    size_t client_name_len;
    int32_t readonly_mode;
    int32_t in_transaction;
    int32_t has_watch;
    int32_t subscribed_std;   /* SUBSCRIBE / PSUBSCRIBE */
    int32_t subscribed_shard; /* SSUBSCRIBE */
    int32_t session_changed;
    uint32_t tx_queued_count;
    tracked_cmd_list_t tx_tracked;

    /* Retry policy & backoff. */
    int32_t retry_policy;
    int32_t max_retries;
    int32_t base_backoff_ms;
    uint64_t rng_state;

    /* Cumulative observability metrics (preserved across reconnects). */
    uint64_t saved_tx_bytes;
    uint64_t saved_rx_bytes;
    uint64_t saved_tx_ops;
    uint64_t saved_rx_wraps;
    uint64_t saved_cq_errors;
    uint64_t m_commands_total;
    uint64_t m_commands_failed;
    uint64_t m_reconnects;
    uint64_t m_retries;

    /* Optional callback for unsolicited RESP3 Push frames (e.g. CLIENT TRACKING). */
    valkey_rdma_push_cb_t push_cb;
    void *push_ctx;

    /* FIFO queue of Pub/Sub messages buffered during subscribe/unsubscribe/publish (CB-1). */
    struct {
        int32_t kind;
        char *channel;
        uint32_t channel_len;
        char *pattern;
        uint32_t pattern_len;
        char *payload;
        uint32_t payload_len;
        int64_t sub_count;
    } *pubsub_queue;
    size_t pubsub_q_head;
    size_t pubsub_q_count;
    size_t pubsub_q_cap;

    char last_error[256];
};

static void pubsub_queue_clear(valkey_rdma_engine_t *eng) {
    if (!eng || !eng->pubsub_queue) return;
    for (size_t i = 0; i < eng->pubsub_q_count; i++) {
        size_t idx = (eng->pubsub_q_head + i) % eng->pubsub_q_cap;
        free(eng->pubsub_queue[idx].channel);
        free(eng->pubsub_queue[idx].pattern);
        free(eng->pubsub_queue[idx].payload);
    }
    eng->pubsub_q_head = 0;
    eng->pubsub_q_count = 0;
}

static void pubsub_queue_free(valkey_rdma_engine_t *eng) {
    if (!eng) return;
    pubsub_queue_clear(eng);
    free(eng->pubsub_queue);
    eng->pubsub_queue = NULL;
    eng->pubsub_q_cap = 0;
}

static void eng_set_error(valkey_rdma_engine_t *eng, const char *fmt, ...) {
    if (!eng) {
        return;
    }
    va_list ap;
    va_start(ap, fmt);
    vsnprintf(eng->last_error, sizeof(eng->last_error), fmt, ap);
    va_end(ap);
}

/*-------------------------------------------------------------------------
 * Pointer-Stable Slab Bump Arena (zero malloc/free on steady-state commands)
 *-------------------------------------------------------------------------
 */

static arena_chunk_t *arena_chunk_new(size_t cap) {
    arena_chunk_t *c = (arena_chunk_t *)malloc(sizeof(arena_chunk_t) + cap);
    if (!c) {
        return NULL;
    }
    c->next = NULL;
    c->cap = cap;
    c->used = 0;
    return c;
}

static void arena_free_tail(arena_chunk_t *from) {
    arena_chunk_t *c = from;
    while (c) {
        arena_chunk_t *next = c->next;
        free(c);
        c = next;
    }
}

void valkey_rdma_engine_reset_arena(valkey_rdma_engine_t *eng) {
    if (!eng || !eng->arena_head) {
        return;
    }
    if (UNLIKELY(eng->arena_head->next != NULL)) {
        arena_free_tail(eng->arena_head->next);
        eng->arena_head->next = NULL;
    }
    eng->arena_head->used = 0;
    eng->arena_cur = eng->arena_head;
}

static inline arena_mark_t arena_save(const valkey_rdma_engine_t *eng) {
    arena_mark_t m;
    m.chunk = eng->arena_cur;
    m.used = eng->arena_cur ? eng->arena_cur->used : 0;
    return m;
}

static inline void arena_restore(valkey_rdma_engine_t *eng, arena_mark_t m) {
    if (!m.chunk) {
        return;
    }
    if (UNLIKELY(m.chunk->next != NULL)) {
        arena_free_tail(m.chunk->next);
        m.chunk->next = NULL;
    }
    m.chunk->used = m.used;
    eng->arena_cur = m.chunk;
}

static void *arena_alloc(valkey_rdma_engine_t *eng, size_t size, size_t align) {
    if (UNLIKELY(!eng->arena_cur)) {
        eng->arena_head = arena_chunk_new(INITIAL_ARENA_CAP);
        eng->arena_cur = eng->arena_head;
        if (!eng->arena_cur) {
            return NULL;
        }
    }
    arena_chunk_t *c = eng->arena_cur;
    size_t aligned = (c->used + (align - 1U)) & ~(align - 1U);
    if (UNLIKELY(aligned > c->cap || size > c->cap - aligned)) {
        size_t ncap = c->cap * 2U;
        if (ncap < INITIAL_ARENA_CAP) ncap = INITIAL_ARENA_CAP;
        if (ncap < size + align) ncap = size + align;
        arena_chunk_t *nc = arena_chunk_new(ncap);
        if (!nc) {
            return NULL;
        }
        c->next = nc;
        eng->arena_cur = nc;
        c = nc;
        aligned = 0;
    }
    void *ptr = c->data + aligned;
    c->used = aligned + size;
    return ptr;
}

/*
 * Copy a string slice into the engine arena (plus NUL terminator) so callers
 * can safely hold pointers across RX buffer wraps inside a multi-reply batch.
 */
static const char *arena_copy_str(valkey_rdma_engine_t *eng, const uint8_t *src, uint32_t len) {
    char *dst = (char *)arena_alloc(eng, (size_t)len + 1U, 1);
    if (!dst) {
        return NULL;
    }
    if (len > 0) {
        memcpy(dst, src, len);
    }
    dst[len] = '\0';
    return dst;
}

/*-------------------------------------------------------------------------
 * Fast RESP Encoder Helpers
 *-------------------------------------------------------------------------
 */

static inline uint32_t u32_digits(uint32_t v) {
    if (v < 10U) return 1;
    if (v < 100U) return 2;
    if (v < 1000U) return 3;
    if (v < 10000U) return 4;
    if (v < 100000U) return 5;
    if (v < 1000000U) return 6;
    if (v < 10000000U) return 7;
    if (v < 100000000U) return 8;
    if (v < 1000000000U) return 9;
    return 10;
}

static inline uint8_t *write_u32(uint8_t *p, uint32_t v) {
    uint32_t d = u32_digits(v);
    uint8_t *end = p + d;
    uint8_t *cur = end;
    do {
        *--cur = (uint8_t)('0' + (v % 10U));
        v /= 10U;
    } while (v > 0);
    return end;
}

static inline uint32_t format_i64_buf(char buf[24], int64_t v) {
    int neg = v < 0;
    uint64_t u = neg ? ((uint64_t)(-(v + 1)) + 1ULL) : (uint64_t)v;
    char tmp[24];
    uint32_t n = 0;
    do {
        tmp[n++] = (char)('0' + (u % 10ULL));
        u /= 10ULL;
    } while (u > 0);
    uint32_t pos = 0;
    if (neg) {
        buf[pos++] = '-';
    }
    while (n > 0) {
        buf[pos++] = tmp[--n];
    }
    return pos;
}

static void resp_secure_wipe_free(char **ptr, size_t *len) {
    if (ptr && *ptr) {
        size_t n = (len && *len > 0) ? *len : strlen(*ptr);
        if (n > 0) {
            explicit_bzero(*ptr, n);
        }
        free(*ptr);
        *ptr = NULL;
    }
    if (len) {
        *len = 0;
    }
}

static int resp_replace_heap_bytes(char **dst, size_t *dst_len, const void *src, size_t len, int sensitive) {
    char *copy = NULL;
    if (src && len > 0) {
        copy = (char *)malloc(len + 1U);
        if (!copy) {
            return VALKEY_RDMA_FFM_ERR;
        }
        memcpy(copy, src, len);
        copy[len] = '\0';
    }
    if (sensitive) {
        resp_secure_wipe_free(dst, dst_len);
    } else {
        free(*dst);
        *dst = NULL;
        if (dst_len) *dst_len = 0;
    }
    *dst = copy;
    if (dst_len) {
        *dst_len = copy ? len : 0;
    }
    return VALKEY_RDMA_FFM_OK;
}

static void tracked_list_clear(tracked_cmd_list_t *list) {
    if (!list) return;
    for (size_t i = 0; i < list->count; i++) {
        tracked_cmd_t *tc = &list->items[i];
        for (int32_t a = 0; a < tc->argc; a++) {
            if (tc->argv[a]) {
                if (tc->lens[a] > 0) {
                    explicit_bzero(tc->argv[a], tc->lens[a]);
                }
                free(tc->argv[a]);
            }
        }
        free(tc->argv);
        free(tc->lens);
    }
    list->count = 0;
}

static void tracked_list_free(tracked_cmd_list_t *list) {
    if (!list) return;
    tracked_list_clear(list);
    free(list->items);
    list->items = NULL;
    list->cap = 0;
}

static int is_session_tracking_cmd(int32_t argc, const void *const *argv, const uint32_t *argv_lens) {
    if (argc <= 0 || !argv || !argv[0] || !argv_lens) {
        return 0;
    }
    const char *c = (const char *)argv[0];
    uint32_t n = argv_lens[0];
    return (n == 4  && strncasecmp(c, "AUTH", 4) == 0) ||
           (n == 6  && strncasecmp(c, "SELECT", 6) == 0) ||
           (n == 5  && strncasecmp(c, "HELLO", 5) == 0) ||
           (n == 6  && strncasecmp(c, "CLIENT", 6) == 0) ||
           (n == 5  && strncasecmp(c, "MULTI", 5) == 0) ||
           (n == 4  && strncasecmp(c, "EXEC", 4) == 0) ||
           (n == 7  && strncasecmp(c, "DISCARD", 7) == 0) ||
           (n == 5  && strncasecmp(c, "WATCH", 5) == 0) ||
           (n == 7  && strncasecmp(c, "UNWATCH", 7) == 0) ||
           (n == 5  && strncasecmp(c, "RESET", 5) == 0) ||
           (n == 9  && strncasecmp(c, "SUBSCRIBE", 9) == 0) ||
           (n == 10 && strncasecmp(c, "PSUBSCRIBE", 10) == 0) ||
           (n == 10 && strncasecmp(c, "SSUBSCRIBE", 10) == 0) ||
           (n == 11 && strncasecmp(c, "UNSUBSCRIBE", 11) == 0) ||
           (n == 12 && strncasecmp(c, "PUNSUBSCRIBE", 12) == 0) ||
           (n == 12 && strncasecmp(c, "SUNSUBSCRIBE", 12) == 0);
}

static int tracked_list_append(tracked_cmd_list_t *list,
                               uint32_t index,
                               int32_t argc,
                               const void *const *argv,
                               const uint32_t *argv_lens) {
    if (list->count >= list->cap) {
        size_t ncap = list->cap ? list->cap * 2U : 8U;
        tracked_cmd_t *ni = (tracked_cmd_t *)realloc(list->items, ncap * sizeof(*ni));
        if (!ni) {
            return VALKEY_RDMA_FFM_ERR;
        }
        list->items = ni;
        list->cap = ncap;
    }
    char **av = (char **)calloc((size_t)argc, sizeof(char *));
    uint32_t *ls = (uint32_t *)calloc((size_t)argc, sizeof(uint32_t));
    if (!av || !ls) {
        free(av);
        free(ls);
        return VALKEY_RDMA_FFM_ERR;
    }
    for (int32_t i = 0; i < argc; i++) {
        uint32_t len = argv_lens[i];
        ls[i] = len;
        av[i] = (char *)malloc((size_t)len + 1U);
        if (!av[i]) {
            for (int32_t j = 0; j < i; j++) {
                if (ls[j] > 0) explicit_bzero(av[j], ls[j]);
                free(av[j]);
            }
            free(av);
            free(ls);
            return VALKEY_RDMA_FFM_ERR;
        }
        if (len > 0 && argv[i]) {
            memcpy(av[i], argv[i], len);
        }
        av[i][len] = '\0';
    }
    tracked_cmd_t *slot = &list->items[list->count++];
    slot->index = index;
    slot->argc = argc;
    slot->argv = av;
    slot->lens = ls;
    return VALKEY_RDMA_FFM_OK;
}

/*
 * discard_pending_batch
 *      Drop any unsent queued batch bytes before starting a plain command or
 *      resetting a batch. If part of the abandoned batch was already flushed
 *      onto the wire, mark the connection disconnected so its unread replies
 *      cannot desynchronize later commands (CE-2).
 */
static void discard_pending_batch(valkey_rdma_engine_t *eng) {
    if (!eng) return;
    if (eng->batch_flushed && eng->conn) {
        valkey_rdma_mark_disconnected(eng->conn);
    }
    eng->batch_count = 0;
    eng->batch_tx_bytes = 0;
    eng->batch_flushed = 0;
    tracked_list_clear(&eng->batch_tracked);
}

static inline uint64_t bulk_encoded_len(uint32_t len) {
    return 1ULL + (uint64_t)u32_digits(len) + 2ULL + (uint64_t)len + 2ULL;
}

static inline uint8_t *write_bulk(uint8_t *p, const void *data, uint32_t len) {
    *p++ = '$';
    p = write_u32(p, len);
    *p++ = '\r';
    *p++ = '\n';
    if (len > 0) {
        memcpy(p, data, len);
        p += len;
    }
    *p++ = '\r';
    *p++ = '\n';
    return p;
}

/*
 * calc_resp_argv_len
 *      Compute exact RESP wire length in 64 bits and reject commands exceeding
 *      MAX_CMD_BYTES or containing NULL non-empty arguments (CE-3).
 *      Returns 0 on invalid/oversized command.
 */
static uint64_t calc_resp_argv_len(valkey_rdma_engine_t *eng,
                                   int32_t argc,
                                   const void *const *argv,
                                   const uint32_t *argv_lens) {
    if (UNLIKELY(argc <= 0 || !argv || !argv_lens)) {
        eng_set_error(eng, "RESP: invalid command arguments");
        return 0;
    }
    uint64_t total = 1ULL + (uint64_t)u32_digits((uint32_t)argc) + 2ULL;
    for (int32_t i = 0; i < argc; i++) {
        if (UNLIKELY(argv_lens[i] > 0 && argv[i] == NULL)) {
            eng_set_error(eng, "RESP: NULL argument pointer with non-zero length");
            return 0;
        }
        uint64_t blen = bulk_encoded_len(argv_lens[i]);
        if (UNLIKELY(blen > MAX_CMD_BYTES || total > MAX_CMD_BYTES - blen)) {
            eng_set_error(eng, "RESP: encoded command exceeds maximum size (%llu bytes)",
                          (unsigned long long)MAX_CMD_BYTES);
            return 0;
        }
        total += blen;
    }
    return total;
}

static uint32_t encode_resp_argv(uint8_t *dst,
                                 int32_t argc,
                                 const void *const *argv,
                                 const uint32_t *argv_lens) {
    uint8_t *p = dst;
    *p++ = '*';
    p = write_u32(p, (uint32_t)argc);
    *p++ = '\r';
    *p++ = '\n';
    for (int32_t i = 0; i < argc; i++) {
        p = write_bulk(p, argv[i], argv_lens[i]);
    }
    return (uint32_t)(p - dst);
}

static int ensure_tx_staging(valkey_rdma_engine_t *eng, size_t needed) {
    if (UNLIKELY(needed > MAX_CMD_BYTES)) {
        eng_set_error(eng, "RDMA engine: command size %zu exceeds maximum", needed);
        return VALKEY_RDMA_FFM_ERR;
    }
    if (LIKELY(eng->tx_staging_cap >= needed)) {
        return VALKEY_RDMA_FFM_OK;
    }
    size_t ncap = eng->tx_staging_cap ? eng->tx_staging_cap * 2 : INITIAL_STAGING_CAP;
    while (ncap < needed) {
        if (ncap > SIZE_MAX / 2U) {
            ncap = needed;
            break;
        }
        ncap *= 2;
    }
    uint8_t *nbuf = realloc(eng->tx_staging, ncap);
    if (!nbuf) {
        eng_set_error(eng, "RDMA engine: out of memory growing TX staging buffer");
        return VALKEY_RDMA_FFM_ERR;
    }
    eng->tx_staging = nbuf;
    eng->tx_staging_cap = ncap;
    return VALKEY_RDMA_FFM_OK;
}

static int ensure_rx_boundary(valkey_rdma_engine_t *eng, size_t needed) {
    if (LIKELY(eng->rx_boundary_cap >= needed)) {
        return VALKEY_RDMA_FFM_OK;
    }
    size_t ncap = eng->rx_boundary_cap ? eng->rx_boundary_cap * 2 : INITIAL_BOUNDARY_CAP;
    while (ncap < needed) {
        if (ncap > SIZE_MAX / 2U) {
            ncap = needed;
            break;
        }
        ncap *= 2;
    }
    uint8_t *nbuf = realloc(eng->rx_boundary, ncap);
    if (!nbuf) {
        eng_set_error(eng, "RDMA engine: out of memory growing RX boundary buffer");
        return VALKEY_RDMA_FFM_ERR;
    }
    eng->rx_boundary = nbuf;
    eng->rx_boundary_cap = ncap;
    return VALKEY_RDMA_FFM_OK;
}

/*
 * Obtain a contiguous pointer inside send_buf for `needed` bytes (accounting for
 * any queued batch_tx_bytes), or return NULL if the caller should stage through
 * tx_staging + valkey_rdma_write().
 */
static inline uint8_t *try_reserve_tx(valkey_rdma_engine_t *eng, uint64_t needed) {
    if (UNLIKELY(!eng || !eng->conn || needed > UINT32_MAX)) {
        return NULL;
    }
    valkey_rdma_state_t *st = (valkey_rdma_state_t *)eng->conn;
    if (UNLIKELY(!st->connected)) {
        return NULL;
    }
    uint64_t pos = (uint64_t)st->tx_offset + (uint64_t)eng->batch_tx_bytes;
    if (LIKELY(pos <= (uint64_t)st->tx_length && (uint64_t)st->tx_length - pos >= needed)) {
        return (uint8_t *)valkey_rdma_tx_base(eng->conn) + (uint32_t)pos;
    }
    if (eng->batch_tx_bytes == 0 && st->tx_offset == st->tx_length) {
        void *ptr = NULL;
        int64_t avail = valkey_rdma_tx_acquire(eng->conn, &ptr, eng->io_timeout_ms);
        if (avail >= (int64_t)needed) {
            return (uint8_t *)ptr;
        }
    }
    return NULL;
}

int32_t valkey_rdma_engine_send_raw(valkey_rdma_engine_t *eng, const void *data, uint32_t len) {
    if (UNLIKELY(!eng || !eng->conn)) {
        eng_set_error(eng, "connection is disconnected");
        return VALKEY_RDMA_FFM_EOF;
    }
    int64_t w = valkey_rdma_write(eng->conn, data, len, eng->io_timeout_ms);
    if (UNLIKELY(w != (int64_t)len)) {
        valkey_rdma_mark_disconnected(eng->conn);
        eng_set_error(eng, "RDMA write failed: %s", valkey_rdma_last_error(eng->conn));
        return w < 0 ? (int32_t)w : VALKEY_RDMA_FFM_ERR;
    }
    return VALKEY_RDMA_FFM_OK;
}

/*-------------------------------------------------------------------------
 * Zero-Copy RESP2/RESP3 Parser
 *-------------------------------------------------------------------------
 */

static inline const uint8_t *find_crlf(const uint8_t *buf, size_t start, size_t limit) {
    if (limit - start < 2) {
        return NULL;
    }
    const uint8_t *p = buf + start;
    const uint8_t *end = buf + limit - 1;
    /* Fast inline scan for short RESP headers/simple strings (+OK, +PONG, :1, $64). */
    const uint8_t *short_end = (size_t)(end - p) > 12U ? (p + 12U) : end;
    while (p < short_end) {
        if (*p == '\r' && p[1] == '\n') {
            return p;
        }
        p++;
    }
    while (p < end) {
        const uint8_t *cr = memchr(p, '\r', (size_t)(end - p));
        if (!cr) {
            return NULL;
        }
        if (cr[1] == '\n') {
            return cr;
        }
        p = cr + 1;
    }
    return NULL;
}

/*
 * parse_i64_strict
 *      Parse a signed base-10 64-bit integer from [p, end), rejecting empty
 *      inputs, non-digit characters (e.g. "$abc"), and 64-bit overflow (CE-10).
 *      Returns 1 on success, 0 on syntax/overflow error.
 */
static inline int parse_i64_strict(const uint8_t *p, const uint8_t *end, int allow_plus, int64_t *out) {
    if (UNLIKELY(p >= end)) {
        return 0;
    }
    int neg = 0;
    if (*p == '-') {
        neg = 1;
        p++;
        if (UNLIKELY(p >= end)) {
            return 0;
        }
    } else if (allow_plus && *p == '+') {
        p++;
        if (UNLIKELY(p >= end)) {
            return 0;
        }
    }
    uint64_t v = 0;
    uint64_t limit = neg ? ((uint64_t)INT64_MAX + 1ULL) : (uint64_t)INT64_MAX;
    while (p < end) {
        uint8_t ch = *p++;
        if (UNLIKELY(ch < '0' || ch > '9')) {
            return 0;
        }
        uint64_t d = (uint64_t)(ch - '0');
        if (UNLIKELY(v > (limit - d) / 10ULL)) {
            return 0;
        }
        v = v * 10ULL + d;
    }
    if (neg) {
        *out = (v == (uint64_t)INT64_MAX + 1ULL) ? INT64_MIN : -(int64_t)v;
    } else {
        *out = (int64_t)v;
    }
    return 1;
}

/*
 * arena_deep_copy_reply_strings
 *      Recursively copy all string/error payloads in a parsed reply (including
 *      nested arrays, maps, and push frames) from recv_buf into the engine
 *      arena before valkey_rdma_rx_consume() triggers RegisterXferMemory (CE-10).
 */
static int arena_deep_copy_reply_strings(valkey_rdma_engine_t *eng, valkey_rdma_reply_t *rep, int depth) {
    if (!rep || depth > MAX_RESP_DEPTH) {
        return VALKEY_RDMA_FFM_OK;
    }
    if (rep->type == VK_REPLY_STRING || rep->type == VK_REPLY_ERROR) {
        const char *copied = arena_copy_str(eng, (const uint8_t *)rep->ptr, rep->str_len);
        if (UNLIKELY(!copied)) {
            return VALKEY_RDMA_FFM_ERR;
        }
        rep->ptr = copied;
        return VALKEY_RDMA_FFM_OK;
    }
    if (rep->type == VK_REPLY_ARRAY || rep->type == VK_REPLY_PUSH || rep->type == VK_REPLY_MAP) {
        size_t n = (rep->type == VK_REPLY_MAP) ? ((size_t)rep->str_len * 2U) : (size_t)rep->str_len;
        valkey_rdma_reply_t *elems = (valkey_rdma_reply_t *)rep->ptr;
        if (elems) {
            for (size_t i = 0; i < n; i++) {
                if (UNLIKELY(arena_deep_copy_reply_strings(eng, &elems[i], depth + 1) != VALKEY_RDMA_FFM_OK)) {
                    return VALKEY_RDMA_FFM_ERR;
                }
            }
        }
    }
    return VALKEY_RDMA_FFM_OK;
}

/*
 * batch_persist_replies_to_arena
 *      Deep-copy any already-parsed batch replies whose string slices still
 *      point directly into `recv_buf` into the engine arena BEFORE a second
 *      network read or `valkey_rdma_rx_consume()` can reset/overwrite `recv_buf`.
 */
static int batch_persist_replies_to_arena(valkey_rdma_engine_t *eng) {
    if (LIKELY(!eng->batch_replies_out || eng->batch_replies_copied >= eng->batch_replies_parsed)) {
        return VALKEY_RDMA_FFM_OK;
    }
    for (uint32_t i = eng->batch_replies_copied; i < eng->batch_replies_parsed; i++) {
        if (UNLIKELY(arena_deep_copy_reply_strings(eng, &eng->batch_replies_out[i], 0) != VALKEY_RDMA_FFM_OK)) {
            return VALKEY_RDMA_FFM_ERR;
        }
    }
    eng->batch_replies_copied = eng->batch_replies_parsed;
    return VALKEY_RDMA_FFM_OK;
}

/*
 * parse_resp_frame
 *      Parse one complete RESP2/RESP3 frame from buf[start..limit).
 *      If `copy_strings` is non-zero, string slices are copied into the
 *      engine arena (needed when reading from rx_boundary or across batches).
 *
 * Returns:
 *   > 0 : next byte offset after the parsed frame
 *     0 : incomplete frame (need more bytes)
 *   < 0 : protocol error or OOM
 */
static ssize_t parse_resp_frame_depth(valkey_rdma_engine_t *eng,
                                      const uint8_t *buf,
                                      size_t start,
                                      size_t limit,
                                      int copy_strings,
                                      int depth,
                                      valkey_rdma_reply_t *out) {
    if (UNLIKELY(depth > MAX_RESP_DEPTH)) {
        eng_set_error(eng, "RESP: max nesting depth (%d) exceeded", MAX_RESP_DEPTH);
        return VALKEY_RDMA_FFM_ERR;
    }
    if (start >= limit) {
        return 0;
    }

    uint8_t type = buf[start];
    size_t pos = start + 1;

    switch (type) {
    case '+':
    case '-':
    case '(': {
        const uint8_t *crlf = find_crlf(buf, pos, limit);
        if (!crlf) return 0;
        uint32_t len = (uint32_t)(crlf - (buf + pos));
        if (out) {
            out->type = (type == '-') ? VK_REPLY_ERROR : VK_REPLY_STRING;
            out->str_len = len;
            out->integer = 0;
            out->dbl = 0.0;
            if (copy_strings) {
                out->ptr = arena_copy_str(eng, buf + pos, len);
                if (!out->ptr) return VALKEY_RDMA_FFM_ERR;
            } else {
                out->ptr = buf + pos;
            }
        }
        return (ssize_t)((size_t)(crlf - buf) + 2);
    }
    case ':': {
        const uint8_t *crlf = find_crlf(buf, pos, limit);
        if (!crlf) return 0;
        int64_t ival = 0;
        if (UNLIKELY(!parse_i64_strict(buf + pos, crlf, 1, &ival))) {
            eng_set_error(eng, "RESP: invalid integer frame");
            return VALKEY_RDMA_FFM_ERR;
        }
        if (out) {
            out->type = VK_REPLY_INTEGER;
            out->str_len = 0;
            out->integer = ival;
            out->ptr = NULL;
            out->dbl = 0.0;
        }
        return (ssize_t)((size_t)(crlf - buf) + 2);
    }
    case '$':
    case '!':
    case '=': {
        const uint8_t *crlf = find_crlf(buf, pos, limit);
        if (!crlf) return 0;
        int64_t blen = 0;
        if (UNLIKELY(!parse_i64_strict(buf + pos, crlf, 0, &blen))) {
            eng_set_error(eng, "RESP: invalid bulk length header");
            return VALKEY_RDMA_FFM_ERR;
        }
        size_t data_start = (size_t)(crlf - buf) + 2;
        if (blen == -1) {
            if (out) {
                memset(out, 0, sizeof(*out));
                out->type = VK_REPLY_NIL;
            }
            return (ssize_t)data_start;
        }
        if (UNLIKELY(blen < -1 || (uint64_t)blen > MAX_BULK_LEN)) {
            eng_set_error(eng, "RESP: bulk length %lld out of range", (long long)blen);
            return VALKEY_RDMA_FFM_ERR;
        }
        if (data_start > limit || (size_t)blen + 2U > limit - data_start) {
            return 0;
        }
        size_t data_end = data_start + (size_t)blen;
        if (UNLIKELY(buf[data_end] != '\r' || buf[data_end + 1] != '\n')) {
            eng_set_error(eng, "RESP: bulk payload missing trailing CRLF");
            return VALKEY_RDMA_FFM_ERR;
        }
        size_t payload_off = data_start;
        uint32_t payload_len = (uint32_t)blen;
        /* RESP3 verbatim string (`=`) starts with 4-byte encoding prefix e.g. "txt:" */
        if (type == '=' && payload_len >= 4U && buf[payload_off + 3U] == ':') {
            payload_off += 4U;
            payload_len -= 4U;
        }
        if (out) {
            out->type = (type == '!') ? VK_REPLY_ERROR : VK_REPLY_STRING;
            out->str_len = payload_len;
            out->integer = 0;
            out->dbl = 0.0;
            if (copy_strings) {
                out->ptr = arena_copy_str(eng, buf + payload_off, payload_len);
                if (!out->ptr) return VALKEY_RDMA_FFM_ERR;
            } else {
                out->ptr = buf + payload_off;
            }
        }
        return (ssize_t)(data_end + 2);
    }
    case '_': {
        const uint8_t *crlf = find_crlf(buf, pos, limit);
        if (!crlf) return 0;
        if (out) {
            memset(out, 0, sizeof(*out));
            out->type = VK_REPLY_NIL;
        }
        return (ssize_t)((size_t)(crlf - buf) + 2);
    }
    case '#': {
        const uint8_t *crlf = find_crlf(buf, pos, limit);
        if (!crlf) return 0;
        if (out) {
            memset(out, 0, sizeof(*out));
            out->type = VK_REPLY_BOOL;
            out->integer = (crlf > buf + pos && buf[pos] == 't') ? 1 : 0;
        }
        return (ssize_t)((size_t)(crlf - buf) + 2);
    }
    case ',': {
        const uint8_t *crlf = find_crlf(buf, pos, limit);
        if (!crlf) return 0;
        if (out) {
            char tmp[64];
            size_t len = (size_t)(crlf - (buf + pos));
            if (len >= sizeof(tmp)) len = sizeof(tmp) - 1;
            memcpy(tmp, buf + pos, len);
            tmp[len] = '\0';
            memset(out, 0, sizeof(*out));
            out->type = VK_REPLY_DOUBLE;
            out->dbl = resp_parse_double_c_locale(tmp);
        }
        return (ssize_t)((size_t)(crlf - buf) + 2);
    }
    case '|': {
        /* RESP3 out-of-band attributes map preceding an actual reply frame. */
        const uint8_t *crlf = find_crlf(buf, pos, limit);
        if (!crlf) return 0;
        int64_t count = 0;
        if (UNLIKELY(!parse_i64_strict(buf + pos, crlf, 0, &count))) {
            eng_set_error(eng, "RESP: invalid attribute count header");
            return VALKEY_RDMA_FFM_ERR;
        }
        size_t cur = (size_t)(crlf - buf) + 2;
        if (count < 0 || (uint64_t)count > MAX_CONTAINER_ELEMS / 2U) {
            eng_set_error(eng, "RESP: invalid attribute count %lld", (long long)count);
            return VALKEY_RDMA_FFM_ERR;
        }
        size_t total_elems = (size_t)count * 2U;
        for (size_t i = 0; i < total_elems; i++) {
            ssize_t next = parse_resp_frame_depth(eng, buf, cur, limit, 0, depth + 1, NULL);
            if (next <= 0) {
                return next;
            }
            cur = (size_t)next;
        }
        return parse_resp_frame_depth(eng, buf, cur, limit, copy_strings, depth + 1, out);
    }
    case '*':
    case '~':
    case '>':
    case '%': {
        const uint8_t *crlf = find_crlf(buf, pos, limit);
        if (!crlf) return 0;
        int64_t count = 0;
        if (UNLIKELY(!parse_i64_strict(buf + pos, crlf, 0, &count))) {
            eng_set_error(eng, "RESP: invalid container count header");
            return VALKEY_RDMA_FFM_ERR;
        }
        size_t cur = (size_t)(crlf - buf) + 2;
        if (count == -1) {
            if (out) {
                memset(out, 0, sizeof(*out));
                out->type = VK_REPLY_NIL;
            }
            return (ssize_t)cur;
        }
        int is_map = (type == '%');
        if (UNLIKELY(count < -1 || (uint64_t)count > (is_map ? MAX_CONTAINER_ELEMS / 2U : MAX_CONTAINER_ELEMS))) {
            eng_set_error(eng, "RESP: container count %lld out of range", (long long)count);
            return VALKEY_RDMA_FFM_ERR;
        }
        size_t total_elems = is_map ? (size_t)count * 2U : (size_t)count;
        /* Guard against allocating huge arrays before bytes even exist when fuzzing/streaming. */
        if (total_elems > 0 && cur < limit && total_elems > (limit - cur)) {
            /* Could still be incomplete; validate without allocating if clearly truncated. */
            if (limit - cur < total_elems) {
                return 0;
            }
        }
        valkey_rdma_reply_t *elems = NULL;
        if (out && total_elems > 0) {
            elems = (valkey_rdma_reply_t *)arena_alloc(eng, total_elems * sizeof(valkey_rdma_reply_t), 8);
            if (!elems) return VALKEY_RDMA_FFM_ERR;
        }
        for (size_t i = 0; i < total_elems; i++) {
            ssize_t next = parse_resp_frame_depth(
                eng, buf, cur, limit, copy_strings, depth + 1, elems ? &elems[i] : NULL);
            if (next <= 0) {
                return next;
            }
            cur = (size_t)next;
        }
        if (out) {
            out->type = is_map ? VK_REPLY_MAP : (type == '>' ? VK_REPLY_PUSH : VK_REPLY_ARRAY);
            out->str_len = (uint32_t)count;
            out->integer = 0;
            out->ptr = elems;
            out->dbl = 0.0;
        }
        return (ssize_t)cur;
    }
    default:
        eng_set_error(eng, "RESP: unexpected type byte 0x%02x", type);
        return VALKEY_RDMA_FFM_ERR;
    }
}

static inline ssize_t parse_resp_frame(valkey_rdma_engine_t *eng,
                                       const uint8_t *buf,
                                       size_t start,
                                       size_t limit,
                                       int copy_strings,
                                       valkey_rdma_reply_t *out) {
    return parse_resp_frame_depth(eng, buf, start, limit, copy_strings, 0, out);
}

/*
 * Wait until unread RX bytes > previous_avail.
 */
static int64_t wait_rx_bytes(valkey_rdma_engine_t *eng, uint32_t previous_avail, int32_t timeout_ms) {
    valkey_rdma_conn_t *c = eng->conn;
    valkey_rdma_state_t *st = (valkey_rdma_state_t *)c;
    int32_t eff_tmo = timeout_ms < 0 ? eng->io_timeout_ms : timeout_ms;

    if (previous_avail == 0) {
        if (st->recv_offset < st->rx_offset) {
            return (int64_t)(st->rx_offset - st->recv_offset);
        }
        if (UNLIKELY(valkey_rdma_conn_transport(c) != VALKEY_TRANSPORT_RDMA)) {
            return valkey_rdma_rx_wait(c, eff_tmo, 0);
        }
        if (eff_tmo == 0) {
            return valkey_rdma_rx_poll(c);
        }
        int64_t avail = valkey_rdma_rx_poll_spin(c, eng->busy_poll ? FAST_SPIN_ITERS : 256);
        if (avail != 0) {
            return avail;
        }
        if (eng->busy_poll) {
            return valkey_rdma_rx_wait(c, eff_tmo, 500);
        }
        return valkey_rdma_rx_wait(c, eff_tmo, eng->spin_us);
    }

    if (UNLIKELY(valkey_rdma_conn_transport(c) != VALKEY_TRANSPORT_RDMA)) {
        return valkey_rdma_tcp_rx_wait_more(c, previous_avail, eff_tmo);
    }

    if (eff_tmo == 0) {
        int64_t avail = valkey_rdma_rx_poll(c);
        return (avail < 0 || avail > (int64_t)previous_avail) ? avail : VALKEY_RDMA_FFM_TIMEOUT;
    }

    /* Waiting for more bytes beyond previous_avail for an incomplete RDMA frame (CE-4). */
    for (int spin = 0; spin < FAST_SPIN_ITERS; spin++) {
        int64_t avail = valkey_rdma_rx_poll(c);
        if (avail < 0 || avail > (int64_t)previous_avail) {
            return avail;
        }
    }
    return valkey_rdma_rx_wait_more(c, previous_avail, eff_tmo, eng->busy_poll ? 500 : eng->spin_us);
}

/*
 * Incremental zero-allocation RESP2/RESP3 frame scanner (PF-2).
 *
 * Activated only after a reply does not fit in the first buffer read so small
 * replies stay on the single-pass fast path. All offsets (`pos`, `bulk_end`,
 * `line_scanned`) are relative to the start of the current frame, so moving
 * partial bytes from `recv_buf` to `rx_boundary` or compacting `rx_boundary`
 * preserves scan progress with zero re-scanning (O(N) total across all chunks).
 */
typedef struct resp_scanner {
    int active;
    int in_bulk;
    int depth;
    size_t pos;
    size_t bulk_end;
    size_t line_scanned;
    uint64_t remaining[MAX_RESP_DEPTH + 1];
} resp_scanner_t;

static void resp_scanner_init(resp_scanner_t *sc) {
    sc->active = 1;
    sc->in_bulk = 0;
    sc->depth = 0;
    sc->pos = 0;
    sc->bulk_end = 0;
    sc->line_scanned = 0;
    sc->remaining[0] = 1ULL;
}

/*
 * resp_scan_advance
 *      Incrementally advance `sc` over `buf[frame_start..limit)`.
 *      Returns:
 *        > 0 : complete frame end offset relative to `buf` (`frame_start + sc->pos`)
 *          0 : frame still incomplete (progress saved in `sc`)
 *        < 0 : protocol error (engine last_error populated)
 */
static ssize_t resp_scan_advance(valkey_rdma_engine_t *eng,
                                 resp_scanner_t *sc,
                                 const uint8_t *buf,
                                 size_t frame_start,
                                 size_t limit) {
    const uint8_t *base = buf + frame_start;
    size_t avail_len = limit - frame_start;

    while (sc->depth >= 0) {
        if (sc->remaining[sc->depth] == 0ULL) {
            sc->depth--;
            continue;
        }
        if (sc->in_bulk) {
            if (avail_len < sc->bulk_end) {
                return 0;
            }
            if (UNLIKELY(base[sc->bulk_end - 2U] != '\r' || base[sc->bulk_end - 1U] != '\n')) {
                eng_set_error(eng, "RESP: bulk payload missing trailing CRLF");
                return VALKEY_RDMA_FFM_ERR;
            }
            sc->pos = sc->bulk_end;
            sc->in_bulk = 0;
            sc->line_scanned = 0;
            sc->remaining[sc->depth]--;
            continue;
        }
        if (sc->pos >= avail_len) {
            return 0;
        }

        uint8_t type = base[sc->pos];
        switch (type) {
        case '+': case '-': case '(': case '_': case '#': case ',':
        case ':': case '$': case '!': case '=': case '|':
        case '*': case '~': case '>': case '%':
            break;
        default:
            eng_set_error(eng, "RESP: unexpected type byte 0x%02x", type);
            return VALKEY_RDMA_FFM_ERR;
        }
        size_t line_start = sc->pos + 1U;
        size_t search_from = (sc->line_scanned > line_start) ? sc->line_scanned : line_start;
        const uint8_t *crlf = find_crlf(base, search_from, avail_len);
        if (!crlf) {
            if (avail_len > line_start) {
                sc->line_scanned = avail_len - 1U;
            }
            return 0;
        }
        size_t after_line = (size_t)(crlf - base) + 2U;

        switch (type) {
        case '+':
        case '-':
        case '(':
        case '_':
        case '#':
        case ',':
            sc->pos = after_line;
            sc->line_scanned = 0;
            sc->remaining[sc->depth]--;
            break;
        case ':': {
            int64_t ival = 0;
            if (UNLIKELY(!parse_i64_strict(base + line_start, crlf, 1, &ival))) {
                eng_set_error(eng, "RESP: invalid integer frame");
                return VALKEY_RDMA_FFM_ERR;
            }
            sc->pos = after_line;
            sc->line_scanned = 0;
            sc->remaining[sc->depth]--;
            break;
        }
        case '$':
        case '!':
        case '=': {
            int64_t blen = 0;
            if (UNLIKELY(!parse_i64_strict(base + line_start, crlf, 0, &blen))) {
                eng_set_error(eng, "RESP: invalid bulk length header");
                return VALKEY_RDMA_FFM_ERR;
            }
            if (blen == -1) {
                sc->pos = after_line;
                sc->line_scanned = 0;
                sc->remaining[sc->depth]--;
                break;
            }
            if (UNLIKELY(blen < -1 || (uint64_t)blen > MAX_BULK_LEN)) {
                eng_set_error(eng, "RESP: bulk length %lld out of range", (long long)blen);
                return VALKEY_RDMA_FFM_ERR;
            }
            size_t need = (size_t)blen + 2U;
            if (UNLIKELY(need > SIZE_MAX - after_line)) {
                eng_set_error(eng, "RESP: bulk length overflow");
                return VALKEY_RDMA_FFM_ERR;
            }
            sc->pos = after_line;
            sc->line_scanned = 0;
            sc->bulk_end = after_line + need;
            sc->in_bulk = 1;
            break;
        }
        case '|': {
            int64_t count = 0;
            if (UNLIKELY(!parse_i64_strict(base + line_start, crlf, 0, &count))) {
                eng_set_error(eng, "RESP: invalid attribute count header");
                return VALKEY_RDMA_FFM_ERR;
            }
            if (UNLIKELY(count < 0 || (uint64_t)count > MAX_CONTAINER_ELEMS / 2U)) {
                eng_set_error(eng, "RESP: invalid attribute count %lld", (long long)count);
                return VALKEY_RDMA_FFM_ERR;
            }
            if (UNLIKELY(sc->depth + 1 > MAX_RESP_DEPTH)) {
                eng_set_error(eng, "RESP: max nesting depth (%d) exceeded", MAX_RESP_DEPTH);
                return VALKEY_RDMA_FFM_ERR;
            }
            sc->pos = after_line;
            sc->line_scanned = 0;
            sc->remaining[sc->depth]--;
            sc->depth++;
            sc->remaining[sc->depth] = (uint64_t)count * 2ULL + 1ULL;
            break;
        }
        case '*':
        case '~':
        case '>':
        case '%': {
            int64_t count = 0;
            if (UNLIKELY(!parse_i64_strict(base + line_start, crlf, 0, &count))) {
                eng_set_error(eng, "RESP: invalid container count header");
                return VALKEY_RDMA_FFM_ERR;
            }
            if (count == -1) {
                sc->pos = after_line;
                sc->line_scanned = 0;
                sc->remaining[sc->depth]--;
                break;
            }
            int is_map = (type == '%');
            if (UNLIKELY(count < -1 || (uint64_t)count > (is_map ? MAX_CONTAINER_ELEMS / 2U : MAX_CONTAINER_ELEMS))) {
                eng_set_error(eng, "RESP: container count %lld out of range", (long long)count);
                return VALKEY_RDMA_FFM_ERR;
            }
            sc->pos = after_line;
            sc->line_scanned = 0;
            sc->remaining[sc->depth]--;
            if (count > 0) {
                if (UNLIKELY(sc->depth + 1 > MAX_RESP_DEPTH)) {
                    eng_set_error(eng, "RESP: max nesting depth (%d) exceeded", MAX_RESP_DEPTH);
                    return VALKEY_RDMA_FFM_ERR;
                }
                sc->depth++;
                sc->remaining[sc->depth] = is_map ? ((uint64_t)count * 2ULL) : (uint64_t)count;
            }
            break;
        }
        default:
            eng_set_error(eng, "RESP: unexpected type byte 0x%02x", type);
            return VALKEY_RDMA_FFM_ERR;
        }
    }

    return (ssize_t)(frame_start + sc->pos);
}

/*
 * rx_boundary_append
 *      Append `len` bytes from `src` into `eng->rx_boundary`, compacting the
 *      read offset (`rx_boundary_pos`) only when space runs out (PF-1).
 */
static int rx_boundary_append(valkey_rdma_engine_t *eng, const uint8_t *src, size_t len) {
    if (len == 0) {
        return VALKEY_RDMA_FFM_OK;
    }
    if (eng->rx_boundary_pos > 0 &&
        (len > SIZE_MAX - eng->rx_boundary_len || eng->rx_boundary_len + len > eng->rx_boundary_cap)) {
        size_t rem = eng->rx_boundary_len - eng->rx_boundary_pos;
        if (rem > 0) {
            memmove(eng->rx_boundary, eng->rx_boundary + eng->rx_boundary_pos, rem);
        }
        eng->rx_boundary_pos = 0;
        eng->rx_boundary_len = rem;
    }
    if (UNLIKELY(len > SIZE_MAX - eng->rx_boundary_len)) {
        eng_set_error(eng, "rx_boundary length overflow");
        return VALKEY_RDMA_FFM_ERR;
    }
    if (ensure_rx_boundary(eng, eng->rx_boundary_len + len) != VALKEY_RDMA_FFM_OK) {
        return VALKEY_RDMA_FFM_ERR;
    }
    memcpy(eng->rx_boundary + eng->rx_boundary_len, src, len);
    eng->rx_boundary_len += len;
    return VALKEY_RDMA_FFM_OK;
}

/*
 * valkey_rdma_engine_read_one_reply
 *      Read and parse one complete RESP2/RESP3 reply from the RDMA/TCP RX
 *      stream, transparently handling replies that straddle the end of recv_buf.
 *      Enforces a single deadline across multi-chunk reads and marks the
 *      connection disconnected on any parse, OOM, or RX-consume error (CE-1).
 */
int32_t valkey_rdma_engine_read_one_reply(valkey_rdma_engine_t *eng,
                                          int32_t timeout_ms,
                                          valkey_rdma_reply_t *out_reply) {
    if (UNLIKELY(!eng || !eng->conn)) {
        eng_set_error(eng, "connection is disconnected");
        return VALKEY_RDMA_FFM_EOF;
    }
    valkey_rdma_conn_t *c = eng->conn;
    valkey_rdma_state_t *st = (valkey_rdma_state_t *)c;
    const uint8_t *rx_base = (const uint8_t *)valkey_rdma_rx_base(c);
    uint32_t rx_cap = st->recv_length;

    int32_t eff_tmo = timeout_ms < 0 ? eng->io_timeout_ms : timeout_ms;
    int64_t deadline = 0; /* Computed lazily on first wait so buffered pipelines avoid clock_gettime(). */
    resp_scanner_t sc;
    sc.active = 0;

    for (;;) {
        if (UNLIKELY(eng->rx_boundary_pos < eng->rx_boundary_len)) {
            ssize_t next;
            if (UNLIKELY(sc.active)) {
                next = resp_scan_advance(eng, &sc, eng->rx_boundary, eng->rx_boundary_pos, eng->rx_boundary_len);
                if (next > 0) {
                    next = parse_resp_frame(eng, eng->rx_boundary, eng->rx_boundary_pos,
                                            (size_t)next, 1, out_reply);
                }
            } else {
                arena_mark_t saved_arena = arena_save(eng);
                next = parse_resp_frame(eng, eng->rx_boundary, eng->rx_boundary_pos,
                                        eng->rx_boundary_len, 1, out_reply);
                if (next == 0) {
                    arena_restore(eng, saved_arena);
                    resp_scanner_init(&sc);
                    next = resp_scan_advance(eng, &sc, eng->rx_boundary, eng->rx_boundary_pos, eng->rx_boundary_len);
                }
            }
            if (next > 0) {
                eng->rx_boundary_pos = (size_t)next;
                if (eng->rx_boundary_pos >= eng->rx_boundary_len) {
                    eng->rx_boundary_pos = 0;
                    eng->rx_boundary_len = 0;
                }
                return VALKEY_RDMA_FFM_OK;
            }
            if (next < 0) {
                valkey_rdma_mark_disconnected(c);
                return (int32_t)next;
            }

            if (UNLIKELY(batch_persist_replies_to_arena(eng) != VALKEY_RDMA_FFM_OK)) {
                valkey_rdma_mark_disconnected(c);
                return VALKEY_RDMA_FFM_ERR;
            }
            int32_t rem_tmo = 0;
            if (eff_tmo > 0) {
                int64_t now = resp_monotonic_ms();
                if (deadline == 0) deadline = now + eff_tmo;
                int64_t rem = deadline - now;
                if (rem <= 0) {
                    return VALKEY_RDMA_FFM_TIMEOUT;
                }
                rem_tmo = (int32_t)rem;
            }
            int64_t avail = wait_rx_bytes(eng, 0, rem_tmo);
            if (avail <= 0) {
                return avail == 0 ? VALKEY_RDMA_FFM_TIMEOUT : (int32_t)avail;
            }
            uint32_t rx_pos = st->recv_offset;
            if (rx_boundary_append(eng, rx_base + rx_pos, (size_t)avail) != VALKEY_RDMA_FFM_OK) {
                valkey_rdma_mark_disconnected(c);
                return VALKEY_RDMA_FFM_ERR;
            }
            if (valkey_rdma_rx_consume(c, (uint32_t)avail) != VALKEY_RDMA_FFM_OK) {
                valkey_rdma_mark_disconnected(c);
                return VALKEY_RDMA_FFM_ERR;
            }
            continue;
        }

        uint32_t rx_pos = st->recv_offset;
        uint32_t rx_end = st->rx_offset;
        if (rx_pos == rx_end) {
            /*
             * Reading more bytes when recv_offset == rx_offset may reset recv_buf
             * (on TCP) or follow an RDMA wrap; persist any uncopied batch slices first.
             */
            if (UNLIKELY(batch_persist_replies_to_arena(eng) != VALKEY_RDMA_FFM_OK)) {
                valkey_rdma_mark_disconnected(c);
                return VALKEY_RDMA_FFM_ERR;
            }
            int32_t rem_tmo = 0;
            if (eff_tmo > 0) {
                int64_t now = resp_monotonic_ms();
                if (deadline == 0) deadline = now + eff_tmo;
                int64_t rem = deadline - now;
                if (rem <= 0) {
                    return VALKEY_RDMA_FFM_TIMEOUT;
                }
                rem_tmo = (int32_t)rem;
            }
            int64_t avail = wait_rx_bytes(eng, 0, rem_tmo);
            if (avail <= 0) {
                return avail == 0 ? VALKEY_RDMA_FFM_TIMEOUT : (int32_t)avail;
            }
            rx_pos = st->recv_offset;
            rx_end = st->rx_offset;
        }

        /*
         * Zero-copy fast path: keep string pointers directly in recv_buf even
         * inside batches; prior batch replies are lazily deep-copied into the
         * arena only if a subsequent read or RX wrap occurs before batch_exec returns.
         */
        int copy_strs = 0;
        ssize_t next;
        if (UNLIKELY(sc.active)) {
            next = resp_scan_advance(eng, &sc, rx_base, rx_pos, rx_end);
            if (next > 0) {
                next = parse_resp_frame(eng, rx_base, rx_pos, (size_t)next, copy_strs, out_reply);
            }
        } else {
            arena_mark_t saved_arena = arena_save(eng);
            next = parse_resp_frame(eng, rx_base, rx_pos, rx_end, copy_strs, out_reply);
            if (next == 0) {
                arena_restore(eng, saved_arena);
                resp_scanner_init(&sc);
                next = resp_scan_advance(eng, &sc, rx_base, rx_pos, rx_end);
            }
        }
        if (LIKELY(next > 0)) {
            uint32_t consumed = (uint32_t)next - rx_pos;
            if (LIKELY(rx_pos + consumed < rx_cap)) {
                st->recv_offset = rx_pos + consumed;
            } else {
                /*
                 * Consuming this reply hits recv_length and triggers
                 * RegisterXferMemory (resetting recv_buf for server writes).
                 * Deep-copy all prior batch replies AND the current reply
                 * into the arena first (CE-10).
                 */
                if (UNLIKELY(batch_persist_replies_to_arena(eng) != VALKEY_RDMA_FFM_OK)) {
                    valkey_rdma_mark_disconnected(c);
                    return VALKEY_RDMA_FFM_ERR;
                }
                if (out_reply && !copy_strs) {
                    if (UNLIKELY(arena_deep_copy_reply_strings(eng, out_reply, 0) != VALKEY_RDMA_FFM_OK)) {
                        valkey_rdma_mark_disconnected(c);
                        return VALKEY_RDMA_FFM_ERR;
                    }
                }
                if (valkey_rdma_rx_consume(c, consumed) != VALKEY_RDMA_FFM_OK) {
                    valkey_rdma_mark_disconnected(c);
                    return VALKEY_RDMA_FFM_ERR;
                }
            }
            return VALKEY_RDMA_FFM_OK;
        }
        if (next < 0) {
            valkey_rdma_mark_disconnected(c);
            return (int32_t)next;
        }

        if (rx_end == rx_cap) {
            if (UNLIKELY(batch_persist_replies_to_arena(eng) != VALKEY_RDMA_FFM_OK)) {
                valkey_rdma_mark_disconnected(c);
                return VALKEY_RDMA_FFM_ERR;
            }
            uint32_t partial = rx_end - rx_pos;
            eng->rx_boundary_pos = 0;
            eng->rx_boundary_len = 0;
            if (rx_boundary_append(eng, rx_base + rx_pos, partial) != VALKEY_RDMA_FFM_OK) {
                valkey_rdma_mark_disconnected(c);
                return VALKEY_RDMA_FFM_ERR;
            }
            if (valkey_rdma_rx_consume(c, partial) != VALKEY_RDMA_FFM_OK) {
                valkey_rdma_mark_disconnected(c);
                return VALKEY_RDMA_FFM_ERR;
            }
        } else {
            int32_t rem_tmo = 0;
            if (eff_tmo > 0) {
                int64_t now = resp_monotonic_ms();
                if (deadline == 0) deadline = now + eff_tmo;
                int64_t rem = deadline - now;
                if (rem <= 0) {
                    return VALKEY_RDMA_FFM_TIMEOUT;
                }
                rem_tmo = (int32_t)rem;
            }
            int64_t avail = wait_rx_bytes(eng, rx_end - rx_pos, rem_tmo);
            if (avail <= 0) {
                return avail == 0 ? VALKEY_RDMA_FFM_TIMEOUT : (int32_t)avail;
            }
        }
    }
}

/*-------------------------------------------------------------------------
 * Engine Lifecycle, Session Replay, Reconnect & Observability API
 *-------------------------------------------------------------------------
 */

static uint64_t xorshift64(uint64_t *state) {
    uint64_t x = *state;
    if (x == 0) x = 0x9E3779B97F4A7C15ULL;
    x ^= x << 13;
    x ^= x >> 7;
    x ^= x << 17;
    *state = x;
    return x;
}

static void sleep_ms_jitter(valkey_rdma_engine_t *eng, int32_t base_ms, int attempt) {
    if (base_ms <= 0) {
        return;
    }
    int shift = attempt > 6 ? 6 : attempt;
    uint64_t cap_ms = (uint64_t)base_ms << shift;
    if (cap_ms > 2000ULL) cap_ms = 2000ULL;
    /* Full jitter in [cap_ms/2, cap_ms] to prevent reconnect thundering herds. */
    uint64_t half = cap_ms / 2ULL;
    uint64_t delay = half + (half > 0 ? (xorshift64(&eng->rng_state) % (half + 1ULL)) : 0ULL);
    struct timespec ts;
    ts.tv_sec = (time_t)(delay / 1000ULL);
    ts.tv_nsec = (long)((delay % 1000ULL) * 1000000ULL);
    nanosleep(&ts, NULL);
}

static void accumulate_conn_metrics(valkey_rdma_engine_t *eng) {
    if (!eng || !eng->conn) {
        return;
    }
    valkey_rdma_metrics_t cm;
    if (valkey_rdma_conn_get_metrics(eng->conn, &cm) == VALKEY_RDMA_FFM_OK) {
        eng->saved_tx_bytes += cm.tx_bytes;
        eng->saved_rx_bytes += cm.rx_bytes;
        eng->saved_tx_ops += cm.tx_ops;
        eng->saved_rx_wraps += cm.rx_wraps;
        eng->saved_cq_errors += cm.cq_errors;
    }
}

static inline int64_t engine_tx_and_poll(valkey_rdma_engine_t *eng, uint32_t total) {
    if (UNLIKELY(valkey_rdma_conn_transport(eng->conn) != VALKEY_TRANSPORT_RDMA)) {
        return valkey_rdma_tcp_send_and_recv(eng->conn, total, eng->io_timeout_ms);
    }
    return valkey_rdma_tx_commit_and_poll(eng->conn, total, FAST_SPIN_ITERS);
}

static int32_t exec_raw_no_sniff(valkey_rdma_engine_t *eng,
                                 int32_t argc,
                                 const void *const *argv,
                                 const uint32_t *argv_lens,
                                 valkey_rdma_reply_t *out_reply) {
    valkey_rdma_engine_reset_arena(eng);
    discard_pending_batch(eng);
    uint64_t total = calc_resp_argv_len(eng, argc, argv, argv_lens);
    if (UNLIKELY(total == 0)) {
        return VALKEY_RDMA_FFM_ERR;
    }
    uint8_t *dst = try_reserve_tx(eng, total);
    if (LIKELY(dst != NULL)) {
        encode_resp_argv(dst, argc, argv, argv_lens);
        int64_t rc = engine_tx_and_poll(eng, (uint32_t)total);
        if (UNLIKELY(rc < 0)) {
            if (eng->conn) valkey_rdma_mark_disconnected(eng->conn);
            eng_set_error(eng, "%s", valkey_rdma_last_error(eng->conn));
            return (int32_t)rc;
        }
        return valkey_rdma_engine_read_one_reply(eng, eng->io_timeout_ms, out_reply);
    }
    if (ensure_tx_staging(eng, (size_t)total) != VALKEY_RDMA_FFM_OK) {
        return VALKEY_RDMA_FFM_ERR;
    }
    encode_resp_argv(eng->tx_staging, argc, argv, argv_lens);
    int32_t rc = valkey_rdma_engine_send_raw(eng, eng->tx_staging, (uint32_t)total);
    if (rc != VALKEY_RDMA_FFM_OK) {
        return rc;
    }
    return valkey_rdma_engine_read_one_reply(eng, eng->io_timeout_ms, out_reply);
}

static int32_t vk_dup_opt_str(const char *src, char **dst) {
    *dst = NULL;
    if (!src || src[0] == '\0') {
        return VALKEY_RDMA_FFM_OK;
    }
    *dst = strdup(src);
    return *dst ? VALKEY_RDMA_FFM_OK : VALKEY_RDMA_FFM_ERR;
}

int32_t vk_tls_owned_copy(vk_tls_owned_t *dst, const valkey_rdma_tls_config_t *src) {
    if (!dst) {
        return VALKEY_RDMA_FFM_ERR;
    }
    memset(dst, 0, sizeof(*dst));
    if (!src || !src->enabled) {
        return VALKEY_RDMA_FFM_OK;
    }
    dst->enabled = 1;
    dst->verify_mode = src->verify_mode;
    dst->min_version = src->min_version;
    if (vk_dup_opt_str(src->ca_cert_file, &dst->ca_cert_file) != VALKEY_RDMA_FFM_OK ||
        vk_dup_opt_str(src->ca_cert_dir, &dst->ca_cert_dir) != VALKEY_RDMA_FFM_OK ||
        vk_dup_opt_str(src->client_cert_file, &dst->client_cert_file) != VALKEY_RDMA_FFM_OK ||
        vk_dup_opt_str(src->client_key_file, &dst->client_key_file) != VALKEY_RDMA_FFM_OK ||
        vk_dup_opt_str(src->sni_host, &dst->sni_host) != VALKEY_RDMA_FFM_OK) {
        vk_tls_owned_free(dst);
        return VALKEY_RDMA_FFM_ERR;
    }
    return VALKEY_RDMA_FFM_OK;
}

void vk_tls_owned_free(vk_tls_owned_t *owned) {
    if (!owned) {
        return;
    }
    free(owned->ca_cert_file);
    free(owned->ca_cert_dir);
    free(owned->client_cert_file);
    free(owned->client_key_file);
    free(owned->sni_host);
    memset(owned, 0, sizeof(*owned));
}

void vk_tls_owned_to_cfg(const vk_tls_owned_t *owned, valkey_rdma_tls_config_t *out) {
    memset(out, 0, sizeof(*out));
    if (!owned || !owned->enabled) {
        return;
    }
    out->enabled = 1;
    out->verify_mode = owned->verify_mode;
    out->min_version = owned->min_version;
    out->ca_cert_file = owned->ca_cert_file;
    out->ca_cert_dir = owned->ca_cert_dir;
    out->client_cert_file = owned->client_cert_file;
    out->client_key_file = owned->client_key_file;
    out->sni_host = owned->sni_host;
}

static int32_t replay_session_state(valkey_rdma_engine_t *eng) {
    valkey_rdma_reply_t rep;
    /* 1. AUTH [username] password MUST precede HELLO 3 on Valkey/Redis with requirepass/ACL. */
    if (eng->cred_cb) {
        enum { VK_CRED_USER_CAP = 1024, VK_CRED_PASS_CAP = 16384 };
        char *ubuf = (char *)calloc(1, VK_CRED_USER_CAP);
        char *pbuf = (char *)calloc(1, VK_CRED_PASS_CAP);
        if (!ubuf || !pbuf) {
            free(ubuf);
            free(pbuf);
            eng_set_error(eng, "out of memory allocating credential buffer");
            return VALKEY_RDMA_FFM_ERR;
        }
        uint32_t ulen = 0;
        uint32_t plen = 0;
        int32_t cb_rc = eng->cred_cb(eng->cred_ctx,
                                     ubuf, (uint32_t)(VK_CRED_USER_CAP - 1U), &ulen,
                                     pbuf, (uint32_t)(VK_CRED_PASS_CAP - 1U), &plen);
        if (cb_rc != VALKEY_RDMA_FFM_OK) {
            explicit_bzero(ubuf, VK_CRED_USER_CAP);
            explicit_bzero(pbuf, VK_CRED_PASS_CAP);
            free(ubuf);
            free(pbuf);
            eng_set_error(eng, "credential provider callback failed (rc=%d)", cb_rc);
            return VALKEY_RDMA_FFM_ERR;
        }
        if (ulen >= VK_CRED_USER_CAP || plen >= VK_CRED_PASS_CAP) {
            explicit_bzero(ubuf, VK_CRED_USER_CAP);
            explicit_bzero(pbuf, VK_CRED_PASS_CAP);
            free(ubuf);
            free(pbuf);
            eng_set_error(eng, "credential provider returned out-of-bounds length");
            return VALKEY_RDMA_FFM_ERR;
        }
        int32_t auth_rc = VALKEY_RDMA_FFM_OK;
        if (plen > 0) {
            if (ulen > 0) {
                const void *argv[3] = {"AUTH", ubuf, pbuf};
                uint32_t lens[3] = {4, ulen, plen};
                auth_rc = exec_raw_no_sniff(eng, 3, argv, lens, &rep);
            } else {
                const void *argv[2] = {"AUTH", pbuf};
                uint32_t lens[2] = {4, plen};
                auth_rc = exec_raw_no_sniff(eng, 2, argv, lens, &rep);
            }
            if (auth_rc != VALKEY_RDMA_FFM_OK || rep.type == VK_REPLY_ERROR) {
                if (auth_rc == VALKEY_RDMA_FFM_OK && rep.type == VK_REPLY_ERROR) {
                    eng_set_error(eng, "AUTH (dynamic credentials) failed: %.*s",
                                  (int)rep.str_len, (const char *)rep.ptr);
                }
                explicit_bzero(ubuf, VK_CRED_USER_CAP);
                explicit_bzero(pbuf, VK_CRED_PASS_CAP);
                free(ubuf);
                free(pbuf);
                return VALKEY_RDMA_FFM_ERR;
            }
        }
        explicit_bzero(ubuf, VK_CRED_USER_CAP);
        explicit_bzero(pbuf, VK_CRED_PASS_CAP);
        free(ubuf);
        free(pbuf);
    } else if (eng->has_auth && eng->auth_pass && eng->auth_pass_len > 0) {
        int32_t rc;
        if (eng->auth_user && eng->auth_user_len > 0) {
            const void *argv[3] = {"AUTH", eng->auth_user, eng->auth_pass};
            uint32_t lens[3] = {4, (uint32_t)eng->auth_user_len, (uint32_t)eng->auth_pass_len};
            rc = exec_raw_no_sniff(eng, 3, argv, lens, &rep);
        } else {
            const void *argv[2] = {"AUTH", eng->auth_pass};
            uint32_t lens[2] = {4, (uint32_t)eng->auth_pass_len};
            rc = exec_raw_no_sniff(eng, 2, argv, lens, &rep);
        }
        if (rc != VALKEY_RDMA_FFM_OK || rep.type == VK_REPLY_ERROR) {
            if (rc == VALKEY_RDMA_FFM_OK && rep.type == VK_REPLY_ERROR) {
                eng_set_error(eng, "AUTH replay failed: %.*s", (int)rep.str_len, (const char *)rep.ptr);
            }
            return VALKEY_RDMA_FFM_ERR;
        }
    }
    /* 2. HELLO <proto> (if RESP3 requested; now authenticated if requirepass/ACL is active) */
    if (eng->resp_version == 3) {
        const void *argv[2] = {"HELLO", "3"};
        uint32_t lens[2] = {5, 1};
        int32_t rc = exec_raw_no_sniff(eng, 2, argv, lens, &rep);
        if (rc != VALKEY_RDMA_FFM_OK || rep.type == VK_REPLY_ERROR) {
            if (rc == VALKEY_RDMA_FFM_OK && rep.type == VK_REPLY_ERROR) {
                eng_set_error(eng, "HELLO 3 replay failed: %.*s", (int)rep.str_len, (const char *)rep.ptr);
            }
            return VALKEY_RDMA_FFM_ERR;
        }
    }
    /* 3. SELECT <db> */
    if (eng->db_index > 0) {
        char db_str[16];
        int n = snprintf(db_str, sizeof(db_str), "%d", eng->db_index);
        const void *argv[2] = {"SELECT", db_str};
        uint32_t lens[2] = {6, (uint32_t)n};
        int32_t rc = exec_raw_no_sniff(eng, 2, argv, lens, &rep);
        if (rc != VALKEY_RDMA_FFM_OK || rep.type == VK_REPLY_ERROR) {
            if (rc == VALKEY_RDMA_FFM_OK && rep.type == VK_REPLY_ERROR) {
                eng_set_error(eng, "SELECT %d replay failed: %.*s", eng->db_index, (int)rep.str_len, (const char *)rep.ptr);
            }
            return VALKEY_RDMA_FFM_ERR;
        }
    }
    /* 4. CLIENT SETNAME <name> */
    if (eng->client_name && eng->client_name_len > 0) {
        const void *argv[3] = {"CLIENT", "SETNAME", eng->client_name};
        uint32_t lens[3] = {6, 7, (uint32_t)eng->client_name_len};
        int32_t rc = exec_raw_no_sniff(eng, 3, argv, lens, &rep);
        if (rc != VALKEY_RDMA_FFM_OK || rep.type == VK_REPLY_ERROR) {
            if (rc == VALKEY_RDMA_FFM_OK && rep.type == VK_REPLY_ERROR) {
                eng_set_error(eng, "CLIENT SETNAME replay failed: %.*s", (int)rep.str_len, (const char *)rep.ptr);
            }
            return VALKEY_RDMA_FFM_ERR;
        }
    }
    /* 5. READONLY (for Cluster replica connections) */
    if (eng->readonly_mode) {
        const void *argv[1] = {"READONLY"};
        uint32_t lens[1] = {8};
        int32_t rc = exec_raw_no_sniff(eng, 1, argv, lens, &rep);
        if (rc != VALKEY_RDMA_FFM_OK || rep.type == VK_REPLY_ERROR) {
            if (rc == VALKEY_RDMA_FFM_OK && rep.type == VK_REPLY_ERROR) {
                eng_set_error(eng, "READONLY replay failed: %.*s", (int)rep.str_len, (const char *)rep.ptr);
            }
            return VALKEY_RDMA_FFM_ERR;
        }
    }
    return VALKEY_RDMA_FFM_OK;
}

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
                                                     uint32_t err_buf_len) {
    valkey_rdma_conn_t *conn = valkey_rdma_connect_tls(
        host, port, src_addr, rx_buf_size, connect_timeout_ms, busy_poll,
        transport, tcp_fallback_port, tls_cfg, err_buf, err_buf_len);
    if (!conn) {
        return NULL;
    }

    valkey_rdma_engine_t *eng = calloc(1, sizeof(*eng));
    if (!eng) {
        valkey_rdma_close(conn);
        if (err_buf && err_buf_len > 0) snprintf(err_buf, err_buf_len, "out of memory");
        return NULL;
    }

    pthread_mutex_init(&eng->interrupt_mu, NULL);
    eng->conn = conn;
    eng->io_timeout_ms = io_timeout_ms > 0 ? io_timeout_ms : 10000;
    valkey_rdma_conn_set_io_timeout(conn, eng->io_timeout_ms);
    eng->busy_poll = busy_poll ? 1 : 0;
    eng->spin_us = spin_us >= 0 ? spin_us : 50;
    eng->arena_head = arena_chunk_new(INITIAL_ARENA_CAP);
    eng->arena_cur = eng->arena_head;
    if (!eng->arena_head) {
        valkey_rdma_engine_close(eng);
        if (err_buf && err_buf_len > 0) snprintf(err_buf, err_buf_len, "out of memory");
        return NULL;
    }

    if (host && host[0] != '\0') {
        eng->host = strdup(host);
        if (!eng->host) {
            valkey_rdma_engine_close(eng);
            if (err_buf && err_buf_len > 0) snprintf(err_buf, err_buf_len, "out of memory");
            return NULL;
        }
    }
    eng->port = port;
    if (src_addr && src_addr[0] != '\0') {
        eng->src_addr = strdup(src_addr);
        if (!eng->src_addr) {
            valkey_rdma_engine_close(eng);
            if (err_buf && err_buf_len > 0) snprintf(err_buf, err_buf_len, "out of memory");
            return NULL;
        }
    }
    if (vk_tls_owned_copy(&eng->tls, tls_cfg) != VALKEY_RDMA_FFM_OK) {
        valkey_rdma_engine_close(eng);
        if (err_buf && err_buf_len > 0) snprintf(err_buf, err_buf_len, "out of memory");
        return NULL;
    }
    eng->rx_buf_size = rx_buf_size;
    eng->connect_timeout_ms = connect_timeout_ms > 0 ? connect_timeout_ms : 5000;
    eng->transport = transport;
    eng->tcp_fallback_port = tcp_fallback_port;

    eng->resp_version = 2;
    eng->retry_policy = VK_RETRY_SAFE_ONLY;
    eng->max_retries = 2;
    eng->base_backoff_ms = 5;
    eng->rng_state = (uint64_t)(uintptr_t)eng ^ (uint64_t)time(NULL);
    return eng;
}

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
                                                    uint32_t err_buf_len) {
    return valkey_rdma_engine_connect_tls(host, port, src_addr, rx_buf_size,
                                          connect_timeout_ms, io_timeout_ms,
                                          busy_poll, spin_us, transport,
                                          tcp_fallback_port, NULL,
                                          err_buf, err_buf_len);
}

valkey_rdma_engine_t *valkey_rdma_engine_connect(const char *host,
                                                 int32_t port,
                                                 const char *src_addr,
                                                 uint32_t rx_buf_size,
                                                 int32_t connect_timeout_ms,
                                                 int32_t io_timeout_ms,
                                                 int32_t busy_poll,
                                                 int32_t spin_us,
                                                 char *err_buf,
                                                 uint32_t err_buf_len) {
    return valkey_rdma_engine_connect_ex(host, port, src_addr, rx_buf_size,
                                         connect_timeout_ms, io_timeout_ms,
                                         busy_poll, spin_us,
                                         VALKEY_TRANSPORT_RDMA, 0,
                                         err_buf, err_buf_len);
}

void valkey_rdma_engine_interrupt(valkey_rdma_engine_t *eng) {
    if (!eng) {
        return;
    }
    pthread_mutex_lock(&eng->interrupt_mu);
    eng->interrupt_epoch++;
    if (eng->conn) {
        valkey_rdma_conn_interrupt(eng->conn);
    }
    pthread_mutex_unlock(&eng->interrupt_mu);
}

void valkey_rdma_engine_close(valkey_rdma_engine_t *eng) {
    if (!eng) {
        return;
    }
    pthread_mutex_lock(&eng->interrupt_mu);
    valkey_rdma_conn_t *c = eng->conn;
    eng->conn = NULL;
    pthread_mutex_unlock(&eng->interrupt_mu);
    valkey_rdma_close(c);
    pthread_mutex_destroy(&eng->interrupt_mu);
    arena_free_tail(eng->arena_head);
    free(eng->tx_staging);
    free(eng->rx_boundary);
    tracked_list_free(&eng->batch_tracked);
    tracked_list_free(&eng->tx_tracked);
    pubsub_queue_free(eng);
    free(eng->host);
    free(eng->src_addr);
    free(eng->client_name);
    vk_tls_owned_free(&eng->tls);
    /* Securely wipe sensitive credential buffers before freeing (CE-8). */
    resp_secure_wipe_free(&eng->auth_user, &eng->auth_user_len);
    resp_secure_wipe_free(&eng->auth_pass, &eng->auth_pass_len);
    free(eng);
}

int32_t valkey_rdma_engine_is_connected(valkey_rdma_engine_t *eng) {
    return eng ? valkey_rdma_is_connected(eng->conn) : 0;
}

int32_t valkey_rdma_engine_transport(valkey_rdma_engine_t *eng) {
    return (eng && eng->conn) ? valkey_rdma_conn_transport(eng->conn) : VALKEY_RDMA_FFM_ERR;
}

int32_t valkey_rdma_engine_is_tls(valkey_rdma_engine_t *eng) {
    return (eng && eng->conn) ? valkey_rdma_conn_is_tls(eng->conn) : 0;
}

int32_t valkey_rdma_engine_in_transaction(valkey_rdma_engine_t *eng) {
    return eng ? eng->in_transaction : 0;
}

int32_t valkey_rdma_engine_has_watch(valkey_rdma_engine_t *eng) {
    return eng ? eng->has_watch : 0;
}

/*
 * valkey_rdma_engine_clear_tx_state
 *      Clear active MULTI/WATCH transaction tracking and any queued
 *      transaction session effects (used when EXEC/DISCARD terminates a
 *      dropped transaction).
 */
void valkey_rdma_engine_clear_tx_state(valkey_rdma_engine_t *eng) {
    if (!eng) return;
    eng->in_transaction = 0;
    eng->has_watch = 0;
    eng->tx_queued_count = 0;
    tracked_list_clear(&eng->tx_tracked);
}

int32_t valkey_rdma_engine_is_subscribed(valkey_rdma_engine_t *eng) {
    return (eng && (eng->subscribed_std || eng->subscribed_shard)) ? 1 : 0;
}

int32_t valkey_rdma_engine_session_changed(valkey_rdma_engine_t *eng) {
    if (!eng) return 0;
    return (eng->session_changed || eng->in_transaction || eng->has_watch ||
            eng->subscribed_std || eng->subscribed_shard)
               ? 1
               : 0;
}

void valkey_rdma_engine_clear_session_changed(valkey_rdma_engine_t *eng) {
    if (eng) {
        eng->session_changed = 0;
    }
}

const char *valkey_rdma_engine_last_error(valkey_rdma_engine_t *eng) {
    if (!eng) {
        return "null engine";
    }
    if (eng->last_error[0] != '\0') {
        return eng->last_error;
    }
    return valkey_rdma_last_error(eng->conn);
}

valkey_rdma_conn_t *valkey_rdma_engine_conn(valkey_rdma_engine_t *eng) {
    return eng ? eng->conn : NULL;
}

static int32_t engine_set_auth_bytes(valkey_rdma_engine_t *eng,
                                     const void *username,
                                     size_t user_len,
                                     const void *password,
                                     size_t pass_len) {
    if (!eng) return VALKEY_RDMA_FFM_ERR;
    if (!password || pass_len == 0) {
        eng->has_auth = 0;
        resp_secure_wipe_free(&eng->auth_user, &eng->auth_user_len);
        resp_secure_wipe_free(&eng->auth_pass, &eng->auth_pass_len);
        return VALKEY_RDMA_FFM_OK;
    }
    if (pass_len > MAX_BULK_LEN || user_len > MAX_BULK_LEN) {
        eng_set_error(eng, "AUTH credential exceeds maximum length");
        return VALKEY_RDMA_FFM_ERR;
    }
    /* Allocate both buffers before replacing so OOM never leaves mixed credentials. */
    char *new_pass = (char *)malloc(pass_len + 1U);
    if (!new_pass) {
        eng_set_error(eng, "out of memory storing AUTH password");
        return VALKEY_RDMA_FFM_ERR;
    }
    memcpy(new_pass, password, pass_len);
    new_pass[pass_len] = '\0';

    char *new_user = NULL;
    if (username && user_len > 0) {
        new_user = (char *)malloc(user_len + 1U);
        if (!new_user) {
            explicit_bzero(new_pass, pass_len);
            free(new_pass);
            eng_set_error(eng, "out of memory storing AUTH username");
            return VALKEY_RDMA_FFM_ERR;
        }
        memcpy(new_user, username, user_len);
        new_user[user_len] = '\0';
    }

    resp_secure_wipe_free(&eng->auth_pass, &eng->auth_pass_len);
    resp_secure_wipe_free(&eng->auth_user, &eng->auth_user_len);
    eng->auth_pass = new_pass;
    eng->auth_pass_len = pass_len;
    eng->auth_user = new_user;
    eng->auth_user_len = new_user ? user_len : 0;
    eng->has_auth = 1;
    return VALKEY_RDMA_FFM_OK;
}

int32_t valkey_rdma_engine_set_auth(valkey_rdma_engine_t *eng, const char *username, const char *password) {
    size_t ulen = username ? strlen(username) : 0;
    size_t plen = password ? strlen(password) : 0;
    return engine_set_auth_bytes(eng, username, ulen, password, plen);
}

int32_t valkey_rdma_engine_set_cred_cb(valkey_rdma_engine_t *eng,
                                       valkey_rdma_cred_cb_t cb,
                                       void *ctx) {
    if (!eng) return VALKEY_RDMA_FFM_ERR;
    eng->cred_cb = cb;
    eng->cred_ctx = ctx;
    return VALKEY_RDMA_FFM_OK;
}

int32_t valkey_rdma_engine_replay_session(valkey_rdma_engine_t *eng) {
    if (!eng || !eng->conn || !valkey_rdma_is_connected(eng->conn)) {
        return VALKEY_RDMA_FFM_EOF;
    }
    return replay_session_state(eng);
}

int32_t valkey_rdma_engine_set_db(valkey_rdma_engine_t *eng, int32_t db_index) {
    if (!eng || db_index < 0) return VALKEY_RDMA_FFM_ERR;
    eng->db_index = db_index;
    return VALKEY_RDMA_FFM_OK;
}

int32_t valkey_rdma_engine_set_resp_version(valkey_rdma_engine_t *eng, int32_t proto_version) {
    if (!eng || (proto_version != 2 && proto_version != 3)) return VALKEY_RDMA_FFM_ERR;
    eng->resp_version = proto_version;
    return VALKEY_RDMA_FFM_OK;
}

int32_t valkey_rdma_engine_set_client_name(valkey_rdma_engine_t *eng, const char *client_name) {
    if (!eng) return VALKEY_RDMA_FFM_ERR;
    size_t clen = client_name ? strlen(client_name) : 0;
    if (clen > MAX_BULK_LEN) {
        eng_set_error(eng, "client name exceeds maximum length");
        return VALKEY_RDMA_FFM_ERR;
    }
    if (resp_replace_heap_bytes(&eng->client_name, &eng->client_name_len, client_name, clen, 0) != VALKEY_RDMA_FFM_OK) {
        eng_set_error(eng, "out of memory storing client name");
        return VALKEY_RDMA_FFM_ERR;
    }
    return VALKEY_RDMA_FFM_OK;
}

int32_t valkey_rdma_engine_set_readonly(valkey_rdma_engine_t *eng, int32_t readonly) {
    if (!eng) return VALKEY_RDMA_FFM_ERR;
    eng->readonly_mode = readonly ? 1 : 0;
    return VALKEY_RDMA_FFM_OK;
}

int32_t valkey_rdma_engine_set_retry_policy(valkey_rdma_engine_t *eng,
                                            int32_t policy,
                                            int32_t max_retries,
                                            int32_t base_backoff_ms) {
    if (!eng || policy < VK_RETRY_NONE || policy > VK_RETRY_ALWAYS) {
        return VALKEY_RDMA_FFM_ERR;
    }
    eng->retry_policy = policy;
    eng->max_retries = max_retries >= 0 ? max_retries : 0;
    eng->base_backoff_ms = base_backoff_ms >= 0 ? base_backoff_ms : 0;
    return VALKEY_RDMA_FFM_OK;
}

int32_t valkey_rdma_engine_reconnect(valkey_rdma_engine_t *eng) {
    if (!eng || !eng->host || eng->host[0] == '\0') {
        return VALKEY_RDMA_FFM_ERR;
    }
    accumulate_conn_metrics(eng);
    pthread_mutex_lock(&eng->interrupt_mu);
    uint64_t start_epoch = eng->interrupt_epoch;
    valkey_rdma_conn_t *old_conn = eng->conn;
    eng->conn = NULL;
    pthread_mutex_unlock(&eng->interrupt_mu);
    if (old_conn) {
        valkey_rdma_close(old_conn);
    }
    eng->rx_boundary_pos = 0;
    eng->rx_boundary_len = 0;
    eng->batch_count = 0;
    eng->batch_tx_bytes = 0;
    eng->batch_flushed = 0;
    tracked_list_clear(&eng->batch_tracked);
    tracked_list_clear(&eng->tx_tracked);
    eng->tx_queued_count = 0;
    eng->in_transaction = 0;
    eng->has_watch = 0;
    eng->subscribed_std = 0;
    eng->subscribed_shard = 0;
    pubsub_queue_clear(eng);
    eng->last_error[0] = '\0';

    int attempts = eng->max_retries > 0 ? eng->max_retries : 1;
    char err[256] = {0};
    for (int a = 0; a < attempts; a++) {
        pthread_mutex_lock(&eng->interrupt_mu);
        int was_interrupted = (eng->interrupt_epoch != start_epoch);
        pthread_mutex_unlock(&eng->interrupt_mu);
        if (was_interrupted) {
            eng_set_error(eng, "reconnect interrupted");
            return VALKEY_RDMA_FFM_EOF;
        }
        if (a > 0) {
            sleep_ms_jitter(eng, eng->base_backoff_ms, a - 1);
            pthread_mutex_lock(&eng->interrupt_mu);
            was_interrupted = (eng->interrupt_epoch != start_epoch);
            pthread_mutex_unlock(&eng->interrupt_mu);
            if (was_interrupted) {
                eng_set_error(eng, "reconnect interrupted");
                return VALKEY_RDMA_FFM_EOF;
            }
        }
        valkey_rdma_tls_config_t tls_cfg;
        vk_tls_owned_to_cfg(&eng->tls, &tls_cfg);
        valkey_rdma_conn_t *nc = valkey_rdma_connect_tls(
            eng->host, eng->port, (eng->src_addr && eng->src_addr[0]) ? eng->src_addr : NULL,
            eng->rx_buf_size, eng->connect_timeout_ms, eng->busy_poll,
            eng->transport, eng->tcp_fallback_port,
            eng->tls.enabled ? &tls_cfg : NULL, err, sizeof(err));
        if (!nc) {
            continue;
        }
        valkey_rdma_conn_set_io_timeout(nc, eng->io_timeout_ms);
        pthread_mutex_lock(&eng->interrupt_mu);
        if (eng->interrupt_epoch != start_epoch) {
            pthread_mutex_unlock(&eng->interrupt_mu);
            valkey_rdma_close(nc);
            eng_set_error(eng, "reconnect interrupted");
            return VALKEY_RDMA_FFM_EOF;
        }
        eng->conn = nc;
        pthread_mutex_unlock(&eng->interrupt_mu);
        if (replay_session_state(eng) != VALKEY_RDMA_FFM_OK) {
            accumulate_conn_metrics(eng);
            pthread_mutex_lock(&eng->interrupt_mu);
            valkey_rdma_conn_t *bad_conn = eng->conn;
            eng->conn = NULL;
            pthread_mutex_unlock(&eng->interrupt_mu);
            valkey_rdma_close(bad_conn);
            return VALKEY_RDMA_FFM_ERR;
        }
        eng->m_reconnects++;
        return VALKEY_RDMA_FFM_OK;
    }

    eng_set_error(eng, "reconnect %s:%d failed: %s", eng->host, eng->port, err[0] ? err : "unreachable");
    return VALKEY_RDMA_FFM_ERR;
}

int32_t valkey_rdma_engine_get_metrics(valkey_rdma_engine_t *eng, valkey_rdma_metrics_t *out) {
    if (!eng || !out) {
        return VALKEY_RDMA_FFM_ERR;
    }
    memset(out, 0, sizeof(*out));
    out->tx_bytes = eng->saved_tx_bytes;
    out->rx_bytes = eng->saved_rx_bytes;
    out->tx_ops = eng->saved_tx_ops;
    out->rx_wraps = eng->saved_rx_wraps;
    out->cq_errors = eng->saved_cq_errors;
    if (eng->conn) {
        valkey_rdma_metrics_t cm;
        if (valkey_rdma_conn_get_metrics(eng->conn, &cm) == VALKEY_RDMA_FFM_OK) {
            out->tx_bytes += cm.tx_bytes;
            out->rx_bytes += cm.rx_bytes;
            out->tx_ops += cm.tx_ops;
            out->rx_wraps += cm.rx_wraps;
            out->cq_errors += cm.cq_errors;
            out->active_transport = cm.active_transport;
        }
    } else {
        out->active_transport = eng->transport;
    }
    out->commands_total = eng->m_commands_total;
    out->commands_failed = eng->m_commands_failed;
    out->reconnects = eng->m_reconnects;
    out->retries = eng->m_retries;
    return VALKEY_RDMA_FFM_OK;
}

void valkey_rdma_engine_set_push_cb(valkey_rdma_engine_t *eng, valkey_rdma_push_cb_t cb, void *ctx) {
    if (!eng) {
        return;
    }
    eng->push_cb = cb;
    eng->push_ctx = ctx;
}

int32_t valkey_rdma_resp_fuzz_one(const uint8_t *buf, size_t len) {
    if (!buf) {
        return VALKEY_RDMA_FFM_ERR;
    }
    valkey_rdma_engine_t eng;
    memset(&eng, 0, sizeof(eng));
    eng.arena_head = arena_chunk_new(4096);
    eng.arena_cur = eng.arena_head;
    if (!eng.arena_head) {
        return VALKEY_RDMA_FFM_ERR;
    }
    valkey_rdma_reply_t rep;
    memset(&rep, 0, sizeof(rep));
    ssize_t rc = parse_resp_frame(&eng, buf, 0, len, 1, &rep);
    arena_free_tail(eng.arena_head);
    return (rc > 0) ? 1 : (rc == 0 ? 0 : VALKEY_RDMA_FFM_ERR);
}

/*-------------------------------------------------------------------------
 * Single-Call Fast Commands
 *-------------------------------------------------------------------------
 */

#define VK_PUBSUB_MAX_QUEUE 65536U

static int pubsub_reply_str_eq(const valkey_rdma_reply_t *r, const char *lit) {
    size_t n = strlen(lit);
    return r && r->type == VK_REPLY_STRING && r->str_len == n &&
           strncasecmp((const char *)r->ptr, lit, n) == 0;
}

/*
 * valkey_rdma_decode_pubsub_reply
 *      Decode a RESP2 array or RESP3 push reply into a valkey_rdma_pubsub_msg_t.
 *      Returns 1 on a recognized pub/sub frame, or VALKEY_RDMA_FFM_ERR otherwise.
 */
int32_t valkey_rdma_decode_pubsub_reply(const valkey_rdma_reply_t *rep,
                                        valkey_rdma_pubsub_msg_t *out) {
    memset(out, 0, sizeof(*out));
    if (!rep || (rep->type != VK_REPLY_ARRAY && rep->type != VK_REPLY_PUSH) || rep->str_len < 3) {
        return VALKEY_RDMA_FFM_ERR;
    }
    const valkey_rdma_reply_t *e = (const valkey_rdma_reply_t *)rep->ptr;
    if (pubsub_reply_str_eq(&e[0], "message") && rep->str_len >= 3) {
        out->kind = VK_PUBSUB_MESSAGE;
        out->channel_ptr = e[1].ptr;
        out->channel_len = e[1].str_len;
        out->payload_ptr = e[2].ptr;
        out->payload_len = e[2].str_len;
        return 1;
    }
    if (pubsub_reply_str_eq(&e[0], "pmessage") && rep->str_len >= 4) {
        out->kind = VK_PUBSUB_PMESSAGE;
        out->pattern_ptr = e[1].ptr;
        out->pattern_len = e[1].str_len;
        out->channel_ptr = e[2].ptr;
        out->channel_len = e[2].str_len;
        out->payload_ptr = e[3].ptr;
        out->payload_len = e[3].str_len;
        return 1;
    }
    if (pubsub_reply_str_eq(&e[0], "subscribe")) {
        out->kind = VK_PUBSUB_SUBSCRIBE;
        out->channel_ptr = e[1].ptr;
        out->channel_len = e[1].str_len;
        out->sub_count = e[2].integer;
        return 1;
    }
    if (pubsub_reply_str_eq(&e[0], "unsubscribe")) {
        out->kind = VK_PUBSUB_UNSUBSCRIBE;
        out->channel_ptr = e[1].ptr;
        out->channel_len = e[1].str_len;
        out->sub_count = e[2].integer;
        return 1;
    }
    if (pubsub_reply_str_eq(&e[0], "psubscribe")) {
        out->kind = VK_PUBSUB_PSUBSCRIBE;
        out->pattern_ptr = e[1].ptr;
        out->pattern_len = e[1].str_len;
        out->sub_count = e[2].integer;
        return 1;
    }
    if (pubsub_reply_str_eq(&e[0], "punsubscribe")) {
        out->kind = VK_PUBSUB_PUNSUBSCRIBE;
        out->pattern_ptr = e[1].ptr;
        out->pattern_len = e[1].str_len;
        out->sub_count = e[2].integer;
        return 1;
    }
    if (pubsub_reply_str_eq(&e[0], "smessage") && rep->str_len >= 3) {
        out->kind = VK_PUBSUB_SMESSAGE;
        out->channel_ptr = e[1].ptr;
        out->channel_len = e[1].str_len;
        out->payload_ptr = e[2].ptr;
        out->payload_len = e[2].str_len;
        return 1;
    }
    if (pubsub_reply_str_eq(&e[0], "ssubscribe")) {
        out->kind = VK_PUBSUB_SSUBSCRIBE;
        out->channel_ptr = e[1].ptr;
        out->channel_len = e[1].str_len;
        out->sub_count = e[2].integer;
        return 1;
    }
    if (pubsub_reply_str_eq(&e[0], "sunsubscribe")) {
        out->kind = VK_PUBSUB_SUNSUBSCRIBE;
        out->channel_ptr = e[1].ptr;
        out->channel_len = e[1].str_len;
        out->sub_count = e[2].integer;
        return 1;
    }
    return VALKEY_RDMA_FFM_ERR;
}

/*
 * valkey_rdma_engine_pubsub_enqueue
 *      Deep-copy a decoded pub/sub message into the engine's bounded FIFO queue
 *      so subsequent valkey_rdma_pubsub_poll() calls deliver it without loss.
 */
int32_t valkey_rdma_engine_pubsub_enqueue(valkey_rdma_engine_t *eng,
                                          const valkey_rdma_pubsub_msg_t *msg) {
    if (!eng || !msg) return VALKEY_RDMA_FFM_ERR;
    if (eng->pubsub_q_count >= VK_PUBSUB_MAX_QUEUE) {
        eng_set_error(eng, "pubsub: pending message queue full (%u messages)", VK_PUBSUB_MAX_QUEUE);
        return VALKEY_RDMA_FFM_ERR;
    }
    if (eng->pubsub_q_count == eng->pubsub_q_cap) {
        size_t new_cap = eng->pubsub_q_cap == 0 ? 16U : eng->pubsub_q_cap * 2U;
        if (new_cap > VK_PUBSUB_MAX_QUEUE) new_cap = VK_PUBSUB_MAX_QUEUE;
        if (new_cap <= eng->pubsub_q_cap) return VALKEY_RDMA_FFM_ERR;
        void *nbuf = calloc(new_cap, sizeof(*eng->pubsub_queue));
        if (!nbuf) {
            eng_set_error(eng, "pubsub: out of memory growing push queue");
            return VALKEY_RDMA_FFM_ERR;
        }
        if (eng->pubsub_queue) {
            for (size_t i = 0; i < eng->pubsub_q_count; i++) {
                size_t old_idx = (eng->pubsub_q_head + i) % eng->pubsub_q_cap;
                memcpy((uint8_t *)nbuf + i * sizeof(*eng->pubsub_queue),
                       &eng->pubsub_queue[old_idx], sizeof(*eng->pubsub_queue));
            }
            free(eng->pubsub_queue);
        }
        eng->pubsub_queue = nbuf;
        eng->pubsub_q_head = 0;
        eng->pubsub_q_cap = new_cap;
    }

    char *ch = NULL, *pat = NULL, *pay = NULL;
    if (msg->channel_len > 0 && msg->channel_ptr) {
        ch = (char *)malloc(msg->channel_len);
        if (!ch) goto oom;
        memcpy(ch, msg->channel_ptr, msg->channel_len);
    }
    if (msg->pattern_len > 0 && msg->pattern_ptr) {
        pat = (char *)malloc(msg->pattern_len);
        if (!pat) goto oom;
        memcpy(pat, msg->pattern_ptr, msg->pattern_len);
    }
    if (msg->payload_len > 0 && msg->payload_ptr) {
        pay = (char *)malloc(msg->payload_len);
        if (!pay) goto oom;
        memcpy(pay, msg->payload_ptr, msg->payload_len);
    }

    size_t tail = (eng->pubsub_q_head + eng->pubsub_q_count) % eng->pubsub_q_cap;
    eng->pubsub_queue[tail].kind = msg->kind;
    eng->pubsub_queue[tail].channel = ch;
    eng->pubsub_queue[tail].channel_len = msg->channel_len;
    eng->pubsub_queue[tail].pattern = pat;
    eng->pubsub_queue[tail].pattern_len = msg->pattern_len;
    eng->pubsub_queue[tail].payload = pay;
    eng->pubsub_queue[tail].payload_len = msg->payload_len;
    eng->pubsub_queue[tail].sub_count = msg->sub_count;
    eng->pubsub_q_count++;
    return VALKEY_RDMA_FFM_OK;

oom:
    free(ch);
    free(pat);
    free(pay);
    eng_set_error(eng, "pubsub: out of memory buffering message");
    return VALKEY_RDMA_FFM_ERR;
}

/*
 * valkey_rdma_engine_pubsub_dequeue
 *      Pop the oldest queued pub/sub message into the engine arena and populate
 *      out_msg. Returns 1 if a message was popped, 0 if empty, or < 0 on OOM.
 */
int32_t valkey_rdma_engine_pubsub_dequeue(valkey_rdma_engine_t *eng,
                                          valkey_rdma_pubsub_msg_t *out_msg) {
    if (!eng || !out_msg || eng->pubsub_q_count == 0) {
        return 0;
    }
    size_t idx = eng->pubsub_q_head;
    memset(out_msg, 0, sizeof(*out_msg));
    out_msg->kind = eng->pubsub_queue[idx].kind;
    out_msg->sub_count = eng->pubsub_queue[idx].sub_count;

    if (eng->pubsub_queue[idx].channel) {
        out_msg->channel_ptr = arena_copy_str(eng, (const uint8_t *)eng->pubsub_queue[idx].channel,
                                              eng->pubsub_queue[idx].channel_len);
        if (!out_msg->channel_ptr) return VALKEY_RDMA_FFM_ERR;
        out_msg->channel_len = eng->pubsub_queue[idx].channel_len;
    }
    if (eng->pubsub_queue[idx].pattern) {
        out_msg->pattern_ptr = arena_copy_str(eng, (const uint8_t *)eng->pubsub_queue[idx].pattern,
                                              eng->pubsub_queue[idx].pattern_len);
        if (!out_msg->pattern_ptr) return VALKEY_RDMA_FFM_ERR;
        out_msg->pattern_len = eng->pubsub_queue[idx].pattern_len;
    }
    if (eng->pubsub_queue[idx].payload) {
        out_msg->payload_ptr = arena_copy_str(eng, (const uint8_t *)eng->pubsub_queue[idx].payload,
                                              eng->pubsub_queue[idx].payload_len);
        if (!out_msg->payload_ptr) return VALKEY_RDMA_FFM_ERR;
        out_msg->payload_len = eng->pubsub_queue[idx].payload_len;
    }

    free(eng->pubsub_queue[idx].channel);
    free(eng->pubsub_queue[idx].pattern);
    free(eng->pubsub_queue[idx].payload);
    memset(&eng->pubsub_queue[idx], 0, sizeof(eng->pubsub_queue[idx]));
    eng->pubsub_q_head = (eng->pubsub_q_head + 1U) % eng->pubsub_q_cap;
    eng->pubsub_q_count--;
    return 1;
}

/*
 * valkey_rdma_engine_set_error_str
 *      Set the engine's last_error diagnostic string from a non-NUL-terminated buffer.
 */
void valkey_rdma_engine_set_error_str(valkey_rdma_engine_t *eng,
                                      const char *msg,
                                      uint32_t len) {
    if (!eng) return;
    eng_set_error(eng, "%.*s", (int)len, msg ? msg : "");
}

/*
 * valkey_rdma_engine_update_sub_state
 *      Update the engine's subscription and session_changed flags from a decoded
 *      pub/sub control acknowledgement.
 */
void valkey_rdma_engine_update_sub_state(valkey_rdma_engine_t *eng,
                                         int32_t kind,
                                         int64_t sub_count) {
    if (!eng) return;
    if (kind == VK_PUBSUB_SUBSCRIBE || kind == VK_PUBSUB_PSUBSCRIBE) {
        eng->subscribed_std = 1;
        eng->session_changed = 1;
    } else if (kind == VK_PUBSUB_SSUBSCRIBE) {
        eng->subscribed_shard = 1;
        eng->session_changed = 1;
    } else if (kind == VK_PUBSUB_UNSUBSCRIBE || kind == VK_PUBSUB_PUNSUBSCRIBE) {
        eng->session_changed = 1;
        if (sub_count == 0) eng->subscribed_std = 0;
    } else if (kind == VK_PUBSUB_SUNSUBSCRIBE) {
        eng->session_changed = 1;
        if (sub_count == 0) eng->subscribed_shard = 0;
    }
}

/*
 * valkey_rdma_engine_dispatch_push
 *      Deliver a non-pub/sub RESP3 push frame (e.g. CLIENT TRACKING invalidate)
 *      to the engine's registered push callback, if any.
 */
void valkey_rdma_engine_dispatch_push(valkey_rdma_engine_t *eng,
                                      const valkey_rdma_reply_t *rep) {
    if (eng && eng->push_cb && rep) {
        eng->push_cb(rep, eng->push_ctx);
    }
}

/*
 * valkey_rdma_engine_mark_disconnected
 *      Mark the underlying transport disconnected to prevent stream desync
 *      after a partial/timed-out/unexpected protocol state.
 */
void valkey_rdma_engine_mark_disconnected(valkey_rdma_engine_t *eng) {
    if (eng && eng->conn) {
        valkey_rdma_mark_disconnected(eng->conn);
    }
}

/*
 * read_command_reply
 *      Read a command reply, automatically draining any unsolicited RESP3 Push
 *      frames ('>', e.g. CLIENT TRACKING invalidate) unless `allow_push` is set
 *      (used for *SUBSCRIBE / *UNSUBSCRIBE which reply with Push frames in RESP3).
 *
 *      Also poisons the connection on VALKEY_RDMA_FFM_TIMEOUT so a delayed reply
 *      from a timed-out blocking command (BLPOP, XREAD BLOCK, etc.) can never
 *      desynchronize subsequent commands.
 */
static int32_t read_command_reply(valkey_rdma_engine_t *eng,
                                  int32_t timeout_ms,
                                  int allow_push,
                                  valkey_rdma_reply_t *out) {
    valkey_rdma_reply_t tmp;
    valkey_rdma_reply_t *dst = out ? out : &tmp;
    for (;;) {
        arena_mark_t saved = arena_save(eng);
        uint32_t saved_copied = eng->batch_replies_copied;
        int32_t rc = valkey_rdma_engine_read_one_reply(eng, timeout_ms, dst);
        if (UNLIKELY(rc != VALKEY_RDMA_FFM_OK)) {
            if (eng->conn) {
                valkey_rdma_mark_disconnected(eng->conn);
            }
            if (rc == VALKEY_RDMA_FFM_TIMEOUT) {
                eng_set_error(eng, "command read timeout (connection reset to prevent desync)");
            } else if (eng->last_error[0] == '\0' && eng->conn) {
                eng_set_error(eng, "%s", valkey_rdma_last_error(eng->conn));
            }
            return rc;
        }
        if (UNLIKELY(!allow_push && dst->type == VK_REPLY_PUSH)) {
            if (eng->push_cb) {
                /* Caller consumes pushes via push_cb; do not duplicate into pubsub_queue. */
                eng->push_cb(dst, eng->push_ctx);
            } else if (eng->subscribed_std || eng->subscribed_shard) {
                /* CB-1: Preserve RESP3 Pub/Sub push messages arriving during commands on a subscribed connection. */
                valkey_rdma_pubsub_msg_t pmsg;
                if (valkey_rdma_decode_pubsub_reply(dst, &pmsg) == 1) {
                    if (valkey_rdma_engine_pubsub_enqueue(eng, &pmsg) != VALKEY_RDMA_FFM_OK) {
                        if (eng->conn) valkey_rdma_mark_disconnected(eng->conn);
                        return VALKEY_RDMA_FFM_ERR;
                    }
                }
            }
            if (eng->batch_replies_copied == saved_copied) {
                arena_restore(eng, saved);
            }
            continue;
        }
        return VALKEY_RDMA_FFM_OK;
    }
}

/*
 * valkey_rdma_engine_read_cmd_reply
 *      Internal wrapper around read_command_reply() used by pub/sub control
 *      loops so timeouts/errors poison the connection and populate last_error.
 */
int32_t valkey_rdma_engine_read_cmd_reply(valkey_rdma_engine_t *eng,
                                          int32_t timeout_ms,
                                          int allow_push,
                                          valkey_rdma_reply_t *out) {
    return read_command_reply(eng, timeout_ms, allow_push, out);
}

static inline int is_pubsub_control_cmd(int32_t argc, const void *const *argv, const uint32_t *argv_lens) {
    if (UNLIKELY(argc <= 0 || !argv || !argv[0] || !argv_lens)) {
        return 0;
    }
    uint32_t n = argv_lens[0];
    if (LIKELY(n < 9U || n > 12U)) {
        return 0;
    }
    const char *c = (const char *)argv[0];
    return (n == 9  && strncasecmp(c, "SUBSCRIBE", 9) == 0) ||
           (n == 10 && strncasecmp(c, "PSUBSCRIBE", 10) == 0) ||
           (n == 10 && strncasecmp(c, "SSUBSCRIBE", 10) == 0) ||
           (n == 11 && strncasecmp(c, "UNSUBSCRIBE", 11) == 0) ||
           (n == 12 && strncasecmp(c, "PUNSUBSCRIBE", 12) == 0) ||
           (n == 12 && strncasecmp(c, "SUNSUBSCRIBE", 12) == 0);
}

static inline int32_t commit_and_read_ex(valkey_rdma_engine_t *eng, uint32_t tx_len, int allow_push, valkey_rdma_reply_t *out) {
    eng->m_commands_total++;
    int64_t rc = engine_tx_and_poll(eng, tx_len);
    if (UNLIKELY(rc < 0)) {
        eng->m_commands_failed++;
        if (eng->conn) {
            valkey_rdma_mark_disconnected(eng->conn);
        }
        if (rc == VALKEY_RDMA_FFM_TIMEOUT) {
            eng_set_error(eng, "command I/O timeout (connection reset to prevent desync)");
        } else {
            eng_set_error(eng, "%s", valkey_rdma_last_error(eng->conn));
        }
        return (int32_t)rc;
    }
    int32_t rrc = read_command_reply(eng, eng->io_timeout_ms, allow_push, out);
    if (UNLIKELY(rrc != VALKEY_RDMA_FFM_OK)) {
        eng->m_commands_failed++;
    }
    return rrc;
}

static inline int32_t commit_and_read(valkey_rdma_engine_t *eng, uint32_t tx_len, valkey_rdma_reply_t *out) {
    return commit_and_read_ex(eng, tx_len, 0, out);
}

static void apply_immediate_session_effect(valkey_rdma_engine_t *eng,
                                           int32_t argc,
                                           const void *const *argv,
                                           const uint32_t *argv_lens,
                                           const valkey_rdma_reply_t *rep) {
    if (!eng || argc <= 0 || !argv || !argv[0] || !argv_lens) {
        return;
    }
    if (rep && rep->type == VK_REPLY_ERROR) {
        return;
    }
    const char *cmd = (const char *)argv[0];
    uint32_t clen = argv_lens[0];

    if (clen == 4 && strncasecmp(cmd, "AUTH", 4) == 0) {
        if (argc == 2 && argv[1]) {
            (void)engine_set_auth_bytes(eng, NULL, 0, argv[1], argv_lens[1]);
            eng->session_changed = 1;
        } else if (argc >= 3 && argv[1] && argv[2]) {
            (void)engine_set_auth_bytes(eng, argv[1], argv_lens[1], argv[2], argv_lens[2]);
            eng->session_changed = 1;
        }
    } else if (clen == 6 && strncasecmp(cmd, "SELECT", 6) == 0 && argc >= 2 && argv[1]) {
        int64_t v = -1;
        if (parse_i64_strict((const uint8_t *)argv[1], (const uint8_t *)argv[1] + argv_lens[1], 0, &v) &&
            v >= 0 && v <= INT32_MAX) {
            eng->db_index = (int32_t)v;
            eng->session_changed = 1;
        }
    } else if (clen == 5 && strncasecmp(cmd, "HELLO", 5) == 0 && argc >= 2 && argv[1]) {
        int64_t v = 0;
        if (parse_i64_strict((const uint8_t *)argv[1], (const uint8_t *)argv[1] + argv_lens[1], 0, &v) &&
            (v == 2 || v == 3)) {
            eng->resp_version = (int32_t)v;
            eng->session_changed = 1;
        }
        /* Parse optional HELLO <proto> [AUTH <user> <pass>] [SETNAME <name>] clauses (CE-7). */
        for (int32_t i = 2; i < argc; ) {
            if (argv[i] && argv_lens[i] == 4 && strncasecmp((const char *)argv[i], "AUTH", 4) == 0 &&
                i + 2 < argc && argv[i + 1] && argv[i + 2]) {
                (void)engine_set_auth_bytes(eng, argv[i + 1], argv_lens[i + 1], argv[i + 2], argv_lens[i + 2]);
                eng->session_changed = 1;
                i += 3;
            } else if (argv[i] && argv_lens[i] == 7 && strncasecmp((const char *)argv[i], "SETNAME", 7) == 0 &&
                       i + 1 < argc && argv[i + 1]) {
                (void)resp_replace_heap_bytes(&eng->client_name, &eng->client_name_len, argv[i + 1], argv_lens[i + 1], 0);
                eng->session_changed = 1;
                i += 2;
            } else {
                i++;
            }
        }
    } else if (clen == 6 && strncasecmp(cmd, "CLIENT", 6) == 0 && argc >= 3 &&
               argv[1] && argv_lens[1] == 7 && strncasecmp((const char *)argv[1], "SETNAME", 7) == 0 && argv[2]) {
        (void)resp_replace_heap_bytes(&eng->client_name, &eng->client_name_len, argv[2], argv_lens[2], 0);
        eng->session_changed = 1;
    } else if (clen == 5 && strncasecmp(cmd, "WATCH", 5) == 0) {
        /* has_watch already makes session_changed() return 1 while active;
         * clearing via UNWATCH or EXEC restores a clean reusable connection. */
        eng->has_watch = 1;
    } else if (clen == 7 && strncasecmp(cmd, "UNWATCH", 7) == 0) {
        eng->has_watch = 0;
    } else if (clen == 5 && strncasecmp(cmd, "RESET", 5) == 0) {
        eng->db_index = 0;
        eng->resp_version = 2;
        eng->has_auth = 0;
        resp_secure_wipe_free(&eng->auth_user, &eng->auth_user_len);
        resp_secure_wipe_free(&eng->auth_pass, &eng->auth_pass_len);
        free(eng->client_name);
        eng->client_name = NULL;
        eng->client_name_len = 0;
        eng->in_transaction = 0;
        eng->has_watch = 0;
        eng->subscribed_std = 0;
        eng->subscribed_shard = 0;
        eng->tx_queued_count = 0;
        tracked_list_clear(&eng->tx_tracked);
        eng->session_changed = 1;
    } else if ((clen == 9  && strncasecmp(cmd, "SUBSCRIBE", 9) == 0) ||
               (clen == 10 && strncasecmp(cmd, "PSUBSCRIBE", 10) == 0)) {
        eng->subscribed_std = 1;
        eng->session_changed = 1;
    } else if (clen == 10 && strncasecmp(cmd, "SSUBSCRIBE", 10) == 0) {
        eng->subscribed_shard = 1;
        eng->session_changed = 1;
    } else if ((clen == 11 && strncasecmp(cmd, "UNSUBSCRIBE", 11) == 0) ||
               (clen == 12 && strncasecmp(cmd, "PUNSUBSCRIBE", 12) == 0)) {
        eng->session_changed = 1;
        if (rep && (rep->type == VK_REPLY_ARRAY || rep->type == VK_REPLY_PUSH) && rep->str_len >= 3) {
            const valkey_rdma_reply_t *e = (const valkey_rdma_reply_t *)rep->ptr;
            if (e && e[2].type == VK_REPLY_INTEGER && e[2].integer == 0) {
                eng->subscribed_std = 0;
            }
        }
    } else if (clen == 12 && strncasecmp(cmd, "SUNSUBSCRIBE", 12) == 0) {
        eng->session_changed = 1;
        if (rep && (rep->type == VK_REPLY_ARRAY || rep->type == VK_REPLY_PUSH) && rep->str_len >= 3) {
            const valkey_rdma_reply_t *e = (const valkey_rdma_reply_t *)rep->ptr;
            if (e && e[2].type == VK_REPLY_INTEGER && e[2].integer == 0) {
                eng->subscribed_shard = 0;
            }
        }
    }
}

static void sniff_session_command(valkey_rdma_engine_t *eng,
                                  int32_t argc,
                                  const void *const *argv,
                                  const uint32_t *argv_lens,
                                  const valkey_rdma_reply_t *rep) {
    if (UNLIKELY(!eng || argc <= 0 || !argv || !argv[0] || !argv_lens)) {
        return;
    }
    const char *cmd = (const char *)argv[0];
    uint32_t clen = argv_lens[0];

    /*
     * Fast-exit for common non-session commands when not inside MULTI:
     * all session/tx commands have length in [4..12] and start with one of
     * {A, C, D, E, H, M, P, R, S, U, W}.
     */
    if (LIKELY(!eng->in_transaction)) {
        if (LIKELY(clen < 4U || clen > 12U)) {
            return;
        }
        unsigned char c0 = (unsigned char)cmd[0] | 0x20U;
        if (LIKELY(c0 != 'a' && c0 != 'c' && c0 != 'd' && c0 != 'e' && c0 != 'h' &&
                   c0 != 'm' && c0 != 'p' && c0 != 'r' && c0 != 's' && c0 != 'u' && c0 != 'w')) {
            return;
        }
        if (rep && rep->type == VK_REPLY_ERROR && !(clen == 4 && c0 == 'e') && !(clen == 5 && c0 == 'r')) {
            return;
        }
    }

    /*
     * EXEC ends any active transaction regardless of whether the server
     * returns an array, nil (WATCH conflict), or -EXECABORT (CE-7).
     * Only clear has_watch if a transaction was actually active (a stray
     * EXEC without MULTI leaves server-side WATCHes intact).
     */
    if (clen == 4 && strncasecmp(cmd, "EXEC", 4) == 0) {
        int was_in_tx = eng->in_transaction;
        eng->in_transaction = 0;
        if (was_in_tx) {
            eng->has_watch = 0;
        }
        if (rep && rep->type == VK_REPLY_ARRAY && rep->ptr) {
            const valkey_rdma_reply_t *elems = (const valkey_rdma_reply_t *)rep->ptr;
            for (size_t i = 0; i < eng->tx_tracked.count; i++) {
                const tracked_cmd_t *tc = &eng->tx_tracked.items[i];
                if (tc->index < rep->str_len) {
                    apply_immediate_session_effect(eng, tc->argc, (const void *const *)tc->argv, tc->lens, &elems[tc->index]);
                }
            }
        }
        eng->tx_queued_count = 0;
        tracked_list_clear(&eng->tx_tracked);
        return;
    }

    if (clen == 7 && strncasecmp(cmd, "DISCARD", 7) == 0) {
        if (!rep || rep->type != VK_REPLY_ERROR) {
            eng->in_transaction = 0;
            eng->has_watch = 0;
            eng->tx_queued_count = 0;
            tracked_list_clear(&eng->tx_tracked);
        }
        return;
    }

    if (clen == 5 && strncasecmp(cmd, "RESET", 5) == 0) {
        apply_immediate_session_effect(eng, argc, argv, argv_lens, rep);
        return;
    }

    /* Commands queued inside MULTI do not take effect until EXEC commits (CE-7). */
    if (eng->in_transaction) {
        if (!rep || rep->type != VK_REPLY_ERROR) {
            if (is_session_tracking_cmd(argc, argv, argv_lens) &&
                !(clen == 5 && strncasecmp(cmd, "MULTI", 5) == 0) &&
                !(clen == 5 && strncasecmp(cmd, "WATCH", 5) == 0) &&
                !(clen == 7 && strncasecmp(cmd, "UNWATCH", 7) == 0)) {
                if (tracked_list_append(&eng->tx_tracked, eng->tx_queued_count, argc, argv, argv_lens) != 0) {
                    eng->session_changed = 1;
                }
            }
            eng->tx_queued_count++;
        }
        return;
    }

    if (rep && rep->type == VK_REPLY_ERROR) {
        return;
    }

    if (clen == 5 && strncasecmp(cmd, "MULTI", 5) == 0) {
        /* in_transaction already makes session_changed() return 1 while open;
         * a cleanly committed MULTI..EXEC without session mutations stays reusable. */
        eng->in_transaction = 1;
        eng->tx_queued_count = 0;
        tracked_list_clear(&eng->tx_tracked);
        return;
    }

    apply_immediate_session_effect(eng, argc, argv, argv_lens, rep);
}

int32_t valkey_rdma_cmd_ping(valkey_rdma_engine_t *eng) {
    if (UNLIKELY(!eng)) return VALKEY_RDMA_FFM_ERR;
    valkey_rdma_engine_reset_arena(eng);
    discard_pending_batch(eng);

    static const char ping_wire[] = "*1\r\n$4\r\nPING\r\n";
    uint8_t *dst = try_reserve_tx(eng, 14);
    valkey_rdma_reply_t rep;
    int32_t rc;
    if (LIKELY(dst != NULL)) {
        memcpy(dst, ping_wire, 14);
        rc = commit_and_read(eng, 14, &rep);
    } else {
        eng->m_commands_total++;
        rc = valkey_rdma_engine_send_raw(eng, ping_wire, 14);
        if (rc != VALKEY_RDMA_FFM_OK) { eng->m_commands_failed++; return rc; }
        rc = read_command_reply(eng, eng->io_timeout_ms, 0, &rep);
        if (rc != VALKEY_RDMA_FFM_OK) eng->m_commands_failed++;
    }
    if (UNLIKELY(rc != VALKEY_RDMA_FFM_OK)) return rc;
    if (UNLIKELY(rep.type == VK_REPLY_ERROR)) {
        eng_set_error(eng, "%.*s", (int)rep.str_len, (const char *)rep.ptr);
        return VALKEY_RDMA_FFM_SERVER_ERR;
    }
    if (UNLIKELY(eng->in_transaction)) {
        eng->tx_queued_count++;
    }
    return VALKEY_RDMA_FFM_OK;
}

int32_t valkey_rdma_cmd_get(valkey_rdma_engine_t *eng,
                            const void *key,
                            uint32_t key_len,
                            const void **out_ptr,
                            uint32_t *out_len) {
    if (UNLIKELY(!eng || (!key && key_len > 0))) return VALKEY_RDMA_FFM_ERR;
    valkey_rdma_engine_reset_arena(eng);
    discard_pending_batch(eng);

    static const char get_hdr[] = "*2\r\n$3\r\nGET\r\n";
    uint64_t total = 13ULL + bulk_encoded_len(key_len);
    if (UNLIKELY(total > MAX_CMD_BYTES)) {
        eng_set_error(eng, "RESP: GET command exceeds maximum size");
        return VALKEY_RDMA_FFM_ERR;
    }
    uint8_t *dst = try_reserve_tx(eng, total);
    valkey_rdma_reply_t rep;
    int32_t rc;

    if (LIKELY(dst != NULL)) {
        memcpy(dst, get_hdr, 13);
        write_bulk(dst + 13, key, key_len);
        rc = commit_and_read(eng, (uint32_t)total, &rep);
    } else {
        eng->m_commands_total++;
        if (ensure_tx_staging(eng, (size_t)total) != VALKEY_RDMA_FFM_OK) { eng->m_commands_failed++; return VALKEY_RDMA_FFM_ERR; }
        memcpy(eng->tx_staging, get_hdr, 13);
        write_bulk(eng->tx_staging + 13, key, key_len);
        rc = valkey_rdma_engine_send_raw(eng, eng->tx_staging, (uint32_t)total);
        if (rc != VALKEY_RDMA_FFM_OK) { eng->m_commands_failed++; return rc; }
        rc = read_command_reply(eng, eng->io_timeout_ms, 0, &rep);
        if (rc != VALKEY_RDMA_FFM_OK) eng->m_commands_failed++;
    }

    if (UNLIKELY(rc != VALKEY_RDMA_FFM_OK)) return rc;
    if (rep.type == VK_REPLY_NIL) {
        if (UNLIKELY(eng->in_transaction)) eng->tx_queued_count++;
        if (out_ptr) *out_ptr = NULL;
        if (out_len) *out_len = 0;
        return 0;
    }
    if (UNLIKELY(rep.type == VK_REPLY_ERROR)) {
        eng_set_error(eng, "%.*s", (int)rep.str_len, (const char *)rep.ptr);
        return VALKEY_RDMA_FFM_SERVER_ERR;
    }
    if (UNLIKELY(eng->in_transaction)) eng->tx_queued_count++;
    if (out_ptr) *out_ptr = rep.ptr;
    if (out_len) *out_len = rep.str_len;
    return 1;
}

int32_t valkey_rdma_cmd_set(valkey_rdma_engine_t *eng,
                            const void *key,
                            uint32_t key_len,
                            const void *val,
                            uint32_t val_len,
                            int64_t px_ms,
                            int32_t set_flags) {
    if (UNLIKELY(!eng || (!key && key_len > 0) || (!val && val_len > 0))) return VALKEY_RDMA_FFM_ERR;
    if (UNLIKELY(px_ms < 0)) {
        eng_set_error(eng, "SET: invalid negative expiry (px_ms=%lld)", (long long)px_ms);
        return VALKEY_RDMA_FFM_ERR;
    }
    valkey_rdma_engine_reset_arena(eng);
    discard_pending_batch(eng);

    if (LIKELY(px_ms == 0 && set_flags == VK_SET_FLAG_NONE)) {
        static const char set_hdr[] = "*3\r\n$3\r\nSET\r\n";
        uint64_t total = 13ULL + bulk_encoded_len(key_len) + bulk_encoded_len(val_len);
        if (UNLIKELY(total > MAX_CMD_BYTES)) {
            eng_set_error(eng, "RESP: SET command exceeds maximum size");
            return VALKEY_RDMA_FFM_ERR;
        }
        uint8_t *dst = try_reserve_tx(eng, total);
        valkey_rdma_reply_t rep;
        int32_t rc;
        if (LIKELY(dst != NULL)) {
            memcpy(dst, set_hdr, 13);
            uint8_t *p = write_bulk(dst + 13, key, key_len);
            write_bulk(p, val, val_len);
            rc = commit_and_read(eng, (uint32_t)total, &rep);
        } else {
            eng->m_commands_total++;
            if (ensure_tx_staging(eng, (size_t)total) != VALKEY_RDMA_FFM_OK) { eng->m_commands_failed++; return VALKEY_RDMA_FFM_ERR; }
            memcpy(eng->tx_staging, set_hdr, 13);
            uint8_t *p = write_bulk(eng->tx_staging + 13, key, key_len);
            write_bulk(p, val, val_len);
            rc = valkey_rdma_engine_send_raw(eng, eng->tx_staging, (uint32_t)total);
            if (rc != VALKEY_RDMA_FFM_OK) { eng->m_commands_failed++; return rc; }
            rc = read_command_reply(eng, eng->io_timeout_ms, 0, &rep);
            if (rc != VALKEY_RDMA_FFM_OK) eng->m_commands_failed++;
        }
        if (UNLIKELY(rc != VALKEY_RDMA_FFM_OK)) return rc;
        if (rep.type == VK_REPLY_NIL) {
            if (UNLIKELY(eng->in_transaction)) eng->tx_queued_count++;
            return 0;
        }
        if (UNLIKELY(rep.type == VK_REPLY_ERROR)) {
            eng_set_error(eng, "%.*s", (int)rep.str_len, (const char *)rep.ptr);
            return VALKEY_RDMA_FFM_SERVER_ERR;
        }
        if (UNLIKELY(eng->in_transaction)) eng->tx_queued_count++;
        return 1;
    }

    const void *argv[6];
    uint32_t lens[6];
    int32_t argc = 3;
    argv[0] = "SET"; lens[0] = 3;
    argv[1] = key;   lens[1] = key_len;
    argv[2] = val;   lens[2] = val_len;
    char px_buf[24];
    if (px_ms > 0) {
        uint32_t n = format_i64_buf(px_buf, px_ms);
        argv[argc] = "PX";    lens[argc] = 2; argc++;
        argv[argc] = px_buf;  lens[argc] = n; argc++;
    }
    if (set_flags == VK_SET_FLAG_NX) {
        argv[argc] = "NX"; lens[argc] = 2; argc++;
    } else if (set_flags == VK_SET_FLAG_XX) {
        argv[argc] = "XX"; lens[argc] = 2; argc++;
    }
    valkey_rdma_reply_t rep;
    int32_t rc = valkey_rdma_cmd_exec(eng, argc, argv, lens, &rep);
    if (rc != VALKEY_RDMA_FFM_OK) return rc;
    if (rep.type == VK_REPLY_NIL) return 0;
    if (rep.type == VK_REPLY_ERROR) {
        eng_set_error(eng, "%.*s", (int)rep.str_len, (const char *)rep.ptr);
        return VALKEY_RDMA_FFM_SERVER_ERR;
    }
    return 1;
}

/*
 * valkey_rdma_cmd_del
 *      Fast-path single-key DEL directly into TX MR (DEL is never session-tracking).
 */
int32_t valkey_rdma_cmd_del(valkey_rdma_engine_t *eng, const void *key, uint32_t key_len) {
    if (UNLIKELY(!eng || (!key && key_len > 0))) {
        eng_set_error(eng, "RESP: invalid command arguments");
        return VALKEY_RDMA_FFM_ERR;
    }
    valkey_rdma_engine_reset_arena(eng);
    discard_pending_batch(eng);

    static const char del_hdr[] = "*2\r\n$3\r\nDEL\r\n";
    uint64_t total = 13ULL + bulk_encoded_len(key_len);
    uint8_t *dst = LIKELY(total <= MAX_CMD_BYTES) ? try_reserve_tx(eng, total) : NULL;
    valkey_rdma_reply_t rep;
    int32_t rc;
    if (LIKELY(dst != NULL)) {
        memcpy(dst, del_hdr, 13);
        write_bulk(dst + 13, key, key_len);
        rc = commit_and_read(eng, (uint32_t)total, &rep);
        if (UNLIKELY(rc != VALKEY_RDMA_FFM_OK)) return rc;
        if (UNLIKELY(rep.type == VK_REPLY_ERROR)) {
            eng_set_error(eng, "%.*s", (int)rep.str_len, (const char *)rep.ptr);
            return VALKEY_RDMA_FFM_SERVER_ERR;
        }
        if (UNLIKELY(eng->in_transaction)) eng->tx_queued_count++;
        return (int32_t)rep.integer;
    }
    const void *argv[2] = {"DEL", key};
    uint32_t lens[2] = {3, key_len};
    rc = valkey_rdma_cmd_exec(eng, 2, argv, lens, &rep);
    if (rc != VALKEY_RDMA_FFM_OK) return rc;
    if (rep.type == VK_REPLY_ERROR) {
        eng_set_error(eng, "%.*s", (int)rep.str_len, (const char *)rep.ptr);
        return VALKEY_RDMA_FFM_SERVER_ERR;
    }
    return (int32_t)rep.integer;
}

/*
 * valkey_rdma_cmd_incrby
 *      Fast-path INCR / INCRBY directly into TX MR using stack decimal formatting
 *      (no snprintf). Never session-tracking.
 */
int32_t valkey_rdma_cmd_incrby(valkey_rdma_engine_t *eng,
                               const void *key,
                               uint32_t key_len,
                               int64_t delta,
                               int64_t *out_val) {
    if (UNLIKELY(!eng || (!key && key_len > 0))) {
        eng_set_error(eng, "RESP: invalid command arguments");
        return VALKEY_RDMA_FFM_ERR;
    }
    valkey_rdma_engine_reset_arena(eng);
    discard_pending_batch(eng);

    valkey_rdma_reply_t rep;
    int32_t rc;
    if (delta == 1) {
        static const char incr_hdr[] = "*2\r\n$4\r\nINCR\r\n";
        uint64_t total = 14ULL + bulk_encoded_len(key_len);
        uint8_t *dst = LIKELY(total <= MAX_CMD_BYTES) ? try_reserve_tx(eng, total) : NULL;
        if (LIKELY(dst != NULL)) {
            memcpy(dst, incr_hdr, 14);
            write_bulk(dst + 14, key, key_len);
            rc = commit_and_read(eng, (uint32_t)total, &rep);
            if (UNLIKELY(rc != VALKEY_RDMA_FFM_OK)) return rc;
            if (UNLIKELY(rep.type == VK_REPLY_ERROR)) {
                eng_set_error(eng, "%.*s", (int)rep.str_len, (const char *)rep.ptr);
                return VALKEY_RDMA_FFM_SERVER_ERR;
            }
            if (UNLIKELY(eng->in_transaction)) eng->tx_queued_count++;
            if (out_val) *out_val = rep.integer;
            return VALKEY_RDMA_FFM_OK;
        }
        const void *argv[2] = {"INCR", key};
        uint32_t lens[2] = {4, key_len};
        rc = valkey_rdma_cmd_exec(eng, 2, argv, lens, &rep);
    } else {
        char dbuf[24];
        uint32_t dlen = format_i64_buf(dbuf, delta);
        static const char incrby_hdr[] = "*3\r\n$6\r\nINCRBY\r\n";
        uint64_t total = 16ULL + bulk_encoded_len(key_len) + bulk_encoded_len(dlen);
        uint8_t *dst = LIKELY(total <= MAX_CMD_BYTES) ? try_reserve_tx(eng, total) : NULL;
        if (LIKELY(dst != NULL)) {
            memcpy(dst, incrby_hdr, 16);
            uint8_t *p = write_bulk(dst + 16, key, key_len);
            write_bulk(p, dbuf, dlen);
            rc = commit_and_read(eng, (uint32_t)total, &rep);
            if (UNLIKELY(rc != VALKEY_RDMA_FFM_OK)) return rc;
            if (UNLIKELY(rep.type == VK_REPLY_ERROR)) {
                eng_set_error(eng, "%.*s", (int)rep.str_len, (const char *)rep.ptr);
                return VALKEY_RDMA_FFM_SERVER_ERR;
            }
            if (UNLIKELY(eng->in_transaction)) eng->tx_queued_count++;
            if (out_val) *out_val = rep.integer;
            return VALKEY_RDMA_FFM_OK;
        }
        const void *argv[3] = {"INCRBY", key, dbuf};
        uint32_t lens[3] = {6, key_len, dlen};
        rc = valkey_rdma_cmd_exec(eng, 3, argv, lens, &rep);
    }
    if (rc != VALKEY_RDMA_FFM_OK) return rc;
    if (rep.type == VK_REPLY_ERROR) {
        eng_set_error(eng, "%.*s", (int)rep.str_len, (const char *)rep.ptr);
        return VALKEY_RDMA_FFM_SERVER_ERR;
    }
    if (out_val) *out_val = rep.integer;
    return VALKEY_RDMA_FFM_OK;
}

/*
 * valkey_rdma_cmd_hget
 *      Fast-path HGET directly into TX MR (HGET is never session-tracking).
 */
int32_t valkey_rdma_cmd_hget(valkey_rdma_engine_t *eng,
                             const void *key,
                             uint32_t key_len,
                             const void *field,
                             uint32_t field_len,
                             const void **out_ptr,
                             uint32_t *out_len) {
    if (UNLIKELY(!eng || (!key && key_len > 0) || (!field && field_len > 0))) {
        eng_set_error(eng, "RESP: invalid command arguments");
        return VALKEY_RDMA_FFM_ERR;
    }
    valkey_rdma_engine_reset_arena(eng);
    discard_pending_batch(eng);

    static const char hget_hdr[] = "*3\r\n$4\r\nHGET\r\n";
    uint64_t total = 14ULL + bulk_encoded_len(key_len) + bulk_encoded_len(field_len);
    uint8_t *dst = LIKELY(total <= MAX_CMD_BYTES) ? try_reserve_tx(eng, total) : NULL;
    valkey_rdma_reply_t rep;
    int32_t rc;
    if (LIKELY(dst != NULL)) {
        memcpy(dst, hget_hdr, 14);
        uint8_t *p = write_bulk(dst + 14, key, key_len);
        write_bulk(p, field, field_len);
        rc = commit_and_read(eng, (uint32_t)total, &rep);
        if (UNLIKELY(rc != VALKEY_RDMA_FFM_OK)) return rc;
        if (rep.type == VK_REPLY_NIL) {
            if (UNLIKELY(eng->in_transaction)) eng->tx_queued_count++;
            if (out_ptr) *out_ptr = NULL;
            if (out_len) *out_len = 0;
            return 0;
        }
        if (UNLIKELY(rep.type == VK_REPLY_ERROR)) {
            eng_set_error(eng, "%.*s", (int)rep.str_len, (const char *)rep.ptr);
            return VALKEY_RDMA_FFM_SERVER_ERR;
        }
        if (UNLIKELY(eng->in_transaction)) eng->tx_queued_count++;
        if (out_ptr) *out_ptr = rep.ptr;
        if (out_len) *out_len = rep.str_len;
        return 1;
    }
    const void *argv[3] = {"HGET", key, field};
    uint32_t lens[3] = {4, key_len, field_len};
    rc = valkey_rdma_cmd_exec(eng, 3, argv, lens, &rep);
    if (rc != VALKEY_RDMA_FFM_OK) return rc;
    if (rep.type == VK_REPLY_NIL) {
        if (out_ptr) *out_ptr = NULL;
        if (out_len) *out_len = 0;
        return 0;
    }
    if (rep.type == VK_REPLY_ERROR) {
        eng_set_error(eng, "%.*s", (int)rep.str_len, (const char *)rep.ptr);
        return VALKEY_RDMA_FFM_SERVER_ERR;
    }
    if (out_ptr) *out_ptr = rep.ptr;
    if (out_len) *out_len = rep.str_len;
    return 1;
}

/*
 * valkey_rdma_cmd_hset
 *      Fast-path HSET directly into TX MR (HSET is never session-tracking).
 */
int32_t valkey_rdma_cmd_hset(valkey_rdma_engine_t *eng,
                             const void *key,
                             uint32_t key_len,
                             const void *field,
                             uint32_t field_len,
                             const void *val,
                             uint32_t val_len) {
    if (UNLIKELY(!eng || (!key && key_len > 0) || (!field && field_len > 0) || (!val && val_len > 0))) {
        eng_set_error(eng, "RESP: invalid command arguments");
        return VALKEY_RDMA_FFM_ERR;
    }
    valkey_rdma_engine_reset_arena(eng);
    discard_pending_batch(eng);

    static const char hset_hdr[] = "*4\r\n$4\r\nHSET\r\n";
    uint64_t total = 14ULL + bulk_encoded_len(key_len) + bulk_encoded_len(field_len) + bulk_encoded_len(val_len);
    uint8_t *dst = LIKELY(total <= MAX_CMD_BYTES) ? try_reserve_tx(eng, total) : NULL;
    valkey_rdma_reply_t rep;
    int32_t rc;
    if (LIKELY(dst != NULL)) {
        memcpy(dst, hset_hdr, 14);
        uint8_t *p = write_bulk(dst + 14, key, key_len);
        p = write_bulk(p, field, field_len);
        write_bulk(p, val, val_len);
        rc = commit_and_read(eng, (uint32_t)total, &rep);
        if (UNLIKELY(rc != VALKEY_RDMA_FFM_OK)) return rc;
        if (UNLIKELY(rep.type == VK_REPLY_ERROR)) {
            eng_set_error(eng, "%.*s", (int)rep.str_len, (const char *)rep.ptr);
            return VALKEY_RDMA_FFM_SERVER_ERR;
        }
        if (UNLIKELY(eng->in_transaction)) eng->tx_queued_count++;
        return (int32_t)rep.integer;
    }
    const void *argv[4] = {"HSET", key, field, val};
    uint32_t lens[4] = {4, key_len, field_len, val_len};
    rc = valkey_rdma_cmd_exec(eng, 4, argv, lens, &rep);
    if (rc != VALKEY_RDMA_FFM_OK) return rc;
    if (rep.type == VK_REPLY_ERROR) {
        eng_set_error(eng, "%.*s", (int)rep.str_len, (const char *)rep.ptr);
        return VALKEY_RDMA_FFM_SERVER_ERR;
    }
    return (int32_t)rep.integer;
}

int32_t valkey_rdma_cmd_exec(valkey_rdma_engine_t *eng,
                             int32_t argc,
                             const void *const *argv,
                             const uint32_t *argv_lens,
                             valkey_rdma_reply_t *out_reply) {
    if (UNLIKELY(!eng || argc <= 0 || !argv || !argv_lens)) {
        return VALKEY_RDMA_FFM_ERR;
    }
    valkey_rdma_engine_reset_arena(eng);
    discard_pending_batch(eng);

    valkey_rdma_reply_t local_rep;
    valkey_rdma_reply_t *target_rep = out_reply ? out_reply : &local_rep;
    int allow_push = is_pubsub_control_cmd(argc, argv, argv_lens);
    int32_t rc;

    uint64_t total = calc_resp_argv_len(eng, argc, argv, argv_lens);
    if (UNLIKELY(total == 0)) {
        return VALKEY_RDMA_FFM_ERR;
    }
    uint8_t *dst = try_reserve_tx(eng, total);
    if (LIKELY(dst != NULL)) {
        encode_resp_argv(dst, argc, argv, argv_lens);
        rc = commit_and_read_ex(eng, (uint32_t)total, allow_push, target_rep);
    } else {
        eng->m_commands_total++;
        if (ensure_tx_staging(eng, (size_t)total) != VALKEY_RDMA_FFM_OK) {
            eng->m_commands_failed++;
            return VALKEY_RDMA_FFM_ERR;
        }
        encode_resp_argv(eng->tx_staging, argc, argv, argv_lens);
        rc = valkey_rdma_engine_send_raw(eng, eng->tx_staging, (uint32_t)total);
        if (rc != VALKEY_RDMA_FFM_OK) {
            eng->m_commands_failed++;
        } else {
            rc = read_command_reply(eng, eng->io_timeout_ms, allow_push, target_rep);
            if (rc != VALKEY_RDMA_FFM_OK) {
                eng->m_commands_failed++;
            }
        }
    }
    if (LIKELY(rc == VALKEY_RDMA_FFM_OK)) {
        sniff_session_command(eng, argc, argv, argv_lens, target_rep);
    } else if (argv[0] && ((argv_lens[0] == 4 && strncasecmp((const char *)argv[0], "EXEC", 4) == 0) ||
                           (argv_lens[0] == 7 && strncasecmp((const char *)argv[0], "DISCARD", 7) == 0))) {
        valkey_rdma_engine_clear_tx_state(eng);
    }
    return rc;
}

/*-------------------------------------------------------------------------
 * C-Side Zero-Copy Pipelined Batch API
 *-------------------------------------------------------------------------
 */

void valkey_rdma_batch_reset(valkey_rdma_engine_t *eng) {
    if (!eng) return;
    discard_pending_batch(eng);
    valkey_rdma_engine_reset_arena(eng);
}

static int32_t batch_flush_tx_only(valkey_rdma_engine_t *eng) {
    if (eng->batch_tx_bytes == 0) {
        return VALKEY_RDMA_FFM_OK;
    }
    uint32_t bytes = eng->batch_tx_bytes;
    eng->batch_tx_bytes = 0;
    eng->batch_flushed = 1;
    int32_t rc = valkey_rdma_tx_commit(eng->conn, bytes);
    if (rc != VALKEY_RDMA_FFM_OK) {
        if (eng->conn) {
            valkey_rdma_mark_disconnected(eng->conn);
        }
        eng_set_error(eng, "%s", valkey_rdma_last_error(eng->conn));
    }
    return rc;
}

int32_t valkey_rdma_batch_add(valkey_rdma_engine_t *eng,
                              int32_t argc,
                              const void *const *argv,
                              const uint32_t *argv_lens) {
    if (UNLIKELY(!eng || argc <= 0 || !argv || !argv_lens)) return VALKEY_RDMA_FFM_ERR;

    uint64_t total = calc_resp_argv_len(eng, argc, argv, argv_lens);
    if (UNLIKELY(total == 0)) {
        return VALKEY_RDMA_FFM_ERR;
    }

    int track_session = is_session_tracking_cmd(argc, argv, argv_lens);
    uint32_t cmd_idx = eng->batch_count;

    uint8_t *dst = try_reserve_tx(eng, total);
    if (LIKELY(dst != NULL)) {
        if (UNLIKELY(track_session)) {
            if (tracked_list_append(&eng->batch_tracked, cmd_idx, argc, argv, argv_lens) != VALKEY_RDMA_FFM_OK) {
                eng_set_error(eng, "RDMA engine: out of memory tracking batch session command");
                return VALKEY_RDMA_FFM_ERR;
            }
        }
        encode_resp_argv(dst, argc, argv, argv_lens);
        eng->batch_tx_bytes += (uint32_t)total;
        eng->batch_count++;
        return VALKEY_RDMA_FFM_OK;
    }

    int32_t rc = batch_flush_tx_only(eng);
    if (rc != VALKEY_RDMA_FFM_OK) return rc;

    dst = try_reserve_tx(eng, total);
    if (dst != NULL) {
        if (UNLIKELY(track_session)) {
            if (tracked_list_append(&eng->batch_tracked, cmd_idx, argc, argv, argv_lens) != VALKEY_RDMA_FFM_OK) {
                eng_set_error(eng, "RDMA engine: out of memory tracking batch session command");
                return VALKEY_RDMA_FFM_ERR;
            }
        }
        encode_resp_argv(dst, argc, argv, argv_lens);
        eng->batch_tx_bytes += (uint32_t)total;
        eng->batch_count++;
        return VALKEY_RDMA_FFM_OK;
    }

    if (ensure_tx_staging(eng, (size_t)total) != VALKEY_RDMA_FFM_OK) return VALKEY_RDMA_FFM_ERR;
    if (UNLIKELY(track_session)) {
        if (tracked_list_append(&eng->batch_tracked, cmd_idx, argc, argv, argv_lens) != VALKEY_RDMA_FFM_OK) {
            eng_set_error(eng, "RDMA engine: out of memory tracking batch session command");
            return VALKEY_RDMA_FFM_ERR;
        }
    }
    encode_resp_argv(eng->tx_staging, argc, argv, argv_lens);
    eng->batch_flushed = 1;
    rc = valkey_rdma_engine_send_raw(eng, eng->tx_staging, (uint32_t)total);
    if (rc != VALKEY_RDMA_FFM_OK) return rc;
    eng->batch_count++;
    return VALKEY_RDMA_FFM_OK;
}

int32_t valkey_rdma_batch_add_ping(valkey_rdma_engine_t *eng) {
    if (UNLIKELY(!eng)) return VALKEY_RDMA_FFM_ERR;
    static const char ping_wire[] = "*1\r\n$4\r\nPING\r\n";
    uint8_t *dst = try_reserve_tx(eng, 14);
    if (LIKELY(dst != NULL)) {
        memcpy(dst, ping_wire, 14);
        eng->batch_tx_bytes += 14;
        eng->batch_count++;
        return VALKEY_RDMA_FFM_OK;
    }
    const void *argv[1] = {"PING"};
    uint32_t lens[1] = {4};
    return valkey_rdma_batch_add(eng, 1, argv, lens);
}

/*
 * valkey_rdma_batch_add_get
 *      Fast-path pipelined GET encoder directly into the TX MR. GET is never
 *      a session-tracking command, so bypassing is_session_tracking_cmd() and
 *      generic argv encoding preserves session/MULTI invariants while falling
 *      back to valkey_rdma_batch_add() when TX space must flush or stage.
 */
int32_t valkey_rdma_batch_add_get(valkey_rdma_engine_t *eng, const void *key, uint32_t key_len) {
    if (UNLIKELY(!eng || (!key && key_len > 0))) {
        eng_set_error(eng, "RESP: invalid command arguments");
        return VALKEY_RDMA_FFM_ERR;
    }
    static const char get_hdr[] = "*2\r\n$3\r\nGET\r\n";
    uint64_t total = 13ULL + bulk_encoded_len(key_len);
    if (LIKELY(total <= MAX_CMD_BYTES)) {
        uint8_t *dst = try_reserve_tx(eng, total);
        if (LIKELY(dst != NULL)) {
            memcpy(dst, get_hdr, 13);
            write_bulk(dst + 13, key, key_len);
            eng->batch_tx_bytes += (uint32_t)total;
            eng->batch_count++;
            return VALKEY_RDMA_FFM_OK;
        }
    }
    const void *argv[2] = {"GET", key};
    uint32_t lens[2] = {3, key_len};
    return valkey_rdma_batch_add(eng, 2, argv, lens);
}

/*
 * valkey_rdma_batch_add_set
 *      Fast-path pipelined SET encoder directly into the TX MR. SET is never
 *      a session-tracking command; falls back to valkey_rdma_batch_add() when
 *      TX space must flush or stage.
 */
int32_t valkey_rdma_batch_add_set(valkey_rdma_engine_t *eng,
                                  const void *key,
                                  uint32_t key_len,
                                  const void *val,
                                  uint32_t val_len) {
    if (UNLIKELY(!eng || (!key && key_len > 0) || (!val && val_len > 0))) {
        eng_set_error(eng, "RESP: invalid command arguments");
        return VALKEY_RDMA_FFM_ERR;
    }
    static const char set_hdr[] = "*3\r\n$3\r\nSET\r\n";
    uint64_t total = 13ULL + bulk_encoded_len(key_len) + bulk_encoded_len(val_len);
    if (LIKELY(total <= MAX_CMD_BYTES)) {
        uint8_t *dst = try_reserve_tx(eng, total);
        if (LIKELY(dst != NULL)) {
            memcpy(dst, set_hdr, 13);
            uint8_t *p = write_bulk(dst + 13, key, key_len);
            write_bulk(p, val, val_len);
            eng->batch_tx_bytes += (uint32_t)total;
            eng->batch_count++;
            return VALKEY_RDMA_FFM_OK;
        }
    }
    const void *argv[3] = {"SET", key, val};
    uint32_t lens[3] = {3, key_len, val_len};
    return valkey_rdma_batch_add(eng, 3, argv, lens);
}

static int batch_tracked_has_tx_end_from(const valkey_rdma_engine_t *eng, size_t start_pos) {
    for (size_t j = start_pos; j < eng->batch_tracked.count; j++) {
        const tracked_cmd_t *tc = &eng->batch_tracked.items[j];
        if (tc->argc > 0 && tc->argv && tc->argv[0] && tc->lens) {
            if ((tc->lens[0] == 4 && strncasecmp(tc->argv[0], "EXEC", 4) == 0) ||
                (tc->lens[0] == 7 && strncasecmp(tc->argv[0], "DISCARD", 7) == 0)) {
                return 1;
            }
        }
    }
    return 0;
}

int32_t valkey_rdma_batch_exec(valkey_rdma_engine_t *eng,
                               valkey_rdma_reply_t *out_replies,
                               int32_t max_replies) {
    if (UNLIKELY(!eng)) return VALKEY_RDMA_FFM_ERR;
    uint32_t count = eng->batch_count;
    if (count == 0) {
        return 0;
    }

    valkey_rdma_engine_reset_arena(eng);
    eng->m_commands_total += count;

    if (eng->batch_tx_bytes > 0) {
        uint32_t bytes = eng->batch_tx_bytes;
        eng->batch_tx_bytes = 0;
        eng->batch_flushed = 1;
        int64_t rc = engine_tx_and_poll(eng, bytes);
        if (UNLIKELY(rc < 0)) {
            if (batch_tracked_has_tx_end_from(eng, 0)) {
                valkey_rdma_engine_clear_tx_state(eng);
            }
            eng->batch_count = 0;
            eng->batch_flushed = 0;
            tracked_list_clear(&eng->batch_tracked);
            eng->m_commands_failed += count;
            if (eng->conn) {
                valkey_rdma_mark_disconnected(eng->conn);
            }
            if (rc == VALKEY_RDMA_FFM_TIMEOUT) {
                eng_set_error(eng, "batch I/O timeout (connection reset to prevent desync)");
            } else {
                eng_set_error(eng, "%s", valkey_rdma_last_error(eng->conn));
            }
            return (int32_t)rc;
        }
    }

    eng->batch_replies_out = (out_replies && max_replies > 0) ? out_replies : NULL;
    eng->batch_replies_parsed = 0;
    eng->batch_replies_copied = 0;

    size_t track_pos = 0;
    for (uint32_t i = 0; i < count; i++) {
        const tracked_cmd_t *tc = NULL;
        size_t cur_track_pos = track_pos;
        if (UNLIKELY(track_pos < eng->batch_tracked.count && eng->batch_tracked.items[track_pos].index == i)) {
            tc = &eng->batch_tracked.items[track_pos++];
        }
        int allow_push = tc ? is_pubsub_control_cmd(tc->argc, (const void *const *)tc->argv, tc->lens) : 0;
        valkey_rdma_reply_t local_rep;
        int store_out = (out_replies && (int32_t)i < max_replies);
        valkey_rdma_reply_t *slot = store_out ? &out_replies[i] : &local_rep;
        int32_t rc = read_command_reply(eng, eng->io_timeout_ms, allow_push, slot);
        if (UNLIKELY(rc != VALKEY_RDMA_FFM_OK)) {
            eng->batch_replies_out = NULL;
            eng->batch_replies_parsed = 0;
            eng->batch_replies_copied = 0;
            if (batch_tracked_has_tx_end_from(eng, cur_track_pos)) {
                valkey_rdma_engine_clear_tx_state(eng);
            }
            eng->batch_count = 0;
            eng->batch_flushed = 0;
            tracked_list_clear(&eng->batch_tracked);
            eng->m_commands_failed += (count - i);
            if (eng->conn) {
                valkey_rdma_mark_disconnected(eng->conn);
            }
            return rc;
        }
        if (store_out) {
            eng->batch_replies_parsed = i + 1U;
        }
        if (UNLIKELY(tc != NULL)) {
            sniff_session_command(eng, tc->argc, (const void *const *)tc->argv, tc->lens, slot);
        } else if (UNLIKELY(eng->in_transaction && slot->type != VK_REPLY_ERROR)) {
            eng->tx_queued_count++;
        }
    }

    eng->batch_replies_out = NULL;
    eng->batch_replies_parsed = 0;
    eng->batch_replies_copied = 0;
    eng->batch_count = 0;
    eng->batch_flushed = 0;
    tracked_list_clear(&eng->batch_tracked);
    return (int32_t)count;
}

/*
 * valkey_rdma_batch_ping_exec
 *      Execute `count` pipelined PINGs with a single upfront TX MR reservation
 *      when all `14 * count` wire bytes fit contiguously (falling back to
 *      per-PING batching on wrap/overflow). PING is never session-tracking.
 */
int32_t valkey_rdma_batch_ping_exec(valkey_rdma_engine_t *eng, int32_t count) {
    if (UNLIKELY(!eng || count <= 0)) return VALKEY_RDMA_FFM_ERR;
    valkey_rdma_batch_reset(eng);
    static const char ping_wire[] = "*1\r\n$4\r\nPING\r\n";
    uint64_t total = (uint64_t)(uint32_t)count * 14ULL;
    uint8_t *dst = try_reserve_tx(eng, total);
    if (LIKELY(dst != NULL)) {
        for (int32_t i = 0; i < count; i++) {
            memcpy(dst + (size_t)i * 14U, ping_wire, 14);
        }
        eng->batch_tx_bytes += (uint32_t)total;
        eng->batch_count += (uint32_t)count;
        return valkey_rdma_batch_exec(eng, NULL, 0);
    }
    for (int32_t i = 0; i < count; i++) {
        int32_t rc = valkey_rdma_batch_add_ping(eng);
        if (UNLIKELY(rc != VALKEY_RDMA_FFM_OK)) return rc;
    }
    return valkey_rdma_batch_exec(eng, NULL, 0);
}

/*
 * valkey_rdma_engine_poll_push
 *      Poll for an unsolicited RESP3 Push frame (e.g. CLIENT TRACKING
 *      invalidation) up to `timeout_ms`. Resets the per-engine arena before
 *      reading so repeated polling never grows memory.
 */
int32_t valkey_rdma_engine_poll_push(valkey_rdma_engine_t *eng,
                                     int32_t timeout_ms,
                                     valkey_rdma_reply_t *out_reply) {
    if (UNLIKELY(!eng || !out_reply)) {
        return VALKEY_RDMA_FFM_ERR;
    }
    if (UNLIKELY(!eng->conn || !valkey_rdma_is_connected(eng->conn))) {
        eng_set_error(eng, "poll_push: engine not connected");
        return VALKEY_RDMA_FFM_ERR;
    }
    valkey_rdma_engine_reset_arena(eng);
    int32_t rc = valkey_rdma_engine_read_one_reply(eng, timeout_ms, out_reply);
    if (rc == VALKEY_RDMA_FFM_OK) {
        return 1;
    }
    if (rc == VALKEY_RDMA_FFM_TIMEOUT) {
        return 0;
    }
    return rc;
}

/*
 * valkey_rdma_engine_send_ping
 *      Send a raw RESP PING without consuming replies so callers polling
 *      RESP3 push frames never discard interleaved invalidations.
 */
int32_t valkey_rdma_engine_send_ping(valkey_rdma_engine_t *eng) {
    if (UNLIKELY(!eng || !eng->conn || !valkey_rdma_is_connected(eng->conn))) {
        if (eng) {
            eng_set_error(eng, "send_ping: engine not connected");
        }
        return VALKEY_RDMA_FFM_ERR;
    }
    if (UNLIKELY(eng->batch_count > 0 || eng->batch_flushed)) {
        eng_set_error(eng, "send_ping: cannot send raw PING while a batch is in progress");
        return VALKEY_RDMA_FFM_ERR;
    }
    static const char ping_resp[] = "*1\r\n$4\r\nPING\r\n";
    int32_t rc = valkey_rdma_engine_send_raw(eng, ping_resp, (uint32_t)(sizeof(ping_resp) - 1U));
    if (rc != VALKEY_RDMA_FFM_OK) {
        valkey_rdma_mark_disconnected(eng->conn);
    } else {
        /* Unconsumed PONG alters reply framing; prevent returning this handle to a pool. */
        eng->session_changed = 1;
    }
    return rc;
}

/*
 * valkey_rdma_reply_free
 *      Release the single heap block owned by a caller-owned reply returned
 *      from valkey_rdma_cluster_exec(). Safe on NULL or scalar/nil replies.
 */
void valkey_rdma_reply_free(valkey_rdma_reply_t *reply) {
    if (!reply) return;
    if (reply->ptr != NULL &&
        (reply->type == VK_REPLY_STRING ||
         reply->type == VK_REPLY_ERROR ||
         reply->type == VK_REPLY_ARRAY ||
         reply->type == VK_REPLY_MAP ||
         reply->type == VK_REPLY_PUSH)) {
        free((void *)reply->ptr);
    }
    reply->ptr = NULL;
    reply->str_len = 0;
    reply->type = VK_REPLY_NIL;
}

/*
 * valkey_rdma_buffer_free
 *      Release a heap buffer returned by valkey_rdma_cluster_get().
 */
void valkey_rdma_buffer_free(void *ptr) {
    free(ptr);
}
