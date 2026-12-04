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

#include <errno.h>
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
#define MAX_CONTAINER_ELEMS  (4U * 1024U * 1024U)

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
    size_t rx_boundary_len;
    size_t rx_boundary_cap;

    /* Active batch/pipeline state. */
    uint32_t batch_count;
    uint32_t batch_tx_bytes;

    /* Reconnect endpoint & transport configuration. */
    char host[256];
    int32_t port;
    char src_addr[128];
    uint32_t rx_buf_size;
    int32_t connect_timeout_ms;
    int32_t transport;
    int32_t tcp_fallback_port;

    /* Session state automatically replayed on valkey_rdma_engine_reconnect(). */
    char auth_user[128];
    char auth_pass[256];
    int32_t has_auth;
    int32_t db_index;
    int32_t resp_version;
    char client_name[128];
    int32_t in_transaction;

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

    char last_error[256];
};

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

static inline uint32_t bulk_encoded_len(uint32_t len) {
    return 1U + u32_digits(len) + 2U + len + 2U;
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

static uint32_t calc_resp_argv_len(int32_t argc, const uint32_t *argv_lens) {
    uint32_t total = 1U + u32_digits((uint32_t)argc) + 2U;
    for (int32_t i = 0; i < argc; i++) {
        total += bulk_encoded_len(argv_lens[i]);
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
    if (LIKELY(eng->tx_staging_cap >= needed)) {
        return VALKEY_RDMA_FFM_OK;
    }
    size_t ncap = eng->tx_staging_cap ? eng->tx_staging_cap * 2 : INITIAL_STAGING_CAP;
    while (ncap < needed) {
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
static inline uint8_t *try_reserve_tx(valkey_rdma_engine_t *eng, uint32_t needed) {
    if (UNLIKELY(!eng || !eng->conn)) {
        return NULL;
    }
    valkey_rdma_state_t *st = (valkey_rdma_state_t *)eng->conn;
    if (UNLIKELY(!st->connected)) {
        return NULL;
    }
    uint32_t pos = st->tx_offset + eng->batch_tx_bytes;
    if (LIKELY(st->tx_length - pos >= needed)) {
        return (uint8_t *)valkey_rdma_tx_base(eng->conn) + pos;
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

static inline int64_t parse_i64(const uint8_t *p, const uint8_t *end) {
    int neg = 0;
    if (p < end && *p == '-') {
        neg = 1;
        p++;
    }
    uint64_t v = 0;
    while (p < end) {
        uint8_t ch = *p++;
        if (ch < '0' || ch > '9') {
            break;
        }
        uint64_t d = (uint64_t)(ch - '0');
        if (v > (UINT64_MAX - d) / 10ULL) {
            return neg ? INT64_MIN : INT64_MAX;
        }
        v = v * 10ULL + d;
    }
    if (neg) {
        return (v >= (uint64_t)INT64_MAX + 1ULL) ? INT64_MIN : -(int64_t)v;
    }
    return (v > (uint64_t)INT64_MAX) ? INT64_MAX : (int64_t)v;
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
        if (out) {
            out->type = VK_REPLY_INTEGER;
            out->str_len = 0;
            out->integer = parse_i64(buf + pos, crlf);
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
        int64_t blen = parse_i64(buf + pos, crlf);
        size_t data_start = (size_t)(crlf - buf) + 2;
        if (blen < 0) {
            if (out) {
                memset(out, 0, sizeof(*out));
                out->type = VK_REPLY_NIL;
            }
            return (ssize_t)data_start;
        }
        if (UNLIKELY((uint64_t)blen > MAX_BULK_LEN)) {
            eng_set_error(eng, "RESP: bulk length %lld exceeds maximum", (long long)blen);
            return VALKEY_RDMA_FFM_ERR;
        }
        if (data_start > limit || (size_t)blen + 2U > limit - data_start) {
            return 0;
        }
        size_t data_end = data_start + (size_t)blen;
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
            out->dbl = strtod(tmp, NULL);
        }
        return (ssize_t)((size_t)(crlf - buf) + 2);
    }
    case '|': {
        /* RESP3 out-of-band attributes map preceding an actual reply frame. */
        const uint8_t *crlf = find_crlf(buf, pos, limit);
        if (!crlf) return 0;
        int64_t count = parse_i64(buf + pos, crlf);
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
        int64_t count = parse_i64(buf + pos, crlf);
        size_t cur = (size_t)(crlf - buf) + 2;
        if (count < 0) {
            if (out) {
                memset(out, 0, sizeof(*out));
                out->type = VK_REPLY_NIL;
            }
            return (ssize_t)cur;
        }
        int is_map = (type == '%');
        if (UNLIKELY((uint64_t)count > (is_map ? MAX_CONTAINER_ELEMS / 2U : MAX_CONTAINER_ELEMS))) {
            eng_set_error(eng, "RESP: container count %lld exceeds maximum", (long long)count);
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

    if (previous_avail == 0) {
        if (st->recv_offset < st->rx_offset) {
            return (int64_t)(st->rx_offset - st->recv_offset);
        }
        if (UNLIKELY(valkey_rdma_conn_transport(c) != VALKEY_TRANSPORT_RDMA)) {
            return valkey_rdma_rx_wait(c, timeout_ms > 0 ? timeout_ms : eng->io_timeout_ms, 0);
        }
        int64_t avail = valkey_rdma_rx_poll_spin(c, eng->busy_poll ? FAST_SPIN_ITERS : 256);
        if (avail != 0) {
            return avail;
        }
        if (eng->busy_poll) {
            int32_t tmo = timeout_ms > 0 ? timeout_ms : eng->io_timeout_ms;
            int64_t rc = valkey_rdma_rx_wait(c, tmo, tmo > 0 ? 500 : 0);
            return rc;
        }
        return valkey_rdma_rx_wait(c, timeout_ms, eng->spin_us);
    }

    if (UNLIKELY(valkey_rdma_conn_transport(c) != VALKEY_TRANSPORT_RDMA)) {
        return valkey_rdma_tcp_rx_wait_more(c, previous_avail, timeout_ms > 0 ? timeout_ms : eng->io_timeout_ms);
    }

    /* Waiting for more bytes beyond previous_avail for an incomplete RDMA frame */
    for (int spin = 0; spin < FAST_SPIN_ITERS; spin++) {
        int64_t avail = valkey_rdma_rx_poll(c);
        if (avail < 0 || avail > (int64_t)previous_avail) {
            return avail;
        }
    }
    if (timeout_ms == 0) {
        return VALKEY_RDMA_FFM_TIMEOUT;
    }
    int64_t rc = valkey_rdma_process_events(c);
    if (rc < 0 || rc > (int64_t)previous_avail) {
        return rc;
    }
    return valkey_rdma_rx_wait(c, timeout_ms > 0 ? timeout_ms : eng->io_timeout_ms, eng->spin_us);
}

/*
 * valkey_rdma_engine_read_one_reply
 *      Read and parse one complete RESP2/RESP3 reply from the RDMA RX stream,
 *      transparently handling replies that straddle the end of recv_buf.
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

    for (;;) {
        if (UNLIKELY(eng->rx_boundary_len > 0)) {
            arena_mark_t saved_arena = arena_save(eng);
            ssize_t next = parse_resp_frame(eng, eng->rx_boundary, 0, eng->rx_boundary_len, 1, out_reply);
            if (next > 0) {
                size_t rem = eng->rx_boundary_len - (size_t)next;
                if (rem > 0) {
                    memmove(eng->rx_boundary, eng->rx_boundary + next, rem);
                }
                eng->rx_boundary_len = rem;
                return VALKEY_RDMA_FFM_OK;
            }
            if (next < 0) {
                return (int32_t)next;
            }
            arena_restore(eng, saved_arena);

            int64_t avail = wait_rx_bytes(eng, 0, timeout_ms);
            if (avail <= 0) {
                return avail == 0 ? VALKEY_RDMA_FFM_TIMEOUT : (int32_t)avail;
            }
            uint32_t rx_pos = st->recv_offset;
            if (ensure_rx_boundary(eng, eng->rx_boundary_len + (size_t)avail) != VALKEY_RDMA_FFM_OK) {
                return VALKEY_RDMA_FFM_ERR;
            }
            memcpy(eng->rx_boundary + eng->rx_boundary_len, rx_base + rx_pos, (size_t)avail);
            eng->rx_boundary_len += (size_t)avail;
            if (valkey_rdma_rx_consume(c, (uint32_t)avail) != VALKEY_RDMA_FFM_OK) {
                return VALKEY_RDMA_FFM_ERR;
            }
            continue;
        }

        uint32_t rx_pos = st->recv_offset;
        uint32_t rx_end = st->rx_offset;
        if (rx_pos == rx_end) {
            int64_t avail = wait_rx_bytes(eng, 0, timeout_ms);
            if (avail <= 0) {
                return avail == 0 ? VALKEY_RDMA_FFM_TIMEOUT : (int32_t)avail;
            }
            rx_pos = st->recv_offset;
            rx_end = st->rx_offset;
        }

        arena_mark_t saved_arena = arena_save(eng);
        /* Copy strings only when out_reply is requested and we are in a multi-reply batch. */
        int copy_strs = (eng->batch_count > 1 && out_reply != NULL) ? 1 : 0;
        ssize_t next = parse_resp_frame(eng, rx_base, rx_pos, rx_end, copy_strs, out_reply);
        if (LIKELY(next > 0)) {
            uint32_t consumed = (uint32_t)next - rx_pos;
            if (LIKELY(rx_pos + consumed < rx_cap)) {
                st->recv_offset = rx_pos + consumed;
            } else {
                /*
                 * Consuming this reply hits recv_length and triggers
                 * RegisterXferMemory (resetting recv_buf for server writes).
                 * Copy scalar string payload into the arena first so the caller
                 * never observes memory overwritten by the next RX cycle!
                 */
                if (out_reply && (out_reply->type == VK_REPLY_STRING || out_reply->type == VK_REPLY_ERROR) && !copy_strs) {
                    out_reply->ptr = arena_copy_str(eng, (const uint8_t *)out_reply->ptr, out_reply->str_len);
                }
                if (valkey_rdma_rx_consume(c, consumed) != VALKEY_RDMA_FFM_OK) {
                    return VALKEY_RDMA_FFM_ERR;
                }
            }
            return VALKEY_RDMA_FFM_OK;
        }
        if (next < 0) {
            return (int32_t)next;
        }
        arena_restore(eng, saved_arena);

        if (rx_end == rx_cap) {
            uint32_t partial = rx_end - rx_pos;
            if (ensure_rx_boundary(eng, partial) != VALKEY_RDMA_FFM_OK) {
                return VALKEY_RDMA_FFM_ERR;
            }
            memcpy(eng->rx_boundary, rx_base + rx_pos, partial);
            eng->rx_boundary_len = partial;
            if (valkey_rdma_rx_consume(c, partial) != VALKEY_RDMA_FFM_OK) {
                return VALKEY_RDMA_FFM_ERR;
            }
        } else {
            int64_t avail = wait_rx_bytes(eng, rx_end - rx_pos, timeout_ms);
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
    eng->batch_count = 0;
    uint32_t total = calc_resp_argv_len(argc, argv_lens);
    uint8_t *dst = try_reserve_tx(eng, total);
    if (LIKELY(dst != NULL)) {
        encode_resp_argv(dst, argc, argv, argv_lens);
        int64_t rc = engine_tx_and_poll(eng, total);
        if (UNLIKELY(rc < 0)) {
            eng_set_error(eng, "%s", valkey_rdma_last_error(eng->conn));
            return (int32_t)rc;
        }
        return valkey_rdma_engine_read_one_reply(eng, eng->io_timeout_ms, out_reply);
    }
    if (ensure_tx_staging(eng, total) != VALKEY_RDMA_FFM_OK) {
        return VALKEY_RDMA_FFM_ERR;
    }
    encode_resp_argv(eng->tx_staging, argc, argv, argv_lens);
    int32_t rc = valkey_rdma_engine_send_raw(eng, eng->tx_staging, total);
    if (rc != VALKEY_RDMA_FFM_OK) {
        return rc;
    }
    return valkey_rdma_engine_read_one_reply(eng, eng->io_timeout_ms, out_reply);
}

static int32_t replay_session_state(valkey_rdma_engine_t *eng) {
    valkey_rdma_reply_t rep;
    /* 1. AUTH [username] password MUST precede HELLO 3 on Valkey/Redis with requirepass/ACL. */
    if (eng->has_auth) {
        int32_t rc;
        if (eng->auth_user[0] != '\0') {
            const void *argv[3] = {"AUTH", eng->auth_user, eng->auth_pass};
            uint32_t lens[3] = {4, (uint32_t)strlen(eng->auth_user), (uint32_t)strlen(eng->auth_pass)};
            rc = exec_raw_no_sniff(eng, 3, argv, lens, &rep);
        } else {
            const void *argv[2] = {"AUTH", eng->auth_pass};
            uint32_t lens[2] = {4, (uint32_t)strlen(eng->auth_pass)};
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
    if (eng->client_name[0] != '\0') {
        const void *argv[3] = {"CLIENT", "SETNAME", eng->client_name};
        uint32_t lens[3] = {6, 7, (uint32_t)strlen(eng->client_name)};
        int32_t rc = exec_raw_no_sniff(eng, 3, argv, lens, &rep);
        if (rc != VALKEY_RDMA_FFM_OK || rep.type == VK_REPLY_ERROR) {
            if (rc == VALKEY_RDMA_FFM_OK && rep.type == VK_REPLY_ERROR) {
                eng_set_error(eng, "CLIENT SETNAME replay failed: %.*s", (int)rep.str_len, (const char *)rep.ptr);
            }
            return VALKEY_RDMA_FFM_ERR;
        }
    }
    return VALKEY_RDMA_FFM_OK;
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
    valkey_rdma_conn_t *conn = valkey_rdma_connect_ex(
        host, port, src_addr, rx_buf_size, connect_timeout_ms, busy_poll,
        transport, tcp_fallback_port, err_buf, err_buf_len);
    if (!conn) {
        return NULL;
    }

    valkey_rdma_engine_t *eng = calloc(1, sizeof(*eng));
    if (!eng) {
        valkey_rdma_close(conn);
        if (err_buf && err_buf_len > 0) snprintf(err_buf, err_buf_len, "out of memory");
        return NULL;
    }

    eng->conn = conn;
    eng->io_timeout_ms = io_timeout_ms > 0 ? io_timeout_ms : 10000;
    eng->busy_poll = busy_poll ? 1 : 0;
    eng->spin_us = spin_us >= 0 ? spin_us : 50;
    eng->arena_head = arena_chunk_new(INITIAL_ARENA_CAP);
    eng->arena_cur = eng->arena_head;

    if (host) snprintf(eng->host, sizeof(eng->host), "%s", host);
    eng->port = port;
    if (src_addr) snprintf(eng->src_addr, sizeof(eng->src_addr), "%s", src_addr);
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

void valkey_rdma_engine_close(valkey_rdma_engine_t *eng) {
    if (!eng) {
        return;
    }
    valkey_rdma_close(eng->conn);
    arena_free_tail(eng->arena_head);
    free(eng->tx_staging);
    free(eng->rx_boundary);
    /* Zero sensitive password buffer before freeing. */
    memset(eng->auth_pass, 0, sizeof(eng->auth_pass));
    free(eng);
}

int32_t valkey_rdma_engine_is_connected(valkey_rdma_engine_t *eng) {
    return eng ? valkey_rdma_is_connected(eng->conn) : 0;
}

int32_t valkey_rdma_engine_transport(valkey_rdma_engine_t *eng) {
    return (eng && eng->conn) ? valkey_rdma_conn_transport(eng->conn) : VALKEY_RDMA_FFM_ERR;
}

int32_t valkey_rdma_engine_in_transaction(valkey_rdma_engine_t *eng) {
    return eng ? eng->in_transaction : 0;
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

int32_t valkey_rdma_engine_set_auth(valkey_rdma_engine_t *eng, const char *username, const char *password) {
    if (!eng) return VALKEY_RDMA_FFM_ERR;
    if (!password || password[0] == '\0') {
        eng->has_auth = 0;
        eng->auth_user[0] = '\0';
        memset(eng->auth_pass, 0, sizeof(eng->auth_pass));
        return VALKEY_RDMA_FFM_OK;
    }
    eng->has_auth = 1;
    if (username && username[0] != '\0') {
        snprintf(eng->auth_user, sizeof(eng->auth_user), "%s", username);
    } else {
        eng->auth_user[0] = '\0';
    }
    snprintf(eng->auth_pass, sizeof(eng->auth_pass), "%s", password);
    return VALKEY_RDMA_FFM_OK;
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
    if (!client_name || client_name[0] == '\0') {
        eng->client_name[0] = '\0';
    } else {
        snprintf(eng->client_name, sizeof(eng->client_name), "%s", client_name);
    }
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
    if (!eng || eng->host[0] == '\0') {
        return VALKEY_RDMA_FFM_ERR;
    }
    accumulate_conn_metrics(eng);
    if (eng->conn) {
        valkey_rdma_close(eng->conn);
        eng->conn = NULL;
    }
    eng->rx_boundary_len = 0;
    eng->batch_count = 0;
    eng->batch_tx_bytes = 0;
    eng->in_transaction = 0;
    eng->last_error[0] = '\0';

    int attempts = eng->max_retries > 0 ? eng->max_retries : 1;
    char err[256] = {0};
    for (int a = 0; a < attempts; a++) {
        if (a > 0) {
            sleep_ms_jitter(eng, eng->base_backoff_ms, a - 1);
        }
        valkey_rdma_conn_t *nc = valkey_rdma_connect_ex(
            eng->host, eng->port, eng->src_addr[0] ? eng->src_addr : NULL,
            eng->rx_buf_size, eng->connect_timeout_ms, eng->busy_poll,
            eng->transport, eng->tcp_fallback_port, err, sizeof(err));
        if (!nc) {
            continue;
        }
        eng->conn = nc;
        if (replay_session_state(eng) != VALKEY_RDMA_FFM_OK) {
            accumulate_conn_metrics(eng);
            valkey_rdma_close(eng->conn);
            eng->conn = NULL;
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

/*
 * Read a command reply, automatically draining any unsolicited RESP3 Push
 * frames ('>', e.g. CLIENT TRACKING invalidate) unless `allow_push` is set
 * (used for *SUBSCRIBE / *UNSUBSCRIBE which reply with Push frames in RESP3).
 *
 * Also poisons the connection on VALKEY_RDMA_FFM_TIMEOUT so a delayed reply
 * from a timed-out blocking command (BLPOP, XREAD BLOCK, etc.) can never
 * desynchronize subsequent commands.
 */
static int32_t read_command_reply(valkey_rdma_engine_t *eng,
                                  int32_t timeout_ms,
                                  int allow_push,
                                  valkey_rdma_reply_t *out) {
    valkey_rdma_reply_t tmp;
    valkey_rdma_reply_t *dst = out ? out : &tmp;
    for (;;) {
        arena_mark_t saved = arena_save(eng);
        int32_t rc = valkey_rdma_engine_read_one_reply(eng, timeout_ms, dst);
        if (UNLIKELY(rc != VALKEY_RDMA_FFM_OK)) {
            if (rc == VALKEY_RDMA_FFM_TIMEOUT && eng->conn) {
                valkey_rdma_mark_disconnected(eng->conn);
                eng_set_error(eng, "command read timeout (connection reset to prevent desync)");
            }
            return rc;
        }
        if (UNLIKELY(!allow_push && dst->type == VK_REPLY_PUSH)) {
            if (eng->push_cb) {
                eng->push_cb(dst, eng->push_ctx);
            }
            arena_restore(eng, saved);
            continue;
        }
        return VALKEY_RDMA_FFM_OK;
    }
}

static int is_pubsub_control_cmd(int32_t argc, const void *const *argv, const uint32_t *argv_lens) {
    if (argc <= 0 || !argv || !argv[0] || !argv_lens) {
        return 0;
    }
    const char *c = (const char *)argv[0];
    uint32_t n = argv_lens[0];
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
        if (rc == VALKEY_RDMA_FFM_TIMEOUT && eng->conn) {
            valkey_rdma_mark_disconnected(eng->conn);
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

static void sniff_session_command(valkey_rdma_engine_t *eng,
                                  int32_t argc,
                                  const void *const *argv,
                                  const uint32_t *argv_lens,
                                  const valkey_rdma_reply_t *rep) {
    if (!eng || argc <= 0 || !argv || !argv_lens) {
        return;
    }
    if (rep && rep->type == VK_REPLY_ERROR) {
        return;
    }
    const char *cmd = (const char *)argv[0];
    uint32_t clen = argv_lens[0];
    if (clen == 4 && strncasecmp(cmd, "AUTH", 4) == 0) {
        if (argc == 2 && argv[1]) {
            char pw[256];
            size_t n = argv_lens[1] < sizeof(pw) - 1 ? argv_lens[1] : sizeof(pw) - 1;
            memcpy(pw, argv[1], n);
            pw[n] = '\0';
            valkey_rdma_engine_set_auth(eng, NULL, pw);
            memset(pw, 0, sizeof(pw));
        } else if (argc >= 3 && argv[1] && argv[2]) {
            char u[128], pw[256];
            size_t un = argv_lens[1] < sizeof(u) - 1 ? argv_lens[1] : sizeof(u) - 1;
            size_t pn = argv_lens[2] < sizeof(pw) - 1 ? argv_lens[2] : sizeof(pw) - 1;
            memcpy(u, argv[1], un); u[un] = '\0';
            memcpy(pw, argv[2], pn); pw[pn] = '\0';
            valkey_rdma_engine_set_auth(eng, u, pw);
            memset(pw, 0, sizeof(pw));
        }
    } else if (clen == 6 && strncasecmp(cmd, "SELECT", 6) == 0 && argc >= 2 && argv[1]) {
        char db[16];
        size_t n = argv_lens[1] < sizeof(db) - 1 ? argv_lens[1] : sizeof(db) - 1;
        memcpy(db, argv[1], n);
        db[n] = '\0';
        int v = atoi(db);
        if (v >= 0) eng->db_index = v;
    } else if (clen == 5 && strncasecmp(cmd, "HELLO", 5) == 0 && argc >= 2 && argv[1]) {
        char pv[8];
        size_t n = argv_lens[1] < sizeof(pv) - 1 ? argv_lens[1] : sizeof(pv) - 1;
        memcpy(pv, argv[1], n);
        pv[n] = '\0';
        int v = atoi(pv);
        if (v == 2 || v == 3) eng->resp_version = v;
    } else if (clen == 6 && strncasecmp(cmd, "CLIENT", 6) == 0 && argc >= 3 &&
               argv[1] && argv_lens[1] == 7 && strncasecmp((const char *)argv[1], "SETNAME", 7) == 0 && argv[2]) {
        size_t n = argv_lens[2] < sizeof(eng->client_name) - 1 ? argv_lens[2] : sizeof(eng->client_name) - 1;
        memcpy(eng->client_name, argv[2], n);
        eng->client_name[n] = '\0';
    } else if (clen == 5 && strncasecmp(cmd, "MULTI", 5) == 0) {
        eng->in_transaction = 1;
    } else if ((clen == 4 && strncasecmp(cmd, "EXEC", 4) == 0) ||
               (clen == 7 && strncasecmp(cmd, "DISCARD", 7) == 0)) {
        eng->in_transaction = 0;
    }
}

int32_t valkey_rdma_cmd_ping(valkey_rdma_engine_t *eng) {
    if (UNLIKELY(!eng)) return VALKEY_RDMA_FFM_ERR;
    valkey_rdma_engine_reset_arena(eng);
    eng->batch_count = 0;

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
        return VALKEY_RDMA_FFM_ERR;
    }
    return VALKEY_RDMA_FFM_OK;
}

int32_t valkey_rdma_cmd_get(valkey_rdma_engine_t *eng,
                            const void *key,
                            uint32_t key_len,
                            const void **out_ptr,
                            uint32_t *out_len) {
    if (UNLIKELY(!eng || !key)) return VALKEY_RDMA_FFM_ERR;
    valkey_rdma_engine_reset_arena(eng);
    eng->batch_count = 0;

    static const char get_hdr[] = "*2\r\n$3\r\nGET\r\n";
    uint32_t total = 13U + bulk_encoded_len(key_len);
    uint8_t *dst = try_reserve_tx(eng, total);
    valkey_rdma_reply_t rep;
    int32_t rc;

    if (LIKELY(dst != NULL)) {
        memcpy(dst, get_hdr, 13);
        write_bulk(dst + 13, key, key_len);
        rc = commit_and_read(eng, total, &rep);
    } else {
        eng->m_commands_total++;
        if (ensure_tx_staging(eng, total) != VALKEY_RDMA_FFM_OK) { eng->m_commands_failed++; return VALKEY_RDMA_FFM_ERR; }
        memcpy(eng->tx_staging, get_hdr, 13);
        write_bulk(eng->tx_staging + 13, key, key_len);
        rc = valkey_rdma_engine_send_raw(eng, eng->tx_staging, total);
        if (rc != VALKEY_RDMA_FFM_OK) { eng->m_commands_failed++; return rc; }
        rc = read_command_reply(eng, eng->io_timeout_ms, 0, &rep);
        if (rc != VALKEY_RDMA_FFM_OK) eng->m_commands_failed++;
    }

    if (UNLIKELY(rc != VALKEY_RDMA_FFM_OK)) return rc;
    if (rep.type == VK_REPLY_NIL) {
        if (out_ptr) *out_ptr = NULL;
        if (out_len) *out_len = 0;
        return 0;
    }
    if (UNLIKELY(rep.type == VK_REPLY_ERROR)) {
        eng_set_error(eng, "%.*s", (int)rep.str_len, (const char *)rep.ptr);
        return VALKEY_RDMA_FFM_ERR;
    }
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
    if (UNLIKELY(!eng || !key || !val)) return VALKEY_RDMA_FFM_ERR;
    valkey_rdma_engine_reset_arena(eng);
    eng->batch_count = 0;

    if (LIKELY(px_ms <= 0 && set_flags == VK_SET_FLAG_NONE)) {
        static const char set_hdr[] = "*3\r\n$3\r\nSET\r\n";
        uint32_t total = 13U + bulk_encoded_len(key_len) + bulk_encoded_len(val_len);
        uint8_t *dst = try_reserve_tx(eng, total);
        valkey_rdma_reply_t rep;
        int32_t rc;
        if (LIKELY(dst != NULL)) {
            memcpy(dst, set_hdr, 13);
            uint8_t *p = write_bulk(dst + 13, key, key_len);
            write_bulk(p, val, val_len);
            rc = commit_and_read(eng, total, &rep);
        } else {
            eng->m_commands_total++;
            if (ensure_tx_staging(eng, total) != VALKEY_RDMA_FFM_OK) { eng->m_commands_failed++; return VALKEY_RDMA_FFM_ERR; }
            memcpy(eng->tx_staging, set_hdr, 13);
            uint8_t *p = write_bulk(eng->tx_staging + 13, key, key_len);
            write_bulk(p, val, val_len);
            rc = valkey_rdma_engine_send_raw(eng, eng->tx_staging, total);
            if (rc != VALKEY_RDMA_FFM_OK) { eng->m_commands_failed++; return rc; }
            rc = read_command_reply(eng, eng->io_timeout_ms, 0, &rep);
            if (rc != VALKEY_RDMA_FFM_OK) eng->m_commands_failed++;
        }
        if (UNLIKELY(rc != VALKEY_RDMA_FFM_OK)) return rc;
        if (rep.type == VK_REPLY_NIL) return 0;
        if (UNLIKELY(rep.type == VK_REPLY_ERROR)) {
            eng_set_error(eng, "%.*s", (int)rep.str_len, (const char *)rep.ptr);
            return VALKEY_RDMA_FFM_ERR;
        }
        return 1;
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
        argv[argc] = "PX";    lens[argc] = 2; argc++;
        argv[argc] = px_buf;  lens[argc] = (uint32_t)n; argc++;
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
        return VALKEY_RDMA_FFM_ERR;
    }
    return 1;
}

int32_t valkey_rdma_cmd_del(valkey_rdma_engine_t *eng, const void *key, uint32_t key_len) {
    const void *argv[2] = {"DEL", key};
    uint32_t lens[2] = {3, key_len};
    valkey_rdma_reply_t rep;
    int32_t rc = valkey_rdma_cmd_exec(eng, 2, argv, lens, &rep);
    if (rc != VALKEY_RDMA_FFM_OK) return rc;
    if (rep.type == VK_REPLY_ERROR) {
        eng_set_error(eng, "%.*s", (int)rep.str_len, (const char *)rep.ptr);
        return VALKEY_RDMA_FFM_ERR;
    }
    return (int32_t)rep.integer;
}

int32_t valkey_rdma_cmd_incrby(valkey_rdma_engine_t *eng,
                               const void *key,
                               uint32_t key_len,
                               int64_t delta,
                               int64_t *out_val) {
    char dbuf[32];
    int n = snprintf(dbuf, sizeof(dbuf), "%lld", (long long)delta);
    const void *argv[3] = {"INCRBY", key, dbuf};
    uint32_t lens[3] = {6, key_len, (uint32_t)n};
    if (delta == 1) {
        argv[0] = "INCR"; lens[0] = 4;
        valkey_rdma_reply_t rep;
        int32_t rc = valkey_rdma_cmd_exec(eng, 2, argv, lens, &rep);
        if (rc != VALKEY_RDMA_FFM_OK) return rc;
        if (rep.type == VK_REPLY_ERROR) {
            eng_set_error(eng, "%.*s", (int)rep.str_len, (const char *)rep.ptr);
            return VALKEY_RDMA_FFM_ERR;
        }
        if (out_val) *out_val = rep.integer;
        return VALKEY_RDMA_FFM_OK;
    }
    valkey_rdma_reply_t rep;
    int32_t rc = valkey_rdma_cmd_exec(eng, 3, argv, lens, &rep);
    if (rc != VALKEY_RDMA_FFM_OK) return rc;
    if (rep.type == VK_REPLY_ERROR) {
        eng_set_error(eng, "%.*s", (int)rep.str_len, (const char *)rep.ptr);
        return VALKEY_RDMA_FFM_ERR;
    }
    if (out_val) *out_val = rep.integer;
    return VALKEY_RDMA_FFM_OK;
}

int32_t valkey_rdma_cmd_hget(valkey_rdma_engine_t *eng,
                             const void *key,
                             uint32_t key_len,
                             const void *field,
                             uint32_t field_len,
                             const void **out_ptr,
                             uint32_t *out_len) {
    const void *argv[3] = {"HGET", key, field};
    uint32_t lens[3] = {4, key_len, field_len};
    valkey_rdma_reply_t rep;
    int32_t rc = valkey_rdma_cmd_exec(eng, 3, argv, lens, &rep);
    if (rc != VALKEY_RDMA_FFM_OK) return rc;
    if (rep.type == VK_REPLY_NIL) {
        if (out_ptr) *out_ptr = NULL;
        if (out_len) *out_len = 0;
        return 0;
    }
    if (rep.type == VK_REPLY_ERROR) {
        eng_set_error(eng, "%.*s", (int)rep.str_len, (const char *)rep.ptr);
        return VALKEY_RDMA_FFM_ERR;
    }
    if (out_ptr) *out_ptr = rep.ptr;
    if (out_len) *out_len = rep.str_len;
    return 1;
}

int32_t valkey_rdma_cmd_hset(valkey_rdma_engine_t *eng,
                             const void *key,
                             uint32_t key_len,
                             const void *field,
                             uint32_t field_len,
                             const void *val,
                             uint32_t val_len) {
    const void *argv[4] = {"HSET", key, field, val};
    uint32_t lens[4] = {4, key_len, field_len, val_len};
    valkey_rdma_reply_t rep;
    int32_t rc = valkey_rdma_cmd_exec(eng, 4, argv, lens, &rep);
    if (rc != VALKEY_RDMA_FFM_OK) return rc;
    if (rep.type == VK_REPLY_ERROR) {
        eng_set_error(eng, "%.*s", (int)rep.str_len, (const char *)rep.ptr);
        return VALKEY_RDMA_FFM_ERR;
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
    eng->batch_count = 0;

    valkey_rdma_reply_t local_rep;
    valkey_rdma_reply_t *target_rep = out_reply ? out_reply : &local_rep;
    int allow_push = is_pubsub_control_cmd(argc, argv, argv_lens);
    int32_t rc;

    uint32_t total = calc_resp_argv_len(argc, argv_lens);
    uint8_t *dst = try_reserve_tx(eng, total);
    if (LIKELY(dst != NULL)) {
        encode_resp_argv(dst, argc, argv, argv_lens);
        rc = commit_and_read_ex(eng, total, allow_push, target_rep);
    } else {
        eng->m_commands_total++;
        if (ensure_tx_staging(eng, total) != VALKEY_RDMA_FFM_OK) {
            eng->m_commands_failed++;
            return VALKEY_RDMA_FFM_ERR;
        }
        encode_resp_argv(eng->tx_staging, argc, argv, argv_lens);
        rc = valkey_rdma_engine_send_raw(eng, eng->tx_staging, total);
        if (rc != VALKEY_RDMA_FFM_OK) {
            eng->m_commands_failed++;
            return rc;
        }
        rc = read_command_reply(eng, eng->io_timeout_ms, allow_push, target_rep);
        if (rc != VALKEY_RDMA_FFM_OK) {
            eng->m_commands_failed++;
        }
    }
    if (LIKELY(rc == VALKEY_RDMA_FFM_OK)) {
        sniff_session_command(eng, argc, argv, argv_lens, target_rep);
    }
    return rc;
}

/*-------------------------------------------------------------------------
 * C-Side Zero-Copy Pipelined Batch API
 *-------------------------------------------------------------------------
 */

void valkey_rdma_batch_reset(valkey_rdma_engine_t *eng) {
    if (!eng) return;
    eng->batch_count = 0;
    eng->batch_tx_bytes = 0;
    valkey_rdma_engine_reset_arena(eng);
}

static int32_t batch_flush_tx_only(valkey_rdma_engine_t *eng) {
    if (eng->batch_tx_bytes == 0) {
        return VALKEY_RDMA_FFM_OK;
    }
    uint32_t bytes = eng->batch_tx_bytes;
    eng->batch_tx_bytes = 0;
    int32_t rc = valkey_rdma_tx_commit(eng->conn, bytes);
    if (rc != VALKEY_RDMA_FFM_OK) {
        eng_set_error(eng, "%s", valkey_rdma_last_error(eng->conn));
    }
    return rc;
}

int32_t valkey_rdma_batch_add(valkey_rdma_engine_t *eng,
                              int32_t argc,
                              const void *const *argv,
                              const uint32_t *argv_lens) {
    if (UNLIKELY(!eng || argc <= 0)) return VALKEY_RDMA_FFM_ERR;

    uint32_t total = calc_resp_argv_len(argc, argv_lens);
    uint8_t *dst = try_reserve_tx(eng, total);
    if (LIKELY(dst != NULL)) {
        encode_resp_argv(dst, argc, argv, argv_lens);
        eng->batch_tx_bytes += total;
        eng->batch_count++;
        return VALKEY_RDMA_FFM_OK;
    }

    int32_t rc = batch_flush_tx_only(eng);
    if (rc != VALKEY_RDMA_FFM_OK) return rc;

    dst = try_reserve_tx(eng, total);
    if (dst != NULL) {
        encode_resp_argv(dst, argc, argv, argv_lens);
        eng->batch_tx_bytes += total;
        eng->batch_count++;
        return VALKEY_RDMA_FFM_OK;
    }

    if (ensure_tx_staging(eng, total) != VALKEY_RDMA_FFM_OK) return VALKEY_RDMA_FFM_ERR;
    encode_resp_argv(eng->tx_staging, argc, argv, argv_lens);
    rc = valkey_rdma_engine_send_raw(eng, eng->tx_staging, total);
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

int32_t valkey_rdma_batch_add_get(valkey_rdma_engine_t *eng, const void *key, uint32_t key_len) {
    const void *argv[2] = {"GET", key};
    uint32_t lens[2] = {3, key_len};
    return valkey_rdma_batch_add(eng, 2, argv, lens);
}

int32_t valkey_rdma_batch_add_set(valkey_rdma_engine_t *eng,
                                  const void *key,
                                  uint32_t key_len,
                                  const void *val,
                                  uint32_t val_len) {
    const void *argv[3] = {"SET", key, val};
    uint32_t lens[3] = {3, key_len, val_len};
    return valkey_rdma_batch_add(eng, 3, argv, lens);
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
        int64_t rc = engine_tx_and_poll(eng, bytes);
        if (UNLIKELY(rc < 0)) {
            eng->batch_count = 0;
            eng->m_commands_failed += count;
            if (rc == VALKEY_RDMA_FFM_TIMEOUT && eng->conn) {
                valkey_rdma_mark_disconnected(eng->conn);
                eng_set_error(eng, "batch I/O timeout (connection reset to prevent desync)");
            } else {
                eng_set_error(eng, "%s", valkey_rdma_last_error(eng->conn));
            }
            return (int32_t)rc;
        }
    }

    for (uint32_t i = 0; i < count; i++) {
        valkey_rdma_reply_t *slot = (out_replies && (int32_t)i < max_replies) ? &out_replies[i] : NULL;
        int32_t rc = read_command_reply(eng, eng->io_timeout_ms, 0, slot);
        if (UNLIKELY(rc != VALKEY_RDMA_FFM_OK)) {
            eng->batch_count = 0;
            eng->m_commands_failed += (count - i);
            return rc;
        }
    }

    eng->batch_count = 0;
    return (int32_t)count;
}

int32_t valkey_rdma_batch_ping_exec(valkey_rdma_engine_t *eng, int32_t count) {
    if (UNLIKELY(!eng || count <= 0)) return VALKEY_RDMA_FFM_ERR;
    valkey_rdma_batch_reset(eng);
    for (int32_t i = 0; i < count; i++) {
        int32_t rc = valkey_rdma_batch_add_ping(eng);
        if (UNLIKELY(rc != VALKEY_RDMA_FFM_OK)) return rc;
    }
    return valkey_rdma_batch_exec(eng, NULL, 0);
}
