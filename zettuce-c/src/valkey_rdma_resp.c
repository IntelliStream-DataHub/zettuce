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

#define _GNU_SOURCE
#include "valkey_rdma_resp.h"

#include <errno.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define LIKELY(x)   __builtin_expect(!!(x), 1)
#define UNLIKELY(x) __builtin_expect(!!(x), 0)

#define FAST_SPIN_ITERS      2048
#define INITIAL_ARENA_CAP    (64U * 1024U)
#define INITIAL_STAGING_CAP  (64U * 1024U)
#define INITIAL_BOUNDARY_CAP (64U * 1024U)

struct valkey_rdma_engine {
    valkey_rdma_conn_t *conn;
    int32_t io_timeout_ms;
    int32_t busy_poll;
    int32_t spin_us;

    /* Reusable bump arena for parsed reply nodes and boundary-safe strings. */
    uint8_t *arena_buf;
    size_t arena_used;
    size_t arena_cap;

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
 * Reusable Bump Arena (zero malloc/free on steady-state commands)
 *-------------------------------------------------------------------------
 */

void valkey_rdma_engine_reset_arena(valkey_rdma_engine_t *eng) {
    eng->arena_used = 0;
}

static void *arena_alloc(valkey_rdma_engine_t *eng, size_t size, size_t align) {
    size_t aligned = (eng->arena_used + (align - 1U)) & ~(align - 1U);
    if (UNLIKELY(aligned + size > eng->arena_cap)) {
        size_t ncap = eng->arena_cap ? eng->arena_cap * 2 : INITIAL_ARENA_CAP;
        while (ncap < aligned + size) {
            ncap *= 2;
        }
        uint8_t *nbuf = realloc(eng->arena_buf, ncap);
        if (!nbuf) {
            return NULL;
        }
        eng->arena_buf = nbuf;
        eng->arena_cap = ncap;
    }
    void *ptr = eng->arena_buf + aligned;
    eng->arena_used = aligned + size;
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
    valkey_rdma_state_t *st = (valkey_rdma_state_t *)eng->conn;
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
    int64_t v = 0;
    while (p < end) {
        v = v * 10 + (*p++ - '0');
    }
    return neg ? -v : v;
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
static ssize_t parse_resp_frame(valkey_rdma_engine_t *eng,
                                const uint8_t *buf,
                                size_t start,
                                size_t limit,
                                int copy_strings,
                                valkey_rdma_reply_t *out) {
    if (start >= limit) {
        return 0;
    }

    uint8_t type = buf[start];
    size_t pos = start + 1;

    switch (type) {
    case '+':
    case '-': {
        const uint8_t *crlf = find_crlf(buf, pos, limit);
        if (!crlf) return 0;
        uint32_t len = (uint32_t)(crlf - (buf + pos));
        if (out) {
            out->type = (type == '+') ? VK_REPLY_STRING : VK_REPLY_ERROR;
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
    case '$': {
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
        size_t data_end = data_start + (size_t)blen;
        if (data_end + 2 > limit) {
            return 0;
        }
        if (out) {
            out->type = VK_REPLY_STRING;
            out->str_len = (uint32_t)blen;
            out->integer = 0;
            out->dbl = 0.0;
            if (copy_strings) {
                out->ptr = arena_copy_str(eng, buf + data_start, (uint32_t)blen);
                if (!out->ptr) return VALKEY_RDMA_FFM_ERR;
            } else {
                out->ptr = buf + data_start;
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
        size_t total_elems = is_map ? (size_t)count * 2U : (size_t)count;
        valkey_rdma_reply_t *elems = NULL;
        if (out && total_elems > 0) {
            elems = (valkey_rdma_reply_t *)arena_alloc(eng, total_elems * sizeof(valkey_rdma_reply_t), 8);
            if (!elems) return VALKEY_RDMA_FFM_ERR;
        }
        for (size_t i = 0; i < total_elems; i++) {
            ssize_t next = parse_resp_frame(eng, buf, cur, limit, copy_strings, elems ? &elems[i] : NULL);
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
        int64_t avail = valkey_rdma_rx_poll_spin(c, eng->busy_poll ? FAST_SPIN_ITERS : 256);
        if (avail != 0) {
            return avail;
        }
        if (eng->busy_poll) {
            int32_t tmo = timeout_ms > 0 ? timeout_ms : eng->io_timeout_ms;
            /* Use rx_wait with spin_us = tmo*1000? Better: poll in chunks up to timeout_ms. */
            int64_t rc = valkey_rdma_rx_wait(c, tmo, tmo > 0 ? 500 : 0);
            return rc;
        }
        return valkey_rdma_rx_wait(c, timeout_ms, eng->spin_us);
    }

    /* Waiting for more bytes beyond previous_avail for an incomplete frame */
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
    valkey_rdma_conn_t *c = eng->conn;
    valkey_rdma_state_t *st = (valkey_rdma_state_t *)c;
    const uint8_t *rx_base = (const uint8_t *)valkey_rdma_rx_base(c);
    uint32_t rx_cap = st->recv_length;

    for (;;) {
        if (UNLIKELY(eng->rx_boundary_len > 0)) {
            size_t saved_arena = eng->arena_used;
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
            eng->arena_used = saved_arena;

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

        size_t saved_arena = eng->arena_used;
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
        eng->arena_used = saved_arena;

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
 * Engine Lifecycle API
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
                                                 uint32_t err_buf_len) {
    valkey_rdma_conn_t *conn = valkey_rdma_connect(host, port, src_addr, rx_buf_size,
                                                   connect_timeout_ms, busy_poll, err_buf, err_buf_len);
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
    eng->arena_buf = malloc(INITIAL_ARENA_CAP);
    eng->arena_cap = eng->arena_buf ? INITIAL_ARENA_CAP : 0;
    return eng;
}

void valkey_rdma_engine_close(valkey_rdma_engine_t *eng) {
    if (!eng) {
        return;
    }
    valkey_rdma_close(eng->conn);
    free(eng->arena_buf);
    free(eng->tx_staging);
    free(eng->rx_boundary);
    free(eng);
}

int32_t valkey_rdma_engine_is_connected(valkey_rdma_engine_t *eng) {
    return eng ? valkey_rdma_is_connected(eng->conn) : 0;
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

/*-------------------------------------------------------------------------
 * Single-Call Fast Commands
 *-------------------------------------------------------------------------
 */

static inline int32_t commit_and_read(valkey_rdma_engine_t *eng, uint32_t tx_len, valkey_rdma_reply_t *out) {
    int64_t rc = valkey_rdma_tx_commit_and_poll(eng->conn, tx_len, FAST_SPIN_ITERS);
    if (UNLIKELY(rc < 0)) {
        eng_set_error(eng, "%s", valkey_rdma_last_error(eng->conn));
        return (int32_t)rc;
    }
    return valkey_rdma_engine_read_one_reply(eng, eng->io_timeout_ms, out);
}

int32_t valkey_rdma_cmd_ping(valkey_rdma_engine_t *eng) {
    if (UNLIKELY(!eng)) return VALKEY_RDMA_FFM_ERR;
    eng->arena_used = 0;
    eng->batch_count = 0;

    static const char ping_wire[14] = "*1\r\n$4\r\nPING\r\n";
    uint8_t *dst = try_reserve_tx(eng, 14);
    valkey_rdma_reply_t rep;
    int32_t rc;
    if (LIKELY(dst != NULL)) {
        memcpy(dst, ping_wire, 14);
        rc = commit_and_read(eng, 14, &rep);
    } else {
        rc = valkey_rdma_engine_send_raw(eng, ping_wire, 14);
        if (rc != VALKEY_RDMA_FFM_OK) return rc;
        rc = valkey_rdma_engine_read_one_reply(eng, eng->io_timeout_ms, &rep);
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
    eng->arena_used = 0;
    eng->batch_count = 0;

    static const char get_hdr[13] = "*2\r\n$3\r\nGET\r\n";
    uint32_t total = 13U + bulk_encoded_len(key_len);
    uint8_t *dst = try_reserve_tx(eng, total);
    valkey_rdma_reply_t rep;
    int32_t rc;

    if (LIKELY(dst != NULL)) {
        memcpy(dst, get_hdr, 13);
        write_bulk(dst + 13, key, key_len);
        rc = commit_and_read(eng, total, &rep);
    } else {
        if (ensure_tx_staging(eng, total) != VALKEY_RDMA_FFM_OK) return VALKEY_RDMA_FFM_ERR;
        memcpy(eng->tx_staging, get_hdr, 13);
        write_bulk(eng->tx_staging + 13, key, key_len);
        rc = valkey_rdma_engine_send_raw(eng, eng->tx_staging, total);
        if (rc != VALKEY_RDMA_FFM_OK) return rc;
        rc = valkey_rdma_engine_read_one_reply(eng, eng->io_timeout_ms, &rep);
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
    eng->arena_used = 0;
    eng->batch_count = 0;

    if (LIKELY(px_ms <= 0 && set_flags == VK_SET_FLAG_NONE)) {
        static const char set_hdr[13] = "*3\r\n$3\r\nSET\r\n";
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
            if (ensure_tx_staging(eng, total) != VALKEY_RDMA_FFM_OK) return VALKEY_RDMA_FFM_ERR;
            memcpy(eng->tx_staging, set_hdr, 13);
            uint8_t *p = write_bulk(eng->tx_staging + 13, key, key_len);
            write_bulk(p, val, val_len);
            rc = valkey_rdma_engine_send_raw(eng, eng->tx_staging, total);
            if (rc != VALKEY_RDMA_FFM_OK) return rc;
            rc = valkey_rdma_engine_read_one_reply(eng, eng->io_timeout_ms, &rep);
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
    eng->arena_used = 0;
    eng->batch_count = 0;

    uint32_t total = calc_resp_argv_len(argc, argv_lens);
    uint8_t *dst = try_reserve_tx(eng, total);
    if (LIKELY(dst != NULL)) {
        encode_resp_argv(dst, argc, argv, argv_lens);
        return commit_and_read(eng, total, out_reply);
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

/*-------------------------------------------------------------------------
 * C-Side Zero-Copy Pipelined Batch API
 *-------------------------------------------------------------------------
 */

void valkey_rdma_batch_reset(valkey_rdma_engine_t *eng) {
    if (!eng) return;
    eng->batch_count = 0;
    eng->batch_tx_bytes = 0;
    eng->arena_used = 0;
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
    static const char ping_wire[14] = "*1\r\n$4\r\nPING\r\n";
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

    eng->arena_used = 0;

    if (eng->batch_tx_bytes > 0) {
        uint32_t bytes = eng->batch_tx_bytes;
        eng->batch_tx_bytes = 0;
        int64_t rc = valkey_rdma_tx_commit_and_poll(eng->conn, bytes, FAST_SPIN_ITERS);
        if (UNLIKELY(rc < 0)) {
            eng->batch_count = 0;
            eng_set_error(eng, "%s", valkey_rdma_last_error(eng->conn));
            return (int32_t)rc;
        }
    }

    for (uint32_t i = 0; i < count; i++) {
        valkey_rdma_reply_t *slot = (out_replies && (int32_t)i < max_replies) ? &out_replies[i] : NULL;
        int32_t rc = valkey_rdma_engine_read_one_reply(eng, eng->io_timeout_ms, slot);
        if (UNLIKELY(rc != VALKEY_RDMA_FFM_OK)) {
            eng->batch_count = 0;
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
