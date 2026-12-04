/*-------------------------------------------------------------------------
 *
 * fuzz_stateful_reader.c
 *      Stateful RESP2/RESP3 stream reader fuzz harness (TH-3).
 *
 * BIG PICTURE
 * -----------
 * Unlike fuzz_resp_parser.c (which calls the stateless parser on a single
 * buffer), this target drives valkey_rdma_engine_read_one_reply() across
 * multiple consecutive replies through small RDMA receive buffers (16..256 B)
 * fed with randomized chunk sizes via the stub CQ harness. This exercises
 * rx_boundary accumulation, RegisterXferMemory wrap-around, arena save/restore,
 * and multi-reply pipelined state transitions under ASan/UBSan/LSan or
 * libFuzzer (-DFUZZ_LIBFUZZER).
 *
 *-------------------------------------------------------------------------
 */
#include "rdma_stub_harness.h"

#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static void fuzz_stateful_one(const uint8_t *data, size_t size) {
    if (size < 3) {
        return;
    }
    /* First two bytes pick RX buffer capacity and chunk schedule parameters. */
    static const uint32_t rx_caps[] = {16, 24, 32, 48, 64, 128, 256};
    uint32_t rx_cap = rx_caps[data[0] % (sizeof(rx_caps) / sizeof(rx_caps[0]))];
    uint32_t max_chunk = 1U + (uint32_t)(data[1] % 37U);

    const uint8_t *stream = data + 2;
    size_t stream_len = size - 2;

    rdma_stub_ctx_t ctx;
    if (rdma_stub_init(&ctx, rx_cap, 100) != 0) {
        return;
    }

    /* Build variable per-completion chunk sizes from stream bytes to maximize boundary diversity. */
    uint32_t chunks[64];
    for (size_t i = 0; i < 64; i++) {
        uint8_t b = stream[i % (stream_len > 0 ? stream_len : 1)];
        chunks[i] = 1U + (uint32_t)(b % max_chunk);
    }

    rdma_stub_set_stream(&ctx, stream, stream_len, max_chunk);
    ctx.chunk_sizes = chunks;
    ctx.chunk_count = 64;
    ctx.deliver_eof_at_end = 1;

    /* Read up to 16 replies from the stream, resetting the arena between replies. */
    for (int r = 0; r < 16; r++) {
        valkey_rdma_reply_t rep;
        memset(&rep, 0, sizeof(rep));
        valkey_rdma_engine_reset_arena(ctx.eng);
        int32_t rc = valkey_rdma_engine_read_one_reply(ctx.eng, 100, &rep);
        if (rc != VALKEY_RDMA_FFM_OK) {
            break;
        }
        /* Touch scalar payload if present to let ASan verify pointer validity. */
        if ((rep.type == VK_REPLY_STRING || rep.type == VK_REPLY_ERROR) && rep.str_len > 0 && rep.ptr) {
            volatile uint8_t sink = ((const uint8_t *)rep.ptr)[0];
            sink ^= ((const uint8_t *)rep.ptr)[rep.str_len - 1];
            (void)sink;
        }
    }

    rdma_stub_destroy(&ctx);
}

#ifdef FUZZ_LIBFUZZER
int LLVMFuzzerTestOneInput(const uint8_t *data, size_t size) {
    fuzz_stateful_one(data, size);
    return 0;
}
#else

static uint64_t g_rng = 0xDEADBEEFCAFE1234ULL;

static uint64_t next_u64(void) {
    uint64_t x = g_rng;
    x ^= x << 13;
    x ^= x >> 7;
    x ^= x << 17;
    g_rng = x;
    return x;
}

static void check_cond(const char *name, int cond) {
    if (!cond) {
        fprintf(stderr, "STATEFUL FUZZ CHECK FAILED: %s\n", name);
        exit(1);
    }
}

int main(void) {
    printf("=== Zettuce Stateful RESP Reader Fuzz Suite (TH-3) ===\n");

    typedef struct corpus_entry {
        const char *wire;
        int32_t expect_type;
        uint32_t expect_len;
        int64_t expect_int;
        const char *expect_str;
    } corpus_entry_t;

    static const corpus_entry_t corpus[] = {
        {"+OK\r\n", VK_REPLY_STRING, 2, 0, "OK"},
        {"-ERR bad\r\n", VK_REPLY_ERROR, 7, 0, "ERR bad"},
        {":0\r\n", VK_REPLY_INTEGER, 0, 0, NULL},
        {":-999999\r\n", VK_REPLY_INTEGER, 0, -999999, NULL},
        {"$0\r\n\r\n", VK_REPLY_STRING, 0, 0, ""},
        {"$-1\r\n", VK_REPLY_NIL, 0, 0, NULL},
        {"$17\r\n0123456789abcdef!\r\n", VK_REPLY_STRING, 17, 0, "0123456789abcdef!"},
        {"_\r\n", VK_REPLY_NIL, 0, 0, NULL},
        {"#t\r\n", VK_REPLY_BOOL, 0, 1, NULL},
        {"#f\r\n", VK_REPLY_BOOL, 0, 0, NULL},
        {",3.14159\r\n", VK_REPLY_DOUBLE, 0, 0, NULL},
        {"*0\r\n", VK_REPLY_ARRAY, 0, 0, NULL},
        {"*-1\r\n", VK_REPLY_NIL, 0, 0, NULL},
        {"*3\r\n$3\r\nSET\r\n$5\r\nhello\r\n:42\r\n", VK_REPLY_ARRAY, 3, 0, NULL},
        {"%2\r\n+a\r\n:1\r\n+b\r\n$4\r\nval!\r\n", VK_REPLY_MAP, 2, 0, NULL},
        {">3\r\n$7\r\nmessage\r\n$2\r\nch\r\n$8\r\npayload!\r\n", VK_REPLY_PUSH, 3, 0, NULL},
        {"|1\r\n+ttl\r\n:5\r\n$5\r\nvalue\r\n", VK_REPLY_STRING, 5, 0, "value"},
    };
    const size_t ncorpus = sizeof(corpus) / sizeof(corpus[0]);

    /* 1. Multi-reply deterministic verification across small buffers and random chunks */
    uint8_t buf[1024];
    size_t chosen[8];
    for (int trial = 0; trial < 500; trial++) {
        size_t pos = 0;
        int nreplies = 2 + (int)(next_u64() % 6);
        for (int r = 0; r < nreplies; r++) {
            size_t idx = (size_t)(next_u64() % ncorpus);
            const char *c = corpus[idx].wire;
            size_t clen = strlen(c);
            if (pos + clen > sizeof(buf)) {
                nreplies = r;
                break;
            }
            chosen[r] = idx;
            memcpy(buf + pos, c, clen);
            pos += clen;
        }
        uint32_t rx_cap = (uint32_t)(16U + (next_u64() % 64U));
        uint32_t chunk_sz = (uint32_t)(1U + (next_u64() % 19U));

        rdma_stub_ctx_t ctx;
        check_cond("rdma_stub_init", rdma_stub_init(&ctx, rx_cap, 100) == 0);
        rdma_stub_set_stream(&ctx, buf, pos, chunk_sz);
        ctx.deliver_eof_at_end = 1;

        for (int r = 0; r < nreplies; r++) {
            const corpus_entry_t *exp = &corpus[chosen[r]];
            valkey_rdma_reply_t rep;
            memset(&rep, 0, sizeof(rep));
            valkey_rdma_engine_reset_arena(ctx.eng);
            int32_t rc = valkey_rdma_engine_read_one_reply(ctx.eng, 100, &rep);
            check_cond("valid multi-reply sequence must parse completely", rc == VALKEY_RDMA_FFM_OK);
            check_cond("reply type matches corpus", rep.type == exp->expect_type);
            if (exp->expect_type == VK_REPLY_STRING || exp->expect_type == VK_REPLY_ERROR) {
                check_cond("string length matches corpus", rep.str_len == exp->expect_len);
                if (exp->expect_len > 0) {
                    check_cond("string payload matches corpus",
                               rep.ptr != NULL && memcmp(rep.ptr, exp->expect_str, exp->expect_len) == 0);
                }
            } else if (exp->expect_type == VK_REPLY_INTEGER || exp->expect_type == VK_REPLY_BOOL) {
                check_cond("integer/bool value matches corpus", rep.integer == exp->expect_int);
            } else if (exp->expect_type == VK_REPLY_ARRAY || exp->expect_type == VK_REPLY_MAP ||
                       exp->expect_type == VK_REPLY_PUSH) {
                check_cond("container length matches corpus", rep.str_len == exp->expect_len);
            }
        }
        rdma_stub_destroy(&ctx);
    }

    /* 2. Mutated & random stateful stream fuzzing */
    const int iters = 2000;
    for (int i = 0; i < iters; i++) {
        uint8_t mut[512];
        mut[0] = (uint8_t)(next_u64() & 0xFFU);
        mut[1] = (uint8_t)(next_u64() & 0xFFU);
        size_t pos = 2;
        if ((i & 1) == 0) {
            int nframes = 1 + (int)(next_u64() % 4);
            for (int f = 0; f < nframes; f++) {
                const char *c = corpus[next_u64() % ncorpus].wire;
                size_t clen = strlen(c);
                if (pos + clen > sizeof(mut)) break;
                memcpy(mut + pos, c, clen);
                pos += clen;
            }
            int flips = 1 + (int)(next_u64() % 5);
            for (int f = 0; f < flips && pos > 2; f++) {
                size_t idx = 2 + (size_t)(next_u64() % (pos - 2));
                mut[idx] = (uint8_t)(next_u64() & 0xFFU);
            }
            if ((next_u64() & 3) == 0 && pos > 3) {
                pos = 2 + (size_t)(next_u64() % (pos - 2));
            }
        } else {
            size_t rlen = 1 + (size_t)(next_u64() % 200);
            for (size_t b = 0; b < rlen; b++) {
                mut[pos++] = (uint8_t)(next_u64() & 0xFFU);
            }
        }
        fuzz_stateful_one(mut, pos);
    }

    printf("  [PASS] 500 multi-reply valid stream trials across tiny RX buffers\n");
    printf("  [PASS] %d mutated & random stateful reader fuzz iterations with zero crashes/leaks\n", iters);
    printf("=== STATEFUL READER FUZZ SUITE PASSED ===\n");
    return 0;
}
#endif
