/*-------------------------------------------------------------------------
 *
 * fuzz_resp_parser.c
 *      Standalone deterministic + libFuzzer-compatible RESP2/RESP3 fuzz harness.
 *
 * BIG PICTURE
 * -----------
 * Drives valkey_rdma_resp_fuzz_one() across curated hostile inputs (deep
 * recursion > 64, 64-bit length overflow, truncated frames, NUL bytes,
 * RESP3 maps/sets/attributes/verbatim/blob-error/bignum/push) plus 100,000+
 * pseudo-random mutations. Intended to run under AddressSanitizer +
 * UndefinedBehaviorSanitizer + LeakSanitizer (`make -C zettuce-c check-asan`)
 * or continuously under Clang `-fsanitize=fuzzer`.
 *
 *-------------------------------------------------------------------------
 */
#include "valkey_rdma_resp.h"

#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#ifdef FUZZ_LIBFUZZER
int LLVMFuzzerTestOneInput(const uint8_t *data, size_t size) {
    (void)valkey_rdma_resp_fuzz_one(data, size);
    return 0;
}
#else

static uint64_t g_rng = 0xCAFEBABE12345678ULL;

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
        fprintf(stderr, "FUZZ CHECK FAILED: %s\n", name);
        exit(1);
    }
}

int main(void) {
    printf("=== Zettuce RESP2/RESP3 Parser Security & Fuzz Suite ===\n");

    /* 1. Valid RESP2 + RESP3 corpus */
    static const char *const valid_corpus[] = {
        "+OK\r\n",
        "-ERR bad command\r\n",
        ":42\r\n",
        ":+5\r\n",
        ":-9223372036854775807\r\n",
        "$0\r\n\r\n",
        "$-1\r\n",
        "$5\r\nhello\r\n",
        "_\r\n",
        "#t\r\n",
        "#f\r\n",
        ",3.14159\r\n",
        ",inf\r\n",
        "(123456789012345678901234567890\r\n",
        "=15\r\ntxt:Some string\r\n",
        "!11\r\nSYNTAX err!\r\n",
        "*0\r\n",
        "*-1\r\n",
        "*3\r\n$3\r\nSET\r\n$1\r\nk\r\n:1\r\n",
        "~2\r\n+a\r\n+b\r\n",
        "%2\r\n+k1\r\n:1\r\n+k2\r\n*2\r\n$1\r\nx\r\n#t\r\n",
        ">3\r\n$7\r\nmessage\r\n$2\r\nch\r\n$4\r\ndata\r\n",
        "|1\r\n+ttl\r\n:100\r\n$4\r\nbody\r\n",
    };
    size_t nvalid = sizeof(valid_corpus) / sizeof(valid_corpus[0]);
    for (size_t i = 0; i < nvalid; i++) {
        size_t len = strlen(valid_corpus[i]);
        int32_t rc = valkey_rdma_resp_fuzz_one((const uint8_t *)valid_corpus[i], len);
        check_cond("valid corpus accepted", rc == 1);
        /* Every strict prefix must cleanly return incomplete (0) or error without crashing */
        for (size_t p = 0; p < len; p++) {
            int32_t prc = valkey_rdma_resp_fuzz_one((const uint8_t *)valid_corpus[i], p);
            check_cond("prefix does not accept truncated frame", prc <= 0);
        }
    }

    /* 2. Hostile DoS, overflow & malformed-length/CRLF vectors (CE-10) */
    static const struct {
        const char *data;
        size_t len;
    } hostile[] = {
        {"$999999999999999999\r\n", 21},
        {"$536870913\r\n", 12},
        {"*99999999999\r\n", 14},
        {"%99999999999\r\n", 14},
        {"|99999999999\r\n", 14},
        {"|-5\r\n", 5},
        {"$abc\r\n", 6},
        {"$-2\r\n", 5},
        {"$3\r\nabcXX", 9},
        {":12abc\r\n", 8},
        {":\r\n", 3},
        {"*abc\r\n", 6},
        {"*-2\r\n", 5},
        {"Xinvalid\r\n", 10},
        {"\x00\x01\x02\r\n", 5},
    };
    for (size_t i = 0; i < sizeof(hostile) / sizeof(hostile[0]); i++) {
        int32_t rc = valkey_rdma_resp_fuzz_one((const uint8_t *)hostile[i].data, hostile[i].len);
        check_cond("hostile vector rejected", rc == VALKEY_RDMA_FFM_ERR);
    }

    /* 3. Deep recursion stack-overflow guard (200 nested arrays > MAX_RESP_DEPTH=64) */
    uint8_t deep[200 * 4 + 5];
    for (int i = 0; i < 200; i++) {
        memcpy(deep + i * 4, "*1\r\n", 4);
    }
    memcpy(deep + 200 * 4, "+OK\r\n", 5);
    check_cond("deep recursion rejected", valkey_rdma_resp_fuzz_one(deep, sizeof(deep)) == VALKEY_RDMA_FFM_ERR);

    /* 4. Pointer-stable slab arena stress: large nested array forcing multiple slab chunks */
    size_t big_cap = 256 * 1024;
    uint8_t *big = malloc(big_cap);
    check_cond("malloc big", big != NULL);
    size_t off = (size_t)snprintf((char *)big, big_cap, "*4000\r\n");
    for (int i = 0; i < 4000; i++) {
        off += (size_t)snprintf((char *)big + off, big_cap - off, "$24\r\n0123456789abcdef01234567\r\n");
    }
    check_cond("large multi-slab array parsed", valkey_rdma_resp_fuzz_one(big, off) == 1);
    free(big);

    /* 5. 100,000 mutated + random byte inputs */
    uint8_t mut[512];
    const int iters = 100000;
    for (int i = 0; i < iters; i++) {
        size_t len;
        if ((i & 1) == 0) {
            const char *seed = valid_corpus[next_u64() % nvalid];
            len = strlen(seed);
            memcpy(mut, seed, len);
            int flips = 1 + (int)(next_u64() % 4);
            for (int f = 0; f < flips; f++) {
                size_t idx = (size_t)(next_u64() % len);
                mut[idx] = (uint8_t)(next_u64() & 0xFFU);
            }
            if ((next_u64() & 3) == 0 && len > 1) {
                len = (size_t)(next_u64() % len);
            }
        } else {
            len = (size_t)(next_u64() % sizeof(mut));
            for (size_t b = 0; b < len; b++) {
                mut[b] = (uint8_t)(next_u64() & 0xFFU);
            }
        }
        (void)valkey_rdma_resp_fuzz_one(mut, len);
    }

    printf("  [PASS] Valid RESP2/RESP3 corpus + all prefixes (%zu frames)\n", nvalid);
    printf("  [PASS] Hostile overflow / deep recursion (>64) / multi-slab arena stress\n");
    printf("  [PASS] %d mutated & random fuzz iterations with zero crashes/leaks\n", iters);
    printf("=== RESP FUZZ SUITE PASSED ===\n");
    return 0;
}
#endif
