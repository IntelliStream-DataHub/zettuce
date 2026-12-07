/*-------------------------------------------------------------------------
 *
 * test_rdma_stub_cq.c
 *      Hardware-free RDMA receive-path unit tests using a stub Completion Queue
 *      (TH-2).
 *
 * BIG PICTURE
 * -----------
 * Exercises the genuine RDMA data plane in valkey_rdma_ffm.c and the stateful
 * RESP reader in valkey_rdma_resp.c without RDMA hardware by replacing
 * ibv_context.ops.poll_cq / post_recv / post_send / req_notify_cq with an
 * in-process stub (rdma_stub_harness.h).
 *
 *-------------------------------------------------------------------------
 */
#include "rdma_stub_harness.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define CHECK(cond, msg)                                                                           \
    do {                                                                                           \
        if (!(cond)) {                                                                             \
            fprintf(stderr, "FAIL [%s:%d]: %s\n", __FILE__, __LINE__, (msg));                      \
            exit(1);                                                                               \
        }                                                                                          \
    } while (0)

static void test_stub_cq_tiny_chunks_and_wraps(void) {
    /*
     * Concatenate 5 distinct RESP2/RESP3 replies (85 bytes total) and stream
     * them 3 bytes at a time through a tiny 32-byte RDMA RX buffer so every
     * reply exercises multiple CQ completions, rx_boundary spilling, and
     * RegisterXferMemory wrap-arounds.
     */
    const char *wire =
        "+PONG\r\n"
        "$26\r\nabcdefghijklmnopqrstuvwxyz\r\n"
        ":123456789\r\n"
        "*3\r\n$3\r\nfoo\r\n$3\r\nbar\r\n:42\r\n"
        "$0\r\n\r\n";

    rdma_stub_ctx_t ctx;
    CHECK(rdma_stub_init(&ctx, 32, 500) == 0, "rdma_stub_init");
    rdma_stub_set_stream(&ctx, (const uint8_t *)wire, strlen(wire), 3);

    valkey_rdma_reply_t rep;

    /* Reply 1: +PONG */
    valkey_rdma_engine_reset_arena(ctx.eng);
    CHECK(valkey_rdma_engine_read_one_reply(ctx.eng, 500, &rep) == VALKEY_RDMA_FFM_OK, "read reply 1");
    CHECK(rep.type == VK_REPLY_STRING && rep.str_len == 4 && memcmp(rep.ptr, "PONG", 4) == 0, "reply 1 == PONG");

    /* Reply 2: $26 alphabet spanning RX wrap */
    valkey_rdma_engine_reset_arena(ctx.eng);
    CHECK(valkey_rdma_engine_read_one_reply(ctx.eng, 500, &rep) == VALKEY_RDMA_FFM_OK, "read reply 2");
    CHECK(rep.type == VK_REPLY_STRING && rep.str_len == 26 &&
              memcmp(rep.ptr, "abcdefghijklmnopqrstuvwxyz", 26) == 0,
          "reply 2 == alphabet");

    /* Reply 3: :123456789 */
    valkey_rdma_engine_reset_arena(ctx.eng);
    CHECK(valkey_rdma_engine_read_one_reply(ctx.eng, 500, &rep) == VALKEY_RDMA_FFM_OK, "read reply 3");
    CHECK(rep.type == VK_REPLY_INTEGER && rep.integer == 123456789LL, "reply 3 == 123456789");

    /* Reply 4: *3 [foo, bar, 42] */
    valkey_rdma_engine_reset_arena(ctx.eng);
    CHECK(valkey_rdma_engine_read_one_reply(ctx.eng, 500, &rep) == VALKEY_RDMA_FFM_OK, "read reply 4");
    CHECK(rep.type == VK_REPLY_ARRAY && rep.str_len == 3, "reply 4 is array[3]");
    const valkey_rdma_reply_t *elems = (const valkey_rdma_reply_t *)rep.ptr;
    CHECK(elems[0].type == VK_REPLY_STRING && elems[0].str_len == 3 && memcmp(elems[0].ptr, "foo", 3) == 0,
          "elem 0 == foo");
    CHECK(elems[1].type == VK_REPLY_STRING && elems[1].str_len == 3 && memcmp(elems[1].ptr, "bar", 3) == 0,
          "elem 1 == bar");
    CHECK(elems[2].type == VK_REPLY_INTEGER && elems[2].integer == 42, "elem 2 == 42");

    /* Reply 5: $0 empty bulk string */
    valkey_rdma_engine_reset_arena(ctx.eng);
    CHECK(valkey_rdma_engine_read_one_reply(ctx.eng, 500, &rep) == VALKEY_RDMA_FFM_OK, "read reply 5");
    CHECK(rep.type == VK_REPLY_STRING && rep.str_len == 0, "reply 5 == empty string");

    CHECK(ctx.register_xfer_calls >= 2, "expected multiple RegisterXferMemory wraps on 32B RX buffer");
    CHECK(ctx.conn->m_rx_wraps == ctx.register_xfer_calls, "m_rx_wraps matches RegisterXferMemory sends");

    rdma_stub_destroy(&ctx);
    printf("  [PASS] test_stub_cq_tiny_chunks_and_wraps\n");
}

static void test_stub_cq_exact_wrap_scalar_stability(void) {
    /*
     * A 16-byte RX buffer receiving an exact 16-byte reply ("+0123456789abc\r\n").
     * Consuming the exact 16th byte triggers RegisterXferMemory immediately,
     * so out_reply->ptr must be copied into the arena before the buffer wraps.
     */
    const char *wire = "+0123456789abc\r\n+NEXT\r\n";
    rdma_stub_ctx_t ctx;
    CHECK(rdma_stub_init(&ctx, 16, 500) == 0, "rdma_stub_init");
    rdma_stub_set_stream(&ctx, (const uint8_t *)wire, strlen(wire), 16);

    valkey_rdma_reply_t rep1;
    valkey_rdma_engine_reset_arena(ctx.eng);
    CHECK(valkey_rdma_engine_read_one_reply(ctx.eng, 500, &rep1) == VALKEY_RDMA_FFM_OK, "read exact-wrap reply");
    CHECK(ctx.register_xfer_calls == 1, "exact 16B reply must trigger RegisterXferMemory");
    /* Overwrite recv_buf to prove rep1.ptr is NOT aliasing recv_buf */
    memset(ctx.conn->recv_buf, 'Z', 16);
    CHECK(rep1.type == VK_REPLY_STRING && rep1.str_len == 13 &&
              memcmp(rep1.ptr, "0123456789abc", 13) == 0,
          "scalar reply preserved across RX wrap");

    valkey_rdma_reply_t rep2;
    CHECK(valkey_rdma_engine_read_one_reply(ctx.eng, 500, &rep2) == VALKEY_RDMA_FFM_OK, "read second reply");
    CHECK(rep2.type == VK_REPLY_STRING && rep2.str_len == 4 && memcmp(rep2.ptr, "NEXT", 4) == 0,
          "second reply == NEXT");

    rdma_stub_destroy(&ctx);
    printf("  [PASS] test_stub_cq_exact_wrap_scalar_stability\n");
}

static void test_stub_cq_eof_on_wr_flush(void) {
    const char *wire = "$10\r\nabcd"; /* truncated */
    rdma_stub_ctx_t ctx;
    CHECK(rdma_stub_init(&ctx, 64, 500) == 0, "rdma_stub_init");
    rdma_stub_set_stream(&ctx, (const uint8_t *)wire, strlen(wire), 4);
    ctx.deliver_eof_at_end = 1;

    valkey_rdma_reply_t rep;
    int32_t rc = valkey_rdma_engine_read_one_reply(ctx.eng, 500, &rep);
    CHECK(rc == VALKEY_RDMA_FFM_EOF, "truncated RDMA stream with WR_FLUSH_ERR must return EOF");
    CHECK(!valkey_rdma_is_connected(ctx.conn), "connection marked disconnected on WR_FLUSH_ERR");

    rdma_stub_destroy(&ctx);
    printf("  [PASS] test_stub_cq_eof_on_wr_flush\n");
}

static void test_stub_cq_idle_timeout(void) {
    /*
     * Silent peer: stop_at_stream_pos == 0 delivers no bytes and no EOF,
     * exercising the genuine epoll_wait deadline inside valkey_rdma_rx_wait().
     */
    const char *wire = "+PONG\r\n";
    rdma_stub_ctx_t ctx;
    CHECK(rdma_stub_init(&ctx, 64, 150) == 0, "rdma_stub_init");
    rdma_stub_set_stream(&ctx, (const uint8_t *)wire, strlen(wire), 64);
    ctx.stop_at_stream_pos = 0;

    valkey_rdma_reply_t rep;
    int64_t t0 = monotonic_ms();
    int32_t rc = valkey_rdma_engine_read_one_reply(ctx.eng, 150, &rep);
    int64_t elapsed = monotonic_ms() - t0;
    CHECK(rc == VALKEY_RDMA_FFM_TIMEOUT, "silent RDMA peer must return TIMEOUT");
    CHECK(elapsed >= 120 && elapsed < 1000, "idle RDMA timeout must honour configured deadline");

    rdma_stub_destroy(&ctx);
    printf("  [PASS] test_stub_cq_idle_timeout (%lld ms)\n", (long long)elapsed);
}

static void test_stub_cq_partial_frame_timeout_ce4(void) {
    /*
     * CE-4 regression: peer delivers only the first 8 bytes of a 17-byte bulk
     * string ("$10\r\nhel") and then goes silent. valkey_rdma_engine_read_one_reply
     * must wait for MORE than previous_avail (8) bytes and return TIMEOUT in
     * ~200-450 ms instead of spinning forever at 100% CPU.
     */
    const char *wire = "$10\r\nhelloWORLD\r\n";
    rdma_stub_ctx_t ctx;
    CHECK(rdma_stub_init(&ctx, 64, 250) == 0, "rdma_stub_init");
    rdma_stub_set_stream(&ctx, (const uint8_t *)wire, strlen(wire), 8);
    ctx.stop_at_stream_pos = 8;

    valkey_rdma_reply_t rep;
    int64_t t0 = monotonic_ms();
    int32_t rc = valkey_rdma_engine_read_one_reply(ctx.eng, 250, &rep);
    int64_t elapsed = monotonic_ms() - t0;
    CHECK(rc == VALKEY_RDMA_FFM_TIMEOUT, "partial RDMA frame must return TIMEOUT");
    CHECK(elapsed >= 200 && elapsed < 1000, "partial RDMA frame timeout must honour configured deadline");

    rdma_stub_destroy(&ctx);
    printf("  [PASS] test_stub_cq_partial_frame_timeout_ce4 (%lld ms)\n", (long long)elapsed);
}

static void test_stub_cq_exact_wrap_nested_array_ce10(void) {
    /*
     * CE-10 regression: a 32-byte array reply filling a 32-byte RDMA RX buffer
     * triggers RegisterXferMemory on consume. Strings inside the array must be
     * deep-copied into the engine arena before recv_buf is recycled.
     */
    const char *wire = "*2\r\n$8\r\nAAAAAAAA\r\n$8\r\nBBBBBBBB\r\n";
    CHECK(strlen(wire) == 32, "array wire frame is exactly 32 bytes");

    rdma_stub_ctx_t ctx;
    CHECK(rdma_stub_init(&ctx, 32, 500) == 0, "rdma_stub_init");
    rdma_stub_set_stream(&ctx, (const uint8_t *)wire, 32, 32);

    valkey_rdma_reply_t rep;
    valkey_rdma_engine_reset_arena(ctx.eng);
    CHECK(valkey_rdma_engine_read_one_reply(ctx.eng, 500, &rep) == VALKEY_RDMA_FFM_OK, "read exact-wrap array");
    CHECK(ctx.register_xfer_calls == 1, "exact 32B array must trigger RegisterXferMemory");

    /* Clobber recv_buf to prove nested elements do not alias recv_buf. */
    memset(ctx.conn->recv_buf, 'Z', 32);
    CHECK(rep.type == VK_REPLY_ARRAY && rep.str_len == 2, "reply is array[2]");
    const valkey_rdma_reply_t *elems = (const valkey_rdma_reply_t *)rep.ptr;
    CHECK(elems[0].type == VK_REPLY_STRING && elems[0].str_len == 8 &&
              memcmp(elems[0].ptr, "AAAAAAAA", 8) == 0,
          "nested elem 0 preserved across RX wrap");
    CHECK(elems[1].type == VK_REPLY_STRING && elems[1].str_len == 8 &&
              memcmp(elems[1].ptr, "BBBBBBBB", 8) == 0,
          "nested elem 1 preserved across RX wrap");

    rdma_stub_destroy(&ctx);
    printf("  [PASS] test_stub_cq_exact_wrap_nested_array_ce10\n");
}

static void test_stub_cq_reject_oversized_remote_tx_ce10(void) {
    /*
     * CE-10 regression: a malicious server advertising a TX buffer larger than
     * VK_RDMA_MAX_REMOTE_TX_LEN (64 MiB) must be rejected by handle_recv_cmd().
     */
    rdma_stub_ctx_t ctx;
    CHECK(rdma_stub_init(&ctx, 64, 500) == 0, "rdma_stub_init");

    valkey_rdma_cmd_t *slot = &ctx.conn->cmd_buf[0];
    memset(slot, 0, sizeof(*slot));
    slot->memory.opcode = htons(VK_RDMA_OP_REGISTER_XFER_MEMORY);
    slot->memory.addr = htobe64(0x100000ULL);
    slot->memory.length = htonl(VK_RDMA_MAX_REMOTE_TX_LEN + 4096U);
    slot->memory.key = htonl(0x1234U);

    int rc = handle_recv_cmd(ctx.conn, 0, sizeof(valkey_rdma_cmd_t));
    CHECK(rc == VALKEY_RDMA_FFM_ERR, "oversized server RegisterXferMemory must be rejected");

    rdma_stub_destroy(&ctx);
    printf("  [PASS] test_stub_cq_reject_oversized_remote_tx_ce10\n");
}

static void *interrupt_conn_after_delay(void *arg) {
    valkey_rdma_conn_t *conn = (valkey_rdma_conn_t *)arg;
    struct timespec ts = {0, 60 * 1000 * 1000L};
    nanosleep(&ts, NULL);
    valkey_rdma_conn_interrupt(conn);
    return NULL;
}

static void test_stub_cq_interrupt_wakes_rx_wait_lc1(void) {
    rdma_stub_ctx_t ctx;
    CHECK(rdma_stub_init(&ctx, 64, 5000) == 0, "rdma_stub_init");

    pthread_t th;
    CHECK(pthread_create(&th, NULL, interrupt_conn_after_delay, ctx.conn) == 0, "pthread_create");
    int64_t t0 = monotonic_ms();
    int64_t rc = valkey_rdma_rx_wait(ctx.conn, 5000, 0);
    int64_t elapsed = monotonic_ms() - t0;
    pthread_join(th, NULL);

    CHECK(rc == VALKEY_RDMA_FFM_EOF, "LC-1 RDMA interrupt must wake rx_wait with EOF");
    CHECK(elapsed < 1000, "LC-1 RDMA interrupt must wake promptly (<1000ms)");

    rdma_stub_destroy(&ctx);
    printf("  [PASS] test_stub_cq_interrupt_wakes_rx_wait_lc1 (%lld ms)\n", (long long)elapsed);
}

static void test_stub_cq_poll_zero_timeout_cb2(void) {
    /*
     * CB-2 regression: timeout_ms == 0 must perform a single non-blocking poll
     * and return 0 immediately without spinning for io_timeout_ms.
     */
    rdma_stub_ctx_t ctx;
    CHECK(rdma_stub_init(&ctx, 64, 5000) == 0, "rdma_stub_init");

    int64_t t0 = monotonic_ms();
    int64_t rc = wait_rx_bytes(ctx.eng, 0, 0);
    int64_t elapsed = monotonic_ms() - t0;

    CHECK(rc == 0, "CB-2 wait_rx_bytes(0, 0) must return 0");
    CHECK(elapsed < 100, "CB-2 wait_rx_bytes(0, 0) must not spin for io_timeout_ms");

    rdma_stub_destroy(&ctx);
    printf("  [PASS] test_stub_cq_poll_zero_timeout_cb2 (%lld ms)\n", (long long)elapsed);
}

static void test_stub_cq_pf1_pf2_linear_boundary_and_large_array(void) {
    /*
     * PF-1 regression: draining tens of thousands of pipelined replies buffered
     * in rx_boundary must advance rx_boundary_pos in O(1) without O(N^2) memmove.
     */
    {
        const uint32_t rx_cap = 512 * 1024;
        rdma_stub_ctx_t ctx;
        CHECK(rdma_stub_init(&ctx, rx_cap, 5000) == 0, "rdma_stub_init PF-1");
        const int N = 40000;
        /* First reply straddles 512 KiB recv_buf so it spills into rx_boundary,
         * and the second 512 KiB chunk appends all 40k +PONG\r\n replies into rx_boundary. */
        size_t bulk_len = rx_cap + 16U;
        size_t total_sz = 32 + bulk_len + 2 + (size_t)N * 7U;
        uint8_t *stream = (uint8_t *)malloc(total_sz);
        CHECK(stream != NULL, "malloc PF-1 stream");
        size_t off = (size_t)snprintf((char *)stream, 32, "$%zu\r\n", bulk_len);
        memset(stream + off, 'P', bulk_len);
        off += bulk_len;
        stream[off++] = '\r';
        stream[off++] = '\n';
        for (int i = 0; i < N; i++) {
            memcpy(stream + off, "+PONG\r\n", 7);
            off += 7;
        }
        rdma_stub_set_stream(&ctx, stream, off, rx_cap);

        int64_t t0 = monotonic_ms();
        valkey_rdma_reply_t rep;
        valkey_rdma_engine_reset_arena(ctx.eng);
        CHECK(valkey_rdma_engine_read_one_reply(ctx.eng, 5000, &rep) == VALKEY_RDMA_FFM_OK,
              "PF-1 first straddling bulk reply");
        CHECK(rep.type == VK_REPLY_STRING && rep.str_len == bulk_len, "PF-1 first reply len");
        CHECK(ctx.eng->rx_boundary_pos < ctx.eng->rx_boundary_len, "PF-1 pipelined replies buffered in rx_boundary");
        for (int i = 0; i < N; i++) {
            valkey_rdma_engine_reset_arena(ctx.eng);
            CHECK(valkey_rdma_engine_read_one_reply(ctx.eng, 5000, &rep) == VALKEY_RDMA_FFM_OK,
                  "PF-1 pipelined PONG");
            CHECK(rep.type == VK_REPLY_STRING && rep.str_len == 4 && memcmp(rep.ptr, "PONG", 4) == 0,
                  "PF-1 PONG match");
        }
        CHECK(ctx.eng->rx_boundary_pos == 0 && ctx.eng->rx_boundary_len == 0, "PF-1 rx_boundary reset when empty");
        int64_t dt = monotonic_ms() - t0;
        CHECK(dt < 2000, "PF-1 40k pipelined replies must complete linearly (<2000ms)");
        rdma_stub_destroy(&ctx);
        free(stream);
        printf("  [PASS] test_stub_cq_pf1_linear_rx_boundary (40k replies in %lld ms)\n", (long long)dt);
    }

    /*
     * PF-2 regression: a large multi-chunk array (100k elements across 4 KiB
     * chunks) must scan incrementally in O(N) rather than re-parsing from byte 0
     * on every chunk.
     */
    {
        rdma_stub_ctx_t ctx;
        CHECK(rdma_stub_init(&ctx, 4096, 5000) == 0, "rdma_stub_init PF-2");
        const int N = 100000;
        size_t cap = 32 + (size_t)N * 10U;
        uint8_t *wire = (uint8_t *)malloc(cap);
        CHECK(wire != NULL, "malloc PF-2 wire");
        size_t off = (size_t)snprintf((char *)wire, cap, "*%d\r\n", N);
        for (int i = 0; i < N; i++) {
            off += (size_t)snprintf((char *)wire + off, cap - off, ":%d\r\n", i);
        }
        rdma_stub_set_stream(&ctx, wire, off, 4096);

        int64_t t0 = monotonic_ms();
        valkey_rdma_reply_t rep;
        valkey_rdma_engine_reset_arena(ctx.eng);
        CHECK(valkey_rdma_engine_read_one_reply(ctx.eng, 5000, &rep) == VALKEY_RDMA_FFM_OK,
              "PF-2 read 100k-element array");
        int64_t dt = monotonic_ms() - t0;
        CHECK(rep.type == VK_REPLY_ARRAY && rep.str_len == (uint32_t)N, "PF-2 array count == 100k");
        const valkey_rdma_reply_t *elems = (const valkey_rdma_reply_t *)rep.ptr;
        CHECK(elems[0].type == VK_REPLY_INTEGER && elems[0].integer == 0, "PF-2 elem[0]");
        CHECK(elems[N - 1].type == VK_REPLY_INTEGER && elems[N - 1].integer == N - 1, "PF-2 elem[last]");
        CHECK(dt < 2000, "PF-2 100k multi-chunk array must parse linearly (<2000ms)");
        rdma_stub_destroy(&ctx);
        free(wire);
        printf("  [PASS] test_stub_cq_pf2_incremental_large_array (100k elems in %lld ms)\n", (long long)dt);
    }
}

static void test_stub_cq_lazy_batch_exact_wrap(void) {
    /*
     * Lazy zero-copy batch RX regression on RDMA:
     * Four pipelined bulk replies (17 + 15 = 32 == rx_cap, then 17 + 15 = 32 == rx_cap)
     * trigger two exact recv_offset == recv_length RegisterXferMemory wraps while earlier
     * replies in the same batch initially pointed directly into conn->recv_buf.
     * Verify earlier replies are persisted into the arena before recv_buf is overwritten.
     */
    const uint32_t rx_cap = 32;
    rdma_stub_ctx_t ctx;
    CHECK(rdma_stub_init(&ctx, rx_cap, 5000) == 0, "rdma_stub_init lazy batch wrap");

    uint8_t tx_buf[4096];
    memset(tx_buf, 0, sizeof(tx_buf));
    ctx.conn->send_buf = tx_buf;
    ctx.conn->send_mr = &ctx.send_mr;
    ctx.conn->state.tx_length = sizeof(tx_buf);
    ctx.conn->remote_tx_addr = 0x100000ULL;
    ctx.conn->tx_rkey = 1U;
    init_tx_wr_template(ctx.conn);

    const char *wire =
        "$10\r\nAAAAAAAAAA\r\n"  /* 17 bytes: [0..17) */
        "$9\r\nBBBBBBBBB\r\n"    /* 15 bytes: [17..32) -> exact wrap #1 */
        "$10\r\nCCCCCCCCCC\r\n"  /* 17 bytes: overwrites [0..17) */
        "$9\r\nDDDDDDDDD\r\n";   /* 15 bytes: overwrites [17..32) -> exact wrap #2 */
    CHECK(strlen(wire) == 64U, "lazy batch wire length == 64");
    rdma_stub_set_stream(&ctx, (const uint8_t *)wire, 64U, rx_cap);

    valkey_rdma_batch_reset(ctx.eng);
    for (int i = 0; i < 4; i++) {
        CHECK(valkey_rdma_batch_add_get(ctx.eng, "k", 1) == VALKEY_RDMA_FFM_OK, "lazy batch add get");
    }
    valkey_rdma_reply_t reps[4];
    int32_t got = valkey_rdma_batch_exec(ctx.eng, reps, 4);
    CHECK(got == 4, "lazy batch exec returned 4 replies");
    CHECK(ctx.register_xfer_calls == 2, "two exact RegisterXferMemory wraps emitted");
    CHECK(reps[0].type == VK_REPLY_STRING && reps[0].str_len == 10 && memcmp(reps[0].ptr, "AAAAAAAAAA", 10) == 0,
          "reply 0 persisted before wrap #1 overwrite");
    CHECK(reps[1].type == VK_REPLY_STRING && reps[1].str_len == 9 && memcmp(reps[1].ptr, "BBBBBBBBB", 9) == 0,
          "reply 1 persisted before wrap #1 overwrite");
    CHECK(reps[2].type == VK_REPLY_STRING && reps[2].str_len == 10 && memcmp(reps[2].ptr, "CCCCCCCCCC", 10) == 0,
          "reply 2 persisted before wrap #2");
    CHECK(reps[3].type == VK_REPLY_STRING && reps[3].str_len == 9 && memcmp(reps[3].ptr, "DDDDDDDDD", 9) == 0,
          "reply 3 intact after wrap #2");

    ctx.conn->send_buf = NULL;
    ctx.conn->send_mr = NULL;
    rdma_stub_destroy(&ctx);
    printf("  [PASS] test_stub_cq_lazy_batch_exact_wrap (2 exact RegisterXferMemory wraps, all 4 replies preserved)\n");
}

int main(void) {
    printf("=== Zettuce RDMA Stub CQ Read-Path Test Suite (TH-2) ===\n");
    test_stub_cq_tiny_chunks_and_wraps();
    test_stub_cq_exact_wrap_scalar_stability();
    test_stub_cq_eof_on_wr_flush();
    test_stub_cq_idle_timeout();
    test_stub_cq_partial_frame_timeout_ce4();
    test_stub_cq_exact_wrap_nested_array_ce10();
    test_stub_cq_reject_oversized_remote_tx_ce10();
    test_stub_cq_interrupt_wakes_rx_wait_lc1();
    test_stub_cq_poll_zero_timeout_cb2();
    test_stub_cq_pf1_pf2_linear_boundary_and_large_array();
    test_stub_cq_lazy_batch_exact_wrap();
    printf("=== RDMA STUB CQ SUITE PASSED ===\n");
    return 0;
}
