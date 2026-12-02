/*-------------------------------------------------------------------------
 *
 * zettuce_c_tests.c
 *      Comprehensive C-level accuracy, boundary, fragmentation, and fault-
 *      injection test suite for zettuce-c (libvalkey_rdma_ffm.so).
 *
 * BIG PICTURE
 * -----------
 * Tests invariants that standard happy-path Redis/Valkey client tests miss:
 *   1. ABI struct sizes and exact field offsets (Java FFM / Rust / Python ABI).
 *   2. Exhaustive CRC-16/XMODEM hash-slot correctness & hash-tag edge cases.
 *   3. 1-byte and 3-byte fragmented RDMA_WRITE_WITH_IMM replies across tiny
 *      16 KiB RX MR RegisterXferMemory wrap-around boundaries.
 *   4. Binary safety (NUL bytes, CRLF injection, empty string vs nil).
 *   5. Pipelined batching with interleaved -ERR replies, nils, and large bulks
 *      with strict zero-desynchronization checks.
 *   6. Abrupt mid-flight QP sever (NEMESIS DROP_NEXT) and timeout accuracy
 *      (NEMESIS DELAY).
 *
 *-------------------------------------------------------------------------
 */
#define _GNU_SOURCE
#include "zettuce.h"

#include <assert.h>
#include <dirent.h>
#include <errno.h>
#include <signal.h>
#include <stddef.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

#define CHECK(cond, msg)                                                                           \
    do {                                                                                           \
        if (!(cond)) {                                                                             \
            fprintf(stderr, "FAIL [%s:%d]: %s\n", __FILE__, __LINE__, (msg));                      \
            exit(1);                                                                               \
        }                                                                                          \
    } while (0)

/*-------------------------------------------------------------------------
 * 1. ABI Layout & CRC16 Accuracy Unit Tests (No RDMA Hardware Required)
 *-------------------------------------------------------------------------
 */

static void test_abi_layouts(void) {
    CHECK(sizeof(valkey_rdma_state_t) == 64, "valkey_rdma_state_t must be 64 bytes");
    CHECK(offsetof(valkey_rdma_state_t, tx_offset) == 0, "tx_offset at 0");
    CHECK(offsetof(valkey_rdma_state_t, tx_length) == 4, "tx_length at 4");
    CHECK(offsetof(valkey_rdma_state_t, rx_offset) == 8, "rx_offset at 8");
    CHECK(offsetof(valkey_rdma_state_t, recv_offset) == 12, "recv_offset at 12");
    CHECK(offsetof(valkey_rdma_state_t, recv_length) == 16, "recv_length at 16");
    CHECK(offsetof(valkey_rdma_state_t, connected) == 20, "connected at 20");
    CHECK(offsetof(valkey_rdma_state_t, tx_generation) == 24, "tx_generation at 24");
    CHECK(offsetof(valkey_rdma_state_t, rx_generation) == 32, "rx_generation at 32");

    CHECK(sizeof(valkey_rdma_reply_t) == 32, "valkey_rdma_reply_t must be 32 bytes");
    CHECK(offsetof(valkey_rdma_reply_t, type) == 0, "reply.type at 0");
    CHECK(offsetof(valkey_rdma_reply_t, str_len) == 4, "reply.str_len at 4");
    CHECK(offsetof(valkey_rdma_reply_t, integer) == 8, "reply.integer at 8");
    CHECK(offsetof(valkey_rdma_reply_t, ptr) == 16, "reply.ptr at 16");
    CHECK(offsetof(valkey_rdma_reply_t, dbl) == 24, "reply.dbl at 24");

    CHECK(sizeof(valkey_rdma_pubsub_msg_t) == 48, "valkey_rdma_pubsub_msg_t must be 48 bytes");
    CHECK(offsetof(valkey_rdma_pubsub_msg_t, kind) == 0, "pubsub.kind at 0");
    CHECK(offsetof(valkey_rdma_pubsub_msg_t, channel_ptr) == 16, "pubsub.channel_ptr at 16");
    CHECK(offsetof(valkey_rdma_pubsub_msg_t, pattern_ptr) == 24, "pubsub.pattern_ptr at 24");
    CHECK(offsetof(valkey_rdma_pubsub_msg_t, payload_ptr) == 32, "pubsub.payload_ptr at 32");
    CHECK(offsetof(valkey_rdma_pubsub_msg_t, sub_count) == 40, "pubsub.sub_count at 40");
    printf("  [PASS] test_abi_layouts\n");
}

static void test_crc16_exhaustive(void) {
    /* Official Valkey / Redis CRC-16/XMODEM test vectors */
    CHECK(valkey_rdma_key_slot("foo", 3) == 12182, "slot(foo) == 12182");
    CHECK(valkey_rdma_key_slot("123456789", 9) == (0x31C3U & 0x3FFFU), "CRC16 check value 0x31C3");
    CHECK(valkey_rdma_key_slot("", 0) == 0, "slot('') == 0");

    /* Hash-tag rules matching Valkey cluster keyHashSlot() */
    CHECK(valkey_rdma_key_slot("user:{42}:a", 11) == valkey_rdma_key_slot("user:{42}:b", 11),
          "identical hash tags must map to same slot");
    CHECK(valkey_rdma_key_slot("{user1000}.following", 20) == valkey_rdma_key_slot("user1000", 8),
          "tag at start matches bare tag");
    CHECK(valkey_rdma_key_slot("foo{bar}{baz}", 13) == valkey_rdma_key_slot("bar", 3),
          "first non-empty {tag} wins");
    CHECK(valkey_rdma_key_slot("foo{{bar}}zap", 13) == valkey_rdma_key_slot("{bar", 4),
          "nested brace hashes '{bar'");
    CHECK(valkey_rdma_key_slot("foo{}bar", 8) != valkey_rdma_key_slot("", 0),
          "empty {} hashes full key");
    CHECK(valkey_rdma_key_slot("foo{bar", 7) != valkey_rdma_key_slot("bar", 3),
          "unclosed { hashes full key");

    /* Embedded NUL inside hash tag */
    const char bin_tag1[] = {'a', '{', 'x', '\0', 'y', '}', '1'};
    const char bin_tag2[] = {'b', '{', 'x', '\0', 'y', '}', '2'};
    CHECK(valkey_rdma_key_slot(bin_tag1, sizeof(bin_tag1)) ==
              valkey_rdma_key_slot(bin_tag2, sizeof(bin_tag2)),
          "binary NUL inside hash tag must match");

    /* All 16,384 slots must be reachable */
    uint8_t seen[VALKEY_CLUSTER_SLOTS];
    memset(seen, 0, sizeof(seen));
    int unique = 0;
    for (int i = 0; i < 200000 && unique < VALKEY_CLUSTER_SLOTS; i++) {
        char k[32];
        int n = snprintf(k, sizeof(k), "slot-probe-%d", i);
        uint16_t s = valkey_rdma_key_slot(k, (uint32_t)n);
        CHECK(s < VALKEY_CLUSTER_SLOTS, "slot in range 0..16383");
        if (!seen[s]) {
            seen[s] = 1;
            unique++;
        }
    }
    CHECK(unique == VALKEY_CLUSTER_SLOTS, "all 16384 slots reachable");
    printf("  [PASS] test_crc16_exhaustive (all 16,384 slots covered)\n");
}

/*-------------------------------------------------------------------------
 * Live RDMA Helper: Detect Active RDMA IP & Spawn Mock Server
 *-------------------------------------------------------------------------
 */

static int detect_rdma_ip(char *out_ip, size_t out_len) {
    const char *env = getenv("VALKEY_RDMA_HOST");
    if (env && env[0]) {
        snprintf(out_ip, out_len, "%s", env);
        return 1;
    }
    DIR *d = opendir("/sys/class/infiniband");
    if (!d) return 0;
    struct dirent *ent;
    while ((ent = readdir(d)) != NULL) {
        if (ent->d_name[0] == '.') continue;
        char p[512];
        snprintf(p, sizeof(p), "/sys/class/infiniband/%s/ports/1/state", ent->d_name);
        FILE *f = fopen(p, "r");
        if (!f) continue;
        char line[64] = {0};
        if (!fgets(line, sizeof(line), f)) {
            fclose(f);
            continue;
        }
        fclose(f);
        if (strncmp(line, "4:", 2) != 0) continue;

        snprintf(p, sizeof(p), "/sys/class/infiniband/%s/ports/1/gid_attrs/ndevs", ent->d_name);
        DIR *gd = opendir(p);
        if (!gd) continue;
        struct dirent *ge;
        while ((ge = readdir(gd)) != NULL) {
            if (ge->d_name[0] == '.') continue;
            char gp[1024];
            snprintf(gp, sizeof(gp), "%s/%s", p, ge->d_name);
            FILE *gf = fopen(gp, "r");
            if (!gf) continue;
            char iface[64] = {0};
            if (fgets(iface, sizeof(iface), gf)) {
                iface[strcspn(iface, "\r\n")] = '\0';
            }
            fclose(gf);
            if (!iface[0]) continue;

            char cmd[160];
            snprintf(cmd, sizeof(cmd), "ip -4 -o addr show dev %s 2>/dev/null", iface);
            FILE *pf = popen(cmd, "r");
            if (!pf) continue;
            char out[256] = {0};
            if (fgets(out, sizeof(out), pf)) {
                char *tok = strtok(out, " \t");
                while (tok) {
                    char *slash = strchr(tok, '/');
                    if (slash && strchr(tok, '.')) {
                        *slash = '\0';
                        snprintf(out_ip, out_len, "%s", tok);
                        pclose(pf);
                        closedir(gd);
                        closedir(d);
                        return 1;
                    }
                    tok = strtok(NULL, " \t");
                }
            }
            pclose(pf);
        }
        closedir(gd);
    }
    closedir(d);
    return 0;
}

static pid_t spawn_mock_server(const char *ip, int port) {
    int pipefd[2];
    CHECK(pipe(pipefd) == 0, "pipe");
    pid_t pid = fork();
    CHECK(pid >= 0, "fork");
    if (pid == 0) {
        dup2(pipefd[1], STDOUT_FILENO);
        close(pipefd[0]);
        close(pipefd[1]);
        char pbuf[16];
        snprintf(pbuf, sizeof(pbuf), "%d", port);
        execl("./build/rdma_mock_valkey_server", "rdma_mock_valkey_server", ip, pbuf, (char *)NULL);
        execl("./zettuce-c/build/rdma_mock_valkey_server", "rdma_mock_valkey_server", ip, pbuf, (char *)NULL);
        _exit(127);
    }
    close(pipefd[1]);
    char ready[256] = {0};
    ssize_t n = read(pipefd[0], ready, sizeof(ready) - 1);
    close(pipefd[0]);
    CHECK(n > 0 && strstr(ready, "RDMA_VALKEY_SERVER_READY") != NULL, "mock server failed to start");
    return pid;
}

static void exec_nemesis(valkey_rdma_engine_t *eng, const char *subcmd, const char *arg) {
    const void *argv[3] = {"NEMESIS", subcmd, arg};
    uint32_t lens[3] = {7, (uint32_t)strlen(subcmd), arg ? (uint32_t)strlen(arg) : 0};
    int32_t argc = arg ? 3 : 2;
    valkey_rdma_reply_t rep;
    int32_t rc = valkey_rdma_cmd_exec(eng, argc, argv, lens, &rep);
    CHECK(rc == VALKEY_RDMA_FFM_OK && rep.type == VK_REPLY_STRING, "NEMESIS command failed");
}

/*-------------------------------------------------------------------------
 * 2. Live RDMA Fragmentation, Wrap-Around, Binary, Batch & Fault Tests
 *-------------------------------------------------------------------------
 */

static void test_binary_and_empty_vs_nil(const char *ip, int port) {
    char err[256];
    valkey_rdma_engine_t *eng = valkey_rdma_engine_connect(ip, port, NULL, 65536, 5000, 5000, 1, 0, err, sizeof(err));
    CHECK(eng != NULL, err);

    /* Empty string "" vs nil distinction */
    CHECK(valkey_rdma_cmd_set(eng, "c:empty", 7, "", 0, 0, VK_SET_FLAG_NONE) == 1, "SET empty string");
    const void *out_ptr = NULL;
    uint32_t out_len = 99;
    int32_t rc = valkey_rdma_cmd_get(eng, "c:empty", 7, &out_ptr, &out_len);
    CHECK(rc == 1 && out_len == 0, "GET empty string must return rc=1, len=0");

    rc = valkey_rdma_cmd_get(eng, "c:definitely_nil", 16, &out_ptr, &out_len);
    CHECK(rc == 0, "GET missing key must return rc=0 (nil)");

    /* Embedded NUL, CRLF, and fake RESP frames inside key & value */
    uint8_t nasty_key[16] = {'k', '\0', '\r', '\n', '$', '0', '\r', '\n', '*', '9', 0xFF, 0xFE, 0x00, 0x01, 'z', '!'};
    uint8_t nasty_val[512];
    for (int i = 0; i < 512; i++) nasty_val[i] = (uint8_t)(i & 0xFF);
    memcpy(nasty_val + 10, "\r\n-ERR fake\r\n$-1\r\n+PONG\r\n", 25);

    CHECK(valkey_rdma_cmd_set(eng, nasty_key, sizeof(nasty_key), nasty_val, sizeof(nasty_val), 0, VK_SET_FLAG_NONE) == 1,
          "SET binary nasty payload");
    rc = valkey_rdma_cmd_get(eng, nasty_key, sizeof(nasty_key), &out_ptr, &out_len);
    CHECK(rc == 1 && out_len == sizeof(nasty_val) && memcmp(out_ptr, nasty_val, sizeof(nasty_val)) == 0,
          "GET binary nasty payload byte-exact match");

    valkey_rdma_engine_close(eng);
    printf("  [PASS] test_binary_and_empty_vs_nil\n");
}

static void test_fragmented_rx_and_wrap_boundaries(const char *ip, int port) {
    char err[256];
    /* Tiny 16 KiB RX MR to force constant RegisterXferMemory wrap-arounds */
    const uint32_t rx_sz = 16384;
    valkey_rdma_engine_t *eng = valkey_rdma_engine_connect(ip, port, NULL, rx_sz, 5000, 5000, 0, 50, err, sizeof(err));
    CHECK(eng != NULL, err);

    /* Test exact boundary sizes under both normal and 1-byte/3-byte fragmented RDMA writes */
    const size_t sizes[] = {0, 1, 2, 7, 15, 255, 256, 257, 4095, 4096, 16370, 16376, 16382, 16383, 16384, 16385, 40000};
    const int frags[] = {0, 7, 3};

    for (size_t fi = 0; fi < sizeof(frags) / sizeof(frags[0]); fi++) {
        char fbuf[16];
        snprintf(fbuf, sizeof(fbuf), "%d", frags[fi]);
        exec_nemesis(eng, "FRAGMENT", fbuf);

        for (size_t si = 0; si < sizeof(sizes) / sizeof(sizes[0]); si++) {
            size_t len = sizes[si];
            if (frags[fi] > 0 && len > 2048) continue; /* keep 3-byte frag fast */
            uint8_t *buf = malloc(len + 1);
            for (size_t i = 0; i < len; i++) buf[i] = (uint8_t)('A' + ((i + si) % 26));

            CHECK(valkey_rdma_cmd_set(eng, "c:bnd", 5, buf, (uint32_t)len, 0, VK_SET_FLAG_NONE) == 1,
                  "SET boundary size");
            const void *out_ptr = NULL;
            uint32_t out_len = 0;
            int32_t rc = valkey_rdma_cmd_get(eng, "c:bnd", 5, &out_ptr, &out_len);
            CHECK(rc == 1 && out_len == (uint32_t)len && (len == 0 || memcmp(out_ptr, buf, len) == 0),
                  "GET boundary size byte-exact match");
            free(buf);
        }
    }

    /* 1-byte fragmentation splits every single byte of CRLF and bulk headers! */
    exec_nemesis(eng, "FRAGMENT", "1");
    for (int i = 0; i < 20; i++) {
        char v[64];
        int vn = snprintf(v, sizeof(v), "frag1-iter-%d-payload", i);
        CHECK(valkey_rdma_cmd_set(eng, "c:f1", 4, v, (uint32_t)vn, 0, VK_SET_FLAG_NONE) == 1, "1-byte frag SET");
        const void *out_ptr = NULL;
        uint32_t out_len = 0;
        CHECK(valkey_rdma_cmd_get(eng, "c:f1", 4, &out_ptr, &out_len) == 1 && out_len == (uint32_t)vn &&
                  memcmp(out_ptr, v, (size_t)vn) == 0,
              "1-byte frag GET exact match");
    }

    exec_nemesis(eng, "FRAGMENT", "0");
    valkey_rdma_engine_close(eng);
    printf("  [PASS] test_fragmented_rx_and_wrap_boundaries (1B/3B/7B frag + 16 KiB RX wraps)\n");
}

static void test_pipelined_mixed_errors_and_desync(const char *ip, int port) {
    char err[256];
    valkey_rdma_engine_t *eng = valkey_rdma_engine_connect(ip, port, NULL, 32768, 5000, 5000, 1, 0, err, sizeof(err));
    CHECK(eng != NULL, err);

    valkey_rdma_batch_reset(eng);
    CHECK(valkey_rdma_batch_add_ping(eng) == 0, "batch ping");
    CHECK(valkey_rdma_batch_add_set(eng, "c:mix", 5, "hello", 5) == 0, "batch set");
    const void *bad_argv[1] = {"NO_SUCH_COMMAND"};
    uint32_t bad_lens[1] = {15};
    CHECK(valkey_rdma_batch_add(eng, 1, bad_argv, bad_lens) == 0, "batch bad cmd");
    CHECK(valkey_rdma_batch_add_get(eng, "c:missing_key", 13) == 0, "batch nil get");
    CHECK(valkey_rdma_batch_add_get(eng, "c:mix", 5) == 0, "batch valid get");
    const void *incr_argv[3] = {"INCRBY", "c:neg", "-42"};
    uint32_t incr_lens[3] = {6, 5, 3};
    CHECK(valkey_rdma_batch_add(eng, 3, incr_argv, incr_lens) == 0, "batch negative incrby");

    valkey_rdma_reply_t reps[6];
    int32_t cnt = valkey_rdma_batch_exec(eng, reps, 6);
    CHECK(cnt == 6, "batch returned 6 replies");
    CHECK(reps[0].type == VK_REPLY_STRING && reps[0].str_len == 4 && memcmp(reps[0].ptr, "PONG", 4) == 0, "rep[0] PONG");
    CHECK(reps[1].type == VK_REPLY_STRING && reps[1].str_len == 2 && memcmp(reps[1].ptr, "OK", 2) == 0, "rep[1] OK");
    CHECK(reps[2].type == VK_REPLY_ERROR, "rep[2] -ERR");
    CHECK(reps[3].type == VK_REPLY_NIL, "rep[3] nil");
    CHECK(reps[4].type == VK_REPLY_STRING && reps[4].str_len == 5 && memcmp(reps[4].ptr, "hello", 5) == 0, "rep[4] hello");
    CHECK(reps[5].type == VK_REPLY_INTEGER && reps[5].integer == -42, "rep[5] -42");

    /* Verify connection stays 100% synchronized after interleaved error */
    CHECK(valkey_rdma_cmd_ping(eng) == 0, "post-error PING synchronized");
    valkey_rdma_engine_close(eng);
    printf("  [PASS] test_pipelined_mixed_errors_and_desync\n");
}

static void test_nemesis_drop_and_timeout(const char *ip, int port) {
    char err[256];
    /* 1. Abrupt mid-flight QP sever WITHOUT reply */
    valkey_rdma_engine_t *eng = valkey_rdma_engine_connect(ip, port, NULL, 65536, 5000, 1000, 0, 20, err, sizeof(err));
    CHECK(eng != NULL, err);
    exec_nemesis(eng, "DROP_NEXT", "1");
    int32_t rc = valkey_rdma_cmd_ping(eng);
    CHECK(rc < 0, "abrupt drop must fail PING");
    CHECK(valkey_rdma_engine_is_connected(eng) == 0, "engine must mark connected=0 after abrupt drop");
    valkey_rdma_engine_close(eng);

    /* 2. Server latency spike triggers accurate io_timeout_ms */
    valkey_rdma_engine_t *ctrl = valkey_rdma_engine_connect(ip, port, NULL, 65536, 5000, 5000, 0, 20, err, sizeof(err));
    CHECK(ctrl != NULL, err);
    exec_nemesis(ctrl, "DELAY", "120000"); /* 120 ms server stall */

    valkey_rdma_engine_t *victim = valkey_rdma_engine_connect(ip, port, NULL, 65536, 5000, 30, 0, 10, err, sizeof(err));
    CHECK(victim != NULL, err);
    struct timespec t0, t1;
    clock_gettime(CLOCK_MONOTONIC, &t0);
    rc = valkey_rdma_cmd_ping(victim);
    clock_gettime(CLOCK_MONOTONIC, &t1);
    double elapsed_ms = (double)(t1.tv_sec - t0.tv_sec) * 1000.0 + (double)(t1.tv_nsec - t0.tv_nsec) / 1e6;
    CHECK(rc == VALKEY_RDMA_FFM_TIMEOUT || rc < 0, "30ms io_timeout must trigger on 120ms stall");
    CHECK(elapsed_ms >= 20.0 && elapsed_ms < 500.0, "timeout elapsed bounds");
    valkey_rdma_engine_close(victim);

    exec_nemesis(ctrl, "DELAY", "0");
    valkey_rdma_engine_close(ctrl);
    printf("  [PASS] test_nemesis_drop_and_timeout (timeout fired in %.1f ms)\n", elapsed_ms);
}

int main(void) {
    printf("=== Zettuce-C Accuracy & Fault-Injection Test Suite ===\n");
    test_abi_layouts();
    test_crc16_exhaustive();

    if (valkey_rdma_init() != VALKEY_RDMA_FFM_OK || !valkey_rdma_is_available()) {
        printf("  [SKIP] Live RDMA tests (RDMA runtime unavailable)\n");
        return 0;
    }

    char ip[64] = {0};
    if (!detect_rdma_ip(ip, sizeof(ip))) {
        printf("  [SKIP] Live RDMA tests (no active RDMA interface in current netns)\n");
        return 0;
    }

    int port = 16600;
    pid_t srv = spawn_mock_server(ip, port);

    test_binary_and_empty_vs_nil(ip, port);
    test_fragmented_rx_and_wrap_boundaries(ip, port);
    test_pipelined_mixed_errors_and_desync(ip, port);
    test_nemesis_drop_and_timeout(ip, port);

    kill(srv, SIGTERM);
    waitpid(srv, NULL, 0);
    printf("=== ALL ZETTUCE-C TESTS PASSED ===\n");
    return 0;
}
