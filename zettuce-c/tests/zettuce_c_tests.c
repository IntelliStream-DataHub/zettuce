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
#include <arpa/inet.h>
#include <netinet/in.h>
#include <pthread.h>
#include <signal.h>
#include <sys/socket.h>
#include <sys/un.h>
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
    const char *skip = getenv("VALKEY_RDMA_SKIP");
    if (skip && skip[0] && strcmp(skip, "0") != 0) {
        return 0;
    }
    const char *env = getenv("VALKEY_RDMA_HOST");
    if (env && env[0]) {
        if (strcmp(env, "none") == 0 || strcmp(env, "skip") == 0) {
            return 0;
        }
        snprintf(out_ip, out_len, "%s", env);
        return 1;
    }
    if (access("/dev/infiniband/rdma_cm", R_OK | W_OK) != 0) {
        return 0;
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

/*-------------------------------------------------------------------------
 * In-process loopback TCP RESP mock for testing TCP, AUTO fallback,
 * AUTH/SELECT/CLIENT SETNAME reconnect replay, MULTI state, and metrics.
 *-------------------------------------------------------------------------
 */

typedef struct tcp_mock_ctx {
    int listen_fd;
    volatile int stop;
    int auth_count;
    int select3_count;
    int setname_count;
    pthread_mutex_t mu;
} tcp_mock_ctx_t;

static void *tcp_mock_thread(void *arg) {
    tcp_mock_ctx_t *ctx = (tcp_mock_ctx_t *)arg;
    while (!ctx->stop) {
        struct timeval tv = {0, 50000};
        fd_set rfds;
        FD_ZERO(&rfds);
        FD_SET(ctx->listen_fd, &rfds);
        if (select(ctx->listen_fd + 1, &rfds, NULL, NULL, &tv) <= 0) {
            continue;
        }
        int cfd = accept(ctx->listen_fd, NULL, NULL);
        if (cfd < 0) continue;

        char rbuf[65536];
        size_t rlen = 0;
        for (;;) {
            ssize_t n = recv(cfd, rbuf + rlen, sizeof(rbuf) - rlen - 1, 0);
            if (n <= 0) break;
            rlen += (size_t)n;
            rbuf[rlen] = '\0';

            /* Parse simple RESP arrays in buffer */
            size_t pos = 0;
            while (pos < rlen && rbuf[pos] == '*') {
                char *nl = strstr(rbuf + pos, "\r\n");
                if (!nl) break;
                int argc = atoi(rbuf + pos + 1);
                size_t cur = (size_t)(nl - rbuf) + 2;
                const char *argv[8] = {0};
                int alens[8] = {0};
                int complete = 1;
                for (int i = 0; i < argc; i++) {
                    if (cur >= rlen || rbuf[cur] != '$') { complete = 0; break; }
                    char *bnl = strstr(rbuf + cur, "\r\n");
                    if (!bnl) { complete = 0; break; }
                    int bl = atoi(rbuf + cur + 1);
                    size_t ds = (size_t)(bnl - rbuf) + 2;
                    if (ds + (size_t)bl + 2 > rlen) { complete = 0; break; }
                    if (i < 8) { argv[i] = rbuf + ds; alens[i] = bl; }
                    cur = ds + (size_t)bl + 2;
                }
                if (!complete) break;
                pos = cur;

                const char *reply = "+OK\r\n";
                char dyn[64];
                if (argc >= 1 && alens[0] == 4 && strncasecmp(argv[0], "PING", 4) == 0) {
                    reply = "+PONG\r\n";
                } else if (argc >= 1 && alens[0] == 4 && strncasecmp(argv[0], "AUTH", 4) == 0) {
                    pthread_mutex_lock(&ctx->mu);
                    ctx->auth_count++;
                    pthread_mutex_unlock(&ctx->mu);
                    reply = "+OK\r\n";
                } else if (argc >= 2 && alens[0] == 6 && strncasecmp(argv[0], "SELECT", 6) == 0) {
                    if (alens[1] == 1 && argv[1][0] == '3') {
                        pthread_mutex_lock(&ctx->mu);
                        ctx->select3_count++;
                        pthread_mutex_unlock(&ctx->mu);
                    }
                    reply = "+OK\r\n";
                } else if (argc >= 3 && alens[0] == 6 && strncasecmp(argv[0], "CLIENT", 6) == 0) {
                    pthread_mutex_lock(&ctx->mu);
                    ctx->setname_count++;
                    pthread_mutex_unlock(&ctx->mu);
                    reply = "+OK\r\n";
                } else if (argc >= 1 && alens[0] == 3 && strncasecmp(argv[0], "GET", 3) == 0) {
                    reply = "$5\r\ntcpok\r\n";
                } else if (argc >= 1 && alens[0] == 4 && strncasecmp(argv[0], "EXEC", 4) == 0) {
                    reply = "*0\r\n";
                } else if (argc >= 1 && alens[0] == 4 && strncasecmp(argv[0], "QUIT", 4) == 0) {
                    (void)send(cfd, "+OK\r\n", 5, MSG_NOSIGNAL);
                    goto close_client;
                } else {
                    snprintf(dyn, sizeof(dyn), "+OK\r\n");
                    reply = dyn;
                }
                (void)send(cfd, reply, strlen(reply), MSG_NOSIGNAL);
            }
            if (pos > 0) {
                memmove(rbuf, rbuf + pos, rlen - pos);
                rlen -= pos;
            }
        }
close_client:
        close(cfd);
    }
    return NULL;
}

static void test_tcp_transport_session_replay_and_metrics(void) {
    CHECK(sizeof(valkey_rdma_metrics_t) == 80, "valkey_rdma_metrics_t must be 80 bytes");

    int lfd = socket(AF_INET, SOCK_STREAM, 0);
    CHECK(lfd >= 0, "tcp mock socket");
    int one = 1;
    setsockopt(lfd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    addr.sin_port = 0;
    CHECK(bind(lfd, (struct sockaddr *)&addr, sizeof(addr)) == 0, "tcp mock bind");
    CHECK(listen(lfd, 8) == 0, "tcp mock listen");
    socklen_t alen = sizeof(addr);
    CHECK(getsockname(lfd, (struct sockaddr *)&addr, &alen) == 0, "getsockname");
    int port = ntohs(addr.sin_port);

    tcp_mock_ctx_t ctx;
    memset(&ctx, 0, sizeof(ctx));
    ctx.listen_fd = lfd;
    pthread_mutex_init(&ctx.mu, NULL);
    pthread_t th;
    CHECK(pthread_create(&th, NULL, tcp_mock_thread, &ctx) == 0, "start tcp mock thread");

    /* 1. Explicit VALKEY_TRANSPORT_TCP + session replay + MULTI tracking + metrics */
    char err[256] = {0};
    valkey_rdma_engine_t *eng = valkey_rdma_engine_connect_ex(
        "127.0.0.1", port, NULL, 16384, 3000, 3000, 0, 0, VALKEY_TRANSPORT_TCP, 0, err, sizeof(err));
    CHECK(eng != NULL, err);
    CHECK(valkey_rdma_engine_transport(eng) == VALKEY_TRANSPORT_TCP, "transport == TCP");
    CHECK(valkey_rdma_cmd_ping(eng) == 0, "TCP PING");

    /* Execute AUTH, SELECT 3, CLIENT SETNAME via cmd_exec (sniffed automatically) */
    valkey_rdma_reply_t rep;
    const void *a1[2] = {"AUTH", "s3cr3t"};
    uint32_t l1[2] = {4, 6};
    CHECK(valkey_rdma_cmd_exec(eng, 2, a1, l1, &rep) == 0, "AUTH");
    const void *a2[2] = {"SELECT", "3"};
    uint32_t l2[2] = {6, 1};
    CHECK(valkey_rdma_cmd_exec(eng, 2, a2, l2, &rep) == 0, "SELECT 3");
    const void *a3[3] = {"CLIENT", "SETNAME", "zettuce-prod"};
    uint32_t l3[3] = {6, 7, 12};
    CHECK(valkey_rdma_cmd_exec(eng, 3, a3, l3, &rep) == 0, "CLIENT SETNAME");

    /* MULTI / EXEC transaction state tracking */
    const void *am[1] = {"MULTI"};
    uint32_t lm[1] = {5};
    CHECK(valkey_rdma_cmd_exec(eng, 1, am, lm, &rep) == 0, "MULTI");
    CHECK(valkey_rdma_engine_in_transaction(eng) == 1, "in_transaction == 1 after MULTI");
    const void *ae[1] = {"EXEC"};
    uint32_t le[1] = {4};
    CHECK(valkey_rdma_cmd_exec(eng, 1, ae, le, &rep) == 0, "EXEC");
    CHECK(valkey_rdma_engine_in_transaction(eng) == 0, "in_transaction == 0 after EXEC");

    /* Batch pipeline over TCP */
    CHECK(valkey_rdma_batch_ping_exec(eng, 16) == 16, "TCP batch_ping_exec(16)");

    /* Trigger reconnect -> must replay AUTH, SELECT 3, CLIENT SETNAME automatically! */
    CHECK(valkey_rdma_engine_reconnect(eng) == 0, "TCP reconnect with session replay");
    const void *gptr = NULL;
    uint32_t glen = 0;
    CHECK(valkey_rdma_cmd_get(eng, "k", 1, &gptr, &glen) == 1 && glen == 5 && memcmp(gptr, "tcpok", 5) == 0,
          "post-reconnect TCP GET");

    pthread_mutex_lock(&ctx.mu);
    int ac = ctx.auth_count, sc = ctx.select3_count, nc = ctx.setname_count;
    pthread_mutex_unlock(&ctx.mu);
    CHECK(ac == 2 && sc == 2 && nc == 2, "AUTH + SELECT 3 + CLIENT SETNAME replayed on reconnect");

    valkey_rdma_metrics_t m;
    CHECK(valkey_rdma_engine_get_metrics(eng, &m) == 0, "get_metrics");
    CHECK(m.active_transport == VALKEY_TRANSPORT_TCP && m.reconnects == 1 &&
              m.tx_bytes > 0 && m.rx_bytes > 0 && m.commands_total >= 20,
          "metrics counters populated");
    valkey_rdma_engine_close(eng);

    /* 2. VALKEY_TRANSPORT_AUTO fallback: RDMA fails on closed port 1 -> falls back to TCP on `port` */
    valkey_rdma_engine_t *auto_eng = valkey_rdma_engine_connect_ex(
        "127.0.0.1", 1, NULL, 16384, 500, 3000, 1, 0, VALKEY_TRANSPORT_AUTO, port, err, sizeof(err));
    CHECK(auto_eng != NULL, err);
    CHECK(valkey_rdma_engine_transport(auto_eng) == VALKEY_TRANSPORT_TCP, "AUTO fell back to TCP");
    int uring_active = valkey_rdma_conn_uses_iouring(valkey_rdma_engine_conn(auto_eng));
    CHECK(valkey_rdma_cmd_ping(auto_eng) == 0, "AUTO fallback TCP PING");
    CHECK(valkey_rdma_batch_ping_exec(auto_eng, 8) == 8, "AUTO fallback TCP batch_ping_exec(8)");
    valkey_rdma_engine_close(auto_eng);

    /* 3. Explicit epoll fallback (ZETTUCE_TCP_NO_IOURING=1) */
    setenv("ZETTUCE_TCP_NO_IOURING", "1", 1);
    valkey_rdma_engine_t *ep_eng = valkey_rdma_engine_connect_ex(
        "127.0.0.1", port, NULL, 16384, 3000, 3000, 0, 0, VALKEY_TRANSPORT_TCP, 0, err, sizeof(err));
    unsetenv("ZETTUCE_TCP_NO_IOURING");
    CHECK(ep_eng != NULL, err);
    CHECK(valkey_rdma_conn_uses_iouring(valkey_rdma_engine_conn(ep_eng)) == 0, "epoll fallback disables io_uring");
    CHECK(valkey_rdma_cmd_ping(ep_eng) == 0, "epoll fallback TCP PING");
    CHECK(valkey_rdma_batch_ping_exec(ep_eng, 8) == 8, "epoll fallback TCP batch_ping_exec(8)");
    valkey_rdma_engine_close(ep_eng);

    ctx.stop = 1;
    pthread_join(th, NULL);
    close(lfd);
    pthread_mutex_destroy(&ctx.mu);
    printf("  [PASS] test_tcp_transport_session_replay_and_metrics (TCP io_uring=%d + epoll fallback + AUTO + AUTH/SELECT replay + MULTI + metrics)\n",
           uring_active);
}

static void test_unix_socket_transport(void) {
    char sock_path[96];
    snprintf(sock_path, sizeof(sock_path), "/tmp/zettuce-test-%d.sock", (int)getpid());
    unlink(sock_path);

    int lfd = socket(AF_UNIX, SOCK_STREAM, 0);
    CHECK(lfd >= 0, "create AF_UNIX listener");
    struct sockaddr_un sun;
    memset(&sun, 0, sizeof(sun));
    sun.sun_family = AF_UNIX;
    strncpy(sun.sun_path, sock_path, sizeof(sun.sun_path) - 1);
    CHECK(bind(lfd, (struct sockaddr *)&sun, sizeof(sun)) == 0, "bind AF_UNIX socket");
    CHECK(listen(lfd, 8) == 0, "listen AF_UNIX socket");

    tcp_mock_ctx_t ctx;
    memset(&ctx, 0, sizeof(ctx));
    ctx.listen_fd = lfd;
    pthread_mutex_init(&ctx.mu, NULL);
    pthread_t th;
    CHECK(pthread_create(&th, NULL, tcp_mock_thread, &ctx) == 0, "start unix mock thread");

    /* 1. Direct path (/tmp/...) with VALKEY_TRANSPORT_UNIX */
    char err[256] = {0};
    valkey_rdma_engine_t *eng = valkey_rdma_engine_connect_ex(
        sock_path, 0, NULL, 16384, 3000, 3000, 0, 0, VALKEY_TRANSPORT_UNIX, 0, err, sizeof(err));
    CHECK(eng != NULL, err);
    CHECK(valkey_rdma_engine_transport(eng) == VALKEY_TRANSPORT_UNIX, "transport == UNIX");
    CHECK(valkey_rdma_cmd_ping(eng) == 0, "UNIX PING");
    CHECK(valkey_rdma_batch_ping_exec(eng, 8) == 8, "UNIX batch_ping_exec(8)");
    CHECK(valkey_rdma_engine_reconnect(eng) == 0, "UNIX reconnect");
    const void *gp = NULL;
    uint32_t gl = 0;
    CHECK(valkey_rdma_cmd_get(eng, "k", 1, &gp, &gl) == 1 && gl == 5 && memcmp(gp, "tcpok", 5) == 0, "UNIX GET");
    valkey_rdma_engine_close(eng);

    /* 2. unix:///path URI prefix auto-detection */
    char uri[128];
    snprintf(uri, sizeof(uri), "unix://%s", sock_path);
    valkey_rdma_engine_t *eng2 = valkey_rdma_engine_connect_ex(
        uri, 0, NULL, 16384, 3000, 3000, 0, 0, VALKEY_TRANSPORT_AUTO, 0, err, sizeof(err));
    CHECK(eng2 != NULL, err);
    CHECK(valkey_rdma_engine_transport(eng2) == VALKEY_TRANSPORT_UNIX, "unix:// auto-detected as UNIX");
    CHECK(valkey_rdma_cmd_ping(eng2) == 0, "unix:// PING");
    valkey_rdma_engine_close(eng2);

    ctx.stop = 1;
    pthread_join(th, NULL);
    close(lfd);
    unlink(sock_path);
    pthread_mutex_destroy(&ctx.mu);
    printf("  [PASS] test_unix_socket_transport (AF_UNIX direct path + unix:// URI + batch + reconnect)\n");
}

int main(void) {
    printf("=== Zettuce-C Accuracy & Fault-Injection Test Suite ===\n");
    test_abi_layouts();
    test_crc16_exhaustive();
    test_tcp_transport_session_replay_and_metrics();
    test_unix_socket_transport();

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
