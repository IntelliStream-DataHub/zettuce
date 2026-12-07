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
#include <locale.h>
#include <poll.h>
#include <sys/prctl.h>
#include <arpa/inet.h>
#include <netinet/in.h>
#include <pthread.h>
#include <signal.h>
#include <stdatomic.h>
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

    CHECK(sizeof(valkey_rdma_tls_config_t) == 56, "valkey_rdma_tls_config_t must be 56 bytes");
    CHECK(offsetof(valkey_rdma_tls_config_t, enabled) == 0, "tls.enabled at 0");
    CHECK(offsetof(valkey_rdma_tls_config_t, verify_mode) == 4, "tls.verify_mode at 4");
    CHECK(offsetof(valkey_rdma_tls_config_t, min_version) == 8, "tls.min_version at 8");
    CHECK(offsetof(valkey_rdma_tls_config_t, ca_cert_file) == 16, "tls.ca_cert_file at 16");
    CHECK(offsetof(valkey_rdma_tls_config_t, ca_cert_dir) == 24, "tls.ca_cert_dir at 24");
    CHECK(offsetof(valkey_rdma_tls_config_t, client_cert_file) == 32, "tls.client_cert_file at 32");
    CHECK(offsetof(valkey_rdma_tls_config_t, client_key_file) == 40, "tls.client_key_file at 40");
    CHECK(offsetof(valkey_rdma_tls_config_t, sni_host) == 48, "tls.sni_host at 48");

    CHECK(sizeof(valkey_rdma_endpoint_t) == 136, "valkey_rdma_endpoint_t must be 136 bytes");
    CHECK(offsetof(valkey_rdma_endpoint_t, host) == 0, "endpoint.host at 0");
    CHECK(offsetof(valkey_rdma_endpoint_t, port) == 128, "endpoint.port at 128");
    CHECK(offsetof(valkey_rdma_endpoint_t, flags) == 132, "endpoint.flags at 132");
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
        (void)prctl(PR_SET_PDEATHSIG, SIGTERM);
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

/*-------------------------------------------------------------------------
 * 5. Phase 1 C Engine Integrity Regression Tests (CE-1..CE-10)
 *-------------------------------------------------------------------------
 */

static int64_t test_now_ms(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (int64_t)ts.tv_sec * 1000LL + (int64_t)(ts.tv_nsec / 1000000LL);
}

static pid_t spawn_fake_resp_server_tls(int *out_port,
                                        const char *tls_cert,
                                        const char *tls_key,
                                        const char *tls_ca,
                                        const char *require_auth) {
    int pipefd[2];
    CHECK(pipe(pipefd) == 0, "pipe for fake_resp_server");
    pid_t pid = fork();
    CHECK(pid >= 0, "fork for fake_resp_server");
    if (pid == 0) {
        (void)prctl(PR_SET_PDEATHSIG, SIGTERM);
        dup2(pipefd[1], STDOUT_FILENO);
        close(pipefd[0]);
        close(pipefd[1]);
        const char *script = access("../tests/fake_resp_server.py", R_OK) == 0
                                 ? "../tests/fake_resp_server.py"
                                 : "./tests/fake_resp_server.py";
        const char *argv[20];
        int argc = 0;
        argv[argc++] = "python3";
        argv[argc++] = script;
        argv[argc++] = "--host";
        argv[argc++] = "127.0.0.1";
        argv[argc++] = "--port";
        argv[argc++] = "0";
        if (tls_cert && tls_key) {
            argv[argc++] = "--tls-cert";
            argv[argc++] = tls_cert;
            argv[argc++] = "--tls-key";
            argv[argc++] = tls_key;
        }
        if (tls_ca) {
            argv[argc++] = "--tls-ca";
            argv[argc++] = tls_ca;
        }
        if (require_auth) {
            argv[argc++] = "--require-auth";
            argv[argc++] = require_auth;
        }
        argv[argc] = NULL;
        execvp("python3", (char *const *)argv);
        _exit(127);
    }
    close(pipefd[1]);
    char ready[256] = {0};
    size_t pos = 0;
    while (pos + 1 < sizeof(ready)) {
        ssize_t n = read(pipefd[0], ready + pos, 1);
        if (n <= 0) break;
        if (ready[pos] == '\n') {
            ready[pos] = '\0';
            break;
        }
        pos++;
    }
    close(pipefd[0]);
    char host[64] = {0};
    int port = 0;
    CHECK(sscanf(ready, "FAKE_RESP_SERVER_READY %63s %d", host, &port) == 2 && port > 0,
          "fake_resp_server failed to report READY port");
    *out_port = port;
    return pid;
}

static pid_t spawn_fake_resp_server(int *out_port) {
    return spawn_fake_resp_server_tls(out_port, NULL, NULL, NULL, NULL);
}

static void fake_cmd(valkey_rdma_engine_t *eng, int argc, const char *const *args) {
    const void *argv[32];
    uint32_t lens[32];
    CHECK(argc <= 32, "fake_cmd argc <= 32");
    for (int i = 0; i < argc; i++) {
        argv[i] = args[i];
        lens[i] = (uint32_t)strlen(args[i]);
    }
    valkey_rdma_reply_t rep;
    int32_t rc = valkey_rdma_cmd_exec(eng, argc, argv, lens, &rep);
    CHECK(rc == VALKEY_RDMA_FFM_OK && rep.type != VK_REPLY_ERROR, "FAKE control command failed");
}

static void test_ce1_dead_on_failed_write_and_bad_reply(int port) {
    char err[256] = {0};
    valkey_rdma_engine_t *eng = valkey_rdma_engine_connect_ex(
        "127.0.0.1", port, NULL, 65536, 3000, 600, 0, 0, VALKEY_TRANSPORT_TCP, 0, err, sizeof(err));
    CHECK(eng != NULL, err);

    /* 1a. Stall server reads for 2500ms while client sends a 12 MiB SET with 600ms timeout. */
    size_t big_len = 12U * 1024U * 1024U;
    uint8_t *big_val = (uint8_t *)malloc(big_len);
    CHECK(big_val != NULL, "malloc 12 MiB value");
    for (size_t i = 0; i < big_len; i++) {
        big_val[i] = (uint8_t)('A' + (i % 26));
    }

    const char *stall_args[] = {"FAKE", "STALL_READ", "2500"};
    fake_cmd(eng, 3, stall_args);

    int64_t t0 = test_now_ms();
    int32_t rc = valkey_rdma_cmd_set(eng, "big12m", 6, big_val, (uint32_t)big_len, 0, VK_SET_FLAG_NONE);
    int64_t elapsed = test_now_ms() - t0;
    CHECK(rc < 0, "stalled 12 MiB SET must fail on send/read timeout");
    CHECK(elapsed >= 450 && elapsed < 2000, "stalled 12 MiB SET must honour 600ms io_timeout_ms (not 5s)");
    CHECK(!valkey_rdma_engine_is_connected(eng), "CE-1: connection MUST be marked dead after send timeout");

    /* Reconnect and retry the 12 MiB SET: must succeed and store exact bytes. */
    valkey_rdma_engine_close(eng);
    eng = valkey_rdma_engine_connect_ex(
        "127.0.0.1", port, NULL, 65536, 3000, 5000, 0, 0, VALKEY_TRANSPORT_TCP, 0, err, sizeof(err));
    CHECK(eng != NULL, err);
    CHECK(valkey_rdma_cmd_set(eng, "big12m", 6, big_val, (uint32_t)big_len, 0, VK_SET_FLAG_NONE) == 1,
          "retried 12 MiB SET must succeed");
    const void *gp = NULL;
    uint32_t gl = 0;
    CHECK(valkey_rdma_cmd_get(eng, "big12m", 6, &gp, &gl) == 1 && gl == (uint32_t)big_len &&
              memcmp(gp, big_val, big_len) == 0,
          "retried 12 MiB value must match byte-for-byte");
    free(big_val);

    /* 1b. Hostile reply (*5000000) rejected by parser MUST mark connection dead. */
    const char *raw_args[] = {"FAKE", "RAW_REPLY", "*5000000\r\n", "PING"};
    fake_cmd(eng, 4, raw_args);
    CHECK(valkey_rdma_cmd_ping(eng) < 0, "oversized array reply must fail");
    CHECK(!valkey_rdma_engine_is_connected(eng), "CE-1: bad reply must mark connection disconnected");
    CHECK(valkey_rdma_engine_reconnect(eng) == VALKEY_RDMA_FFM_OK, "reconnect after bad reply");
    CHECK(valkey_rdma_cmd_ping(eng) == VALKEY_RDMA_FFM_OK, "PING after reconnect works");

    /* 1c. Normal timeout in valkey_rdma_pubsub_poll MUST NOT mark connection dead. */
    CHECK(valkey_rdma_pubsub_subscribe(eng, "ce1ch", 5) == VALKEY_RDMA_FFM_OK, "SUBSCRIBE ce1ch");
    valkey_rdma_pubsub_msg_t pmsg;
    int32_t prc = valkey_rdma_pubsub_poll(eng, 80, &pmsg);
    CHECK(prc == 0, "pubsub_poll timeout returns 0");
    CHECK(valkey_rdma_engine_is_connected(eng) == 1, "CE-1: pubsub_poll timeout must NOT disconnect");

    valkey_rdma_engine_close(eng);
    printf("  [PASS] test_ce1_dead_on_failed_write_and_bad_reply\n");
}

static void test_ce2_leftover_batch_bytes(int port) {
    char err[256] = {0};
    valkey_rdma_engine_t *eng = valkey_rdma_engine_connect_ex(
        "127.0.0.1", port, NULL, 65536, 3000, 3000, 0, 0, VALKEY_TRANSPORT_TCP, 0, err, sizeof(err));
    CHECK(eng != NULL, err);

    CHECK(valkey_rdma_cmd_set(eng, "alice", 5, "VAL_ALICE", 9, 0, VK_SET_FLAG_NONE) == 1, "SET alice");
    CHECK(valkey_rdma_cmd_set(eng, "bob", 3, "VAL_BOB", 7, 0, VK_SET_FLAG_NONE) == 1, "SET bob");

    /* Queue GET alice in a batch, abandon it, then run plain GET bob -> MUST return VAL_BOB. */
    valkey_rdma_batch_reset(eng);
    CHECK(valkey_rdma_batch_add_get(eng, "alice", 5) == VALKEY_RDMA_FFM_OK, "batch_add_get alice");
    const void *gp = NULL;
    uint32_t gl = 0;
    CHECK(valkey_rdma_cmd_get(eng, "bob", 3, &gp, &gl) == 1 && gl == 7 && memcmp(gp, "VAL_BOB", 7) == 0,
          "CE-2: plain GET bob after abandoned batch must return VAL_BOB");
    CHECK(valkey_rdma_engine_is_connected(eng) == 1, "unsent abandoned batch does not need disconnect");

    /* Queue >256 KiB so batch_add flushes part of the batch on the wire, then batch_reset -> MUST disconnect. */
    char chunk[4096];
    memset(chunk, 'x', sizeof(chunk));
    valkey_rdma_batch_reset(eng);
    for (int i = 0; i < 80; i++) {
        CHECK(valkey_rdma_batch_add_set(eng, "tmpk", 4, chunk, sizeof(chunk)) == VALKEY_RDMA_FFM_OK,
              "large batch_add_set");
    }
    valkey_rdma_batch_reset(eng);
    CHECK(!valkey_rdma_engine_is_connected(eng),
          "CE-2: resetting a partially flushed batch must mark connection disconnected");
    CHECK(valkey_rdma_engine_reconnect(eng) == VALKEY_RDMA_FFM_OK, "reconnect after flushed batch reset");
    CHECK(valkey_rdma_cmd_get(eng, "bob", 3, &gp, &gl) == 1 && gl == 7 && memcmp(gp, "VAL_BOB", 7) == 0,
          "CE-2: GET bob clean after reconnect");

    valkey_rdma_engine_close(eng);
    printf("  [PASS] test_ce2_leftover_batch_bytes\n");
}

static void test_ce3_oversized_64bit_cmd(int port) {
    char err[256] = {0};
    valkey_rdma_engine_t *eng = valkey_rdma_engine_connect_ex(
        "127.0.0.1", port, NULL, 65536, 3000, 3000, 0, 0, VALKEY_TRANSPORT_TCP, 0, err, sizeof(err));
    CHECK(eng != NULL, err);

    /* 4096 args sharing one 1 MiB buffer = 4 GiB total (wraps 32-bit length without CE-3). */
    const int argc = 4096;
    uint8_t *one_mb = (uint8_t *)calloc(1, 1024U * 1024U);
    const void **argv = (const void **)malloc((size_t)argc * sizeof(void *));
    uint32_t *lens = (uint32_t *)malloc((size_t)argc * sizeof(uint32_t));
    CHECK(one_mb && argv && lens, "alloc CE-3 vectors");
    argv[0] = "MSET";
    lens[0] = 4;
    for (int i = 1; i < argc; i++) {
        argv[i] = one_mb;
        lens[i] = 1024U * 1024U;
    }

    valkey_rdma_reply_t rep;
    CHECK(valkey_rdma_cmd_exec(eng, argc, argv, lens, &rep) == VALKEY_RDMA_FFM_ERR,
          "CE-3: 4 GiB cmd_exec must fail cleanly without overflow");
    CHECK(valkey_rdma_batch_add(eng, argc, argv, lens) == VALKEY_RDMA_FFM_ERR,
          "CE-3: 4 GiB batch_add must fail cleanly without overflow");
    /* Connection must still be healthy because rejection happened before sending. */
    CHECK(valkey_rdma_cmd_ping(eng) == VALKEY_RDMA_FFM_OK, "CE-3: PING succeeds after rejected oversized cmd");

    free(lens);
    free(argv);
    free(one_mb);
    valkey_rdma_engine_close(eng);
    printf("  [PASS] test_ce3_oversized_64bit_cmd\n");
}

static void test_ce5_single_io_timeout(int port) {
    for (int mode = 0; mode < 2; mode++) {
        if (mode == 0) {
            unsetenv("ZETTUCE_TCP_NO_IOURING");
        } else {
            setenv("ZETTUCE_TCP_NO_IOURING", "1", 1);
        }
        char err[256] = {0};
        valkey_rdma_engine_t *eng = valkey_rdma_engine_connect_ex(
            "127.0.0.1", port, NULL, 65536, 3000, 500, 0, 0, VALKEY_TRANSPORT_TCP, 0, err, sizeof(err));
        CHECK(eng != NULL, err);

        const char *delay_args[] = {"FAKE", "DELAY_REPLY", "2000", "PING"};
        fake_cmd(eng, 4, delay_args);

        int64_t t0 = test_now_ms();
        int32_t rc = valkey_rdma_cmd_ping(eng);
        int64_t elapsed = test_now_ms() - t0;
        CHECK(rc == VALKEY_RDMA_FFM_TIMEOUT, "CE-5: delayed PING must time out");
        /* Must fire once (~500ms), NOT twice (~1000ms). */
        CHECK(elapsed >= 450 && elapsed < 800, "CE-5: TCP timeout must fire once, not 2x configured timeout");
        valkey_rdma_engine_close(eng);
    }
    unsetenv("ZETTUCE_TCP_NO_IOURING");

    /*
     * Exercise io_uring SEND cancellation (CE-5): stall server reads, saturate
     * kernel loopback buffers via raw writes on the connection, then submit a
     * <= 16 KiB SET through io_uring SEND+RECV so SEND itself blocks and must
     * be cancelled at the 500ms deadline rather than hanging forever.
     */
    {
        char err[256] = {0};
        valkey_rdma_engine_t *eng = valkey_rdma_engine_connect_ex(
            "127.0.0.1", port, NULL, 65536, 3000, 500, 0, 0, VALKEY_TRANSPORT_TCP, 0, err, sizeof(err));
        CHECK(eng != NULL, err);
        if (valkey_rdma_conn_uses_iouring(valkey_rdma_engine_conn(eng))) {
            const char *stall_args[] = {"FAKE", "STALL_READ", "2500"};
            fake_cmd(eng, 3, stall_args);

            /* Fill TCP send+recv buffers with large batched SETs (>16 KiB) until stalled, then a small <=16 KiB SET. */
            char pad[12000];
            memset(pad, 'S', sizeof(pad));
            int hit_timeout = 0;
            for (int i = 0; i < 600; i++) {
                int64_t t0 = test_now_ms();
                int32_t rc = valkey_rdma_cmd_set(eng, "sk", 2, pad, sizeof(pad), 0, VK_SET_FLAG_NONE);
                int64_t elapsed = test_now_ms() - t0;
                if (rc == VALKEY_RDMA_FFM_TIMEOUT) {
                    CHECK(elapsed >= 400 && elapsed < 1200, "CE-5: io_uring stalled SEND/RECV timeout bounded");
                    CHECK(!valkey_rdma_engine_is_connected(eng), "CE-5: stalled io_uring op disconnects");
                    hit_timeout = 1;
                    break;
                }
            }
            CHECK(hit_timeout, "CE-5: expected io_uring stalled SEND/RECV timeout");
        }
        valkey_rdma_engine_close(eng);
    }
    printf("  [PASS] test_ce5_single_io_timeout (io_uring + epoll + SEND cancel)\n");
}

static void test_ce6_locale_independent_double(int port) {
    char *saved = setlocale(LC_NUMERIC, NULL);
    char saved_copy[128] = "C";
    if (saved) {
        snprintf(saved_copy, sizeof(saved_copy), "%s", saved);
    }
    const char *locales[] = {"nb_NO.utf8", "nb_NO.UTF-8", "de_DE.utf8", "de_DE.UTF-8", "fr_FR.utf8", NULL};
    const char *chosen = NULL;
    for (int i = 0; locales[i]; i++) {
        if (setlocale(LC_NUMERIC, locales[i]) != NULL) {
            chosen = locales[i];
            break;
        }
    }
    if (!chosen) {
        printf("  [SKIP] test_ce6_locale_independent_double (no comma-decimal locale installed)\n");
        return;
    }

    char err[256] = {0};
    valkey_rdma_engine_t *eng = valkey_rdma_engine_connect_ex(
        "127.0.0.1", port, NULL, 65536, 3000, 3000, 0, 0, VALKEY_TRANSPORT_TCP, 0, err, sizeof(err));
    CHECK(eng != NULL, err);

    const char *raw_args[] = {"FAKE", "RAW_REPLY", ",3.14159\r\n", "PING"};
    fake_cmd(eng, 4, raw_args);

    const void *pargv[1] = {"PING"};
    uint32_t plens[1] = {4};
    valkey_rdma_reply_t rep;
    CHECK(valkey_rdma_cmd_exec(eng, 1, pargv, plens, &rep) == VALKEY_RDMA_FFM_OK, "exec double reply");
    CHECK(rep.type == VK_REPLY_DOUBLE, "reply is RESP3 double");
    double diff = rep.dbl - 3.14159;
    CHECK(diff > -1e-9 && diff < 1e-9, "CE-6: ,3.14159 must parse to 3.14159 under comma-decimal locale");

    valkey_rdma_engine_close(eng);
    setlocale(LC_NUMERIC, saved_copy);
    printf("  [PASS] test_ce6_locale_independent_double (locale=%s)\n", chosen);
}

static void test_ce7_session_state_tracking(int port) {
    char err[256] = {0};
    valkey_rdma_engine_t *eng = valkey_rdma_engine_connect_ex(
        "127.0.0.1", port, NULL, 65536, 3000, 3000, 0, 0, VALKEY_TRANSPORT_TCP, 0, err, sizeof(err));
    CHECK(eng != NULL, err);

    const char *reset_srv[] = {"FAKE", "RESET"};
    fake_cmd(eng, 2, reset_srv);
    valkey_rdma_engine_clear_session_changed(eng);
    CHECK(valkey_rdma_engine_session_changed(eng) == 0, "fresh session not changed");

    /* 7a. EXEC answered with -EXECABORT must clear in_transaction. */
    valkey_rdma_reply_t rep;
    const void *m_argv[1] = {"MULTI"}; uint32_t m_lens[1] = {5};
    CHECK(valkey_rdma_cmd_exec(eng, 1, m_argv, m_lens, &rep) == VALKEY_RDMA_FFM_OK, "MULTI");
    CHECK(valkey_rdma_engine_in_transaction(eng) == 1, "in_transaction == 1 after MULTI");
    const char *ea_args[] = {"FAKE", "EXECABORT_NEXT"};
    fake_cmd(eng, 2, ea_args);
    const void *e_argv[1] = {"EXEC"}; uint32_t e_lens[1] = {4};
    CHECK(valkey_rdma_cmd_exec(eng, 1, e_argv, e_lens, &rep) == VALKEY_RDMA_FFM_OK, "EXEC");
    CHECK(rep.type == VK_REPLY_ERROR, "EXEC got -EXECABORT");
    CHECK(valkey_rdma_engine_in_transaction(eng) == 0, "CE-7: -EXECABORT must clear in_transaction");

    /* 7b. Batched SELECT 2 must be tracked and replayed on reconnect. */
    valkey_rdma_batch_reset(eng);
    const void *sel2[2] = {"SELECT", "2"}; uint32_t sel2_l[2] = {6, 1};
    CHECK(valkey_rdma_batch_add(eng, 2, sel2, sel2_l) == VALKEY_RDMA_FFM_OK, "batch SELECT 2");
    CHECK(valkey_rdma_batch_add_set(eng, "db2key", 6, "db2val", 6) == VALKEY_RDMA_FFM_OK, "batch SET db2key");
    valkey_rdma_reply_t breps[2];
    CHECK(valkey_rdma_batch_exec(eng, breps, 2) == 2, "batch_exec(2)");
    CHECK(valkey_rdma_engine_session_changed(eng) == 1, "batched SELECT marks session_changed");
    CHECK(valkey_rdma_engine_reconnect(eng) == VALKEY_RDMA_FFM_OK, "reconnect after batched SELECT");
    const void *gp = NULL; uint32_t gl = 0;
    CHECK(valkey_rdma_cmd_get(eng, "db2key", 6, &gp, &gl) == 1 && gl == 6 && memcmp(gp, "db2val", 6) == 0,
          "CE-7: batched SELECT 2 replayed on reconnect");

    /* 7c. SELECT inside MULTI that is DISCARDed must NOT stick. */
    CHECK(valkey_rdma_cmd_exec(eng, 1, m_argv, m_lens, &rep) == VALKEY_RDMA_FFM_OK, "MULTI 2");
    const void *sel5[2] = {"SELECT", "5"}; uint32_t sel5_l[2] = {6, 1};
    CHECK(valkey_rdma_cmd_exec(eng, 2, sel5, sel5_l, &rep) == VALKEY_RDMA_FFM_OK, "queued SELECT 5");
    const void *d_argv[1] = {"DISCARD"}; uint32_t d_lens[1] = {7};
    CHECK(valkey_rdma_cmd_exec(eng, 1, d_argv, d_lens, &rep) == VALKEY_RDMA_FFM_OK, "DISCARD");
    CHECK(valkey_rdma_engine_in_transaction(eng) == 0, "DISCARD clears in_transaction");
    CHECK(valkey_rdma_engine_reconnect(eng) == VALKEY_RDMA_FFM_OK, "reconnect after discarded SELECT 5");
    CHECK(valkey_rdma_cmd_get(eng, "db2key", 6, &gp, &gl) == 1 && gl == 6 && memcmp(gp, "db2val", 6) == 0,
          "CE-7: discarded SELECT 5 must not be replayed");

    /* 7d. Batched MULTI is visible to pool/engine. */
    valkey_rdma_batch_reset(eng);
    CHECK(valkey_rdma_batch_add(eng, 1, m_argv, m_lens) == VALKEY_RDMA_FFM_OK, "batch MULTI");
    CHECK(valkey_rdma_batch_exec(eng, breps, 1) == 1, "batch_exec MULTI");
    CHECK(valkey_rdma_engine_in_transaction(eng) == 1, "CE-7: batched MULTI sets in_transaction");
    CHECK(valkey_rdma_cmd_exec(eng, 1, d_argv, d_lens, &rep) == VALKEY_RDMA_FFM_OK, "DISCARD batched MULTI");

    /* 7e. WATCH / UNWATCH tracking (stray EXEC without MULTI must keep WATCH). */
    const void *w_argv[2] = {"WATCH", "db2key"}; uint32_t w_lens[2] = {5, 6};
    CHECK(valkey_rdma_cmd_exec(eng, 2, w_argv, w_lens, &rep) == VALKEY_RDMA_FFM_OK, "WATCH");
    CHECK(valkey_rdma_engine_has_watch(eng) == 1, "CE-7: WATCH sets has_watch");
    CHECK(valkey_rdma_cmd_exec(eng, 1, e_argv, e_lens, &rep) == VALKEY_RDMA_FFM_OK && rep.type == VK_REPLY_ERROR,
          "stray EXEC without MULTI");
    CHECK(valkey_rdma_engine_has_watch(eng) == 1, "CE-7: stray EXEC without MULTI preserves has_watch");
    const void *uw_argv[1] = {"UNWATCH"}; uint32_t uw_lens[1] = {7};
    CHECK(valkey_rdma_cmd_exec(eng, 1, uw_argv, uw_lens, &rep) == VALKEY_RDMA_FFM_OK, "UNWATCH");
    CHECK(valkey_rdma_engine_has_watch(eng) == 0, "CE-7: UNWATCH clears has_watch");

    /* 7f. HELLO 3 AUTH ... + RESET tracking. */
    const char *req_auth[] = {"FAKE", "REQUIRE_AUTH", "alice", "s3cr3t"};
    fake_cmd(eng, 4, req_auth);
    const void *h_argv[5] = {"HELLO", "3", "AUTH", "alice", "s3cr3t"};
    uint32_t h_lens[5] = {5, 1, 4, 5, 6};
    CHECK(valkey_rdma_cmd_exec(eng, 5, h_argv, h_lens, &rep) == VALKEY_RDMA_FFM_OK && rep.type != VK_REPLY_ERROR,
          "HELLO 3 AUTH");
    CHECK(valkey_rdma_engine_reconnect(eng) == VALKEY_RDMA_FFM_OK,
          "CE-7: HELLO 3 AUTH credentials replayed on reconnect");
    const void *r_argv[1] = {"RESET"}; uint32_t r_lens[1] = {5};
    CHECK(valkey_rdma_cmd_exec(eng, 1, r_argv, r_lens, &rep) == VALKEY_RDMA_FFM_OK, "RESET");
    const char *clear_auth[] = {"FAKE", "REQUIRE_AUTH"};
    fake_cmd(eng, 2, clear_auth);
    CHECK(valkey_rdma_engine_reconnect(eng) == VALKEY_RDMA_FFM_OK, "reconnect after RESET");
    CHECK(valkey_rdma_cmd_get(eng, "db2key", 6, &gp, &gl) == 0, "CE-7: RESET reset DB back to 0");

    /* 7g. SUBSCRIBE / UNSUBSCRIBE tracking. */
    CHECK(valkey_rdma_pubsub_subscribe(eng, "subch", 5) == VALKEY_RDMA_FFM_OK, "SUBSCRIBE subch");
    CHECK(valkey_rdma_engine_is_subscribed(eng) == 1, "CE-7: SUBSCRIBE sets is_subscribed");
    CHECK(valkey_rdma_pubsub_unsubscribe(eng, "subch", 5) == VALKEY_RDMA_FFM_OK, "UNSUBSCRIBE subch");
    CHECK(valkey_rdma_engine_is_subscribed(eng) == 0, "CE-7: UNSUBSCRIBE clears is_subscribed");

    valkey_rdma_engine_close(eng);
    printf("  [PASS] test_ce7_session_state_tracking\n");
}

static void test_ce8_arbitrary_length_credentials_and_seeds(int port) {
    char long_pw[321];
    memset(long_pw, 'P', 320);
    long_pw[319] = 'Z'; /* sentinel beyond old 256-byte limit */
    long_pw[320] = '\0';

    char err[256] = {0};
    valkey_rdma_engine_t *eng = valkey_rdma_engine_connect_ex(
        "127.0.0.1", port, NULL, 65536, 3000, 3000, 0, 0, VALKEY_TRANSPORT_TCP, 0, err, sizeof(err));
    CHECK(eng != NULL, err);

    const char *req_auth[] = {"FAKE", "REQUIRE_AUTH", "default", long_pw};
    fake_cmd(eng, 4, req_auth);

    const void *a_argv[3] = {"AUTH", "default", long_pw};
    uint32_t a_lens[3] = {4, 7, 320};
    valkey_rdma_reply_t rep;
    CHECK(valkey_rdma_cmd_exec(eng, 3, a_argv, a_lens, &rep) == VALKEY_RDMA_FFM_OK && rep.type != VK_REPLY_ERROR,
          "CE-8: initial AUTH with 320-byte password");
    CHECK(valkey_rdma_engine_reconnect(eng) == VALKEY_RDMA_FFM_OK,
          "CE-8: reconnect must succeed with full 320-byte password");
    CHECK(valkey_rdma_cmd_ping(eng) == VALKEY_RDMA_FFM_OK, "CE-8: PING after long-password reconnect");

    /* Also test cluster with >1200-byte seed list and 320-byte password. */
    char seeds[2048];
    size_t pos = 0;
    for (int i = 0; i < 90; i++) {
        pos += (size_t)snprintf(seeds + pos, sizeof(seeds) - pos, "127.0.0.1:%d,", 1 + (i % 50));
    }
    snprintf(seeds + pos, sizeof(seeds) - pos, "127.0.0.1:%d", port);
    CHECK(strlen(seeds) > 1024, "seed list exceeds old 1024-byte limit");

    valkey_rdma_cluster_t *cl = valkey_rdma_cluster_connect_ex(
        seeds, 65536, 200, 2000, 0, 0, VALKEY_TRANSPORT_TCP, 0, "default", long_pw, err, sizeof(err));
    CHECK(cl != NULL, err);
    CHECK(valkey_rdma_cluster_set(cl, "clkey", 5, "clval", 5, 0, VK_SET_FLAG_NONE) == 1, "CE-8: cluster SET with long seeds+pw");
    valkey_rdma_cluster_close(cl);

    /* Clear auth on fake server for any subsequent tests. */
    const char *clr_auth[] = {"FAKE", "REQUIRE_AUTH"};
    fake_cmd(eng, 2, clr_auth);
    valkey_rdma_engine_close(eng);
    printf("  [PASS] test_ce8_arbitrary_length_credentials_and_seeds\n");
}

typedef struct unix_backlog_ctx {
    int lfd;
    volatile int ready;
} unix_backlog_ctx_t;

static void *unix_backlog_accept_thread(void *arg) {
    unix_backlog_ctx_t *ctx = (unix_backlog_ctx_t *)arg;
    ctx->ready = 1;
    /* Keep backlog full for 80ms so client connect() hits EAGAIN first. */
    struct timespec ts = {0, 80 * 1000 * 1000L};
    nanosleep(&ts, NULL);
    for (int i = 0; i < 32; i++) {
        int cfd = accept(ctx->lfd, NULL, NULL);
        if (cfd < 0) break;
        struct pollfd pfd = {.fd = cfd, .events = POLLIN, .revents = 0};
        if (poll(&pfd, 1, 200) > 0) {
            char buf[64];
            ssize_t n = recv(cfd, buf, sizeof(buf), 0);
            if (n > 0) {
                (void)send(cfd, "+PONG\r\n", 7, MSG_NOSIGNAL);
            }
        }
        close(cfd);
    }
    return NULL;
}

static void test_ce9_unix_backlog_retry(void) {
    char sock_path[96];
    snprintf(sock_path, sizeof(sock_path), "/tmp/zettuce_ce9_%d.sock", (int)getpid());
    unlink(sock_path);

    int lfd = socket(AF_UNIX, SOCK_STREAM, 0);
    CHECK(lfd >= 0, "AF_UNIX socket");
    struct sockaddr_un sun;
    memset(&sun, 0, sizeof(sun));
    sun.sun_family = AF_UNIX;
    snprintf(sun.sun_path, sizeof(sun.sun_path), "%s", sock_path);
    CHECK(bind(lfd, (struct sockaddr *)&sun, sizeof(sun)) == 0, "bind AF_UNIX");
    CHECK(listen(lfd, 1) == 0, "listen(1)");

    /* Saturate the AF_UNIX backlog so the next non-blocking connect() gets EAGAIN. */
    int fillers[16];
    int nfill = 0;
    for (int i = 0; i < 16; i++) {
        int s = socket(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK, 0);
        if (s < 0) break;
        if (connect(s, (struct sockaddr *)&sun, sizeof(sun)) == 0) {
            fillers[nfill++] = s;
        } else {
            close(s);
            break;
        }
    }

    unix_backlog_ctx_t ctx = {.lfd = lfd, .ready = 0};
    pthread_t th;
    CHECK(pthread_create(&th, NULL, unix_backlog_accept_thread, &ctx) == 0, "spawn accept thread");
    while (!ctx.ready) {
        struct timespec ts = {0, 1000000L};
        nanosleep(&ts, NULL);
    }

    char err[256] = {0};
    valkey_rdma_engine_t *eng = valkey_rdma_engine_connect_ex(
        sock_path, 0, NULL, 16384, 2000, 2000, 0, 0, VALKEY_TRANSPORT_UNIX, 0, err, sizeof(err));
    CHECK(eng != NULL, err);
    CHECK(valkey_rdma_cmd_ping(eng) == VALKEY_RDMA_FFM_OK,
          "CE-9: PING must succeed after retrying AF_UNIX connect on EAGAIN");
    valkey_rdma_engine_close(eng);

    for (int i = 0; i < nfill; i++) {
        close(fillers[i]);
    }
    shutdown(lfd, SHUT_RDWR);
    pthread_join(th, NULL);
    close(lfd);
    unlink(sock_path);
    printf("  [PASS] test_ce9_unix_backlog_retry (saturated %d fillers)\n", nfill);
}

static void test_ce10_tcp_src_addr_bind_error(int port) {
    char err[256] = {0};
    /* 203.0.113.1 (TEST-NET-3) is not assigned locally; bind() MUST fail and return NULL. */
    valkey_rdma_conn_t *conn = valkey_rdma_connect_ex(
        "127.0.0.1", port, "203.0.113.1", 16384, 1000, 0, VALKEY_TRANSPORT_TCP, 0, err, sizeof(err));
    CHECK(conn == NULL, "CE-10: invalid src_addr bind must fail instead of connecting unbound");
    CHECK(strstr(err, "bind") != NULL, "CE-10: error message should report bind failure");
    printf("  [PASS] test_ce10_tcp_src_addr_bind_error\n");
}

static void test_rt2_cluster_retry_policy(int port) {
    char err[256] = {0};
    char seed[64];
    snprintf(seed, sizeof(seed), "127.0.0.1:%d", port);

    /* Helper control connection to script faults & verify server-side state. */
    valkey_rdma_engine_t *ctl = valkey_rdma_engine_connect_ex(
        "127.0.0.1", port, NULL, 65536, 3000, 3000, 0, 0, VALKEY_TRANSPORT_TCP, 0, err, sizeof(err));
    CHECK(ctl != NULL, err);
    const char *reset_args[] = {"FAKE", "RESET"};
    fake_cmd(ctl, 2, reset_args);

    /* 1. SAFE_ONLY (default): INCR applied + drop MUST NOT retry (value == 1). */
    valkey_rdma_cluster_t *cl = valkey_rdma_cluster_connect_ex(
        seed, 65536, 2000, 2000, 0, 0, VALKEY_TRANSPORT_TCP, 0, NULL, NULL, err, sizeof(err));
    CHECK(cl != NULL, err);
    CHECK(valkey_rdma_cluster_set_retry_policy(cl, VK_RETRY_SAFE_ONLY) == VALKEY_RDMA_FFM_OK, "set SAFE_ONLY");

    const char *ad_incr[] = {"FAKE", "APPLY_AND_DROP", "INCRBY"};
    fake_cmd(ctl, 3, ad_incr);
    int64_t out_v = -1;
    CHECK(valkey_rdma_cluster_incrby(cl, "rt2:cnt", 7, 1, &out_v) < 0, "RT-2: INCR must fail on drop under SAFE_ONLY");
    const void *gp = NULL;
    uint32_t gl = 0;
    CHECK(valkey_rdma_cmd_get(ctl, "rt2:cnt", 7, &gp, &gl) == 1 && gl == 1 && memcmp(gp, "1", 1) == 0,
          "RT-2: INCR must have been applied EXACTLY ONCE under SAFE_ONLY");

    /* GET under SAFE_ONLY IS safe to retry after drop. */
    CHECK(valkey_rdma_cluster_set(cl, "rt2:k", 5, "v1", 2, 0, VK_SET_FLAG_NONE) == 1, "cluster SET");
    const char *ad_get[] = {"FAKE", "APPLY_AND_DROP", "GET"};
    fake_cmd(ctl, 3, ad_get);
    CHECK(valkey_rdma_cluster_get(cl, "rt2:k", 5, &gp, &gl) == 1 && gl == 2 && memcmp(gp, "v1", 2) == 0,
          "RT-2: GET retries cleanly under SAFE_ONLY");
    valkey_rdma_buffer_free((void *)gp);
    gp = NULL;

    /* 2. NONE: even GET does NOT retry on mid-flight drop, while TRYAGAIN still retries. */
    CHECK(valkey_rdma_cluster_set_retry_policy(cl, VK_RETRY_NONE) == VALKEY_RDMA_FFM_OK, "set NONE");
    fake_cmd(ctl, 3, ad_get);
    CHECK(valkey_rdma_cluster_get(cl, "rt2:k", 5, &gp, &gl) < 0, "RT-2: GET must NOT retry under NONE");
    const char *tryagain[] = {"FAKE", "REDIRECT", "TRYAGAIN slot migrating", "INCRBY", "1"};
    fake_cmd(ctl, 5, tryagain);
    CHECK(valkey_rdma_cluster_incrby(cl, "rt2:cnt", 7, 1, &out_v) == VALKEY_RDMA_FFM_OK && out_v == 2,
          "RT-2: TRYAGAIN stays retryable even under NONE");

    /* 3. Epoll partial reply + abrupt peer close must return EOF promptly, not spin until timeout. */
    setenv("ZETTUCE_TCP_NO_IOURING", "1", 1);
    valkey_rdma_engine_t *ep = valkey_rdma_engine_connect_ex(
        "127.0.0.1", port, NULL, 65536, 2000, 1500, 0, 0, VALKEY_TRANSPORT_TCP, 0, err, sizeof(err));
    CHECK(ep != NULL, err);
    const char *raw_close[] = {"FAKE", "RAW_REPLY", "$10\r\nabc", "PING", "CLOSE"};
    fake_cmd(ctl, 5, raw_close);
    int64_t t0 = test_now_ms();
    int32_t prc = valkey_rdma_cmd_ping(ep);
    int64_t elapsed = test_now_ms() - t0;
    CHECK(prc == VALKEY_RDMA_FFM_EOF, "epoll partial frame + close must return EOF");
    CHECK(elapsed < 500, "epoll partial frame + close must not spin until timeout");
    valkey_rdma_engine_close(ep);
    unsetenv("ZETTUCE_TCP_NO_IOURING");

    valkey_rdma_cluster_close(cl);
    valkey_rdma_engine_close(ctl);
    printf("  [PASS] test_rt2_cluster_retry_policy\n");
}

typedef struct cl1_worker_arg {
    valkey_rdma_cluster_t *cl;
    int tid;
    const char *key;
    const char *expected;
    size_t expected_len;
    int iters;
    int failed;
    char fail_msg[256];
} cl1_worker_arg_t;

static void *cl1_reader_thread(void *arg) {
    cl1_worker_arg_t *w = (cl1_worker_arg_t *)arg;
    for (int i = 0; i < w->iters; i++) {
        const void *p = NULL;
        uint32_t plen = 0;
        int32_t rc = valkey_rdma_cluster_get(w->cl, w->key, (uint32_t)strlen(w->key), &p, &plen);
        if (rc != 1 || plen != (uint32_t)w->expected_len || !p || memcmp(p, w->expected, w->expected_len) != 0) {
            snprintf(w->fail_msg, sizeof(w->fail_msg), "tid=%d iter=%d GET mismatch rc=%d plen=%u expected=%zu",
                     w->tid, i, rc, plen, w->expected_len);
            valkey_rdma_buffer_free((void *)p);
            w->failed = 1;
            return NULL;
        }
        valkey_rdma_buffer_free((void *)p);

        /* Also exercise nested array cloning & single-block reply_free under contention. */
        if ((i & 7) == 0) {
            const void *argv[4] = {"LRANGE", "cl1:list", "0", "-1"};
            uint32_t lens[4] = {6, 8, 1, 2};
            valkey_rdma_reply_t rep;
            rc = valkey_rdma_cluster_exec(w->cl, "cl1:list", 8, 4, argv, lens, &rep);
            if (rc != VALKEY_RDMA_FFM_OK || rep.type != VK_REPLY_ARRAY || rep.str_len != 3 || !rep.ptr) {
                snprintf(w->fail_msg, sizeof(w->fail_msg), "tid=%d iter=%d LRANGE failed rc=%d type=%d len=%u",
                         w->tid, i, rc, rep.type, rep.str_len);
                valkey_rdma_reply_free(&rep);
                w->failed = 1;
                return NULL;
            }
            const valkey_rdma_reply_t *elems = (const valkey_rdma_reply_t *)rep.ptr;
            if (elems[0].type != VK_REPLY_STRING || elems[0].str_len != 5 || memcmp(elems[0].ptr, "alpha", 5) != 0 ||
                elems[1].type != VK_REPLY_STRING || elems[1].str_len != 4 || memcmp(elems[1].ptr, "beta", 4) != 0 ||
                elems[2].type != VK_REPLY_STRING || elems[2].str_len != 5 || memcmp(elems[2].ptr, "gamma", 5) != 0) {
                snprintf(w->fail_msg, sizeof(w->fail_msg), "tid=%d iter=%d LRANGE element corruption", w->tid, i);
                valkey_rdma_reply_free(&rep);
                w->failed = 1;
                return NULL;
            }
            valkey_rdma_reply_free(&rep);
        }
    }
    return NULL;
}

static void test_cl1_cluster_thread_safety_stress(int port) {
    char err[256] = {0};
    char seed[64];
    snprintf(seed, sizeof(seed), "127.0.0.1:%d", port);

    valkey_rdma_engine_t *ctl = valkey_rdma_engine_connect_ex(
        "127.0.0.1", port, NULL, 65536, 3000, 3000, 0, 0, VALKEY_TRANSPORT_TCP, 0, err, sizeof(err));
    CHECK(ctl != NULL, err);
    const char *reset_args[] = {"FAKE", "RESET"};
    fake_cmd(ctl, 2, reset_args);

    valkey_rdma_cluster_t *cl = valkey_rdma_cluster_connect_ex(
        seed, 65536, 3000, 5000, 0, 0, VALKEY_TRANSPORT_TCP, 0, NULL, NULL, err, sizeof(err));
    CHECK(cl != NULL, err);

    const char *keys[8] = {"cl1:k0", "cl1:k1", "cl1:k2", "cl1:k3", "cl1:k4", "cl1:k5", "cl1:k6", "cl1:k7"};
    size_t sizes[8] = {3 * 1024, 900 * 1024, 3 * 1024, 900 * 1024, 3 * 1024, 900 * 1024, 3 * 1024, 900 * 1024};
    char *vals[8] = {0};

    for (int t = 0; t < 8; t++) {
        vals[t] = (char *)malloc(sizes[t]);
        CHECK(vals[t] != NULL, "oom");
        for (size_t i = 0; i < sizes[t]; i++) {
            vals[t][i] = (char)('A' + ((t * 7 + (int)i) % 26));
        }
        CHECK(valkey_rdma_cluster_set(cl, keys[t], (uint32_t)strlen(keys[t]), vals[t], (uint32_t)sizes[t], 0,
                                      VK_SET_FLAG_NONE) == 1,
              "CL-1: seed key");
    }

    const void *rp_argv[5] = {"LPUSH", "cl1:list", "gamma", "beta", "alpha"};
    uint32_t rp_lens[5] = {5, 8, 5, 4, 5};
    valkey_rdma_reply_t rrep;
    CHECK(valkey_rdma_cluster_exec(cl, "cl1:list", 8, 5, rp_argv, rp_lens, &rrep) == VALKEY_RDMA_FFM_OK &&
              rrep.type == VK_REPLY_INTEGER && rrep.integer == 3,
          "CL-1: seed list");
    valkey_rdma_reply_free(&rrep);

    pthread_t threads[8];
    cl1_worker_arg_t args[8];
    for (int t = 0; t < 8; t++) {
        memset(&args[t], 0, sizeof(args[t]));
        args[t].cl = cl;
        args[t].tid = t;
        args[t].key = keys[t];
        args[t].expected = vals[t];
        args[t].expected_len = sizes[t];
        args[t].iters = (sizes[t] > 100000) ? 25 : 80;
        CHECK(pthread_create(&threads[t], NULL, cl1_reader_thread, &args[t]) == 0, "pthread_create");
    }
    for (int t = 0; t < 8; t++) {
        pthread_join(threads[t], NULL);
        if (args[t].failed) {
            fprintf(stderr, "CL-1 worker failure: %s\n", args[t].fail_msg);
            CHECK(0, "CL-1 concurrent cluster thread safety failed");
        }
        free(vals[t]);
    }

    valkey_rdma_cluster_close(cl);
    valkey_rdma_engine_close(ctl);
    printf("  [PASS] test_cl1_cluster_thread_safety_stress (8 threads x 3KB/900KB + arrays)\n");
}

static int find_key_for_slot_range(int min_slot, int max_slot, int skip_slot, char *out, size_t out_cap) {
    for (int i = 0; i < 100000; i++) {
        snprintf(out, out_cap, "slotkey:%d", i);
        uint16_t s = valkey_rdma_key_slot(out, (uint32_t)strlen(out));
        if ((int)s >= min_slot && (int)s <= max_slot && (int)s != skip_slot) {
            return (int)s;
        }
    }
    return -1;
}

static int64_t fake_get_int_cmd(valkey_rdma_engine_t *ctl, int argc, const char **argv) {
    const void *ptrs[8];
    uint32_t lens[8];
    for (int i = 0; i < argc; i++) {
        ptrs[i] = argv[i];
        lens[i] = (uint32_t)strlen(argv[i]);
    }
    valkey_rdma_reply_t rep;
    CHECK(valkey_rdma_cmd_exec(ctl, argc, ptrs, lens, &rep) == VALKEY_RDMA_FFM_OK, "fake_get_int_cmd exec");
    CHECK(rep.type == VK_REPLY_INTEGER, "fake_get_int_cmd integer");
    return rep.integer;
}

static int reserve_unused_tcp_port(void) {
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    CHECK(fd >= 0, "socket");
    struct sockaddr_in sin;
    memset(&sin, 0, sizeof(sin));
    sin.sin_family = AF_INET;
    sin.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    sin.sin_port = 0;
    CHECK(bind(fd, (struct sockaddr *)&sin, sizeof(sin)) == 0, "bind");
    socklen_t slen = sizeof(sin);
    CHECK(getsockname(fd, (struct sockaddr *)&sin, &slen) == 0, "getsockname");
    int port = ntohs(sin.sin_port);
    close(fd);
    return port;
}

static void test_cl2_empty_and_null_hosts(void) {
    int port_a = 0, port_b = 0;
    pid_t srv_a = spawn_fake_resp_server(&port_a);
    pid_t srv_b = spawn_fake_resp_server(&port_b);

    char err[256] = {0};
    valkey_rdma_engine_t *ctl_a = valkey_rdma_engine_connect_ex(
        "127.0.0.1", port_a, NULL, 65536, 3000, 3000, 0, 0, VALKEY_TRANSPORT_TCP, 0, err, sizeof(err));
    valkey_rdma_engine_t *ctl_b = valkey_rdma_engine_connect_ex(
        "127.0.0.1", port_b, NULL, 65536, 3000, 3000, 0, 0, VALKEY_TRANSPORT_TCP, 0, err, sizeof(err));
    CHECK(ctl_a != NULL && ctl_b != NULL, "ctl connect");

    char pa_s[16], pb_s[16];
    snprintf(pa_s, sizeof(pa_s), "%d", port_a);
    snprintf(pb_s, sizeof(pb_s), "%d", port_b);

    /* CL-2a: Empty string host for 0..8191 and NULL bulk host for 8192..16383 in CLUSTER SLOTS. */
    const char *slots_cfg[] = {"FAKE", "SET_CLUSTER_SLOTS", "0", "8191", "", pa_s, "8192", "16383", "__NULL__", pb_s};
    fake_cmd(ctl_a, 10, slots_cfg);
    fake_cmd(ctl_b, 10, slots_cfg);

    char seed[64];
    snprintf(seed, sizeof(seed), "127.0.0.1:%d", port_a);
    valkey_rdma_cluster_t *cl = valkey_rdma_cluster_connect_ex(
        seed, 65536, 3000, 3000, 0, 0, VALKEY_TRANSPORT_TCP, 0, NULL, NULL, err, sizeof(err));
    CHECK(cl != NULL, err);
    CHECK(valkey_rdma_cluster_node_count(cl) == 2, "CL-2: both empty and null host nodes discovered");

    char ka[32], kb[32];
    int sa = find_key_for_slot_range(0, 8191, -1, ka, sizeof(ka));
    int sb = find_key_for_slot_range(8192, 16383, -1, kb, sizeof(kb));
    CHECK(sa >= 0 && sb >= 0, "find keys");

    CHECK(valkey_rdma_cluster_set(cl, ka, (uint32_t)strlen(ka), "va", 2, 0, VK_SET_FLAG_NONE) == 1, "CL-2: SET on empty-host node");
    CHECK(valkey_rdma_cluster_set(cl, kb, (uint32_t)strlen(kb), "vb", 2, 0, VK_SET_FLAG_NONE) == 1, "CL-2: SET on null-host node");

    const void *gp = NULL;
    uint32_t gl = 0;
    CHECK(valkey_rdma_cmd_get(ctl_a, ka, (uint32_t)strlen(ka), &gp, &gl) == 1 && gl == 2 && memcmp(gp, "va", 2) == 0,
          "CL-2: ka landed on Node A");
    CHECK(valkey_rdma_cmd_get(ctl_b, kb, (uint32_t)strlen(kb), &gp, &gl) == 1 && gl == 2 && memcmp(gp, "vb", 2) == 0,
          "CL-2: kb landed on Node B");

    /* CL-2b: Empty host in MOVED and ASK redirects ("MOVED <slot> :<portB>" / "ASK <slot> :<portB>"). */
    char moved_err[64];
    snprintf(moved_err, sizeof(moved_err), "MOVED %d :%d", sa, port_b);
    const char *redir_moved[] = {"FAKE", "REDIRECT", moved_err, "SET", "1"};
    fake_cmd(ctl_a, 5, redir_moved);
    CHECK(valkey_rdma_cluster_set(cl, ka, (uint32_t)strlen(ka), "moved-empty-host", 16, 0, VK_SET_FLAG_NONE) == 1,
          "CL-2: MOVED with empty host succeeded");
    CHECK(valkey_rdma_cmd_get(ctl_b, ka, (uint32_t)strlen(ka), &gp, &gl) == 1 && gl == 16 &&
              memcmp(gp, "moved-empty-host", 16) == 0,
          "CL-2: MOVED with empty host wrote to Node B");

    char ka2[32];
    int sa2 = find_key_for_slot_range(0, 8191, sa, ka2, sizeof(ka2));
    CHECK(sa2 >= 0, "find ka2");
    char ask_err[64];
    snprintf(ask_err, sizeof(ask_err), "ASK %d :%d", sa2, port_b);
    const char *redir_ask[] = {"FAKE", "REDIRECT", ask_err, "SET", "1"};
    fake_cmd(ctl_a, 5, redir_ask);
    CHECK(valkey_rdma_cluster_set(cl, ka2, (uint32_t)strlen(ka2), "ask-empty-host", 14, 0, VK_SET_FLAG_NONE) == 1,
          "CL-2: ASK with empty host succeeded");
    CHECK(valkey_rdma_cmd_get(ctl_b, ka2, (uint32_t)strlen(ka2), &gp, &gl) == 1 && gl == 14 &&
              memcmp(gp, "ask-empty-host", 14) == 0,
          "CL-2: ASK with empty host wrote to Node B");

    valkey_rdma_cluster_close(cl);
    valkey_rdma_engine_close(ctl_a);
    valkey_rdma_engine_close(ctl_b);
    kill(srv_a, SIGTERM);
    kill(srv_b, SIGTERM);
    waitpid(srv_a, NULL, 0);
    waitpid(srv_b, NULL, 0);
    printf("  [PASS] test_cl2_empty_and_null_hosts\n");
}

static void test_cl3_topology_refresh_pruning_and_ask_tryagain(void) {
    int port_a = 0, port_b = 0, port_c = 0;
    pid_t srv_a = spawn_fake_resp_server(&port_a);
    pid_t srv_b = spawn_fake_resp_server(&port_b);
    pid_t srv_c = spawn_fake_resp_server(&port_c);

    char err[256] = {0};
    valkey_rdma_engine_t *ctl_a = valkey_rdma_engine_connect_ex(
        "127.0.0.1", port_a, NULL, 65536, 3000, 3000, 0, 0, VALKEY_TRANSPORT_TCP, 0, err, sizeof(err));
    valkey_rdma_engine_t *ctl_b = valkey_rdma_engine_connect_ex(
        "127.0.0.1", port_b, NULL, 65536, 3000, 3000, 0, 0, VALKEY_TRANSPORT_TCP, 0, err, sizeof(err));
    valkey_rdma_engine_t *ctl_c = valkey_rdma_engine_connect_ex(
        "127.0.0.1", port_c, NULL, 65536, 3000, 3000, 0, 0, VALKEY_TRANSPORT_TCP, 0, err, sizeof(err));
    CHECK(ctl_a && ctl_b && ctl_c, "ctl connects");

    char pa_s[16], pb_s[16], pc_s[16];
    snprintf(pa_s, sizeof(pa_s), "%d", port_a);
    snprintf(pb_s, sizeof(pb_s), "%d", port_b);
    snprintf(pc_s, sizeof(pc_s), "%d", port_c);

    /* Initial topology: Node A owns 0..8191, Node B owns 8192..16383. */
    const char *slots_ab[] = {"FAKE", "SET_CLUSTER_SLOTS", "0", "8191", "127.0.0.1", pa_s, "8192", "16383", "127.0.0.1", pb_s};
    fake_cmd(ctl_a, 10, slots_ab);
    fake_cmd(ctl_b, 10, slots_ab);

    char seed[64];
    snprintf(seed, sizeof(seed), "127.0.0.1:%d", port_a);
    valkey_rdma_cluster_t *cl = valkey_rdma_cluster_connect_ex(
        seed, 65536, 3000, 3000, 0, 0, VALKEY_TRANSPORT_TCP, 0, NULL, NULL, err, sizeof(err));
    CHECK(cl != NULL, err);
    CHECK(valkey_rdma_cluster_node_count(cl) == 2, "CL-3: initial 2 nodes");

    char k1[32], k2[32], k3[32];
    int s1 = find_key_for_slot_range(0, 8191, -1, k1, sizeof(k1));
    int s2 = find_key_for_slot_range(0, 8191, s1, k2, sizeof(k2));
    int s3 = find_key_for_slot_range(8192, 16383, -1, k3, sizeof(k3));
    CHECK(s1 >= 0 && s2 >= 0 && s3 >= 0, "find keys");

    /* Seed k1 and k2 on Node B, then migrate all slots 0..16383 to Node B (Node A leaves). */
    CHECK(valkey_rdma_cmd_set(ctl_b, k1, (uint32_t)strlen(k1), "v1", 2, 0, VK_SET_FLAG_NONE) == 1, "seed k1 on B");
    CHECK(valkey_rdma_cmd_set(ctl_b, k2, (uint32_t)strlen(k2), "v2", 2, 0, VK_SET_FLAG_NONE) == 1, "seed k2 on B");
    const char *slots_b_only[] = {"FAKE", "SET_CLUSTER_SLOTS", "0", "16383", "127.0.0.1", pb_s};
    fake_cmd(ctl_a, 6, slots_b_only);
    fake_cmd(ctl_b, 6, slots_b_only);

    char moved_msg[64];
    snprintf(moved_msg, sizeof(moved_msg), "MOVED %d 127.0.0.1:%d", s1, port_b);
    const char *redir_m1[] = {"FAKE", "REDIRECT", moved_msg, "GET", "1"};
    fake_cmd(ctl_a, 5, redir_m1);
    const char *clr_log[] = {"FAKE", "CLEAR_LOG"};
    fake_cmd(ctl_a, 2, clr_log);

    /* CL-3a & CL-3b: MOVED on k1 refreshes ALL slots and prunes departed Node A. */
    const void *gp = NULL;
    uint32_t gl = 0;
    CHECK(valkey_rdma_cluster_get(cl, k1, (uint32_t)strlen(k1), &gp, &gl) == 1 && gl == 2 && memcmp(gp, "v1", 2) == 0,
          "CL-3: GET k1 followed MOVED to B");
    valkey_rdma_buffer_free((void *)gp);
    CHECK(valkey_rdma_cluster_node_count(cl) == 1, "CL-3: departed Node A pruned (node_count == 1)");

    /* k2 is in a DIFFERENT slot of 0..8191 -> must go directly to B with ZERO requests to A. */
    fake_cmd(ctl_a, 2, clr_log);
    CHECK(valkey_rdma_cluster_get(cl, k2, (uint32_t)strlen(k2), &gp, &gl) == 1 && gl == 2 && memcmp(gp, "v2", 2) == 0,
          "CL-3: GET k2 went straight to B after full slot refresh");
    valkey_rdma_buffer_free((void *)gp);
    const char *cnt_get[] = {"FAKE", "COUNT", "GET"};
    CHECK(fake_get_int_cmd(ctl_a, 3, cnt_get) == 0, "CL-3: Node A received zero GETs for k2");

    /* Now split topology: Node B owns 0..8191, Node C owns 8192..16383. */
    const char *slots_bc[] = {"FAKE", "SET_CLUSTER_SLOTS", "0", "8191", "127.0.0.1", pb_s, "8192", "16383", "127.0.0.1", pc_s};
    fake_cmd(ctl_b, 10, slots_bc);
    fake_cmd(ctl_c, 10, slots_bc);
    CHECK(valkey_rdma_cluster_refresh_slots(cl) == VALKEY_RDMA_FFM_OK, "refresh to B+C");
    CHECK(valkey_rdma_cluster_node_count(cl) == 2, "CL-3: topology is B+C (node_count == 2)");
    CHECK(valkey_rdma_cluster_set(cl, k3, (uint32_t)strlen(k3), "on-c", 4, 0, VK_SET_FLAG_NONE) == 1, "SET k3 on C");

    /* CL-3c: Temporary CLUSTER SLOTS error (LOADING) must NOT wipe slot_to_node to node 0. */
    const char *loading_err[] = {"FAKE", "CLUSTER_SLOTS_ERROR", "LOADING Valkey is loading the dataset in memory", "1"};
    fake_cmd(ctl_a, 4, loading_err);
    fake_cmd(ctl_b, 4, loading_err);
    fake_cmd(ctl_c, 4, loading_err);
    CHECK(valkey_rdma_cluster_refresh_slots(cl) != VALKEY_RDMA_FFM_OK, "CL-3: LOADING returns error");
    CHECK(valkey_rdma_cluster_node_count(cl) == 2, "CL-3: LOADING preserves node_count");
    /* k3 must still route to Node C (not wiped to node 0 = Node B). */
    CHECK(valkey_rdma_cluster_get(cl, k3, (uint32_t)strlen(k3), &gp, &gl) == 1 && gl == 4 && memcmp(gp, "on-c", 4) == 0,
          "CL-3: LOADING preserved slot table so k3 still routes to C");
    valkey_rdma_buffer_free((void *)gp);

    /* CL-3d: Unreachable MOVED target triggers slot refresh instead of failing immediately. */
    int dead_port = reserve_unused_tcp_port();
    char dead_moved[64];
    snprintf(dead_moved, sizeof(dead_moved), "MOVED %d 127.0.0.1:%d", s1, dead_port);
    const char *redir_dead[] = {"FAKE", "REDIRECT", dead_moved, "GET", "1"};
    fake_cmd(ctl_b, 5, redir_dead);
    /* Update CLUSTER SLOTS so s1 (0..8191) is now owned by live Node C, and seed k1 on C. */
    CHECK(valkey_rdma_cmd_set(ctl_c, k1, (uint32_t)strlen(k1), "from-c-after-dead-moved", 23, 0, VK_SET_FLAG_NONE) == 1,
          "seed k1 on C");
    const char *slots_c_all[] = {"FAKE", "SET_CLUSTER_SLOTS", "0", "16383", "127.0.0.1", pc_s};
    fake_cmd(ctl_b, 6, slots_c_all);
    fake_cmd(ctl_c, 6, slots_c_all);
    CHECK(valkey_rdma_cluster_get(cl, k1, (uint32_t)strlen(k1), &gp, &gl) == 1 && gl == 23 &&
              memcmp(gp, "from-c-after-dead-moved", 23) == 0,
          "CL-3: unreachable MOVED refreshed slots and recovered on C");
    valkey_rdma_buffer_free((void *)gp);

    /* CL-3e: ASK target replies TRYAGAIN -> client must re-send ASKING before retrying command. */
    const char *slots_b_all[] = {"FAKE", "SET_CLUSTER_SLOTS", "0", "16383", "127.0.0.1", pb_s};
    fake_cmd(ctl_c, 6, slots_b_all);
    fake_cmd(ctl_b, 6, slots_b_all);
    CHECK(valkey_rdma_cluster_refresh_slots(cl) == VALKEY_RDMA_FFM_OK, "refresh to B");

    const char *ask_cnt_cmd[] = {"FAKE", "ASKING_COUNT"};
    int64_t asking_before = fake_get_int_cmd(ctl_c, 2, ask_cnt_cmd);
    char ask_to_c[64];
    snprintf(ask_to_c, sizeof(ask_to_c), "ASK %d 127.0.0.1:%d", s1, port_c);
    const char *redir_ask_c[] = {"FAKE", "REDIRECT", ask_to_c, "GET", "1"};
    fake_cmd(ctl_b, 5, redir_ask_c);
    const char *tryagain_c[] = {"FAKE", "REDIRECT", "TRYAGAIN Multiple keys request during rehashing of slot", "GET", "1"};
    fake_cmd(ctl_c, 5, tryagain_c);

    CHECK(valkey_rdma_cluster_get(cl, k1, (uint32_t)strlen(k1), &gp, &gl) == 1 && gl == 23 &&
              memcmp(gp, "from-c-after-dead-moved", 23) == 0,
          "CL-3: ASK -> TRYAGAIN succeeded");
    valkey_rdma_buffer_free((void *)gp);
    int64_t asking_after = fake_get_int_cmd(ctl_c, 2, ask_cnt_cmd);
    CHECK(asking_after - asking_before >= 2, "CL-3: ASKING re-sent after TRYAGAIN on ASK target");

    valkey_rdma_cluster_close(cl);
    valkey_rdma_engine_close(ctl_a);
    valkey_rdma_engine_close(ctl_b);
    valkey_rdma_engine_close(ctl_c);
    kill(srv_a, SIGTERM);
    kill(srv_b, SIGTERM);
    kill(srv_c, SIGTERM);
    waitpid(srv_a, NULL, 0);
    waitpid(srv_b, NULL, 0);
    waitpid(srv_c, NULL, 0);

    /*
     * CL-3f (seed persistence across pruning): connect with seeds A,B while
     * CLUSTER SLOTS lists only A (so B is pruned from cl->nodes[]). Kill A,
     * promote B to own 0..16383, and verify the next command recovers via
     * persistent seed B.
     */
    int sp_a = 0, sp_b = 0;
    pid_t ss_a = spawn_fake_resp_server(&sp_a);
    pid_t ss_b = spawn_fake_resp_server(&sp_b);
    valkey_rdma_engine_t *sctl_a = valkey_rdma_engine_connect_ex(
        "127.0.0.1", sp_a, NULL, 65536, 3000, 3000, 0, 0, VALKEY_TRANSPORT_TCP, 0, err, sizeof(err));
    valkey_rdma_engine_t *sctl_b = valkey_rdma_engine_connect_ex(
        "127.0.0.1", sp_b, NULL, 65536, 3000, 3000, 0, 0, VALKEY_TRANSPORT_TCP, 0, err, sizeof(err));
    CHECK(sctl_a && sctl_b, "seed failover ctl connects");

    char spa_s[16], spb_s[16];
    snprintf(spa_s, sizeof(spa_s), "%d", sp_a);
    snprintf(spb_s, sizeof(spb_s), "%d", sp_b);
    const char *only_a[] = {"FAKE", "SET_CLUSTER_SLOTS", "0", "16383", "127.0.0.1", spa_s};
    const char *only_b[] = {"FAKE", "SET_CLUSTER_SLOTS", "0", "16383", "127.0.0.1", spb_s};
    fake_cmd(sctl_a, 6, only_a);
    fake_cmd(sctl_b, 6, only_b);
    CHECK(valkey_rdma_cmd_set(sctl_b, "seed:k", 6, "promoted-b", 10, 0, VK_SET_FLAG_NONE) == 1, "seed key on B");

    char seeds_ab[128];
    snprintf(seeds_ab, sizeof(seeds_ab), "127.0.0.1:%d,127.0.0.1:%d", sp_a, sp_b);
    valkey_rdma_cluster_t *scl = valkey_rdma_cluster_connect_ex(
        seeds_ab, 65536, 2000, 2000, 0, 0, VALKEY_TRANSPORT_TCP, 0, NULL, NULL, err, sizeof(err));
    CHECK(scl != NULL, err);
    CHECK(valkey_rdma_cluster_node_count(scl) == 1, "seed failover: initial CLUSTER SLOTS pruned B from nodes");

    /* Kill A completely and verify GET recovers via persistent seed B. */
    valkey_rdma_engine_close(sctl_a);
    kill(ss_a, SIGTERM);
    waitpid(ss_a, NULL, 0);

    const void *sgp = NULL;
    uint32_t sgl = 0;
    CHECK(valkey_rdma_cluster_get(scl, "seed:k", 6, &sgp, &sgl) == 1 && sgl == 10 &&
              memcmp(sgp, "promoted-b", 10) == 0,
          "CL-3f: failover to pruned seed B succeeded after A died");
    valkey_rdma_buffer_free((void *)sgp);
    CHECK(valkey_rdma_cluster_node_count(scl) == 1, "CL-3f: dead A pruned, only B remains");

    /* CL-1 nested array clone coverage (3-level nested CLUSTER SLOTS reply). */
    const void *cs_argv[2] = {"CLUSTER", "SLOTS"};
    uint32_t cs_lens[2] = {7, 5};
    valkey_rdma_reply_t nested;
    CHECK(valkey_rdma_cluster_exec(scl, "seed:k", 6, 2, cs_argv, cs_lens, &nested) == VALKEY_RDMA_FFM_OK,
          "CL-1: nested CLUSTER SLOTS exec");
    CHECK(nested.type == VK_REPLY_ARRAY && nested.str_len == 1 && nested.ptr != NULL, "CL-1: nested outer array");
    const valkey_rdma_reply_t *n_entry = (const valkey_rdma_reply_t *)((const valkey_rdma_reply_t *)nested.ptr)[0].ptr;
    CHECK(n_entry != NULL && n_entry[2].type == VK_REPLY_ARRAY && n_entry[2].str_len == 2 && n_entry[2].ptr != NULL,
          "CL-1: nested master array");
    const valkey_rdma_reply_t *n_master = (const valkey_rdma_reply_t *)n_entry[2].ptr;
    CHECK(n_master[0].type == VK_REPLY_STRING && n_master[0].str_len == 9 && memcmp(n_master[0].ptr, "127.0.0.1", 9) == 0 &&
              n_master[1].type == VK_REPLY_INTEGER && n_master[1].integer == sp_b,
          "CL-1: nested cloned host/port intact");
    valkey_rdma_reply_free(&nested);

    /* CL-3g: refresh_slots must skip engines inside MULTI and set a clear error without injecting CLUSTER SLOTS. */
    const void *m_argv[1] = {"MULTI"};
    uint32_t m_lens[1] = {5};
    valkey_rdma_reply_t txrep;
    CHECK(valkey_rdma_cluster_exec(scl, "tx:k", 4, 1, m_argv, m_lens, &txrep) == VALKEY_RDMA_FFM_OK, "cluster MULTI");
    valkey_rdma_reply_free(&txrep);
    const void *q_argv[3] = {"SET", "tx:k", "txval"};
    uint32_t q_lens[3] = {3, 4, 5};
    CHECK(valkey_rdma_cluster_exec(scl, "tx:k", 4, 3, q_argv, q_lens, &txrep) == VALKEY_RDMA_FFM_OK, "cluster queued SET");
    valkey_rdma_reply_free(&txrep);
    CHECK(valkey_rdma_cluster_refresh_slots(scl) != VALKEY_RDMA_FFM_OK, "CL-3g: refresh skips in-tx node");
    CHECK(strlen(valkey_rdma_cluster_last_error(scl)) > 0, "CL-3g: explicit error set when all nodes skipped");
    const void *e_argv[1] = {"EXEC"};
    uint32_t e_lens[1] = {4};
    CHECK(valkey_rdma_cluster_exec(scl, "tx:k", 4, 1, e_argv, e_lens, &txrep) == VALKEY_RDMA_FFM_OK &&
              txrep.type == VK_REPLY_ARRAY && txrep.str_len == 1,
          "CL-3g: EXEC has exactly 1 reply (CLUSTER SLOTS was NOT injected into MULTI)");
    valkey_rdma_reply_free(&txrep);

    /* CL-3h: 64-bit port validation + non-zero rdma_port_offset ignores out-of-range ports safely. */
    char spb_plus1[16];
    snprintf(spb_plus1, sizeof(spb_plus1), "%d", sp_b + 1);
    const char *bad_and_good_ports[] = {
        "FAKE", "SET_CLUSTER_SLOTS",
        "0", "8191", "127.0.0.1", "2147483647",
        "8192", "16383", "127.0.0.1", spb_plus1
    };
    fake_cmd(sctl_b, 10, bad_and_good_ports);
    char seed_b[64];
    snprintf(seed_b, sizeof(seed_b), "127.0.0.1:%d", sp_b);
    valkey_rdma_cluster_t *ocl = valkey_rdma_cluster_connect_ex(
        seed_b, 65536, 2000, 2000, 0, 0, VALKEY_TRANSPORT_TCP, -1, NULL, NULL, err, sizeof(err));
    CHECK(ocl != NULL, err);
    CHECK(valkey_rdma_cluster_node_count(ocl) == 1, "CL-3h: out-of-range port ignored, offset-mapped port accepted");
    CHECK(valkey_rdma_cluster_get(ocl, "seed:k", 6, &sgp, &sgl) == 1 && sgl == 10 &&
              memcmp(sgp, "promoted-b", 10) == 0,
          "CL-3h: rdma_port_offset=-1 routed cleanly to sp_b");
    valkey_rdma_buffer_free((void *)sgp);
    valkey_rdma_cluster_close(ocl);

    valkey_rdma_cluster_close(scl);
    valkey_rdma_engine_close(sctl_b);
    kill(ss_b, SIGTERM);
    waitpid(ss_b, NULL, 0);

    printf("  [PASS] test_cl3_topology_refresh_pruning_and_ask_tryagain\n");
}

static void *lc1_interrupt_eng_thread(void *arg) {
    valkey_rdma_engine_t *eng = (valkey_rdma_engine_t *)arg;
    struct timespec ts = {0, 60 * 1000 * 1000L};
    nanosleep(&ts, NULL);
    valkey_rdma_engine_interrupt(eng);
    return NULL;
}

static void *lc1_interrupt_cluster_thread(void *arg) {
    valkey_rdma_cluster_t *cl = (valkey_rdma_cluster_t *)arg;
    struct timespec ts = {0, 60 * 1000 * 1000L};
    nanosleep(&ts, NULL);
    valkey_rdma_cluster_interrupt(cl);
    return NULL;
}

static void test_lc1_interrupt_wakes_blocking_calls(int port) {
    char err[256] = {0};

    /* Test both io_uring (mode=0) and epoll fallback (mode=1) for pubsub_poll interrupt. */
    for (int mode = 0; mode < 2; mode++) {
        if (mode == 1) {
            setenv("ZETTUCE_TCP_NO_IOURING", "1", 1);
        } else {
            unsetenv("ZETTUCE_TCP_NO_IOURING");
        }
        valkey_rdma_engine_t *eng = valkey_rdma_engine_connect_ex(
            "127.0.0.1", port, NULL, 65536, 3000, 5000, 0, 0, VALKEY_TRANSPORT_TCP, 0, err, sizeof(err));
        CHECK(eng != NULL, err);
        CHECK(valkey_rdma_pubsub_subscribe(eng, "lc1:ch", 6) == VALKEY_RDMA_FFM_OK, "SUBSCRIBE lc1:ch");

        pthread_t th;
        CHECK(pthread_create(&th, NULL, lc1_interrupt_eng_thread, eng) == 0, "pthread_create");
        valkey_rdma_pubsub_msg_t msg;
        memset(&msg, 0, sizeof(msg));
        int64_t t0 = test_now_ms();
        int32_t rc = valkey_rdma_pubsub_poll(eng, 10000, &msg);
        int64_t elapsed = test_now_ms() - t0;
        pthread_join(th, NULL);

        CHECK(rc < 0, "LC-1: interrupted pubsub_poll must return error/EOF");
        CHECK(elapsed < 1000, "LC-1: interrupted pubsub_poll must wake promptly (<1000ms)");
        valkey_rdma_engine_close(eng);
    }
    unsetenv("ZETTUCE_TCP_NO_IOURING");

    /* Cluster interrupt wakes blocked delayed GET promptly. */
    valkey_rdma_engine_t *ctl = valkey_rdma_engine_connect_ex(
        "127.0.0.1", port, NULL, 65536, 3000, 3000, 0, 0, VALKEY_TRANSPORT_TCP, 0, err, sizeof(err));
    CHECK(ctl != NULL, err);
    const char *reset_args[] = {"FAKE", "RESET"};
    fake_cmd(ctl, 2, reset_args);

    char seed[64];
    snprintf(seed, sizeof(seed), "127.0.0.1:%d", port);
    valkey_rdma_cluster_t *cl = valkey_rdma_cluster_connect_ex(
        seed, 65536, 3000, 10000, 0, 0, VALKEY_TRANSPORT_TCP, 0, NULL, NULL, err, sizeof(err));
    CHECK(cl != NULL, err);
    const char *delay_get[] = {"FAKE", "DELAY_REPLY", "5000", "GET", "1"};
    fake_cmd(ctl, 5, delay_get);

    pthread_t cth;
    CHECK(pthread_create(&cth, NULL, lc1_interrupt_cluster_thread, cl) == 0, "pthread_create");
    const void *gp = NULL;
    uint32_t gl = 0;
    int64_t t0 = test_now_ms();
    int32_t crc = valkey_rdma_cluster_get(cl, "lc1:slow", 8, &gp, &gl);
    int64_t celapsed = test_now_ms() - t0;
    pthread_join(cth, NULL);

    CHECK(crc < 0, "LC-1: interrupted cluster_get must fail");
    CHECK(celapsed < 1000, "LC-1: interrupted cluster_get must wake promptly (<1000ms)");
    valkey_rdma_buffer_free((void *)gp);
    valkey_rdma_cluster_close(cl);
    valkey_rdma_engine_close(ctl);
    printf("  [PASS] test_lc1_interrupt_wakes_blocking_calls (io_uring + epoll + cluster)\n");
}

static void test_se4_se6_expiry_and_sentinel_auth(int port) {
    char err[256] = {0};
    valkey_rdma_engine_t *eng = valkey_rdma_engine_connect_ex(
        "127.0.0.1", port, NULL, 65536, 2000, 2000, 0, 0, VALKEY_TRANSPORT_TCP, 0, err, sizeof(err));
    CHECK(eng != NULL, err);

    /* SE-4: valkey_rdma_cmd_set must reject negative px_ms and never store the key. */
    CHECK(valkey_rdma_cmd_set(eng, "se4:neg", 7, "v", 1, -1, VK_SET_FLAG_NONE) < 0,
          "SE-4: cmd_set rejects negative px_ms");
    const void *gp = NULL;
    uint32_t gl = 0;
    CHECK(valkey_rdma_cmd_get(eng, "se4:neg", 7, &gp, &gl) == 0,
          "SE-4: key with negative px_ms was not stored");

    /* SE-4: valkey_rdma_cluster_set must reject negative px_ms. */
    char seed[64];
    snprintf(seed, sizeof(seed), "127.0.0.1:%d", port);
    valkey_rdma_cluster_t *cl = valkey_rdma_cluster_connect_ex(
        seed, 65536, 2000, 2000, 0, 0, VALKEY_TRANSPORT_TCP, 0, NULL, NULL, err, sizeof(err));
    CHECK(cl != NULL, err);
    CHECK(valkey_rdma_cluster_set(cl, "se4:cneg", 8, "v", 1, -5, VK_SET_FLAG_NONE) < 0,
          "SE-4: cluster_set rejects negative px_ms");
    CHECK(valkey_rdma_cluster_get(cl, "se4:cneg", 8, &gp, &gl) == 0,
          "SE-4: cluster key with negative px_ms was not stored");
    valkey_rdma_cluster_close(cl);

    /* SE-6: Sentinel auth with valkey_rdma_sentinel_get_master_ex on dedicated authenticated server. */
    int sent_port = 0;
    pid_t sent_srv = spawn_fake_resp_server(&sent_port);
    valkey_rdma_engine_t *sctl = valkey_rdma_engine_connect_ex(
        "127.0.0.1", sent_port, NULL, 65536, 2000, 2000, 0, 0, VALKEY_TRANSPORT_TCP, 0, err, sizeof(err));
    CHECK(sctl != NULL, err);
    char pstr[16];
    snprintf(pstr, sizeof(pstr), "%d", port);
    const char *set_master[] = {"FAKE", "SET_SENTINEL_MASTER", "mymaster", "127.0.0.1", pstr};
    fake_cmd(sctl, 5, set_master);
    const char *req_auth[] = {"FAKE", "REQUIRE_AUTH", "sentuser", "sentsecret"};
    fake_cmd(sctl, 4, req_auth);
    valkey_rdma_engine_close(sctl);

    char out_host[128] = {0};
    int32_t out_port = 0;
    CHECK(valkey_rdma_sentinel_get_master_ex(
              "127.0.0.1", sent_port, "mymaster", 2000, VALKEY_TRANSPORT_TCP,
              NULL, NULL, out_host, sizeof(out_host), &out_port, err, sizeof(err)) != VALKEY_RDMA_FFM_OK,
          "SE-6: unauthenticated sentinel lookup rejected");
    CHECK(valkey_rdma_sentinel_get_master_ex(
              "127.0.0.1", sent_port, "mymaster", 2000, VALKEY_TRANSPORT_TCP,
              "sentuser", "sentsecret", out_host, sizeof(out_host), &out_port, err, sizeof(err)) == VALKEY_RDMA_FFM_OK,
          "SE-6: authenticated sentinel lookup succeeded");
    CHECK(strcmp(out_host, "127.0.0.1") == 0 && out_port == port,
          "SE-6: sentinel resolved expected master host/port");

    kill(sent_srv, SIGTERM);
    waitpid(sent_srv, NULL, 0);
    valkey_rdma_engine_close(eng);
    printf("  [PASS] test_se4_se6_expiry_and_sentinel_auth\n");
}

static void cb1_push_counter_cb(const valkey_rdma_reply_t *push, void *ctx) {
    if (push && push->type == VK_REPLY_PUSH && ctx) {
        (*(int *)ctx)++;
    }
}

static void test_phase7_client_bugs_cb1_cb2_cb3(int port) {
    char err[256] = {0};

    /* CB-1 (RESP2): message arriving before subscribe ack is buffered and returned by pubsub_poll. */
    valkey_rdma_engine_t *sub = valkey_rdma_engine_connect_ex(
        "127.0.0.1", port, NULL, 65536, 2000, 2000, 0, 0, VALKEY_TRANSPORT_TCP, 0, err, sizeof(err));
    CHECK(sub != NULL, err);

    const char *arm_pre[] = {"FAKE", "PUBSUB_MSG_BEFORE_ACK", "cb1:ch", "pre-ack-payload"};
    fake_cmd(sub, 4, arm_pre);

    int32_t rc = valkey_rdma_pubsub_subscribe(sub, "cb1:ch", 6);
    CHECK(rc == VALKEY_RDMA_FFM_OK, "CB-1: subscribe succeeds when message precedes ack");

    valkey_rdma_pubsub_msg_t msg;
    memset(&msg, 0, sizeof(msg));
    rc = valkey_rdma_pubsub_poll(sub, 0, &msg);
    CHECK(rc == 1, "CB-1: pubsub_poll(0) returns buffered pre-ack message");
    CHECK(msg.kind == VK_PUBSUB_MESSAGE, "CB-1: kind == VK_PUBSUB_MESSAGE");
    CHECK(msg.channel_len == 6 && memcmp(msg.channel_ptr, "cb1:ch", 6) == 0, "CB-1: channel matches");
    CHECK(msg.payload_len == 15 && memcmp(msg.payload_ptr, "pre-ack-payload", 15) == 0, "CB-1: payload matches");

    /* CB-2: second pubsub_poll(0) returns 0 promptly without waiting io_timeout_ms (2000 ms). */
    struct timespec ts0, ts1;
    clock_gettime(CLOCK_MONOTONIC, &ts0);
    rc = valkey_rdma_pubsub_poll(sub, 0, &msg);
    clock_gettime(CLOCK_MONOTONIC, &ts1);
    int64_t dt = (int64_t)(ts1.tv_sec - ts0.tv_sec) * 1000LL + (ts1.tv_nsec - ts0.tv_nsec) / 1000000LL;
    CHECK(rc == 0, "CB-2: empty pubsub_poll(0) returns 0");
    CHECK(dt < 200, "CB-2: pubsub_poll(0) did not spin for io_timeout_ms");
    valkey_rdma_engine_close(sub);

    /* CB-1 (RESP3): push message arriving before PUBLISH integer reply is queued, not dropped. */
    valkey_rdma_engine_t *sub3 = valkey_rdma_engine_connect_ex(
        "127.0.0.1", port, NULL, 65536, 2000, 2000, 0, 0, VALKEY_TRANSPORT_TCP, 0, err, sizeof(err));
    CHECK(sub3 != NULL, err);
    const char *hello3[] = {"HELLO", "3"};
    fake_cmd(sub3, 2, hello3);
    CHECK(valkey_rdma_pubsub_subscribe(sub3, "cb1:r3", 6) == VALKEY_RDMA_FFM_OK, "CB-1 RESP3 subscribe");

    int64_t recvs = -1;
    CHECK(valkey_rdma_pubsub_publish(sub3, "cb1:r3", 6, "r3-push-data", 12, &recvs) == VALKEY_RDMA_FFM_OK,
          "CB-1 RESP3 publish succeeds while push arrives first");
    CHECK(recvs == 1, "CB-1 RESP3 publish returned 1 receiver");

    memset(&msg, 0, sizeof(msg));
    rc = valkey_rdma_pubsub_poll(sub3, 0, &msg);
    CHECK(rc == 1, "CB-1 RESP3: buffered push returned by pubsub_poll(0)");
    CHECK(msg.kind == VK_PUBSUB_MESSAGE, "CB-1 RESP3: kind == VK_PUBSUB_MESSAGE");
    CHECK(msg.channel_len == 6 && memcmp(msg.channel_ptr, "cb1:r3", 6) == 0, "CB-1 RESP3: channel matches");
    CHECK(msg.payload_len == 12 && memcmp(msg.payload_ptr, "r3-push-data", 12) == 0, "CB-1 RESP3: payload matches");
    valkey_rdma_engine_close(sub3);

    /* CB-1 (delayed ack timeout): pre-ack message arrives, then ack exceeds io_timeout_ms.
     * subscribe() must fail with TIMEOUT, set error text, and mark engine disconnected (no desync). */
    valkey_rdma_engine_t *sub_tmo = valkey_rdma_engine_connect_ex(
        "127.0.0.1", port, NULL, 65536, 2000, 150, 0, 0, VALKEY_TRANSPORT_TCP, 0, err, sizeof(err));
    CHECK(sub_tmo != NULL, err);
    const char *part1_msg = "*3\r\n$7\r\nmessage\r\n$5\r\ntmoch\r\n$3\r\npre\r\n";
    const char *part2_ack = "*3\r\n$9\r\nsubscribe\r\n$5\r\ntmoch\r\n:1\r\n";
    const char *arm_delay[] = {"FAKE", "PARTIAL_REPLY", part1_msg, "400", part2_ack, "SUBSCRIBE"};
    fake_cmd(sub_tmo, 6, arm_delay);
    rc = valkey_rdma_pubsub_subscribe(sub_tmo, "tmoch", 5);
    CHECK(rc == VALKEY_RDMA_FFM_TIMEOUT, "CB-1 delayed ack: subscribe returns TIMEOUT");
    CHECK(!valkey_rdma_engine_is_connected(sub_tmo), "CB-1 delayed ack: engine marked disconnected to prevent desync");
    CHECK(valkey_rdma_engine_last_error(sub_tmo)[0] != '\0', "CB-1 delayed ack: last_error populated");
    valkey_rdma_engine_close(sub_tmo);

    /* CB-1 (RESP3 non-pubsub push before ack): 2-element invalidate push invokes push_cb and subscribe succeeds. */
    valkey_rdma_engine_t *sub_inv = valkey_rdma_engine_connect_ex(
        "127.0.0.1", port, NULL, 65536, 2000, 2000, 0, 0, VALKEY_TRANSPORT_TCP, 0, err, sizeof(err));
    CHECK(sub_inv != NULL, err);
    int inv_pushes = 0;
    valkey_rdma_engine_set_push_cb(sub_inv, cb1_push_counter_cb, &inv_pushes);
    const char *inv_and_ack = ">2\r\n$10\r\ninvalidate\r\n*1\r\n$3\r\nfoo\r\n>3\r\n$9\r\nsubscribe\r\n$5\r\ninvch\r\n:1\r\n";
    const char *arm_inv[] = {"FAKE", "RAW_REPLY", inv_and_ack, "SUBSCRIBE"};
    fake_cmd(sub_inv, 4, arm_inv);
    CHECK(valkey_rdma_pubsub_subscribe(sub_inv, "invch", 5) == VALKEY_RDMA_FFM_OK,
          "CB-1 invalidate push before ack: subscribe succeeds");
    CHECK(inv_pushes == 1, "CB-1 invalidate push before ack: push_cb received invalidate frame");
    valkey_rdma_engine_close(sub_inv);

    /* CB-3: typed wrappers return VALKEY_RDMA_FFM_SERVER_ERR (-6) on WRONGTYPE, keeping connection healthy. */
    valkey_rdma_engine_t *eng = valkey_rdma_engine_connect_ex(
        "127.0.0.1", port, NULL, 65536, 2000, 2000, 0, 0, VALKEY_TRANSPORT_TCP, 0, err, sizeof(err));
    CHECK(eng != NULL, err);
    const char *lpush[] = {"LPUSH", "cb3:list", "elem1"};
    fake_cmd(eng, 3, lpush);

    const void *gp = NULL;
    uint32_t gl = 0;
    CHECK(valkey_rdma_cmd_get(eng, "cb3:list", 8, &gp, &gl) == VALKEY_RDMA_FFM_SERVER_ERR,
          "CB-3: cmd_get returns SERVER_ERR on WRONGTYPE");
    CHECK(strstr(valkey_rdma_engine_last_error(eng), "WRONGTYPE") != NULL,
          "CB-3: cmd_get last_error contains WRONGTYPE");

    int64_t iv = 0;
    CHECK(valkey_rdma_cmd_incrby(eng, "cb3:list", 8, 1, &iv) == VALKEY_RDMA_FFM_SERVER_ERR,
          "CB-3: cmd_incrby returns SERVER_ERR on WRONGTYPE");
    CHECK(valkey_rdma_cmd_hget(eng, "cb3:list", 8, "f", 1, &gp, &gl) == VALKEY_RDMA_FFM_SERVER_ERR,
          "CB-3: cmd_hget returns SERVER_ERR on WRONGTYPE");
    CHECK(valkey_rdma_cmd_hset(eng, "cb3:list", 8, "f", 1, "v", 1) == VALKEY_RDMA_FFM_SERVER_ERR,
          "CB-3: cmd_hset returns SERVER_ERR on WRONGTYPE");
    CHECK(valkey_rdma_cmd_ping(eng) == VALKEY_RDMA_FFM_OK,
          "CB-3: connection stays open and synchronized after SERVER_ERR");
    valkey_rdma_engine_close(eng);

    char seed[64];
    snprintf(seed, sizeof(seed), "127.0.0.1:%d", port);
    valkey_rdma_cluster_t *cl = valkey_rdma_cluster_connect_ex(
        seed, 65536, 2000, 2000, 0, 0, VALKEY_TRANSPORT_TCP, 0, NULL, NULL, err, sizeof(err));
    CHECK(cl != NULL, err);
    CHECK(valkey_rdma_cluster_get(cl, "cb3:list", 8, &gp, &gl) == VALKEY_RDMA_FFM_SERVER_ERR,
          "CB-3: cluster_get returns SERVER_ERR on WRONGTYPE");
    CHECK(valkey_rdma_cluster_incrby(cl, "cb3:list", 8, 1, &iv) == VALKEY_RDMA_FFM_SERVER_ERR,
          "CB-3: cluster_incrby returns SERVER_ERR on WRONGTYPE");
    valkey_rdma_cluster_close(cl);

    printf("  [PASS] test_phase7_client_bugs_cb1_cb2_cb3\n");
}

static void test_c_optimization_regressions(int port) {
    char err[256] = {0};

    /* 1. Direct TX MR fast paths: SET+px_ms, INCRBY (0, neg, pos), DEL, HSET, HGET */
    valkey_rdma_engine_t *eng = valkey_rdma_engine_connect_ex(
        "127.0.0.1", port, NULL, 4096, 2000, 2000, 0, 0, VALKEY_TRANSPORT_TCP, 0, err, sizeof(err));
    CHECK(eng != NULL, err);
    const char *reset_cmd[] = {"FAKE", "RESET"};
    fake_cmd(eng, 2, reset_cmd);

    CHECK(valkey_rdma_cmd_set(eng, "opt:px", 6, "v-px", 4, 60000, VK_SET_FLAG_NONE) == 1, "cmd_set px_ms");
    const void *gp = NULL;
    uint32_t gl = 0;
    CHECK(valkey_rdma_cmd_get(eng, "opt:px", 6, &gp, &gl) == 1 && gl == 4 && memcmp(gp, "v-px", 4) == 0,
          "cmd_get after px_ms");

    int64_t iv = 0;
    CHECK(valkey_rdma_cmd_incrby(eng, "opt:cnt", 7, 10, &iv) == VALKEY_RDMA_FFM_OK && iv == 10, "incrby +10");
    CHECK(valkey_rdma_cmd_incrby(eng, "opt:cnt", 7, -15, &iv) == VALKEY_RDMA_FFM_OK && iv == -5, "incrby -15");
    CHECK(valkey_rdma_cmd_incrby(eng, "opt:cnt", 7, 0, &iv) == VALKEY_RDMA_FFM_OK && iv == -5, "incrby 0");
    CHECK(valkey_rdma_cmd_del(eng, "opt:cnt", 7) == 1, "cmd_del existing");
    CHECK(valkey_rdma_cmd_del(eng, "opt:cnt", 7) == 0, "cmd_del missing");

    CHECK(valkey_rdma_cmd_hset(eng, "opt:h", 5, "f1", 2, "hv1", 3) == 1, "cmd_hset new");
    CHECK(valkey_rdma_cmd_hget(eng, "opt:h", 5, "f1", 2, &gp, &gl) == 1 && gl == 3 && memcmp(gp, "hv1", 3) == 0,
          "cmd_hget hit");
    CHECK(valkey_rdma_cmd_hget(eng, "opt:h", 5, "missing", 7, &gp, &gl) == 0, "cmd_hget miss");

    /* 2. Lazy batch RX across multiple recv_buf wraps (4 KiB rx_buf, 64 x 256B = 16 KiB replies) */
    char v256[256];
    for (int i = 0; i < 64; i++) {
        char k[32];
        int kn = snprintf(k, sizeof(k), "opt:wrap:%02d", i);
        memset(v256, 'A' + (i % 26), sizeof(v256));
        v256[0] = (char)('0' + (i / 10));
        v256[1] = (char)('0' + (i % 10));
        CHECK(valkey_rdma_cmd_set(eng, k, (uint32_t)kn, v256, sizeof(v256), 0, VK_SET_FLAG_NONE) == 1,
              "seed wrap key");
    }
    valkey_rdma_batch_reset(eng);
    for (int i = 0; i < 64; i++) {
        char k[32];
        int kn = snprintf(k, sizeof(k), "opt:wrap:%02d", i);
        CHECK(valkey_rdma_batch_add_get(eng, k, (uint32_t)kn) == VALKEY_RDMA_FFM_OK, "batch_add_get wrap");
    }
    valkey_rdma_reply_t wr[64];
    CHECK(valkey_rdma_batch_exec(eng, wr, 64) == 64, "lazy batch exec across rx_buf wrap");
    for (int i = 0; i < 64; i++) {
        CHECK(wr[i].type == VK_REPLY_STRING && wr[i].str_len == 256, "wrap reply type/len");
        const char *s = (const char *)wr[i].ptr;
        CHECK(s[0] == (char)('0' + (i / 10)) && s[1] == (char)('0' + (i % 10)) && s[255] == (char)('A' + (i % 26)),
              "wrap reply content preserved intact");
    }

    /* 3. Cluster batch > CLUSTER_BATCH_STACK_N (64) + >16 KiB slab growth + reset reuse */
    char pstr[16];
    snprintf(pstr, sizeof(pstr), "%d", port);
    const char *slot_cmd[] = {"FAKE", "SET_CLUSTER_SLOTS", "0", "16383", "127.0.0.1", pstr};
    fake_cmd(eng, 6, slot_cmd);

    char seed[64];
    snprintf(seed, sizeof(seed), "127.0.0.1:%d", port);
    valkey_rdma_cluster_t *cl = valkey_rdma_cluster_connect_ex(
        seed, 65536, 2000, 2000, 0, 0, VALKEY_TRANSPORT_TCP, 0, NULL, NULL, err, sizeof(err));
    CHECK(cl != NULL, err);
    valkey_rdma_cluster_batch_t *cb = valkey_rdma_cluster_batch_create(cl);
    CHECK(cb != NULL, "cluster_batch_create");

    for (int round = 0; round < 2; round++) {
        valkey_rdma_cluster_batch_reset(cb);
        for (int i = 0; i < 100; i++) {
            char k[32];
            int kn = snprintf(k, sizeof(k), "opt:wrap:%02d", i % 64);
            const void *argv[2] = {"GET", k};
            uint32_t lens[2] = {3, (uint32_t)kn};
            CHECK(valkey_rdma_cluster_batch_add(cb, k, (uint32_t)kn, 2, argv, lens) == VALKEY_RDMA_FFM_OK,
                  "cluster_batch_add 100");
        }
        valkey_rdma_reply_t creps[100];
        int32_t got = valkey_rdma_cluster_batch_exec(cb, creps, 100);
        CHECK(got == 100, "cluster_batch_exec 100 (>64 stack fallback)");
        for (int i = 0; i < 100; i++) {
            int idx = i % 64;
            CHECK(creps[i].type == VK_REPLY_STRING && creps[i].str_len == 256, "cb100 type/len");
            const char *s = (const char *)creps[i].ptr;
            CHECK(s[0] == (char)('0' + (idx / 10)) && s[1] == (char)('0' + (idx % 10)), "cb100 content");
        }
        valkey_rdma_cluster_batch_free_replies(creps, got);
    }

    valkey_rdma_cluster_batch_free(cb);
    valkey_rdma_cluster_close(cl);
    valkey_rdma_engine_close(eng);
    printf("  [PASS] test_c_optimization_regressions (TX MR fast paths, lazy batch RX wrap, cluster batch >64 + slab reset)\n");
}

typedef struct {
    valkey_rdma_cluster_t *cl;
    const char *key;
    int ok;
    int64_t elapsed_ms;
} pf4_slow_arg_t;

static void *pf4_slow_node_worker(void *arg) {
    pf4_slow_arg_t *a = (pf4_slow_arg_t *)arg;
    struct timespec t0, t1;
    clock_gettime(CLOCK_MONOTONIC, &t0);
    const void *vp = NULL;
    uint32_t vl = 0;
    int32_t rc = valkey_rdma_cluster_get(a->cl, a->key, (uint32_t)strlen(a->key), &vp, &vl);
    clock_gettime(CLOCK_MONOTONIC, &t1);
    a->elapsed_ms = (int64_t)(t1.tv_sec - t0.tv_sec) * 1000LL + (t1.tv_nsec - t0.tv_nsec) / 1000000LL;
    a->ok = (rc == 1 && vl == 5 && memcmp(vp, "val-A", 5) == 0);
    valkey_rdma_buffer_free((void *)vp);
    return NULL;
}

typedef struct {
    int lfd;
    atomic_int stop;
    int accepts;
} pf4_accept_drop_t;

static void *pf4_accept_drop_worker(void *arg) {
    pf4_accept_drop_t *ctx = (pf4_accept_drop_t *)arg;
    while (!atomic_load_explicit(&ctx->stop, memory_order_acquire)) {
        struct pollfd pfd = {.fd = ctx->lfd, .events = POLLIN};
        int prc = poll(&pfd, 1, 20);
        if (prc > 0 && (pfd.revents & POLLIN)) {
            int cfd = accept(ctx->lfd, NULL, NULL);
            if (cfd >= 0) {
                ctx->accepts++;
                close(cfd);
            }
        }
    }
    return NULL;
}

static void test_pf4_cluster_per_node_concurrency(void) {
    /*
     * PF-4 regression: a stalled command on Node A must NOT block concurrent
     * commands on Node B or cluster_node_count() (per-node io_lock).
     */
    int port_a = 0, port_b = 0;
    pid_t srv_a = spawn_fake_resp_server(&port_a);
    pid_t srv_b = spawn_fake_resp_server(&port_b);

    char err[256] = {0};
    valkey_rdma_engine_t *ctl_a = valkey_rdma_engine_connect_ex(
        "127.0.0.1", port_a, NULL, 65536, 2000, 2000, 0, 0, VALKEY_TRANSPORT_TCP, 0, err, sizeof(err));
    valkey_rdma_engine_t *ctl_b = valkey_rdma_engine_connect_ex(
        "127.0.0.1", port_b, NULL, 65536, 2000, 2000, 0, 0, VALKEY_TRANSPORT_TCP, 0, err, sizeof(err));
    CHECK(ctl_a != NULL && ctl_b != NULL, "PF-4 control connects");

    char pa_s[16], pb_s[16];
    snprintf(pa_s, sizeof(pa_s), "%d", port_a);
    snprintf(pb_s, sizeof(pb_s), "%d", port_b);
    const char *set_slots[] = {"FAKE", "SET_CLUSTER_SLOTS", "0", "8191", "127.0.0.1", pa_s, "8192", "16383", "127.0.0.1", pb_s};
    fake_cmd(ctl_a, 10, set_slots);
    fake_cmd(ctl_b, 10, set_slots);

    /* Pick one key in Node A's slot range [0..8191] and one in Node B's [8192..16383]. */
    char key_a[32] = {0}, key_b[32] = {0};
    for (int i = 0; i < 1000 && (!key_a[0] || !key_b[0]); i++) {
        char cand[32];
        int n = snprintf(cand, sizeof(cand), "pf4:k:%d", i);
        uint16_t slot = valkey_rdma_key_slot(cand, (uint32_t)n);
        if (!key_a[0] && slot < 8192) memcpy(key_a, cand, (size_t)n + 1U);
        if (!key_b[0] && slot >= 8192) memcpy(key_b, cand, (size_t)n + 1U);
    }
    CHECK(key_a[0] && key_b[0], "PF-4 found keys on both shards");

    char seed[64];
    snprintf(seed, sizeof(seed), "127.0.0.1:%d", port_a);
    valkey_rdma_cluster_t *cl = valkey_rdma_cluster_connect_ex(
        seed, 65536, 2000, 3000, 0, 0, VALKEY_TRANSPORT_TCP, 0, NULL, NULL, err, sizeof(err));
    CHECK(cl != NULL, err);
    CHECK(valkey_rdma_cluster_node_count(cl) == 2, "PF-4 discovered 2 nodes");

    CHECK(valkey_rdma_cluster_set(cl, key_a, (uint32_t)strlen(key_a), "val-A", 5, 0, VK_SET_FLAG_NONE) == 1, "PF-4 set A");
    CHECK(valkey_rdma_cluster_set(cl, key_b, (uint32_t)strlen(key_b), "val-B", 5, 0, VK_SET_FLAG_NONE) == 1, "PF-4 set B");

    /* Delay GET on Node A by 450 ms, then hit Node B concurrently from main thread. */
    const char *delay_a[] = {"FAKE", "DELAY_REPLY", "450", "GET", "1"};
    fake_cmd(ctl_a, 5, delay_a);

    pf4_slow_arg_t slow = {cl, key_a, 0, 0};
    pthread_t th;
    CHECK(pthread_create(&th, NULL, pf4_slow_node_worker, &slow) == 0, "PF-4 pthread_create");

    struct timespec sleep_ts = {0, 40 * 1000 * 1000L};
    nanosleep(&sleep_ts, NULL);

    struct timespec fb0, fb1;
    clock_gettime(CLOCK_MONOTONIC, &fb0);
    for (int i = 0; i < 5; i++) {
        const void *vp = NULL;
        uint32_t vl = 0;
        int32_t rc = valkey_rdma_cluster_get(cl, key_b, (uint32_t)strlen(key_b), &vp, &vl);
        CHECK(rc == 1 && vl == 5 && memcmp(vp, "val-B", 5) == 0, "PF-4 fast shard B succeeded");
        valkey_rdma_buffer_free((void *)vp);
    }
    CHECK(valkey_rdma_cluster_node_count(cl) == 2, "PF-4 node_count non-blocking");
    clock_gettime(CLOCK_MONOTONIC, &fb1);
    int64_t fast_ms = (int64_t)(fb1.tv_sec - fb0.tv_sec) * 1000LL + (fb1.tv_nsec - fb0.tv_nsec) / 1000000LL;

    pthread_join(th, NULL);
    CHECK(slow.ok, "PF-4 slow shard A completed accurately");
    CHECK(slow.elapsed_ms >= 350, "PF-4 slow shard A actually experienced delay");
    CHECK(fast_ms < 200, "PF-4 fast shard B was NOT blocked by stalled shard A");

    valkey_rdma_cluster_close(cl);

    /*
     * PF-4 MUST-FIX #1 regression: interrupting a cluster MUST still wake a
     * thread blocked in cmd_exec on a node that was pruned from cl->nodes[]
     * while that call was in flight (retired_head tracking).
     */
    {
        fake_cmd(ctl_a, 10, set_slots);
        fake_cmd(ctl_b, 10, set_slots);
        valkey_rdma_cluster_t *cl_ret = valkey_rdma_cluster_connect_ex(
            seed, 65536, 2000, 4000, 0, 0, VALKEY_TRANSPORT_TCP, 0, NULL, NULL, err, sizeof(err));
        CHECK(cl_ret != NULL, err);
        CHECK(valkey_rdma_cluster_node_count(cl_ret) == 2, "PF-4 retired test starts with 2 nodes");
        /* Ensure both Node A and Node B engines are live before stalling A. */
        const void *vp = NULL;
        uint32_t vl = 0;
        CHECK(valkey_rdma_cluster_get(cl_ret, key_a, (uint32_t)strlen(key_a), &vp, &vl) == 1, "prime A");
        valkey_rdma_buffer_free((void *)vp);
        CHECK(valkey_rdma_cluster_get(cl_ret, key_b, (uint32_t)strlen(key_b), &vp, &vl) == 1, "prime B");
        valkey_rdma_buffer_free((void *)vp);

        const char *long_delay_a[] = {"FAKE", "DELAY_REPLY", "3000", "GET", "1"};
        fake_cmd(ctl_a, 5, long_delay_a);

        pf4_slow_arg_t stalled = {cl_ret, key_a, 0, 0};
        pthread_t th_ret;
        CHECK(pthread_create(&th_ret, NULL, pf4_slow_node_worker, &stalled) == 0, "PF-4 retired pthread_create");
        struct timespec wait_ts = {0, 60 * 1000 * 1000L};
        nanosleep(&wait_ts, NULL);

        /* Prune Node A from topology via Node B (trylock skips stalled A!). */
        const char *only_b_slots[] = {"FAKE", "SET_CLUSTER_SLOTS", "0", "16383", "127.0.0.1", pb_s};
        fake_cmd(ctl_b, 6, only_b_slots);
        struct timespec r0, r1;
        clock_gettime(CLOCK_MONOTONIC, &r0);
        CHECK(valkey_rdma_cluster_refresh_slots(cl_ret) == VALKEY_RDMA_FFM_OK,
              "PF-4 refresh via idle Node B succeeds while Node A is stalled");
        clock_gettime(CLOCK_MONOTONIC, &r1);
        int64_t ref_ms = (int64_t)(r1.tv_sec - r0.tv_sec) * 1000LL + (r1.tv_nsec - r0.tv_nsec) / 1000000LL;
        CHECK(ref_ms < 300, "PF-4 refresh did not block on stalled Node A");
        CHECK(valkey_rdma_cluster_node_count(cl_ret) == 1, "PF-4 Node A pruned while in-flight");

        /* Interrupt cluster: MUST wake thread blocked on retired Node A immediately. */
        valkey_rdma_cluster_interrupt(cl_ret);
        pthread_join(th_ret, NULL);
        CHECK(!stalled.ok, "PF-4 interrupted retired-node GET failed with EOF");
        CHECK(stalled.elapsed_ms < 800, "PF-4 retired-node GET woke promptly on interrupt (<800ms)");
        valkey_rdma_cluster_close(cl_ret);
    }

    /*
     * PF-4 MUST-FIX #2 regression: concurrent GETs hitting connection drops on a
     * single-node cluster must not spuriously fail refresh when a sibling thread
     * reconnects between Pass 0 and Pass 1.
     */
    {
        const char *only_b_slots[] = {"FAKE", "SET_CLUSTER_SLOTS", "0", "16383", "127.0.0.1", pb_s};
        fake_cmd(ctl_b, 6, only_b_slots);
        char seed_b[64];
        snprintf(seed_b, sizeof(seed_b), "127.0.0.1:%d", port_b);
        valkey_rdma_cluster_t *cl_drop = valkey_rdma_cluster_connect_ex(
            seed_b, 65536, 2000, 2000, 0, 0, VALKEY_TRANSPORT_TCP, 0, NULL, NULL, err, sizeof(err));
        CHECK(cl_drop != NULL, err);
        CHECK(valkey_rdma_cluster_set(cl_drop, key_b, (uint32_t)strlen(key_b), "val-A", 5, 0, VK_SET_FLAG_NONE) == 1,
              "PF-4 drop test seed");
        const char *drop_gets[] = {"FAKE", "DROP_NEXT", "GET", "4"};
        fake_cmd(ctl_b, 4, drop_gets);

        pf4_slow_arg_t workers[4];
        pthread_t ths[4];
        for (int i = 0; i < 4; i++) {
            workers[i].cl = cl_drop;
            workers[i].key = key_b;
            workers[i].ok = 0;
            workers[i].elapsed_ms = 0;
            CHECK(pthread_create(&ths[i], NULL, pf4_slow_node_worker, &workers[i]) == 0, "PF-4 drop thread");
        }
        for (int i = 0; i < 4; i++) {
            pthread_join(ths[i], NULL);
            CHECK(workers[i].ok, "PF-4 concurrent drop-race GET must succeed without spurious refresh error");
        }

        /*
         * PF-4 stale-socket refresh regression: if the server closed a cached
         * idle connection (so Pass 0 sees connected==1 until CLUSTER SLOTS hits
         * EOF), Pass 1 must still reconnect that node instead of skipping it.
         */
        const char *drop_cluster_slots[] = {"FAKE", "DROP_NEXT", "CLUSTER", "1"};
        fake_cmd(ctl_b, 4, drop_cluster_slots);
        CHECK(valkey_rdma_cluster_refresh_slots(cl_drop) == VALKEY_RDMA_FFM_OK,
              "PF-4 refresh_slots must reconnect stale cached socket in Pass 1");
        valkey_rdma_cluster_close(cl_drop);
    }

    /*
     * PF-4 Pass 1a non-blocking trylock reconnect regression: when Node A is
     * stalled in flight and Node B's cached connection drops, refresh_slots
     * must trylock & reconnect idle Node B without waiting for stalled Node A.
     */
    {
        fake_cmd(ctl_a, 10, set_slots);
        fake_cmd(ctl_b, 10, set_slots);
        valkey_rdma_cluster_t *cl_p1a = valkey_rdma_cluster_connect_ex(
            seed, 65536, 2000, 3000, 0, 0, VALKEY_TRANSPORT_TCP, 0, NULL, NULL, err, sizeof(err));
        CHECK(cl_p1a != NULL, err);
        const void *vp = NULL;
        uint32_t vl = 0;
        CHECK(valkey_rdma_cluster_get(cl_p1a, key_a, (uint32_t)strlen(key_a), &vp, &vl) == 1, "p1a prime A");
        valkey_rdma_buffer_free((void *)vp);
        CHECK(valkey_rdma_cluster_get(cl_p1a, key_b, (uint32_t)strlen(key_b), &vp, &vl) == 1, "p1a prime B");
        valkey_rdma_buffer_free((void *)vp);

        const char *stall_a[] = {"FAKE", "DELAY_REPLY", "2000", "GET", "1"};
        fake_cmd(ctl_a, 5, stall_a);
        const char *drop_b[] = {"FAKE", "DROP_NEXT", "CLUSTER", "1"};
        fake_cmd(ctl_b, 4, drop_b);

        pf4_slow_arg_t stalled_a = {cl_p1a, key_a, 0, 0};
        pthread_t th_p1a;
        CHECK(pthread_create(&th_p1a, NULL, pf4_slow_node_worker, &stalled_a) == 0, "p1a pthread_create");
        struct timespec wait_ts = {0, 60 * 1000 * 1000L};
        nanosleep(&wait_ts, NULL);

        struct timespec p0, p1;
        clock_gettime(CLOCK_MONOTONIC, &p0);
        CHECK(valkey_rdma_cluster_refresh_slots(cl_p1a) == VALKEY_RDMA_FFM_OK,
              "PF-4 Pass 1a refresh must reconnect dropped idle Node B while Node A is stalled");
        clock_gettime(CLOCK_MONOTONIC, &p1);
        int64_t p1a_ms = (int64_t)(p1.tv_sec - p0.tv_sec) * 1000LL + (p1.tv_nsec - p0.tv_nsec) / 1000000LL;
        CHECK(p1a_ms < 400, "PF-4 Pass 1a refresh did not block on stalled Node A");

        valkey_rdma_cluster_interrupt(cl_p1a);
        pthread_join(th_p1a, NULL);
        valkey_rdma_cluster_close(cl_p1a);
    }

    /*
     * PF-4 Pass 1a unreachable-node regression: when a node fails inside
     * cluster_node_ensure_connected_locked() during Pass 1a (e.g. AUTH handshake
     * hits immediate EOF so connect returns NULL), Pass 1a must mark it tried so
     * Pass 1b does NOT connect to the same failing node a second time before
     * Pass 2 falls back to the healthy seed.
     */
    {
        int lfd = socket(AF_INET, SOCK_STREAM, 0);
        CHECK(lfd >= 0, "p1a dead-node listener socket");
        struct sockaddr_in sin;
        memset(&sin, 0, sizeof(sin));
        sin.sin_family = AF_INET;
        sin.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        sin.sin_port = 0;
        CHECK(bind(lfd, (struct sockaddr *)&sin, sizeof(sin)) == 0, "p1a listener bind");
        CHECK(listen(lfd, 8) == 0, "p1a listener listen");
        socklen_t slen = sizeof(sin);
        CHECK(getsockname(lfd, (struct sockaddr *)&sin, &slen) == 0, "p1a getsockname");
        int lport = (int)ntohs(sin.sin_port);

        pf4_accept_drop_t drop_ctx = {.lfd = lfd, .accepts = 0};
        atomic_init(&drop_ctx.stop, 0);
        pthread_t th_drop;
        CHECK(pthread_create(&th_drop, NULL, pf4_accept_drop_worker, &drop_ctx) == 0, "p1a drop listener thread");

        char lp_s[16];
        snprintf(lp_s, sizeof(lp_s), "%d", lport);
        const char *only_dead_slot[] = {"FAKE", "SET_CLUSTER_SLOTS", "0", "16383", "127.0.0.1", lp_s};
        fake_cmd(ctl_b, 6, only_dead_slot);
        char seed_b[64];
        snprintf(seed_b, sizeof(seed_b), "127.0.0.1:%d", port_b);
        /* Supply auth_pass so ensure_connected runs AUTH against lport and fails with NULL on EOF. */
        valkey_rdma_cluster_t *cl_dead = valkey_rdma_cluster_connect_ex(
            seed_b, 65536, 1000, 1000, 0, 0, VALKEY_TRANSPORT_TCP, 0, NULL, "p1a-auth", err, sizeof(err));
        CHECK(cl_dead != NULL, err);
        CHECK(valkey_rdma_cluster_node_count(cl_dead) == 1, "p1a dead-node cluster has 1 failing node");

        /* Now point seed port_b back to itself so Pass 2 succeeds after Pass 1a fails once on lport. */
        const char *only_b_slots[] = {"FAKE", "SET_CLUSTER_SLOTS", "0", "16383", "127.0.0.1", pb_s};
        fake_cmd(ctl_b, 6, only_b_slots);

        CHECK(valkey_rdma_cluster_refresh_slots(cl_dead) == VALKEY_RDMA_FFM_OK,
              "PF-4 Pass 1a refresh must recover via Pass 2 seed after failing node");
        CHECK(valkey_rdma_cluster_node_count(cl_dead) == 1, "PF-4 dead node pruned after refresh");

        atomic_store_explicit(&drop_ctx.stop, 1, memory_order_release);
        pthread_join(th_drop, NULL);
        close(lfd);
        CHECK(drop_ctx.accepts == 1,
              "PF-4 Pass 1a failing node must be attempted ONCE (not retried in Pass 1b)");
        valkey_rdma_cluster_close(cl_dead);
    }

    valkey_rdma_engine_close(ctl_a);
    valkey_rdma_engine_close(ctl_b);
    kill(srv_a, SIGTERM);
    kill(srv_b, SIGTERM);
    waitpid(srv_a, NULL, 0);
    waitpid(srv_b, NULL, 0);
    printf("  [PASS] test_pf4_cluster_per_node_concurrency (shardA=%lldms, 5x shardB=%lldms, retired-interrupt & drop-race OK)\n",
           (long long)slow.elapsed_ms, (long long)fast_ms);
}

typedef struct {
    const char *user;
    const char *pass;
    int fail;
    _Atomic int calls;
} test_cred_ctx_t;

static int32_t test_cred_cb(void *ctx,
                            char *user_buf,
                            uint32_t user_cap,
                            uint32_t *user_len,
                            char *pass_buf,
                            uint32_t pass_cap,
                            uint32_t *pass_len) {
    test_cred_ctx_t *c = (test_cred_ctx_t *)ctx;
    atomic_fetch_add(&c->calls, 1);
    if (c->fail) return -1;
    if (c->user && c->user[0]) {
        size_t ulen = strlen(c->user);
        if (ulen >= user_cap) return -1;
        memcpy(user_buf, c->user, ulen);
        user_buf[ulen] = '\0';
        *user_len = (uint32_t)ulen;
    } else {
        *user_len = 0;
    }
    if (c->pass && c->pass[0]) {
        size_t plen = strlen(c->pass);
        if (plen >= pass_cap) return -1;
        memcpy(pass_buf, c->pass, plen);
        pass_buf[plen] = '\0';
        *pass_len = (uint32_t)plen;
    } else {
        *pass_len = 0;
    }
    return 0;
}

typedef struct {
    valkey_rdma_engine_t *eng;
    int delay_ms;
} tls_int_ctx_t;

static void *tls_interrupt_worker(void *arg) {
    tls_int_ctx_t *c = (tls_int_ctx_t *)arg;
    struct timespec ts = {c->delay_ms / 1000, (long)(c->delay_ms % 1000) * 1000000L};
    nanosleep(&ts, NULL);
    valkey_rdma_engine_interrupt(c->eng);
    return NULL;
}

static void test_tls_mtls_and_credential_rotation(void) {
    CHECK(valkey_rdma_tls_is_available() == 1, "OpenSSL runtime must be available for TLS tests");

    char cert_dir[] = "/tmp/zettuce_c_tls_XXXXXX";
    CHECK(mkdtemp(cert_dir) != NULL, "mkdtemp for TLS certs");

    /* Generate ephemeral CA, server cert (IP:127.0.0.1, DNS:localhost), client cert, and other CA. */
    pid_t gen_pid = fork();
    CHECK(gen_pid >= 0, "fork gen_test_certs");
    if (gen_pid == 0) {
        const char *gen = access("../tests/gen_test_certs.py", R_OK) == 0
                              ? "../tests/gen_test_certs.py"
                              : "./tests/gen_test_certs.py";
        execlp("python3", "python3", gen, cert_dir, (char *)NULL);
        _exit(127);
    }
    int wstatus = 0;
    CHECK(waitpid(gen_pid, &wstatus, 0) == gen_pid && WIFEXITED(wstatus) && WEXITSTATUS(wstatus) == 0,
          "gen_test_certs.py failed");

    char ca_crt[256], other_ca[256], srv_crt[256], srv_key[256], cli_crt[256], cli_key[256];
    snprintf(ca_crt, sizeof(ca_crt), "%s/ca.crt", cert_dir);
    snprintf(other_ca, sizeof(other_ca), "%s/other_ca.crt", cert_dir);
    snprintf(srv_crt, sizeof(srv_crt), "%s/server.crt", cert_dir);
    snprintf(srv_key, sizeof(srv_key), "%s/server.key", cert_dir);
    snprintf(cli_crt, sizeof(cli_crt), "%s/client.crt", cert_dir);
    snprintf(cli_key, sizeof(cli_key), "%s/client.key", cert_dir);

    int tls_port = 0, mtls_port = 0;
    pid_t tls_srv = spawn_fake_resp_server_tls(&tls_port, srv_crt, srv_key, NULL, NULL);
    pid_t mtls_srv = spawn_fake_resp_server_tls(&mtls_port, srv_crt, srv_key, ca_crt, "rotuser:secret-v1");

    char err[256] = {0};
    valkey_rdma_tls_config_t cfg;
    memset(&cfg, 0, sizeof(cfg));
    cfg.enabled = 1;
    cfg.verify_mode = VK_TLS_VERIFY_FULL;
    cfg.min_version = VK_TLS_VERSION_1_2;
    cfg.ca_cert_file = ca_crt;

    /* 1. TLS must refuse cleartext downgrade on RDMA or UNIX transports */
    valkey_rdma_engine_t *bad_rdma = valkey_rdma_engine_connect_tls(
        "127.0.0.1", tls_port, NULL, 65536, 2000, 2000, 0, 0, VALKEY_TRANSPORT_RDMA, tls_port, &cfg, err, sizeof(err));
    CHECK(bad_rdma == NULL, "TLS must be rejected on VALKEY_TRANSPORT_RDMA");
    valkey_rdma_engine_t *bad_unix = valkey_rdma_engine_connect_tls(
        "127.0.0.1", tls_port, NULL, 65536, 2000, 2000, 0, 0, VALKEY_TRANSPORT_UNIX, tls_port, &cfg, err, sizeof(err));
    CHECK(bad_unix == NULL, "TLS must be rejected on VALKEY_TRANSPORT_UNIX");

    /* 2. Full verification against IP SAN (127.0.0.1) + AUTO routing to TLS-TCP on tcp_fallback_port != port */
    int non_tls_port = reserve_unused_tcp_port();
    valkey_rdma_engine_t *eng = valkey_rdma_engine_connect_tls(
        "127.0.0.1", non_tls_port, NULL, 65536, 3000, 3000, 0, 0, VALKEY_TRANSPORT_AUTO, tls_port, &cfg, err, sizeof(err));
    CHECK(eng != NULL, err);
    CHECK(valkey_rdma_engine_is_tls(eng) == 1, "engine must report is_tls == 1");
    CHECK(valkey_rdma_cmd_set(eng, "tls:k1", 6, "hello-tls", 9, 0, VK_SET_FLAG_NONE) == 1, "TLS SET");
    CHECK(valkey_rdma_engine_reconnect(eng) == VALKEY_RDMA_FFM_OK, "AUTO+TLS reconnect must reuse tcp_fallback_port");
    const void *gp = NULL;
    uint32_t gl = 0;
    CHECK(valkey_rdma_cmd_get(eng, "tls:k1", 6, &gp, &gl) == 1 && gl == 9 && memcmp(gp, "hello-tls", 9) == 0,
          "TLS GET after AUTO reconnect");

    /* Large payload (>128KB) & pipelined batch over non-blocking TLS */
    char *big = (char *)malloc(160000);
    CHECK(big != NULL, "malloc big");
    for (int i = 0; i < 160000; i++) big[i] = (char)('A' + (i % 26));
    CHECK(valkey_rdma_cmd_set(eng, "tls:big", 7, big, 160000, 0, VK_SET_FLAG_NONE) == 1, "TLS SET 160KB");
    CHECK(valkey_rdma_cmd_get(eng, "tls:big", 7, &gp, &gl) == 1 && gl == 160000 && memcmp(gp, big, 160000) == 0,
          "TLS GET 160KB byte-exact");
    free(big);

    /* Batch pipeline of 100 commands over TLS */
    valkey_rdma_batch_reset(eng);
    for (int i = 0; i < 100; i++) {
        char k[32], v[32];
        int kn = snprintf(k, sizeof(k), "tls:b:%d", i);
        int vn = snprintf(v, sizeof(v), "val-%d", i);
        const void *bargv[3] = {"SET", k, v};
        uint32_t blens[3] = {3, (uint32_t)kn, (uint32_t)vn};
        CHECK(valkey_rdma_batch_add(eng, 3, bargv, blens) == VALKEY_RDMA_FFM_OK, "batch add");
    }
    valkey_rdma_reply_t breps[100];
    CHECK(valkey_rdma_batch_exec(eng, breps, 100) == 100, "TLS batch exec 100 SETs");

    /* Interrupt wakes blocked TLS read promptly */
    const char *delay_cmd[] = {"FAKE", "DELAY_REPLY", "2000", "GET", "1"};
    fake_cmd(eng, 5, delay_cmd);
    tls_int_ctx_t ictx = {.eng = eng, .delay_ms = 60};
    pthread_t ith;
    CHECK(pthread_create(&ith, NULL, tls_interrupt_worker, &ictx) == 0, "pthread_create tls_interrupt");
    int64_t t0 = test_now_ms();
    int32_t irc = valkey_rdma_cmd_get(eng, "tls:k1", 6, &gp, &gl);
    int64_t elapsed = test_now_ms() - t0;
    pthread_join(ith, NULL);
    CHECK(irc < 0 && elapsed < 800, "interrupt() must wake stalled TLS read promptly");
    valkey_rdma_engine_close(eng);

    /* 3. DNS SNI ("localhost") with TLS 1.3 minimum */
    valkey_rdma_tls_config_t cfg_sni = cfg;
    cfg_sni.sni_host = "localhost";
    cfg_sni.min_version = VK_TLS_VERSION_1_3;
    eng = valkey_rdma_engine_connect_tls(
        "127.0.0.1", tls_port, NULL, 65536, 3000, 3000, 0, 0, VALKEY_TRANSPORT_TCP, tls_port, &cfg_sni, err, sizeof(err));
    CHECK(eng != NULL, err);
    CHECK(valkey_rdma_cmd_get(eng, "tls:k1", 6, &gp, &gl) == 1 && gl == 9, "TLS 1.3 + SNI GET");
    valkey_rdma_engine_close(eng);

    /* 4. Wrong SNI must fail VERIFY_FULL, succeed VERIFY_CA */
    valkey_rdma_tls_config_t cfg_wrong_sni = cfg;
    cfg_wrong_sni.sni_host = "wrong.example.com";
    CHECK(valkey_rdma_engine_connect_tls(
              "127.0.0.1", tls_port, NULL, 65536, 2000, 2000, 0, 0, VALKEY_TRANSPORT_TCP, tls_port, &cfg_wrong_sni, err, sizeof(err)) == NULL,
          "wrong SNI must fail VK_TLS_VERIFY_FULL");
    cfg_wrong_sni.verify_mode = VK_TLS_VERIFY_CA;
    eng = valkey_rdma_engine_connect_tls(
        "127.0.0.1", tls_port, NULL, 65536, 2000, 2000, 0, 0, VALKEY_TRANSPORT_TCP, tls_port, &cfg_wrong_sni, err, sizeof(err));
    CHECK(eng != NULL, "wrong SNI should pass VK_TLS_VERIFY_CA");
    valkey_rdma_engine_close(eng);

    /* 5. Untrusted CA must fail VERIFY_FULL, succeed VERIFY_NONE */
    valkey_rdma_tls_config_t cfg_bad_ca = cfg;
    cfg_bad_ca.ca_cert_file = other_ca;
    CHECK(valkey_rdma_engine_connect_tls(
              "127.0.0.1", tls_port, NULL, 65536, 2000, 2000, 0, 0, VALKEY_TRANSPORT_TCP, tls_port, &cfg_bad_ca, err, sizeof(err)) == NULL,
          "untrusted CA must fail VK_TLS_VERIFY_FULL");
    cfg_bad_ca.verify_mode = VK_TLS_VERIFY_NONE;
    eng = valkey_rdma_engine_connect_tls(
        "127.0.0.1", tls_port, NULL, 65536, 2000, 2000, 0, 0, VALKEY_TRANSPORT_TCP, tls_port, &cfg_bad_ca, err, sizeof(err));
    CHECK(eng != NULL, "untrusted CA should pass VK_TLS_VERIFY_NONE");
    valkey_rdma_engine_close(eng);

    /* 6. mTLS: missing client cert must fail; valid client cert + dynamic credential rotation must succeed */
    valkey_rdma_engine_t *no_cert = valkey_rdma_engine_connect_tls(
        "127.0.0.1", mtls_port, NULL, 65536, 2000, 1000, 0, 0, VALKEY_TRANSPORT_TCP, mtls_port, &cfg, err, sizeof(err));
    if (no_cert != NULL) {
        /* With TLS 1.3 post-handshake client cert alert, failure may surface on the first read. */
        valkey_rdma_reply_t rep;
        const void *pargv[1] = {"PING"};
        uint32_t plens[1] = {4};
        CHECK(valkey_rdma_cmd_exec(no_cert, 1, pargv, plens, &rep) != VALKEY_RDMA_FFM_OK,
              "mTLS without client cert must fail on handshake or first read");
        valkey_rdma_engine_close(no_cert);
    }

    valkey_rdma_tls_config_t cfg_mtls = cfg;
    cfg_mtls.client_cert_file = cli_crt;
    cfg_mtls.client_key_file = cli_key;
    eng = valkey_rdma_engine_connect_tls(
        "127.0.0.1", mtls_port, NULL, 65536, 3000, 3000, 0, 0, VALKEY_TRANSPORT_TCP, mtls_port, &cfg_mtls, err, sizeof(err));
    CHECK(eng != NULL, err);

    test_cred_ctx_t cctx = {.user = "rotuser", .pass = "secret-v1", .fail = 0};
    atomic_init(&cctx.calls, 0);
    CHECK(valkey_rdma_engine_set_cred_cb(eng, test_cred_cb, &cctx) == VALKEY_RDMA_FFM_OK, "set_cred_cb");
    CHECK(valkey_rdma_engine_replay_session(eng) == VALKEY_RDMA_FFM_OK, "initial dynamic AUTH replay");
    CHECK(atomic_load(&cctx.calls) == 1, "cred_cb called once on initial replay");
    CHECK(valkey_rdma_cmd_set(eng, "rot:k", 5, "v1", 2, 0, VK_SET_FLAG_NONE) == 1, "SET after v1 AUTH");

    /* Rotate server credential to secret-v2 and reconnect: cred_cb must supply secret-v2! */
    const char *rot_cmd[] = {"FAKE", "REQUIRE_AUTH", "rotuser", "secret-v2"};
    fake_cmd(eng, 4, rot_cmd);
    cctx.pass = "secret-v2";
    CHECK(valkey_rdma_engine_reconnect(eng) == VALKEY_RDMA_FFM_OK, "reconnect with rotated cred_cb");
    CHECK(atomic_load(&cctx.calls) == 2, "cred_cb invoked again on reconnect");
    CHECK(valkey_rdma_cmd_get(eng, "rot:k", 5, &gp, &gl) == 1 && gl == 2 && memcmp(gp, "v1", 2) == 0,
          "GET after mTLS reconnect + rotated credential");

    /* Failing cred_cb must fail reconnect cleanly */
    cctx.fail = 1;
    CHECK(valkey_rdma_engine_reconnect(eng) != VALKEY_RDMA_FFM_OK, "failing cred_cb must fail reconnect");
    cctx.fail = 0;

    /* 7. TLS + dynamic cred_cb on Cluster and Sentinel */
    char mp_s[16];
    snprintf(mp_s, sizeof(mp_s), "%d", mtls_port);
    CHECK(valkey_rdma_engine_reconnect(eng) == VALKEY_RDMA_FFM_OK, "restore ctl eng");
    const char *slots_mtls[] = {"FAKE", "SET_CLUSTER_SLOTS", "0", "16383", "127.0.0.1", mp_s};
    fake_cmd(eng, 6, slots_mtls);
    const char *sent_mtls[] = {"FAKE", "SET_SENTINEL_MASTER", "tls-master", "127.0.0.1", mp_s};
    fake_cmd(eng, 5, sent_mtls);

    char seed[64];
    snprintf(seed, sizeof(seed), "127.0.0.1:%d", mtls_port);
    valkey_rdma_cluster_t *cl = valkey_rdma_cluster_connect_tls(
        seed, 65536, 3000, 3000, 0, 0, VALKEY_TRANSPORT_TCP, 0, NULL, NULL, &cfg_mtls, test_cred_cb, &cctx, err, sizeof(err));
    CHECK(cl != NULL, err);
    CHECK(valkey_rdma_cluster_set(cl, "cl:tls", 6, "ok-cl-tls", 9, 0, VK_SET_FLAG_NONE) == 1, "TLS Cluster SET");
    CHECK(valkey_rdma_cluster_get(cl, "cl:tls", 6, &gp, &gl) == 1 && gl == 9 && memcmp(gp, "ok-cl-tls", 9) == 0,
          "TLS Cluster GET");
    valkey_rdma_buffer_free((void *)gp);
    valkey_rdma_cluster_close(cl);

    char mhost[128] = {0};
    int32_t mport = 0;
    CHECK(valkey_rdma_sentinel_get_master_tls(
              "127.0.0.1", mtls_port, "tls-master", 3000, VALKEY_TRANSPORT_TCP, NULL, NULL,
              &cfg_mtls, test_cred_cb, &cctx, mhost, sizeof(mhost), &mport, err, sizeof(err)) == VALKEY_RDMA_FFM_OK,
          err);
    CHECK(strcmp(mhost, "127.0.0.1") == 0 && mport == mtls_port, "TLS Sentinel resolved master");

    valkey_rdma_engine_close(eng);
    kill(tls_srv, SIGTERM);
    kill(mtls_srv, SIGTERM);
    waitpid(tls_srv, NULL, 0);
    waitpid(mtls_srv, NULL, 0);

    /* Remove temp certs */
    char rm_cmd[320];
    snprintf(rm_cmd, sizeof(rm_cmd), "rm -rf %s", cert_dir);
    int rm_rc = system(rm_cmd);
    (void)rm_rc;

    printf("  [PASS] test_tls_mtls_and_credential_rotation (TLS1.2/1.3, mTLS, SNI/IP-SAN, Cluster, Sentinel, cred_cb)\n");
}

static void test_cluster_read_from_replicas(void) {
    int pm = 0, pr1 = 0, pr2 = 0;
    pid_t srv_m = spawn_fake_resp_server(&pm);
    pid_t srv_r1 = spawn_fake_resp_server(&pr1);
    pid_t srv_r2 = spawn_fake_resp_server(&pr2);

    char err[256] = {0};
    valkey_rdma_engine_t *ctl_m = valkey_rdma_engine_connect_ex(
        "127.0.0.1", pm, NULL, 65536, 3000, 3000, 0, 0, VALKEY_TRANSPORT_TCP, 0, err, sizeof(err));
    valkey_rdma_engine_t *ctl_r1 = valkey_rdma_engine_connect_ex(
        "127.0.0.1", pr1, NULL, 65536, 3000, 3000, 0, 0, VALKEY_TRANSPORT_TCP, 0, err, sizeof(err));
    valkey_rdma_engine_t *ctl_r2 = valkey_rdma_engine_connect_ex(
        "127.0.0.1", pr2, NULL, 65536, 3000, 3000, 0, 0, VALKEY_TRANSPORT_TCP, 0, err, sizeof(err));
    CHECK(ctl_m && ctl_r1 && ctl_r2, "ctl connects");

    /* Seed distinct tag values so we can observe which node served each GET. */
    CHECK(valkey_rdma_cmd_set(ctl_m, "rf:k", 4, "from-m", 6, 0, VK_SET_FLAG_NONE) == 1, "seed m");
    CHECK(valkey_rdma_cmd_set(ctl_r1, "rf:k", 4, "from-r1", 7, 0, VK_SET_FLAG_NONE) == 1, "seed r1");
    CHECK(valkey_rdma_cmd_set(ctl_r2, "rf:k", 4, "from-r2", 7, 0, VK_SET_FLAG_NONE) == 1, "seed r2");

    char pm_s[16], pr1_s[16], pr2_s[16];
    snprintf(pm_s, sizeof(pm_s), "%d", pm);
    snprintf(pr1_s, sizeof(pr1_s), "%d", pr1);
    snprintf(pr2_s, sizeof(pr2_s), "%d", pr2);

    /* Configure CLUSTER SLOTS with 1 master + 2 replicas, and enforce READONLY on replicas. */
    const char *slots_cmd[] = {"FAKE", "SET_CLUSTER_SLOTS", "0", "16383", "127.0.0.1", pm_s};
    const char *reps_cmd[] = {"FAKE", "SET_CLUSTER_SLOT_REPLICAS", "0", "16383", "127.0.0.1", pr1_s, "127.0.0.1", pr2_s};
    const char *role_rep[] = {"FAKE", "SET_REPLICA", "127.0.0.1", pm_s};
    fake_cmd(ctl_m, 6, slots_cmd);
    fake_cmd(ctl_m, 8, reps_cmd);
    fake_cmd(ctl_r1, 4, role_rep);
    fake_cmd(ctl_r2, 4, role_rep);

    char seed[64];
    snprintf(seed, sizeof(seed), "127.0.0.1:%d", pm);
    valkey_rdma_cluster_t *cl = valkey_rdma_cluster_connect_ex(
        seed, 65536, 3000, 3000, 0, 0, VALKEY_TRANSPORT_TCP, 0, NULL, NULL, err, sizeof(err));
    CHECK(cl != NULL, err);
    CHECK(valkey_rdma_cluster_get_read_from(cl) == VK_READ_FROM_MASTER, "default read_from is MASTER");

    /* 1. MASTER: reads hit master */
    const void *gp = NULL;
    uint32_t gl = 0;
    CHECK(valkey_rdma_cluster_get(cl, "rf:k", 4, &gp, &gl) == 1 && gl == 6 && memcmp(gp, "from-m", 6) == 0,
          "READ_FROM_MASTER reads from master");
    valkey_rdma_buffer_free((void *)gp);

    /* 2. REPLICA_PREFERRED: reads auto-send READONLY and round-robin across r1 & r2, writes go to master */
    CHECK(valkey_rdma_cluster_set_read_from(cl, VK_READ_FROM_REPLICA_PREFERRED) == VALKEY_RDMA_FFM_OK,
          "set REPLICA_PREFERRED");
    int saw_r1 = 0, saw_r2 = 0;
    for (int i = 0; i < 6; i++) {
        CHECK(valkey_rdma_cluster_get(cl, "rf:k", 4, &gp, &gl) == 1, "REPLICA_PREFERRED GET");
        if (gl == 7 && memcmp(gp, "from-r1", 7) == 0) saw_r1++;
        else if (gl == 7 && memcmp(gp, "from-r2", 7) == 0) saw_r2++;
        else CHECK(0, "unexpected value under REPLICA_PREFERRED");
        valkey_rdma_buffer_free((void *)gp);
    }
    CHECK(saw_r1 >= 2 && saw_r2 >= 2, "REPLICA_PREFERRED balanced reads across r1 and r2");

    /* Writes MUST still route to master (replicas reject SET with -READONLY) */
    CHECK(valkey_rdma_cluster_set(cl, "rf:w", 4, "master-write", 12, 0, VK_SET_FLAG_NONE) == 1,
          "write routes to master under REPLICA_PREFERRED");
    CHECK(valkey_rdma_cmd_get(ctl_m, "rf:w", 4, &gp, &gl) == 1 && gl == 12 && memcmp(gp, "master-write", 12) == 0,
          "master received write");

    /* 2b. Transaction/WATCH isolation & SCAN pinning under REPLICA_PREFERRED */
    {
        const void *w_argv[2] = {"WATCH", "rf:k"};
        uint32_t w_lens[2] = {5, 4};
        valkey_rdma_reply_t rep;
        CHECK(valkey_rdma_cluster_exec(cl, "rf:k", 4, 2, w_argv, w_lens, &rep) == VALKEY_RDMA_FFM_OK, "WATCH rf:k");
        valkey_rdma_reply_free(&rep);
        /* GET while WATCH is active MUST stay on master, never escape to a replica! */
        CHECK(valkey_rdma_cluster_get(cl, "rf:k", 4, &gp, &gl) == 1 && gl == 6 && memcmp(gp, "from-m", 6) == 0,
              "GET under active WATCH stays pinned to master");
        valkey_rdma_buffer_free((void *)gp);
        const void *uw_argv[1] = {"UNWATCH"};
        uint32_t uw_lens[1] = {7};
        CHECK(valkey_rdma_cluster_exec(cl, "rf:k", 4, 1, uw_argv, uw_lens, &rep) == VALKEY_RDMA_FFM_OK, "UNWATCH");
        valkey_rdma_reply_free(&rep);

        /* MULTI + GET + EXEC MUST execute on master */
        const void *m_argv[1] = {"MULTI"};
        uint32_t m_lens[1] = {5};
        CHECK(valkey_rdma_cluster_exec(cl, "rf:k", 4, 1, m_argv, m_lens, &rep) == VALKEY_RDMA_FFM_OK, "MULTI");
        valkey_rdma_reply_free(&rep);
        const void *g_argv[2] = {"GET", "rf:k"};
        uint32_t g_lens[2] = {3, 4};
        CHECK(valkey_rdma_cluster_exec(cl, "rf:k", 4, 2, g_argv, g_lens, &rep) == VALKEY_RDMA_FFM_OK, "queued GET in MULTI");
        valkey_rdma_reply_free(&rep);
        const void *e_argv[1] = {"EXEC"};
        uint32_t e_lens[1] = {4};
        CHECK(valkey_rdma_cluster_exec(cl, "rf:k", 4, 1, e_argv, e_lens, &rep) == VALKEY_RDMA_FFM_OK &&
                  rep.type == VK_REPLY_ARRAY && rep.str_len == 1,
              "EXEC returned 1 reply");
        const valkey_rdma_reply_t *elems = (const valkey_rdma_reply_t *)rep.ptr;
        CHECK(elems[0].type == VK_REPLY_STRING && elems[0].str_len == 6 && memcmp(elems[0].ptr, "from-m", 6) == 0,
              "MULTI GET executed on master");
        valkey_rdma_reply_free(&rep);

        /* SCAN must stay pinned to master (never cross-node cursor split) */
        const char *clr[] = {"FAKE", "CLEAR_LOG"};
        fake_cmd(ctl_m, 2, clr);
        fake_cmd(ctl_r1, 2, clr);
        fake_cmd(ctl_r2, 2, clr);
        const void *sc_argv[2] = {"SCAN", "0"};
        uint32_t sc_lens[2] = {4, 1};
        CHECK(valkey_rdma_cluster_exec(cl, "rf:k", 4, 2, sc_argv, sc_lens, &rep) == VALKEY_RDMA_FFM_OK, "SCAN 0");
        valkey_rdma_reply_free(&rep);
        const char *cnt_scan[] = {"FAKE", "COUNT", "SCAN"};
        CHECK(fake_get_int_cmd(ctl_m, 3, cnt_scan) == 1 &&
                  fake_get_int_cmd(ctl_r1, 3, cnt_scan) == 0 &&
                  fake_get_int_cmd(ctl_r2, 3, cnt_scan) == 0,
              "SCAN stayed pinned to master under REPLICA_PREFERRED");

        /* Replica returning LOADING falls back cleanly to master */
        const char *load_err[] = {"FAKE", "REDIRECT", "LOADING Valkey is loading the dataset", "GET", "1"};
        fake_cmd(ctl_r1, 5, load_err);
        fake_cmd(ctl_r2, 5, load_err);
        CHECK(valkey_rdma_cluster_get(cl, "rf:k", 4, &gp, &gl) == 1 && gl == 6 && memcmp(gp, "from-m", 6) == 0,
              "replica LOADING fell back to master");
        valkey_rdma_buffer_free((void *)gp);
        const char *rst_r1[] = {"FAKE", "CLEAR_FAULTS"};
        fake_cmd(ctl_r1, 2, rst_r1);
        fake_cmd(ctl_r2, 2, rst_r1);
    }

    /* 3. ANY: hits master + both replicas */
    CHECK(valkey_rdma_cluster_set_read_from(cl, VK_READ_FROM_ANY) == VALKEY_RDMA_FFM_OK, "set ANY");
    int saw_m = 0;
    saw_r1 = 0;
    saw_r2 = 0;
    for (int i = 0; i < 9; i++) {
        CHECK(valkey_rdma_cluster_get(cl, "rf:k", 4, &gp, &gl) == 1, "ANY GET");
        if (gl == 6 && memcmp(gp, "from-m", 6) == 0) saw_m++;
        else if (gl == 7 && memcmp(gp, "from-r1", 7) == 0) saw_r1++;
        else if (gl == 7 && memcmp(gp, "from-r2", 7) == 0) saw_r2++;
        valkey_rdma_buffer_free((void *)gp);
    }
    CHECK(saw_m >= 2 && saw_r1 >= 2 && saw_r2 >= 2, "READ_FROM_ANY hit master and both replicas");

    /* 4. LOWEST_LATENCY: delay master and r2 so r1 wins */
    const char *delay_m[] = {"FAKE", "DELAY_REPLY", "30", "GET", "4"};
    const char *delay_r2[] = {"FAKE", "DELAY_REPLY", "30", "GET", "4"};
    fake_cmd(ctl_m, 5, delay_m);
    fake_cmd(ctl_r2, 5, delay_r2);
    CHECK(valkey_rdma_cluster_set_read_from(cl, VK_READ_FROM_LOWEST_LATENCY) == VALKEY_RDMA_FFM_OK, "set LOWEST_LATENCY");
    int ll_r1 = 0;
    for (int i = 0; i < 8; i++) {
        CHECK(valkey_rdma_cluster_get(cl, "rf:k", 4, &gp, &gl) == 1, "LOWEST_LATENCY GET");
        if (i >= 3 && gl == 7 && memcmp(gp, "from-r1", 7) == 0) ll_r1++;
        valkey_rdma_buffer_free((void *)gp);
    }
    CHECK(ll_r1 >= 4, "LOWEST_LATENCY converged on fastest node r1");

    /* 4a. Penalized r1 (transient LOADING) recovers via periodic re-probe under LOWEST_LATENCY */
    {
        const char *clr_f[] = {"FAKE", "CLEAR_FAULTS"};
        fake_cmd(ctl_m, 2, clr_f);
        fake_cmd(ctl_r2, 2, clr_f);
        const char *one_load[] = {"FAKE", "REDIRECT", "LOADING dataset", "GET", "1"};
        fake_cmd(ctl_r1, 5, one_load);
        CHECK(valkey_rdma_cluster_get(cl, "rf:k", 4, &gp, &gl) == 1 && gl == 6 && memcmp(gp, "from-m", 6) == 0,
              "LOWEST_LATENCY LOADING penalized r1 and fell back to master");
        valkey_rdma_buffer_free((void *)gp);
        const char *dm2[] = {"FAKE", "DELAY_REPLY", "15", "GET", "60"};
        const char *dr2[] = {"FAKE", "DELAY_REPLY", "15", "GET", "60"};
        fake_cmd(ctl_m, 5, dm2);
        fake_cmd(ctl_r2, 5, dr2);
        int rec_r1 = 0;
        for (int i = 0; i < 56; i++) {
            CHECK(valkey_rdma_cluster_get(cl, "rf:k", 4, &gp, &gl) == 1, "LOWEST_LATENCY recovery GET");
            if (i >= 50 && gl == 7 && memcmp(gp, "from-r1", 7) == 0) rec_r1++;
            valkey_rdma_buffer_free((void *)gp);
        }
        CHECK(rec_r1 >= 4, "LOWEST_LATENCY periodically re-probed and recovered penalized r1");
        fake_cmd(ctl_m, 2, clr_f);
        fake_cmd(ctl_r2, 2, clr_f);
    }

    /* 4b. Promote r1 to master: cluster must send READWRITE on promoted node and accept writes */
    {
        const char *clr[] = {"FAKE", "CLEAR_LOG"};
        fake_cmd(ctl_r1, 2, clr);
        const char *role_off[] = {"FAKE", "SET_REPLICA", "OFF"};
        fake_cmd(ctl_r1, 3, role_off);
        const char *slots_r1[] = {"FAKE", "SET_CLUSTER_SLOTS", "0", "16383", "127.0.0.1", pr1_s};
        const char *reps_r2[] = {"FAKE", "SET_CLUSTER_SLOT_REPLICAS", "0", "16383", "127.0.0.1", pr2_s};
        fake_cmd(ctl_m, 6, slots_r1);
        fake_cmd(ctl_m, 6, reps_r2);
        fake_cmd(ctl_r1, 6, slots_r1);
        fake_cmd(ctl_r1, 6, reps_r2);
        CHECK(valkey_rdma_cluster_refresh_slots(cl) == VALKEY_RDMA_FFM_OK, "refresh after promoting r1");
        CHECK(valkey_rdma_cluster_set(cl, "rf:promo", 8, "on-r1", 5, 0, VK_SET_FLAG_NONE) == 1,
              "write succeeded on promoted r1");
        const char *cnt_rw[] = {"FAKE", "COUNT", "READWRITE"};
        CHECK(fake_get_int_cmd(ctl_r1, 3, cnt_rw) >= 1, "promoted r1 received READWRITE");

        /* Restore original master m + replicas r1, r2 for remaining failover tests */
        fake_cmd(ctl_m, 6, slots_cmd);
        fake_cmd(ctl_m, 8, reps_cmd);
        fake_cmd(ctl_r1, 6, slots_cmd);
        fake_cmd(ctl_r1, 8, reps_cmd);
        fake_cmd(ctl_r1, 4, role_rep);
        CHECK(valkey_rdma_cluster_refresh_slots(cl) == VALKEY_RDMA_FFM_OK, "restore original topology");
    }

    /* 5. Kill both replicas: REPLICA_PREFERRED must fall back cleanly to master! */
    valkey_rdma_engine_close(ctl_r1);
    valkey_rdma_engine_close(ctl_r2);
    kill(srv_r1, SIGTERM);
    kill(srv_r2, SIGTERM);
    waitpid(srv_r1, NULL, 0);
    waitpid(srv_r2, NULL, 0);

    CHECK(valkey_rdma_cluster_set_read_from(cl, VK_READ_FROM_REPLICA_PREFERRED) == VALKEY_RDMA_FFM_OK,
          "restore REPLICA_PREFERRED");
    CHECK(valkey_rdma_cluster_get(cl, "rf:k", 4, &gp, &gl) == 1 && gl == 6 && memcmp(gp, "from-m", 6) == 0,
          "REPLICA_PREFERRED fell back to master after replicas died");
    valkey_rdma_buffer_free((void *)gp);

    /* 6. Strict REPLICA must fail when all replicas are dead */
    CHECK(valkey_rdma_cluster_set_read_from(cl, VK_READ_FROM_REPLICA) == VALKEY_RDMA_FFM_OK, "set strict REPLICA");
    CHECK(valkey_rdma_cluster_get(cl, "rf:k", 4, &gp, &gl) < 0,
          "strict READ_FROM_REPLICA fails when no replicas are reachable");

    valkey_rdma_cluster_close(cl);
    valkey_rdma_engine_close(ctl_m);
    kill(srv_m, SIGTERM);
    waitpid(srv_m, NULL, 0);

    /* 7. MASTER_PREFERRED fallback when master dies while replica is still alive */
    {
        int mp_m = 0, mp_r = 0;
        pid_t s_m = spawn_fake_resp_server(&mp_m);
        pid_t s_r = spawn_fake_resp_server(&mp_r);
        valkey_rdma_engine_t *cm = valkey_rdma_engine_connect_ex(
            "127.0.0.1", mp_m, NULL, 65536, 3000, 3000, 0, 0, VALKEY_TRANSPORT_TCP, 0, err, sizeof(err));
        valkey_rdma_engine_t *cr = valkey_rdma_engine_connect_ex(
            "127.0.0.1", mp_r, NULL, 65536, 3000, 3000, 0, 0, VALKEY_TRANSPORT_TCP, 0, err, sizeof(err));
        CHECK(cm && cr, "MASTER_PREFERRED ctl connects");
        CHECK(valkey_rdma_cmd_set(cm, "mp:k", 4, "mp-m", 4, 0, VK_SET_FLAG_NONE) == 1, "seed mp-m");
        CHECK(valkey_rdma_cmd_set(cr, "mp:k", 4, "mp-r", 4, 0, VK_SET_FLAG_NONE) == 1, "seed mp-r");
        char mps[16], rps[16];
        snprintf(mps, sizeof(mps), "%d", mp_m);
        snprintf(rps, sizeof(rps), "%d", mp_r);
        const char *msl[] = {"FAKE", "SET_CLUSTER_SLOTS", "0", "16383", "127.0.0.1", mps};
        const char *mrl[] = {"FAKE", "SET_CLUSTER_SLOT_REPLICAS", "0", "16383", "127.0.0.1", rps};
        const char *rrole[] = {"FAKE", "SET_REPLICA", "127.0.0.1", mps};
        fake_cmd(cm, 6, msl);
        fake_cmd(cm, 6, mrl);
        fake_cmd(cr, 6, msl);
        fake_cmd(cr, 6, mrl);
        fake_cmd(cr, 4, rrole);

        char mseed[64];
        snprintf(mseed, sizeof(mseed), "127.0.0.1:%d", mp_m);
        valkey_rdma_cluster_t *mcl = valkey_rdma_cluster_connect_ex(
            mseed, 65536, 2000, 2000, 0, 0, VALKEY_TRANSPORT_TCP, 0, NULL, NULL, err, sizeof(err));
        CHECK(mcl != NULL, err);
        CHECK(valkey_rdma_cluster_set_read_from(mcl, VK_READ_FROM_MASTER_PREFERRED) == VALKEY_RDMA_FFM_OK,
              "set MASTER_PREFERRED");
        CHECK(valkey_rdma_cluster_get(mcl, "mp:k", 4, &gp, &gl) == 1 && gl == 4 && memcmp(gp, "mp-m", 4) == 0,
              "MASTER_PREFERRED hits master first");
        valkey_rdma_buffer_free((void *)gp);

        valkey_rdma_engine_close(cm);
        kill(s_m, SIGTERM);
        waitpid(s_m, NULL, 0);

        CHECK(valkey_rdma_cluster_get(mcl, "mp:k", 4, &gp, &gl) == 1 && gl == 4 && memcmp(gp, "mp-r", 4) == 0,
              "MASTER_PREFERRED fell back to replica after master died");
        valkey_rdma_buffer_free((void *)gp);

        valkey_rdma_cluster_close(mcl);
        valkey_rdma_engine_close(cr);
        kill(s_r, SIGTERM);
        waitpid(s_r, NULL, 0);
    }

    printf("  [PASS] test_cluster_read_from_replicas (MASTER, MASTER_PREFERRED, REPLICA_PREFERRED, REPLICA, ANY, LOWEST_LATENCY, TX/SCAN/LOADING/READWRITE)\n");
}

static void test_sentinel_live_watcher_and_replicas(void) {
    int ps = 0, pm1 = 0, pm2 = 0, pr1 = 0;
    pid_t srv_s = spawn_fake_resp_server(&ps);
    pid_t srv_m1 = spawn_fake_resp_server(&pm1);
    pid_t srv_m2 = spawn_fake_resp_server(&pm2);
    pid_t srv_r1 = spawn_fake_resp_server(&pr1);

    char err[256] = {0};
    valkey_rdma_engine_t *ctl_s = valkey_rdma_engine_connect_ex(
        "127.0.0.1", ps, NULL, 65536, 3000, 3000, 0, 0, VALKEY_TRANSPORT_TCP, 0, err, sizeof(err));
    CHECK(ctl_s != NULL, err);

    char pm1_s[16], pm2_s[16], pr1_s[16];
    snprintf(pm1_s, sizeof(pm1_s), "%d", pm1);
    snprintf(pm2_s, sizeof(pm2_s), "%d", pm2);
    snprintf(pr1_s, sizeof(pr1_s), "%d", pr1);

    const char *set_m[] = {"FAKE", "SET_SENTINEL_MASTER", "mymaster", "127.0.0.1", pm1_s};
    /* Include link_err (master-link-status=err) to verify healthy replicas survive master outage! */
    const char *set_r[] = {"FAKE", "SET_SENTINEL_REPLICAS", "mymaster",
                           "127.0.0.1", pr1_s, "slave,link_err",
                           "127.0.0.1", "6399", "slave,s_down"};
    fake_cmd(ctl_s, 5, set_m);
    fake_cmd(ctl_s, 9, set_r);

    /* One-shot replica discovery filters out s_down replica but retains master-link-status=err replica */
    valkey_rdma_endpoint_t reps[8];
    int32_t rcnt = valkey_rdma_sentinel_get_replicas_tls(
        "127.0.0.1", ps, "mymaster", 3000, VALKEY_TRANSPORT_TCP, NULL, NULL, NULL, NULL, NULL,
        reps, 8, err, sizeof(err));
    CHECK(rcnt == 1 && strcmp(reps[0].host, "127.0.0.1") == 0 && reps[0].port == pr1,
          "one-shot SENTINEL REPLICAS filtered s_down and retained link_err replica");

    /* Start live Sentinel watcher with a dead 1st sentinel + live 2nd sentinel (failover seed list) */
    int dead_sent = reserve_unused_tcp_port();
    char sent_ep[128];
    snprintf(sent_ep, sizeof(sent_ep), "127.0.0.1:%d,127.0.0.1:%d", dead_sent, ps);
    valkey_rdma_sentinel_watcher_t *w = valkey_rdma_sentinel_watcher_start(
        sent_ep, "mymaster", 1000, 1500, 1500, VALKEY_TRANSPORT_TCP,
        NULL, NULL, NULL, NULL, NULL, err, sizeof(err));
    CHECK(w != NULL, err);

    char mhost[128] = {0};
    int32_t mport = 0;
    uint64_t g1 = valkey_rdma_sentinel_watcher_generation(w);
    CHECK(g1 >= 1ULL, "initial sentinel watcher generation >= 1");
    CHECK(valkey_rdma_sentinel_watcher_get_master(w, mhost, sizeof(mhost), &mport) == VALKEY_RDMA_FFM_OK, "get initial master");
    CHECK(strcmp(mhost, "127.0.0.1") == 0 && mport == pm1, "initial master == pm1 (via 2nd sentinel)");
    CHECK(valkey_rdma_sentinel_watcher_get_replicas(w, reps, 8) == 1 && reps[0].port == pr1, "initial replica == pr1");

    /* Give watcher thread a brief moment to complete SUBSCRIBE +switch-master, then fire live switchover! */
    struct timespec ts = {0, 80 * 1000 * 1000L};
    nanosleep(&ts, NULL);
    const char *sw_cmd[] = {"FAKE", "SWITCH_MASTER", "mymaster", "127.0.0.1", pm2_s};
    fake_cmd(ctl_s, 5, sw_cmd);

    int64_t deadline = test_now_ms() + 3000;
    while (test_now_ms() < deadline) {
        if (valkey_rdma_sentinel_watcher_get_master(w, mhost, sizeof(mhost), &mport) == VALKEY_RDMA_FFM_OK &&
            mport == pm2 && valkey_rdma_sentinel_watcher_generation(w) > g1) {
            break;
        }
        struct timespec step = {0, 10 * 1000 * 1000L};
        nanosleep(&step, NULL);
    }
    CHECK(mport == pm2 && valkey_rdma_sentinel_watcher_generation(w) > g1,
          "live Sentinel watcher detected +switch-master promotion to pm2");
    valkey_rdma_sentinel_watcher_stop(w);

    /* Polling fallback when Sentinel rejects SUBSCRIBE (e.g. restricted ACL) */
    const char *reset_m1[] = {"FAKE", "SET_SENTINEL_MASTER", "pollmaster", "127.0.0.1", pm1_s};
    const char *deny_sub[] = {"FAKE", "REDIRECT", "NOPERM this user has no permissions to run subscribe", "SUBSCRIBE", "100"};
    fake_cmd(ctl_s, 5, reset_m1);
    fake_cmd(ctl_s, 5, deny_sub);
    snprintf(sent_ep, sizeof(sent_ep), "127.0.0.1:%d", ps);
    valkey_rdma_sentinel_watcher_t *wp = valkey_rdma_sentinel_watcher_start(
        sent_ep, "pollmaster", 120, 1500, 1500, VALKEY_TRANSPORT_TCP,
        NULL, NULL, NULL, NULL, NULL, err, sizeof(err));
    CHECK(wp != NULL, err);
    uint64_t gp1 = valkey_rdma_sentinel_watcher_generation(wp);
    /* Change master WITHOUT publishing +switch-master; periodic poll must pick it up even though SUBSCRIBE failed */
    const char *set_m2_poll[] = {"FAKE", "SET_SENTINEL_MASTER", "pollmaster", "127.0.0.1", pm2_s};
    fake_cmd(ctl_s, 5, set_m2_poll);
    mport = 0;
    deadline = test_now_ms() + 3000;
    while (test_now_ms() < deadline) {
        if (valkey_rdma_sentinel_watcher_get_master(wp, mhost, sizeof(mhost), &mport) == VALKEY_RDMA_FFM_OK &&
            mport == pm2 && valkey_rdma_sentinel_watcher_generation(wp) > gp1) {
            break;
        }
        struct timespec step = {0, 15 * 1000 * 1000L};
        nanosleep(&step, NULL);
    }
    CHECK(mport == pm2 && valkey_rdma_sentinel_watcher_generation(wp) > gp1,
          "Sentinel watcher polled master change even when SUBSCRIBE failed");
    valkey_rdma_sentinel_watcher_stop(wp);

    valkey_rdma_engine_close(ctl_s);
    kill(srv_s, SIGTERM);
    kill(srv_m1, SIGTERM);
    kill(srv_m2, SIGTERM);
    kill(srv_r1, SIGTERM);
    waitpid(srv_s, NULL, 0);
    waitpid(srv_m1, NULL, 0);
    waitpid(srv_m2, NULL, 0);
    waitpid(srv_r1, NULL, 0);
    printf("  [PASS] test_sentinel_live_watcher_and_replicas (+switch-master, 2nd sentinel failover, polling when SUBSCRIBE denied)\n");
}

typedef struct clu1_thread_arg {
    valkey_rdma_cluster_t *cl;
    const char *key;
    int ok;
} clu1_thread_arg_t;

static void *clu1_same_shard_get_thread(void *arg) {
    clu1_thread_arg_t *a = (clu1_thread_arg_t *)arg;
    const void *gp = NULL;
    uint32_t gl = 0;
    int32_t rc = valkey_rdma_cluster_get(a->cl, a->key, (uint32_t)strlen(a->key), &gp, &gl);
    a->ok = (rc == 1 && gl == 6 && gp && memcmp(gp, "hotval", 6) == 0);
    valkey_rdma_buffer_free((void *)gp);
    return NULL;
}

static void test_phase3_cluster_scaling(void) {
    int pa = 0, pb = 0, pc = 0;
    pid_t srv_a = spawn_fake_resp_server(&pa);
    pid_t srv_b = spawn_fake_resp_server(&pb);
    pid_t srv_c = spawn_fake_resp_server(&pc);

    char err[256] = {0};
    valkey_rdma_engine_t *ctl_a = valkey_rdma_engine_connect_ex(
        "127.0.0.1", pa, NULL, 65536, 3000, 3000, 0, 0, VALKEY_TRANSPORT_TCP, 0, err, sizeof(err));
    valkey_rdma_engine_t *ctl_b = valkey_rdma_engine_connect_ex(
        "127.0.0.1", pb, NULL, 65536, 3000, 3000, 0, 0, VALKEY_TRANSPORT_TCP, 0, err, sizeof(err));
    valkey_rdma_engine_t *ctl_c = valkey_rdma_engine_connect_ex(
        "127.0.0.1", pc, NULL, 65536, 3000, 3000, 0, 0, VALKEY_TRANSPORT_TCP, 0, err, sizeof(err));
    CHECK(ctl_a && ctl_b && ctl_c, "phase3 ctl connects");

    /* Pick keys deterministically on shard A (0..8191) and shard B (8192..16383) */
    char ka1[32], ka2[32], kb1[32], kb2[32], ka_list[32];
    int fa = 0, fb = 0;
    for (int i = 0; i < 1000 && (fa < 3 || fb < 2); i++) {
        char cand[32];
        snprintf(cand, sizeof(cand), "p3:k:%d", i);
        uint16_t s = valkey_rdma_key_slot(cand, (uint32_t)strlen(cand));
        if (s <= 8191 && fa < 3) {
            if (fa == 0) snprintf(ka1, sizeof(ka1), "%s", cand);
            else if (fa == 1) snprintf(ka2, sizeof(ka2), "%s", cand);
            else snprintf(ka_list, sizeof(ka_list), "%s", cand);
            fa++;
        } else if (s >= 8192 && fb < 2) {
            if (fb == 0) snprintf(kb1, sizeof(kb1), "%s", cand);
            else snprintf(kb2, sizeof(kb2), "%s", cand);
            fb++;
        }
    }
    CHECK(fa == 3 && fb == 2, "found cross-shard test keys");

    char pa_s[16], pb_s[16], pc_s[16];
    snprintf(pa_s, sizeof(pa_s), "%d", pa);
    snprintf(pb_s, sizeof(pb_s), "%d", pb);
    snprintf(pc_s, sizeof(pc_s), "%d", pc);

    const char *slots_ab[] = {"FAKE", "SET_CLUSTER_SLOTS", "0", "8191", "127.0.0.1", pa_s, "8192", "16383", "127.0.0.1", pb_s};
    fake_cmd(ctl_a, 10, slots_ab);
    fake_cmd(ctl_b, 10, slots_ab);
    fake_cmd(ctl_c, 10, slots_ab);

    char seed[64];
    snprintf(seed, sizeof(seed), "127.0.0.1:%d", pa);
    valkey_rdma_cluster_t *cl = valkey_rdma_cluster_connect_ex(
        seed, 65536, 3000, 3000, 0, 0, VALKEY_TRANSPORT_TCP, 0, NULL, NULL, err, sizeof(err));
    CHECK(cl != NULL, err);
    CHECK(valkey_rdma_cluster_get_connections_per_node(cl) == 1, "default connections_per_node == 1");
    CHECK(valkey_rdma_cluster_set_connections_per_node(cl, 4) == VALKEY_RDMA_FFM_OK, "set connections_per_node=4");
    CHECK(valkey_rdma_cluster_get_connections_per_node(cl) == 4, "get connections_per_node == 4");
    CHECK(valkey_rdma_cluster_set_connections_per_node(cl, 0) != VALKEY_RDMA_FFM_OK, "reject connections_per_node=0");

    /* CLU-1: Same-shard 2-thread parallelism (2 x 220ms delayed GETs must overlap in < 380ms) */
    CHECK(valkey_rdma_cluster_set(cl, ka1, (uint32_t)strlen(ka1), "hotval", 6, 0, VK_SET_FLAG_NONE) == 1, "seed hotval");
    const char *delay_a[] = {"FAKE", "DELAY_REPLY", "220", "GET", "2"};
    fake_cmd(ctl_a, 5, delay_a);
    clu1_thread_arg_t t1 = {cl, ka1, 0}, t2 = {cl, ka1, 0};
    pthread_t pth1, pth2;
    int64_t t0 = test_now_ms();
    CHECK(pthread_create(&pth1, NULL, clu1_same_shard_get_thread, &t1) == 0, "pth1");
    CHECK(pthread_create(&pth2, NULL, clu1_same_shard_get_thread, &t2) == 0, "pth2");
    pthread_join(pth1, NULL);
    pthread_join(pth2, NULL);
    int64_t elapsed = test_now_ms() - t0;
    CHECK(t1.ok && t2.ok, "CLU-1: both same-shard concurrent GETs succeeded");
    CHECK(elapsed < 380, "CLU-1: same-shard GETs overlapped in parallel (<380ms vs 440ms serial)");

    /* CLU-3: Cross-slot scatter-gather MSET, MGET, DEL */
    const void *mkeys[4] = {ka1, kb1, ka2, kb2};
    uint32_t mklens[4] = {(uint32_t)strlen(ka1), (uint32_t)strlen(kb1), (uint32_t)strlen(ka2), (uint32_t)strlen(kb2)};
    const void *mvals[4] = {"va1", "vb1", "va2", "vb2"};
    uint32_t mvlens[4] = {3, 3, 3, 3};
    CHECK(valkey_rdma_cluster_mset(cl, 4, mkeys, mklens, mvals, mvlens) == VALKEY_RDMA_FFM_OK, "CLU-3: cross-slot MSET");

    const void *gkeys[5] = {kb2, ka1, "p3:missing", kb1, ka2};
    uint32_t gklens[5] = {(uint32_t)strlen(kb2), (uint32_t)strlen(ka1), 10, (uint32_t)strlen(kb1), (uint32_t)strlen(ka2)};
    valkey_rdma_reply_t mget_reps[5];
    CHECK(valkey_rdma_cluster_mget(cl, 5, gkeys, gklens, mget_reps) == 5, "CLU-3: cross-slot MGET");
    CHECK(mget_reps[0].type == VK_REPLY_STRING && mget_reps[0].str_len == 3 && memcmp(mget_reps[0].ptr, "vb2", 3) == 0, "MGET[0]==vb2");
    CHECK(mget_reps[1].type == VK_REPLY_STRING && mget_reps[1].str_len == 3 && memcmp(mget_reps[1].ptr, "va1", 3) == 0, "MGET[1]==va1");
    CHECK(mget_reps[2].type == VK_REPLY_NIL, "MGET[2]==NIL");
    CHECK(mget_reps[3].type == VK_REPLY_STRING && mget_reps[3].str_len == 3 && memcmp(mget_reps[3].ptr, "vb1", 3) == 0, "MGET[3]==vb1");
    CHECK(mget_reps[4].type == VK_REPLY_STRING && mget_reps[4].str_len == 3 && memcmp(mget_reps[4].ptr, "va2", 3) == 0, "MGET[4]==va2");
    valkey_rdma_cluster_batch_free_replies(mget_reps, 5);

    /* CLU-2: Cluster pipelined batch with cross-shard ops, embedded WRONGTYPE, and mid-batch ASK redirect */
    const void *lp_argv[3] = {"LPUSH", ka_list, "item"};
    uint32_t lp_lens[3] = {5, (uint32_t)strlen(ka_list), 4};
    valkey_rdma_reply_t lprep;
    CHECK(valkey_rdma_cluster_exec(cl, ka_list, (uint32_t)strlen(ka_list), 3, lp_argv, lp_lens, &lprep) == VALKEY_RDMA_FFM_OK, "seed list");
    valkey_rdma_reply_free(&lprep);

    /* Seed kb1 on node C and inject one-shot ASK redirect on B for GET so mid-batch ASK is exercised! */
    CHECK(valkey_rdma_cmd_set(ctl_c, kb1, (uint32_t)strlen(kb1), "from-ask-c", 10, 0, VK_SET_FLAG_NONE) == 1, "seed kb1 on C");
    uint16_t sb1 = valkey_rdma_key_slot(kb1, (uint32_t)strlen(kb1));
    char ask_err[64];
    snprintf(ask_err, sizeof(ask_err), "ASK %u 127.0.0.1:%d", (unsigned)sb1, pc);
    const char *redir_ask[] = {"FAKE", "REDIRECT", ask_err, "GET", "1"};
    fake_cmd(ctl_b, 5, redir_ask);

    valkey_rdma_cluster_batch_t *cb = valkey_rdma_cluster_batch_create(cl);
    CHECK(cb != NULL, "cluster_batch_create");
    const void *b0[2] = {"GET", ka1}; uint32_t b0l[2] = {3, (uint32_t)strlen(ka1)};
    const void *b1[2] = {"GET", kb1}; uint32_t b1l[2] = {3, (uint32_t)strlen(kb1)};
    const void *b2[2] = {"GET", ka_list}; uint32_t b2l[2] = {3, (uint32_t)strlen(ka_list)};
    const void *b3[2] = {"GET", kb2}; uint32_t b3l[2] = {3, (uint32_t)strlen(kb2)};
    CHECK(valkey_rdma_cluster_batch_add(cb, ka1, (uint32_t)strlen(ka1), 2, b0, b0l) == VALKEY_RDMA_FFM_OK, "batch add 0");
    CHECK(valkey_rdma_cluster_batch_add(cb, kb1, (uint32_t)strlen(kb1), 2, b1, b1l) == VALKEY_RDMA_FFM_OK, "batch add 1");
    CHECK(valkey_rdma_cluster_batch_add(cb, ka_list, (uint32_t)strlen(ka_list), 2, b2, b2l) == VALKEY_RDMA_FFM_OK, "batch add 2");
    CHECK(valkey_rdma_cluster_batch_add(cb, kb2, (uint32_t)strlen(kb2), 2, b3, b3l) == VALKEY_RDMA_FFM_OK, "batch add 3");
    CHECK(valkey_rdma_cluster_batch_count(cb) == 4, "batch count == 4");

    valkey_rdma_reply_t breps[4];
    CHECK(valkey_rdma_cluster_batch_exec(cb, breps, 4) == 4, "CLU-2: batch_exec returned 4 replies");
    CHECK(breps[0].type == VK_REPLY_STRING && breps[0].str_len == 3 && memcmp(breps[0].ptr, "va1", 3) == 0, "CLU-2: batch[0]==va1");
    CHECK(breps[1].type == VK_REPLY_STRING && breps[1].str_len == 10 && memcmp(breps[1].ptr, "from-ask-c", 10) == 0, "CLU-2: batch[1] followed mid-batch ASK to C");
    CHECK(breps[2].type == VK_REPLY_ERROR && breps[2].ptr && strstr((const char *)breps[2].ptr, "WRONGTYPE") != NULL, "CLU-2: batch[2] preserved WRONGTYPE");
    CHECK(breps[3].type == VK_REPLY_STRING && breps[3].str_len == 3 && memcmp(breps[3].ptr, "vb2", 3) == 0, "CLU-2: batch[3]==vb2");
    valkey_rdma_cluster_batch_free_replies(breps, 4);
    valkey_rdma_cluster_batch_free(cb);

    /* CLU-3: Cross-slot DEL multi */
    int64_t deleted = valkey_rdma_cluster_del_multi(cl, 4, mkeys, mklens);
    CHECK(deleted == 4, "CLU-3: del_multi deleted all 4 cross-shard keys");

    /* Regression: MULTI/WATCH rejected in cluster batch, while slot-0 MULTI+SET+EXEC works with connections_per_node=4 */
    {
        valkey_rdma_cluster_batch_t *txb = valkey_rdma_cluster_batch_create(cl);
        const void *ma[1] = {"MULTI"}; uint32_t ml[1] = {5};
        const void *wa[2] = {"WATCH", ka1}; uint32_t wl[2] = {5, (uint32_t)strlen(ka1)};
        CHECK(valkey_rdma_cluster_batch_add(txb, ka1, (uint32_t)strlen(ka1), 1, ma, ml) != VALKEY_RDMA_FFM_OK,
              "cluster_batch_add rejects MULTI");
        CHECK(valkey_rdma_cluster_batch_add(txb, ka1, (uint32_t)strlen(ka1), 2, wa, wl) != VALKEY_RDMA_FFM_OK,
              "cluster_batch_add rejects WATCH");
        valkey_rdma_cluster_batch_free(txb);

        valkey_rdma_reply_t txr;
        CHECK(valkey_rdma_cluster_exec(cl, ka1, (uint32_t)strlen(ka1), 1, ma, ml, &txr) == VALKEY_RDMA_FFM_OK, "slot-0 MULTI");
        valkey_rdma_reply_free(&txr);
        const void *sa[3] = {"SET", ka1, "tx4"}; uint32_t sl[3] = {3, (uint32_t)strlen(ka1), 3};
        CHECK(valkey_rdma_cluster_exec(cl, ka1, (uint32_t)strlen(ka1), 3, sa, sl, &txr) == VALKEY_RDMA_FFM_OK, "slot-0 queued SET");
        valkey_rdma_reply_free(&txr);
        const void *ea[1] = {"EXEC"}; uint32_t el[1] = {4};
        CHECK(valkey_rdma_cluster_exec(cl, ka1, (uint32_t)strlen(ka1), 1, ea, el, &txr) == VALKEY_RDMA_FFM_OK &&
                  txr.type == VK_REPLY_ARRAY && txr.str_len == 1,
              "slot-0 EXEC succeeded with connections_per_node=4");
        valkey_rdma_reply_free(&txr);
    }

    /* Regression: mid-batch MOVED redirect follows hint and updates topology */
    {
        CHECK(valkey_rdma_cmd_set(ctl_c, kb2, (uint32_t)strlen(kb2), "moved-to-c", 10, 0, VK_SET_FLAG_NONE) == 1,
              "seed kb2 on C");
        uint16_t sb2 = valkey_rdma_key_slot(kb2, (uint32_t)strlen(kb2));
        char moved_err[64];
        snprintf(moved_err, sizeof(moved_err), "MOVED %u 127.0.0.1:%d", (unsigned)sb2, pc);
        const char *redir_moved[] = {"FAKE", "REDIRECT", moved_err, "GET", "1"};
        fake_cmd(ctl_b, 5, redir_moved);

        valkey_rdma_cluster_batch_t *mb = valkey_rdma_cluster_batch_create(cl);
        const void *g0[2] = {"GET", kb2}; uint32_t g0l[2] = {3, (uint32_t)strlen(kb2)};
        CHECK(valkey_rdma_cluster_batch_add(mb, kb2, (uint32_t)strlen(kb2), 2, g0, g0l) == VALKEY_RDMA_FFM_OK, "add MOVED GET");
        valkey_rdma_reply_t mr[1];
        CHECK(valkey_rdma_cluster_batch_exec(mb, mr, 1) == 1, "MOVED batch exec");
        CHECK(mr[0].type == VK_REPLY_STRING && mr[0].str_len == 10 && memcmp(mr[0].ptr, "moved-to-c", 10) == 0,
              "CLU-2: mid-batch MOVED routed to C");
        valkey_rdma_cluster_batch_free_replies(mr, 1);
        valkey_rdma_cluster_batch_free(mb);
    }

    /* Regression: mid-flight APPLY_AND_DROP on INCRBY inside cluster batch under SAFE_ONLY MUST NOT replay! */
    {
        CHECK(valkey_rdma_cluster_set_retry_policy(cl, VK_RETRY_SAFE_ONLY) == VALKEY_RDMA_FFM_OK, "set SAFE_ONLY");
        const char *drop_incr[] = {"FAKE", "APPLY_AND_DROP", "INCRBY", "1"};
        fake_cmd(ctl_a, 4, drop_incr);

        valkey_rdma_cluster_batch_t *ib = valkey_rdma_cluster_batch_create(cl);
        const void *ia[3] = {"INCRBY", ka2, "1"}; uint32_t il[3] = {6, (uint32_t)strlen(ka2), 1};
        CHECK(valkey_rdma_cluster_batch_add(ib, ka2, (uint32_t)strlen(ka2), 3, ia, il) == VALKEY_RDMA_FFM_OK, "add INCRBY");
        valkey_rdma_reply_t ir[1];
        CHECK(valkey_rdma_cluster_batch_exec(ib, ir, 1) == 1, "drop batch exec");
        CHECK(ir[0].type == VK_REPLY_ERROR && ir[0].integer < 0,
              "dropped INCRBY returned transport error (integer < 0) without replaying");
        valkey_rdma_cluster_batch_free_replies(ir, 1);
        valkey_rdma_cluster_batch_free(ib);

        const void *gp = NULL; uint32_t gl = 0;
        CHECK(valkey_rdma_cmd_get(ctl_a, ka2, (uint32_t)strlen(ka2), &gp, &gl) == 1 && gl == 1 && memcmp(gp, "1", 1) == 0,
              "INCRBY applied exactly once on server (not replayed!)");

        /* Regression (RT-3): WATCH + cluster batch GET with mid-flight DROP MUST NOT silently retry! */
        const void *wa[2] = {"WATCH", ka1}; uint32_t wl[2] = {5, (uint32_t)strlen(ka1)};
        valkey_rdma_reply_t wr;
        CHECK(valkey_rdma_cluster_exec(cl, ka1, (uint32_t)strlen(ka1), 2, wa, wl, &wr) == VALKEY_RDMA_FFM_OK,
              "WATCH before batch");
        valkey_rdma_reply_free(&wr);
        const char *drop_get[] = {"FAKE", "DROP_NEXT", "GET", "1"};
        fake_cmd(ctl_a, 4, drop_get);
        valkey_rdma_cluster_batch_t *wb = valkey_rdma_cluster_batch_create(cl);
        const void *ga[2] = {"GET", ka1}; uint32_t gls[2] = {3, (uint32_t)strlen(ka1)};
        CHECK(valkey_rdma_cluster_batch_add(wb, ka1, (uint32_t)strlen(ka1), 2, ga, gls) == VALKEY_RDMA_FFM_OK, "add GET");
        valkey_rdma_reply_t wrep[1];
        CHECK(valkey_rdma_cluster_batch_exec(wb, wrep, 1) == 1, "watched batch exec");
        CHECK(wrep[0].type == VK_REPLY_ERROR && wrep[0].integer < 0,
              "RT-3: drop during WATCH+batch GET returned transport error (no silent retry)");
        valkey_rdma_cluster_batch_free_replies(wrep, 1);
        valkey_rdma_cluster_batch_free(wb);

        /* Regression: flushed-TX batch_add failure must NOT replay earlier INCRBY! */
        const char *drop_incr2[] = {"FAKE", "APPLY_AND_DROP", "INCRBY", "1"};
        fake_cmd(ctl_a, 4, drop_incr2);
        char *big_val = (char *)malloc(20000);
        CHECK(big_val != NULL, "alloc 20KB");
        memset(big_val, 'X', 20000);
        valkey_rdma_cluster_batch_t *fb = valkey_rdma_cluster_batch_create(cl);
        CHECK(valkey_rdma_cluster_batch_add(fb, ka2, (uint32_t)strlen(ka2), 3, ia, il) == VALKEY_RDMA_FFM_OK, "add INCRBY");
        /* Queue 6 x 20KB SETs (>64KB TX buf) so batch_add flushes INCRBY mid-add while server drops */
        for (int bi = 0; bi < 6; bi++) {
            const void *bsa[3] = {"SET", ka1, big_val};
            uint32_t bsl[3] = {3, (uint32_t)strlen(ka1), 20000};
            CHECK(valkey_rdma_cluster_batch_add(fb, ka1, (uint32_t)strlen(ka1), 3, bsa, bsl) == VALKEY_RDMA_FFM_OK, "add big SET");
        }
        valkey_rdma_reply_t freps[7];
        CHECK(valkey_rdma_cluster_batch_exec(fb, freps, 7) == 7, "flushed-TX batch exec");
        CHECK(freps[0].type == VK_REPLY_ERROR && freps[0].integer < 0,
              "flushed-TX INCRBY returned transport error without replay");
        valkey_rdma_cluster_batch_free_replies(freps, 7);
        valkey_rdma_cluster_batch_free(fb);
        free(big_val);
        CHECK(valkey_rdma_cmd_get(ctl_a, ka2, (uint32_t)strlen(ka2), &gp, &gl) == 1 && gl == 1 && memcmp(gp, "2", 1) == 0,
              "flushed-TX INCRBY applied exactly once (value == 2, not 3)");
    }

    /* CLU-4: Periodic background topology refresh discovers new 3rd shard C without MOVED */
    CHECK(valkey_rdma_cluster_refresh_slots(cl) == VALKEY_RDMA_FFM_OK, "sync to 2-node topology");
    CHECK(valkey_rdma_cluster_node_count(cl) == 2, "node_count == 2 before bg refresh");
    const char *slots_abc[] = {
        "FAKE", "SET_CLUSTER_SLOTS",
        "0", "5460", "127.0.0.1", pa_s,
        "5461", "10922", "127.0.0.1", pb_s,
        "10923", "16383", "127.0.0.1", pc_s
    };
    fake_cmd(ctl_a, 14, slots_abc);
    fake_cmd(ctl_b, 14, slots_abc);
    fake_cmd(ctl_c, 14, slots_abc);
    CHECK(valkey_rdma_cluster_set_topology_refresh_ms(cl, 80) == VALKEY_RDMA_FFM_OK, "enable bg refresh 80ms");
    int64_t deadline = test_now_ms() + 2000;
    while (test_now_ms() < deadline && valkey_rdma_cluster_node_count(cl) != 3) {
        struct timespec step = {0, 20 * 1000 * 1000L};
        nanosleep(&step, NULL);
    }
    CHECK(valkey_rdma_cluster_node_count(cl) == 3, "CLU-4: background refresh discovered 3rd shard automatically");

    /* Regression (RT-3 + CLU-4): background & explicit topology refresh must NEVER disturb active WATCH on slot 0! */
    {
        CHECK(valkey_rdma_cmd_set(ctl_a, ka1, (uint32_t)strlen(ka1), "before-watch", 12, 0, VK_SET_FLAG_NONE) == 1,
              "seed ka1 before WATCH");
        const void *wa[2] = {"WATCH", ka1}; uint32_t wl[2] = {5, (uint32_t)strlen(ka1)};
        valkey_rdma_reply_t rep;
        CHECK(valkey_rdma_cluster_exec(cl, ka1, (uint32_t)strlen(ka1), 2, wa, wl, &rep) == VALKEY_RDMA_FFM_OK,
              "WATCH ka1");
        valkey_rdma_reply_free(&rep);

        /* Even if shard A would drop CLUSTER SLOTS, refresh must skip watched slot 0 completely! */
        const char *drop_clu[] = {"FAKE", "DROP_NEXT", "CLUSTER", "2"};
        fake_cmd(ctl_a, 4, drop_clu);
        struct timespec wait_bg = {0, 220 * 1000 * 1000L};
        nanosleep(&wait_bg, NULL);
        CHECK(valkey_rdma_cluster_refresh_slots(cl) == VALKEY_RDMA_FFM_OK,
              "explicit refresh succeeded via healthy sibling while slot 0 watched");

        /* Concurrent modification of watched key must abort EXEC (VK_REPLY_NIL), proving WATCH survived! */
        CHECK(valkey_rdma_cmd_set(ctl_a, ka1, (uint32_t)strlen(ka1), "concurrent", 10, 0, VK_SET_FLAG_NONE) == 1,
              "concurrently modify ka1");
        const void *ma[1] = {"MULTI"}; uint32_t ml[1] = {5};
        const void *sa[3] = {"SET", ka1, "must-abort"}; uint32_t sl[3] = {3, (uint32_t)strlen(ka1), 10};
        const void *ea[1] = {"EXEC"}; uint32_t el[1] = {4};
        CHECK(valkey_rdma_cluster_exec(cl, ka1, (uint32_t)strlen(ka1), 1, ma, ml, &rep) == VALKEY_RDMA_FFM_OK, "MULTI after bg refresh");
        valkey_rdma_reply_free(&rep);
        CHECK(valkey_rdma_cluster_exec(cl, ka1, (uint32_t)strlen(ka1), 3, sa, sl, &rep) == VALKEY_RDMA_FFM_OK, "SET in MULTI");
        valkey_rdma_reply_free(&rep);
        CHECK(valkey_rdma_cluster_exec(cl, ka1, (uint32_t)strlen(ka1), 1, ea, el, &rep) == VALKEY_RDMA_FFM_OK &&
                  rep.type == VK_REPLY_NIL,
              "RT-3: EXEC aborted (NIL) — WATCH survived background/explicit refresh without silent reconnect");
        valkey_rdma_reply_free(&rep);
    }

    CHECK(valkey_rdma_cluster_set_topology_refresh_ms(cl, 0) == VALKEY_RDMA_FFM_OK, "disable bg refresh cleanly");

    /* Regression: dead-shard multi-key batch short-circuits instead of 470ms backoff per key */
    {
        CHECK(valkey_rdma_cmd_set(ctl_a, ka1, (uint32_t)strlen(ka1), "alive-a", 7, 0, VK_SET_FLAG_NONE) == 1, "seed alive-a");
        valkey_rdma_engine_close(ctl_c);
        ctl_c = NULL;
        kill(srv_c, SIGTERM);
        waitpid(srv_c, NULL, 0);
        srv_c = -1;

        char dead_keys_buf[20][32];
        const void *dk[21];
        uint32_t dkl[21];
        dk[0] = ka1;
        dkl[0] = (uint32_t)strlen(ka1);
        int found_c = 0;
        for (int i = 0; i < 2000 && found_c < 20; i++) {
            char cand[32];
            snprintf(cand, sizeof(cand), "deadc:k:%d", i);
            uint16_t s = valkey_rdma_key_slot(cand, (uint32_t)strlen(cand));
            if (s >= 10923) {
                snprintf(dead_keys_buf[found_c], sizeof(dead_keys_buf[found_c]), "%s", cand);
                dk[1 + found_c] = dead_keys_buf[found_c];
                dkl[1 + found_c] = (uint32_t)strlen(dead_keys_buf[found_c]);
                found_c++;
            }
        }
        CHECK(found_c == 20, "found 20 keys on dead shard C");
        valkey_rdma_reply_t dreps[21];
        int64_t dt0 = test_now_ms();
        CHECK(valkey_rdma_cluster_mget(cl, 21, dk, dkl, dreps) == 21, "dead-shard MGET returned 21 replies");
        int64_t delapsed = test_now_ms() - dt0;
        CHECK(delapsed < 2000, "dead-shard 20-key MGET short-circuited fast (<2000ms vs ~9.4s serial)");
        CHECK(dreps[0].type == VK_REPLY_STRING && dreps[0].str_len == 7 && memcmp(dreps[0].ptr, "alive-a", 7) == 0,
              "healthy shard A key succeeded alongside dead shard C");
        for (int i = 1; i < 21; i++) {
            CHECK(dreps[i].type == VK_REPLY_ERROR && dreps[i].integer < 0,
                  "dead shard C key returned transport error (integer < 0)");
        }
        valkey_rdma_cluster_batch_free_replies(dreps, 21);
    }

    valkey_rdma_cluster_close(cl);
    valkey_rdma_engine_close(ctl_a);
    valkey_rdma_engine_close(ctl_b);
    if (ctl_c) valkey_rdma_engine_close(ctl_c);
    kill(srv_a, SIGTERM);
    kill(srv_b, SIGTERM);
    if (srv_c > 0) kill(srv_c, SIGTERM);
    waitpid(srv_a, NULL, 0);
    waitpid(srv_b, NULL, 0);
    if (srv_c > 0) waitpid(srv_c, NULL, 0);
    printf("  [PASS] test_phase3_cluster_scaling (CLU-1 %lldms same-shard parallel, CLU-2 batch+ASK+WRONGTYPE, CLU-3 mset/mget/del_multi, CLU-4 bg refresh)\n",
           (long long)elapsed);
}

static void test_phase4_resp3_poll_push(void) {
    int port = 0;
    pid_t srv = spawn_fake_resp_server(&port);
    char err[256] = {0};

    valkey_rdma_engine_t *trk = valkey_rdma_engine_connect_ex(
        "127.0.0.1", port, NULL, 65536, 3000, 3000, 0, 0, VALKEY_TRANSPORT_TCP, 0, err, sizeof(err));
    valkey_rdma_engine_t *writer = valkey_rdma_engine_connect_ex(
        "127.0.0.1", port, NULL, 65536, 3000, 3000, 0, 0, VALKEY_TRANSPORT_TCP, 0, err, sizeof(err));
    CHECK(trk != NULL && writer != NULL, "phase4 connect trk + writer");

    /* Switch tracking connection to RESP3 and enable BCAST PREFIX csc: */
    const void *hello_a[2] = {"HELLO", "3"};
    uint32_t hello_l[2] = {5, 1};
    valkey_rdma_reply_t rep;
    CHECK(valkey_rdma_cmd_exec(trk, 2, hello_a, hello_l, &rep) == VALKEY_RDMA_FFM_OK &&
              rep.type != VK_REPLY_ERROR,
          "HELLO 3 on tracking conn");

    const void *trk_a[6] = {"CLIENT", "TRACKING", "ON", "BCAST", "PREFIX", "csc:"};
    uint32_t trk_l[6] = {6, 8, 2, 5, 6, 4};
    CHECK(valkey_rdma_cmd_exec(trk, 6, trk_a, trk_l, &rep) == VALKEY_RDMA_FFM_OK &&
              rep.type != VK_REPLY_ERROR,
          "CLIENT TRACKING ON BCAST PREFIX csc:");

    /* Idle timeout returns 0 without disconnecting */
    CHECK(valkey_rdma_engine_poll_push(trk, 40, &rep) == 0, "poll_push idle timeout returns 0");
    CHECK(valkey_rdma_engine_is_connected(trk) == 1, "still connected after idle poll_push timeout");

    /* Mutate tracked key -> receives RESP3 push ["invalidate", ["csc:k1"]] */
    CHECK(valkey_rdma_cmd_set(writer, "csc:k1", 6, "v1", 2, 0, VK_SET_FLAG_NONE) == 1, "SET csc:k1");
    CHECK(valkey_rdma_engine_poll_push(trk, 1000, &rep) == 1, "poll_push received invalidation");
    CHECK(rep.type == VK_REPLY_PUSH && rep.str_len == 2 && rep.ptr != NULL, "push has 2 elems");
    const valkey_rdma_reply_t *pe = (const valkey_rdma_reply_t *)rep.ptr;
    CHECK(pe[0].type == VK_REPLY_STRING && pe[0].str_len == 10 && memcmp(pe[0].ptr, "invalidate", 10) == 0,
          "push[0] == invalidate");
    CHECK(pe[1].type == VK_REPLY_ARRAY && pe[1].str_len == 1 && pe[1].ptr != NULL, "push[1] is 1-elem array");
    const valkey_rdma_reply_t *ke = (const valkey_rdma_reply_t *)pe[1].ptr;
    CHECK(ke[0].type == VK_REPLY_STRING && ke[0].str_len == 6 && memcmp(ke[0].ptr, "csc:k1", 6) == 0,
          "invalidated key == csc:k1");

    /* FLUSHDB sends RESP3 push ["invalidate", NIL] */
    const void *fl_a[1] = {"FLUSHDB"};
    uint32_t fl_l[1] = {7};
    CHECK(valkey_rdma_cmd_exec(writer, 1, fl_a, fl_l, &rep) == VALKEY_RDMA_FFM_OK, "FLUSHDB");
    CHECK(valkey_rdma_engine_poll_push(trk, 1000, &rep) == 1 && rep.type == VK_REPLY_PUSH && rep.str_len == 2,
          "poll_push received FLUSHDB invalidate");
    pe = (const valkey_rdma_reply_t *)rep.ptr;
    CHECK(pe[1].type == VK_REPLY_NIL, "FLUSHDB push[1] == NIL (full flush)");

    /* Push-safe heartbeat: send_ping + concurrent key mutation delivers both PONG and invalidate via poll_push! */
    CHECK(valkey_rdma_engine_send_ping(trk) == VALKEY_RDMA_FFM_OK, "send_ping on tracking conn");
    CHECK(valkey_rdma_cmd_set(writer, "csc:hb", 6, "ok", 2, 0, VK_SET_FLAG_NONE) == 1, "SET csc:hb");
    int saw_pong = 0, saw_inv = 0;
    for (int step = 0; step < 2; step++) {
        CHECK(valkey_rdma_engine_poll_push(trk, 1000, &rep) == 1, "poll_push got frame");
        if (rep.type == VK_REPLY_STRING && rep.str_len == 4 && memcmp(rep.ptr, "PONG", 4) == 0) {
            saw_pong = 1;
        } else if (rep.type == VK_REPLY_PUSH && rep.str_len == 2) {
            saw_inv = 1;
        }
    }
    CHECK(saw_pong && saw_inv, "send_ping + poll_push received BOTH PONG and invalidate without dropping pushes");

    /* Server drops tracking connection -> poll_push returns < 0 (disconnect-flush signal) */
    const char *drop_trk[] = {"FAKE", "DROP_TRACKING"};
    fake_cmd(writer, 2, drop_trk);
    CHECK(valkey_rdma_engine_poll_push(trk, 1000, &rep) < 0, "poll_push returns < 0 on tracking disconnect");

    valkey_rdma_engine_close(trk);
    valkey_rdma_engine_close(writer);
    kill(srv, SIGTERM);
    waitpid(srv, NULL, 0);
    printf("  [PASS] test_phase4_resp3_poll_push (RESP3 CLIENT TRACKING invalidate, FLUSHDB nil push, disconnect signal)\n");
}

static void test_server_operational_errors_and_tls_faults(void) {
    int port = 0;
    pid_t srv = spawn_fake_resp_server(&port);
    char err[256] = {0};

    valkey_rdma_engine_t *eng = valkey_rdma_engine_connect_ex(
        "127.0.0.1", port, NULL, 65536, 2000, 1000, 0, 0, VALKEY_TRANSPORT_TCP, port, err, sizeof(err));
    CHECK(eng != NULL, err);
    valkey_rdma_engine_t *ctl = valkey_rdma_engine_connect_ex(
        "127.0.0.1", port, NULL, 65536, 2000, 1000, 0, 0, VALKEY_TRANSPORT_TCP, port, err, sizeof(err));
    CHECK(ctl != NULL, err);

    /* 1. Typical operational Valkey/Redis server errors return SERVER_ERR and keep connection alive & synchronized */
    const char *op_errors[] = {
        "OOM command not allowed when used memory > 'maxmemory'.",
        "MISCONF Valkey is configured to save RDB snapshots, but it's currently unable to persist to disk.",
        "BUSY Valkey is busy running a script. You can only call SCRIPT KILL or SHUTDOWN NOSAVE.",
        "ERR max number of clients reached",
        "MASTERDOWN Link with MASTER is down and replica-serve-stale-data is set to 'no'.",
        "CROSSSLOT Keys in request don't hash to the same slot",
    };
    const char *op_tokens[] = {"OOM", "MISCONF", "BUSY", "max number of clients", "MASTERDOWN", "CROSSSLOT"};
    for (size_t i = 0; i < sizeof(op_errors) / sizeof(op_errors[0]); i++) {
        const char *inj[] = {"FAKE", "REDIRECT", op_errors[i], "SET", "1"};
        fake_cmd(ctl, 5, inj);
        const void *argv[3] = {"SET", "operr:k", "v"};
        uint32_t lens[3] = {3, 7, 1};
        valkey_rdma_reply_t rep;
        int rc = valkey_rdma_cmd_exec(eng, 3, argv, lens, &rep);
        CHECK(rc == VALKEY_RDMA_FFM_OK, "cmd_exec returns OK for server error reply");
        CHECK(rep.type == VK_REPLY_ERROR && rep.ptr != NULL && strstr((const char *)rep.ptr, op_tokens[i]) != NULL,
              "operational server error preserves server message");
        CHECK(valkey_rdma_engine_is_connected(eng) == 1, "operational server error must keep connection connected");
        CHECK(valkey_rdma_cmd_ping(eng) == VALKEY_RDMA_FFM_OK, "connection remains synchronized after server error");
    }
    /* Typed helper also maps OOM/MISCONF to VALKEY_RDMA_FFM_SERVER_ERR */
    {
        const char *inj_oom[] = {"FAKE", "REDIRECT", "OOM command not allowed when used memory > 'maxmemory'.", "SET", "1"};
        fake_cmd(ctl, 5, inj_oom);
        CHECK(valkey_rdma_cmd_set(eng, "operr:typed", 11, "v", 1, 0, VK_SET_FLAG_NONE) == VALKEY_RDMA_FFM_SERVER_ERR,
              "typed cmd_set maps OOM to VALKEY_RDMA_FFM_SERVER_ERR");
        CHECK(strstr(valkey_rdma_engine_last_error(eng), "OOM") != NULL, "last_error preserves OOM message");
        CHECK(valkey_rdma_cmd_ping(eng) == VALKEY_RDMA_FFM_OK, "connection healthy after typed SERVER_ERR");
    }

    /* 2. CLUSTERDOWN transient recovery and permanent exhaustion on Valkey Cluster */
    char port_s[16], seed_ep[64];
    snprintf(port_s, sizeof(port_s), "%d", port);
    snprintf(seed_ep, sizeof(seed_ep), "127.0.0.1:%d", port);
    const char *set_slots[] = {"FAKE", "SET_CLUSTER_SLOTS", "0", "16383", "127.0.0.1", port_s};
    fake_cmd(ctl, 6, set_slots);

    valkey_rdma_cluster_t *cl = valkey_rdma_cluster_connect_ex(
        seed_ep, 65536, 2000, 1000, 0, 0, VALKEY_TRANSPORT_TCP, 0, NULL, NULL, err, sizeof(err));
    CHECK(cl != NULL, err);
    {
        const char *cd2[] = {"FAKE", "REDIRECT", "CLUSTERDOWN The cluster is down", "GET", "2"};
        fake_cmd(ctl, 5, cd2);
        const char *s1[] = {"SET", "cd:k", "alive"};
        fake_cmd(ctl, 3, s1);
        const void *vp = NULL;
        uint32_t vl = 0;
        int rc = valkey_rdma_cluster_get(cl, "cd:k", 4, &vp, &vl);
        CHECK(rc == 1 && vp != NULL && vl == 5 && memcmp(vp, "alive", 5) == 0,
              "Cluster recovered after transient CLUSTERDOWN");
        valkey_rdma_buffer_free((void *)vp);

        const char *cd_perm[] = {"FAKE", "REDIRECT", "CLUSTERDOWN Hash slot not served", "GET", "20"};
        fake_cmd(ctl, 5, cd_perm);
        vp = NULL;
        vl = 0;
        rc = valkey_rdma_cluster_get(cl, "cd:k", 4, &vp, &vl);
        CHECK(rc < 0, "Permanent CLUSTERDOWN fails cleanly after retry budget");
        valkey_rdma_buffer_free((void *)vp);
        const char *clr[] = {"FAKE", "CLEAR_FAULTS"};
        fake_cmd(ctl, 2, clr);
    }
    valkey_rdma_cluster_close(cl);

    /* 3. Unsolicited RESP3 invalidate push interleaved with pipelined batch on a regular data connection */
    {
        const void *h3[2] = {"HELLO", "3"};
        uint32_t h3l[2] = {5, 1};
        valkey_rdma_reply_t rep;
        CHECK(valkey_rdma_cmd_exec(eng, 2, h3, h3l, &rep) == VALKEY_RDMA_FFM_OK, "HELLO 3 on data conn");
        const void *trk[6] = {"CLIENT", "TRACKING", "ON", "BCAST", "PREFIX", "inter:"};
        uint32_t trkl[6] = {6, 8, 2, 5, 6, 6};
        CHECK(valkey_rdma_cmd_exec(eng, 6, trk, trkl, &rep) == VALKEY_RDMA_FFM_OK, "CLIENT TRACKING BCAST on data conn");
        /* Trigger unsolicited invalidation push into eng's RX stream before eng executes a pipelined batch */
        const char *mut[] = {"SET", "inter:k1", "v-new"};
        fake_cmd(ctl, 3, mut);
        usleep(30000);
        valkey_rdma_batch_reset(eng);
        CHECK(valkey_rdma_batch_add_ping(eng) == VALKEY_RDMA_FFM_OK, "batch ping");
        CHECK(valkey_rdma_batch_add_get(eng, "inter:k1", 8) == VALKEY_RDMA_FFM_OK, "batch get");
        CHECK(valkey_rdma_batch_add_set(eng, "inter:k2", 8, "v2", 2) == VALKEY_RDMA_FFM_OK, "batch set");
        valkey_rdma_reply_t breps[3];
        CHECK(valkey_rdma_batch_exec(eng, breps, 3) == 3, "batch with interleaved RESP3 push returned 3 replies");
        CHECK(breps[0].type == VK_REPLY_STRING && breps[0].str_len == 4 && memcmp(breps[0].ptr, "PONG", 4) == 0,
              "batch[0] == PONG despite interleaved push");
        CHECK(breps[1].type == VK_REPLY_STRING && breps[1].str_len == 5 && memcmp(breps[1].ptr, "v-new", 5) == 0,
              "batch[1] == v-new despite interleaved push");
        CHECK(breps[2].type == VK_REPLY_STRING && breps[2].str_len == 2 && memcmp(breps[2].ptr, "OK", 2) == 0,
              "batch[2] == OK despite interleaved push");
    }

    valkey_rdma_engine_close(eng);
    valkey_rdma_engine_close(ctl);
    kill(srv, SIGTERM);
    waitpid(srv, NULL, 0);

    /* 4. TLS mid-stream stall hitting io_timeout + TLS APPLY_AND_DROP retry safety */
    if (valkey_rdma_tls_is_available()) {
        char cert_dir[] = "/tmp/zettuce_c_tlsfault_XXXXXX";
        CHECK(mkdtemp(cert_dir) != NULL, "mkdtemp tlsfault");
        pid_t gen_pid = fork();
        CHECK(gen_pid >= 0, "fork gen_test_certs");
        if (gen_pid == 0) {
            const char *gen = access("../tests/gen_test_certs.py", R_OK) == 0
                                  ? "../tests/gen_test_certs.py"
                                  : "./tests/gen_test_certs.py";
            execlp("python3", "python3", gen, cert_dir, (char *)NULL);
            _exit(127);
        }
        int ws = 0;
        CHECK(waitpid(gen_pid, &ws, 0) == gen_pid && WIFEXITED(ws) && WEXITSTATUS(ws) == 0, "gen_test_certs");

        char ca_crt[256], srv_crt[256], srv_key[256];
        snprintf(ca_crt, sizeof(ca_crt), "%s/ca.crt", cert_dir);
        snprintf(srv_crt, sizeof(srv_crt), "%s/server.crt", cert_dir);
        snprintf(srv_key, sizeof(srv_key), "%s/server.key", cert_dir);

        int tls_port = 0;
        pid_t tls_srv = spawn_fake_resp_server_tls(&tls_port, srv_crt, srv_key, NULL, NULL);

        valkey_rdma_tls_config_t cfg;
        memset(&cfg, 0, sizeof(cfg));
        cfg.enabled = 1;
        cfg.verify_mode = VK_TLS_VERIFY_FULL;
        cfg.min_version = VK_TLS_VERSION_1_2;
        cfg.ca_cert_file = ca_crt;

        valkey_rdma_engine_t *teng = valkey_rdma_engine_connect_tls(
            "127.0.0.1", tls_port, NULL, 65536, 2000, 180, 0, 0, VALKEY_TRANSPORT_TCP, tls_port, &cfg, err, sizeof(err));
        CHECK(teng != NULL, err);
        valkey_rdma_engine_t *tctl = valkey_rdma_engine_connect_tls(
            "127.0.0.1", tls_port, NULL, 65536, 2000, 1500, 0, 0, VALKEY_TRANSPORT_TCP, tls_port, &cfg, err, sizeof(err));
        CHECK(tctl != NULL, err);
        CHECK(valkey_rdma_cmd_set(tctl, "tlsf:k", 6, "ok", 2, 0, VK_SET_FLAG_NONE) == 1, "TLS seed");

        /* Mid-stream TLS delay > io_timeout_ms (180ms) must fail cleanly without hanging and reconnect on next call */
        const char *delay_get[] = {"FAKE", "DELAY_REPLY", "1500", "GET", "1"};
        fake_cmd(tctl, 5, delay_get);
        const void *vp = NULL;
        uint32_t vl = 0;
        int64_t t0 = test_now_ms();
        int grc = valkey_rdma_cmd_get(teng, "tlsf:k", 6, &vp, &vl);
        int64_t elapsed = test_now_ms() - t0;
        CHECK(grc < 0, "TLS delayed reply timed out");
        CHECK(elapsed < 1200, "TLS io_timeout respected (did not hang)");
        const char *clr[] = {"FAKE", "CLEAR_FAULTS"};
        fake_cmd(tctl, 2, clr);
        CHECK(valkey_rdma_engine_reconnect(teng) == VALKEY_RDMA_FFM_OK, "TLS reconnect after timeout");
        CHECK(valkey_rdma_cmd_get(teng, "tlsf:k", 6, &vp, &vl) == 1 && vl == 2 && memcmp(vp, "ok", 2) == 0,
              "TLS GET recovered after timeout + reconnect");

        /* TLS APPLY_AND_DROP on write must NOT double-apply under SAFE_ONLY */
        CHECK(valkey_rdma_engine_set_retry_policy(teng, VK_RETRY_SAFE_ONLY, 2, 10) == VALKEY_RDMA_FFM_OK,
              "set SAFE_ONLY on TLS engine");
        const char *ad_incr[] = {"FAKE", "APPLY_AND_DROP", "INCR", "1"};
        fake_cmd(tctl, 4, ad_incr);
        int64_t newv = 0;
        CHECK(valkey_rdma_cmd_incrby(teng, "tlsf:cnt", 8, 1, &newv) != VALKEY_RDMA_FFM_OK,
              "TLS APPLY_AND_DROP on INCR fails under SAFE_ONLY");
        CHECK(valkey_rdma_cmd_get(tctl, "tlsf:cnt", 8, &vp, &vl) == 1 && vl == 1 && memcmp(vp, "1", 1) == 0,
              "TLS INCR applied exactly once (no duplicate retry)");

        valkey_rdma_engine_close(teng);
        valkey_rdma_engine_close(tctl);
        kill(tls_srv, SIGTERM);
        waitpid(tls_srv, NULL, 0);
        char rm_cmd[320];
        snprintf(rm_cmd, sizeof(rm_cmd), "rm -rf %s", cert_dir);
        int rm_rc = system(rm_cmd);
        (void)rm_rc;
    }

    printf("  [PASS] test_server_operational_errors_and_tls_faults (OOM/MISCONF/BUSY/MAXCLIENTS/MASTERDOWN/CROSSSLOT, CLUSTERDOWN, RESP3 push-interleave, TLS stall/drop)\n");
}

int main(void) {
    printf("=== Zettuce-C Accuracy & Fault-Injection Test Suite ===\n");
    test_abi_layouts();
    test_crc16_exhaustive();
    test_tcp_transport_session_replay_and_metrics();
    test_unix_socket_transport();

    int fake_port = 0;
    pid_t fake_srv = spawn_fake_resp_server(&fake_port);
    test_ce1_dead_on_failed_write_and_bad_reply(fake_port);
    test_ce2_leftover_batch_bytes(fake_port);
    test_ce3_oversized_64bit_cmd(fake_port);
    test_ce5_single_io_timeout(fake_port);
    test_ce6_locale_independent_double(fake_port);
    test_ce7_session_state_tracking(fake_port);
    test_ce8_arbitrary_length_credentials_and_seeds(fake_port);
    test_ce9_unix_backlog_retry();
    test_ce10_tcp_src_addr_bind_error(fake_port);
    test_rt2_cluster_retry_policy(fake_port);
    test_cl1_cluster_thread_safety_stress(fake_port);
    test_lc1_interrupt_wakes_blocking_calls(fake_port);
    test_se4_se6_expiry_and_sentinel_auth(fake_port);
    test_phase7_client_bugs_cb1_cb2_cb3(fake_port);
    test_c_optimization_regressions(fake_port);
    kill(fake_srv, SIGTERM);
    waitpid(fake_srv, NULL, 0);

    test_cl2_empty_and_null_hosts();
    test_cl3_topology_refresh_pruning_and_ask_tryagain();
    test_pf4_cluster_per_node_concurrency();
    test_tls_mtls_and_credential_rotation();
    test_cluster_read_from_replicas();
    test_sentinel_live_watcher_and_replicas();
    test_phase3_cluster_scaling();
    test_phase4_resp3_poll_push();
    test_server_operational_errors_and_tls_faults();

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
