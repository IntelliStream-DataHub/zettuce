/*-------------------------------------------------------------------------
 *
 * rdma_c_bench.c
 *      Pure C baseline latency and throughput benchmark for libvalkey_rdma_ffm.
 *
 * BIG PICTURE
 * -----------
 * Measures raw C client performance over Valkey-over-RDMA using the exact same
 * zero-copy tx_acquire / tx_commit / rx_poll / rx_consume ABI that Java's
 * RdmaFastConnection calls through the FFM API. Comparing rdma_c_bench against
 * RdmaBenchmarkRunner directly isolates the JVM + FFM overhead from the
 * underlying HCA / wire latency.
 *
 * Usage:
 *   rdma_c_bench <host> <port> [iterations=50000] [pipeline=1]
 *
 *-------------------------------------------------------------------------
 */
#define _GNU_SOURCE
#include "valkey_rdma_ffm.h"

#include <arpa/inet.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>

static inline int64_t now_ns(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (int64_t)ts.tv_sec * 1000000000LL + (int64_t)ts.tv_nsec;
}

static int cmp_i64(const void *a, const void *b) {
    int64_t va = *(const int64_t *)a;
    int64_t vb = *(const int64_t *)b;
    return (va > vb) - (va < vb);
}

static int send_zero_copy(valkey_rdma_conn_t *conn, const char *cmd, uint32_t len) {
    void *ptr = NULL;
    int64_t avail = valkey_rdma_tx_acquire(conn, &ptr, 5000);
    if (avail < (int64_t)len) {
        return valkey_rdma_write(conn, cmd, len, 5000) == (int64_t)len ? 0 : -1;
    }
    memcpy(ptr, cmd, len);
    return valkey_rdma_tx_commit(conn, len) == VALKEY_RDMA_FFM_OK ? 0 : -1;
}

static int wait_for_bytes(valkey_rdma_conn_t *conn, uint32_t expected) {
    uint32_t got = 0;
    while (got < expected) {
        int64_t avail = valkey_rdma_rx_poll(conn);
        if (avail < 0) return -1;
        if (avail == 0) continue;
        uint32_t take = (uint32_t)avail;
        if (take > expected - got) take = expected - got;
        if (valkey_rdma_rx_consume(conn, take) != VALKEY_RDMA_FFM_OK) return -1;
        got += take;
    }
    return 0;
}

static int run_tcp_bench(const char *host, int port, int iters, int pipe) {
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) return 1;
    int one = 1;
    setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));

    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_port = htons((uint16_t)port);
    inet_pton(AF_INET, host, &addr.sin_addr);
    if (connect(fd, (struct sockaddr *)&addr, sizeof(addr)) != 0) {
        perror("TCP connect");
        close(fd);
        return 1;
    }

    const char *ping_cmd = "*1\r\n$4\r\nPING\r\n";
    const size_t ping_len = 14;
    const size_t pong_len = 7;

    char *send_buf = malloc(ping_len * (size_t)pipe);
    for (int p = 0; p < pipe; p++) memcpy(send_buf + p * ping_len, ping_cmd, ping_len);
    char recv_buf[4096];

    for (int i = 0; i < 2000; i++) {
        if (send(fd, ping_cmd, ping_len, 0) != (ssize_t)ping_len) return 1;
        size_t got = 0;
        while (got < pong_len) {
            ssize_t r = recv(fd, recv_buf, pong_len - got, 0);
            if (r <= 0) return 1;
            got += (size_t)r;
        }
    }

    int batches = iters / pipe;
    int64_t *lats = malloc((size_t)batches * sizeof(int64_t));
    size_t send_bytes = ping_len * (size_t)pipe;
    size_t expect_bytes = pong_len * (size_t)pipe;

    int64_t total_start = now_ns();
    for (int b = 0; b < batches; b++) {
        int64_t t0 = now_ns();
        size_t sent = 0;
        while (sent < send_bytes) {
            ssize_t w = send(fd, send_buf + sent, send_bytes - sent, 0);
            if (w <= 0) return 1;
            sent += (size_t)w;
        }
        size_t got = 0;
        while (got < expect_bytes) {
            ssize_t r = recv(fd, recv_buf, expect_bytes - got, 0);
            if (r <= 0) return 1;
            got += (size_t)r;
        }
        lats[b] = now_ns() - t0;
    }
    int64_t total_ns = now_ns() - total_start;

    qsort(lats, (size_t)batches, sizeof(int64_t), cmp_i64);
    double ops_sec = (double)(batches * pipe) / ((double)total_ns / 1e9);
    printf("C TCP Benchmark (iters=%d, pipeline=%d):\n", batches * pipe, pipe);
    printf("  Throughput : %.0f ops/sec\n", ops_sec);
    printf("  Latency p50: %.2f us\n", lats[(size_t)(batches * 0.50)] / 1000.0);
    printf("  Latency p95: %.2f us\n", lats[(size_t)(batches * 0.95)] / 1000.0);
    printf("  Latency p99: %.2f us\n", lats[(size_t)(batches * 0.99)] / 1000.0);
    printf("  Latency min: %.2f us  max: %.2f us\n", lats[0] / 1000.0, lats[batches - 1] / 1000.0);

    free(lats);
    free(send_buf);
    close(fd);
    return 0;
}

int main(int argc, char **argv) {
    if (argc < 3) {
        fprintf(stderr, "Usage: %s <host> <port> [iterations] [pipeline] [--tcp]\n", argv[0]);
        return 1;
    }
    const char *host = argv[1];
    int port = atoi(argv[2]);
    int iters = argc >= 4 ? atoi(argv[3]) : 50000;
    int pipe = argc >= 5 ? atoi(argv[4]) : 1;
    for (int i = 3; i < argc; i++) {
        if (strcmp(argv[i], "--tcp") == 0) {
            return run_tcp_bench(host, port, iters, pipe);
        }
    }

    char err[256] = {0};
    valkey_rdma_conn_t *conn = valkey_rdma_connect(host, port, NULL, 0, 5000, 1, err, sizeof(err));
    if (!conn) {
        fprintf(stderr, "Connect failed: %s\n", err);
        return 1;
    }

    const char *ping_cmd = "*1\r\n$4\r\nPING\r\n";
    const uint32_t ping_len = (uint32_t)strlen(ping_cmd);
    const uint32_t pong_len = 7; /* "+PONG\r\n" */

    /* Warmup */
    for (int i = 0; i < 2000; i++) {
        if (send_zero_copy(conn, ping_cmd, ping_len) != 0 || wait_for_bytes(conn, pong_len) != 0) {
            fprintf(stderr, "Warmup failed: %s\n", valkey_rdma_last_error(conn));
            valkey_rdma_close(conn);
            return 1;
        }
    }

    int batches = iters / pipe;
    int64_t *lats = malloc((size_t)batches * sizeof(int64_t));

    int64_t total_start = now_ns();
    for (int b = 0; b < batches; b++) {
        int64_t t0 = now_ns();
        for (int p = 0; p < pipe; p++) {
            if (send_zero_copy(conn, ping_cmd, ping_len) != 0) {
                fprintf(stderr, "Send failed at %d\n", b);
                return 1;
            }
        }
        if (wait_for_bytes(conn, pong_len * (uint32_t)pipe) != 0) {
            fprintf(stderr, "Recv failed at %d\n", b);
            return 1;
        }
        lats[b] = now_ns() - t0;
    }
    int64_t total_ns = now_ns() - total_start;

    qsort(lats, (size_t)batches, sizeof(int64_t), cmp_i64);
    double ops_sec = (double)(batches * pipe) / ((double)total_ns / 1e9);
    printf("C RDMA Benchmark (iters=%d, pipeline=%d):\n", batches * pipe, pipe);
    printf("  Throughput : %.0f ops/sec\n", ops_sec);
    printf("  Latency p50: %.2f us\n", lats[(size_t)(batches * 0.50)] / 1000.0);
    printf("  Latency p95: %.2f us\n", lats[(size_t)(batches * 0.95)] / 1000.0);
    printf("  Latency p99: %.2f us\n", lats[(size_t)(batches * 0.99)] / 1000.0);
    printf("  Latency min: %.2f us  max: %.2f us\n", lats[0] / 1000.0, lats[batches - 1] / 1000.0);

    free(lats);
    valkey_rdma_close(conn);
    return 0;
}
