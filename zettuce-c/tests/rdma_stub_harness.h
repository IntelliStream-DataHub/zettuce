/*-------------------------------------------------------------------------
 *
 * rdma_stub_harness.h
 *      In-process stub Completion Queue (CQ) harness for testing the RDMA
 *      receive & stateful RESP reader paths without RDMA hardware (TH-2/TH-3).
 *
 * BIG PICTURE
 * -----------
 * Includes valkey_rdma_ffm.c and valkey_rdma_resp.c directly in the test
 * translation unit and constructs a real valkey_rdma_conn_t +
 * valkey_rdma_engine_t wired to a stub ibv_context whose ops.poll_cq,
 * ops.req_notify_cq, ops.post_recv, and ops.post_send callbacks simulate an
 * RDMA HCA delivering RDMA_WRITE_WITH_IMM completions into conn->recv_buf.
 *
 * Invariants verified:
 *   - Every RegisterXferMemory (opcode 3) control send emitted on RX buffer
 *     wrap is counted and its control slot is reclaimed via IBV_WC_SEND.
 *   - Real epoll_fd + eventfd are allocated so timeout paths (valkey_rdma_rx_wait)
 *     exercise genuine epoll_wait deadlines.
 *   - All buffers and FDs are freed cleanly so ASan/UBSan/LSan pass with 0 leaks.
 *
 *-------------------------------------------------------------------------
 */
#ifndef ZETTUCE_RDMA_STUB_HARNESS_H
#define ZETTUCE_RDMA_STUB_HARNESS_H

#include "../src/valkey_rdma_ffm.c"
#include "../src/valkey_rdma_resp.c"

typedef struct stub_rx_chunk {
    const uint8_t *data;
    uint32_t len;
} stub_rx_chunk_t;

typedef struct rdma_stub_ctx {
    struct ibv_context ibv_ctx;
    struct ibv_cq cq;
    struct ibv_qp qp;
    struct ibv_mr recv_mr;
    struct ibv_mr cmd_mr;
    struct ibv_mr send_mr;

    valkey_rdma_conn_t *conn;
    valkey_rdma_engine_t *eng;

    /* Scripted RX stream fed chunk-by-chunk through stub_poll_cq */
    const uint8_t *stream;
    size_t stream_len;
    size_t stream_pos;

    /* Optional fixed chunk schedule; if chunk_count == 0, uses max_chunk_size */
    const uint32_t *chunk_sizes;
    size_t chunk_count;
    size_t chunk_idx;
    uint32_t max_chunk_size;

    /* Stop delivering after stop_at_stream_pos bytes (simulates stalled peer) */
    size_t stop_at_stream_pos;
    int deliver_eof_at_end;

    /* Pending IBV_WC_SEND completions for control commands (reclaims cmd_buf slots) */
    uint64_t pending_send_wr_ids[VK_RDMA_MAX_WQE];
    uint32_t pending_send_head;
    uint32_t pending_send_tail;

    /* Counters for assertions */
    uint64_t poll_cq_calls;
    uint64_t post_recv_calls;
    uint64_t post_send_calls;
    uint64_t register_xfer_calls;
    uint32_t recv_wr_cursor;
} rdma_stub_ctx_t;

static rdma_stub_ctx_t *g_stub_active = NULL;

/*
 * stub_req_notify_cq
 *      Stub CQ event-notification arm callback; returns success immediately.
 */
static int stub_req_notify_cq(struct ibv_cq *cq, int solicited_only) {
    (void)cq;
    (void)solicited_only;
    return 0;
}

/*
 * stub_post_recv
 *      Stub RQ replenish callback; counts batched ibv_post_recv() doorbells.
 */
static int stub_post_recv(struct ibv_qp *qp, struct ibv_recv_wr *wr, struct ibv_recv_wr **bad_wr) {
    (void)qp;
    (void)wr;
    if (bad_wr) {
        *bad_wr = NULL;
    }
    if (g_stub_active) {
        g_stub_active->post_recv_calls++;
    }
    return 0;
}

/*
 * stub_post_send
 *      Stub SQ doorbell callback; tracks RegisterXferMemory control frames and
 *      enqueues synthetic IBV_WC_SEND completions so control slots are reclaimed.
 */
static int stub_post_send(struct ibv_qp *qp, struct ibv_send_wr *wr, struct ibv_send_wr **bad_wr) {
    (void)qp;
    if (bad_wr) {
        *bad_wr = NULL;
    }
    rdma_stub_ctx_t *s = g_stub_active;
    if (!s) {
        return -1;
    }
    s->post_send_calls++;
    if (wr->opcode == IBV_WR_SEND && wr->sg_list && wr->num_sge == 1) {
        const valkey_rdma_cmd_t *cmd = (const valkey_rdma_cmd_t *)(uintptr_t)wr->sg_list[0].addr;
        if (cmd && ntohs(cmd->keepalive.opcode) == VK_RDMA_OP_REGISTER_XFER_MEMORY) {
            s->register_xfer_calls++;
        }
        uint32_t next_tail = (s->pending_send_tail + 1U) % VK_RDMA_MAX_WQE;
        if (next_tail != s->pending_send_head) {
            s->pending_send_wr_ids[s->pending_send_tail] = wr->wr_id;
            s->pending_send_tail = next_tail;
        }
    }
    return 0;
}

/*
 * stub_poll_cq
 *      Stub CQ drain callback; reclaims sent control WRs and copies the next
 *      scripted byte chunk into conn->recv_buf + rx_offset as an
 *      IBV_WC_RECV_RDMA_WITH_IMM completion.
 */
static int stub_poll_cq(struct ibv_cq *cq, int num_entries, struct ibv_wc *wc) {
    (void)cq;
    rdma_stub_ctx_t *s = g_stub_active;
    if (!s || !s->conn || num_entries <= 0) {
        return 0;
    }
    s->poll_cq_calls++;

    int produced = 0;

    /* Reclaim any sent control WRs first */
    while (produced < num_entries && s->pending_send_head != s->pending_send_tail) {
        memset(&wc[produced], 0, sizeof(wc[produced]));
        wc[produced].status = IBV_WC_SUCCESS;
        wc[produced].opcode = IBV_WC_SEND;
        wc[produced].wr_id = s->pending_send_wr_ids[s->pending_send_head];
        s->pending_send_head = (s->pending_send_head + 1U) % VK_RDMA_MAX_WQE;
        produced++;
    }

    if (produced >= num_entries) {
        return produced;
    }

    size_t limit = s->stop_at_stream_pos < s->stream_len ? s->stop_at_stream_pos : s->stream_len;
    if (s->stream_pos < limit) {
        uint32_t rx_space = s->conn->state.recv_length - s->conn->state.rx_offset;
        if (rx_space > 0) {
            size_t avail_stream = limit - s->stream_pos;
            uint32_t want;
            if (s->chunk_sizes && s->chunk_idx < s->chunk_count) {
                want = s->chunk_sizes[s->chunk_idx++];
                if (want == 0) {
                    want = 1;
                }
            } else {
                want = s->max_chunk_size > 0 ? s->max_chunk_size : rx_space;
            }
            if ((size_t)want > avail_stream) {
                want = (uint32_t)avail_stream;
            }
            if (want > rx_space) {
                want = rx_space;
            }
            if (want > 0) {
                memcpy(s->conn->recv_buf + s->conn->state.rx_offset, s->stream + s->stream_pos, want);
                s->stream_pos += want;

                memset(&wc[produced], 0, sizeof(wc[produced]));
                wc[produced].status = IBV_WC_SUCCESS;
                wc[produced].opcode = IBV_WC_RECV_RDMA_WITH_IMM;
                wc[produced].imm_data = htonl(want);
                wc[produced].wr_id = s->recv_wr_cursor++ % VK_RDMA_MAX_WQE;
                produced++;
            }
        }
    } else if (s->deliver_eof_at_end && s->stream_pos >= s->stream_len && s->conn->state.connected) {
        memset(&wc[produced], 0, sizeof(wc[produced]));
        wc[produced].status = IBV_WC_WR_FLUSH_ERR;
        wc[produced].opcode = IBV_WC_RECV_RDMA_WITH_IMM;
        produced++;
    }

    return produced;
}

/*
 * rdma_stub_init
 *      Allocate and wire a valkey_rdma_conn_t + valkey_rdma_engine_t backed by
 *      the stub ibv_context and real epoll_fd / eventfd descriptors.
 */
static int rdma_stub_init(rdma_stub_ctx_t *s, uint32_t rx_buf_size, int32_t io_timeout_ms) {
    memset(s, 0, sizeof(*s));

    s->ibv_ctx.ops.poll_cq = stub_poll_cq;
    s->ibv_ctx.ops.req_notify_cq = stub_req_notify_cq;
    s->ibv_ctx.ops.post_recv = stub_post_recv;
    s->ibv_ctx.ops.post_send = stub_post_send;

    s->cq.context = &s->ibv_ctx;
    s->qp.context = &s->ibv_ctx;
    s->recv_mr.rkey = 0x11223344U;
    s->cmd_mr.lkey = 0x55667788U;
    s->send_mr.lkey = 0x99AABBCCU;

    valkey_rdma_conn_t *conn = calloc(1, sizeof(*conn));
    if (!conn) {
        return -1;
    }
    conn->transport = VALKEY_TRANSPORT_RDMA;
    conn->tcp_fd = -1;
#if VK_HAVE_IO_URING
    conn->uring_fd = -1;
#endif
    conn->qp = &s->qp;
    conn->cq = &s->cq;
    conn->recv_mr = &s->recv_mr;
    conn->cmd_mr = &s->cmd_mr;
    conn->send_mr = &s->send_mr;
    conn->max_inline_data = 256;

    conn->epoll_fd = epoll_create1(EPOLL_CLOEXEC);
    conn->evfd = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
    if (conn->epoll_fd < 0 || conn->evfd < 0 || epoll_add_fd(conn->epoll_fd, conn->evfd) != 0) {
        if (conn->epoll_fd >= 0) close(conn->epoll_fd);
        if (conn->evfd >= 0) close(conn->evfd);
        free(conn);
        return -1;
    }

    if (posix_memalign((void **)&conn->recv_buf, 4096, rx_buf_size) != 0) {
        close(conn->epoll_fd);
        close(conn->evfd);
        free(conn);
        return -1;
    }
    memset(conn->recv_buf, 0, rx_buf_size);

    size_t cmd_bytes = sizeof(valkey_rdma_cmd_t) * VK_RDMA_MAX_WQE * 2;
    if (posix_memalign((void **)&conn->cmd_buf, 4096, cmd_bytes) != 0) {
        free(conn->recv_buf);
        close(conn->epoll_fd);
        close(conn->evfd);
        free(conn);
        return -1;
    }
    memset(conn->cmd_buf, 0, cmd_bytes);
    for (int i = VK_RDMA_MAX_WQE; i < VK_RDMA_MAX_WQE * 2; i++) {
        conn->cmd_buf[i].keepalive.opcode = VK_RDMA_INVALID_OPCODE;
    }

    conn->recv_wrs = calloc(VK_RDMA_MAX_WQE, sizeof(struct ibv_recv_wr));
    conn->recv_sges = calloc(VK_RDMA_MAX_WQE, sizeof(struct ibv_sge));
    if (!conn->recv_wrs || !conn->recv_sges) {
        free(conn->recv_wrs);
        free(conn->recv_sges);
        free(conn->cmd_buf);
        free(conn->recv_buf);
        close(conn->epoll_fd);
        close(conn->evfd);
        free(conn);
        return -1;
    }

    conn->state.recv_length = rx_buf_size;
    conn->state.rx_offset = 0;
    conn->state.recv_offset = 0;
    conn->state.connected = 1;
    conn->state.rx_generation = 1;

    valkey_rdma_engine_t *eng = calloc(1, sizeof(*eng));
    if (!eng) {
        free(conn->recv_wrs);
        free(conn->recv_sges);
        free(conn->cmd_buf);
        free(conn->recv_buf);
        close(conn->epoll_fd);
        close(conn->evfd);
        free(conn);
        return -1;
    }
    eng->conn = conn;
    eng->io_timeout_ms = io_timeout_ms;
    eng->busy_poll = 0;
    eng->spin_us = 0;
    eng->transport = VALKEY_TRANSPORT_RDMA;
    eng->rx_buf_size = rx_buf_size;
    eng->arena_head = arena_chunk_new(INITIAL_ARENA_CAP);
    eng->arena_cur = eng->arena_head;
    if (!eng->arena_head) {
        free(eng);
        free(conn->recv_wrs);
        free(conn->recv_sges);
        free(conn->cmd_buf);
        free(conn->recv_buf);
        close(conn->epoll_fd);
        close(conn->evfd);
        free(conn);
        return -1;
    }

    s->conn = conn;
    s->eng = eng;
    g_stub_active = s;
    return 0;
}

/*
 * rdma_stub_set_stream
 *      Configure the scripted RX byte stream and default max chunk size.
 */
static void rdma_stub_set_stream(rdma_stub_ctx_t *s,
                                 const uint8_t *data,
                                 size_t len,
                                 uint32_t max_chunk_size) {
    s->stream = data;
    s->stream_len = len;
    s->stream_pos = 0;
    s->stop_at_stream_pos = len;
    s->chunk_sizes = NULL;
    s->chunk_count = 0;
    s->chunk_idx = 0;
    s->max_chunk_size = max_chunk_size;
    s->deliver_eof_at_end = 0;
}

/*
 * rdma_stub_destroy
 *      Release all stub engine, connection, DMA buffer, and FD resources.
 */
static void rdma_stub_destroy(rdma_stub_ctx_t *s) {
    if (g_stub_active == s) {
        g_stub_active = NULL;
    }
    if (s->eng) {
        s->eng->conn = NULL;
        valkey_rdma_engine_close(s->eng);
        s->eng = NULL;
    }
    if (s->conn) {
        if (s->conn->epoll_fd >= 0) close(s->conn->epoll_fd);
        if (s->conn->evfd >= 0) close(s->conn->evfd);
        free(s->conn->recv_wrs);
        free(s->conn->recv_sges);
        free(s->conn->cmd_buf);
        free(s->conn->recv_buf);
        free(s->conn->send_buf);
        free(s->conn);
        s->conn = NULL;
    }
}

#endif /* ZETTUCE_RDMA_STUB_HARNESS_H */
