/*-------------------------------------------------------------------------
 *
 * valkey_rdma_ffm.c
 *      High-performance Valkey-over-RDMA C client library for Java FFM.
 *
 * BIG PICTURE
 * -----------
 * This module implements the client side of the Valkey-over-RDMA stream
 * transport (wire-compatible with Valkey 8.0+ src/rdma.c and libvalkey's
 * rdma.c) and exposes a zero-copy, handle-oriented C ABI consumed from Java
 * via the Foreign Function & Memory (FFM) API (JEP 454).
 *
 * Key performance design choices:
 *   1. Cache-Line-Aligned Shared State Header (valkey_rdma_state_t):
 *      Placed at offset 0 of valkey_rdma_conn_t so Java reads tx/rx cursors
 *      and advances non-wrapping recv_offset directly from L1 cache via a
 *      64-byte MemorySegment without crossing the FFM boundary.
 *   2. Hot/Cold Field Separation:
 *      The QP pointer, CQ pointer, pre-populated tx_wr / tx_sge templates,
 *      inline threshold, and recv repost batch counters sit in the cache lines
 *      immediately following `state`. Cold CM/epoll/error fields live at the
 *      tail of the struct.
 *   3. Batched Receive WR Replenishment (VK_RDMA_RECV_REPOST_BATCH = 64):
 *      With RQ depth 1024, calling ibv_post_recv() on every single incoming
 *      RDMA_WRITE_WITH_IMM wastes ~150-300 ns per reply on RX MMIO doorbells.
 *      Instead, we pre-build one ibv_recv_wr + ibv_sge per cmd_buf receive
 *      slot, link consumed WRs onto a local singly-linked batch list, and
 *      ring the RX doorbell once every 64 completions.
 *   4. Fused TX + Bounded CQ Spin (valkey_rdma_tx_commit_and_poll):
 *      Posts the RDMA_WRITE_WITH_IMM doorbell and immediately begins polling
 *      the CQ inside the same FFM downcall, reducing a complete Valkey
 *      round-trip from 7 FFM calls (plus ~100 spin crossings) down to ONE.
 *   5. Inline Sends (IBV_SEND_INLINE):
 *      Small commands (<= max_inline_data, typically 256 B) are copied inline
 *      into the HCA WQE, saving a PCIe DMA read round-trip.
 *
 *-------------------------------------------------------------------------
 */

#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include "valkey_rdma_ffm.h"
#include "rdma_cma_compat.h"

#include <arpa/inet.h>
#include <dlfcn.h>
#include <endian.h>
#include <errno.h>
#include <fcntl.h>
#include <infiniband/verbs.h>
/*
 * Modern libibverbs headers define ibv_reg_mr as a macro expanding to
 * __ibv_reg_mr(..., __builtin_constant_p(...)). Undefine it so we can store
 * and invoke the real shared-library symbol through g_syms.ibv_reg_mr.
 */
#ifdef ibv_reg_mr
#undef ibv_reg_mr
#endif
#include <limits.h>
#include <netdb.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <pthread.h>
#include <signal.h>
#include <stdarg.h>
#include <stdatomic.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/epoll.h>
#include <sys/eventfd.h>
#include <sys/mman.h>
#include <sys/socket.h>
#include <sys/syscall.h>
#include <sys/types.h>
#include <sys/un.h>
#include <time.h>
#include <unistd.h>

#if defined(__linux__) && defined(__NR_io_uring_setup) && defined(__NR_io_uring_enter)
#include <linux/io_uring.h>
#define VK_HAVE_IO_URING 1
#else
#define VK_HAVE_IO_URING 0
#endif

#if defined(__x86_64__) || defined(__i386__)
#include <immintrin.h>
#define CPU_RELAX() _mm_pause()
#elif defined(__aarch64__)
#define CPU_RELAX() __asm__ __volatile__("yield" ::: "memory")
#else
#define CPU_RELAX() ((void)0)
#endif

#ifndef LIKELY
#define LIKELY(x)   __builtin_expect(!!(x), 1)
#endif
#ifndef UNLIKELY
#define UNLIKELY(x) __builtin_expect(!!(x), 0)
#endif

/*-------------------------------------------------------------------------
 * Valkey-over-RDMA Wire Protocol Structures
 *-------------------------------------------------------------------------
 */

typedef struct valkey_rdma_feature {
    uint16_t opcode;
    uint16_t select;
    uint8_t rsvd[20];
    uint64_t features;
} valkey_rdma_feature_t;

typedef struct valkey_rdma_keepalive {
    uint16_t opcode;
    uint8_t rsvd[30];
} valkey_rdma_keepalive_t;

typedef struct valkey_rdma_memory {
    uint16_t opcode;
    uint8_t rsvd[14];
    uint64_t addr;
    uint32_t length;
    uint32_t key;
} valkey_rdma_memory_t;

typedef union valkey_rdma_cmd {
    valkey_rdma_feature_t feature;
    valkey_rdma_keepalive_t keepalive;
    valkey_rdma_memory_t memory;
} valkey_rdma_cmd_t;

_Static_assert(sizeof(valkey_rdma_cmd_t) == 32, "valkey_rdma_cmd_t must be 32 bytes");
_Static_assert(sizeof(valkey_rdma_state_t) == 64, "valkey_rdma_state_t must be 64 bytes");

typedef enum valkey_rdma_opcode {
    VK_RDMA_OP_GET_SERVER_FEATURE = 0,
    VK_RDMA_OP_SET_CLIENT_FEATURE = 1,
    VK_RDMA_OP_KEEPALIVE = 2,
    VK_RDMA_OP_REGISTER_XFER_MEMORY = 3,
} valkey_rdma_opcode_t;

/*
 * Queue & batching tuning constants:
 *   VK_RDMA_MAX_WQE           - Send/Recv queue depth (matches Valkey's rdma.c).
 *   VK_RDMA_RECV_REPOST_BATCH - Re-post consumed receive WRs in batches of 64
 *                               (always leaving >= 960 WRs posted in the RQ).
 *   VK_RDMA_INVALID_OPCODE    - Sentinel marking a free control-send cmd_buf slot.
 *   VK_RDMA_CQ_BATCH          - Max CQ completions harvested per ibv_poll_cq call.
 *   VK_RDMA_SIGNAL_MASK       - Request IBV_SEND_SIGNALED every 64 RDMA writes.
 *   VK_RDMA_DESIRED_INLINE    - Desired max_inline_data in bytes.
 */
#define VK_RDMA_MAX_WQE           1024
#define VK_RDMA_RECV_REPOST_BATCH 64U
#define VK_RDMA_INVALID_OPCODE    0xffff
#define VK_RDMA_CQ_BATCH          32
#define VK_RDMA_SIGNAL_MASK       63U
#define VK_RDMA_DESIRED_INLINE    256U
#define VK_RDMA_MAX_REMOTE_TX_LEN (64U * 1024U * 1024U)

/*-------------------------------------------------------------------------
 * Dynamic Symbol Table for librdmacm.so.1 & libibverbs.so.1
 *-------------------------------------------------------------------------
 */

static struct {
    struct rdma_event_channel *(*rdma_create_event_channel)(void);
    void (*rdma_destroy_event_channel)(struct rdma_event_channel *channel);
    int (*rdma_create_id)(struct rdma_event_channel *channel, struct rdma_cm_id **id, void *context, enum rdma_port_space ps);
    int (*rdma_create_qp)(struct rdma_cm_id *id, struct ibv_pd *pd, struct ibv_qp_init_attr *qp_init_attr);
    int (*rdma_destroy_id)(struct rdma_cm_id *id);
    int (*rdma_bind_addr)(struct rdma_cm_id *id, struct sockaddr *addr);
    int (*rdma_resolve_addr)(struct rdma_cm_id *id, struct sockaddr *src_addr, struct sockaddr *dst_addr, int timeout_ms);
    int (*rdma_resolve_route)(struct rdma_cm_id *id, int timeout_ms);
    int (*rdma_connect)(struct rdma_cm_id *id, struct rdma_conn_param *conn_param);
    int (*rdma_disconnect)(struct rdma_cm_id *id);
    int (*rdma_get_cm_event)(struct rdma_event_channel *channel, struct rdma_cm_event **event);
    int (*rdma_ack_cm_event)(struct rdma_cm_event *event);
    int (*rdma_getaddrinfo)(const char *node, const char *service, const struct rdma_addrinfo *hints, struct rdma_addrinfo **res);
    void (*rdma_freeaddrinfo)(struct rdma_addrinfo *res);
    const char *(*rdma_event_str)(enum rdma_cm_event_type event);

    struct ibv_pd *(*ibv_alloc_pd)(struct ibv_context *context);
    int (*ibv_dealloc_pd)(struct ibv_pd *pd);
    struct ibv_comp_channel *(*ibv_create_comp_channel)(struct ibv_context *context);
    int (*ibv_destroy_comp_channel)(struct ibv_comp_channel *channel);
    struct ibv_cq *(*ibv_create_cq)(struct ibv_context *context, int cqe, void *cq_context, struct ibv_comp_channel *channel, int comp_vector);
    int (*ibv_destroy_cq)(struct ibv_cq *cq);
    struct ibv_mr *(*ibv_reg_mr)(struct ibv_pd *pd, void *addr, size_t length, int access);
    int (*ibv_dereg_mr)(struct ibv_mr *mr);
    int (*ibv_get_cq_event)(struct ibv_comp_channel *channel, struct ibv_cq **cq, void **cq_context);
    void (*ibv_ack_cq_events)(struct ibv_cq *cq, unsigned int nevents);
    int (*ibv_destroy_qp)(struct ibv_qp *qp);
} g_syms;

static pthread_mutex_t g_init_mu = PTHREAD_MUTEX_INITIALIZER;
static int g_init_state = 0;
static void *g_rdmacm_handle = NULL;
static void *g_ibverbs_handle = NULL;

#define LOAD_SYM(handle, field)                                    \
    do {                                                           \
        void *sym_ = dlsym((handle), #field);                      \
        if (!sym_) {                                               \
            return -1;                                             \
        }                                                          \
        *(void **)(&g_syms.field) = sym_;                          \
    } while (0)

static int load_rdma_libs_locked(void) {
    if (g_init_state == 1) {
        return VALKEY_RDMA_FFM_OK;
    }

    const char *rdmacm_names[] = {"librdmacm.so.1", "librdmacm.so", NULL};
    const char *verbs_names[] = {"libibverbs.so.1", "libibverbs.so", NULL};

    for (int i = 0; !g_rdmacm_handle && rdmacm_names[i]; i++) {
        g_rdmacm_handle = dlopen(rdmacm_names[i], RTLD_NOW | RTLD_LOCAL);
    }
    for (int i = 0; !g_ibverbs_handle && verbs_names[i]; i++) {
        g_ibverbs_handle = dlopen(verbs_names[i], RTLD_NOW | RTLD_LOCAL);
    }

    if (!g_rdmacm_handle || !g_ibverbs_handle) {
        g_init_state = -1;
        return VALKEY_RDMA_FFM_UNAVAIL;
    }

    LOAD_SYM(g_rdmacm_handle, rdma_create_event_channel);
    LOAD_SYM(g_rdmacm_handle, rdma_destroy_event_channel);
    LOAD_SYM(g_rdmacm_handle, rdma_create_id);
    LOAD_SYM(g_rdmacm_handle, rdma_create_qp);
    LOAD_SYM(g_rdmacm_handle, rdma_destroy_id);
    LOAD_SYM(g_rdmacm_handle, rdma_bind_addr);
    LOAD_SYM(g_rdmacm_handle, rdma_resolve_addr);
    LOAD_SYM(g_rdmacm_handle, rdma_resolve_route);
    LOAD_SYM(g_rdmacm_handle, rdma_connect);
    LOAD_SYM(g_rdmacm_handle, rdma_disconnect);
    LOAD_SYM(g_rdmacm_handle, rdma_get_cm_event);
    LOAD_SYM(g_rdmacm_handle, rdma_ack_cm_event);
    LOAD_SYM(g_rdmacm_handle, rdma_getaddrinfo);
    LOAD_SYM(g_rdmacm_handle, rdma_freeaddrinfo);
    LOAD_SYM(g_rdmacm_handle, rdma_event_str);

    LOAD_SYM(g_ibverbs_handle, ibv_alloc_pd);
    LOAD_SYM(g_ibverbs_handle, ibv_dealloc_pd);
    LOAD_SYM(g_ibverbs_handle, ibv_create_comp_channel);
    LOAD_SYM(g_ibverbs_handle, ibv_destroy_comp_channel);
    LOAD_SYM(g_ibverbs_handle, ibv_create_cq);
    LOAD_SYM(g_ibverbs_handle, ibv_destroy_cq);
    LOAD_SYM(g_ibverbs_handle, ibv_reg_mr);
    LOAD_SYM(g_ibverbs_handle, ibv_dereg_mr);
    LOAD_SYM(g_ibverbs_handle, ibv_get_cq_event);
    LOAD_SYM(g_ibverbs_handle, ibv_ack_cq_events);
    LOAD_SYM(g_ibverbs_handle, ibv_destroy_qp);

    g_init_state = 1;
    return VALKEY_RDMA_FFM_OK;
}

int32_t valkey_rdma_init(void) {
    pthread_mutex_lock(&g_init_mu);
    int32_t rc = load_rdma_libs_locked();
    pthread_mutex_unlock(&g_init_mu);
    return rc;
}

int32_t valkey_rdma_is_available(void) {
    if (g_init_state == 0) {
        valkey_rdma_init();
    }
    return g_init_state == 1 ? 1 : 0;
}

/*-------------------------------------------------------------------------
 * Runtime OpenSSL dlopen Loader for TCP TLS/mTLS (TLS-1)
 *
 * Loads libssl.so.4 / libcrypto.so.4 (falling back to .so.3, .so.1.1, and .so)
 * lazily only when TLS is requested, keeping zero link-time OpenSSL dependency.
 *-------------------------------------------------------------------------
 */

typedef struct vk_ssl_ctx_st vk_ssl_ctx_t;
typedef struct vk_ssl_st vk_ssl_t;
typedef struct vk_ssl_method_st vk_ssl_method_t;
typedef struct vk_x509_verify_param_st vk_x509_verify_param_t;

#define VK_SSL_FILETYPE_PEM                    1
#define VK_SSL_VERIFY_NONE                     0x00
#define VK_SSL_VERIFY_PEER                     0x01
#define VK_SSL_CTRL_MODE                       33
#define VK_SSL_CTRL_SET_TLSEXT_HOSTNAME        55
#define VK_SSL_CTRL_SET_MIN_PROTO_VERSION      123
#define VK_SSL_MODE_ENABLE_PARTIAL_WRITE       0x00000001L
#define VK_SSL_MODE_ACCEPT_MOVING_WRITE_BUFFER 0x00000002L
#define VK_TLSEXT_NAMETYPE_HOST_NAME           0L
#define VK_SSL_ERROR_NONE                      0
#define VK_SSL_ERROR_SSL                       1
#define VK_SSL_ERROR_WANT_READ                 2
#define VK_SSL_ERROR_WANT_WRITE                3
#define VK_SSL_ERROR_SYSCALL                   5
#define VK_SSL_ERROR_ZERO_RETURN               6

typedef struct vk_tls_syms {
    const vk_ssl_method_t *(*TLS_client_method)(void);
    vk_ssl_ctx_t *(*SSL_CTX_new)(const vk_ssl_method_t *meth);
    void (*SSL_CTX_free)(vk_ssl_ctx_t *ctx);
    long (*SSL_CTX_ctrl)(vk_ssl_ctx_t *ctx, int cmd, long larg, void *parg);
    void (*SSL_CTX_set_verify)(vk_ssl_ctx_t *ctx, int mode, int (*cb)(int, void *));
    int (*SSL_CTX_set_default_verify_paths)(vk_ssl_ctx_t *ctx);
    int (*SSL_CTX_load_verify_locations)(vk_ssl_ctx_t *ctx, const char *ca_file, const char *ca_path);
    int (*SSL_CTX_use_certificate_chain_file)(vk_ssl_ctx_t *ctx, const char *file);
    int (*SSL_CTX_use_PrivateKey_file)(vk_ssl_ctx_t *ctx, const char *file, int type);
    void (*SSL_CTX_set_default_passwd_cb)(vk_ssl_ctx_t *ctx, int (*cb)(char *, int, int, void *));
    int (*SSL_CTX_check_private_key)(const vk_ssl_ctx_t *ctx);
    vk_ssl_t *(*SSL_new)(vk_ssl_ctx_t *ctx);
    void (*SSL_free)(vk_ssl_t *ssl);
    int (*SSL_set_fd)(vk_ssl_t *ssl, int fd);
    long (*SSL_ctrl)(vk_ssl_t *ssl, int cmd, long larg, void *parg);
    int (*SSL_set1_host)(vk_ssl_t *ssl, const char *hostname);
    vk_x509_verify_param_t *(*SSL_get0_param)(vk_ssl_t *ssl);
    int (*SSL_connect)(vk_ssl_t *ssl);
    int (*SSL_read)(vk_ssl_t *ssl, void *buf, int num);
    int (*SSL_write)(vk_ssl_t *ssl, const void *buf, int num);
    int (*SSL_shutdown)(vk_ssl_t *ssl);
    int (*SSL_get_error)(const vk_ssl_t *ssl, int ret_code);
    int (*X509_VERIFY_PARAM_set1_ip_asc)(vk_x509_verify_param_t *param, const char *ipasc);
    unsigned long (*ERR_get_error)(void);
    void (*ERR_error_string_n)(unsigned long e, char *buf, size_t len);
    void (*ERR_clear_error)(void);
} vk_tls_syms_t;

static pthread_mutex_t g_tls_init_mu = PTHREAD_MUTEX_INITIALIZER;
static int g_tls_init_state = 0; /* 0 = uninitialized, 1 = loaded, -1 = unavailable */
static void *g_libssl_handle = NULL;
static void *g_libcrypto_handle = NULL;
static vk_tls_syms_t g_tls;

#define LOAD_TLS_SYM(handle, name)                                     \
    do {                                                               \
        void *sym__ = dlsym((handle), #name);                          \
        if (!sym__) {                                                  \
            goto fail;                                                 \
        }                                                              \
        memcpy(&g_tls.name, &sym__, sizeof(sym__));                    \
    } while (0)

static int32_t load_tls_libs_locked(void) {
    if (g_tls_init_state == 1) {
        return VALKEY_RDMA_FFM_OK;
    }
    if (g_tls_init_state == -1) {
        return VALKEY_RDMA_FFM_UNAVAIL;
    }

    /* Always pair libssl and libcrypto from the same SONAME major version so
     * structs (X509_VERIFY_PARAM*) and thread error queues never cross versions. */
    static const struct {
        const char *ssl;
        const char *crypto;
    } pairs[] = {
        { "libssl.so.4", "libcrypto.so.4" },
        { "libssl.so.3", "libcrypto.so.3" },
        { "libssl.so.1.1", "libcrypto.so.1.1" },
        { "libssl.so", "libcrypto.so" },
    };

    for (size_t i = 0; i < sizeof(pairs) / sizeof(pairs[0]); i++) {
        void *hc = dlopen(pairs[i].crypto, RTLD_NOW | RTLD_LOCAL);
        if (!hc) {
            continue;
        }
        void *hs = dlopen(pairs[i].ssl, RTLD_NOW | RTLD_LOCAL);
        if (!hs) {
            dlclose(hc);
            continue;
        }
        g_libcrypto_handle = hc;
        g_libssl_handle = hs;
        break;
    }
    if (!g_libssl_handle || !g_libcrypto_handle) {
        goto fail;
    }

    LOAD_TLS_SYM(g_libssl_handle, TLS_client_method);
    LOAD_TLS_SYM(g_libssl_handle, SSL_CTX_new);
    LOAD_TLS_SYM(g_libssl_handle, SSL_CTX_free);
    LOAD_TLS_SYM(g_libssl_handle, SSL_CTX_ctrl);
    LOAD_TLS_SYM(g_libssl_handle, SSL_CTX_set_verify);
    LOAD_TLS_SYM(g_libssl_handle, SSL_CTX_set_default_verify_paths);
    LOAD_TLS_SYM(g_libssl_handle, SSL_CTX_load_verify_locations);
    LOAD_TLS_SYM(g_libssl_handle, SSL_CTX_use_certificate_chain_file);
    LOAD_TLS_SYM(g_libssl_handle, SSL_CTX_use_PrivateKey_file);
    LOAD_TLS_SYM(g_libssl_handle, SSL_CTX_set_default_passwd_cb);
    LOAD_TLS_SYM(g_libssl_handle, SSL_CTX_check_private_key);
    LOAD_TLS_SYM(g_libssl_handle, SSL_new);
    LOAD_TLS_SYM(g_libssl_handle, SSL_free);
    LOAD_TLS_SYM(g_libssl_handle, SSL_set_fd);
    LOAD_TLS_SYM(g_libssl_handle, SSL_ctrl);
    LOAD_TLS_SYM(g_libssl_handle, SSL_set1_host);
    LOAD_TLS_SYM(g_libssl_handle, SSL_get0_param);
    LOAD_TLS_SYM(g_libssl_handle, SSL_connect);
    LOAD_TLS_SYM(g_libssl_handle, SSL_read);
    LOAD_TLS_SYM(g_libssl_handle, SSL_write);
    LOAD_TLS_SYM(g_libssl_handle, SSL_shutdown);
    LOAD_TLS_SYM(g_libssl_handle, SSL_get_error);
    LOAD_TLS_SYM(g_libcrypto_handle, X509_VERIFY_PARAM_set1_ip_asc);
    LOAD_TLS_SYM(g_libcrypto_handle, ERR_get_error);
    LOAD_TLS_SYM(g_libcrypto_handle, ERR_error_string_n);
    LOAD_TLS_SYM(g_libcrypto_handle, ERR_clear_error);

    g_tls_init_state = 1;
    return VALKEY_RDMA_FFM_OK;

fail:
    if (g_libssl_handle) {
        dlclose(g_libssl_handle);
        g_libssl_handle = NULL;
    }
    if (g_libcrypto_handle) {
        dlclose(g_libcrypto_handle);
        g_libcrypto_handle = NULL;
    }
    memset(&g_tls, 0, sizeof(g_tls));
    g_tls_init_state = -1;
    return VALKEY_RDMA_FFM_UNAVAIL;
}

#undef LOAD_TLS_SYM

static int32_t ensure_tls_loaded(void) {
    pthread_mutex_lock(&g_tls_init_mu);
    int32_t rc = load_tls_libs_locked();
    pthread_mutex_unlock(&g_tls_init_mu);
    return rc;
}

int32_t valkey_rdma_tls_is_available(void) {
    return ensure_tls_loaded() == VALKEY_RDMA_FFM_OK ? 1 : 0;
}

static void format_tls_error(char *out, size_t out_len, const char *prefix) {
    unsigned long err = (g_tls_init_state == 1 && g_tls.ERR_get_error) ? g_tls.ERR_get_error() : 0UL;
    if (err != 0UL && g_tls.ERR_error_string_n) {
        char ossl_buf[192];
        memset(ossl_buf, 0, sizeof(ossl_buf));
        g_tls.ERR_error_string_n(err, ossl_buf, sizeof(ossl_buf));
        snprintf(out, out_len, "%s: %s", prefix, ossl_buf);
    } else {
        snprintf(out, out_len, "%s", prefix);
    }
}

static int is_ip_literal(const char *host) {
    if (!host || host[0] == '\0') {
        return 0;
    }
    struct in_addr a4;
    struct in6_addr a6;
    return inet_pton(AF_INET, host, &a4) == 1 || inet_pton(AF_INET6, host, &a6) == 1;
}

/*-------------------------------------------------------------------------
 * Per-Connection State (Hot/Cold Cache-Line Partitioned)
 *-------------------------------------------------------------------------
 */

struct valkey_rdma_conn {
    /* Cache line 0: Public 64-byte state header mapped directly by Java FFM. */
    valkey_rdma_state_t state;

    /* Cache lines 1-3: Hot data-path verbs handles, buffers, and WR templates. */
    int transport;              /* VALKEY_TRANSPORT_RDMA (0) or VALKEY_TRANSPORT_TCP (1) */
    int tcp_fd;                 /* Active TCP socket fd when transport == TCP, else -1 */
    struct ibv_qp *qp;
    struct ibv_cq *cq;
    uint8_t *send_buf;
    uint8_t *recv_buf;
    uint64_t remote_tx_addr;
    uint32_t tx_rkey;
    uint32_t max_inline_data;
    uint32_t send_ops;
    uint32_t pending_signaled;
    int busy_poll;
    int evfd;
    int32_t io_timeout_ms;
    _Atomic int interrupted;

    /* Pre-initialized TX work request template (only 5 fields updated per send). */
    struct ibv_sge tx_sge;
    struct ibv_send_wr tx_wr;

    /* Batched receive WR replenishment list (flushed every 64 completions). */
    struct ibv_recv_wr *repost_head;
    struct ibv_recv_wr *repost_tail;
    uint32_t repost_count;
    uint32_t cmd_send_cursor;

    /* Cold management, MR, metrics, and control-plane fields. */
    uint64_t m_tx_bytes;
    uint64_t m_rx_bytes;
    uint64_t m_tx_ops;
    uint64_t m_rx_wraps;
    uint64_t m_cq_errors;
    struct rdma_cm_id *cm_id;
    struct rdma_event_channel *cm_channel;
    struct ibv_comp_channel *comp_channel;
    struct ibv_pd *pd;
    int epoll_fd;
    uint32_t send_length;

    struct ibv_mr *send_mr;
    struct ibv_mr *recv_mr;
    valkey_rdma_cmd_t *cmd_buf;
    struct ibv_mr *cmd_mr;

    /* Optional OpenSSL TLS state when connected over TLS-TCP (TLS-1). */
    vk_ssl_ctx_t *ssl_ctx;
    vk_ssl_t *ssl;
    int tls_want_write;

    /* Pre-built receive WRs/SGEs indexed 0..VK_RDMA_MAX_WQE-1 (zero per-packet init). */
    struct ibv_recv_wr *recv_wrs;
    struct ibv_sge *recv_sges;

#if VK_HAVE_IO_URING
    /* Zero-dependency Linux io_uring state for TCP transport (cold relative to RDMA). */
    int uring_fd;
    int uring_fixed_file;
    int uring_ext_arg;
    void *uring_sq_ptr;
    size_t uring_sq_ring_sz;
    void *uring_cq_ptr;
    size_t uring_cq_ring_sz;
    struct io_uring_sqe *uring_sqes;
    size_t uring_sqes_sz;
    _Atomic uint32_t *uring_sq_head;
    _Atomic uint32_t *uring_sq_tail;
    uint32_t uring_sq_mask;
    _Atomic uint32_t *uring_cq_head;
    _Atomic uint32_t *uring_cq_tail;
    uint32_t uring_cq_mask;
    struct io_uring_cqe *uring_cqes;
#endif

    char last_error[256];
};

static inline int64_t monotonic_us(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (int64_t)ts.tv_sec * 1000000LL + (int64_t)(ts.tv_nsec / 1000LL);
}

static inline int64_t monotonic_ms(void) {
    return monotonic_us() / 1000LL;
}

static void conn_set_error(valkey_rdma_conn_t *conn, const char *fmt, ...) {
    if (!conn) {
        return;
    }
    va_list ap;
    va_start(ap, fmt);
    vsnprintf(conn->last_error, sizeof(conn->last_error), fmt, ap);
    va_end(ap);
}

static void copy_err_buf(char *err_buf, uint32_t err_buf_len, const char *msg) {
    if (err_buf && err_buf_len > 0 && msg) {
        snprintf(err_buf, err_buf_len, "%s", msg);
    }
}

static int set_fd_nonblock(int fd) {
    int flags = fcntl(fd, F_GETFL);
    if (flags < 0) {
        return -1;
    }
    if (fcntl(fd, F_SETFL, flags | O_NONBLOCK) < 0) {
        return -1;
    }
    return 0;
}

/*
 * epoll_add_fd
 *      Register an FD into the connection's internal epoll instance using
 *      level-triggered mode (EPOLLIN).
 *
 * Level-triggered mode is critical when conn->epoll_fd is nested inside an
 * outer valkey_rdma_selector_t epoll FD (used by Netty's RdmaEventLoop):
 * because every handler (handle_comp_channel, handle_cm_events, eventfd_ack)
 * drains its FD completely to EAGAIN, level-triggered mode guarantees that a
 * completion arriving during a userspace spin can never cause a missed edge
 * and stall selector_poll().
 */
static int epoll_add_fd(int epfd, int fd) {
    struct epoll_event ev;
    memset(&ev, 0, sizeof(ev));
    ev.events = EPOLLIN;
    ev.data.fd = fd;
    return epoll_ctl(epfd, EPOLL_CTL_ADD, fd, &ev);
}

static inline void eventfd_kick(int evfd) {
    uint64_t u = 1;
    ssize_t r = write(evfd, &u, sizeof(u));
    (void)r;
}

static inline void eventfd_ack(int evfd) {
    uint64_t u = 0;
    ssize_t r = read(evfd, &u, sizeof(u));
    (void)r;
}

/*
 * flush_recv_repost
 *      Post all accumulated consumed receive WRs to the QP in a single
 *      linked-list ibv_post_recv() doorbell.
 */
static inline int flush_recv_repost(valkey_rdma_conn_t *conn) {
    if (LIKELY(conn->repost_count == 0)) {
        return VALKEY_RDMA_FFM_OK;
    }
    struct ibv_recv_wr *bad_wr = NULL;
    int rc = ibv_post_recv(conn->qp, conn->repost_head, &bad_wr);
    conn->repost_head = NULL;
    conn->repost_tail = NULL;
    conn->repost_count = 0;
    return LIKELY(rc == 0) ? VALKEY_RDMA_FFM_OK : VALKEY_RDMA_FFM_ERR;
}

/*
 * enqueue_recv_repost
 *      Append a pre-built receive WR (identified by its slot index 0..MAX_WQE-1)
 *      to the deferred repost batch, flushing once VK_RDMA_RECV_REPOST_BATCH
 *      WRs have accumulated.
 */
static inline int enqueue_recv_repost(valkey_rdma_conn_t *conn, uint32_t slot_idx) {
    struct ibv_recv_wr *wr = &conn->recv_wrs[slot_idx];
    wr->next = NULL;
    if (conn->repost_tail) {
        conn->repost_tail->next = wr;
    } else {
        conn->repost_head = wr;
    }
    conn->repost_tail = wr;
    if (UNLIKELY(++conn->repost_count >= VK_RDMA_RECV_REPOST_BATCH)) {
        return flush_recv_repost(conn);
    }
    return VALKEY_RDMA_FFM_OK;
}

static void destroy_io_buffers(valkey_rdma_conn_t *conn) {
    if (conn->recv_mr) {
        g_syms.ibv_dereg_mr(conn->recv_mr);
        conn->recv_mr = NULL;
    }
    free(conn->recv_buf);
    conn->recv_buf = NULL;

    if (conn->send_mr) {
        g_syms.ibv_dereg_mr(conn->send_mr);
        conn->send_mr = NULL;
    }
    free(conn->send_buf);
    conn->send_buf = NULL;
    conn->send_length = 0;

    if (conn->cmd_mr) {
        g_syms.ibv_dereg_mr(conn->cmd_mr);
        conn->cmd_mr = NULL;
    }
    free(conn->cmd_buf);
    conn->cmd_buf = NULL;

    free(conn->recv_wrs);
    conn->recv_wrs = NULL;
    free(conn->recv_sges);
    conn->recv_sges = NULL;
    conn->repost_head = NULL;
    conn->repost_tail = NULL;
    conn->repost_count = 0;
}

/*
 * setup_io_buffers
 *      Allocate page-aligned control and RX MRs, pre-build all 1024 receive
 *      WR/SGE structs, and post them to the RQ in a single batched call.
 */
static int setup_io_buffers(valkey_rdma_conn_t *conn, uint32_t rx_buf_size) {
    size_t cmd_bytes = sizeof(valkey_rdma_cmd_t) * VK_RDMA_MAX_WQE * 2;
    if (posix_memalign((void **)&conn->cmd_buf, 4096, cmd_bytes) != 0) {
        conn_set_error(conn, "RDMA: failed to allocate cmd buffer");
        return VALKEY_RDMA_FFM_ERR;
    }
    memset(conn->cmd_buf, 0, cmd_bytes);

    conn->recv_wrs = calloc(VK_RDMA_MAX_WQE, sizeof(struct ibv_recv_wr));
    conn->recv_sges = calloc(VK_RDMA_MAX_WQE, sizeof(struct ibv_sge));
    if (!conn->recv_wrs || !conn->recv_sges) {
        conn_set_error(conn, "RDMA: failed to allocate recv WR arrays");
        goto fail;
    }

    conn->cmd_mr = g_syms.ibv_reg_mr(conn->pd, conn->cmd_buf, cmd_bytes, IBV_ACCESS_LOCAL_WRITE);
    if (!conn->cmd_mr) {
        conn_set_error(conn, "RDMA: ibv_reg_mr(cmd_buf) failed: %s", strerror(errno));
        goto fail;
    }

    /*
     * Pre-initialize all 1024 receive WRs and link them into a single chain
     * for initial posting. Store slot index (0..1023) in wr_id so poll_cq_drain
     * can index both cmd_buf[idx] and recv_wrs[idx] in O(1).
     */
    for (uint32_t i = 0; i < VK_RDMA_MAX_WQE; i++) {
        conn->recv_sges[i].addr = (uint64_t)(uintptr_t)(conn->cmd_buf + i);
        conn->recv_sges[i].length = sizeof(valkey_rdma_cmd_t);
        conn->recv_sges[i].lkey = conn->cmd_mr->lkey;

        conn->recv_wrs[i].wr_id = (uint64_t)i;
        conn->recv_wrs[i].sg_list = &conn->recv_sges[i];
        conn->recv_wrs[i].num_sge = 1;
        conn->recv_wrs[i].next = (i + 1U < VK_RDMA_MAX_WQE) ? &conn->recv_wrs[i + 1U] : NULL;
    }

    struct ibv_recv_wr *bad_wr = NULL;
    if (ibv_post_recv(conn->qp, &conn->recv_wrs[0], &bad_wr) != 0) {
        conn_set_error(conn, "RDMA: initial batched ibv_post_recv failed");
        goto fail;
    }

    for (int i = VK_RDMA_MAX_WQE; i < VK_RDMA_MAX_WQE * 2; i++) {
        conn->cmd_buf[i].keepalive.opcode = VK_RDMA_INVALID_OPCODE;
    }

    uint32_t rx_len = rx_buf_size > 0 ? rx_buf_size : VALKEY_RDMA_DEFAULT_RX_LEN;
    if (posix_memalign((void **)&conn->recv_buf, 4096, rx_len) != 0) {
        conn_set_error(conn, "RDMA: failed to allocate RX buffer (%u bytes)", rx_len);
        goto fail;
    }
    memset(conn->recv_buf, 0, rx_len);
    conn->state.recv_length = rx_len;
    conn->state.rx_generation++;

    int rx_access = IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_READ | IBV_ACCESS_REMOTE_WRITE;
    conn->recv_mr = g_syms.ibv_reg_mr(conn->pd, conn->recv_buf, rx_len, rx_access);
    if (!conn->recv_mr) {
        conn_set_error(conn, "RDMA: ibv_reg_mr(recv_buf) failed: %s", strerror(errno));
        goto fail;
    }

    return VALKEY_RDMA_FFM_OK;

fail:
    destroy_io_buffers(conn);
    return VALKEY_RDMA_FFM_ERR;
}

static void init_tx_wr_template(valkey_rdma_conn_t *conn) {
    conn->tx_sge.lkey = conn->send_mr->lkey;

    memset(&conn->tx_wr, 0, sizeof(conn->tx_wr));
    conn->tx_wr.wr_id = 0;
    conn->tx_wr.next = NULL;
    conn->tx_wr.sg_list = &conn->tx_sge;
    conn->tx_wr.num_sge = 1;
    conn->tx_wr.opcode = IBV_WR_RDMA_WRITE_WITH_IMM;
    conn->tx_wr.wr.rdma.rkey = conn->tx_rkey;
}

static int adjust_send_buf(valkey_rdma_conn_t *conn, uint32_t length) {
    if (LIKELY(length == conn->send_length && conn->send_buf != NULL)) {
        /* Update rkey in the pre-populated TX WR template in case peer rotated MR. */
        conn->tx_wr.wr.rdma.rkey = conn->tx_rkey;
        return VALKEY_RDMA_FFM_OK;
    }

    if (conn->send_mr) {
        g_syms.ibv_dereg_mr(conn->send_mr);
        conn->send_mr = NULL;
    }
    free(conn->send_buf);
    conn->send_buf = NULL;
    conn->send_length = 0;

    if (posix_memalign((void **)&conn->send_buf, 4096, length) != 0) {
        conn_set_error(conn, "RDMA: failed to allocate TX buffer (%u bytes)", length);
        return VALKEY_RDMA_FFM_ERR;
    }
    memset(conn->send_buf, 0, length);

    /*
     * Client send_buf is only read locally by our HCA for outbound
     * IBV_WR_RDMA_WRITE_WITH_IMM; never expose remote read/write permissions.
     */
    int access = IBV_ACCESS_LOCAL_WRITE;
    conn->send_mr = g_syms.ibv_reg_mr(conn->pd, conn->send_buf, length, access);
    if (!conn->send_mr) {
        conn_set_error(conn, "RDMA: ibv_reg_mr(send_buf) failed: %s", strerror(errno));
        free(conn->send_buf);
        conn->send_buf = NULL;
        return VALKEY_RDMA_FFM_ERR;
    }

    conn->send_length = length;
    conn->state.tx_generation++;
    init_tx_wr_template(conn);
    return VALKEY_RDMA_FFM_OK;
}

static int send_control_cmd(valkey_rdma_conn_t *conn, const valkey_rdma_cmd_t *cmd) {
    valkey_rdma_cmd_t *slot = NULL;
    for (int n = 0; n < VK_RDMA_MAX_WQE; n++) {
        uint32_t idx = VK_RDMA_MAX_WQE + ((conn->cmd_send_cursor + (uint32_t)n) % VK_RDMA_MAX_WQE);
        if (conn->cmd_buf[idx].keepalive.opcode == VK_RDMA_INVALID_OPCODE) {
            slot = &conn->cmd_buf[idx];
            conn->cmd_send_cursor = (conn->cmd_send_cursor + (uint32_t)n + 1U) % VK_RDMA_MAX_WQE;
            break;
        }
    }

    if (UNLIKELY(!slot)) {
        conn_set_error(conn, "RDMA: no free control command slots");
        return VALKEY_RDMA_FFM_ERR;
    }

    memcpy(slot, cmd, sizeof(valkey_rdma_cmd_t));

    struct ibv_sge sge;
    sge.addr = (uint64_t)(uintptr_t)slot;
    sge.length = sizeof(valkey_rdma_cmd_t);
    sge.lkey = conn->cmd_mr->lkey;

    struct ibv_send_wr wr;
    struct ibv_send_wr *bad_wr = NULL;
    memset(&wr, 0, sizeof(wr));
    wr.wr_id = (uint64_t)(uintptr_t)slot;
    wr.sg_list = &sge;
    wr.num_sge = 1;
    wr.opcode = IBV_WR_SEND;
    wr.send_flags = IBV_SEND_SIGNALED;
    if (sizeof(valkey_rdma_cmd_t) <= conn->max_inline_data) {
        wr.send_flags |= IBV_SEND_INLINE;
    }

    int rc = ibv_post_send(conn->qp, &wr, &bad_wr);
    if (UNLIKELY(rc != 0)) {
        slot->keepalive.opcode = VK_RDMA_INVALID_OPCODE;
        conn_set_error(conn, "RDMA: ibv_post_send(cmd) failed: %d", rc);
        return VALKEY_RDMA_FFM_ERR;
    }

    return VALKEY_RDMA_FFM_OK;
}

static int register_rx_memory(valkey_rdma_conn_t *conn) {
    valkey_rdma_cmd_t cmd;
    memset(&cmd, 0, sizeof(cmd));

    cmd.memory.opcode = htons(VK_RDMA_OP_REGISTER_XFER_MEMORY);
    cmd.memory.addr = htobe64((uint64_t)(uintptr_t)conn->recv_buf);
    cmd.memory.length = htonl(conn->state.recv_length);
    cmd.memory.key = htonl(conn->recv_mr->rkey);

    conn->state.rx_offset = 0;
    conn->state.recv_offset = 0;

    return send_control_cmd(conn, &cmd);
}

static int handle_recv_cmd(valkey_rdma_conn_t *conn, uint32_t slot_idx, uint32_t byte_len) {
    valkey_rdma_cmd_t *cmd = &conn->cmd_buf[slot_idx];
    if (UNLIKELY(byte_len != sizeof(valkey_rdma_cmd_t))) {
        conn_set_error(conn, "RDMA: corrupted control command length %u", byte_len);
        return VALKEY_RDMA_FFM_ERR;
    }

    uint16_t op = ntohs(cmd->keepalive.opcode);
    switch (op) {
    case VK_RDMA_OP_REGISTER_XFER_MEMORY: {
        uint64_t remote_addr = be64toh(cmd->memory.addr);
        uint32_t remote_len = ntohl(cmd->memory.length);
        uint32_t remote_key = ntohl(cmd->memory.key);
        if (UNLIKELY(remote_len == 0 || remote_len > VK_RDMA_MAX_REMOTE_TX_LEN)) {
            conn_set_error(conn, "RDMA: server advertised invalid TX buffer length %u", remote_len);
            return VALKEY_RDMA_FFM_ERR;
        }
        conn->remote_tx_addr = remote_addr;
        conn->state.tx_length = remote_len;
        conn->tx_rkey = remote_key;
        conn->state.tx_offset = 0;
        if (UNLIKELY(adjust_send_buf(conn, remote_len) != VALKEY_RDMA_FFM_OK)) {
            return VALKEY_RDMA_FFM_ERR;
        }
        break;
    }
    case VK_RDMA_OP_KEEPALIVE:
        break;
    default:
        conn_set_error(conn, "RDMA: unknown control opcode %u", op);
        return VALKEY_RDMA_FFM_ERR;
    }

    return enqueue_recv_repost(conn, slot_idx);
}

/*
 * poll_cq_drain
 *      Drain available completions from the CQ in userspace (no syscalls).
 *
 * Consumed receive WRs are queued onto the deferred batch list and posted
 * once every VK_RDMA_RECV_REPOST_BATCH (64) completions, removing the per-
 * packet ibv_post_recv() doorbell overhead from the latency critical path.
 */
static inline int poll_cq_drain(valkey_rdma_conn_t *conn) {
    struct ibv_wc wcs[VK_RDMA_CQ_BATCH];

    for (;;) {
        int n = ibv_poll_cq(conn->cq, VK_RDMA_CQ_BATCH, wcs);
        if (n == 0) {
            return VALKEY_RDMA_FFM_OK;
        }
        if (UNLIKELY(n < 0)) {
            conn->state.connected = 0;
            conn_set_error(conn, "RDMA: ibv_poll_cq failed");
            return VALKEY_RDMA_FFM_ERR;
        }

        for (int i = 0; i < n; i++) {
            struct ibv_wc *wc = &wcs[i];
            if (UNLIKELY(wc->status != IBV_WC_SUCCESS)) {
                conn->state.connected = 0;
                conn->m_cq_errors++;
                if (wc->status == IBV_WC_WR_FLUSH_ERR) {
                    conn_set_error(conn, "RDMA: connection closed (WR_FLUSH_ERR)");
                    return VALKEY_RDMA_FFM_EOF;
                }
                conn_set_error(conn, "RDMA: WC error status=%d opcode=%d", wc->status, wc->opcode);
                return VALKEY_RDMA_FFM_ERR;
            }

            if (LIKELY(wc->opcode == IBV_WC_RECV_RDMA_WITH_IMM)) {
                uint32_t data_len = ntohl(wc->imm_data);
                if (UNLIKELY(data_len > conn->state.recv_length - conn->state.rx_offset)) {
                    conn->state.connected = 0;
                    conn->m_cq_errors++;
                    conn_set_error(conn, "RDMA: RX buffer overflow (%u + %u > %u)",
                                   conn->state.rx_offset, data_len, conn->state.recv_length);
                    return VALKEY_RDMA_FFM_ERR;
                }
                conn->state.rx_offset += data_len;
                conn->m_rx_bytes += data_len;
                if (UNLIKELY(enqueue_recv_repost(conn, (uint32_t)wc->wr_id) != VALKEY_RDMA_FFM_OK)) {
                    conn->state.connected = 0;
                    conn_set_error(conn, "RDMA: batched repost recv failed");
                    return VALKEY_RDMA_FFM_ERR;
                }
            } else if (wc->opcode == IBV_WC_RECV) {
                if (UNLIKELY(handle_recv_cmd(conn, (uint32_t)wc->wr_id, wc->byte_len) != VALKEY_RDMA_FFM_OK)) {
                    conn->state.connected = 0;
                    return VALKEY_RDMA_FFM_ERR;
                }
            } else if (wc->opcode == IBV_WC_RDMA_WRITE) {
                if (conn->pending_signaled > 0) {
                    conn->pending_signaled--;
                }
            } else if (wc->opcode == IBV_WC_SEND) {
                valkey_rdma_cmd_t *cmd = (valkey_rdma_cmd_t *)(uintptr_t)wc->wr_id;
                cmd->keepalive.opcode = VK_RDMA_INVALID_OPCODE;
            } else {
                conn->state.connected = 0;
                conn_set_error(conn, "RDMA: unexpected WC opcode %d", wc->opcode);
                return VALKEY_RDMA_FFM_ERR;
            }
        }

        if (LIKELY(n < VK_RDMA_CQ_BATCH)) {
            return VALKEY_RDMA_FFM_OK;
        }
    }
}

static int handle_comp_channel(valkey_rdma_conn_t *conn) {
    struct ibv_cq *ev_cq = NULL;
    void *ev_ctx = NULL;
    unsigned int ack_count = 0;

    while (g_syms.ibv_get_cq_event(conn->comp_channel, &ev_cq, &ev_ctx) == 0) {
        ack_count++;
    }

    if (ack_count == 0 && errno != EAGAIN) {
        conn_set_error(conn, "RDMA: ibv_get_cq_event failed: %s", strerror(errno));
        return VALKEY_RDMA_FFM_ERR;
    }

    if (ack_count > 0) {
        g_syms.ibv_ack_cq_events(conn->cq, ack_count);
        if (ibv_req_notify_cq(conn->cq, 0) != 0) {
            conn->state.connected = 0;
            conn_set_error(conn, "RDMA: ibv_req_notify_cq failed");
            return VALKEY_RDMA_FFM_ERR;
        }
    }

    return poll_cq_drain(conn);
}

static int setup_qp_and_connect(valkey_rdma_conn_t *conn, struct rdma_cm_id *cm_id, uint32_t rx_buf_size) {
    conn->pd = g_syms.ibv_alloc_pd(cm_id->verbs);
    if (!conn->pd) {
        conn_set_error(conn, "RDMA: ibv_alloc_pd failed");
        return VALKEY_RDMA_FFM_ERR;
    }

    conn->comp_channel = g_syms.ibv_create_comp_channel(cm_id->verbs);
    if (!conn->comp_channel) {
        conn_set_error(conn, "RDMA: ibv_create_comp_channel failed");
        return VALKEY_RDMA_FFM_ERR;
    }

    if (set_fd_nonblock(conn->comp_channel->fd) != 0) {
        conn_set_error(conn, "RDMA: set comp_channel nonblock failed");
        return VALKEY_RDMA_FFM_ERR;
    }

    if (epoll_add_fd(conn->epoll_fd, conn->comp_channel->fd) != 0) {
        conn_set_error(conn, "RDMA: epoll_ctl(comp_channel) failed");
        return VALKEY_RDMA_FFM_ERR;
    }

    conn->cq = g_syms.ibv_create_cq(cm_id->verbs, VK_RDMA_MAX_WQE * 2, conn, conn->comp_channel, 0);
    if (!conn->cq) {
        conn_set_error(conn, "RDMA: ibv_create_cq failed");
        return VALKEY_RDMA_FFM_ERR;
    }

    if (ibv_req_notify_cq(conn->cq, 0) != 0) {
        conn_set_error(conn, "RDMA: ibv_req_notify_cq failed");
        return VALKEY_RDMA_FFM_ERR;
    }

    struct ibv_qp_init_attr qp_attr;
    memset(&qp_attr, 0, sizeof(qp_attr));
    qp_attr.send_cq = conn->cq;
    qp_attr.recv_cq = conn->cq;
    qp_attr.qp_type = IBV_QPT_RC;
    qp_attr.cap.max_send_wr = VK_RDMA_MAX_WQE;
    qp_attr.cap.max_recv_wr = VK_RDMA_MAX_WQE;
    qp_attr.cap.max_send_sge = 1;
    qp_attr.cap.max_recv_sge = 1;
    qp_attr.cap.max_inline_data = VK_RDMA_DESIRED_INLINE;

    if (g_syms.rdma_create_qp(cm_id, conn->pd, &qp_attr) != 0) {
        qp_attr.cap.max_inline_data = 0;
        if (g_syms.rdma_create_qp(cm_id, conn->pd, &qp_attr) != 0) {
            conn_set_error(conn, "RDMA: rdma_create_qp failed: %s", strerror(errno));
            return VALKEY_RDMA_FFM_ERR;
        }
    }
    conn->qp = cm_id->qp;
    conn->max_inline_data = qp_attr.cap.max_inline_data;

    if (setup_io_buffers(conn, rx_buf_size) != VALKEY_RDMA_FFM_OK) {
        return VALKEY_RDMA_FFM_ERR;
    }

    struct rdma_conn_param param;
    memset(&param, 0, sizeof(param));
    param.responder_resources = 1;
    param.initiator_depth = 1;
    param.retry_count = 7;
    param.rnr_retry_count = 7;

    if (g_syms.rdma_connect(cm_id, &param) != 0) {
        conn_set_error(conn, "RDMA: rdma_connect failed: %s", strerror(errno));
        return VALKEY_RDMA_FFM_ERR;
    }

    return VALKEY_RDMA_FFM_OK;
}

static int handle_cm_events(valkey_rdma_conn_t *conn, uint32_t rx_buf_size, int32_t route_timeout_ms) {
    struct rdma_cm_event *ev = NULL;
    int rc = VALKEY_RDMA_FFM_OK;

    while (g_syms.rdma_get_cm_event(conn->cm_channel, &ev) == 0) {
        enum rdma_cm_event_type type = ev->event;
        struct rdma_cm_id *id = ev->id;
        int status = ev->status;

        switch (type) {
        case RDMA_CM_EVENT_ADDR_RESOLVED: {
            int tmo = route_timeout_ms;
            if (tmo <= 0 || tmo > 1000) {
                tmo = 1000;
            }
            if (g_syms.rdma_resolve_route(id, tmo) != 0) {
                conn_set_error(conn, "RDMA: rdma_resolve_route failed: %s", strerror(errno));
                rc = VALKEY_RDMA_FFM_ERR;
            }
            break;
        }
        case RDMA_CM_EVENT_ROUTE_RESOLVED:
            rc = setup_qp_and_connect(conn, id, rx_buf_size);
            break;
        case RDMA_CM_EVENT_ESTABLISHED:
            conn->state.connected = 1;
            rc = register_rx_memory(conn);
            break;
        case RDMA_CM_EVENT_DISCONNECTED:
            conn->state.connected = 0;
            conn_set_error(conn, "RDMA: peer disconnected");
            rc = VALKEY_RDMA_FFM_EOF;
            break;
        case RDMA_CM_EVENT_REJECTED:
        case RDMA_CM_EVENT_UNREACHABLE:
        case RDMA_CM_EVENT_CONNECT_ERROR:
        case RDMA_CM_EVENT_ADDR_ERROR:
        case RDMA_CM_EVENT_ROUTE_ERROR:
        case RDMA_CM_EVENT_TIMEWAIT_EXIT:
        default:
            conn->state.connected = 0;
            conn_set_error(conn, "RDMA: CM event %s (status=%d)",
                           g_syms.rdma_event_str(type), status);
            rc = VALKEY_RDMA_FFM_ERR;
            break;
        }

        g_syms.rdma_ack_cm_event(ev);
        if (rc != VALKEY_RDMA_FFM_OK) {
            break;
        }
    }

    return rc;
}

static inline int conn_is_interrupted(const valkey_rdma_conn_t *conn) {
    return conn && atomic_load_explicit(&conn->interrupted, memory_order_acquire) != 0;
}

static int wait_epoll_events(valkey_rdma_conn_t *conn, int32_t timeout_ms) {
    struct epoll_event events[4];
    int n;

    if (UNLIKELY(conn_is_interrupted(conn))) {
        conn->state.connected = 0;
        conn_set_error(conn, "connection interrupted");
        return VALKEY_RDMA_FFM_EOF;
    }

    for (;;) {
        n = epoll_wait(conn->epoll_fd, events, 4, timeout_ms);
        if (n > 0) {
            break;
        }
        if (n == 0) {
            return timeout_ms == 0 ? VALKEY_RDMA_FFM_OK : VALKEY_RDMA_FFM_TIMEOUT;
        }
        if (errno == EINTR) {
            if (UNLIKELY(conn_is_interrupted(conn))) {
                conn->state.connected = 0;
                conn_set_error(conn, "connection interrupted");
                return VALKEY_RDMA_FFM_EOF;
            }
            continue;
        }
        conn_set_error(conn, "RDMA: epoll_wait failed: %s", strerror(errno));
        return VALKEY_RDMA_FFM_ERR;
    }

    for (int i = 0; i < n; i++) {
        int fd = events[i].data.fd;
        if (conn->comp_channel && fd == conn->comp_channel->fd) {
            int rc = handle_comp_channel(conn);
            if (rc != VALKEY_RDMA_FFM_OK) {
                return rc;
            }
        } else if (fd == conn->evfd) {
            eventfd_ack(conn->evfd);
            if (UNLIKELY(conn_is_interrupted(conn))) {
                conn->state.connected = 0;
                conn_set_error(conn, "connection interrupted");
                return VALKEY_RDMA_FFM_EOF;
            }
        } else if (conn->cm_channel && fd == conn->cm_channel->fd) {
            int rc = handle_cm_events(conn, conn->state.recv_length, 0);
            if (rc != VALKEY_RDMA_FFM_OK) {
                return rc;
            }
        }
    }

    return VALKEY_RDMA_FFM_OK;
}

/*-------------------------------------------------------------------------
 * TCP Transport Path (VALKEY_TRANSPORT_TCP / VALKEY_TRANSPORT_AUTO fallback)
 *
 * On Linux 5.6+, each TCP connection opportunistically creates a tiny 8-entry
 * raw io_uring ring (zero external liburing dependency) with fixed-fd
 * registration so synchronous Valkey RTTs execute a linked SEND+RECV+TIMEOUT
 * in ONE io_uring_enter() syscall instead of send()+recv(EAGAIN)+epoll_wait()+recv().
 * If io_uring is blocked by seccomp/container policy or disabled via
 * ZETTUCE_TCP_NO_IOURING=1, it transparently falls back to epoll_wait().
 *-------------------------------------------------------------------------
 */

#if VK_HAVE_IO_URING
static inline int sys_io_uring_setup(unsigned entries, struct io_uring_params *p) {
    return (int)syscall(__NR_io_uring_setup, entries, p);
}

static inline int sys_io_uring_enter(int fd, unsigned to_submit, unsigned min_complete, unsigned flags) {
    return (int)syscall(__NR_io_uring_enter, fd, to_submit, min_complete, flags, NULL, (size_t)0);
}

static inline int sys_io_uring_enter_ext(int fd, unsigned to_submit, unsigned min_complete,
                                         unsigned flags, const void *arg, size_t argsz) {
    return (int)syscall(__NR_io_uring_enter, fd, to_submit, min_complete, flags, arg, argsz);
}

static inline int sys_io_uring_register(int fd, unsigned opcode, const void *arg, unsigned nr_args) {
    return (int)syscall(__NR_io_uring_register, fd, opcode, arg, nr_args);
}

static void tcp_uring_destroy(valkey_rdma_conn_t *conn) {
    if (!conn) {
        return;
    }
    if (conn->uring_sqes && conn->uring_sqes != MAP_FAILED) {
        munmap(conn->uring_sqes, conn->uring_sqes_sz);
        conn->uring_sqes = NULL;
    }
    if (conn->uring_cq_ptr && conn->uring_cq_ptr != MAP_FAILED && conn->uring_cq_ring_sz > 0) {
        munmap(conn->uring_cq_ptr, conn->uring_cq_ring_sz);
        conn->uring_cq_ptr = NULL;
    }
    if (conn->uring_sq_ptr && conn->uring_sq_ptr != MAP_FAILED && conn->uring_sq_ring_sz > 0) {
        munmap(conn->uring_sq_ptr, conn->uring_sq_ring_sz);
        conn->uring_sq_ptr = NULL;
    }
    if (conn->uring_fd >= 0) {
        close(conn->uring_fd);
        conn->uring_fd = -1;
    }
    conn->uring_fixed_file = 0;
}

static void tcp_uring_init(valkey_rdma_conn_t *conn) {
    conn->uring_fd = -1;
    conn->uring_fixed_file = 0;

    const char *disable = getenv("ZETTUCE_TCP_NO_IOURING");
    if (disable && disable[0] == '1') {
        return;
    }

    struct io_uring_params p;
    int rfd = -1;
#ifdef IORING_SETUP_COOP_TASKRUN
    memset(&p, 0, sizeof(p));
    p.flags = IORING_SETUP_COOP_TASKRUN;
    rfd = sys_io_uring_setup(8, &p);
#endif
    if (rfd < 0) {
        memset(&p, 0, sizeof(p));
        rfd = sys_io_uring_setup(8, &p);
    }
    if (rfd < 0) {
        return;
    }
    conn->uring_fd = rfd;
#ifdef IO_URING_OP_SUPPORTED
    /*
     * Linux 5.1-5.5 support io_uring_setup() but lack IORING_OP_SEND/RECV
     * (added in 5.6 alongside IORING_REGISTER_PROBE / IO_URING_OP_SUPPORTED).
     * Guard on the real preprocessor macro IO_URING_OP_SUPPORTED (since
     * IORING_REGISTER_PROBE is an enum constant in modern kernel headers) so
     * older kernels fall back cleanly to epoll (CE-10).
     */
    {
        struct {
            struct io_uring_probe hdr;
            struct io_uring_probe_op ops[64];
        } probe;
        memset(&probe, 0, sizeof(probe));
        if (sys_io_uring_register(rfd, IORING_REGISTER_PROBE, &probe, 64) != 0) {
            tcp_uring_destroy(conn);
            return;
        }
        int has_send = (IORING_OP_SEND < probe.hdr.ops_len) &&
                       ((probe.ops[IORING_OP_SEND].flags & IO_URING_OP_SUPPORTED) != 0);
        int has_recv = (IORING_OP_RECV < probe.hdr.ops_len) &&
                       ((probe.ops[IORING_OP_RECV].flags & IO_URING_OP_SUPPORTED) != 0);
        if (!has_send || !has_recv) {
            tcp_uring_destroy(conn);
            return;
        }
    }
#endif
#if defined(IORING_FEAT_EXT_ARG) && defined(IORING_ENTER_EXT_ARG)
    /*
     * Require IORING_FEAT_EXT_ARG (Linux 5.11+) so a stalled SEND can always be
     * bounded by a single deadline and cancelled cleanly via ASYNC_CANCEL.
     * Older kernels without EXT_ARG fall back cleanly to epoll (CE-5).
     */
    if ((p.features & IORING_FEAT_EXT_ARG) == 0) {
        tcp_uring_destroy(conn);
        return;
    }
    conn->uring_ext_arg = 1;
#else
    tcp_uring_destroy(conn);
    return;
#endif

    size_t sq_sz = (size_t)p.sq_off.array + (size_t)p.sq_entries * sizeof(uint32_t);
    size_t cq_sz = (size_t)p.cq_off.cqes + (size_t)p.cq_entries * sizeof(struct io_uring_cqe);
    int single_mmap = (p.features & IORING_FEAT_SINGLE_MMAP) != 0;
    if (single_mmap && cq_sz > sq_sz) {
        sq_sz = cq_sz;
    }

    void *sq_ptr = mmap(NULL, sq_sz, PROT_READ | PROT_WRITE, MAP_SHARED | MAP_POPULATE, rfd, IORING_OFF_SQ_RING);
    if (sq_ptr == MAP_FAILED) {
        tcp_uring_destroy(conn);
        return;
    }
    conn->uring_sq_ptr = sq_ptr;
    conn->uring_sq_ring_sz = sq_sz;

    if (single_mmap) {
        conn->uring_cq_ptr = sq_ptr;
        conn->uring_cq_ring_sz = 0;
    } else {
        void *cq_ptr = mmap(NULL, cq_sz, PROT_READ | PROT_WRITE, MAP_SHARED | MAP_POPULATE, rfd, IORING_OFF_CQ_RING);
        if (cq_ptr == MAP_FAILED) {
            tcp_uring_destroy(conn);
            return;
        }
        conn->uring_cq_ptr = cq_ptr;
        conn->uring_cq_ring_sz = cq_sz;
    }

    size_t sqes_sz = (size_t)p.sq_entries * sizeof(struct io_uring_sqe);
    void *sqes = mmap(NULL, sqes_sz, PROT_READ | PROT_WRITE, MAP_SHARED | MAP_POPULATE, rfd, IORING_OFF_SQES);
    if (sqes == MAP_FAILED) {
        tcp_uring_destroy(conn);
        return;
    }
    conn->uring_sqes = (struct io_uring_sqe *)sqes;
    conn->uring_sqes_sz = sqes_sz;

    conn->uring_sq_head = (_Atomic uint32_t *)((uint8_t *)sq_ptr + p.sq_off.head);
    conn->uring_sq_tail = (_Atomic uint32_t *)((uint8_t *)sq_ptr + p.sq_off.tail);
    conn->uring_sq_mask = *(uint32_t *)((uint8_t *)sq_ptr + p.sq_off.ring_mask);
    uint32_t *sq_array = (uint32_t *)((uint8_t *)sq_ptr + p.sq_off.array);
    for (uint32_t i = 0; i < p.sq_entries; i++) {
        sq_array[i] = i;
    }

    conn->uring_cq_head = (_Atomic uint32_t *)((uint8_t *)conn->uring_cq_ptr + p.cq_off.head);
    conn->uring_cq_tail = (_Atomic uint32_t *)((uint8_t *)conn->uring_cq_ptr + p.cq_off.tail);
    conn->uring_cq_mask = *(uint32_t *)((uint8_t *)conn->uring_cq_ptr + p.cq_off.ring_mask);
    conn->uring_cqes = (struct io_uring_cqe *)((uint8_t *)conn->uring_cq_ptr + p.cq_off.cqes);

    /*
     * Clear O_NONBLOCK on tcp_fd so IORING_OP_RECV/SEND arm internal io_poll
     * instead of returning -EAGAIN immediately. Non-uring fast helpers pass
     * MSG_DONTWAIT explicitly.
     */
    int fl = fcntl(conn->tcp_fd, F_GETFL, 0);
    if (fl >= 0 && (fl & O_NONBLOCK)) {
        (void)fcntl(conn->tcp_fd, F_SETFL, fl & ~O_NONBLOCK);
    }

    /* Register tcp_fd as fixed file slot 0 to skip fget/fput refcounting per SQE. */
    int fds[1] = {conn->tcp_fd};
    if (sys_io_uring_register(rfd, IORING_REGISTER_FILES, fds, 1) == 0) {
        conn->uring_fixed_file = 1;
    }
}

static int tcp_uring_submit_and_reap(valkey_rdma_conn_t *conn,
                                     uint32_t new_sq_tail,
                                     uint32_t expected_cqes,
                                     int32_t timeout_ms,
                                     int32_t *out_send_res,
                                     int32_t *out_recv_res,
                                     int *out_timed_out) {
    if (out_timed_out) {
        *out_timed_out = 0;
    }
    atomic_store_explicit(conn->uring_sq_tail, new_sq_tail, memory_order_release);

#if defined(IORING_ENTER_EXT_ARG) && defined(IORING_FEAT_EXT_ARG)
    int use_ext = (conn->uring_ext_arg && timeout_ms > 0);
    struct __kernel_timespec ext_ts;
    struct io_uring_getevents_arg ext_arg;
    int64_t deadline = 0;
    if (use_ext) {
        /*
         * Compute the deadline BEFORE the first io_uring_enter() so that when
         * the first enter returns `to_submit` (> 0) on timeout rather than
         * -1/ETIME, the next loop iteration immediately detects expiry instead
         * of sleeping for a second full timeout_ms (CE-5).
         */
        deadline = monotonic_ms() + timeout_ms;
        ext_ts.tv_sec = timeout_ms / 1000;
        ext_ts.tv_nsec = (long long)(timeout_ms % 1000) * 1000000LL;
        memset(&ext_arg, 0, sizeof(ext_arg));
        ext_arg.ts = (uint64_t)(uintptr_t)&ext_ts;
    }
#else
    (void)timeout_ms;
    int use_ext = 0;
#endif

    uint32_t reaped = 0;
    int send_reaped = (out_send_res == NULL);
    int recv_reaped = (out_recv_res == NULL);
    uint32_t iter = 0;
    while (reaped < expected_cqes) {
        uint32_t sq_head = atomic_load_explicit(conn->uring_sq_head, memory_order_acquire);
        uint32_t to_submit = new_sq_tail - sq_head;
        uint32_t need = expected_cqes - reaped;
        int rc;
#if defined(IORING_ENTER_EXT_ARG) && defined(IORING_FEAT_EXT_ARG)
        if (use_ext) {
            if (UNLIKELY(iter > 0)) {
                int64_t rem = deadline - monotonic_ms();
                if (rem <= 0) {
                    errno = ETIME;
                    rc = -1;
                } else {
                    ext_ts.tv_sec = rem / 1000;
                    ext_ts.tv_nsec = (long long)(rem % 1000) * 1000000LL;
                    rc = sys_io_uring_enter_ext(conn->uring_fd, to_submit, need,
                                                IORING_ENTER_GETEVENTS | IORING_ENTER_EXT_ARG,
                                                &ext_arg, sizeof(ext_arg));
                }
            } else {
                rc = sys_io_uring_enter_ext(conn->uring_fd, to_submit, need,
                                            IORING_ENTER_GETEVENTS | IORING_ENTER_EXT_ARG,
                                            &ext_arg, sizeof(ext_arg));
            }
        } else
#endif
        {
            rc = sys_io_uring_enter(conn->uring_fd, to_submit, need, IORING_ENTER_GETEVENTS);
        }
        iter++;

        if (UNLIKELY(rc < 0)) {
            if (errno == EINTR) {
                continue;
            }
            if (use_ext && errno == ETIME) {
                /* Drain any already-completed CQEs, then cancel all remaining in-flight SQEs. */
                uint32_t cqh = atomic_load_explicit(conn->uring_cq_head, memory_order_relaxed);
                uint32_t cqt = atomic_load_explicit(conn->uring_cq_tail, memory_order_acquire);
                while (cqh != cqt) {
                    struct io_uring_cqe *cqe = &conn->uring_cqes[cqh & conn->uring_cq_mask];
                    if (cqe->user_data == 1) {
                        if (out_send_res) *out_send_res = cqe->res;
                        send_reaped = 1;
                    } else if (cqe->user_data == 2) {
                        if (out_recv_res) *out_recv_res = cqe->res;
                        recv_reaped = 1;
                    }
                    cqh++;
                    reaped++;
                }
                atomic_store_explicit(conn->uring_cq_head, cqh, memory_order_release);
                if (reaped < expected_cqes) {
                    /*
                     * Cancel EVERY still-pending op (SEND and/or RECV) so a
                     * stalled SEND cannot hang waiting for cancellation (CE-5).
                     */
                    uint32_t ct = atomic_load_explicit(conn->uring_sq_tail, memory_order_relaxed);
                    uint32_t n_cancels = 0;
                    if (!send_reaped) {
                        struct io_uring_sqe *csqe = &conn->uring_sqes[(ct + n_cancels) & conn->uring_sq_mask];
                        memset(csqe, 0, sizeof(*csqe));
                        csqe->opcode = IORING_OP_ASYNC_CANCEL;
                        csqe->addr = 1; /* cancel SEND (user_data == 1) */
                        csqe->user_data = 98;
                        n_cancels++;
                    }
                    if (!recv_reaped) {
                        struct io_uring_sqe *csqe = &conn->uring_sqes[(ct + n_cancels) & conn->uring_sq_mask];
                        memset(csqe, 0, sizeof(*csqe));
                        csqe->opcode = IORING_OP_ASYNC_CANCEL;
                        csqe->addr = 2; /* cancel RECV (user_data == 2) */
                        csqe->user_data = 99;
                        n_cancels++;
                    }
                    if (n_cancels > 0) {
                        atomic_store_explicit(conn->uring_sq_tail, ct + n_cancels, memory_order_release);
                        uint32_t total_wait = expected_cqes + n_cancels;
                        while (reaped < total_wait) {
                            uint32_t sh = atomic_load_explicit(conn->uring_sq_head, memory_order_acquire);
                            int crc = sys_io_uring_enter(conn->uring_fd, (ct + n_cancels) - sh,
                                                         total_wait - reaped, IORING_ENTER_GETEVENTS);
                            if (crc < 0 && errno == EINTR) continue;
                            if (crc < 0) break;
                            cqh = atomic_load_explicit(conn->uring_cq_head, memory_order_relaxed);
                            cqt = atomic_load_explicit(conn->uring_cq_tail, memory_order_acquire);
                            while (cqh != cqt) {
                                struct io_uring_cqe *cqe = &conn->uring_cqes[cqh & conn->uring_cq_mask];
                                if (cqe->user_data == 1) {
                                    if (out_send_res) *out_send_res = cqe->res;
                                    send_reaped = 1;
                                } else if (cqe->user_data == 2) {
                                    if (out_recv_res) *out_recv_res = cqe->res;
                                    recv_reaped = 1;
                                }
                                cqh++;
                                reaped++;
                            }
                            atomic_store_explicit(conn->uring_cq_head, cqh, memory_order_release);
                        }
                    }
                }
                if (out_timed_out) *out_timed_out = 1;
                return VALKEY_RDMA_FFM_OK;
            }
            conn_set_error(conn, "TCP io_uring_enter failed: %s", strerror(errno));
            return VALKEY_RDMA_FFM_ERR;
        }

        uint32_t cq_head = atomic_load_explicit(conn->uring_cq_head, memory_order_relaxed);
        uint32_t cq_tail = atomic_load_explicit(conn->uring_cq_tail, memory_order_acquire);
        while (cq_head != cq_tail) {
            struct io_uring_cqe *cqe = &conn->uring_cqes[cq_head & conn->uring_cq_mask];
            if (cqe->user_data == 1) {
                if (out_send_res) *out_send_res = cqe->res;
                send_reaped = 1;
            } else if (cqe->user_data == 2) {
                if (out_recv_res) *out_recv_res = cqe->res;
                recv_reaped = 1;
            }
            cq_head++;
            reaped++;
        }
        atomic_store_explicit(conn->uring_cq_head, cq_head, memory_order_release);
    }
    return VALKEY_RDMA_FFM_OK;
}
#endif /* VK_HAVE_IO_URING */

static int is_unix_socket_host(const char *host, const char **out_path) {
    if (!host || host[0] == '\0') {
        return 0;
    }
    if (strncmp(host, "unix://", 7) == 0) {
        if (out_path) *out_path = host + 7;
        return 1;
    }
    if (host[0] == '/') {
        if (out_path) *out_path = host;
        return 1;
    }
    return 0;
}

/*
 * Per-thread SIGPIPE suppression around OpenSSL BIO_s_socket calls.
 * OpenSSL's socket BIO uses write(2) rather than send(..., MSG_NOSIGNAL), so a
 * peer reset during SSL_connect/SSL_write/SSL_read/SSL_shutdown would otherwise
 * kill host processes that have not globally ignored SIGPIPE. Blocking SIGPIPE
 * per-thread and draining only a newly generated signal preserves host signal
 * handlers and errno.
 */
typedef struct {
    sigset_t old_mask;
    int pending_before;
    int active;
} vk_sigpipe_guard_t;

static void vk_sigpipe_suppress(vk_sigpipe_guard_t *g) {
    g->active = 0;
    g->pending_before = 0;
    sigset_t pending;
    if (sigpending(&pending) == 0 && sigismember(&pending, SIGPIPE)) {
        g->pending_before = 1;
        return;
    }
    sigset_t block;
    sigemptyset(&block);
    sigaddset(&block, SIGPIPE);
    if (pthread_sigmask(SIG_BLOCK, &block, &g->old_mask) == 0) {
        g->active = 1;
    }
}

static void vk_sigpipe_restore(vk_sigpipe_guard_t *g) {
    if (!g->active) return;
    int saved_errno = errno;
    if (!g->pending_before) {
        sigset_t pending;
        if (sigpending(&pending) == 0 && sigismember(&pending, SIGPIPE)) {
            sigset_t pipe_set;
            sigemptyset(&pipe_set);
            sigaddset(&pipe_set, SIGPIPE);
            struct timespec zero = {0, 0};
            (void)sigtimedwait(&pipe_set, NULL, &zero);
        }
    }
    (void)pthread_sigmask(SIG_SETMASK, &g->old_mask, NULL);
    errno = saved_errno;
}

static int vk_tls_no_passphrase_cb(char *buf, int size, int rwflag, void *userdata) {
    (void)buf;
    (void)size;
    (void)rwflag;
    (void)userdata;
    /* Never block on a controlling TTY prompt for encrypted client private keys. */
    return -1;
}

static int32_t tls_setup_and_handshake(valkey_rdma_conn_t *conn,
                                       const char *host,
                                       const valkey_rdma_tls_config_t *tls_cfg,
                                       int64_t deadline) {
    if (ensure_tls_loaded() != VALKEY_RDMA_FFM_OK) {
        conn_set_error(conn, "TLS: OpenSSL runtime (libssl/libcrypto .so.4, .so.3, or .so.1.1) not available");
        return VALKEY_RDMA_FFM_UNAVAIL;
    }

    g_tls.ERR_clear_error();
    const vk_ssl_method_t *meth = g_tls.TLS_client_method();
    if (!meth) {
        format_tls_error(conn->last_error, sizeof(conn->last_error), "TLS: TLS_client_method failed");
        return VALKEY_RDMA_FFM_ERR;
    }
    vk_ssl_ctx_t *ctx = g_tls.SSL_CTX_new(meth);
    if (!ctx) {
        format_tls_error(conn->last_error, sizeof(conn->last_error), "TLS: SSL_CTX_new failed");
        return VALKEY_RDMA_FFM_ERR;
    }
    conn->ssl_ctx = ctx;

    int32_t min_ver = (tls_cfg->min_version > 0) ? tls_cfg->min_version : VK_TLS_VERSION_1_2;
    if (min_ver != VK_TLS_VERSION_1_2 && min_ver != VK_TLS_VERSION_1_3) {
        conn_set_error(conn, "TLS: unsupported min_version 0x%x (expected TLS 1.2 or 1.3)", min_ver);
        return VALKEY_RDMA_FFM_ERR;
    }
    if (g_tls.SSL_CTX_ctrl(ctx, VK_SSL_CTRL_SET_MIN_PROTO_VERSION, (long)min_ver, NULL) != 1L) {
        format_tls_error(conn->last_error, sizeof(conn->last_error), "TLS: set min protocol version failed");
        return VALKEY_RDMA_FFM_ERR;
    }
    (void)g_tls.SSL_CTX_ctrl(
        ctx, VK_SSL_CTRL_MODE,
        VK_SSL_MODE_ENABLE_PARTIAL_WRITE | VK_SSL_MODE_ACCEPT_MOVING_WRITE_BUFFER,
        NULL);

    int32_t vmode = tls_cfg->verify_mode;
    if (vmode != VK_TLS_VERIFY_FULL && vmode != VK_TLS_VERIFY_CA && vmode != VK_TLS_VERIFY_NONE) {
        conn_set_error(conn, "TLS: invalid verify_mode %d", vmode);
        return VALKEY_RDMA_FFM_ERR;
    }
    if (vmode == VK_TLS_VERIFY_NONE) {
        g_tls.SSL_CTX_set_verify(ctx, VK_SSL_VERIFY_NONE, NULL);
    } else {
        g_tls.SSL_CTX_set_verify(ctx, VK_SSL_VERIFY_PEER, NULL);
        const char *ca_file = (tls_cfg->ca_cert_file && tls_cfg->ca_cert_file[0]) ? tls_cfg->ca_cert_file : NULL;
        const char *ca_dir = (tls_cfg->ca_cert_dir && tls_cfg->ca_cert_dir[0]) ? tls_cfg->ca_cert_dir : NULL;
        if (ca_file || ca_dir) {
            if (g_tls.SSL_CTX_load_verify_locations(ctx, ca_file, ca_dir) != 1) {
                format_tls_error(conn->last_error, sizeof(conn->last_error), "TLS: failed to load CA certificates");
                return VALKEY_RDMA_FFM_ERR;
            }
        } else {
            if (g_tls.SSL_CTX_set_default_verify_paths(ctx) != 1) {
                format_tls_error(conn->last_error, sizeof(conn->last_error), "TLS: failed to load default CA store");
                return VALKEY_RDMA_FFM_ERR;
            }
        }
    }

    const char *cli_cert = (tls_cfg->client_cert_file && tls_cfg->client_cert_file[0]) ? tls_cfg->client_cert_file : NULL;
    const char *cli_key = (tls_cfg->client_key_file && tls_cfg->client_key_file[0]) ? tls_cfg->client_key_file : NULL;
    if (cli_cert || cli_key) {
        if (!cli_cert || !cli_key) {
            conn_set_error(conn, "TLS: mTLS requires both client_cert_file and client_key_file");
            return VALKEY_RDMA_FFM_ERR;
        }
        if (g_tls.SSL_CTX_use_certificate_chain_file(ctx, cli_cert) != 1) {
            format_tls_error(conn->last_error, sizeof(conn->last_error), "TLS: failed to load client certificate");
            return VALKEY_RDMA_FFM_ERR;
        }
        g_tls.SSL_CTX_set_default_passwd_cb(ctx, vk_tls_no_passphrase_cb);
        if (g_tls.SSL_CTX_use_PrivateKey_file(ctx, cli_key, VK_SSL_FILETYPE_PEM) != 1) {
            format_tls_error(conn->last_error, sizeof(conn->last_error), "TLS: failed to load client private key");
            return VALKEY_RDMA_FFM_ERR;
        }
        if (g_tls.SSL_CTX_check_private_key(ctx) != 1) {
            format_tls_error(conn->last_error, sizeof(conn->last_error), "TLS: client private key does not match certificate");
            return VALKEY_RDMA_FFM_ERR;
        }
    }

    vk_ssl_t *ssl = g_tls.SSL_new(ctx);
    if (!ssl) {
        format_tls_error(conn->last_error, sizeof(conn->last_error), "TLS: SSL_new failed");
        return VALKEY_RDMA_FFM_ERR;
    }
    conn->ssl = ssl;

    if (g_tls.SSL_set_fd(ssl, conn->tcp_fd) != 1) {
        format_tls_error(conn->last_error, sizeof(conn->last_error), "TLS: SSL_set_fd failed");
        return VALKEY_RDMA_FFM_ERR;
    }

    const char *peer_name = (tls_cfg->sni_host && tls_cfg->sni_host[0]) ? tls_cfg->sni_host : host;
    if (peer_name && peer_name[0]) {
        int peer_is_ip = is_ip_literal(peer_name);
        /* RFC 6066: SNI host_name extension must be a DNS hostname, not an IP literal. */
        if (!peer_is_ip) {
            if (g_tls.SSL_ctrl(ssl, VK_SSL_CTRL_SET_TLSEXT_HOSTNAME,
                               VK_TLSEXT_NAMETYPE_HOST_NAME, (void *)(uintptr_t)peer_name) != 1L) {
                format_tls_error(conn->last_error, sizeof(conn->last_error), "TLS: failed to set SNI hostname");
                return VALKEY_RDMA_FFM_ERR;
            }
        }
        if (vmode == VK_TLS_VERIFY_FULL) {
            if (peer_is_ip) {
                vk_x509_verify_param_t *param = g_tls.SSL_get0_param(ssl);
                if (!param || g_tls.X509_VERIFY_PARAM_set1_ip_asc(param, peer_name) != 1) {
                    format_tls_error(conn->last_error, sizeof(conn->last_error), "TLS: failed to set IP verification target");
                    return VALKEY_RDMA_FFM_ERR;
                }
            } else {
                if (g_tls.SSL_set1_host(ssl, peer_name) != 1) {
                    format_tls_error(conn->last_error, sizeof(conn->last_error), "TLS: failed to set hostname verification target");
                    return VALKEY_RDMA_FFM_ERR;
                }
            }
        }
    }

    for (;;) {
        if (UNLIKELY(conn_is_interrupted(conn))) {
            conn_set_error(conn, "TLS: handshake interrupted");
            return VALKEY_RDMA_FFM_EOF;
        }
        g_tls.ERR_clear_error();
        vk_sigpipe_guard_t spg;
        vk_sigpipe_suppress(&spg);
        int rc = g_tls.SSL_connect(ssl);
        vk_sigpipe_restore(&spg);
        if (rc == 1) {
            return VALKEY_RDMA_FFM_OK;
        }
        int serr = g_tls.SSL_get_error(ssl, rc);
        if (serr == VK_SSL_ERROR_WANT_READ || serr == VK_SSL_ERROR_WANT_WRITE) {
            int64_t rem = deadline - monotonic_ms();
            if (rem <= 0) {
                conn_set_error(conn, "TLS: handshake timeout");
                return VALKEY_RDMA_FFM_TIMEOUT;
            }
            struct pollfd pfd;
            pfd.fd = conn->tcp_fd;
            pfd.events = (serr == VK_SSL_ERROR_WANT_WRITE) ? POLLOUT : POLLIN;
            pfd.revents = 0;
            int pr = poll(&pfd, 1, (int)rem);
            if (pr > 0 || (pr < 0 && errno == EINTR)) {
                continue;
            }
            if (pr == 0) {
                conn_set_error(conn, "TLS: handshake timeout");
                return VALKEY_RDMA_FFM_TIMEOUT;
            }
            conn_set_error(conn, "TLS: poll during handshake failed: %s", strerror(errno));
            return VALKEY_RDMA_FFM_ERR;
        }
        if (serr == VK_SSL_ERROR_SYSCALL && errno != 0) {
            conn_set_error(conn, "TLS: handshake syscall failed: %s", strerror(errno));
        } else {
            format_tls_error(conn->last_error, sizeof(conn->last_error), "TLS: handshake failed");
        }
        return VALKEY_RDMA_FFM_ERR;
    }
}

static valkey_rdma_conn_t *tcp_connect_internal(const char *host,
                                                int32_t port,
                                                const char *src_addr,
                                                uint32_t rx_buf_size,
                                                int32_t timeout_ms,
                                                int32_t busy_poll,
                                                int is_unix,
                                                const valkey_rdma_tls_config_t *tls_cfg,
                                                char *err_buf,
                                                uint32_t err_buf_len) {
    const char *unix_path = NULL;
    int detected_unix = is_unix_socket_host(host, &unix_path);
    if (is_unix || detected_unix) {
        is_unix = 1;
        if (!unix_path) {
            unix_path = host;
        }
        if (!unix_path || unix_path[0] == '\0') {
            copy_err_buf(err_buf, err_buf_len, "UNIX: empty socket path");
            return NULL;
        }
    } else if (!host || port <= 0 || port > 65535) {
        copy_err_buf(err_buf, err_buf_len, "TCP: invalid host or port");
        return NULL;
    }
    if (timeout_ms <= 0) {
        timeout_ms = 5000;
    }

    valkey_rdma_conn_t *conn = NULL;
    if (posix_memalign((void **)&conn, 64, sizeof(*conn)) != 0 || !conn) {
        copy_err_buf(err_buf, err_buf_len, is_unix ? "UNIX: out of memory" : "TCP: out of memory");
        return NULL;
    }
    memset(conn, 0, sizeof(*conn));
    conn->transport = is_unix ? VALKEY_TRANSPORT_UNIX : VALKEY_TRANSPORT_TCP;
    conn->tcp_fd = -1;
    conn->epoll_fd = -1;
    conn->evfd = -1;
    conn->busy_poll = busy_poll ? 1 : 0;
#if VK_HAVE_IO_URING
    conn->uring_fd = -1;
#endif

    struct addrinfo *res = NULL;
    int64_t deadline = monotonic_ms() + timeout_ms;
    int fd = -1;

    if (is_unix) {
        struct sockaddr_un sun;
        memset(&sun, 0, sizeof(sun));
        sun.sun_family = AF_UNIX;
        size_t plen = strlen(unix_path);
        if (plen >= sizeof(sun.sun_path)) {
            conn_set_error(conn, "UNIX: socket path too long (%zu >= %zu)", plen, sizeof(sun.sun_path));
            goto fail;
        }
        memcpy(sun.sun_path, unix_path, plen + 1);
        fd = socket(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
        if (fd < 0) {
            conn_set_error(conn, "UNIX: socket() failed: %s", strerror(errno));
            goto fail;
        }
        /*
         * On Linux, non-blocking AF_UNIX connect() returns EAGAIN when the
         * peer's listen backlog is full (unlike TCP EINPROGRESS, the request
         * was NOT queued). Retry connect() with brief backoff until deadline (CE-9).
         */
        for (;;) {
            int rc = connect(fd, (struct sockaddr *)&sun, sizeof(sun));
            if (rc == 0) {
                break;
            }
            if (errno == EINTR) {
                continue;
            }
            if (errno == EAGAIN) {
                int64_t rem = deadline - monotonic_ms();
                if (rem <= 0) {
                    conn_set_error(conn, "UNIX: connect(%s) timeout (backlog full)", unix_path);
                    close(fd);
                    fd = -1;
                    goto fail;
                }
                struct timespec ts;
                int64_t wait_ms = rem < 2 ? rem : 2;
                ts.tv_sec = 0;
                ts.tv_nsec = (long)(wait_ms * 1000000L);
                nanosleep(&ts, NULL);
                continue;
            }
            if (errno == EINPROGRESS) {
                int64_t rem = deadline - monotonic_ms();
                struct pollfd pfd = { .fd = fd, .events = POLLOUT, .revents = 0 };
                int pr = rem > 0 ? poll(&pfd, 1, (int)rem) : 0;
                if (pr > 0) {
                    int so_err = 0;
                    socklen_t slen = sizeof(so_err);
                    if (getsockopt(fd, SOL_SOCKET, SO_ERROR, &so_err, &slen) != 0 || so_err != 0) {
                        conn_set_error(conn, "UNIX: connect(%s) failed: %s", unix_path, strerror(so_err ? so_err : errno));
                        close(fd);
                        fd = -1;
                        goto fail;
                    }
                    break;
                } else if (pr < 0 && errno == EINTR) {
                    continue;
                } else {
                    conn_set_error(conn, "UNIX: connect(%s) timeout", unix_path);
                    close(fd);
                    fd = -1;
                    goto fail;
                }
            }
            conn_set_error(conn, "UNIX: connect(%s) failed: %s", unix_path, strerror(errno));
            close(fd);
            fd = -1;
            goto fail;
        }
    } else {
        struct addrinfo hints, *rp = NULL;
        memset(&hints, 0, sizeof(hints));
        hints.ai_family = AF_UNSPEC;
        hints.ai_socktype = SOCK_STREAM;
        char port_str[16];
        snprintf(port_str, sizeof(port_str), "%d", port);

        int gai = getaddrinfo(host, port_str, &hints, &res);
        if (gai != 0 || !res) {
            conn_set_error(conn, "TCP: getaddrinfo(%s:%d) failed: %s", host, port, gai_strerror(gai));
            goto fail;
        }

        for (rp = res; rp != NULL; rp = rp->ai_next) {
            fd = socket(rp->ai_family, rp->ai_socktype | SOCK_NONBLOCK | SOCK_CLOEXEC, rp->ai_protocol);
            if (fd < 0) {
                continue;
            }
            int one = 1;
            setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
            setsockopt(fd, SOL_SOCKET, SO_KEEPALIVE, &one, sizeof(one));
#ifdef TCP_KEEPIDLE
            {
                int keep_idle = 30;
                (void)setsockopt(fd, IPPROTO_TCP, TCP_KEEPIDLE, &keep_idle, sizeof(keep_idle));
            }
#endif
#ifdef TCP_KEEPINTVL
            {
                int keep_intvl = 10;
                (void)setsockopt(fd, IPPROTO_TCP, TCP_KEEPINTVL, &keep_intvl, sizeof(keep_intvl));
            }
#endif
#ifdef TCP_KEEPCNT
            {
                int keep_cnt = 3;
                (void)setsockopt(fd, IPPROTO_TCP, TCP_KEEPCNT, &keep_cnt, sizeof(keep_cnt));
            }
#endif
            if (busy_poll) {
                const char *bp_env = getenv("ZETTUCE_TCP_BUSY_POLL");
                if (bp_env && bp_env[0] != '\0' && bp_env[0] != '0') {
#ifdef SO_BUSY_POLL
                    int bp_us = atoi(bp_env);
                    if (bp_us <= 0) bp_us = 50;
                    (void)setsockopt(fd, SOL_SOCKET, SO_BUSY_POLL, &bp_us, sizeof(bp_us));
#endif
#ifdef SO_PREFER_BUSY_POLL
                    int prefer = 1;
                    (void)setsockopt(fd, SOL_SOCKET, SO_PREFER_BUSY_POLL, &prefer, sizeof(prefer));
#endif
                }
            }

            if (src_addr && src_addr[0] != '\0') {
                struct addrinfo shints, *sres = NULL;
                memset(&shints, 0, sizeof(shints));
                shints.ai_family = rp->ai_family;
                shints.ai_socktype = SOCK_STREAM;
                int sgai = getaddrinfo(src_addr, NULL, &shints, &sres);
                if (sgai != 0 || !sres) {
                    conn_set_error(conn, "TCP: getaddrinfo(src=%s) failed: %s", src_addr, gai_strerror(sgai));
                    close(fd);
                    fd = -1;
                    continue;
                }
                int brc = bind(fd, sres->ai_addr, sres->ai_addrlen);
                int berr = errno;
                freeaddrinfo(sres);
                if (brc != 0) {
                    conn_set_error(conn, "TCP: bind(src=%s) failed: %s", src_addr, strerror(berr));
                    close(fd);
                    fd = -1;
                    continue;
                }
            }

            int rc = connect(fd, rp->ai_addr, rp->ai_addrlen);
            if (rc == 0) {
                break;
            }
            if (errno == EINPROGRESS) {
                int64_t rem = deadline - monotonic_ms();
                if (rem <= 0) {
                    close(fd);
                    fd = -1;
                    conn_set_error(conn, "TCP: connect(%s:%d) timeout", host, port);
                    continue;
                }
                struct pollfd pfd;
                pfd.fd = fd;
                pfd.events = POLLOUT;
                pfd.revents = 0;
                int pr = poll(&pfd, 1, (int)rem);
                if (pr > 0) {
                    int so_err = 0;
                    socklen_t slen = sizeof(so_err);
                    if (getsockopt(fd, SOL_SOCKET, SO_ERROR, &so_err, &slen) == 0 && so_err == 0) {
                        break;
                    }
                    conn_set_error(conn, "TCP: connect(%s:%d) failed: %s", host, port, strerror(so_err ? so_err : errno));
                } else if (pr == 0) {
                    conn_set_error(conn, "TCP: connect(%s:%d) timeout", host, port);
                } else {
                    conn_set_error(conn, "TCP: poll(%s:%d) failed: %s", host, port, strerror(errno));
                }
            } else {
                conn_set_error(conn, "TCP: connect(%s:%d) failed: %s", host, port, strerror(errno));
            }
            close(fd);
            fd = -1;
        }
        freeaddrinfo(res);
        res = NULL;
    }

    if (fd < 0) {
        if (conn->last_error[0] == '\0') {
            conn_set_error(conn, "TCP: unable to connect to %s:%d", host, port);
        }
        goto fail;
    }
    conn->tcp_fd = fd;

    if (tls_cfg && tls_cfg->enabled) {
        if (is_unix) {
            conn_set_error(conn, "TLS: not supported over UNIX domain sockets");
            goto fail;
        }
        if (tls_setup_and_handshake(conn, host, tls_cfg, deadline) != VALKEY_RDMA_FFM_OK) {
            goto fail;
        }
    }

    uint32_t rx_len = rx_buf_size > 0 ? rx_buf_size : VALKEY_RDMA_DEFAULT_RX_LEN;
    uint32_t tx_len = rx_len < (256U * 1024U) ? (256U * 1024U) : rx_len;
    if (posix_memalign((void **)&conn->send_buf, 64, tx_len) != 0 ||
        posix_memalign((void **)&conn->recv_buf, 64, rx_len) != 0) {
        conn_set_error(conn, "TCP: failed to allocate TX/RX buffers");
        goto fail;
    }
    conn->send_length = tx_len;
    conn->state.tx_length = tx_len;
    conn->state.tx_offset = 0;
    conn->state.tx_generation = 1;
    conn->state.recv_length = rx_len;
    conn->state.rx_offset = 0;
    conn->state.recv_offset = 0;
    conn->state.rx_generation = 1;

    conn->evfd = eventfd(0, EFD_CLOEXEC | EFD_NONBLOCK);
    conn->epoll_fd = epoll_create1(EPOLL_CLOEXEC);
    if (conn->evfd < 0 || conn->epoll_fd < 0) {
        conn_set_error(conn, "TCP: epoll/eventfd create failed");
        goto fail;
    }
    struct epoll_event ev;
    memset(&ev, 0, sizeof(ev));
    ev.events = EPOLLIN | EPOLLRDHUP;
    ev.data.fd = conn->tcp_fd;
    if (epoll_ctl(conn->epoll_fd, EPOLL_CTL_ADD, conn->tcp_fd, &ev) != 0 ||
        epoll_add_fd(conn->epoll_fd, conn->evfd) != 0) {
        conn_set_error(conn, "TCP: epoll_ctl add failed");
        goto fail;
    }

#if VK_HAVE_IO_URING
    if (!conn->ssl) {
        tcp_uring_init(conn);
    }
#endif

    conn->state.connected = 1;
    return conn;

fail:
    if (res) {
        freeaddrinfo(res);
    }
    copy_err_buf(err_buf, err_buf_len, conn->last_error);
    valkey_rdma_close(conn);
    return NULL;
}

static int32_t tcp_tx_commit_timeout(valkey_rdma_conn_t *conn, uint32_t length, int32_t timeout_ms) {
    if (UNLIKELY(!conn || !conn->state.connected || conn->tcp_fd < 0)) {
        return VALKEY_RDMA_FFM_EOF;
    }
    if (UNLIKELY(length == 0)) {
        return VALKEY_RDMA_FFM_OK;
    }
    if (UNLIKELY(length > conn->state.tx_length - conn->state.tx_offset)) {
        conn_set_error(conn, "TCP: tx_commit length %u exceeds available %u",
                       length, conn->state.tx_length - conn->state.tx_offset);
        return VALKEY_RDMA_FFM_ERR;
    }

    int32_t tmo = timeout_ms > 0 ? timeout_ms : (conn->io_timeout_ms > 0 ? conn->io_timeout_ms : 5000);
    int64_t deadline = monotonic_ms() + tmo;

    const uint8_t *p = conn->send_buf + conn->state.tx_offset;
    uint32_t rem = length;
    if (conn->ssl) {
        while (rem > 0) {
            if (UNLIKELY(conn_is_interrupted(conn))) {
                conn->state.connected = 0;
                conn_set_error(conn, "connection interrupted");
                return VALKEY_RDMA_FFM_EOF;
            }
            int chunk = (rem > (uint32_t)INT_MAX) ? INT_MAX : (int)rem;
            g_tls.ERR_clear_error();
            vk_sigpipe_guard_t spg;
            vk_sigpipe_suppress(&spg);
            int n = g_tls.SSL_write(conn->ssl, p, chunk);
            vk_sigpipe_restore(&spg);
            if (n > 0) {
                p += (size_t)n;
                rem -= (uint32_t)n;
                continue;
            }
            int serr = g_tls.SSL_get_error(conn->ssl, n);
            if (serr == VK_SSL_ERROR_WANT_WRITE || serr == VK_SSL_ERROR_WANT_READ) {
                int64_t rem_ms = deadline - monotonic_ms();
                if (rem_ms <= 0) {
                    conn->state.connected = 0;
                    conn_set_error(conn, "TLS: send timeout");
                    return VALKEY_RDMA_FFM_TIMEOUT;
                }
                struct pollfd pfds[2];
                pfds[0].fd = conn->tcp_fd;
                pfds[0].events = (serr == VK_SSL_ERROR_WANT_WRITE) ? POLLOUT : POLLIN;
                pfds[0].revents = 0;
                pfds[1].fd = conn->evfd;
                pfds[1].events = POLLIN;
                pfds[1].revents = 0;
                int nfds = (conn->evfd >= 0) ? 2 : 1;
                int pr = poll(pfds, (nfds_t)nfds, (int)rem_ms);
                if (nfds == 2 && (pfds[1].revents & POLLIN)) {
                    eventfd_ack(conn->evfd);
                }
                if (UNLIKELY(conn_is_interrupted(conn))) {
                    conn->state.connected = 0;
                    conn_set_error(conn, "connection interrupted");
                    return VALKEY_RDMA_FFM_EOF;
                }
                if (pr > 0 || (pr < 0 && errno == EINTR)) {
                    continue;
                }
                if (pr == 0) {
                    conn->state.connected = 0;
                    conn_set_error(conn, "TLS: send timeout");
                    return VALKEY_RDMA_FFM_TIMEOUT;
                }
            } else if (serr == VK_SSL_ERROR_SYSCALL && errno == EINTR) {
                continue;
            }
            conn->state.connected = 0;
            if (serr == VK_SSL_ERROR_ZERO_RETURN) {
                conn_set_error(conn, "TLS: peer closed connection");
            } else if (serr == VK_SSL_ERROR_SYSCALL && errno != 0) {
                conn_set_error(conn, "TLS: send failed: %s", strerror(errno));
            } else {
                format_tls_error(conn->last_error, sizeof(conn->last_error), "TLS: send failed");
            }
            return VALKEY_RDMA_FFM_EOF;
        }
        conn->state.tx_offset = 0;
        conn->m_tx_bytes += length;
        conn->m_tx_ops++;
        return VALKEY_RDMA_FFM_OK;
    }

    while (rem > 0) {
        ssize_t n = send(conn->tcp_fd, p, rem, MSG_NOSIGNAL | MSG_DONTWAIT);
        if (n > 0) {
            p += (size_t)n;
            rem -= (uint32_t)n;
            continue;
        }
        if (n < 0 && errno == EINTR) {
            continue;
        }
        if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
            int64_t rem_ms = deadline - monotonic_ms();
            if (rem_ms <= 0) {
                /*
                 * Mark disconnected on send timeout so a half-written command
                 * can never desynchronize or corrupt subsequent commands (CE-1).
                 */
                conn->state.connected = 0;
                conn_set_error(conn, "TCP: send timeout");
                return VALKEY_RDMA_FFM_TIMEOUT;
            }
            struct pollfd pfd;
            pfd.fd = conn->tcp_fd;
            pfd.events = POLLOUT;
            pfd.revents = 0;
            if (UNLIKELY(conn_is_interrupted(conn))) {
                conn->state.connected = 0;
                conn_set_error(conn, "connection interrupted");
                return VALKEY_RDMA_FFM_EOF;
            }
            int pr = poll(&pfd, 1, (int)rem_ms);
            if (UNLIKELY(conn_is_interrupted(conn))) {
                conn->state.connected = 0;
                conn_set_error(conn, "connection interrupted");
                return VALKEY_RDMA_FFM_EOF;
            }
            if (pr > 0) {
                continue;
            }
            if (pr == 0) {
                conn->state.connected = 0;
                conn_set_error(conn, "TCP: send timeout");
                return VALKEY_RDMA_FFM_TIMEOUT;
            }
            if (errno == EINTR) {
                continue;
            }
        }
        conn->state.connected = 0;
        conn_set_error(conn, "TCP: send failed: %s", strerror(errno));
        return VALKEY_RDMA_FFM_EOF;
    }

    conn->state.tx_offset = 0;
    conn->m_tx_bytes += length;
    conn->m_tx_ops++;
    return VALKEY_RDMA_FFM_OK;
}

static int32_t tcp_tx_commit(valkey_rdma_conn_t *conn, uint32_t length) {
    return tcp_tx_commit_timeout(conn, length, conn ? conn->io_timeout_ms : 5000);
}

static int64_t tcp_rx_poll(valkey_rdma_conn_t *conn) {
    if (UNLIKELY(!conn || conn->tcp_fd < 0)) {
        return VALKEY_RDMA_FFM_ERR;
    }
    if (conn->state.recv_offset == conn->state.rx_offset) {
        conn->state.recv_offset = 0;
        conn->state.rx_offset = 0;
    }
    uint32_t space = conn->state.recv_length - conn->state.rx_offset;
    if (space > 0 && conn->state.connected) {
        if (conn->ssl) {
            for (;;) {
                int chunk = (space > (uint32_t)INT_MAX) ? INT_MAX : (int)space;
                g_tls.ERR_clear_error();
                vk_sigpipe_guard_t spg;
                vk_sigpipe_suppress(&spg);
                int n = g_tls.SSL_read(conn->ssl, conn->recv_buf + conn->state.rx_offset, chunk);
                vk_sigpipe_restore(&spg);
                if (n > 0) {
                    conn->state.rx_offset += (uint32_t)n;
                    conn->m_rx_bytes += (uint64_t)n;
                    conn->tls_want_write = 0;
                    break;
                }
                int serr = g_tls.SSL_get_error(conn->ssl, n);
                if (serr == VK_SSL_ERROR_WANT_READ) {
                    conn->tls_want_write = 0;
                    break;
                }
                if (serr == VK_SSL_ERROR_WANT_WRITE) {
                    conn->tls_want_write = 1;
                    break;
                }
                if (serr == VK_SSL_ERROR_ZERO_RETURN) {
                    conn->state.connected = 0;
                    conn_set_error(conn, "TLS: peer closed connection");
                    break;
                }
                if (serr == VK_SSL_ERROR_SYSCALL && errno == EINTR) {
                    continue;
                }
                if (serr == VK_SSL_ERROR_SYSCALL && (errno == EAGAIN || errno == EWOULDBLOCK)) {
                    break;
                }
                conn->state.connected = 0;
                if (serr == VK_SSL_ERROR_SYSCALL && errno != 0) {
                    conn_set_error(conn, "TLS: recv failed: %s", strerror(errno));
                } else {
                    format_tls_error(conn->last_error, sizeof(conn->last_error), "TLS: recv failed");
                }
                return VALKEY_RDMA_FFM_EOF;
            }
        } else {
            for (;;) {
                ssize_t n = recv(conn->tcp_fd, conn->recv_buf + conn->state.rx_offset, space, MSG_DONTWAIT);
                if (n > 0) {
                    conn->state.rx_offset += (uint32_t)n;
                    conn->m_rx_bytes += (uint64_t)n;
                    break;
                }
                if (n == 0) {
                    conn->state.connected = 0;
                    conn_set_error(conn, "TCP: peer closed connection");
                    break;
                }
                if (errno == EINTR) {
                    continue;
                }
                if (errno == EAGAIN || errno == EWOULDBLOCK) {
                    break;
                }
                conn->state.connected = 0;
                conn_set_error(conn, "TCP: recv failed: %s", strerror(errno));
                return VALKEY_RDMA_FFM_EOF;
            }
        }
    }
    if (conn->state.recv_offset < conn->state.rx_offset) {
        return (int64_t)(conn->state.rx_offset - conn->state.recv_offset);
    }
    return LIKELY(conn->state.connected) ? 0 : VALKEY_RDMA_FFM_EOF;
}

static int64_t tcp_rx_wait_more(valkey_rdma_conn_t *conn, uint32_t previous_avail, int32_t timeout_ms) {
    if (UNLIKELY(!conn || conn->tcp_fd < 0)) {
        return VALKEY_RDMA_FFM_ERR;
    }
    if (UNLIKELY(conn_is_interrupted(conn))) {
        conn->state.connected = 0;
        conn_set_error(conn, "connection interrupted");
        return VALKEY_RDMA_FFM_EOF;
    }
    if (conn->state.recv_offset == conn->state.rx_offset) {
        conn->state.recv_offset = 0;
        conn->state.rx_offset = 0;
    }
    uint32_t cur_avail = conn->state.rx_offset - conn->state.recv_offset;
    if (cur_avail > previous_avail) {
        return (int64_t)cur_avail;
    }
    if (timeout_ms == 0) {
        int64_t avail = tcp_rx_poll(conn);
        return (avail < 0 || avail > (int64_t)previous_avail) ? avail : 0;
    }

#if VK_HAVE_IO_URING
    if (LIKELY(conn->uring_fd >= 0 && conn->state.connected)) {
        uint32_t space = conn->state.recv_length - conn->state.rx_offset;
        if (space == 0) {
            return (int64_t)cur_avail;
        }
        int32_t tmo = timeout_ms > 0 ? timeout_ms : 30000;
        struct __kernel_timespec ts;
        ts.tv_sec = tmo / 1000;
        ts.tv_nsec = (long long)(tmo % 1000) * 1000000LL;

        uint32_t tail = atomic_load_explicit(conn->uring_sq_tail, memory_order_relaxed);
        uint32_t mask = conn->uring_sq_mask;
        uint8_t fixed_flag = conn->uring_fixed_file ? IOSQE_FIXED_FILE : 0;
        int use_link_tmo = !conn->uring_ext_arg;

        struct io_uring_sqe *sqe0 = &conn->uring_sqes[tail & mask];
        memset(sqe0, 0, sizeof(*sqe0));
        sqe0->opcode = IORING_OP_RECV;
        sqe0->flags = (use_link_tmo ? IOSQE_IO_LINK : 0) | fixed_flag;
        sqe0->fd = conn->uring_fixed_file ? 0 : conn->tcp_fd;
        sqe0->addr = (uint64_t)(uintptr_t)(conn->recv_buf + conn->state.rx_offset);
        sqe0->len = space;
        sqe0->msg_flags = 0;
        sqe0->user_data = 2;

        uint32_t n_sqes = 1U;
        if (use_link_tmo) {
            struct io_uring_sqe *sqe1 = &conn->uring_sqes[(tail + 1U) & mask];
            memset(sqe1, 0, sizeof(*sqe1));
            sqe1->opcode = IORING_OP_LINK_TIMEOUT;
            sqe1->addr = (uint64_t)(uintptr_t)&ts;
            sqe1->len = 1;
            sqe1->user_data = 3;
            n_sqes = 2U;
        }

        int32_t recv_res = -EAGAIN;
        int timed_out = 0;
        if (UNLIKELY(tcp_uring_submit_and_reap(conn, tail + n_sqes, n_sqes,
                                               use_link_tmo ? 0 : tmo,
                                               NULL, &recv_res, &timed_out) != VALKEY_RDMA_FFM_OK)) {
            conn->state.connected = 0;
            return VALKEY_RDMA_FFM_ERR;
        }
        if (LIKELY(recv_res > 0)) {
            conn->state.rx_offset += (uint32_t)recv_res;
            conn->m_rx_bytes += (uint64_t)recv_res;
            return (int64_t)(conn->state.rx_offset - conn->state.recv_offset);
        }
        if (timed_out || recv_res == -ECANCELED || recv_res == -ETIME) {
            return VALKEY_RDMA_FFM_TIMEOUT;
        }
        if (recv_res == 0) {
            conn->state.connected = 0;
            conn_set_error(conn, "TCP: peer closed connection");
            return VALKEY_RDMA_FFM_EOF;
        }
        if (recv_res == -EAGAIN || recv_res == -EINTR) {
            /* Fall through to epoll loop below if io_uring returned transient error. */
        } else {
            conn->state.connected = 0;
            conn_set_error(conn, "TCP io_uring recv failed: %s", strerror(-recv_res));
            return VALKEY_RDMA_FFM_EOF;
        }
    }
#endif

    int64_t deadline = monotonic_ms() + (timeout_ms > 0 ? timeout_ms : 30000);
    if (conn->ssl) {
        /* Drain any decrypted bytes already buffered in OpenSSL (SSL_pending) before sleeping. */
        int64_t pre = tcp_rx_poll(conn);
        if (pre < 0 || pre > (int64_t)previous_avail) {
            return pre;
        }
        if (!conn->state.connected) {
            return VALKEY_RDMA_FFM_EOF;
        }
    }
    for (;;) {
        int64_t rem = deadline - monotonic_ms();
        if (rem <= 0) {
            return VALKEY_RDMA_FFM_TIMEOUT;
        }
        if (conn->ssl && conn->tls_want_write) {
            struct pollfd pfds[2];
            pfds[0].fd = conn->tcp_fd;
            pfds[0].events = POLLOUT | POLLIN;
            pfds[0].revents = 0;
            pfds[1].fd = conn->evfd;
            pfds[1].events = POLLIN;
            pfds[1].revents = 0;
            int nfds = (conn->evfd >= 0) ? 2 : 1;
            int pr = poll(pfds, (nfds_t)nfds, (int)rem);
            if (pr < 0) {
                if (errno == EINTR) {
                    continue;
                }
                conn->state.connected = 0;
                conn_set_error(conn, "TLS: poll failed: %s", strerror(errno));
                return VALKEY_RDMA_FFM_ERR;
            }
            if (pr == 0) {
                return VALKEY_RDMA_FFM_TIMEOUT;
            }
            if (nfds == 2 && (pfds[1].revents & POLLIN)) {
                eventfd_ack(conn->evfd);
            }
        } else {
            struct epoll_event evs[2];
            int n = epoll_wait(conn->epoll_fd, evs, 2, (int)rem);
            if (n < 0) {
                if (errno == EINTR) {
                    continue;
                }
                conn->state.connected = 0;
                conn_set_error(conn, "TCP: epoll_wait failed: %s", strerror(errno));
                return VALKEY_RDMA_FFM_ERR;
            }
            if (n == 0) {
                return VALKEY_RDMA_FFM_TIMEOUT;
            }
            for (int i = 0; i < n; i++) {
                if (evs[i].data.fd == conn->evfd) {
                    eventfd_ack(conn->evfd);
                }
            }
        }
        if (UNLIKELY(conn_is_interrupted(conn))) {
            conn->state.connected = 0;
            conn_set_error(conn, "connection interrupted");
            return VALKEY_RDMA_FFM_EOF;
        }
        int64_t avail = tcp_rx_poll(conn);
        if (avail < 0 || avail > (int64_t)previous_avail) {
            return avail;
        }
        if (!conn->state.connected) {
            return VALKEY_RDMA_FFM_EOF;
        }
    }
}

static int64_t tcp_rx_wait(valkey_rdma_conn_t *conn, int32_t timeout_ms) {
    if (conn->state.recv_offset < conn->state.rx_offset) {
        return (int64_t)(conn->state.rx_offset - conn->state.recv_offset);
    }
    return tcp_rx_wait_more(conn, 0, timeout_ms);
}

int64_t valkey_rdma_tcp_rx_wait_more(valkey_rdma_conn_t *conn,
                                     uint32_t previous_avail,
                                     int32_t timeout_ms) {
    return tcp_rx_wait_more(conn, previous_avail, timeout_ms);
}

int64_t valkey_rdma_tcp_send_and_recv(valkey_rdma_conn_t *conn,
                                      uint32_t length,
                                      int32_t timeout_ms) {
    if (UNLIKELY(!conn || !conn->state.connected || conn->tcp_fd < 0)) {
        return VALKEY_RDMA_FFM_EOF;
    }
    if (UNLIKELY(conn_is_interrupted(conn))) {
        conn->state.connected = 0;
        conn_set_error(conn, "connection interrupted");
        return VALKEY_RDMA_FFM_EOF;
    }
    if (UNLIKELY(length == 0)) {
        return tcp_rx_wait(conn, timeout_ms);
    }
    if (UNLIKELY(length > conn->state.tx_length - conn->state.tx_offset)) {
        conn_set_error(conn, "TCP: tx length %u exceeds available %u",
                       length, conn->state.tx_length - conn->state.tx_offset);
        return VALKEY_RDMA_FFM_ERR;
    }

    /* If unread RX bytes already exist (pipelined/push), just send and return them. */
    if (UNLIKELY(conn->state.recv_offset < conn->state.rx_offset)) {
        int32_t rc = tcp_tx_commit_timeout(conn, length, timeout_ms);
        if (UNLIKELY(rc != VALKEY_RDMA_FFM_OK)) {
            return (int64_t)rc;
        }
        return (int64_t)(conn->state.rx_offset - conn->state.recv_offset);
    }

    conn->state.recv_offset = 0;
    conn->state.rx_offset = 0;

    int32_t eff_tmo = timeout_ms > 0 ? timeout_ms : (conn->io_timeout_ms > 0 ? conn->io_timeout_ms : 30000);
    int64_t deadline = monotonic_ms() + eff_tmo;

#if VK_HAVE_IO_URING
    /*
     * Fast path: collapse SEND + RECV into ONE io_uring_enter() syscall with
     * IORING_ENTER_EXT_ARG timeout when payload fits inside SO_SNDBUF (<= 16 KiB).
     */
    if (LIKELY(conn->uring_fd >= 0 && length <= 16384U && conn->state.recv_length > 0)) {
        uint32_t tail = atomic_load_explicit(conn->uring_sq_tail, memory_order_relaxed);
        uint32_t mask = conn->uring_sq_mask;
        uint8_t fixed_flag = conn->uring_fixed_file ? IOSQE_FIXED_FILE : 0;
        int fd = conn->uring_fixed_file ? 0 : conn->tcp_fd;

        struct io_uring_sqe *sqe0 = &conn->uring_sqes[tail & mask];
        memset(sqe0, 0, sizeof(*sqe0));
        sqe0->opcode = IORING_OP_SEND;
        sqe0->flags = IOSQE_IO_LINK | fixed_flag;
        sqe0->fd = fd;
        sqe0->addr = (uint64_t)(uintptr_t)(conn->send_buf + conn->state.tx_offset);
        sqe0->len = length;
        sqe0->msg_flags = MSG_NOSIGNAL | MSG_WAITALL;
        sqe0->user_data = 1;

        struct io_uring_sqe *sqe1 = &conn->uring_sqes[(tail + 1U) & mask];
        memset(sqe1, 0, sizeof(*sqe1));
        sqe1->opcode = IORING_OP_RECV;
        sqe1->flags = fixed_flag;
        sqe1->fd = fd;
        sqe1->addr = (uint64_t)(uintptr_t)conn->recv_buf;
        sqe1->len = conn->state.recv_length;
        sqe1->msg_flags = 0;
        sqe1->user_data = 2;

        int32_t send_res = -EIO;
        int32_t recv_res = -ECANCELED;
        int timed_out = 0;
        if (UNLIKELY(tcp_uring_submit_and_reap(conn, tail + 2U, 2U,
                                               eff_tmo,
                                               &send_res, &recv_res, &timed_out) != VALKEY_RDMA_FFM_OK)) {
            conn->state.connected = 0;
            return VALKEY_RDMA_FFM_ERR;
        }

        if (LIKELY(send_res == (int32_t)length)) {
            conn->state.tx_offset = 0;
            conn->m_tx_bytes += length;
            conn->m_tx_ops++;
            if (LIKELY(recv_res > 0)) {
                conn->state.rx_offset = (uint32_t)recv_res;
                conn->m_rx_bytes += (uint64_t)recv_res;
                return (int64_t)recv_res;
            }
            if (timed_out || recv_res == -ECANCELED || recv_res == -ETIME) {
                conn->state.connected = 0;
                return VALKEY_RDMA_FFM_TIMEOUT;
            }
            if (recv_res == 0) {
                conn->state.connected = 0;
                conn_set_error(conn, "TCP: peer closed connection");
                return VALKEY_RDMA_FFM_EOF;
            }
            if (recv_res == -EAGAIN || recv_res == -EINTR) {
                int64_t rem = deadline - monotonic_ms();
                if (rem <= 0) {
                    conn->state.connected = 0;
                    return VALKEY_RDMA_FFM_TIMEOUT;
                }
                return tcp_rx_wait_more(conn, 0, (int32_t)rem);
            }
            conn->state.connected = 0;
            conn_set_error(conn, "TCP io_uring recv failed: %s", strerror(-recv_res));
            return VALKEY_RDMA_FFM_EOF;
        }

        if (timed_out) {
            conn->state.connected = 0;
            conn_set_error(conn, "TCP io_uring send timeout");
            return VALKEY_RDMA_FFM_TIMEOUT;
        }

        if (send_res > 0 && (uint32_t)send_res < length) {
            /* Rare partial send within deadline: finish remaining bytes, then read reply. */
            conn->state.tx_offset += (uint32_t)send_res;
            conn->m_tx_bytes += (uint64_t)send_res;
            int64_t rem = deadline - monotonic_ms();
            if (rem <= 0) {
                conn->state.connected = 0;
                conn_set_error(conn, "TCP send timeout after partial write");
                return VALKEY_RDMA_FFM_TIMEOUT;
            }
            int32_t rc = tcp_tx_commit_timeout(conn, length - (uint32_t)send_res, (int32_t)rem);
            if (rc != VALKEY_RDMA_FFM_OK) {
                conn->state.connected = 0;
                return (int64_t)rc;
            }
            if (recv_res > 0) {
                conn->state.rx_offset = (uint32_t)recv_res;
                conn->m_rx_bytes += (uint64_t)recv_res;
                return (int64_t)recv_res;
            }
            rem = deadline - monotonic_ms();
            if (rem <= 0) {
                conn->state.connected = 0;
                return VALKEY_RDMA_FFM_TIMEOUT;
            }
            return tcp_rx_wait_more(conn, 0, (int32_t)rem);
        }

        conn->state.connected = 0;
        if (send_res == -ECANCELED || send_res == -ETIME) {
            conn_set_error(conn, "TCP io_uring send timeout");
            return VALKEY_RDMA_FFM_TIMEOUT;
        }
        conn_set_error(conn, "TCP io_uring send failed: %s",
                       send_res < 0 ? strerror(-send_res) : "peer closed");
        return VALKEY_RDMA_FFM_EOF;
    }
#endif

    /* Large TX (> 16 KiB) or epoll fallback: single deadline across send + recv (CE-5). */
    int32_t rc = tcp_tx_commit_timeout(conn, length, eff_tmo);
    if (UNLIKELY(rc != VALKEY_RDMA_FFM_OK)) {
        return (int64_t)rc;
    }
    int64_t rem = deadline - monotonic_ms();
    if (rem <= 0) {
        conn->state.connected = 0;
        conn_set_error(conn, "TCP: I/O timeout");
        return VALKEY_RDMA_FFM_TIMEOUT;
    }
    return tcp_rx_wait_more(conn, 0, (int32_t)rem);
}

/*-------------------------------------------------------------------------
 * Public Connection Lifecycle API
 *-------------------------------------------------------------------------
 */

valkey_rdma_conn_t *valkey_rdma_connect(const char *host,
                                        int32_t port,
                                        const char *src_addr,
                                        uint32_t rx_buf_size,
                                        int32_t timeout_ms,
                                        int32_t busy_poll,
                                        char *err_buf,
                                        uint32_t err_buf_len) {
    if (!host || port <= 0 || port > 65535) {
        copy_err_buf(err_buf, err_buf_len, "RDMA: invalid host or port");
        return NULL;
    }

    if (valkey_rdma_init() != VALKEY_RDMA_FFM_OK) {
        copy_err_buf(err_buf, err_buf_len, "RDMA: librdmacm.so.1 / libibverbs.so.1 not available");
        return NULL;
    }

    if (timeout_ms <= 0) {
        timeout_ms = 5000;
    }

    /* Cache-line align the connection struct so `state` sits on cache line 0. */
    valkey_rdma_conn_t *conn = NULL;
    if (posix_memalign((void **)&conn, 64, sizeof(*conn)) != 0 || !conn) {
        copy_err_buf(err_buf, err_buf_len, "RDMA: out of memory");
        return NULL;
    }
    memset(conn, 0, sizeof(*conn));
    conn->transport = VALKEY_TRANSPORT_RDMA;
    conn->tcp_fd = -1;
    conn->epoll_fd = -1;
    conn->evfd = -1;
    conn->busy_poll = busy_poll ? 1 : 0;

    struct rdma_addrinfo hints;
    struct rdma_addrinfo *addrinfo = NULL;
    char port_str[16];
    int64_t deadline = monotonic_ms() + timeout_ms;

    conn->cm_channel = g_syms.rdma_create_event_channel();
    if (!conn->cm_channel) {
        conn_set_error(conn, "RDMA: rdma_create_event_channel failed: %s", strerror(errno));
        goto fail;
    }

    if (set_fd_nonblock(conn->cm_channel->fd) != 0) {
        conn_set_error(conn, "RDMA: set cm_channel nonblock failed");
        goto fail;
    }

    if (g_syms.rdma_create_id(conn->cm_channel, &conn->cm_id, conn, RDMA_PS_TCP) != 0) {
        conn_set_error(conn, "RDMA: rdma_create_id failed: %s", strerror(errno));
        goto fail;
    }

    if (src_addr && src_addr[0] != '\0') {
        memset(&hints, 0, sizeof(hints));
        hints.ai_flags = RAI_PASSIVE;
        hints.ai_port_space = RDMA_PS_TCP;
        if (g_syms.rdma_getaddrinfo(src_addr, "0", &hints, &addrinfo) != 0) {
            conn_set_error(conn, "RDMA: rdma_getaddrinfo(src=%s) failed: %s", src_addr, strerror(errno));
            goto fail;
        }
        if (g_syms.rdma_bind_addr(conn->cm_id, addrinfo->ai_src_addr) != 0) {
            conn_set_error(conn, "RDMA: rdma_bind_addr(%s) failed: %s", src_addr, strerror(errno));
            goto fail;
        }
        g_syms.rdma_freeaddrinfo(addrinfo);
        addrinfo = NULL;
    }

    memset(&hints, 0, sizeof(hints));
    hints.ai_port_space = RDMA_PS_TCP;
    snprintf(port_str, sizeof(port_str), "%d", port);
    if (g_syms.rdma_getaddrinfo(host, port_str, &hints, &addrinfo) != 0) {
        conn_set_error(conn, "RDMA: rdma_getaddrinfo(%s:%d) failed: %s", host, port, strerror(errno));
        goto fail;
    }

    conn->evfd = eventfd(0, EFD_CLOEXEC | EFD_NONBLOCK);
    if (conn->evfd < 0) {
        conn_set_error(conn, "RDMA: eventfd failed");
        goto fail;
    }

    conn->epoll_fd = epoll_create1(EPOLL_CLOEXEC);
    if (conn->epoll_fd < 0) {
        conn_set_error(conn, "RDMA: epoll_create1 failed");
        goto fail;
    }

    if (epoll_add_fd(conn->epoll_fd, conn->evfd) != 0 ||
        epoll_add_fd(conn->epoll_fd, conn->cm_channel->fd) != 0) {
        conn_set_error(conn, "RDMA: epoll_ctl add failed");
        goto fail;
    }

    int64_t rem = deadline - monotonic_ms();
    if (rem <= 0) {
        conn_set_error(conn, "RDMA: connect timeout");
        goto fail;
    }

    if (g_syms.rdma_resolve_addr(conn->cm_id, NULL, addrinfo->ai_dst_addr, (int)rem) != 0) {
        conn_set_error(conn, "RDMA: rdma_resolve_addr(%s:%d) failed: %s", host, port, strerror(errno));
        goto fail;
    }

    while (!conn->state.connected) {
        rem = deadline - monotonic_ms();
        if (rem <= 0) {
            conn_set_error(conn, "RDMA: connect timeout waiting for ESTABLISHED");
            goto fail;
        }

        struct epoll_event ev;
        int n = epoll_wait(conn->epoll_fd, &ev, 1, (int)rem);
        if (n < 0) {
            if (errno == EINTR) {
                continue;
            }
            conn_set_error(conn, "RDMA: epoll_wait(connect) failed: %s", strerror(errno));
            goto fail;
        }
        if (n == 0) {
            conn_set_error(conn, "RDMA: connect timeout");
            goto fail;
        }

        if (ev.data.fd == conn->cm_channel->fd) {
            int rc = handle_cm_events(conn, rx_buf_size, (int32_t)rem);
            if (rc != VALKEY_RDMA_FFM_OK) {
                goto fail;
            }
        }
    }

    while (conn->state.tx_length == 0) {
        if (poll_cq_drain(conn) != VALKEY_RDMA_FFM_OK) {
            goto fail;
        }
        if (conn->state.tx_length > 0) {
            break;
        }

        rem = deadline - monotonic_ms();
        if (rem <= 0) {
            conn_set_error(conn, "RDMA: timeout waiting for server RegisterXferMemory");
            goto fail;
        }

        int rc = wait_epoll_events(conn, (int32_t)rem);
        if (rc != VALKEY_RDMA_FFM_OK) {
            goto fail;
        }
    }

    if (addrinfo) {
        g_syms.rdma_freeaddrinfo(addrinfo);
    }
    return conn;

fail:
    copy_err_buf(err_buf, err_buf_len, conn->last_error);
    if (addrinfo) {
        g_syms.rdma_freeaddrinfo(addrinfo);
    }
    valkey_rdma_close(conn);
    return NULL;
}

valkey_rdma_conn_t *valkey_rdma_connect_tls(const char *host,
                                            int32_t port,
                                            const char *src_addr,
                                            uint32_t rx_buf_size,
                                            int32_t timeout_ms,
                                            int32_t busy_poll,
                                            int32_t transport,
                                            int32_t tcp_fallback_port,
                                            const valkey_rdma_tls_config_t *tls_cfg,
                                            char *err_buf,
                                            uint32_t err_buf_len) {
    int want_tls = (tls_cfg != NULL && tls_cfg->enabled != 0);
    if (transport == VALKEY_TRANSPORT_UNIX || is_unix_socket_host(host, NULL)) {
        if (want_tls) {
            copy_err_buf(err_buf, err_buf_len, "TLS: not supported over UNIX domain sockets");
            return NULL;
        }
        return tcp_connect_internal(host, 0, src_addr, rx_buf_size, timeout_ms, busy_poll, 1, NULL, err_buf, err_buf_len);
    }
    if (transport == VALKEY_TRANSPORT_TCP) {
        int32_t target_port = (port > 0) ? port : tcp_fallback_port;
        return tcp_connect_internal(host, target_port, src_addr, rx_buf_size, timeout_ms, busy_poll, 0, tls_cfg, err_buf, err_buf_len);
    }
    if (transport == VALKEY_TRANSPORT_AUTO) {
        if (want_tls) {
            /* Never silently downgrade an explicit TLS requirement to cleartext RDMA.
             * Honor tcp_fallback_port first (matching the cleartext AUTO TCP path). */
            int32_t target_port = (tcp_fallback_port > 0) ? tcp_fallback_port : port;
            return tcp_connect_internal(host, target_port, src_addr, rx_buf_size, timeout_ms, busy_poll, 0, tls_cfg, err_buf, err_buf_len);
        }
        char rdma_err[256] = {0};
        if (valkey_rdma_is_available()) {
            valkey_rdma_conn_t *c = valkey_rdma_connect(
                host, port, src_addr, rx_buf_size, timeout_ms, busy_poll, rdma_err, sizeof(rdma_err));
            if (c) {
                return c;
            }
        }
        int32_t fb_port = (tcp_fallback_port > 0) ? tcp_fallback_port : port;
        char tcp_err[256] = {0};
        valkey_rdma_conn_t *tc = tcp_connect_internal(
            host, fb_port, src_addr, rx_buf_size, timeout_ms, busy_poll, 0, NULL, tcp_err, sizeof(tcp_err));
        if (!tc && err_buf && err_buf_len > 0) {
            snprintf(err_buf, err_buf_len, "AUTO connect failed (RDMA: %s; TCP:%d: %s)",
                     rdma_err[0] ? rdma_err : "unavailable", fb_port, tcp_err);
        }
        return tc;
    }
    if (want_tls) {
        copy_err_buf(err_buf, err_buf_len, "TLS: only supported over TCP transport, not RDMA");
        return NULL;
    }
    return valkey_rdma_connect(host, port, src_addr, rx_buf_size, timeout_ms, busy_poll, err_buf, err_buf_len);
}

valkey_rdma_conn_t *valkey_rdma_connect_ex(const char *host,
                                           int32_t port,
                                           const char *src_addr,
                                           uint32_t rx_buf_size,
                                           int32_t timeout_ms,
                                           int32_t busy_poll,
                                           int32_t transport,
                                           int32_t tcp_fallback_port,
                                           char *err_buf,
                                           uint32_t err_buf_len) {
    return valkey_rdma_connect_tls(host, port, src_addr, rx_buf_size, timeout_ms, busy_poll,
                                   transport, tcp_fallback_port, NULL, err_buf, err_buf_len);
}

void valkey_rdma_close(valkey_rdma_conn_t *conn) {
    if (!conn) {
        return;
    }

    if (conn->transport != VALKEY_TRANSPORT_RDMA) {
        conn->state.connected = 0;
#if VK_HAVE_IO_URING
        tcp_uring_destroy(conn);
#endif
        if (conn->ssl) {
            if (g_tls_init_state == 1) {
                vk_sigpipe_guard_t spg;
                vk_sigpipe_suppress(&spg);
                (void)g_tls.SSL_shutdown(conn->ssl);
                vk_sigpipe_restore(&spg);
                g_tls.ERR_clear_error();
                g_tls.SSL_free(conn->ssl);
            }
            conn->ssl = NULL;
        }
        if (conn->ssl_ctx) {
            if (g_tls_init_state == 1) {
                g_tls.SSL_CTX_free(conn->ssl_ctx);
            }
            conn->ssl_ctx = NULL;
        }
        if (conn->tcp_fd >= 0) {
            close(conn->tcp_fd);
            conn->tcp_fd = -1;
        }
        free(conn->send_buf);
        conn->send_buf = NULL;
        free(conn->recv_buf);
        conn->recv_buf = NULL;
        if (conn->evfd >= 0) {
            close(conn->evfd);
            conn->evfd = -1;
        }
        if (conn->epoll_fd >= 0) {
            close(conn->epoll_fd);
            conn->epoll_fd = -1;
        }
        free(conn);
        return;
    }

    if (conn->cq) {
        (void)poll_cq_drain(conn);
    }

    if (conn->cm_id && conn->state.connected) {
        g_syms.rdma_disconnect(conn->cm_id);
        conn->state.connected = 0;
    }

    if (conn->qp) {
        g_syms.ibv_destroy_qp(conn->qp);
        conn->qp = NULL;
        if (conn->cm_id) {
            conn->cm_id->qp = NULL;
        }
    }

    if (conn->cq) {
        g_syms.ibv_destroy_cq(conn->cq);
        conn->cq = NULL;
    }

    destroy_io_buffers(conn);

    if (conn->comp_channel) {
        g_syms.ibv_destroy_comp_channel(conn->comp_channel);
        conn->comp_channel = NULL;
    }

    if (conn->pd) {
        g_syms.ibv_dealloc_pd(conn->pd);
        conn->pd = NULL;
    }

    if (conn->cm_id) {
        g_syms.rdma_destroy_id(conn->cm_id);
        conn->cm_id = NULL;
    }

    if (conn->cm_channel) {
        g_syms.rdma_destroy_event_channel(conn->cm_channel);
        conn->cm_channel = NULL;
    }

    if (conn->evfd >= 0) {
        close(conn->evfd);
        conn->evfd = -1;
    }

    if (conn->epoll_fd >= 0) {
        close(conn->epoll_fd);
        conn->epoll_fd = -1;
    }

    free(conn);
}

void valkey_rdma_conn_interrupt(valkey_rdma_conn_t *conn) {
    if (!conn) {
        return;
    }
    atomic_store_explicit(&conn->interrupted, 1, memory_order_release);
    if (conn->transport != VALKEY_TRANSPORT_RDMA && conn->tcp_fd >= 0) {
        (void)shutdown(conn->tcp_fd, SHUT_RDWR);
    }
    if (conn->evfd >= 0) {
        eventfd_kick(conn->evfd);
    }
}

void valkey_rdma_mark_disconnected(valkey_rdma_conn_t *conn) {
    if (conn) {
        conn->state.connected = 0;
    }
}

int32_t valkey_rdma_is_connected(valkey_rdma_conn_t *conn) {
    return (conn && conn->state.connected && !conn_is_interrupted(conn)) ? 1 : 0;
}

int32_t valkey_rdma_conn_transport(valkey_rdma_conn_t *conn) {
    return conn ? conn->transport : VALKEY_RDMA_FFM_ERR;
}

int32_t valkey_rdma_conn_is_tls(valkey_rdma_conn_t *conn) {
    return (conn && conn->ssl != NULL) ? 1 : 0;
}

int32_t valkey_rdma_conn_uses_iouring(valkey_rdma_conn_t *conn) {
#if VK_HAVE_IO_URING
    return (conn && conn->transport != VALKEY_TRANSPORT_RDMA && conn->uring_fd >= 0) ? 1 : 0;
#else
    (void)conn;
    return 0;
#endif
}

void valkey_rdma_conn_set_io_timeout(valkey_rdma_conn_t *conn, int32_t timeout_ms) {
    if (conn && timeout_ms > 0) {
        conn->io_timeout_ms = timeout_ms;
    }
}

int32_t valkey_rdma_conn_get_metrics(valkey_rdma_conn_t *conn, valkey_rdma_metrics_t *out) {
    if (!conn || !out) {
        return VALKEY_RDMA_FFM_ERR;
    }
    memset(out, 0, sizeof(*out));
    out->tx_bytes = conn->m_tx_bytes;
    out->rx_bytes = conn->m_rx_bytes;
    out->tx_ops = conn->m_tx_ops;
    out->rx_wraps = conn->m_rx_wraps;
    out->cq_errors = conn->m_cq_errors;
    out->active_transport = conn->transport;
    return VALKEY_RDMA_FFM_OK;
}

const char *valkey_rdma_last_error(valkey_rdma_conn_t *conn) {
    if (!conn) {
        return "null connection";
    }
    return conn->last_error;
}

/*-------------------------------------------------------------------------
 * Zero-Copy TX & Fused TX+RX Hot-Path API
 *-------------------------------------------------------------------------
 */

int64_t valkey_rdma_tx_acquire(valkey_rdma_conn_t *conn, void **out_ptr, int32_t timeout_ms) {
    if (UNLIKELY(!conn || !conn->state.connected)) {
        return VALKEY_RDMA_FFM_EOF;
    }

    if (LIKELY(conn->state.tx_offset < conn->state.tx_length)) {
        if (out_ptr) {
            *out_ptr = conn->send_buf + conn->state.tx_offset;
        }
        return (int64_t)(conn->state.tx_length - conn->state.tx_offset);
    }

    if (UNLIKELY(conn->transport != VALKEY_TRANSPORT_RDMA)) {
        if (out_ptr) {
            *out_ptr = conn->send_buf + conn->state.tx_offset;
        }
        return (int64_t)(conn->state.tx_length - conn->state.tx_offset);
    }

    int rc = poll_cq_drain(conn);
    if (UNLIKELY(rc != VALKEY_RDMA_FFM_OK)) {
        return rc;
    }

    if (conn->state.tx_offset < conn->state.tx_length) {
        if (out_ptr) {
            *out_ptr = conn->send_buf + conn->state.tx_offset;
        }
        return (int64_t)(conn->state.tx_length - conn->state.tx_offset);
    }

    if (timeout_ms == 0) {
        return 0;
    }

    int64_t deadline = monotonic_ms() + (timeout_ms > 0 ? timeout_ms : 5000);
    while (conn->state.tx_offset >= conn->state.tx_length) {
        if (UNLIKELY(conn_is_interrupted(conn))) {
            conn->state.connected = 0;
            conn_set_error(conn, "connection interrupted");
            return VALKEY_RDMA_FFM_EOF;
        }
        if (conn->busy_poll) {
            rc = poll_cq_drain(conn);
            if (rc != VALKEY_RDMA_FFM_OK) {
                return rc;
            }
            if (conn->state.tx_offset < conn->state.tx_length) {
                break;
            }
            if (monotonic_ms() >= deadline) {
                return VALKEY_RDMA_FFM_TIMEOUT;
            }
            CPU_RELAX();
        } else {
            int64_t rem = deadline - monotonic_ms();
            if (rem <= 0) {
                return VALKEY_RDMA_FFM_TIMEOUT;
            }
            if (ibv_req_notify_cq(conn->cq, 0) != 0) {
                return VALKEY_RDMA_FFM_ERR;
            }
            rc = poll_cq_drain(conn);
            if (rc != VALKEY_RDMA_FFM_OK) {
                return rc;
            }
            if (conn->state.tx_offset < conn->state.tx_length) {
                break;
            }
            rc = wait_epoll_events(conn, (int32_t)rem);
            if (rc != VALKEY_RDMA_FFM_OK) {
                return rc;
            }
        }
    }

    if (out_ptr) {
        *out_ptr = conn->send_buf + conn->state.tx_offset;
    }
    return (int64_t)(conn->state.tx_length - conn->state.tx_offset);
}

/*
 * tx_post_inline
 *      Fast-path internal send helper using pre-populated tx_sge / tx_wr
 *      templates. Only 5 fields are updated before ringing the TX doorbell.
 */
static inline int32_t tx_post_inline(valkey_rdma_conn_t *conn, uint32_t length) {
    if (UNLIKELY(!conn || !conn->state.connected)) {
        return VALKEY_RDMA_FFM_EOF;
    }
    if (UNLIKELY(length == 0)) {
        return VALKEY_RDMA_FFM_OK;
    }
    if (UNLIKELY(length > conn->state.tx_length - conn->state.tx_offset)) {
        conn_set_error(conn, "RDMA: tx_commit length %u exceeds available %u",
                       length, conn->state.tx_length - conn->state.tx_offset);
        return VALKEY_RDMA_FFM_ERR;
    }

    if (UNLIKELY(conn->pending_signaled >= (VK_RDMA_MAX_WQE / (VK_RDMA_SIGNAL_MASK + 1U)) / 2U)) {
        int rc = poll_cq_drain(conn);
        if (UNLIKELY(rc != VALKEY_RDMA_FFM_OK)) {
            return rc;
        }
    }

    uint32_t off = conn->state.tx_offset;
    conn->tx_sge.addr = (uint64_t)(uintptr_t)(conn->send_buf + off);
    conn->tx_sge.length = length;
    conn->tx_wr.imm_data = htonl(length);
    conn->tx_wr.wr.rdma.remote_addr = conn->remote_tx_addr + off;

    unsigned int flags = (length <= conn->max_inline_data) ? IBV_SEND_INLINE : 0;
    if (UNLIKELY((++conn->send_ops & VK_RDMA_SIGNAL_MASK) == 0)) {
        flags |= IBV_SEND_SIGNALED;
        conn->pending_signaled++;
    }
    conn->tx_wr.send_flags = flags;

    struct ibv_send_wr *bad_wr = NULL;
    int rc = ibv_post_send(conn->qp, &conn->tx_wr, &bad_wr);
    if (UNLIKELY(rc != 0)) {
        conn->state.connected = 0;
        conn_set_error(conn, "RDMA: ibv_post_send(RDMA_WRITE_WITH_IMM) failed: %d", rc);
        return VALKEY_RDMA_FFM_ERR;
    }

    conn->state.tx_offset = off + length;
    conn->m_tx_bytes += length;
    conn->m_tx_ops++;
    return VALKEY_RDMA_FFM_OK;
}

int32_t valkey_rdma_tx_commit(valkey_rdma_conn_t *conn, uint32_t length) {
    if (UNLIKELY(conn && conn->transport != VALKEY_TRANSPORT_RDMA)) {
        return tcp_tx_commit(conn, length);
    }
    int32_t rc = tx_post_inline(conn, length);
    if (UNLIKELY(rc != VALKEY_RDMA_FFM_OK)) {
        return rc;
    }
    if (!conn->busy_poll && conn->state.recv_offset < conn->state.rx_offset) {
        eventfd_kick(conn->evfd);
    }
    return VALKEY_RDMA_FFM_OK;
}

/*
 * valkey_rdma_rx_poll_spin
 *      Bounded userspace CQ spin (over RDMA) or non-blocking TCP poll.
 *
 * Polls ibv_poll_cq() up to `max_spins` times without crossing back into Java,
 * returning immediately once any unread RX bytes are present.
 */
int64_t valkey_rdma_rx_poll_spin(valkey_rdma_conn_t *conn, int32_t max_spins) {
    if (UNLIKELY(!conn)) {
        return VALKEY_RDMA_FFM_ERR;
    }
    if (UNLIKELY(conn->transport != VALKEY_TRANSPORT_RDMA)) {
        return tcp_rx_poll(conn);
    }
    if (conn->state.recv_offset < conn->state.rx_offset) {
        return (int64_t)(conn->state.rx_offset - conn->state.recv_offset);
    }
    if (max_spins < 1) {
        max_spins = 1;
    }

    for (int32_t i = 0; i < max_spins; i++) {
        int rc = poll_cq_drain(conn);
        if (UNLIKELY(rc != VALKEY_RDMA_FFM_OK)) {
            return rc;
        }
        if (conn->state.recv_offset < conn->state.rx_offset) {
            return (int64_t)(conn->state.rx_offset - conn->state.recv_offset);
        }
        if (UNLIKELY(!conn->state.connected)) {
            return VALKEY_RDMA_FFM_EOF;
        }
        CPU_RELAX();
    }
    return 0;
}

/*
 * valkey_rdma_tx_commit_and_poll
 *      Fused TX doorbell + bounded userspace CQ spin in a single FFM downcall.
 *      Cuts synchronous Valkey RTT down to 1 FFM transition total.
 */
int64_t valkey_rdma_tx_commit_and_poll(valkey_rdma_conn_t *conn, uint32_t length, int32_t max_spins) {
    if (UNLIKELY(conn && conn->transport != VALKEY_TRANSPORT_RDMA)) {
        int32_t rc = tcp_tx_commit(conn, length);
        if (UNLIKELY(rc != VALKEY_RDMA_FFM_OK)) {
            return (int64_t)rc;
        }
        return tcp_rx_poll(conn);
    }
    int32_t rc = tx_post_inline(conn, length);
    if (UNLIKELY(rc != VALKEY_RDMA_FFM_OK)) {
        return (int64_t)rc;
    }
    return valkey_rdma_rx_poll_spin(conn, max_spins);
}

int64_t valkey_rdma_write(valkey_rdma_conn_t *conn, const void *data, uint32_t length, int32_t timeout_ms) {
    if (UNLIKELY(!conn || !conn->state.connected)) {
        return VALKEY_RDMA_FFM_EOF;
    }
    if (length == 0) {
        return 0;
    }

    int32_t tmo = timeout_ms > 0 ? timeout_ms : (conn->io_timeout_ms > 0 ? conn->io_timeout_ms : 5000);
    int64_t deadline = monotonic_ms() + tmo;

    const uint8_t *src = (const uint8_t *)data;
    uint32_t written = 0;

    while (written < length) {
        int64_t rem_ms = deadline - monotonic_ms();
        if (rem_ms <= 0) {
            conn->state.connected = 0;
            conn_set_error(conn, "write timeout after %u/%u bytes", written, length);
            return VALKEY_RDMA_FFM_TIMEOUT;
        }
        int32_t chunk_tmo = rem_ms > INT32_MAX ? INT32_MAX : (int32_t)rem_ms;

        void *dst = NULL;
        int64_t avail = valkey_rdma_tx_acquire(conn, &dst, chunk_tmo);
        if (avail <= 0) {
            conn->state.connected = 0;
            if (conn->last_error[0] == '\0') {
                conn_set_error(conn, "TX acquire %s after %u/%u bytes",
                               avail == VALKEY_RDMA_FFM_TIMEOUT || avail == 0 ? "timeout" : "failed",
                               written, length);
            }
            return avail < 0 ? avail : VALKEY_RDMA_FFM_TIMEOUT;
        }

        uint32_t chunk = length - written;
        if ((int64_t)chunk > avail) {
            chunk = (uint32_t)avail;
        }

        memcpy(dst, src + written, chunk);
        int rc;
        if (conn->transport != VALKEY_TRANSPORT_RDMA) {
            rc = tcp_tx_commit_timeout(conn, chunk, chunk_tmo);
        } else {
            rc = valkey_rdma_tx_commit(conn, chunk);
        }
        if (rc != VALKEY_RDMA_FFM_OK) {
            conn->state.connected = 0;
            return rc;
        }

        written += chunk;
    }

    return (int64_t)written;
}

/*-------------------------------------------------------------------------
 * Zero-Copy RX API
 *-------------------------------------------------------------------------
 */

int64_t valkey_rdma_rx_poll(valkey_rdma_conn_t *conn) {
    if (UNLIKELY(!conn)) {
        return VALKEY_RDMA_FFM_ERR;
    }
    if (UNLIKELY(conn->transport != VALKEY_TRANSPORT_RDMA)) {
        return tcp_rx_poll(conn);
    }
    int rc = poll_cq_drain(conn);
    if (UNLIKELY(rc != VALKEY_RDMA_FFM_OK)) {
        return rc;
    }
    if (conn->state.recv_offset < conn->state.rx_offset) {
        return (int64_t)(conn->state.rx_offset - conn->state.recv_offset);
    }
    return LIKELY(conn->state.connected) ? 0 : VALKEY_RDMA_FFM_EOF;
}

int64_t valkey_rdma_rx_wait(valkey_rdma_conn_t *conn, int32_t timeout_ms, int32_t spin_us) {
    if (UNLIKELY(!conn)) {
        return VALKEY_RDMA_FFM_ERR;
    }
    if (UNLIKELY(conn->transport != VALKEY_TRANSPORT_RDMA)) {
        return tcp_rx_wait(conn, timeout_ms);
    }

    int64_t avail = valkey_rdma_rx_poll(conn);
    if (avail != 0) {
        return avail;
    }

    if (spin_us > 0) {
        int64_t spin_deadline = monotonic_us() + spin_us;
        for (;;) {
            if (UNLIKELY(conn_is_interrupted(conn))) {
                conn->state.connected = 0;
                conn_set_error(conn, "connection interrupted");
                return VALKEY_RDMA_FFM_EOF;
            }
            avail = valkey_rdma_rx_poll_spin(conn, 64);
            if (avail != 0) {
                return avail;
            }
            if (monotonic_us() >= spin_deadline) {
                break;
            }
        }
    }

    if (timeout_ms == 0) {
        return 0;
    }

    int64_t deadline = monotonic_ms() + (timeout_ms > 0 ? timeout_ms : 30000);
    for (;;) {
        if (ibv_req_notify_cq(conn->cq, 0) != 0) {
            conn->state.connected = 0;
            conn_set_error(conn, "RDMA: ibv_req_notify_cq failed");
            return VALKEY_RDMA_FFM_ERR;
        }

        avail = valkey_rdma_rx_poll(conn);
        if (avail != 0) {
            return avail;
        }

        int64_t rem = deadline - monotonic_ms();
        if (rem <= 0) {
            return VALKEY_RDMA_FFM_TIMEOUT;
        }

        int rc = wait_epoll_events(conn, (int32_t)rem);
        if (rc != VALKEY_RDMA_FFM_OK) {
            return rc;
        }

        if (conn->state.recv_offset < conn->state.rx_offset) {
            return (int64_t)(conn->state.rx_offset - conn->state.recv_offset);
        }
        if (!conn->state.connected) {
            return VALKEY_RDMA_FFM_EOF;
        }
    }
}

/*
 * valkey_rdma_rx_wait_more
 *      Wait until unread RX bytes strictly exceed `previous_avail`, honouring
 *      a single deadline of `timeout_ms` ms across CQ spin + epoll waits (CE-4).
 */
int64_t valkey_rdma_rx_wait_more(valkey_rdma_conn_t *conn,
                                 uint32_t previous_avail,
                                 int32_t timeout_ms,
                                 int32_t spin_us) {
    if (UNLIKELY(!conn)) {
        return VALKEY_RDMA_FFM_ERR;
    }
    if (UNLIKELY(conn->transport != VALKEY_TRANSPORT_RDMA)) {
        return tcp_rx_wait_more(conn, previous_avail, timeout_ms);
    }

    int64_t avail = valkey_rdma_rx_poll(conn);
    if (avail < 0 || avail > (int64_t)previous_avail) {
        return avail;
    }
    if (!conn->state.connected) {
        return VALKEY_RDMA_FFM_EOF;
    }

    if (spin_us > 0) {
        int64_t spin_deadline = monotonic_us() + spin_us;
        for (;;) {
            if (UNLIKELY(conn_is_interrupted(conn))) {
                conn->state.connected = 0;
                conn_set_error(conn, "connection interrupted");
                return VALKEY_RDMA_FFM_EOF;
            }
            for (int i = 0; i < 64; i++) {
                int rc = poll_cq_drain(conn);
                if (UNLIKELY(rc != VALKEY_RDMA_FFM_OK)) {
                    return rc;
                }
                int64_t cur = (int64_t)(conn->state.rx_offset - conn->state.recv_offset);
                if (cur > (int64_t)previous_avail) {
                    return cur;
                }
                if (UNLIKELY(!conn->state.connected)) {
                    return VALKEY_RDMA_FFM_EOF;
                }
                CPU_RELAX();
            }
            if (monotonic_us() >= spin_deadline) {
                break;
            }
        }
    }

    if (timeout_ms == 0) {
        return 0;
    }

    int64_t deadline = monotonic_ms() + (timeout_ms > 0 ? timeout_ms : 30000);
    for (;;) {
        if (ibv_req_notify_cq(conn->cq, 0) != 0) {
            conn->state.connected = 0;
            conn_set_error(conn, "RDMA: ibv_req_notify_cq failed");
            return VALKEY_RDMA_FFM_ERR;
        }

        avail = valkey_rdma_rx_poll(conn);
        if (avail < 0 || avail > (int64_t)previous_avail) {
            return avail;
        }
        if (!conn->state.connected) {
            return VALKEY_RDMA_FFM_EOF;
        }

        int64_t rem = deadline - monotonic_ms();
        if (rem <= 0) {
            return VALKEY_RDMA_FFM_TIMEOUT;
        }

        int rc = wait_epoll_events(conn, (int32_t)rem);
        if (rc != VALKEY_RDMA_FFM_OK) {
            return rc;
        }

        int64_t cur = (int64_t)(conn->state.rx_offset - conn->state.recv_offset);
        if (cur > (int64_t)previous_avail) {
            return cur;
        }
        if (!conn->state.connected) {
            return VALKEY_RDMA_FFM_EOF;
        }
    }
}

int32_t valkey_rdma_rx_consume(valkey_rdma_conn_t *conn, uint32_t consumed) {
    if (UNLIKELY(!conn)) {
        return VALKEY_RDMA_FFM_ERR;
    }
    if (UNLIKELY(consumed > conn->state.rx_offset - conn->state.recv_offset)) {
        conn_set_error(conn, "RDMA: rx_consume %u exceeds available %u",
                       consumed, conn->state.rx_offset - conn->state.recv_offset);
        return VALKEY_RDMA_FFM_ERR;
    }

    conn->state.recv_offset += consumed;

    if (UNLIKELY(conn->state.recv_offset == conn->state.recv_length)) {
        conn->m_rx_wraps++;
        if (UNLIKELY(conn->transport != VALKEY_TRANSPORT_RDMA)) {
            conn->state.recv_offset = 0;
            conn->state.rx_offset = 0;
            return VALKEY_RDMA_FFM_OK;
        }
        /* Flush any deferred recv WRs before granting the next RX buffer cycle. */
        if (UNLIKELY(flush_recv_repost(conn) != VALKEY_RDMA_FFM_OK)) {
            return VALKEY_RDMA_FFM_ERR;
        }
        return register_rx_memory(conn);
    }

    return VALKEY_RDMA_FFM_OK;
}

int64_t valkey_rdma_process_events(valkey_rdma_conn_t *conn) {
    if (UNLIKELY(!conn)) {
        return VALKEY_RDMA_FFM_ERR;
    }
    if (UNLIKELY(conn->transport != VALKEY_TRANSPORT_RDMA)) {
        return tcp_rx_poll(conn);
    }
    int rc = wait_epoll_events(conn, 0);
    if (rc != VALKEY_RDMA_FFM_OK && rc != VALKEY_RDMA_FFM_TIMEOUT) {
        return rc;
    }
    rc = poll_cq_drain(conn);
    if (rc != VALKEY_RDMA_FFM_OK) {
        return rc;
    }
    if (!conn->state.connected && conn->state.recv_offset == conn->state.rx_offset) {
        return VALKEY_RDMA_FFM_EOF;
    }
    return (int64_t)(conn->state.rx_offset - conn->state.recv_offset);
}

/*-------------------------------------------------------------------------
 * Direct Zero-Copy Buffer Accessors (all FFM critical-safe)
 *-------------------------------------------------------------------------
 */

void *valkey_rdma_rx_base(valkey_rdma_conn_t *conn) {
    return conn ? conn->recv_buf : NULL;
}

uint32_t valkey_rdma_rx_capacity(valkey_rdma_conn_t *conn) {
    return conn ? conn->state.recv_length : 0;
}

uint32_t valkey_rdma_rx_pos(valkey_rdma_conn_t *conn) {
    return conn ? conn->state.recv_offset : 0;
}

uint32_t valkey_rdma_rx_available(valkey_rdma_conn_t *conn) {
    return (conn && conn->state.rx_offset >= conn->state.recv_offset)
               ? (conn->state.rx_offset - conn->state.recv_offset)
               : 0;
}

void *valkey_rdma_tx_base(valkey_rdma_conn_t *conn) {
    return conn ? conn->send_buf : NULL;
}

uint32_t valkey_rdma_tx_capacity(valkey_rdma_conn_t *conn) {
    return conn ? conn->state.tx_length : 0;
}

uint32_t valkey_rdma_tx_pos(valkey_rdma_conn_t *conn) {
    return conn ? conn->state.tx_offset : 0;
}

uint32_t valkey_rdma_tx_available(valkey_rdma_conn_t *conn) {
    return (conn && conn->state.tx_length >= conn->state.tx_offset)
               ? (conn->state.tx_length - conn->state.tx_offset)
               : 0;
}

int32_t valkey_rdma_epoll_fd(valkey_rdma_conn_t *conn) {
    return conn ? conn->epoll_fd : -1;
}

int32_t valkey_rdma_arm_cq(valkey_rdma_conn_t *conn) {
    if (!conn) {
        return VALKEY_RDMA_FFM_ERR;
    }
    if (conn->transport != VALKEY_TRANSPORT_RDMA) {
        return VALKEY_RDMA_FFM_OK;
    }
    if (!conn->cq) {
        return VALKEY_RDMA_FFM_ERR;
    }
    return ibv_req_notify_cq(conn->cq, 0) == 0 ? VALKEY_RDMA_FFM_OK : VALKEY_RDMA_FFM_ERR;
}

/*-------------------------------------------------------------------------
 * Multi-Connection Selector for Netty RdmaEventLoop
 *-------------------------------------------------------------------------
 */

#define SELECTOR_WAKE_TAG UINT64_MAX

struct valkey_rdma_selector {
    int epfd;
    int wake_fd;
};

valkey_rdma_selector_t *valkey_rdma_selector_create(void) {
    valkey_rdma_selector_t *sel = calloc(1, sizeof(*sel));
    if (!sel) {
        return NULL;
    }
    sel->epfd = epoll_create1(EPOLL_CLOEXEC);
    sel->wake_fd = eventfd(0, EFD_CLOEXEC | EFD_NONBLOCK);
    if (sel->epfd < 0 || sel->wake_fd < 0) {
        if (sel->epfd >= 0) close(sel->epfd);
        if (sel->wake_fd >= 0) close(sel->wake_fd);
        free(sel);
        return NULL;
    }

    struct epoll_event ev;
    memset(&ev, 0, sizeof(ev));
    ev.events = EPOLLIN;
    ev.data.u64 = SELECTOR_WAKE_TAG;
    if (epoll_ctl(sel->epfd, EPOLL_CTL_ADD, sel->wake_fd, &ev) != 0) {
        close(sel->epfd);
        close(sel->wake_fd);
        free(sel);
        return NULL;
    }
    return sel;
}

void valkey_rdma_selector_destroy(valkey_rdma_selector_t *sel) {
    if (!sel) {
        return;
    }
    if (sel->wake_fd >= 0) close(sel->wake_fd);
    if (sel->epfd >= 0) close(sel->epfd);
    free(sel);
}

int32_t valkey_rdma_selector_add(valkey_rdma_selector_t *sel, valkey_rdma_conn_t *conn, uint64_t tag) {
    if (!sel || !conn || conn->epoll_fd < 0) {
        return VALKEY_RDMA_FFM_ERR;
    }
    struct epoll_event ev;
    memset(&ev, 0, sizeof(ev));
    ev.events = EPOLLIN;
    ev.data.u64 = tag;
    return epoll_ctl(sel->epfd, EPOLL_CTL_ADD, conn->epoll_fd, &ev) == 0
               ? VALKEY_RDMA_FFM_OK
               : VALKEY_RDMA_FFM_ERR;
}

int32_t valkey_rdma_selector_remove(valkey_rdma_selector_t *sel, valkey_rdma_conn_t *conn) {
    if (!sel || !conn || conn->epoll_fd < 0) {
        return VALKEY_RDMA_FFM_ERR;
    }
    return epoll_ctl(sel->epfd, EPOLL_CTL_DEL, conn->epoll_fd, NULL) == 0
               ? VALKEY_RDMA_FFM_OK
               : VALKEY_RDMA_FFM_ERR;
}

int32_t valkey_rdma_selector_wakeup(valkey_rdma_selector_t *sel) {
    if (!sel || sel->wake_fd < 0) {
        return VALKEY_RDMA_FFM_ERR;
    }
    eventfd_kick(sel->wake_fd);
    return VALKEY_RDMA_FFM_OK;
}

int32_t valkey_rdma_selector_poll(valkey_rdma_selector_t *sel,
                                  uint64_t *out_tags,
                                  int32_t max_events,
                                  int32_t timeout_ms) {
    if (!sel || !out_tags || max_events <= 0) {
        return VALKEY_RDMA_FFM_ERR;
    }
    if (max_events > 128) {
        max_events = 128;
    }

    struct epoll_event events[128];
    int n = epoll_wait(sel->epfd, events, max_events, timeout_ms);
    if (n < 0) {
        if (errno == EINTR) {
            return 0;
        }
        return VALKEY_RDMA_FFM_ERR;
    }

    int count = 0;
    for (int i = 0; i < n; i++) {
        if (events[i].data.u64 == SELECTOR_WAKE_TAG) {
            eventfd_ack(sel->wake_fd);
        } else {
            out_tags[count++] = events[i].data.u64;
        }
    }
    return count;
}
