/*-------------------------------------------------------------------------
 *
 * valkey_rdma_pubsub.h
 *      C-side Pub/Sub framing and Sentinel master discovery over Valkey RDMA.
 *
 * BIG PICTURE
 * -----------
 * Provides zero-Netty Pub/Sub (SUBSCRIBE, PSUBSCRIBE, UNSUBSCRIBE, PUBLISH,
 * and low-latency push message polling) and Sentinel master discovery
 * (`SENTINEL get-master-addr-by-name`) directly on top of valkey_rdma_engine_t.
 *
 *-------------------------------------------------------------------------
 */
#ifndef VALKEY_RDMA_PUBSUB_H
#define VALKEY_RDMA_PUBSUB_H

#include "valkey_rdma_resp.h"
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

typedef enum valkey_rdma_pubsub_kind {
    VK_PUBSUB_NONE = 0,
    VK_PUBSUB_MESSAGE = 1,
    VK_PUBSUB_PMESSAGE = 2,
    VK_PUBSUB_SUBSCRIBE = 3,
    VK_PUBSUB_UNSUBSCRIBE = 4,
    VK_PUBSUB_PSUBSCRIBE = 5,
    VK_PUBSUB_PUNSUBSCRIBE = 6,
    VK_PUBSUB_SMESSAGE = 7,
    VK_PUBSUB_SSUBSCRIBE = 8,
    VK_PUBSUB_SUNSUBSCRIBE = 9,
} valkey_rdma_pubsub_kind_t;

/*
 * Flat 48-byte Pub/Sub event struct for direct Java FFM reads.
 *   offset  0: int32_t  kind
 *   offset  4: uint32_t channel_len
 *   offset  8: uint32_t pattern_len
 *   offset 12: uint32_t payload_len
 *   offset 16: void    *channel_ptr
 *   offset 24: void    *pattern_ptr
 *   offset 32: void    *payload_ptr
 *   offset 40: int64_t  sub_count
 */
typedef struct valkey_rdma_pubsub_msg {
    int32_t kind;
    uint32_t channel_len;
    uint32_t pattern_len;
    uint32_t payload_len;
    const void *channel_ptr;
    const void *pattern_ptr;
    const void *payload_ptr;
    int64_t sub_count;
} valkey_rdma_pubsub_msg_t;

_Static_assert(sizeof(valkey_rdma_pubsub_msg_t) == 48, "valkey_rdma_pubsub_msg_t must be 48 bytes");

int32_t valkey_rdma_pubsub_subscribe(valkey_rdma_engine_t *eng,
                                     const void *channel,
                                     uint32_t channel_len);

int32_t valkey_rdma_pubsub_psubscribe(valkey_rdma_engine_t *eng,
                                      const void *pattern,
                                      uint32_t pattern_len);

int32_t valkey_rdma_pubsub_unsubscribe(valkey_rdma_engine_t *eng,
                                       const void *channel,
                                       uint32_t channel_len);

int32_t valkey_rdma_pubsub_punsubscribe(valkey_rdma_engine_t *eng,
                                        const void *pattern,
                                        uint32_t pattern_len);

int32_t valkey_rdma_pubsub_ssubscribe(valkey_rdma_engine_t *eng,
                                      const void *channel,
                                      uint32_t channel_len);

int32_t valkey_rdma_pubsub_sunsubscribe(valkey_rdma_engine_t *eng,
                                        const void *channel,
                                        uint32_t channel_len);

int32_t valkey_rdma_pubsub_publish(valkey_rdma_engine_t *eng,
                                   const void *channel,
                                   uint32_t channel_len,
                                   const void *payload,
                                   uint32_t payload_len,
                                   int64_t *out_receivers);

int32_t valkey_rdma_pubsub_spublish(valkey_rdma_engine_t *eng,
                                    const void *channel,
                                    uint32_t channel_len,
                                    const void *payload,
                                    uint32_t payload_len,
                                    int64_t *out_receivers);

/*
 * valkey_rdma_pubsub_poll
 *      Wait up to `timeout_ms` for the next Pub/Sub push frame on `eng`.
 *      Returns 1 when a message was decoded into *out_msg, 0 on timeout,
 *      or negative error code on EOF/error.
 */
int32_t valkey_rdma_pubsub_poll(valkey_rdma_engine_t *eng,
                                int32_t timeout_ms,
                                valkey_rdma_pubsub_msg_t *out_msg);

/*
 * valkey_rdma_sentinel_get_master
 *      Connect to a Sentinel endpoint over RDMA, execute
 *      `SENTINEL get-master-addr-by-name <master_name>`, and return the
 *      resolved master IP and port.
 */
int32_t valkey_rdma_sentinel_get_master(const char *sentinel_host,
                                        int32_t sentinel_port,
                                        const char *master_name,
                                        int32_t timeout_ms,
                                        char *out_host,
                                        uint32_t out_host_len,
                                        int32_t *out_port,
                                        char *err_buf,
                                        uint32_t err_buf_len);

/*
 * valkey_rdma_sentinel_get_master_ex
 *      Extended Sentinel discovery supporting RDMA, TCP, or AUTO (try RDMA
 *      then TCP, enabling standard TCP Valkey Sentinel -> RDMA data plane)
 *      plus optional ACL authentication.
 */
int32_t valkey_rdma_sentinel_get_master_ex(const char *sentinel_host,
                                           int32_t sentinel_port,
                                           const char *master_name,
                                           int32_t timeout_ms,
                                           int32_t transport,
                                           const char *username,
                                           const char *password,
                                           char *out_host,
                                           uint32_t out_host_len,
                                           int32_t *out_port,
                                           char *err_buf,
                                           uint32_t err_buf_len);

/*
 * valkey_rdma_sentinel_get_master_tls
 *      Sentinel master resolution supporting optional TLS/mTLS over TCP and
 *      optional dynamic credential callback (`cred_cb`).
 */
int32_t valkey_rdma_sentinel_get_master_tls(const char *sentinel_host,
                                            int32_t sentinel_port,
                                            const char *master_name,
                                            int32_t timeout_ms,
                                            int32_t transport,
                                            const char *username,
                                            const char *password,
                                            const valkey_rdma_tls_config_t *tls_cfg,
                                            valkey_rdma_cred_cb_t cred_cb,
                                            void *cred_ctx,
                                            char *out_host,
                                            uint32_t out_host_len,
                                            int32_t *out_port,
                                            char *err_buf,
                                            uint32_t err_buf_len);

/*-------------------------------------------------------------------------
 * Live Sentinel Watcher & Replica Discovery (REPL-2 / SENT-1)
 *-------------------------------------------------------------------------
 */

/* Flat ABI endpoint descriptor for replica / topology snapshots (136 bytes). */
typedef struct valkey_rdma_endpoint {
    char host[128];
    int32_t port;
    int32_t flags; /* bit 0: 1 = online/healthy */
} valkey_rdma_endpoint_t;

_Static_assert(sizeof(valkey_rdma_endpoint_t) == 136,
               "valkey_rdma_endpoint_t ABI layout must be 136 bytes");

/*
 * valkey_rdma_sentinel_get_replicas_tls
 *      One-shot `SENTINEL REPLICAS <master_name>` discovery returning healthy
 *      (non-sdown, non-odown, non-disconnected) replicas into `out_replicas`.
 *      Returns replica count >= 0 on success, or negative on error.
 */
int32_t valkey_rdma_sentinel_get_replicas_tls(const char *sentinel_host,
                                              int32_t sentinel_port,
                                              const char *master_name,
                                              int32_t timeout_ms,
                                              int32_t transport,
                                              const char *username,
                                              const char *password,
                                              const valkey_rdma_tls_config_t *tls_cfg,
                                              valkey_rdma_cred_cb_t cred_cb,
                                              void *cred_ctx,
                                              valkey_rdma_endpoint_t *out_replicas,
                                              int32_t max_replicas,
                                              char *err_buf,
                                              uint32_t err_buf_len);

typedef struct valkey_rdma_sentinel_watcher valkey_rdma_sentinel_watcher_t;

/*
 * valkey_rdma_sentinel_watcher_start
 *      Start a background live Sentinel watcher over a comma-separated list of
 *      `sentinel_endpoints` ("host1:26379,host2:26379"). Performs initial
 *      synchronous master + replica discovery, then subscribes to Sentinel
 *      Pub/Sub (`+switch-master`, `+sdown`, `-sdown`, `+slave`, `+reboot`) with
 *      periodic polling fallback every `poll_interval_ms` (default 5000 ms).
 *      Returns NULL on initial discovery failure.
 */
valkey_rdma_sentinel_watcher_t *valkey_rdma_sentinel_watcher_start(
    const char *sentinel_endpoints,
    const char *master_name,
    int32_t poll_interval_ms,
    int32_t connect_timeout_ms,
    int32_t io_timeout_ms,
    int32_t transport,
    const char *username,
    const char *password,
    const valkey_rdma_tls_config_t *tls_cfg,
    valkey_rdma_cred_cb_t cred_cb,
    void *cred_ctx,
    char *err_buf,
    uint32_t err_buf_len);

/* Interrupt background watcher thread, join cleanly, and free all resources. */
void valkey_rdma_sentinel_watcher_stop(valkey_rdma_sentinel_watcher_t *watcher);

/* Pure lock-free atomic topology generation counter (increments on every master/replica change). */
uint64_t valkey_rdma_sentinel_watcher_generation(const valkey_rdma_sentinel_watcher_t *watcher);

/* Copy current discovered master (host, port) under snapshot lock. Returns OK (0) or ERR (-1). */
int32_t valkey_rdma_sentinel_watcher_get_master(valkey_rdma_sentinel_watcher_t *watcher,
                                                char *out_host,
                                                uint32_t out_host_len,
                                                int32_t *out_port);

/* Copy current discovered online replicas into `out_replicas`. Returns count >= 0, or -1 on error. */
int32_t valkey_rdma_sentinel_watcher_get_replicas(valkey_rdma_sentinel_watcher_t *watcher,
                                                  valkey_rdma_endpoint_t *out_replicas,
                                                  int32_t max_replicas);

/* Synchronously re-query Sentinels for master and replicas, updating generation if changed. */
int32_t valkey_rdma_sentinel_watcher_refresh(valkey_rdma_sentinel_watcher_t *watcher);

#ifdef __cplusplus
}
#endif

#endif /* VALKEY_RDMA_PUBSUB_H */
