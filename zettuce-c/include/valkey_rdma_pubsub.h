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

#ifdef __cplusplus
}
#endif

#endif /* VALKEY_RDMA_PUBSUB_H */
