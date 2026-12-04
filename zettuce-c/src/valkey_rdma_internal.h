/*-------------------------------------------------------------------------
 *
 * valkey_rdma_internal.h
 *      Internal engine-to-pubsub helpers shared within libvalkey_rdma_ffm.
 *
 * BIG PICTURE
 * -----------
 * Keeps the public C headers in `zettuce-c/include/` minimal and language-
 * neutral while allowing `valkey_rdma_pubsub.c` and `valkey_rdma_resp.c` to
 * share the engine's FIFO Pub/Sub push buffer (CB-1) and error-reporting
 * helpers (CB-3) without duplicating frame decoding logic.
 *
 *-------------------------------------------------------------------------
 */
#ifndef VALKEY_RDMA_INTERNAL_H
#define VALKEY_RDMA_INTERNAL_H

#include "valkey_rdma_pubsub.h"

int32_t valkey_rdma_decode_pubsub_reply(const valkey_rdma_reply_t *rep,
                                        valkey_rdma_pubsub_msg_t *out);

int32_t valkey_rdma_engine_pubsub_enqueue(valkey_rdma_engine_t *eng,
                                          const valkey_rdma_pubsub_msg_t *msg);

int32_t valkey_rdma_engine_pubsub_dequeue(valkey_rdma_engine_t *eng,
                                          valkey_rdma_pubsub_msg_t *out_msg);

void valkey_rdma_engine_set_error_str(valkey_rdma_engine_t *eng,
                                      const char *msg,
                                      uint32_t len);

void valkey_rdma_engine_update_sub_state(valkey_rdma_engine_t *eng,
                                         int32_t kind,
                                         int64_t sub_count);

int32_t valkey_rdma_engine_read_cmd_reply(valkey_rdma_engine_t *eng,
                                          int32_t timeout_ms,
                                          int allow_push,
                                          valkey_rdma_reply_t *out);

void valkey_rdma_engine_dispatch_push(valkey_rdma_engine_t *eng,
                                      const valkey_rdma_reply_t *rep);

void valkey_rdma_engine_mark_disconnected(valkey_rdma_engine_t *eng);

/* Owned heap copy of valkey_rdma_tls_config_t shared across engine & cluster. */
typedef struct vk_tls_owned {
    int32_t enabled;
    int32_t verify_mode;
    int32_t min_version;
    char *ca_cert_file;
    char *ca_cert_dir;
    char *client_cert_file;
    char *client_key_file;
    char *sni_host;
} vk_tls_owned_t;

int32_t vk_tls_owned_copy(vk_tls_owned_t *dst, const valkey_rdma_tls_config_t *src);
void vk_tls_owned_free(vk_tls_owned_t *owned);
void vk_tls_owned_to_cfg(const vk_tls_owned_t *owned, valkey_rdma_tls_config_t *out);

#endif /* VALKEY_RDMA_INTERNAL_H */
