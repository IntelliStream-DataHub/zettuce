/*-------------------------------------------------------------------------
 *
 * valkey_rdma_pubsub.c
 *      C-side Pub/Sub event decoder and Sentinel master discovery over RDMA.
 *
 *-------------------------------------------------------------------------
 */

#define _GNU_SOURCE
#include "valkey_rdma_pubsub.h"
#include "valkey_rdma_internal.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>

static int pubsub_ack_matches(const valkey_rdma_pubsub_msg_t *msg,
                              int32_t expected_kind,
                              const void *target,
                              uint32_t target_len) {
    if (msg->kind != expected_kind) {
        return 0;
    }
    const void *got_ptr = NULL;
    uint32_t got_len = 0;
    if (expected_kind == VK_PUBSUB_PSUBSCRIBE || expected_kind == VK_PUBSUB_PUNSUBSCRIBE) {
        got_ptr = msg->pattern_ptr;
        got_len = msg->pattern_len;
    } else {
        got_ptr = msg->channel_ptr;
        got_len = msg->channel_len;
    }
    if (got_len != target_len) {
        return 0;
    }
    return target_len == 0 || (got_ptr && target && memcmp(got_ptr, target, target_len) == 0);
}

/*
 * pubsub_control_exec
 *      Send a SUBSCRIBE/PSUBSCRIBE/SSUBSCRIBE/UNSUBSCRIBE/PUNSUBSCRIBE/SUNSUBSCRIBE
 *      command and read frames until the matching ack arrives, buffering any
 *      interleaved pub/sub messages into the engine's FIFO queue so poll() never
 *      loses messages (CB-1).
 */
static int32_t pubsub_control_exec(valkey_rdma_engine_t *eng,
                                   const char *cmd,
                                   uint32_t cmd_len,
                                   const void *target,
                                   uint32_t target_len,
                                   int32_t expected_kind) {
    const void *argv[2] = {cmd, target};
    uint32_t lens[2] = {cmd_len, target_len};
    valkey_rdma_reply_t rep;
    int32_t rc = valkey_rdma_cmd_exec(eng, 2, argv, lens, &rep);
    if (rc != VALKEY_RDMA_FFM_OK) {
        return rc;
    }

    for (;;) {
        if (rep.type == VK_REPLY_ERROR) {
            valkey_rdma_engine_set_error_str(eng, (const char *)rep.ptr, rep.str_len);
            return VALKEY_RDMA_FFM_SERVER_ERR;
        }
        valkey_rdma_pubsub_msg_t msg;
        if (valkey_rdma_decode_pubsub_reply(&rep, &msg) != 1) {
            if (rep.type == VK_REPLY_PUSH) {
                /*
                 * Non-pub/sub RESP3 push (e.g. CLIENT TRACKING invalidate)
                 * arrived ahead of the subscribe/unsubscribe ack: dispatch to
                 * push_cb and keep waiting for the matching ack.
                 */
                valkey_rdma_engine_dispatch_push(eng, &rep);
            } else {
                valkey_rdma_engine_mark_disconnected(eng);
                valkey_rdma_engine_set_error_str(eng, "unexpected pub/sub reply frame", 30);
                return VALKEY_RDMA_FFM_ERR;
            }
        } else if (pubsub_ack_matches(&msg, expected_kind, target, target_len)) {
            valkey_rdma_engine_update_sub_state(eng, msg.kind, msg.sub_count);
            return VALKEY_RDMA_FFM_OK;
        } else {
            /* Interleaved message or ack for another channel: buffer for poll()! */
            if (valkey_rdma_engine_pubsub_enqueue(eng, &msg) != VALKEY_RDMA_FFM_OK) {
                valkey_rdma_engine_mark_disconnected(eng);
                return VALKEY_RDMA_FFM_ERR;
            }
        }
        valkey_rdma_engine_reset_arena(eng);
        /*
         * Read the next frame with command-reply semantics (allow_push=1) so
         * timeouts or transport errors poison the connection and populate
         * last_error, preventing an unread ack from desynchronizing future calls.
         */
        rc = valkey_rdma_engine_read_cmd_reply(eng, -1, 1, &rep);
        if (rc != VALKEY_RDMA_FFM_OK) {
            return rc;
        }
    }
}

int32_t valkey_rdma_pubsub_subscribe(valkey_rdma_engine_t *eng, const void *channel, uint32_t channel_len) {
    return pubsub_control_exec(eng, "SUBSCRIBE", 9, channel, channel_len, VK_PUBSUB_SUBSCRIBE);
}

int32_t valkey_rdma_pubsub_psubscribe(valkey_rdma_engine_t *eng, const void *pattern, uint32_t pattern_len) {
    return pubsub_control_exec(eng, "PSUBSCRIBE", 10, pattern, pattern_len, VK_PUBSUB_PSUBSCRIBE);
}

int32_t valkey_rdma_pubsub_unsubscribe(valkey_rdma_engine_t *eng, const void *channel, uint32_t channel_len) {
    return pubsub_control_exec(eng, "UNSUBSCRIBE", 11, channel, channel_len, VK_PUBSUB_UNSUBSCRIBE);
}

int32_t valkey_rdma_pubsub_punsubscribe(valkey_rdma_engine_t *eng, const void *pattern, uint32_t pattern_len) {
    return pubsub_control_exec(eng, "PUNSUBSCRIBE", 12, pattern, pattern_len, VK_PUBSUB_PUNSUBSCRIBE);
}

int32_t valkey_rdma_pubsub_ssubscribe(valkey_rdma_engine_t *eng, const void *channel, uint32_t channel_len) {
    return pubsub_control_exec(eng, "SSUBSCRIBE", 10, channel, channel_len, VK_PUBSUB_SSUBSCRIBE);
}

int32_t valkey_rdma_pubsub_sunsubscribe(valkey_rdma_engine_t *eng, const void *channel, uint32_t channel_len) {
    return pubsub_control_exec(eng, "SUNSUBSCRIBE", 12, channel, channel_len, VK_PUBSUB_SUNSUBSCRIBE);
}

int32_t valkey_rdma_pubsub_publish(valkey_rdma_engine_t *eng,
                                   const void *channel,
                                   uint32_t channel_len,
                                   const void *payload,
                                   uint32_t payload_len,
                                   int64_t *out_receivers) {
    const void *argv[3] = {"PUBLISH", channel, payload};
    uint32_t lens[3] = {7, channel_len, payload_len};
    valkey_rdma_reply_t rep;
    int32_t rc = valkey_rdma_cmd_exec(eng, 3, argv, lens, &rep);
    if (rc != VALKEY_RDMA_FFM_OK) return rc;
    if (rep.type == VK_REPLY_ERROR) {
        valkey_rdma_engine_set_error_str(eng, (const char *)rep.ptr, rep.str_len);
        return VALKEY_RDMA_FFM_SERVER_ERR;
    }
    if (out_receivers) *out_receivers = rep.integer;
    return VALKEY_RDMA_FFM_OK;
}

int32_t valkey_rdma_pubsub_spublish(valkey_rdma_engine_t *eng,
                                    const void *channel,
                                    uint32_t channel_len,
                                    const void *payload,
                                    uint32_t payload_len,
                                    int64_t *out_receivers) {
    const void *argv[3] = {"SPUBLISH", channel, payload};
    uint32_t lens[3] = {8, channel_len, payload_len};
    valkey_rdma_reply_t rep;
    int32_t rc = valkey_rdma_cmd_exec(eng, 3, argv, lens, &rep);
    if (rc != VALKEY_RDMA_FFM_OK) return rc;
    if (rep.type == VK_REPLY_ERROR) {
        valkey_rdma_engine_set_error_str(eng, (const char *)rep.ptr, rep.str_len);
        return VALKEY_RDMA_FFM_SERVER_ERR;
    }
    if (out_receivers) *out_receivers = rep.integer;
    return VALKEY_RDMA_FFM_OK;
}

int32_t valkey_rdma_pubsub_poll(valkey_rdma_engine_t *eng,
                                int32_t timeout_ms,
                                valkey_rdma_pubsub_msg_t *out_msg) {
    if (!eng || !out_msg) return VALKEY_RDMA_FFM_ERR;
    valkey_rdma_engine_reset_arena(eng);

    /* CB-1: Drain messages buffered during prior subscribe/unsubscribe/publish first. */
    int32_t qrc = valkey_rdma_engine_pubsub_dequeue(eng, out_msg);
    if (qrc != 0) {
        return qrc;
    }

    valkey_rdma_reply_t rep;
    int32_t rc = valkey_rdma_engine_read_one_reply(eng, timeout_ms, &rep);
    if (rc == VALKEY_RDMA_FFM_TIMEOUT) {
        return 0;
    }
    if (rc != VALKEY_RDMA_FFM_OK) {
        return rc;
    }
    return valkey_rdma_decode_pubsub_reply(&rep, out_msg);
}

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
                                            uint32_t err_buf_len) {
    if (!sentinel_host || !master_name || !out_host || out_host_len == 0 || !out_port) {
        if (err_buf && err_buf_len > 0) snprintf(err_buf, err_buf_len, "invalid sentinel arguments");
        return VALKEY_RDMA_FFM_ERR;
    }

    valkey_rdma_engine_t *eng = valkey_rdma_engine_connect_tls(
        sentinel_host, sentinel_port, NULL, 0, timeout_ms, timeout_ms, 0, 50,
        transport, sentinel_port, tls_cfg, err_buf, err_buf_len);
    if (!eng) {
        return VALKEY_RDMA_FFM_ERR;
    }

    if (cred_cb) {
        (void)valkey_rdma_engine_set_cred_cb(eng, cred_cb, cred_ctx);
        if (valkey_rdma_engine_replay_session(eng) != VALKEY_RDMA_FFM_OK) {
            if (err_buf && err_buf_len > 0) {
                snprintf(err_buf, err_buf_len, "sentinel AUTH failed: %s", valkey_rdma_engine_last_error(eng));
            }
            valkey_rdma_engine_close(eng);
            return VALKEY_RDMA_FFM_ERR;
        }
    } else if (password && password[0] != '\0') {
        valkey_rdma_reply_t arep;
        int32_t arc;
        if (username && username[0] != '\0') {
            const void *aargv[3] = {"AUTH", username, password};
            uint32_t alens[3] = {4, (uint32_t)strlen(username), (uint32_t)strlen(password)};
            arc = valkey_rdma_cmd_exec(eng, 3, aargv, alens, &arep);
        } else {
            const void *aargv[2] = {"AUTH", password};
            uint32_t alens[2] = {4, (uint32_t)strlen(password)};
            arc = valkey_rdma_cmd_exec(eng, 2, aargv, alens, &arep);
        }
        if (arc != VALKEY_RDMA_FFM_OK || arep.type == VK_REPLY_ERROR) {
            if (err_buf && err_buf_len > 0) snprintf(err_buf, err_buf_len, "sentinel AUTH failed");
            valkey_rdma_engine_close(eng);
            return VALKEY_RDMA_FFM_ERR;
        }
    }

    const void *argv[3] = {"SENTINEL", "get-master-addr-by-name", master_name};
    uint32_t lens[3] = {8, 23, (uint32_t)strlen(master_name)};
    valkey_rdma_reply_t rep;
    int32_t rc = valkey_rdma_cmd_exec(eng, 3, argv, lens, &rep);
    if (rc != VALKEY_RDMA_FFM_OK) {
        if (err_buf && err_buf_len > 0) snprintf(err_buf, err_buf_len, "%s", valkey_rdma_engine_last_error(eng));
        valkey_rdma_engine_close(eng);
        return rc;
    }

    if (rep.type != VK_REPLY_ARRAY || rep.str_len < 2) {
        if (err_buf && err_buf_len > 0) snprintf(err_buf, err_buf_len, "sentinel master '%s' not found", master_name);
        valkey_rdma_engine_close(eng);
        return VALKEY_RDMA_FFM_ERR;
    }

    const valkey_rdma_reply_t *e = (const valkey_rdma_reply_t *)rep.ptr;
    if (e[0].type != VK_REPLY_STRING || e[1].type != VK_REPLY_STRING) {
        if (err_buf && err_buf_len > 0) snprintf(err_buf, err_buf_len, "unexpected sentinel response types");
        valkey_rdma_engine_close(eng);
        return VALKEY_RDMA_FFM_ERR;
    }

    uint32_t copy_len = e[0].str_len < out_host_len - 1 ? e[0].str_len : out_host_len - 1;
    memcpy(out_host, e[0].ptr, copy_len);
    out_host[copy_len] = '\0';

    char pbuf[16];
    uint32_t plen = e[1].str_len < sizeof(pbuf) - 1 ? e[1].str_len : sizeof(pbuf) - 1;
    memcpy(pbuf, e[1].ptr, plen);
    pbuf[plen] = '\0';
    *out_port = atoi(pbuf);

    valkey_rdma_engine_close(eng);
    return (*out_port > 0 && *out_port <= 65535) ? VALKEY_RDMA_FFM_OK : VALKEY_RDMA_FFM_ERR;
}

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
                                           uint32_t err_buf_len) {
    return valkey_rdma_sentinel_get_master_tls(
        sentinel_host, sentinel_port, master_name, timeout_ms,
        transport, username, password, NULL, NULL, NULL,
        out_host, out_host_len, out_port, err_buf, err_buf_len);
}

int32_t valkey_rdma_sentinel_get_master(const char *sentinel_host,
                                        int32_t sentinel_port,
                                        const char *master_name,
                                        int32_t timeout_ms,
                                        char *out_host,
                                        uint32_t out_host_len,
                                        int32_t *out_port,
                                        char *err_buf,
                                        uint32_t err_buf_len) {
    /* AUTO tries RDMA first, then falls back cleanly to standard TCP Sentinel. */
    return valkey_rdma_sentinel_get_master_ex(
        sentinel_host, sentinel_port, master_name, timeout_ms,
        VALKEY_TRANSPORT_AUTO, NULL, NULL,
        out_host, out_host_len, out_port, err_buf, err_buf_len);
}
