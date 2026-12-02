/*-------------------------------------------------------------------------
 *
 * valkey_rdma_pubsub.c
 *      C-side Pub/Sub event decoder and Sentinel master discovery over RDMA.
 *
 *-------------------------------------------------------------------------
 */

#define _GNU_SOURCE
#include "valkey_rdma_pubsub.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>

static int reply_str_eq(const valkey_rdma_reply_t *r, const char *lit) {
    size_t n = strlen(lit);
    return r && r->type == VK_REPLY_STRING && r->str_len == n && strncasecmp((const char *)r->ptr, lit, n) == 0;
}

static int32_t decode_pubsub_reply(const valkey_rdma_reply_t *rep, valkey_rdma_pubsub_msg_t *out) {
    memset(out, 0, sizeof(*out));
    if (!rep || (rep->type != VK_REPLY_ARRAY && rep->type != VK_REPLY_PUSH) || rep->str_len < 3) {
        return VALKEY_RDMA_FFM_ERR;
    }

    const valkey_rdma_reply_t *e = (const valkey_rdma_reply_t *)rep->ptr;
    if (reply_str_eq(&e[0], "message") && rep->str_len >= 3) {
        out->kind = VK_PUBSUB_MESSAGE;
        out->channel_ptr = e[1].ptr;
        out->channel_len = e[1].str_len;
        out->payload_ptr = e[2].ptr;
        out->payload_len = e[2].str_len;
        return 1;
    }
    if (reply_str_eq(&e[0], "pmessage") && rep->str_len >= 4) {
        out->kind = VK_PUBSUB_PMESSAGE;
        out->pattern_ptr = e[1].ptr;
        out->pattern_len = e[1].str_len;
        out->channel_ptr = e[2].ptr;
        out->channel_len = e[2].str_len;
        out->payload_ptr = e[3].ptr;
        out->payload_len = e[3].str_len;
        return 1;
    }
    if (reply_str_eq(&e[0], "subscribe")) {
        out->kind = VK_PUBSUB_SUBSCRIBE;
        out->channel_ptr = e[1].ptr;
        out->channel_len = e[1].str_len;
        out->sub_count = e[2].integer;
        return 1;
    }
    if (reply_str_eq(&e[0], "unsubscribe")) {
        out->kind = VK_PUBSUB_UNSUBSCRIBE;
        out->channel_ptr = e[1].ptr;
        out->channel_len = e[1].str_len;
        out->sub_count = e[2].integer;
        return 1;
    }
    if (reply_str_eq(&e[0], "psubscribe")) {
        out->kind = VK_PUBSUB_PSUBSCRIBE;
        out->pattern_ptr = e[1].ptr;
        out->pattern_len = e[1].str_len;
        out->sub_count = e[2].integer;
        return 1;
    }
    if (reply_str_eq(&e[0], "punsubscribe")) {
        out->kind = VK_PUBSUB_PUNSUBSCRIBE;
        out->pattern_ptr = e[1].ptr;
        out->pattern_len = e[1].str_len;
        out->sub_count = e[2].integer;
        return 1;
    }
    if (reply_str_eq(&e[0], "smessage") && rep->str_len >= 3) {
        out->kind = VK_PUBSUB_SMESSAGE;
        out->channel_ptr = e[1].ptr;
        out->channel_len = e[1].str_len;
        out->payload_ptr = e[2].ptr;
        out->payload_len = e[2].str_len;
        return 1;
    }
    if (reply_str_eq(&e[0], "ssubscribe")) {
        out->kind = VK_PUBSUB_SSUBSCRIBE;
        out->channel_ptr = e[1].ptr;
        out->channel_len = e[1].str_len;
        out->sub_count = e[2].integer;
        return 1;
    }
    if (reply_str_eq(&e[0], "sunsubscribe")) {
        out->kind = VK_PUBSUB_SUNSUBSCRIBE;
        out->channel_ptr = e[1].ptr;
        out->channel_len = e[1].str_len;
        out->sub_count = e[2].integer;
        return 1;
    }
    return VALKEY_RDMA_FFM_ERR;
}

int32_t valkey_rdma_pubsub_subscribe(valkey_rdma_engine_t *eng, const void *channel, uint32_t channel_len) {
    const void *argv[2] = {"SUBSCRIBE", channel};
    uint32_t lens[2] = {9, channel_len};
    valkey_rdma_reply_t rep;
    int32_t rc = valkey_rdma_cmd_exec(eng, 2, argv, lens, &rep);
    if (rc != VALKEY_RDMA_FFM_OK) return rc;
    valkey_rdma_pubsub_msg_t ack;
    return decode_pubsub_reply(&rep, &ack) == 1 ? VALKEY_RDMA_FFM_OK : VALKEY_RDMA_FFM_ERR;
}

int32_t valkey_rdma_pubsub_psubscribe(valkey_rdma_engine_t *eng, const void *pattern, uint32_t pattern_len) {
    const void *argv[2] = {"PSUBSCRIBE", pattern};
    uint32_t lens[2] = {10, pattern_len};
    valkey_rdma_reply_t rep;
    int32_t rc = valkey_rdma_cmd_exec(eng, 2, argv, lens, &rep);
    if (rc != VALKEY_RDMA_FFM_OK) return rc;
    valkey_rdma_pubsub_msg_t ack;
    return decode_pubsub_reply(&rep, &ack) == 1 ? VALKEY_RDMA_FFM_OK : VALKEY_RDMA_FFM_ERR;
}

int32_t valkey_rdma_pubsub_unsubscribe(valkey_rdma_engine_t *eng, const void *channel, uint32_t channel_len) {
    const void *argv[2] = {"UNSUBSCRIBE", channel};
    uint32_t lens[2] = {11, channel_len};
    valkey_rdma_reply_t rep;
    int32_t rc = valkey_rdma_cmd_exec(eng, 2, argv, lens, &rep);
    if (rc != VALKEY_RDMA_FFM_OK) return rc;
    valkey_rdma_pubsub_msg_t ack;
    return decode_pubsub_reply(&rep, &ack) == 1 ? VALKEY_RDMA_FFM_OK : VALKEY_RDMA_FFM_ERR;
}

int32_t valkey_rdma_pubsub_punsubscribe(valkey_rdma_engine_t *eng, const void *pattern, uint32_t pattern_len) {
    const void *argv[2] = {"PUNSUBSCRIBE", pattern};
    uint32_t lens[2] = {12, pattern_len};
    valkey_rdma_reply_t rep;
    int32_t rc = valkey_rdma_cmd_exec(eng, 2, argv, lens, &rep);
    if (rc != VALKEY_RDMA_FFM_OK) return rc;
    valkey_rdma_pubsub_msg_t ack;
    return decode_pubsub_reply(&rep, &ack) == 1 ? VALKEY_RDMA_FFM_OK : VALKEY_RDMA_FFM_ERR;
}

int32_t valkey_rdma_pubsub_ssubscribe(valkey_rdma_engine_t *eng, const void *channel, uint32_t channel_len) {
    const void *argv[2] = {"SSUBSCRIBE", channel};
    uint32_t lens[2] = {10, channel_len};
    valkey_rdma_reply_t rep;
    int32_t rc = valkey_rdma_cmd_exec(eng, 2, argv, lens, &rep);
    if (rc != VALKEY_RDMA_FFM_OK) return rc;
    valkey_rdma_pubsub_msg_t ack;
    return decode_pubsub_reply(&rep, &ack) == 1 ? VALKEY_RDMA_FFM_OK : VALKEY_RDMA_FFM_ERR;
}

int32_t valkey_rdma_pubsub_sunsubscribe(valkey_rdma_engine_t *eng, const void *channel, uint32_t channel_len) {
    const void *argv[2] = {"SUNSUBSCRIBE", channel};
    uint32_t lens[2] = {12, channel_len};
    valkey_rdma_reply_t rep;
    int32_t rc = valkey_rdma_cmd_exec(eng, 2, argv, lens, &rep);
    if (rc != VALKEY_RDMA_FFM_OK) return rc;
    valkey_rdma_pubsub_msg_t ack;
    return decode_pubsub_reply(&rep, &ack) == 1 ? VALKEY_RDMA_FFM_OK : VALKEY_RDMA_FFM_ERR;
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
    if (rep.type == VK_REPLY_ERROR) return VALKEY_RDMA_FFM_ERR;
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
    if (rep.type == VK_REPLY_ERROR) return VALKEY_RDMA_FFM_ERR;
    if (out_receivers) *out_receivers = rep.integer;
    return VALKEY_RDMA_FFM_OK;
}

int32_t valkey_rdma_pubsub_poll(valkey_rdma_engine_t *eng,
                                int32_t timeout_ms,
                                valkey_rdma_pubsub_msg_t *out_msg) {
    if (!eng || !out_msg) return VALKEY_RDMA_FFM_ERR;
    valkey_rdma_engine_reset_arena(eng);

    valkey_rdma_reply_t rep;
    int32_t rc = valkey_rdma_engine_read_one_reply(eng, timeout_ms, &rep);
    if (rc == VALKEY_RDMA_FFM_TIMEOUT) {
        return 0;
    }
    if (rc != VALKEY_RDMA_FFM_OK) {
        return rc;
    }
    return decode_pubsub_reply(&rep, out_msg);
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
    if (!sentinel_host || !master_name || !out_host || out_host_len == 0 || !out_port) {
        if (err_buf && err_buf_len > 0) snprintf(err_buf, err_buf_len, "invalid sentinel arguments");
        return VALKEY_RDMA_FFM_ERR;
    }

    valkey_rdma_engine_t *eng = valkey_rdma_engine_connect_ex(
        sentinel_host, sentinel_port, NULL, 0, timeout_ms, timeout_ms, 0, 50,
        transport, sentinel_port, err_buf, err_buf_len);
    if (!eng) {
        return VALKEY_RDMA_FFM_ERR;
    }

    if (password && password[0] != '\0') {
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
