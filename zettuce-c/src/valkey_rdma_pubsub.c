/*-------------------------------------------------------------------------
 *
 * valkey_rdma_pubsub.c
 *      C-side Pub/Sub event decoder, Sentinel master/replica discovery, and
 *      live background Sentinel failover watcher over RDMA/TCP/TLS.
 *
 * BIG PICTURE
 * -----------
 * 1. Pub/Sub: decodes RESP2 array push frames and RESP3 `>` push frames for
 *    channel/pattern/sharded subscriptions (`SUBSCRIBE`, `PSUBSCRIBE`,
 *    `SSUBSCRIBE`) while preserving pre-ack messages in the engine queue.
 * 2. One-shot Sentinel discovery: queries `SENTINEL get-master-addr-by-name`
 *    and `SENTINEL REPLICAS` (with `SENTINEL SLAVES` fallback), filtering out
 *    `s_down`, `o_down`, and `disconnected` replicas.
 * 3. Live Sentinel watcher (`valkey_rdma_sentinel_watcher_t`): runs a
 *    dedicated background thread that subscribes to `+switch-master`,
 *    `+sdown`, `-sdown`, `+slave`, and `+reboot` and periodically polls
 *    master+replicas (even if Sentinel ACLs reject `SUBSCRIBE`).
 *
 * CONCURRENCY & LOCK ORDER
 * ------------------------
 *   Level 1: `w->query_mu` — serializes `sentinel_watcher_query_once()` across
 *            the background thread and synchronous `refresh()` callers.
 *   Level 2 (leaf locks, never nested with each other):
 *     - `w->int_mu`   — protects `active_sub_eng` and `active_query_eng` so
 *                       `valkey_rdma_sentinel_watcher_stop()` interrupts
 *                       in-flight Pub/Sub polls and queries on connected
 *                       engines immediately (in-progress connect attempts are
 *                       bounded by `connect_timeout_ms`).
 *     - `w->state_mu` — protects the cached `master_host/master_port` and
 *                       `replicas[]` snapshot; `topo_gen` is incremented with
 *                       release semantics inside `state_mu` on every change.
 *   Snapshot ownership: getters copy into caller-provided buffers under
 *   `state_mu`; `valkey_rdma_sentinel_watcher_stop()` sets `stop`, interrupts
 *   active engines, joins the background thread, and frees all watcher memory.
 *
 *-------------------------------------------------------------------------
 */

#define _GNU_SOURCE
#include "valkey_rdma_pubsub.h"
#include "valkey_rdma_internal.h"

#include <pthread.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>
#include <time.h>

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

/*-------------------------------------------------------------------------
 * Sentinel Replica Discovery & Live Failover Watcher (REPL-2 / SENT-1)
 *-------------------------------------------------------------------------
 */

#define MAX_SENTINEL_REPLICAS 64

static int64_t sentinel_now_ms(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (int64_t)ts.tv_sec * 1000LL + (int64_t)(ts.tv_nsec / 1000000LL);
}

static int sentinel_str_contains_ci(const char *hay, uint32_t hay_len, const char *needle) {
    size_t nlen = strlen(needle);
    if (nlen == 0 || hay_len < nlen) return 0;
    for (uint32_t i = 0; i + nlen <= hay_len; i++) {
        if (strncasecmp(hay + i, needle, nlen) == 0) {
            return 1;
        }
    }
    return 0;
}

static valkey_rdma_engine_t *sentinel_open_auth_eng(const char *host,
                                                    int32_t port,
                                                    int32_t connect_timeout_ms,
                                                    int32_t io_timeout_ms,
                                                    int32_t transport,
                                                    const char *username,
                                                    const char *password,
                                                    const valkey_rdma_tls_config_t *tls_cfg,
                                                    valkey_rdma_cred_cb_t cred_cb,
                                                    void *cred_ctx,
                                                    char *err_buf,
                                                    uint32_t err_buf_len) {
    valkey_rdma_engine_t *eng = valkey_rdma_engine_connect_tls(
        host, port, NULL, 0, connect_timeout_ms, io_timeout_ms, 0, 50,
        transport, port, tls_cfg, err_buf, err_buf_len);
    if (!eng) {
        return NULL;
    }
    if (cred_cb) {
        (void)valkey_rdma_engine_set_cred_cb(eng, cred_cb, cred_ctx);
        if (valkey_rdma_engine_replay_session(eng) != VALKEY_RDMA_FFM_OK) {
            if (err_buf && err_buf_len > 0) {
                snprintf(err_buf, err_buf_len, "sentinel AUTH failed: %s", valkey_rdma_engine_last_error(eng));
            }
            valkey_rdma_engine_close(eng);
            return NULL;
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
            return NULL;
        }
    }
    return eng;
}

static int32_t sentinel_parse_replicas_reply(const valkey_rdma_reply_t *rep,
                                             valkey_rdma_endpoint_t *out,
                                             int32_t max_out) {
    if (!rep || rep->type != VK_REPLY_ARRAY || rep->str_len == 0 || !rep->ptr) {
        return 0;
    }
    const valkey_rdma_reply_t *entries = (const valkey_rdma_reply_t *)rep->ptr;
    int32_t count = 0;
    for (uint32_t i = 0; i < rep->str_len && count < max_out; i++) {
        if ((entries[i].type != VK_REPLY_ARRAY && entries[i].type != VK_REPLY_MAP) || !entries[i].ptr) {
            continue;
        }
        uint32_t elem_cnt = (entries[i].type == VK_REPLY_MAP) ? (entries[i].str_len * 2U) : entries[i].str_len;
        const valkey_rdma_reply_t *kv = (const valkey_rdma_reply_t *)entries[i].ptr;
        char rhost[128] = {0};
        int32_t rport = 0;
        int unhealthy = 0;

        for (uint32_t j = 0; j + 1 < elem_cnt; j += 2) {
            if (kv[j].type != VK_REPLY_STRING || !kv[j].ptr) continue;
            const char *k = (const char *)kv[j].ptr;
            uint32_t kl = kv[j].str_len;
            const valkey_rdma_reply_t *v = &kv[j + 1];

            if (kl == 2 && strncasecmp(k, "ip", 2) == 0 && v->type == VK_REPLY_STRING && v->ptr) {
                uint32_t cl = v->str_len < sizeof(rhost) - 1U ? v->str_len : (uint32_t)(sizeof(rhost) - 1U);
                memcpy(rhost, v->ptr, cl);
                rhost[cl] = '\0';
            } else if (kl == 4 && strncasecmp(k, "port", 4) == 0) {
                if (v->type == VK_REPLY_STRING && v->ptr) {
                    char pb[16];
                    uint32_t pl = v->str_len < sizeof(pb) - 1U ? v->str_len : (uint32_t)(sizeof(pb) - 1U);
                    memcpy(pb, v->ptr, pl);
                    pb[pl] = '\0';
                    rport = atoi(pb);
                } else if (v->type == VK_REPLY_INTEGER) {
                    rport = (int32_t)v->integer;
                }
            } else if (kl == 5 && strncasecmp(k, "flags", 5) == 0 && v->type == VK_REPLY_STRING && v->ptr) {
                const char *fs = (const char *)v->ptr;
                if (sentinel_str_contains_ci(fs, v->str_len, "s_down") ||
                    sentinel_str_contains_ci(fs, v->str_len, "o_down") ||
                    sentinel_str_contains_ci(fs, v->str_len, "disconnected")) {
                    unhealthy = 1;
                }
            }
            /*
             * Do NOT exclude replicas based on `master-link-status != ok`:
             * when the master goes down, every healthy replica reports
             * `master-link-status = err` until failover finishes. Replicas
             * configured to refuse stale reads return `-MASTERDOWN`, which
             * callers handle cleanly.
             */
        }
        if (!unhealthy && rhost[0] != '\0' && rport > 0 && rport <= 65535) {
            memset(&out[count], 0, sizeof(out[count]));
            snprintf(out[count].host, sizeof(out[count].host), "%s", rhost);
            out[count].port = rport;
            out[count].flags = 1;
            count++;
        }
    }
    return count;
}

static int32_t sentinel_query_master_on_eng(valkey_rdma_engine_t *eng,
                                            const char *master_name,
                                            char *out_host,
                                            uint32_t out_host_len,
                                            int32_t *out_port,
                                            char *err_buf,
                                            uint32_t err_buf_len) {
    const void *argv[3] = {"SENTINEL", "get-master-addr-by-name", master_name};
    uint32_t lens[3] = {8, 23, (uint32_t)strlen(master_name)};
    valkey_rdma_reply_t rep;
    int32_t rc = valkey_rdma_cmd_exec(eng, 3, argv, lens, &rep);
    if (rc != VALKEY_RDMA_FFM_OK) {
        if (err_buf && err_buf_len > 0) snprintf(err_buf, err_buf_len, "%s", valkey_rdma_engine_last_error(eng));
        return rc;
    }
    if (rep.type != VK_REPLY_ARRAY || rep.str_len < 2 || !rep.ptr) {
        if (err_buf && err_buf_len > 0) snprintf(err_buf, err_buf_len, "sentinel master '%s' not found", master_name);
        return VALKEY_RDMA_FFM_ERR;
    }
    const valkey_rdma_reply_t *e = (const valkey_rdma_reply_t *)rep.ptr;
    if (e[0].type != VK_REPLY_STRING || e[1].type != VK_REPLY_STRING || !e[0].ptr || !e[1].ptr) {
        if (err_buf && err_buf_len > 0) snprintf(err_buf, err_buf_len, "unexpected sentinel response types");
        return VALKEY_RDMA_FFM_ERR;
    }
    uint32_t copy_len = e[0].str_len < out_host_len - 1U ? e[0].str_len : out_host_len - 1U;
    memcpy(out_host, e[0].ptr, copy_len);
    out_host[copy_len] = '\0';
    char pbuf[16];
    uint32_t plen = e[1].str_len < sizeof(pbuf) - 1U ? e[1].str_len : (uint32_t)(sizeof(pbuf) - 1U);
    memcpy(pbuf, e[1].ptr, plen);
    pbuf[plen] = '\0';
    *out_port = atoi(pbuf);
    return (*out_port > 0 && *out_port <= 65535) ? VALKEY_RDMA_FFM_OK : VALKEY_RDMA_FFM_ERR;
}

static int32_t sentinel_query_replicas_on_eng(valkey_rdma_engine_t *eng,
                                              const char *master_name,
                                              valkey_rdma_endpoint_t *out_replicas,
                                              int32_t max_replicas) {
    const void *argv[3] = {"SENTINEL", "REPLICAS", master_name};
    uint32_t lens[3] = {8, 8, (uint32_t)strlen(master_name)};
    valkey_rdma_reply_t rep;
    int32_t rc = valkey_rdma_cmd_exec(eng, 3, argv, lens, &rep);
    if (rc != VALKEY_RDMA_FFM_OK) {
        return rc;
    }
    if (rep.type == VK_REPLY_ERROR) {
        /* Older Redis/Sentinel versions only support SENTINEL SLAVES. */
        const void *sargv[3] = {"SENTINEL", "SLAVES", master_name};
        uint32_t slens[3] = {8, 6, (uint32_t)strlen(master_name)};
        rc = valkey_rdma_cmd_exec(eng, 3, sargv, slens, &rep);
        if (rc != VALKEY_RDMA_FFM_OK || rep.type == VK_REPLY_ERROR) {
            return VALKEY_RDMA_FFM_ERR;
        }
    }
    return sentinel_parse_replicas_reply(&rep, out_replicas, max_replicas);
}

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
                                              uint32_t err_buf_len) {
    if (!sentinel_host || !master_name || !out_replicas || max_replicas <= 0) {
        if (err_buf && err_buf_len > 0) snprintf(err_buf, err_buf_len, "invalid sentinel replicas arguments");
        return VALKEY_RDMA_FFM_ERR;
    }
    valkey_rdma_engine_t *eng = sentinel_open_auth_eng(
        sentinel_host, sentinel_port, timeout_ms, timeout_ms, transport,
        username, password, tls_cfg, cred_cb, cred_ctx, err_buf, err_buf_len);
    if (!eng) {
        return VALKEY_RDMA_FFM_ERR;
    }
    int32_t cnt = sentinel_query_replicas_on_eng(eng, master_name, out_replicas, max_replicas);
    if (cnt < 0 && err_buf && err_buf_len > 0) {
        snprintf(err_buf, err_buf_len, "SENTINEL REPLICAS failed: %s", valkey_rdma_engine_last_error(eng));
    }
    valkey_rdma_engine_close(eng);
    return cnt;
}

typedef struct sentinel_seed {
    char *host;
    int32_t port;
} sentinel_seed_t;

struct valkey_rdma_sentinel_watcher {
    pthread_mutex_t query_mu; /* Level 1: serializes sentinel_watcher_query_once */
    pthread_mutex_t state_mu; /* Leaf lock protecting master/replicas snapshot */
    pthread_mutex_t int_mu;   /* Leaf lock protecting active_sub_eng & active_query_eng */
    _Atomic int stop;
    _Atomic uint64_t topo_gen;
    _Atomic int32_t last_good_idx;
    pthread_t thread;
    int thread_started;

    sentinel_seed_t *sentinels;
    int32_t sentinel_count;
    char *master_name;
    int32_t poll_interval_ms;
    int32_t connect_timeout_ms;
    int32_t io_timeout_ms;
    int32_t transport;
    char *username;
    char *password;
    size_t password_len;
    vk_tls_owned_t tls;
    valkey_rdma_cred_cb_t cred_cb;
    void *cred_ctx;

    valkey_rdma_engine_t *active_sub_eng;
    valkey_rdma_engine_t *active_query_eng;

    char master_host[128];
    int32_t master_port;
    valkey_rdma_endpoint_t replicas[MAX_SENTINEL_REPLICAS];
    int32_t replica_count;
};

/*
 * sentinel_watcher_update_snapshot
 *      Update the cached master and/or replica list under `state_mu` and
 *      monotonically bump `topo_gen` whenever the effective topology changes.
 */
static int sentinel_watcher_update_snapshot(valkey_rdma_sentinel_watcher_t *w,
                                            const char *mhost,
                                            int32_t mport,
                                            const valkey_rdma_endpoint_t *reps,
                                            int32_t rep_cnt,
                                            int has_reps) {
    int changed = 0;
    pthread_mutex_lock(&w->state_mu);
    if (mhost && mhost[0] != '\0' && mport > 0 && mport <= 65535) {
        if (w->master_port != mport || strcmp(w->master_host, mhost) != 0) {
            snprintf(w->master_host, sizeof(w->master_host), "%s", mhost);
            w->master_port = mport;
            changed = 1;
        }
    }
    if (has_reps) {
        if (rep_cnt < 0) rep_cnt = 0;
        if (rep_cnt > MAX_SENTINEL_REPLICAS) rep_cnt = MAX_SENTINEL_REPLICAS;
        int reps_diff = (w->replica_count != rep_cnt);
        if (!reps_diff) {
            for (int32_t i = 0; i < rep_cnt; i++) {
                if (w->replicas[i].port != reps[i].port ||
                    strcmp(w->replicas[i].host, reps[i].host) != 0) {
                    reps_diff = 1;
                    break;
                }
            }
        }
        if (reps_diff) {
            if (rep_cnt > 0) {
                memcpy(w->replicas, reps, (size_t)rep_cnt * sizeof(*reps));
            }
            w->replica_count = rep_cnt;
            changed = 1;
        }
    }
    if (changed) {
        atomic_fetch_add_explicit(&w->topo_gen, 1ULL, memory_order_release);
    }
    pthread_mutex_unlock(&w->state_mu);
    return changed;
}

/*
 * sentinel_watcher_query_once
 *      Query `SENTINEL get-master-addr-by-name` and `SENTINEL REPLICAS` across
 *      configured Sentinels starting at `start_idx`, updating the cached
 *      snapshot and `last_good_idx` on the first healthy responder.
 */
static int32_t sentinel_watcher_query_once(valkey_rdma_sentinel_watcher_t *w,
                                           int32_t start_idx,
                                           char *err_buf,
                                           uint32_t err_buf_len) {
    pthread_mutex_lock(&w->query_mu);
    valkey_rdma_tls_config_t tls_cfg;
    vk_tls_owned_to_cfg(&w->tls, &tls_cfg);

    for (int32_t i = 0; i < w->sentinel_count; i++) {
        if (atomic_load_explicit(&w->stop, memory_order_acquire)) {
            pthread_mutex_unlock(&w->query_mu);
            return VALKEY_RDMA_FFM_EOF;
        }
        int32_t idx = (start_idx + i) % w->sentinel_count;
        char local_err[256] = {0};
        valkey_rdma_engine_t *qeng = sentinel_open_auth_eng(
            w->sentinels[idx].host, w->sentinels[idx].port,
            w->connect_timeout_ms, w->io_timeout_ms, w->transport,
            w->username, w->password,
            w->tls.enabled ? &tls_cfg : NULL, w->cred_cb, w->cred_ctx,
            local_err, sizeof(local_err));
        if (!qeng) {
            if (err_buf && err_buf_len > 0) snprintf(err_buf, err_buf_len, "%s", local_err);
            continue;
        }
        pthread_mutex_lock(&w->int_mu);
        w->active_query_eng = qeng;
        if (atomic_load_explicit(&w->stop, memory_order_acquire)) {
            w->active_query_eng = NULL;
            pthread_mutex_unlock(&w->int_mu);
            valkey_rdma_engine_close(qeng);
            pthread_mutex_unlock(&w->query_mu);
            return VALKEY_RDMA_FFM_EOF;
        }
        pthread_mutex_unlock(&w->int_mu);

        char mhost[128] = {0};
        int32_t mport = 0;
        int32_t mrc = sentinel_query_master_on_eng(qeng, w->master_name, mhost, sizeof(mhost), &mport,
                                                   local_err, sizeof(local_err));
        valkey_rdma_endpoint_t reps[MAX_SENTINEL_REPLICAS];
        int32_t rcnt = -1;
        if (mrc == VALKEY_RDMA_FFM_OK) {
            rcnt = sentinel_query_replicas_on_eng(qeng, w->master_name, reps, MAX_SENTINEL_REPLICAS);
        }

        pthread_mutex_lock(&w->int_mu);
        w->active_query_eng = NULL;
        pthread_mutex_unlock(&w->int_mu);
        valkey_rdma_engine_close(qeng);

        if (mrc == VALKEY_RDMA_FFM_OK) {
            atomic_store_explicit(&w->last_good_idx, idx, memory_order_release);
            (void)sentinel_watcher_update_snapshot(w, mhost, mport, reps, rcnt >= 0 ? rcnt : 0, rcnt >= 0);
            pthread_mutex_unlock(&w->query_mu);
            return VALKEY_RDMA_FFM_OK;
        }
        if (err_buf && err_buf_len > 0) snprintf(err_buf, err_buf_len, "%s", local_err);
    }
    pthread_mutex_unlock(&w->query_mu);
    return VALKEY_RDMA_FFM_ERR;
}

/*
 * sentinel_watcher_sleep_ms
 *      Interruptible sleep in 50ms slices so watcher shutdown never stalls.
 */
static void sentinel_watcher_sleep_ms(valkey_rdma_sentinel_watcher_t *w, int32_t ms) {
    int32_t remaining = ms;
    while (remaining > 0 && !atomic_load_explicit(&w->stop, memory_order_acquire)) {
        int32_t step = remaining > 50 ? 50 : remaining;
        struct timespec ts = {0, (long)step * 1000000L};
        nanosleep(&ts, NULL);
        remaining -= step;
    }
}

/*
 * sentinel_watcher_handle_switch_master
 *      Parse a `+switch-master` payload and immediately update the cached
 *      master endpoint before the follow-up replica query runs.
 */
static void sentinel_watcher_handle_switch_master(valkey_rdma_sentinel_watcher_t *w,
                                                  const char *payload,
                                                  uint32_t payload_len) {
    if (!payload || payload_len == 0 || payload_len >= 512) return;
    char buf[512];
    memcpy(buf, payload, payload_len);
    buf[payload_len] = '\0';

    /* Format: "<master-name> <old-ip> <old-port> <new-ip> <new-port>" */
    char *saveptr = NULL;
    char *name = strtok_r(buf, " \t", &saveptr);
    char *old_ip = strtok_r(NULL, " \t", &saveptr);
    char *old_port = strtok_r(NULL, " \t", &saveptr);
    char *new_ip = strtok_r(NULL, " \t", &saveptr);
    char *new_port_s = strtok_r(NULL, " \t", &saveptr);
    (void)old_ip;
    (void)old_port;
    if (!name || !new_ip || !new_port_s) return;
    if (strcmp(name, w->master_name) != 0) return;
    int32_t new_port = atoi(new_port_s);
    if (new_port <= 0 || new_port > 65535) return;
    (void)sentinel_watcher_update_snapshot(w, new_ip, new_port, NULL, 0, 0);
}

/*
 * sentinel_watcher_thread_fn
 *      Background watcher loop: maintains a Pub/Sub subscription to Sentinel
 *      failover channels, reconciles immediately after subscribing/resubscribing,
 *      and falls back to exponential-backoff periodic polling if SUBSCRIBE fails.
 */
static void *sentinel_watcher_thread_fn(void *arg) {
    valkey_rdma_sentinel_watcher_t *w = (valkey_rdma_sentinel_watcher_t *)arg;
    int32_t cur_idx = atomic_load_explicit(&w->last_good_idx, memory_order_acquire) % w->sentinel_count;
    int64_t next_poll_ms = sentinel_now_ms() + w->poll_interval_ms;
    int32_t backoff_ms = 100;
    valkey_rdma_tls_config_t tls_cfg;
    vk_tls_owned_to_cfg(&w->tls, &tls_cfg);

    static const char *const channels[] = {
        "+switch-master", "+sdown", "-sdown", "+slave", "+reboot"
    };

    while (!atomic_load_explicit(&w->stop, memory_order_acquire)) {
        char err[256] = {0};
        valkey_rdma_engine_t *sub_eng = sentinel_open_auth_eng(
            w->sentinels[cur_idx].host, w->sentinels[cur_idx].port,
            w->connect_timeout_ms, w->io_timeout_ms, w->transport,
            w->username, w->password,
            w->tls.enabled ? &tls_cfg : NULL, w->cred_cb, w->cred_ctx,
            err, sizeof(err));

        if (!sub_eng) {
            if (sentinel_now_ms() >= next_poll_ms && !atomic_load_explicit(&w->stop, memory_order_acquire)) {
                (void)sentinel_watcher_query_once(w, cur_idx, NULL, 0);
                next_poll_ms = sentinel_now_ms() + w->poll_interval_ms;
            }
            cur_idx = (cur_idx + 1) % w->sentinel_count;
            sentinel_watcher_sleep_ms(w, backoff_ms);
            backoff_ms = (backoff_ms * 2 < w->poll_interval_ms) ? (backoff_ms * 2) : w->poll_interval_ms;
            continue;
        }

        pthread_mutex_lock(&w->int_mu);
        w->active_sub_eng = sub_eng;
        if (atomic_load_explicit(&w->stop, memory_order_acquire)) {
            w->active_sub_eng = NULL;
            pthread_mutex_unlock(&w->int_mu);
            valkey_rdma_engine_close(sub_eng);
            break;
        }
        pthread_mutex_unlock(&w->int_mu);

        int sub_ok = 1;
        for (size_t c = 0; c < sizeof(channels) / sizeof(channels[0]); c++) {
            if (valkey_rdma_pubsub_subscribe(sub_eng, channels[c], (uint32_t)strlen(channels[c])) != VALKEY_RDMA_FFM_OK) {
                sub_ok = 0;
                break;
            }
        }

        if (sub_ok && !atomic_load_explicit(&w->stop, memory_order_acquire)) {
            /* Reconcile once immediately after (re)subscribing so failovers during outage aren't missed. */
            backoff_ms = 100;
            (void)sentinel_watcher_query_once(w, cur_idx, NULL, 0);
            next_poll_ms = sentinel_now_ms() + w->poll_interval_ms;
        }

        while (sub_ok && !atomic_load_explicit(&w->stop, memory_order_acquire)) {
            int64_t now = sentinel_now_ms();
            int64_t rem = next_poll_ms - now;
            int32_t wait_ms = (rem <= 0) ? 10 : (rem > 200 ? 200 : (int32_t)rem);

            valkey_rdma_pubsub_msg_t msg;
            int32_t prc = valkey_rdma_pubsub_poll(sub_eng, wait_ms, &msg);
            if (prc < 0) {
                break; /* disconnected or interrupted */
            }
            if (prc == 1 && msg.kind == VK_PUBSUB_MESSAGE && msg.channel_ptr && msg.payload_ptr) {
                int relevant = 1;
                if (msg.channel_len == 14 && memcmp(msg.channel_ptr, "+switch-master", 14) == 0) {
                    sentinel_watcher_handle_switch_master(w, (const char *)msg.payload_ptr, msg.payload_len);
                } else {
                    /* Filter +sdown/-sdown/+slave/+reboot to events mentioning our master_name. */
                    relevant = sentinel_str_contains_ci((const char *)msg.payload_ptr, msg.payload_len, w->master_name);
                }
                if (relevant) {
                    (void)sentinel_watcher_query_once(w, cur_idx, NULL, 0);
                    next_poll_ms = sentinel_now_ms() + w->poll_interval_ms;
                }
            }
            now = sentinel_now_ms();
            if (now >= next_poll_ms && !atomic_load_explicit(&w->stop, memory_order_acquire)) {
                (void)sentinel_watcher_query_once(w, cur_idx, NULL, 0);
                next_poll_ms = sentinel_now_ms() + w->poll_interval_ms;
            }
        }

        pthread_mutex_lock(&w->int_mu);
        w->active_sub_eng = NULL;
        pthread_mutex_unlock(&w->int_mu);
        valkey_rdma_engine_close(sub_eng);

        /* Ensure periodic polling still runs with bounded backoff when SUBSCRIBE is denied or drops. */
        if (!atomic_load_explicit(&w->stop, memory_order_acquire)) {
            if (sentinel_now_ms() >= next_poll_ms) {
                (void)sentinel_watcher_query_once(w, cur_idx, NULL, 0);
                next_poll_ms = sentinel_now_ms() + w->poll_interval_ms;
            }
            cur_idx = (cur_idx + 1) % w->sentinel_count;
            sentinel_watcher_sleep_ms(w, backoff_ms);
            backoff_ms = (backoff_ms * 2 < w->poll_interval_ms) ? (backoff_ms * 2) : w->poll_interval_ms;
        }
    }
    return NULL;
}

static void sentinel_watcher_free_fields(valkey_rdma_sentinel_watcher_t *w) {
    if (!w) return;
    if (w->sentinels) {
        for (int32_t i = 0; i < w->sentinel_count; i++) {
            free(w->sentinels[i].host);
        }
        free(w->sentinels);
    }
    free(w->master_name);
    if (w->username) {
        explicit_bzero(w->username, strlen(w->username));
        free(w->username);
    }
    if (w->password) {
        explicit_bzero(w->password, w->password_len);
        free(w->password);
    }
    vk_tls_owned_free(&w->tls);
    pthread_mutex_destroy(&w->int_mu);
    pthread_mutex_destroy(&w->state_mu);
    pthread_mutex_destroy(&w->query_mu);
    free(w);
}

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
    uint32_t err_buf_len) {
    if (!sentinel_endpoints || sentinel_endpoints[0] == '\0' || !master_name || master_name[0] == '\0') {
        if (err_buf && err_buf_len > 0) snprintf(err_buf, err_buf_len, "invalid sentinel watcher arguments");
        return NULL;
    }

    valkey_rdma_sentinel_watcher_t *w = (valkey_rdma_sentinel_watcher_t *)calloc(1, sizeof(*w));
    if (!w) {
        if (err_buf && err_buf_len > 0) snprintf(err_buf, err_buf_len, "out of memory");
        return NULL;
    }
    pthread_mutex_init(&w->query_mu, NULL);
    pthread_mutex_init(&w->state_mu, NULL);
    pthread_mutex_init(&w->int_mu, NULL);
    atomic_init(&w->stop, 0);
    atomic_init(&w->topo_gen, 0ULL);
    atomic_init(&w->last_good_idx, 0);

    w->master_name = strdup(master_name);
    if (!w->master_name) {
        if (err_buf && err_buf_len > 0) snprintf(err_buf, err_buf_len, "out of memory");
        sentinel_watcher_free_fields(w);
        return NULL;
    }
    w->poll_interval_ms = (poll_interval_ms <= 0) ? 5000 : (poll_interval_ms < 50 ? 50 : poll_interval_ms);
    w->connect_timeout_ms = (connect_timeout_ms > 0) ? connect_timeout_ms : 5000;
    w->io_timeout_ms = (io_timeout_ms > 0) ? io_timeout_ms : 5000;
    w->transport = (transport == VALKEY_TRANSPORT_RDMA) ? VALKEY_TRANSPORT_AUTO : transport;
    w->cred_cb = cred_cb;
    w->cred_ctx = cred_ctx;
    if (vk_tls_owned_copy(&w->tls, tls_cfg) != 0) {
        if (err_buf && err_buf_len > 0) snprintf(err_buf, err_buf_len, "out of memory");
        sentinel_watcher_free_fields(w);
        return NULL;
    }
    if (username && username[0] != '\0') {
        w->username = strdup(username);
        if (!w->username) {
            if (err_buf && err_buf_len > 0) snprintf(err_buf, err_buf_len, "out of memory");
            sentinel_watcher_free_fields(w);
            return NULL;
        }
    }
    if (password && password[0] != '\0') {
        w->password_len = strlen(password);
        w->password = (char *)malloc(w->password_len + 1U);
        if (!w->password) {
            if (err_buf && err_buf_len > 0) snprintf(err_buf, err_buf_len, "out of memory");
            sentinel_watcher_free_fields(w);
            return NULL;
        }
        memcpy(w->password, password, w->password_len + 1U);
    }

    char *eps_copy = strdup(sentinel_endpoints);
    if (!eps_copy) {
        if (err_buf && err_buf_len > 0) snprintf(err_buf, err_buf_len, "out of memory");
        sentinel_watcher_free_fields(w);
        return NULL;
    }
    char *saveptr = NULL;
    for (char *tok = strtok_r(eps_copy, ",", &saveptr); tok != NULL; tok = strtok_r(NULL, ",", &saveptr)) {
        while (*tok == ' ' || *tok == '\t') tok++;
        char *colon = strrchr(tok, ':');
        if (!colon) continue;
        *colon = '\0';
        int32_t sport = atoi(colon + 1);
        if (sport <= 0 || sport > 65535 || tok[0] == '\0') continue;
        sentinel_seed_t *grown = (sentinel_seed_t *)realloc(
            w->sentinels, (size_t)(w->sentinel_count + 1) * sizeof(*grown));
        if (!grown) {
            free(eps_copy);
            if (err_buf && err_buf_len > 0) snprintf(err_buf, err_buf_len, "out of memory");
            sentinel_watcher_free_fields(w);
            return NULL;
        }
        w->sentinels = grown;
        w->sentinels[w->sentinel_count].host = strdup(tok);
        if (!w->sentinels[w->sentinel_count].host) {
            free(eps_copy);
            if (err_buf && err_buf_len > 0) snprintf(err_buf, err_buf_len, "out of memory");
            sentinel_watcher_free_fields(w);
            return NULL;
        }
        w->sentinels[w->sentinel_count].port = sport;
        w->sentinel_count++;
    }
    free(eps_copy);

    if (w->sentinel_count == 0) {
        if (err_buf && err_buf_len > 0) snprintf(err_buf, err_buf_len, "no valid sentinel endpoints");
        sentinel_watcher_free_fields(w);
        return NULL;
    }

    /* Initial synchronous discovery ensures a valid master before returning. */
    if (sentinel_watcher_query_once(w, 0, err_buf, err_buf_len) != VALKEY_RDMA_FFM_OK) {
        sentinel_watcher_free_fields(w);
        return NULL;
    }

    if (pthread_create(&w->thread, NULL, sentinel_watcher_thread_fn, w) != 0) {
        if (err_buf && err_buf_len > 0) snprintf(err_buf, err_buf_len, "failed to start sentinel watcher thread");
        sentinel_watcher_free_fields(w);
        return NULL;
    }
    w->thread_started = 1;
    return w;
}

void valkey_rdma_sentinel_watcher_stop(valkey_rdma_sentinel_watcher_t *w) {
    if (!w) return;
    atomic_store_explicit(&w->stop, 1, memory_order_release);
    pthread_mutex_lock(&w->int_mu);
    if (w->active_sub_eng) {
        valkey_rdma_engine_interrupt(w->active_sub_eng);
    }
    if (w->active_query_eng) {
        valkey_rdma_engine_interrupt(w->active_query_eng);
    }
    pthread_mutex_unlock(&w->int_mu);
    if (w->thread_started) {
        pthread_join(w->thread, NULL);
        w->thread_started = 0;
    }
    sentinel_watcher_free_fields(w);
}

uint64_t valkey_rdma_sentinel_watcher_generation(const valkey_rdma_sentinel_watcher_t *w) {
    if (!w) return 0ULL;
    return atomic_load_explicit(&w->topo_gen, memory_order_acquire);
}

int32_t valkey_rdma_sentinel_watcher_get_master(valkey_rdma_sentinel_watcher_t *w,
                                                char *out_host,
                                                uint32_t out_host_len,
                                                int32_t *out_port) {
    if (!w || !out_host || out_host_len == 0 || !out_port) return VALKEY_RDMA_FFM_ERR;
    pthread_mutex_lock(&w->state_mu);
    if (w->master_host[0] == '\0' || w->master_port <= 0) {
        pthread_mutex_unlock(&w->state_mu);
        return VALKEY_RDMA_FFM_ERR;
    }
    snprintf(out_host, out_host_len, "%s", w->master_host);
    *out_port = w->master_port;
    pthread_mutex_unlock(&w->state_mu);
    return VALKEY_RDMA_FFM_OK;
}

int32_t valkey_rdma_sentinel_watcher_get_replicas(valkey_rdma_sentinel_watcher_t *w,
                                                  valkey_rdma_endpoint_t *out_replicas,
                                                  int32_t max_replicas) {
    if (!w || (!out_replicas && max_replicas > 0)) return VALKEY_RDMA_FFM_ERR;
    pthread_mutex_lock(&w->state_mu);
    int32_t n = w->replica_count;
    if (n > max_replicas) n = max_replicas;
    if (n > 0) {
        memcpy(out_replicas, w->replicas, (size_t)n * sizeof(*out_replicas));
    }
    pthread_mutex_unlock(&w->state_mu);
    return n;
}

int32_t valkey_rdma_sentinel_watcher_refresh(valkey_rdma_sentinel_watcher_t *w) {
    if (!w) return VALKEY_RDMA_FFM_ERR;
    int32_t start = atomic_load_explicit(&w->last_good_idx, memory_order_acquire);
    if (start < 0 || start >= w->sentinel_count) start = 0;
    return sentinel_watcher_query_once(w, start, NULL, 0);
}
