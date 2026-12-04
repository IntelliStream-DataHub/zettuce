/*-------------------------------------------------------------------------
 *
 * _zettuce_ext.c
 *      High-performance CPython C-extension wrapping libvalkey_rdma_ffm.so.
 *
 * BIG PICTURE
 * -----------
 * Rather than going through ctypes (which adds ~1-3 us of pure-Python call
 * marshaling overhead per RDMA RTT), this CPython extension invokes our
 * language-neutral C RDMA engine directly via METH_FASTCALL:
 *
 *   Python caller ──(METH_FASTCALL)──► _zettuce_ext.c
 *                                          ├── unpack PyObject* args (zero tuple alloc)
 *                                          ├── Py_BEGIN_ALLOW_THREADS (release GIL!)
 *                                          ├── valkey_rdma_cmd_* / batch_* / cluster_*
 *                                          ├── Py_END_ALLOW_THREADS
 *                                          └── materialize Python str/bytes/int/list/dict
 *
 * Resource & Memory Safety:
 *   - Native handles (valkey_rdma_engine_t*, valkey_rdma_cluster_t*) are
 *     wrapped in named PyCapsules with destructors so handles are never leaked
 *     even if a Python caller forgets to call close().
 *   - Explicit close() invalidates the capsule pointer to NULL so double-close
 *     and GC finalization are both safe no-ops.
 *   - Because the C RDMA engine releases the GIL around every RDMA round-trip,
 *     multi-threaded Python pools and asyncio workers scale across cores.
 *
 *-------------------------------------------------------------------------
 */
#define PY_SSIZE_T_CLEAN
#include <Python.h>

#include "valkey_rdma_cluster.h"
#include "valkey_rdma_ffm.h"
#include "valkey_rdma_pubsub.h"
#include "valkey_rdma_resp.h"

#include <pthread.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>

static const char *ENGINE_CAPSULE_NAME = "zettuce.engine";
static const char *CLUSTER_CAPSULE_NAME = "zettuce.cluster";

static PyObject *RdmaError = NULL;
static PyObject *ValkeyCommandError = NULL;

/*-------------------------------------------------------------------------
 * Refcounted Handle Guards & Capsule Destructors (LC-3)
 *
 * - py_engine_guard_t enforces single-thread exclusive access to a
 *   valkey_rdma_engine_t* (raising RdmaError if another thread already holds
 *   it) and defers valkey_rdma_engine_close() until any in-flight call exits.
 * - py_cluster_guard_t allows concurrent calls (since C cluster is thread-safe)
 *   while counting active calls so cluster_close() interrupts active calls and
 *   defers valkey_rdma_cluster_close() until the last active call exits.
 *-------------------------------------------------------------------------
 */

typedef struct py_engine_guard {
    pthread_mutex_t mu;
    valkey_rdma_engine_t *eng;
    int in_use;
    int closing;
    int destroyed;
    int refs;
} py_engine_guard_t;

typedef struct py_cluster_guard {
    pthread_mutex_t mu;
    valkey_rdma_cluster_t *cl;
    int active_calls;
    int closing;
    int destroyed;
    int refs;
} py_cluster_guard_t;

static void engine_capsule_destructor(PyObject *cap) {
    py_engine_guard_t *g = (py_engine_guard_t *)PyCapsule_GetPointer(cap, ENGINE_CAPSULE_NAME);
    if (!g) return;
    valkey_rdma_engine_t *to_close = NULL;
    int free_guard = 0;
    pthread_mutex_lock(&g->mu);
    g->closing = 1;
    if (!g->in_use && !g->destroyed && g->eng != NULL) {
        to_close = g->eng;
        g->eng = NULL;
        g->destroyed = 1;
    } else if (g->in_use && !g->destroyed && g->eng != NULL) {
        valkey_rdma_engine_interrupt(g->eng);
    }
    if (--g->refs == 0) {
        free_guard = 1;
    }
    pthread_mutex_unlock(&g->mu);
    if (to_close != NULL) {
        valkey_rdma_engine_close(to_close);
    }
    if (free_guard) {
        pthread_mutex_destroy(&g->mu);
        free(g);
    }
}

static void cluster_capsule_destructor(PyObject *cap) {
    py_cluster_guard_t *g = (py_cluster_guard_t *)PyCapsule_GetPointer(cap, CLUSTER_CAPSULE_NAME);
    if (!g) return;
    valkey_rdma_cluster_t *to_close = NULL;
    int free_guard = 0;
    pthread_mutex_lock(&g->mu);
    g->closing = 1;
    if (g->active_calls == 0 && !g->destroyed && g->cl != NULL) {
        to_close = g->cl;
        g->cl = NULL;
        g->destroyed = 1;
    } else if (g->active_calls > 0 && !g->destroyed && g->cl != NULL) {
        valkey_rdma_cluster_interrupt(g->cl);
    }
    if (--g->refs == 0) {
        free_guard = 1;
    }
    pthread_mutex_unlock(&g->mu);
    if (to_close != NULL) {
        valkey_rdma_cluster_close(to_close);
    }
    if (free_guard) {
        pthread_mutex_destroy(&g->mu);
        free(g);
    }
}

static PyObject *wrap_engine_capsule(valkey_rdma_engine_t *eng) {
    py_engine_guard_t *g = (py_engine_guard_t *)calloc(1, sizeof(*g));
    if (!g) {
        valkey_rdma_engine_close(eng);
        return PyErr_NoMemory();
    }
    pthread_mutex_init(&g->mu, NULL);
    g->eng = eng;
    g->refs = 1;
    PyObject *cap = PyCapsule_New(g, ENGINE_CAPSULE_NAME, engine_capsule_destructor);
    if (!cap) {
        valkey_rdma_engine_close(eng);
        pthread_mutex_destroy(&g->mu);
        free(g);
        return NULL;
    }
    return cap;
}

static PyObject *wrap_cluster_capsule(valkey_rdma_cluster_t *cl) {
    py_cluster_guard_t *g = (py_cluster_guard_t *)calloc(1, sizeof(*g));
    if (!g) {
        valkey_rdma_cluster_close(cl);
        return PyErr_NoMemory();
    }
    pthread_mutex_init(&g->mu, NULL);
    g->cl = cl;
    g->refs = 1;
    PyObject *cap = PyCapsule_New(g, CLUSTER_CAPSULE_NAME, cluster_capsule_destructor);
    if (!cap) {
        valkey_rdma_cluster_close(cl);
        pthread_mutex_destroy(&g->mu);
        free(g);
        return NULL;
    }
    return cap;
}

static valkey_rdma_engine_t *engine_acquire(PyObject *cap, py_engine_guard_t **out_g) {
    *out_g = NULL;
    if (!PyCapsule_IsValid(cap, ENGINE_CAPSULE_NAME)) {
        PyErr_SetString(RdmaError, "RDMA connection is closed or invalid");
        return NULL;
    }
    py_engine_guard_t *g = (py_engine_guard_t *)PyCapsule_GetPointer(cap, ENGINE_CAPSULE_NAME);
    if (!g) {
        PyErr_SetString(RdmaError, "RDMA connection is closed");
        return NULL;
    }
    pthread_mutex_lock(&g->mu);
    if (g->closing || g->destroyed || g->eng == NULL) {
        pthread_mutex_unlock(&g->mu);
        PyErr_SetString(RdmaError, "RDMA connection is closed");
        return NULL;
    }
    if (g->in_use) {
        pthread_mutex_unlock(&g->mu);
        PyErr_SetString(RdmaError, "RDMA connection is already in use by another thread");
        return NULL;
    }
    g->in_use = 1;
    g->refs++;
    valkey_rdma_engine_t *eng = g->eng;
    pthread_mutex_unlock(&g->mu);
    *out_g = g;
    return eng;
}

static valkey_rdma_engine_t *engine_try_acquire(PyObject *cap, py_engine_guard_t **out_g) {
    *out_g = NULL;
    if (!PyCapsule_IsValid(cap, ENGINE_CAPSULE_NAME)) {
        return NULL;
    }
    py_engine_guard_t *g = (py_engine_guard_t *)PyCapsule_GetPointer(cap, ENGINE_CAPSULE_NAME);
    if (!g) {
        return NULL;
    }
    pthread_mutex_lock(&g->mu);
    if (g->closing || g->destroyed || g->eng == NULL || g->in_use) {
        pthread_mutex_unlock(&g->mu);
        return NULL;
    }
    g->in_use = 1;
    g->refs++;
    valkey_rdma_engine_t *eng = g->eng;
    pthread_mutex_unlock(&g->mu);
    *out_g = g;
    return eng;
}

static void engine_release(py_engine_guard_t *g) {
    if (!g) return;
    valkey_rdma_engine_t *to_close = NULL;
    int free_guard = 0;
    pthread_mutex_lock(&g->mu);
    g->in_use = 0;
    if (g->closing && !g->destroyed && g->eng != NULL) {
        to_close = g->eng;
        g->eng = NULL;
        g->destroyed = 1;
    }
    if (--g->refs == 0) {
        free_guard = 1;
    }
    pthread_mutex_unlock(&g->mu);
    if (to_close != NULL) {
        Py_BEGIN_ALLOW_THREADS
        valkey_rdma_engine_close(to_close);
        Py_END_ALLOW_THREADS
    }
    if (free_guard) {
        pthread_mutex_destroy(&g->mu);
        free(g);
    }
}

static valkey_rdma_cluster_t *cluster_acquire(PyObject *cap, py_cluster_guard_t **out_g) {
    *out_g = NULL;
    if (!PyCapsule_IsValid(cap, CLUSTER_CAPSULE_NAME)) {
        PyErr_SetString(RdmaError, "RDMA cluster client is closed or invalid");
        return NULL;
    }
    py_cluster_guard_t *g = (py_cluster_guard_t *)PyCapsule_GetPointer(cap, CLUSTER_CAPSULE_NAME);
    if (!g) {
        PyErr_SetString(RdmaError, "RDMA cluster client is closed");
        return NULL;
    }
    pthread_mutex_lock(&g->mu);
    if (g->closing || g->destroyed || g->cl == NULL) {
        pthread_mutex_unlock(&g->mu);
        PyErr_SetString(RdmaError, "RDMA cluster client is closed");
        return NULL;
    }
    g->active_calls++;
    g->refs++;
    valkey_rdma_cluster_t *cl = g->cl;
    pthread_mutex_unlock(&g->mu);
    *out_g = g;
    return cl;
}

static void cluster_release(py_cluster_guard_t *g) {
    if (!g) return;
    valkey_rdma_cluster_t *to_close = NULL;
    int free_guard = 0;
    pthread_mutex_lock(&g->mu);
    g->active_calls--;
    if (g->closing && g->active_calls == 0 && !g->destroyed && g->cl != NULL) {
        to_close = g->cl;
        g->cl = NULL;
        g->destroyed = 1;
    }
    if (--g->refs == 0) {
        free_guard = 1;
    }
    pthread_mutex_unlock(&g->mu);
    if (to_close != NULL) {
        Py_BEGIN_ALLOW_THREADS
        valkey_rdma_cluster_close(to_close);
        Py_END_ALLOW_THREADS
    }
    if (free_guard) {
        pthread_mutex_destroy(&g->mu);
        free(g);
    }
}

/*
 * extract_cstr_no_nul
 *      Extract a UTF-8 C string from a Python str, rejecting embedded NUL
 *      bytes that would silently truncate credentials or hostnames (SE-6).
 */
static const char *extract_cstr_no_nul(PyObject *obj, const char *field_name) {
    Py_ssize_t len = 0;
    const char *s = PyUnicode_AsUTF8AndSize(obj, &len);
    if (!s) {
        return NULL;
    }
    if (memchr(s, '\0', (size_t)len) != NULL) {
        PyErr_Format(PyExc_ValueError, "%s must not contain NUL bytes", field_name);
        return NULL;
    }
    return s;
}

/*
 * check_arg_u32_len
 *      Ensure a Python buffer length fits in the C engine's uint32_t length
 *      parameter without silent 32-bit truncation (SE-3).
 */
static int check_arg_u32_len(Py_ssize_t len) {
    if (len < 0 || (uint64_t)len > (uint64_t)UINT32_MAX) {
        PyErr_Format(PyExc_OverflowError, "argument length %zd exceeds 32-bit maximum", len);
        return -1;
    }
    return 0;
}

/*
 * extract_arg_bytes
 *      Extract a read-only byte view from Python str or bytes without copying
 *      when possible. Stores owning reference (if any) in *out_owner.
 */
static int extract_arg_bytes(PyObject *obj, const void **out_ptr, uint32_t *out_len, PyObject **out_owner) {
    *out_owner = NULL;
    if (PyUnicode_Check(obj)) {
        Py_ssize_t len = 0;
        const char *s = PyUnicode_AsUTF8AndSize(obj, &len);
        if (!s || check_arg_u32_len(len) != 0) {
            return -1;
        }
        *out_ptr = s;
        *out_len = (uint32_t)len;
        return 0;
    }
    if (PyBytes_Check(obj)) {
        char *buf = NULL;
        Py_ssize_t len = 0;
        if (PyBytes_AsStringAndSize(obj, &buf, &len) != 0 || check_arg_u32_len(len) != 0) {
            return -1;
        }
        *out_ptr = buf;
        *out_len = (uint32_t)len;
        return 0;
    }
    if (PyByteArray_Check(obj)) {
        Py_ssize_t len = PyByteArray_GET_SIZE(obj);
        if (check_arg_u32_len(len) != 0) {
            return -1;
        }
        *out_ptr = PyByteArray_AS_STRING(obj);
        *out_len = (uint32_t)len;
        return 0;
    }
    /* Fallback: convert int/float/other via str(obj) */
    PyObject *s_obj = PyObject_Str(obj);
    if (!s_obj) {
        return -1;
    }
    Py_ssize_t len = 0;
    const char *s = PyUnicode_AsUTF8AndSize(s_obj, &len);
    if (!s || check_arg_u32_len(len) != 0) {
        Py_DECREF(s_obj);
        return -1;
    }
    *out_ptr = s;
    *out_len = (uint32_t)len;
    *out_owner = s_obj;
    return 0;
}

/*
 * decode_reply_to_py
 *      Convert a C valkey_rdma_reply_t into a native Python object.
 *      Must be called while holding the GIL before the next engine command.
 */
static PyObject *decode_reply_to_py(const valkey_rdma_reply_t *r, int decode_str) {
    switch (r->type) {
    case VK_REPLY_NIL:
        Py_RETURN_NONE;
    case VK_REPLY_STRING:
        if (decode_str) {
            return PyUnicode_DecodeUTF8(r->ptr ? (const char *)r->ptr : "", (Py_ssize_t)r->str_len, "replace");
        }
        return PyBytes_FromStringAndSize(r->ptr ? (const char *)r->ptr : "", (Py_ssize_t)r->str_len);
    case VK_REPLY_INTEGER:
        return PyLong_FromLongLong((long long)r->integer);
    case VK_REPLY_DOUBLE:
        return PyFloat_FromDouble(r->dbl);
    case VK_REPLY_BOOL:
        return PyBool_FromLong(r->integer != 0 ? 1 : 0);
    case VK_REPLY_ERROR: {
        PyObject *msg = PyUnicode_DecodeUTF8(r->ptr ? (const char *)r->ptr : "Valkey error",
                                             (Py_ssize_t)r->str_len, "replace");
        if (msg) {
            PyErr_SetObject(ValkeyCommandError, msg);
            Py_DECREF(msg);
        }
        return NULL;
    }
    case VK_REPLY_ARRAY:
    case VK_REPLY_PUSH: {
        Py_ssize_t n = (Py_ssize_t)r->str_len;
        PyObject *list = PyList_New(n);
        if (!list) {
            return NULL;
        }
        const valkey_rdma_reply_t *elems = (const valkey_rdma_reply_t *)r->ptr;
        for (Py_ssize_t i = 0; i < n; i++) {
            PyObject *item = decode_reply_to_py(&elems[i], decode_str);
            if (!item) {
                Py_DECREF(list);
                return NULL;
            }
            PyList_SET_ITEM(list, i, item);
        }
        return list;
    }
    case VK_REPLY_MAP: {
        Py_ssize_t pairs = (Py_ssize_t)r->str_len;
        PyObject *dict = PyDict_New();
        if (!dict) {
            return NULL;
        }
        const valkey_rdma_reply_t *elems = (const valkey_rdma_reply_t *)r->ptr;
        for (Py_ssize_t i = 0; i < pairs; i++) {
            PyObject *k = decode_reply_to_py(&elems[i * 2], decode_str);
            PyObject *v = k ? decode_reply_to_py(&elems[i * 2 + 1], decode_str) : NULL;
            if (!k || !v) {
                Py_XDECREF(k);
                Py_XDECREF(v);
                Py_DECREF(dict);
                return NULL;
            }
            if (PyDict_SetItem(dict, k, v) != 0) {
                Py_DECREF(k);
                Py_DECREF(v);
                Py_DECREF(dict);
                return NULL;
            }
            Py_DECREF(k);
            Py_DECREF(v);
        }
        return dict;
    }
    default:
        PyErr_Format(RdmaError, "Unknown RESP reply type: %d", r->type);
        return NULL;
    }
}

/*-------------------------------------------------------------------------
 * Capability & Engine Lifecycle
 *-------------------------------------------------------------------------
 */

static PyObject *py_is_available(PyObject *self, PyObject *Py_UNUSED(ignored)) {
    (void)self;
    (void)valkey_rdma_init();
    return PyBool_FromLong(valkey_rdma_is_available() != 0);
}

static PyObject *py_engine_connect(PyObject *self, PyObject *const *args, Py_ssize_t nargs) {
    (void)self;
    if (nargs != 8) {
        PyErr_SetString(PyExc_TypeError, "engine_connect expects 8 arguments");
        return NULL;
    }
    const char *host = extract_cstr_no_nul(args[0], "host");
    if (!host) return NULL;
    int32_t port = (int32_t)PyLong_AsLong(args[1]);
    const char *src_addr = (args[2] == Py_None) ? NULL : extract_cstr_no_nul(args[2], "src_addr");
    if (args[2] != Py_None && !src_addr) return NULL;
    uint32_t rx_buf_size = (uint32_t)PyLong_AsUnsignedLong(args[3]);
    int32_t connect_timeout_ms = (int32_t)PyLong_AsLong(args[4]);
    int32_t io_timeout_ms = (int32_t)PyLong_AsLong(args[5]);
    int32_t busy_poll = PyObject_IsTrue(args[6]);
    int32_t spin_us = (int32_t)PyLong_AsLong(args[7]);
    if (PyErr_Occurred()) return NULL;

    char err_buf[256];
    err_buf[0] = '\0';
    valkey_rdma_engine_t *eng = NULL;

    Py_BEGIN_ALLOW_THREADS
    eng = valkey_rdma_engine_connect(host, port, src_addr, rx_buf_size,
                                     connect_timeout_ms, io_timeout_ms,
                                     busy_poll, spin_us, err_buf, (uint32_t)sizeof(err_buf));
    Py_END_ALLOW_THREADS

    if (eng == NULL) {
        PyErr_Format(RdmaError, "RDMA connect(%s:%d) failed: %s", host, port, err_buf);
        return NULL;
    }
    return wrap_engine_capsule(eng);
}

static PyObject *py_engine_connect_ex(PyObject *self, PyObject *const *args, Py_ssize_t nargs) {
    (void)self;
    if (nargs != 10) {
        PyErr_SetString(PyExc_TypeError, "engine_connect_ex expects 10 arguments");
        return NULL;
    }
    const char *host = extract_cstr_no_nul(args[0], "host");
    if (!host) return NULL;
    int32_t port = (int32_t)PyLong_AsLong(args[1]);
    const char *src_addr = (args[2] == Py_None) ? NULL : extract_cstr_no_nul(args[2], "src_addr");
    if (args[2] != Py_None && !src_addr) return NULL;
    uint32_t rx_buf_size = (uint32_t)PyLong_AsUnsignedLong(args[3]);
    int32_t connect_timeout_ms = (int32_t)PyLong_AsLong(args[4]);
    int32_t io_timeout_ms = (int32_t)PyLong_AsLong(args[5]);
    int32_t busy_poll = PyObject_IsTrue(args[6]);
    int32_t spin_us = (int32_t)PyLong_AsLong(args[7]);
    int32_t transport = (int32_t)PyLong_AsLong(args[8]);
    int32_t tcp_fallback_port = (int32_t)PyLong_AsLong(args[9]);
    if (PyErr_Occurred()) return NULL;

    char err_buf[256];
    err_buf[0] = '\0';
    valkey_rdma_engine_t *eng = NULL;

    Py_BEGIN_ALLOW_THREADS
    eng = valkey_rdma_engine_connect_ex(host, port, src_addr, rx_buf_size,
                                        connect_timeout_ms, io_timeout_ms,
                                        busy_poll, spin_us, transport, tcp_fallback_port,
                                        err_buf, (uint32_t)sizeof(err_buf));
    Py_END_ALLOW_THREADS

    if (eng == NULL) {
        PyErr_Format(RdmaError, "Zettuce connect(%s:%d) failed: %s", host, port, err_buf);
        return NULL;
    }
    return wrap_engine_capsule(eng);
}

static PyObject *py_engine_set_session(PyObject *self, PyObject *const *args, Py_ssize_t nargs) {
    (void)self;
    if (nargs != 9) {
        PyErr_SetString(PyExc_TypeError, "engine_set_session expects 9 arguments");
        return NULL;
    }
    const char *username = (args[1] == Py_None) ? NULL : extract_cstr_no_nul(args[1], "username");
    if (args[1] != Py_None && !username) return NULL;
    const char *password = (args[2] == Py_None) ? NULL : extract_cstr_no_nul(args[2], "password");
    if (args[2] != Py_None && !password) return NULL;
    int32_t db = (int32_t)PyLong_AsLong(args[3]);
    int32_t resp_ver = (int32_t)PyLong_AsLong(args[4]);
    const char *client_name = (args[5] == Py_None) ? NULL : extract_cstr_no_nul(args[5], "client_name");
    if (args[5] != Py_None && !client_name) return NULL;
    int32_t retry_policy = (int32_t)PyLong_AsLong(args[6]);
    int32_t max_retries = (int32_t)PyLong_AsLong(args[7]);
    int32_t base_backoff_ms = (int32_t)PyLong_AsLong(args[8]);
    if (PyErr_Occurred()) return NULL;

    py_engine_guard_t *g = NULL;
    valkey_rdma_engine_t *eng = engine_acquire(args[0], &g);
    if (!eng) return NULL;
    (void)valkey_rdma_engine_set_auth(eng, username, password);
    (void)valkey_rdma_engine_set_db(eng, db);
    (void)valkey_rdma_engine_set_resp_version(eng, resp_ver);
    (void)valkey_rdma_engine_set_client_name(eng, client_name);
    (void)valkey_rdma_engine_set_retry_policy(eng, retry_policy, max_retries, base_backoff_ms);
    engine_release(g);
    Py_RETURN_NONE;
}

static PyObject *py_engine_reconnect(PyObject *self, PyObject *cap) {
    (void)self;
    py_engine_guard_t *g = NULL;
    valkey_rdma_engine_t *eng = engine_acquire(cap, &g);
    if (!eng) return NULL;
    int32_t rc;
    Py_BEGIN_ALLOW_THREADS
    rc = valkey_rdma_engine_reconnect(eng);
    Py_END_ALLOW_THREADS
    if (rc != VALKEY_RDMA_FFM_OK) {
        PyErr_Format(RdmaError, "Reconnect failed: %s", valkey_rdma_engine_last_error(eng));
        engine_release(g);
        return NULL;
    }
    engine_release(g);
    Py_RETURN_NONE;
}

static PyObject *py_engine_transport(PyObject *self, PyObject *cap) {
    (void)self;
    py_engine_guard_t *g = NULL;
    valkey_rdma_engine_t *eng = engine_acquire(cap, &g);
    if (!eng) return NULL;
    int32_t t = valkey_rdma_engine_transport(eng);
    engine_release(g);
    return PyLong_FromLong(t);
}

static PyObject *py_engine_in_transaction(PyObject *self, PyObject *cap) {
    (void)self;
    py_engine_guard_t *g = NULL;
    valkey_rdma_engine_t *eng = engine_try_acquire(cap, &g);
    if (!eng) Py_RETURN_FALSE;
    int v = valkey_rdma_engine_in_transaction(eng) != 0;
    engine_release(g);
    return PyBool_FromLong(v);
}

static PyObject *py_engine_has_watch(PyObject *self, PyObject *cap) {
    (void)self;
    py_engine_guard_t *g = NULL;
    valkey_rdma_engine_t *eng = engine_try_acquire(cap, &g);
    if (!eng) Py_RETURN_FALSE;
    int v = valkey_rdma_engine_has_watch(eng) != 0;
    engine_release(g);
    return PyBool_FromLong(v);
}

static PyObject *py_engine_clear_tx_state(PyObject *self, PyObject *cap) {
    (void)self;
    py_engine_guard_t *g = NULL;
    valkey_rdma_engine_t *eng = engine_try_acquire(cap, &g);
    if (eng) {
        valkey_rdma_engine_clear_tx_state(eng);
        engine_release(g);
    }
    Py_RETURN_NONE;
}

static PyObject *py_engine_is_subscribed(PyObject *self, PyObject *cap) {
    (void)self;
    py_engine_guard_t *g = NULL;
    valkey_rdma_engine_t *eng = engine_try_acquire(cap, &g);
    if (!eng) Py_RETURN_FALSE;
    int v = valkey_rdma_engine_is_subscribed(eng) != 0;
    engine_release(g);
    return PyBool_FromLong(v);
}

static PyObject *py_engine_session_changed(PyObject *self, PyObject *cap) {
    (void)self;
    py_engine_guard_t *g = NULL;
    valkey_rdma_engine_t *eng = engine_try_acquire(cap, &g);
    if (!eng) Py_RETURN_FALSE;
    int v = valkey_rdma_engine_session_changed(eng) != 0;
    engine_release(g);
    return PyBool_FromLong(v);
}

static PyObject *py_engine_clear_session_changed(PyObject *self, PyObject *cap) {
    (void)self;
    py_engine_guard_t *g = NULL;
    valkey_rdma_engine_t *eng = engine_try_acquire(cap, &g);
    if (eng) {
        valkey_rdma_engine_clear_session_changed(eng);
        engine_release(g);
    }
    Py_RETURN_NONE;
}

static PyObject *py_engine_get_metrics(PyObject *self, PyObject *cap) {
    (void)self;
    py_engine_guard_t *g = NULL;
    valkey_rdma_engine_t *eng = engine_acquire(cap, &g);
    if (!eng) return NULL;
    valkey_rdma_metrics_t m;
    int32_t rc = valkey_rdma_engine_get_metrics(eng, &m);
    engine_release(g);
    if (rc != VALKEY_RDMA_FFM_OK) {
        PyErr_SetString(RdmaError, "Failed to read engine metrics");
        return NULL;
    }
    return Py_BuildValue(
        "{s:K,s:K,s:K,s:K,s:K,s:K,s:K,s:K,s:K,s:i}",
        "tx_bytes", (unsigned long long)m.tx_bytes,
        "rx_bytes", (unsigned long long)m.rx_bytes,
        "tx_ops", (unsigned long long)m.tx_ops,
        "rx_wraps", (unsigned long long)m.rx_wraps,
        "cq_errors", (unsigned long long)m.cq_errors,
        "commands_total", (unsigned long long)m.commands_total,
        "commands_failed", (unsigned long long)m.commands_failed,
        "reconnects", (unsigned long long)m.reconnects,
        "retries", (unsigned long long)m.retries,
        "active_transport", (int)m.active_transport);
}

static PyObject *py_engine_interrupt(PyObject *self, PyObject *cap) {
    (void)self;
    if (PyCapsule_IsValid(cap, ENGINE_CAPSULE_NAME)) {
        py_engine_guard_t *g = (py_engine_guard_t *)PyCapsule_GetPointer(cap, ENGINE_CAPSULE_NAME);
        if (g != NULL) {
            pthread_mutex_lock(&g->mu);
            if (!g->destroyed && g->eng != NULL) {
                valkey_rdma_engine_interrupt(g->eng);
            }
            pthread_mutex_unlock(&g->mu);
        }
    }
    Py_RETURN_NONE;
}

static PyObject *py_engine_close(PyObject *self, PyObject *cap) {
    (void)self;
    if (PyCapsule_IsValid(cap, ENGINE_CAPSULE_NAME)) {
        py_engine_guard_t *g = (py_engine_guard_t *)PyCapsule_GetPointer(cap, ENGINE_CAPSULE_NAME);
        if (g != NULL) {
            valkey_rdma_engine_t *to_close = NULL;
            pthread_mutex_lock(&g->mu);
            g->closing = 1;
            if (!g->in_use && !g->destroyed && g->eng != NULL) {
                to_close = g->eng;
                g->eng = NULL;
                g->destroyed = 1;
            } else if (g->in_use && !g->destroyed && g->eng != NULL) {
                valkey_rdma_engine_interrupt(g->eng);
            }
            pthread_mutex_unlock(&g->mu);
            if (to_close != NULL) {
                Py_BEGIN_ALLOW_THREADS
                valkey_rdma_engine_close(to_close);
                Py_END_ALLOW_THREADS
            }
        }
    }
    Py_RETURN_NONE;
}

static PyObject *py_engine_is_connected(PyObject *self, PyObject *cap) {
    (void)self;
    if (!PyCapsule_IsValid(cap, ENGINE_CAPSULE_NAME)) {
        Py_RETURN_FALSE;
    }
    py_engine_guard_t *g = (py_engine_guard_t *)PyCapsule_GetPointer(cap, ENGINE_CAPSULE_NAME);
    if (!g) Py_RETURN_FALSE;
    pthread_mutex_lock(&g->mu);
    if (g->closing || g->destroyed || g->eng == NULL) {
        pthread_mutex_unlock(&g->mu);
        Py_RETURN_FALSE;
    }
    if (g->in_use) {
        /*
         * Another thread is actively running a command on this open engine.
         * Report True so callers proceed to engine_acquire() and receive the
         * clear "already in use" error rather than falsely triggering reconnect.
         */
        pthread_mutex_unlock(&g->mu);
        Py_RETURN_TRUE;
    }
    g->in_use = 1;
    g->refs++;
    valkey_rdma_engine_t *eng = g->eng;
    pthread_mutex_unlock(&g->mu);
    int v = valkey_rdma_engine_is_connected(eng) != 0;
    engine_release(g);
    return PyBool_FromLong(v);
}

/*-------------------------------------------------------------------------
 * Single-Call Fast Commands (METH_FASTCALL + GIL Release)
 *-------------------------------------------------------------------------
 */

static PyObject *py_cmd_ping(PyObject *self, PyObject *cap) {
    (void)self;
    py_engine_guard_t *g = NULL;
    valkey_rdma_engine_t *eng = engine_acquire(cap, &g);
    if (!eng) return NULL;

    int32_t rc;
    Py_BEGIN_ALLOW_THREADS
    rc = valkey_rdma_cmd_ping(eng);
    Py_END_ALLOW_THREADS

    if (rc != VALKEY_RDMA_FFM_OK) {
        PyErr_Format(RdmaError, "PING failed: %s", valkey_rdma_engine_last_error(eng));
        engine_release(g);
        return NULL;
    }
    engine_release(g);
    return PyUnicode_FromString("PONG");
}

static PyObject *py_cmd_get(PyObject *self, PyObject *const *args, Py_ssize_t nargs) {
    (void)self;
    if (nargs != 3) {
        PyErr_SetString(PyExc_TypeError, "cmd_get(eng, key, decode_str)");
        return NULL;
    }
    const void *kptr = NULL;
    uint32_t klen = 0;
    PyObject *kown = NULL;
    if (extract_arg_bytes(args[1], &kptr, &klen, &kown) != 0) return NULL;
    int decode_str = PyObject_IsTrue(args[2]);

    py_engine_guard_t *g = NULL;
    valkey_rdma_engine_t *eng = engine_acquire(args[0], &g);
    if (!eng) {
        Py_XDECREF(kown);
        return NULL;
    }

    const void *out_ptr = NULL;
    uint32_t out_len = 0;
    int32_t rc;

    Py_BEGIN_ALLOW_THREADS
    rc = valkey_rdma_cmd_get(eng, kptr, klen, &out_ptr, &out_len);
    Py_END_ALLOW_THREADS
    Py_XDECREF(kown);

    if (rc < 0) {
        PyErr_Format(RdmaError, "GET failed: %s", valkey_rdma_engine_last_error(eng));
        engine_release(g);
        return NULL;
    }
    if (rc == 0) {
        engine_release(g);
        Py_RETURN_NONE;
    }
    PyObject *res = decode_str
                        ? PyUnicode_DecodeUTF8(out_ptr ? (const char *)out_ptr : "", (Py_ssize_t)out_len, "replace")
                        : PyBytes_FromStringAndSize(out_ptr ? (const char *)out_ptr : "", (Py_ssize_t)out_len);
    engine_release(g);
    return res;
}

static PyObject *py_cmd_set(PyObject *self, PyObject *const *args, Py_ssize_t nargs) {
    (void)self;
    if (nargs != 5) {
        PyErr_SetString(PyExc_TypeError, "cmd_set(eng, key, val, px_ms, flags)");
        return NULL;
    }
    const void *kptr = NULL, *vptr = NULL;
    uint32_t klen = 0, vlen = 0;
    PyObject *kown = NULL, *vown = NULL;
    if (extract_arg_bytes(args[1], &kptr, &klen, &kown) != 0) return NULL;
    if (extract_arg_bytes(args[2], &vptr, &vlen, &vown) != 0) {
        Py_XDECREF(kown);
        return NULL;
    }
    int64_t px_ms = (int64_t)PyLong_AsLongLong(args[3]);
    int32_t flags = (int32_t)PyLong_AsLong(args[4]);
    if (PyErr_Occurred()) {
        Py_XDECREF(kown);
        Py_XDECREF(vown);
        return NULL;
    }
    if (px_ms < 0) {
        Py_XDECREF(kown);
        Py_XDECREF(vown);
        PyErr_Format(PyExc_ValueError, "expiry millis must be >= 0, got %lld", (long long)px_ms);
        return NULL;
    }

    py_engine_guard_t *g = NULL;
    valkey_rdma_engine_t *eng = engine_acquire(args[0], &g);
    if (!eng) {
        Py_XDECREF(kown);
        Py_XDECREF(vown);
        return NULL;
    }

    int32_t rc;
    Py_BEGIN_ALLOW_THREADS
    rc = valkey_rdma_cmd_set(eng, kptr, klen, vptr, vlen, px_ms, flags);
    Py_END_ALLOW_THREADS
    Py_XDECREF(kown);
    Py_XDECREF(vown);

    if (rc < 0) {
        PyErr_Format(RdmaError, "SET failed: %s", valkey_rdma_engine_last_error(eng));
        engine_release(g);
        return NULL;
    }
    engine_release(g);
    return PyBool_FromLong(rc == 1);
}

static PyObject *py_cmd_del(PyObject *self, PyObject *const *args, Py_ssize_t nargs) {
    (void)self;
    if (nargs != 2) {
        PyErr_SetString(PyExc_TypeError, "cmd_del(eng, key)");
        return NULL;
    }
    const void *kptr = NULL;
    uint32_t klen = 0;
    PyObject *kown = NULL;
    if (extract_arg_bytes(args[1], &kptr, &klen, &kown) != 0) return NULL;

    py_engine_guard_t *g = NULL;
    valkey_rdma_engine_t *eng = engine_acquire(args[0], &g);
    if (!eng) {
        Py_XDECREF(kown);
        return NULL;
    }

    int32_t rc;
    Py_BEGIN_ALLOW_THREADS
    rc = valkey_rdma_cmd_del(eng, kptr, klen);
    Py_END_ALLOW_THREADS
    Py_XDECREF(kown);

    if (rc < 0) {
        PyErr_Format(RdmaError, "DEL failed: %s", valkey_rdma_engine_last_error(eng));
        engine_release(g);
        return NULL;
    }
    engine_release(g);
    return PyLong_FromLong(rc);
}

static PyObject *py_cmd_incrby(PyObject *self, PyObject *const *args, Py_ssize_t nargs) {
    (void)self;
    if (nargs != 3) {
        PyErr_SetString(PyExc_TypeError, "cmd_incrby(eng, key, delta)");
        return NULL;
    }
    const void *kptr = NULL;
    uint32_t klen = 0;
    PyObject *kown = NULL;
    if (extract_arg_bytes(args[1], &kptr, &klen, &kown) != 0) return NULL;
    int64_t delta = (int64_t)PyLong_AsLongLong(args[2]);
    if (PyErr_Occurred()) {
        Py_XDECREF(kown);
        return NULL;
    }

    py_engine_guard_t *g = NULL;
    valkey_rdma_engine_t *eng = engine_acquire(args[0], &g);
    if (!eng) {
        Py_XDECREF(kown);
        return NULL;
    }

    int64_t out_val = 0;
    int32_t rc;
    Py_BEGIN_ALLOW_THREADS
    rc = valkey_rdma_cmd_incrby(eng, kptr, klen, delta, &out_val);
    Py_END_ALLOW_THREADS
    Py_XDECREF(kown);

    if (rc != VALKEY_RDMA_FFM_OK) {
        PyErr_Format(RdmaError, "INCRBY failed: %s", valkey_rdma_engine_last_error(eng));
        engine_release(g);
        return NULL;
    }
    engine_release(g);
    return PyLong_FromLongLong((long long)out_val);
}

static PyObject *py_cmd_hget(PyObject *self, PyObject *const *args, Py_ssize_t nargs) {
    (void)self;
    if (nargs != 4) {
        PyErr_SetString(PyExc_TypeError, "cmd_hget(eng, key, field, decode_str)");
        return NULL;
    }
    const void *kptr = NULL, *fptr = NULL;
    uint32_t klen = 0, flen = 0;
    PyObject *kown = NULL, *fown = NULL;
    if (extract_arg_bytes(args[1], &kptr, &klen, &kown) != 0) return NULL;
    if (extract_arg_bytes(args[2], &fptr, &flen, &fown) != 0) {
        Py_XDECREF(kown);
        return NULL;
    }
    int decode_str = PyObject_IsTrue(args[3]);

    py_engine_guard_t *g = NULL;
    valkey_rdma_engine_t *eng = engine_acquire(args[0], &g);
    if (!eng) {
        Py_XDECREF(kown);
        Py_XDECREF(fown);
        return NULL;
    }

    const void *out_ptr = NULL;
    uint32_t out_len = 0;
    int32_t rc;
    Py_BEGIN_ALLOW_THREADS
    rc = valkey_rdma_cmd_hget(eng, kptr, klen, fptr, flen, &out_ptr, &out_len);
    Py_END_ALLOW_THREADS
    Py_XDECREF(kown);
    Py_XDECREF(fown);

    if (rc < 0) {
        PyErr_Format(RdmaError, "HGET failed: %s", valkey_rdma_engine_last_error(eng));
        engine_release(g);
        return NULL;
    }
    if (rc == 0) {
        engine_release(g);
        Py_RETURN_NONE;
    }
    PyObject *res = decode_str
                        ? PyUnicode_DecodeUTF8(out_ptr ? (const char *)out_ptr : "", (Py_ssize_t)out_len, "replace")
                        : PyBytes_FromStringAndSize(out_ptr ? (const char *)out_ptr : "", (Py_ssize_t)out_len);
    engine_release(g);
    return res;
}

static PyObject *py_cmd_hset(PyObject *self, PyObject *const *args, Py_ssize_t nargs) {
    (void)self;
    if (nargs != 4) {
        PyErr_SetString(PyExc_TypeError, "cmd_hset(eng, key, field, val)");
        return NULL;
    }
    const void *kptr = NULL, *fptr = NULL, *vptr = NULL;
    uint32_t klen = 0, flen = 0, vlen = 0;
    PyObject *kown = NULL, *fown = NULL, *vown = NULL;
    if (extract_arg_bytes(args[1], &kptr, &klen, &kown) != 0) return NULL;
    if (extract_arg_bytes(args[2], &fptr, &flen, &fown) != 0) {
        Py_XDECREF(kown);
        return NULL;
    }
    if (extract_arg_bytes(args[3], &vptr, &vlen, &vown) != 0) {
        Py_XDECREF(kown);
        Py_XDECREF(fown);
        return NULL;
    }

    py_engine_guard_t *g = NULL;
    valkey_rdma_engine_t *eng = engine_acquire(args[0], &g);
    if (!eng) {
        Py_XDECREF(kown);
        Py_XDECREF(fown);
        Py_XDECREF(vown);
        return NULL;
    }

    int32_t rc;
    Py_BEGIN_ALLOW_THREADS
    rc = valkey_rdma_cmd_hset(eng, kptr, klen, fptr, flen, vptr, vlen);
    Py_END_ALLOW_THREADS
    Py_XDECREF(kown);
    Py_XDECREF(fown);
    Py_XDECREF(vown);

    if (rc < 0) {
        PyErr_Format(RdmaError, "HSET failed: %s", valkey_rdma_engine_last_error(eng));
        engine_release(g);
        return NULL;
    }
    engine_release(g);
    return PyLong_FromLong(rc);
}

/*
 * unpack_argv_seq
 *      Unpack a Python sequence of command arguments into C argv/argv_lens
 *      arrays (using stack storage up to 32 args to avoid heap allocation).
 */
static int unpack_argv_seq(PyObject *seq,
                           int32_t *out_argc,
                           const void **stack_ptrs,
                           uint32_t *stack_lens,
                           PyObject **stack_owners,
                           const void ***out_ptrs,
                           uint32_t **out_lens,
                           PyObject ***out_owners) {
    PyObject *fast = PySequence_Fast(seq, "command args must be a sequence");
    if (!fast) return -1;
    Py_ssize_t n = PySequence_Fast_GET_SIZE(fast);
    if (n <= 0) {
        Py_DECREF(fast);
        PyErr_SetString(PyExc_ValueError, "command args must not be empty");
        return -1;
    }
    if (n > INT32_MAX) {
        Py_DECREF(fast);
        PyErr_Format(PyExc_OverflowError, "argument count %zd exceeds 32-bit maximum", n);
        return -1;
    }

    const void **ptrs = stack_ptrs;
    uint32_t *lens = stack_lens;
    PyObject **owners = stack_owners;
    if (n > 32) {
        ptrs = (const void **)malloc((size_t)n * sizeof(*ptrs));
        lens = (uint32_t *)malloc((size_t)n * sizeof(*lens));
        owners = (PyObject **)calloc((size_t)n, sizeof(*owners));
        if (!ptrs || !lens || !owners) {
            free(ptrs);
            free(lens);
            free(owners);
            Py_DECREF(fast);
            PyErr_NoMemory();
            return -1;
        }
    } else {
        memset(owners, 0, (size_t)n * sizeof(*owners));
    }

    PyObject **items = PySequence_Fast_ITEMS(fast);
    for (Py_ssize_t i = 0; i < n; i++) {
        if (extract_arg_bytes(items[i], &ptrs[i], &lens[i], &owners[i]) != 0) {
            for (Py_ssize_t j = 0; j < i; j++) Py_XDECREF(owners[j]);
            if (n > 32) {
                free(ptrs);
                free(lens);
                free(owners);
            }
            Py_DECREF(fast);
            return -1;
        }
    }
    Py_DECREF(fast);
    *out_argc = (int32_t)n;
    *out_ptrs = ptrs;
    *out_lens = lens;
    *out_owners = owners;
    return 0;
}

static void release_argv_seq(int32_t argc,
                             const void **stack_ptrs,
                             const void **ptrs,
                             uint32_t *lens,
                             PyObject **owners) {
    for (int32_t i = 0; i < argc; i++) {
        Py_XDECREF(owners[i]);
    }
    if (ptrs != stack_ptrs) {
        free(ptrs);
        free(lens);
        free(owners);
    }
}

static PyObject *py_cmd_exec(PyObject *self, PyObject *const *args, Py_ssize_t nargs) {
    (void)self;
    if (nargs != 3) {
        PyErr_SetString(PyExc_TypeError, "cmd_exec(eng, args_seq, decode_str)");
        return NULL;
    }
    int decode_str = PyObject_IsTrue(args[2]);

    const void *s_ptrs[32];
    uint32_t s_lens[32];
    PyObject *s_owners[32];
    const void **ptrs = NULL;
    uint32_t *lens = NULL;
    PyObject **owners = NULL;
    int32_t argc = 0;

    if (unpack_argv_seq(args[1], &argc, s_ptrs, s_lens, s_owners, &ptrs, &lens, &owners) != 0) {
        return NULL;
    }

    py_engine_guard_t *g = NULL;
    valkey_rdma_engine_t *eng = engine_acquire(args[0], &g);
    if (!eng) {
        release_argv_seq(argc, s_ptrs, ptrs, lens, owners);
        return NULL;
    }

    valkey_rdma_reply_t reply;
    memset(&reply, 0, sizeof(reply));
    int32_t rc;
    Py_BEGIN_ALLOW_THREADS
    rc = valkey_rdma_cmd_exec(eng, argc, ptrs, lens, &reply);
    Py_END_ALLOW_THREADS
    release_argv_seq(argc, s_ptrs, ptrs, lens, owners);

    if (rc != VALKEY_RDMA_FFM_OK) {
        PyErr_Format(RdmaError, "Command failed: %s", valkey_rdma_engine_last_error(eng));
        engine_release(g);
        return NULL;
    }
    PyObject *res = decode_reply_to_py(&reply, decode_str);
    engine_release(g);
    return res;
}

/*-------------------------------------------------------------------------
 * C-Side Pipelined Batching
 *-------------------------------------------------------------------------
 */

static PyObject *py_batch_reset(PyObject *self, PyObject *cap) {
    (void)self;
    py_engine_guard_t *g = NULL;
    valkey_rdma_engine_t *eng = engine_acquire(cap, &g);
    if (!eng) return NULL;
    valkey_rdma_batch_reset(eng);
    engine_release(g);
    Py_RETURN_NONE;
}

static PyObject *py_batch_add_ping(PyObject *self, PyObject *cap) {
    (void)self;
    py_engine_guard_t *g = NULL;
    valkey_rdma_engine_t *eng = engine_acquire(cap, &g);
    if (!eng) return NULL;
    int32_t rc = valkey_rdma_batch_add_ping(eng);
    if (rc != VALKEY_RDMA_FFM_OK) {
        PyErr_Format(RdmaError, "batch_add_ping failed: %s", valkey_rdma_engine_last_error(eng));
        engine_release(g);
        return NULL;
    }
    engine_release(g);
    Py_RETURN_NONE;
}

static PyObject *py_batch_add_get(PyObject *self, PyObject *const *args, Py_ssize_t nargs) {
    (void)self;
    if (nargs != 2) {
        PyErr_SetString(PyExc_TypeError, "batch_add_get(eng, key)");
        return NULL;
    }
    const void *kptr = NULL;
    uint32_t klen = 0;
    PyObject *kown = NULL;
    if (extract_arg_bytes(args[1], &kptr, &klen, &kown) != 0) return NULL;

    py_engine_guard_t *g = NULL;
    valkey_rdma_engine_t *eng = engine_acquire(args[0], &g);
    if (!eng) {
        Py_XDECREF(kown);
        return NULL;
    }
    int32_t rc = valkey_rdma_batch_add_get(eng, kptr, klen);
    Py_XDECREF(kown);
    if (rc != VALKEY_RDMA_FFM_OK) {
        PyErr_Format(RdmaError, "batch_add_get failed: %s", valkey_rdma_engine_last_error(eng));
        engine_release(g);
        return NULL;
    }
    engine_release(g);
    Py_RETURN_NONE;
}

static PyObject *py_batch_add_set(PyObject *self, PyObject *const *args, Py_ssize_t nargs) {
    (void)self;
    if (nargs != 3) {
        PyErr_SetString(PyExc_TypeError, "batch_add_set(eng, key, val)");
        return NULL;
    }
    const void *kptr = NULL, *vptr = NULL;
    uint32_t klen = 0, vlen = 0;
    PyObject *kown = NULL, *vown = NULL;
    if (extract_arg_bytes(args[1], &kptr, &klen, &kown) != 0) return NULL;
    if (extract_arg_bytes(args[2], &vptr, &vlen, &vown) != 0) {
        Py_XDECREF(kown);
        return NULL;
    }

    py_engine_guard_t *g = NULL;
    valkey_rdma_engine_t *eng = engine_acquire(args[0], &g);
    if (!eng) {
        Py_XDECREF(kown);
        Py_XDECREF(vown);
        return NULL;
    }
    int32_t rc = valkey_rdma_batch_add_set(eng, kptr, klen, vptr, vlen);
    Py_XDECREF(kown);
    Py_XDECREF(vown);
    if (rc != VALKEY_RDMA_FFM_OK) {
        PyErr_Format(RdmaError, "batch_add_set failed: %s", valkey_rdma_engine_last_error(eng));
        engine_release(g);
        return NULL;
    }
    engine_release(g);
    Py_RETURN_NONE;
}

static PyObject *py_batch_add(PyObject *self, PyObject *const *args, Py_ssize_t nargs) {
    (void)self;
    if (nargs != 2) {
        PyErr_SetString(PyExc_TypeError, "batch_add(eng, args_seq)");
        return NULL;
    }
    const void *s_ptrs[32];
    uint32_t s_lens[32];
    PyObject *s_owners[32];
    const void **ptrs = NULL;
    uint32_t *lens = NULL;
    PyObject **owners = NULL;
    int32_t argc = 0;

    if (unpack_argv_seq(args[1], &argc, s_ptrs, s_lens, s_owners, &ptrs, &lens, &owners) != 0) {
        return NULL;
    }

    py_engine_guard_t *g = NULL;
    valkey_rdma_engine_t *eng = engine_acquire(args[0], &g);
    if (!eng) {
        release_argv_seq(argc, s_ptrs, ptrs, lens, owners);
        return NULL;
    }
    int32_t rc = valkey_rdma_batch_add(eng, argc, ptrs, lens);
    release_argv_seq(argc, s_ptrs, ptrs, lens, owners);
    if (rc != VALKEY_RDMA_FFM_OK) {
        PyErr_Format(RdmaError, "batch_add failed: %s", valkey_rdma_engine_last_error(eng));
        engine_release(g);
        return NULL;
    }
    engine_release(g);
    Py_RETURN_NONE;
}

static PyObject *py_batch_exec(PyObject *self, PyObject *const *args, Py_ssize_t nargs) {
    (void)self;
    if (nargs != 3) {
        PyErr_SetString(PyExc_TypeError, "batch_exec(eng, expected_count, decode_str)");
        return NULL;
    }
    int32_t expected = (int32_t)PyLong_AsLong(args[1]);
    int decode_str = PyObject_IsTrue(args[2]);
    if (PyErr_Occurred()) return NULL;
    if (expected <= 0) {
        return PyList_New(0);
    }

    py_engine_guard_t *g = NULL;
    valkey_rdma_engine_t *eng = engine_acquire(args[0], &g);
    if (!eng) return NULL;

    valkey_rdma_reply_t stack_buf[64];
    valkey_rdma_reply_t *buf = stack_buf;
    if (expected > 64) {
        buf = (valkey_rdma_reply_t *)calloc((size_t)expected, sizeof(*buf));
        if (!buf) {
            engine_release(g);
            return PyErr_NoMemory();
        }
    } else {
        memset(stack_buf, 0, (size_t)expected * sizeof(*buf));
    }

    int32_t count;
    Py_BEGIN_ALLOW_THREADS
    count = valkey_rdma_batch_exec(eng, buf, expected);
    Py_END_ALLOW_THREADS

    if (count < 0) {
        if (buf != stack_buf) free(buf);
        PyErr_Format(RdmaError, "batch_exec failed: %s", valkey_rdma_engine_last_error(eng));
        engine_release(g);
        return NULL;
    }
    /* LC-4: never read past `buf[0..expected)` and treat any count mismatch as an error. */
    if (count != expected) {
        if (buf != stack_buf) free(buf);
        PyErr_Format(RdmaError, "batch_exec reply count mismatch: expected %d, got %d", (int)expected, (int)count);
        engine_release(g);
        return NULL;
    }

    PyObject *list = PyList_New((Py_ssize_t)count);
    if (!list) {
        if (buf != stack_buf) free(buf);
        engine_release(g);
        return NULL;
    }
    for (int32_t i = 0; i < count; i++) {
        PyObject *item = decode_reply_to_py(&buf[i], decode_str);
        if (!item) {
            Py_DECREF(list);
            if (buf != stack_buf) free(buf);
            engine_release(g);
            return NULL;
        }
        PyList_SET_ITEM(list, i, item);
    }
    if (buf != stack_buf) free(buf);
    engine_release(g);
    return list;
}

static PyObject *py_batch_ping_exec(PyObject *self, PyObject *const *args, Py_ssize_t nargs) {
    (void)self;
    if (nargs != 2) {
        PyErr_SetString(PyExc_TypeError, "batch_ping_exec(eng, count)");
        return NULL;
    }
    long raw_count = PyLong_AsLong(args[1]);
    if (raw_count == -1 && PyErr_Occurred()) return NULL;
    if (raw_count < 0 || raw_count > INT32_MAX) {
        PyErr_Format(PyExc_OverflowError, "ping_burst count %ld out of 32-bit range", raw_count);
        return NULL;
    }
    int32_t count = (int32_t)raw_count;

    py_engine_guard_t *g = NULL;
    valkey_rdma_engine_t *eng = engine_acquire(args[0], &g);
    if (!eng) return NULL;

    int32_t rc;
    Py_BEGIN_ALLOW_THREADS
    rc = valkey_rdma_batch_ping_exec(eng, count);
    Py_END_ALLOW_THREADS

    if (rc < 0) {
        PyErr_Format(RdmaError, "ping_burst failed: %s", valkey_rdma_engine_last_error(eng));
        engine_release(g);
        return NULL;
    }
    engine_release(g);
    return PyLong_FromLong(rc);
}

/*-------------------------------------------------------------------------
 * Cluster Client
 *-------------------------------------------------------------------------
 */

static PyObject *py_key_slot(PyObject *self, PyObject *key_obj) {
    (void)self;
    const void *kptr = NULL;
    uint32_t klen = 0;
    PyObject *kown = NULL;
    if (extract_arg_bytes(key_obj, &kptr, &klen, &kown) != 0) return NULL;
    uint16_t slot = valkey_rdma_key_slot(kptr, klen);
    Py_XDECREF(kown);
    return PyLong_FromUnsignedLong((unsigned long)slot);
}

static PyObject *py_cluster_connect(PyObject *self, PyObject *const *args, Py_ssize_t nargs) {
    (void)self;
    if (nargs != 7) {
        PyErr_SetString(PyExc_TypeError, "cluster_connect expects 7 arguments");
        return NULL;
    }
    const char *host = extract_cstr_no_nul(args[0], "host");
    if (!host) return NULL;
    int32_t port = (int32_t)PyLong_AsLong(args[1]);
    uint32_t rx_buf_size = (uint32_t)PyLong_AsUnsignedLong(args[2]);
    int32_t connect_timeout_ms = (int32_t)PyLong_AsLong(args[3]);
    int32_t io_timeout_ms = (int32_t)PyLong_AsLong(args[4]);
    int32_t busy_poll = PyObject_IsTrue(args[5]);
    int32_t spin_us = (int32_t)PyLong_AsLong(args[6]);
    if (PyErr_Occurred()) return NULL;

    char err_buf[256];
    err_buf[0] = '\0';
    valkey_rdma_cluster_t *cl = NULL;
    Py_BEGIN_ALLOW_THREADS
    cl = valkey_rdma_cluster_connect(host, port, rx_buf_size, connect_timeout_ms,
                                     io_timeout_ms, busy_poll, spin_us,
                                     err_buf, (uint32_t)sizeof(err_buf));
    Py_END_ALLOW_THREADS

    if (!cl) {
        PyErr_Format(RdmaError, "Cluster connect(%s:%d) failed: %s", host, port, err_buf);
        return NULL;
    }
    return wrap_cluster_capsule(cl);
}

static PyObject *py_cluster_interrupt(PyObject *self, PyObject *cap) {
    (void)self;
    if (PyCapsule_IsValid(cap, CLUSTER_CAPSULE_NAME)) {
        py_cluster_guard_t *g = (py_cluster_guard_t *)PyCapsule_GetPointer(cap, CLUSTER_CAPSULE_NAME);
        if (g != NULL) {
            pthread_mutex_lock(&g->mu);
            if (!g->destroyed && g->cl != NULL) {
                valkey_rdma_cluster_interrupt(g->cl);
            }
            pthread_mutex_unlock(&g->mu);
        }
    }
    Py_RETURN_NONE;
}

static PyObject *py_cluster_close(PyObject *self, PyObject *cap) {
    (void)self;
    if (PyCapsule_IsValid(cap, CLUSTER_CAPSULE_NAME)) {
        py_cluster_guard_t *g = (py_cluster_guard_t *)PyCapsule_GetPointer(cap, CLUSTER_CAPSULE_NAME);
        if (g != NULL) {
            valkey_rdma_cluster_t *to_close = NULL;
            pthread_mutex_lock(&g->mu);
            g->closing = 1;
            if (g->active_calls == 0 && !g->destroyed && g->cl != NULL) {
                to_close = g->cl;
                g->cl = NULL;
                g->destroyed = 1;
            } else if (g->active_calls > 0 && !g->destroyed && g->cl != NULL) {
                valkey_rdma_cluster_interrupt(g->cl);
            }
            pthread_mutex_unlock(&g->mu);
            if (to_close != NULL) {
                Py_BEGIN_ALLOW_THREADS
                valkey_rdma_cluster_close(to_close);
                Py_END_ALLOW_THREADS
            }
        }
    }
    Py_RETURN_NONE;
}

static PyObject *py_cluster_node_count(PyObject *self, PyObject *cap) {
    (void)self;
    py_cluster_guard_t *g = NULL;
    valkey_rdma_cluster_t *cl = cluster_acquire(cap, &g);
    if (!cl) return NULL;
    int32_t n = valkey_rdma_cluster_node_count(cl);
    cluster_release(g);
    return PyLong_FromLong(n);
}

static PyObject *py_cluster_refresh_slots(PyObject *self, PyObject *cap) {
    (void)self;
    py_cluster_guard_t *g = NULL;
    valkey_rdma_cluster_t *cl = cluster_acquire(cap, &g);
    if (!cl) return NULL;
    int32_t rc;
    Py_BEGIN_ALLOW_THREADS
    rc = valkey_rdma_cluster_refresh_slots(cl);
    Py_END_ALLOW_THREADS
    if (rc != VALKEY_RDMA_FFM_OK) {
        PyErr_Format(RdmaError, "Cluster refresh failed: %s", valkey_rdma_cluster_last_error(cl));
        cluster_release(g);
        return NULL;
    }
    cluster_release(g);
    Py_RETURN_NONE;
}

static PyObject *py_cluster_set_retry_policy(PyObject *self, PyObject *const *args, Py_ssize_t nargs) {
    (void)self;
    if (nargs != 2) {
        PyErr_SetString(PyExc_TypeError, "cluster_set_retry_policy(cl, policy)");
        return NULL;
    }
    long policy_long = PyLong_AsLong(args[1]);
    if (PyErr_Occurred()) return NULL;
    py_cluster_guard_t *g = NULL;
    valkey_rdma_cluster_t *cl = cluster_acquire(args[0], &g);
    if (!cl) return NULL;
    int32_t rc = (policy_long < VK_RETRY_NONE || policy_long > VK_RETRY_ALWAYS)
                     ? VALKEY_RDMA_FFM_ERR
                     : valkey_rdma_cluster_set_retry_policy(cl, (int32_t)policy_long);
    cluster_release(g);
    if (rc != VALKEY_RDMA_FFM_OK) {
        PyErr_SetString(PyExc_ValueError, "Invalid cluster retry policy");
        return NULL;
    }
    Py_RETURN_NONE;
}

static PyObject *py_cluster_get(PyObject *self, PyObject *const *args, Py_ssize_t nargs) {
    (void)self;
    if (nargs != 3) {
        PyErr_SetString(PyExc_TypeError, "cluster_get(cl, key, decode_str)");
        return NULL;
    }
    const void *kptr = NULL;
    uint32_t klen = 0;
    PyObject *kown = NULL;
    if (extract_arg_bytes(args[1], &kptr, &klen, &kown) != 0) return NULL;
    int decode_str = PyObject_IsTrue(args[2]);

    py_cluster_guard_t *g = NULL;
    valkey_rdma_cluster_t *cl = cluster_acquire(args[0], &g);
    if (!cl) {
        Py_XDECREF(kown);
        return NULL;
    }

    const void *out_ptr = NULL;
    uint32_t out_len = 0;
    int32_t rc;
    Py_BEGIN_ALLOW_THREADS
    rc = valkey_rdma_cluster_get(cl, kptr, klen, &out_ptr, &out_len);
    Py_END_ALLOW_THREADS
    Py_XDECREF(kown);

    if (rc < 0) {
        PyErr_Format(RdmaError, "Cluster GET failed: %s", valkey_rdma_cluster_last_error(cl));
        cluster_release(g);
        return NULL;
    }
    if (rc == 0) {
        cluster_release(g);
        Py_RETURN_NONE;
    }
    PyObject *res;
    if (decode_str) {
        res = PyUnicode_DecodeUTF8(out_ptr ? (const char *)out_ptr : "", (Py_ssize_t)out_len, "replace");
    } else {
        res = PyBytes_FromStringAndSize(out_ptr ? (const char *)out_ptr : "", (Py_ssize_t)out_len);
    }
    valkey_rdma_buffer_free((void *)out_ptr);
    cluster_release(g);
    return res;
}

static PyObject *py_cluster_set(PyObject *self, PyObject *const *args, Py_ssize_t nargs) {
    (void)self;
    if (nargs != 5) {
        PyErr_SetString(PyExc_TypeError, "cluster_set(cl, key, val, px_ms, flags)");
        return NULL;
    }
    const void *kptr = NULL, *vptr = NULL;
    uint32_t klen = 0, vlen = 0;
    PyObject *kown = NULL, *vown = NULL;
    if (extract_arg_bytes(args[1], &kptr, &klen, &kown) != 0) return NULL;
    if (extract_arg_bytes(args[2], &vptr, &vlen, &vown) != 0) {
        Py_XDECREF(kown);
        return NULL;
    }
    int64_t px_ms = (int64_t)PyLong_AsLongLong(args[3]);
    int32_t flags = (int32_t)PyLong_AsLong(args[4]);
    if (PyErr_Occurred()) {
        Py_XDECREF(kown);
        Py_XDECREF(vown);
        return NULL;
    }
    if (px_ms < 0) {
        Py_XDECREF(kown);
        Py_XDECREF(vown);
        PyErr_Format(PyExc_ValueError, "expiry millis must be >= 0, got %lld", (long long)px_ms);
        return NULL;
    }

    py_cluster_guard_t *g = NULL;
    valkey_rdma_cluster_t *cl = cluster_acquire(args[0], &g);
    if (!cl) {
        Py_XDECREF(kown);
        Py_XDECREF(vown);
        return NULL;
    }

    int32_t rc;
    Py_BEGIN_ALLOW_THREADS
    rc = valkey_rdma_cluster_set(cl, kptr, klen, vptr, vlen, px_ms, flags);
    Py_END_ALLOW_THREADS
    Py_XDECREF(kown);
    Py_XDECREF(vown);

    if (rc < 0) {
        PyErr_Format(RdmaError, "Cluster SET failed: %s", valkey_rdma_cluster_last_error(cl));
        cluster_release(g);
        return NULL;
    }
    cluster_release(g);
    return PyBool_FromLong(rc == 1);
}

static PyObject *py_cluster_del(PyObject *self, PyObject *const *args, Py_ssize_t nargs) {
    (void)self;
    if (nargs != 2) {
        PyErr_SetString(PyExc_TypeError, "cluster_del(cl, key)");
        return NULL;
    }
    const void *kptr = NULL;
    uint32_t klen = 0;
    PyObject *kown = NULL;
    if (extract_arg_bytes(args[1], &kptr, &klen, &kown) != 0) return NULL;

    py_cluster_guard_t *g = NULL;
    valkey_rdma_cluster_t *cl = cluster_acquire(args[0], &g);
    if (!cl) {
        Py_XDECREF(kown);
        return NULL;
    }

    int32_t rc;
    Py_BEGIN_ALLOW_THREADS
    rc = valkey_rdma_cluster_del(cl, kptr, klen);
    Py_END_ALLOW_THREADS
    Py_XDECREF(kown);

    if (rc < 0) {
        PyErr_Format(RdmaError, "Cluster DEL failed: %s", valkey_rdma_cluster_last_error(cl));
        cluster_release(g);
        return NULL;
    }
    cluster_release(g);
    return PyLong_FromLong(rc);
}

static PyObject *py_cluster_incrby(PyObject *self, PyObject *const *args, Py_ssize_t nargs) {
    (void)self;
    if (nargs != 3) {
        PyErr_SetString(PyExc_TypeError, "cluster_incrby(cl, key, delta)");
        return NULL;
    }
    const void *kptr = NULL;
    uint32_t klen = 0;
    PyObject *kown = NULL;
    if (extract_arg_bytes(args[1], &kptr, &klen, &kown) != 0) return NULL;
    int64_t delta = (int64_t)PyLong_AsLongLong(args[2]);
    if (PyErr_Occurred()) {
        Py_XDECREF(kown);
        return NULL;
    }

    py_cluster_guard_t *g = NULL;
    valkey_rdma_cluster_t *cl = cluster_acquire(args[0], &g);
    if (!cl) {
        Py_XDECREF(kown);
        return NULL;
    }

    int64_t out_val = 0;
    int32_t rc;
    Py_BEGIN_ALLOW_THREADS
    rc = valkey_rdma_cluster_incrby(cl, kptr, klen, delta, &out_val);
    Py_END_ALLOW_THREADS
    Py_XDECREF(kown);

    if (rc != VALKEY_RDMA_FFM_OK) {
        PyErr_Format(RdmaError, "Cluster INCRBY failed: %s", valkey_rdma_cluster_last_error(cl));
        cluster_release(g);
        return NULL;
    }
    cluster_release(g);
    return PyLong_FromLongLong((long long)out_val);
}

static PyObject *py_cluster_exec(PyObject *self, PyObject *const *args, Py_ssize_t nargs) {
    (void)self;
    if (nargs != 4) {
        PyErr_SetString(PyExc_TypeError, "cluster_exec(cl, routing_key, args_seq, decode_str)");
        return NULL;
    }
    const void *rkptr = NULL;
    uint32_t rklen = 0;
    PyObject *rkown = NULL;
    if (extract_arg_bytes(args[1], &rkptr, &rklen, &rkown) != 0) return NULL;
    int decode_str = PyObject_IsTrue(args[3]);

    const void *s_ptrs[32];
    uint32_t s_lens[32];
    PyObject *s_owners[32];
    const void **ptrs = NULL;
    uint32_t *lens = NULL;
    PyObject **owners = NULL;
    int32_t argc = 0;
    if (unpack_argv_seq(args[2], &argc, s_ptrs, s_lens, s_owners, &ptrs, &lens, &owners) != 0) {
        Py_XDECREF(rkown);
        return NULL;
    }

    py_cluster_guard_t *g = NULL;
    valkey_rdma_cluster_t *cl = cluster_acquire(args[0], &g);
    if (!cl) {
        release_argv_seq(argc, s_ptrs, ptrs, lens, owners);
        Py_XDECREF(rkown);
        return NULL;
    }

    valkey_rdma_reply_t reply;
    memset(&reply, 0, sizeof(reply));
    int32_t rc;
    Py_BEGIN_ALLOW_THREADS
    rc = valkey_rdma_cluster_exec(cl, rkptr, rklen, argc, ptrs, lens, &reply);
    Py_END_ALLOW_THREADS
    release_argv_seq(argc, s_ptrs, ptrs, lens, owners);
    Py_XDECREF(rkown);

    if (rc != VALKEY_RDMA_FFM_OK) {
        if (reply.type == VK_REPLY_ERROR && reply.ptr && reply.str_len > 0) {
            PyErr_Format(RdmaError, "Cluster exec failed: %s", (const char *)reply.ptr);
        } else {
            PyErr_Format(RdmaError, "Cluster exec failed: %s", valkey_rdma_cluster_last_error(cl));
        }
        valkey_rdma_reply_free(&reply);
        cluster_release(g);
        return NULL;
    }
    PyObject *res = decode_reply_to_py(&reply, decode_str);
    valkey_rdma_reply_free(&reply);
    cluster_release(g);
    return res;
}

/*-------------------------------------------------------------------------
 * Pub/Sub & Sentinel
 *-------------------------------------------------------------------------
 */

static PyObject *py_pubsub_subscribe(PyObject *self, PyObject *const *args, Py_ssize_t nargs) {
    (void)self;
    if (nargs != 2) return NULL;
    const void *cptr = NULL;
    uint32_t clen = 0;
    PyObject *cown = NULL;
    if (extract_arg_bytes(args[1], &cptr, &clen, &cown) != 0) return NULL;
    py_engine_guard_t *g = NULL;
    valkey_rdma_engine_t *eng = engine_acquire(args[0], &g);
    if (!eng) { Py_XDECREF(cown); return NULL; }
    int32_t rc;
    Py_BEGIN_ALLOW_THREADS
    rc = valkey_rdma_pubsub_subscribe(eng, cptr, clen);
    Py_END_ALLOW_THREADS
    Py_XDECREF(cown);
    if (rc != VALKEY_RDMA_FFM_OK) {
        PyErr_Format(RdmaError, "SUBSCRIBE failed: %s", valkey_rdma_engine_last_error(eng));
        engine_release(g);
        return NULL;
    }
    engine_release(g);
    Py_RETURN_NONE;
}

static PyObject *py_pubsub_psubscribe(PyObject *self, PyObject *const *args, Py_ssize_t nargs) {
    (void)self;
    if (nargs != 2) return NULL;
    const void *pptr = NULL;
    uint32_t plen = 0;
    PyObject *pown = NULL;
    if (extract_arg_bytes(args[1], &pptr, &plen, &pown) != 0) return NULL;
    py_engine_guard_t *g = NULL;
    valkey_rdma_engine_t *eng = engine_acquire(args[0], &g);
    if (!eng) { Py_XDECREF(pown); return NULL; }
    int32_t rc;
    Py_BEGIN_ALLOW_THREADS
    rc = valkey_rdma_pubsub_psubscribe(eng, pptr, plen);
    Py_END_ALLOW_THREADS
    Py_XDECREF(pown);
    if (rc != VALKEY_RDMA_FFM_OK) {
        PyErr_Format(RdmaError, "PSUBSCRIBE failed: %s", valkey_rdma_engine_last_error(eng));
        engine_release(g);
        return NULL;
    }
    engine_release(g);
    Py_RETURN_NONE;
}

static PyObject *py_pubsub_unsubscribe(PyObject *self, PyObject *const *args, Py_ssize_t nargs) {
    (void)self;
    if (nargs != 2) return NULL;
    const void *cptr = NULL;
    uint32_t clen = 0;
    PyObject *cown = NULL;
    if (extract_arg_bytes(args[1], &cptr, &clen, &cown) != 0) return NULL;
    py_engine_guard_t *g = NULL;
    valkey_rdma_engine_t *eng = engine_acquire(args[0], &g);
    if (!eng) { Py_XDECREF(cown); return NULL; }
    int32_t rc;
    Py_BEGIN_ALLOW_THREADS
    rc = valkey_rdma_pubsub_unsubscribe(eng, cptr, clen);
    Py_END_ALLOW_THREADS
    Py_XDECREF(cown);
    if (rc != VALKEY_RDMA_FFM_OK) {
        PyErr_Format(RdmaError, "UNSUBSCRIBE failed: %s", valkey_rdma_engine_last_error(eng));
        engine_release(g);
        return NULL;
    }
    engine_release(g);
    Py_RETURN_NONE;
}

static PyObject *py_pubsub_publish(PyObject *self, PyObject *const *args, Py_ssize_t nargs) {
    (void)self;
    if (nargs != 3) return NULL;
    const void *cptr = NULL, *mptr = NULL;
    uint32_t clen = 0, mlen = 0;
    PyObject *cown = NULL, *mown = NULL;
    if (extract_arg_bytes(args[1], &cptr, &clen, &cown) != 0) return NULL;
    if (extract_arg_bytes(args[2], &mptr, &mlen, &mown) != 0) {
        Py_XDECREF(cown);
        return NULL;
    }
    py_engine_guard_t *g = NULL;
    valkey_rdma_engine_t *eng = engine_acquire(args[0], &g);
    if (!eng) {
        Py_XDECREF(cown);
        Py_XDECREF(mown);
        return NULL;
    }
    int64_t receivers = 0;
    int32_t rc;
    Py_BEGIN_ALLOW_THREADS
    rc = valkey_rdma_pubsub_publish(eng, cptr, clen, mptr, mlen, &receivers);
    Py_END_ALLOW_THREADS
    Py_XDECREF(cown);
    Py_XDECREF(mown);
    if (rc != VALKEY_RDMA_FFM_OK) {
        PyErr_Format(RdmaError, "PUBLISH failed: %s", valkey_rdma_engine_last_error(eng));
        engine_release(g);
        return NULL;
    }
    engine_release(g);
    return PyLong_FromLongLong((long long)receivers);
}

static PyObject *py_pubsub_poll(PyObject *self, PyObject *const *args, Py_ssize_t nargs) {
    (void)self;
    if (nargs != 3) {
        PyErr_SetString(PyExc_TypeError, "pubsub_poll(eng, timeout_ms, decode_str)");
        return NULL;
    }
    int32_t timeout_ms = (int32_t)PyLong_AsLong(args[1]);
    int decode_str = PyObject_IsTrue(args[2]);
    if (PyErr_Occurred()) return NULL;

    py_engine_guard_t *g = NULL;
    valkey_rdma_engine_t *eng = engine_acquire(args[0], &g);
    if (!eng) return NULL;

    valkey_rdma_pubsub_msg_t msg;
    memset(&msg, 0, sizeof(msg));
    int32_t rc;
    Py_BEGIN_ALLOW_THREADS
    rc = valkey_rdma_pubsub_poll(eng, timeout_ms, &msg);
    Py_END_ALLOW_THREADS

    if (rc < 0) {
        PyErr_Format(RdmaError, "Pub/Sub poll failed: %s", valkey_rdma_engine_last_error(eng));
        engine_release(g);
        return NULL;
    }
    if (rc == 0) {
        engine_release(g);
        Py_RETURN_NONE;
    }

    PyObject *ch = PyUnicode_DecodeUTF8(msg.channel_ptr ? (const char *)msg.channel_ptr : "",
                                        (Py_ssize_t)msg.channel_len, "replace");
    PyObject *pat = (msg.pattern_ptr && msg.pattern_len > 0)
                        ? PyUnicode_DecodeUTF8((const char *)msg.pattern_ptr, (Py_ssize_t)msg.pattern_len, "replace")
                        : Py_NewRef(Py_None);
    PyObject *payload = decode_str
                            ? PyUnicode_DecodeUTF8(msg.payload_ptr ? (const char *)msg.payload_ptr : "",
                                                   (Py_ssize_t)msg.payload_len, "replace")
                            : PyBytes_FromStringAndSize(msg.payload_ptr ? (const char *)msg.payload_ptr : "",
                                                        (Py_ssize_t)msg.payload_len);
    engine_release(g);
    if (!ch || !pat || !payload) {
        Py_XDECREF(ch);
        Py_XDECREF(pat);
        Py_XDECREF(payload);
        return NULL;
    }
    PyObject *tup = Py_BuildValue("(iOOOL)", msg.kind, ch, pat, payload, (long long)msg.sub_count);
    Py_DECREF(ch);
    Py_DECREF(pat);
    Py_DECREF(payload);
    return tup;
}

static PyObject *py_sentinel_get_master(PyObject *self, PyObject *const *args, Py_ssize_t nargs) {
    (void)self;
    if (nargs != 4) {
        PyErr_SetString(PyExc_TypeError, "sentinel_get_master(host, port, master_name, timeout_ms)");
        return NULL;
    }
    const char *host = extract_cstr_no_nul(args[0], "host");
    if (!host) return NULL;
    int32_t port = (int32_t)PyLong_AsLong(args[1]);
    const char *master_name = extract_cstr_no_nul(args[2], "master_name");
    if (!master_name) return NULL;
    int32_t timeout_ms = (int32_t)PyLong_AsLong(args[3]);
    if (PyErr_Occurred()) return NULL;

    char out_host[128];
    int32_t out_port = 0;
    char err_buf[256];
    out_host[0] = '\0';
    err_buf[0] = '\0';

    int32_t rc;
    Py_BEGIN_ALLOW_THREADS
    rc = valkey_rdma_sentinel_get_master(host, port, master_name, timeout_ms,
                                         out_host, (uint32_t)sizeof(out_host),
                                         &out_port, err_buf, (uint32_t)sizeof(err_buf));
    Py_END_ALLOW_THREADS

    if (rc != VALKEY_RDMA_FFM_OK) {
        PyErr_Format(RdmaError, "Sentinel lookup failed: %s", err_buf);
        return NULL;
    }
    return Py_BuildValue("(si)", out_host, (int)out_port);
}

static PyObject *py_sentinel_get_master_ex(PyObject *self, PyObject *const *args, Py_ssize_t nargs) {
    (void)self;
    if (nargs != 7) {
        PyErr_SetString(PyExc_TypeError,
                        "sentinel_get_master_ex(host, port, master_name, timeout_ms, transport, username, password)");
        return NULL;
    }
    const char *host = extract_cstr_no_nul(args[0], "host");
    if (!host) return NULL;
    int32_t port = (int32_t)PyLong_AsLong(args[1]);
    const char *master_name = extract_cstr_no_nul(args[2], "master_name");
    if (!master_name) return NULL;
    int32_t timeout_ms = (int32_t)PyLong_AsLong(args[3]);
    int32_t transport = (int32_t)PyLong_AsLong(args[4]);
    const char *username = (args[5] == Py_None) ? NULL : extract_cstr_no_nul(args[5], "username");
    if (args[5] != Py_None && !username) return NULL;
    const char *password = (args[6] == Py_None) ? NULL : extract_cstr_no_nul(args[6], "password");
    if (args[6] != Py_None && !password) return NULL;
    if (PyErr_Occurred()) return NULL;

    char out_host[128];
    int32_t out_port = 0;
    char err_buf[256];
    out_host[0] = '\0';
    err_buf[0] = '\0';

    int32_t rc;
    Py_BEGIN_ALLOW_THREADS
    rc = valkey_rdma_sentinel_get_master_ex(host, port, master_name, timeout_ms,
                                            transport, username, password,
                                            out_host, (uint32_t)sizeof(out_host),
                                            &out_port, err_buf, (uint32_t)sizeof(err_buf));
    Py_END_ALLOW_THREADS

    if (rc != VALKEY_RDMA_FFM_OK) {
        PyErr_Format(RdmaError, "Sentinel lookup failed: %s", err_buf);
        return NULL;
    }
    return Py_BuildValue("(si)", out_host, (int)out_port);
}

static PyObject *py_cluster_connect_ex(PyObject *self, PyObject *const *args, Py_ssize_t nargs) {
    (void)self;
    if (nargs != 10) {
        PyErr_SetString(PyExc_TypeError, "cluster_connect_ex expects 10 arguments");
        return NULL;
    }
    const char *seeds = extract_cstr_no_nul(args[0], "seeds");
    if (!seeds) return NULL;
    uint32_t rx_buf_size = (uint32_t)PyLong_AsUnsignedLong(args[1]);
    int32_t connect_timeout_ms = (int32_t)PyLong_AsLong(args[2]);
    int32_t io_timeout_ms = (int32_t)PyLong_AsLong(args[3]);
    int32_t busy_poll = PyObject_IsTrue(args[4]);
    int32_t spin_us = (int32_t)PyLong_AsLong(args[5]);
    int32_t transport = (int32_t)PyLong_AsLong(args[6]);
    int32_t rdma_port_offset = (int32_t)PyLong_AsLong(args[7]);
    const char *username = (args[8] == Py_None) ? NULL : extract_cstr_no_nul(args[8], "username");
    if (args[8] != Py_None && !username) return NULL;
    const char *password = (args[9] == Py_None) ? NULL : extract_cstr_no_nul(args[9], "password");
    if (args[9] != Py_None && !password) return NULL;
    if (PyErr_Occurred()) return NULL;

    char err_buf[256] = {0};
    valkey_rdma_cluster_t *cl = NULL;
    Py_BEGIN_ALLOW_THREADS
    cl = valkey_rdma_cluster_connect_ex(seeds, rx_buf_size, connect_timeout_ms, io_timeout_ms,
                                        busy_poll, spin_us, transport, rdma_port_offset,
                                        username, password, err_buf, (uint32_t)sizeof(err_buf));
    Py_END_ALLOW_THREADS
    if (!cl) {
        PyErr_Format(RdmaError, "Cluster connect(%s) failed: %s", seeds, err_buf);
        return NULL;
    }
    return wrap_cluster_capsule(cl);
}

static PyObject *py_pubsub_ssubscribe(PyObject *self, PyObject *const *args, Py_ssize_t nargs) {
    (void)self;
    if (nargs != 2) { PyErr_SetString(PyExc_TypeError, "pubsub_ssubscribe(eng, channel)"); return NULL; }
    const void *cp = NULL; uint32_t cl = 0; PyObject *co = NULL;
    if (extract_arg_bytes(args[1], &cp, &cl, &co) != 0) return NULL;
    py_engine_guard_t *g = NULL;
    valkey_rdma_engine_t *eng = engine_acquire(args[0], &g);
    if (!eng) { Py_XDECREF(co); return NULL; }
    int32_t rc;
    Py_BEGIN_ALLOW_THREADS
    rc = valkey_rdma_pubsub_ssubscribe(eng, cp, cl);
    Py_END_ALLOW_THREADS
    Py_XDECREF(co);
    if (rc != VALKEY_RDMA_FFM_OK) { PyErr_Format(RdmaError, "SSUBSCRIBE failed: %s", valkey_rdma_engine_last_error(eng)); engine_release(g); return NULL; }
    engine_release(g);
    Py_RETURN_NONE;
}

static PyObject *py_pubsub_sunsubscribe(PyObject *self, PyObject *const *args, Py_ssize_t nargs) {
    (void)self;
    if (nargs != 2) { PyErr_SetString(PyExc_TypeError, "pubsub_sunsubscribe(eng, channel)"); return NULL; }
    const void *cp = NULL; uint32_t cl = 0; PyObject *co = NULL;
    if (extract_arg_bytes(args[1], &cp, &cl, &co) != 0) return NULL;
    py_engine_guard_t *g = NULL;
    valkey_rdma_engine_t *eng = engine_acquire(args[0], &g);
    if (!eng) { Py_XDECREF(co); return NULL; }
    int32_t rc;
    Py_BEGIN_ALLOW_THREADS
    rc = valkey_rdma_pubsub_sunsubscribe(eng, cp, cl);
    Py_END_ALLOW_THREADS
    Py_XDECREF(co);
    if (rc != VALKEY_RDMA_FFM_OK) { PyErr_Format(RdmaError, "SUNSUBSCRIBE failed: %s", valkey_rdma_engine_last_error(eng)); engine_release(g); return NULL; }
    engine_release(g);
    Py_RETURN_NONE;
}

static PyObject *py_pubsub_spublish(PyObject *self, PyObject *const *args, Py_ssize_t nargs) {
    (void)self;
    if (nargs != 3) { PyErr_SetString(PyExc_TypeError, "pubsub_spublish(eng, channel, payload)"); return NULL; }
    const void *cp = NULL, *pp = NULL; uint32_t cl = 0, pl = 0; PyObject *co = NULL, *po = NULL;
    if (extract_arg_bytes(args[1], &cp, &cl, &co) != 0) return NULL;
    if (extract_arg_bytes(args[2], &pp, &pl, &po) != 0) { Py_XDECREF(co); return NULL; }
    py_engine_guard_t *g = NULL;
    valkey_rdma_engine_t *eng = engine_acquire(args[0], &g);
    if (!eng) { Py_XDECREF(co); Py_XDECREF(po); return NULL; }
    int64_t receivers = 0; int32_t rc;
    Py_BEGIN_ALLOW_THREADS
    rc = valkey_rdma_pubsub_spublish(eng, cp, cl, pp, pl, &receivers);
    Py_END_ALLOW_THREADS
    Py_XDECREF(co); Py_XDECREF(po);
    if (rc != VALKEY_RDMA_FFM_OK) { PyErr_Format(RdmaError, "SPUBLISH failed: %s", valkey_rdma_engine_last_error(eng)); engine_release(g); return NULL; }
    engine_release(g);
    return PyLong_FromLongLong((long long)receivers);
}

/*-------------------------------------------------------------------------
 * Module Registration
 *-------------------------------------------------------------------------
 */

/* Standard CPython idiom silencing GCC -Wcast-function-type on METH_FASTCALL */
#define FASTCALL_CAST(fn) ((PyCFunction)(void (*)(void))(fn))

static PyMethodDef ValkeyRdmaMethods[] = {
    {"is_available", py_is_available, METH_NOARGS, "Probe whether RDMA runtime libraries are available."},
    {"engine_connect", FASTCALL_CAST(py_engine_connect), METH_FASTCALL, "Connect a native valkey_rdma_engine_t."},
    {"engine_connect_ex", FASTCALL_CAST(py_engine_connect_ex), METH_FASTCALL, "Connect RDMA/TCP/AUTO valkey_rdma_engine_t."},
    {"engine_set_session", FASTCALL_CAST(py_engine_set_session), METH_FASTCALL, "Configure auth/db/resp/retry replay state."},
    {"engine_reconnect", py_engine_reconnect, METH_O, "Reconnect with backoff+jitter and replay session state."},
    {"engine_transport", py_engine_transport, METH_O, "Return active transport (0=RDMA, 1=TCP)."},
    {"engine_in_transaction", py_engine_in_transaction, METH_O, "Check whether inside MULTI transaction."},
    {"engine_has_watch", py_engine_has_watch, METH_O, "Check whether WATCH is active."},
    {"engine_clear_tx_state", py_engine_clear_tx_state, METH_O, "Clear broken MULTI/WATCH state."},
    {"engine_is_subscribed", py_engine_is_subscribed, METH_O, "Check whether connection has active subscriptions."},
    {"engine_session_changed", py_engine_session_changed, METH_O, "Check whether session state changed from pool baseline."},
    {"engine_clear_session_changed", py_engine_clear_session_changed, METH_O, "Mark current session state as clean baseline."},
    {"engine_get_metrics", py_engine_get_metrics, METH_O, "Read transport and command observability metrics dict."},
    {"engine_close", py_engine_close, METH_O, "Close a native valkey_rdma_engine_t."},
    {"engine_interrupt", py_engine_interrupt, METH_O, "Interrupt an in-flight blocking call on valkey_rdma_engine_t."},
    {"engine_is_connected", py_engine_is_connected, METH_O, "Check whether the native RDMA engine is connected."},
    {"cmd_ping", py_cmd_ping, METH_O, "Execute single-call RDMA PING."},
    {"cmd_get", FASTCALL_CAST(py_cmd_get), METH_FASTCALL, "Execute single-call RDMA GET."},
    {"cmd_set", FASTCALL_CAST(py_cmd_set), METH_FASTCALL, "Execute single-call RDMA SET."},
    {"cmd_del", FASTCALL_CAST(py_cmd_del), METH_FASTCALL, "Execute single-call RDMA DEL."},
    {"cmd_incrby", FASTCALL_CAST(py_cmd_incrby), METH_FASTCALL, "Execute single-call RDMA INCRBY."},
    {"cmd_hget", FASTCALL_CAST(py_cmd_hget), METH_FASTCALL, "Execute single-call RDMA HGET."},
    {"cmd_hset", FASTCALL_CAST(py_cmd_hset), METH_FASTCALL, "Execute single-call RDMA HSET."},
    {"cmd_exec", FASTCALL_CAST(py_cmd_exec), METH_FASTCALL, "Execute any Valkey command over RDMA."},
    {"batch_reset", py_batch_reset, METH_O, "Reset the C-side pipelined batch buffer."},
    {"batch_add_ping", py_batch_add_ping, METH_O, "Queue PING into the C batch."},
    {"batch_add_get", FASTCALL_CAST(py_batch_add_get), METH_FASTCALL, "Queue GET into the C batch."},
    {"batch_add_set", FASTCALL_CAST(py_batch_add_set), METH_FASTCALL, "Queue SET into the C batch."},
    {"batch_add", FASTCALL_CAST(py_batch_add), METH_FASTCALL, "Queue arbitrary command into the C batch."},
    {"batch_exec", FASTCALL_CAST(py_batch_exec), METH_FASTCALL, "Flush C batch in one RDMA doorbell and decode replies."},
    {"batch_ping_exec", FASTCALL_CAST(py_batch_ping_exec), METH_FASTCALL, "Execute count pipelined PINGs in one C call."},
    {"key_slot", py_key_slot, METH_O, "Compute Valkey Cluster CRC16 slot (0..16383) with hash-tag support."},
    {"cluster_connect", FASTCALL_CAST(py_cluster_connect), METH_FASTCALL, "Connect a C Valkey Cluster RDMA client."},
    {"cluster_connect_ex", FASTCALL_CAST(py_cluster_connect_ex), METH_FASTCALL, "Connect multi-seed RDMA/TCP/AUTO Valkey Cluster client."},
    {"cluster_close", py_cluster_close, METH_O, "Close a C Valkey Cluster RDMA client."},
    {"cluster_interrupt", py_cluster_interrupt, METH_O, "Interrupt active node calls on a C Valkey Cluster client."},
    {"cluster_node_count", py_cluster_node_count, METH_O, "Return active cluster master node count."},
    {"cluster_refresh_slots", py_cluster_refresh_slots, METH_O, "Refresh CLUSTER SLOTS topology."},
    {"cluster_set_retry_policy", FASTCALL_CAST(py_cluster_set_retry_policy), METH_FASTCALL, "Set cluster retry safety policy."},
    {"cluster_get", FASTCALL_CAST(py_cluster_get), METH_FASTCALL, "Execute cluster-routed GET with MOVED/ASK."},
    {"cluster_set", FASTCALL_CAST(py_cluster_set), METH_FASTCALL, "Execute cluster-routed SET with MOVED/ASK."},
    {"cluster_del", FASTCALL_CAST(py_cluster_del), METH_FASTCALL, "Execute cluster-routed DEL with MOVED/ASK."},
    {"cluster_incrby", FASTCALL_CAST(py_cluster_incrby), METH_FASTCALL, "Execute cluster-routed INCRBY with MOVED/ASK."},
    {"cluster_exec", FASTCALL_CAST(py_cluster_exec), METH_FASTCALL, "Execute arbitrary cluster-routed command."},
    {"pubsub_subscribe", FASTCALL_CAST(py_pubsub_subscribe), METH_FASTCALL, "SUBSCRIBE to a channel."},
    {"pubsub_psubscribe", FASTCALL_CAST(py_pubsub_psubscribe), METH_FASTCALL, "PSUBSCRIBE to a glob pattern."},
    {"pubsub_unsubscribe", FASTCALL_CAST(py_pubsub_unsubscribe), METH_FASTCALL, "UNSUBSCRIBE from a channel."},
    {"pubsub_ssubscribe", FASTCALL_CAST(py_pubsub_ssubscribe), METH_FASTCALL, "SSUBSCRIBE to a shard channel."},
    {"pubsub_sunsubscribe", FASTCALL_CAST(py_pubsub_sunsubscribe), METH_FASTCALL, "SUNSUBSCRIBE from a shard channel."},
    {"pubsub_publish", FASTCALL_CAST(py_pubsub_publish), METH_FASTCALL, "PUBLISH a message to a channel."},
    {"pubsub_spublish", FASTCALL_CAST(py_pubsub_spublish), METH_FASTCALL, "SPUBLISH a message to a shard channel."},
    {"pubsub_poll", FASTCALL_CAST(py_pubsub_poll), METH_FASTCALL, "Poll next Pub/Sub message with timeout."},
    {"sentinel_get_master", FASTCALL_CAST(py_sentinel_get_master), METH_FASTCALL, "Resolve master from Valkey Sentinel."},
    {"sentinel_get_master_ex", FASTCALL_CAST(py_sentinel_get_master_ex), METH_FASTCALL, "Resolve master from Valkey Sentinel with transport and auth."},
    {NULL, NULL, 0, NULL},
};

static struct PyModuleDef valkey_rdma_module = {
    PyModuleDef_HEAD_INIT,
    "_zettuce_ext",
    "Native CPython METH_FASTCALL extension for Valkey-over-RDMA (libvalkey_rdma_ffm.so).",
    -1,
    ValkeyRdmaMethods,
    NULL,
    NULL,
    NULL,
    NULL,
};

PyMODINIT_FUNC PyInit__zettuce_ext(void) {
    PyObject *m = PyModule_Create(&valkey_rdma_module);
    if (!m) return NULL;

    RdmaError = PyErr_NewException("zettuce.RdmaError", PyExc_RuntimeError, NULL);
    if (!RdmaError) {
        Py_DECREF(m);
        return NULL;
    }
    Py_INCREF(RdmaError);
    if (PyModule_AddObject(m, "RdmaError", RdmaError) < 0) {
        Py_DECREF(RdmaError);
        Py_DECREF(m);
        return NULL;
    }

    ValkeyCommandError = PyErr_NewException("zettuce.ValkeyCommandError", RdmaError, NULL);
    if (!ValkeyCommandError) {
        Py_DECREF(m);
        return NULL;
    }
    Py_INCREF(ValkeyCommandError);
    if (PyModule_AddObject(m, "ValkeyCommandError", ValkeyCommandError) < 0) {
        Py_DECREF(ValkeyCommandError);
        Py_DECREF(m);
        return NULL;
    }

    PyModule_AddIntConstant(m, "SET_FLAG_NONE", VK_SET_FLAG_NONE);
    PyModule_AddIntConstant(m, "SET_FLAG_NX", VK_SET_FLAG_NX);
    PyModule_AddIntConstant(m, "SET_FLAG_XX", VK_SET_FLAG_XX);
    PyModule_AddIntConstant(m, "PUBSUB_NONE", VK_PUBSUB_NONE);
    PyModule_AddIntConstant(m, "PUBSUB_MESSAGE", VK_PUBSUB_MESSAGE);
    PyModule_AddIntConstant(m, "PUBSUB_PMESSAGE", VK_PUBSUB_PMESSAGE);
    PyModule_AddIntConstant(m, "PUBSUB_SUBSCRIBE", VK_PUBSUB_SUBSCRIBE);
    PyModule_AddIntConstant(m, "PUBSUB_UNSUBSCRIBE", VK_PUBSUB_UNSUBSCRIBE);
    PyModule_AddIntConstant(m, "PUBSUB_PSUBSCRIBE", VK_PUBSUB_PSUBSCRIBE);
    PyModule_AddIntConstant(m, "PUBSUB_PUNSUBSCRIBE", VK_PUBSUB_PUNSUBSCRIBE);
    PyModule_AddIntConstant(m, "PUBSUB_SMESSAGE", VK_PUBSUB_SMESSAGE);
    PyModule_AddIntConstant(m, "PUBSUB_SSUBSCRIBE", VK_PUBSUB_SSUBSCRIBE);
    PyModule_AddIntConstant(m, "PUBSUB_SUNSUBSCRIBE", VK_PUBSUB_SUNSUBSCRIBE);
    PyModule_AddIntConstant(m, "TRANSPORT_RDMA", VALKEY_TRANSPORT_RDMA);
    PyModule_AddIntConstant(m, "TRANSPORT_TCP", VALKEY_TRANSPORT_TCP);
    PyModule_AddIntConstant(m, "TRANSPORT_AUTO", VALKEY_TRANSPORT_AUTO);
    PyModule_AddIntConstant(m, "TRANSPORT_UNIX", VALKEY_TRANSPORT_UNIX);
    PyModule_AddIntConstant(m, "RETRY_NONE", VK_RETRY_NONE);
    PyModule_AddIntConstant(m, "RETRY_SAFE_ONLY", VK_RETRY_SAFE_ONLY);
    PyModule_AddIntConstant(m, "RETRY_ALWAYS", VK_RETRY_ALWAYS);
    PyModule_AddIntConstant(m, "DEFAULT_RX_LEN", VALKEY_RDMA_DEFAULT_RX_LEN);
    return m;
}
