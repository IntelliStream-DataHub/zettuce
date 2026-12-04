/*-------------------------------------------------------------------------
 *
 * _zettuce_ext.c
 *      High-performance CPython C-extension statically linked with zettuce-c.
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
static const char *WATCHER_CAPSULE_NAME = "zettuce.sentinel_watcher";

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
    PyObject *cred_cb;
    int in_use;
    int closing;
    int destroyed;
    int refs;
} py_engine_guard_t;

typedef struct py_cluster_guard {
    pthread_mutex_t mu;
    valkey_rdma_cluster_t *cl;
    PyObject *cred_cb;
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
        Py_XDECREF(g->cred_cb);
        g->cred_cb = NULL;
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
        /* Release GIL around cluster_close because it may join the background refresh thread
         * which could invoke a Python credentials_provider via PyGILState_Ensure(). */
        Py_BEGIN_ALLOW_THREADS
        valkey_rdma_cluster_close(to_close);
        Py_END_ALLOW_THREADS
    }
    if (free_guard) {
        Py_XDECREF(g->cred_cb);
        g->cred_cb = NULL;
        pthread_mutex_destroy(&g->mu);
        free(g);
    }
}

static PyObject *wrap_engine_capsule_cred(valkey_rdma_engine_t *eng, PyObject *cred_cb) {
    py_engine_guard_t *g = (py_engine_guard_t *)calloc(1, sizeof(*g));
    if (!g) {
        valkey_rdma_engine_close(eng);
        Py_XDECREF(cred_cb);
        return PyErr_NoMemory();
    }
    pthread_mutex_init(&g->mu, NULL);
    g->eng = eng;
    g->cred_cb = cred_cb;
    g->refs = 1;
    PyObject *cap = PyCapsule_New(g, ENGINE_CAPSULE_NAME, engine_capsule_destructor);
    if (!cap) {
        valkey_rdma_engine_close(eng);
        Py_XDECREF(cred_cb);
        pthread_mutex_destroy(&g->mu);
        free(g);
        return NULL;
    }
    return cap;
}

static PyObject *wrap_engine_capsule(valkey_rdma_engine_t *eng) {
    return wrap_engine_capsule_cred(eng, NULL);
}

static PyObject *wrap_cluster_capsule_cred(valkey_rdma_cluster_t *cl, PyObject *cred_cb) {
    py_cluster_guard_t *g = (py_cluster_guard_t *)calloc(1, sizeof(*g));
    if (!g) {
        valkey_rdma_cluster_close(cl);
        Py_XDECREF(cred_cb);
        return PyErr_NoMemory();
    }
    pthread_mutex_init(&g->mu, NULL);
    g->cl = cl;
    g->cred_cb = cred_cb;
    g->refs = 1;
    PyObject *cap = PyCapsule_New(g, CLUSTER_CAPSULE_NAME, cluster_capsule_destructor);
    if (!cap) {
        valkey_rdma_cluster_close(cl);
        Py_XDECREF(cred_cb);
        pthread_mutex_destroy(&g->mu);
        free(g);
        return NULL;
    }
    return cap;
}

static PyObject *wrap_cluster_capsule(valkey_rdma_cluster_t *cl) {
    return wrap_cluster_capsule_cred(cl, NULL);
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
        PyObject *old_cb = NULL;
        pthread_mutex_lock(&g->mu);
        old_cb = g->cred_cb;
        g->cred_cb = NULL;
        pthread_mutex_unlock(&g->mu);
        Py_XDECREF(old_cb);
    }
    if (free_guard) {
        Py_XDECREF(g->cred_cb);
        g->cred_cb = NULL;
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
        PyObject *old_cb = NULL;
        pthread_mutex_lock(&g->mu);
        old_cb = g->cred_cb;
        g->cred_cb = NULL;
        pthread_mutex_unlock(&g->mu);
        Py_XDECREF(old_cb);
    }
    if (free_guard) {
        Py_XDECREF(g->cred_cb);
        g->cred_cb = NULL;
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
 * py_arg_pin_t
 *      Holds either a pinned PEP 3118 Py_buffer (for bytes, bytearray,
 *      memoryview, etc. — preventing concurrent resize UAF while GIL is
 *      released) or a temporary owned UTF-8 str (for int/float), CB-5.
 */
typedef struct py_arg_pin {
    Py_buffer view;
    int has_view;
    PyObject *owner;
} py_arg_pin_t;

static inline void py_arg_pin_init(py_arg_pin_t *pin) {
    pin->has_view = 0;
    pin->owner = NULL;
}

static inline void py_arg_pin_release(py_arg_pin_t *pin) {
    if (pin->has_view) {
        PyBuffer_Release(&pin->view);
        pin->has_view = 0;
    }
    Py_XDECREF(pin->owner);
    pin->owner = NULL;
}

static void set_rc_err_msg(int32_t rc, const char *op, const char *msg) {
    const char *safe = msg ? msg : "";
    PyObject *umsg = PyUnicode_DecodeUTF8(safe, (Py_ssize_t)strlen(safe), "replace");
    if (!umsg) {
        return;
    }
    if (rc == VALKEY_RDMA_FFM_SERVER_ERR) {
        PyErr_SetObject(ValkeyCommandError, umsg);
    } else {
        PyObject *full = PyUnicode_FromFormat("%s failed: %U", op, umsg);
        if (full) {
            PyErr_SetObject(RdmaError, full);
            Py_DECREF(full);
        }
    }
    Py_DECREF(umsg);
}

static void set_engine_rc_err(int32_t rc, const char *op, valkey_rdma_engine_t *eng) {
    set_rc_err_msg(rc, op, valkey_rdma_engine_last_error(eng));
}

static void set_cluster_rc_err(int32_t rc, const char *op, valkey_rdma_cluster_t *cl) {
    set_rc_err_msg(rc, op, valkey_rdma_cluster_last_error(cl));
}

/*
 * extract_arg_bytes
 *      Extract a read-only byte view from Python str, any PEP 3118 buffer
 *      (bytes, bytearray, memoryview, etc., pinned via PyObject_GetBuffer so
 *      concurrent resize cannot UAF while GIL is released), or int/float.
 *      Unsupported types (including None and bool) raise TypeError (CB-5).
 */
static int extract_arg_bytes(PyObject *obj, const void **out_ptr, uint32_t *out_len, py_arg_pin_t *pin) {
    py_arg_pin_init(pin);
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
    if ((PyLong_Check(obj) && !PyBool_Check(obj)) || PyFloat_Check(obj)) {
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
        pin->owner = s_obj;
        return 0;
    }
    if (PyObject_CheckBuffer(obj)) {
        if (PyObject_GetBuffer(obj, &pin->view, PyBUF_SIMPLE) != 0) {
            return -1;
        }
        if (check_arg_u32_len(pin->view.len) != 0) {
            PyBuffer_Release(&pin->view);
            return -1;
        }
        pin->has_view = 1;
        *out_ptr = pin->view.buf;
        *out_len = (uint32_t)pin->view.len;
        return 0;
    }
    PyErr_Format(PyExc_TypeError, "unsupported Valkey argument type: %s", Py_TYPE(obj)->tp_name);
    return -1;
}

/*
 * decode_reply_to_py_ex
 *      Convert a C valkey_rdma_reply_t into a native Python object.
 *      When raise_on_error is 0 (used for pipelined batch entries and nested
 *      EXEC array/map elements, CB-4), VK_REPLY_ERROR is returned as a
 *      ValkeyCommandError instance rather than raised.
 *      Must be called while holding the GIL before the next engine command.
 */
static PyObject *decode_reply_to_py_ex(const valkey_rdma_reply_t *r, int decode_str, int raise_on_error) {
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
        if (!msg) {
            return NULL;
        }
        if (raise_on_error) {
            PyErr_SetObject(ValkeyCommandError, msg);
            Py_DECREF(msg);
            return NULL;
        }
        PyObject *exc_obj = PyObject_CallOneArg(ValkeyCommandError, msg);
        Py_DECREF(msg);
        return exc_obj;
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
            PyObject *item = decode_reply_to_py_ex(&elems[i], decode_str, 0);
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
            PyObject *k = decode_reply_to_py_ex(&elems[i * 2], decode_str, 0);
            PyObject *v = k ? decode_reply_to_py_ex(&elems[i * 2 + 1], decode_str, 0) : NULL;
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

static PyObject *decode_reply_to_py(const valkey_rdma_reply_t *r, int decode_str) {
    return decode_reply_to_py_ex(r, decode_str, 1);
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

static int py_copy_str_or_bytes(PyObject *obj, char *buf, uint32_t cap, uint32_t *out_len) {
    if (!obj || obj == Py_None) {
        *out_len = 0;
        return 0;
    }
    const char *src = NULL;
    Py_ssize_t slen = 0;
    if (PyUnicode_Check(obj)) {
        src = PyUnicode_AsUTF8AndSize(obj, &slen);
        if (!src) return -1;
    } else if (PyBytes_Check(obj)) {
        if (PyBytes_AsStringAndSize(obj, (char **)&src, &slen) < 0) return -1;
    } else {
        return -1;
    }
    if (slen < 0 || (uint64_t)slen >= (uint64_t)cap) {
        return -1;
    }
    if (slen > 0) {
        memcpy(buf, src, (size_t)slen);
    }
    buf[slen] = '\0';
    *out_len = (uint32_t)slen;
    return 0;
}

static int32_t py_cred_trampoline(void *ctx,
                                  char *user_buf,
                                  uint32_t user_cap,
                                  uint32_t *user_len,
                                  char *pass_buf,
                                  uint32_t pass_cap,
                                  uint32_t *pass_len) {
    if (!ctx || !user_len || !pass_len) return -1;
    PyGILState_STATE gstate = PyGILState_Ensure();
    int32_t rc = -1;
    PyObject *res = PyObject_CallNoArgs((PyObject *)ctx);
    if (!res) {
        PyErr_Clear();
        PyGILState_Release(gstate);
        return -1;
    }
    if (PyTuple_Check(res) && PyTuple_GET_SIZE(res) == 2) {
        PyObject *u = PyTuple_GET_ITEM(res, 0);
        PyObject *p = PyTuple_GET_ITEM(res, 1);
        if (py_copy_str_or_bytes(u, user_buf, user_cap, user_len) == 0 &&
            py_copy_str_or_bytes(p, pass_buf, pass_cap, pass_len) == 0) {
            rc = 0;
        }
    } else if (PyUnicode_Check(res) || PyBytes_Check(res)) {
        *user_len = 0;
        if (py_copy_str_or_bytes(res, pass_buf, pass_cap, pass_len) == 0) {
            rc = 0;
        }
    } else {
        PyObject *u = PyObject_GetAttrString(res, "username");
        PyObject *p = PyObject_GetAttrString(res, "password");
        if (u && p) {
            if (py_copy_str_or_bytes(u, user_buf, user_cap, user_len) == 0 &&
                py_copy_str_or_bytes(p, pass_buf, pass_cap, pass_len) == 0) {
                rc = 0;
            }
        }
        Py_XDECREF(u);
        Py_XDECREF(p);
    }
    if (PyErr_Occurred()) {
        PyErr_Clear();
        rc = -1;
    }
    Py_DECREF(res);
    PyGILState_Release(gstate);
    return rc;
}

static int parse_tls_tuple(PyObject *obj, valkey_rdma_tls_config_t *out, int *out_enabled) {
    memset(out, 0, sizeof(*out));
    *out_enabled = 0;
    if (!obj || obj == Py_None) {
        return 0;
    }
    if (!PyTuple_Check(obj) || PyTuple_GET_SIZE(obj) != 8) {
        PyErr_SetString(PyExc_TypeError, "tls config must be None or an 8-tuple");
        return -1;
    }
    int enabled = PyObject_IsTrue(PyTuple_GET_ITEM(obj, 0));
    if (enabled < 0) return -1;
    if (!enabled) {
        return 0;
    }
    out->enabled = 1;
    out->verify_mode = (int32_t)PyLong_AsLong(PyTuple_GET_ITEM(obj, 1));
    out->min_version = (int32_t)PyLong_AsLong(PyTuple_GET_ITEM(obj, 2));
    PyObject *ca_file = PyTuple_GET_ITEM(obj, 3);
    PyObject *ca_dir = PyTuple_GET_ITEM(obj, 4);
    PyObject *cli_cert = PyTuple_GET_ITEM(obj, 5);
    PyObject *cli_key = PyTuple_GET_ITEM(obj, 6);
    PyObject *sni = PyTuple_GET_ITEM(obj, 7);
    if (ca_file != Py_None) {
        out->ca_cert_file = extract_cstr_no_nul(ca_file, "ca_cert_file");
        if (!out->ca_cert_file) return -1;
    }
    if (ca_dir != Py_None) {
        out->ca_cert_dir = extract_cstr_no_nul(ca_dir, "ca_cert_dir");
        if (!out->ca_cert_dir) return -1;
    }
    if (cli_cert != Py_None) {
        out->client_cert_file = extract_cstr_no_nul(cli_cert, "client_cert_file");
        if (!out->client_cert_file) return -1;
    }
    if (cli_key != Py_None) {
        out->client_key_file = extract_cstr_no_nul(cli_key, "client_key_file");
        if (!out->client_key_file) return -1;
    }
    if (sni != Py_None) {
        out->sni_host = extract_cstr_no_nul(sni, "sni_host");
        if (!out->sni_host) return -1;
    }
    if (PyErr_Occurred()) return -1;
    *out_enabled = 1;
    return 0;
}

static PyObject *py_tls_is_available(PyObject *self, PyObject *Py_UNUSED(ignored)) {
    (void)self;
    if (valkey_rdma_tls_is_available() != 0) {
        Py_RETURN_TRUE;
    }
    Py_RETURN_FALSE;
}

static PyObject *py_engine_connect_tls(PyObject *self, PyObject *const *args, Py_ssize_t nargs) {
    (void)self;
    if (nargs != 12) {
        PyErr_SetString(PyExc_TypeError, "engine_connect_tls expects 12 arguments");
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
    valkey_rdma_tls_config_t tls_cfg;
    int tls_enabled = 0;
    if (parse_tls_tuple(args[10], &tls_cfg, &tls_enabled) != 0) return NULL;
    PyObject *cred_cb = (args[11] == Py_None) ? NULL : args[11];
    if (cred_cb && !PyCallable_Check(cred_cb)) {
        PyErr_SetString(PyExc_TypeError, "credentials_provider must be callable or None");
        return NULL;
    }
    if (PyErr_Occurred()) return NULL;

    char err_buf[256] = {0};
    valkey_rdma_engine_t *eng = NULL;
    Py_BEGIN_ALLOW_THREADS
    eng = valkey_rdma_engine_connect_tls(host, port, src_addr, rx_buf_size,
                                         connect_timeout_ms, io_timeout_ms,
                                         busy_poll, spin_us, transport, tcp_fallback_port,
                                         tls_enabled ? &tls_cfg : NULL,
                                         err_buf, (uint32_t)sizeof(err_buf));
    Py_END_ALLOW_THREADS

    if (!eng) {
        PyErr_Format(RdmaError, "Zettuce connect(%s:%d) failed: %s", host, port, err_buf);
        return NULL;
    }
    if (cred_cb) {
        Py_INCREF(cred_cb);
        (void)valkey_rdma_engine_set_cred_cb(eng, py_cred_trampoline, cred_cb);
    }
    return wrap_engine_capsule_cred(eng, cred_cb);
}

static PyObject *py_engine_is_tls(PyObject *self, PyObject *cap) {
    (void)self;
    py_engine_guard_t *g = NULL;
    valkey_rdma_engine_t *eng = engine_acquire(cap, &g);
    if (!eng) return NULL;
    int32_t v = valkey_rdma_engine_is_tls(eng);
    engine_release(g);
    return PyBool_FromLong(v != 0);
}

static PyObject *py_engine_replay_session(PyObject *self, PyObject *cap) {
    (void)self;
    py_engine_guard_t *g = NULL;
    valkey_rdma_engine_t *eng = engine_acquire(cap, &g);
    if (!eng) return NULL;
    int32_t rc;
    Py_BEGIN_ALLOW_THREADS
    rc = valkey_rdma_engine_replay_session(eng);
    Py_END_ALLOW_THREADS
    if (rc != VALKEY_RDMA_FFM_OK) {
        PyErr_Format(RdmaError, "Session replay failed: %s", valkey_rdma_engine_last_error(eng));
        engine_release(g);
        return NULL;
    }
    engine_release(g);
    Py_RETURN_NONE;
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
                PyObject *old_cb = NULL;
                pthread_mutex_lock(&g->mu);
                old_cb = g->cred_cb;
                g->cred_cb = NULL;
                pthread_mutex_unlock(&g->mu);
                Py_XDECREF(old_cb);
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
        set_engine_rc_err(rc, "PING", eng);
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
    py_arg_pin_t kpin;
    if (extract_arg_bytes(args[1], &kptr, &klen, &kpin) != 0) return NULL;
    int decode_str = PyObject_IsTrue(args[2]);

    py_engine_guard_t *g = NULL;
    valkey_rdma_engine_t *eng = engine_acquire(args[0], &g);
    if (!eng) {
        py_arg_pin_release(&kpin);
        return NULL;
    }

    const void *out_ptr = NULL;
    uint32_t out_len = 0;
    int32_t rc;

    Py_BEGIN_ALLOW_THREADS
    rc = valkey_rdma_cmd_get(eng, kptr, klen, &out_ptr, &out_len);
    Py_END_ALLOW_THREADS
    py_arg_pin_release(&kpin);

    if (rc < 0) {
        set_engine_rc_err(rc, "GET", eng);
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
    py_arg_pin_t kpin, vpin;
    if (extract_arg_bytes(args[1], &kptr, &klen, &kpin) != 0) return NULL;
    if (extract_arg_bytes(args[2], &vptr, &vlen, &vpin) != 0) {
        py_arg_pin_release(&kpin);
        return NULL;
    }
    int64_t px_ms = (int64_t)PyLong_AsLongLong(args[3]);
    int32_t flags = (int32_t)PyLong_AsLong(args[4]);
    if (PyErr_Occurred()) {
        py_arg_pin_release(&kpin);
        py_arg_pin_release(&vpin);
        return NULL;
    }
    if (px_ms < 0) {
        py_arg_pin_release(&kpin);
        py_arg_pin_release(&vpin);
        PyErr_Format(PyExc_ValueError, "expiry millis must be >= 0, got %lld", (long long)px_ms);
        return NULL;
    }

    py_engine_guard_t *g = NULL;
    valkey_rdma_engine_t *eng = engine_acquire(args[0], &g);
    if (!eng) {
        py_arg_pin_release(&kpin);
        py_arg_pin_release(&vpin);
        return NULL;
    }

    int32_t rc;
    Py_BEGIN_ALLOW_THREADS
    rc = valkey_rdma_cmd_set(eng, kptr, klen, vptr, vlen, px_ms, flags);
    Py_END_ALLOW_THREADS
    py_arg_pin_release(&kpin);
    py_arg_pin_release(&vpin);

    if (rc < 0) {
        set_engine_rc_err(rc, "SET", eng);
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
    py_arg_pin_t kpin;
    if (extract_arg_bytes(args[1], &kptr, &klen, &kpin) != 0) return NULL;

    py_engine_guard_t *g = NULL;
    valkey_rdma_engine_t *eng = engine_acquire(args[0], &g);
    if (!eng) {
        py_arg_pin_release(&kpin);
        return NULL;
    }

    int32_t rc;
    Py_BEGIN_ALLOW_THREADS
    rc = valkey_rdma_cmd_del(eng, kptr, klen);
    Py_END_ALLOW_THREADS
    py_arg_pin_release(&kpin);

    if (rc < 0) {
        set_engine_rc_err(rc, "DEL", eng);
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
    py_arg_pin_t kpin;
    if (extract_arg_bytes(args[1], &kptr, &klen, &kpin) != 0) return NULL;
    int64_t delta = (int64_t)PyLong_AsLongLong(args[2]);
    if (PyErr_Occurred()) {
        py_arg_pin_release(&kpin);
        return NULL;
    }

    py_engine_guard_t *g = NULL;
    valkey_rdma_engine_t *eng = engine_acquire(args[0], &g);
    if (!eng) {
        py_arg_pin_release(&kpin);
        return NULL;
    }

    int64_t out_val = 0;
    int32_t rc;
    Py_BEGIN_ALLOW_THREADS
    rc = valkey_rdma_cmd_incrby(eng, kptr, klen, delta, &out_val);
    Py_END_ALLOW_THREADS
    py_arg_pin_release(&kpin);

    if (rc != VALKEY_RDMA_FFM_OK) {
        set_engine_rc_err(rc, "INCRBY", eng);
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
    py_arg_pin_t kpin, fpin;
    if (extract_arg_bytes(args[1], &kptr, &klen, &kpin) != 0) return NULL;
    if (extract_arg_bytes(args[2], &fptr, &flen, &fpin) != 0) {
        py_arg_pin_release(&kpin);
        return NULL;
    }
    int decode_str = PyObject_IsTrue(args[3]);

    py_engine_guard_t *g = NULL;
    valkey_rdma_engine_t *eng = engine_acquire(args[0], &g);
    if (!eng) {
        py_arg_pin_release(&kpin);
        py_arg_pin_release(&fpin);
        return NULL;
    }

    const void *out_ptr = NULL;
    uint32_t out_len = 0;
    int32_t rc;
    Py_BEGIN_ALLOW_THREADS
    rc = valkey_rdma_cmd_hget(eng, kptr, klen, fptr, flen, &out_ptr, &out_len);
    Py_END_ALLOW_THREADS
    py_arg_pin_release(&kpin);
    py_arg_pin_release(&fpin);

    if (rc < 0) {
        set_engine_rc_err(rc, "HGET", eng);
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
    py_arg_pin_t kpin, fpin, vpin;
    if (extract_arg_bytes(args[1], &kptr, &klen, &kpin) != 0) return NULL;
    if (extract_arg_bytes(args[2], &fptr, &flen, &fpin) != 0) {
        py_arg_pin_release(&kpin);
        return NULL;
    }
    if (extract_arg_bytes(args[3], &vptr, &vlen, &vpin) != 0) {
        py_arg_pin_release(&kpin);
        py_arg_pin_release(&fpin);
        return NULL;
    }

    py_engine_guard_t *g = NULL;
    valkey_rdma_engine_t *eng = engine_acquire(args[0], &g);
    if (!eng) {
        py_arg_pin_release(&kpin);
        py_arg_pin_release(&fpin);
        py_arg_pin_release(&vpin);
        return NULL;
    }

    int32_t rc;
    Py_BEGIN_ALLOW_THREADS
    rc = valkey_rdma_cmd_hset(eng, kptr, klen, fptr, flen, vptr, vlen);
    Py_END_ALLOW_THREADS
    py_arg_pin_release(&kpin);
    py_arg_pin_release(&fpin);
    py_arg_pin_release(&vpin);

    if (rc < 0) {
        set_engine_rc_err(rc, "HSET", eng);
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
                           py_arg_pin_t *stack_pins,
                           const void ***out_ptrs,
                           uint32_t **out_lens,
                           py_arg_pin_t **out_pins) {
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
    py_arg_pin_t *pins = stack_pins;
    if (n > 32) {
        ptrs = (const void **)malloc((size_t)n * sizeof(*ptrs));
        lens = (uint32_t *)malloc((size_t)n * sizeof(*lens));
        pins = (py_arg_pin_t *)calloc((size_t)n, sizeof(*pins));
        if (!ptrs || !lens || !pins) {
            free(ptrs);
            free(lens);
            free(pins);
            Py_DECREF(fast);
            PyErr_NoMemory();
            return -1;
        }
    } else {
        memset(pins, 0, (size_t)n * sizeof(*pins));
    }

    PyObject **items = PySequence_Fast_ITEMS(fast);
    for (Py_ssize_t i = 0; i < n; i++) {
        if (extract_arg_bytes(items[i], &ptrs[i], &lens[i], &pins[i]) != 0) {
            for (Py_ssize_t j = 0; j < i; j++) py_arg_pin_release(&pins[j]);
            if (n > 32) {
                free(ptrs);
                free(lens);
                free(pins);
            }
            Py_DECREF(fast);
            return -1;
        }
    }
    Py_DECREF(fast);
    *out_argc = (int32_t)n;
    *out_ptrs = ptrs;
    *out_lens = lens;
    *out_pins = pins;
    return 0;
}

static void release_argv_seq(int32_t argc,
                             const void **stack_ptrs,
                             const void **ptrs,
                             uint32_t *lens,
                             py_arg_pin_t *pins) {
    for (int32_t i = 0; i < argc; i++) {
        py_arg_pin_release(&pins[i]);
    }
    if (ptrs != stack_ptrs) {
        free(ptrs);
        free(lens);
        free(pins);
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
    py_arg_pin_t s_pins[32];
    const void **ptrs = NULL;
    uint32_t *lens = NULL;
    py_arg_pin_t *pins = NULL;
    int32_t argc = 0;

    if (unpack_argv_seq(args[1], &argc, s_ptrs, s_lens, s_pins, &ptrs, &lens, &pins) != 0) {
        return NULL;
    }

    py_engine_guard_t *g = NULL;
    valkey_rdma_engine_t *eng = engine_acquire(args[0], &g);
    if (!eng) {
        release_argv_seq(argc, s_ptrs, ptrs, lens, pins);
        return NULL;
    }

    valkey_rdma_reply_t reply;
    memset(&reply, 0, sizeof(reply));
    int32_t rc;
    Py_BEGIN_ALLOW_THREADS
    rc = valkey_rdma_cmd_exec(eng, argc, ptrs, lens, &reply);
    Py_END_ALLOW_THREADS
    release_argv_seq(argc, s_ptrs, ptrs, lens, pins);

    if (rc != VALKEY_RDMA_FFM_OK) {
        set_engine_rc_err(rc, "Command", eng);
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
    int32_t rc;
    Py_BEGIN_ALLOW_THREADS
    rc = valkey_rdma_batch_add_ping(eng);
    Py_END_ALLOW_THREADS
    if (rc != VALKEY_RDMA_FFM_OK) {
        set_engine_rc_err(rc, "batch_add_ping", eng);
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
    py_arg_pin_t kpin;
    if (extract_arg_bytes(args[1], &kptr, &klen, &kpin) != 0) return NULL;

    py_engine_guard_t *g = NULL;
    valkey_rdma_engine_t *eng = engine_acquire(args[0], &g);
    if (!eng) {
        py_arg_pin_release(&kpin);
        return NULL;
    }
    int32_t rc;
    Py_BEGIN_ALLOW_THREADS
    rc = valkey_rdma_batch_add_get(eng, kptr, klen);
    Py_END_ALLOW_THREADS
    py_arg_pin_release(&kpin);
    if (rc != VALKEY_RDMA_FFM_OK) {
        set_engine_rc_err(rc, "batch_add_get", eng);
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
    py_arg_pin_t kpin, vpin;
    if (extract_arg_bytes(args[1], &kptr, &klen, &kpin) != 0) return NULL;
    if (extract_arg_bytes(args[2], &vptr, &vlen, &vpin) != 0) {
        py_arg_pin_release(&kpin);
        return NULL;
    }

    py_engine_guard_t *g = NULL;
    valkey_rdma_engine_t *eng = engine_acquire(args[0], &g);
    if (!eng) {
        py_arg_pin_release(&kpin);
        py_arg_pin_release(&vpin);
        return NULL;
    }
    int32_t rc;
    Py_BEGIN_ALLOW_THREADS
    rc = valkey_rdma_batch_add_set(eng, kptr, klen, vptr, vlen);
    Py_END_ALLOW_THREADS
    py_arg_pin_release(&kpin);
    py_arg_pin_release(&vpin);
    if (rc != VALKEY_RDMA_FFM_OK) {
        set_engine_rc_err(rc, "batch_add_set", eng);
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
    py_arg_pin_t s_pins[32];
    const void **ptrs = NULL;
    uint32_t *lens = NULL;
    py_arg_pin_t *pins = NULL;
    int32_t argc = 0;

    if (unpack_argv_seq(args[1], &argc, s_ptrs, s_lens, s_pins, &ptrs, &lens, &pins) != 0) {
        return NULL;
    }

    py_engine_guard_t *g = NULL;
    valkey_rdma_engine_t *eng = engine_acquire(args[0], &g);
    if (!eng) {
        release_argv_seq(argc, s_ptrs, ptrs, lens, pins);
        return NULL;
    }
    int32_t rc;
    Py_BEGIN_ALLOW_THREADS
    rc = valkey_rdma_batch_add(eng, argc, ptrs, lens);
    Py_END_ALLOW_THREADS
    release_argv_seq(argc, s_ptrs, ptrs, lens, pins);
    if (rc != VALKEY_RDMA_FFM_OK) {
        set_engine_rc_err(rc, "batch_add", eng);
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
        /* CB-4: Return per-command server errors as ValkeyCommandError values so sibling results are preserved. */
        PyObject *item = decode_reply_to_py_ex(&buf[i], decode_str, 0);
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
    py_arg_pin_t kpin;
    if (extract_arg_bytes(key_obj, &kptr, &klen, &kpin) != 0) return NULL;
    uint16_t slot = valkey_rdma_key_slot(kptr, klen);
    py_arg_pin_release(&kpin);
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
                PyObject *old_cb = NULL;
                pthread_mutex_lock(&g->mu);
                old_cb = g->cred_cb;
                g->cred_cb = NULL;
                pthread_mutex_unlock(&g->mu);
                Py_XDECREF(old_cb);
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
    py_arg_pin_t kpin;
    if (extract_arg_bytes(args[1], &kptr, &klen, &kpin) != 0) return NULL;
    int decode_str = PyObject_IsTrue(args[2]);

    py_cluster_guard_t *g = NULL;
    valkey_rdma_cluster_t *cl = cluster_acquire(args[0], &g);
    if (!cl) {
        py_arg_pin_release(&kpin);
        return NULL;
    }

    const void *out_ptr = NULL;
    uint32_t out_len = 0;
    int32_t rc;
    Py_BEGIN_ALLOW_THREADS
    rc = valkey_rdma_cluster_get(cl, kptr, klen, &out_ptr, &out_len);
    Py_END_ALLOW_THREADS
    py_arg_pin_release(&kpin);

    if (rc < 0) {
        set_cluster_rc_err(rc, "Cluster GET", cl);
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
    py_arg_pin_t kpin, vpin;
    if (extract_arg_bytes(args[1], &kptr, &klen, &kpin) != 0) return NULL;
    if (extract_arg_bytes(args[2], &vptr, &vlen, &vpin) != 0) {
        py_arg_pin_release(&kpin);
        return NULL;
    }
    int64_t px_ms = (int64_t)PyLong_AsLongLong(args[3]);
    int32_t flags = (int32_t)PyLong_AsLong(args[4]);
    if (PyErr_Occurred()) {
        py_arg_pin_release(&kpin);
        py_arg_pin_release(&vpin);
        return NULL;
    }
    if (px_ms < 0) {
        py_arg_pin_release(&kpin);
        py_arg_pin_release(&vpin);
        PyErr_Format(PyExc_ValueError, "expiry millis must be >= 0, got %lld", (long long)px_ms);
        return NULL;
    }

    py_cluster_guard_t *g = NULL;
    valkey_rdma_cluster_t *cl = cluster_acquire(args[0], &g);
    if (!cl) {
        py_arg_pin_release(&kpin);
        py_arg_pin_release(&vpin);
        return NULL;
    }

    int32_t rc;
    Py_BEGIN_ALLOW_THREADS
    rc = valkey_rdma_cluster_set(cl, kptr, klen, vptr, vlen, px_ms, flags);
    Py_END_ALLOW_THREADS
    py_arg_pin_release(&kpin);
    py_arg_pin_release(&vpin);

    if (rc < 0) {
        set_cluster_rc_err(rc, "Cluster SET", cl);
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
    py_arg_pin_t kpin;
    if (extract_arg_bytes(args[1], &kptr, &klen, &kpin) != 0) return NULL;

    py_cluster_guard_t *g = NULL;
    valkey_rdma_cluster_t *cl = cluster_acquire(args[0], &g);
    if (!cl) {
        py_arg_pin_release(&kpin);
        return NULL;
    }

    int32_t rc;
    Py_BEGIN_ALLOW_THREADS
    rc = valkey_rdma_cluster_del(cl, kptr, klen);
    Py_END_ALLOW_THREADS
    py_arg_pin_release(&kpin);

    if (rc < 0) {
        set_cluster_rc_err(rc, "Cluster DEL", cl);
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
    py_arg_pin_t kpin;
    if (extract_arg_bytes(args[1], &kptr, &klen, &kpin) != 0) return NULL;
    int64_t delta = (int64_t)PyLong_AsLongLong(args[2]);
    if (PyErr_Occurred()) {
        py_arg_pin_release(&kpin);
        return NULL;
    }

    py_cluster_guard_t *g = NULL;
    valkey_rdma_cluster_t *cl = cluster_acquire(args[0], &g);
    if (!cl) {
        py_arg_pin_release(&kpin);
        return NULL;
    }

    int64_t out_val = 0;
    int32_t rc;
    Py_BEGIN_ALLOW_THREADS
    rc = valkey_rdma_cluster_incrby(cl, kptr, klen, delta, &out_val);
    Py_END_ALLOW_THREADS
    py_arg_pin_release(&kpin);

    if (rc != VALKEY_RDMA_FFM_OK) {
        set_cluster_rc_err(rc, "Cluster INCRBY", cl);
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
    py_arg_pin_t rkpin;
    if (extract_arg_bytes(args[1], &rkptr, &rklen, &rkpin) != 0) return NULL;
    int decode_str = PyObject_IsTrue(args[3]);

    const void *s_ptrs[32];
    uint32_t s_lens[32];
    py_arg_pin_t s_pins[32];
    const void **ptrs = NULL;
    uint32_t *lens = NULL;
    py_arg_pin_t *pins = NULL;
    int32_t argc = 0;
    if (unpack_argv_seq(args[2], &argc, s_ptrs, s_lens, s_pins, &ptrs, &lens, &pins) != 0) {
        py_arg_pin_release(&rkpin);
        return NULL;
    }

    py_cluster_guard_t *g = NULL;
    valkey_rdma_cluster_t *cl = cluster_acquire(args[0], &g);
    if (!cl) {
        release_argv_seq(argc, s_ptrs, ptrs, lens, pins);
        py_arg_pin_release(&rkpin);
        return NULL;
    }

    valkey_rdma_reply_t reply;
    memset(&reply, 0, sizeof(reply));
    int32_t rc;
    Py_BEGIN_ALLOW_THREADS
    rc = valkey_rdma_cluster_exec(cl, rkptr, rklen, argc, ptrs, lens, &reply);
    Py_END_ALLOW_THREADS
    release_argv_seq(argc, s_ptrs, ptrs, lens, pins);
    py_arg_pin_release(&rkpin);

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

static PyObject *py_cluster_set_connections_per_node(PyObject *self, PyObject *const *args, Py_ssize_t nargs) {
    (void)self;
    if (nargs != 2) {
        PyErr_SetString(PyExc_TypeError, "cluster_set_connections_per_node(cl, count)");
        return NULL;
    }
    long cnt = PyLong_AsLong(args[1]);
    if (PyErr_Occurred()) return NULL;
    if (cnt < 1 || cnt > 16) {
        PyErr_SetString(PyExc_ValueError, "connections_per_node must be between 1 and 16");
        return NULL;
    }
    py_cluster_guard_t *g = NULL;
    valkey_rdma_cluster_t *cl = cluster_acquire(args[0], &g);
    if (!cl) return NULL;
    int32_t rc = valkey_rdma_cluster_set_connections_per_node(cl, (int32_t)cnt);
    cluster_release(g);
    if (rc != VALKEY_RDMA_FFM_OK) {
        PyErr_SetString(PyExc_ValueError, "connections_per_node must be between 1 and 16");
        return NULL;
    }
    Py_RETURN_NONE;
}

static PyObject *py_cluster_get_connections_per_node(PyObject *self, PyObject *cap) {
    (void)self;
    py_cluster_guard_t *g = NULL;
    valkey_rdma_cluster_t *cl = cluster_acquire(cap, &g);
    if (!cl) return NULL;
    int32_t n = valkey_rdma_cluster_get_connections_per_node(cl);
    cluster_release(g);
    return PyLong_FromLong(n);
}

static PyObject *py_cluster_set_topology_refresh_ms(PyObject *self, PyObject *const *args, Py_ssize_t nargs) {
    (void)self;
    if (nargs != 2) {
        PyErr_SetString(PyExc_TypeError, "cluster_set_topology_refresh_ms(cl, interval_ms)");
        return NULL;
    }
    long ms = PyLong_AsLong(args[1]);
    if (PyErr_Occurred()) return NULL;
    if (ms < 0 || ms > INT32_MAX) {
        PyErr_SetString(PyExc_ValueError, "invalid topology_refresh_ms (must be 0..INT32_MAX)");
        return NULL;
    }
    py_cluster_guard_t *g = NULL;
    valkey_rdma_cluster_t *cl = cluster_acquire(args[0], &g);
    if (!cl) return NULL;
    int32_t rc;
    Py_BEGIN_ALLOW_THREADS
    rc = valkey_rdma_cluster_set_topology_refresh_ms(cl, (int32_t)ms);
    Py_END_ALLOW_THREADS
    cluster_release(g);
    if (rc != VALKEY_RDMA_FFM_OK) {
        PyErr_SetString(PyExc_ValueError, "invalid topology_refresh_ms (must be >= 0)");
        return NULL;
    }
    Py_RETURN_NONE;
}

static PyObject *py_cluster_batch_exec(PyObject *self, PyObject *const *args, Py_ssize_t nargs) {
    (void)self;
    if (nargs != 3) {
        PyErr_SetString(PyExc_TypeError, "cluster_batch_exec(cl, items_seq, decode_str)");
        return NULL;
    }
    PyObject *seq = PySequence_Fast(args[1], "items_seq must be a sequence of (routing_key, args)");
    if (!seq) return NULL;
    Py_ssize_t n = PySequence_Fast_GET_SIZE(seq);
    int decode_str = PyObject_IsTrue(args[2]);
    if (PyErr_Occurred()) {
        Py_DECREF(seq);
        return NULL;
    }
    if (n == 0) {
        Py_DECREF(seq);
        return PyList_New(0);
    }
    if (n > INT32_MAX) {
        Py_DECREF(seq);
        PyErr_SetString(PyExc_ValueError, "cluster batch size exceeds INT32_MAX");
        return NULL;
    }

    py_cluster_guard_t *g = NULL;
    valkey_rdma_cluster_t *cl = cluster_acquire(args[0], &g);
    if (!cl) {
        Py_DECREF(seq);
        return NULL;
    }

    valkey_rdma_cluster_batch_t *b = valkey_rdma_cluster_batch_create(cl);
    if (!b) {
        Py_DECREF(seq);
        PyErr_Format(RdmaError, "Cluster batch create failed: %s", valkey_rdma_cluster_last_error(cl));
        cluster_release(g);
        return NULL;
    }

    PyObject **items = PySequence_Fast_ITEMS(seq);
    for (Py_ssize_t i = 0; i < n; i++) {
        PyObject *pair = PySequence_Fast(items[i], "each batch item must be a (routing_key, args) pair");
        if (!pair || PySequence_Fast_GET_SIZE(pair) != 2) {
            Py_XDECREF(pair);
            valkey_rdma_cluster_batch_free(b);
            Py_DECREF(seq);
            cluster_release(g);
            if (!PyErr_Occurred()) {
                PyErr_SetString(PyExc_ValueError, "each batch item must have length 2: (routing_key, args)");
            }
            return NULL;
        }
        PyObject *rk_obj = PySequence_Fast_GET_ITEM(pair, 0);
        PyObject *cmd_obj = PySequence_Fast_GET_ITEM(pair, 1);

        const void *rkptr = NULL;
        uint32_t rklen = 0;
        py_arg_pin_t rkpin;
        memset(&rkpin, 0, sizeof(rkpin));
        if (rk_obj != Py_None) {
            if (extract_arg_bytes(rk_obj, &rkptr, &rklen, &rkpin) != 0) {
                Py_DECREF(pair);
                valkey_rdma_cluster_batch_free(b);
                Py_DECREF(seq);
                cluster_release(g);
                return NULL;
            }
        }
        const void *s_ptrs[32];
        uint32_t s_lens[32];
        py_arg_pin_t s_pins[32];
        const void **ptrs = NULL;
        uint32_t *lens = NULL;
        py_arg_pin_t *pins = NULL;
        int32_t argc = 0;
        if (unpack_argv_seq(cmd_obj, &argc, s_ptrs, s_lens, s_pins, &ptrs, &lens, &pins) != 0) {
            py_arg_pin_release(&rkpin);
            Py_DECREF(pair);
            valkey_rdma_cluster_batch_free(b);
            Py_DECREF(seq);
            cluster_release(g);
            return NULL;
        }
        int32_t arc = valkey_rdma_cluster_batch_add(b, rkptr, rklen, argc, ptrs, lens);
        release_argv_seq(argc, s_ptrs, ptrs, lens, pins);
        py_arg_pin_release(&rkpin);
        Py_DECREF(pair);
        if (arc != VALKEY_RDMA_FFM_OK) {
            valkey_rdma_cluster_batch_free(b);
            Py_DECREF(seq);
            PyErr_Format(RdmaError, "Cluster batch add failed: %s", valkey_rdma_cluster_last_error(cl));
            cluster_release(g);
            return NULL;
        }
    }
    Py_DECREF(seq);

    valkey_rdma_reply_t *reps = (valkey_rdma_reply_t *)calloc((size_t)n, sizeof(*reps));
    if (!reps) {
        valkey_rdma_cluster_batch_free(b);
        cluster_release(g);
        return PyErr_NoMemory();
    }

    int32_t got;
    Py_BEGIN_ALLOW_THREADS
    got = valkey_rdma_cluster_batch_exec(b, reps, (int32_t)n);
    Py_END_ALLOW_THREADS
    valkey_rdma_cluster_batch_free(b);

    if (got < 0) {
        free(reps);
        PyErr_Format(RdmaError, "Cluster batch exec failed: %s", valkey_rdma_cluster_last_error(cl));
        cluster_release(g);
        return NULL;
    }

    PyObject *out = PyList_New((Py_ssize_t)got);
    if (!out) {
        valkey_rdma_cluster_batch_free_replies(reps, got);
        free(reps);
        cluster_release(g);
        return NULL;
    }
    for (int32_t i = 0; i < got; i++) {
        PyObject *obj;
        if (reps[i].type == VK_REPLY_ERROR && reps[i].integer < 0) {
            PyObject *msg_obj = PyUnicode_DecodeUTF8(
                reps[i].ptr ? (const char *)reps[i].ptr : "cluster transport error",
                (Py_ssize_t)(reps[i].ptr ? reps[i].str_len : 23), "replace");
            obj = msg_obj ? PyObject_CallOneArg(RdmaError, msg_obj) : NULL;
            Py_XDECREF(msg_obj);
        } else {
            obj = decode_reply_to_py_ex(&reps[i], decode_str, 0);
        }
        if (!obj) {
            Py_DECREF(out);
            valkey_rdma_cluster_batch_free_replies(reps, got);
            free(reps);
            cluster_release(g);
            return NULL;
        }
        PyList_SET_ITEM(out, i, obj);
    }
    valkey_rdma_cluster_batch_free_replies(reps, got);
    free(reps);
    cluster_release(g);
    return out;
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
    py_arg_pin_t cpin;
    if (extract_arg_bytes(args[1], &cptr, &clen, &cpin) != 0) return NULL;
    py_engine_guard_t *g = NULL;
    valkey_rdma_engine_t *eng = engine_acquire(args[0], &g);
    if (!eng) { py_arg_pin_release(&cpin); return NULL; }
    int32_t rc;
    Py_BEGIN_ALLOW_THREADS
    rc = valkey_rdma_pubsub_subscribe(eng, cptr, clen);
    Py_END_ALLOW_THREADS
    py_arg_pin_release(&cpin);
    if (rc != VALKEY_RDMA_FFM_OK) {
        set_engine_rc_err(rc, "SUBSCRIBE", eng);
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
    py_arg_pin_t ppin;
    if (extract_arg_bytes(args[1], &pptr, &plen, &ppin) != 0) return NULL;
    py_engine_guard_t *g = NULL;
    valkey_rdma_engine_t *eng = engine_acquire(args[0], &g);
    if (!eng) { py_arg_pin_release(&ppin); return NULL; }
    int32_t rc;
    Py_BEGIN_ALLOW_THREADS
    rc = valkey_rdma_pubsub_psubscribe(eng, pptr, plen);
    Py_END_ALLOW_THREADS
    py_arg_pin_release(&ppin);
    if (rc != VALKEY_RDMA_FFM_OK) {
        set_engine_rc_err(rc, "PSUBSCRIBE", eng);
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
    py_arg_pin_t cpin;
    if (extract_arg_bytes(args[1], &cptr, &clen, &cpin) != 0) return NULL;
    py_engine_guard_t *g = NULL;
    valkey_rdma_engine_t *eng = engine_acquire(args[0], &g);
    if (!eng) { py_arg_pin_release(&cpin); return NULL; }
    int32_t rc;
    Py_BEGIN_ALLOW_THREADS
    rc = valkey_rdma_pubsub_unsubscribe(eng, cptr, clen);
    Py_END_ALLOW_THREADS
    py_arg_pin_release(&cpin);
    if (rc != VALKEY_RDMA_FFM_OK) {
        set_engine_rc_err(rc, "UNSUBSCRIBE", eng);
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
    py_arg_pin_t cpin, mpin;
    if (extract_arg_bytes(args[1], &cptr, &clen, &cpin) != 0) return NULL;
    if (extract_arg_bytes(args[2], &mptr, &mlen, &mpin) != 0) {
        py_arg_pin_release(&cpin);
        return NULL;
    }
    py_engine_guard_t *g = NULL;
    valkey_rdma_engine_t *eng = engine_acquire(args[0], &g);
    if (!eng) {
        py_arg_pin_release(&cpin);
        py_arg_pin_release(&mpin);
        return NULL;
    }
    int64_t receivers = 0;
    int32_t rc;
    Py_BEGIN_ALLOW_THREADS
    rc = valkey_rdma_pubsub_publish(eng, cptr, clen, mptr, mlen, &receivers);
    Py_END_ALLOW_THREADS
    py_arg_pin_release(&cpin);
    py_arg_pin_release(&mpin);
    if (rc != VALKEY_RDMA_FFM_OK) {
        set_engine_rc_err(rc, "PUBLISH", eng);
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

static PyObject *py_sentinel_get_master_tls(PyObject *self, PyObject *const *args, Py_ssize_t nargs) {
    (void)self;
    if (nargs != 9) {
        PyErr_SetString(PyExc_TypeError,
                        "sentinel_get_master_tls(host, port, master_name, timeout_ms, transport, username, password, tls, cred_cb)");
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
    valkey_rdma_tls_config_t tls_cfg;
    int tls_enabled = 0;
    if (parse_tls_tuple(args[7], &tls_cfg, &tls_enabled) != 0) return NULL;
    PyObject *cred_cb = (args[8] == Py_None) ? NULL : args[8];
    if (cred_cb && !PyCallable_Check(cred_cb)) {
        PyErr_SetString(PyExc_TypeError, "credentials_provider must be callable or None");
        return NULL;
    }
    if (PyErr_Occurred()) return NULL;

    char out_host[128] = {0};
    int32_t out_port = 0;
    char err_buf[256] = {0};
    if (cred_cb) Py_INCREF(cred_cb);
    int32_t rc;
    Py_BEGIN_ALLOW_THREADS
    rc = valkey_rdma_sentinel_get_master_tls(host, port, master_name, timeout_ms,
                                             transport, username, password,
                                             tls_enabled ? &tls_cfg : NULL,
                                             cred_cb ? py_cred_trampoline : NULL, cred_cb,
                                             out_host, (uint32_t)sizeof(out_host),
                                             &out_port, err_buf, (uint32_t)sizeof(err_buf));
    Py_END_ALLOW_THREADS
    Py_XDECREF(cred_cb);

    if (rc != VALKEY_RDMA_FFM_OK) {
        PyErr_Format(RdmaError, "Sentinel lookup failed: %s", err_buf);
        return NULL;
    }
    return Py_BuildValue("(si)", out_host, (int)out_port);
}

static PyObject *py_cluster_connect_tls(PyObject *self, PyObject *const *args, Py_ssize_t nargs) {
    (void)self;
    if (nargs != 12) {
        PyErr_SetString(PyExc_TypeError, "cluster_connect_tls expects 12 arguments");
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
    valkey_rdma_tls_config_t tls_cfg;
    int tls_enabled = 0;
    if (parse_tls_tuple(args[10], &tls_cfg, &tls_enabled) != 0) return NULL;
    PyObject *cred_cb = (args[11] == Py_None) ? NULL : args[11];
    if (cred_cb && !PyCallable_Check(cred_cb)) {
        PyErr_SetString(PyExc_TypeError, "credentials_provider must be callable or None");
        return NULL;
    }
    if (PyErr_Occurred()) return NULL;

    char err_buf[256] = {0};
    valkey_rdma_cluster_t *cl = NULL;
    if (cred_cb) Py_INCREF(cred_cb);
    Py_BEGIN_ALLOW_THREADS
    cl = valkey_rdma_cluster_connect_tls(seeds, rx_buf_size, connect_timeout_ms, io_timeout_ms,
                                         busy_poll, spin_us, transport, rdma_port_offset,
                                         username, password,
                                         tls_enabled ? &tls_cfg : NULL,
                                         cred_cb ? py_cred_trampoline : NULL, cred_cb,
                                         err_buf, (uint32_t)sizeof(err_buf));
    Py_END_ALLOW_THREADS
    if (!cl) {
        Py_XDECREF(cred_cb);
        PyErr_Format(RdmaError, "Cluster connect(%s) failed: %s", seeds, err_buf);
        return NULL;
    }
    return wrap_cluster_capsule_cred(cl, cred_cb);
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

typedef struct py_watcher_guard {
    pthread_mutex_t mu;
    valkey_rdma_sentinel_watcher_t *w;
    PyObject *cred_cb;
    int active_calls;
    int closing;
    int destroyed;
    int refs;
} py_watcher_guard_t;

static void watcher_capsule_destructor(PyObject *cap) {
    py_watcher_guard_t *g = (py_watcher_guard_t *)PyCapsule_GetPointer(cap, WATCHER_CAPSULE_NAME);
    if (!g) return;
    valkey_rdma_sentinel_watcher_t *to_stop = NULL;
    int free_guard = 0;
    pthread_mutex_lock(&g->mu);
    g->closing = 1;
    if (g->active_calls == 0 && !g->destroyed && g->w != NULL) {
        to_stop = g->w;
        g->w = NULL;
        g->destroyed = 1;
    }
    if (--g->refs == 0) {
        free_guard = 1;
    }
    pthread_mutex_unlock(&g->mu);
    if (to_stop != NULL) {
        Py_BEGIN_ALLOW_THREADS
        valkey_rdma_sentinel_watcher_stop(to_stop);
        Py_END_ALLOW_THREADS
        PyObject *old_cb = NULL;
        pthread_mutex_lock(&g->mu);
        old_cb = g->cred_cb;
        g->cred_cb = NULL;
        pthread_mutex_unlock(&g->mu);
        Py_XDECREF(old_cb);
    }
    if (free_guard) {
        Py_XDECREF(g->cred_cb);
        g->cred_cb = NULL;
        pthread_mutex_destroy(&g->mu);
        free(g);
    }
}

static PyObject *wrap_watcher_capsule(valkey_rdma_sentinel_watcher_t *w, PyObject *cred_cb) {
    py_watcher_guard_t *g = (py_watcher_guard_t *)calloc(1, sizeof(*g));
    if (!g) {
        Py_BEGIN_ALLOW_THREADS
        valkey_rdma_sentinel_watcher_stop(w);
        Py_END_ALLOW_THREADS
        Py_XDECREF(cred_cb);
        return PyErr_NoMemory();
    }
    pthread_mutex_init(&g->mu, NULL);
    g->w = w;
    g->cred_cb = cred_cb;
    g->refs = 1;
    PyObject *cap = PyCapsule_New(g, WATCHER_CAPSULE_NAME, watcher_capsule_destructor);
    if (!cap) {
        Py_BEGIN_ALLOW_THREADS
        valkey_rdma_sentinel_watcher_stop(w);
        Py_END_ALLOW_THREADS
        Py_XDECREF(cred_cb);
        pthread_mutex_destroy(&g->mu);
        free(g);
        return NULL;
    }
    return cap;
}

static valkey_rdma_sentinel_watcher_t *watcher_acquire(PyObject *cap, py_watcher_guard_t **out_g) {
    *out_g = NULL;
    if (!PyCapsule_IsValid(cap, WATCHER_CAPSULE_NAME)) {
        PyErr_SetString(RdmaError, "Sentinel watcher is closed or invalid");
        return NULL;
    }
    py_watcher_guard_t *g = (py_watcher_guard_t *)PyCapsule_GetPointer(cap, WATCHER_CAPSULE_NAME);
    if (!g) {
        PyErr_SetString(RdmaError, "Sentinel watcher is closed");
        return NULL;
    }
    pthread_mutex_lock(&g->mu);
    if (g->closing || g->destroyed || g->w == NULL) {
        pthread_mutex_unlock(&g->mu);
        PyErr_SetString(RdmaError, "Sentinel watcher is closed");
        return NULL;
    }
    g->active_calls++;
    g->refs++;
    valkey_rdma_sentinel_watcher_t *w = g->w;
    pthread_mutex_unlock(&g->mu);
    *out_g = g;
    return w;
}

static void watcher_release(py_watcher_guard_t *g) {
    if (!g) return;
    valkey_rdma_sentinel_watcher_t *to_stop = NULL;
    int free_guard = 0;
    pthread_mutex_lock(&g->mu);
    g->active_calls--;
    if (g->closing && g->active_calls == 0 && !g->destroyed && g->w != NULL) {
        to_stop = g->w;
        g->w = NULL;
        g->destroyed = 1;
    }
    if (--g->refs == 0) {
        free_guard = 1;
    }
    pthread_mutex_unlock(&g->mu);
    if (to_stop != NULL) {
        Py_BEGIN_ALLOW_THREADS
        valkey_rdma_sentinel_watcher_stop(to_stop);
        Py_END_ALLOW_THREADS
        PyObject *old_cb = NULL;
        pthread_mutex_lock(&g->mu);
        old_cb = g->cred_cb;
        g->cred_cb = NULL;
        pthread_mutex_unlock(&g->mu);
        Py_XDECREF(old_cb);
    }
    if (free_guard) {
        Py_XDECREF(g->cred_cb);
        g->cred_cb = NULL;
        pthread_mutex_destroy(&g->mu);
        free(g);
    }
}

static PyObject *py_cluster_set_read_from(PyObject *self, PyObject *const *args, Py_ssize_t nargs) {
    (void)self;
    if (nargs != 2) {
        PyErr_SetString(PyExc_TypeError, "cluster_set_read_from(cl, read_from)");
        return NULL;
    }
    int32_t rf = (int32_t)PyLong_AsLong(args[1]);
    if (PyErr_Occurred()) return NULL;
    py_cluster_guard_t *g = NULL;
    valkey_rdma_cluster_t *cl = cluster_acquire(args[0], &g);
    if (!cl) return NULL;
    int32_t rc = valkey_rdma_cluster_set_read_from(cl, rf);
    cluster_release(g);
    if (rc != VALKEY_RDMA_FFM_OK) {
        PyErr_SetString(PyExc_ValueError, "invalid cluster read_from policy");
        return NULL;
    }
    Py_RETURN_NONE;
}

static PyObject *py_cluster_get_read_from(PyObject *self, PyObject *cap) {
    (void)self;
    py_cluster_guard_t *g = NULL;
    valkey_rdma_cluster_t *cl = cluster_acquire(cap, &g);
    if (!cl) return NULL;
    int32_t rf = valkey_rdma_cluster_get_read_from(cl);
    cluster_release(g);
    return PyLong_FromLong(rf);
}

static PyObject *py_endpoints_to_list(const valkey_rdma_endpoint_t *eps, int32_t count) {
    PyObject *lst = PyList_New(count > 0 ? count : 0);
    if (!lst) return NULL;
    for (int32_t i = 0; i < count; i++) {
        PyObject *tup = Py_BuildValue("(si)", eps[i].host, (int)eps[i].port);
        if (!tup) {
            Py_DECREF(lst);
            return NULL;
        }
        PyList_SET_ITEM(lst, i, tup);
    }
    return lst;
}

static PyObject *py_sentinel_get_replicas_tls(PyObject *self, PyObject *const *args, Py_ssize_t nargs) {
    (void)self;
    if (nargs != 9) {
        PyErr_SetString(PyExc_TypeError,
                        "sentinel_get_replicas_tls(host, port, master_name, timeout_ms, transport, username, password, tls, cred_cb)");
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
    valkey_rdma_tls_config_t tls_cfg;
    int tls_enabled = 0;
    if (parse_tls_tuple(args[7], &tls_cfg, &tls_enabled) != 0) return NULL;
    PyObject *cred_cb = (args[8] == Py_None) ? NULL : args[8];
    if (cred_cb && !PyCallable_Check(cred_cb)) {
        PyErr_SetString(PyExc_TypeError, "credentials_provider must be callable or None");
        return NULL;
    }
    if (PyErr_Occurred()) return NULL;

    valkey_rdma_endpoint_t reps[64];
    char err_buf[256] = {0};
    if (cred_cb) Py_INCREF(cred_cb);
    int32_t cnt;
    Py_BEGIN_ALLOW_THREADS
    cnt = valkey_rdma_sentinel_get_replicas_tls(host, port, master_name, timeout_ms, transport,
                                                username, password, tls_enabled ? &tls_cfg : NULL,
                                                cred_cb ? py_cred_trampoline : NULL, cred_cb,
                                                reps, 64, err_buf, (uint32_t)sizeof(err_buf));
    Py_END_ALLOW_THREADS
    Py_XDECREF(cred_cb);
    if (cnt < 0) {
        PyErr_Format(RdmaError, "Sentinel replicas lookup failed: %s", err_buf);
        return NULL;
    }
    return py_endpoints_to_list(reps, cnt);
}

static PyObject *py_sentinel_watcher_start(PyObject *self, PyObject *const *args, Py_ssize_t nargs) {
    (void)self;
    if (nargs != 10) {
        PyErr_SetString(PyExc_TypeError,
                        "sentinel_watcher_start(endpoints, master_name, poll_ms, connect_ms, io_ms, transport, user, pass, tls, cred_cb)");
        return NULL;
    }
    const char *eps = extract_cstr_no_nul(args[0], "sentinel_endpoints");
    if (!eps) return NULL;
    const char *master_name = extract_cstr_no_nul(args[1], "master_name");
    if (!master_name) return NULL;
    int32_t poll_ms = (int32_t)PyLong_AsLong(args[2]);
    int32_t conn_ms = (int32_t)PyLong_AsLong(args[3]);
    int32_t io_ms = (int32_t)PyLong_AsLong(args[4]);
    int32_t transport = (int32_t)PyLong_AsLong(args[5]);
    const char *username = (args[6] == Py_None) ? NULL : extract_cstr_no_nul(args[6], "username");
    if (args[6] != Py_None && !username) return NULL;
    const char *password = (args[7] == Py_None) ? NULL : extract_cstr_no_nul(args[7], "password");
    if (args[7] != Py_None && !password) return NULL;
    valkey_rdma_tls_config_t tls_cfg;
    int tls_enabled = 0;
    if (parse_tls_tuple(args[8], &tls_cfg, &tls_enabled) != 0) return NULL;
    PyObject *cred_cb = (args[9] == Py_None) ? NULL : args[9];
    if (cred_cb && !PyCallable_Check(cred_cb)) {
        PyErr_SetString(PyExc_TypeError, "credentials_provider must be callable or None");
        return NULL;
    }
    if (PyErr_Occurred()) return NULL;

    char err_buf[256] = {0};
    valkey_rdma_sentinel_watcher_t *w = NULL;
    if (cred_cb) Py_INCREF(cred_cb);
    Py_BEGIN_ALLOW_THREADS
    w = valkey_rdma_sentinel_watcher_start(eps, master_name, poll_ms, conn_ms, io_ms, transport,
                                           username, password, tls_enabled ? &tls_cfg : NULL,
                                           cred_cb ? py_cred_trampoline : NULL, cred_cb,
                                           err_buf, (uint32_t)sizeof(err_buf));
    Py_END_ALLOW_THREADS
    if (!w) {
        Py_XDECREF(cred_cb);
        PyErr_Format(RdmaError, "Sentinel watcher start failed: %s", err_buf);
        return NULL;
    }
    return wrap_watcher_capsule(w, cred_cb);
}

static PyObject *py_sentinel_watcher_stop(PyObject *self, PyObject *cap) {
    (void)self;
    if (PyCapsule_IsValid(cap, WATCHER_CAPSULE_NAME)) {
        py_watcher_guard_t *g = (py_watcher_guard_t *)PyCapsule_GetPointer(cap, WATCHER_CAPSULE_NAME);
        if (g) {
            valkey_rdma_sentinel_watcher_t *to_stop = NULL;
            pthread_mutex_lock(&g->mu);
            g->closing = 1;
            if (g->active_calls == 0 && !g->destroyed && g->w != NULL) {
                to_stop = g->w;
                g->w = NULL;
                g->destroyed = 1;
            }
            pthread_mutex_unlock(&g->mu);
            if (to_stop != NULL) {
                Py_BEGIN_ALLOW_THREADS
                valkey_rdma_sentinel_watcher_stop(to_stop);
                Py_END_ALLOW_THREADS
                PyObject *old_cb = NULL;
                pthread_mutex_lock(&g->mu);
                old_cb = g->cred_cb;
                g->cred_cb = NULL;
                pthread_mutex_unlock(&g->mu);
                Py_XDECREF(old_cb);
            }
        }
    }
    Py_RETURN_NONE;
}

static PyObject *py_sentinel_watcher_generation(PyObject *self, PyObject *cap) {
    (void)self;
    py_watcher_guard_t *g = NULL;
    valkey_rdma_sentinel_watcher_t *w = watcher_acquire(cap, &g);
    if (!w) return NULL;
    uint64_t gen = valkey_rdma_sentinel_watcher_generation(w);
    watcher_release(g);
    return PyLong_FromUnsignedLongLong((unsigned long long)gen);
}

static PyObject *py_sentinel_watcher_get_master(PyObject *self, PyObject *cap) {
    (void)self;
    py_watcher_guard_t *g = NULL;
    valkey_rdma_sentinel_watcher_t *w = watcher_acquire(cap, &g);
    if (!w) return NULL;
    char host[128] = {0};
    int32_t port = 0;
    int32_t rc = valkey_rdma_sentinel_watcher_get_master(w, host, (uint32_t)sizeof(host), &port);
    watcher_release(g);
    if (rc != VALKEY_RDMA_FFM_OK) {
        PyErr_SetString(RdmaError, "Sentinel watcher has no active master");
        return NULL;
    }
    return Py_BuildValue("(si)", host, (int)port);
}

static PyObject *py_sentinel_watcher_get_replicas(PyObject *self, PyObject *cap) {
    (void)self;
    py_watcher_guard_t *g = NULL;
    valkey_rdma_sentinel_watcher_t *w = watcher_acquire(cap, &g);
    if (!w) return NULL;
    valkey_rdma_endpoint_t reps[64];
    int32_t cnt = valkey_rdma_sentinel_watcher_get_replicas(w, reps, 64);
    watcher_release(g);
    if (cnt < 0) {
        PyErr_SetString(RdmaError, "Sentinel watcher get_replicas failed");
        return NULL;
    }
    return py_endpoints_to_list(reps, cnt);
}

static PyObject *py_sentinel_watcher_refresh(PyObject *self, PyObject *cap) {
    (void)self;
    py_watcher_guard_t *g = NULL;
    valkey_rdma_sentinel_watcher_t *w = watcher_acquire(cap, &g);
    if (!w) return NULL;
    int32_t rc;
    Py_BEGIN_ALLOW_THREADS
    rc = valkey_rdma_sentinel_watcher_refresh(w);
    Py_END_ALLOW_THREADS
    watcher_release(g);
    if (rc != VALKEY_RDMA_FFM_OK) {
        PyErr_SetString(RdmaError, "Sentinel watcher refresh failed");
        return NULL;
    }
    Py_RETURN_NONE;
}

static PyObject *py_pubsub_ssubscribe(PyObject *self, PyObject *const *args, Py_ssize_t nargs) {
    (void)self;
    if (nargs != 2) { PyErr_SetString(PyExc_TypeError, "pubsub_ssubscribe(eng, channel)"); return NULL; }
    const void *cp = NULL; uint32_t cl = 0; py_arg_pin_t cpin;
    if (extract_arg_bytes(args[1], &cp, &cl, &cpin) != 0) return NULL;
    py_engine_guard_t *g = NULL;
    valkey_rdma_engine_t *eng = engine_acquire(args[0], &g);
    if (!eng) { py_arg_pin_release(&cpin); return NULL; }
    int32_t rc;
    Py_BEGIN_ALLOW_THREADS
    rc = valkey_rdma_pubsub_ssubscribe(eng, cp, cl);
    Py_END_ALLOW_THREADS
    py_arg_pin_release(&cpin);
    if (rc != VALKEY_RDMA_FFM_OK) { set_engine_rc_err(rc, "SSUBSCRIBE", eng); engine_release(g); return NULL; }
    engine_release(g);
    Py_RETURN_NONE;
}

static PyObject *py_pubsub_sunsubscribe(PyObject *self, PyObject *const *args, Py_ssize_t nargs) {
    (void)self;
    if (nargs != 2) { PyErr_SetString(PyExc_TypeError, "pubsub_sunsubscribe(eng, channel)"); return NULL; }
    const void *cp = NULL; uint32_t cl = 0; py_arg_pin_t cpin;
    if (extract_arg_bytes(args[1], &cp, &cl, &cpin) != 0) return NULL;
    py_engine_guard_t *g = NULL;
    valkey_rdma_engine_t *eng = engine_acquire(args[0], &g);
    if (!eng) { py_arg_pin_release(&cpin); return NULL; }
    int32_t rc;
    Py_BEGIN_ALLOW_THREADS
    rc = valkey_rdma_pubsub_sunsubscribe(eng, cp, cl);
    Py_END_ALLOW_THREADS
    py_arg_pin_release(&cpin);
    if (rc != VALKEY_RDMA_FFM_OK) { set_engine_rc_err(rc, "SUNSUBSCRIBE", eng); engine_release(g); return NULL; }
    engine_release(g);
    Py_RETURN_NONE;
}

static PyObject *py_pubsub_spublish(PyObject *self, PyObject *const *args, Py_ssize_t nargs) {
    (void)self;
    if (nargs != 3) { PyErr_SetString(PyExc_TypeError, "pubsub_spublish(eng, channel, payload)"); return NULL; }
    const void *cp = NULL, *pp = NULL; uint32_t cl = 0, pl = 0; py_arg_pin_t cpin, ppin;
    if (extract_arg_bytes(args[1], &cp, &cl, &cpin) != 0) return NULL;
    if (extract_arg_bytes(args[2], &pp, &pl, &ppin) != 0) { py_arg_pin_release(&cpin); return NULL; }
    py_engine_guard_t *g = NULL;
    valkey_rdma_engine_t *eng = engine_acquire(args[0], &g);
    if (!eng) { py_arg_pin_release(&cpin); py_arg_pin_release(&ppin); return NULL; }
    int64_t receivers = 0; int32_t rc;
    Py_BEGIN_ALLOW_THREADS
    rc = valkey_rdma_pubsub_spublish(eng, cp, cl, pp, pl, &receivers);
    Py_END_ALLOW_THREADS
    py_arg_pin_release(&cpin); py_arg_pin_release(&ppin);
    if (rc != VALKEY_RDMA_FFM_OK) { set_engine_rc_err(rc, "SPUBLISH", eng); engine_release(g); return NULL; }
    engine_release(g);
    return PyLong_FromLongLong((long long)receivers);
}

static PyObject *py_engine_poll_push(PyObject *self, PyObject *const *args, Py_ssize_t nargs) {
    (void)self;
    if (nargs != 3) {
        PyErr_SetString(PyExc_TypeError, "engine_poll_push(eng, timeout_ms, decode_str)");
        return NULL;
    }
    long raw_tmo = PyLong_AsLong(args[1]);
    if (raw_tmo == -1 && PyErr_Occurred()) return NULL;
    if (raw_tmo < INT32_MIN || raw_tmo > INT32_MAX) {
        PyErr_SetString(PyExc_OverflowError, "timeout_ms out of 32-bit range");
        return NULL;
    }
    int decode_str = PyObject_IsTrue(args[2]);
    if (decode_str < 0) return NULL;

    py_engine_guard_t *g = NULL;
    valkey_rdma_engine_t *eng = engine_acquire(args[0], &g);
    if (!eng) return NULL;

    valkey_rdma_reply_t rep;
    memset(&rep, 0, sizeof(rep));
    int32_t rc;
    Py_BEGIN_ALLOW_THREADS
    rc = valkey_rdma_engine_poll_push(eng, (int32_t)raw_tmo, &rep);
    Py_END_ALLOW_THREADS

    if (rc == 0) {
        engine_release(g);
        Py_RETURN_NONE;
    }
    if (rc < 0) {
        PyErr_Format(RdmaError, "poll_push failed: %s", valkey_rdma_engine_last_error(eng));
        engine_release(g);
        return NULL;
    }
    PyObject *out = decode_reply_to_py_ex(&rep, decode_str, 0);
    engine_release(g);
    return out;
}

static PyObject *py_engine_send_ping(PyObject *self, PyObject *arg) {
    (void)self;
    py_engine_guard_t *g = NULL;
    valkey_rdma_engine_t *eng = engine_acquire(arg, &g);
    if (!eng) return NULL;

    int32_t rc;
    Py_BEGIN_ALLOW_THREADS
    rc = valkey_rdma_engine_send_ping(eng);
    Py_END_ALLOW_THREADS

    if (rc != VALKEY_RDMA_FFM_OK) {
        PyErr_Format(RdmaError, "send_ping failed: %s", valkey_rdma_engine_last_error(eng));
        engine_release(g);
        return NULL;
    }
    engine_release(g);
    Py_RETURN_NONE;
}

/*-------------------------------------------------------------------------
 * Module Registration
 *-------------------------------------------------------------------------
 */

/* Standard CPython idiom silencing GCC -Wcast-function-type on METH_FASTCALL */
#define FASTCALL_CAST(fn) ((PyCFunction)(void (*)(void))(fn))

static PyMethodDef ValkeyRdmaMethods[] = {
    {"is_available", py_is_available, METH_NOARGS, "Probe whether RDMA runtime libraries are available."},
    {"tls_is_available", py_tls_is_available, METH_NOARGS, "Probe whether OpenSSL runtime libraries are available for TLS/mTLS."},
    {"engine_connect", FASTCALL_CAST(py_engine_connect), METH_FASTCALL, "Connect a native valkey_rdma_engine_t."},
    {"engine_connect_ex", FASTCALL_CAST(py_engine_connect_ex), METH_FASTCALL, "Connect RDMA/TCP/AUTO valkey_rdma_engine_t."},
    {"engine_connect_tls", FASTCALL_CAST(py_engine_connect_tls), METH_FASTCALL, "Connect RDMA/TCP/TLS valkey_rdma_engine_t with optional cred_cb."},
    {"engine_is_tls", py_engine_is_tls, METH_O, "Return True if engine uses TLS."},
    {"engine_replay_session", py_engine_replay_session, METH_O, "Replay session state (dynamic AUTH, HELLO, SELECT, CLIENT SETNAME)."},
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
    {"engine_poll_push", FASTCALL_CAST(py_engine_poll_push), METH_FASTCALL, "Poll next unsolicited RESP3 Push frame up to timeout_ms."},
    {"engine_send_ping", py_engine_send_ping, METH_O, "Transmit raw RESP PING without reading reply (push-safe heartbeat)."},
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
    {"cluster_connect_tls", FASTCALL_CAST(py_cluster_connect_tls), METH_FASTCALL, "Connect multi-seed Valkey Cluster client with TLS/cred_cb."},
    {"cluster_close", py_cluster_close, METH_O, "Close a C Valkey Cluster RDMA client."},
    {"cluster_interrupt", py_cluster_interrupt, METH_O, "Interrupt active node calls on a C Valkey Cluster client."},
    {"cluster_node_count", py_cluster_node_count, METH_O, "Return active cluster node count (masters and replicas)."},
    {"cluster_refresh_slots", py_cluster_refresh_slots, METH_O, "Refresh CLUSTER SLOTS topology."},
    {"cluster_set_retry_policy", FASTCALL_CAST(py_cluster_set_retry_policy), METH_FASTCALL, "Set cluster retry safety policy."},
    {"cluster_set_read_from", FASTCALL_CAST(py_cluster_set_read_from), METH_FASTCALL, "Set cluster ReadFrom routing policy."},
    {"cluster_get_read_from", py_cluster_get_read_from, METH_O, "Get cluster ReadFrom routing policy."},
    {"cluster_set_connections_per_node", FASTCALL_CAST(py_cluster_set_connections_per_node), METH_FASTCALL, "Set cluster per-node connection pool size (1..16)."},
    {"cluster_get_connections_per_node", py_cluster_get_connections_per_node, METH_O, "Get cluster per-node connection pool size."},
    {"cluster_set_topology_refresh_ms", FASTCALL_CAST(py_cluster_set_topology_refresh_ms), METH_FASTCALL, "Enable/disable periodic background cluster topology refresh."},
    {"cluster_batch_exec", FASTCALL_CAST(py_cluster_batch_exec), METH_FASTCALL, "Execute shard-grouped pipelined cluster batch."},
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
    {"sentinel_get_master_tls", FASTCALL_CAST(py_sentinel_get_master_tls), METH_FASTCALL, "Resolve master from Valkey Sentinel with TLS and cred_cb."},
    {"sentinel_get_replicas_tls", FASTCALL_CAST(py_sentinel_get_replicas_tls), METH_FASTCALL, "Resolve online replicas from Valkey Sentinel."},
    {"sentinel_watcher_start", FASTCALL_CAST(py_sentinel_watcher_start), METH_FASTCALL, "Start background live Sentinel watcher."},
    {"sentinel_watcher_stop", py_sentinel_watcher_stop, METH_O, "Stop background live Sentinel watcher."},
    {"sentinel_watcher_generation", py_sentinel_watcher_generation, METH_O, "Get atomic Sentinel watcher topology generation."},
    {"sentinel_watcher_get_master", py_sentinel_watcher_get_master, METH_O, "Get current Sentinel watcher master (host, port)."},
    {"sentinel_watcher_get_replicas", py_sentinel_watcher_get_replicas, METH_O, "Get current Sentinel watcher online replicas."},
    {"sentinel_watcher_refresh", py_sentinel_watcher_refresh, METH_O, "Refresh Sentinel watcher topology synchronously."},
    {NULL, NULL, 0, NULL},
};

static struct PyModuleDef valkey_rdma_module = {
    PyModuleDef_HEAD_INIT,
    "_zettuce_ext",
    "Native CPython METH_FASTCALL extension for Valkey-over-RDMA (statically linked zettuce-c).",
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
    PyModule_AddIntConstant(m, "TLS_VERIFY_FULL", VK_TLS_VERIFY_FULL);
    PyModule_AddIntConstant(m, "TLS_VERIFY_CA", VK_TLS_VERIFY_CA);
    PyModule_AddIntConstant(m, "TLS_VERIFY_NONE", VK_TLS_VERIFY_NONE);
    PyModule_AddIntConstant(m, "TLS_VERSION_DEFAULT", VK_TLS_VERSION_DEFAULT);
    PyModule_AddIntConstant(m, "TLS_VERSION_1_2", VK_TLS_VERSION_1_2);
    PyModule_AddIntConstant(m, "TLS_VERSION_1_3", VK_TLS_VERSION_1_3);
    PyModule_AddIntConstant(m, "READ_FROM_MASTER", VK_READ_FROM_MASTER);
    PyModule_AddIntConstant(m, "READ_FROM_MASTER_PREFERRED", VK_READ_FROM_MASTER_PREFERRED);
    PyModule_AddIntConstant(m, "READ_FROM_REPLICA_PREFERRED", VK_READ_FROM_REPLICA_PREFERRED);
    PyModule_AddIntConstant(m, "READ_FROM_REPLICA", VK_READ_FROM_REPLICA);
    PyModule_AddIntConstant(m, "READ_FROM_ANY", VK_READ_FROM_ANY);
    PyModule_AddIntConstant(m, "READ_FROM_LOWEST_LATENCY", VK_READ_FROM_LOWEST_LATENCY);
    PyModule_AddIntConstant(m, "DEFAULT_RX_LEN", VALKEY_RDMA_DEFAULT_RX_LEN);
    return m;
}
