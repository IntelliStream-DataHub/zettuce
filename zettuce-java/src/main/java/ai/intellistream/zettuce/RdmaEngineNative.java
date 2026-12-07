/*-------------------------------------------------------------------------
 *
 * RdmaEngineNative.java
 *      Java 25 FFM downcall bindings for the C RESP, Batch, Cluster, Pub/Sub,
 *      and Sentinel engines inside libvalkey_rdma_ffm.so.
 *
 * BIG PICTURE
 * -----------
 * Shares the already-loaded native library from RdmaNative.symbolLookup() and
 * binds every high-level C engine entry point once at class-load time.
 *
 * Struct Layouts (LP64, verified by _Static_assert in C headers):
 *   valkey_rdma_reply_t (32 bytes):
 *     0: int32  type
 *     4: uint32 str_len
 *     8: int64  integer
 *    16: ptr    ptr
 *    24: double dbl
 *
 *   valkey_rdma_pubsub_msg_t (48 bytes):
 *     0: int32  kind
 *     4: uint32 channel_len
 *     8: uint32 pattern_len
 *    12: uint32 payload_len
 *    16: ptr    channel_ptr
 *    24: ptr    pattern_ptr
 *    32: ptr    payload_ptr
 *    40: int64  sub_count
 *
 *-------------------------------------------------------------------------
 */
package ai.intellistream.zettuce;

import java.lang.foreign.Arena;
import java.lang.foreign.FunctionDescriptor;
import java.lang.foreign.Linker;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.SymbolLookup;
import java.lang.foreign.ValueLayout;
import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;


/**
 * Java 25 FFM bindings for C-side Valkey RESP, Batch, Cluster, Pub/Sub, and Sentinel engines.
 *
 * @since 8.0
 */
public final class RdmaEngineNative {

    /* valkey_rdma_reply_t constants & offsets */
    public static final long REPLY_SIZE = 32L;

    public static final long REPLY_OFF_TYPE = 0L;

    public static final long REPLY_OFF_LEN = 4L;

    public static final long REPLY_OFF_INT = 8L;

    public static final long REPLY_OFF_PTR = 16L;

    public static final long REPLY_OFF_DBL = 24L;

    public static final int REPLY_NIL = 0;

    public static final int REPLY_STRING = 1;

    public static final int REPLY_INTEGER = 2;

    public static final int REPLY_ERROR = 3;

    public static final int REPLY_DOUBLE = 4;

    public static final int REPLY_BOOL = 5;

    public static final int REPLY_ARRAY = 6;

    public static final int REPLY_MAP = 7;

    public static final int REPLY_PUSH = 8;

    public static final int SET_FLAG_NONE = 0;

    public static final int SET_FLAG_NX = 1;

    public static final int SET_FLAG_XX = 2;

    /* valkey_rdma_pubsub_msg_t constants & offsets */
    public static final long PUBSUB_MSG_SIZE = 48L;

    public static final long PS_OFF_KIND = 0L;

    public static final long PS_OFF_CH_LEN = 4L;

    public static final long PS_OFF_PAT_LEN = 8L;

    public static final long PS_OFF_PAY_LEN = 12L;

    public static final long PS_OFF_CH_PTR = 16L;

    public static final long PS_OFF_PAT_PTR = 24L;

    public static final long PS_OFF_PAY_PTR = 32L;

    public static final long PS_OFF_SUB_CNT = 40L;

    public static final int PUBSUB_MESSAGE = 1;

    public static final int PUBSUB_PMESSAGE = 2;

    public static final int PUBSUB_SUBSCRIBE = 3;

    public static final int PUBSUB_UNSUBSCRIBE = 4;

    public static final int PUBSUB_PSUBSCRIBE = 5;

    public static final int PUBSUB_PUNSUBSCRIBE = 6;

    public static final int PUBSUB_SMESSAGE = 7;

    public static final int PUBSUB_SSUBSCRIBE = 8;

    public static final int PUBSUB_SUNSUBSCRIBE = 9;

    public static final long METRICS_SIZE = 80L;

    /* valkey_rdma_tls_config_t layout (56 bytes, verified by _Static_assert in C) */
    public static final long TLS_CONFIG_SIZE = 56L;

    public static final long TLS_OFF_ENABLED = 0L;

    public static final long TLS_OFF_VERIFY_MODE = 4L;

    public static final long TLS_OFF_MIN_VERSION = 8L;

    public static final long TLS_OFF_CA_FILE = 16L;

    public static final long TLS_OFF_CA_DIR = 24L;

    public static final long TLS_OFF_CLIENT_CERT = 32L;

    public static final long TLS_OFF_CLIENT_KEY = 40L;

    public static final long TLS_OFF_SNI_HOST = 48L;

    /* valkey_rdma_endpoint_t layout (136 bytes, verified by _Static_assert in C) */
    public static final long ENDPOINT_SIZE = 136L;

    public static final long EP_OFF_HOST = 0L;

    public static final long EP_OFF_PORT = 128L;

    public static final long EP_OFF_FLAGS = 132L;

    private static final FunctionDescriptor CRED_CB_DESC = FunctionDescriptor.of(ValueLayout.JAVA_INT,
            ValueLayout.ADDRESS, ValueLayout.ADDRESS, ValueLayout.JAVA_INT, ValueLayout.ADDRESS,
            ValueLayout.ADDRESS, ValueLayout.JAVA_INT, ValueLayout.ADDRESS);

    private static final MethodHandle MH_CRED_TRAMPOLINE;

    /* Engine lifecycle */
    private static final MethodHandle MH_TLS_IS_AVAILABLE;

    private static final MethodHandle MH_ENG_CONNECT_EX;

    private static final MethodHandle MH_ENG_CONNECT_TLS;

    private static final MethodHandle MH_ENG_IS_TLS;

    private static final MethodHandle MH_ENG_SET_CRED_CB;

    private static final MethodHandle MH_ENG_REPLAY_SESSION;

    private static final MethodHandle MH_ENG_RECONNECT;

    private static final MethodHandle MH_ENG_TRANSPORT;

    private static final MethodHandle MH_ENG_IN_TX;

    private static final MethodHandle MH_ENG_HAS_WATCH;

    private static final MethodHandle MH_ENG_CLEAR_TX_STATE;

    private static final MethodHandle MH_ENG_IS_SUBSCRIBED;

    private static final MethodHandle MH_ENG_SESSION_CHANGED;

    private static final MethodHandle MH_ENG_CLEAR_SESSION_CHANGED;

    private static final MethodHandle MH_ENG_SET_AUTH;

    private static final MethodHandle MH_ENG_SET_DB;

    private static final MethodHandle MH_ENG_SET_RESP;

    private static final MethodHandle MH_ENG_SET_NAME;

    private static final MethodHandle MH_ENG_SET_RETRY;

    private static final MethodHandle MH_ENG_GET_METRICS;

    private static final MethodHandle MH_ENG_CLOSE;

    private static final MethodHandle MH_ENG_INTERRUPT;

    private static final MethodHandle MH_ENG_IS_CONNECTED;

    private static final MethodHandle MH_ENG_LAST_ERROR;

    private static final MethodHandle MH_ENG_POLL_PUSH;

    private static final MethodHandle MH_ENG_SEND_PING;

    private static final MethodHandle MH_REPLY_FREE;

    private static final MethodHandle MH_BUFFER_FREE;

    /* Fast single-call C commands */
    private static final MethodHandle MH_CMD_PING;

    private static final MethodHandle MH_CMD_GET;

    private static final MethodHandle MH_CMD_SET;

    private static final MethodHandle MH_CMD_DEL;

    private static final MethodHandle MH_CMD_INCRBY;

    private static final MethodHandle MH_CMD_HGET;

    private static final MethodHandle MH_CMD_HSET;

    private static final MethodHandle MH_CMD_EXEC;

    /* Batch / pipeline */
    private static final MethodHandle MH_BATCH_RESET;

    private static final MethodHandle MH_BATCH_ADD;

    private static final MethodHandle MH_BATCH_ADD_PING;

    private static final MethodHandle MH_BATCH_ADD_GET;

    private static final MethodHandle MH_BATCH_ADD_SET;

    private static final MethodHandle MH_BATCH_EXEC;

    private static final MethodHandle MH_BATCH_PING_EXEC;

    /* Cluster */
    private static final MethodHandle MH_KEY_SLOT;

    private static final MethodHandle MH_CLUSTER_CONNECT_EX;

    private static final MethodHandle MH_CLUSTER_CONNECT_TLS;

    private static final MethodHandle MH_CLUSTER_CLOSE;

    private static final MethodHandle MH_CLUSTER_INTERRUPT;

    private static final MethodHandle MH_CLUSTER_REFRESH;

    private static final MethodHandle MH_CLUSTER_SET_RETRY;

    private static final MethodHandle MH_CLUSTER_SET_READ_FROM;

    private static final MethodHandle MH_CLUSTER_GET_READ_FROM;

    private static final MethodHandle MH_CLUSTER_SET_CONNS_PER_NODE;

    private static final MethodHandle MH_CLUSTER_GET_CONNS_PER_NODE;

    private static final MethodHandle MH_CLUSTER_SET_TOPO_REFRESH_MS;

    private static final MethodHandle MH_CLUSTER_BATCH_CREATE;

    private static final MethodHandle MH_CLUSTER_BATCH_FREE;

    private static final MethodHandle MH_CLUSTER_BATCH_RESET;

    private static final MethodHandle MH_CLUSTER_BATCH_COUNT;

    private static final MethodHandle MH_CLUSTER_BATCH_ADD;

    private static final MethodHandle MH_CLUSTER_BATCH_EXEC;

    private static final MethodHandle MH_CLUSTER_BATCH_FREE_REPLIES;

    private static final MethodHandle MH_CLUSTER_NODE_COUNT;

    private static final MethodHandle MH_CLUSTER_LAST_ERROR;

    private static final MethodHandle MH_CLUSTER_EXEC;

    private static final MethodHandle MH_CLUSTER_GET;

    private static final MethodHandle MH_CLUSTER_SET;

    private static final MethodHandle MH_CLUSTER_DEL;

    private static final MethodHandle MH_CLUSTER_INCRBY;

    /* Pub/Sub & Sentinel */
    private static final MethodHandle MH_PS_SUBSCRIBE;

    private static final MethodHandle MH_PS_PSUBSCRIBE;

    private static final MethodHandle MH_PS_UNSUBSCRIBE;

    private static final MethodHandle MH_PS_PUNSUBSCRIBE;

    private static final MethodHandle MH_PS_SSUBSCRIBE;

    private static final MethodHandle MH_PS_SUNSUBSCRIBE;

    private static final MethodHandle MH_PS_PUBLISH;

    private static final MethodHandle MH_PS_SPUBLISH;

    private static final MethodHandle MH_PS_POLL;

    private static final MethodHandle MH_SENTINEL_GET_MASTER;

    private static final MethodHandle MH_SENTINEL_GET_MASTER_EX;

    private static final MethodHandle MH_SENTINEL_GET_MASTER_TLS;

    private static final MethodHandle MH_SENTINEL_GET_REPLICAS_TLS;

    private static final MethodHandle MH_SENTINEL_WATCHER_START;

    private static final MethodHandle MH_SENTINEL_WATCHER_STOP;

    private static final MethodHandle MH_SENTINEL_WATCHER_GEN;

    private static final MethodHandle MH_SENTINEL_WATCHER_GET_MASTER;

    private static final MethodHandle MH_SENTINEL_WATCHER_GET_REPLICAS;

    private static final MethodHandle MH_SENTINEL_WATCHER_REFRESH;

    static {
        SymbolLookup lookup = RdmaNative.symbolLookup();
        Linker linker = Linker.nativeLinker();
        Linker.Option critical = Linker.Option.critical(false);

        try {
            MH_CRED_TRAMPOLINE = MethodHandles.lookup().findStatic(RdmaEngineNative.class, "invokeCredentialsProvider",
                    MethodType.methodType(int.class, CredentialsProvider.class, MemorySegment.class, MemorySegment.class,
                            int.class, MemorySegment.class, MemorySegment.class, int.class, MemorySegment.class));
        } catch (ReflectiveOperationException e) {
            throw new ExceptionInInitializerError(e);
        }

        MH_TLS_IS_AVAILABLE = bind(linker, lookup, "valkey_rdma_tls_is_available",
                FunctionDescriptor.of(ValueLayout.JAVA_INT));
        MH_ENG_CONNECT_EX = bind(linker, lookup, "valkey_rdma_engine_connect_ex",
                FunctionDescriptor.of(ValueLayout.ADDRESS, ValueLayout.ADDRESS, ValueLayout.JAVA_INT, ValueLayout.ADDRESS,
                        ValueLayout.JAVA_INT, ValueLayout.JAVA_INT, ValueLayout.JAVA_INT, ValueLayout.JAVA_INT,
                        ValueLayout.JAVA_INT, ValueLayout.JAVA_INT, ValueLayout.JAVA_INT, ValueLayout.ADDRESS,
                        ValueLayout.JAVA_INT));
        MH_ENG_CONNECT_TLS = bind(linker, lookup, "valkey_rdma_engine_connect_tls",
                FunctionDescriptor.of(ValueLayout.ADDRESS, ValueLayout.ADDRESS, ValueLayout.JAVA_INT, ValueLayout.ADDRESS,
                        ValueLayout.JAVA_INT, ValueLayout.JAVA_INT, ValueLayout.JAVA_INT, ValueLayout.JAVA_INT,
                        ValueLayout.JAVA_INT, ValueLayout.JAVA_INT, ValueLayout.JAVA_INT, ValueLayout.ADDRESS,
                        ValueLayout.ADDRESS, ValueLayout.JAVA_INT));
        MH_ENG_IS_TLS = bind(linker, lookup, "valkey_rdma_engine_is_tls",
                FunctionDescriptor.of(ValueLayout.JAVA_INT, ValueLayout.ADDRESS), critical);
        MH_ENG_SET_CRED_CB = bind(linker, lookup, "valkey_rdma_engine_set_cred_cb",
                FunctionDescriptor.of(ValueLayout.JAVA_INT, ValueLayout.ADDRESS, ValueLayout.ADDRESS, ValueLayout.ADDRESS));
        MH_ENG_REPLAY_SESSION = bind(linker, lookup, "valkey_rdma_engine_replay_session",
                FunctionDescriptor.of(ValueLayout.JAVA_INT, ValueLayout.ADDRESS));
        MH_ENG_RECONNECT = bind(linker, lookup, "valkey_rdma_engine_reconnect",
                FunctionDescriptor.of(ValueLayout.JAVA_INT, ValueLayout.ADDRESS));
        MH_ENG_TRANSPORT = bind(linker, lookup, "valkey_rdma_engine_transport",
                FunctionDescriptor.of(ValueLayout.JAVA_INT, ValueLayout.ADDRESS), critical);
        MH_ENG_IN_TX = bind(linker, lookup, "valkey_rdma_engine_in_transaction",
                FunctionDescriptor.of(ValueLayout.JAVA_INT, ValueLayout.ADDRESS), critical);
        MH_ENG_HAS_WATCH = bind(linker, lookup, "valkey_rdma_engine_has_watch",
                FunctionDescriptor.of(ValueLayout.JAVA_INT, ValueLayout.ADDRESS), critical);
        MH_ENG_CLEAR_TX_STATE = bind(linker, lookup, "valkey_rdma_engine_clear_tx_state",
                FunctionDescriptor.ofVoid(ValueLayout.ADDRESS));
        MH_ENG_IS_SUBSCRIBED = bind(linker, lookup, "valkey_rdma_engine_is_subscribed",
                FunctionDescriptor.of(ValueLayout.JAVA_INT, ValueLayout.ADDRESS), critical);
        MH_ENG_SESSION_CHANGED = bind(linker, lookup, "valkey_rdma_engine_session_changed",
                FunctionDescriptor.of(ValueLayout.JAVA_INT, ValueLayout.ADDRESS), critical);
        MH_ENG_CLEAR_SESSION_CHANGED = bind(linker, lookup, "valkey_rdma_engine_clear_session_changed",
                FunctionDescriptor.ofVoid(ValueLayout.ADDRESS), critical);
        MH_ENG_SET_AUTH = bind(linker, lookup, "valkey_rdma_engine_set_auth",
                FunctionDescriptor.of(ValueLayout.JAVA_INT, ValueLayout.ADDRESS, ValueLayout.ADDRESS, ValueLayout.ADDRESS));
        MH_ENG_SET_DB = bind(linker, lookup, "valkey_rdma_engine_set_db",
                FunctionDescriptor.of(ValueLayout.JAVA_INT, ValueLayout.ADDRESS, ValueLayout.JAVA_INT));
        MH_ENG_SET_RESP = bind(linker, lookup, "valkey_rdma_engine_set_resp_version",
                FunctionDescriptor.of(ValueLayout.JAVA_INT, ValueLayout.ADDRESS, ValueLayout.JAVA_INT));
        MH_ENG_SET_NAME = bind(linker, lookup, "valkey_rdma_engine_set_client_name",
                FunctionDescriptor.of(ValueLayout.JAVA_INT, ValueLayout.ADDRESS, ValueLayout.ADDRESS));
        MH_ENG_SET_RETRY = bind(linker, lookup, "valkey_rdma_engine_set_retry_policy",
                FunctionDescriptor.of(ValueLayout.JAVA_INT, ValueLayout.ADDRESS, ValueLayout.JAVA_INT, ValueLayout.JAVA_INT,
                        ValueLayout.JAVA_INT));
        MH_ENG_GET_METRICS = bind(linker, lookup, "valkey_rdma_engine_get_metrics",
                FunctionDescriptor.of(ValueLayout.JAVA_INT, ValueLayout.ADDRESS, ValueLayout.ADDRESS));
        MH_ENG_CLOSE = bind(linker, lookup, "valkey_rdma_engine_close", FunctionDescriptor.ofVoid(ValueLayout.ADDRESS));
        MH_ENG_INTERRUPT = bind(linker, lookup, "valkey_rdma_engine_interrupt",
                FunctionDescriptor.ofVoid(ValueLayout.ADDRESS));
        MH_ENG_IS_CONNECTED = bind(linker, lookup, "valkey_rdma_engine_is_connected",
                FunctionDescriptor.of(ValueLayout.JAVA_INT, ValueLayout.ADDRESS), critical);
        MH_ENG_LAST_ERROR = bind(linker, lookup, "valkey_rdma_engine_last_error",
                FunctionDescriptor.of(ValueLayout.ADDRESS, ValueLayout.ADDRESS));
        MH_REPLY_FREE = bind(linker, lookup, "valkey_rdma_reply_free",
                FunctionDescriptor.ofVoid(ValueLayout.ADDRESS));
        MH_BUFFER_FREE = bind(linker, lookup, "valkey_rdma_buffer_free",
                FunctionDescriptor.ofVoid(ValueLayout.ADDRESS));

        MH_CMD_PING = bind(linker, lookup, "valkey_rdma_cmd_ping",
                FunctionDescriptor.of(ValueLayout.JAVA_INT, ValueLayout.ADDRESS));
        MH_CMD_GET = bind(linker, lookup, "valkey_rdma_cmd_get", FunctionDescriptor.of(ValueLayout.JAVA_INT,
                ValueLayout.ADDRESS, ValueLayout.ADDRESS, ValueLayout.JAVA_INT, ValueLayout.ADDRESS, ValueLayout.ADDRESS));
        MH_CMD_SET = bind(linker, lookup, "valkey_rdma_cmd_set",
                FunctionDescriptor.of(ValueLayout.JAVA_INT, ValueLayout.ADDRESS, ValueLayout.ADDRESS, ValueLayout.JAVA_INT,
                        ValueLayout.ADDRESS, ValueLayout.JAVA_INT, ValueLayout.JAVA_LONG, ValueLayout.JAVA_INT));
        MH_CMD_DEL = bind(linker, lookup, "valkey_rdma_cmd_del",
                FunctionDescriptor.of(ValueLayout.JAVA_INT, ValueLayout.ADDRESS, ValueLayout.ADDRESS, ValueLayout.JAVA_INT));
        MH_CMD_INCRBY = bind(linker, lookup, "valkey_rdma_cmd_incrby", FunctionDescriptor.of(ValueLayout.JAVA_INT,
                ValueLayout.ADDRESS, ValueLayout.ADDRESS, ValueLayout.JAVA_INT, ValueLayout.JAVA_LONG, ValueLayout.ADDRESS));
        MH_CMD_HGET = bind(linker, lookup, "valkey_rdma_cmd_hget",
                FunctionDescriptor.of(ValueLayout.JAVA_INT, ValueLayout.ADDRESS, ValueLayout.ADDRESS, ValueLayout.JAVA_INT,
                        ValueLayout.ADDRESS, ValueLayout.JAVA_INT, ValueLayout.ADDRESS, ValueLayout.ADDRESS));
        MH_CMD_HSET = bind(linker, lookup, "valkey_rdma_cmd_hset",
                FunctionDescriptor.of(ValueLayout.JAVA_INT, ValueLayout.ADDRESS, ValueLayout.ADDRESS, ValueLayout.JAVA_INT,
                        ValueLayout.ADDRESS, ValueLayout.JAVA_INT, ValueLayout.ADDRESS, ValueLayout.JAVA_INT));
        MH_CMD_EXEC = bind(linker, lookup, "valkey_rdma_cmd_exec", FunctionDescriptor.of(ValueLayout.JAVA_INT,
                ValueLayout.ADDRESS, ValueLayout.JAVA_INT, ValueLayout.ADDRESS, ValueLayout.ADDRESS, ValueLayout.ADDRESS));
        MH_ENG_POLL_PUSH = bind(linker, lookup, "valkey_rdma_engine_poll_push",
                FunctionDescriptor.of(ValueLayout.JAVA_INT, ValueLayout.ADDRESS, ValueLayout.JAVA_INT, ValueLayout.ADDRESS));
        MH_ENG_SEND_PING = bind(linker, lookup, "valkey_rdma_engine_send_ping",
                FunctionDescriptor.of(ValueLayout.JAVA_INT, ValueLayout.ADDRESS));

        MH_BATCH_RESET = bind(linker, lookup, "valkey_rdma_batch_reset", FunctionDescriptor.ofVoid(ValueLayout.ADDRESS));
        MH_BATCH_ADD = bind(linker, lookup, "valkey_rdma_batch_add", FunctionDescriptor.of(ValueLayout.JAVA_INT,
                ValueLayout.ADDRESS, ValueLayout.JAVA_INT, ValueLayout.ADDRESS, ValueLayout.ADDRESS));
        MH_BATCH_ADD_PING = bind(linker, lookup, "valkey_rdma_batch_add_ping",
                FunctionDescriptor.of(ValueLayout.JAVA_INT, ValueLayout.ADDRESS));
        MH_BATCH_ADD_GET = bind(linker, lookup, "valkey_rdma_batch_add_get",
                FunctionDescriptor.of(ValueLayout.JAVA_INT, ValueLayout.ADDRESS, ValueLayout.ADDRESS, ValueLayout.JAVA_INT));
        MH_BATCH_ADD_SET = bind(linker, lookup, "valkey_rdma_batch_add_set", FunctionDescriptor.of(ValueLayout.JAVA_INT,
                ValueLayout.ADDRESS, ValueLayout.ADDRESS, ValueLayout.JAVA_INT, ValueLayout.ADDRESS, ValueLayout.JAVA_INT));
        MH_BATCH_EXEC = bind(linker, lookup, "valkey_rdma_batch_exec",
                FunctionDescriptor.of(ValueLayout.JAVA_INT, ValueLayout.ADDRESS, ValueLayout.ADDRESS, ValueLayout.JAVA_INT));
        MH_BATCH_PING_EXEC = bind(linker, lookup, "valkey_rdma_batch_ping_exec",
                FunctionDescriptor.of(ValueLayout.JAVA_INT, ValueLayout.ADDRESS, ValueLayout.JAVA_INT));

        MH_KEY_SLOT = bind(linker, lookup, "valkey_rdma_key_slot",
                FunctionDescriptor.of(ValueLayout.JAVA_SHORT, ValueLayout.ADDRESS, ValueLayout.JAVA_INT), critical);
        MH_CLUSTER_CONNECT_EX = bind(linker, lookup, "valkey_rdma_cluster_connect_ex",
                FunctionDescriptor.of(ValueLayout.ADDRESS, ValueLayout.ADDRESS, ValueLayout.JAVA_INT, ValueLayout.JAVA_INT,
                        ValueLayout.JAVA_INT, ValueLayout.JAVA_INT, ValueLayout.JAVA_INT, ValueLayout.JAVA_INT,
                        ValueLayout.JAVA_INT, ValueLayout.ADDRESS, ValueLayout.ADDRESS, ValueLayout.ADDRESS,
                        ValueLayout.JAVA_INT));
        MH_CLUSTER_CONNECT_TLS = bind(linker, lookup, "valkey_rdma_cluster_connect_tls",
                FunctionDescriptor.of(ValueLayout.ADDRESS, ValueLayout.ADDRESS, ValueLayout.JAVA_INT, ValueLayout.JAVA_INT,
                        ValueLayout.JAVA_INT, ValueLayout.JAVA_INT, ValueLayout.JAVA_INT, ValueLayout.JAVA_INT,
                        ValueLayout.JAVA_INT, ValueLayout.ADDRESS, ValueLayout.ADDRESS, ValueLayout.ADDRESS,
                        ValueLayout.ADDRESS, ValueLayout.ADDRESS, ValueLayout.ADDRESS, ValueLayout.JAVA_INT));
        MH_CLUSTER_CLOSE = bind(linker, lookup, "valkey_rdma_cluster_close", FunctionDescriptor.ofVoid(ValueLayout.ADDRESS));
        MH_CLUSTER_INTERRUPT = bind(linker, lookup, "valkey_rdma_cluster_interrupt",
                FunctionDescriptor.ofVoid(ValueLayout.ADDRESS));
        MH_CLUSTER_REFRESH = bind(linker, lookup, "valkey_rdma_cluster_refresh_slots",
                FunctionDescriptor.of(ValueLayout.JAVA_INT, ValueLayout.ADDRESS));
        MH_CLUSTER_SET_RETRY = bind(linker, lookup, "valkey_rdma_cluster_set_retry_policy",
                FunctionDescriptor.of(ValueLayout.JAVA_INT, ValueLayout.ADDRESS, ValueLayout.JAVA_INT));
        MH_CLUSTER_SET_READ_FROM = bind(linker, lookup, "valkey_rdma_cluster_set_read_from",
                FunctionDescriptor.of(ValueLayout.JAVA_INT, ValueLayout.ADDRESS, ValueLayout.JAVA_INT));
        MH_CLUSTER_GET_READ_FROM = bind(linker, lookup, "valkey_rdma_cluster_get_read_from",
                FunctionDescriptor.of(ValueLayout.JAVA_INT, ValueLayout.ADDRESS), critical);
        MH_CLUSTER_SET_CONNS_PER_NODE = bind(linker, lookup, "valkey_rdma_cluster_set_connections_per_node",
                FunctionDescriptor.of(ValueLayout.JAVA_INT, ValueLayout.ADDRESS, ValueLayout.JAVA_INT));
        MH_CLUSTER_GET_CONNS_PER_NODE = bind(linker, lookup, "valkey_rdma_cluster_get_connections_per_node",
                FunctionDescriptor.of(ValueLayout.JAVA_INT, ValueLayout.ADDRESS), critical);
        MH_CLUSTER_SET_TOPO_REFRESH_MS = bind(linker, lookup, "valkey_rdma_cluster_set_topology_refresh_ms",
                FunctionDescriptor.of(ValueLayout.JAVA_INT, ValueLayout.ADDRESS, ValueLayout.JAVA_INT));
        MH_CLUSTER_BATCH_CREATE = bind(linker, lookup, "valkey_rdma_cluster_batch_create",
                FunctionDescriptor.of(ValueLayout.ADDRESS, ValueLayout.ADDRESS));
        MH_CLUSTER_BATCH_FREE = bind(linker, lookup, "valkey_rdma_cluster_batch_free",
                FunctionDescriptor.ofVoid(ValueLayout.ADDRESS));
        MH_CLUSTER_BATCH_RESET = bind(linker, lookup, "valkey_rdma_cluster_batch_reset",
                FunctionDescriptor.ofVoid(ValueLayout.ADDRESS));
        MH_CLUSTER_BATCH_COUNT = bind(linker, lookup, "valkey_rdma_cluster_batch_count",
                FunctionDescriptor.of(ValueLayout.JAVA_INT, ValueLayout.ADDRESS), critical);
        MH_CLUSTER_BATCH_ADD = bind(linker, lookup, "valkey_rdma_cluster_batch_add",
                FunctionDescriptor.of(ValueLayout.JAVA_INT, ValueLayout.ADDRESS, ValueLayout.ADDRESS, ValueLayout.JAVA_INT,
                        ValueLayout.JAVA_INT, ValueLayout.ADDRESS, ValueLayout.ADDRESS));
        MH_CLUSTER_BATCH_EXEC = bind(linker, lookup, "valkey_rdma_cluster_batch_exec",
                FunctionDescriptor.of(ValueLayout.JAVA_INT, ValueLayout.ADDRESS, ValueLayout.ADDRESS, ValueLayout.JAVA_INT));
        MH_CLUSTER_BATCH_FREE_REPLIES = bind(linker, lookup, "valkey_rdma_cluster_batch_free_replies",
                FunctionDescriptor.ofVoid(ValueLayout.ADDRESS, ValueLayout.JAVA_INT));
        MH_CLUSTER_NODE_COUNT = bind(linker, lookup, "valkey_rdma_cluster_node_count",
                FunctionDescriptor.of(ValueLayout.JAVA_INT, ValueLayout.ADDRESS));
        MH_CLUSTER_LAST_ERROR = bind(linker, lookup, "valkey_rdma_cluster_last_error",
                FunctionDescriptor.of(ValueLayout.ADDRESS, ValueLayout.ADDRESS));
        MH_CLUSTER_EXEC = bind(linker, lookup, "valkey_rdma_cluster_exec",
                FunctionDescriptor.of(ValueLayout.JAVA_INT, ValueLayout.ADDRESS, ValueLayout.ADDRESS, ValueLayout.JAVA_INT,
                        ValueLayout.JAVA_INT, ValueLayout.ADDRESS, ValueLayout.ADDRESS, ValueLayout.ADDRESS));
        MH_CLUSTER_GET = bind(linker, lookup, "valkey_rdma_cluster_get", FunctionDescriptor.of(ValueLayout.JAVA_INT,
                ValueLayout.ADDRESS, ValueLayout.ADDRESS, ValueLayout.JAVA_INT, ValueLayout.ADDRESS, ValueLayout.ADDRESS));
        MH_CLUSTER_SET = bind(linker, lookup, "valkey_rdma_cluster_set",
                FunctionDescriptor.of(ValueLayout.JAVA_INT, ValueLayout.ADDRESS, ValueLayout.ADDRESS, ValueLayout.JAVA_INT,
                        ValueLayout.ADDRESS, ValueLayout.JAVA_INT, ValueLayout.JAVA_LONG, ValueLayout.JAVA_INT));
        MH_CLUSTER_DEL = bind(linker, lookup, "valkey_rdma_cluster_del",
                FunctionDescriptor.of(ValueLayout.JAVA_INT, ValueLayout.ADDRESS, ValueLayout.ADDRESS, ValueLayout.JAVA_INT));
        MH_CLUSTER_INCRBY = bind(linker, lookup, "valkey_rdma_cluster_incrby", FunctionDescriptor.of(ValueLayout.JAVA_INT,
                ValueLayout.ADDRESS, ValueLayout.ADDRESS, ValueLayout.JAVA_INT, ValueLayout.JAVA_LONG, ValueLayout.ADDRESS));

        MH_PS_SUBSCRIBE = bind(linker, lookup, "valkey_rdma_pubsub_subscribe",
                FunctionDescriptor.of(ValueLayout.JAVA_INT, ValueLayout.ADDRESS, ValueLayout.ADDRESS, ValueLayout.JAVA_INT));
        MH_PS_PSUBSCRIBE = bind(linker, lookup, "valkey_rdma_pubsub_psubscribe",
                FunctionDescriptor.of(ValueLayout.JAVA_INT, ValueLayout.ADDRESS, ValueLayout.ADDRESS, ValueLayout.JAVA_INT));
        MH_PS_UNSUBSCRIBE = bind(linker, lookup, "valkey_rdma_pubsub_unsubscribe",
                FunctionDescriptor.of(ValueLayout.JAVA_INT, ValueLayout.ADDRESS, ValueLayout.ADDRESS, ValueLayout.JAVA_INT));
        MH_PS_PUNSUBSCRIBE = bind(linker, lookup, "valkey_rdma_pubsub_punsubscribe",
                FunctionDescriptor.of(ValueLayout.JAVA_INT, ValueLayout.ADDRESS, ValueLayout.ADDRESS, ValueLayout.JAVA_INT));
        MH_PS_SSUBSCRIBE = bind(linker, lookup, "valkey_rdma_pubsub_ssubscribe",
                FunctionDescriptor.of(ValueLayout.JAVA_INT, ValueLayout.ADDRESS, ValueLayout.ADDRESS, ValueLayout.JAVA_INT));
        MH_PS_SUNSUBSCRIBE = bind(linker, lookup, "valkey_rdma_pubsub_sunsubscribe",
                FunctionDescriptor.of(ValueLayout.JAVA_INT, ValueLayout.ADDRESS, ValueLayout.ADDRESS, ValueLayout.JAVA_INT));
        MH_PS_PUBLISH = bind(linker, lookup, "valkey_rdma_pubsub_publish",
                FunctionDescriptor.of(ValueLayout.JAVA_INT, ValueLayout.ADDRESS, ValueLayout.ADDRESS, ValueLayout.JAVA_INT,
                        ValueLayout.ADDRESS, ValueLayout.JAVA_INT, ValueLayout.ADDRESS));
        MH_PS_SPUBLISH = bind(linker, lookup, "valkey_rdma_pubsub_spublish",
                FunctionDescriptor.of(ValueLayout.JAVA_INT, ValueLayout.ADDRESS, ValueLayout.ADDRESS, ValueLayout.JAVA_INT,
                        ValueLayout.ADDRESS, ValueLayout.JAVA_INT, ValueLayout.ADDRESS));
        MH_PS_POLL = bind(linker, lookup, "valkey_rdma_pubsub_poll",
                FunctionDescriptor.of(ValueLayout.JAVA_INT, ValueLayout.ADDRESS, ValueLayout.JAVA_INT, ValueLayout.ADDRESS));
        MH_SENTINEL_GET_MASTER = bind(linker, lookup, "valkey_rdma_sentinel_get_master",
                FunctionDescriptor.of(ValueLayout.JAVA_INT, ValueLayout.ADDRESS, ValueLayout.JAVA_INT, ValueLayout.ADDRESS,
                        ValueLayout.JAVA_INT, ValueLayout.ADDRESS, ValueLayout.JAVA_INT, ValueLayout.ADDRESS,
                        ValueLayout.ADDRESS, ValueLayout.JAVA_INT));
        MH_SENTINEL_GET_MASTER_EX = bind(linker, lookup, "valkey_rdma_sentinel_get_master_ex",
                FunctionDescriptor.of(ValueLayout.JAVA_INT, ValueLayout.ADDRESS, ValueLayout.JAVA_INT, ValueLayout.ADDRESS,
                        ValueLayout.JAVA_INT, ValueLayout.JAVA_INT, ValueLayout.ADDRESS, ValueLayout.ADDRESS,
                        ValueLayout.ADDRESS, ValueLayout.JAVA_INT, ValueLayout.ADDRESS,
                        ValueLayout.ADDRESS, ValueLayout.JAVA_INT));
        MH_SENTINEL_GET_MASTER_TLS = bind(linker, lookup, "valkey_rdma_sentinel_get_master_tls",
                FunctionDescriptor.of(ValueLayout.JAVA_INT, ValueLayout.ADDRESS, ValueLayout.JAVA_INT, ValueLayout.ADDRESS,
                        ValueLayout.JAVA_INT, ValueLayout.JAVA_INT, ValueLayout.ADDRESS, ValueLayout.ADDRESS,
                        ValueLayout.ADDRESS, ValueLayout.ADDRESS, ValueLayout.ADDRESS,
                        ValueLayout.ADDRESS, ValueLayout.JAVA_INT, ValueLayout.ADDRESS,
                        ValueLayout.ADDRESS, ValueLayout.JAVA_INT));
        MH_SENTINEL_GET_REPLICAS_TLS = bind(linker, lookup, "valkey_rdma_sentinel_get_replicas_tls",
                FunctionDescriptor.of(ValueLayout.JAVA_INT, ValueLayout.ADDRESS, ValueLayout.JAVA_INT, ValueLayout.ADDRESS,
                        ValueLayout.JAVA_INT, ValueLayout.JAVA_INT, ValueLayout.ADDRESS, ValueLayout.ADDRESS,
                        ValueLayout.ADDRESS, ValueLayout.ADDRESS, ValueLayout.ADDRESS,
                        ValueLayout.ADDRESS, ValueLayout.JAVA_INT, ValueLayout.ADDRESS, ValueLayout.JAVA_INT));
        MH_SENTINEL_WATCHER_START = bind(linker, lookup, "valkey_rdma_sentinel_watcher_start",
                FunctionDescriptor.of(ValueLayout.ADDRESS, ValueLayout.ADDRESS, ValueLayout.ADDRESS, ValueLayout.JAVA_INT,
                        ValueLayout.JAVA_INT, ValueLayout.JAVA_INT, ValueLayout.JAVA_INT, ValueLayout.ADDRESS,
                        ValueLayout.ADDRESS, ValueLayout.ADDRESS, ValueLayout.ADDRESS, ValueLayout.ADDRESS,
                        ValueLayout.ADDRESS, ValueLayout.JAVA_INT));
        MH_SENTINEL_WATCHER_STOP = bind(linker, lookup, "valkey_rdma_sentinel_watcher_stop",
                FunctionDescriptor.ofVoid(ValueLayout.ADDRESS));
        MH_SENTINEL_WATCHER_GEN = bind(linker, lookup, "valkey_rdma_sentinel_watcher_generation",
                FunctionDescriptor.of(ValueLayout.JAVA_LONG, ValueLayout.ADDRESS), critical);
        MH_SENTINEL_WATCHER_GET_MASTER = bind(linker, lookup, "valkey_rdma_sentinel_watcher_get_master",
                FunctionDescriptor.of(ValueLayout.JAVA_INT, ValueLayout.ADDRESS, ValueLayout.ADDRESS, ValueLayout.JAVA_INT,
                        ValueLayout.ADDRESS));
        MH_SENTINEL_WATCHER_GET_REPLICAS = bind(linker, lookup, "valkey_rdma_sentinel_watcher_get_replicas",
                FunctionDescriptor.of(ValueLayout.JAVA_INT, ValueLayout.ADDRESS, ValueLayout.ADDRESS, ValueLayout.JAVA_INT));
        MH_SENTINEL_WATCHER_REFRESH = bind(linker, lookup, "valkey_rdma_sentinel_watcher_refresh",
                FunctionDescriptor.of(ValueLayout.JAVA_INT, ValueLayout.ADDRESS));
    }

    private RdmaEngineNative() {
    }

    private static MethodHandle bind(Linker linker, SymbolLookup lookup, String name, FunctionDescriptor desc,
            Linker.Option... opts) {
        MemorySegment sym = lookup.find(name).orElseThrow(() -> new UnsatisfiedLinkError("Missing C engine symbol: " + name));
        return linker.downcallHandle(sym, desc, opts);
    }

    private static MemorySegment allocateCStringNoNul(Arena arena, String value, String fieldName) {
        if (value.indexOf('\0') >= 0) {
            throw new IllegalArgumentException(fieldName + " must not contain NUL bytes");
        }
        return arena.allocateFrom(value);
    }

    private static int invokeCredentialsProvider(CredentialsProvider provider, MemorySegment ctx, MemorySegment userBuf,
            int userCap, MemorySegment userLenPtr, MemorySegment passBuf, int passCap, MemorySegment passLenPtr) {
        try {
            Credentials creds = provider.resolve();
            if (creds == null) {
                return -1;
            }
            String user = creds.username();
            String pass = creds.password();
            if (user != null && !user.isEmpty()) {
                byte[] ub = user.getBytes(StandardCharsets.UTF_8);
                if (ub.length >= userCap) {
                    return -1;
                }
                MemorySegment dst = userBuf.reinterpret(userCap);
                MemorySegment.copy(ub, 0, dst, ValueLayout.JAVA_BYTE, 0, ub.length);
                dst.set(ValueLayout.JAVA_BYTE, ub.length, (byte) 0);
                userLenPtr.reinterpret(4).set(ValueLayout.JAVA_INT, 0, ub.length);
            } else {
                userLenPtr.reinterpret(4).set(ValueLayout.JAVA_INT, 0, 0);
            }
            if (pass != null && !pass.isEmpty()) {
                byte[] pb = pass.getBytes(StandardCharsets.UTF_8);
                if (pb.length >= passCap) {
                    return -1;
                }
                MemorySegment dst = passBuf.reinterpret(passCap);
                MemorySegment.copy(pb, 0, dst, ValueLayout.JAVA_BYTE, 0, pb.length);
                dst.set(ValueLayout.JAVA_BYTE, pb.length, (byte) 0);
                passLenPtr.reinterpret(4).set(ValueLayout.JAVA_INT, 0, pb.length);
            } else {
                passLenPtr.reinterpret(4).set(ValueLayout.JAVA_INT, 0, 0);
            }
            return 0;
        } catch (Throwable t) {
            return -1;
        }
    }

    public static MemorySegment createCredUpcall(Arena arena, CredentialsProvider provider) {
        if (provider == null) {
            return MemorySegment.NULL;
        }
        MethodHandle bound = MH_CRED_TRAMPOLINE.bindTo(provider);
        return Linker.nativeLinker().upcallStub(bound, CRED_CB_DESC, arena);
    }

    private static MemorySegment allocateTlsConfig(Arena arena, TlsOptions tls) {
        if (tls == null || !tls.isEnabled()) {
            return MemorySegment.NULL;
        }
        MemorySegment seg = arena.allocate(TLS_CONFIG_SIZE, 8L);
        seg.fill((byte) 0);
        seg.set(ValueLayout.JAVA_INT, TLS_OFF_ENABLED, 1);
        seg.set(ValueLayout.JAVA_INT, TLS_OFF_VERIFY_MODE, tls.getVerifyMode().code());
        seg.set(ValueLayout.JAVA_INT, TLS_OFF_MIN_VERSION, tls.getMinVersion().code());
        seg.set(ValueLayout.ADDRESS, TLS_OFF_CA_FILE, tls.getCaCertFile() != null
                ? allocateCStringNoNul(arena, tls.getCaCertFile(), "caCertFile")
                : MemorySegment.NULL);
        seg.set(ValueLayout.ADDRESS, TLS_OFF_CA_DIR, tls.getCaCertDir() != null
                ? allocateCStringNoNul(arena, tls.getCaCertDir(), "caCertDir")
                : MemorySegment.NULL);
        seg.set(ValueLayout.ADDRESS, TLS_OFF_CLIENT_CERT, tls.getClientCertFile() != null
                ? allocateCStringNoNul(arena, tls.getClientCertFile(), "clientCertFile")
                : MemorySegment.NULL);
        seg.set(ValueLayout.ADDRESS, TLS_OFF_CLIENT_KEY, tls.getClientKeyFile() != null
                ? allocateCStringNoNul(arena, tls.getClientKeyFile(), "clientKeyFile")
                : MemorySegment.NULL);
        seg.set(ValueLayout.ADDRESS, TLS_OFF_SNI_HOST, tls.getSniHost() != null
                ? allocateCStringNoNul(arena, tls.getSniHost(), "sniHost")
                : MemorySegment.NULL);
        return seg;
    }

    public static boolean tlsIsAvailable() {
        try {
            return ((int) MH_TLS_IS_AVAILABLE.invokeExact()) != 0;
        } catch (Throwable t) {
            return false;
        }
    }

    public static MemorySegment engineConnect(String host, int port, RdmaConnectionOptions opts) {
        return engineConnect(host, port, opts, null);
    }

    public static MemorySegment engineConnect(String host, int port, RdmaConnectionOptions opts, Arena upcallArena) {
        TlsOptions tls = opts.getTlsOptions();
        boolean tlsEnabled = tls != null && tls.isEnabled();
        RdmaConnectionOptions.Transport effectiveTransport = opts.getTransport();
        int effectivePort = port;
        if (tlsEnabled) {
            if (effectiveTransport == RdmaConnectionOptions.Transport.RDMA
                    || effectiveTransport == RdmaConnectionOptions.Transport.UNIX) {
                throw new RdmaException("TLS is only supported over TCP transport (cleartext RDMA/UNIX downgrade refused)");
            }
            if (effectiveTransport == RdmaConnectionOptions.Transport.AUTO) {
                effectiveTransport = RdmaConnectionOptions.Transport.TCP;
                effectivePort = opts.getTcpFallbackPort() > 0 ? opts.getTcpFallbackPort() : port;
            }
        } else if (!RdmaNative.isRdmaAvailable()) {
            if (effectiveTransport == RdmaConnectionOptions.Transport.RDMA) {
                throw new RdmaException("Zettuce RDMA connect failed (" + host + ":" + port
                        + "): RDMA runtime libraries are not available", RdmaNative.unavailabilityCause());
            }
            if (effectiveTransport == RdmaConnectionOptions.Transport.AUTO) {
                effectiveTransport = RdmaConnectionOptions.Transport.TCP;
                effectivePort = opts.getTcpFallbackPort() > 0 ? opts.getTcpFallbackPort() : port;
            }
        }
        try (Arena arena = Arena.ofConfined()) {
            MemorySegment h = allocateCStringNoNul(arena, host, "host");
            MemorySegment src = opts.getSourceAddress() != null
                    ? allocateCStringNoNul(arena, opts.getSourceAddress(), "sourceAddress")
                    : MemorySegment.NULL;
            // Validate session C strings before opening a socket (SE-6).
            MemorySegment u = (opts.getUsername() != null && opts.getPassword() != null && !opts.getPassword().isEmpty())
                    ? allocateCStringNoNul(arena, opts.getUsername(), "username")
                    : MemorySegment.NULL;
            MemorySegment p = (opts.getPassword() != null && !opts.getPassword().isEmpty())
                    ? allocateCStringNoNul(arena, opts.getPassword(), "password")
                    : MemorySegment.NULL;
            MemorySegment cn = (opts.getClientName() != null && !opts.getClientName().isEmpty())
                    ? allocateCStringNoNul(arena, opts.getClientName(), "clientName")
                    : MemorySegment.NULL;
            MemorySegment tlsSeg = allocateTlsConfig(arena, tls);
            MemorySegment err = arena.allocate(256);
            MemorySegment eng;
            if (tlsEnabled) {
                eng = (MemorySegment) MH_ENG_CONNECT_TLS.invokeExact(h, effectivePort, src, opts.getRxBufferSize(),
                        Math.toIntExact(opts.getConnectTimeout().toMillis()), Math.toIntExact(opts.getIoTimeout().toMillis()),
                        opts.isBusyPoll() ? 1 : 0, opts.getSpinMicros(), effectiveTransport.code(), opts.getTcpFallbackPort(),
                        tlsSeg, err, 256);
            } else {
                eng = (MemorySegment) MH_ENG_CONNECT_EX.invokeExact(h, effectivePort, src, opts.getRxBufferSize(),
                        Math.toIntExact(opts.getConnectTimeout().toMillis()), Math.toIntExact(opts.getIoTimeout().toMillis()),
                        opts.isBusyPoll() ? 1 : 0, opts.getSpinMicros(), effectiveTransport.code(), opts.getTcpFallbackPort(),
                        err, 256);
            }
            if (eng.equals(MemorySegment.NULL)) {
                throw new RdmaException("Zettuce engine connect failed (" + host + ":" + effectivePort + "): " + err.getString(0));
            }
            try {
                int ignored = (int) MH_ENG_SET_RETRY.invokeExact(eng, opts.getRetryPolicy().code(), opts.getMaxRetries(),
                        Math.toIntExact(opts.getRetryBackoff().toMillis()));
                if (opts.getRespVersion() == 3) {
                    ignored = (int) MH_ENG_SET_RESP.invokeExact(eng, 3);
                }
                if (opts.getCredentialsProvider() != null) {
                    if (upcallArena == null) {
                        throw new IllegalStateException("upcallArena is required when credentialsProvider is configured");
                    }
                    MemorySegment stub = createCredUpcall(upcallArena, opts.getCredentialsProvider());
                    ignored = (int) MH_ENG_SET_CRED_CB.invokeExact(eng, stub, MemorySegment.NULL);
                } else if (!p.equals(MemorySegment.NULL)) {
                    ignored = (int) MH_ENG_SET_AUTH.invokeExact(eng, u, p);
                }
                if (opts.getDatabase() > 0) {
                    ignored = (int) MH_ENG_SET_DB.invokeExact(eng, opts.getDatabase());
                }
                if (!cn.equals(MemorySegment.NULL)) {
                    ignored = (int) MH_ENG_SET_NAME.invokeExact(eng, cn);
                }
                if (ignored < 0) {
                    throw new RdmaException("Failed to configure session options");
                }
            } catch (Throwable cfgErr) {
                engineClose(eng);
                throw cfgErr;
            }
            return eng;
        } catch (IllegalArgumentException | RdmaException e) {
            throw e;
        } catch (Throwable t) {
            throw new RdmaException("Zettuce engine connect error", t);
        }
    }

    public static boolean engineIsTls(MemorySegment eng) {
        if (eng == null || eng.equals(MemorySegment.NULL)) {
            return false;
        }
        try {
            return ((int) MH_ENG_IS_TLS.invokeExact(eng)) != 0;
        } catch (Throwable t) {
            throw new RdmaException("engineIsTls error", t);
        }
    }

    public static void engineReplaySession(MemorySegment eng) {
        try {
            int rc = (int) MH_ENG_REPLAY_SESSION.invokeExact(eng);
            if (rc != RdmaNative.OK) {
                throw new RdmaException("Zettuce session replay failed: " + engineLastError(eng));
            }
        } catch (RdmaException e) {
            throw e;
        } catch (Throwable t) {
            throw new RdmaException("Zettuce session replay error", t);
        }
    }

    public static void engineReconnect(MemorySegment eng) {
        try {
            int rc = (int) MH_ENG_RECONNECT.invokeExact(eng);
            if (rc != RdmaNative.OK) {
                throw new RdmaException("Zettuce reconnect failed: " + engineLastError(eng));
            }
        } catch (RdmaException e) {
            throw e;
        } catch (Throwable t) {
            throw new RdmaException("Zettuce reconnect error", t);
        }
    }

    public static int engineTransport(MemorySegment eng) {
        if (eng == null || eng.equals(MemorySegment.NULL)) {
            return -1;
        }
        try {
            return (int) MH_ENG_TRANSPORT.invokeExact(eng);
        } catch (Throwable t) {
            throw new RdmaException("engineTransport error", t);
        }
    }

    public static boolean engineInTransaction(MemorySegment eng) {
        if (eng == null || eng.equals(MemorySegment.NULL)) {
            return false;
        }
        try {
            return ((int) MH_ENG_IN_TX.invokeExact(eng)) != 0;
        } catch (Throwable t) {
            throw new RdmaException("engineInTransaction error", t);
        }
    }

    public static boolean engineHasWatch(MemorySegment eng) {
        if (eng == null || eng.equals(MemorySegment.NULL)) {
            return false;
        }
        try {
            return ((int) MH_ENG_HAS_WATCH.invokeExact(eng)) != 0;
        } catch (Throwable t) {
            throw new RdmaException("engineHasWatch error", t);
        }
    }

    public static void engineClearTxState(MemorySegment eng) {
        if (eng == null || eng.equals(MemorySegment.NULL)) {
            return;
        }
        try {
            MH_ENG_CLEAR_TX_STATE.invokeExact(eng);
        } catch (Throwable t) {
            throw new RdmaException("engineClearTxState error", t);
        }
    }

    public static boolean engineIsSubscribed(MemorySegment eng) {
        if (eng == null || eng.equals(MemorySegment.NULL)) {
            return false;
        }
        try {
            return ((int) MH_ENG_IS_SUBSCRIBED.invokeExact(eng)) != 0;
        } catch (Throwable t) {
            throw new RdmaException("engineIsSubscribed error", t);
        }
    }

    public static boolean engineSessionChanged(MemorySegment eng) {
        if (eng == null || eng.equals(MemorySegment.NULL)) {
            return false;
        }
        try {
            return ((int) MH_ENG_SESSION_CHANGED.invokeExact(eng)) != 0;
        } catch (Throwable t) {
            throw new RdmaException("engineSessionChanged error", t);
        }
    }

    public static void engineClearSessionChanged(MemorySegment eng) {
        if (eng == null || eng.equals(MemorySegment.NULL)) {
            return;
        }
        try {
            MH_ENG_CLEAR_SESSION_CHANGED.invokeExact(eng);
        } catch (Throwable t) {
            throw new RdmaException("engineClearSessionChanged error", t);
        }
    }

    public static void engineGetMetrics(MemorySegment eng, MemorySegment outMetrics) {
        try {
            int rc = (int) MH_ENG_GET_METRICS.invokeExact(eng, outMetrics);
            if (rc != RdmaNative.OK) {
                throw new RdmaException("engineGetMetrics failed");
            }
        } catch (RdmaException e) {
            throw e;
        } catch (Throwable t) {
            throw new RdmaException("engineGetMetrics error", t);
        }
    }

    public static void engineClose(MemorySegment eng) {
        if (eng == null || eng.equals(MemorySegment.NULL)) {
            return;
        }
        try {
            MH_ENG_CLOSE.invokeExact(eng);
        } catch (Throwable t) {
            throw new RdmaException("RDMA engine close error", t);
        }
    }

    public static void engineInterrupt(MemorySegment eng) {
        if (eng == null || eng.equals(MemorySegment.NULL)) {
            return;
        }
        try {
            MH_ENG_INTERRUPT.invokeExact(eng);
        } catch (Throwable t) {
            throw new RdmaException("RDMA engine interrupt error", t);
        }
    }

    public static boolean engineIsConnected(MemorySegment eng) {
        if (eng == null || eng.equals(MemorySegment.NULL)) {
            return false;
        }
        try {
            return ((int) MH_ENG_IS_CONNECTED.invokeExact(eng)) == 1;
        } catch (Throwable t) {
            throw new RdmaException("RDMA engine isConnected error", t);
        }
    }

    public static String engineLastError(MemorySegment eng) {
        try {
            MemorySegment p = (MemorySegment) MH_ENG_LAST_ERROR.invokeExact(eng);
            return p.equals(MemorySegment.NULL) ? "" : p.reinterpret(256).getString(0);
        } catch (Throwable t) {
            return t.getMessage();
        }
    }

    public static int cmdPing(MemorySegment eng) {
        try {
            return (int) MH_CMD_PING.invokeExact(eng);
        } catch (Throwable t) {
            throw new RdmaException("cmdPing error", t);
        }
    }

    public static int cmdGet(MemorySegment eng, MemorySegment key, int keyLen, MemorySegment outPtr, MemorySegment outLen) {
        try {
            return (int) MH_CMD_GET.invokeExact(eng, key, keyLen, outPtr, outLen);
        } catch (Throwable t) {
            throw new RdmaException("cmdGet error", t);
        }
    }

    public static int cmdSet(MemorySegment eng, MemorySegment key, int keyLen, MemorySegment val, int valLen, long pxMs,
            int flags) {
        try {
            return (int) MH_CMD_SET.invokeExact(eng, key, keyLen, val, valLen, pxMs, flags);
        } catch (Throwable t) {
            throw new RdmaException("cmdSet error", t);
        }
    }

    public static int cmdDel(MemorySegment eng, MemorySegment key, int keyLen) {
        try {
            return (int) MH_CMD_DEL.invokeExact(eng, key, keyLen);
        } catch (Throwable t) {
            throw new RdmaException("cmdDel error", t);
        }
    }

    public static int cmdIncrBy(MemorySegment eng, MemorySegment key, int keyLen, long delta, MemorySegment outVal) {
        try {
            return (int) MH_CMD_INCRBY.invokeExact(eng, key, keyLen, delta, outVal);
        } catch (Throwable t) {
            throw new RdmaException("cmdIncrBy error", t);
        }
    }

    public static int cmdHget(MemorySegment eng, MemorySegment key, int keyLen, MemorySegment field, int fieldLen,
            MemorySegment outPtr, MemorySegment outLen) {
        try {
            return (int) MH_CMD_HGET.invokeExact(eng, key, keyLen, field, fieldLen, outPtr, outLen);
        } catch (Throwable t) {
            throw new RdmaException("cmdHget error", t);
        }
    }

    public static int cmdHset(MemorySegment eng, MemorySegment key, int keyLen, MemorySegment field, int fieldLen,
            MemorySegment val, int valLen) {
        try {
            return (int) MH_CMD_HSET.invokeExact(eng, key, keyLen, field, fieldLen, val, valLen);
        } catch (Throwable t) {
            throw new RdmaException("cmdHset error", t);
        }
    }

    public static int cmdExec(MemorySegment eng, int argc, MemorySegment argvPtrs, MemorySegment argvLens,
            MemorySegment outReply) {
        try {
            return (int) MH_CMD_EXEC.invokeExact(eng, argc, argvPtrs, argvLens, outReply);
        } catch (Throwable t) {
            throw new RdmaException("cmdExec error", t);
        }
    }

    public static int enginePollPush(MemorySegment eng, int timeoutMs, MemorySegment outReply) {
        try {
            return (int) MH_ENG_POLL_PUSH.invokeExact(eng, timeoutMs, outReply);
        } catch (Throwable t) {
            throw new RdmaException("enginePollPush error", t);
        }
    }

    public static int engineSendPing(MemorySegment eng) {
        try {
            return (int) MH_ENG_SEND_PING.invokeExact(eng);
        } catch (Throwable t) {
            throw new RdmaException("engineSendPing error", t);
        }
    }

    public static void batchReset(MemorySegment eng) {
        try {
            MH_BATCH_RESET.invokeExact(eng);
        } catch (Throwable t) {
            throw new RdmaException("batchReset error", t);
        }
    }

    public static int batchAdd(MemorySegment eng, int argc, MemorySegment argvPtrs, MemorySegment argvLens) {
        try {
            return (int) MH_BATCH_ADD.invokeExact(eng, argc, argvPtrs, argvLens);
        } catch (Throwable t) {
            throw new RdmaException("batchAdd error", t);
        }
    }

    public static int batchAddPing(MemorySegment eng) {
        try {
            return (int) MH_BATCH_ADD_PING.invokeExact(eng);
        } catch (Throwable t) {
            throw new RdmaException("batchAddPing error", t);
        }
    }

    public static int batchAddGet(MemorySegment eng, MemorySegment key, int keyLen) {
        try {
            return (int) MH_BATCH_ADD_GET.invokeExact(eng, key, keyLen);
        } catch (Throwable t) {
            throw new RdmaException("batchAddGet error", t);
        }
    }

    public static int batchAddSet(MemorySegment eng, MemorySegment key, int keyLen, MemorySegment val, int valLen) {
        try {
            return (int) MH_BATCH_ADD_SET.invokeExact(eng, key, keyLen, val, valLen);
        } catch (Throwable t) {
            throw new RdmaException("batchAddSet error", t);
        }
    }

    public static int batchExec(MemorySegment eng, MemorySegment outReplies, int maxReplies) {
        try {
            return (int) MH_BATCH_EXEC.invokeExact(eng, outReplies, maxReplies);
        } catch (Throwable t) {
            throw new RdmaException("batchExec error", t);
        }
    }

    public static int batchPingExec(MemorySegment eng, int count) {
        try {
            return (int) MH_BATCH_PING_EXEC.invokeExact(eng, count);
        } catch (Throwable t) {
            throw new RdmaException("batchPingExec error", t);
        }
    }

    public static int keySlot(MemorySegment key, int keyLen) {
        try {
            return Short.toUnsignedInt((short) MH_KEY_SLOT.invokeExact(key, keyLen));
        } catch (Throwable t) {
            throw new RdmaException("keySlot error", t);
        }
    }

    public static MemorySegment clusterConnect(String host, int port, RdmaConnectionOptions opts) {
        return clusterConnectSeeds(host + ":" + port, opts);
    }

    public static MemorySegment clusterConnectSeeds(String seedEndpoints, RdmaConnectionOptions opts) {
        return clusterConnectSeeds(seedEndpoints, opts, null);
    }

    public static MemorySegment clusterConnectSeeds(String seedEndpoints, RdmaConnectionOptions opts, Arena upcallArena) {
        try (Arena arena = Arena.ofConfined()) {
            MemorySegment seeds = allocateCStringNoNul(arena, seedEndpoints, "seedEndpoints");
            MemorySegment user = opts.getUsername() != null
                    ? allocateCStringNoNul(arena, opts.getUsername(), "username")
                    : MemorySegment.NULL;
            MemorySegment pass = opts.getPassword() != null
                    ? allocateCStringNoNul(arena, opts.getPassword(), "password")
                    : MemorySegment.NULL;
            MemorySegment tlsSeg = allocateTlsConfig(arena, opts.getTlsOptions());
            MemorySegment credStub = MemorySegment.NULL;
            if (opts.getCredentialsProvider() != null) {
                if (upcallArena == null) {
                    throw new IllegalStateException("upcallArena is required when credentialsProvider is configured");
                }
                credStub = createCredUpcall(upcallArena, opts.getCredentialsProvider());
            }
            int topoRefreshMs = 0;
            if (opts.getTopologyRefreshInterval() != null && !opts.getTopologyRefreshInterval().isZero()) {
                long msLong = opts.getTopologyRefreshInterval().toMillis();
                topoRefreshMs = Math.toIntExact(Math.max(1L, msLong));
            }
            MemorySegment err = arena.allocate(256);
            MemorySegment cl;
            if (!tlsSeg.equals(MemorySegment.NULL) || !credStub.equals(MemorySegment.NULL)) {
                cl = (MemorySegment) MH_CLUSTER_CONNECT_TLS.invokeExact(seeds, opts.getRxBufferSize(),
                        Math.toIntExact(opts.getConnectTimeout().toMillis()), Math.toIntExact(opts.getIoTimeout().toMillis()),
                        opts.isBusyPoll() ? 1 : 0, opts.getSpinMicros(), opts.getTransport().code(), opts.getRdmaPortOffset(),
                        user, pass, tlsSeg, credStub, MemorySegment.NULL, err, 256);
            } else {
                cl = (MemorySegment) MH_CLUSTER_CONNECT_EX.invokeExact(seeds, opts.getRxBufferSize(),
                        Math.toIntExact(opts.getConnectTimeout().toMillis()), Math.toIntExact(opts.getIoTimeout().toMillis()),
                        opts.isBusyPoll() ? 1 : 0, opts.getSpinMicros(), opts.getTransport().code(), opts.getRdmaPortOffset(),
                        user, pass, err, 256);
            }
            if (cl.equals(MemorySegment.NULL)) {
                throw new RdmaException("Zettuce cluster connect failed: " + err.getString(0));
            }
            int prc = (int) MH_CLUSTER_SET_RETRY.invokeExact(cl, opts.getRetryPolicy().code());
            if (prc != RdmaNative.OK) {
                clusterClose(cl);
                throw new RdmaException("Zettuce cluster setRetryPolicy failed");
            }
            if (opts.getReadFrom() != null && opts.getReadFrom() != ReadFrom.MASTER) {
                int rfc = (int) MH_CLUSTER_SET_READ_FROM.invokeExact(cl, opts.getReadFrom().code());
                if (rfc != RdmaNative.OK) {
                    clusterClose(cl);
                    throw new RdmaException("Zettuce cluster setReadFrom failed");
                }
            }
            if (opts.getConnectionsPerNode() > 1) {
                int cpc = (int) MH_CLUSTER_SET_CONNS_PER_NODE.invokeExact(cl, opts.getConnectionsPerNode());
                if (cpc != RdmaNative.OK) {
                    clusterClose(cl);
                    throw new RdmaException("Zettuce cluster setConnectionsPerNode failed");
                }
            }
            if (topoRefreshMs > 0) {
                int trc = (int) MH_CLUSTER_SET_TOPO_REFRESH_MS.invokeExact(cl, topoRefreshMs);
                if (trc != RdmaNative.OK) {
                    clusterClose(cl);
                    throw new RdmaException("Zettuce cluster setTopologyRefreshMs failed");
                }
            }
            return cl;
        } catch (IllegalArgumentException | RdmaException e) {
            throw e;
        } catch (Throwable t) {
            throw new RdmaException("Zettuce cluster connect error", t);
        }
    }

    public static void clusterClose(MemorySegment cl) {
        if (cl == null || cl.equals(MemorySegment.NULL)) {
            return;
        }
        try {
            MH_CLUSTER_CLOSE.invokeExact(cl);
        } catch (Throwable t) {
            throw new RdmaException("clusterClose error", t);
        }
    }

    public static void clusterInterrupt(MemorySegment cl) {
        if (cl == null || cl.equals(MemorySegment.NULL)) {
            return;
        }
        try {
            MH_CLUSTER_INTERRUPT.invokeExact(cl);
        } catch (Throwable t) {
            throw new RdmaException("clusterInterrupt error", t);
        }
    }

    public static int clusterRefreshSlots(MemorySegment cl) {
        try {
            return (int) MH_CLUSTER_REFRESH.invokeExact(cl);
        } catch (Throwable t) {
            throw new RdmaException("clusterRefreshSlots error", t);
        }
    }

    public static int clusterNodeCount(MemorySegment cl) {
        try {
            return (int) MH_CLUSTER_NODE_COUNT.invokeExact(cl);
        } catch (Throwable t) {
            throw new RdmaException("clusterNodeCount error", t);
        }
    }

    public static int clusterSetReadFrom(MemorySegment cl, int readFromCode) {
        try {
            return (int) MH_CLUSTER_SET_READ_FROM.invokeExact(cl, readFromCode);
        } catch (Throwable t) {
            throw new RdmaException("clusterSetReadFrom error", t);
        }
    }

    public static int clusterGetReadFrom(MemorySegment cl) {
        try {
            return (int) MH_CLUSTER_GET_READ_FROM.invokeExact(cl);
        } catch (Throwable t) {
            throw new RdmaException("clusterGetReadFrom error", t);
        }
    }

    public static int clusterSetConnectionsPerNode(MemorySegment cl, int count) {
        try {
            return (int) MH_CLUSTER_SET_CONNS_PER_NODE.invokeExact(cl, count);
        } catch (Throwable t) {
            throw new RdmaException("clusterSetConnectionsPerNode error", t);
        }
    }

    public static int clusterGetConnectionsPerNode(MemorySegment cl) {
        try {
            return (int) MH_CLUSTER_GET_CONNS_PER_NODE.invokeExact(cl);
        } catch (Throwable t) {
            throw new RdmaException("clusterGetConnectionsPerNode error", t);
        }
    }

    public static int clusterSetTopologyRefreshMs(MemorySegment cl, int intervalMs) {
        try {
            return (int) MH_CLUSTER_SET_TOPO_REFRESH_MS.invokeExact(cl, intervalMs);
        } catch (Throwable t) {
            throw new RdmaException("clusterSetTopologyRefreshMs error", t);
        }
    }

    public static MemorySegment clusterBatchCreate(MemorySegment cl) {
        try {
            return (MemorySegment) MH_CLUSTER_BATCH_CREATE.invokeExact(cl);
        } catch (Throwable t) {
            throw new RdmaException("clusterBatchCreate error", t);
        }
    }

    public static void clusterBatchFree(MemorySegment batch) {
        if (batch == null || batch.equals(MemorySegment.NULL)) {
            return;
        }
        try {
            MH_CLUSTER_BATCH_FREE.invokeExact(batch);
        } catch (Throwable t) {
            throw new RdmaException("clusterBatchFree error", t);
        }
    }

    public static void clusterBatchReset(MemorySegment batch) {
        if (batch == null || batch.equals(MemorySegment.NULL)) {
            return;
        }
        try {
            MH_CLUSTER_BATCH_RESET.invokeExact(batch);
        } catch (Throwable t) {
            throw new RdmaException("clusterBatchReset error", t);
        }
    }

    public static int clusterBatchCount(MemorySegment batch) {
        try {
            return (int) MH_CLUSTER_BATCH_COUNT.invokeExact(batch);
        } catch (Throwable t) {
            throw new RdmaException("clusterBatchCount error", t);
        }
    }

    public static int clusterBatchAdd(MemorySegment batch, MemorySegment rk, int rkLen, int argc,
            MemorySegment argvPtrs, MemorySegment argvLens) {
        try {
            return (int) MH_CLUSTER_BATCH_ADD.invokeExact(batch, rk, rkLen, argc, argvPtrs, argvLens);
        } catch (Throwable t) {
            throw new RdmaException("clusterBatchAdd error", t);
        }
    }

    public static int clusterBatchExec(MemorySegment batch, MemorySegment outReplies, int maxReplies) {
        try {
            return (int) MH_CLUSTER_BATCH_EXEC.invokeExact(batch, outReplies, maxReplies);
        } catch (Throwable t) {
            throw new RdmaException("clusterBatchExec error", t);
        }
    }

    public static void clusterBatchFreeReplies(MemorySegment replies, int count) {
        if (replies == null || replies.equals(MemorySegment.NULL) || count <= 0) {
            return;
        }
        try {
            MH_CLUSTER_BATCH_FREE_REPLIES.invokeExact(replies, count);
        } catch (Throwable t) {
            throw new RdmaException("clusterBatchFreeReplies error", t);
        }
    }

    public static String clusterLastError(MemorySegment cl) {
        try {
            MemorySegment p = (MemorySegment) MH_CLUSTER_LAST_ERROR.invokeExact(cl);
            return p.equals(MemorySegment.NULL) ? "" : p.reinterpret(256).getString(0);
        } catch (Throwable t) {
            return t.getMessage();
        }
    }

    public static void replyFree(MemorySegment replySeg) {
        if (replySeg == null || replySeg.equals(MemorySegment.NULL)) {
            return;
        }
        try {
            MH_REPLY_FREE.invokeExact(replySeg);
        } catch (Throwable t) {
            throw new RdmaException("replyFree error", t);
        }
    }

    public static void bufferFree(MemorySegment ptr) {
        if (ptr == null || ptr.equals(MemorySegment.NULL)) {
            return;
        }
        try {
            MH_BUFFER_FREE.invokeExact(ptr);
        } catch (Throwable t) {
            throw new RdmaException("bufferFree error", t);
        }
    }

    /**
     * Extract an error string populated in a caller-owned {@code valkey_rdma_reply_t}
     * (e.g. on failed {@code clusterExec}), or {@code null} if not an error reply.
     */
    public static String readReplyError(MemorySegment replySeg) {
        if (replySeg == null || replySeg.equals(MemorySegment.NULL)) {
            return null;
        }
        int type = replySeg.get(ValueLayout.JAVA_INT, REPLY_OFF_TYPE);
        if (type != REPLY_ERROR) {
            return null;
        }
        int len = replySeg.get(ValueLayout.JAVA_INT, REPLY_OFF_LEN);
        MemorySegment ptr = replySeg.get(ValueLayout.ADDRESS, REPLY_OFF_PTR);
        return readString(ptr, len);
    }

    public static int clusterExec(MemorySegment cl, MemorySegment routingKey, int rkLen, int argc, MemorySegment argvPtrs,
            MemorySegment argvLens, MemorySegment outReply) {
        try {
            return (int) MH_CLUSTER_EXEC.invokeExact(cl, routingKey, rkLen, argc, argvPtrs, argvLens, outReply);
        } catch (Throwable t) {
            throw new RdmaException("clusterExec error", t);
        }
    }

    /**
     * Low-level C {@code valkey_rdma_cluster_get} binding. When this returns {@code 1}, the address written to
     * {@code outPtr} is caller-owned and MUST be released via {@link #bufferFree(MemorySegment)}.
     */
    public static int clusterGet(MemorySegment cl, MemorySegment key, int keyLen, MemorySegment outPtr, MemorySegment outLen) {
        try {
            return (int) MH_CLUSTER_GET.invokeExact(cl, key, keyLen, outPtr, outLen);
        } catch (Throwable t) {
            throw new RdmaException("clusterGet error", t);
        }
    }

    public static int clusterSet(MemorySegment cl, MemorySegment key, int keyLen, MemorySegment val, int valLen, long pxMs,
            int flags) {
        try {
            return (int) MH_CLUSTER_SET.invokeExact(cl, key, keyLen, val, valLen, pxMs, flags);
        } catch (Throwable t) {
            throw new RdmaException("clusterSet error", t);
        }
    }

    public static int clusterDel(MemorySegment cl, MemorySegment key, int keyLen) {
        try {
            return (int) MH_CLUSTER_DEL.invokeExact(cl, key, keyLen);
        } catch (Throwable t) {
            throw new RdmaException("clusterDel error", t);
        }
    }

    public static int clusterIncrBy(MemorySegment cl, MemorySegment key, int keyLen, long delta, MemorySegment outVal) {
        try {
            return (int) MH_CLUSTER_INCRBY.invokeExact(cl, key, keyLen, delta, outVal);
        } catch (Throwable t) {
            throw new RdmaException("clusterIncrBy error", t);
        }
    }

    public static int pubsubSubscribe(MemorySegment eng, MemorySegment ch, int chLen) {
        try {
            return (int) MH_PS_SUBSCRIBE.invokeExact(eng, ch, chLen);
        } catch (Throwable t) {
            throw new RdmaException("pubsubSubscribe error", t);
        }
    }

    public static int pubsubPsubscribe(MemorySegment eng, MemorySegment pat, int patLen) {
        try {
            return (int) MH_PS_PSUBSCRIBE.invokeExact(eng, pat, patLen);
        } catch (Throwable t) {
            throw new RdmaException("pubsubPsubscribe error", t);
        }
    }

    public static int pubsubUnsubscribe(MemorySegment eng, MemorySegment ch, int chLen) {
        try {
            return (int) MH_PS_UNSUBSCRIBE.invokeExact(eng, ch, chLen);
        } catch (Throwable t) {
            throw new RdmaException("pubsubUnsubscribe error", t);
        }
    }

    public static int pubsubPunsubscribe(MemorySegment eng, MemorySegment pat, int patLen) {
        try {
            return (int) MH_PS_PUNSUBSCRIBE.invokeExact(eng, pat, patLen);
        } catch (Throwable t) {
            throw new RdmaException("pubsubPunsubscribe error", t);
        }
    }

    public static int pubsubSsubscribe(MemorySegment eng, MemorySegment ch, int chLen) {
        try {
            return (int) MH_PS_SSUBSCRIBE.invokeExact(eng, ch, chLen);
        } catch (Throwable t) {
            throw new RdmaException("pubsubSsubscribe error", t);
        }
    }

    public static int pubsubSunsubscribe(MemorySegment eng, MemorySegment ch, int chLen) {
        try {
            return (int) MH_PS_SUNSUBSCRIBE.invokeExact(eng, ch, chLen);
        } catch (Throwable t) {
            throw new RdmaException("pubsubSunsubscribe error", t);
        }
    }

    public static int pubsubPublish(MemorySegment eng, MemorySegment ch, int chLen, MemorySegment payload, int payLen,
            MemorySegment outReceivers) {
        try {
            return (int) MH_PS_PUBLISH.invokeExact(eng, ch, chLen, payload, payLen, outReceivers);
        } catch (Throwable t) {
            throw new RdmaException("pubsubPublish error", t);
        }
    }

    public static int pubsubSpublish(MemorySegment eng, MemorySegment ch, int chLen, MemorySegment payload, int payLen,
            MemorySegment outReceivers) {
        try {
            return (int) MH_PS_SPUBLISH.invokeExact(eng, ch, chLen, payload, payLen, outReceivers);
        } catch (Throwable t) {
            throw new RdmaException("pubsubSpublish error", t);
        }
    }

    public static int pubsubPoll(MemorySegment eng, int timeoutMs, MemorySegment outMsg) {
        try {
            return (int) MH_PS_POLL.invokeExact(eng, timeoutMs, outMsg);
        } catch (Throwable t) {
            throw new RdmaException("pubsubPoll error", t);
        }
    }

    public static int sentinelGetMaster(String host, int port, String masterName, int timeoutMs, MemorySegment outHost,
            int outHostLen, MemorySegment outPort, MemorySegment errBuf, int errBufLen) {
        try (Arena arena = Arena.ofConfined()) {
            MemorySegment h = allocateCStringNoNul(arena, host, "host");
            MemorySegment m = allocateCStringNoNul(arena, masterName, "masterName");
            return (int) MH_SENTINEL_GET_MASTER.invokeExact(h, port, m, timeoutMs, outHost, outHostLen, outPort, errBuf,
                    errBufLen);
        } catch (IllegalArgumentException e) {
            throw e;
        } catch (Throwable t) {
            throw new RdmaException("sentinelGetMaster error", t);
        }
    }

    public static int sentinelGetMasterEx(String host, int port, String masterName, int timeoutMs, int transport,
            String username, String password, MemorySegment outHost, int outHostLen, MemorySegment outPort,
            MemorySegment errBuf, int errBufLen) {
        try (Arena arena = Arena.ofConfined()) {
            MemorySegment h = allocateCStringNoNul(arena, host, "host");
            MemorySegment m = allocateCStringNoNul(arena, masterName, "masterName");
            MemorySegment u = (username != null && !username.isEmpty())
                    ? allocateCStringNoNul(arena, username, "username")
                    : MemorySegment.NULL;
            MemorySegment p = (password != null && !password.isEmpty())
                    ? allocateCStringNoNul(arena, password, "password")
                    : MemorySegment.NULL;
            return (int) MH_SENTINEL_GET_MASTER_EX.invokeExact(h, port, m, timeoutMs, transport, u, p, outHost, outHostLen,
                    outPort, errBuf, errBufLen);
        } catch (IllegalArgumentException e) {
            throw e;
        } catch (Throwable t) {
            throw new RdmaException("sentinelGetMasterEx error", t);
        }
    }

    public static int sentinelGetMasterTls(String host, int port, String masterName, int timeoutMs, int transport,
            String username, String password, TlsOptions tls, CredentialsProvider credProvider, MemorySegment outHost,
            int outHostLen, MemorySegment outPort, MemorySegment errBuf, int errBufLen) {
        try (Arena arena = Arena.ofConfined()) {
            MemorySegment h = allocateCStringNoNul(arena, host, "host");
            MemorySegment m = allocateCStringNoNul(arena, masterName, "masterName");
            MemorySegment u = (username != null && !username.isEmpty())
                    ? allocateCStringNoNul(arena, username, "username")
                    : MemorySegment.NULL;
            MemorySegment p = (password != null && !password.isEmpty())
                    ? allocateCStringNoNul(arena, password, "password")
                    : MemorySegment.NULL;
            MemorySegment tlsSeg = allocateTlsConfig(arena, tls);
            MemorySegment credStub = createCredUpcall(arena, credProvider);
            return (int) MH_SENTINEL_GET_MASTER_TLS.invokeExact(h, port, m, timeoutMs, transport, u, p, tlsSeg, credStub,
                    MemorySegment.NULL, outHost, outHostLen, outPort, errBuf, errBufLen);
        } catch (IllegalArgumentException e) {
            throw e;
        } catch (Throwable t) {
            throw new RdmaException("sentinelGetMasterTls error", t);
        }
    }

    public static int sentinelGetReplicasTls(String host, int port, String masterName, int timeoutMs, int transport,
            String username, String password, TlsOptions tls, CredentialsProvider credProvider, MemorySegment outReplicas,
            int maxReplicas, MemorySegment errBuf, int errBufLen) {
        try (Arena arena = Arena.ofConfined()) {
            MemorySegment h = allocateCStringNoNul(arena, host, "host");
            MemorySegment m = allocateCStringNoNul(arena, masterName, "masterName");
            MemorySegment u = (username != null && !username.isEmpty())
                    ? allocateCStringNoNul(arena, username, "username")
                    : MemorySegment.NULL;
            MemorySegment p = (password != null && !password.isEmpty())
                    ? allocateCStringNoNul(arena, password, "password")
                    : MemorySegment.NULL;
            MemorySegment tlsSeg = allocateTlsConfig(arena, tls);
            MemorySegment credStub = createCredUpcall(arena, credProvider);
            return (int) MH_SENTINEL_GET_REPLICAS_TLS.invokeExact(h, port, m, timeoutMs, transport, u, p, tlsSeg, credStub,
                    MemorySegment.NULL, outReplicas, maxReplicas, errBuf, errBufLen);
        } catch (IllegalArgumentException e) {
            throw e;
        } catch (Throwable t) {
            throw new RdmaException("sentinelGetReplicasTls error", t);
        }
    }

    public static MemorySegment sentinelWatcherStart(String sentinelEndpoints, String masterName, int pollIntervalMs,
            int connectTimeoutMs, int ioTimeoutMs, int transport, String username, String password, TlsOptions tls,
            CredentialsProvider credProvider, Arena upcallArena) {
        try (Arena arena = Arena.ofConfined()) {
            MemorySegment eps = allocateCStringNoNul(arena, sentinelEndpoints, "sentinelEndpoints");
            MemorySegment m = allocateCStringNoNul(arena, masterName, "masterName");
            MemorySegment u = (username != null && !username.isEmpty())
                    ? allocateCStringNoNul(arena, username, "username")
                    : MemorySegment.NULL;
            MemorySegment p = (password != null && !password.isEmpty())
                    ? allocateCStringNoNul(arena, password, "password")
                    : MemorySegment.NULL;
            MemorySegment tlsSeg = allocateTlsConfig(arena, tls);
            MemorySegment credStub = MemorySegment.NULL;
            if (credProvider != null) {
                if (upcallArena == null) {
                    throw new IllegalStateException("upcallArena is required when credentialsProvider is configured");
                }
                credStub = createCredUpcall(upcallArena, credProvider);
            }
            MemorySegment err = arena.allocate(256);
            MemorySegment w = (MemorySegment) MH_SENTINEL_WATCHER_START.invokeExact(eps, m, pollIntervalMs,
                    connectTimeoutMs, ioTimeoutMs, transport, u, p, tlsSeg, credStub, MemorySegment.NULL, err, 256);
            if (w.equals(MemorySegment.NULL)) {
                throw new RdmaException("Sentinel watcher start failed (" + masterName + "): " + err.getString(0));
            }
            return w;
        } catch (IllegalArgumentException | RdmaException e) {
            throw e;
        } catch (Throwable t) {
            throw new RdmaException("sentinelWatcherStart error", t);
        }
    }

    public static void sentinelWatcherStop(MemorySegment watcher) {
        if (watcher == null || watcher.equals(MemorySegment.NULL)) {
            return;
        }
        try {
            MH_SENTINEL_WATCHER_STOP.invokeExact(watcher);
        } catch (Throwable t) {
            throw new RdmaException("sentinelWatcherStop error", t);
        }
    }

    public static long sentinelWatcherGeneration(MemorySegment watcher) {
        if (watcher == null || watcher.equals(MemorySegment.NULL)) {
            return 0L;
        }
        try {
            return (long) MH_SENTINEL_WATCHER_GEN.invokeExact(watcher);
        } catch (Throwable t) {
            throw new RdmaException("sentinelWatcherGeneration error", t);
        }
    }

    public static ValkeyRdmaSentinel.HostPort sentinelWatcherGetMaster(MemorySegment watcher) {
        try (Arena arena = Arena.ofConfined()) {
            MemorySegment outHost = arena.allocate(128);
            MemorySegment outPort = arena.allocate(ValueLayout.JAVA_INT);
            int rc = (int) MH_SENTINEL_WATCHER_GET_MASTER.invokeExact(watcher, outHost, 128, outPort);
            if (rc != RdmaNative.OK) {
                throw new RdmaException("Sentinel watcher has no active master");
            }
            return new ValkeyRdmaSentinel.HostPort(outHost.getString(0), outPort.get(ValueLayout.JAVA_INT, 0));
        } catch (RdmaException e) {
            throw e;
        } catch (Throwable t) {
            throw new RdmaException("sentinelWatcherGetMaster error", t);
        }
    }

    public static List<ValkeyRdmaSentinel.HostPort> sentinelWatcherGetReplicas(MemorySegment watcher) {
        try (Arena arena = Arena.ofConfined()) {
            int maxReps = 64;
            MemorySegment buf = arena.allocate(ENDPOINT_SIZE * maxReps, 8L);
            int cnt = (int) MH_SENTINEL_WATCHER_GET_REPLICAS.invokeExact(watcher, buf, maxReps);
            if (cnt <= 0) {
                return List.of();
            }
            List<ValkeyRdmaSentinel.HostPort> list = new ArrayList<>(cnt);
            for (int i = 0; i < cnt; i++) {
                long off = i * ENDPOINT_SIZE;
                String h = buf.getString(off + EP_OFF_HOST);
                int p = buf.get(ValueLayout.JAVA_INT, off + EP_OFF_PORT);
                list.add(new ValkeyRdmaSentinel.HostPort(h, p));
            }
            return list;
        } catch (Throwable t) {
            throw new RdmaException("sentinelWatcherGetReplicas error", t);
        }
    }

    public static int sentinelWatcherRefresh(MemorySegment watcher) {
        try {
            return (int) MH_SENTINEL_WATCHER_REFRESH.invokeExact(watcher);
        } catch (Throwable t) {
            throw new RdmaException("sentinelWatcherRefresh error", t);
        }
    }

    /**
     * Read a C string/byte slice at {@code (ptr, len)} into a Java {@link String} (UTF-8).
     */
    public static String readString(MemorySegment ptr, int len) {
        if (len == 0 || ptr.equals(MemorySegment.NULL)) {
            return "";
        }
        byte[] bytes = new byte[len];
        MemorySegment.copy(ptr.reinterpret(len), ValueLayout.JAVA_BYTE, 0, bytes, 0, len);
        return new String(bytes, StandardCharsets.UTF_8);
    }

    public static byte[] readBytes(MemorySegment ptr, int len) {
        if (len == 0 || ptr.equals(MemorySegment.NULL)) {
            return new byte[0];
        }
        byte[] bytes = new byte[len];
        MemorySegment.copy(ptr.reinterpret(len), ValueLayout.JAVA_BYTE, 0, bytes, 0, len);
        return bytes;
    }

    /**
     * Materialize a C {@code valkey_rdma_reply_t} struct into a Java value ({@code String}, {@code byte[]}, {@code Long},
     * {@code Double}, {@code Boolean}, {@code List}, {@code Map}, {@code ValkeyCommandException} for nested errors, or
     * {@code null}).
     */
    public static Object decodeReply(MemorySegment replySeg, long baseOffset, boolean rawBytes) {
        return decodeReply(replySeg, baseOffset, rawBytes, true);
    }

    /**
     * Materialize a C {@code valkey_rdma_reply_t} struct into a Java value. When {@code throwOnError} is {@code false}
     * (used for pipelined batch entries and nested array/map/EXEC elements, CB-4), server error replies are returned as
     * {@link ValkeyCommandException} instances rather than thrown so sibling results are preserved.
     */
    public static Object decodeReply(MemorySegment replySeg, long baseOffset, boolean rawBytes, boolean throwOnError) {
        int type = replySeg.get(ValueLayout.JAVA_INT, baseOffset + REPLY_OFF_TYPE);
        switch (type) {
            case REPLY_NIL:
                return null;
            case REPLY_STRING: {
                int len = replySeg.get(ValueLayout.JAVA_INT, baseOffset + REPLY_OFF_LEN);
                MemorySegment ptr = replySeg.get(ValueLayout.ADDRESS, baseOffset + REPLY_OFF_PTR);
                return rawBytes ? readBytes(ptr, len) : readString(ptr, len);
            }
            case REPLY_INTEGER:
                return replySeg.get(ValueLayout.JAVA_LONG, baseOffset + REPLY_OFF_INT);
            case REPLY_DOUBLE:
                return replySeg.get(ValueLayout.JAVA_DOUBLE, baseOffset + REPLY_OFF_DBL);
            case REPLY_BOOL:
                return replySeg.get(ValueLayout.JAVA_LONG, baseOffset + REPLY_OFF_INT) != 0L;
            case REPLY_ERROR: {
                int len = replySeg.get(ValueLayout.JAVA_INT, baseOffset + REPLY_OFF_LEN);
                MemorySegment ptr = replySeg.get(ValueLayout.ADDRESS, baseOffset + REPLY_OFF_PTR);
                ValkeyCommandException ex = new ValkeyCommandException(readString(ptr, len));
                if (throwOnError) {
                    throw ex;
                }
                return ex;
            }
            case REPLY_ARRAY:
            case REPLY_PUSH: {
                int count = replySeg.get(ValueLayout.JAVA_INT, baseOffset + REPLY_OFF_LEN);
                List<Object> list = new ArrayList<>(count);
                if (count > 0) {
                    MemorySegment arrPtr = replySeg.get(ValueLayout.ADDRESS, baseOffset + REPLY_OFF_PTR)
                            .reinterpret(count * REPLY_SIZE);
                    for (int i = 0; i < count; i++) {
                        list.add(decodeReply(arrPtr, i * REPLY_SIZE, rawBytes, false));
                    }
                }
                return list;
            }
            case REPLY_MAP: {
                int pairs = replySeg.get(ValueLayout.JAVA_INT, baseOffset + REPLY_OFF_LEN);
                Map<Object, Object> map = new LinkedHashMap<>(pairs);
                if (pairs > 0) {
                    MemorySegment arrPtr = replySeg.get(ValueLayout.ADDRESS, baseOffset + REPLY_OFF_PTR)
                            .reinterpret((long) pairs * 2L * REPLY_SIZE);
                    for (int i = 0; i < pairs; i++) {
                        Object k = decodeReply(arrPtr, (long) (i * 2) * REPLY_SIZE, rawBytes, false);
                        Object v = decodeReply(arrPtr, (long) (i * 2 + 1) * REPLY_SIZE, rawBytes, false);
                        map.put(k, v);
                    }
                }
                return map;
            }
            default:
                throw new RdmaException("Unknown C reply type: " + type);
        }
    }

}
