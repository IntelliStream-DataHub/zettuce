//! Raw C FFI bindings to the statically linked `zettuce-c` engine (`libvalkey_rdma_ffm`).
//!
//! Matches `zettuce-c/include/valkey_rdma_{ffm,resp,cluster,pubsub}.h` byte-for-byte.

#![allow(dead_code, non_camel_case_types)]

use std::ffi::{c_char, c_void};

pub const VALKEY_RDMA_FFM_OK: i32 = 0;
pub const VALKEY_RDMA_FFM_ERR: i32 = -1;
pub const VALKEY_RDMA_FFM_EOF: i32 = -2;
pub const VALKEY_RDMA_FFM_TIMEOUT: i32 = -3;
pub const VALKEY_RDMA_FFM_AGAIN: i32 = -4;
pub const VALKEY_RDMA_FFM_UNAVAIL: i32 = -5;
pub const VALKEY_RDMA_FFM_SERVER_ERR: i32 = -6;

pub const VALKEY_RDMA_DEFAULT_RX_LEN: u32 = 1024 * 1024;

pub const VALKEY_TRANSPORT_RDMA: i32 = 0;
pub const VALKEY_TRANSPORT_TCP: i32 = 1;
pub const VALKEY_TRANSPORT_AUTO: i32 = 2;
pub const VALKEY_TRANSPORT_UNIX: i32 = 3;

pub const VK_RETRY_NONE: i32 = 0;
pub const VK_RETRY_SAFE_ONLY: i32 = 1;
pub const VK_RETRY_ALWAYS: i32 = 2;

pub const VK_REPLY_NIL: i32 = 0;
pub const VK_REPLY_STRING: i32 = 1;
pub const VK_REPLY_INTEGER: i32 = 2;
pub const VK_REPLY_ERROR: i32 = 3;
pub const VK_REPLY_DOUBLE: i32 = 4;
pub const VK_REPLY_BOOL: i32 = 5;
pub const VK_REPLY_ARRAY: i32 = 6;
pub const VK_REPLY_MAP: i32 = 7;
pub const VK_REPLY_PUSH: i32 = 8;

pub const VK_SET_FLAG_NONE: i32 = 0;
pub const VK_SET_FLAG_NX: i32 = 1;
pub const VK_SET_FLAG_XX: i32 = 2;

pub const VK_PUBSUB_NONE: i32 = 0;
pub const VK_PUBSUB_MESSAGE: i32 = 1;
pub const VK_PUBSUB_PMESSAGE: i32 = 2;
pub const VK_PUBSUB_SUBSCRIBE: i32 = 3;
pub const VK_PUBSUB_UNSUBSCRIBE: i32 = 4;
pub const VK_PUBSUB_PSUBSCRIBE: i32 = 5;
pub const VK_PUBSUB_PUNSUBSCRIBE: i32 = 6;
pub const VK_PUBSUB_SMESSAGE: i32 = 7;
pub const VK_PUBSUB_SSUBSCRIBE: i32 = 8;
pub const VK_PUBSUB_SUNSUBSCRIBE: i32 = 9;

pub const VK_TLS_VERIFY_FULL: i32 = 0;
pub const VK_TLS_VERIFY_CA: i32 = 1;
pub const VK_TLS_VERIFY_NONE: i32 = 2;

pub const VK_TLS_VERSION_DEFAULT: i32 = 0;
pub const VK_TLS_VERSION_1_2: i32 = 0x0303;
pub const VK_TLS_VERSION_1_3: i32 = 0x0304;

pub const VK_READ_FROM_MASTER: i32 = 0;
pub const VK_READ_FROM_MASTER_PREFERRED: i32 = 1;
pub const VK_READ_FROM_REPLICA_PREFERRED: i32 = 2;
pub const VK_READ_FROM_REPLICA: i32 = 3;
pub const VK_READ_FROM_ANY: i32 = 4;
pub const VK_READ_FROM_LOWEST_LATENCY: i32 = 5;

/// Exact 136-byte layout matching `valkey_rdma_endpoint_t` in `valkey_rdma_pubsub.h`.
#[repr(C)]
#[derive(Clone, Copy)]
pub struct ValkeyRdmaEndpoint {
    pub host: [c_char; 128],
    pub port: i32,
    pub flags: i32,
}

impl Default for ValkeyRdmaEndpoint {
    fn default() -> Self {
        Self {
            host: [0; 128],
            port: 0,
            flags: 0,
        }
    }
}

#[repr(C)]
pub struct valkey_rdma_sentinel_watcher_t {
    _private: [u8; 0],
}

/// Exact 56-byte layout matching `valkey_rdma_tls_config_t` in `valkey_rdma_ffm.h`.
#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub struct ValkeyRdmaTlsConfig {
    pub enabled: i32,
    pub verify_mode: i32,
    pub min_version: i32,
    pub reserved: i32,
    pub ca_cert_file: *const c_char,
    pub ca_cert_dir: *const c_char,
    pub client_cert_file: *const c_char,
    pub client_key_file: *const c_char,
    pub sni_host: *const c_char,
}

pub type ValkeyRdmaCredCb = extern "C" fn(
    ctx: *mut c_void,
    user_buf: *mut c_char,
    user_cap: u32,
    user_len: *mut u32,
    pass_buf: *mut c_char,
    pass_cap: u32,
    pass_len: *mut u32,
) -> i32;

/// Exact 80-byte layout matching `valkey_rdma_metrics_t` in `valkey_rdma_ffm.h`.
#[repr(C)]
#[derive(Clone, Copy, Debug, Default)]
pub struct ValkeyRdmaMetrics {
    pub tx_bytes: u64,
    pub rx_bytes: u64,
    pub tx_ops: u64,
    pub rx_wraps: u64,
    pub cq_errors: u64,
    pub commands_total: u64,
    pub commands_failed: u64,
    pub reconnects: u64,
    pub retries: u64,
    pub active_transport: i32,
    pub reserved: i32,
}

#[repr(C)]
pub struct valkey_rdma_conn_t {
    _private: [u8; 0],
}

#[repr(C)]
pub struct valkey_rdma_engine_t {
    _private: [u8; 0],
}

#[repr(C)]
pub struct valkey_rdma_cluster_t {
    _private: [u8; 0],
}

#[repr(C)]
pub struct valkey_rdma_cluster_batch_t {
    _private: [u8; 0],
}

/// Exact 32-byte layout matching `valkey_rdma_reply_t` in `valkey_rdma_resp.h`.
#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub struct ValkeyRdmaReply {
    pub r#type: i32,
    pub str_len: u32,
    pub integer: i64,
    pub ptr: *const c_void,
    pub dbl: f64,
}

impl Default for ValkeyRdmaReply {
    fn default() -> Self {
        Self {
            r#type: VK_REPLY_NIL,
            str_len: 0,
            integer: 0,
            ptr: std::ptr::null(),
            dbl: 0.0,
        }
    }
}

/// Exact 48-byte layout matching `valkey_rdma_pubsub_msg_t` in `valkey_rdma_pubsub.h`.
#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub struct ValkeyRdmaPubSubMsg {
    pub kind: i32,
    pub channel_len: u32,
    pub pattern_len: u32,
    pub payload_len: u32,
    pub channel_ptr: *const c_void,
    pub pattern_ptr: *const c_void,
    pub payload_ptr: *const c_void,
    pub sub_count: i64,
}

impl Default for ValkeyRdmaPubSubMsg {
    fn default() -> Self {
        Self {
            kind: VK_PUBSUB_NONE,
            channel_len: 0,
            pattern_len: 0,
            payload_len: 0,
            channel_ptr: std::ptr::null(),
            pattern_ptr: std::ptr::null(),
            payload_ptr: std::ptr::null(),
            sub_count: 0,
        }
    }
}

// Compile-time ABI layout guards
const _: [(); 32] = [(); std::mem::size_of::<ValkeyRdmaReply>()];
const _: [(); 48] = [(); std::mem::size_of::<ValkeyRdmaPubSubMsg>()];
const _: [(); 80] = [(); std::mem::size_of::<ValkeyRdmaMetrics>()];
const _: [(); 56] = [(); std::mem::size_of::<ValkeyRdmaTlsConfig>()];
const _: [(); 136] = [(); std::mem::size_of::<ValkeyRdmaEndpoint>()];

extern "C" {
    /* Library capability probing */
    pub fn valkey_rdma_init() -> i32;
    pub fn valkey_rdma_is_available() -> i32;
    pub fn valkey_rdma_tls_is_available() -> i32;

    /* Engine lifecycle */
    pub fn valkey_rdma_engine_connect(
        host: *const c_char,
        port: i32,
        src_addr: *const c_char,
        rx_buf_size: u32,
        connect_timeout_ms: i32,
        io_timeout_ms: i32,
        busy_poll: i32,
        spin_us: i32,
        err_buf: *mut c_char,
        err_buf_len: u32,
    ) -> *mut valkey_rdma_engine_t;

    pub fn valkey_rdma_engine_connect_ex(
        host: *const c_char,
        port: i32,
        src_addr: *const c_char,
        rx_buf_size: u32,
        connect_timeout_ms: i32,
        io_timeout_ms: i32,
        busy_poll: i32,
        spin_us: i32,
        transport: i32,
        tcp_fallback_port: i32,
        err_buf: *mut c_char,
        err_buf_len: u32,
    ) -> *mut valkey_rdma_engine_t;

    pub fn valkey_rdma_engine_connect_tls(
        host: *const c_char,
        port: i32,
        src_addr: *const c_char,
        rx_buf_size: u32,
        connect_timeout_ms: i32,
        io_timeout_ms: i32,
        busy_poll: i32,
        spin_us: i32,
        transport: i32,
        tcp_fallback_port: i32,
        tls_cfg: *const ValkeyRdmaTlsConfig,
        err_buf: *mut c_char,
        err_buf_len: u32,
    ) -> *mut valkey_rdma_engine_t;

    pub fn valkey_rdma_engine_is_tls(eng: *mut valkey_rdma_engine_t) -> i32;
    pub fn valkey_rdma_engine_set_cred_cb(
        eng: *mut valkey_rdma_engine_t,
        cb: Option<ValkeyRdmaCredCb>,
        ctx: *mut c_void,
    ) -> i32;
    pub fn valkey_rdma_engine_replay_session(eng: *mut valkey_rdma_engine_t) -> i32;

    pub fn valkey_rdma_engine_close(eng: *mut valkey_rdma_engine_t);
    pub fn valkey_rdma_engine_is_connected(eng: *mut valkey_rdma_engine_t) -> i32;
    pub fn valkey_rdma_engine_transport(eng: *mut valkey_rdma_engine_t) -> i32;
    pub fn valkey_rdma_engine_in_transaction(eng: *mut valkey_rdma_engine_t) -> i32;
    pub fn valkey_rdma_engine_has_watch(eng: *mut valkey_rdma_engine_t) -> i32;
    pub fn valkey_rdma_engine_clear_tx_state(eng: *mut valkey_rdma_engine_t);
    pub fn valkey_rdma_engine_is_subscribed(eng: *mut valkey_rdma_engine_t) -> i32;
    pub fn valkey_rdma_engine_session_changed(eng: *mut valkey_rdma_engine_t) -> i32;
    pub fn valkey_rdma_engine_clear_session_changed(eng: *mut valkey_rdma_engine_t);
    pub fn valkey_rdma_engine_last_error(eng: *mut valkey_rdma_engine_t) -> *const c_char;
    pub fn valkey_rdma_engine_set_auth(
        eng: *mut valkey_rdma_engine_t,
        username: *const c_char,
        password: *const c_char,
    ) -> i32;
    pub fn valkey_rdma_engine_set_db(eng: *mut valkey_rdma_engine_t, db_index: i32) -> i32;
    pub fn valkey_rdma_engine_set_resp_version(
        eng: *mut valkey_rdma_engine_t,
        proto_version: i32,
    ) -> i32;
    pub fn valkey_rdma_engine_set_client_name(
        eng: *mut valkey_rdma_engine_t,
        client_name: *const c_char,
    ) -> i32;
    pub fn valkey_rdma_engine_set_retry_policy(
        eng: *mut valkey_rdma_engine_t,
        policy: i32,
        max_retries: i32,
        base_backoff_ms: i32,
    ) -> i32;
    pub fn valkey_rdma_engine_reconnect(eng: *mut valkey_rdma_engine_t) -> i32;
    pub fn valkey_rdma_engine_get_metrics(
        eng: *mut valkey_rdma_engine_t,
        out: *mut ValkeyRdmaMetrics,
    ) -> i32;

    /* Single-call fast commands */
    pub fn valkey_rdma_cmd_ping(eng: *mut valkey_rdma_engine_t) -> i32;

    pub fn valkey_rdma_cmd_get(
        eng: *mut valkey_rdma_engine_t,
        key: *const c_void,
        key_len: u32,
        out_ptr: *mut *const c_void,
        out_len: *mut u32,
    ) -> i32;

    pub fn valkey_rdma_cmd_set(
        eng: *mut valkey_rdma_engine_t,
        key: *const c_void,
        key_len: u32,
        val: *const c_void,
        val_len: u32,
        px_ms: i64,
        set_flags: i32,
    ) -> i32;

    pub fn valkey_rdma_cmd_del(
        eng: *mut valkey_rdma_engine_t,
        key: *const c_void,
        key_len: u32,
    ) -> i32;

    pub fn valkey_rdma_cmd_incrby(
        eng: *mut valkey_rdma_engine_t,
        key: *const c_void,
        key_len: u32,
        delta: i64,
        out_val: *mut i64,
    ) -> i32;

    pub fn valkey_rdma_cmd_hget(
        eng: *mut valkey_rdma_engine_t,
        key: *const c_void,
        key_len: u32,
        field: *const c_void,
        field_len: u32,
        out_ptr: *mut *const c_void,
        out_len: *mut u32,
    ) -> i32;

    pub fn valkey_rdma_cmd_hset(
        eng: *mut valkey_rdma_engine_t,
        key: *const c_void,
        key_len: u32,
        field: *const c_void,
        field_len: u32,
        val: *const c_void,
        val_len: u32,
    ) -> i32;

    pub fn valkey_rdma_cmd_exec(
        eng: *mut valkey_rdma_engine_t,
        argc: i32,
        argv: *const *const c_void,
        argv_lens: *const u32,
        out_reply: *mut ValkeyRdmaReply,
    ) -> i32;

    pub fn valkey_rdma_engine_poll_push(
        eng: *mut valkey_rdma_engine_t,
        timeout_ms: i32,
        out_reply: *mut ValkeyRdmaReply,
    ) -> i32;

    pub fn valkey_rdma_engine_send_ping(eng: *mut valkey_rdma_engine_t) -> i32;

    pub fn valkey_rdma_engine_interrupt(eng: *mut valkey_rdma_engine_t);

    /* C-side zero-copy pipelined batching */
    pub fn valkey_rdma_batch_reset(eng: *mut valkey_rdma_engine_t);
    pub fn valkey_rdma_batch_add(
        eng: *mut valkey_rdma_engine_t,
        argc: i32,
        argv: *const *const c_void,
        argv_lens: *const u32,
    ) -> i32;
    pub fn valkey_rdma_batch_add_ping(eng: *mut valkey_rdma_engine_t) -> i32;
    pub fn valkey_rdma_batch_add_get(
        eng: *mut valkey_rdma_engine_t,
        key: *const c_void,
        key_len: u32,
    ) -> i32;
    pub fn valkey_rdma_batch_add_set(
        eng: *mut valkey_rdma_engine_t,
        key: *const c_void,
        key_len: u32,
        val: *const c_void,
        val_len: u32,
    ) -> i32;
    pub fn valkey_rdma_batch_exec(
        eng: *mut valkey_rdma_engine_t,
        out_replies: *mut ValkeyRdmaReply,
        max_replies: i32,
    ) -> i32;
    pub fn valkey_rdma_batch_ping_exec(eng: *mut valkey_rdma_engine_t, count: i32) -> i32;

    /* Cluster API */
    pub fn valkey_rdma_key_slot(key: *const c_void, key_len: u32) -> u16;

    pub fn valkey_rdma_cluster_connect(
        seed_host: *const c_char,
        seed_port: i32,
        rx_buf_size: u32,
        connect_timeout_ms: i32,
        io_timeout_ms: i32,
        busy_poll: i32,
        spin_us: i32,
        err_buf: *mut c_char,
        err_buf_len: u32,
    ) -> *mut valkey_rdma_cluster_t;

    pub fn valkey_rdma_cluster_connect_ex(
        seed_endpoints: *const c_char,
        rx_buf_size: u32,
        connect_timeout_ms: i32,
        io_timeout_ms: i32,
        busy_poll: i32,
        spin_us: i32,
        transport: i32,
        rdma_port_offset: i32,
        username: *const c_char,
        password: *const c_char,
        err_buf: *mut c_char,
        err_buf_len: u32,
    ) -> *mut valkey_rdma_cluster_t;

    pub fn valkey_rdma_cluster_connect_tls(
        seed_endpoints: *const c_char,
        rx_buf_size: u32,
        connect_timeout_ms: i32,
        io_timeout_ms: i32,
        busy_poll: i32,
        spin_us: i32,
        transport: i32,
        rdma_port_offset: i32,
        username: *const c_char,
        password: *const c_char,
        tls_cfg: *const ValkeyRdmaTlsConfig,
        cred_cb: Option<ValkeyRdmaCredCb>,
        cred_ctx: *mut c_void,
        err_buf: *mut c_char,
        err_buf_len: u32,
    ) -> *mut valkey_rdma_cluster_t;

    pub fn valkey_rdma_cluster_close(cluster: *mut valkey_rdma_cluster_t);
    pub fn valkey_rdma_cluster_refresh_slots(cluster: *mut valkey_rdma_cluster_t) -> i32;
    pub fn valkey_rdma_cluster_set_retry_policy(
        cluster: *mut valkey_rdma_cluster_t,
        policy: i32,
    ) -> i32;
    pub fn valkey_rdma_cluster_set_read_from(
        cluster: *mut valkey_rdma_cluster_t,
        read_from: i32,
    ) -> i32;
    pub fn valkey_rdma_cluster_get_read_from(cluster: *mut valkey_rdma_cluster_t) -> i32;
    pub fn valkey_rdma_cluster_set_connections_per_node(
        cluster: *mut valkey_rdma_cluster_t,
        count: i32,
    ) -> i32;
    pub fn valkey_rdma_cluster_get_connections_per_node(
        cluster: *mut valkey_rdma_cluster_t,
    ) -> i32;
    pub fn valkey_rdma_cluster_set_topology_refresh_ms(
        cluster: *mut valkey_rdma_cluster_t,
        interval_ms: i32,
    ) -> i32;
    pub fn valkey_rdma_cluster_node_count(cluster: *mut valkey_rdma_cluster_t) -> i32;
    pub fn valkey_rdma_cluster_last_error(cluster: *mut valkey_rdma_cluster_t) -> *const c_char;

    pub fn valkey_rdma_reply_free(reply: *mut ValkeyRdmaReply);
    pub fn valkey_rdma_buffer_free(ptr: *mut c_void);

    pub fn valkey_rdma_cluster_exec(
        cluster: *mut valkey_rdma_cluster_t,
        routing_key: *const c_void,
        routing_key_len: u32,
        argc: i32,
        argv: *const *const c_void,
        argv_lens: *const u32,
        out_reply: *mut ValkeyRdmaReply,
    ) -> i32;

    pub fn valkey_rdma_cluster_get(
        cluster: *mut valkey_rdma_cluster_t,
        key: *const c_void,
        key_len: u32,
        out_ptr: *mut *const c_void,
        out_len: *mut u32,
    ) -> i32;

    pub fn valkey_rdma_cluster_set(
        cluster: *mut valkey_rdma_cluster_t,
        key: *const c_void,
        key_len: u32,
        val: *const c_void,
        val_len: u32,
        px_ms: i64,
        set_flags: i32,
    ) -> i32;

    pub fn valkey_rdma_cluster_del(
        cluster: *mut valkey_rdma_cluster_t,
        key: *const c_void,
        key_len: u32,
    ) -> i32;

    pub fn valkey_rdma_cluster_incrby(
        cluster: *mut valkey_rdma_cluster_t,
        key: *const c_void,
        key_len: u32,
        delta: i64,
        out_val: *mut i64,
    ) -> i32;

    pub fn valkey_rdma_cluster_batch_create(
        cluster: *mut valkey_rdma_cluster_t,
    ) -> *mut valkey_rdma_cluster_batch_t;
    pub fn valkey_rdma_cluster_batch_free(batch: *mut valkey_rdma_cluster_batch_t);
    pub fn valkey_rdma_cluster_batch_reset(batch: *mut valkey_rdma_cluster_batch_t);
    pub fn valkey_rdma_cluster_batch_count(batch: *const valkey_rdma_cluster_batch_t) -> i32;
    pub fn valkey_rdma_cluster_batch_add(
        batch: *mut valkey_rdma_cluster_batch_t,
        routing_key: *const c_void,
        routing_key_len: u32,
        argc: i32,
        argv: *const *const c_void,
        argv_lens: *const u32,
    ) -> i32;
    pub fn valkey_rdma_cluster_batch_exec(
        batch: *mut valkey_rdma_cluster_batch_t,
        out_replies: *mut ValkeyRdmaReply,
        max_replies: i32,
    ) -> i32;
    pub fn valkey_rdma_cluster_batch_free_replies(replies: *mut ValkeyRdmaReply, count: i32);

    /* Pub/Sub & Sentinel */
    pub fn valkey_rdma_pubsub_subscribe(
        eng: *mut valkey_rdma_engine_t,
        channel: *const c_void,
        channel_len: u32,
    ) -> i32;

    pub fn valkey_rdma_pubsub_psubscribe(
        eng: *mut valkey_rdma_engine_t,
        pattern: *const c_void,
        pattern_len: u32,
    ) -> i32;

    pub fn valkey_rdma_pubsub_unsubscribe(
        eng: *mut valkey_rdma_engine_t,
        channel: *const c_void,
        channel_len: u32,
    ) -> i32;

    pub fn valkey_rdma_pubsub_punsubscribe(
        eng: *mut valkey_rdma_engine_t,
        pattern: *const c_void,
        pattern_len: u32,
    ) -> i32;

    pub fn valkey_rdma_pubsub_ssubscribe(
        eng: *mut valkey_rdma_engine_t,
        channel: *const c_void,
        channel_len: u32,
    ) -> i32;

    pub fn valkey_rdma_pubsub_sunsubscribe(
        eng: *mut valkey_rdma_engine_t,
        channel: *const c_void,
        channel_len: u32,
    ) -> i32;

    pub fn valkey_rdma_pubsub_publish(
        eng: *mut valkey_rdma_engine_t,
        channel: *const c_void,
        channel_len: u32,
        payload: *const c_void,
        payload_len: u32,
        out_receivers: *mut i64,
    ) -> i32;

    pub fn valkey_rdma_pubsub_spublish(
        eng: *mut valkey_rdma_engine_t,
        channel: *const c_void,
        channel_len: u32,
        payload: *const c_void,
        payload_len: u32,
        out_receivers: *mut i64,
    ) -> i32;

    pub fn valkey_rdma_pubsub_poll(
        eng: *mut valkey_rdma_engine_t,
        timeout_ms: i32,
        out_msg: *mut ValkeyRdmaPubSubMsg,
    ) -> i32;

    pub fn valkey_rdma_sentinel_get_master(
        sentinel_host: *const c_char,
        sentinel_port: i32,
        master_name: *const c_char,
        timeout_ms: i32,
        out_host: *mut c_char,
        out_host_len: u32,
        out_port: *mut i32,
        err_buf: *mut c_char,
        err_buf_len: u32,
    ) -> i32;

    pub fn valkey_rdma_sentinel_get_master_ex(
        sentinel_host: *const c_char,
        sentinel_port: i32,
        master_name: *const c_char,
        timeout_ms: i32,
        transport: i32,
        username: *const c_char,
        password: *const c_char,
        out_host: *mut c_char,
        out_host_len: u32,
        out_port: *mut i32,
        err_buf: *mut c_char,
        err_buf_len: u32,
    ) -> i32;

    pub fn valkey_rdma_sentinel_get_master_tls(
        sentinel_host: *const c_char,
        sentinel_port: i32,
        master_name: *const c_char,
        timeout_ms: i32,
        transport: i32,
        username: *const c_char,
        password: *const c_char,
        tls_cfg: *const ValkeyRdmaTlsConfig,
        cred_cb: Option<ValkeyRdmaCredCb>,
        cred_ctx: *mut c_void,
        out_host: *mut c_char,
        out_host_len: u32,
        out_port: *mut i32,
        err_buf: *mut c_char,
        err_buf_len: u32,
    ) -> i32;

    pub fn valkey_rdma_sentinel_get_replicas_tls(
        sentinel_host: *const c_char,
        sentinel_port: i32,
        master_name: *const c_char,
        timeout_ms: i32,
        transport: i32,
        username: *const c_char,
        password: *const c_char,
        tls_cfg: *const ValkeyRdmaTlsConfig,
        cred_cb: Option<ValkeyRdmaCredCb>,
        cred_ctx: *mut c_void,
        out_replicas: *mut ValkeyRdmaEndpoint,
        max_replicas: i32,
        err_buf: *mut c_char,
        err_buf_len: u32,
    ) -> i32;

    pub fn valkey_rdma_sentinel_watcher_start(
        sentinel_endpoints: *const c_char,
        master_name: *const c_char,
        poll_interval_ms: i32,
        connect_timeout_ms: i32,
        io_timeout_ms: i32,
        transport: i32,
        username: *const c_char,
        password: *const c_char,
        tls_cfg: *const ValkeyRdmaTlsConfig,
        cred_cb: Option<ValkeyRdmaCredCb>,
        cred_ctx: *mut c_void,
        err_buf: *mut c_char,
        err_buf_len: u32,
    ) -> *mut valkey_rdma_sentinel_watcher_t;

    pub fn valkey_rdma_sentinel_watcher_stop(watcher: *mut valkey_rdma_sentinel_watcher_t);
    pub fn valkey_rdma_sentinel_watcher_generation(
        watcher: *const valkey_rdma_sentinel_watcher_t,
    ) -> u64;
    pub fn valkey_rdma_sentinel_watcher_get_master(
        watcher: *mut valkey_rdma_sentinel_watcher_t,
        out_host: *mut c_char,
        out_host_len: u32,
        out_port: *mut i32,
    ) -> i32;
    pub fn valkey_rdma_sentinel_watcher_get_replicas(
        watcher: *mut valkey_rdma_sentinel_watcher_t,
        out_replicas: *mut ValkeyRdmaEndpoint,
        max_replicas: i32,
    ) -> i32;
    pub fn valkey_rdma_sentinel_watcher_refresh(
        watcher: *mut valkey_rdma_sentinel_watcher_t,
    ) -> i32;
}
