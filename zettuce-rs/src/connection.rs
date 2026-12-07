//! Core Valkey-over-RDMA client, single-owner connection, C-side batching, and thread-safe pool.

use std::collections::HashMap;
use std::ffi::{c_void, CStr, CString};
use std::ops::{Deref, DerefMut};
use std::ptr;
use std::sync::{Arc, Condvar, Mutex};

use crate::error::{checked_arg_len, checked_argc, Error, Result};
use crate::ffi;
use crate::options::{
    rust_cred_trampoline, CredentialsProvider, OwnedCTlsConfig, RdmaOptions, RetryPolicy, Transport,
};
use crate::util::{
    with_byte_args, with_prefixed_pair_args, with_prefixed_str_args, with_prefixed_two_slices,
    with_str_args, IntBuf,
};
use crate::value::{decode_reply, decode_reply_value, ReplyRef, Value};

const BATCH_STACK_REPLIES: usize = 64;

#[inline]
fn cmd_may_enter_tx(cmd: &[u8]) -> bool {
    cmd.len() == 5 && matches!(cmd[0], b'M' | b'm' | b'W' | b'w')
}

/// Pure read-only commands safe to retry mid-flight under [`RetryPolicy::SafeOnly`].
fn is_safe_idempotent_command(cmd: &[u8]) -> bool {
    if cmd.is_empty() || cmd.len() > 16 {
        return false;
    }
    let mut upper = [0u8; 16];
    for (i, &b) in cmd.iter().enumerate() {
        upper[i] = b.to_ascii_uppercase();
    }
    matches!(
        &upper[..cmd.len()],
        b"PING"
            | b"ECHO"
            | b"GET"
            | b"MGET"
            | b"STRLEN"
            | b"EXISTS"
            | b"TTL"
            | b"PTTL"
            | b"TYPE"
            | b"HGET"
            | b"HMGET"
            | b"HGETALL"
            | b"HEXISTS"
            | b"HLEN"
            | b"HKEYS"
            | b"HVALS"
            | b"HTTL"
            | b"HPTTL"
            | b"LLEN"
            | b"LRANGE"
            | b"LINDEX"
            | b"SCARD"
            | b"SMEMBERS"
            | b"SISMEMBER"
            | b"ZCARD"
            | b"ZSCORE"
            | b"ZRANGE"
            | b"ZREVRANGE"
            | b"ZRANGEBYSCORE"
            | b"ZRANK"
            | b"ZREVRANK"
            | b"ZCOUNT"
            | b"GETRANGE"
            | b"BITCOUNT"
            | b"GETBIT"
            | b"BITPOS"
            | b"PFCOUNT"
            | b"GEOPOS"
            | b"GEODIST"
            | b"GEOSEARCH"
            | b"XRANGE"
            | b"XREVRANGE"
            | b"XLEN"
            | b"XPENDING"
            | b"DBSIZE"
            | b"INFO"
            | b"TIME"
            | b"SCAN"
            | b"HSCAN"
            | b"SSCAN"
            | b"ZSCAN"
            | b"FCALL_RO"
            | b"EVAL_RO"
            | b"EVALSHA_RO"
    )
}

/// Observability metrics snapshot for a [`Connection`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Metrics {
    pub tx_bytes: u64,
    pub rx_bytes: u64,
    pub tx_ops: u64,
    pub rx_wraps: u64,
    pub cq_errors: u64,
    pub commands_total: u64,
    pub commands_failed: u64,
    pub reconnects: u64,
    pub retries: u64,
    pub active_transport: Transport,
}

/// Scan result returned by [`Connection::scan`] and [`Connection::sscan`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScanResult {
    pub cursor: String,
    pub keys: Vec<String>,
}

/// Hash scan result returned by [`Connection::hscan`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HScanResult {
    pub cursor: String,
    pub entries: HashMap<String, String>,
}

/// Sorted-set scan result returned by [`Connection::zscan`].
#[derive(Debug, Clone, PartialEq)]
pub struct ZScanResult {
    pub cursor: String,
    pub entries: Vec<(String, f64)>,
}

/// Geographic coordinate `(longitude, latitude)` returned by [`Connection::geopos`].
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct GeoPoint {
    pub longitude: f64,
    pub latitude: f64,
}

/// Entry point configuring target host, port, and [`RdmaOptions`].
#[derive(Debug, Clone)]
pub struct Client {
    host: String,
    port: u16,
    options: RdmaOptions,
}

impl Client {
    pub fn new(host: impl Into<String>, port: u16) -> Self {
        Self {
            host: host.into(),
            port,
            options: RdmaOptions::defaults(),
        }
    }

    pub fn with_options(host: impl Into<String>, port: u16, options: RdmaOptions) -> Self {
        Self {
            host: host.into(),
            port,
            options,
        }
    }

    /// Configure a client targeting a local Linux Unix domain socket path.
    pub fn unix(socket_path: impl Into<String>) -> Self {
        Self {
            host: socket_path.into(),
            port: 0,
            options: RdmaOptions::unix(),
        }
    }

    /// Configure a Unix domain socket client with custom [`RdmaOptions`].
    pub fn unix_with_options(socket_path: impl Into<String>, mut options: RdmaOptions) -> Self {
        options.transport = Transport::Unix;
        Self {
            host: socket_path.into(),
            port: 0,
            options,
        }
    }

    /// Open a dedicated single-owner Valkey-over-RDMA connection.
    pub fn connect(&self) -> Result<Connection> {
        Connection::connect(&self.host, self.port, self.options.clone())
    }

    /// Create a thread-safe pool of `max_size` RDMA connections.
    pub fn create_pool(&self, max_size: usize) -> Result<Pool> {
        Pool::new(self.clone(), max_size)
    }
}

struct ConnectionMeta {
    host: String,
    port: u16,
    options: RdmaOptions,
    _cred_box: Option<Box<CredentialsProvider>>,
}

/// Single-owner Valkey-over-RDMA connection backed directly by `valkey_rdma_engine_t`.
///
/// Every hot command (`ping`, `get`, `set`, `del`, `incr_by`, `hget`, `hset`, `execute`,
/// `ping_burst`, and `Batch`) crosses into C once with zero intermediate RESP allocations.
pub struct Connection {
    eng: *mut ffi::valkey_rdma_engine_t,
    meta: Box<ConnectionMeta>,
    connected: bool,
    maybe_in_tx: bool,
    auto_reconnect: bool,
    retry_policy: RetryPolicy,
}

// SAFETY: A `valkey_rdma_engine_t` has no thread-local affinity; transferring exclusive
// ownership across threads is safe as long as concurrent access is excluded (which Rust's
// `&mut self` borrow rules enforce).
unsafe impl Send for Connection {}

impl Drop for Connection {
    fn drop(&mut self) {
        if !self.eng.is_null() {
            unsafe { ffi::valkey_rdma_engine_close(self.eng) };
            self.eng = ptr::null_mut();
        }
        self.meta._cred_box = None;
    }
}

impl Connection {
    pub fn connect(host: &str, port: u16, options: RdmaOptions) -> Result<Self> {
        let (eng, cred_box) = open_engine(host, port, &options)?;
        let auto_reconnect = options.auto_reconnect;
        let retry_policy = options.retry_policy;
        Ok(Self {
            eng,
            meta: Box::new(ConnectionMeta {
                host: host.to_owned(),
                port,
                options,
                _cred_box: cred_box,
            }),
            connected: true,
            maybe_in_tx: false,
            auto_reconnect,
            retry_policy,
        })
    }

    pub fn host(&self) -> &str {
        &self.meta.host
    }

    pub fn port(&self) -> u16 {
        self.meta.port
    }

    pub fn is_connected(&self) -> bool {
        !self.eng.is_null() && unsafe { ffi::valkey_rdma_engine_is_connected(self.eng) != 0 }
    }

    pub fn is_tls(&self) -> bool {
        !self.eng.is_null() && unsafe { ffi::valkey_rdma_engine_is_tls(self.eng) != 0 }
    }

    #[inline]
    pub fn is_auto_reconnect(&self) -> bool {
        self.auto_reconnect
    }

    #[inline]
    pub fn set_auto_reconnect(&mut self, enabled: bool) {
        self.auto_reconnect = enabled;
        self.meta.options.auto_reconnect = enabled;
    }

    /// Reconnect with exponential backoff + jitter and replay HELLO/AUTH/SELECT/CLIENT SETNAME.
    pub fn reconnect(&mut self) -> Result<()> {
        if self.eng.is_null() {
            let (eng, cred_box) = open_engine(&self.meta.host, self.meta.port, &self.meta.options)?;
            self.eng = eng;
            self.meta._cred_box = cred_box;
            self.connected = true;
            self.maybe_in_tx = false;
            return Ok(());
        }
        let rc = unsafe { ffi::valkey_rdma_engine_reconnect(self.eng) };
        if rc != ffi::VALKEY_RDMA_FFM_OK {
            self.connected = self.is_connected();
            self.maybe_in_tx = self.in_tx_or_watch();
            return Err(Error::Rdma(format!("reconnect failed: {}", self.last_error())));
        }
        self.connected = true;
        self.maybe_in_tx = self.in_tx_or_watch();
        Ok(())
    }

    pub fn active_transport(&self) -> Transport {
        if self.eng.is_null() {
            return self.meta.options.transport;
        }
        Transport::from_c_int(unsafe { ffi::valkey_rdma_engine_transport(self.eng) })
    }

    pub fn in_transaction(&self) -> bool {
        !self.eng.is_null() && unsafe { ffi::valkey_rdma_engine_in_transaction(self.eng) != 0 }
    }

    pub fn metrics(&self) -> Result<Metrics> {
        if self.eng.is_null() {
            return Err(Error::Rdma("connection is closed".into()));
        }
        let mut raw = ffi::ValkeyRdmaMetrics::default();
        let rc = unsafe { ffi::valkey_rdma_engine_get_metrics(self.eng, &mut raw) };
        if rc != ffi::VALKEY_RDMA_FFM_OK {
            return Err(Error::Rdma("failed to fetch metrics".into()));
        }
        Ok(Metrics {
            tx_bytes: raw.tx_bytes,
            rx_bytes: raw.rx_bytes,
            tx_ops: raw.tx_ops,
            rx_wraps: raw.rx_wraps,
            cq_errors: raw.cq_errors,
            commands_total: raw.commands_total,
            commands_failed: raw.commands_failed,
            reconnects: raw.reconnects,
            retries: raw.retries,
            active_transport: Transport::from_c_int(raw.active_transport),
        })
    }

    pub fn has_watch(&self) -> bool {
        !self.eng.is_null() && unsafe { ffi::valkey_rdma_engine_has_watch(self.eng) != 0 }
    }

    pub fn is_subscribed(&self) -> bool {
        !self.eng.is_null() && unsafe { ffi::valkey_rdma_engine_is_subscribed(self.eng) != 0 }
    }

    /// Returns `true` if session state (DB, auth, RESP version, client name, WATCH, MULTI, or subscriptions)
    /// changed since the initial connection handshake (PL-1).
    pub fn session_changed(&self) -> bool {
        !self.eng.is_null() && unsafe { ffi::valkey_rdma_engine_session_changed(self.eng) != 0 }
    }

    /// Wait up to `timeout_ms` for an unsolicited RESP3 Push frame (e.g. `CLIENT TRACKING` invalidation).
    /// Returns `Ok(None)` on timeout, `Ok(Some(Value))` when a frame arrives, or `Err(Error::Rdma)` on EOF/error.
    pub fn poll_push(&mut self, timeout_ms: i32) -> Result<Option<Value>> {
        if self.eng.is_null() {
            return Err(Error::Rdma("connection is closed".into()));
        }
        let mut raw = ffi::ValkeyRdmaReply::default();
        let rc = unsafe { ffi::valkey_rdma_engine_poll_push(self.eng, timeout_ms, &mut raw) };
        if rc == 0 {
            return Ok(None);
        }
        if rc < 0 {
            self.connected = self.is_connected();
            return Err(Error::Rdma(format!("poll_push failed: {}", self.last_error())));
        }
        Ok(Some(unsafe { crate::value::decode_reply_value(&raw)? }))
    }

    /// Transmit a raw RESP PING without reading the reply (used by push-polling tracking heartbeats).
    pub fn send_ping(&mut self) -> Result<()> {
        if self.eng.is_null() {
            return Err(Error::Rdma("connection is closed".into()));
        }
        let rc = unsafe { ffi::valkey_rdma_engine_send_ping(self.eng) };
        if rc != ffi::VALKEY_RDMA_FFM_OK {
            self.connected = self.is_connected();
            return Err(Error::Rdma(format!("send_ping failed: {}", self.last_error())));
        }
        Ok(())
    }

    #[inline]
    fn in_tx_or_watch(&self) -> bool {
        self.in_transaction() || self.has_watch()
    }

    #[inline]
    fn can_retry_mid_flight(&self, idempotent: bool) -> bool {
        if !self.auto_reconnect || (self.maybe_in_tx && self.in_tx_or_watch()) {
            return false;
        }
        match self.retry_policy {
            RetryPolicy::None => false,
            RetryPolicy::SafeOnly => idempotent,
            RetryPolicy::Always => true,
        }
    }

    #[inline(always)]
    fn ensure_connected(&mut self) -> Result<()> {
        if self.connected {
            return Ok(());
        }
        self.ensure_connected_slow(None)
    }

    #[inline(always)]
    fn ensure_connected_for_cmd(&mut self, cmd: Option<&[u8]>) -> Result<()> {
        if self.connected {
            return Ok(());
        }
        self.ensure_connected_slow(cmd)
    }

    #[cold]
    #[inline(never)]
    fn ensure_connected_slow(&mut self, cmd: Option<&[u8]>) -> Result<()> {
        if self.is_connected() {
            self.connected = true;
            return Ok(());
        }
        if self.in_tx_or_watch() {
            let is_end = cmd.map_or(false, |c| {
                c.eq_ignore_ascii_case(b"EXEC") || c.eq_ignore_ascii_case(b"DISCARD")
            });
            if is_end {
                if !self.eng.is_null() {
                    unsafe { ffi::valkey_rdma_engine_clear_tx_state(self.eng) };
                }
                self.maybe_in_tx = false;
                return Err(Error::Rdma(
                    "connection dropped during MULTI/WATCH transaction; transaction aborted".into(),
                ));
            }
            return Err(Error::Rdma(
                "connection dropped during MULTI/WATCH transaction; send EXEC, DISCARD, or call reconnect()"
                    .into(),
            ));
        }
        if self.auto_reconnect {
            self.reconnect()?;
            Ok(())
        } else {
            Err(Error::Rdma("connection is disconnected".into()))
        }
    }

    #[cold]
    #[inline(never)]
    fn sync_connected_after_error(&mut self) {
        self.connected = self.is_connected();
        if self.maybe_in_tx {
            self.maybe_in_tx = self.in_tx_or_watch();
        }
    }

    pub(crate) fn raw_engine(&mut self) -> *mut ffi::valkey_rdma_engine_t {
        self.eng
    }

    pub(crate) fn last_error(&self) -> String {
        if self.eng.is_null() {
            return "connection is closed".into();
        }
        unsafe {
            let p = ffi::valkey_rdma_engine_last_error(self.eng);
            if p.is_null() {
                "unknown RDMA error".into()
            } else {
                CStr::from_ptr(p).to_string_lossy().into_owned()
            }
        }
    }

    #[cold]
    #[inline(never)]
    fn cmd_error(&self, rc: i32, op: &str) -> Error {
        let msg = self.last_error();
        if rc == ffi::VALKEY_RDMA_FFM_SERVER_ERR {
            Error::Server(msg)
        } else {
            Error::Rdma(format!("{op} failed: {msg}"))
        }
    }

    /* =====================================================================
     * Strings & Keys (Fast C Single-Call Paths)
     * ===================================================================== */

    #[inline]
    pub fn ping(&mut self) -> Result<()> {
        self.ensure_connected()?;
        let mut rc = unsafe { ffi::valkey_rdma_cmd_ping(self.eng) };
        if rc != ffi::VALKEY_RDMA_FFM_OK {
            if rc != ffi::VALKEY_RDMA_FFM_SERVER_ERR {
                self.sync_connected_after_error();
                if self.can_retry_mid_flight(true) && !self.connected {
                    self.reconnect()?;
                    rc = unsafe { ffi::valkey_rdma_cmd_ping(self.eng) };
                    if rc != ffi::VALKEY_RDMA_FFM_OK && rc != ffi::VALKEY_RDMA_FFM_SERVER_ERR {
                        self.sync_connected_after_error();
                    }
                }
            }
            if rc != ffi::VALKEY_RDMA_FFM_OK {
                return Err(self.cmd_error(rc, "PING"));
            }
        }
        Ok(())
    }

    pub fn echo(&mut self, msg: &str) -> Result<String> {
        self.execute(&["ECHO", msg])?.into_string()
    }

    /// Zero-copy `GET`: borrows the reply payload directly from the C engine's RX buffer/arena
    /// with zero heap allocation and zero memory copy.
    ///
    /// Rust's `&mut self` borrow rule statically prevents any subsequent command from invalidating
    /// the returned slice while it is live.
    #[inline]
    pub fn get_ref(&mut self, key: &[u8]) -> Result<Option<&[u8]>> {
        let key_len = checked_arg_len(key.len())?;
        self.ensure_connected()?;
        let mut out_ptr: *const c_void = ptr::null();
        let mut out_len: u32 = 0;
        let mut rc = unsafe {
            ffi::valkey_rdma_cmd_get(
                self.eng,
                key.as_ptr() as *const c_void,
                key_len,
                &mut out_ptr,
                &mut out_len,
            )
        };
        if rc < 0 {
            if rc != ffi::VALKEY_RDMA_FFM_SERVER_ERR {
                self.sync_connected_after_error();
                if self.can_retry_mid_flight(true) && !self.connected {
                    self.reconnect()?;
                    rc = unsafe {
                        ffi::valkey_rdma_cmd_get(
                            self.eng,
                            key.as_ptr() as *const c_void,
                            key_len,
                            &mut out_ptr,
                            &mut out_len,
                        )
                    };
                    if rc < 0 && rc != ffi::VALKEY_RDMA_FFM_SERVER_ERR {
                        self.sync_connected_after_error();
                    }
                }
            }
            if rc < 0 {
                return Err(self.cmd_error(rc, "GET"));
            }
        }
        if rc == 0 {
            return Ok(None);
        }
        let slice = if out_len == 0 || out_ptr.is_null() {
            &[]
        } else {
            unsafe { std::slice::from_raw_parts(out_ptr as *const u8, out_len as usize) }
        };
        Ok(Some(slice))
    }

    /// Zero-copy UTF-8 `GET`: borrows the reply directly from the C engine without allocating.
    #[inline]
    pub fn get_str_ref(&mut self, key: &str) -> Result<Option<&str>> {
        match self.get_ref(key.as_bytes())? {
            None => Ok(None),
            Some(bytes) => std::str::from_utf8(bytes)
                .map(Some)
                .map_err(|e| Error::InvalidArg(format!("GET reply is not valid UTF-8: {e}"))),
        }
    }

    /// Buffer-reusing `GET`: clears `dst` and copies the value into it without allocating once `dst`
    /// has sufficient capacity. Returns `Ok(true)` if the key existed, `Ok(false)` on nil.
    #[inline]
    pub fn get_into(&mut self, key: &[u8], dst: &mut Vec<u8>) -> Result<bool> {
        dst.clear();
        match self.get_ref(key)? {
            None => Ok(false),
            Some(bytes) => {
                dst.extend_from_slice(bytes);
                Ok(true)
            }
        }
    }

    #[inline]
    pub fn get_bytes(&mut self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        Ok(self.get_ref(key)?.map(|s| s.to_vec()))
    }

    #[inline]
    pub fn get(&mut self, key: &str) -> Result<Option<String>> {
        match self.get_ref(key.as_bytes())? {
            None => Ok(None),
            Some(bytes) => match std::str::from_utf8(bytes) {
                Ok(s) => Ok(Some(s.to_owned())),
                Err(e) => Err(Error::InvalidArg(format!("GET reply is not valid UTF-8: {e}"))),
            },
        }
    }

    pub fn set_bytes(&mut self, key: &[u8], val: &[u8]) -> Result<()> {
        let ok = self.set_raw(key, val, 0, ffi::VK_SET_FLAG_NONE)?;
        if ok {
            Ok(())
        } else {
            Err(Error::Rdma("SET returned nil".into()))
        }
    }

    pub fn set(&mut self, key: &str, val: &str) -> Result<()> {
        self.set_bytes(key.as_bytes(), val.as_bytes())
    }

    pub fn set_ex(&mut self, key: &str, seconds: i64, val: &str) -> Result<()> {
        if seconds <= 0 {
            return Err(Error::InvalidArg(format!(
                "set_ex seconds must be > 0, got {seconds}"
            )));
        }
        let px_ms = seconds.checked_mul(1000).ok_or_else(|| {
            Error::InvalidArg(format!("set_ex seconds overflows milliseconds: {seconds}"))
        })?;
        let ok = self.set_raw(key.as_bytes(), val.as_bytes(), px_ms, ffi::VK_SET_FLAG_NONE)?;
        if ok {
            Ok(())
        } else {
            Err(Error::Rdma("SETEX returned nil".into()))
        }
    }

    pub fn set_px(&mut self, key: &str, millis: i64, val: &str) -> Result<()> {
        if millis <= 0 {
            return Err(Error::InvalidArg(format!(
                "set_px millis must be > 0, got {millis}"
            )));
        }
        let ok = self.set_raw(key.as_bytes(), val.as_bytes(), millis, ffi::VK_SET_FLAG_NONE)?;
        if ok {
            Ok(())
        } else {
            Err(Error::Rdma("SETPX returned nil".into()))
        }
    }

    pub fn set_nx(&mut self, key: &str, val: &str) -> Result<bool> {
        self.set_raw(key.as_bytes(), val.as_bytes(), 0, ffi::VK_SET_FLAG_NX)
    }

    pub fn set_xx(&mut self, key: &str, val: &str) -> Result<bool> {
        self.set_raw(key.as_bytes(), val.as_bytes(), 0, ffi::VK_SET_FLAG_XX)
    }

    #[inline]
    fn set_raw(&mut self, key: &[u8], val: &[u8], px_ms: i64, flags: i32) -> Result<bool> {
        if px_ms < 0 {
            return Err(Error::InvalidArg(format!(
                "SET expiry millis must be >= 0, got {px_ms}"
            )));
        }
        let key_len = checked_arg_len(key.len())?;
        let val_len = checked_arg_len(val.len())?;
        self.ensure_connected()?;
        let mut rc = unsafe {
            ffi::valkey_rdma_cmd_set(
                self.eng,
                key.as_ptr() as *const c_void,
                key_len,
                val.as_ptr() as *const c_void,
                val_len,
                px_ms,
                flags,
            )
        };
        if rc < 0 {
            if rc != ffi::VALKEY_RDMA_FFM_SERVER_ERR {
                self.sync_connected_after_error();
                if self.can_retry_mid_flight(false) && !self.connected {
                    self.reconnect()?;
                    rc = unsafe {
                        ffi::valkey_rdma_cmd_set(
                            self.eng,
                            key.as_ptr() as *const c_void,
                            key_len,
                            val.as_ptr() as *const c_void,
                            val_len,
                            px_ms,
                            flags,
                        )
                    };
                    if rc < 0 && rc != ffi::VALKEY_RDMA_FFM_SERVER_ERR {
                        self.sync_connected_after_error();
                    }
                }
            }
            if rc < 0 {
                return Err(self.cmd_error(rc, "SET"));
            }
        }
        Ok(rc == 1)
    }

    #[inline]
    pub fn del(&mut self, key: &str) -> Result<i64> {
        let kb = key.as_bytes();
        let kb_len = checked_arg_len(kb.len())?;
        self.ensure_connected()?;
        let mut rc =
            unsafe { ffi::valkey_rdma_cmd_del(self.eng, kb.as_ptr() as *const c_void, kb_len) };
        if rc < 0 {
            if rc != ffi::VALKEY_RDMA_FFM_SERVER_ERR {
                self.sync_connected_after_error();
                if self.can_retry_mid_flight(false) && !self.connected {
                    self.reconnect()?;
                    rc = unsafe {
                        ffi::valkey_rdma_cmd_del(self.eng, kb.as_ptr() as *const c_void, kb_len)
                    };
                    if rc < 0 && rc != ffi::VALKEY_RDMA_FFM_SERVER_ERR {
                        self.sync_connected_after_error();
                    }
                }
            }
            if rc < 0 {
                return Err(self.cmd_error(rc, "DEL"));
            }
        }
        Ok(rc as i64)
    }

    pub fn incr(&mut self, key: &str) -> Result<i64> {
        self.incr_by(key, 1)
    }

    pub fn decr(&mut self, key: &str) -> Result<i64> {
        self.incr_by(key, -1)
    }

    #[inline]
    pub fn incr_by(&mut self, key: &str, delta: i64) -> Result<i64> {
        let kb = key.as_bytes();
        let kb_len = checked_arg_len(kb.len())?;
        self.ensure_connected()?;
        let mut out_val: i64 = 0;
        let mut rc = unsafe {
            ffi::valkey_rdma_cmd_incrby(
                self.eng,
                kb.as_ptr() as *const c_void,
                kb_len,
                delta,
                &mut out_val,
            )
        };
        if rc != ffi::VALKEY_RDMA_FFM_OK {
            if rc != ffi::VALKEY_RDMA_FFM_SERVER_ERR {
                self.sync_connected_after_error();
                if self.can_retry_mid_flight(false) && !self.connected {
                    self.reconnect()?;
                    rc = unsafe {
                        ffi::valkey_rdma_cmd_incrby(
                            self.eng,
                            kb.as_ptr() as *const c_void,
                            kb_len,
                            delta,
                            &mut out_val,
                        )
                    };
                    if rc != ffi::VALKEY_RDMA_FFM_OK && rc != ffi::VALKEY_RDMA_FFM_SERVER_ERR {
                        self.sync_connected_after_error();
                    }
                }
            }
            if rc != ffi::VALKEY_RDMA_FFM_OK {
                return Err(self.cmd_error(rc, "INCRBY"));
            }
        }
        Ok(out_val)
    }

    pub fn mget(&mut self, keys: &[&str]) -> Result<Vec<Option<String>>> {
        let arr = self
            .exec_prefixed_str(b"MGET", &[b"MGET"], keys)?
            .into_array()?;
        let mut out = Vec::with_capacity(arr.len());
        for v in arr {
            match v {
                Value::Nil => out.push(None),
                other => out.push(Some(other.into_string()?)),
            }
        }
        Ok(out)
    }

    pub fn mset(&mut self, pairs: &[(&str, &str)]) -> Result<()> {
        self.exec_prefixed_pairs(b"MSET", &[b"MSET"], pairs)?;
        Ok(())
    }

    pub fn exists(&mut self, keys: &[&str]) -> Result<i64> {
        self.exec_prefixed_str(b"EXISTS", &[b"EXISTS"], keys)?
            .as_i64()
            .ok_or_else(|| Error::Rdma("EXISTS returned non-integer".into()))
    }

    pub fn expire(&mut self, key: &str, seconds: i64) -> Result<bool> {
        let mut buf = IntBuf::new();
        let s = buf.fmt_i64(seconds);
        Ok(self.execute(&["EXPIRE", key, s])?.as_i64() == Some(1))
    }

    pub fn ttl(&mut self, key: &str) -> Result<i64> {
        self.execute(&["TTL", key])?
            .as_i64()
            .ok_or_else(|| Error::Rdma("TTL returned non-integer".into()))
    }

    /* =====================================================================
     * Hashes
     * ===================================================================== */

    #[inline]
    pub fn hset(&mut self, key: &str, field: &str, val: &str) -> Result<i64> {
        let (kb, fb, vb) = (key.as_bytes(), field.as_bytes(), val.as_bytes());
        let (klen, flen, vlen) = (
            checked_arg_len(kb.len())?,
            checked_arg_len(fb.len())?,
            checked_arg_len(vb.len())?,
        );
        self.ensure_connected()?;
        let mut rc = unsafe {
            ffi::valkey_rdma_cmd_hset(
                self.eng,
                kb.as_ptr() as *const c_void,
                klen,
                fb.as_ptr() as *const c_void,
                flen,
                vb.as_ptr() as *const c_void,
                vlen,
            )
        };
        if rc < 0 {
            if rc != ffi::VALKEY_RDMA_FFM_SERVER_ERR {
                self.sync_connected_after_error();
                if self.can_retry_mid_flight(false) && !self.connected {
                    self.reconnect()?;
                    rc = unsafe {
                        ffi::valkey_rdma_cmd_hset(
                            self.eng,
                            kb.as_ptr() as *const c_void,
                            klen,
                            fb.as_ptr() as *const c_void,
                            flen,
                            vb.as_ptr() as *const c_void,
                            vlen,
                        )
                    };
                    if rc < 0 && rc != ffi::VALKEY_RDMA_FFM_SERVER_ERR {
                        self.sync_connected_after_error();
                    }
                }
            }
            if rc < 0 {
                return Err(self.cmd_error(rc, "HSET"));
            }
        }
        Ok(rc as i64)
    }

    /// Zero-copy `HGET`: borrows the field payload directly from the C engine's RX buffer/arena.
    #[inline]
    pub fn hget_ref(&mut self, key: &[u8], field: &[u8]) -> Result<Option<&[u8]>> {
        let (klen, flen) = (checked_arg_len(key.len())?, checked_arg_len(field.len())?);
        self.ensure_connected()?;
        let mut out_ptr: *const c_void = ptr::null();
        let mut out_len: u32 = 0;
        let mut rc = unsafe {
            ffi::valkey_rdma_cmd_hget(
                self.eng,
                key.as_ptr() as *const c_void,
                klen,
                field.as_ptr() as *const c_void,
                flen,
                &mut out_ptr,
                &mut out_len,
            )
        };
        if rc < 0 {
            if rc != ffi::VALKEY_RDMA_FFM_SERVER_ERR {
                self.sync_connected_after_error();
                if self.can_retry_mid_flight(true) && !self.connected {
                    self.reconnect()?;
                    rc = unsafe {
                        ffi::valkey_rdma_cmd_hget(
                            self.eng,
                            key.as_ptr() as *const c_void,
                            klen,
                            field.as_ptr() as *const c_void,
                            flen,
                            &mut out_ptr,
                            &mut out_len,
                        )
                    };
                    if rc < 0 && rc != ffi::VALKEY_RDMA_FFM_SERVER_ERR {
                        self.sync_connected_after_error();
                    }
                }
            }
            if rc < 0 {
                return Err(self.cmd_error(rc, "HGET"));
            }
        }
        if rc == 0 {
            return Ok(None);
        }
        let slice = if out_len == 0 || out_ptr.is_null() {
            &[]
        } else {
            unsafe { std::slice::from_raw_parts(out_ptr as *const u8, out_len as usize) }
        };
        Ok(Some(slice))
    }

    /// Zero-copy UTF-8 `HGET`: borrows the field value directly from the C engine without allocating.
    #[inline]
    pub fn hget_str_ref(&mut self, key: &str, field: &str) -> Result<Option<&str>> {
        match self.hget_ref(key.as_bytes(), field.as_bytes())? {
            None => Ok(None),
            Some(bytes) => std::str::from_utf8(bytes)
                .map(Some)
                .map_err(|e| Error::InvalidArg(format!("HGET reply is not valid UTF-8: {e}"))),
        }
    }

    #[inline]
    pub fn hget(&mut self, key: &str, field: &str) -> Result<Option<String>> {
        match self.hget_ref(key.as_bytes(), field.as_bytes())? {
            None => Ok(None),
            Some(bytes) => match std::str::from_utf8(bytes) {
                Ok(s) => Ok(Some(s.to_owned())),
                Err(e) => Err(Error::InvalidArg(format!("HGET reply is not valid UTF-8: {e}"))),
            },
        }
    }

    pub fn hdel(&mut self, key: &str, fields: &[&str]) -> Result<i64> {
        self.exec_prefixed_str(b"HDEL", &[b"HDEL", key.as_bytes()], fields)?
            .as_i64()
            .ok_or_else(|| Error::Rdma("HDEL returned non-integer".into()))
    }

    pub fn hgetall(&mut self, key: &str) -> Result<HashMap<String, String>> {
        let rep = self.execute(&["HGETALL", key])?;
        let mut map = HashMap::new();
        match rep {
            Value::Map(entries) => {
                for (k, v) in entries {
                    map.insert(k.into_string()?, v.into_string()?);
                }
            }
            Value::Array(items) => {
                let mut iter = items.into_iter();
                while let (Some(k), Some(v)) = (iter.next(), iter.next()) {
                    map.insert(k.into_string()?, v.into_string()?);
                }
            }
            _ => {}
        }
        Ok(map)
    }

    /* =====================================================================
     * Lists, Sets, Sorted Sets, Streams, Lua & SCAN
     * ===================================================================== */

    pub fn lpush(&mut self, key: &str, values: &[&str]) -> Result<i64> {
        self.push_list(b"LPUSH", key, values)
    }

    pub fn rpush(&mut self, key: &str, values: &[&str]) -> Result<i64> {
        self.push_list(b"RPUSH", key, values)
    }

    fn push_list(&mut self, cmd: &[u8], key: &str, values: &[&str]) -> Result<i64> {
        self.exec_prefixed_str(cmd, &[cmd, key.as_bytes()], values)?
            .as_i64()
            .ok_or_else(|| Error::Rdma("list push returned non-integer".into()))
    }

    pub fn lpop(&mut self, key: &str) -> Result<Option<String>> {
        match self.execute(&["LPOP", key])? {
            Value::Nil => Ok(None),
            v => Ok(Some(v.into_string()?)),
        }
    }

    pub fn rpop(&mut self, key: &str) -> Result<Option<String>> {
        match self.execute(&["RPOP", key])? {
            Value::Nil => Ok(None),
            v => Ok(Some(v.into_string()?)),
        }
    }

    pub fn lrange(&mut self, key: &str, start: i64, stop: i64) -> Result<Vec<String>> {
        let (mut ab, mut bb) = (IntBuf::new(), IntBuf::new());
        let (a, b) = (ab.fmt_i64(start), bb.fmt_i64(stop));
        let arr = self.execute(&["LRANGE", key, a, b])?.into_array()?;
        arr.into_iter().map(Value::into_string).collect()
    }

    pub fn sadd(&mut self, key: &str, members: &[&str]) -> Result<i64> {
        self.exec_prefixed_str(b"SADD", &[b"SADD", key.as_bytes()], members)?
            .as_i64()
            .ok_or_else(|| Error::Rdma("SADD returned non-integer".into()))
    }

    pub fn srem(&mut self, key: &str, members: &[&str]) -> Result<i64> {
        self.exec_prefixed_str(b"SREM", &[b"SREM", key.as_bytes()], members)?
            .as_i64()
            .ok_or_else(|| Error::Rdma("SREM returned non-integer".into()))
    }

    pub fn smembers(&mut self, key: &str) -> Result<Vec<String>> {
        let arr = self.execute(&["SMEMBERS", key])?.into_array()?;
        arr.into_iter().map(Value::into_string).collect()
    }

    pub fn sismember(&mut self, key: &str, member: &str) -> Result<bool> {
        Ok(self.execute(&["SISMEMBER", key, member])?.as_i64() == Some(1))
    }

    pub fn zadd(&mut self, key: &str, score: f64, member: &str) -> Result<i64> {
        let s = score.to_string();
        self.execute(&["ZADD", key, &s, member])?
            .as_i64()
            .ok_or_else(|| Error::Rdma("ZADD returned non-integer".into()))
    }

    pub fn zscore(&mut self, key: &str, member: &str) -> Result<Option<f64>> {
        match self.execute(&["ZSCORE", key, member])? {
            Value::Nil => Ok(None),
            other => other
                .as_f64()
                .map(Some)
                .ok_or_else(|| Error::Rdma("ZSCORE returned non-float".into())),
        }
    }

    pub fn zrange(&mut self, key: &str, start: i64, stop: i64) -> Result<Vec<String>> {
        let (mut ab, mut bb) = (IntBuf::new(), IntBuf::new());
        let (a, b) = (ab.fmt_i64(start), bb.fmt_i64(stop));
        let arr = self.execute(&["ZRANGE", key, a, b])?.into_array()?;
        arr.into_iter().map(Value::into_string).collect()
    }

    pub fn zrem(&mut self, key: &str, members: &[&str]) -> Result<i64> {
        self.exec_prefixed_str(b"ZREM", &[b"ZREM", key.as_bytes()], members)?
            .as_i64()
            .ok_or_else(|| Error::Rdma("ZREM returned non-integer".into()))
    }

    /* =====================================================================
     * Extended Keys, Strings, Hashes, Scans, Geo, HLL, Bitmaps, Functions, Streams & ACL
     * ===================================================================== */

    pub fn get_del(&mut self, key: &str) -> Result<Option<String>> {
        match self.execute(&["GETDEL", key])? {
            Value::Nil => Ok(None),
            v => Ok(Some(v.into_string()?)),
        }
    }

    pub fn get_ex(&mut self, key: &str, ex_secs: Option<i64>, px_ms: Option<i64>, persist: bool) -> Result<Option<String>> {
        let opt_count = usize::from(persist) + usize::from(ex_secs.is_some()) + usize::from(px_ms.is_some());
        if opt_count > 1 {
            return Err(Error::InvalidArg(
                "get_ex accepts at most one of ex_secs, px_ms, or persist".into(),
            ));
        }
        let mut buf = IntBuf::new();
        let res = if persist {
            self.execute(&["GETEX", key, "PERSIST"])?
        } else if let Some(px) = px_ms {
            if px <= 0 {
                return Err(Error::InvalidArg("px_ms must be > 0".into()));
            }
            let s = buf.fmt_i64(px);
            self.execute(&["GETEX", key, "PX", s])?
        } else if let Some(ex) = ex_secs {
            if ex <= 0 {
                return Err(Error::InvalidArg("ex_secs must be > 0".into()));
            }
            let s = buf.fmt_i64(ex);
            self.execute(&["GETEX", key, "EX", s])?
        } else {
            self.execute(&["GETEX", key])?
        };
        match res {
            Value::Nil => Ok(None),
            v => Ok(Some(v.into_string()?)),
        }
    }

    pub fn set_get(&mut self, key: &str, value: &str) -> Result<Option<String>> {
        match self.execute(&["SET", key, value, "GET"])? {
            Value::Nil => Ok(None),
            v => Ok(Some(v.into_string()?)),
        }
    }

    pub fn copy(&mut self, source: &str, destination: &str, replace: bool) -> Result<bool> {
        let val = if replace {
            self.execute(&["COPY", source, destination, "REPLACE"])?
        } else {
            self.execute(&["COPY", source, destination])?
        };
        Ok(val.as_i64() == Some(1))
    }

    pub fn unlink(&mut self, keys: &[&str]) -> Result<i64> {
        if keys.is_empty() {
            return Ok(0);
        }
        self.exec_prefixed_str(b"UNLINK", &[b"UNLINK"], keys)?
            .as_i64()
            .ok_or_else(|| Error::Rdma("UNLINK returned non-integer".into()))
    }

    pub fn persist(&mut self, key: &str) -> Result<bool> {
        Ok(self.execute(&["PERSIST", key])?.as_i64() == Some(1))
    }

    pub fn pexpire(&mut self, key: &str, millis: i64) -> Result<bool> {
        let mut buf = IntBuf::new();
        let ms = buf.fmt_i64(millis);
        Ok(self.execute(&["PEXPIRE", key, ms])?.as_i64() == Some(1))
    }

    pub fn pttl(&mut self, key: &str) -> Result<i64> {
        self.execute(&["PTTL", key])?
            .as_i64()
            .ok_or_else(|| Error::Rdma("PTTL returned non-integer".into()))
    }

    pub fn hscan(&mut self, key: &str, cursor: &str, pattern: Option<&str>, count: Option<usize>) -> Result<HScanResult> {
        let mut cb = IntBuf::new();
        let mut args = [""; 7];
        let mut n = 3;
        args[0] = "HSCAN";
        args[1] = key;
        args[2] = cursor;
        if let Some(p) = pattern {
            args[n] = "MATCH";
            args[n + 1] = p;
            n += 2;
        }
        if let Some(c) = count {
            args[n] = "COUNT";
            args[n + 1] = cb.fmt_usize(c);
            n += 2;
        }
        let mut arr = self.execute(&args[..n])?.into_array()?;
        if arr.len() != 2 {
            return Err(Error::Rdma("HSCAN returned unexpected array length".into()));
        }
        let flat = arr.pop().unwrap().into_array()?;
        let next_cursor = arr.pop().unwrap().into_string()?;
        let mut entries = HashMap::with_capacity(flat.len() / 2);
        let mut iter = flat.into_iter();
        while let (Some(k), Some(v)) = (iter.next(), iter.next()) {
            entries.insert(k.into_string()?, v.into_string()?);
        }
        Ok(HScanResult {
            cursor: next_cursor,
            entries,
        })
    }

    pub fn sscan(&mut self, key: &str, cursor: &str, pattern: Option<&str>, count: Option<usize>) -> Result<ScanResult> {
        let mut cb = IntBuf::new();
        let mut args = [""; 7];
        let mut n = 3;
        args[0] = "SSCAN";
        args[1] = key;
        args[2] = cursor;
        if let Some(p) = pattern {
            args[n] = "MATCH";
            args[n + 1] = p;
            n += 2;
        }
        if let Some(c) = count {
            args[n] = "COUNT";
            args[n + 1] = cb.fmt_usize(c);
            n += 2;
        }
        let mut arr = self.execute(&args[..n])?.into_array()?;
        if arr.len() != 2 {
            return Err(Error::Rdma("SSCAN returned unexpected array length".into()));
        }
        let vals = arr.pop().unwrap().into_array()?;
        let next_cursor = arr.pop().unwrap().into_string()?;
        let keys: Result<Vec<String>> = vals.into_iter().map(Value::into_string).collect();
        Ok(ScanResult {
            cursor: next_cursor,
            keys: keys?,
        })
    }

    pub fn zscan(&mut self, key: &str, cursor: &str, pattern: Option<&str>, count: Option<usize>) -> Result<ZScanResult> {
        let mut cb = IntBuf::new();
        let mut args = [""; 7];
        let mut n = 3;
        args[0] = "ZSCAN";
        args[1] = key;
        args[2] = cursor;
        if let Some(p) = pattern {
            args[n] = "MATCH";
            args[n + 1] = p;
            n += 2;
        }
        if let Some(c) = count {
            args[n] = "COUNT";
            args[n + 1] = cb.fmt_usize(c);
            n += 2;
        }
        let mut arr = self.execute(&args[..n])?.into_array()?;
        if arr.len() != 2 {
            return Err(Error::Rdma("ZSCAN returned unexpected array length".into()));
        }
        let flat = arr.pop().unwrap().into_array()?;
        let next_cursor = arr.pop().unwrap().into_string()?;
        let mut entries = Vec::with_capacity(flat.len() / 2);
        let mut iter = flat.into_iter();
        while let (Some(m), Some(s)) = (iter.next(), iter.next()) {
            let sc = s.as_f64().ok_or_else(|| Error::Rdma("ZSCAN score not float".into()))?;
            entries.push((m.into_string()?, sc));
        }
        Ok(ZScanResult {
            cursor: next_cursor,
            entries,
        })
    }

    pub fn hexpire(&mut self, key: &str, seconds: i64, fields: &[&str]) -> Result<Vec<i64>> {
        let (mut sb, mut nb) = (IntBuf::new(), IntBuf::new());
        let sec_s = sb.fmt_i64(seconds);
        let nf_s = nb.fmt_usize(fields.len());
        let arr = self
            .exec_prefixed_str(
                b"HEXPIRE",
                &[b"HEXPIRE", key.as_bytes(), sec_s.as_bytes(), b"FIELDS", nf_s.as_bytes()],
                fields,
            )?
            .into_array()?;
        arr.into_iter()
            .map(|v| v.as_i64().ok_or_else(|| Error::Rdma("HEXPIRE element not int".into())))
            .collect()
    }

    pub fn httl(&mut self, key: &str, fields: &[&str]) -> Result<Vec<i64>> {
        let mut nb = IntBuf::new();
        let nf_s = nb.fmt_usize(fields.len());
        let arr = self
            .exec_prefixed_str(
                b"HTTL",
                &[b"HTTL", key.as_bytes(), b"FIELDS", nf_s.as_bytes()],
                fields,
            )?
            .into_array()?;
        arr.into_iter()
            .map(|v| v.as_i64().ok_or_else(|| Error::Rdma("HTTL element not int".into())))
            .collect()
    }

    pub fn geoadd(&mut self, key: &str, longitude: f64, latitude: f64, member: &str) -> Result<i64> {
        let (lon, lat) = (longitude.to_string(), latitude.to_string());
        self.execute(&["GEOADD", key, &lon, &lat, member])?
            .as_i64()
            .ok_or_else(|| Error::Rdma("GEOADD returned non-integer".into()))
    }

    pub fn geopos(&mut self, key: &str, members: &[&str]) -> Result<Vec<Option<GeoPoint>>> {
        let arr = self
            .exec_prefixed_str(b"GEOPOS", &[b"GEOPOS", key.as_bytes()], members)?
            .into_array()?;
        let mut out = Vec::with_capacity(arr.len());
        for item in arr {
            match item {
                Value::Nil => out.push(None),
                Value::Array(coords) if coords.len() >= 2 => {
                    let lon = coords[0].as_f64().ok_or_else(|| Error::Rdma("GEOPOS lon not float".into()))?;
                    let lat = coords[1].as_f64().ok_or_else(|| Error::Rdma("GEOPOS lat not float".into()))?;
                    out.push(Some(GeoPoint { longitude: lon, latitude: lat }));
                }
                _ => out.push(None),
            }
        }
        Ok(out)
    }

    pub fn geodist(&mut self, key: &str, member1: &str, member2: &str, unit: &str) -> Result<Option<f64>> {
        match self.execute(&["GEODIST", key, member1, member2, unit])? {
            Value::Nil => Ok(None),
            other => other
                .as_f64()
                .map(Some)
                .ok_or_else(|| Error::Rdma("GEODIST returned non-float".into())),
        }
    }

    pub fn geosearch(
        &mut self,
        key: &str,
        longitude: f64,
        latitude: f64,
        radius: f64,
        unit: &str,
    ) -> Result<Vec<String>> {
        let (lon, lat, rad) = (longitude.to_string(), latitude.to_string(), radius.to_string());
        let arr = self
            .execute(&["GEOSEARCH", key, "FROMLONLAT", &lon, &lat, "BYRADIUS", &rad, unit])?
            .into_array()?;
        arr.into_iter().map(Value::into_string).collect()
    }

    pub fn pfadd(&mut self, key: &str, elements: &[&str]) -> Result<bool> {
        Ok(self
            .exec_prefixed_str(b"PFADD", &[b"PFADD", key.as_bytes()], elements)?
            .as_i64()
            == Some(1))
    }

    pub fn pfcount(&mut self, keys: &[&str]) -> Result<i64> {
        self.exec_prefixed_str(b"PFCOUNT", &[b"PFCOUNT"], keys)?
            .as_i64()
            .ok_or_else(|| Error::Rdma("PFCOUNT returned non-integer".into()))
    }

    pub fn pfmerge(&mut self, dest: &str, sources: &[&str]) -> Result<()> {
        let _ = self.exec_prefixed_str(b"PFMERGE", &[b"PFMERGE", dest.as_bytes()], sources)?;
        Ok(())
    }

    pub fn setbit(&mut self, key: &str, offset: u64, value: bool) -> Result<bool> {
        let mut buf = IntBuf::new();
        let off = buf.fmt_u64(offset);
        let bit = if value { "1" } else { "0" };
        Ok(self.execute(&["SETBIT", key, off, bit])?.as_i64() == Some(1))
    }

    pub fn getbit(&mut self, key: &str, offset: u64) -> Result<bool> {
        let mut buf = IntBuf::new();
        let off = buf.fmt_u64(offset);
        Ok(self.execute(&["GETBIT", key, off])?.as_i64() == Some(1))
    }

    pub fn bitcount(&mut self, key: &str, range: Option<(i64, i64)>) -> Result<i64> {
        let val = match range {
            Some((s, e)) => {
                let (mut sb, mut eb) = (IntBuf::new(), IntBuf::new());
                let (ss, es) = (sb.fmt_i64(s), eb.fmt_i64(e));
                self.execute(&["BITCOUNT", key, ss, es])?
            }
            None => self.execute(&["BITCOUNT", key])?,
        };
        val.as_i64()
            .ok_or_else(|| Error::Rdma("BITCOUNT returned non-integer".into()))
    }

    pub fn bitop(&mut self, op: &str, dest: &str, src_keys: &[&str]) -> Result<i64> {
        self.exec_prefixed_str(
            b"BITOP",
            &[b"BITOP", op.as_bytes(), dest.as_bytes()],
            src_keys,
        )?
        .as_i64()
        .ok_or_else(|| Error::Rdma("BITOP returned non-integer".into()))
    }

    pub fn bitpos(&mut self, key: &str, bit: bool) -> Result<i64> {
        let b = if bit { "1" } else { "0" };
        self.execute(&["BITPOS", key, b])?
            .as_i64()
            .ok_or_else(|| Error::Rdma("BITPOS returned non-integer".into()))
    }

    pub fn script_load(&mut self, script: &str) -> Result<String> {
        self.execute(&["SCRIPT", "LOAD", script])?.into_string()
    }

    pub fn evalsha(&mut self, sha1: &str, keys: &[&str], script_args: &[&str]) -> Result<Value> {
        let mut nb = IntBuf::new();
        let nkeys = nb.fmt_usize(keys.len());
        self.exec_prefixed_two(
            b"EVALSHA",
            &[b"EVALSHA", sha1.as_bytes(), nkeys.as_bytes()],
            keys,
            script_args,
        )
    }

    pub fn function_load(&mut self, code: &str, replace: bool) -> Result<String> {
        if replace {
            self.execute(&["FUNCTION", "LOAD", "REPLACE", code])?.into_string()
        } else {
            self.execute(&["FUNCTION", "LOAD", code])?.into_string()
        }
    }

    pub fn function_delete(&mut self, library_name: &str) -> Result<()> {
        let _ = self.execute(&["FUNCTION", "DELETE", library_name])?;
        Ok(())
    }

    pub fn function_list(&mut self) -> Result<Value> {
        self.execute(&["FUNCTION", "LIST"])
    }

    pub fn fcall(&mut self, function: &str, keys: &[&str], fn_args: &[&str]) -> Result<Value> {
        self.exec_fcall(b"FCALL", function, keys, fn_args)
    }

    pub fn fcall_ro(&mut self, function: &str, keys: &[&str], fn_args: &[&str]) -> Result<Value> {
        self.exec_fcall(b"FCALL_RO", function, keys, fn_args)
    }

    fn exec_fcall(&mut self, cmd: &[u8], function: &str, keys: &[&str], fn_args: &[&str]) -> Result<Value> {
        let mut nb = IntBuf::new();
        let nkeys = nb.fmt_usize(keys.len());
        self.exec_prefixed_two(
            cmd,
            &[cmd, function.as_bytes(), nkeys.as_bytes()],
            keys,
            fn_args,
        )
    }

    pub fn xgroup_create(&mut self, key: &str, group: &str, start_id: &str, mkstream: bool) -> Result<()> {
        if mkstream {
            let _ = self.execute(&["XGROUP", "CREATE", key, group, start_id, "MKSTREAM"])?;
        } else {
            let _ = self.execute(&["XGROUP", "CREATE", key, group, start_id])?;
        }
        Ok(())
    }

    pub fn xreadgroup(
        &mut self,
        group: &str,
        consumer: &str,
        key: &str,
        id: &str,
        count: Option<usize>,
    ) -> Result<Value> {
        match count {
            Some(c) => {
                let mut cb = IntBuf::new();
                let cs = cb.fmt_usize(c);
                self.execute(&["XREADGROUP", "GROUP", group, consumer, "COUNT", cs, "STREAMS", key, id])
            }
            None => self.execute(&["XREADGROUP", "GROUP", group, consumer, "STREAMS", key, id]),
        }
    }

    pub fn xack(&mut self, key: &str, group: &str, ids: &[&str]) -> Result<i64> {
        self.exec_prefixed_str(
            b"XACK",
            &[b"XACK", key.as_bytes(), group.as_bytes()],
            ids,
        )?
        .as_i64()
        .ok_or_else(|| Error::Rdma("XACK returned non-integer".into()))
    }

    pub fn xpending(&mut self, key: &str, group: &str) -> Result<Value> {
        self.execute(&["XPENDING", key, group])
    }

    pub fn xautoclaim(
        &mut self,
        key: &str,
        group: &str,
        consumer: &str,
        min_idle_ms: u64,
        start_id: &str,
        count: Option<usize>,
    ) -> Result<Value> {
        let mut ib = IntBuf::new();
        let idle = ib.fmt_u64(min_idle_ms);
        match count {
            Some(c) => {
                let mut cb = IntBuf::new();
                let cs = cb.fmt_usize(c);
                self.execute(&["XAUTOCLAIM", key, group, consumer, idle, start_id, "COUNT", cs])
            }
            None => self.execute(&["XAUTOCLAIM", key, group, consumer, idle, start_id]),
        }
    }

    pub fn acl_whoami(&mut self) -> Result<String> {
        self.execute(&["ACL", "WHOAMI"])?.into_string()
    }

    pub fn acl_list(&mut self) -> Result<Vec<String>> {
        let arr = self.execute(&["ACL", "LIST"])?.into_array()?;
        arr.into_iter().map(Value::into_string).collect()
    }

    pub fn xadd(&mut self, key: &str, id: &str, fields: &[(&str, &str)]) -> Result<String> {
        self.exec_prefixed_pairs(b"XADD", &[b"XADD", key.as_bytes(), id.as_bytes()], fields)?
            .into_string()
    }

    pub fn eval(&mut self, script: &str, keys: &[&str], script_args: &[&str]) -> Result<Value> {
        let mut nb = IntBuf::new();
        let nkeys = nb.fmt_usize(keys.len());
        self.exec_prefixed_two(
            b"EVAL",
            &[b"EVAL", script.as_bytes(), nkeys.as_bytes()],
            keys,
            script_args,
        )
    }

    pub fn scan(&mut self, cursor: &str, pattern: Option<&str>, count: Option<usize>) -> Result<ScanResult> {
        let mut cb = IntBuf::new();
        let mut args = [""; 6];
        let mut n = 2;
        args[0] = "SCAN";
        args[1] = cursor;
        if let Some(p) = pattern {
            args[n] = "MATCH";
            args[n + 1] = p;
            n += 2;
        }
        if let Some(c) = count {
            args[n] = "COUNT";
            args[n + 1] = cb.fmt_usize(c);
            n += 2;
        }
        let mut arr = self.execute(&args[..n])?.into_array()?;
        if arr.len() != 2 {
            return Err(Error::Rdma("SCAN returned unexpected array length".into()));
        }
        let keys_val = arr.pop().unwrap().into_array()?;
        let next_cursor = arr.pop().unwrap().into_string()?;
        let keys: Result<Vec<String>> = keys_val.into_iter().map(Value::into_string).collect();
        Ok(ScanResult {
            cursor: next_cursor,
            keys: keys?,
        })
    }

    pub fn multi(&mut self) -> Result<()> {
        self.execute(&["MULTI"])?;
        Ok(())
    }

    pub fn exec(&mut self) -> Result<Vec<Value>> {
        self.execute(&["EXEC"])?.into_array()
    }

    /// Execute a MULTI transaction, returning `Ok(None)` if aborted by a WATCH conflict.
    pub fn try_exec(&mut self) -> Result<Option<Vec<Value>>> {
        match self.execute(&["EXEC"])? {
            Value::Nil => Ok(None),
            other => Ok(Some(other.into_array()?)),
        }
    }

    pub fn discard(&mut self) -> Result<()> {
        self.execute(&["DISCARD"])?;
        Ok(())
    }

    /* =====================================================================
     * Generic Zero-Copy Command Execution (Any Valkey Command)
     * ===================================================================== */

    #[inline]
    fn exec_prefixed_str(&mut self, cmd_name: &[u8], prefix: &[&[u8]], rest: &[&str]) -> Result<Value> {
        with_prefixed_str_args(prefix, rest, |argc, ptrs, lens| {
            self.execute_raw_ptrs(cmd_name, argc, ptrs, lens)
        })
    }

    #[inline]
    fn exec_prefixed_pairs(
        &mut self,
        cmd_name: &[u8],
        prefix: &[&[u8]],
        pairs: &[(&str, &str)],
    ) -> Result<Value> {
        with_prefixed_pair_args(prefix, pairs, |argc, ptrs, lens| {
            self.execute_raw_ptrs(cmd_name, argc, ptrs, lens)
        })
    }

    #[inline]
    fn exec_prefixed_two(
        &mut self,
        cmd_name: &[u8],
        prefix: &[&[u8]],
        a: &[&str],
        b: &[&str],
    ) -> Result<Value> {
        with_prefixed_two_slices(prefix, a, b, |argc, ptrs, lens| {
            self.execute_raw_ptrs(cmd_name, argc, ptrs, lens)
        })
    }

    #[inline]
    fn execute_raw_ptrs(
        &mut self,
        cmd_name: &[u8],
        argc: i32,
        ptrs: *const *const c_void,
        lens: *const u32,
    ) -> Result<Value> {
        self.ensure_connected_for_cmd(Some(cmd_name))?;
        let was_in_tx = if self.maybe_in_tx {
            self.in_tx_or_watch()
        } else {
            false
        };

        let mut reply = ffi::ValkeyRdmaReply::default();
        let mut rc = unsafe { ffi::valkey_rdma_cmd_exec(self.eng, argc, ptrs, lens, &mut reply) };
        if rc != ffi::VALKEY_RDMA_FFM_OK {
            self.sync_connected_after_error();
            let is_tx_end =
                cmd_name.eq_ignore_ascii_case(b"EXEC") || cmd_name.eq_ignore_ascii_case(b"DISCARD");
            let is_idempotent = !was_in_tx && is_safe_idempotent_command(cmd_name);
            if !was_in_tx
                && !is_tx_end
                && self.can_retry_mid_flight(is_idempotent)
                && !self.connected
            {
                self.reconnect()?;
                rc = unsafe { ffi::valkey_rdma_cmd_exec(self.eng, argc, ptrs, lens, &mut reply) };
                if rc != ffi::VALKEY_RDMA_FFM_OK {
                    self.sync_connected_after_error();
                }
            }
            if rc != ffi::VALKEY_RDMA_FFM_OK {
                return Err(Error::Rdma(format!("command failed: {}", self.last_error())));
            }
        }
        if self.maybe_in_tx || cmd_may_enter_tx(cmd_name) {
            self.maybe_in_tx = self.in_tx_or_watch();
        }
        unsafe { decode_reply(&reply) }
    }

    #[inline]
    pub fn execute(&mut self, args: &[&str]) -> Result<Value> {
        if args.is_empty() {
            return Err(Error::InvalidArg("command args must not be empty".into()));
        }
        let cmd_name = args[0].as_bytes();
        with_str_args(args, |argc, ptrs, lens| {
            self.execute_raw_ptrs(cmd_name, argc, ptrs, lens)
        })
    }

    #[inline]
    pub fn execute_bytes(&mut self, args: &[&[u8]]) -> Result<Value> {
        if args.is_empty() {
            return Err(Error::InvalidArg("command args must not be empty".into()));
        }
        let cmd_name = args[0];
        with_byte_args(args, |argc, ptrs, lens| {
            self.execute_raw_ptrs(cmd_name, argc, ptrs, lens)
        })
    }

    /* =====================================================================
     * C-Side Zero-Copy Pipelined Batching
     * ===================================================================== */

    /// Begin a C-side zero-copy pipeline batch flushed in a single RDMA doorbell.
    #[inline]
    pub fn batch(&mut self) -> Result<Batch<'_>> {
        if !self.eng.is_null() {
            unsafe { ffi::valkey_rdma_batch_reset(self.eng) };
            // valkey_rdma_batch_reset marks the connection disconnected if a previously
            // leaked (mem::forget) batch had already flushed bytes onto the wire (CE-2).
            self.connected = self.is_connected();
        }
        self.ensure_connected()?;
        let sync_tx = self.maybe_in_tx;
        Ok(Batch {
            conn: self,
            count: 0,
            sync_tx,
        })
    }

    /// Execute `count` pipelined PINGs inside a single C call (zero allocations).
    #[inline]
    pub fn ping_burst(&mut self, count: usize) -> Result<usize> {
        let count_i32 = checked_argc(count)?;
        self.ensure_connected()?;
        let mut rc = unsafe { ffi::valkey_rdma_batch_ping_exec(self.eng, count_i32) };
        if rc < 0 {
            self.sync_connected_after_error();
            if self.can_retry_mid_flight(true) && !self.connected {
                self.reconnect()?;
                rc = unsafe { ffi::valkey_rdma_batch_ping_exec(self.eng, count_i32) };
                if rc < 0 {
                    self.sync_connected_after_error();
                }
            }
            if rc < 0 {
                return Err(Error::Rdma(format!("ping_burst failed: {}", self.last_error())));
            }
        }
        Ok(rc as usize)
    }
}

/// Fluent C-side pipelined batch builder borrowing a [`Connection`].
pub struct Batch<'a> {
    conn: &'a mut Connection,
    count: usize,
    sync_tx: bool,
}

impl<'a> Batch<'a> {
    #[inline]
    pub fn ping(&mut self) -> Result<&mut Self> {
        let rc = unsafe { ffi::valkey_rdma_batch_add_ping(self.conn.eng) };
        if rc != ffi::VALKEY_RDMA_FFM_OK {
            self.conn.sync_connected_after_error();
            return Err(Error::Rdma(format!("batch ping failed: {}", self.conn.last_error())));
        }
        self.count += 1;
        Ok(self)
    }

    #[inline]
    pub fn get_bytes(&mut self, key: &[u8]) -> Result<&mut Self> {
        let klen = checked_arg_len(key.len())?;
        let rc = unsafe {
            ffi::valkey_rdma_batch_add_get(self.conn.eng, key.as_ptr() as *const c_void, klen)
        };
        if rc != ffi::VALKEY_RDMA_FFM_OK {
            self.conn.sync_connected_after_error();
            return Err(Error::Rdma(format!("batch get failed: {}", self.conn.last_error())));
        }
        self.count += 1;
        Ok(self)
    }

    #[inline]
    pub fn get(&mut self, key: &str) -> Result<&mut Self> {
        self.get_bytes(key.as_bytes())
    }

    #[inline]
    pub fn set_bytes(&mut self, key: &[u8], val: &[u8]) -> Result<&mut Self> {
        let (klen, vlen) = (checked_arg_len(key.len())?, checked_arg_len(val.len())?);
        let rc = unsafe {
            ffi::valkey_rdma_batch_add_set(
                self.conn.eng,
                key.as_ptr() as *const c_void,
                klen,
                val.as_ptr() as *const c_void,
                vlen,
            )
        };
        if rc != ffi::VALKEY_RDMA_FFM_OK {
            self.conn.sync_connected_after_error();
            return Err(Error::Rdma(format!("batch set failed: {}", self.conn.last_error())));
        }
        self.count += 1;
        Ok(self)
    }

    #[inline]
    pub fn set(&mut self, key: &str, val: &str) -> Result<&mut Self> {
        self.set_bytes(key.as_bytes(), val.as_bytes())
    }

    #[inline]
    pub fn command(&mut self, args: &[&str]) -> Result<&mut Self> {
        if args.is_empty() {
            return Err(Error::InvalidArg("batch command args must not be empty".into()));
        }
        if cmd_may_enter_tx(args[0].as_bytes()) {
            self.sync_tx = true;
        }
        let eng = self.conn.eng;
        let rc = with_str_args(args, |argc, ptrs, lens| {
            Ok(unsafe { ffi::valkey_rdma_batch_add(eng, argc, ptrs, lens) })
        })?;
        if rc != ffi::VALKEY_RDMA_FFM_OK {
            self.conn.sync_connected_after_error();
            return Err(Error::Rdma(format!("batch add failed: {}", self.conn.last_error())));
        }
        self.count += 1;
        Ok(self)
    }

    #[inline]
    pub fn command_bytes(&mut self, args: &[&[u8]]) -> Result<&mut Self> {
        if args.is_empty() {
            return Err(Error::InvalidArg("batch command args must not be empty".into()));
        }
        if cmd_may_enter_tx(args[0]) {
            self.sync_tx = true;
        }
        let eng = self.conn.eng;
        let rc = with_byte_args(args, |argc, ptrs, lens| {
            Ok(unsafe { ffi::valkey_rdma_batch_add(eng, argc, ptrs, lens) })
        })?;
        if rc != ffi::VALKEY_RDMA_FFM_OK {
            self.conn.sync_connected_after_error();
            return Err(Error::Rdma(format!("batch add failed: {}", self.conn.last_error())));
        }
        self.count += 1;
        Ok(self)
    }

    /// Flush all queued commands in one RDMA doorbell and invoke `f` with a zero-copy borrowed
    /// [`ReplyRef`] for each reply.
    ///
    /// Performs **zero heap allocations** for batches of up to 64 commands.
    pub fn execute_for_each<F>(mut self, mut f: F) -> Result<usize>
    where
        F: FnMut(ReplyRef<'_>),
    {
        let expected = self.count;
        self.count = 0;
        if expected == 0 {
            return Ok(0);
        }
        let mut stack_raw = [ffi::ValkeyRdmaReply::default(); BATCH_STACK_REPLIES];
        let mut heap_raw: Vec<ffi::ValkeyRdmaReply>;
        let buf: &mut [ffi::ValkeyRdmaReply] = if expected <= BATCH_STACK_REPLIES {
            &mut stack_raw[..expected]
        } else {
            heap_raw = vec![ffi::ValkeyRdmaReply::default(); expected];
            &mut heap_raw[..]
        };
        let n = unsafe {
            ffi::valkey_rdma_batch_exec(self.conn.eng, buf.as_mut_ptr(), buf.len() as i32)
        };
        if self.sync_tx {
            self.conn.maybe_in_tx = self.conn.in_tx_or_watch();
        }
        if n < 0 {
            self.conn.sync_connected_after_error();
            return Err(Error::Rdma(format!("batch exec failed: {}", self.conn.last_error())));
        }
        if (n as usize) != expected {
            return Err(Error::Rdma(format!(
                "batch exec reply count mismatch: expected {expected}, got {n}"
            )));
        }
        for r in &buf[..n as usize] {
            f(unsafe { ReplyRef::from_raw(r) });
        }
        Ok(n as usize)
    }

    /// Flush all queued commands in one RDMA doorbell and decode every reply.
    pub fn execute(mut self) -> Result<Vec<Value>> {
        let expected = self.count;
        self.count = 0;
        if expected == 0 {
            return Ok(Vec::new());
        }
        let mut stack_raw = [ffi::ValkeyRdmaReply::default(); BATCH_STACK_REPLIES];
        let mut heap_raw: Vec<ffi::ValkeyRdmaReply>;
        let buf: &mut [ffi::ValkeyRdmaReply] = if expected <= BATCH_STACK_REPLIES {
            &mut stack_raw[..expected]
        } else {
            heap_raw = vec![ffi::ValkeyRdmaReply::default(); expected];
            &mut heap_raw[..]
        };
        let n = unsafe {
            ffi::valkey_rdma_batch_exec(self.conn.eng, buf.as_mut_ptr(), buf.len() as i32)
        };
        if self.sync_tx {
            self.conn.maybe_in_tx = self.conn.in_tx_or_watch();
        }
        if n < 0 {
            self.conn.sync_connected_after_error();
            return Err(Error::Rdma(format!("batch exec failed: {}", self.conn.last_error())));
        }
        if (n as usize) != expected {
            return Err(Error::Rdma(format!(
                "batch exec reply count mismatch: expected {expected}, got {n}"
            )));
        }
        let mut out = Vec::with_capacity(n as usize);
        for r in &buf[..n as usize] {
            // CB-4: Return per-command server errors as Value::Error so sibling results are preserved.
            out.push(unsafe { decode_reply_value(r)? });
        }
        Ok(out)
    }

    /// Flush all queued commands in one RDMA doorbell and discard replies after validating framing.
    pub fn execute_and_discard(mut self) -> Result<usize> {
        let expected = self.count;
        self.count = 0;
        if expected == 0 {
            return Ok(0);
        }
        let n = unsafe { ffi::valkey_rdma_batch_exec(self.conn.eng, ptr::null_mut(), 0) };
        if self.sync_tx {
            self.conn.maybe_in_tx = self.conn.in_tx_or_watch();
        }
        if n < 0 {
            self.conn.sync_connected_after_error();
            return Err(Error::Rdma(format!("batch exec failed: {}", self.conn.last_error())));
        }
        Ok(n as usize)
    }
}

impl<'a> Drop for Batch<'a> {
    fn drop(&mut self) {
        if self.count > 0 && !self.conn.eng.is_null() {
            unsafe { ffi::valkey_rdma_batch_reset(self.conn.eng) };
            self.count = 0;
            // Abandoning a partially flushed batch marks the C connection disconnected (CE-2).
            self.conn.sync_connected_after_error();
        }
    }
}

/* =========================================================================
 * Thread-Safe RDMA Connection Pool (`Send + Sync`)
 * ========================================================================= */

struct PoolInner {
    client: Client,
    max_size: usize,
    borrow_timeout: std::time::Duration,
    idle_timeout: std::time::Duration,
    state: Mutex<PoolState>,
    available: Condvar,
}

struct PooledEntry {
    conn: Connection,
    last_used: Option<std::time::Instant>,
}

struct PoolState {
    idle: Vec<PooledEntry>,
    created: usize,
    waiters: usize,
}

impl PoolInner {
    #[inline]
    fn acquire(&self) -> Result<Connection> {
        let mut deadline: Option<std::time::Instant> = None;
        let check_idle = !self.idle_timeout.is_zero();
        let mut guard = self.state.lock().unwrap();
        loop {
            if let Some(entry) = guard.idle.pop() {
                if check_idle {
                    if let Some(last_used) = entry.last_used {
                        if last_used.elapsed() > self.idle_timeout {
                            guard.created = guard.created.saturating_sub(1);
                            drop(guard);
                            drop(entry);
                            guard = self.state.lock().unwrap();
                            continue;
                        }
                    }
                }
                // Connections in `idle` were already validated connected & clean on return.
                drop(guard);
                return Ok(entry.conn);
            }
            if guard.created < self.max_size {
                guard.created += 1;
                drop(guard);
                match self.client.connect() {
                    Ok(conn) => return Ok(conn),
                    Err(e) => {
                        let mut g = self.state.lock().unwrap();
                        g.created -= 1;
                        if g.waiters > 0 {
                            self.available.notify_one();
                        }
                        return Err(e);
                    }
                }
            }
            let now = std::time::Instant::now();
            let dl = *deadline.get_or_insert_with(|| now + self.borrow_timeout);
            if now >= dl {
                return Err(Error::Rdma(format!(
                    "pool exhausted (max_size={}): borrow timeout",
                    self.max_size
                )));
            }
            guard.waiters += 1;
            let (mut g, res) = self.available.wait_timeout(guard, dl - now).unwrap();
            g.waiters -= 1;
            guard = g;
            if res.timed_out() && guard.idle.is_empty() && guard.created >= self.max_size {
                return Err(Error::Rdma(format!(
                    "pool exhausted (max_size={}): borrow timeout",
                    self.max_size
                )));
            }
        }
    }

    #[inline]
    fn release(&self, mut conn: Connection) {
        // Restore configured client-side auto_reconnect before returning to pool.
        let default_auto = self.client.options.auto_reconnect;
        if conn.auto_reconnect != default_auto {
            conn.set_auto_reconnect(default_auto);
        }
        // PL-1 (D3): Close any connection whose session state changed or dropped;
        // drop evicted connections outside the pool mutex and wake any waiter.
        let reusable = conn.connected && conn.is_connected() && !conn.session_changed();
        let last_used = if reusable && !self.idle_timeout.is_zero() {
            Some(std::time::Instant::now())
        } else {
            None
        };
        let to_drop = {
            let mut guard = self.state.lock().unwrap();
            let ret = if reusable {
                guard.idle.push(PooledEntry { conn, last_used });
                None
            } else {
                guard.created = guard.created.saturating_sub(1);
                Some(conn)
            };
            if guard.waiters > 0 {
                self.available.notify_one();
            }
            ret
        };
        drop(to_drop);
    }
}

struct PoolBorrowGuard<'a> {
    pool: &'a PoolInner,
    conn: Option<Connection>,
}

impl Drop for PoolBorrowGuard<'_> {
    #[inline]
    fn drop(&mut self) {
        if let Some(conn) = self.conn.take() {
            self.pool.release(conn);
        }
    }
}

/// Thread-safe, clonable Valkey-over-RDMA/TCP bounded connection pool (`Send + Sync`).
#[derive(Clone)]
pub struct Pool {
    inner: Arc<PoolInner>,
}

impl Pool {
    pub fn new(client: Client, max_size: usize) -> Result<Self> {
        Self::with_timeouts(
            client,
            max_size,
            std::time::Duration::from_secs(5),
            std::time::Duration::from_secs(60),
        )
    }

    pub fn with_timeouts(
        client: Client,
        max_size: usize,
        borrow_timeout: std::time::Duration,
        idle_timeout: std::time::Duration,
    ) -> Result<Self> {
        if max_size == 0 {
            return Err(Error::InvalidArg("pool max_size must be > 0".into()));
        }
        Ok(Self {
            inner: Arc::new(PoolInner {
                client,
                max_size,
                borrow_timeout,
                idle_timeout,
                state: Mutex::new(PoolState {
                    idle: Vec::with_capacity(max_size),
                    created: 0,
                    waiters: 0,
                }),
                available: Condvar::new(),
            }),
        })
    }

    /// Borrow a connection from the pool with bounded timeout & idle eviction.
    #[inline]
    pub fn get(&self) -> Result<PooledConnection> {
        let conn = self.inner.acquire()?;
        Ok(PooledConnection {
            pool: self.inner.clone(),
            conn: Some(conn),
        })
    }

    /// Convenience helper borrowing a connection for the duration of closure `f`
    /// without atomic `Arc` reference-count churn.
    #[inline]
    pub fn execute<F, T>(&self, f: F) -> Result<T>
    where
        F: FnOnce(&mut Connection) -> Result<T>,
    {
        let mut guard = PoolBorrowGuard {
            pool: &self.inner,
            conn: Some(self.inner.acquire()?),
        };
        f(guard.conn.as_mut().unwrap())
    }
}

/// RAII guard returning its [`Connection`] to the [`Pool`] when dropped.
pub struct PooledConnection {
    pool: Arc<PoolInner>,
    conn: Option<Connection>,
}

impl Deref for PooledConnection {
    type Target = Connection;

    #[inline]
    fn deref(&self) -> &Self::Target {
        self.conn.as_ref().expect("pooled connection active")
    }
}

impl DerefMut for PooledConnection {
    #[inline]
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.conn.as_mut().expect("pooled connection active")
    }
}

impl Drop for PooledConnection {
    #[inline]
    fn drop(&mut self) {
        if let Some(conn) = self.conn.take() {
            self.pool.release(conn);
        }
    }
}

/* =========================================================================
 * Internal Engine Opener
 * ========================================================================= */

pub(crate) fn open_engine(
    host: &str,
    port: u16,
    options: &RdmaOptions,
) -> Result<(*mut ffi::valkey_rdma_engine_t, Option<Box<CredentialsProvider>>)> {
    let c_host = CString::new(host).map_err(|_| Error::InvalidArg("host contains NUL byte".into()))?;
    let c_src = match &options.src_addr {
        Some(s) => Some(
            CString::new(s.as_str())
                .map_err(|_| Error::InvalidArg("src_addr contains NUL byte".into()))?,
        ),
        None => None,
    };
    let c_pass = match options.password.as_deref() {
        Some(p) => Some(
            CString::new(p)
                .map_err(|_| Error::InvalidArg("password contains NUL byte".into()))?,
        ),
        None => None,
    };
    let c_user = match options.username.as_deref() {
        Some(u) => Some(
            CString::new(u)
                .map_err(|_| Error::InvalidArg("username contains NUL byte".into()))?,
        ),
        None => None,
    };
    let c_client_name = match options.client_name.as_deref() {
        Some(cn) => Some(
            CString::new(cn)
                .map_err(|_| Error::InvalidArg("client_name contains NUL byte".into()))?,
        ),
        None => None,
    };
    let c_tls = match &options.tls {
        Some(t) if t.enabled => Some(OwnedCTlsConfig::from_options(t)?),
        _ => None,
    };
    let mut err_buf = [0u8; 256];
    let eng = unsafe {
        if let Some(ref tls) = c_tls {
            ffi::valkey_rdma_engine_connect_tls(
                c_host.as_ptr(),
                port as i32,
                c_src.as_ref().map_or(ptr::null(), |s| s.as_ptr()),
                options.rx_buffer_size,
                options.connect_timeout_ms,
                options.io_timeout_ms,
                if options.busy_poll { 1 } else { 0 },
                options.spin_micros,
                options.transport.as_c_int(),
                options.tcp_fallback_port as i32,
                tls.as_ptr(),
                err_buf.as_mut_ptr() as *mut std::ffi::c_char,
                err_buf.len() as u32,
            )
        } else {
            ffi::valkey_rdma_engine_connect_ex(
                c_host.as_ptr(),
                port as i32,
                c_src.as_ref().map_or(ptr::null(), |s| s.as_ptr()),
                options.rx_buffer_size,
                options.connect_timeout_ms,
                options.io_timeout_ms,
                if options.busy_poll { 1 } else { 0 },
                options.spin_micros,
                options.transport.as_c_int(),
                options.tcp_fallback_port as i32,
                err_buf.as_mut_ptr() as *mut std::ffi::c_char,
                err_buf.len() as u32,
            )
        }
    };
    if eng.is_null() {
        let msg = unsafe { CStr::from_ptr(err_buf.as_ptr() as *const std::ffi::c_char) }
            .to_string_lossy()
            .into_owned();
        return Err(Error::Rdma(format!("Zettuce connect({host}:{port}) failed: {msg}")));
    }

    let mut cred_box: Option<Box<CredentialsProvider>> = None;
    unsafe {
        ffi::valkey_rdma_engine_set_retry_policy(
            eng,
            options.retry_policy.as_c_int(),
            options.max_retries,
            options.base_backoff_ms,
        );
        if options.resp_version == 3 {
            ffi::valkey_rdma_engine_set_resp_version(eng, 3);
        }
        if let Some(ref provider) = options.credentials_provider {
            let mut boxed = Box::new(Arc::clone(provider));
            let ctx_ptr = &mut *boxed as *mut CredentialsProvider as *mut c_void;
            ffi::valkey_rdma_engine_set_cred_cb(eng, Some(rust_cred_trampoline), ctx_ptr);
            cred_box = Some(boxed);
        } else if let Some(ref c_pass) = c_pass {
            ffi::valkey_rdma_engine_set_auth(
                eng,
                c_user.as_ref().map_or(ptr::null(), |u| u.as_ptr()),
                c_pass.as_ptr(),
            );
        }
        if options.database > 0 {
            ffi::valkey_rdma_engine_set_db(eng, options.database);
        }
        if let Some(ref c_cn) = c_client_name {
            ffi::valkey_rdma_engine_set_client_name(eng, c_cn.as_ptr());
        }
    }

    if cred_box.is_some() {
        let rc = unsafe { ffi::valkey_rdma_engine_replay_session(eng) };
        if rc != ffi::VALKEY_RDMA_FFM_OK {
            let msg = unsafe {
                let p = ffi::valkey_rdma_engine_last_error(eng);
                if p.is_null() {
                    "dynamic AUTH / session replay failed".to_owned()
                } else {
                    CStr::from_ptr(p).to_string_lossy().into_owned()
                }
            };
            unsafe { ffi::valkey_rdma_engine_close(eng) };
            drop(cred_box);
            return Err(Error::Rdma(format!(
                "Zettuce connect({host}:{port}) session replay failed: {msg}"
            )));
        }
    } else {
        // Apply initial session handshake commands if configured.
        let need_handshake = options.resp_version == 3
            || options.password.is_some()
            || options.database > 0
            || options.client_name.is_some();
        if need_handshake {
            let mut tmp_conn = Connection {
                eng,
                meta: Box::new(ConnectionMeta {
                    host: host.to_owned(),
                    port,
                    options: options.clone(),
                    _cred_box: None,
                }),
                connected: true,
                maybe_in_tx: false,
                auto_reconnect: options.auto_reconnect,
                retry_policy: options.retry_policy,
            };
            let init_res: Result<()> = (|| {
                if let Some(ref pass) = options.password {
                    if let Some(ref user) = options.username {
                        tmp_conn.execute(&["AUTH", user.as_str(), pass.as_str()])?;
                    } else {
                        tmp_conn.execute(&["AUTH", pass.as_str()])?;
                    }
                }
                if options.resp_version == 3 {
                    tmp_conn.execute(&["HELLO", "3"])?;
                }
                if options.database > 0 {
                    let db_s = options.database.to_string();
                    tmp_conn.execute(&["SELECT", db_s.as_str()])?;
                }
                if let Some(ref cn) = options.client_name {
                    tmp_conn.execute(&["CLIENT", "SETNAME", cn.as_str()])?;
                }
                Ok(())
            })();
            // Disarm tmp_conn's native handle before dropping so host/options/password
            // are properly freed instead of leaked via mem::forget (SE-6).
            let raw = tmp_conn.eng;
            tmp_conn.eng = ptr::null_mut();
            drop(tmp_conn);
            if let Err(e) = init_res {
                unsafe { ffi::valkey_rdma_engine_close(raw) };
                return Err(e);
            }
        }
    }
    // PL-1: Mark configured initial session state as the clean pool baseline.
    unsafe { ffi::valkey_rdma_engine_clear_session_changed(eng) };

    Ok((eng, cred_box))
}
