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
use crate::value::{decode_reply, decode_reply_value, Value};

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

/// Single-owner Valkey-over-RDMA connection backed directly by `valkey_rdma_engine_t`.
///
/// Every hot command (`ping`, `get`, `set`, `del`, `incr_by`, `hget`, `hset`, `execute`,
/// `ping_burst`, and `Batch`) crosses into C once with zero intermediate RESP allocations.
pub struct Connection {
    host: String,
    port: u16,
    options: RdmaOptions,
    eng: *mut ffi::valkey_rdma_engine_t,
    _cred_box: Option<Box<CredentialsProvider>>,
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
        self._cred_box = None;
    }
}

impl Connection {
    pub fn connect(host: &str, port: u16, options: RdmaOptions) -> Result<Self> {
        let (eng, cred_box) = open_engine(host, port, &options)?;
        Ok(Self {
            host: host.to_owned(),
            port,
            options,
            eng,
            _cred_box: cred_box,
        })
    }

    pub fn host(&self) -> &str {
        &self.host
    }

    pub fn port(&self) -> u16 {
        self.port
    }

    pub fn is_connected(&self) -> bool {
        !self.eng.is_null() && unsafe { ffi::valkey_rdma_engine_is_connected(self.eng) != 0 }
    }

    pub fn is_tls(&self) -> bool {
        !self.eng.is_null() && unsafe { ffi::valkey_rdma_engine_is_tls(self.eng) != 0 }
    }

    pub fn is_auto_reconnect(&self) -> bool {
        self.options.auto_reconnect
    }

    pub fn set_auto_reconnect(&mut self, enabled: bool) {
        self.options.auto_reconnect = enabled;
    }

    /// Reconnect with exponential backoff + jitter and replay HELLO/AUTH/SELECT/CLIENT SETNAME.
    pub fn reconnect(&mut self) -> Result<()> {
        if self.eng.is_null() {
            let (eng, cred_box) = open_engine(&self.host, self.port, &self.options)?;
            self.eng = eng;
            self._cred_box = cred_box;
            return Ok(());
        }
        let rc = unsafe { ffi::valkey_rdma_engine_reconnect(self.eng) };
        if rc != ffi::VALKEY_RDMA_FFM_OK {
            return Err(Error::Rdma(format!("reconnect failed: {}", self.last_error())));
        }
        Ok(())
    }

    pub fn active_transport(&self) -> Transport {
        if self.eng.is_null() {
            return self.options.transport;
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
        if !self.options.auto_reconnect || self.in_tx_or_watch() {
            return false;
        }
        match self.options.retry_policy {
            RetryPolicy::None => false,
            RetryPolicy::SafeOnly => idempotent,
            RetryPolicy::Always => true,
        }
    }

    #[inline]
    fn ensure_connected(&mut self) -> Result<()> {
        self.ensure_connected_for_cmd(None)
    }

    fn ensure_connected_for_cmd(&mut self, cmd: Option<&[u8]>) -> Result<()> {
        if self.is_connected() {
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
                return Err(Error::Rdma(
                    "connection dropped during MULTI/WATCH transaction; transaction aborted".into(),
                ));
            }
            return Err(Error::Rdma(
                "connection dropped during MULTI/WATCH transaction; send EXEC, DISCARD, or call reconnect()"
                    .into(),
            ));
        }
        if self.options.auto_reconnect {
            self.reconnect()?;
            Ok(())
        } else {
            Err(Error::Rdma("connection is disconnected".into()))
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

    pub fn ping(&mut self) -> Result<()> {
        self.ensure_connected()?;
        let mut rc = unsafe { ffi::valkey_rdma_cmd_ping(self.eng) };
        if rc != ffi::VALKEY_RDMA_FFM_OK
            && rc != ffi::VALKEY_RDMA_FFM_SERVER_ERR
            && self.can_retry_mid_flight(true)
            && !self.is_connected()
        {
            self.reconnect()?;
            rc = unsafe { ffi::valkey_rdma_cmd_ping(self.eng) };
        }
        if rc != ffi::VALKEY_RDMA_FFM_OK {
            return Err(self.cmd_error(rc, "PING"));
        }
        Ok(())
    }

    pub fn echo(&mut self, msg: &str) -> Result<String> {
        self.execute(&["ECHO", msg])?.into_string()
    }

    pub fn get_bytes(&mut self, key: &[u8]) -> Result<Option<Vec<u8>>> {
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
        if rc < 0
            && rc != ffi::VALKEY_RDMA_FFM_SERVER_ERR
            && self.can_retry_mid_flight(true)
            && !self.is_connected()
        {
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
        }
        if rc < 0 {
            return Err(self.cmd_error(rc, "GET"));
        }
        if rc == 0 {
            return Ok(None);
        }
        let slice = if out_len == 0 || out_ptr.is_null() {
            &[]
        } else {
            unsafe { std::slice::from_raw_parts(out_ptr as *const u8, out_len as usize) }
        };
        Ok(Some(slice.to_vec()))
    }

    pub fn get(&mut self, key: &str) -> Result<Option<String>> {
        match self.get_bytes(key.as_bytes())? {
            None => Ok(None),
            Some(bytes) => String::from_utf8(bytes)
                .map(Some)
                .map_err(|e| Error::InvalidArg(format!("GET reply is not valid UTF-8: {e}"))),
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
        if rc < 0
            && rc != ffi::VALKEY_RDMA_FFM_SERVER_ERR
            && self.can_retry_mid_flight(false)
            && !self.is_connected()
        {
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
        }
        if rc < 0 {
            return Err(self.cmd_error(rc, "SET"));
        }
        Ok(rc == 1)
    }

    pub fn del(&mut self, key: &str) -> Result<i64> {
        let kb = key.as_bytes();
        let kb_len = checked_arg_len(kb.len())?;
        self.ensure_connected()?;
        let mut rc =
            unsafe { ffi::valkey_rdma_cmd_del(self.eng, kb.as_ptr() as *const c_void, kb_len) };
        if rc < 0
            && rc != ffi::VALKEY_RDMA_FFM_SERVER_ERR
            && self.can_retry_mid_flight(false)
            && !self.is_connected()
        {
            self.reconnect()?;
            rc = unsafe {
                ffi::valkey_rdma_cmd_del(self.eng, kb.as_ptr() as *const c_void, kb_len)
            };
        }
        if rc < 0 {
            return Err(self.cmd_error(rc, "DEL"));
        }
        Ok(rc as i64)
    }

    pub fn incr(&mut self, key: &str) -> Result<i64> {
        self.incr_by(key, 1)
    }

    pub fn decr(&mut self, key: &str) -> Result<i64> {
        self.incr_by(key, -1)
    }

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
        if rc != ffi::VALKEY_RDMA_FFM_OK
            && rc != ffi::VALKEY_RDMA_FFM_SERVER_ERR
            && self.can_retry_mid_flight(false)
            && !self.is_connected()
        {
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
        }
        if rc != ffi::VALKEY_RDMA_FFM_OK {
            return Err(self.cmd_error(rc, "INCRBY"));
        }
        Ok(out_val)
    }

    pub fn mget(&mut self, keys: &[&str]) -> Result<Vec<Option<String>>> {
        let mut args: Vec<&[u8]> = Vec::with_capacity(keys.len() + 1);
        args.push(b"MGET");
        for k in keys {
            args.push(k.as_bytes());
        }
        let arr = self.execute_bytes(&args)?.into_array()?;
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
        let mut args: Vec<&[u8]> = Vec::with_capacity(1 + pairs.len() * 2);
        args.push(b"MSET");
        for (k, v) in pairs {
            args.push(k.as_bytes());
            args.push(v.as_bytes());
        }
        self.execute_bytes(&args)?;
        Ok(())
    }

    pub fn exists(&mut self, keys: &[&str]) -> Result<i64> {
        let mut args: Vec<&[u8]> = Vec::with_capacity(keys.len() + 1);
        args.push(b"EXISTS");
        for k in keys {
            args.push(k.as_bytes());
        }
        self.execute_bytes(&args)?
            .as_i64()
            .ok_or_else(|| Error::Rdma("EXISTS returned non-integer".into()))
    }

    pub fn expire(&mut self, key: &str, seconds: i64) -> Result<bool> {
        let s = seconds.to_string();
        Ok(self.execute(&["EXPIRE", key, &s])?.as_i64() == Some(1))
    }

    pub fn ttl(&mut self, key: &str) -> Result<i64> {
        self.execute(&["TTL", key])?
            .as_i64()
            .ok_or_else(|| Error::Rdma("TTL returned non-integer".into()))
    }

    /* =====================================================================
     * Hashes
     * ===================================================================== */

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
        if rc < 0
            && rc != ffi::VALKEY_RDMA_FFM_SERVER_ERR
            && self.can_retry_mid_flight(false)
            && !self.is_connected()
        {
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
        }
        if rc < 0 {
            return Err(self.cmd_error(rc, "HSET"));
        }
        Ok(rc as i64)
    }

    pub fn hget(&mut self, key: &str, field: &str) -> Result<Option<String>> {
        let (kb, fb) = (key.as_bytes(), field.as_bytes());
        let (klen, flen) = (checked_arg_len(kb.len())?, checked_arg_len(fb.len())?);
        self.ensure_connected()?;
        let mut out_ptr: *const c_void = ptr::null();
        let mut out_len: u32 = 0;
        let mut rc = unsafe {
            ffi::valkey_rdma_cmd_hget(
                self.eng,
                kb.as_ptr() as *const c_void,
                klen,
                fb.as_ptr() as *const c_void,
                flen,
                &mut out_ptr,
                &mut out_len,
            )
        };
        if rc < 0
            && rc != ffi::VALKEY_RDMA_FFM_SERVER_ERR
            && self.can_retry_mid_flight(true)
            && !self.is_connected()
        {
            self.reconnect()?;
            rc = unsafe {
                ffi::valkey_rdma_cmd_hget(
                    self.eng,
                    kb.as_ptr() as *const c_void,
                    klen,
                    fb.as_ptr() as *const c_void,
                    flen,
                    &mut out_ptr,
                    &mut out_len,
                )
            };
        }
        if rc < 0 {
            return Err(self.cmd_error(rc, "HGET"));
        }
        if rc == 0 {
            return Ok(None);
        }
        let slice = if out_len == 0 || out_ptr.is_null() {
            &[]
        } else {
            unsafe { std::slice::from_raw_parts(out_ptr as *const u8, out_len as usize) }
        };
        String::from_utf8(slice.to_vec())
            .map(Some)
            .map_err(|e| Error::InvalidArg(format!("HGET reply is not valid UTF-8: {e}")))
    }

    pub fn hdel(&mut self, key: &str, fields: &[&str]) -> Result<i64> {
        let mut args: Vec<&[u8]> = Vec::with_capacity(fields.len() + 2);
        args.push(b"HDEL");
        args.push(key.as_bytes());
        for f in fields {
            args.push(f.as_bytes());
        }
        self.execute_bytes(&args)?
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
        let mut args: Vec<&[u8]> = Vec::with_capacity(values.len() + 2);
        args.push(cmd);
        args.push(key.as_bytes());
        for v in values {
            args.push(v.as_bytes());
        }
        self.execute_bytes(&args)?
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
        let (a, b) = (start.to_string(), stop.to_string());
        let arr = self.execute(&["LRANGE", key, &a, &b])?.into_array()?;
        arr.into_iter().map(Value::into_string).collect()
    }

    pub fn sadd(&mut self, key: &str, members: &[&str]) -> Result<i64> {
        let mut args: Vec<&[u8]> = Vec::with_capacity(members.len() + 2);
        args.push(b"SADD");
        args.push(key.as_bytes());
        for m in members {
            args.push(m.as_bytes());
        }
        self.execute_bytes(&args)?
            .as_i64()
            .ok_or_else(|| Error::Rdma("SADD returned non-integer".into()))
    }

    pub fn srem(&mut self, key: &str, members: &[&str]) -> Result<i64> {
        let mut args: Vec<&[u8]> = Vec::with_capacity(members.len() + 2);
        args.push(b"SREM");
        args.push(key.as_bytes());
        for m in members {
            args.push(m.as_bytes());
        }
        self.execute_bytes(&args)?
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
        let (a, b) = (start.to_string(), stop.to_string());
        let arr = self.execute(&["ZRANGE", key, &a, &b])?.into_array()?;
        arr.into_iter().map(Value::into_string).collect()
    }

    pub fn zrem(&mut self, key: &str, members: &[&str]) -> Result<i64> {
        let mut args: Vec<&[u8]> = Vec::with_capacity(members.len() + 2);
        args.push(b"ZREM");
        args.push(key.as_bytes());
        for m in members {
            args.push(m.as_bytes());
        }
        self.execute_bytes(&args)?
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
        let mut args: Vec<String> = vec!["GETEX".into(), key.into()];
        if persist {
            args.push("PERSIST".into());
        } else if let Some(px) = px_ms {
            if px <= 0 {
                return Err(Error::InvalidArg("px_ms must be > 0".into()));
            }
            args.push("PX".into());
            args.push(px.to_string());
        } else if let Some(ex) = ex_secs {
            if ex <= 0 {
                return Err(Error::InvalidArg("ex_secs must be > 0".into()));
            }
            args.push("EX".into());
            args.push(ex.to_string());
        }
        let refs: Vec<&str> = args.iter().map(String::as_str).collect();
        match self.execute(&refs)? {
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
        let mut args: Vec<&[u8]> = Vec::with_capacity(keys.len() + 1);
        args.push(b"UNLINK");
        for k in keys {
            args.push(k.as_bytes());
        }
        self.execute_bytes(&args)?
            .as_i64()
            .ok_or_else(|| Error::Rdma("UNLINK returned non-integer".into()))
    }

    pub fn persist(&mut self, key: &str) -> Result<bool> {
        Ok(self.execute(&["PERSIST", key])?.as_i64() == Some(1))
    }

    pub fn pexpire(&mut self, key: &str, millis: i64) -> Result<bool> {
        let ms = millis.to_string();
        Ok(self.execute(&["PEXPIRE", key, &ms])?.as_i64() == Some(1))
    }

    pub fn pttl(&mut self, key: &str) -> Result<i64> {
        self.execute(&["PTTL", key])?
            .as_i64()
            .ok_or_else(|| Error::Rdma("PTTL returned non-integer".into()))
    }

    pub fn hscan(&mut self, key: &str, cursor: &str, pattern: Option<&str>, count: Option<usize>) -> Result<HScanResult> {
        let count_s = count.map(|c| c.to_string());
        let mut args: Vec<&str> = vec!["HSCAN", key, cursor];
        if let Some(p) = pattern {
            args.push("MATCH");
            args.push(p);
        }
        if let Some(ref c) = count_s {
            args.push("COUNT");
            args.push(c);
        }
        let mut arr = self.execute(&args)?.into_array()?;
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
        let count_s = count.map(|c| c.to_string());
        let mut args: Vec<&str> = vec!["SSCAN", key, cursor];
        if let Some(p) = pattern {
            args.push("MATCH");
            args.push(p);
        }
        if let Some(ref c) = count_s {
            args.push("COUNT");
            args.push(c);
        }
        let mut arr = self.execute(&args)?.into_array()?;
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
        let count_s = count.map(|c| c.to_string());
        let mut args: Vec<&str> = vec!["ZSCAN", key, cursor];
        if let Some(p) = pattern {
            args.push("MATCH");
            args.push(p);
        }
        if let Some(ref c) = count_s {
            args.push("COUNT");
            args.push(c);
        }
        let mut arr = self.execute(&args)?.into_array()?;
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
        let sec_s = seconds.to_string();
        let nf_s = fields.len().to_string();
        let mut args: Vec<&str> = Vec::with_capacity(5 + fields.len());
        args.extend(["HEXPIRE", key, &sec_s, "FIELDS", &nf_s]);
        args.extend_from_slice(fields);
        let arr = self.execute(&args)?.into_array()?;
        arr.into_iter()
            .map(|v| v.as_i64().ok_or_else(|| Error::Rdma("HEXPIRE element not int".into())))
            .collect()
    }

    pub fn httl(&mut self, key: &str, fields: &[&str]) -> Result<Vec<i64>> {
        let nf_s = fields.len().to_string();
        let mut args: Vec<&str> = Vec::with_capacity(4 + fields.len());
        args.extend(["HTTL", key, "FIELDS", &nf_s]);
        args.extend_from_slice(fields);
        let arr = self.execute(&args)?.into_array()?;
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
        let mut args: Vec<&str> = Vec::with_capacity(2 + members.len());
        args.push("GEOPOS");
        args.push(key);
        args.extend_from_slice(members);
        let arr = self.execute(&args)?.into_array()?;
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
        let mut args: Vec<&str> = Vec::with_capacity(2 + elements.len());
        args.push("PFADD");
        args.push(key);
        args.extend_from_slice(elements);
        Ok(self.execute(&args)?.as_i64() == Some(1))
    }

    pub fn pfcount(&mut self, keys: &[&str]) -> Result<i64> {
        let mut args: Vec<&str> = Vec::with_capacity(1 + keys.len());
        args.push("PFCOUNT");
        args.extend_from_slice(keys);
        self.execute(&args)?
            .as_i64()
            .ok_or_else(|| Error::Rdma("PFCOUNT returned non-integer".into()))
    }

    pub fn pfmerge(&mut self, dest: &str, sources: &[&str]) -> Result<()> {
        let mut args: Vec<&str> = Vec::with_capacity(2 + sources.len());
        args.push("PFMERGE");
        args.push(dest);
        args.extend_from_slice(sources);
        let _ = self.execute(&args)?;
        Ok(())
    }

    pub fn setbit(&mut self, key: &str, offset: u64, value: bool) -> Result<bool> {
        let off = offset.to_string();
        let bit = if value { "1" } else { "0" };
        Ok(self.execute(&["SETBIT", key, &off, bit])?.as_i64() == Some(1))
    }

    pub fn getbit(&mut self, key: &str, offset: u64) -> Result<bool> {
        let off = offset.to_string();
        Ok(self.execute(&["GETBIT", key, &off])?.as_i64() == Some(1))
    }

    pub fn bitcount(&mut self, key: &str, range: Option<(i64, i64)>) -> Result<i64> {
        let val = match range {
            Some((s, e)) => {
                let (ss, es) = (s.to_string(), e.to_string());
                self.execute(&["BITCOUNT", key, &ss, &es])?
            }
            None => self.execute(&["BITCOUNT", key])?,
        };
        val.as_i64()
            .ok_or_else(|| Error::Rdma("BITCOUNT returned non-integer".into()))
    }

    pub fn bitop(&mut self, op: &str, dest: &str, src_keys: &[&str]) -> Result<i64> {
        let mut args: Vec<&str> = Vec::with_capacity(3 + src_keys.len());
        args.extend(["BITOP", op, dest]);
        args.extend_from_slice(src_keys);
        self.execute(&args)?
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
        let nkeys = keys.len().to_string();
        let mut args: Vec<&[u8]> = Vec::with_capacity(3 + keys.len() + script_args.len());
        args.push(b"EVALSHA");
        args.push(sha1.as_bytes());
        args.push(nkeys.as_bytes());
        for k in keys {
            args.push(k.as_bytes());
        }
        for a in script_args {
            args.push(a.as_bytes());
        }
        self.execute_bytes(&args)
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
        let nkeys = keys.len().to_string();
        let mut args: Vec<&[u8]> = Vec::with_capacity(3 + keys.len() + fn_args.len());
        args.push(cmd);
        args.push(function.as_bytes());
        args.push(nkeys.as_bytes());
        for k in keys {
            args.push(k.as_bytes());
        }
        for a in fn_args {
            args.push(a.as_bytes());
        }
        self.execute_bytes(&args)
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
                let cs = c.to_string();
                self.execute(&["XREADGROUP", "GROUP", group, consumer, "COUNT", &cs, "STREAMS", key, id])
            }
            None => self.execute(&["XREADGROUP", "GROUP", group, consumer, "STREAMS", key, id]),
        }
    }

    pub fn xack(&mut self, key: &str, group: &str, ids: &[&str]) -> Result<i64> {
        let mut args: Vec<&str> = Vec::with_capacity(3 + ids.len());
        args.extend(["XACK", key, group]);
        args.extend_from_slice(ids);
        self.execute(&args)?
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
        let idle = min_idle_ms.to_string();
        match count {
            Some(c) => {
                let cs = c.to_string();
                self.execute(&["XAUTOCLAIM", key, group, consumer, &idle, start_id, "COUNT", &cs])
            }
            None => self.execute(&["XAUTOCLAIM", key, group, consumer, &idle, start_id]),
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
        let mut args: Vec<&[u8]> = Vec::with_capacity(3 + fields.len() * 2);
        args.push(b"XADD");
        args.push(key.as_bytes());
        args.push(id.as_bytes());
        for (k, v) in fields {
            args.push(k.as_bytes());
            args.push(v.as_bytes());
        }
        self.execute_bytes(&args)?.into_string()
    }

    pub fn eval(&mut self, script: &str, keys: &[&str], script_args: &[&str]) -> Result<Value> {
        let nkeys = keys.len().to_string();
        let mut args: Vec<&[u8]> = Vec::with_capacity(3 + keys.len() + script_args.len());
        args.push(b"EVAL");
        args.push(script.as_bytes());
        args.push(nkeys.as_bytes());
        for k in keys {
            args.push(k.as_bytes());
        }
        for a in script_args {
            args.push(a.as_bytes());
        }
        self.execute_bytes(&args)
    }

    pub fn scan(&mut self, cursor: &str, pattern: Option<&str>, count: Option<usize>) -> Result<ScanResult> {
        let count_s = count.map(|c| c.to_string());
        let mut args: Vec<&str> = vec!["SCAN", cursor];
        if let Some(p) = pattern {
            args.push("MATCH");
            args.push(p);
        }
        if let Some(ref c) = count_s {
            args.push("COUNT");
            args.push(c);
        }
        let mut arr = self.execute(&args)?.into_array()?;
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

    pub fn execute(&mut self, args: &[&str]) -> Result<Value> {
        let byte_args: Vec<&[u8]> = args.iter().map(|s| s.as_bytes()).collect();
        self.execute_bytes(&byte_args)
    }

    pub fn execute_bytes(&mut self, args: &[&[u8]]) -> Result<Value> {
        if args.is_empty() {
            return Err(Error::InvalidArg("command args must not be empty".into()));
        }
        self.ensure_connected_for_cmd(Some(args[0]))?;
        let was_in_tx = self.in_tx_or_watch();
        let is_tx_end =
            args[0].eq_ignore_ascii_case(b"EXEC") || args[0].eq_ignore_ascii_case(b"DISCARD");

        let argc = checked_argc(args.len())?;
        let mut ptrs: Vec<*const c_void> = Vec::with_capacity(args.len());
        let mut lens: Vec<u32> = Vec::with_capacity(args.len());
        for a in args {
            ptrs.push(a.as_ptr() as *const c_void);
            lens.push(checked_arg_len(a.len())?);
        }

        let mut reply = ffi::ValkeyRdmaReply::default();
        let mut rc = unsafe {
            ffi::valkey_rdma_cmd_exec(
                self.eng,
                argc,
                ptrs.as_ptr(),
                lens.as_ptr(),
                &mut reply,
            )
        };
        let is_idempotent = !was_in_tx && is_safe_idempotent_command(args[0]);
        if rc != ffi::VALKEY_RDMA_FFM_OK
            && !was_in_tx
            && !is_tx_end
            && self.can_retry_mid_flight(is_idempotent)
            && !self.is_connected()
        {
            self.reconnect()?;
            rc = unsafe {
                ffi::valkey_rdma_cmd_exec(
                    self.eng,
                    argc,
                    ptrs.as_ptr(),
                    lens.as_ptr(),
                    &mut reply,
                )
            };
        }
        if rc != ffi::VALKEY_RDMA_FFM_OK {
            return Err(Error::Rdma(format!("command failed: {}", self.last_error())));
        }
        unsafe { decode_reply(&reply) }
    }

    /* =====================================================================
     * C-Side Zero-Copy Pipelined Batching
     * ===================================================================== */

    /// Begin a C-side zero-copy pipeline batch flushed in a single RDMA doorbell.
    pub fn batch(&mut self) -> Result<Batch<'_>> {
        if !self.eng.is_null() {
            unsafe { ffi::valkey_rdma_batch_reset(self.eng) };
        }
        self.ensure_connected()?;
        Ok(Batch { conn: self, count: 0 })
    }

    /// Execute `count` pipelined PINGs inside a single C call (zero allocations).
    pub fn ping_burst(&mut self, count: usize) -> Result<usize> {
        let count_i32 = checked_argc(count)?;
        self.ensure_connected()?;
        let mut rc = unsafe { ffi::valkey_rdma_batch_ping_exec(self.eng, count_i32) };
        if rc < 0 && self.can_retry_mid_flight(true) && !self.is_connected() {
            self.reconnect()?;
            rc = unsafe { ffi::valkey_rdma_batch_ping_exec(self.eng, count_i32) };
        }
        if rc < 0 {
            return Err(Error::Rdma(format!("ping_burst failed: {}", self.last_error())));
        }
        Ok(rc as usize)
    }
}

/// Fluent C-side pipelined batch builder borrowing a [`Connection`].
pub struct Batch<'a> {
    conn: &'a mut Connection,
    count: usize,
}

impl<'a> Batch<'a> {
    pub fn ping(&mut self) -> Result<&mut Self> {
        let rc = unsafe { ffi::valkey_rdma_batch_add_ping(self.conn.eng) };
        if rc != ffi::VALKEY_RDMA_FFM_OK {
            return Err(Error::Rdma(format!("batch ping failed: {}", self.conn.last_error())));
        }
        self.count += 1;
        Ok(self)
    }

    pub fn get(&mut self, key: &str) -> Result<&mut Self> {
        let kb = key.as_bytes();
        let klen = checked_arg_len(kb.len())?;
        let rc = unsafe {
            ffi::valkey_rdma_batch_add_get(self.conn.eng, kb.as_ptr() as *const c_void, klen)
        };
        if rc != ffi::VALKEY_RDMA_FFM_OK {
            return Err(Error::Rdma(format!("batch get failed: {}", self.conn.last_error())));
        }
        self.count += 1;
        Ok(self)
    }

    pub fn set(&mut self, key: &str, val: &str) -> Result<&mut Self> {
        let (kb, vb) = (key.as_bytes(), val.as_bytes());
        let (klen, vlen) = (checked_arg_len(kb.len())?, checked_arg_len(vb.len())?);
        let rc = unsafe {
            ffi::valkey_rdma_batch_add_set(
                self.conn.eng,
                kb.as_ptr() as *const c_void,
                klen,
                vb.as_ptr() as *const c_void,
                vlen,
            )
        };
        if rc != ffi::VALKEY_RDMA_FFM_OK {
            return Err(Error::Rdma(format!("batch set failed: {}", self.conn.last_error())));
        }
        self.count += 1;
        Ok(self)
    }

    pub fn command(&mut self, args: &[&str]) -> Result<&mut Self> {
        let argc = checked_argc(args.len())?;
        let ptrs: Vec<*const c_void> = args.iter().map(|s| s.as_ptr() as *const c_void).collect();
        let mut lens: Vec<u32> = Vec::with_capacity(args.len());
        for s in args {
            lens.push(checked_arg_len(s.len())?);
        }
        let rc = unsafe {
            ffi::valkey_rdma_batch_add(self.conn.eng, argc, ptrs.as_ptr(), lens.as_ptr())
        };
        if rc != ffi::VALKEY_RDMA_FFM_OK {
            return Err(Error::Rdma(format!("batch add failed: {}", self.conn.last_error())));
        }
        self.count += 1;
        Ok(self)
    }

    /// Flush all queued commands in one RDMA doorbell and decode every reply.
    pub fn execute(mut self) -> Result<Vec<Value>> {
        let expected = self.count;
        self.count = 0;
        if expected == 0 {
            return Ok(Vec::new());
        }
        let mut raw = vec![ffi::ValkeyRdmaReply::default(); expected];
        let n = unsafe {
            ffi::valkey_rdma_batch_exec(self.conn.eng, raw.as_mut_ptr(), raw.len() as i32)
        };
        if n < 0 {
            return Err(Error::Rdma(format!("batch exec failed: {}", self.conn.last_error())));
        }
        if (n as usize) != expected {
            return Err(Error::Rdma(format!(
                "batch exec reply count mismatch: expected {expected}, got {n}"
            )));
        }
        let mut out = Vec::with_capacity(n as usize);
        for r in &raw[..n as usize] {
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
        if n < 0 {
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
    last_used: std::time::Instant,
}

struct PoolState {
    idle: Vec<PooledEntry>,
    created: usize,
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
                }),
                available: Condvar::new(),
            }),
        })
    }

    /// Borrow a connection from the pool with bounded timeout & idle eviction.
    pub fn get(&self) -> Result<PooledConnection> {
        let deadline = std::time::Instant::now() + self.inner.borrow_timeout;
        let mut guard = self.inner.state.lock().unwrap();
        loop {
            if let Some(entry) = guard.idle.pop() {
                let expired = !self.inner.idle_timeout.is_zero()
                    && entry.last_used.elapsed() > self.inner.idle_timeout;
                if expired || entry.conn.session_changed() || (!entry.conn.is_connected() && !entry.conn.is_auto_reconnect()) {
                    guard.created = guard.created.saturating_sub(1);
                    drop(guard);
                    drop(entry);
                    guard = self.inner.state.lock().unwrap();
                    continue;
                }
                let mut conn = entry.conn;
                drop(guard);
                if !conn.is_connected() && conn.is_auto_reconnect() {
                    if let Err(e) = conn.reconnect() {
                        drop(conn);
                        let mut g = self.inner.state.lock().unwrap();
                        g.created = g.created.saturating_sub(1);
                        self.inner.available.notify_one();
                        return Err(e);
                    }
                }
                return Ok(PooledConnection {
                    pool: self.inner.clone(),
                    conn: Some(conn),
                });
            }
            if guard.created < self.inner.max_size {
                guard.created += 1;
                drop(guard);
                match self.inner.client.connect() {
                    Ok(conn) => {
                        return Ok(PooledConnection {
                            pool: self.inner.clone(),
                            conn: Some(conn),
                        });
                    }
                    Err(e) => {
                        let mut g = self.inner.state.lock().unwrap();
                        g.created -= 1;
                        self.inner.available.notify_one();
                        return Err(e);
                    }
                }
            }
            let now = std::time::Instant::now();
            if now >= deadline {
                return Err(Error::Rdma(format!(
                    "pool exhausted (max_size={}): borrow timeout",
                    self.inner.max_size
                )));
            }
            let (g, res) = self.inner.available.wait_timeout(guard, deadline - now).unwrap();
            guard = g;
            if res.timed_out() && guard.idle.is_empty() && guard.created >= self.inner.max_size {
                return Err(Error::Rdma(format!(
                    "pool exhausted (max_size={}): borrow timeout",
                    self.inner.max_size
                )));
            }
        }
    }

    /// Convenience helper borrowing a connection for the duration of closure `f`.
    pub fn execute<F, T>(&self, f: F) -> Result<T>
    where
        F: FnOnce(&mut Connection) -> Result<T>,
    {
        let mut conn = self.get()?;
        f(&mut conn)
    }
}

/// RAII guard returning its [`Connection`] to the [`Pool`] when dropped.
pub struct PooledConnection {
    pool: Arc<PoolInner>,
    conn: Option<Connection>,
}

impl Deref for PooledConnection {
    type Target = Connection;

    fn deref(&self) -> &Self::Target {
        self.conn.as_ref().expect("pooled connection active")
    }
}

impl DerefMut for PooledConnection {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.conn.as_mut().expect("pooled connection active")
    }
}

impl Drop for PooledConnection {
    fn drop(&mut self) {
        if let Some(mut conn) = self.conn.take() {
            // Restore configured client-side auto_reconnect before returning to pool.
            conn.set_auto_reconnect(self.pool.client.options.auto_reconnect);
            // PL-1 (D3): Close any connection whose session state changed or dropped;
            // drop evicted connections outside the pool mutex and wake any waiter.
            let reusable = conn.is_connected() && !conn.session_changed();
            let to_drop = {
                let mut guard = self.pool.state.lock().unwrap();
                if reusable {
                    guard.idle.push(PooledEntry {
                        conn,
                        last_used: std::time::Instant::now(),
                    });
                    self.pool.available.notify_one();
                    None
                } else {
                    guard.created = guard.created.saturating_sub(1);
                    self.pool.available.notify_one();
                    Some(conn)
                }
            };
            drop(to_drop);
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
                host: host.to_owned(),
                port,
                options: options.clone(),
                eng,
                _cred_box: None,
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
