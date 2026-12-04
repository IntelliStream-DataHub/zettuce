//! C-backed Valkey Cluster client over RDMA with CRC16 slot routing and automatic MOVED/ASK redirects.

use std::ffi::{c_char, c_void, CStr, CString};
use std::ptr;
use std::sync::Arc;

use crate::error::{checked_arg_len, checked_argc, Error, Result};
use crate::ffi;
use crate::options::{
    rust_cred_trampoline, CredentialsProvider, OwnedCTlsConfig, RdmaOptions, ReadFrom,
};
use crate::value::{decode_reply, Value};

/// Compute the Valkey Cluster CRC-16/XMODEM hash slot (0..16383), honoring `{hash-tag}` semantics.
pub fn key_slot(key: &[u8]) -> u16 {
    if let Ok(len) = u32::try_from(key.len()) {
        return unsafe { ffi::valkey_rdma_key_slot(key.as_ptr() as *const c_void, len) };
    }
    // Fallback for >4 GiB slices so length is never truncated to u32 (SE-3).
    let mut start = 0usize;
    let mut end = key.len();
    if let Some(s) = key.iter().position(|&b| b == b'{') {
        if let Some(rel_e) = key[s + 1..].iter().position(|&b| b == b'}') {
            if rel_e > 0 {
                start = s + 1;
                end = s + 1 + rel_e;
            }
        }
    }
    let mut crc: u16 = 0;
    for &byte in &key[start..end] {
        crc ^= (byte as u16) << 8;
        for _ in 0..8 {
            if (crc & 0x8000) != 0 {
                crc = (crc << 1) ^ 0x1021;
            } else {
                crc <<= 1;
            }
        }
    }
    crc & 0x3FFF
}

/// RAII owner of a single-block caller-owned `ValkeyRdmaReply` returned by
/// `valkey_rdma_cluster_exec` (CL-1 / D1). Guarantees `valkey_rdma_reply_free`
/// runs on every exit path, including decoding errors or panics.
struct ReplyGuard(ffi::ValkeyRdmaReply);

impl ReplyGuard {
    fn new() -> Self {
        Self(ffi::ValkeyRdmaReply::default())
    }

    fn error_string(&self) -> Option<String> {
        if self.0.r#type != ffi::VK_REPLY_ERROR {
            return None;
        }
        if self.0.str_len == 0 || self.0.ptr.is_null() {
            return Some(String::new());
        }
        let bytes =
            unsafe { std::slice::from_raw_parts(self.0.ptr as *const u8, self.0.str_len as usize) };
        Some(String::from_utf8_lossy(bytes).into_owned())
    }
}

impl Drop for ReplyGuard {
    fn drop(&mut self) {
        unsafe { ffi::valkey_rdma_reply_free(&mut self.0) };
    }
}

/// Thread-safe Valkey Cluster client backed by `valkey_rdma_cluster_t` in C.
///
/// Maintains a 16,384-slot routing table and persistent RDMA/TCP connections to cluster masters,
/// transparently following `-MOVED` and `-ASK` redirects inside C. Replies are deep-copied into
/// caller-owned memory before releasing internal locks, so `Arc<ClusterClient>` can be safely
/// shared across threads without external synchronization.
pub struct ClusterClient {
    handle: *mut ffi::valkey_rdma_cluster_t,
    _cred_box: Option<Box<CredentialsProvider>>,
}

unsafe impl Send for ClusterClient {}
unsafe impl Sync for ClusterClient {}

impl Drop for ClusterClient {
    fn drop(&mut self) {
        if !self.handle.is_null() {
            unsafe { ffi::valkey_rdma_cluster_close(self.handle) };
            self.handle = ptr::null_mut();
        }
        self._cred_box = None;
    }
}

impl ClusterClient {
    pub fn connect(seed_host: &str, seed_port: u16) -> Result<Self> {
        Self::connect_with_options(seed_host, seed_port, RdmaOptions::defaults())
    }

    pub fn connect_with_options(
        seed_host: &str,
        seed_port: u16,
        options: RdmaOptions,
    ) -> Result<Self> {
        Self::connect_seeds(&format!("{seed_host}:{seed_port}"), options)
    }

    pub fn connect_seeds(seed_endpoints: &str, options: RdmaOptions) -> Result<Self> {
        let c_seeds = CString::new(seed_endpoints)
            .map_err(|_| Error::InvalidArg("seeds contain NUL".into()))?;
        let c_user = match options.username.as_deref() {
            Some(u) => Some(
                CString::new(u)
                    .map_err(|_| Error::InvalidArg("username contains NUL byte".into()))?,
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
        let c_tls = match &options.tls {
            Some(t) if t.enabled => Some(OwnedCTlsConfig::from_options(t)?),
            _ => None,
        };
        let mut cred_box = options
            .credentials_provider
            .as_ref()
            .map(|p| Box::new(Arc::clone(p)));
        let (cred_cb, cred_ctx) = match cred_box.as_mut() {
            Some(b) => (
                Some(rust_cred_trampoline as ffi::ValkeyRdmaCredCb),
                &mut **b as *mut CredentialsProvider as *mut c_void,
            ),
            None => (None, ptr::null_mut()),
        };
        let mut err_buf = [0u8; 256];
        let handle = unsafe {
            if c_tls.is_some() || cred_cb.is_some() {
                ffi::valkey_rdma_cluster_connect_tls(
                    c_seeds.as_ptr(),
                    options.rx_buffer_size,
                    options.connect_timeout_ms,
                    options.io_timeout_ms,
                    if options.busy_poll { 1 } else { 0 },
                    options.spin_micros,
                    options.transport.as_c_int(),
                    options.rdma_port_offset,
                    c_user.as_ref().map_or(ptr::null(), |u| u.as_ptr()),
                    c_pass.as_ref().map_or(ptr::null(), |p| p.as_ptr()),
                    c_tls.as_ref().map_or(ptr::null(), |t| t.as_ptr()),
                    cred_cb,
                    cred_ctx,
                    err_buf.as_mut_ptr() as *mut c_char,
                    err_buf.len() as u32,
                )
            } else {
                ffi::valkey_rdma_cluster_connect_ex(
                    c_seeds.as_ptr(),
                    options.rx_buffer_size,
                    options.connect_timeout_ms,
                    options.io_timeout_ms,
                    if options.busy_poll { 1 } else { 0 },
                    options.spin_micros,
                    options.transport.as_c_int(),
                    options.rdma_port_offset,
                    c_user.as_ref().map_or(ptr::null(), |u| u.as_ptr()),
                    c_pass.as_ref().map_or(ptr::null(), |p| p.as_ptr()),
                    err_buf.as_mut_ptr() as *mut c_char,
                    err_buf.len() as u32,
                )
            }
        };
        if handle.is_null() {
            let msg = unsafe { CStr::from_ptr(err_buf.as_ptr() as *const c_char) }
                .to_string_lossy()
                .into_owned();
            return Err(Error::Rdma(format!(
                "cluster connect({seed_endpoints}) failed: {msg}"
            )));
        }
        let prc = unsafe {
            ffi::valkey_rdma_cluster_set_retry_policy(handle, options.retry_policy.as_c_int())
        };
        if prc != ffi::VALKEY_RDMA_FFM_OK {
            unsafe { ffi::valkey_rdma_cluster_close(handle) };
            return Err(Error::Rdma("cluster set_retry_policy failed".into()));
        }
        if options.read_from != ReadFrom::Master {
            let rfc = unsafe {
                ffi::valkey_rdma_cluster_set_read_from(handle, options.read_from.as_c_int())
            };
            if rfc != ffi::VALKEY_RDMA_FFM_OK {
                unsafe { ffi::valkey_rdma_cluster_close(handle) };
                return Err(Error::Rdma("cluster set_read_from failed".into()));
            }
        }
        if options.connections_per_node != 1 {
            let cpc = unsafe {
                ffi::valkey_rdma_cluster_set_connections_per_node(
                    handle,
                    options.connections_per_node,
                )
            };
            if cpc != ffi::VALKEY_RDMA_FFM_OK {
                unsafe { ffi::valkey_rdma_cluster_close(handle) };
                return Err(Error::InvalidArg(
                    "connections_per_node must be between 1 and 16".into(),
                ));
            }
        }
        if options.topology_refresh_ms != 0 {
            let trc = unsafe {
                ffi::valkey_rdma_cluster_set_topology_refresh_ms(
                    handle,
                    options.topology_refresh_ms,
                )
            };
            if trc != ffi::VALKEY_RDMA_FFM_OK {
                unsafe { ffi::valkey_rdma_cluster_close(handle) };
                return Err(Error::InvalidArg("invalid topology_refresh_ms".into()));
            }
        }
        Ok(Self {
            handle,
            _cred_box: cred_box,
        })
    }

    pub fn set_read_from(&self, read_from: ReadFrom) -> Result<()> {
        let rc =
            unsafe { ffi::valkey_rdma_cluster_set_read_from(self.handle, read_from.as_c_int()) };
        if rc != ffi::VALKEY_RDMA_FFM_OK {
            return Err(Error::Rdma("cluster set_read_from failed".into()));
        }
        Ok(())
    }

    pub fn read_from(&self) -> ReadFrom {
        ReadFrom::from_c_int(unsafe { ffi::valkey_rdma_cluster_get_read_from(self.handle) })
    }

    pub fn set_connections_per_node(&self, count: i32) -> Result<()> {
        let rc = unsafe { ffi::valkey_rdma_cluster_set_connections_per_node(self.handle, count) };
        if rc != ffi::VALKEY_RDMA_FFM_OK {
            return Err(Error::InvalidArg(
                "connections_per_node must be between 1 and 16".into(),
            ));
        }
        Ok(())
    }

    pub fn connections_per_node(&self) -> i32 {
        unsafe { ffi::valkey_rdma_cluster_get_connections_per_node(self.handle) }
    }

    pub fn set_topology_refresh_ms(&self, interval_ms: i32) -> Result<()> {
        let rc =
            unsafe { ffi::valkey_rdma_cluster_set_topology_refresh_ms(self.handle, interval_ms) };
        if rc != ffi::VALKEY_RDMA_FFM_OK {
            return Err(Error::InvalidArg("invalid topology_refresh_ms".into()));
        }
        Ok(())
    }

    pub fn batch(&self) -> Result<ClusterBatch<'_>> {
        let bh = unsafe { ffi::valkey_rdma_cluster_batch_create(self.handle) };
        if bh.is_null() {
            return Err(Error::Rdma(format!(
                "cluster batch_create failed: {}",
                self.last_error()
            )));
        }
        Ok(ClusterBatch {
            cluster: self,
            handle: bh,
        })
    }

    /// Cross-slot scatter-gather MGET across arbitrary keys in exact input order.
    pub fn mget(&self, keys: &[&str]) -> Result<Vec<Option<String>>> {
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        let mut b = self.batch()?;
        for k in keys {
            b.get(k)?;
        }
        let vals = b.execute_checked()?;
        let mut out = Vec::with_capacity(vals.len());
        for v in vals {
            match v {
                Value::Nil => out.push(None),
                Value::Error(msg) => return Err(Error::Server(msg)),
                Value::Bytes(bytes) => out.push(Some(
                    String::from_utf8(bytes)
                        .map_err(|e| Error::InvalidArg(format!("invalid UTF-8: {e}")))?,
                )),
                other => {
                    return Err(Error::Rdma(format!(
                        "cluster mget unexpected reply: {other:?}"
                    )))
                }
            }
        }
        Ok(out)
    }

    /// Cross-slot scatter-gather MSET across arbitrary key-value pairs.
    pub fn mset(&self, pairs: &[(&str, &str)]) -> Result<()> {
        if pairs.is_empty() {
            return Ok(());
        }
        let mut b = self.batch()?;
        for (k, v) in pairs {
            b.set(k, v)?;
        }
        let vals = b.execute_checked()?;
        for v in vals {
            if let Value::Error(msg) = v {
                return Err(Error::Server(msg));
            }
        }
        Ok(())
    }

    /// Cross-slot scatter-gather DEL across arbitrary keys, returning total deleted count.
    pub fn del_multi(&self, keys: &[&str]) -> Result<i64> {
        if keys.is_empty() {
            return Ok(0);
        }
        let mut b = self.batch()?;
        for k in keys {
            b.del(k)?;
        }
        let vals = b.execute_checked()?;
        let mut total = 0i64;
        for v in vals {
            match v {
                Value::Error(msg) => return Err(Error::Server(msg)),
                Value::Int(n) => total += n,
                _ => {}
            }
        }
        Ok(total)
    }

    pub fn node_count(&self) -> usize {
        unsafe { ffi::valkey_rdma_cluster_node_count(self.handle).max(0) as usize }
    }

    pub fn refresh_slots(&self) -> Result<()> {
        let rc = unsafe { ffi::valkey_rdma_cluster_refresh_slots(self.handle) };
        if rc != ffi::VALKEY_RDMA_FFM_OK {
            return Err(Error::Rdma(format!(
                "refresh_slots failed: {}",
                self.last_error()
            )));
        }
        Ok(())
    }

    fn last_error(&self) -> String {
        unsafe {
            let p = ffi::valkey_rdma_cluster_last_error(self.handle);
            if p.is_null() {
                "unknown cluster error".into()
            } else {
                CStr::from_ptr(p).to_string_lossy().into_owned()
            }
        }
    }

    fn exec_reply(
        &self,
        routing_key: &[u8],
        args: &[&[u8]],
        err_prefix: &str,
    ) -> Result<ReplyGuard> {
        let rk_len = checked_arg_len(routing_key.len())?;
        let argc = checked_argc(args.len())?;
        let ptrs: Vec<*const c_void> = args.iter().map(|s| s.as_ptr() as *const c_void).collect();
        let mut lens: Vec<u32> = Vec::with_capacity(args.len());
        for s in args {
            lens.push(checked_arg_len(s.len())?);
        }
        let mut guard = ReplyGuard::new();
        let rc = unsafe {
            ffi::valkey_rdma_cluster_exec(
                self.handle,
                if routing_key.is_empty() {
                    ptr::null()
                } else {
                    routing_key.as_ptr() as *const c_void
                },
                rk_len,
                argc,
                ptrs.as_ptr(),
                lens.as_ptr(),
                &mut guard.0,
            )
        };
        if rc != ffi::VALKEY_RDMA_FFM_OK {
            let msg = guard
                .error_string()
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| self.last_error());
            return Err(Error::Rdma(format!("{err_prefix}: {msg}")));
        }
        Ok(guard)
    }

    pub fn get_bytes(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        let guard = self.exec_reply(key, &[b"GET", key], "cluster GET failed")?;
        match guard.0.r#type {
            ffi::VK_REPLY_NIL => Ok(None),
            ffi::VK_REPLY_ERROR => {
                let msg = guard.error_string().unwrap_or_default();
                Err(Error::Server(msg))
            }
            ffi::VK_REPLY_STRING => {
                let slice = if guard.0.str_len == 0 || guard.0.ptr.is_null() {
                    &[]
                } else {
                    unsafe {
                        std::slice::from_raw_parts(
                            guard.0.ptr as *const u8,
                            guard.0.str_len as usize,
                        )
                    }
                };
                Ok(Some(slice.to_vec()))
            }
            other => Err(Error::Rdma(format!(
                "cluster GET failed: unexpected reply type {other}"
            ))),
        }
    }

    pub fn get(&self, key: &str) -> Result<Option<String>> {
        match self.get_bytes(key.as_bytes())? {
            None => Ok(None),
            Some(b) => String::from_utf8(b)
                .map(Some)
                .map_err(|e| Error::InvalidArg(format!("invalid UTF-8: {e}"))),
        }
    }

    pub fn set(&self, key: &str, val: &str) -> Result<()> {
        let (kb, vb) = (key.as_bytes(), val.as_bytes());
        let guard = self.exec_reply(kb, &[b"SET", kb, vb], "cluster SET failed")?;
        if guard.0.r#type == ffi::VK_REPLY_ERROR {
            let msg = guard.error_string().unwrap_or_default();
            return Err(Error::Server(msg));
        }
        Ok(())
    }

    pub fn del(&self, key: &str) -> Result<i64> {
        let kb = key.as_bytes();
        let guard = self.exec_reply(kb, &[b"DEL", kb], "cluster DEL failed")?;
        if guard.0.r#type == ffi::VK_REPLY_ERROR {
            let msg = guard.error_string().unwrap_or_default();
            return Err(Error::Server(msg));
        }
        Ok(guard.0.integer)
    }

    pub fn incr_by(&self, key: &str, delta: i64) -> Result<i64> {
        let kb = key.as_bytes();
        let delta_str = delta.to_string();
        let guard = self.exec_reply(
            kb,
            &[b"INCRBY", kb, delta_str.as_bytes()],
            "cluster INCRBY failed",
        )?;
        if guard.0.r#type == ffi::VK_REPLY_ERROR {
            let msg = guard.error_string().unwrap_or_default();
            return Err(Error::Server(msg));
        }
        Ok(guard.0.integer)
    }

    pub fn execute(&self, routing_key: &str, args: &[&str]) -> Result<Value> {
        if args.is_empty() {
            return Err(Error::InvalidArg("args must not be empty".into()));
        }
        let byte_args: Vec<&[u8]> = args.iter().map(|s| s.as_bytes()).collect();
        let guard = self.exec_reply(routing_key.as_bytes(), &byte_args, "cluster exec failed")?;
        unsafe { decode_reply(&guard.0) }
    }
}

struct BatchRepliesGuard(Vec<ffi::ValkeyRdmaReply>);

impl Drop for BatchRepliesGuard {
    fn drop(&mut self) {
        if !self.0.is_empty() {
            unsafe {
                ffi::valkey_rdma_cluster_batch_free_replies(
                    self.0.as_mut_ptr(),
                    self.0.len() as i32,
                );
            }
        }
    }
}

/// Shard-aware pipelined batch builder for [`ClusterClient`] (CLU-2).
pub struct ClusterBatch<'a> {
    cluster: &'a ClusterClient,
    handle: *mut ffi::valkey_rdma_cluster_batch_t,
}

impl Drop for ClusterBatch<'_> {
    fn drop(&mut self) {
        if !self.handle.is_null() {
            unsafe { ffi::valkey_rdma_cluster_batch_free(self.handle) };
            self.handle = ptr::null_mut();
        }
    }
}

impl<'a> ClusterBatch<'a> {
    pub fn len(&self) -> usize {
        unsafe { ffi::valkey_rdma_cluster_batch_count(self.handle).max(0) as usize }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn reset(&mut self) -> &mut Self {
        unsafe { ffi::valkey_rdma_cluster_batch_reset(self.handle) };
        self
    }

    pub fn command(&mut self, routing_key: &[u8], args: &[&[u8]]) -> Result<&mut Self> {
        let rk_len = checked_arg_len(routing_key.len())?;
        let argc = checked_argc(args.len())?;
        let ptrs: Vec<*const c_void> = args.iter().map(|s| s.as_ptr() as *const c_void).collect();
        let mut lens: Vec<u32> = Vec::with_capacity(args.len());
        for s in args {
            lens.push(checked_arg_len(s.len())?);
        }
        let rc = unsafe {
            ffi::valkey_rdma_cluster_batch_add(
                self.handle,
                if routing_key.is_empty() {
                    ptr::null()
                } else {
                    routing_key.as_ptr() as *const c_void
                },
                rk_len,
                argc,
                ptrs.as_ptr(),
                lens.as_ptr(),
            )
        };
        if rc != ffi::VALKEY_RDMA_FFM_OK {
            return Err(Error::Rdma(format!(
                "cluster batch add failed: {}",
                self.cluster.last_error()
            )));
        }
        Ok(self)
    }

    pub fn get(&mut self, key: &str) -> Result<&mut Self> {
        let kb = key.as_bytes();
        self.command(kb, &[b"GET", kb])
    }

    pub fn set(&mut self, key: &str, val: &str) -> Result<&mut Self> {
        let (kb, vb) = (key.as_bytes(), val.as_bytes());
        self.command(kb, &[b"SET", kb, vb])
    }

    pub fn del(&mut self, key: &str) -> Result<&mut Self> {
        let kb = key.as_bytes();
        self.command(kb, &[b"DEL", kb])
    }

    pub fn incr_by(&mut self, key: &str, delta: i64) -> Result<&mut Self> {
        let kb = key.as_bytes();
        let d = delta.to_string();
        self.command(kb, &[b"INCRBY", kb, d.as_bytes()])
    }

    /// Execute the batch and return a per-command `Result<Value>`, preserving completed sibling
    /// results while cleanly distinguishing transport failures (`Err(Error::Rdma)`) from server
    /// rejections (`Err(Error::Server)`).
    pub fn execute_results(&mut self) -> Result<Vec<Result<Value>>> {
        let n = self.len();
        if n == 0 {
            return Ok(Vec::new());
        }
        let mut guard = BatchRepliesGuard(vec![ffi::ValkeyRdmaReply::default(); n]);
        let got = unsafe {
            ffi::valkey_rdma_cluster_batch_exec(
                self.handle,
                guard.0.as_mut_ptr(),
                n as i32,
            )
        };
        if got < 0 {
            guard.0.clear();
            return Err(Error::Rdma(format!(
                "cluster batch exec failed: {}",
                self.cluster.last_error()
            )));
        }
        guard.0.truncate(got as usize);
        let mut out = Vec::with_capacity(guard.0.len());
        for rep in &guard.0 {
            if rep.r#type == ffi::VK_REPLY_ERROR {
                let bytes = if rep.str_len == 0 || rep.ptr.is_null() {
                    &[]
                } else {
                    unsafe { std::slice::from_raw_parts(rep.ptr as *const u8, rep.str_len as usize) }
                };
                let msg = String::from_utf8_lossy(bytes).into_owned();
                if rep.integer < 0 {
                    out.push(Err(Error::Rdma(msg)));
                } else {
                    out.push(Err(Error::Server(msg)));
                }
            } else {
                out.push(unsafe { decode_reply(rep) });
            }
        }
        Ok(out)
    }

    /// Execute the batch, returning server rejections as `Value::Error` elements while surfacing
    /// any transport failure as `Err(Error::Rdma)` (never disguised as a server error).
    pub fn execute(&mut self) -> Result<Vec<Value>> {
        let items = self.execute_results()?;
        let mut out = Vec::with_capacity(items.len());
        for item in items {
            match item {
                Ok(v) => out.push(v),
                Err(Error::Server(msg)) => out.push(Value::Error(msg)),
                Err(e) => return Err(e),
            }
        }
        Ok(out)
    }

    fn execute_checked(&mut self) -> Result<Vec<Value>> {
        self.execute()
    }
}
