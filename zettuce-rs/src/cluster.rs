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
