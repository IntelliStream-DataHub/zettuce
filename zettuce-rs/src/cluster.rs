//! C-backed Valkey Cluster client over RDMA with CRC16 slot routing and automatic MOVED/ASK redirects.

use std::ffi::{c_char, c_void, CStr, CString};
use std::ptr;

use crate::error::{Error, Result};
use crate::ffi;
use crate::options::RdmaOptions;
use crate::value::{decode_reply, Value};

/// Compute the Valkey Cluster CRC-16/XMODEM hash slot (0..16383), honoring `{hash-tag}` semantics.
pub fn key_slot(key: &[u8]) -> u16 {
    unsafe { ffi::valkey_rdma_key_slot(key.as_ptr() as *const c_void, key.len() as u32) }
}

/// Valkey Cluster client backed by `valkey_rdma_cluster_t` in C.
///
/// Maintains a 16,384-slot routing table and persistent RDMA connections to cluster masters,
/// transparently following `-MOVED` and `-ASK` redirects inside C.
pub struct ClusterClient {
    handle: *mut ffi::valkey_rdma_cluster_t,
}

unsafe impl Send for ClusterClient {}
unsafe impl Sync for ClusterClient {}

impl Drop for ClusterClient {
    fn drop(&mut self) {
        if !self.handle.is_null() {
            unsafe { ffi::valkey_rdma_cluster_close(self.handle) };
            self.handle = ptr::null_mut();
        }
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
        let c_user = options
            .username
            .as_ref()
            .and_then(|u| CString::new(u.as_str()).ok());
        let c_pass = options
            .password
            .as_ref()
            .and_then(|p| CString::new(p.as_str()).ok());
        let mut err_buf = [0u8; 256];
        let handle = unsafe {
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
        Ok(Self { handle })
    }

    pub fn node_count(&self) -> usize {
        unsafe { ffi::valkey_rdma_cluster_node_count(self.handle).max(0) as usize }
    }

    pub fn refresh_slots(&mut self) -> Result<()> {
        let rc = unsafe { ffi::valkey_rdma_cluster_refresh_slots(self.handle) };
        if rc != ffi::VALKEY_RDMA_FFM_OK {
            return Err(Error::Rdma(format!("refresh_slots failed: {}", self.last_error())));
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

    pub fn get_bytes(&mut self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        let mut out_ptr: *const c_void = ptr::null();
        let mut out_len: u32 = 0;
        let rc = unsafe {
            ffi::valkey_rdma_cluster_get(
                self.handle,
                key.as_ptr() as *const c_void,
                key.len() as u32,
                &mut out_ptr,
                &mut out_len,
            )
        };
        if rc < 0 {
            return Err(Error::Rdma(format!("cluster GET failed: {}", self.last_error())));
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
            Some(b) => String::from_utf8(b)
                .map(Some)
                .map_err(|e| Error::InvalidArg(format!("invalid UTF-8: {e}"))),
        }
    }

    pub fn set(&mut self, key: &str, val: &str) -> Result<()> {
        let (kb, vb) = (key.as_bytes(), val.as_bytes());
        let rc = unsafe {
            ffi::valkey_rdma_cluster_set(
                self.handle,
                kb.as_ptr() as *const c_void,
                kb.len() as u32,
                vb.as_ptr() as *const c_void,
                vb.len() as u32,
                0,
                ffi::VK_SET_FLAG_NONE,
            )
        };
        if rc < 0 {
            return Err(Error::Rdma(format!("cluster SET failed: {}", self.last_error())));
        }
        Ok(())
    }

    pub fn del(&mut self, key: &str) -> Result<i64> {
        let kb = key.as_bytes();
        let rc = unsafe {
            ffi::valkey_rdma_cluster_del(self.handle, kb.as_ptr() as *const c_void, kb.len() as u32)
        };
        if rc < 0 {
            return Err(Error::Rdma(format!("cluster DEL failed: {}", self.last_error())));
        }
        Ok(rc as i64)
    }

    pub fn incr_by(&mut self, key: &str, delta: i64) -> Result<i64> {
        let kb = key.as_bytes();
        let mut out_val: i64 = 0;
        let rc = unsafe {
            ffi::valkey_rdma_cluster_incrby(
                self.handle,
                kb.as_ptr() as *const c_void,
                kb.len() as u32,
                delta,
                &mut out_val,
            )
        };
        if rc != ffi::VALKEY_RDMA_FFM_OK {
            return Err(Error::Rdma(format!("cluster INCRBY failed: {}", self.last_error())));
        }
        Ok(out_val)
    }

    pub fn execute(&mut self, routing_key: &str, args: &[&str]) -> Result<Value> {
        if args.is_empty() {
            return Err(Error::InvalidArg("args must not be empty".into()));
        }
        let rk = routing_key.as_bytes();
        let ptrs: Vec<*const c_void> = args.iter().map(|s| s.as_ptr() as *const c_void).collect();
        let lens: Vec<u32> = args.iter().map(|s| s.len() as u32).collect();
        let mut reply = ffi::ValkeyRdmaReply::default();
        let rc = unsafe {
            ffi::valkey_rdma_cluster_exec(
                self.handle,
                rk.as_ptr() as *const c_void,
                rk.len() as u32,
                args.len() as i32,
                ptrs.as_ptr(),
                lens.as_ptr(),
                &mut reply,
            )
        };
        if rc != ffi::VALKEY_RDMA_FFM_OK {
            return Err(Error::Rdma(format!("cluster exec failed: {}", self.last_error())));
        }
        unsafe { decode_reply(&reply) }
    }
}
