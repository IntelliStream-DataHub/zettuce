//! C-backed Pub/Sub and Sentinel master discovery over Valkey RDMA.

use std::collections::HashMap;
use std::ffi::{c_char, c_void, CStr, CString};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use crate::connection::{Client, Connection, Pool};
use crate::error::{checked_arg_len, Error, Result};
use crate::ffi;
use crate::options::{
    rust_cred_trampoline, CredentialsProvider, OwnedCTlsConfig, RdmaOptions, ReadFrom, TlsOptions,
    Transport,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PubSubKind {
    None,
    Message,
    PMessage,
    Subscribe,
    Unsubscribe,
    PSubscribe,
    PUnsubscribe,
    SMessage,
    SSubscribe,
    SUnsubscribe,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PubSubMessage {
    pub kind: PubSubKind,
    pub channel: String,
    pub pattern: Option<String>,
    pub payload: Vec<u8>,
    pub sub_count: i64,
}

impl PubSubMessage {
    pub fn payload_str(&self) -> Option<&str> {
        std::str::from_utf8(&self.payload).ok()
    }
}

/// Dedicated Valkey-over-RDMA Pub/Sub connection backed by `valkey_rdma_pubsub_*`.
pub struct PubSub {
    conn: Connection,
}

impl PubSub {
    pub fn connect(host: &str, port: u16) -> Result<Self> {
        Self::connect_with_options(host, port, RdmaOptions::defaults())
    }

    pub fn connect_with_options(host: &str, port: u16, options: RdmaOptions) -> Result<Self> {
        Ok(Self {
            conn: Connection::connect(host, port, options)?,
        })
    }

    fn pubsub_err(&self, rc: i32, ctx: String) -> Error {
        if rc == ffi::VALKEY_RDMA_FFM_SERVER_ERR {
            Error::Server(self.conn.last_error())
        } else {
            Error::Rdma(format!("{ctx}: {}", self.conn.last_error()))
        }
    }

    pub fn subscribe(&mut self, channel: &str) -> Result<()> {
        let cb = channel.as_bytes();
        let clen = checked_arg_len(cb.len())?;
        let rc = unsafe {
            ffi::valkey_rdma_pubsub_subscribe(
                self.conn.raw_engine(),
                cb.as_ptr() as *const c_void,
                clen,
            )
        };
        if rc != ffi::VALKEY_RDMA_FFM_OK {
            return Err(self.pubsub_err(rc, format!("SUBSCRIBE({channel}) failed")));
        }
        Ok(())
    }

    pub fn psubscribe(&mut self, pattern: &str) -> Result<()> {
        let pb = pattern.as_bytes();
        let plen = checked_arg_len(pb.len())?;
        let rc = unsafe {
            ffi::valkey_rdma_pubsub_psubscribe(
                self.conn.raw_engine(),
                pb.as_ptr() as *const c_void,
                plen,
            )
        };
        if rc != ffi::VALKEY_RDMA_FFM_OK {
            return Err(self.pubsub_err(rc, format!("PSUBSCRIBE({pattern}) failed")));
        }
        Ok(())
    }

    pub fn unsubscribe(&mut self, channel: &str) -> Result<()> {
        let cb = channel.as_bytes();
        let clen = checked_arg_len(cb.len())?;
        let rc = unsafe {
            ffi::valkey_rdma_pubsub_unsubscribe(
                self.conn.raw_engine(),
                cb.as_ptr() as *const c_void,
                clen,
            )
        };
        if rc != ffi::VALKEY_RDMA_FFM_OK {
            return Err(self.pubsub_err(rc, format!("UNSUBSCRIBE({channel}) failed")));
        }
        Ok(())
    }

    pub fn ssubscribe(&mut self, shard_channel: &str) -> Result<()> {
        let cb = shard_channel.as_bytes();
        let clen = checked_arg_len(cb.len())?;
        let rc = unsafe {
            ffi::valkey_rdma_pubsub_ssubscribe(
                self.conn.raw_engine(),
                cb.as_ptr() as *const c_void,
                clen,
            )
        };
        if rc != ffi::VALKEY_RDMA_FFM_OK {
            return Err(self.pubsub_err(rc, format!("SSUBSCRIBE({shard_channel}) failed")));
        }
        Ok(())
    }

    pub fn sunsubscribe(&mut self, shard_channel: &str) -> Result<()> {
        let cb = shard_channel.as_bytes();
        let clen = checked_arg_len(cb.len())?;
        let rc = unsafe {
            ffi::valkey_rdma_pubsub_sunsubscribe(
                self.conn.raw_engine(),
                cb.as_ptr() as *const c_void,
                clen,
            )
        };
        if rc != ffi::VALKEY_RDMA_FFM_OK {
            return Err(self.pubsub_err(rc, format!("SUNSUBSCRIBE({shard_channel}) failed")));
        }
        Ok(())
    }

    pub fn publish(&mut self, channel: &str, payload: &[u8]) -> Result<i64> {
        let cb = channel.as_bytes();
        let clen = checked_arg_len(cb.len())?;
        let plen = checked_arg_len(payload.len())?;
        let mut receivers: i64 = 0;
        let rc = unsafe {
            ffi::valkey_rdma_pubsub_publish(
                self.conn.raw_engine(),
                cb.as_ptr() as *const c_void,
                clen,
                payload.as_ptr() as *const c_void,
                plen,
                &mut receivers,
            )
        };
        if rc != ffi::VALKEY_RDMA_FFM_OK {
            return Err(self.pubsub_err(rc, format!("PUBLISH({channel}) failed")));
        }
        Ok(receivers)
    }

    pub fn spublish(&mut self, shard_channel: &str, payload: &[u8]) -> Result<i64> {
        let cb = shard_channel.as_bytes();
        let clen = checked_arg_len(cb.len())?;
        let plen = checked_arg_len(payload.len())?;
        let mut receivers: i64 = 0;
        let rc = unsafe {
            ffi::valkey_rdma_pubsub_spublish(
                self.conn.raw_engine(),
                cb.as_ptr() as *const c_void,
                clen,
                payload.as_ptr() as *const c_void,
                plen,
                &mut receivers,
            )
        };
        if rc != ffi::VALKEY_RDMA_FFM_OK {
            return Err(self.pubsub_err(rc, format!("SPUBLISH({shard_channel}) failed")));
        }
        Ok(receivers)
    }

    /// Wait up to `timeout_ms` for the next Pub/Sub event. Returns `Ok(None)` on timeout.
    pub fn poll(&mut self, timeout_ms: i32) -> Result<Option<PubSubMessage>> {
        let mut raw = ffi::ValkeyRdmaPubSubMsg::default();
        let rc = unsafe {
            ffi::valkey_rdma_pubsub_poll(self.conn.raw_engine(), timeout_ms, &mut raw)
        };
        if rc < 0 {
            return Err(Error::Rdma("Pub/Sub poll failed (disconnected)".into()));
        }
        if rc == 0 {
            return Ok(None);
        }

        let kind = match raw.kind {
            ffi::VK_PUBSUB_MESSAGE => PubSubKind::Message,
            ffi::VK_PUBSUB_PMESSAGE => PubSubKind::PMessage,
            ffi::VK_PUBSUB_SUBSCRIBE => PubSubKind::Subscribe,
            ffi::VK_PUBSUB_UNSUBSCRIBE => PubSubKind::Unsubscribe,
            ffi::VK_PUBSUB_PSUBSCRIBE => PubSubKind::PSubscribe,
            ffi::VK_PUBSUB_PUNSUBSCRIBE => PubSubKind::PUnsubscribe,
            ffi::VK_PUBSUB_SMESSAGE => PubSubKind::SMessage,
            ffi::VK_PUBSUB_SSUBSCRIBE => PubSubKind::SSubscribe,
            ffi::VK_PUBSUB_SUNSUBSCRIBE => PubSubKind::SUnsubscribe,
            _ => PubSubKind::None,
        };

        let channel = unsafe { copy_str(raw.channel_ptr, raw.channel_len) };
        let pattern = if raw.pattern_len > 0 && !raw.pattern_ptr.is_null() {
            Some(unsafe { copy_str(raw.pattern_ptr, raw.pattern_len) })
        } else {
            None
        };
        let payload = if raw.payload_len > 0 && !raw.payload_ptr.is_null() {
            unsafe {
                std::slice::from_raw_parts(raw.payload_ptr as *const u8, raw.payload_len as usize)
                    .to_vec()
            }
        } else {
            Vec::new()
        };

        Ok(Some(PubSubMessage {
            kind,
            channel,
            pattern,
            payload,
            sub_count: raw.sub_count,
        }))
    }
}

unsafe fn copy_str(ptr: *const c_void, len: u32) -> String {
    if len == 0 || ptr.is_null() {
        return String::new();
    }
    let slice = std::slice::from_raw_parts(ptr as *const u8, len as usize);
    String::from_utf8_lossy(slice).into_owned()
}

/* =========================================================================
 * Valkey Sentinel Master Discovery over RDMA
 * ========================================================================= */

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct HostPort {
    pub host: String,
    pub port: u16,
}

pub struct Sentinel;

impl Sentinel {
    pub fn resolve_master(
        sentinel_host: &str,
        sentinel_port: u16,
        master_name: &str,
        timeout_ms: i32,
    ) -> Result<HostPort> {
        Self::resolve_master_with_auth(
            sentinel_host,
            sentinel_port,
            master_name,
            timeout_ms,
            Transport::Auto,
            None,
            None,
        )
    }

    pub fn resolve_master_with_auth(
        sentinel_host: &str,
        sentinel_port: u16,
        master_name: &str,
        timeout_ms: i32,
        transport: Transport,
        username: Option<&str>,
        password: Option<&str>,
    ) -> Result<HostPort> {
        Self::resolve_master_tls(
            sentinel_host,
            sentinel_port,
            master_name,
            timeout_ms,
            transport,
            username,
            password,
            None,
            None,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn resolve_master_tls(
        sentinel_host: &str,
        sentinel_port: u16,
        master_name: &str,
        timeout_ms: i32,
        transport: Transport,
        username: Option<&str>,
        password: Option<&str>,
        tls: Option<&TlsOptions>,
        credentials_provider: Option<&CredentialsProvider>,
    ) -> Result<HostPort> {
        let c_host =
            CString::new(sentinel_host).map_err(|_| Error::InvalidArg("invalid host".into()))?;
        let c_name = CString::new(master_name)
            .map_err(|_| Error::InvalidArg("invalid master_name".into()))?;
        let c_user = match username {
            Some(u) if !u.is_empty() => Some(
                CString::new(u)
                    .map_err(|_| Error::InvalidArg("sentinel username contains NUL".into()))?,
            ),
            _ => None,
        };
        let c_pass = match password {
            Some(p) if !p.is_empty() => Some(
                CString::new(p)
                    .map_err(|_| Error::InvalidArg("sentinel password contains NUL".into()))?,
            ),
            _ => None,
        };
        let c_tls = match tls {
            Some(t) if t.enabled => Some(OwnedCTlsConfig::from_options(t)?),
            _ => None,
        };
        let mut cred_box = credentials_provider.map(|p| Box::new(std::sync::Arc::clone(p)));
        let (cred_cb, cred_ctx) = match cred_box.as_mut() {
            Some(b) => (
                Some(rust_cred_trampoline as ffi::ValkeyRdmaCredCb),
                &mut **b as *mut CredentialsProvider as *mut c_void,
            ),
            None => (None, std::ptr::null_mut()),
        };
        let mut out_host = [0u8; 128];
        let mut out_port: i32 = 0;
        let mut err_buf = [0u8; 256];

        let rc = unsafe {
            ffi::valkey_rdma_sentinel_get_master_tls(
                c_host.as_ptr(),
                sentinel_port as i32,
                c_name.as_ptr(),
                timeout_ms,
                transport.as_c_int(),
                c_user.as_ref().map_or(std::ptr::null(), |u| u.as_ptr()),
                c_pass.as_ref().map_or(std::ptr::null(), |p| p.as_ptr()),
                c_tls.as_ref().map_or(std::ptr::null(), |t| t.as_ptr()),
                cred_cb,
                cred_ctx,
                out_host.as_mut_ptr() as *mut c_char,
                out_host.len() as u32,
                &mut out_port,
                err_buf.as_mut_ptr() as *mut c_char,
                err_buf.len() as u32,
            )
        };
        if rc != ffi::VALKEY_RDMA_FFM_OK {
            let msg = unsafe { CStr::from_ptr(err_buf.as_ptr() as *const c_char) }
                .to_string_lossy()
                .into_owned();
            return Err(Error::Rdma(format!("Sentinel lookup failed: {msg}")));
        }
        let host = unsafe { CStr::from_ptr(out_host.as_ptr() as *const c_char) }
            .to_string_lossy()
            .into_owned();
        Ok(HostPort {
            host,
            port: out_port as u16,
        })
    }

    pub fn connect_master(
        sentinels: &[(&str, u16)],
        master_name: &str,
        options: RdmaOptions,
    ) -> Result<Connection> {
        Self::connect_master_with_auth(sentinels, master_name, options, None, None)
    }

    pub fn connect_master_with_auth(
        sentinels: &[(&str, u16)],
        master_name: &str,
        options: RdmaOptions,
        sentinel_username: Option<&str>,
        sentinel_password: Option<&str>,
    ) -> Result<Connection> {
        let sentinel_tls = options.tls.clone();
        Self::connect_master_tls(
            sentinels,
            master_name,
            options,
            sentinel_username,
            sentinel_password,
            sentinel_tls.as_ref(),
            None,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn connect_master_tls(
        sentinels: &[(&str, u16)],
        master_name: &str,
        options: RdmaOptions,
        sentinel_username: Option<&str>,
        sentinel_password: Option<&str>,
        sentinel_tls: Option<&TlsOptions>,
        sentinel_credentials_provider: Option<&CredentialsProvider>,
    ) -> Result<Connection> {
        if sentinels.is_empty() {
            return Err(Error::InvalidArg("sentinels list must not be empty".into()));
        }
        let sentinel_transport = match options.transport {
            Transport::Rdma => Transport::Auto,
            other => other,
        };
        let effective_tls = sentinel_tls.or(options.tls.as_ref());
        let mut last_err = Error::Rdma("no sentinels available".into());
        for &(host, port) in sentinels {
            match Self::resolve_master_tls(
                host,
                port,
                master_name,
                options.connect_timeout_ms,
                sentinel_transport,
                sentinel_username,
                sentinel_password,
                effective_tls,
                sentinel_credentials_provider,
            ) {
                Ok(master) => return Connection::connect(&master.host, master.port, options),
                Err(e) => last_err = e,
            }
        }
        Err(last_err)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn resolve_replicas_tls(
        sentinel_host: &str,
        sentinel_port: u16,
        master_name: &str,
        timeout_ms: i32,
        transport: Transport,
        username: Option<&str>,
        password: Option<&str>,
        tls: Option<&TlsOptions>,
        credentials_provider: Option<&CredentialsProvider>,
    ) -> Result<Vec<HostPort>> {
        let c_host =
            CString::new(sentinel_host).map_err(|_| Error::InvalidArg("invalid host".into()))?;
        let c_name = CString::new(master_name)
            .map_err(|_| Error::InvalidArg("invalid master_name".into()))?;
        let c_user = match username {
            Some(u) if !u.is_empty() => Some(
                CString::new(u)
                    .map_err(|_| Error::InvalidArg("sentinel username contains NUL".into()))?,
            ),
            _ => None,
        };
        let c_pass = match password {
            Some(p) if !p.is_empty() => Some(
                CString::new(p)
                    .map_err(|_| Error::InvalidArg("sentinel password contains NUL".into()))?,
            ),
            _ => None,
        };
        let c_tls = match tls {
            Some(t) if t.enabled => Some(OwnedCTlsConfig::from_options(t)?),
            _ => None,
        };
        let mut cred_box = credentials_provider.map(|p| Box::new(Arc::clone(p)));
        let (cred_cb, cred_ctx) = match cred_box.as_mut() {
            Some(b) => (
                Some(rust_cred_trampoline as ffi::ValkeyRdmaCredCb),
                &mut **b as *mut CredentialsProvider as *mut c_void,
            ),
            None => (None, std::ptr::null_mut()),
        };
        let mut reps = [ffi::ValkeyRdmaEndpoint::default(); 64];
        let mut err_buf = [0u8; 256];
        let cnt = unsafe {
            ffi::valkey_rdma_sentinel_get_replicas_tls(
                c_host.as_ptr(),
                sentinel_port as i32,
                c_name.as_ptr(),
                timeout_ms,
                transport.as_c_int(),
                c_user.as_ref().map_or(std::ptr::null(), |u| u.as_ptr()),
                c_pass.as_ref().map_or(std::ptr::null(), |p| p.as_ptr()),
                c_tls.as_ref().map_or(std::ptr::null(), |t| t.as_ptr()),
                cred_cb,
                cred_ctx,
                reps.as_mut_ptr(),
                reps.len() as i32,
                err_buf.as_mut_ptr() as *mut c_char,
                err_buf.len() as u32,
            )
        };
        if cnt < 0 {
            let msg = unsafe { CStr::from_ptr(err_buf.as_ptr() as *const c_char) }
                .to_string_lossy()
                .into_owned();
            return Err(Error::Rdma(format!("Sentinel replicas lookup failed: {msg}")));
        }
        Ok(decode_endpoints(&reps[..cnt as usize]))
    }
}

fn decode_endpoints(raw: &[ffi::ValkeyRdmaEndpoint]) -> Vec<HostPort> {
    raw.iter()
        .filter_map(|ep| {
            let host = unsafe { CStr::from_ptr(ep.host.as_ptr()) }
                .to_string_lossy()
                .into_owned();
            if host.is_empty() || ep.port <= 0 || ep.port > 65535 {
                None
            } else {
                Some(HostPort {
                    host,
                    port: ep.port as u16,
                })
            }
        })
        .collect()
}

/// Background live Valkey Sentinel topology watcher (`+switch-master` Pub/Sub + periodic polling).
pub struct SentinelWatcher {
    handle: *mut ffi::valkey_rdma_sentinel_watcher_t,
    _cred_box: Option<Box<CredentialsProvider>>,
}

unsafe impl Send for SentinelWatcher {}
unsafe impl Sync for SentinelWatcher {}

impl Drop for SentinelWatcher {
    fn drop(&mut self) {
        if !self.handle.is_null() {
            unsafe { ffi::valkey_rdma_sentinel_watcher_stop(self.handle) };
            self.handle = std::ptr::null_mut();
        }
        self._cred_box = None;
    }
}

impl SentinelWatcher {
    #[allow(clippy::too_many_arguments)]
    pub fn start(
        sentinels: &[(&str, u16)],
        master_name: &str,
        poll_interval_ms: i32,
        options: &RdmaOptions,
        sentinel_username: Option<&str>,
        sentinel_password: Option<&str>,
        sentinel_tls: Option<&TlsOptions>,
        sentinel_credentials_provider: Option<&CredentialsProvider>,
    ) -> Result<Self> {
        if sentinels.is_empty() {
            return Err(Error::InvalidArg("sentinels must not be empty".into()));
        }
        let endpoints = sentinels
            .iter()
            .map(|(h, p)| format!("{h}:{p}"))
            .collect::<Vec<_>>()
            .join(",");
        let c_eps = CString::new(endpoints)
            .map_err(|_| Error::InvalidArg("sentinel endpoints contain NUL".into()))?;
        let c_name = CString::new(master_name)
            .map_err(|_| Error::InvalidArg("master_name contains NUL".into()))?;
        let c_user = match sentinel_username {
            Some(u) if !u.is_empty() => Some(
                CString::new(u)
                    .map_err(|_| Error::InvalidArg("sentinel username contains NUL".into()))?,
            ),
            _ => None,
        };
        let c_pass = match sentinel_password {
            Some(p) if !p.is_empty() => Some(
                CString::new(p)
                    .map_err(|_| Error::InvalidArg("sentinel password contains NUL".into()))?,
            ),
            _ => None,
        };
        let effective_tls = sentinel_tls.or(options.tls.as_ref());
        let c_tls = match effective_tls {
            Some(t) if t.enabled => Some(OwnedCTlsConfig::from_options(t)?),
            _ => None,
        };
        let mut cred_box = sentinel_credentials_provider.map(|p| Box::new(Arc::clone(p)));
        let (cred_cb, cred_ctx) = match cred_box.as_mut() {
            Some(b) => (
                Some(rust_cred_trampoline as ffi::ValkeyRdmaCredCb),
                &mut **b as *mut CredentialsProvider as *mut c_void,
            ),
            None => (None, std::ptr::null_mut()),
        };
        let tr = match options.transport {
            Transport::Rdma => Transport::Auto,
            other => other,
        };
        let mut err_buf = [0u8; 256];
        let handle = unsafe {
            ffi::valkey_rdma_sentinel_watcher_start(
                c_eps.as_ptr(),
                c_name.as_ptr(),
                poll_interval_ms,
                options.connect_timeout_ms,
                options.io_timeout_ms,
                tr.as_c_int(),
                c_user.as_ref().map_or(std::ptr::null(), |u| u.as_ptr()),
                c_pass.as_ref().map_or(std::ptr::null(), |p| p.as_ptr()),
                c_tls.as_ref().map_or(std::ptr::null(), |t| t.as_ptr()),
                cred_cb,
                cred_ctx,
                err_buf.as_mut_ptr() as *mut c_char,
                err_buf.len() as u32,
            )
        };
        if handle.is_null() {
            let msg = unsafe { CStr::from_ptr(err_buf.as_ptr() as *const c_char) }
                .to_string_lossy()
                .into_owned();
            return Err(Error::Rdma(format!("SentinelWatcher start failed: {msg}")));
        }
        Ok(Self {
            handle,
            _cred_box: cred_box,
        })
    }

    pub fn generation(&self) -> u64 {
        unsafe { ffi::valkey_rdma_sentinel_watcher_generation(self.handle) }
    }

    pub fn current_master(&self) -> Result<HostPort> {
        let mut out_host = [0u8; 128];
        let mut out_port: i32 = 0;
        let rc = unsafe {
            ffi::valkey_rdma_sentinel_watcher_get_master(
                self.handle,
                out_host.as_mut_ptr() as *mut c_char,
                out_host.len() as u32,
                &mut out_port,
            )
        };
        if rc != ffi::VALKEY_RDMA_FFM_OK {
            return Err(Error::Rdma("SentinelWatcher has no active master".into()));
        }
        let host = unsafe { CStr::from_ptr(out_host.as_ptr() as *const c_char) }
            .to_string_lossy()
            .into_owned();
        Ok(HostPort {
            host,
            port: out_port as u16,
        })
    }

    pub fn replicas(&self) -> Vec<HostPort> {
        let mut reps = [ffi::ValkeyRdmaEndpoint::default(); 64];
        let cnt = unsafe {
            ffi::valkey_rdma_sentinel_watcher_get_replicas(
                self.handle,
                reps.as_mut_ptr(),
                reps.len() as i32,
            )
        };
        if cnt <= 0 {
            return Vec::new();
        }
        decode_endpoints(&reps[..cnt as usize])
    }

    pub fn refresh(&self) -> Result<()> {
        let rc = unsafe { ffi::valkey_rdma_sentinel_watcher_refresh(self.handle) };
        if rc != ffi::VALKEY_RDMA_FFM_OK {
            return Err(Error::Rdma("SentinelWatcher refresh failed".into()));
        }
        Ok(())
    }
}

struct NodePoolEntry {
    endpoint: HostPort,
    pool: Arc<Pool>,
    ewma_ns: AtomicU64,
}

struct TopologyPools {
    applied_gen: u64,
    master: Arc<NodePoolEntry>,
    replicas: Vec<Arc<NodePoolEntry>>,
    read_from: ReadFrom,
}

/// Managed live-failover Sentinel pool with automatic master switchover and [`ReadFrom`] read routing.
pub struct SentinelPool {
    watcher: SentinelWatcher,
    options: RdmaOptions,
    max_per_node: usize,
    state: Mutex<TopologyPools>,
    rr: AtomicU64,
}

impl SentinelPool {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        sentinels: &[(&str, u16)],
        master_name: &str,
        poll_interval_ms: i32,
        options: RdmaOptions,
        max_per_node: usize,
        sentinel_username: Option<&str>,
        sentinel_password: Option<&str>,
        sentinel_tls: Option<&TlsOptions>,
        sentinel_credentials_provider: Option<&CredentialsProvider>,
    ) -> Result<Self> {
        let watcher = SentinelWatcher::start(
            sentinels,
            master_name,
            poll_interval_ms,
            &options,
            sentinel_username,
            sentinel_password,
            sentinel_tls,
            sentinel_credentials_provider,
        )?;
        let gen = watcher.generation();
        let m_ep = watcher.current_master()?;
        let r_eps = watcher.replicas();
        let master = Arc::new(NodePoolEntry {
            pool: Arc::new(
                Client::with_options(
                    &m_ep.host,
                    map_discovered_port(m_ep.port, options.rdma_port_offset),
                    options.clone(),
                )
                .create_pool(max_per_node)?,
            ),
            endpoint: m_ep.clone(),
            ewma_ns: AtomicU64::new(0),
        });
        let mut replicas = Vec::new();
        for rep in r_eps {
            if rep == m_ep {
                continue;
            }
            if let Ok(p) = Client::with_options(
                &rep.host,
                map_discovered_port(rep.port, options.rdma_port_offset),
                options.clone(),
            )
            .create_pool(max_per_node)
            {
                replicas.push(Arc::new(NodePoolEntry {
                    endpoint: rep,
                    pool: Arc::new(p),
                    ewma_ns: AtomicU64::new(0),
                }));
            }
        }
        let read_from = options.read_from;
        Ok(Self {
            watcher,
            options,
            max_per_node,
            state: Mutex::new(TopologyPools {
                applied_gen: gen,
                master,
                replicas,
                read_from,
            }),
            rr: AtomicU64::new(0),
        })
    }

    pub fn set_read_from(&self, rf: ReadFrom) {
        self.state.lock().unwrap().read_from = rf;
    }

    pub fn read_from(&self) -> ReadFrom {
        self.state.lock().unwrap().read_from
    }

    pub fn current_master(&self) -> HostPort {
        self.reconcile_if_needed();
        self.state.lock().unwrap().master.endpoint.clone()
    }

    pub fn replicas(&self) -> Vec<HostPort> {
        self.reconcile_if_needed();
        self.state
            .lock()
            .unwrap()
            .replicas
            .iter()
            .map(|r| r.endpoint.clone())
            .collect()
    }

    pub fn refresh_topology(&self) -> Result<()> {
        self.watcher.refresh()?;
        self.reconcile_force();
        Ok(())
    }

    fn reconcile_if_needed(&self) {
        let gen = self.watcher.generation();
        if self.state.lock().unwrap().applied_gen != gen {
            self.reconcile_force();
        }
    }

    fn reconcile_force(&self) {
        let mut st = self.state.lock().unwrap();
        let gen = self.watcher.generation();
        let Ok(m_ep) = self.watcher.current_master() else {
            return;
        };
        let r_eps = self.watcher.replicas();
        let mut existing: HashMap<HostPort, Arc<NodePoolEntry>> = HashMap::new();
        existing.insert(st.master.endpoint.clone(), Arc::clone(&st.master));
        for r in &st.replicas {
            existing.insert(r.endpoint.clone(), Arc::clone(r));
        }
        let next_master = match existing.remove(&m_ep) {
            Some(found) => found,
            None => match Client::with_options(
                &m_ep.host,
                map_discovered_port(m_ep.port, self.options.rdma_port_offset),
                self.options.clone(),
            )
            .create_pool(self.max_per_node)
            {
                Ok(p) => Arc::new(NodePoolEntry {
                    endpoint: m_ep.clone(),
                    pool: Arc::new(p),
                    ewma_ns: AtomicU64::new(0),
                }),
                Err(_) => return,
            },
        };
        let mut next_reps = Vec::new();
        for rep in r_eps {
            if rep == m_ep {
                continue;
            }
            if let Some(reused) = existing.remove(&rep) {
                next_reps.push(reused);
            } else if let Ok(p) = Client::with_options(
                &rep.host,
                map_discovered_port(rep.port, self.options.rdma_port_offset),
                self.options.clone(),
            )
            .create_pool(self.max_per_node)
            {
                next_reps.push(Arc::new(NodePoolEntry {
                    endpoint: rep,
                    pool: Arc::new(p),
                    ewma_ns: AtomicU64::new(0),
                }));
            }
        }
        st.master = next_master;
        st.replicas = next_reps;
        st.applied_gen = gen;
    }

    pub fn with_master<T, F>(&self, mut f: F) -> Result<T>
    where
        F: FnMut(&mut Connection) -> Result<T>,
    {
        self.reconcile_if_needed();
        for attempt in 0..2 {
            let master = Arc::clone(&self.state.lock().unwrap().master);
            let mut conn = master.pool.get()?;
            match f(&mut conn) {
                Ok(v) => return Ok(v),
                Err(Error::Server(ref msg)) if attempt == 0 && msg.starts_with("READONLY") => {
                    let _ = self.watcher.refresh();
                    self.reconcile_force();
                    continue;
                }
                Err(e) => return Err(e),
            }
        }
        Err(Error::Rdma("master command failed after failover refresh".into()))
    }

    pub fn with_read<T, F>(&self, f: F) -> Result<T>
    where
        F: FnMut(&mut Connection) -> Result<T>,
    {
        self.reconcile_if_needed();
        let (rf, master_ref, candidates) = {
            let st = self.state.lock().unwrap();
            let cands = build_read_candidates(&st.master, &st.replicas, st.read_from, &self.rr)?;
            (st.read_from, Arc::clone(&st.master), cands)
        };
        execute_read_candidates(rf, &master_ref, &candidates, f)
    }

    pub fn get(&self, key: &str) -> Result<Option<String>> {
        self.with_read(|c| c.get(key))
    }

    pub fn set(&self, key: &str, value: &str) -> Result<()> {
        self.with_master(|c| c.set(key, value))
    }

    pub fn del(&self, key: &str) -> Result<i64> {
        self.with_master(|c| c.del(key))
    }

    pub fn incr(&self, key: &str) -> Result<i64> {
        self.with_master(|c| c.incr(key))
    }
}

/// Standalone Master-Replica connection pool with explicit replicas or `INFO REPLICATION` auto-discovery.
pub struct MasterReplicaPool {
    options: RdmaOptions,
    max_per_node: usize,
    state: Mutex<TopologyPools>,
    rr: AtomicU64,
}

impl MasterReplicaPool {
    pub fn new(
        master: HostPort,
        replicas: Vec<HostPort>,
        options: RdmaOptions,
        max_per_node: usize,
    ) -> Result<Self> {
        let master_entry = Arc::new(NodePoolEntry {
            pool: Arc::new(
                Client::with_options(&master.host, master.port, options.clone())
                    .create_pool(max_per_node)?,
            ),
            endpoint: master.clone(),
            ewma_ns: AtomicU64::new(0),
        });
        let mut rep_entries = Vec::new();
        for r in replicas {
            if r == master {
                continue;
            }
            let p = Client::with_options(&r.host, r.port, options.clone())
                .create_pool(max_per_node)?;
            rep_entries.push(Arc::new(NodePoolEntry {
                endpoint: r,
                pool: Arc::new(p),
                ewma_ns: AtomicU64::new(0),
            }));
        }
        let rf = options.read_from;
        Ok(Self {
            options,
            max_per_node,
            state: Mutex::new(TopologyPools {
                applied_gen: 1,
                master: master_entry,
                replicas: rep_entries,
                read_from: rf,
            }),
            rr: AtomicU64::new(0),
        })
    }

    pub fn discover_from_master(
        master_host: &str,
        master_port: u16,
        options: RdmaOptions,
        max_per_node: usize,
    ) -> Result<Self> {
        let pool = Self::new(
            HostPort {
                host: master_host.to_owned(),
                port: master_port,
            },
            Vec::new(),
            options,
            max_per_node,
        )?;
        pool.refresh_replicas()?;
        Ok(pool)
    }

    pub fn refresh_replicas(&self) -> Result<Vec<HostPort>> {
        let master = Arc::clone(&self.state.lock().unwrap().master);
        let info = {
            let mut conn = master.pool.get()?;
            conn.execute(&["INFO", "REPLICATION"])?
        };
        let text = info.as_str().unwrap_or("");
        let mut discovered = Vec::new();
        for line in text.lines() {
            if !line.starts_with("slave") {
                continue;
            }
            let Some((_, rest)) = line.split_once(':') else {
                continue;
            };
            let mut ip = None;
            let mut port = 0u16;
            let mut state = None;
            for part in rest.split(',') {
                if let Some((k, v)) = part.split_once('=') {
                    match k.trim() {
                        "ip" => ip = Some(v.trim().to_owned()),
                        "port" => port = v.trim().parse().unwrap_or(0),
                        "state" => state = Some(v.trim()),
                        _ => {}
                    }
                }
            }
            if let Some(h) = ip {
                if !h.is_empty()
                    && port > 0
                    && state.map_or(true, |s| s.eq_ignore_ascii_case("online"))
                {
                    discovered.push(HostPort { host: h, port });
                }
            }
        }
        let mut st = self.state.lock().unwrap();
        let mut existing: HashMap<HostPort, Arc<NodePoolEntry>> = st
            .replicas
            .iter()
            .map(|r| (r.endpoint.clone(), Arc::clone(r)))
            .collect();
        let mut next = Vec::new();
        for ep in &discovered {
            if *ep == st.master.endpoint {
                continue;
            }
            if let Some(reused) = existing.remove(ep) {
                next.push(reused);
            } else if let Ok(p) = Client::with_options(
                &ep.host,
                map_discovered_port(ep.port, self.options.rdma_port_offset),
                self.options.clone(),
            )
            .create_pool(self.max_per_node)
            {
                next.push(Arc::new(NodePoolEntry {
                    endpoint: ep.clone(),
                    pool: Arc::new(p),
                    ewma_ns: AtomicU64::new(0),
                }));
            }
        }
        st.replicas = next;
        Ok(discovered)
    }

    pub fn replicas(&self) -> Vec<HostPort> {
        self.state
            .lock()
            .unwrap()
            .replicas
            .iter()
            .map(|r| r.endpoint.clone())
            .collect()
    }

    pub fn with_master<T, F>(&self, mut f: F) -> Result<T>
    where
        F: FnMut(&mut Connection) -> Result<T>,
    {
        let master = Arc::clone(&self.state.lock().unwrap().master);
        let mut conn = master.pool.get()?;
        f(&mut conn)
    }

    pub fn with_read<T, F>(&self, f: F) -> Result<T>
    where
        F: FnMut(&mut Connection) -> Result<T>,
    {
        let (rf, master_ref, candidates) = {
            let st = self.state.lock().unwrap();
            let cands = build_read_candidates(&st.master, &st.replicas, st.read_from, &self.rr)?;
            (st.read_from, Arc::clone(&st.master), cands)
        };
        execute_read_candidates(rf, &master_ref, &candidates, f)
    }

    pub fn get(&self, key: &str) -> Result<Option<String>> {
        self.with_read(|c| c.get(key))
    }

    pub fn set(&self, key: &str, value: &str) -> Result<()> {
        self.with_master(|c| c.set(key, value))
    }
}

fn map_discovered_port(raw: u16, offset: i32) -> u16 {
    let mapped = i64::from(raw) + i64::from(offset);
    if (1..=65535).contains(&mapped) {
        mapped as u16
    } else {
        raw
    }
}

fn is_retryable_replica_error(msg: &str) -> bool {
    msg.starts_with("LOADING") || msg.starts_with("MASTERDOWN")
}

fn record_ewma(slot: &AtomicU64, sample_ns: u64) {
    let clamped = sample_ns.max(1);
    let prev = slot.load(Ordering::Relaxed);
    let next = if prev == 0 || prev >= 10_000_000_000 {
        clamped
    } else {
        (prev * 7 + clamped) / 8
    };
    slot.store(next, Ordering::Relaxed);
}

fn build_read_candidates(
    master: &Arc<NodePoolEntry>,
    replicas: &[Arc<NodePoolEntry>],
    rf: ReadFrom,
    rr: &AtomicU64,
) -> Result<Vec<Arc<NodePoolEntry>>> {
    let rsz = replicas.len();
    match rf {
        ReadFrom::Master => Ok(vec![Arc::clone(master)]),
        ReadFrom::MasterPreferred => {
            let mut out = Vec::with_capacity(1 + rsz);
            out.push(Arc::clone(master));
            if rsz > 0 {
                let start = (rr.fetch_add(1, Ordering::Relaxed) as usize) % rsz;
                for i in 0..rsz {
                    out.push(Arc::clone(&replicas[(start + i) % rsz]));
                }
            }
            Ok(out)
        }
        ReadFrom::Replica => {
            if rsz == 0 {
                return Err(Error::Rdma(
                    "no online replicas available under ReadFrom::Replica".into(),
                ));
            }
            let start = (rr.fetch_add(1, Ordering::Relaxed) as usize) % rsz;
            let mut out = Vec::with_capacity(rsz);
            for i in 0..rsz {
                out.push(Arc::clone(&replicas[(start + i) % rsz]));
            }
            Ok(out)
        }
        ReadFrom::ReplicaPreferred => {
            let mut out = Vec::with_capacity(1 + rsz);
            if rsz > 0 {
                let start = (rr.fetch_add(1, Ordering::Relaxed) as usize) % rsz;
                for i in 0..rsz {
                    out.push(Arc::clone(&replicas[(start + i) % rsz]));
                }
            }
            out.push(Arc::clone(master));
            Ok(out)
        }
        ReadFrom::Any => {
            let total = 1 + rsz;
            let start = (rr.fetch_add(1, Ordering::Relaxed) as usize) % total;
            let mut all = Vec::with_capacity(total);
            all.push(Arc::clone(master));
            for r in replicas {
                all.push(Arc::clone(r));
            }
            let mut out = Vec::with_capacity(total);
            for i in 0..total {
                out.push(Arc::clone(&all[(start + i) % total]));
            }
            Ok(out)
        }
        ReadFrom::LowestLatency => {
            let total = 1 + rsz;
            let mut all = Vec::with_capacity(total);
            all.push(Arc::clone(master));
            for r in replicas {
                all.push(Arc::clone(r));
            }
            let tick = rr.fetch_add(1, Ordering::Relaxed);
            let first_idx = if (tick & 15) == 0 {
                ((tick >> 4) as usize) % total
            } else {
                let mut best_i = 0usize;
                let mut best_rtt = u64::MAX;
                for (i, n) in all.iter().enumerate() {
                    let rtt = n.ewma_ns.load(Ordering::Relaxed);
                    if rtt == 0 {
                        best_i = i;
                        break;
                    }
                    if rtt < best_rtt {
                        best_rtt = rtt;
                        best_i = i;
                    }
                }
                best_i
            };
            let mut out = Vec::with_capacity(total);
            out.push(Arc::clone(&all[first_idx]));
            for (i, n) in all.into_iter().enumerate() {
                if i != first_idx {
                    out.push(n);
                }
            }
            Ok(out)
        }
    }
}

fn execute_read_candidates<T, F>(
    rf: ReadFrom,
    master_ref: &Arc<NodePoolEntry>,
    candidates: &[Arc<NodePoolEntry>],
    mut f: F,
) -> Result<T>
where
    F: FnMut(&mut Connection) -> Result<T>,
{
    let mut last_err: Option<Error> = None;
    for cand in candidates {
        let attempt = (|| {
            let mut conn = cand.pool.get()?;
            let t0 = (rf == ReadFrom::LowestLatency).then(Instant::now);
            let res = f(&mut conn)?;
            if let Some(start) = t0 {
                record_ewma(&cand.ewma_ns, start.elapsed().as_nanos() as u64);
            }
            Ok(res)
        })();
        match attempt {
            Ok(v) => return Ok(v),
            Err(Error::Server(msg)) => {
                if !Arc::ptr_eq(cand, master_ref) && is_retryable_replica_error(&msg) {
                    cand.ewma_ns.store(10_000_000_000, Ordering::Relaxed);
                    last_err = Some(Error::Server(msg));
                    continue;
                }
                return Err(Error::Server(msg));
            }
            Err(e) => {
                cand.ewma_ns.store(10_000_000_000, Ordering::Relaxed);
                last_err = Some(e);
            }
        }
    }
    Err(last_err.unwrap_or_else(|| Error::Rdma("no nodes available for read".into())))
}
