//! C-backed Pub/Sub and Sentinel master discovery over Valkey RDMA.

use std::ffi::{c_char, c_void, CStr, CString};

use crate::connection::Connection;
use crate::error::{checked_arg_len, Error, Result};
use crate::ffi;
use crate::options::{
    rust_cred_trampoline, CredentialsProvider, OwnedCTlsConfig, RdmaOptions, TlsOptions, Transport,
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

#[derive(Debug, Clone, PartialEq, Eq)]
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
}
