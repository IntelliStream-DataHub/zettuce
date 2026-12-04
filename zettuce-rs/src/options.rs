//! Configuration options for Zettuce Valkey RDMA/TCP connections.

use std::ffi::{c_char, c_void, CString};
use std::ptr;
use std::sync::Arc;

use crate::error::{Error, Result};
use crate::ffi::{
    ValkeyRdmaTlsConfig, VALKEY_RDMA_DEFAULT_RX_LEN, VALKEY_TRANSPORT_AUTO, VALKEY_TRANSPORT_RDMA,
    VALKEY_TRANSPORT_TCP, VALKEY_TRANSPORT_UNIX, VK_RETRY_ALWAYS, VK_RETRY_NONE,
    VK_RETRY_SAFE_ONLY, VK_READ_FROM_ANY, VK_READ_FROM_LOWEST_LATENCY, VK_READ_FROM_MASTER,
    VK_READ_FROM_MASTER_PREFERRED, VK_READ_FROM_REPLICA, VK_READ_FROM_REPLICA_PREFERRED,
    VK_TLS_VERIFY_CA, VK_TLS_VERIFY_FULL, VK_TLS_VERIFY_NONE, VK_TLS_VERSION_1_2,
    VK_TLS_VERSION_1_3, VK_TLS_VERSION_DEFAULT,
};

/// Underlying wire transport selection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Transport {
    Rdma,
    Tcp,
    Auto,
    Unix,
}

impl Transport {
    pub(crate) fn as_c_int(self) -> i32 {
        match self {
            Transport::Rdma => VALKEY_TRANSPORT_RDMA,
            Transport::Tcp => VALKEY_TRANSPORT_TCP,
            Transport::Auto => VALKEY_TRANSPORT_AUTO,
            Transport::Unix => VALKEY_TRANSPORT_UNIX,
        }
    }

    pub(crate) fn from_c_int(v: i32) -> Self {
        match v {
            VALKEY_TRANSPORT_TCP => Transport::Tcp,
            VALKEY_TRANSPORT_AUTO => Transport::Auto,
            VALKEY_TRANSPORT_UNIX => Transport::Unix,
            _ => Transport::Rdma,
        }
    }
}

/// Read routing preference for Valkey Cluster, Sentinel, and Master-Replica topologies.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReadFrom {
    Master,
    MasterPreferred,
    ReplicaPreferred,
    Replica,
    Any,
    LowestLatency,
}

impl ReadFrom {
    pub(crate) fn as_c_int(self) -> i32 {
        match self {
            ReadFrom::Master => VK_READ_FROM_MASTER,
            ReadFrom::MasterPreferred => VK_READ_FROM_MASTER_PREFERRED,
            ReadFrom::ReplicaPreferred => VK_READ_FROM_REPLICA_PREFERRED,
            ReadFrom::Replica => VK_READ_FROM_REPLICA,
            ReadFrom::Any => VK_READ_FROM_ANY,
            ReadFrom::LowestLatency => VK_READ_FROM_LOWEST_LATENCY,
        }
    }

    pub(crate) fn from_c_int(v: i32) -> Self {
        match v {
            VK_READ_FROM_MASTER_PREFERRED => ReadFrom::MasterPreferred,
            VK_READ_FROM_REPLICA_PREFERRED => ReadFrom::ReplicaPreferred,
            VK_READ_FROM_REPLICA => ReadFrom::Replica,
            VK_READ_FROM_ANY => ReadFrom::Any,
            VK_READ_FROM_LOWEST_LATENCY => ReadFrom::LowestLatency,
            _ => ReadFrom::Master,
        }
    }
}

/// Retry policy for mid-flight transport drops.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RetryPolicy {
    None,
    SafeOnly,
    Always,
}

impl RetryPolicy {
    pub(crate) fn as_c_int(self) -> i32 {
        match self {
            RetryPolicy::None => VK_RETRY_NONE,
            RetryPolicy::SafeOnly => VK_RETRY_SAFE_ONLY,
            RetryPolicy::Always => VK_RETRY_ALWAYS,
        }
    }
}

/// TLS certificate verification mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TlsVerifyMode {
    /// Verify certificate chain against CA AND verify hostname / IP SAN (default).
    Full,
    /// Verify certificate chain against CA only; skip hostname / SAN verification.
    CaOnly,
    /// Disable certificate verification (development / self-signed testing only).
    None,
}

impl TlsVerifyMode {
    pub(crate) fn as_c_int(self) -> i32 {
        match self {
            TlsVerifyMode::Full => VK_TLS_VERIFY_FULL,
            TlsVerifyMode::CaOnly => VK_TLS_VERIFY_CA,
            TlsVerifyMode::None => VK_TLS_VERIFY_NONE,
        }
    }
}

/// Minimum TLS protocol version.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TlsVersion {
    Default,
    Tls12,
    Tls13,
}

impl TlsVersion {
    pub(crate) fn as_c_int(self) -> i32 {
        match self {
            TlsVersion::Default => VK_TLS_VERSION_DEFAULT,
            TlsVersion::Tls12 => VK_TLS_VERSION_1_2,
            TlsVersion::Tls13 => VK_TLS_VERSION_1_3,
        }
    }
}

/// TLS / mTLS configuration for TCP connections in Zettuce.
#[derive(Debug, Clone)]
pub struct TlsOptions {
    pub enabled: bool,
    pub verify_mode: TlsVerifyMode,
    pub min_version: TlsVersion,
    pub ca_cert_file: Option<String>,
    pub ca_cert_dir: Option<String>,
    pub client_cert_file: Option<String>,
    pub client_key_file: Option<String>,
    pub sni_host: Option<String>,
}

impl Default for TlsOptions {
    fn default() -> Self {
        Self::defaults()
    }
}

impl TlsOptions {
    pub fn defaults() -> Self {
        Self {
            enabled: true,
            verify_mode: TlsVerifyMode::Full,
            min_version: TlsVersion::Default,
            ca_cert_file: None,
            ca_cert_dir: None,
            client_cert_file: None,
            client_key_file: None,
            sni_host: None,
        }
    }

    pub fn verify_mode(mut self, mode: TlsVerifyMode) -> Self {
        self.verify_mode = mode;
        self
    }

    pub fn min_version(mut self, version: TlsVersion) -> Self {
        self.min_version = version;
        self
    }

    pub fn ca_cert_file(mut self, path: impl Into<String>) -> Self {
        self.ca_cert_file = Some(path.into());
        self
    }

    pub fn ca_cert_dir(mut self, path: impl Into<String>) -> Self {
        self.ca_cert_dir = Some(path.into());
        self
    }

    pub fn client_cert(mut self, cert_file: impl Into<String>, key_file: impl Into<String>) -> Self {
        self.client_cert_file = Some(cert_file.into());
        self.client_key_file = Some(key_file.into());
        self
    }

    pub fn sni_host(mut self, host: impl Into<String>) -> Self {
        self.sni_host = Some(host.into());
        self
    }
}

/// Owned C-string backing for a temporary `ValkeyRdmaTlsConfig` struct.
pub(crate) struct OwnedCTlsConfig {
    _ca_file: Option<CString>,
    _ca_dir: Option<CString>,
    _client_cert: Option<CString>,
    _client_key: Option<CString>,
    _sni_host: Option<CString>,
    raw: ValkeyRdmaTlsConfig,
}

impl OwnedCTlsConfig {
    pub(crate) fn from_options(tls: &TlsOptions) -> Result<Self> {
        let opt_cstr = |opt: &Option<String>, name: &str| -> Result<Option<CString>> {
            match opt.as_deref() {
                Some(s) if !s.is_empty() => Ok(Some(
                    CString::new(s)
                        .map_err(|_| Error::InvalidArg(format!("{name} contains NUL byte")))?,
                )),
                _ => Ok(None),
            }
        };
        let ca_file = opt_cstr(&tls.ca_cert_file, "ca_cert_file")?;
        let ca_dir = opt_cstr(&tls.ca_cert_dir, "ca_cert_dir")?;
        let client_cert = opt_cstr(&tls.client_cert_file, "client_cert_file")?;
        let client_key = opt_cstr(&tls.client_key_file, "client_key_file")?;
        let sni_host = opt_cstr(&tls.sni_host, "sni_host")?;
        let raw = ValkeyRdmaTlsConfig {
            enabled: if tls.enabled { 1 } else { 0 },
            verify_mode: tls.verify_mode.as_c_int(),
            min_version: tls.min_version.as_c_int(),
            reserved: 0,
            ca_cert_file: ca_file.as_ref().map_or(ptr::null(), |s| s.as_ptr()),
            ca_cert_dir: ca_dir.as_ref().map_or(ptr::null(), |s| s.as_ptr()),
            client_cert_file: client_cert.as_ref().map_or(ptr::null(), |s| s.as_ptr()),
            client_key_file: client_key.as_ref().map_or(ptr::null(), |s| s.as_ptr()),
            sni_host: sni_host.as_ref().map_or(ptr::null(), |s| s.as_ptr()),
        };
        Ok(Self {
            _ca_file: ca_file,
            _ca_dir: ca_dir,
            _client_cert: client_cert,
            _client_key: client_key,
            _sni_host: sni_host,
            raw,
        })
    }

    pub(crate) fn as_ptr(&self) -> *const ValkeyRdmaTlsConfig {
        &self.raw as *const ValkeyRdmaTlsConfig
    }
}

/// Dynamic authentication credentials returned by a [`CredentialsProvider`].
#[derive(Clone)]
pub struct Credentials {
    pub username: Option<String>,
    pub password: String,
}

impl std::fmt::Debug for Credentials {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Credentials")
            .field("username", &self.username)
            .field("password", &"[REDACTED]")
            .finish()
    }
}

impl Credentials {
    pub fn new(username: Option<String>, password: impl Into<String>) -> Self {
        Self {
            username,
            password: password.into(),
        }
    }

    pub fn password(password: impl Into<String>) -> Self {
        Self {
            username: None,
            password: password.into(),
        }
    }
}

/// Thread-safe dynamic credential supplier invoked on every initial connect and reconnect.
pub type CredentialsProvider = Arc<dyn Fn() -> Result<Credentials> + Send + Sync>;

/// Panic-safe `extern "C"` trampoline matching `valkey_rdma_cred_cb_t`.
pub(crate) extern "C" fn rust_cred_trampoline(
    ctx: *mut c_void,
    user_buf: *mut c_char,
    user_cap: u32,
    user_len: *mut u32,
    pass_buf: *mut c_char,
    pass_cap: u32,
    pass_len: *mut u32,
) -> i32 {
    if ctx.is_null() || user_len.is_null() || pass_len.is_null() {
        return -1;
    }
    let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let provider: &CredentialsProvider = unsafe { &*(ctx as *const CredentialsProvider) };
        let creds = match (provider)() {
            Ok(c) => c,
            Err(_) => return -1,
        };
        if let Some(ref u) = creds.username {
            let ub = u.as_bytes();
            if ub.is_empty() {
                unsafe { *user_len = 0 };
            } else {
                if user_buf.is_null() || ub.len() >= user_cap as usize {
                    return -1;
                }
                unsafe {
                    ptr::copy_nonoverlapping(ub.as_ptr(), user_buf as *mut u8, ub.len());
                    *user_buf.add(ub.len()) = 0;
                    *user_len = ub.len() as u32;
                }
            }
        } else {
            unsafe { *user_len = 0 };
        }
        let pb = creds.password.as_bytes();
        if pb.is_empty() {
            unsafe { *pass_len = 0 };
        } else {
            if pass_buf.is_null() || pb.len() >= pass_cap as usize {
                return -1;
            }
            unsafe {
                ptr::copy_nonoverlapping(pb.as_ptr(), pass_buf as *mut u8, pb.len());
                *pass_buf.add(pb.len()) = 0;
                *pass_len = pb.len() as u32;
            }
        }
        0
    }));
    res.unwrap_or(-1)
}

/// Connection, session-replay, transport, and retry tuning parameters.
#[derive(Clone)]
pub struct RdmaOptions {
    pub src_addr: Option<String>,
    pub rx_buffer_size: u32,
    pub connect_timeout_ms: i32,
    pub io_timeout_ms: i32,
    pub busy_poll: bool,
    pub spin_micros: i32,
    pub auto_reconnect: bool,
    pub transport: Transport,
    pub tcp_fallback_port: u16,
    pub username: Option<String>,
    pub password: Option<String>,
    pub database: i32,
    pub resp_version: i32,
    pub client_name: Option<String>,
    pub retry_policy: RetryPolicy,
    pub max_retries: i32,
    pub base_backoff_ms: i32,
    pub rdma_port_offset: i32,
    pub tls: Option<TlsOptions>,
    pub credentials_provider: Option<CredentialsProvider>,
    pub read_from: ReadFrom,
    pub connections_per_node: i32,
    pub topology_refresh_ms: i32,
}

impl std::fmt::Debug for RdmaOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RdmaOptions")
            .field("src_addr", &self.src_addr)
            .field("rx_buffer_size", &self.rx_buffer_size)
            .field("connect_timeout_ms", &self.connect_timeout_ms)
            .field("io_timeout_ms", &self.io_timeout_ms)
            .field("busy_poll", &self.busy_poll)
            .field("spin_micros", &self.spin_micros)
            .field("auto_reconnect", &self.auto_reconnect)
            .field("transport", &self.transport)
            .field("tcp_fallback_port", &self.tcp_fallback_port)
            .field("username", &self.username)
            .field("password", &self.password.as_ref().map(|_| "[REDACTED]"))
            .field("database", &self.database)
            .field("resp_version", &self.resp_version)
            .field("client_name", &self.client_name)
            .field("retry_policy", &self.retry_policy)
            .field("max_retries", &self.max_retries)
            .field("base_backoff_ms", &self.base_backoff_ms)
            .field("rdma_port_offset", &self.rdma_port_offset)
            .field("tls", &self.tls)
            .field(
                "credentials_provider",
                &self.credentials_provider.as_ref().map(|_| "<fn>"),
            )
            .field("read_from", &self.read_from)
            .field("connections_per_node", &self.connections_per_node)
            .field("topology_refresh_ms", &self.topology_refresh_ms)
            .finish()
    }
}

impl Default for RdmaOptions {
    fn default() -> Self {
        Self::defaults()
    }
}

impl RdmaOptions {
    /// Balanced hybrid spin (50 us) + interrupt-driven epoll defaults over RDMA.
    pub fn defaults() -> Self {
        Self {
            src_addr: None,
            rx_buffer_size: VALKEY_RDMA_DEFAULT_RX_LEN,
            connect_timeout_ms: 5_000,
            io_timeout_ms: 5_000,
            busy_poll: false,
            spin_micros: 50,
            auto_reconnect: true,
            transport: Transport::Rdma,
            tcp_fallback_port: 0,
            username: None,
            password: None,
            database: 0,
            resp_version: 2,
            client_name: None,
            retry_policy: RetryPolicy::SafeOnly,
            max_retries: 2,
            base_backoff_ms: 5,
            rdma_port_offset: 0,
            tls: None,
            credentials_provider: None,
            read_from: ReadFrom::Master,
            connections_per_node: 1,
            topology_refresh_ms: 0,
        }
    }

    /// Dedicated userspace CQ busy-poll preset for minimum microsecond latency over RDMA.
    pub fn low_latency() -> Self {
        Self {
            busy_poll: true,
            spin_micros: 0,
            ..Self::defaults()
        }
    }

    /// Pure TCP transport preset (`TCP_NODELAY` + non-blocking epoll).
    pub fn tcp() -> Self {
        Self {
            transport: Transport::Tcp,
            ..Self::defaults()
        }
    }

    /// Automatic RDMA-first with transparent TCP fallback on `tcp_fallback_port`.
    pub fn auto(tcp_fallback_port: u16) -> Self {
        Self {
            transport: Transport::Auto,
            tcp_fallback_port,
            ..Self::defaults()
        }
    }

    /// Linux Unix domain socket (`AF_UNIX`, `io_uring` / `epoll`) preset.
    pub fn unix() -> Self {
        Self {
            transport: Transport::Unix,
            ..Self::defaults()
        }
    }

    pub fn src_addr(mut self, addr: impl Into<String>) -> Self {
        self.src_addr = Some(addr.into());
        self
    }

    pub fn rx_buffer_size(mut self, bytes: u32) -> Self {
        self.rx_buffer_size = bytes;
        self
    }

    pub fn connect_timeout_ms(mut self, ms: i32) -> Self {
        self.connect_timeout_ms = ms;
        self
    }

    pub fn io_timeout_ms(mut self, ms: i32) -> Self {
        self.io_timeout_ms = ms;
        self
    }

    pub fn busy_poll(mut self, enabled: bool) -> Self {
        self.busy_poll = enabled;
        self
    }

    pub fn spin_micros(mut self, us: i32) -> Self {
        self.spin_micros = us;
        self
    }

    pub fn auto_reconnect(mut self, enabled: bool) -> Self {
        self.auto_reconnect = enabled;
        self
    }

    pub fn transport(mut self, transport: Transport) -> Self {
        self.transport = transport;
        self
    }

    pub fn tcp_fallback_port(mut self, port: u16) -> Self {
        self.tcp_fallback_port = port;
        self
    }

    pub fn auth(mut self, username: Option<String>, password: impl Into<String>) -> Self {
        self.username = username;
        self.password = Some(password.into());
        self
    }

    pub fn database(mut self, db: i32) -> Self {
        self.database = db;
        self
    }

    pub fn resp_version(mut self, version: i32) -> Self {
        self.resp_version = version;
        self
    }

    pub fn client_name(mut self, name: impl Into<String>) -> Self {
        self.client_name = Some(name.into());
        self
    }

    pub fn retry_policy(mut self, policy: RetryPolicy) -> Self {
        self.retry_policy = policy;
        self
    }

    pub fn rdma_port_offset(mut self, offset: i32) -> Self {
        self.rdma_port_offset = offset;
        self
    }

    pub fn tls(mut self, tls: TlsOptions) -> Self {
        self.tls = Some(tls);
        self
    }

    pub fn credentials_provider<F>(mut self, provider: F) -> Self
    where
        F: Fn() -> Result<Credentials> + Send + Sync + 'static,
    {
        self.credentials_provider = Some(Arc::new(provider));
        self
    }

    pub fn read_from(mut self, read_from: ReadFrom) -> Self {
        self.read_from = read_from;
        self
    }

    pub fn connections_per_node(mut self, count: i32) -> Self {
        self.connections_per_node = count;
        self
    }

    pub fn topology_refresh_ms(mut self, interval_ms: i32) -> Self {
        self.topology_refresh_ms = interval_ms;
        self
    }
}
