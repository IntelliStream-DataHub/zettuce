//! Configuration options for Zettuce Valkey RDMA/TCP connections.

use crate::ffi::{
    VALKEY_RDMA_DEFAULT_RX_LEN, VALKEY_TRANSPORT_AUTO, VALKEY_TRANSPORT_RDMA, VALKEY_TRANSPORT_TCP,
    VALKEY_TRANSPORT_UNIX, VK_RETRY_ALWAYS, VK_RETRY_NONE, VK_RETRY_SAFE_ONLY,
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
}
