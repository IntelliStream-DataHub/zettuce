//! Configuration options for Valkey-over-RDMA connections.

use crate::ffi::VALKEY_RDMA_DEFAULT_RX_LEN;

/// RDMA connection tuning parameters.
#[derive(Debug, Clone)]
pub struct RdmaOptions {
    pub src_addr: Option<String>,
    pub rx_buffer_size: u32,
    pub connect_timeout_ms: i32,
    pub io_timeout_ms: i32,
    pub busy_poll: bool,
    pub spin_micros: i32,
    pub auto_reconnect: bool,
}

impl Default for RdmaOptions {
    fn default() -> Self {
        Self::defaults()
    }
}

impl RdmaOptions {
    /// Balanced hybrid spin (50 us) + interrupt-driven epoll defaults.
    pub fn defaults() -> Self {
        Self {
            src_addr: None,
            rx_buffer_size: VALKEY_RDMA_DEFAULT_RX_LEN,
            connect_timeout_ms: 5_000,
            io_timeout_ms: 5_000,
            busy_poll: false,
            spin_micros: 50,
            auto_reconnect: true,
        }
    }

    /// Dedicated userspace CQ busy-poll preset for minimum microsecond latency.
    pub fn low_latency() -> Self {
        Self {
            busy_poll: true,
            spin_micros: 0,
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
}
