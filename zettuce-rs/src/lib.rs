//! Ultra-low-latency Valkey-over-RDMA Rust client backed by statically linked `zettuce-c`.
//!
//! Zero runtime crate dependencies: compiles and statically links the C11 RDMA/TCP engine
//! directly via `extern "C"`, supporting:
//! - Single-call fast commands (`ping`, `get`, `set`, `del`, `incr_by`, `hget`, `hset`)
//! - Full Valkey command coverage (Hashes, Lists, Sets, Sorted Sets, Streams, Lua, Scan, Tx)
//! - Transparent auto-reconnect on peer disconnect
//! - C-side single-doorbell zero-copy pipelining (`Batch`, `ping_burst`)
//! - Thread-safe `Send + Sync` connection pooling (`Pool`)
//! - C-backed Valkey Cluster routing with CRC16 + automatic `MOVED`/`ASK` (`ClusterClient`)
//! - C-backed Pub/Sub (`PubSub`) and Sentinel master discovery (`Sentinel`)

mod ffi;
mod util;

pub mod cluster;
pub mod connection;
pub mod error;
pub mod observability;
pub mod options;
pub mod pubsub;
pub mod value;

pub use cluster::{key_slot, ClusterBatch, ClusterBytes, ClusterClient};
pub use connection::{
    Batch, Client, Connection, GeoPoint, HScanResult, Metrics, Pool, PooledConnection, ScanResult,
    ZScanResult,
};
pub use error::{Error, Result};
pub use observability::{
    ClientCache, ClientCacheConfig, ClientCacheStats, HistogramSnapshot, LatencyHistogram,
};
pub use options::{
    Credentials, CredentialsProvider, RdmaOptions, ReadFrom, RetryPolicy, TlsOptions,
    TlsVerifyMode, TlsVersion, Transport,
};
pub use pubsub::{
    HostPort, MasterReplicaPool, PubSub, PubSubKind, PubSubMessage, Sentinel, SentinelPool,
    SentinelWatcher,
};
pub use value::{ReplyRef, Value};

/// Probe whether `librdmacm.so.1` and `libibverbs.so.1` are available on this host.
pub fn is_available() -> bool {
    unsafe {
        let _ = ffi::valkey_rdma_init();
        ffi::valkey_rdma_is_available() != 0
    }
}

/// Probe whether OpenSSL (`libssl.so.4` / `libssl.so.3` / `libssl.so.1.1`) is available at runtime for TLS/mTLS.
pub fn is_tls_available() -> bool {
    unsafe { ffi::valkey_rdma_tls_is_available() != 0 }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn crc16_key_slot_matches_valkey() {
        assert_eq!(key_slot(b"foo"), 12182);
        assert_eq!(key_slot(b"user:{42}:profile"), key_slot(b"user:{42}:orders"));
        assert_eq!(key_slot(b"{user1000}.following"), key_slot(b"{user1000}.followers"));
        // Empty braces hash the whole key
        assert_ne!(key_slot(b"foo{}bar"), key_slot(b""));
    }

    #[test]
    fn options_presets() {
        let def = RdmaOptions::defaults();
        assert!(!def.busy_poll);
        assert!(def.auto_reconnect);
        let ll = RdmaOptions::low_latency();
        assert!(ll.busy_poll);
    }

    #[test]
    fn connection_layout_is_compact() {
        assert!(
            std::mem::size_of::<Connection>() <= 32,
            "Connection grew to {} bytes; keep cold metadata boxed",
            std::mem::size_of::<Connection>()
        );
    }
}
