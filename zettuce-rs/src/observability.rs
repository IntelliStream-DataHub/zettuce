//! Zero-dependency lock-free `LatencyHistogram` and RESP3 `ClientCache` (CLIENT TRACKING).

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use crate::connection::{Connection, Pool};
use crate::error::{Error, Result};
use crate::ffi;
use crate::options::RdmaOptions;
use crate::value::Value;

/* =========================================================================
 * Lock-Free HDR-Style Log-Linear LatencyHistogram (OBS-1)
 * ========================================================================= */

const TICK_NANOS: u64 = 100;
const SUB_BUCKETS: usize = 64;
const HALF_SUB: usize = 32;
const GROUPS: usize = 24;
const OVERFLOW_BUCKET: usize = SUB_BUCKETS + GROUPS * HALF_SUB; // 832
const TOTAL_BUCKETS: usize = OVERFLOW_BUCKET + 1; // 833

/// Immutable percentile snapshot captured from a [`LatencyHistogram`].
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct HistogramSnapshot {
    pub count: u64,
    pub min_nanos: u64,
    pub max_nanos: u64,
    pub mean_nanos: f64,
    pub p50_nanos: u64,
    pub p90_nanos: u64,
    pub p99_nanos: u64,
    pub p999_nanos: u64,
    pub p9999_nanos: u64,
}

/// Lock-free, fixed-footprint (~6.5 KB) log-linear latency histogram covering 100 ns to >60 s.
pub struct LatencyHistogram {
    buckets: Box<[AtomicU64; TOTAL_BUCKETS]>,
    sum_nanos: AtomicU64,
    min_nanos: AtomicU64,
    max_nanos: AtomicU64,
}

impl Default for LatencyHistogram {
    fn default() -> Self {
        Self::new()
    }
}

impl LatencyHistogram {
    pub fn new() -> Self {
        let vec: Vec<AtomicU64> = (0..TOTAL_BUCKETS).map(|_| AtomicU64::new(0)).collect();
        let buckets: Box<[AtomicU64; TOTAL_BUCKETS]> =
            vec.into_boxed_slice().try_into().ok().unwrap();
        Self {
            buckets,
            sum_nanos: AtomicU64::new(0),
            min_nanos: AtomicU64::new(u64::MAX),
            max_nanos: AtomicU64::new(0),
        }
    }

    #[inline]
    pub fn record_nanos(&self, nanos: u64) {
        let idx = bucket_index(nanos);
        self.buckets[idx].fetch_add(1, Ordering::Relaxed);
        self.sum_nanos.fetch_add(nanos, Ordering::Relaxed);
        self.min_nanos.fetch_min(nanos, Ordering::Relaxed);
        self.max_nanos.fetch_max(nanos, Ordering::Relaxed);
    }

    #[inline]
    pub fn record(&self, d: Duration) {
        let ns = d.as_nanos().min(u64::MAX as u128) as u64;
        self.record_nanos(ns);
    }

    pub fn snapshot(&self) -> HistogramSnapshot {
        let mut snap = [0u64; TOTAL_BUCKETS];
        let mut total = 0u64;
        for (i, slot) in snap.iter_mut().enumerate() {
            let c = self.buckets[i].load(Ordering::Relaxed);
            *slot = c;
            total = total.saturating_add(c);
        }
        if total == 0 {
            return HistogramSnapshot {
                count: 0,
                min_nanos: 0,
                max_nanos: 0,
                mean_nanos: 0.0,
                p50_nanos: 0,
                p90_nanos: 0,
                p99_nanos: 0,
                p999_nanos: 0,
                p9999_nanos: 0,
            };
        }
        let mut min = self.min_nanos.load(Ordering::Relaxed);
        let mut max = self.max_nanos.load(Ordering::Relaxed);
        if min == u64::MAX {
            min = 0;
        }
        // Normalize under concurrent record_nanos() / reset() so clamp(min, max) can never panic!
        if max < min {
            max = min;
        }
        let sum = self.sum_nanos.load(Ordering::Relaxed);
        let mean = sum as f64 / total as f64;
        let clamp = |v: u64| v.clamp(min, max);
        HistogramSnapshot {
            count: total,
            min_nanos: min,
            max_nanos: max,
            mean_nanos: mean,
            p50_nanos: clamp(percentile_from(&snap, total, 0.50, max)),
            p90_nanos: clamp(percentile_from(&snap, total, 0.90, max)),
            p99_nanos: clamp(percentile_from(&snap, total, 0.99, max)),
            p999_nanos: clamp(percentile_from(&snap, total, 0.999, max)),
            p9999_nanos: clamp(percentile_from(&snap, total, 0.9999, max)),
        }
    }

    pub fn reset(&self) {
        for b in self.buckets.iter() {
            b.store(0, Ordering::Relaxed);
        }
        self.sum_nanos.store(0, Ordering::Relaxed);
        self.min_nanos.store(u64::MAX, Ordering::Relaxed);
        self.max_nanos.store(0, Ordering::Relaxed);
    }
}

#[inline]
fn bucket_index(nanos: u64) -> usize {
    let ticks = nanos / TICK_NANOS;
    if ticks < SUB_BUCKETS as u64 {
        return ticks as usize;
    }
    let msb = 63 - ticks.leading_zeros() as usize; // >= 6
    let group = msb - 5; // >= 1
    if group > GROUPS {
        return OVERFLOW_BUCKET;
    }
    let sub = ((ticks >> group) as usize) - HALF_SUB;
    SUB_BUCKETS + (group - 1) * HALF_SUB + sub
}

#[inline]
fn bucket_midpoint_nanos(bucket: usize, observed_max: u64) -> u64 {
    if bucket >= OVERFLOW_BUCKET {
        return observed_max;
    }
    if bucket < SUB_BUCKETS {
        let low = (bucket as u64).saturating_mul(TICK_NANOS);
        return observed_max.min(low.saturating_add(TICK_NANOS / 2));
    }
    let offset = bucket - SUB_BUCKETS;
    let group = (offset / HALF_SUB) + 1;
    let sub = offset % HALF_SUB;
    let low_ticks = ((HALF_SUB + sub) as u64) << group;
    let width_ticks = 1u64 << group;
    let mid_ticks = low_ticks.saturating_add(width_ticks >> 1);
    observed_max.min(mid_ticks.saturating_mul(TICK_NANOS))
}

fn percentile_from(snap: &[u64; TOTAL_BUCKETS], total: u64, p: f64, observed_max: u64) -> u64 {
    let target = ((p * total as f64).ceil() as u64).max(1);
    let mut cumulative = 0u64;
    for (i, &c) in snap.iter().enumerate() {
        cumulative = cumulative.saturating_add(c);
        if cumulative >= target {
            return bucket_midpoint_nanos(i, observed_max);
        }
    }
    observed_max
}

/* =========================================================================
 * RESP3 CLIENT TRACKING Client-Side Cache (CSC-1)
 * ========================================================================= */

/// Configuration for [`ClientCache`].
#[derive(Debug, Clone)]
pub struct ClientCacheConfig {
    pub max_entries: usize,
    pub ttl: Option<Duration>,
    pub prefixes: Vec<String>,
    pub cache_nulls: bool,
    pub reconnect_delay: Duration,
    /// Periodic application-level PING heartbeat interval (None disables; default 5s).
    /// Detects silent RDMA QP or TCP/NAT blackholes without losing invalidation pushes.
    pub heartbeat_interval: Option<Duration>,
    /// Max time to wait for heartbeat PONG before flushing the cache and reconnecting (default 2s).
    pub heartbeat_timeout: Duration,
}

impl Default for ClientCacheConfig {
    fn default() -> Self {
        Self {
            max_entries: 10_000,
            ttl: None,
            prefixes: Vec::new(),
            cache_nulls: false,
            reconnect_delay: Duration::from_millis(100),
            heartbeat_interval: Some(Duration::from_secs(5)),
            heartbeat_timeout: Duration::from_secs(2),
        }
    }
}

/// Point-in-time metrics for [`ClientCache`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClientCacheStats {
    pub hits: u64,
    pub misses: u64,
    pub invalidations: u64,
    pub flushes: u64,
    pub disconnect_flushes: u64,
    pub size: usize,
    pub tracking_active: bool,
}

struct CacheEntry {
    value: Option<Arc<str>>,
    expires_at: Option<Instant>,
    seq: u64,
}

struct CacheTable {
    entries: HashMap<String, CacheEntry>,
    order: VecDeque<(u64, String)>,
    next_seq: u64,
    key_epoch: HashMap<String, u64>,
    flush_epoch: u64,
}

impl CacheTable {
    fn new() -> Self {
        Self {
            entries: HashMap::new(),
            order: VecDeque::new(),
            next_seq: 1,
            key_epoch: HashMap::new(),
            flush_epoch: 1,
        }
    }

    fn clear_and_bump(&mut self) {
        self.flush_epoch = self.flush_epoch.wrapping_add(1);
        self.entries.clear();
        self.order.clear();
        self.key_epoch.clear();
    }

    fn compact_order(&mut self) {
        let entries = &self.entries;
        self.order
            .retain(|(seq, k)| entries.get(k).map_or(false, |e| e.seq == *seq));
    }

    fn invalidate_key(&mut self, key: &str, max_entries: usize) {
        self.entries.remove(key);
        let e = self.key_epoch.entry(key.to_string()).or_insert(0);
        *e = e.wrapping_add(1);
        if self.key_epoch.len() > 65_536 {
            // Bound auxiliary invalidation epoch map by advancing flush_epoch.
            self.flush_epoch = self.flush_epoch.wrapping_add(1);
            self.key_epoch.clear();
        }
        if self.order.len() > max_entries.saturating_mul(2).max(16) {
            self.compact_order();
        }
    }
}

struct CacheShared {
    table: RwLock<CacheTable>,
    tracking_active: AtomicBool,
    closed: AtomicBool,
    active_eng: Mutex<usize>,
    hits: AtomicU64,
    misses: AtomicU64,
    invalidations: AtomicU64,
    flushes: AtomicU64,
    disconnect_flushes: AtomicU64,
    max_entries: usize,
    ttl: Option<Duration>,
    prefixes: Vec<String>,
    cache_nulls: bool,
}

impl CacheShared {
    fn matches_prefix(&self, key: &str) -> bool {
        if self.prefixes.is_empty() {
            return true;
        }
        self.prefixes.iter().any(|p| key.starts_with(p.as_str()))
    }

    fn flush_local(&self, mark_disconnected: bool, count_disconnect: bool) {
        if let Ok(mut guard) = self.table.write() {
            if mark_disconnected {
                self.tracking_active.store(false, Ordering::Release);
            }
            guard.clear_and_bump();
        }
        self.flushes.fetch_add(1, Ordering::Relaxed);
        if count_disconnect {
            self.disconnect_flushes.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn mark_tracking_restored(&self) {
        if let Ok(mut guard) = self.table.write() {
            guard.clear_and_bump();
            if !self.closed.load(Ordering::Acquire) {
                self.tracking_active.store(true, Ordering::Release);
            }
        }
    }

    fn handle_push(&self, frame: Value) {
        let items = match frame {
            Value::Push(v) | Value::Array(v) => v,
            _ => return,
        };
        if items.len() < 2 {
            return;
        }
        let kind = match items[0].as_str() {
            Some(s) => s,
            None => return,
        };
        if !kind.eq_ignore_ascii_case("invalidate") {
            return;
        }
        match &items[1] {
            Value::Nil => {
                self.flush_local(false, false);
            }
            Value::Array(keys) => {
                if let Ok(mut guard) = self.table.write() {
                    let mut count = 0u64;
                    for k in keys {
                        if let Some(ks) = k.as_str() {
                            guard.invalidate_key(ks, self.max_entries);
                            count += 1;
                        }
                    }
                    if count > 0 {
                        self.invalidations.fetch_add(count, Ordering::Relaxed);
                    }
                }
            }
            _ => {}
        }
    }
}

/// Thread-safe client-side cache synchronized with Valkey via RESP3 `CLIENT TRACKING ON BCAST`.
///
/// Safety invariant: on any tracking-connection disconnect or error, the entire local cache is
/// flushed immediately and bypassed until tracking is re-established.
pub struct ClientCache {
    pool: Arc<Pool>,
    shared: Arc<CacheShared>,
    tracker_thread: Option<JoinHandle<()>>,
}

impl ClientCache {
    pub fn connect(
        pool: Arc<Pool>,
        host: &str,
        port: u16,
        options: RdmaOptions,
        config: ClientCacheConfig,
    ) -> Result<Self> {
        if config.max_entries == 0 {
            return Err(Error::InvalidArg("max_entries must be >= 1".into()));
        }
        let mut track_opts = options;
        track_opts.resp_version = 3;
        track_opts.auto_reconnect = false;

        let mut initial_conn = open_tracking_conn(host, port, &track_opts, &config.prefixes)?;
        let shared = Arc::new(CacheShared {
            table: RwLock::new(CacheTable::new()),
            tracking_active: AtomicBool::new(true),
            closed: AtomicBool::new(false),
            active_eng: Mutex::new(initial_conn.raw_engine() as usize),
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
            invalidations: AtomicU64::new(0),
            flushes: AtomicU64::new(0),
            disconnect_flushes: AtomicU64::new(0),
            max_entries: config.max_entries,
            ttl: config.ttl,
            prefixes: config.prefixes.clone(),
            cache_nulls: config.cache_nulls,
        });

        let bg_shared = Arc::clone(&shared);
        let bg_host = host.to_string();
        let bg_prefixes = config.prefixes;
        let bg_delay = config.reconnect_delay.max(Duration::from_millis(10));
        let hb_interval = config.heartbeat_interval.filter(|d| !d.is_zero());
        let hb_timeout = config.heartbeat_timeout.max(Duration::from_millis(10));
        let poll_ms: i32 = match hb_interval {
            Some(iv) => iv
                .min(hb_timeout)
                .as_millis()
                .clamp(10, 100) as i32,
            None => 100,
        };
        let tracker_thread = thread::Builder::new()
            .name(format!("zettuce-client-cache-{host}:{port}"))
            .spawn(move || {
                let mut conn_opt = Some(initial_conn);
                let mut last_activity = Instant::now();
                let mut ping_sent: Option<Instant> = None;
                while !bg_shared.closed.load(Ordering::Acquire) {
                    if conn_opt.is_none() {
                        thread::sleep(bg_delay);
                        if bg_shared.closed.load(Ordering::Acquire) {
                            break;
                        }
                        match open_tracking_conn(&bg_host, port, &track_opts, &bg_prefixes) {
                            Ok(mut fresh) => {
                                if bg_shared.closed.load(Ordering::Acquire) {
                                    drop(fresh);
                                    break;
                                }
                                if let Ok(mut g) = bg_shared.active_eng.lock() {
                                    *g = fresh.raw_engine() as usize;
                                }
                                conn_opt = Some(fresh);
                                last_activity = Instant::now();
                                ping_sent = None;
                                bg_shared.mark_tracking_restored();
                            }
                            Err(_) => continue,
                        }
                    }
                    let poll_res = conn_opt.as_mut().unwrap().poll_push(poll_ms);
                    match poll_res {
                        Ok(Some(frame)) => {
                            last_activity = Instant::now();
                            if frame
                                .as_str()
                                .map_or(false, |s| s.eq_ignore_ascii_case("PONG"))
                            {
                                ping_sent = None;
                            } else {
                                bg_shared.handle_push(frame);
                            }
                        }
                        Ok(None) => {
                            if let Some(iv) = hb_interval {
                                let now = Instant::now();
                                if let Some(sent_at) = ping_sent {
                                    if now.duration_since(sent_at) >= hb_timeout {
                                        // Silent RDMA QP / TCP blackhole detected: flush cache & reconnect!
                                        bg_shared.flush_local(true, true);
                                        if let Ok(mut g) = bg_shared.active_eng.lock() {
                                            *g = 0;
                                        }
                                        conn_opt = None;
                                        ping_sent = None;
                                    }
                                } else if now.duration_since(last_activity) >= iv {
                                    if conn_opt.as_mut().unwrap().send_ping().is_err() {
                                        if bg_shared.closed.load(Ordering::Acquire) {
                                            break;
                                        }
                                        bg_shared.flush_local(true, true);
                                        if let Ok(mut g) = bg_shared.active_eng.lock() {
                                            *g = 0;
                                        }
                                        conn_opt = None;
                                        ping_sent = None;
                                    } else {
                                        ping_sent = Some(now);
                                    }
                                }
                            }
                        }
                        Err(_) => {
                            if bg_shared.closed.load(Ordering::Acquire) {
                                break;
                            }
                            // SAFETY INVARIANT: flush local cache immediately on disconnect!
                            bg_shared.flush_local(true, true);
                            if let Ok(mut g) = bg_shared.active_eng.lock() {
                                *g = 0;
                            }
                            conn_opt = None;
                            ping_sent = None;
                        }
                    }
                }
                bg_shared.flush_local(true, false);
                if let Ok(mut g) = bg_shared.active_eng.lock() {
                    *g = 0;
                }
                drop(conn_opt);
            })
            .map_err(|e| Error::Rdma(format!("failed to spawn client cache tracker thread: {e}")))?;

        Ok(Self {
            pool,
            shared,
            tracker_thread: Some(tracker_thread),
        })
    }

    #[inline]
    pub fn get(&self, key: &str) -> Result<Option<String>> {
        self.get_with_loader(key, || self.pool.execute(|conn| conn.get(key)))
    }

    /// Zero-allocation cache read: clones a reference-counted `Arc<str>` under the read lock,
    /// releases the lock before invoking `f`, and passes the borrowed `&str` to `f` without
    /// allocating a `String` or risking deadlock / delaying disconnect flushes.
    #[inline]
    pub fn get_with<F, R>(&self, key: &str, f: F) -> Result<Option<R>>
    where
        F: FnOnce(&str) -> R,
    {
        if self.shared.closed.load(Ordering::Acquire) {
            return Err(Error::Rdma("ClientCache is closed".into()));
        }
        let eligible =
            self.shared.tracking_active.load(Ordering::Acquire) && self.shared.matches_prefix(key);
        if eligible {
            let hit: Option<Option<Arc<str>>> = {
                let guard = self
                    .shared
                    .table
                    .read()
                    .map_err(|_| Error::Rdma("ClientCache lock poisoned".into()))?;
                if let Some(entry) = guard.entries.get(key) {
                    if entry.expires_at.map_or(true, |exp| Instant::now() < exp) {
                        self.shared.hits.fetch_add(1, Ordering::Relaxed);
                        Some(entry.value.clone())
                    } else {
                        None
                    }
                } else {
                    None
                }
            };
            if let Some(val) = hit {
                return Ok(val.as_deref().map(f));
            }
        }
        match self.get(key)? {
            Some(s) => Ok(Some(f(&s))),
            None => Ok(None),
        }
    }

    /// Fetch `key` from cache or populate via custom `loader` on miss (used for custom transforms and tests).
    pub fn get_with_loader<F>(&self, key: &str, loader: F) -> Result<Option<String>>
    where
        F: FnOnce() -> Result<Option<String>>,
    {
        if self.shared.closed.load(Ordering::Acquire) {
            return Err(Error::Rdma("ClientCache is closed".into()));
        }
        let eligible =
            self.shared.tracking_active.load(Ordering::Acquire) && self.shared.matches_prefix(key);
        let mut expired = false;
        let (start_flush_epoch, start_key_epoch) = {
            let guard = self
                .shared
                .table
                .read()
                .map_err(|_| Error::Rdma("ClientCache lock poisoned".into()))?;
            if eligible {
                if let Some(entry) = guard.entries.get(key) {
                    if entry.expires_at.map_or(true, |exp| Instant::now() < exp) {
                        self.shared.hits.fetch_add(1, Ordering::Relaxed);
                        return Ok(entry.value.as_deref().map(str::to_owned));
                    }
                    expired = true;
                }
            }
            (guard.flush_epoch, guard.key_epoch.get(key).copied().unwrap_or(0))
        };
        if expired {
            if let Ok(mut w) = self.shared.table.write() {
                if let Some(e) = w.entries.get(key) {
                    if e.expires_at.map_or(false, |exp| Instant::now() >= exp) {
                        w.entries.remove(key);
                        if w.order.len() > self.shared.max_entries.saturating_mul(2).max(16) {
                            w.compact_order();
                        }
                    }
                }
            }
        }

        self.shared.misses.fetch_add(1, Ordering::Relaxed);
        let loaded = loader()?;

        if eligible && (loaded.is_some() || self.shared.cache_nulls) {
            let expires_at = self.shared.ttl.map(|d| Instant::now() + d);
            if let Ok(mut w) = self.shared.table.write() {
                let cur_k_epoch = w.key_epoch.get(key).copied().unwrap_or(0);
                if !self.shared.closed.load(Ordering::Acquire)
                    && self.shared.tracking_active.load(Ordering::Acquire)
                    && w.flush_epoch == start_flush_epoch
                    && cur_k_epoch == start_key_epoch
                {
                    let seq = w.next_seq;
                    w.next_seq = w.next_seq.wrapping_add(1);
                    if !w.entries.contains_key(key) {
                        while w.entries.len() >= self.shared.max_entries {
                            if let Some((vseq, victim)) = w.order.pop_front() {
                                if w.entries.get(&victim).map_or(false, |e| e.seq == vseq) {
                                    w.entries.remove(&victim);
                                }
                            } else {
                                break;
                            }
                        }
                    }
                    w.order.push_back((seq, key.to_string()));
                    w.entries.insert(
                        key.to_string(),
                        CacheEntry {
                            value: loaded.as_deref().map(Arc::<str>::from),
                            expires_at,
                            seq,
                        },
                    );
                    if w.order.len() > self.shared.max_entries.saturating_mul(2).max(16) {
                        w.compact_order();
                    }
                }
            }
        }
        Ok(loaded)
    }

    pub fn invalidate(&self, key: &str) {
        if let Ok(mut w) = self.shared.table.write() {
            w.invalidate_key(key, self.shared.max_entries);
        }
        self.shared.invalidations.fetch_add(1, Ordering::Relaxed);
    }

    /// Return current internal eviction-order queue length (bounded <= 2 * max_entries).
    pub fn order_len(&self) -> usize {
        self.shared.table.read().map(|g| g.order.len()).unwrap_or(0)
    }

    pub fn invalidate_all(&self) {
        self.shared.flush_local(false, false);
    }

    pub fn is_tracking_active(&self) -> bool {
        !self.shared.closed.load(Ordering::Acquire)
            && self.shared.tracking_active.load(Ordering::Acquire)
    }

    pub fn stats(&self) -> ClientCacheStats {
        let size = self.shared.table.read().map(|g| g.entries.len()).unwrap_or(0);
        ClientCacheStats {
            hits: self.shared.hits.load(Ordering::Relaxed),
            misses: self.shared.misses.load(Ordering::Relaxed),
            invalidations: self.shared.invalidations.load(Ordering::Relaxed),
            flushes: self.shared.flushes.load(Ordering::Relaxed),
            disconnect_flushes: self.shared.disconnect_flushes.load(Ordering::Relaxed),
            size,
            tracking_active: self.is_tracking_active(),
        }
    }
}

impl Drop for ClientCache {
    fn drop(&mut self) {
        self.shared.closed.store(true, Ordering::Release);
        self.shared.flush_local(true, false);
        if let Ok(g) = self.shared.active_eng.lock() {
            let ptr = *g;
            if ptr != 0 {
                unsafe {
                    ffi::valkey_rdma_engine_interrupt(ptr as *mut ffi::valkey_rdma_engine_t);
                }
            }
        }
        if let Some(handle) = self.tracker_thread.take() {
            let _ = handle.join();
        }
    }
}

fn open_tracking_conn(
    host: &str,
    port: u16,
    opts: &RdmaOptions,
    prefixes: &[String],
) -> Result<Connection> {
    let mut conn = Connection::connect(host, port, opts.clone())?;
    conn.set_auto_reconnect(false);
    let mut args: Vec<&str> = Vec::with_capacity(4 + prefixes.len() * 2);
    args.push("CLIENT");
    args.push("TRACKING");
    args.push("ON");
    args.push("BCAST");
    for p in prefixes {
        args.push("PREFIX");
        args.push(p.as_str());
    }
    let _ = conn.execute(&args)?;
    Ok(conn)
}
