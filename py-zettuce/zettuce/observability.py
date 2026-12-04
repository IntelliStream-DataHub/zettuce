"""
Zero-dependency HDR-style LatencyHistogram and RESP3 CLIENT TRACKING ClientCache.
"""

from __future__ import annotations

from dataclasses import dataclass, replace
import math
import threading
import time
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

from .client import RdmaError, RdmaOptions, ValkeyRdmaConnection, ValkeyRdmaPool


_TICK_NANOS = 100
_SUB_BUCKETS = 64
_HALF_SUB = 32
_GROUPS = 24
_OVERFLOW_BUCKET = _SUB_BUCKETS + _GROUPS * _HALF_SUB  # 832
_TOTAL_BUCKETS = _OVERFLOW_BUCKET + 1  # 833


@dataclass(frozen=True)
class HistogramSnapshot:
    count: int
    min_nanos: int
    max_nanos: int
    mean_nanos: float
    p50_nanos: int
    p90_nanos: int
    p99_nanos: int
    p999_nanos: int
    p9999_nanos: int


def _bucket_index(nanos: int) -> int:
    ticks = nanos // _TICK_NANOS
    if ticks < _SUB_BUCKETS:
        return ticks
    msb = ticks.bit_length() - 1  # >= 6
    group = msb - 5  # >= 1
    if group > _GROUPS:
        return _OVERFLOW_BUCKET
    sub = (ticks >> group) - _HALF_SUB
    return _SUB_BUCKETS + (group - 1) * _HALF_SUB + sub


def _bucket_midpoint_nanos(bucket: int, observed_max: int) -> int:
    if bucket >= _OVERFLOW_BUCKET:
        return observed_max
    if bucket < _SUB_BUCKETS:
        return min(observed_max, bucket * _TICK_NANOS + (_TICK_NANOS // 2))
    offset = bucket - _SUB_BUCKETS
    group = (offset // _HALF_SUB) + 1
    sub = offset % _HALF_SUB
    low_ticks = (_HALF_SUB + sub) << group
    width_ticks = 1 << group
    mid_ticks = low_ticks + (width_ticks >> 1)
    return min(observed_max, mid_ticks * _TICK_NANOS)


class LatencyHistogram:
    """Thread-safe fixed-footprint log-linear latency histogram (100 ns to >60 s dynamic range)."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._buckets = [0] * _TOTAL_BUCKETS
        self._count = 0
        self._sum_nanos = 0
        self._min_nanos: Optional[int] = None
        self._max_nanos = 0

    def record_nanos(self, nanos: int) -> None:
        clamped = 0 if nanos < 0 else int(nanos)
        idx = _bucket_index(clamped)
        with self._lock:
            self._buckets[idx] += 1
            self._count += 1
            self._sum_nanos += clamped
            if self._min_nanos is None or clamped < self._min_nanos:
                self._min_nanos = clamped
            if clamped > self._max_nanos:
                self._max_nanos = clamped

    def record_seconds(self, seconds: float) -> None:
        self.record_nanos(int(max(0.0, seconds) * 1_000_000_000.0))

    def snapshot(self) -> HistogramSnapshot:
        with self._lock:
            total = self._count
            if total == 0:
                return HistogramSnapshot(0, 0, 0, 0.0, 0, 0, 0, 0, 0)
            snap = list(self._buckets)
            lo = self._min_nanos if self._min_nanos is not None else 0
            hi = self._max_nanos
            mean = self._sum_nanos / float(total)

        def pct(p: float) -> int:
            target = max(1, math.ceil(p * total))
            cum = 0
            val = hi
            for i, c in enumerate(snap):
                cum += c
                if cum >= target:
                    val = _bucket_midpoint_nanos(i, hi)
                    break
            return max(lo, min(hi, val))

        return HistogramSnapshot(
            count=total,
            min_nanos=lo,
            max_nanos=hi,
            mean_nanos=mean,
            p50_nanos=pct(0.50),
            p90_nanos=pct(0.90),
            p99_nanos=pct(0.99),
            p999_nanos=pct(0.999),
            p9999_nanos=pct(0.9999),
        )

    def reset(self) -> None:
        with self._lock:
            self._buckets = [0] * _TOTAL_BUCKETS
            self._count = 0
            self._sum_nanos = 0
            self._min_nanos = None
            self._max_nanos = 0


@dataclass(frozen=True)
class ClientCacheStats:
    hits: int
    misses: int
    invalidations: int
    flushes: int
    disconnect_flushes: int
    size: int
    tracking_active: bool


class ClientCache:
    """
    Thread-safe client-side cache synchronized with Valkey via a dedicated RESP3
    `CLIENT TRACKING ON BCAST` connection.

    Safety invariant: on any tracking-connection disconnect or error, the entire
    local cache is flushed immediately and bypassed until tracking is re-established.
    """

    def __init__(
        self,
        pool: ValkeyRdmaPool,
        host: str,
        port: int,
        options: Optional[RdmaOptions] = None,
        *,
        max_entries: int = 10_000,
        ttl_seconds: Optional[float] = None,
        prefixes: Optional[Sequence[str]] = None,
        cache_nulls: bool = False,
        reconnect_delay_s: float = 0.1,
        heartbeat_interval_s: Optional[float] = 5.0,
        heartbeat_timeout_s: float = 2.0,
        loader: Optional[Callable[[str], Any]] = None,
    ) -> None:
        if max_entries < 1:
            raise ValueError("max_entries must be >= 1")
        if ttl_seconds is not None and ttl_seconds <= 0:
            raise ValueError("ttl_seconds must be > 0 or None")
        if heartbeat_interval_s is not None and heartbeat_interval_s < 0:
            raise ValueError("heartbeat_interval_s must be >= 0 or None")
        if heartbeat_timeout_s <= 0:
            raise ValueError("heartbeat_timeout_s must be > 0")

        self._pool = pool
        self._host = host
        self._port = int(port)
        base_opts = options if options is not None else RdmaOptions.defaults()
        self._track_opts = replace(base_opts, resp_version=3, auto_reconnect=False, decode_responses=True)
        self._max_entries = int(max_entries)
        self._ttl_s = ttl_seconds
        self._prefixes: Tuple[str, ...] = tuple(prefixes) if prefixes else ()
        self._cache_nulls = bool(cache_nulls)
        self._reconnect_delay_s = max(0.01, float(reconnect_delay_s))
        self._heartbeat_interval_s = (
            None if heartbeat_interval_s is None or heartbeat_interval_s == 0 else float(heartbeat_interval_s)
        )
        self._heartbeat_timeout_s = float(heartbeat_timeout_s)
        self._loader = loader if loader is not None else self._default_load

        self._lock = threading.RLock()
        # Python dict preserves O(1) insertion order: invalidation/expiry never leaks eviction nodes.
        self._entries: Dict[str, Any] = {}  # key -> (value, expires_at_mono_or_none)
        self._key_epoch: Dict[str, int] = {}
        self._flush_epoch = 1

        self._hits = 0
        self._misses = 0
        self._invalidations = 0
        self._flushes = 0
        self._disconnect_flushes = 0

        self._closed = False
        self._tracking_active = False
        self._conn_lock = threading.Lock()
        self._tracking_conn: Optional[ValkeyRdmaConnection] = self._open_tracking_conn()
        self._tracking_active = True

        self._thread = threading.Thread(
            target=self._tracker_loop,
            name=f"zettuce-client-cache-{host}:{port}",
            daemon=True,
        )
        self._thread.start()

    def _default_load(self, key: str) -> Any:
        with self._pool.connection() as conn:
            return conn.get(key)

    def _open_tracking_conn(self) -> ValkeyRdmaConnection:
        conn = ValkeyRdmaConnection(self._host, self._port, self._track_opts)
        try:
            args: List[str] = ["CLIENT", "TRACKING", "ON", "BCAST"]
            for p in self._prefixes:
                args.extend(["PREFIX", p])
            conn.execute(*args)
            return conn
        except Exception:
            try:
                conn.close()
            except Exception:
                pass
            raise

    def _matches_prefix(self, key: str) -> bool:
        if not self._prefixes:
            return True
        return any(key.startswith(p) for p in self._prefixes)

    def get(self, key: str) -> Any:
        if not isinstance(key, str):
            raise TypeError(f"ClientCache keys must be str, got {type(key).__name__}")
        if self._closed:
            raise RdmaError("ClientCache is closed")
        now = time.monotonic()
        with self._lock:
            eligible = self._tracking_active and self._matches_prefix(key)
            if eligible and key in self._entries:
                val, exp = self._entries[key]
                if exp is None or now < exp:
                    self._hits += 1
                    return val
                del self._entries[key]
            self._misses += 1
            start_flush_epoch = self._flush_epoch
            start_key_epoch = self._key_epoch.get(key, 0)

        loaded = self._loader(key)
        if not eligible or (loaded is None and not self._cache_nulls):
            return loaded

        expires_at = (time.monotonic() + self._ttl_s) if self._ttl_s is not None else None
        with self._lock:
            if (
                (not self._closed)
                and self._tracking_active
                and self._flush_epoch == start_flush_epoch
                and self._key_epoch.get(key, 0) == start_key_epoch
            ):
                if key not in self._entries:
                    while len(self._entries) >= self._max_entries:
                        oldest = next(iter(self._entries))
                        del self._entries[oldest]
                self._entries[key] = (loaded, expires_at)
        return loaded

    def invalidate(self, key: str) -> None:
        if not isinstance(key, str):
            raise TypeError(f"ClientCache keys must be str, got {type(key).__name__}")
        with self._lock:
            self._invalidate_locked(key)
            self._invalidations += 1

    def _invalidate_locked(self, key: str) -> None:
        self._entries.pop(key, None)
        self._key_epoch[key] = self._key_epoch.get(key, 0) + 1
        if len(self._key_epoch) > 65_536:
            self._flush_epoch += 1
            self._key_epoch.clear()

    def invalidate_all(self) -> None:
        self._flush_local(mark_disconnected=False, count_disconnect=False)

    def _flush_local(self, *, mark_disconnected: bool, count_disconnect: bool) -> None:
        with self._lock:
            if mark_disconnected:
                self._tracking_active = False
            self._flush_epoch += 1
            self._entries.clear()
            self._key_epoch.clear()
            self._flushes += 1
            if count_disconnect:
                self._disconnect_flushes += 1

    def _mark_tracking_restored(self) -> None:
        with self._lock:
            self._flush_epoch += 1
            self._entries.clear()
            self._key_epoch.clear()
            if not self._closed:
                self._tracking_active = True

    def _handle_push(self, frame: Any) -> None:
        if not isinstance(frame, list) or len(frame) < 2:
            return
        kind = frame[0]
        if isinstance(kind, bytes):
            kind = kind.decode("utf-8", errors="replace")
        if not isinstance(kind, str) or kind.lower() != "invalidate":
            return
        payload = frame[1]
        if payload is None:
            self._flush_local(mark_disconnected=False, count_disconnect=False)
            return
        if isinstance(payload, list):
            with self._lock:
                for k in payload:
                    if isinstance(k, bytes):
                        ks = k.decode("utf-8", errors="replace")
                    elif isinstance(k, str):
                        ks = k
                    else:
                        continue
                    self._invalidate_locked(ks)
                    self._invalidations += 1

    def _close_tracking_conn_quietly(self) -> None:
        with self._conn_lock:
            old = self._tracking_conn
            self._tracking_conn = None
        if old is not None:
            try:
                old.close()
            except Exception:
                pass

    def _tracker_loop(self) -> None:
        hb_iv = self._heartbeat_interval_s
        hb_tmo = self._heartbeat_timeout_s
        poll_ms = 100
        if hb_iv is not None:
            poll_ms = max(10, min(100, int(min(hb_iv, hb_tmo) * 1000)))
        last_activity = time.monotonic()
        ping_sent: Optional[float] = None
        try:
            while not self._closed:
                with self._conn_lock:
                    conn = self._tracking_conn
                if conn is None:
                    time.sleep(self._reconnect_delay_s)
                    if self._closed:
                        break
                    try:
                        fresh = self._open_tracking_conn()
                    except Exception:
                        continue
                    with self._conn_lock:
                        if self._closed:
                            try:
                                fresh.close()
                            except Exception:
                                pass
                            break
                        self._tracking_conn = fresh
                    self._mark_tracking_restored()
                    last_activity = time.monotonic()
                    ping_sent = None
                    conn = fresh
                try:
                    push = conn.poll_push(poll_ms, decode_responses=True)
                    now = time.monotonic()
                    if push is not None:
                        last_activity = now
                        if isinstance(push, str) and push.upper() == "PONG":
                            ping_sent = None
                        else:
                            self._handle_push(push)
                    elif hb_iv is not None:
                        if ping_sent is not None:
                            if (now - ping_sent) >= hb_tmo:
                                # Silent RDMA QP / TCP blackhole detected: flush cache & reconnect!
                                self._flush_local(mark_disconnected=True, count_disconnect=True)
                                self._close_tracking_conn_quietly()
                                ping_sent = None
                        elif (now - last_activity) >= hb_iv:
                            conn.send_ping()
                            ping_sent = now
                except Exception:
                    if self._closed:
                        break
                    # SAFETY INVARIANT: flush local cache immediately on tracking disconnect!
                    self._flush_local(mark_disconnected=True, count_disconnect=True)
                    self._close_tracking_conn_quietly()
                    ping_sent = None
        finally:
            self._flush_local(mark_disconnected=True, count_disconnect=False)
            self._close_tracking_conn_quietly()

    @property
    def is_tracking_active(self) -> bool:
        return (not self._closed) and self._tracking_active

    def stats(self) -> ClientCacheStats:
        with self._lock:
            return ClientCacheStats(
                hits=self._hits,
                misses=self._misses,
                invalidations=self._invalidations,
                flushes=self._flushes,
                disconnect_flushes=self._disconnect_flushes,
                size=len(self._entries),
                tracking_active=self.is_tracking_active,
            )

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        self._flush_local(mark_disconnected=True, count_disconnect=False)
        with self._conn_lock:
            conn = self._tracking_conn
        if conn is not None:
            try:
                conn.interrupt()
            except Exception:
                pass
        self._thread.join(timeout=5.0)
        self._close_tracking_conn_quietly()

    def __enter__(self) -> "ClientCache":
        return self

    def __exit__(self, *exc: Any) -> None:
        self.close()
