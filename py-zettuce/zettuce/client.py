"""
Synchronous Valkey-over-RDMA client, C-side batching, thread-safe pool, Cluster, Pub/Sub, and Sentinel.
"""

from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass
from queue import LifoQueue
from threading import Lock
from typing import Any, Callable, Dict, Iterator, List, Optional, Sequence, Tuple, Union

from . import _zettuce_ext as _ext

RdmaError = _ext.RdmaError
ValkeyCommandError = _ext.ValkeyCommandError

BytesOrStr = Union[str, bytes, bytearray]


def is_available() -> bool:
    """Return True if librdmacm.so.1 and libibverbs.so.1 are available."""
    return bool(_ext.is_available())


def key_slot(key: BytesOrStr) -> int:
    """Compute the Valkey Cluster CRC-16/XMODEM hash slot (0..16383), honoring {hash-tag}."""
    return int(_ext.key_slot(key))


@dataclass(frozen=True)
class RdmaOptions:
    src_addr: Optional[str] = None
    rx_buffer_size: int = _ext.DEFAULT_RX_LEN
    connect_timeout_ms: int = 5000
    io_timeout_ms: int = 5000
    busy_poll: bool = False
    spin_micros: int = 50
    auto_reconnect: bool = True
    decode_responses: bool = True

    @classmethod
    def defaults(cls) -> "RdmaOptions":
        return cls()

    @classmethod
    def low_latency(cls, decode_responses: bool = True) -> "RdmaOptions":
        return cls(busy_poll=True, spin_micros=0, decode_responses=decode_responses)


@dataclass(frozen=True)
class ScanResult:
    cursor: str
    keys: List[Any]


@dataclass(frozen=True)
class PubSubMessage:
    kind: int
    channel: str
    pattern: Optional[str]
    payload: Any
    sub_count: int

    @property
    def is_message(self) -> bool:
        return self.kind in (_ext.PUBSUB_MESSAGE, _ext.PUBSUB_PMESSAGE)


class ValkeyRdmaClient:
    """Factory creating dedicated RDMA connections or a thread-safe connection pool."""

    def __init__(self, host: str, port: int = 6379, options: Optional[RdmaOptions] = None) -> None:
        if not host:
            raise ValueError("host must not be empty")
        self.host = host
        self.port = int(port)
        self.options = options or RdmaOptions.defaults()

    def connect(self) -> "ValkeyRdmaConnection":
        return ValkeyRdmaConnection(self.host, self.port, self.options)

    def create_pool(self, max_size: int = 8) -> "ValkeyRdmaPool":
        return ValkeyRdmaPool(self, max_size=max_size)


class ValkeyRdmaConnection:
    """
    Single-owner Valkey-over-RDMA connection backed directly by CPython METH_FASTCALL
    and the C valkey_rdma_engine_t (releasing the GIL on every RDMA round-trip).
    """

    __slots__ = ("host", "port", "options", "_eng", "_closed", "auto_reconnect", "decode_responses")

    def __init__(self, host: str, port: int, options: Optional[RdmaOptions] = None) -> None:
        opts = options or RdmaOptions.defaults()
        self.host = host
        self.port = int(port)
        self.options = opts
        self.auto_reconnect = opts.auto_reconnect
        self.decode_responses = opts.decode_responses
        self._closed = False
        self._eng = self._open_engine()

    def _open_engine(self) -> Any:
        o = self.options
        return _ext.engine_connect(
            self.host,
            self.port,
            o.src_addr,
            o.rx_buffer_size,
            o.connect_timeout_ms,
            o.io_timeout_ms,
            o.busy_poll,
            o.spin_micros,
        )

    @property
    def is_open(self) -> bool:
        return (not self._closed) and (self._eng is not None) and bool(_ext.engine_is_connected(self._eng))

    def reconnect(self) -> None:
        if self._closed:
            raise RdmaError("Connection is closed")
        old = self._eng
        self._eng = None
        if old is not None:
            _ext.engine_close(old)
        self._eng = self._open_engine()

    def _ensure_connected(self) -> Any:
        if self._closed:
            raise RdmaError("Connection is closed")
        if self._eng is None or not _ext.engine_is_connected(self._eng):
            if self.auto_reconnect:
                self.reconnect()
            else:
                raise RdmaError("RDMA connection is disconnected")
        return self._eng

    def _call_with_reconnect(self, fn: Callable[[Any], Any]) -> Any:
        eng = self._ensure_connected()
        try:
            return fn(eng)
        except ValkeyCommandError:
            raise
        except RdmaError:
            if self.auto_reconnect and (self._eng is None or not _ext.engine_is_connected(self._eng)):
                self.reconnect()
                return fn(self._eng)
            raise

    # ------------------------------------------------------------------
    # Fast Single-Call Commands (zero tuple alloc, GIL released in C)
    # ------------------------------------------------------------------

    def ping(self) -> str:
        if self._closed:
            raise RdmaError("Connection is closed")
        eng = self._eng
        if eng is None:
            eng = self._ensure_connected()
        try:
            return _ext.cmd_ping(eng)
        except RdmaError:
            if self.auto_reconnect and (self._eng is None or not _ext.engine_is_connected(self._eng)):
                self.reconnect()
                return _ext.cmd_ping(self._eng)
            raise

    def echo(self, message: BytesOrStr) -> Any:
        return self.execute("ECHO", message)

    def get(self, key: BytesOrStr, *, decode: Optional[bool] = None) -> Any:
        if self._closed:
            raise RdmaError("Connection is closed")
        dec = self.decode_responses if decode is None else decode
        eng = self._eng
        if eng is None:
            eng = self._ensure_connected()
        try:
            return _ext.cmd_get(eng, key, dec)
        except RdmaError:
            if self.auto_reconnect and (self._eng is None or not _ext.engine_is_connected(self._eng)):
                self.reconnect()
                return _ext.cmd_get(self._eng, key, dec)
            raise

    def get_bytes(self, key: BytesOrStr) -> Optional[bytes]:
        return self.get(key, decode=False)

    def set(
        self,
        key: BytesOrStr,
        value: BytesOrStr,
        *,
        ex: Optional[int] = None,
        px: Optional[int] = None,
        nx: bool = False,
        xx: bool = False,
    ) -> bool:
        if self._closed:
            raise RdmaError("Connection is closed")
        px_ms = int(px) if px is not None else (int(ex) * 1000 if ex is not None else 0)
        flags = _ext.SET_FLAG_NX if nx else (_ext.SET_FLAG_XX if xx else _ext.SET_FLAG_NONE)
        eng = self._eng
        if eng is None:
            eng = self._ensure_connected()
        try:
            return bool(_ext.cmd_set(eng, key, value, px_ms, flags))
        except RdmaError:
            if self.auto_reconnect and (self._eng is None or not _ext.engine_is_connected(self._eng)):
                self.reconnect()
                return bool(_ext.cmd_set(self._eng, key, value, px_ms, flags))
            raise

    def delete(self, *keys: BytesOrStr) -> int:
        if len(keys) == 1:
            return int(self._call_with_reconnect(lambda e: _ext.cmd_del(e, keys[0])))
        return int(self.execute("DEL", *keys))

    def exists(self, *keys: BytesOrStr) -> int:
        return int(self.execute("EXISTS", *keys))

    def incr(self, key: BytesOrStr) -> int:
        return self.incrby(key, 1)

    def decr(self, key: BytesOrStr) -> int:
        return self.incrby(key, -1)

    def incrby(self, key: BytesOrStr, delta: int) -> int:
        return int(self._call_with_reconnect(lambda e: _ext.cmd_incrby(e, key, int(delta))))

    def mget(self, *keys: BytesOrStr) -> List[Any]:
        return list(self.execute("MGET", *keys))

    def mset(self, mapping: Dict[BytesOrStr, BytesOrStr]) -> str:
        args: List[Any] = ["MSET"]
        for k, v in mapping.items():
            args.append(k)
            args.append(v)
        return self.execute(*args)

    def expire(self, key: BytesOrStr, seconds: int) -> bool:
        return int(self.execute("EXPIRE", key, str(seconds))) == 1

    def ttl(self, key: BytesOrStr) -> int:
        return int(self.execute("TTL", key))

    # ------------------------------------------------------------------
    # Hashes, Lists, Sets, Sorted Sets, Streams, Lua, Scan, Transactions
    # ------------------------------------------------------------------

    def hset(self, key: BytesOrStr, field: BytesOrStr, value: BytesOrStr) -> int:
        return int(self._call_with_reconnect(lambda e: _ext.cmd_hset(e, key, field, value)))

    def hget(self, key: BytesOrStr, field: BytesOrStr, *, decode: Optional[bool] = None) -> Any:
        dec = self.decode_responses if decode is None else decode
        return self._call_with_reconnect(lambda e: _ext.cmd_hget(e, key, field, dec))

    def hdel(self, key: BytesOrStr, *fields: BytesOrStr) -> int:
        return int(self.execute("HDEL", key, *fields))

    def hgetall(self, key: BytesOrStr) -> Dict[Any, Any]:
        res = self.execute("HGETALL", key)
        if isinstance(res, dict):
            return res
        if isinstance(res, list):
            return {res[i]: res[i + 1] for i in range(0, len(res) - 1, 2)}
        return {}

    def lpush(self, key: BytesOrStr, *values: BytesOrStr) -> int:
        return int(self.execute("LPUSH", key, *values))

    def rpush(self, key: BytesOrStr, *values: BytesOrStr) -> int:
        return int(self.execute("RPUSH", key, *values))

    def lpop(self, key: BytesOrStr) -> Any:
        return self.execute("LPOP", key)

    def rpop(self, key: BytesOrStr) -> Any:
        return self.execute("RPOP", key)

    def lrange(self, key: BytesOrStr, start: int, stop: int) -> List[Any]:
        return list(self.execute("LRANGE", key, str(start), str(stop)))

    def sadd(self, key: BytesOrStr, *members: BytesOrStr) -> int:
        return int(self.execute("SADD", key, *members))

    def srem(self, key: BytesOrStr, *members: BytesOrStr) -> int:
        return int(self.execute("SREM", key, *members))

    def smembers(self, key: BytesOrStr) -> set:
        return set(self.execute("SMEMBERS", key))

    def sismember(self, key: BytesOrStr, member: BytesOrStr) -> bool:
        return int(self.execute("SISMEMBER", key, member)) == 1

    def zadd(self, key: BytesOrStr, score: float, member: BytesOrStr) -> int:
        return int(self.execute("ZADD", key, str(score), member))

    def zscore(self, key: BytesOrStr, member: BytesOrStr) -> Optional[float]:
        res = self.execute("ZSCORE", key, member)
        return None if res is None else float(res)

    def zrange(self, key: BytesOrStr, start: int, stop: int) -> List[Any]:
        return list(self.execute("ZRANGE", key, str(start), str(stop)))

    def xadd(self, key: BytesOrStr, fields: Dict[BytesOrStr, BytesOrStr], entry_id: str = "*") -> Any:
        args: List[Any] = ["XADD", key, entry_id]
        for k, v in fields.items():
            args.append(k)
            args.append(v)
        return self.execute(*args)

    def eval(self, script: str, keys: Sequence[BytesOrStr] = (), args: Sequence[BytesOrStr] = ()) -> Any:
        return self.execute("EVAL", script, str(len(keys)), *keys, *args)

    def scan(self, cursor: Union[int, str] = "0", match: Optional[str] = None, count: Optional[int] = None) -> ScanResult:
        cmd: List[Any] = ["SCAN", str(cursor)]
        if match is not None:
            cmd.extend(["MATCH", match])
        if count is not None:
            cmd.extend(["COUNT", str(count)])
        raw = self.execute(*cmd)
        return ScanResult(cursor=str(raw[0]), keys=list(raw[1]))

    def multi(self) -> str:
        return self.execute("MULTI")

    def exec(self) -> List[Any]:
        return list(self.execute("EXEC"))

    def discard(self) -> str:
        return self.execute("DISCARD")

    def execute(self, *args: Any, decode: Optional[bool] = None) -> Any:
        dec = self.decode_responses if decode is None else decode
        return self._call_with_reconnect(lambda e: _ext.cmd_exec(e, args, dec))

    # ------------------------------------------------------------------
    # C-Side Zero-Copy Pipelined Batching
    # ------------------------------------------------------------------

    def batch(self) -> "ValkeyRdmaBatch":
        eng = self._ensure_connected()
        _ext.batch_reset(eng)
        return ValkeyRdmaBatch(self)

    def ping_burst(self, count: int) -> int:
        if self._closed:
            raise RdmaError("Connection is closed")
        eng = self._eng
        if eng is None:
            eng = self._ensure_connected()
        try:
            return int(_ext.batch_ping_exec(eng, int(count)))
        except RdmaError:
            if self.auto_reconnect and (self._eng is None or not _ext.engine_is_connected(self._eng)):
                self.reconnect()
                return int(_ext.batch_ping_exec(self._eng, int(count)))
            raise

    def close(self) -> None:
        if not self._closed:
            self._closed = True
            eng = self._eng
            self._eng = None
            if eng is not None:
                _ext.engine_close(eng)

    def __enter__(self) -> "ValkeyRdmaConnection":
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()


class ValkeyRdmaBatch:
    """Fluent C-side single-doorbell zero-copy pipeline."""

    __slots__ = ("_conn", "_count")

    def __init__(self, conn: ValkeyRdmaConnection) -> None:
        self._conn = conn
        self._count = 0

    def ping(self) -> "ValkeyRdmaBatch":
        _ext.batch_add_ping(self._conn._eng)
        self._count += 1
        return self

    def get(self, key: BytesOrStr) -> "ValkeyRdmaBatch":
        _ext.batch_add_get(self._conn._eng, key)
        self._count += 1
        return self

    def set(self, key: BytesOrStr, value: BytesOrStr) -> "ValkeyRdmaBatch":
        _ext.batch_add_set(self._conn._eng, key, value)
        self._count += 1
        return self

    def command(self, *args: Any) -> "ValkeyRdmaBatch":
        _ext.batch_add(self._conn._eng, args)
        self._count += 1
        return self

    def execute(self, *, decode: Optional[bool] = None) -> List[Any]:
        dec = self._conn.decode_responses if decode is None else decode
        cnt = self._count
        self._count = 0
        return list(_ext.batch_exec(self._conn._eng, cnt, dec))


class ValkeyRdmaPool:
    """Thread-safe RDMA connection pool scaling across Python threads (GIL released in C)."""

    def __init__(self, client: ValkeyRdmaClient, max_size: int = 8) -> None:
        if max_size <= 0:
            raise ValueError("max_size must be > 0")
        self._client = client
        self._max_size = max_size
        self._idle: LifoQueue[ValkeyRdmaConnection] = LifoQueue(maxsize=max_size)
        self._lock = Lock()
        self._created = 0
        self._closed = False

    def acquire(self) -> ValkeyRdmaConnection:
        if self._closed:
            raise RdmaError("Pool is closed")
        try:
            conn = self._idle.get_nowait()
            if not conn.is_open and conn.auto_reconnect:
                conn.reconnect()
            return conn
        except Exception:
            pass

        create_new = False
        with self._lock:
            if self._created < self._max_size:
                self._created += 1
                create_new = True
        if create_new:
            try:
                return self._client.connect()
            except Exception:
                with self._lock:
                    self._created -= 1
                raise

        conn = self._idle.get()
        if not conn.is_open and conn.auto_reconnect:
            conn.reconnect()
        return conn

    def release(self, conn: ValkeyRdmaConnection) -> None:
        if self._closed or not conn.is_open:
            conn.close()
            with self._lock:
                self._created = max(0, self._created - 1)
            return
        self._idle.put(conn)

    @contextmanager
    def connection(self) -> Iterator[ValkeyRdmaConnection]:
        conn = self.acquire()
        try:
            yield conn
        finally:
            self.release(conn)

    def execute(self, fn: Callable[[ValkeyRdmaConnection], Any]) -> Any:
        with self.connection() as conn:
            return fn(conn)

    def close(self) -> None:
        self._closed = True
        while True:
            try:
                c = self._idle.get_nowait()
                c.close()
            except Exception:
                break

    def __enter__(self) -> "ValkeyRdmaPool":
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()


class ValkeyRdmaClusterClient:
    """C-backed Valkey Cluster RDMA client with CRC16 slot routing and automatic MOVED/ASK."""

    def __init__(self, seed_host: str, seed_port: int, options: Optional[RdmaOptions] = None) -> None:
        opts = options or RdmaOptions.defaults()
        self.options = opts
        self.decode_responses = opts.decode_responses
        self._closed = False
        self._handle = _ext.cluster_connect(
            seed_host,
            int(seed_port),
            opts.rx_buffer_size,
            opts.connect_timeout_ms,
            opts.io_timeout_ms,
            opts.busy_poll,
            opts.spin_micros,
        )

    @property
    def node_count(self) -> int:
        return int(_ext.cluster_node_count(self._handle))

    def refresh_slots(self) -> None:
        _ext.cluster_refresh_slots(self._handle)

    def get(self, key: BytesOrStr, *, decode: Optional[bool] = None) -> Any:
        dec = self.decode_responses if decode is None else decode
        return _ext.cluster_get(self._handle, key, dec)

    def set(
        self,
        key: BytesOrStr,
        value: BytesOrStr,
        *,
        ex: Optional[int] = None,
        px: Optional[int] = None,
        nx: bool = False,
        xx: bool = False,
    ) -> bool:
        px_ms = int(px) if px is not None else (int(ex) * 1000 if ex is not None else 0)
        flags = _ext.SET_FLAG_NX if nx else (_ext.SET_FLAG_XX if xx else _ext.SET_FLAG_NONE)
        return bool(_ext.cluster_set(self._handle, key, value, px_ms, flags))

    def delete(self, key: BytesOrStr) -> int:
        return int(_ext.cluster_del(self._handle, key))

    def incrby(self, key: BytesOrStr, delta: int) -> int:
        return int(_ext.cluster_incrby(self._handle, key, int(delta)))

    def execute(self, routing_key: BytesOrStr, *args: Any, decode: Optional[bool] = None) -> Any:
        dec = self.decode_responses if decode is None else decode
        return _ext.cluster_exec(self._handle, routing_key, args, dec)

    def close(self) -> None:
        if not self._closed:
            self._closed = True
            h = self._handle
            self._handle = None
            if h is not None:
                _ext.cluster_close(h)

    def __enter__(self) -> "ValkeyRdmaClusterClient":
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()


class ValkeyRdmaPubSub:
    """C-backed Pub/Sub subscriber & publisher over Valkey RDMA."""

    def __init__(self, host: str, port: int, options: Optional[RdmaOptions] = None) -> None:
        self._conn = ValkeyRdmaConnection(host, port, options or RdmaOptions.defaults())

    def subscribe(self, channel: BytesOrStr) -> None:
        _ext.pubsub_subscribe(self._conn._eng, channel)

    def psubscribe(self, pattern: BytesOrStr) -> None:
        _ext.pubsub_psubscribe(self._conn._eng, pattern)

    def unsubscribe(self, channel: BytesOrStr) -> None:
        _ext.pubsub_unsubscribe(self._conn._eng, channel)

    def publish(self, channel: BytesOrStr, payload: BytesOrStr) -> int:
        return int(_ext.pubsub_publish(self._conn._eng, channel, payload))

    def poll(self, timeout_ms: int = 1000, *, decode: Optional[bool] = None) -> Optional[PubSubMessage]:
        dec = self._conn.decode_responses if decode is None else decode
        raw = _ext.pubsub_poll(self._conn._eng, int(timeout_ms), dec)
        if raw is None:
            return None
        return PubSubMessage(kind=raw[0], channel=raw[1], pattern=raw[2], payload=raw[3], sub_count=raw[4])

    def listen(self, poll_timeout_ms: int = 1000) -> Iterator[PubSubMessage]:
        while self._conn.is_open:
            msg = self.poll(poll_timeout_ms)
            if msg is not None:
                yield msg

    def close(self) -> None:
        self._conn.close()

    def __enter__(self) -> "ValkeyRdmaPubSub":
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()


class ValkeyRdmaSentinel:
    """C-backed Sentinel master discovery over RDMA."""

    @staticmethod
    def resolve_master(
        sentinel_host: str,
        sentinel_port: int,
        master_name: str,
        timeout_ms: int = 5000,
    ) -> Tuple[str, int]:
        return _ext.sentinel_get_master(sentinel_host, int(sentinel_port), master_name, int(timeout_ms))

    @staticmethod
    def connect_master(
        sentinels: Sequence[Tuple[str, int]],
        master_name: str,
        options: Optional[RdmaOptions] = None,
    ) -> ValkeyRdmaConnection:
        if not sentinels:
            raise ValueError("sentinels must not be empty")
        opts = options or RdmaOptions.defaults()
        last_err: Optional[Exception] = None
        for host, port in sentinels:
            try:
                m_host, m_port = ValkeyRdmaSentinel.resolve_master(
                    host, port, master_name, opts.connect_timeout_ms
                )
                return ValkeyRdmaConnection(m_host, m_port, opts)
            except Exception as exc:
                last_err = exc
        raise RdmaError(f"Failed to discover master '{master_name}': {last_err}")
