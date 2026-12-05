"""
Synchronous Valkey-over-RDMA client, C-side batching, thread-safe pool, Cluster, Pub/Sub, and Sentinel.
"""

from __future__ import annotations

from collections import deque
from contextlib import contextmanager
from dataclasses import dataclass, fields
import math
from threading import Condition
import time
from typing import Any, Callable, Dict, Iterator, List, Optional, Sequence, Tuple, Union

from . import _zettuce_ext as _ext

RdmaError = _ext.RdmaError
ValkeyCommandError = _ext.ValkeyCommandError

TRANSPORT_RDMA = _ext.TRANSPORT_RDMA
TRANSPORT_TCP = _ext.TRANSPORT_TCP
TRANSPORT_AUTO = _ext.TRANSPORT_AUTO
TRANSPORT_UNIX = _ext.TRANSPORT_UNIX
RETRY_NONE = _ext.RETRY_NONE
RETRY_SAFE_ONLY = _ext.RETRY_SAFE_ONLY
RETRY_ALWAYS = _ext.RETRY_ALWAYS
TLS_VERIFY_FULL = _ext.TLS_VERIFY_FULL
TLS_VERIFY_CA = _ext.TLS_VERIFY_CA
TLS_VERIFY_NONE = _ext.TLS_VERIFY_NONE
TLS_VERSION_DEFAULT = _ext.TLS_VERSION_DEFAULT
TLS_VERSION_1_2 = _ext.TLS_VERSION_1_2
TLS_VERSION_1_3 = _ext.TLS_VERSION_1_3
READ_FROM_MASTER = _ext.READ_FROM_MASTER
READ_FROM_MASTER_PREFERRED = _ext.READ_FROM_MASTER_PREFERRED
READ_FROM_REPLICA_PREFERRED = _ext.READ_FROM_REPLICA_PREFERRED
READ_FROM_REPLICA = _ext.READ_FROM_REPLICA
READ_FROM_ANY = _ext.READ_FROM_ANY
READ_FROM_LOWEST_LATENCY = _ext.READ_FROM_LOWEST_LATENCY

BytesOrStr = Union[str, bytes, bytearray, memoryview]


def is_available() -> bool:
    """Return True if librdmacm.so.1 and libibverbs.so.1 are available."""
    return bool(_ext.is_available())


def is_tls_available() -> bool:
    """Return True if OpenSSL runtime libraries are available for TLS/mTLS."""
    return bool(_ext.tls_is_available())


def key_slot(key: BytesOrStr) -> int:
    """Compute the Valkey Cluster CRC-16/XMODEM hash slot (0..16383), honoring {hash-tag}."""
    return int(_ext.key_slot(key))


_MAX_INT64 = (1 << 63) - 1

# Pure read-only commands safe to retry mid-flight under RETRY_SAFE_ONLY.
_SAFE_IDEMPOTENT_CMDS = frozenset(
    {
        "PING", "ECHO", "GET", "MGET", "STRLEN", "EXISTS", "TTL", "PTTL",
        "TYPE", "HGET", "HMGET", "HGETALL", "HEXISTS", "HLEN", "HKEYS", "HVALS",
        "HTTL", "HPTTL", "LLEN", "LRANGE", "LINDEX", "SCARD", "SMEMBERS", "SISMEMBER",
        "ZCARD", "ZSCORE", "ZRANGE", "ZREVRANGE", "ZRANGEBYSCORE", "ZRANK",
        "ZREVRANK", "ZCOUNT", "GETRANGE", "BITCOUNT", "GETBIT", "BITPOS",
        "PFCOUNT", "GEOPOS", "GEODIST", "GEOSEARCH", "XRANGE", "XREVRANGE",
        "XLEN", "XPENDING", "DBSIZE", "INFO", "TIME", "SCAN", "HSCAN", "SSCAN",
        "ZSCAN", "FCALL_RO", "EVAL_RO", "EVALSHA_RO",
    }
)


def _to_str(val: Any) -> str:
    """Decode bytes/bytearray replies cleanly as UTF-8 instead of Python's `b'...'` repr."""
    if isinstance(val, (bytes, bytearray)):
        return bytes(val).decode("utf-8", errors="surrogateescape")
    return str(val)


def _resolve_expiry_px_ms(
    ex: Optional[Union[int, float]],
    px: Optional[Union[int, float]],
) -> int:
    """Validate optional ex/px expiry arguments and convert to positive int64 milliseconds (SE-4)."""
    if ex is not None and px is not None:
        raise ValueError("Cannot specify both ex and px")
    if px is not None:
        if isinstance(px, bool) or not isinstance(px, (int, float)):
            raise TypeError("px must be an int or float")
        if isinstance(px, float):
            if math.isnan(px) or math.isinf(px) or px <= 0:
                raise ValueError(f"px must be a finite positive number, got {px!r}")
            px_ms = max(1, round(px))
        else:
            if px <= 0:
                raise ValueError(f"px must be > 0, got {px!r}")
            px_ms = px
        if px_ms > _MAX_INT64:
            raise ValueError(f"px overflows 64-bit milliseconds: {px!r}")
        return px_ms
    if ex is not None:
        if isinstance(ex, bool) or not isinstance(ex, (int, float)):
            raise TypeError("ex must be an int or float")
        if isinstance(ex, float):
            if math.isnan(ex) or math.isinf(ex) or ex <= 0:
                raise ValueError(f"ex must be a finite positive number, got {ex!r}")
            ms_float = ex * 1000.0
            if math.isinf(ms_float) or ms_float > float(_MAX_INT64):
                raise ValueError(f"ex overflows 64-bit milliseconds: {ex!r}")
            px_ms = max(1, round(ms_float))
        else:
            if ex <= 0:
                raise ValueError(f"ex must be > 0, got {ex!r}")
            px_ms = ex * 1000
        if px_ms > _MAX_INT64:
            raise ValueError(f"ex overflows 64-bit milliseconds: {ex!r}")
        return px_ms
    return 0


@dataclass(frozen=True)
class TlsOptions:
    enabled: bool = True
    verify_mode: int = _ext.TLS_VERIFY_FULL
    min_version: int = _ext.TLS_VERSION_DEFAULT
    ca_cert_file: Optional[str] = None
    ca_cert_dir: Optional[str] = None
    client_cert_file: Optional[str] = None
    client_key_file: Optional[str] = None
    sni_host: Optional[str] = None

    def _as_c_tuple(self) -> Tuple[Any, ...]:
        return (
            bool(self.enabled),
            int(self.verify_mode),
            int(self.min_version),
            self.ca_cert_file,
            self.ca_cert_dir,
            self.client_cert_file,
            self.client_key_file,
            self.sni_host,
        )


@dataclass(frozen=True)
class Credentials:
    username: Optional[str] = None
    password: str = ""

    def __repr__(self) -> str:
        return f"Credentials(username={self.username!r}, password='[REDACTED]')"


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
    transport: int = _ext.TRANSPORT_RDMA
    tcp_fallback_port: int = 0
    username: Optional[str] = None
    password: Optional[str] = None
    database: int = 0
    resp_version: int = 2
    client_name: Optional[str] = None
    retry_policy: int = _ext.RETRY_SAFE_ONLY
    max_retries: int = 2
    base_backoff_ms: int = 5
    rdma_port_offset: int = 0
    tls: Optional[TlsOptions] = None
    credentials_provider: Optional[Callable[[], Any]] = None
    read_from: int = _ext.READ_FROM_MASTER
    connections_per_node: int = 1
    topology_refresh_ms: int = 0

    def __repr__(self) -> str:
        parts = []
        for f in fields(self):
            val = getattr(self, f.name)
            if f.name == "password" and val is not None:
                parts.append("password='[REDACTED]'")
            else:
                parts.append(f"{f.name}={val!r}")
        return f"{type(self).__name__}({', '.join(parts)})"

    @classmethod
    def defaults(cls) -> "RdmaOptions":
        return cls()

    @classmethod
    def low_latency(cls, decode_responses: bool = True) -> "RdmaOptions":
        return cls(busy_poll=True, spin_micros=0, decode_responses=decode_responses)

    @classmethod
    def tcp(cls, decode_responses: bool = True) -> "RdmaOptions":
        return cls(transport=_ext.TRANSPORT_TCP, decode_responses=decode_responses)

    @classmethod
    def auto(cls, tcp_fallback_port: int = 0, decode_responses: bool = True) -> "RdmaOptions":
        return cls(transport=_ext.TRANSPORT_AUTO, tcp_fallback_port=int(tcp_fallback_port), decode_responses=decode_responses)

    @classmethod
    def unix(cls, decode_responses: bool = True) -> "RdmaOptions":
        return cls(transport=_ext.TRANSPORT_UNIX, decode_responses=decode_responses)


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
        return self.kind in (_ext.PUBSUB_MESSAGE, _ext.PUBSUB_PMESSAGE, _ext.PUBSUB_SMESSAGE)


class ValkeyRdmaClient:
    """Factory creating dedicated RDMA connections or a thread-safe connection pool."""

    def __init__(self, host: str, port: int = 6379, options: Optional[RdmaOptions] = None) -> None:
        if not host:
            raise ValueError("host must not be empty")
        self.host = host
        self.port = int(port)
        self.options = options or RdmaOptions.defaults()

    @classmethod
    def unix(cls, socket_path: str, options: Optional[RdmaOptions] = None) -> "ValkeyRdmaClient":
        opts = options if options is not None else RdmaOptions.unix()
        return cls(socket_path, 0, opts)

    def connect(self) -> "ValkeyRdmaConnection":
        return ValkeyRdmaConnection(self.host, self.port, self.options)

    def create_pool(self, max_size: int = 8) -> "ValkeyRdmaPool":
        return ValkeyRdmaPool(self, max_size=max_size)


class ValkeyRdmaConnection:
    """
    Single-owner Valkey-over-RDMA connection backed directly by CPython METH_FASTCALL
    and the C valkey_rdma_engine_t (releasing the GIL on every RDMA round-trip).
    """

    __slots__ = ("host", "port", "options", "_eng", "_closed", "_batch_gen", "_interrupted", "auto_reconnect", "decode_responses")

    def __init__(self, host: str, port: int, options: Optional[RdmaOptions] = None) -> None:
        opts = options or RdmaOptions.defaults()
        self.host = host
        self.port = int(port)
        self.options = opts
        self.auto_reconnect = opts.auto_reconnect
        self.decode_responses = opts.decode_responses
        self._closed = False
        self._batch_gen = 0
        self._interrupted = False
        self._eng = self._open_engine()

    def _open_engine(self) -> Any:
        o = self.options
        tls_tuple = o.tls._as_c_tuple() if (o.tls is not None and o.tls.enabled) else None
        if tls_tuple is not None or o.credentials_provider is not None:
            eng = _ext.engine_connect_tls(
                self.host,
                self.port,
                o.src_addr,
                o.rx_buffer_size,
                o.connect_timeout_ms,
                o.io_timeout_ms,
                o.busy_poll,
                o.spin_micros,
                o.transport,
                o.tcp_fallback_port,
                tls_tuple,
                o.credentials_provider,
            )
        else:
            eng = _ext.engine_connect_ex(
                self.host,
                self.port,
                o.src_addr,
                o.rx_buffer_size,
                o.connect_timeout_ms,
                o.io_timeout_ms,
                o.busy_poll,
                o.spin_micros,
                o.transport,
                o.tcp_fallback_port,
            )
        _ext.engine_set_session(
            eng,
            o.username,
            o.password,
            o.database,
            o.resp_version,
            o.client_name,
            o.retry_policy,
            o.max_retries,
            o.base_backoff_ms,
        )
        try:
            if o.credentials_provider is not None:
                _ext.engine_replay_session(eng)
            else:
                if o.password:
                    if o.username:
                        _ext.cmd_exec(eng, ("AUTH", o.username, o.password), True)
                    else:
                        _ext.cmd_exec(eng, ("AUTH", o.password), True)
                if o.resp_version == 3:
                    _ext.cmd_exec(eng, ("HELLO", "3"), True)
                if o.database > 0:
                    _ext.cmd_exec(eng, ("SELECT", str(o.database)), True)
                if o.client_name:
                    _ext.cmd_exec(eng, ("CLIENT", "SETNAME", o.client_name), True)
            # PL-1: Mark configured initial session state as the clean pool baseline.
            _ext.engine_clear_session_changed(eng)
        except Exception:
            _ext.engine_close(eng)
            raise
        return eng

    @property
    def is_open(self) -> bool:
        return (not self._closed) and (self._eng is not None) and bool(_ext.engine_is_connected(self._eng))

    @property
    def is_tls(self) -> bool:
        return (not self._closed) and (self._eng is not None) and bool(_ext.engine_is_tls(self._eng))

    @property
    def active_transport(self) -> int:
        if self._closed or self._eng is None:
            return self.options.transport
        return int(_ext.engine_transport(self._eng))

    @property
    def in_transaction(self) -> bool:
        return (not self._closed) and (self._eng is not None) and bool(_ext.engine_in_transaction(self._eng))

    @property
    def has_watch(self) -> bool:
        return (not self._closed) and (self._eng is not None) and bool(_ext.engine_has_watch(self._eng))

    @property
    def is_subscribed(self) -> bool:
        return (not self._closed) and (self._eng is not None) and bool(_ext.engine_is_subscribed(self._eng))

    @property
    def session_changed(self) -> bool:
        return (not self._closed) and (self._eng is not None) and bool(_ext.engine_session_changed(self._eng))

    def _in_tx_or_watch(self) -> bool:
        return self.in_transaction or self.has_watch

    def metrics(self) -> Dict[str, int]:
        if self._closed or self._eng is None:
            raise RdmaError("Connection is closed")
        return dict(_ext.engine_get_metrics(self._eng))

    def poll_push(self, timeout_ms: int = 100, *, decode_responses: Optional[bool] = None) -> Any:
        """Wait up to `timeout_ms` for an unsolicited RESP3 Push frame (e.g. CLIENT TRACKING invalidation)."""
        if self._closed or self._eng is None:
            raise RdmaError("Connection is closed")
        dec = self.options.decode_responses if decode_responses is None else bool(decode_responses)
        return _ext.engine_poll_push(self._eng, int(timeout_ms), dec)

    def send_ping(self) -> None:
        """Send raw RESP PING without reading reply (for push-safe tracking heartbeats)."""
        if self._closed or self._eng is None:
            raise RdmaError("Connection is closed")
        _ext.engine_send_ping(self._eng)

    def reconnect(self) -> None:
        if self._closed:
            raise RdmaError("Connection is closed")
        if self._eng is None:
            self._eng = self._open_engine()
            return
        _ext.engine_reconnect(self._eng)

    def _ensure_connected(self, cmd_name: Optional[str] = None) -> Any:
        if self._closed:
            raise RdmaError("Connection is closed")
        if self._interrupted:
            self._interrupted = False
            raise RdmaError("Connection interrupted")
        if self._eng is None or not _ext.engine_is_connected(self._eng):
            if self._eng is not None and self._in_tx_or_watch():
                if cmd_name in ("EXEC", "DISCARD"):
                    _ext.engine_clear_tx_state(self._eng)
                    raise RdmaError("Connection dropped during MULTI/WATCH transaction; transaction aborted")
                raise RdmaError(
                    "Connection dropped during MULTI/WATCH transaction; send EXEC, DISCARD, or call reconnect()"
                )
            if self.auto_reconnect:
                self.reconnect()
            else:
                raise RdmaError("RDMA connection is disconnected")
        return self._eng

    def _can_retry_mid_flight(self, idempotent: bool) -> bool:
        if self._closed or self._interrupted or (not self.auto_reconnect) or self._in_tx_or_watch():
            return False
        pol = self.options.retry_policy
        if pol == RETRY_NONE:
            return False
        if pol == RETRY_ALWAYS:
            return True
        return idempotent

    def _call_with_reconnect(
        self,
        fn: Callable[[Any], Any],
        *,
        idempotent: bool = False,
        cmd_name: Optional[str] = None,
    ) -> Any:
        eng = self._ensure_connected(cmd_name)
        was_in_tx = self._in_tx_or_watch()
        is_tx_end = cmd_name in ("EXEC", "DISCARD")
        try:
            return fn(eng)
        except ValkeyCommandError:
            raise
        except RdmaError:
            if (
                (not was_in_tx)
                and (not is_tx_end)
                and self._can_retry_mid_flight(idempotent)
                and (self._eng is None or not _ext.engine_is_connected(self._eng))
            ):
                self.reconnect()
                return fn(self._eng)
            raise
        finally:
            self._interrupted = False

    # ------------------------------------------------------------------
    # Fast Single-Call Commands (zero tuple alloc, GIL released in C)
    # ------------------------------------------------------------------

    def ping(self) -> str:
        if self._closed:
            raise RdmaError("Connection is closed")
        eng = self._ensure_connected()
        try:
            return _ext.cmd_ping(eng)
        except ValkeyCommandError:
            raise
        except RdmaError:
            if self._can_retry_mid_flight(True) and (self._eng is None or not _ext.engine_is_connected(self._eng)):
                self.reconnect()
                return _ext.cmd_ping(self._eng)
            raise
        finally:
            self._interrupted = False

    def echo(self, message: BytesOrStr) -> Any:
        return self.execute("ECHO", message)

    def get(self, key: BytesOrStr, *, decode: Optional[bool] = None) -> Any:
        if self._closed:
            raise RdmaError("Connection is closed")
        dec = self.decode_responses if decode is None else decode
        eng = self._ensure_connected()
        try:
            return _ext.cmd_get(eng, key, dec)
        except ValkeyCommandError:
            raise
        except RdmaError:
            if self._can_retry_mid_flight(True) and (self._eng is None or not _ext.engine_is_connected(self._eng)):
                self.reconnect()
                return _ext.cmd_get(self._eng, key, dec)
            raise
        finally:
            self._interrupted = False

    def get_bytes(self, key: BytesOrStr) -> Optional[bytes]:
        return self.get(key, decode=False)

    def set(
        self,
        key: BytesOrStr,
        value: BytesOrStr,
        *,
        ex: Optional[Union[int, float]] = None,
        px: Optional[Union[int, float]] = None,
        nx: bool = False,
        xx: bool = False,
    ) -> bool:
        if self._closed:
            raise RdmaError("Connection is closed")
        px_ms = _resolve_expiry_px_ms(ex, px)
        flags = _ext.SET_FLAG_NX if nx else (_ext.SET_FLAG_XX if xx else _ext.SET_FLAG_NONE)
        eng = self._ensure_connected()
        try:
            return bool(_ext.cmd_set(eng, key, value, px_ms, flags))
        except ValkeyCommandError:
            raise
        except RdmaError:
            if self._can_retry_mid_flight(False) and (self._eng is None or not _ext.engine_is_connected(self._eng)):
                self.reconnect()
                return bool(_ext.cmd_set(self._eng, key, value, px_ms, flags))
            raise
        finally:
            self._interrupted = False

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
        return self._call_with_reconnect(lambda e: _ext.cmd_hget(e, key, field, dec), idempotent=True)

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

    def xread(self, stream: BytesOrStr, last_id: BytesOrStr = "0-0", count: int = 10) -> Any:
        return self.execute("XREAD", "COUNT", str(int(count)), "STREAMS", stream, last_id)

    def eval(self, script: str, keys: Sequence[BytesOrStr] = (), args: Sequence[BytesOrStr] = ()) -> Any:
        return self.execute("EVAL", script, str(len(keys)), *keys, *args)

    def evalsha(self, sha1: str, keys: Sequence[BytesOrStr] = (), args: Sequence[BytesOrStr] = ()) -> Any:
        return self.execute("EVALSHA", sha1, str(len(keys)), *keys, *args)

    def script_load(self, script: str) -> str:
        return _to_str(self.execute("SCRIPT", "LOAD", script))

    def function_load(self, code: str, *, replace: bool = False) -> str:
        if replace:
            return _to_str(self.execute("FUNCTION", "LOAD", "REPLACE", code))
        return _to_str(self.execute("FUNCTION", "LOAD", code))

    def function_delete(self, library_name: str) -> str:
        return _to_str(self.execute("FUNCTION", "DELETE", library_name))

    def function_list(self) -> Any:
        return self.execute("FUNCTION", "LIST")

    def fcall(self, function: str, keys: Sequence[BytesOrStr] = (), args: Sequence[BytesOrStr] = ()) -> Any:
        return self.execute("FCALL", function, str(len(keys)), *keys, *args)

    def fcall_ro(self, function: str, keys: Sequence[BytesOrStr] = (), args: Sequence[BytesOrStr] = ()) -> Any:
        return self.execute("FCALL_RO", function, str(len(keys)), *keys, *args)

    def getdel(self, key: BytesOrStr) -> Any:
        return self.execute("GETDEL", key)

    def getex(
        self,
        key: BytesOrStr,
        *,
        ex: Optional[Union[int, float]] = None,
        px: Optional[Union[int, float]] = None,
        persist: bool = False,
    ) -> Any:
        cmd: List[Any] = ["GETEX", key]
        if persist:
            if ex is not None or px is not None:
                raise ValueError("Cannot combine persist=True with ex or px")
            cmd.append("PERSIST")
        elif ex is not None or px is not None:
            px_ms = _resolve_expiry_px_ms(ex, px)
            cmd.extend(["PX", str(px_ms)])
        return self.execute(*cmd)

    def setget(self, key: BytesOrStr, value: BytesOrStr) -> Any:
        return self.execute("SET", key, value, "GET")

    def copy(self, source: BytesOrStr, destination: BytesOrStr, *, replace: bool = False) -> bool:
        if replace:
            return int(self.execute("COPY", source, destination, "REPLACE")) == 1
        return int(self.execute("COPY", source, destination)) == 1

    def unlink(self, *keys: BytesOrStr) -> int:
        if not keys:
            return 0
        return int(self.execute("UNLINK", *keys))

    def persist(self, key: BytesOrStr) -> bool:
        return int(self.execute("PERSIST", key)) == 1

    def pexpire(self, key: BytesOrStr, millis: int) -> bool:
        return int(self.execute("PEXPIRE", key, str(int(millis)))) == 1

    def pttl(self, key: BytesOrStr) -> int:
        return int(self.execute("PTTL", key))

    def hscan(
        self,
        key: BytesOrStr,
        cursor: Union[int, str] = "0",
        match: Optional[str] = None,
        count: Optional[int] = None,
    ) -> Tuple[str, Dict[Any, Any]]:
        cmd: List[Any] = ["HSCAN", key, str(cursor)]
        if match is not None:
            cmd.extend(["MATCH", match])
        if count is not None:
            cmd.extend(["COUNT", str(int(count))])
        raw = self.execute(*cmd)
        flat = list(raw[1])
        out = {flat[i]: flat[i + 1] for i in range(0, len(flat) - 1, 2)}
        return _to_str(raw[0]), out

    def sscan(
        self,
        key: BytesOrStr,
        cursor: Union[int, str] = "0",
        match: Optional[str] = None,
        count: Optional[int] = None,
    ) -> ScanResult:
        cmd: List[Any] = ["SSCAN", key, str(cursor)]
        if match is not None:
            cmd.extend(["MATCH", match])
        if count is not None:
            cmd.extend(["COUNT", str(int(count))])
        raw = self.execute(*cmd)
        return ScanResult(cursor=_to_str(raw[0]), keys=list(raw[1]))

    def zscan(
        self,
        key: BytesOrStr,
        cursor: Union[int, str] = "0",
        match: Optional[str] = None,
        count: Optional[int] = None,
    ) -> Tuple[str, List[Tuple[Any, float]]]:
        cmd: List[Any] = ["ZSCAN", key, str(cursor)]
        if match is not None:
            cmd.extend(["MATCH", match])
        if count is not None:
            cmd.extend(["COUNT", str(int(count))])
        raw = self.execute(*cmd)
        flat = list(raw[1])
        entries = [(flat[i], float(flat[i + 1])) for i in range(0, len(flat) - 1, 2)]
        return _to_str(raw[0]), entries

    def hexpire(self, key: BytesOrStr, seconds: int, *fields: BytesOrStr) -> List[int]:
        if not fields:
            raise ValueError("fields must not be empty")
        raw = self.execute("HEXPIRE", key, str(int(seconds)), "FIELDS", str(len(fields)), *fields)
        return [int(x) for x in raw]

    def httl(self, key: BytesOrStr, *fields: BytesOrStr) -> List[int]:
        if not fields:
            raise ValueError("fields must not be empty")
        raw = self.execute("HTTL", key, "FIELDS", str(len(fields)), *fields)
        return [int(x) for x in raw]

    def zrem(self, key: BytesOrStr, *members: BytesOrStr) -> int:
        if not members:
            return 0
        return int(self.execute("ZREM", key, *members))

    def geoadd(self, key: BytesOrStr, longitude: float, latitude: float, member: BytesOrStr) -> int:
        return int(self.execute("GEOADD", key, str(float(longitude)), str(float(latitude)), member))

    def geopos(self, key: BytesOrStr, *members: BytesOrStr) -> List[Optional[Tuple[float, float]]]:
        if not members:
            return []
        raw = self.execute("GEOPOS", key, *members)
        out: List[Optional[Tuple[float, float]]] = []
        for elem in raw:
            if elem is None or len(elem) < 2:
                out.append(None)
            else:
                out.append((float(elem[0]), float(elem[1])))
        return out

    def geodist(self, key: BytesOrStr, member1: BytesOrStr, member2: BytesOrStr, unit: str = "m") -> Optional[float]:
        res = self.execute("GEODIST", key, member1, member2, unit)
        return None if res is None else float(res)

    def geosearch(
        self,
        key: BytesOrStr,
        longitude: float,
        latitude: float,
        radius: float,
        unit: str = "m",
    ) -> List[Any]:
        return list(
            self.execute(
                "GEOSEARCH",
                key,
                "FROMLONLAT",
                str(float(longitude)),
                str(float(latitude)),
                "BYRADIUS",
                str(float(radius)),
                unit,
            )
        )

    def pfadd(self, key: BytesOrStr, *elements: BytesOrStr) -> bool:
        return int(self.execute("PFADD", key, *elements)) == 1

    def pfcount(self, *keys: BytesOrStr) -> int:
        if not keys:
            return 0
        return int(self.execute("PFCOUNT", *keys))

    def pfmerge(self, dest_key: BytesOrStr, *source_keys: BytesOrStr) -> str:
        return _to_str(self.execute("PFMERGE", dest_key, *source_keys))

    def setbit(self, key: BytesOrStr, offset: int, value: int) -> int:
        if offset < 0 or value not in (0, 1):
            raise ValueError("offset must be >= 0 and value must be 0 or 1")
        return int(self.execute("SETBIT", key, str(int(offset)), str(int(value))))

    def getbit(self, key: BytesOrStr, offset: int) -> int:
        if offset < 0:
            raise ValueError("offset must be >= 0")
        return int(self.execute("GETBIT", key, str(int(offset))))

    def bitcount(self, key: BytesOrStr, start: Optional[int] = None, end: Optional[int] = None) -> int:
        if (start is None) != (end is None):
            raise ValueError("bitcount requires both start and end when specifying a range")
        if start is not None and end is not None:
            return int(self.execute("BITCOUNT", key, str(int(start)), str(int(end))))
        return int(self.execute("BITCOUNT", key))

    def bitop(self, operation: str, dest_key: BytesOrStr, *src_keys: BytesOrStr) -> int:
        if not src_keys:
            raise ValueError("src_keys must not be empty")
        return int(self.execute("BITOP", operation, dest_key, *src_keys))

    def bitpos(self, key: BytesOrStr, bit: int) -> int:
        if bit not in (0, 1):
            raise ValueError("bit must be 0 or 1")
        return int(self.execute("BITPOS", key, str(int(bit))))

    def xgroup_create(self, key: BytesOrStr, group: BytesOrStr, start_id: BytesOrStr = "$", *, mkstream: bool = False) -> str:
        if mkstream:
            return _to_str(self.execute("XGROUP", "CREATE", key, group, start_id, "MKSTREAM"))
        return _to_str(self.execute("XGROUP", "CREATE", key, group, start_id))

    def xreadgroup(
        self,
        group: BytesOrStr,
        consumer: BytesOrStr,
        key: BytesOrStr,
        entry_id: BytesOrStr = ">",
        count: Optional[int] = None,
    ) -> Any:
        if count is not None:
            return self.execute("XREADGROUP", "GROUP", group, consumer, "COUNT", str(int(count)), "STREAMS", key, entry_id)
        return self.execute("XREADGROUP", "GROUP", group, consumer, "STREAMS", key, entry_id)

    def xack(self, key: BytesOrStr, group: BytesOrStr, *ids: BytesOrStr) -> int:
        if not ids:
            return 0
        return int(self.execute("XACK", key, group, *ids))

    def xpending(self, key: BytesOrStr, group: BytesOrStr) -> Any:
        return self.execute("XPENDING", key, group)

    def xautoclaim(
        self,
        key: BytesOrStr,
        group: BytesOrStr,
        consumer: BytesOrStr,
        min_idle_ms: int,
        start_id: BytesOrStr = "0-0",
        count: Optional[int] = None,
    ) -> Any:
        if count is not None:
            return self.execute("XAUTOCLAIM", key, group, consumer, str(int(min_idle_ms)), start_id, "COUNT", str(int(count)))
        return self.execute("XAUTOCLAIM", key, group, consumer, str(int(min_idle_ms)), start_id)

    def acl_whoami(self) -> str:
        return _to_str(self.execute("ACL", "WHOAMI"))

    def acl_list(self) -> List[str]:
        return [_to_str(x) for x in self.execute("ACL", "LIST")]

    def scan(self, cursor: Union[int, str] = "0", match: Optional[str] = None, count: Optional[int] = None) -> ScanResult:
        cmd: List[Any] = ["SCAN", str(cursor)]
        if match is not None:
            cmd.extend(["MATCH", match])
        if count is not None:
            cmd.extend(["COUNT", str(count)])
        raw = self.execute(*cmd)
        return ScanResult(cursor=_to_str(raw[0]), keys=list(raw[1]))

    def multi(self) -> str:
        return self.execute("MULTI")

    def exec(self) -> Optional[List[Any]]:
        res = self.execute("EXEC")
        return None if res is None else list(res)

    def discard(self) -> str:
        return self.execute("DISCARD")

    def execute(self, *args: Any, decode: Optional[bool] = None) -> Any:
        dec = self.decode_responses if decode is None else decode
        cmd_name: Optional[str] = None
        if args:
            a0 = args[0]
            if isinstance(a0, str):
                cmd_name = a0.upper()
            elif isinstance(a0, (bytes, bytearray)):
                cmd_name = bytes(a0).decode("latin-1").upper()
            elif isinstance(a0, memoryview):
                cmd_name = bytes(a0).decode("latin-1").upper()
        idempotent = (cmd_name is not None) and (cmd_name in _SAFE_IDEMPOTENT_CMDS)
        return self._call_with_reconnect(
            lambda e: _ext.cmd_exec(e, args, dec),
            idempotent=idempotent,
            cmd_name=cmd_name,
        )

    # ------------------------------------------------------------------
    # C-Side Zero-Copy Pipelined Batching
    # ------------------------------------------------------------------

    def batch(self) -> "ValkeyRdmaBatch":
        if self._closed:
            raise RdmaError("Connection is closed")
        self._batch_gen += 1
        if self._eng is not None:
            _ext.batch_reset(self._eng)
        self._ensure_connected()
        return ValkeyRdmaBatch(self, self._batch_gen)

    def _reset_batch_quietly(self) -> None:
        self._batch_gen += 1
        eng = self._eng
        if eng is not None and not self._closed:
            try:
                _ext.batch_reset(eng)
            except Exception:
                pass

    def _clear_interrupt(self) -> None:
        self._interrupted = False

    def interrupt(self) -> None:
        """Thread-safely interrupt any blocking command currently executing on this connection."""
        self._interrupted = True
        eng = self._eng
        if eng is not None:
            _ext.engine_interrupt(eng)

    def ping_burst(self, count: int) -> int:
        if self._closed:
            raise RdmaError("Connection is closed")
        eng = self._ensure_connected()
        try:
            return int(_ext.batch_ping_exec(eng, int(count)))
        except RdmaError:
            if self._can_retry_mid_flight(True) and (self._eng is None or not _ext.engine_is_connected(self._eng)):
                self.reconnect()
                return int(_ext.batch_ping_exec(self._eng, int(count)))
            raise
        finally:
            self._interrupted = False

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

    __slots__ = ("_conn", "_gen", "_count")

    def __init__(self, conn: ValkeyRdmaConnection, gen: int) -> None:
        self._conn = conn
        self._gen = gen
        self._count = 0

    def _check_active(self) -> Any:
        if self._conn._closed or self._conn._eng is None:
            raise RdmaError("Connection is closed")
        if self._gen != self._conn._batch_gen:
            raise RdmaError("ValkeyRdmaBatch is no longer active (superseded or already executed)")
        return self._conn._eng

    def ping(self) -> "ValkeyRdmaBatch":
        eng = self._check_active()
        try:
            _ext.batch_add_ping(eng)
        except Exception:
            self._count = 0
            self._conn._reset_batch_quietly()
            raise
        self._count += 1
        return self

    def get(self, key: BytesOrStr) -> "ValkeyRdmaBatch":
        eng = self._check_active()
        try:
            _ext.batch_add_get(eng, key)
        except Exception:
            self._count = 0
            self._conn._reset_batch_quietly()
            raise
        self._count += 1
        return self

    def set(self, key: BytesOrStr, value: BytesOrStr) -> "ValkeyRdmaBatch":
        eng = self._check_active()
        try:
            _ext.batch_add_set(eng, key, value)
        except Exception:
            self._count = 0
            self._conn._reset_batch_quietly()
            raise
        self._count += 1
        return self

    def command(self, *args: Any) -> "ValkeyRdmaBatch":
        eng = self._check_active()
        try:
            _ext.batch_add(eng, args)
        except Exception:
            self._count = 0
            self._conn._reset_batch_quietly()
            raise
        self._count += 1
        return self

    def execute(self, *, decode: Optional[bool] = None) -> List[Any]:
        eng = self._check_active()
        dec = self._conn.decode_responses if decode is None else decode
        cnt = self._count
        self._count = 0
        self._conn._batch_gen += 1
        try:
            return list(_ext.batch_exec(eng, cnt, dec))
        except Exception:
            self._conn._reset_batch_quietly()
            raise
        finally:
            self._conn._interrupted = False

    def __enter__(self) -> "ValkeyRdmaBatch":
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        if self._count > 0 and self._gen == self._conn._batch_gen:
            self._count = 0
            self._conn._reset_batch_quietly()


class ValkeyRdmaPool:
    """Bounded thread-safe RDMA/TCP connection pool with borrow timeout & idle eviction."""

    def __init__(
        self,
        client: ValkeyRdmaClient,
        max_size: int = 8,
        borrow_timeout_s: float = 5.0,
        idle_timeout_s: float = 60.0,
    ) -> None:
        if max_size <= 0:
            raise ValueError("max_size must be > 0")
        self._client = client
        self._max_size = max_size
        self._borrow_timeout_s = borrow_timeout_s
        self._idle_timeout_s = idle_timeout_s
        self._cond = Condition()
        self._idle: deque[Tuple[ValkeyRdmaConnection, float]] = deque()
        self._leased: set[int] = set()
        self._created = 0
        self._borrowed_total = 0
        self._evicted_total = 0
        self._timeouts_total = 0
        self._closed = False

    def acquire(self) -> ValkeyRdmaConnection:
        deadline = time.monotonic() + self._borrow_timeout_s
        while True:
            conn_to_close: Optional[ValkeyRdmaConnection] = None
            reused_conn: Optional[ValkeyRdmaConnection] = None
            create_new = False

            with self._cond:
                while True:
                    if self._closed:
                        raise RdmaError("Pool is closed")
                    if self._idle:
                        cand, last_used = self._idle.pop()
                        expired = self._idle_timeout_s > 0 and (time.monotonic() - last_used) > self._idle_timeout_s
                        if expired or cand.session_changed or ((not cand.is_open) and (not cand.auto_reconnect)):
                            self._created = max(0, self._created - 1)
                            self._evicted_total += 1
                            conn_to_close = cand
                            break
                        self._leased.add(id(cand))
                        self._borrowed_total += 1
                        reused_conn = cand
                        break
                    if self._created < self._max_size:
                        self._created += 1
                        create_new = True
                        break
                    rem = deadline - time.monotonic()
                    if rem <= 0:
                        self._timeouts_total += 1
                        raise RdmaError(f"Pool exhausted (max_size={self._max_size}): borrow timeout")
                    self._cond.wait(timeout=rem)

            if conn_to_close is not None:
                conn_to_close.close()
                continue

            if reused_conn is not None:
                if not reused_conn.is_open and reused_conn.auto_reconnect:
                    try:
                        reused_conn.reconnect()
                    except Exception:
                        reused_conn.close()
                        with self._cond:
                            self._leased.discard(id(reused_conn))
                            self._created = max(0, self._created - 1)
                            self._evicted_total += 1
                            self._cond.notify()
                        raise
                return reused_conn

            if create_new:
                try:
                    conn = self._client.connect()
                except Exception:
                    with self._cond:
                        self._created = max(0, self._created - 1)
                        self._cond.notify()
                    raise
                with self._cond:
                    if self._closed:
                        self._created = max(0, self._created - 1)
                        self._cond.notify()
                        close_after = True
                    else:
                        self._leased.add(id(conn))
                        self._borrowed_total += 1
                        close_after = False
                if close_after:
                    conn.close()
                    raise RdmaError("Pool is closed")
                return conn

    def release(self, conn: ValkeyRdmaConnection) -> None:
        if conn is None:
            return
        with self._cond:
            if id(conn) not in self._leased:
                return
            self._leased.discard(id(conn))
            was_closed = self._closed

        if not was_closed:
            conn._reset_batch_quietly()
            # Restore configured client-side toggles so borrower overrides don't leak to the next borrower.
            conn.auto_reconnect = self._client.options.auto_reconnect
            conn.decode_responses = self._client.options.decode_responses

        # PL-1 (D3): Close any connection whose session state changed (SELECT/AUTH/HELLO/CLIENT SETNAME/WATCH/MULTI/SUBSCRIBE)
        # or that is no longer open, freeing its slot and waking a waiter immediately (PL-3).
        dirty = was_closed or (not conn.is_open) or conn.session_changed
        should_close = False
        with self._cond:
            if dirty or self._closed:
                self._created = max(0, self._created - 1)
                self._evicted_total += 1
                self._cond.notify()
                should_close = True
            else:
                self._idle.append((conn, time.monotonic()))
                self._cond.notify()
        if should_close:
            conn.close()

    def metrics(self) -> Dict[str, int]:
        with self._cond:
            idle_n = len(self._idle)
            return {
                "active": max(0, self._created - idle_n),
                "idle": idle_n,
                "max_size": self._max_size,
                "borrowed_total": self._borrowed_total,
                "evicted_total": self._evicted_total,
                "timeouts_total": self._timeouts_total,
            }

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
        with self._cond:
            self._closed = True
            to_close = [c for c, _ in self._idle]
            self._idle.clear()
            self._cond.notify_all()
        for c in to_close:
            c.close()

    def __enter__(self) -> "ValkeyRdmaPool":
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()


class ValkeyRdmaClusterClient:
    """Thread-safe C-backed Valkey Cluster RDMA/TCP client with CRC16 routing, MOVED/ASK, and failover."""

    def __init__(self, seed_host: str, seed_port: int, options: Optional[RdmaOptions] = None) -> None:
        self._init_seeds(f"{seed_host}:{int(seed_port)}", options)

    def _init_seeds(self, seed_endpoints: str, options: Optional[RdmaOptions]) -> None:
        opts = options or RdmaOptions.defaults()
        self.options = opts
        self.decode_responses = opts.decode_responses
        self._closed = False
        tls_tuple = opts.tls._as_c_tuple() if (opts.tls is not None and opts.tls.enabled) else None
        if tls_tuple is not None or opts.credentials_provider is not None:
            self._handle = _ext.cluster_connect_tls(
                seed_endpoints,
                opts.rx_buffer_size,
                opts.connect_timeout_ms,
                opts.io_timeout_ms,
                opts.busy_poll,
                opts.spin_micros,
                opts.transport,
                opts.rdma_port_offset,
                opts.username,
                opts.password,
                tls_tuple,
                opts.credentials_provider,
            )
        else:
            self._handle = _ext.cluster_connect_ex(
                seed_endpoints,
                opts.rx_buffer_size,
                opts.connect_timeout_ms,
                opts.io_timeout_ms,
                opts.busy_poll,
                opts.spin_micros,
                opts.transport,
                opts.rdma_port_offset,
                opts.username,
                opts.password,
            )
        _ext.cluster_set_retry_policy(self._handle, int(opts.retry_policy))
        if opts.read_from != READ_FROM_MASTER:
            _ext.cluster_set_read_from(self._handle, int(opts.read_from))
        if opts.connections_per_node != 1:
            _ext.cluster_set_connections_per_node(self._handle, int(opts.connections_per_node))
        if opts.topology_refresh_ms != 0:
            _ext.cluster_set_topology_refresh_ms(self._handle, int(opts.topology_refresh_ms))

    @classmethod
    def from_seeds(cls, seed_endpoints: str, options: Optional[RdmaOptions] = None) -> "ValkeyRdmaClusterClient":
        inst = cls.__new__(cls)
        inst._init_seeds(seed_endpoints, options)
        return inst

    @property
    def read_from(self) -> int:
        return int(_ext.cluster_get_read_from(self._handle))

    def set_read_from(self, read_from: int) -> None:
        _ext.cluster_set_read_from(self._handle, int(read_from))

    @property
    def connections_per_node(self) -> int:
        return int(_ext.cluster_get_connections_per_node(self._handle))

    def set_connections_per_node(self, count: int) -> None:
        _ext.cluster_set_connections_per_node(self._handle, int(count))

    def set_topology_refresh_ms(self, interval_ms: int) -> None:
        _ext.cluster_set_topology_refresh_ms(self._handle, int(interval_ms))

    def batch(self) -> "ValkeyRdmaClusterBatch":
        return ValkeyRdmaClusterBatch(self)

    def mget(self, keys: Sequence[BytesOrStr], *, decode: Optional[bool] = None) -> List[Any]:
        if not keys:
            return []
        b = self.batch()
        for k in keys:
            b.get(k)
        reps = b.execute(decode=decode)
        for r in reps:
            if isinstance(r, RdmaError):
                raise r
        return reps

    def mset(self, mapping: Dict[BytesOrStr, BytesOrStr]) -> None:
        if not mapping:
            return
        b = self.batch()
        for k, v in mapping.items():
            b.set(k, v)
        reps = b.execute()
        for r in reps:
            if isinstance(r, RdmaError):
                raise r

    def delete_multi(self, keys: Sequence[BytesOrStr]) -> int:
        if not keys:
            return 0
        b = self.batch()
        for k in keys:
            b.delete(k)
        reps = b.execute()
        total = 0
        for r in reps:
            if isinstance(r, RdmaError):
                raise r
            if isinstance(r, int):
                total += r
        return total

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
        ex: Optional[Union[int, float]] = None,
        px: Optional[Union[int, float]] = None,
        nx: bool = False,
        xx: bool = False,
    ) -> bool:
        px_ms = _resolve_expiry_px_ms(ex, px)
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


class ValkeyRdmaClusterBatch:
    """Shard-aware pipelined batch builder for ValkeyRdmaClusterClient."""

    def __init__(self, cluster: ValkeyRdmaClusterClient) -> None:
        self._cluster = cluster
        self._items: List[Tuple[Optional[BytesOrStr], Tuple[Any, ...]]] = []

    def get(self, key: BytesOrStr) -> "ValkeyRdmaClusterBatch":
        self._items.append((key, ("GET", key)))
        return self

    def set(self, key: BytesOrStr, value: BytesOrStr) -> "ValkeyRdmaClusterBatch":
        self._items.append((key, ("SET", key, value)))
        return self

    def delete(self, key: BytesOrStr) -> "ValkeyRdmaClusterBatch":
        self._items.append((key, ("DEL", key)))
        return self

    def incrby(self, key: BytesOrStr, delta: int) -> "ValkeyRdmaClusterBatch":
        self._items.append((key, ("INCRBY", key, str(int(delta)))))
        return self

    def command(self, routing_key: Optional[BytesOrStr], *args: Any) -> "ValkeyRdmaClusterBatch":
        if not args:
            raise ValueError("args must not be empty")
        self._items.append((routing_key, args))
        return self

    def reset(self) -> "ValkeyRdmaClusterBatch":
        self._items.clear()
        return self

    def __len__(self) -> int:
        return len(self._items)

    def execute(self, *, decode: Optional[bool] = None) -> List[Any]:
        if not self._items:
            return []
        dec = self._cluster.decode_responses if decode is None else decode
        items = list(self._items)
        self._items.clear()
        return _ext.cluster_batch_exec(self._cluster._handle, items, dec)


class ValkeyRdmaPubSub:
    """C-backed Pub/Sub & Sharded Pub/Sub subscriber/publisher over Valkey RDMA/TCP."""

    def __init__(self, host: str, port: int, options: Optional[RdmaOptions] = None) -> None:
        self._conn = ValkeyRdmaConnection(host, port, options or RdmaOptions.defaults())
        self._channels: List[BytesOrStr] = []
        self._patterns: List[BytesOrStr] = []
        self._shard_channels: List[BytesOrStr] = []

    def subscribe(self, channel: BytesOrStr) -> None:
        _ext.pubsub_subscribe(self._conn._eng, channel)
        if channel not in self._channels:
            self._channels.append(channel)

    def psubscribe(self, pattern: BytesOrStr) -> None:
        _ext.pubsub_psubscribe(self._conn._eng, pattern)
        if pattern not in self._patterns:
            self._patterns.append(pattern)

    def unsubscribe(self, channel: BytesOrStr) -> None:
        _ext.pubsub_unsubscribe(self._conn._eng, channel)
        if channel in self._channels:
            self._channels.remove(channel)

    def ssubscribe(self, shard_channel: BytesOrStr) -> None:
        _ext.pubsub_ssubscribe(self._conn._eng, shard_channel)
        if shard_channel not in self._shard_channels:
            self._shard_channels.append(shard_channel)

    def sunsubscribe(self, shard_channel: BytesOrStr) -> None:
        _ext.pubsub_sunsubscribe(self._conn._eng, shard_channel)
        if shard_channel in self._shard_channels:
            self._shard_channels.remove(shard_channel)

    def publish(self, channel: BytesOrStr, payload: BytesOrStr) -> int:
        return int(_ext.pubsub_publish(self._conn._eng, channel, payload))

    def spublish(self, shard_channel: BytesOrStr, payload: BytesOrStr) -> int:
        return int(_ext.pubsub_spublish(self._conn._eng, shard_channel, payload))

    def reconnect_and_resubscribe(self) -> None:
        self._conn.reconnect()
        for ch in list(self._channels):
            _ext.pubsub_subscribe(self._conn._eng, ch)
        for pat in list(self._patterns):
            _ext.pubsub_psubscribe(self._conn._eng, pat)
        for sch in list(self._shard_channels):
            _ext.pubsub_ssubscribe(self._conn._eng, sch)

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
    """C-backed Sentinel master discovery over RDMA/TCP."""

    @staticmethod
    def resolve_master(
        sentinel_host: str,
        sentinel_port: int,
        master_name: str,
        timeout_ms: int = 5000,
        *,
        transport: int = TRANSPORT_AUTO,
        username: Optional[str] = None,
        password: Optional[str] = None,
        tls: Optional[TlsOptions] = None,
        credentials_provider: Optional[Callable[[], Any]] = None,
    ) -> Tuple[str, int]:
        tls_tuple = tls._as_c_tuple() if (tls is not None and tls.enabled) else None
        if tls_tuple is not None or credentials_provider is not None:
            return _ext.sentinel_get_master_tls(
                sentinel_host,
                int(sentinel_port),
                master_name,
                int(timeout_ms),
                int(transport),
                username,
                password,
                tls_tuple,
                credentials_provider,
            )
        return _ext.sentinel_get_master_ex(
            sentinel_host,
            int(sentinel_port),
            master_name,
            int(timeout_ms),
            int(transport),
            username,
            password,
        )

    @staticmethod
    def connect_master(
        sentinels: Sequence[Tuple[str, int]],
        master_name: str,
        options: Optional[RdmaOptions] = None,
        *,
        sentinel_username: Optional[str] = None,
        sentinel_password: Optional[str] = None,
        sentinel_tls: Optional[TlsOptions] = None,
        sentinel_credentials_provider: Optional[Callable[[], Any]] = None,
    ) -> ValkeyRdmaConnection:
        if not sentinels:
            raise ValueError("sentinels must not be empty")
        opts = options or RdmaOptions.defaults()
        sentinel_transport = TRANSPORT_AUTO if opts.transport == TRANSPORT_RDMA else opts.transport
        effective_tls = sentinel_tls if sentinel_tls is not None else opts.tls
        last_err: Optional[Exception] = None
        for host, port in sentinels:
            try:
                m_host, m_port = ValkeyRdmaSentinel.resolve_master(
                    host,
                    port,
                    master_name,
                    opts.connect_timeout_ms,
                    transport=sentinel_transport,
                    username=sentinel_username,
                    password=sentinel_password,
                    tls=effective_tls,
                    credentials_provider=sentinel_credentials_provider,
                )
                return ValkeyRdmaConnection(m_host, m_port, opts)
            except Exception as exc:
                last_err = exc
        raise RdmaError(f"Failed to discover master '{master_name}': {last_err}")

    @staticmethod
    def resolve_replicas(
        sentinel_host: str,
        sentinel_port: int,
        master_name: str,
        timeout_ms: int = 5000,
        *,
        transport: int = TRANSPORT_AUTO,
        username: Optional[str] = None,
        password: Optional[str] = None,
        tls: Optional[TlsOptions] = None,
        credentials_provider: Optional[Callable[[], Any]] = None,
    ) -> List[Tuple[str, int]]:
        tls_tuple = tls._as_c_tuple() if (tls is not None and tls.enabled) else None
        return list(
            _ext.sentinel_get_replicas_tls(
                sentinel_host,
                int(sentinel_port),
                master_name,
                int(timeout_ms),
                int(transport),
                username,
                password,
                tls_tuple,
                credentials_provider,
            )
        )


class ValkeyRdmaSentinelWatcher:
    """Live background Valkey Sentinel watcher (+switch-master Pub/Sub + periodic polling)."""

    def __init__(
        self,
        sentinels: Sequence[Tuple[str, int]],
        master_name: str,
        options: Optional[RdmaOptions] = None,
        *,
        poll_interval_ms: int = 5000,
        sentinel_username: Optional[str] = None,
        sentinel_password: Optional[str] = None,
        sentinel_tls: Optional[TlsOptions] = None,
        sentinel_credentials_provider: Optional[Callable[[], Any]] = None,
    ) -> None:
        if not sentinels:
            raise ValueError("sentinels must not be empty")
        opts = options or RdmaOptions.defaults()
        endpoints = ",".join(f"{h}:{int(p)}" for h, p in sentinels)
        eff_tls = sentinel_tls if sentinel_tls is not None else opts.tls
        tls_tuple = eff_tls._as_c_tuple() if (eff_tls is not None and eff_tls.enabled) else None
        tr = TRANSPORT_AUTO if opts.transport == TRANSPORT_RDMA else opts.transport
        self._closed = False
        self._handle = _ext.sentinel_watcher_start(
            endpoints,
            master_name,
            int(poll_interval_ms),
            int(opts.connect_timeout_ms),
            int(opts.io_timeout_ms),
            int(tr),
            sentinel_username,
            sentinel_password,
            tls_tuple,
            sentinel_credentials_provider,
        )

    @property
    def generation(self) -> int:
        return int(_ext.sentinel_watcher_generation(self._handle))

    @property
    def current_master(self) -> Tuple[str, int]:
        return tuple(_ext.sentinel_watcher_get_master(self._handle))

    @property
    def replicas(self) -> List[Tuple[str, int]]:
        return list(_ext.sentinel_watcher_get_replicas(self._handle))

    def refresh(self) -> None:
        _ext.sentinel_watcher_refresh(self._handle)

    def close(self) -> None:
        if not self._closed:
            self._closed = True
            h = self._handle
            self._handle = None
            if h is not None:
                _ext.sentinel_watcher_stop(h)

    def __enter__(self) -> "ValkeyRdmaSentinelWatcher":
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()


class _NodePoolEntry:
    __slots__ = ("endpoint", "pool", "ewma_ns")

    def __init__(self, endpoint: Tuple[str, int], pool: ValkeyRdmaPool) -> None:
        self.endpoint = endpoint
        self.pool = pool
        self.ewma_ns = 0


def _build_read_candidates(
    master: _NodePoolEntry,
    replicas: List[_NodePoolEntry],
    read_from: int,
    rr_state: List[int],
) -> List[_NodePoolEntry]:
    rsz = len(replicas)
    if read_from == READ_FROM_MASTER:
        return [master]
    if read_from == READ_FROM_MASTER_PREFERRED:
        if not rsz:
            return [master]
        start = rr_state[0] % rsz
        rr_state[0] += 1
        return [master] + [replicas[(start + i) % rsz] for i in range(rsz)]
    if read_from == READ_FROM_REPLICA:
        if not rsz:
            raise RdmaError("No online replicas available under READ_FROM_REPLICA")
        start = rr_state[0] % rsz
        rr_state[0] += 1
        return [replicas[(start + i) % rsz] for i in range(rsz)]
    if read_from == READ_FROM_REPLICA_PREFERRED:
        if not rsz:
            return [master]
        start = rr_state[0] % rsz
        rr_state[0] += 1
        return [replicas[(start + i) % rsz] for i in range(rsz)] + [master]
    if read_from == READ_FROM_ANY:
        nodes = [master] + list(replicas)
        start = rr_state[0] % len(nodes)
        rr_state[0] += 1
        return [nodes[(start + i) % len(nodes)] for i in range(len(nodes))]
    if read_from != READ_FROM_LOWEST_LATENCY:
        raise ValueError(f"invalid read_from policy: {read_from!r}")
    nodes = [master] + list(replicas)
    tick = rr_state[0]
    rr_state[0] += 1
    if (tick & 15) == 0:
        first_idx = (tick >> 4) % len(nodes)
    else:
        first_idx = 0
        best_rtt = 1 << 62
        for i, n in enumerate(nodes):
            if n.ewma_ns == 0:
                first_idx = i
                break
            if n.ewma_ns < best_rtt:
                best_rtt = n.ewma_ns
                first_idx = i
    return [nodes[first_idx]] + [n for i, n in enumerate(nodes) if i != first_idx]


def _execute_read_candidates(
    rf: int,
    master_ref: _NodePoolEntry,
    candidates: List[_NodePoolEntry],
    fn: Callable[[ValkeyRdmaConnection], Any],
    refresh_master: Optional[Callable[[], Optional[_NodePoolEntry]]] = None,
) -> Any:
    last_err: Optional[Exception] = None
    for cand in candidates:
        target = cand
        try:
            conn = target.pool.acquire()
        except RdmaError as exc:
            if target is master_ref and refresh_master is not None:
                refreshed = refresh_master()
                if refreshed is not None and refreshed is not master_ref:
                    target = refreshed
                    try:
                        conn = target.pool.acquire()
                    except RdmaError as exc2:
                        target.ewma_ns = 10_000_000_000
                        last_err = exc2
                        continue
                else:
                    target.ewma_ns = 10_000_000_000
                    last_err = exc
                    continue
            else:
                target.ewma_ns = 10_000_000_000
                last_err = exc
                continue
        try:
            t0 = time.monotonic_ns() if rf == READ_FROM_LOWEST_LATENCY else 0
            res = fn(conn)
            if rf == READ_FROM_LOWEST_LATENCY:
                sample = max(1, time.monotonic_ns() - t0)
                target.ewma_ns = (
                    sample
                    if (target.ewma_ns == 0 or target.ewma_ns >= 10_000_000_000)
                    else ((target.ewma_ns * 7 + sample) // 8)
                )
            return res
        except ValkeyCommandError as exc:
            msg = str(exc)
            if target is not master_ref and (msg.startswith("LOADING") or msg.startswith("MASTERDOWN")):
                target.ewma_ns = 10_000_000_000
                last_err = exc
                continue
            raise
        except RdmaError as exc:
            target.ewma_ns = 10_000_000_000
            last_err = exc
        finally:
            target.pool.release(conn)
    if last_err is not None:
        raise last_err
    raise RdmaError("No nodes available for read")


class ValkeyRdmaSentinelPool:
    """Managed live-failover Sentinel pool with automatic master switchover and ReadFrom routing."""

    def __init__(
        self,
        sentinels: Sequence[Tuple[str, int]],
        master_name: str,
        options: Optional[RdmaOptions] = None,
        *,
        max_size_per_node: int = 8,
        poll_interval_ms: int = 5000,
        sentinel_username: Optional[str] = None,
        sentinel_password: Optional[str] = None,
        sentinel_tls: Optional[TlsOptions] = None,
        sentinel_credentials_provider: Optional[Callable[[], Any]] = None,
    ) -> None:
        import threading

        self.options = options or RdmaOptions.defaults()
        self.read_from = self.options.read_from
        self._max_size = int(max_size_per_node)
        self._lock = threading.RLock()
        self._rr = [0]
        self._closed = False
        self._applied_gen = -1
        self._master: Optional[_NodePoolEntry] = None
        self._replicas: List[_NodePoolEntry] = []
        self._watcher = ValkeyRdmaSentinelWatcher(
            sentinels,
            master_name,
            self.options,
            poll_interval_ms=poll_interval_ms,
            sentinel_username=sentinel_username,
            sentinel_password=sentinel_password,
            sentinel_tls=sentinel_tls,
            sentinel_credentials_provider=sentinel_credentials_provider,
        )
        try:
            self._reconcile()
        except Exception:
            self._watcher.close()
            raise

    def _make_pool(self, ep: Tuple[str, int]) -> ValkeyRdmaPool:
        raw_port = ep[1]
        mapped = raw_port + self.options.rdma_port_offset
        effective_port = mapped if 1 <= mapped <= 65535 else raw_port
        return ValkeyRdmaPool(ValkeyRdmaClient(ep[0], effective_port, self.options), max_size=self._max_size)

    def _reconcile_if_needed(self) -> None:
        if not self._closed and self._watcher.generation != self._applied_gen:
            self._reconcile()

    def _reconcile(self) -> None:
        to_close: List[ValkeyRdmaPool] = []
        with self._lock:
            if self._closed:
                return
            gen = self._watcher.generation
            m_ep = self._watcher.current_master
            r_eps = self._watcher.replicas
            existing: Dict[Tuple[str, int], _NodePoolEntry] = {}
            if self._master is not None:
                existing[self._master.endpoint] = self._master
            for r in self._replicas:
                existing[r.endpoint] = r
            next_master = existing.pop(m_ep, None) or _NodePoolEntry(m_ep, self._make_pool(m_ep))
            next_reps: List[_NodePoolEntry] = []
            for rep in r_eps:
                if rep == m_ep:
                    continue
                entry = existing.pop(rep, None) or _NodePoolEntry(rep, self._make_pool(rep))
                next_reps.append(entry)
            for obs in existing.values():
                to_close.append(obs.pool)
            self._master = next_master
            self._replicas = next_reps
            self._applied_gen = gen
        for p in to_close:
            try:
                p.close()
            except Exception:
                pass

    @property
    def current_master(self) -> Tuple[str, int]:
        self._reconcile_if_needed()
        assert self._master is not None
        return self._master.endpoint

    @property
    def replicas(self) -> List[Tuple[str, int]]:
        self._reconcile_if_needed()
        return [r.endpoint for r in self._replicas]

    def with_master(self, fn: Callable[[ValkeyRdmaConnection], Any]) -> Any:
        self._reconcile_if_needed()
        for attempt in range(2):
            with self._lock:
                if self._closed or self._master is None:
                    raise RdmaError("ValkeyRdmaSentinelPool is closed")
                master = self._master
            try:
                conn = master.pool.acquire()
            except RdmaError:
                if attempt == 0:
                    self._reconcile()
                    with self._lock:
                        if self._master is not None and self._master is not master:
                            continue
                raise
            try:
                return fn(conn)
            except ValkeyCommandError as exc:
                if attempt == 0 and str(exc).startswith("READONLY"):
                    try:
                        self._watcher.refresh()
                    except Exception:
                        pass
                    self._reconcile()
                    continue
                raise
            finally:
                master.pool.release(conn)
        raise RdmaError("Master command failed after failover refresh")

    def with_read(self, fn: Callable[[ValkeyRdmaConnection], Any]) -> Any:
        self._reconcile_if_needed()
        with self._lock:
            if self._closed or self._master is None:
                raise RdmaError("ValkeyRdmaSentinelPool is closed")
            rf = self.read_from
            master_ref = self._master
            candidates = _build_read_candidates(master_ref, self._replicas, rf, self._rr)

        def _refresh_master() -> Optional[_NodePoolEntry]:
            self._reconcile()
            with self._lock:
                return self._master

        return _execute_read_candidates(rf, master_ref, candidates, fn, _refresh_master)

    def get(self, key: BytesOrStr) -> Any:
        return self.with_read(lambda c: c.get(key))

    def set(self, key: BytesOrStr, value: BytesOrStr, **kwargs: Any) -> bool:
        return bool(self.with_master(lambda c: c.set(key, value, **kwargs)))

    def delete(self, key: BytesOrStr) -> int:
        return int(self.with_master(lambda c: c.delete(key)))

    def incr(self, key: BytesOrStr) -> int:
        return int(self.with_master(lambda c: c.incr(key)))

    def close(self) -> None:
        to_close: List[ValkeyRdmaPool] = []
        with self._lock:
            if self._closed:
                return
            self._closed = True
            if self._master is not None:
                to_close.append(self._master.pool)
                self._master = None
            for r in self._replicas:
                to_close.append(r.pool)
            self._replicas = []
        self._watcher.close()
        for p in to_close:
            try:
                p.close()
            except Exception:
                pass

    def __enter__(self) -> "ValkeyRdmaSentinelPool":
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()


class ValkeyRdmaMasterReplicaPool:
    """Standalone Master-Replica pool with explicit replicas or INFO REPLICATION discovery."""

    def __init__(
        self,
        master: Tuple[str, int],
        replicas: Sequence[Tuple[str, int]] = (),
        options: Optional[RdmaOptions] = None,
        *,
        max_size_per_node: int = 8,
    ) -> None:
        import threading

        self.options = options or RdmaOptions.defaults()
        self.read_from = self.options.read_from
        self._max_size = int(max_size_per_node)
        self._lock = threading.RLock()
        self._rr = [0]
        self._closed = False
        self._master = _NodePoolEntry(master, self._make_pool(master, apply_offset=False))
        self._replicas: List[_NodePoolEntry] = []
        if replicas:
            self._apply_replicas(list(replicas), apply_offset=False)

    @classmethod
    def discover_from_master(
        cls,
        master_host: str,
        master_port: int,
        options: Optional[RdmaOptions] = None,
        *,
        max_size_per_node: int = 8,
    ) -> "ValkeyRdmaMasterReplicaPool":
        inst = cls((master_host, int(master_port)), (), options, max_size_per_node=max_size_per_node)
        try:
            inst.refresh_replicas()
            return inst
        except Exception:
            inst.close()
            raise

    def _make_pool(self, ep: Tuple[str, int], *, apply_offset: bool = False) -> ValkeyRdmaPool:
        raw_port = ep[1]
        effective_port = raw_port
        if apply_offset and self.options.rdma_port_offset != 0:
            mapped = raw_port + self.options.rdma_port_offset
            if 1 <= mapped <= 65535:
                effective_port = mapped
        return ValkeyRdmaPool(ValkeyRdmaClient(ep[0], effective_port, self.options), max_size=self._max_size)

    def refresh_replicas(self) -> List[Tuple[str, int]]:
        with self._master.pool.connection() as conn:
            raw = conn.execute("INFO", "REPLICATION")
        text = raw.decode("utf-8", errors="replace") if isinstance(raw, (bytes, bytearray)) else str(raw or "")
        discovered: List[Tuple[str, int]] = []
        for line in text.splitlines():
            if not line.startswith("slave") or ":" not in line:
                continue
            kv: Dict[str, str] = {}
            for part in line.split(":", 1)[1].split(","):
                if "=" in part:
                    k, v = part.split("=", 1)
                    kv[k.strip()] = v.strip()
            ip = kv.get("ip", "")
            port = int(kv.get("port", "0")) if kv.get("port", "").isdigit() else 0
            state = kv.get("state", "online")
            if ip and 0 < port <= 65535 and state.lower() == "online":
                discovered.append((ip, port))
        self._apply_replicas(discovered, apply_offset=True)
        return discovered

    def _apply_replicas(self, new_reps: List[Tuple[str, int]], *, apply_offset: bool = False) -> None:
        to_close: List[ValkeyRdmaPool] = []
        with self._lock:
            if self._closed:
                return
            existing = {r.endpoint: r for r in self._replicas}
            next_reps: List[_NodePoolEntry] = []
            for ep in new_reps:
                if ep == self._master.endpoint:
                    continue
                entry = existing.pop(ep, None) or _NodePoolEntry(ep, self._make_pool(ep, apply_offset=apply_offset))
                next_reps.append(entry)
            for obs in existing.values():
                to_close.append(obs.pool)
            self._replicas = next_reps
        for p in to_close:
            try:
                p.close()
            except Exception:
                pass

    @property
    def replicas(self) -> List[Tuple[str, int]]:
        return [r.endpoint for r in self._replicas]

    def with_master(self, fn: Callable[[ValkeyRdmaConnection], Any]) -> Any:
        with self._master.pool.connection() as conn:
            return fn(conn)

    def with_read(self, fn: Callable[[ValkeyRdmaConnection], Any]) -> Any:
        with self._lock:
            if self._closed:
                raise RdmaError("ValkeyRdmaMasterReplicaPool is closed")
            rf = self.read_from
            master_ref = self._master
            candidates = _build_read_candidates(master_ref, self._replicas, rf, self._rr)
        return _execute_read_candidates(rf, master_ref, candidates, fn)

    def get(self, key: BytesOrStr) -> Any:
        return self.with_read(lambda c: c.get(key))

    def set(self, key: BytesOrStr, value: BytesOrStr, **kwargs: Any) -> bool:
        return bool(self.with_master(lambda c: c.set(key, value, **kwargs)))

    def close(self) -> None:
        to_close: List[ValkeyRdmaPool] = []
        with self._lock:
            if self._closed:
                return
            self._closed = True
            to_close.append(self._master.pool)
            for r in self._replicas:
                to_close.append(r.pool)
            self._replicas = []
        for p in to_close:
            try:
                p.close()
            except Exception:
                pass

    def __enter__(self) -> "ValkeyRdmaMasterReplicaPool":
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()
