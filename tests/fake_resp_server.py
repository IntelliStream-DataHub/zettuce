#!/usr/bin/env python3
"""
Scripted fake RESP2/RESP3 server (TH-1) shared across C, Java, Rust, and Python test suites.

Supports:
  - Real per-DB key/value, hash, list, expiry, transaction (MULTI/EXEC/DISCARD/WATCH),
    Pub/Sub (SUBSCRIBE/PSUBSCRIBE/PUBLISH), Cluster (CLUSTER SLOTS/MOVED/ASK/ASKING/TRYAGAIN),
    Sentinel (SENTINEL GET-MASTER-ADDR-BY-NAME), AUTH, HELLO 2/3, CLIENT SETNAME, and RESET.
  - Full command logging (argv, db, conn_id) queryable from Python or via `FAKE LOG` / `FAKE COUNT`.
  - Non-blocking selector-based I/O with separate per-connection read/write buffers (like Valkey),
    so large pipelines never deadlock.
  - Scriptable fault injection (via Python API or inline `FAKE ...` RESP commands):
      * apply a command to state then drop the connection before replying
      * drop the connection before applying
      * stall reads on a connection for N ms (stopping recv so client TX buffers fill and time out)
      * delay replies by N ms (non-blocking timer, replies late)
      * send arbitrary raw bytes (including partial frames or hostile oversized headers)
      * send a Pub/Sub message before a SUBSCRIBE/PSUBSCRIBE ack
      * force -EXECABORT on EXEC
      * simulate Cluster redirects (MOVED/ASK/TRYAGAIN/LOADING) and empty/null hosts
"""

from __future__ import annotations

import argparse
import binascii
import os
import selectors
import signal
import socket
import ssl
import sys
import threading
import time
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Tuple


def encode_bulk(data: Optional[bytes]) -> bytes:
    if data is None:
        return b"$-1\r\n"
    return f"${len(data)}\r\n".encode("ascii") + data + b"\r\n"


def encode_simple(text: str) -> bytes:
    return f"+{text}\r\n".encode("utf-8")


def encode_error(text: str) -> bytes:
    return f"-{text}\r\n".encode("utf-8")


def encode_int(val: int) -> bytes:
    return f":{val}\r\n".encode("ascii")


def encode_array(items: List[bytes]) -> bytes:
    out = bytearray(f"*{len(items)}\r\n".encode("ascii"))
    for it in items:
        out.extend(it)
    return bytes(out)


def encode_push(items: List[bytes]) -> bytes:
    out = bytearray(f">{len(items)}\r\n".encode("ascii"))
    for it in items:
        out.extend(it)
    return bytes(out)


@dataclass
class FaultRule:
    kind: str  # apply_and_drop, drop_next, delay_reply, raw_reply, partial_reply, pubsub_msg_before_ack, execabort, redirect, cluster_slots_error
    cmd: str = "*"  # uppercase command name or "*"
    remaining: int = 1
    delay_ms: int = 0
    raw_bytes: bytes = b""
    part2_bytes: bytes = b""
    close_after: bool = False
    channel: bytes = b""
    payload: bytes = b""
    extra: Dict[str, Any] = field(default_factory=dict)


class _ConnState:
    def __init__(self, conn_id: int, sock: socket.socket):
        self.conn_id = conn_id
        self.sock = sock
        self.in_buf = bytearray()
        self.in_pos = 0
        self.out_buf = bytearray()
        self.out_pos = 0
        self.db = 0
        self.resp_version = 2
        self.authenticated = False
        self.client_name = b""
        self.in_multi = False
        self.multi_queue: List[List[bytes]] = []
        self.watched_keys: Dict[Tuple[int, bytes], int] = {}
        self.subscribed_channels: set[bytes] = set()
        self.subscribed_patterns: set[bytes] = set()
        self.asking = False
        self.readonly = False
        self.tracking_enabled = False
        self.tracking_bcast = False
        self.tracking_noloop = False
        self.tracking_prefixes: List[bytes] = []
        self.tracking_redirect_id: Optional[int] = None
        self.tracked_keys: set[Tuple[int, bytes]] = set()
        self.stall_read_until = 0.0
        self.stall_after_flush_ms = 0
        self.delayed_replies: List[Tuple[float, bytes, bool]] = []
        self.close_after_flush = False
        self.closed = False
        self.tls_handshaking = False
        self.tls_want_read = False
        self.tls_want_write = False

    def queue_out(self, data: bytes) -> None:
        if not data:
            return
        if self.delayed_replies:
            # Preserve strict FIFO wire ordering behind any delayed or partial reply.
            tail_ready_at = self.delayed_replies[-1][0]
            self.delayed_replies.append((tail_ready_at, data, False))
        else:
            self.out_buf.extend(data)

    def queue_delayed(self, ready_at: float, data: bytes, close_after: bool = False) -> None:
        if self.delayed_replies and ready_at < self.delayed_replies[-1][0]:
            ready_at = self.delayed_replies[-1][0]
        self.delayed_replies.append((ready_at, data, close_after))

    def request_close_after_flush(self) -> None:
        if self.delayed_replies:
            tail_ready_at = self.delayed_replies[-1][0]
            self.delayed_replies.append((tail_ready_at, b"", True))
        else:
            self.close_after_flush = True

    def has_pending_out(self) -> bool:
        return self.out_pos < len(self.out_buf)

    def compact_in(self) -> None:
        if self.in_pos > 0:
            if self.in_pos >= len(self.in_buf):
                self.in_buf.clear()
                self.in_pos = 0
            elif self.in_pos >= 65536 or self.in_pos * 2 >= len(self.in_buf):
                del self.in_buf[: self.in_pos]
                self.in_pos = 0

    def compact_out(self) -> None:
        if self.out_pos > 0:
            if self.out_pos >= len(self.out_buf):
                self.out_buf.clear()
                self.out_pos = 0
            elif self.out_pos >= 65536 or self.out_pos * 2 >= len(self.out_buf):
                del self.out_buf[: self.out_pos]
                self.out_pos = 0


def _try_parse_command(buf: bytearray, pos: int) -> Tuple[Optional[List[bytes]], int]:
    """
    Parse one RESP array command or inline command starting at `pos`.
    Returns (argv, new_pos) if complete, or (None, pos) if incomplete.
    """
    n = len(buf)
    if pos >= n:
        return None, pos

    if buf[pos : pos + 1] == b"*":
        crlf = buf.find(b"\r\n", pos + 1)
        if crlf < 0:
            return None, pos
        try:
            argc = int(buf[pos + 1 : crlf])
        except ValueError:
            return [b"__INVALID__"], crlf + 2
        if argc < 0:
            return [], crlf + 2
        cur = crlf + 2
        argv: List[bytes] = []
        for _ in range(argc):
            if cur >= n:
                return None, pos
            if buf[cur : cur + 1] != b"$":
                return [b"__INVALID__"], n
            lcrlf = buf.find(b"\r\n", cur + 1)
            if lcrlf < 0:
                return None, pos
            try:
                blen = int(buf[cur + 1 : lcrlf])
            except ValueError:
                return [b"__INVALID__"], n
            data_start = lcrlf + 2
            if blen < 0:
                argv.append(b"")
                cur = data_start
                continue
            data_end = data_start + blen
            if data_end + 2 > n:
                return None, pos
            argv.append(bytes(buf[data_start:data_end]))
            cur = data_end + 2
        return argv, cur

    # Inline command (e.g. "PING\r\n")
    nl = buf.find(b"\n", pos)
    if nl < 0:
        return None, pos
    line = bytes(buf[pos:nl]).rstrip(b"\r")
    parts = line.split()
    return parts, nl + 1


class FakeRespServer:
    """
    Event-driven scripted RESP2/RESP3 server for testing Zettuce clients.
    Safe to start in a background thread from Python tests or run standalone via CLI.
    """

    def __init__(
        self,
        host: str = "127.0.0.1",
        port: int = 0,
        unix_path: Optional[str] = None,
        backlog: int = 128,
        tls_cert: Optional[str] = None,
        tls_key: Optional[str] = None,
        tls_ca: Optional[str] = None,
        tls_min_version: Optional[str] = None,
    ):
        self.host = host
        self.port = port
        self.unix_path = unix_path
        self.backlog = backlog
        self._ssl_ctx: Optional[ssl.SSLContext] = None
        if tls_cert and tls_key:
            ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            ctx.load_cert_chain(certfile=tls_cert, keyfile=tls_key)
            if tls_ca:
                ctx.load_verify_locations(cafile=tls_ca)
                ctx.verify_mode = ssl.CERT_REQUIRED
            if tls_min_version == "1.3":
                ctx.minimum_version = ssl.TLSVersion.TLSv1_3
            elif tls_min_version == "1.2":
                ctx.minimum_version = ssl.TLSVersion.TLSv1_2
            self._ssl_ctx = ctx

        self._sel = selectors.DefaultSelector()
        self._listen_sock: Optional[socket.socket] = None
        self._wake_r, self._wake_w = socket.socketpair()
        self._wake_r.setblocking(False)
        self._wake_w.setblocking(False)

        self._lock = threading.RLock()
        self._stop_event = threading.Event()
        self._thread: Optional[threading.Thread] = None

        self._next_conn_id = 1
        self._conns: Dict[int, _ConnState] = {}

        # Real server state
        self.dbs: Dict[int, Dict[bytes, Any]] = {}
        self.expiries: Dict[Tuple[int, bytes], float] = {}
        self.hash_expiries: Dict[Tuple[int, bytes, bytes], float] = {}
        self.geo_points: Dict[Tuple[int, bytes], Dict[bytes, Tuple[float, float]]] = {}
        self.hll_sets: Dict[Tuple[int, bytes], set[bytes]] = {}
        self.streams: Dict[Tuple[int, bytes], List[Tuple[bytes, List[Tuple[bytes, bytes]]]]] = {}
        self.stream_groups: Dict[Tuple[int, bytes, bytes], Dict[str, Any]] = {}
        self.scripts: Dict[bytes, bytes] = {}
        self.functions: Dict[bytes, bytes] = {}
        self.key_versions: Dict[Tuple[int, bytes], int] = {}
        self.command_log: List[Dict[str, Any]] = []
        self.require_auth_user: Optional[bytes] = None
        self.require_auth_pass: Optional[bytes] = None
        self.faults: List[FaultRule] = []
        self.next_conn_stall_ms: int = 0
        self.cluster_slots_table: Optional[List[Tuple[int, int, Optional[bytes], int]]] = None
        self.cluster_slot_replicas: Dict[Tuple[int, int], List[Tuple[bytes, int]]] = {}
        self.replica_of: Optional[Tuple[bytes, int]] = None
        self.sentinel_masters: Dict[bytes, Tuple[bytes, int]] = {}
        self.sentinel_replicas: Dict[bytes, List[Tuple[bytes, int, bytes]]] = {}
        self.info_replicas: List[Tuple[bytes, int]] = []
        self.last_asking_seen: int = 0

    def _wake(self) -> None:
        try:
            self._wake_w.send(b"x")
        except OSError:
            pass

    def start(self) -> Tuple[str, int]:
        if self.unix_path:
            try:
                os.unlink(self.unix_path)
            except FileNotFoundError:
                pass
            sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            sock.bind(self.unix_path)
            sock.listen(self.backlog)
            sock.setblocking(False)
            self._listen_sock = sock
            bound_host, bound_port = self.unix_path, 0
        else:
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            sock.bind((self.host, self.port))
            sock.listen(self.backlog)
            sock.setblocking(False)
            self._listen_sock = sock
            bound_host, bound_port = sock.getsockname()[:2]
            self.host, self.port = bound_host, bound_port

        self._sel.register(self._listen_sock, selectors.EVENT_READ, data=("accept", None))
        self._sel.register(self._wake_r, selectors.EVENT_READ, data=("wake", None))

        self._stop_event.clear()
        self._thread = threading.Thread(target=self._serve_loop, name="FakeRespServer", daemon=True)
        self._thread.start()
        return bound_host, bound_port

    def stop(self) -> None:
        self._stop_event.set()
        self._wake()
        if self._thread is not None:
            self._thread.join(timeout=5.0)
            self._thread = None
        with self._lock:
            for st in list(self._conns.values()):
                self._close_conn(st)
            self._conns.clear()
        if self._listen_sock is not None:
            try:
                self._sel.unregister(self._listen_sock)
            except Exception:
                pass
            try:
                self._listen_sock.close()
            except OSError:
                pass
            self._listen_sock = None
        try:
            self._sel.unregister(self._wake_r)
        except Exception:
            pass
        for s in (self._wake_r, self._wake_w):
            try:
                s.close()
            except OSError:
                pass
        try:
            self._sel.close()
        except Exception:
            pass
        if self.unix_path:
            try:
                os.unlink(self.unix_path)
            except OSError:
                pass

    def __enter__(self) -> "FakeRespServer":
        self.start()
        return self

    def __exit__(self, *exc: Any) -> None:
        self.stop()

    # ------------------------------------------------------------------
    # Python scripting API
    # ------------------------------------------------------------------

    def reset(self) -> None:
        with self._lock:
            self.dbs.clear()
            self.expiries.clear()
            self.hash_expiries.clear()
            self.geo_points.clear()
            self.hll_sets.clear()
            self.streams.clear()
            self.stream_groups.clear()
            self.scripts.clear()
            self.functions.clear()
            self.key_versions.clear()
            self.command_log.clear()
            self.faults.clear()
            self.require_auth_user = None
            self.require_auth_pass = None
            self.next_conn_stall_ms = 0
            self.cluster_slots_table = None
            self.cluster_slot_replicas.clear()
            self.replica_of = None
            self.sentinel_masters.clear()
            self.sentinel_replicas.clear()
            self.info_replicas.clear()
            self.last_asking_seen = 0
        self._wake()

    def clear_log(self) -> None:
        with self._lock:
            self.command_log.clear()

    def get_log(self) -> List[Dict[str, Any]]:
        with self._lock:
            return list(self.command_log)

    def count_command(self, cmd: str) -> int:
        target = cmd.upper().encode("ascii")
        with self._lock:
            return sum(1 for entry in self.command_log if entry["argv"] and entry["argv"][0].upper() == target)

    def add_fault(self, rule: FaultRule) -> None:
        with self._lock:
            self.faults.append(rule)
        self._wake()

    def set_require_auth(self, password: Optional[bytes], username: Optional[bytes] = None) -> None:
        with self._lock:
            self.require_auth_user = username
            self.require_auth_pass = password

    def set_cluster_slots(self, slots: List[Tuple[int, int, Optional[bytes], int]]) -> None:
        with self._lock:
            self.cluster_slots_table = list(slots)

    def set_sentinel_master(self, name: bytes, host: bytes, port: int) -> None:
        with self._lock:
            self.sentinel_masters[name] = (host, port)

    def set_sentinel_replicas(self, name: bytes, replicas: List[Tuple[bytes, int, bytes]]) -> None:
        with self._lock:
            self.sentinel_replicas[name] = list(replicas)

    def set_cluster_slot_replicas(self, start: int, end: int, replicas: List[Tuple[bytes, int]]) -> None:
        with self._lock:
            self.cluster_slot_replicas[(start, end)] = list(replicas)

    def set_replica_of(self, master: Optional[Tuple[bytes, int]]) -> None:
        with self._lock:
            self.replica_of = master

    def set_info_replicas(self, replicas: List[Tuple[bytes, int]]) -> None:
        with self._lock:
            self.info_replicas = list(replicas)

    def switch_sentinel_master(self, name: bytes, new_host: bytes, new_port: int) -> int:
        with self._lock:
            old = self.sentinel_masters.get(name, (b"127.0.0.1", 0))
            self.sentinel_masters[name] = (new_host, new_port)
            payload = (
                name
                + b" "
                + old[0]
                + b" "
                + str(old[1]).encode("ascii")
                + b" "
                + new_host
                + b" "
                + str(new_port).encode("ascii")
            )
            delivered = self._publish_locked(b"+switch-master", payload, time.monotonic())
        self._wake()
        return delivered

    def get_db_value(self, key: bytes, db: int = 0) -> Any:
        with self._lock:
            self._expire_if_needed(db, key)
            return self.dbs.get(db, {}).get(key)

    def set_db_value(self, key: bytes, val: Any, db: int = 0) -> None:
        with self._lock:
            self.dbs.setdefault(db, {})[key] = val
            self._bump_version(db, key)

    def drop_all_clients(self) -> None:
        with self._lock:
            for st in list(self._conns.values()):
                self._close_conn(st)
        self._wake()

    # ------------------------------------------------------------------
    # Internal event loop
    # ------------------------------------------------------------------

    def _update_interest(self, st: _ConnState, now: float) -> None:
        if st.closed:
            return
        events = 0
        if st.tls_handshaking:
            if st.tls_want_write:
                events |= selectors.EVENT_WRITE
            if st.tls_want_read or events == 0:
                events |= selectors.EVENT_READ
        else:
            if now >= st.stall_read_until and not st.close_after_flush:
                events |= selectors.EVENT_READ
            if st.has_pending_out() or st.tls_want_write:
                events |= selectors.EVENT_WRITE
            if st.tls_want_read:
                events |= selectors.EVENT_READ
        try:
            key = self._sel.get_key(st.sock)
            if events == 0:
                self._sel.unregister(st.sock)
            elif key.events != events:
                self._sel.modify(st.sock, events, data=("conn", st))
        except KeyError:
            if events != 0:
                self._sel.register(st.sock, events, data=("conn", st))

    def _drive_tls_handshake(self, st: _ConnState) -> bool:
        st.tls_want_read = False
        st.tls_want_write = False
        try:
            assert isinstance(st.sock, ssl.SSLSocket)
            st.sock.do_handshake()
            st.tls_handshaking = False
            return True
        except ssl.SSLWantReadError:
            st.tls_want_read = True
            return False
        except ssl.SSLWantWriteError:
            st.tls_want_write = True
            return False
        except (ssl.SSLError, OSError):
            self._close_conn(st)
            return False

    def _close_conn(self, st: _ConnState) -> None:
        if st.closed:
            return
        st.closed = True
        try:
            self._sel.unregister(st.sock)
        except Exception:
            pass
        try:
            st.sock.close()
        except OSError:
            pass
        self._conns.pop(st.conn_id, None)

    def _compute_timeout(self, now: float) -> float:
        timeout = 0.05
        for st in self._conns.values():
            if st.stall_read_until > now:
                timeout = min(timeout, max(0.001, st.stall_read_until - now))
            if st.delayed_replies:
                ready_at = st.delayed_replies[0][0]
                if ready_at <= now:
                    return 0.0
                timeout = min(timeout, max(0.001, ready_at - now))
        return timeout

    def _serve_loop(self) -> None:
        while not self._stop_event.is_set():
            now = time.monotonic()
            with self._lock:
                # Fire due timers (strictly FIFO) and resume buffered commands after stalls
                for st in list(self._conns.values()):
                    if st.closed:
                        continue
                    while st.delayed_replies and st.delayed_replies[0][0] <= now:
                        _, payload, close_after = st.delayed_replies.pop(0)
                        if payload:
                            st.out_buf.extend(payload)
                        if close_after:
                            st.close_after_flush = True
                    if (
                        not st.closed
                        and not st.close_after_flush
                        and now >= st.stall_read_until
                        and st.stall_after_flush_ms == 0
                        and st.in_pos < len(st.in_buf)
                    ):
                        self._parse_buffered_commands(st, now)
                    if st.close_after_flush and not st.has_pending_out() and not st.delayed_replies:
                        self._close_conn(st)
                        continue
                    self._update_interest(st, now)
                timeout = self._compute_timeout(now)

            try:
                ready = self._sel.select(timeout=timeout)
            except OSError:
                if self._stop_event.is_set():
                    break
                continue

            now = time.monotonic()
            for key, mask in ready:
                kind, obj = key.data
                if kind == "wake":
                    try:
                        while self._wake_r.recv(1024):
                            pass
                    except BlockingIOError:
                        pass
                    except OSError:
                        pass
                elif kind == "accept":
                    self._handle_accept(now)
                elif kind == "conn":
                    st: _ConnState = obj
                    with self._lock:
                        if st.closed:
                            continue
                        if st.tls_handshaking:
                            if not self._drive_tls_handshake(st):
                                if not st.closed:
                                    self._update_interest(st, now)
                                continue
                        if mask & selectors.EVENT_READ:
                            self._handle_read(st, now)
                        if not st.closed and ((mask & selectors.EVENT_WRITE) or st.has_pending_out()):
                            self._handle_write(st, now)
                        if not st.closed:
                            self._update_interest(st, now)

    def _handle_accept(self, now: float) -> None:
        assert self._listen_sock is not None
        while True:
            try:
                csock, _ = self._listen_sock.accept()
            except BlockingIOError:
                break
            except OSError:
                break
            csock.setblocking(False)
            if not self.unix_path:
                try:
                    csock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
                except OSError:
                    pass
            with self._lock:
                cid = self._next_conn_id
                self._next_conn_id += 1
                if self._ssl_ctx is not None:
                    try:
                        csock = self._ssl_ctx.wrap_socket(
                            csock, server_side=True, do_handshake_on_connect=False
                        )
                    except (ssl.SSLError, OSError):
                        try:
                            csock.close()
                        except OSError:
                            pass
                        continue
                st = _ConnState(cid, csock)
                if self._ssl_ctx is not None:
                    st.tls_handshaking = True
                if self.next_conn_stall_ms > 0:
                    st.stall_read_until = now + (self.next_conn_stall_ms / 1000.0)
                    self.next_conn_stall_ms = 0
                self._conns[cid] = st
                if st.tls_handshaking:
                    self._drive_tls_handshake(st)
                if not st.closed:
                    self._update_interest(st, now)

    def _parse_buffered_commands(self, st: _ConnState, now: float) -> None:
        while not st.closed and not st.close_after_flush and now >= st.stall_read_until and st.stall_after_flush_ms == 0:
            argv, new_pos = _try_parse_command(st.in_buf, st.in_pos)
            if argv is None:
                break
            st.in_pos = new_pos
            if argv:
                self._dispatch_command(st, argv, now)
            now = time.monotonic()
        st.compact_in()

    def _handle_read(self, st: _ConnState, now: float) -> None:
        st.tls_want_write = False
        while now >= st.stall_read_until and st.stall_after_flush_ms == 0 and not st.closed and not st.close_after_flush:
            try:
                chunk = st.sock.recv(262144)
            except ssl.SSLWantReadError:
                break
            except ssl.SSLWantWriteError:
                st.tls_want_write = True
                break
            except BlockingIOError:
                break
            except (ssl.SSLError, OSError):
                self._close_conn(st)
                return
            if not chunk:
                self._close_conn(st)
                return
            st.in_buf.extend(chunk)
            self._parse_buffered_commands(st, now)
            # Yield back to selector if output buffer is large so we flush replies concurrently
            if len(st.out_buf) - st.out_pos >= 262144:
                self._handle_write(st, now)
                break

    def _handle_write(self, st: _ConnState, now: float) -> None:
        st.tls_want_read = False
        while st.has_pending_out() and not st.closed:
            mv = memoryview(st.out_buf)
            view = mv[st.out_pos :]
            try:
                sent = st.sock.send(view)
            except ssl.SSLWantWriteError:
                view.release()
                mv.release()
                break
            except ssl.SSLWantReadError:
                st.tls_want_read = True
                view.release()
                mv.release()
                break
            except BlockingIOError:
                view.release()
                mv.release()
                break
            except (ssl.SSLError, OSError):
                view.release()
                mv.release()
                self._close_conn(st)
                return
            view.release()
            mv.release()
            if sent <= 0:
                self._close_conn(st)
                return
            st.out_pos += sent
            st.compact_out()
        if not st.has_pending_out():
            if st.stall_after_flush_ms > 0:
                st.stall_read_until = time.monotonic() + (st.stall_after_flush_ms / 1000.0)
                st.stall_after_flush_ms = 0
            if st.close_after_flush and not st.delayed_replies:
                self._close_conn(st)

    # ------------------------------------------------------------------
    # State helpers & command execution
    # ------------------------------------------------------------------

    def _send_invalidation(self, target: _ConnState, keys: Optional[List[bytes]], now: float) -> None:
        if target.closed:
            return
        if target.resp_version == 3:
            if keys is None:
                frame = encode_push([encode_bulk(b"invalidate"), b"_\r\n"])
            else:
                frame = encode_push([encode_bulk(b"invalidate"), encode_array([encode_bulk(k) for k in keys])])
        else:
            if b"__redis__:invalidate" not in target.subscribed_channels:
                return
            if keys is None:
                frame = encode_array([encode_bulk(b"message"), encode_bulk(b"__redis__:invalidate"), b"*-1\r\n"])
            else:
                frame = encode_array([
                    encode_bulk(b"message"),
                    encode_bulk(b"__redis__:invalidate"),
                    encode_array([encode_bulk(k) for k in keys]),
                ])
        target.queue_out(frame)
        self._update_interest(target, now)

    def _notify_tracking_key(self, db: int, key: bytes, writer: Optional[_ConnState] = None, now: Optional[float] = None) -> None:
        ts = time.monotonic() if now is None else now
        for other in list(self._conns.values()):
            if other.closed or not other.tracking_enabled:
                continue
            if other.tracking_noloop and writer is not None and other.conn_id == writer.conn_id:
                continue
            dest = self._conns.get(other.tracking_redirect_id) if other.tracking_redirect_id is not None else other
            if dest is None or dest.closed:
                continue
            if other.tracking_bcast:
                if not other.tracking_prefixes or any(key.startswith(p) for p in other.tracking_prefixes):
                    self._send_invalidation(dest, [key], ts)
            else:
                tk = (db, key)
                if tk in other.tracked_keys:
                    other.tracked_keys.discard(tk)
                    self._send_invalidation(dest, [key], ts)

    def _notify_tracking_flush(self, now: float) -> None:
        for other in list(self._conns.values()):
            if other.closed or not other.tracking_enabled:
                continue
            other.tracked_keys.clear()
            dest = self._conns.get(other.tracking_redirect_id) if other.tracking_redirect_id is not None else other
            if dest is not None and not dest.closed:
                self._send_invalidation(dest, None, now)

    def _bump_version(self, db: int, key: bytes, writer: Optional[_ConnState] = None, now: Optional[float] = None) -> None:
        k = (db, key)
        self.key_versions[k] = self.key_versions.get(k, 0) + 1
        self._notify_tracking_key(db, key, writer=writer, now=now)

    def _delete_key_state(self, db: int, key: bytes) -> None:
        self.dbs.get(db, {}).pop(key, None)
        self.expiries.pop((db, key), None)
        self.geo_points.pop((db, key), None)
        self.hll_sets.pop((db, key), None)
        self.streams.pop((db, key), None)
        for k3 in [k for k in self.hash_expiries if k[0] == db and k[1] == key]:
            self.hash_expiries.pop(k3, None)
        for k3 in [k for k in self.stream_groups if k[0] == db and k[1] == key]:
            self.stream_groups.pop(k3, None)

    def _expire_if_needed(self, db: int, key: bytes) -> None:
        exp = self.expiries.get((db, key))
        if exp is not None and time.monotonic() >= exp:
            self._delete_key_state(db, key)
            self._bump_version(db, key)

    def _pop_fault(self, cmd_upper: str, kinds: Optional[Tuple[str, ...]] = None) -> Optional[FaultRule]:
        for idx, rule in enumerate(self.faults):
            if kinds is not None and rule.kind not in kinds:
                continue
            if rule.cmd == "*" or rule.cmd == cmd_upper:
                rule.remaining -= 1
                matched = rule
                if rule.remaining <= 0:
                    self.faults.pop(idx)
                return matched
        return None

    def _dispatch_command(self, st: _ConnState, argv: List[bytes], now: float) -> None:
        try:
            self._dispatch_command_inner(st, argv, now)
        except Exception as exc:
            st.queue_out(encode_error(f"ERR {exc}"))

    def _dispatch_command_inner(self, st: _ConnState, argv: List[bytes], now: float) -> None:
        cmd = argv[0].decode("latin-1").upper()

        # Inline control plane: FAKE <subcmd> ... (never logged, never faulted)
        if cmd == "FAKE":
            self._handle_fake_control(st, argv, now)
            return

        self.command_log.append({
            "conn_id": st.conn_id,
            "db": st.db,
            "argv": list(argv),
            "ts": now,
        })

        # Check pre-execution faults: drop_next, raw_reply, partial_reply, redirect
        pre = self._pop_fault(cmd, ("drop_next", "raw_reply", "partial_reply", "redirect"))
        if pre is not None:
            if pre.kind == "drop_next":
                self._close_conn(st)
                return
            if pre.kind == "raw_reply":
                st.queue_out(pre.raw_bytes)
                if pre.close_after:
                    st.request_close_after_flush()
                return
            if pre.kind == "partial_reply":
                st.queue_out(pre.raw_bytes)
                if pre.delay_ms > 0:
                    st.queue_delayed(now + pre.delay_ms / 1000.0, pre.part2_bytes, pre.close_after)
                else:
                    if pre.part2_bytes:
                        st.queue_out(pre.part2_bytes)
                    if pre.close_after:
                        st.request_close_after_flush()
                return
            if pre.kind == "redirect":
                st.queue_out(encode_error(pre.extra["err"]))
                return

        # Auth check
        if self.require_auth_pass is not None and not st.authenticated and cmd not in ("AUTH", "HELLO", "QUIT", "RESET"):
            st.queue_out(encode_error("NOAUTH Authentication required."))
            return

        # Check post-apply faults
        post = self._pop_fault(cmd, ("apply_and_drop", "delay_reply"))

        reply = self._execute_command(st, cmd, argv, now)

        if post is not None:
            if post.kind == "apply_and_drop":
                self._close_conn(st)
                return
            if post.kind == "delay_reply":
                if reply is not None:
                    st.queue_delayed(now + post.delay_ms / 1000.0, reply, False)
                return

        if reply is not None:
            st.queue_out(reply)

    def _execute_command(self, st: _ConnState, cmd: str, argv: List[bytes], now: float) -> Optional[bytes]:
        # Handle MULTI queueing
        if st.in_multi and cmd not in ("EXEC", "DISCARD", "MULTI", "WATCH", "UNWATCH", "RESET", "QUIT"):
            st.multi_queue.append(argv)
            return encode_simple("QUEUED")

        if cmd == "MULTI":
            if st.in_multi:
                return encode_error("ERR MULTI calls can not be nested")
            st.in_multi = True
            st.multi_queue.clear()
            return encode_simple("OK")

        if cmd == "DISCARD":
            if not st.in_multi:
                return encode_error("ERR DISCARD without MULTI")
            st.in_multi = False
            st.multi_queue.clear()
            st.watched_keys.clear()
            return encode_simple("OK")

        if cmd == "WATCH":
            if st.in_multi:
                return encode_error("ERR WATCH inside MULTI is not allowed")
            for k in argv[1:]:
                st.watched_keys[(st.db, k)] = self.key_versions.get((st.db, k), 0)
            return encode_simple("OK")

        if cmd == "UNWATCH":
            st.watched_keys.clear()
            return encode_simple("OK")

        if cmd == "EXEC":
            if not st.in_multi:
                return encode_error("ERR EXEC without MULTI")
            st.in_multi = False
            queued = list(st.multi_queue)
            st.multi_queue.clear()
            ea = self._pop_fault("EXEC", ("execabort",))
            if ea is not None:
                st.watched_keys.clear()
                return encode_error("EXECABORT Transaction discarded because of previous errors.")
            # Check WATCHed keys
            for (wdb, wkey), old_ver in st.watched_keys.items():
                if self.key_versions.get((wdb, wkey), 0) != old_ver:
                    st.watched_keys.clear()
                    return b"*-1\r\n"
            st.watched_keys.clear()
            results: List[bytes] = []
            for qargv in queued:
                qcmd = qargv[0].decode("latin-1").upper()
                res = self._execute_single(st, qcmd, qargv, now)
                results.append(res if res is not None else b"$-1\r\n")
            return encode_array(results)

        return self._execute_single(st, cmd, argv, now)

    def _execute_single(self, st: _ConnState, cmd: str, argv: List[bytes], now: float) -> Optional[bytes]:
        if cmd == "PING":
            if len(argv) >= 2:
                return encode_bulk(argv[1])
            return encode_simple("PONG")

        if cmd == "ECHO":
            if len(argv) < 2:
                return encode_error("ERR wrong number of arguments for 'echo' command")
            return encode_bulk(argv[1])

        if cmd == "QUIT":
            st.request_close_after_flush()
            return encode_simple("OK")

        if cmd == "RESET":
            st.db = 0
            st.resp_version = 2
            st.authenticated = False
            st.client_name = b""
            st.in_multi = False
            st.multi_queue.clear()
            st.watched_keys.clear()
            st.subscribed_channels.clear()
            st.subscribed_patterns.clear()
            st.readonly = False
            st.tracking_enabled = False
            st.tracking_bcast = False
            st.tracking_noloop = False
            st.tracking_prefixes.clear()
            st.tracking_redirect_id = None
            st.tracked_keys.clear()
            return encode_simple("RESET")

        if cmd == "AUTH":
            if len(argv) == 2:
                user, pw = b"default", argv[1]
            elif len(argv) >= 3:
                user, pw = argv[1], argv[2]
            else:
                return encode_error("ERR wrong number of arguments for 'auth' command")
            if self.require_auth_pass is None:
                st.authenticated = True
                return encode_simple("OK")
            expected_user = self.require_auth_user or b"default"
            if pw == self.require_auth_pass and (self.require_auth_user is None or user == expected_user):
                st.authenticated = True
                return encode_simple("OK")
            return encode_error("WRONGPASS invalid username-password pair or user is disabled.")

        if cmd == "HELLO":
            proto = 2
            if len(argv) >= 2:
                try:
                    proto = int(argv[1])
                except ValueError:
                    return encode_error("NOPROTO unsupported protocol version")
            if proto not in (2, 3):
                return encode_error("NOPROTO unsupported protocol version")
            idx = 2
            inline_authed = False
            pending_client_name: Optional[bytes] = None
            while idx < len(argv):
                opt = argv[idx].decode("latin-1").upper()
                if opt == "AUTH" and idx + 2 < len(argv):
                    user, pw = argv[idx + 1], argv[idx + 2]
                    if self.require_auth_pass is not None:
                        expected_user = self.require_auth_user or b"default"
                        if pw != self.require_auth_pass or (self.require_auth_user is not None and user != expected_user):
                            return encode_error("WRONGPASS invalid username-password pair or user is disabled.")
                    inline_authed = True
                    idx += 3
                elif opt == "SETNAME" and idx + 1 < len(argv):
                    pending_client_name = argv[idx + 1]
                    idx += 2
                else:
                    idx += 1
            if self.require_auth_pass is not None and not st.authenticated and not inline_authed:
                return encode_error("NOAUTH Authentication required.")
            if inline_authed:
                st.authenticated = True
            if pending_client_name is not None:
                st.client_name = pending_client_name
            st.resp_version = proto
            if proto == 3:
                return (
                    b"%2\r\n"
                    + encode_bulk(b"server")
                    + encode_bulk(b"valkey")
                    + encode_bulk(b"proto")
                    + encode_int(3)
                )
            return encode_array([
                encode_bulk(b"server"),
                encode_bulk(b"valkey"),
                encode_bulk(b"proto"),
                encode_int(2),
            ])

        if cmd == "SELECT":
            if len(argv) < 2:
                return encode_error("ERR wrong number of arguments for 'select' command")
            try:
                db = int(argv[1])
            except ValueError:
                return encode_error("ERR value is not an integer or out of range")
            if db < 0:
                return encode_error("ERR DB index is out of range")
            st.db = db
            return encode_simple("OK")

        if cmd == "CLIENT":
            if len(argv) >= 2:
                sub = argv[1].decode("latin-1").upper()
                if sub == "SETNAME" and len(argv) >= 3:
                    st.client_name = argv[2]
                    return encode_simple("OK")
                if sub == "GETNAME":
                    return encode_bulk(st.client_name if st.client_name else None)
                if sub == "ID":
                    return encode_int(st.conn_id)
                if sub == "TRACKING" and len(argv) >= 3:
                    mode = argv[2].decode("latin-1").upper()
                    if mode == "OFF":
                        st.tracking_enabled = False
                        st.tracking_bcast = False
                        st.tracking_noloop = False
                        st.tracking_prefixes.clear()
                        st.tracking_redirect_id = None
                        st.tracked_keys.clear()
                        return encode_simple("OK")
                    if mode == "ON":
                        bcast = False
                        noloop = False
                        prefixes: List[bytes] = []
                        redir_id: Optional[int] = None
                        i = 3
                        while i < len(argv):
                            tok = argv[i].decode("latin-1").upper()
                            if tok == "BCAST":
                                bcast = True
                                i += 1
                            elif tok == "NOLOOP":
                                noloop = True
                                i += 1
                            elif tok == "PREFIX" and i + 1 < len(argv):
                                prefixes.append(argv[i + 1])
                                i += 2
                            elif tok == "REDIRECT" and i + 1 < len(argv):
                                try:
                                    redir_id = int(argv[i + 1])
                                except ValueError:
                                    return encode_error("ERR client ID must be an integer")
                                if redir_id not in self._conns:
                                    return encode_error("ERR The client ID you want redirect to does not exist")
                                i += 2
                            elif tok in ("OPTIN", "OPTOUT"):
                                i += 1
                            else:
                                return encode_error("ERR syntax error")
                        if prefixes and not bcast:
                            return encode_error("ERR PREFIX option requires BCAST mode to be enabled")
                        st.tracking_enabled = True
                        st.tracking_bcast = bcast
                        st.tracking_noloop = noloop
                        st.tracking_prefixes = prefixes
                        st.tracking_redirect_id = redir_id
                        st.tracked_keys.clear()
                        return encode_simple("OK")
                    return encode_error("ERR syntax error")
            return encode_simple("OK")

        if cmd == "ASKING":
            st.asking = True
            self.last_asking_seen += 1
            return encode_simple("OK")

        if cmd == "READONLY":
            st.readonly = True
            return encode_simple("OK")

        if cmd == "READWRITE":
            st.readonly = False
            return encode_simple("OK")

        if cmd == "INFO":
            if self.replica_of is not None:
                mhost = self.replica_of[0].decode("latin-1")
                mport = self.replica_of[1]
                body = f"# Replication\r\nrole:slave\r\nmaster_host:{mhost}\r\nmaster_port:{mport}\r\n"
            else:
                lines = ["# Replication", "role:master", f"connected_slaves:{len(self.info_replicas)}"]
                for idx, (rh, rp) in enumerate(self.info_replicas):
                    lines.append(f"slave{idx}:ip={rh.decode('latin-1')},port={rp},state=online,offset=1,lag=0")
                body = "\r\n".join(lines) + "\r\n"
            return encode_bulk(body.encode("ascii"))

        if self.replica_of is not None:
            if cmd in (
                "SET", "DEL", "UNLINK", "MSET", "GETDEL", "GETEX", "EXPIRE", "PEXPIRE", "EXPIREAT", "PEXPIREAT", "PERSIST", "COPY",
                "INCR", "INCRBY", "DECR", "DECRBY", "HSET", "HDEL", "HEXPIRE", "HINCRBY", "LPUSH", "RPUSH", "LPOP", "RPOP",
                "SADD", "SREM", "ZADD", "ZREM", "ZINCRBY", "GEOADD", "PFADD", "PFMERGE", "SETBIT", "BITOP",
                "XADD", "XGROUP", "XACK", "XAUTOCLAIM", "FLUSHDB", "FLUSHALL",
            ):
                return encode_error("READONLY You can't write against a read only replica.")
            if cmd in ("GET", "HGET", "LRANGE", "TTL", "PTTL") and not st.readonly:
                mh = self.replica_of[0].decode("latin-1")
                mp = self.replica_of[1]
                return encode_error(f"MOVED 0 {mh}:{mp}")

        if cmd == "GET":
            if len(argv) != 2:
                return encode_error("ERR wrong number of arguments for 'get' command")
            key = argv[1]
            self._expire_if_needed(st.db, key)
            if st.tracking_enabled and not st.tracking_bcast:
                st.tracked_keys.add((st.db, key))
            val = self.dbs.get(st.db, {}).get(key)
            if val is None:
                return b"$-1\r\n"
            if not isinstance(val, bytes):
                return encode_error("WRONGTYPE Operation against a key holding the wrong kind of value")
            return encode_bulk(val)

        if cmd == "SET":
            if len(argv) < 3:
                return encode_error("ERR wrong number of arguments for 'set' command")
            key, val = argv[1], argv[2]
            nx = False
            xx = False
            get_old = False
            keep_ttl = False
            ttl_sec: Optional[float] = None
            i = 3
            while i < len(argv):
                opt = argv[i].decode("latin-1").upper()
                if opt == "NX":
                    nx = True
                    i += 1
                elif opt == "XX":
                    xx = True
                    i += 1
                elif opt == "GET":
                    get_old = True
                    i += 1
                elif opt == "PX" and i + 1 < len(argv):
                    try:
                        ms = int(argv[i + 1])
                    except ValueError:
                        return encode_error("ERR value is not an integer or out of range")
                    if ms <= 0:
                        return encode_error("ERR invalid expire time in 'set' command")
                    ttl_sec = ms / 1000.0
                    i += 2
                elif opt == "EX" and i + 1 < len(argv):
                    try:
                        sec = int(argv[i + 1])
                    except ValueError:
                        return encode_error("ERR value is not an integer or out of range")
                    if sec <= 0:
                        return encode_error("ERR invalid expire time in 'set' command")
                    ttl_sec = float(sec)
                    i += 2
                elif opt == "PXAT" and i + 1 < len(argv):
                    try:
                        ms_at = int(argv[i + 1])
                    except ValueError:
                        return encode_error("ERR value is not an integer or out of range")
                    ttl_sec = max(0.001, (ms_at / 1000.0) - time.time())
                    i += 2
                elif opt == "EXAT" and i + 1 < len(argv):
                    try:
                        sec_at = int(argv[i + 1])
                    except ValueError:
                        return encode_error("ERR value is not an integer or out of range")
                    ttl_sec = max(0.001, float(sec_at) - time.time())
                    i += 2
                elif opt == "KEEPTTL":
                    keep_ttl = True
                    i += 1
                else:
                    return encode_error("ERR syntax error")
            self._expire_if_needed(st.db, key)
            if keep_ttl:
                existing_exp = self.expiries.get((st.db, key))
                if existing_exp is not None:
                    ttl_sec = max(0.001, existing_exp - now)
            dbmap = self.dbs.setdefault(st.db, {})
            exists = key in dbmap
            old_val = dbmap.get(key)
            if get_old and old_val is not None and not isinstance(old_val, bytes):
                return encode_error("WRONGTYPE Operation against a key holding the wrong kind of value")
            if nx and exists:
                return encode_bulk(old_val) if get_old else b"$-1\r\n"
            if xx and not exists:
                return b"$-1\r\n"
            self._delete_key_state(st.db, key)
            dbmap = self.dbs.setdefault(st.db, {})
            dbmap[key] = val
            if ttl_sec is not None:
                self.expiries[(st.db, key)] = now + ttl_sec
            self._bump_version(st.db, key, writer=st, now=now)
            return encode_bulk(old_val) if get_old else encode_simple("OK")

        if cmd in ("TTL", "PTTL"):
            if len(argv) != 2:
                return encode_error(f"ERR wrong number of arguments for '{cmd.lower()}' command")
            key = argv[1]
            self._expire_if_needed(st.db, key)
            if key not in self.dbs.get(st.db, {}):
                return encode_int(-2)
            exp = self.expiries.get((st.db, key))
            if exp is None:
                return encode_int(-1)
            rem_ms = max(0, int((exp - now) * 1000.0))
            return encode_int(rem_ms if cmd == "PTTL" else rem_ms // 1000)

        if cmd == "DEL":
            dbmap = self.dbs.get(st.db, {})
            deleted = 0
            for key in argv[1:]:
                self._expire_if_needed(st.db, key)
                if key in dbmap:
                    self._delete_key_state(st.db, key)
                    self._bump_version(st.db, key, writer=st, now=now)
                    deleted += 1
            return encode_int(deleted)

        if cmd in ("INCR", "INCRBY", "DECR", "DECRBY"):
            if cmd in ("INCR", "DECR"):
                if len(argv) != 2:
                    return encode_error(f"ERR wrong number of arguments for '{cmd.lower()}' command")
                delta = 1 if cmd == "INCR" else -1
            else:
                if len(argv) != 3:
                    return encode_error(f"ERR wrong number of arguments for '{cmd.lower()}' command")
                try:
                    delta = int(argv[2])
                except ValueError:
                    return encode_error("ERR value is not an integer or out of range")
                if cmd == "DECRBY":
                    delta = -delta
            key = argv[1]
            self._expire_if_needed(st.db, key)
            dbmap = self.dbs.setdefault(st.db, {})
            cur = dbmap.get(key)
            if cur is None:
                num = 0
            elif not isinstance(cur, bytes):
                return encode_error("WRONGTYPE Operation against a key holding the wrong kind of value")
            else:
                try:
                    num = int(cur.decode("ascii"))
                except (ValueError, UnicodeDecodeError):
                    return encode_error("ERR value is not an integer or out of range")
            num += delta
            dbmap[key] = str(num).encode("ascii")
            self._bump_version(st.db, key, writer=st, now=now)
            return encode_int(num)

        if cmd == "HSET":
            if len(argv) < 4 or (len(argv) - 2) % 2 != 0:
                return encode_error("ERR wrong number of arguments for 'hset' command")
            key = argv[1]
            self._expire_if_needed(st.db, key)
            dbmap = self.dbs.setdefault(st.db, {})
            cur = dbmap.get(key)
            if cur is None:
                cur = {}
                dbmap[key] = cur
            elif not isinstance(cur, dict):
                return encode_error("WRONGTYPE Operation against a key holding the wrong kind of value")
            added = 0
            for i in range(2, len(argv), 2):
                f, v = argv[i], argv[i + 1]
                if f not in cur:
                    added += 1
                cur[f] = v
            self._bump_version(st.db, key, writer=st, now=now)
            return encode_int(added)

        if cmd == "HGET":
            if len(argv) != 3:
                return encode_error("ERR wrong number of arguments for 'hget' command")
            key, fld = argv[1], argv[2]
            self._expire_if_needed(st.db, key)
            cur = self.dbs.get(st.db, {}).get(key)
            if cur is None:
                return b"$-1\r\n"
            if not isinstance(cur, dict):
                return encode_error("WRONGTYPE Operation against a key holding the wrong kind of value")
            return encode_bulk(cur.get(fld))

        if cmd == "LPUSH":
            if len(argv) < 3:
                return encode_error("ERR wrong number of arguments for 'lpush' command")
            key = argv[1]
            self._expire_if_needed(st.db, key)
            dbmap = self.dbs.setdefault(st.db, {})
            cur = dbmap.get(key)
            if cur is None:
                cur = []
                dbmap[key] = cur
            elif not isinstance(cur, list):
                return encode_error("WRONGTYPE Operation against a key holding the wrong kind of value")
            for item in argv[2:]:
                cur.insert(0, item)
            self._bump_version(st.db, key, writer=st, now=now)
            return encode_int(len(cur))

        if cmd == "LLEN":
            if len(argv) != 2:
                return encode_error("ERR wrong number of arguments for 'llen' command")
            key = argv[1]
            self._expire_if_needed(st.db, key)
            cur = self.dbs.get(st.db, {}).get(key)
            if cur is None:
                return encode_int(0)
            if not isinstance(cur, list):
                return encode_error("WRONGTYPE Operation against a key holding the wrong kind of value")
            return encode_int(len(cur))

        if cmd == "LRANGE":
            if len(argv) != 4:
                return encode_error("ERR wrong number of arguments for 'lrange' command")
            try:
                start = int(argv[2])
                stop = int(argv[3])
            except ValueError:
                return encode_error("ERR value is not an integer or out of range")
            key = argv[1]
            self._expire_if_needed(st.db, key)
            cur = self.dbs.get(st.db, {}).get(key)
            if cur is None:
                return encode_array([])
            if not isinstance(cur, list):
                return encode_error("WRONGTYPE Operation against a key holding the wrong kind of value")
            n = len(cur)
            if start < 0:
                start = max(0, n + start)
            if stop < 0:
                stop = n + stop
            if start > stop or start >= n or stop < 0:
                return encode_array([])
            sliced = cur[start : min(n, stop + 1)]
            return encode_array([encode_bulk(x) for x in sliced])

        if cmd == "SUBSCRIBE":
            out = bytearray()
            pre_msg = self._pop_fault("SUBSCRIBE", ("pubsub_msg_before_ack",))
            if pre_msg is not None:
                frame = [encode_bulk(b"message"), encode_bulk(pre_msg.channel), encode_bulk(pre_msg.payload)]
                out.extend(encode_push(frame) if st.resp_version == 3 else encode_array(frame))
            for ch in argv[1:]:
                st.subscribed_channels.add(ch)
                cnt = len(st.subscribed_channels) + len(st.subscribed_patterns)
                ack = [encode_bulk(b"subscribe"), encode_bulk(ch), encode_int(cnt)]
                out.extend(encode_push(ack) if st.resp_version == 3 else encode_array(ack))
            return bytes(out)

        if cmd == "UNSUBSCRIBE":
            out = bytearray()
            targets = list(argv[1:]) if len(argv) > 1 else list(st.subscribed_channels)
            if not targets:
                ack = [encode_bulk(b"unsubscribe"), b"$-1\r\n", encode_int(len(st.subscribed_patterns))]
                out.extend(encode_push(ack) if st.resp_version == 3 else encode_array(ack))
            else:
                for ch in targets:
                    st.subscribed_channels.discard(ch)
                    cnt = len(st.subscribed_channels) + len(st.subscribed_patterns)
                    ack = [encode_bulk(b"unsubscribe"), encode_bulk(ch), encode_int(cnt)]
                    out.extend(encode_push(ack) if st.resp_version == 3 else encode_array(ack))
            return bytes(out)

        if cmd == "PSUBSCRIBE":
            out = bytearray()
            pre_msg = self._pop_fault("PSUBSCRIBE", ("pubsub_msg_before_ack",))
            if pre_msg is not None:
                frame = [encode_bulk(b"message"), encode_bulk(pre_msg.channel), encode_bulk(pre_msg.payload)]
                out.extend(encode_push(frame) if st.resp_version == 3 else encode_array(frame))
            for pat in argv[1:]:
                st.subscribed_patterns.add(pat)
                cnt = len(st.subscribed_channels) + len(st.subscribed_patterns)
                ack = [encode_bulk(b"psubscribe"), encode_bulk(pat), encode_int(cnt)]
                out.extend(encode_push(ack) if st.resp_version == 3 else encode_array(ack))
            return bytes(out)

        if cmd == "PUNSUBSCRIBE":
            out = bytearray()
            targets = list(argv[1:]) if len(argv) > 1 else list(st.subscribed_patterns)
            if not targets:
                ack = [encode_bulk(b"punsubscribe"), b"$-1\r\n", encode_int(len(st.subscribed_channels))]
                out.extend(encode_push(ack) if st.resp_version == 3 else encode_array(ack))
            else:
                for pat in targets:
                    st.subscribed_patterns.discard(pat)
                    cnt = len(st.subscribed_channels) + len(st.subscribed_patterns)
                    ack = [encode_bulk(b"punsubscribe"), encode_bulk(pat), encode_int(cnt)]
                    out.extend(encode_push(ack) if st.resp_version == 3 else encode_array(ack))
            return bytes(out)

        if cmd == "PUBLISH":
            if len(argv) != 3:
                return encode_error("ERR wrong number of arguments for 'publish' command")
            ch, payload = argv[1], argv[2]
            return encode_int(self._publish_locked(ch, payload, now))

        if cmd == "CLUSTER":
            if len(argv) >= 2 and argv[1].decode("latin-1").upper() == "SLOTS":
                err_rule = self._pop_fault("CLUSTER", ("cluster_slots_error",))
                if err_rule is not None:
                    return encode_error(err_rule.extra["err"])
                table = self.cluster_slots_table
                if table is None:
                    table = [(0, 16383, self.host.encode("ascii"), self.port)]
                entries = []
                for start_slot, end_slot, host_b, port_i in table:
                    node_arr = encode_array([
                        b"$-1\r\n" if host_b is None else encode_bulk(host_b),
                        encode_int(port_i),
                    ])
                    slot_items = [encode_int(start_slot), encode_int(end_slot), node_arr]
                    for rhost_b, rport_i in self.cluster_slot_replicas.get((start_slot, end_slot), []):
                        slot_items.append(encode_array([encode_bulk(rhost_b), encode_int(rport_i)]))
                    entries.append(encode_array(slot_items))
                return encode_array(entries)
            return encode_simple("OK")

        if cmd == "SENTINEL":
            if len(argv) >= 3:
                sub = argv[1].decode("latin-1").upper()
                if sub == "GET-MASTER-ADDR-BY-NAME":
                    name = argv[2]
                    info = self.sentinel_masters.get(name)
                    if info is None:
                        return b"*-1\r\n"
                    return encode_array([encode_bulk(info[0]), encode_bulk(str(info[1]).encode("ascii"))])
                if sub in ("REPLICAS", "SLAVES"):
                    name = argv[2]
                    reps = self.sentinel_replicas.get(name, [])
                    out_reps = []
                    for rhost, rport, rflags in reps:
                        flag_parts = [p for p in rflags.split(b",") if p]
                        link_status = b"err" if b"link_err" in flag_parts else b"ok"
                        clean_flags = b",".join(p for p in flag_parts if p != b"link_err")
                        out_reps.append(encode_array([
                            encode_bulk(b"name"), encode_bulk(rhost + b":" + str(rport).encode("ascii")),
                            encode_bulk(b"ip"), encode_bulk(rhost),
                            encode_bulk(b"port"), encode_bulk(str(rport).encode("ascii")),
                            encode_bulk(b"flags"), encode_bulk(clean_flags),
                            encode_bulk(b"master-link-status"), encode_bulk(link_status),
                        ]))
                    return encode_array(out_reps)
            return encode_error("ERR unknown sentinel subcommand")

        if cmd == "FLUSHDB":
            dbmap = self.dbs.get(st.db)
            if dbmap:
                for key in list(dbmap.keys()):
                    self.key_versions[(st.db, key)] = self.key_versions.get((st.db, key), 0) + 1
                    self.expiries.pop((st.db, key), None)
                    self.geo_points.pop((st.db, key), None)
                    self.hll_sets.pop((st.db, key), None)
                    self.streams.pop((st.db, key), None)
                dbmap.clear()
            for k3 in [k for k in self.hash_expiries if k[0] == st.db]:
                self.hash_expiries.pop(k3, None)
            for k3 in [k for k in self.stream_groups if k[0] == st.db]:
                self.stream_groups.pop(k3, None)
            self._notify_tracking_flush(now)
            return encode_simple("OK")

        if cmd == "FLUSHALL":
            for db_id, dbmap in self.dbs.items():
                for key in list(dbmap.keys()):
                    self.key_versions[(db_id, key)] = self.key_versions.get((db_id, key), 0) + 1
            self.dbs.clear()
            self.expiries.clear()
            self.hash_expiries.clear()
            self.geo_points.clear()
            self.hll_sets.clear()
            self.streams.clear()
            self.stream_groups.clear()
            self._notify_tracking_flush(now)
            return encode_simple("OK")

        # --- Extended Keys / Strings / Collections / Geo / HLL / Bitmaps / Functions / Streams / ACL ---
        if cmd == "UNLINK":
            dbmap = self.dbs.get(st.db, {})
            deleted = 0
            for key in argv[1:]:
                self._expire_if_needed(st.db, key)
                if key in dbmap:
                    self._delete_key_state(st.db, key)
                    self._bump_version(st.db, key, writer=st, now=now)
                    deleted += 1
            return encode_int(deleted)

        if cmd == "EXISTS":
            dbmap = self.dbs.get(st.db, {})
            cnt = 0
            for key in argv[1:]:
                self._expire_if_needed(st.db, key)
                if key in dbmap:
                    cnt += 1
            return encode_int(cnt)

        if cmd == "KEYS":
            pat = argv[1] if len(argv) >= 2 else b"*"
            dbmap = self.dbs.get(st.db, {})
            for k in list(dbmap.keys()):
                self._expire_if_needed(st.db, k)
            matched_k = [encode_bulk(k) for k in sorted(dbmap.keys()) if self._glob_match(pat, k)]
            return encode_array(matched_k)

        if cmd == "DBSIZE":
            dbmap = self.dbs.get(st.db, {})
            for k in list(dbmap.keys()):
                self._expire_if_needed(st.db, k)
            return encode_int(len(dbmap))

        if cmd == "TYPE":
            key = argv[1]
            self._expire_if_needed(st.db, key)
            val = self.dbs.get(st.db, {}).get(key)
            if val is None:
                return encode_simple("none")
            if isinstance(val, bytes):
                return encode_simple("string")
            if isinstance(val, dict):
                return encode_simple("hash")
            if isinstance(val, list):
                return encode_simple("list")
            if isinstance(val, set):
                return encode_simple("set")
            if isinstance(val, tuple) and val:
                if val[0] == "zset":
                    return encode_simple("zset")
                if val[0] == "stream":
                    return encode_simple("stream")
                if val[0] == "geo":
                    return encode_simple("zset")
            return encode_simple("string")

        if cmd == "HMGET":
            key = argv[1]
            self._expire_if_needed(st.db, key)
            cur = self.dbs.get(st.db, {}).get(key)
            if cur is not None and not isinstance(cur, dict):
                return encode_error("WRONGTYPE Operation against a key holding the wrong kind of value")
            out_hm = []
            for f in argv[2:]:
                v = cur.get(f) if isinstance(cur, dict) else None
                out_hm.append(encode_bulk(v) if v is not None else b"$-1\r\n")
            return encode_array(out_hm)

        if cmd == "HEXISTS":
            key, f = argv[1], argv[2]
            self._expire_if_needed(st.db, key)
            cur = self.dbs.get(st.db, {}).get(key)
            if cur is not None and not isinstance(cur, dict):
                return encode_error("WRONGTYPE Operation against a key holding the wrong kind of value")
            return encode_int(1 if isinstance(cur, dict) and f in cur else 0)

        if cmd == "HLEN":
            key = argv[1]
            self._expire_if_needed(st.db, key)
            cur = self.dbs.get(st.db, {}).get(key)
            if cur is not None and not isinstance(cur, dict):
                return encode_error("WRONGTYPE Operation against a key holding the wrong kind of value")
            return encode_int(len(cur) if isinstance(cur, dict) else 0)

        if cmd == "HKEYS":
            key = argv[1]
            self._expire_if_needed(st.db, key)
            cur = self.dbs.get(st.db, {}).get(key)
            if cur is not None and not isinstance(cur, dict):
                return encode_error("WRONGTYPE Operation against a key holding the wrong kind of value")
            return encode_array([encode_bulk(f) for f in sorted(cur.keys())] if isinstance(cur, dict) else [])

        if cmd == "HVALS":
            key = argv[1]
            self._expire_if_needed(st.db, key)
            cur = self.dbs.get(st.db, {}).get(key)
            if cur is not None and not isinstance(cur, dict):
                return encode_error("WRONGTYPE Operation against a key holding the wrong kind of value")
            return encode_array([encode_bulk(cur[f]) for f in sorted(cur.keys())] if isinstance(cur, dict) else [])

        if cmd == "HINCRBY":
            key, fld = argv[1], argv[2]
            try:
                delta = int(argv[3])
            except ValueError:
                return encode_error("ERR value is not an integer or out of range")
            self._expire_if_needed(st.db, key)
            dbmap = self.dbs.setdefault(st.db, {})
            cur = dbmap.get(key)
            if cur is None:
                cur = {}
                dbmap[key] = cur
            elif not isinstance(cur, dict):
                return encode_error("WRONGTYPE Operation against a key holding the wrong kind of value")
            try:
                val_int = int(cur.get(fld, b"0")) + delta
            except ValueError:
                return encode_error("ERR hash value is not an integer")
            cur[fld] = str(val_int).encode("ascii")
            self._bump_version(st.db, key, writer=st, now=now)
            return encode_int(val_int)

        if cmd == "SCARD":
            key = argv[1]
            self._expire_if_needed(st.db, key)
            cur = self.dbs.get(st.db, {}).get(key)
            if cur is not None and not isinstance(cur, set):
                return encode_error("WRONGTYPE Operation against a key holding the wrong kind of value")
            return encode_int(len(cur) if isinstance(cur, set) else 0)

        if cmd == "ZCARD":
            key = argv[1]
            self._expire_if_needed(st.db, key)
            cur = self.dbs.get(st.db, {}).get(key)
            if cur is None:
                return encode_int(0)
            if isinstance(cur, tuple) and cur[0] in ("zset", "geo"):
                return encode_int(len(cur[1]))
            return encode_error("WRONGTYPE Operation against a key holding the wrong kind of value")

        if cmd == "ZINCRBY":
            key, delta, mem = argv[1], float(argv[2]), argv[3]
            self._expire_if_needed(st.db, key)
            dbmap = self.dbs.setdefault(st.db, {})
            cur = dbmap.get(key)
            if cur is None:
                cur = ("zset", {})
                dbmap[key] = cur
            elif not (isinstance(cur, tuple) and cur[0] == "zset"):
                return encode_error("WRONGTYPE Operation against a key holding the wrong kind of value")
            new_sc = cur[1].get(mem, 0.0) + delta
            cur[1][mem] = new_sc
            self._bump_version(st.db, key, writer=st, now=now)
            return encode_bulk(f"{new_sc:g}".encode("ascii"))

        if cmd == "EVAL":
            script = argv[1]
            nkeys = int(argv[2])
            keys = argv[3 : 3 + nkeys]
            sargs = argv[3 + nkeys :]
            if b"return false" in script:
                return b"$-1\r\n"
            return encode_bulk(keys[0] if keys else (sargs[0] if sargs else b"OK"))

        if cmd in ("EXPIREAT", "PEXPIREAT"):
            if len(argv) < 3:
                return encode_error(f"ERR wrong number of arguments for '{cmd.lower()}' command")
            key = argv[1]
            self._expire_if_needed(st.db, key)
            if key not in self.dbs.get(st.db, {}):
                return encode_int(0)
            ts = int(argv[2])
            target_epoch = float(ts) if cmd == "EXPIREAT" else ts / 1000.0
            rem = target_epoch - time.time()
            if rem <= 0:
                self._delete_key_state(st.db, key)
                self._bump_version(st.db, key, writer=st, now=now)
                return encode_int(1)
            self.expiries[(st.db, key)] = now + rem
            return encode_int(1)

        if cmd == "MGET":
            dbmap = self.dbs.get(st.db, {})
            out_items: List[bytes] = []
            for key in argv[1:]:
                self._expire_if_needed(st.db, key)
                v = dbmap.get(key)
                out_items.append(encode_bulk(v) if isinstance(v, bytes) else b"$-1\r\n")
            return encode_array(out_items)

        if cmd == "MSET":
            if len(argv) < 3 or (len(argv) - 1) % 2 != 0:
                return encode_error("ERR wrong number of arguments for 'mset' command")
            dbmap = self.dbs.setdefault(st.db, {})
            for i in range(1, len(argv), 2):
                k, v = argv[i], argv[i + 1]
                self._delete_key_state(st.db, k)
                dbmap[k] = v
                self._bump_version(st.db, k, writer=st, now=now)
            return encode_simple("OK")

        if cmd == "GETDEL":
            if len(argv) != 2:
                return encode_error("ERR wrong number of arguments for 'getdel' command")
            key = argv[1]
            self._expire_if_needed(st.db, key)
            dbmap = self.dbs.get(st.db, {})
            val = dbmap.get(key)
            if val is None:
                return b"$-1\r\n"
            if not isinstance(val, bytes):
                return encode_error("WRONGTYPE Operation against a key holding the wrong kind of value")
            self._delete_key_state(st.db, key)
            self._bump_version(st.db, key, writer=st, now=now)
            return encode_bulk(val)

        if cmd == "GETEX":
            if len(argv) < 2:
                return encode_error("ERR wrong number of arguments for 'getex' command")
            key = argv[1]
            self._expire_if_needed(st.db, key)
            val = self.dbs.get(st.db, {}).get(key)
            if val is None:
                return b"$-1\r\n"
            if not isinstance(val, bytes):
                return encode_error("WRONGTYPE Operation against a key holding the wrong kind of value")
            if len(argv) >= 3:
                opt = argv[2].decode("latin-1").upper()
                if opt == "EX" and len(argv) >= 4:
                    self.expiries[(st.db, key)] = now + float(int(argv[3]))
                elif opt == "PX" and len(argv) >= 4:
                    self.expiries[(st.db, key)] = now + int(argv[3]) / 1000.0
                elif opt == "PERSIST":
                    self.expiries.pop((st.db, key), None)
                else:
                    return encode_error("ERR syntax error")
            return encode_bulk(val)

        if cmd in ("EXPIRE", "PEXPIRE"):
            if len(argv) < 3:
                return encode_error(f"ERR wrong number of arguments for '{cmd.lower()}' command")
            key = argv[1]
            self._expire_if_needed(st.db, key)
            if key not in self.dbs.get(st.db, {}):
                return encode_int(0)
            amt = int(argv[2])
            if amt <= 0:
                self._delete_key_state(st.db, key)
                self._bump_version(st.db, key, writer=st, now=now)
                return encode_int(1)
            self.expiries[(st.db, key)] = now + (float(amt) if cmd == "EXPIRE" else amt / 1000.0)
            return encode_int(1)

        if cmd == "PERSIST":
            if len(argv) != 2:
                return encode_error("ERR wrong number of arguments for 'persist' command")
            key = argv[1]
            self._expire_if_needed(st.db, key)
            if (st.db, key) in self.expiries:
                del self.expiries[(st.db, key)]
                return encode_int(1)
            return encode_int(0)

        if cmd == "COPY":
            if len(argv) < 3:
                return encode_error("ERR wrong number of arguments for 'copy' command")
            src, dst = argv[1], argv[2]
            dst_db = st.db
            replace = False
            i = 3
            while i < len(argv):
                opt = argv[i].decode("latin-1").upper()
                if opt == "DB" and i + 1 < len(argv):
                    dst_db = int(argv[i + 1])
                    i += 2
                elif opt == "REPLACE":
                    replace = True
                    i += 1
                else:
                    return encode_error("ERR syntax error")
            self._expire_if_needed(st.db, src)
            sval = self.dbs.get(st.db, {}).get(src)
            if sval is None:
                return encode_int(0)
            if dst_db == st.db and dst == src:
                return encode_int(1 if replace else 0)
            self._expire_if_needed(dst_db, dst)
            dmap = self.dbs.setdefault(dst_db, {})
            if dst in dmap:
                if not replace:
                    return encode_int(0)
                self._delete_key_state(dst_db, dst)
            if isinstance(sval, dict):
                dmap[dst] = dict(sval)
                for (hdb, hkey, hfld), hexp in list(self.hash_expiries.items()):
                    if hdb == st.db and hkey == src:
                        self.hash_expiries[(dst_db, dst, hfld)] = hexp
            elif isinstance(sval, list):
                dmap[dst] = list(sval)
            elif isinstance(sval, set):
                dmap[dst] = set(sval)
            elif isinstance(sval, tuple) and len(sval) == 2 and sval[0] == "zset":
                dmap[dst] = ("zset", dict(sval[1]))
            elif isinstance(sval, tuple) and len(sval) == 2 and sval[0] == "geo":
                gcopy = dict(self.geo_points.get((st.db, src), {}))
                self.geo_points[(dst_db, dst)] = gcopy
                dmap[dst] = ("geo", gcopy)
            elif isinstance(sval, tuple) and len(sval) == 2 and sval[0] == "hll":
                hcopy = set(self.hll_sets.get((st.db, src), set()))
                self.hll_sets[(dst_db, dst)] = hcopy
                dmap[dst] = ("hll", hcopy)
            elif isinstance(sval, tuple) and len(sval) == 2 and sval[0] == "stream":
                scopy = [(eid, list(pairs)) for eid, pairs in self.streams.get((st.db, src), [])]
                self.streams[(dst_db, dst)] = scopy
                dmap[dst] = ("stream", scopy)
            else:
                dmap[dst] = sval
            if (st.db, src) in self.expiries:
                self.expiries[(dst_db, dst)] = self.expiries[(st.db, src)]
            self._bump_version(dst_db, dst, writer=st, now=now)
            return encode_int(1)

        if cmd == "HDEL":
            if len(argv) < 3:
                return encode_error("ERR wrong number of arguments for 'hdel' command")
            key = argv[1]
            cur = self.dbs.get(st.db, {}).get(key)
            if cur is None:
                return encode_int(0)
            if not isinstance(cur, dict):
                return encode_error("WRONGTYPE Operation against a key holding the wrong kind of value")
            removed = 0
            for f in argv[2:]:
                if f in cur:
                    del cur[f]
                    self.hash_expiries.pop((st.db, key, f), None)
                    removed += 1
            if removed:
                self._bump_version(st.db, key, writer=st, now=now)
            return encode_int(removed)

        if cmd == "HGETALL":
            if len(argv) != 2:
                return encode_error("ERR wrong number of arguments for 'hgetall' command")
            key = argv[1]
            cur = self.dbs.get(st.db, {}).get(key)
            if cur is None:
                return encode_array([])
            if not isinstance(cur, dict):
                return encode_error("WRONGTYPE Operation against a key holding the wrong kind of value")
            items: List[bytes] = []
            for f, v in cur.items():
                exp = self.hash_expiries.get((st.db, key, f))
                if exp is not None and now >= exp:
                    continue
                items.append(encode_bulk(f))
                items.append(encode_bulk(v))
            return encode_array(items)

        if cmd == "HEXPIRE":
            # HEXPIRE key seconds [NX|XX|GT|LT] FIELDS numfields field [field ...]
            if len(argv) < 6:
                return encode_error("ERR wrong number of arguments for 'hexpire' command")
            key = argv[1]
            sec = int(argv[2])
            idx = 3
            while idx < len(argv) and argv[idx].decode("latin-1").upper() != "FIELDS":
                idx += 1
            if idx + 1 >= len(argv):
                return encode_error("ERR syntax error")
            nfields = int(argv[idx + 1])
            fields_list = argv[idx + 2 : idx + 2 + nfields]
            cur = self.dbs.get(st.db, {}).get(key)
            out_codes: List[bytes] = []
            for f in fields_list:
                if not isinstance(cur, dict) or f not in cur:
                    out_codes.append(encode_int(-2))
                elif sec <= 0:
                    del cur[f]
                    self.hash_expiries.pop((st.db, key, f), None)
                    out_codes.append(encode_int(2))
                else:
                    self.hash_expiries[(st.db, key, f)] = now + float(sec)
                    out_codes.append(encode_int(1))
            return encode_array(out_codes)

        if cmd == "HTTL":
            # HTTL key FIELDS numfields field [field ...]
            if len(argv) < 5:
                return encode_error("ERR wrong number of arguments for 'httl' command")
            key = argv[1]
            if argv[2].decode("latin-1").upper() != "FIELDS":
                return encode_error("ERR syntax error")
            nfields = int(argv[3])
            fields_list = argv[4 : 4 + nfields]
            cur = self.dbs.get(st.db, {}).get(key)
            out_ttls: List[bytes] = []
            for f in fields_list:
                if not isinstance(cur, dict) or f not in cur:
                    out_ttls.append(encode_int(-2))
                else:
                    exp = self.hash_expiries.get((st.db, key, f))
                    if exp is None:
                        out_ttls.append(encode_int(-1))
                    elif now >= exp:
                        out_ttls.append(encode_int(-2))
                    else:
                        out_ttls.append(encode_int(max(0, int(exp - now))))
            return encode_array(out_ttls)

        if cmd == "RPUSH":
            if len(argv) < 3:
                return encode_error("ERR wrong number of arguments for 'rpush' command")
            key = argv[1]
            dbmap = self.dbs.setdefault(st.db, {})
            cur = dbmap.get(key)
            if cur is None:
                cur = []
                dbmap[key] = cur
            elif not isinstance(cur, list):
                return encode_error("WRONGTYPE Operation against a key holding the wrong kind of value")
            for item in argv[2:]:
                cur.append(item)
            self._bump_version(st.db, key, writer=st, now=now)
            return encode_int(len(cur))

        if cmd in ("LPOP", "RPOP"):
            if len(argv) != 2:
                return encode_error(f"ERR wrong number of arguments for '{cmd.lower()}' command")
            key = argv[1]
            cur = self.dbs.get(st.db, {}).get(key)
            if cur is None or (isinstance(cur, list) and not cur):
                return b"$-1\r\n"
            if not isinstance(cur, list):
                return encode_error("WRONGTYPE Operation against a key holding the wrong kind of value")
            val = cur.pop(0) if cmd == "LPOP" else cur.pop()
            self._bump_version(st.db, key, writer=st, now=now)
            return encode_bulk(val)

        if cmd == "SADD":
            if len(argv) < 3:
                return encode_error("ERR wrong number of arguments for 'sadd' command")
            key = argv[1]
            dbmap = self.dbs.setdefault(st.db, {})
            cur = dbmap.get(key)
            if cur is None:
                cur = set()
                dbmap[key] = cur
            elif not isinstance(cur, set):
                return encode_error("WRONGTYPE Operation against a key holding the wrong kind of value")
            added = 0
            for m in argv[2:]:
                if m not in cur:
                    cur.add(m)
                    added += 1
            if added:
                self._bump_version(st.db, key, writer=st, now=now)
            return encode_int(added)

        if cmd == "SREM":
            if len(argv) < 3:
                return encode_error("ERR wrong number of arguments for 'srem' command")
            key = argv[1]
            cur = self.dbs.get(st.db, {}).get(key)
            if cur is None:
                return encode_int(0)
            if not isinstance(cur, set):
                return encode_error("WRONGTYPE Operation against a key holding the wrong kind of value")
            removed = 0
            for m in argv[2:]:
                if m in cur:
                    cur.remove(m)
                    removed += 1
            if removed:
                self._bump_version(st.db, key, writer=st, now=now)
            return encode_int(removed)

        if cmd == "SMEMBERS":
            key = argv[1]
            cur = self.dbs.get(st.db, {}).get(key)
            if cur is None:
                return encode_array([])
            if not isinstance(cur, set):
                return encode_error("WRONGTYPE Operation against a key holding the wrong kind of value")
            return encode_array([encode_bulk(m) for m in sorted(cur)])

        if cmd == "SISMEMBER":
            key, member = argv[1], argv[2]
            cur = self.dbs.get(st.db, {}).get(key)
            if cur is None:
                return encode_int(0)
            if not isinstance(cur, set):
                return encode_error("WRONGTYPE Operation against a key holding the wrong kind of value")
            return encode_int(1 if member in cur else 0)

        if cmd == "ZADD":
            if len(argv) < 4 or (len(argv) - 2) % 2 != 0:
                return encode_error("ERR wrong number of arguments for 'zadd' command")
            key = argv[1]
            dbmap = self.dbs.setdefault(st.db, {})
            cur = dbmap.get(key)
            if cur is None:
                cur = ("zset", {})
                dbmap[key] = cur
            elif not (isinstance(cur, tuple) and cur[0] == "zset"):
                return encode_error("WRONGTYPE Operation against a key holding the wrong kind of value")
            zmap = cur[1]
            added = 0
            for i in range(2, len(argv), 2):
                sc = float(argv[i])
                mem = argv[i + 1]
                if mem not in zmap:
                    added += 1
                zmap[mem] = sc
            self._bump_version(st.db, key, writer=st, now=now)
            return encode_int(added)

        if cmd == "ZREM":
            key = argv[1]
            cur = self.dbs.get(st.db, {}).get(key)
            if cur is None:
                return encode_int(0)
            if not (isinstance(cur, tuple) and cur[0] == "zset"):
                return encode_error("WRONGTYPE Operation against a key holding the wrong kind of value")
            removed = 0
            for m in argv[2:]:
                if m in cur[1]:
                    del cur[1][m]
                    removed += 1
            if removed:
                self._bump_version(st.db, key, writer=st, now=now)
            return encode_int(removed)

        if cmd == "ZSCORE":
            key, mem = argv[1], argv[2]
            cur = self.dbs.get(st.db, {}).get(key)
            if cur is None:
                return b"$-1\r\n"
            if not (isinstance(cur, tuple) and cur[0] == "zset"):
                return encode_error("WRONGTYPE Operation against a key holding the wrong kind of value")
            sc = cur[1].get(mem)
            return b"$-1\r\n" if sc is None else encode_bulk(f"{sc:g}".encode("ascii"))

        if cmd == "ZRANGE":
            key = argv[1]
            start, stop = int(argv[2]), int(argv[3])
            withscores = len(argv) >= 5 and argv[4].decode("latin-1").upper() == "WITHSCORES"
            cur = self.dbs.get(st.db, {}).get(key)
            if cur is None:
                return encode_array([])
            if not (isinstance(cur, tuple) and cur[0] == "zset"):
                return encode_error("WRONGTYPE Operation against a key holding the wrong kind of value")
            ordered = sorted(cur[1].items(), key=lambda kv: (kv[1], kv[0]))
            n = len(ordered)
            if start < 0:
                start = max(0, n + start)
            if stop < 0:
                stop = n + stop
            sliced = [] if (start > stop or start >= n or stop < 0) else ordered[start : min(n, stop + 1)]
            out_z: List[bytes] = []
            for m, sc in sliced:
                if withscores and st.resp_version == 3:
                    out_z.append(encode_array([encode_bulk(m), f",{sc:g}\r\n".encode("ascii")]))
                else:
                    out_z.append(encode_bulk(m))
                    if withscores:
                        out_z.append(encode_bulk(f"{sc:g}".encode("ascii")))
            return encode_array(out_z)

        if cmd in ("SCAN", "HSCAN", "SSCAN", "ZSCAN"):
            pat = b"*"
            type_filter: Optional[str] = None
            i = 2 if cmd == "SCAN" else 3
            while i < len(argv):
                opt = argv[i].decode("latin-1").upper()
                if opt == "MATCH" and i + 1 < len(argv):
                    pat = argv[i + 1]
                    i += 2
                elif opt == "COUNT" and i + 1 < len(argv):
                    i += 2
                elif opt == "TYPE" and i + 1 < len(argv):
                    type_filter = argv[i + 1].decode("latin-1").lower()
                    i += 2
                else:
                    i += 1
            if cmd == "SCAN":
                dbmap = self.dbs.get(st.db, {})
                for k in list(dbmap.keys()):
                    self._expire_if_needed(st.db, k)
                keys_m = []
                for k in sorted(dbmap.keys()):
                    if not self._glob_match(pat, k):
                        continue
                    if type_filter is not None and self._val_type_name(dbmap[k]) != type_filter:
                        continue
                    keys_m.append(encode_bulk(k))
                return encode_array([encode_bulk(b"0"), encode_array(keys_m)])
            key = argv[1]
            cur = self.dbs.get(st.db, {}).get(key)
            if cmd == "HSCAN":
                items_h: List[bytes] = []
                if isinstance(cur, dict):
                    for f, v in sorted(cur.items()):
                        if self._glob_match(pat, f):
                            items_h.append(encode_bulk(f))
                            items_h.append(encode_bulk(v))
                return encode_array([encode_bulk(b"0"), encode_array(items_h)])
            if cmd == "SSCAN":
                items_s: List[bytes] = []
                if isinstance(cur, set):
                    for m in sorted(cur):
                        if self._glob_match(pat, m):
                            items_s.append(encode_bulk(m))
                return encode_array([encode_bulk(b"0"), encode_array(items_s)])
            items_zs: List[bytes] = []
            if isinstance(cur, tuple) and cur[0] == "zset":
                for m, sc in sorted(cur[1].items(), key=lambda kv: (kv[1], kv[0])):
                    if self._glob_match(pat, m):
                        items_zs.append(encode_bulk(m))
                        items_zs.append(encode_bulk(f"{sc:g}".encode("ascii")))
            return encode_array([encode_bulk(b"0"), encode_array(items_zs)])

        if cmd == "GEOADD":
            if len(argv) < 5 or (len(argv) - 2) % 3 != 0:
                return encode_error("ERR wrong number of arguments for 'geoadd' command")
            key = argv[1]
            gmap = self.geo_points.setdefault((st.db, key), {})
            self.dbs.setdefault(st.db, {})[key] = ("geo", gmap)
            added = 0
            for i in range(2, len(argv), 3):
                lon, lat, mem = float(argv[i]), float(argv[i + 1]), argv[i + 2]
                if mem not in gmap:
                    added += 1
                gmap[mem] = (lon, lat)
            self._bump_version(st.db, key, writer=st, now=now)
            return encode_int(added)

        if cmd == "GEOPOS":
            key = argv[1]
            gmap = self.geo_points.get((st.db, key), {})
            res_p: List[bytes] = []
            for mem in argv[2:]:
                pt = gmap.get(mem)
                if pt is None:
                    res_p.append(b"*-1\r\n")
                else:
                    res_p.append(encode_array([
                        encode_bulk(f"{pt[0]:.6f}".encode("ascii")),
                        encode_bulk(f"{pt[1]:.6f}".encode("ascii")),
                    ]))
            return encode_array(res_p)

        if cmd == "GEODIST":
            import math
            key, m1, m2 = argv[1], argv[2], argv[3]
            unit = argv[4].decode("latin-1").lower() if len(argv) >= 5 else "m"
            gmap = self.geo_points.get((st.db, key), {})
            p1, p2 = gmap.get(m1), gmap.get(m2)
            if p1 is None or p2 is None:
                return b"$-1\r\n"
            r = 6372797.560856
            dlon = math.radians(p2[0] - p1[0])
            dlat = math.radians(p2[1] - p1[1])
            a = math.sin(dlat / 2) ** 2 + math.cos(math.radians(p1[1])) * math.cos(math.radians(p2[1])) * math.sin(dlon / 2) ** 2
            dist_m = 2.0 * r * math.asin(min(1.0, math.sqrt(a)))
            scale = {"m": 1.0, "km": 1000.0, "mi": 1609.34, "ft": 0.3048}.get(unit, 1.0)
            return encode_bulk(f"{dist_m / scale:.4f}".encode("ascii"))

        if cmd == "GEOSEARCH":
            import math
            key = argv[1]
            gmap = self.geo_points.get((st.db, key), {})
            cx = cy = radius_m = 0.0
            i = 2
            while i < len(argv):
                tok = argv[i].decode("latin-1").upper()
                if tok == "FROMLONLAT" and i + 2 < len(argv):
                    cx, cy = float(argv[i + 1]), float(argv[i + 2])
                    i += 3
                elif tok == "FROMMEMBER" and i + 1 < len(argv):
                    pt = gmap.get(argv[i + 1])
                    if pt is None:
                        return encode_array([])
                    cx, cy = pt
                    i += 2
                elif tok == "BYRADIUS" and i + 2 < len(argv):
                    val_r = float(argv[i + 1])
                    u = argv[i + 2].decode("latin-1").lower()
                    scale = {"m": 1.0, "km": 1000.0, "mi": 1609.34, "ft": 0.3048}.get(u, 1.0)
                    radius_m = val_r * scale
                    i += 3
                else:
                    i += 1
            r = 6372797.560856
            matched: List[Tuple[float, bytes]] = []
            for mem, (lon, lat) in gmap.items():
                dlon = math.radians(lon - cx)
                dlat = math.radians(lat - cy)
                a = math.sin(dlat / 2) ** 2 + math.cos(math.radians(cy)) * math.cos(math.radians(lat)) * math.sin(dlon / 2) ** 2
                d = 2.0 * r * math.asin(min(1.0, math.sqrt(a)))
                if d <= radius_m:
                    matched.append((d, mem))
            matched.sort()
            return encode_array([encode_bulk(m) for _, m in matched])

        if cmd == "PFADD":
            key = argv[1]
            s = self.hll_sets.setdefault((st.db, key), set())
            self.dbs.setdefault(st.db, {})[key] = ("hll", s)
            changed = 0
            for elem in argv[2:]:
                if elem not in s:
                    s.add(elem)
                    changed = 1
            if changed:
                self._bump_version(st.db, key, writer=st, now=now)
            return encode_int(changed)

        if cmd == "PFCOUNT":
            union: set[bytes] = set()
            for key in argv[1:]:
                union.update(self.hll_sets.get((st.db, key), set()))
            return encode_int(len(union))

        if cmd == "PFMERGE":
            dest = argv[1]
            merged: set[bytes] = set(self.hll_sets.get((st.db, dest), set()))
            for src in argv[2:]:
                merged.update(self.hll_sets.get((st.db, src), set()))
            self.hll_sets[(st.db, dest)] = merged
            self.dbs.setdefault(st.db, {})[dest] = ("hll", merged)
            self._bump_version(st.db, dest, writer=st, now=now)
            return encode_simple("OK")

        if cmd == "SETBIT":
            key, offset, bit = argv[1], int(argv[2]), int(argv[3])
            if offset < 0 or bit not in (0, 1):
                return encode_error("ERR bit or offset out of range")
            dbmap = self.dbs.setdefault(st.db, {})
            raw = bytearray(dbmap.get(key, b"") if isinstance(dbmap.get(key), bytes) else b"")
            byte_i, bit_i = offset // 8, 7 - (offset % 8)
            if byte_i >= len(raw):
                raw.extend(b"\x00" * (byte_i + 1 - len(raw)))
            old = (raw[byte_i] >> bit_i) & 1
            if bit:
                raw[byte_i] |= (1 << bit_i)
            else:
                raw[byte_i] &= ~(1 << bit_i)
            dbmap[key] = bytes(raw)
            self._bump_version(st.db, key, writer=st, now=now)
            return encode_int(old)

        if cmd == "GETBIT":
            key, offset = argv[1], int(argv[2])
            raw = self.dbs.get(st.db, {}).get(key)
            if not isinstance(raw, bytes) or offset < 0 or (offset // 8) >= len(raw):
                return encode_int(0)
            return encode_int((raw[offset // 8] >> (7 - (offset % 8))) & 1)

        if cmd == "BITCOUNT":
            key = argv[1]
            raw = self.dbs.get(st.db, {}).get(key)
            if not isinstance(raw, bytes):
                return encode_int(0)
            if len(argv) >= 4:
                s, e = int(argv[2]), int(argv[3])
                n = len(raw)
                if s < 0: s = max(0, n + s)
                if e < 0: e = n + e
                raw = b"" if (s > e or s >= n or e < 0) else raw[s : min(n, e + 1)]
            return encode_int(sum(bin(b).count("1") for b in raw))

        if cmd == "BITOP":
            op = argv[1].decode("latin-1").upper()
            dest = argv[2]
            srcs = [self.dbs.get(st.db, {}).get(k, b"") for k in argv[3:]]
            srcs = [x if isinstance(x, bytes) else b"" for x in srcs]
            max_len = max((len(x) for x in srcs), default=0)
            out_b = bytearray(max_len)
            if op == "NOT" and srcs:
                for i in range(max_len):
                    out_b[i] = (~srcs[0][i]) & 0xFF
            elif srcs:
                for i in range(max_len):
                    acc = srcs[0][i] if i < len(srcs[0]) else 0
                    for s in srcs[1:]:
                        v = s[i] if i < len(s) else 0
                        if op == "AND": acc &= v
                        elif op == "OR": acc |= v
                        elif op == "XOR": acc ^= v
                    out_b[i] = acc
            self.dbs.setdefault(st.db, {})[dest] = bytes(out_b)
            self._bump_version(st.db, dest, writer=st, now=now)
            return encode_int(max_len)

        if cmd == "BITPOS":
            key, target_bit = argv[1], int(argv[2])
            raw = self.dbs.get(st.db, {}).get(key)
            if not isinstance(raw, bytes) or not raw:
                return encode_int(-1 if target_bit == 1 else 0)
            for bi, b in enumerate(raw):
                for bit_pos in range(8):
                    if ((b >> (7 - bit_pos)) & 1) == target_bit:
                        return encode_int(bi * 8 + bit_pos)
            return encode_int(-1 if target_bit == 1 else len(raw) * 8)

        if cmd == "SCRIPT":
            import hashlib
            sub = argv[1].decode("latin-1").upper() if len(argv) >= 2 else ""
            if sub == "LOAD" and len(argv) >= 3:
                sha = hashlib.sha1(argv[2]).hexdigest().encode("ascii")
                self.scripts[sha] = argv[2]
                return encode_bulk(sha)
            return encode_simple("OK")

        if cmd == "EVALSHA":
            sha = argv[1]
            if sha not in self.scripts:
                return encode_error("NOSCRIPT No matching script. Please use EVAL.")
            nkeys = int(argv[2])
            keys = argv[3 : 3 + nkeys]
            sargs = argv[3 + nkeys :]
            if keys:
                return encode_bulk(keys[0])
            if sargs:
                return encode_bulk(sargs[0])
            return encode_bulk(sha)

        if cmd == "FUNCTION":
            sub = argv[1].decode("latin-1").upper() if len(argv) >= 2 else ""
            if sub == "LOAD":
                code = argv[-1]
                # Extract library name from `#!lua name=<lib>` header or default
                lib = b"mylib"
                for tok in code.splitlines()[0].split():
                    if tok.startswith(b"name="):
                        lib = tok[5:]
                self.functions[lib] = code
                return encode_bulk(lib)
            if sub == "DELETE" and len(argv) >= 3:
                self.functions.pop(argv[2], None)
                return encode_simple("OK")
            if sub == "LIST":
                out_f = []
                for lib in sorted(self.functions.keys()):
                    out_f.append(encode_array([encode_bulk(b"library_name"), encode_bulk(lib)]))
                return encode_array(out_f)
            return encode_error("ERR unknown FUNCTION subcommand")

        if cmd in ("FCALL", "FCALL_RO"):
            fn_name = argv[1]
            nkeys = int(argv[2])
            keys = argv[3 : 3 + nkeys]
            fargs = argv[3 + nkeys :]
            if not self.functions:
                return encode_error("ERR Function not found")
            return encode_bulk(fargs[0] if fargs else (keys[0] if keys else fn_name))

        if cmd == "XADD":
            key = argv[1]
            eid = argv[2]
            stream = self.streams.setdefault((st.db, key), [])
            self.dbs.setdefault(st.db, {})[key] = ("stream", stream)
            if eid == b"*":
                eid = f"{int(time.time() * 1000)}-{len(stream)}".encode("ascii")
            pairs: List[Tuple[bytes, bytes]] = []
            for i in range(3, len(argv) - 1, 2):
                pairs.append((argv[i], argv[i + 1]))
            stream.append((eid, pairs))
            self._bump_version(st.db, key, writer=st, now=now)
            return encode_bulk(eid)

        if cmd == "XGROUP":
            sub = argv[1].decode("latin-1").upper() if len(argv) >= 2 else ""
            if sub == "CREATE" and len(argv) >= 5:
                key, group, start_id = argv[2], argv[3], argv[4]
                self.streams.setdefault((st.db, key), [])
                self.dbs.setdefault(st.db, {})[key] = ("stream", self.streams[(st.db, key)])
                self.stream_groups[(st.db, key, group)] = {"last_idx": 0 if start_id in (b"0", b"0-0") else len(self.streams[(st.db, key)]), "pending": {}}
                return encode_simple("OK")
            return encode_simple("OK")

        if cmd == "XREADGROUP":
            # XREADGROUP GROUP group consumer [COUNT n] STREAMS key id
            group, consumer = argv[2], argv[3]
            s_idx = next(i for i, a in enumerate(argv) if a.decode("latin-1").upper() == "STREAMS")
            key = argv[s_idx + 1]
            g = self.stream_groups.get((st.db, key, group))
            if g is None:
                return encode_error("NOGROUP No such key or consumer group")
            stream = self.streams.get((st.db, key), [])
            new_entries = stream[g["last_idx"] :]
            g["last_idx"] = len(stream)
            if not new_entries:
                return b"*-1\r\n"
            enc_entries = []
            for eid, pairs in new_entries:
                g["pending"][eid] = consumer
                flat: List[bytes] = []
                for k, v in pairs:
                    flat.append(encode_bulk(k))
                    flat.append(encode_bulk(v))
                enc_entries.append(encode_array([encode_bulk(eid), encode_array(flat)]))
            return encode_array([encode_array([encode_bulk(key), encode_array(enc_entries)])])

        if cmd == "XACK":
            key, group = argv[1], argv[2]
            g = self.stream_groups.get((st.db, key, group))
            if g is None:
                return encode_int(0)
            acked = 0
            for eid in argv[3:]:
                if eid in g["pending"]:
                    del g["pending"][eid]
                    acked += 1
            return encode_int(acked)

        if cmd == "XPENDING":
            key, group = argv[1], argv[2]
            g = self.stream_groups.get((st.db, key, group))
            if g is None or not g["pending"]:
                return encode_array([encode_int(0), b"$-1\r\n", b"$-1\r\n", b"*-1\r\n"])
            ids = sorted(g["pending"].keys())
            return encode_array([encode_int(len(ids)), encode_bulk(ids[0]), encode_bulk(ids[-1]), encode_array([])])

        if cmd == "XAUTOCLAIM":
            key, group, consumer = argv[1], argv[2], argv[3]
            g = self.stream_groups.get((st.db, key, group))
            if g is None:
                return encode_error("NOGROUP No such key or consumer group")
            stream_map = {eid: pairs for eid, pairs in self.streams.get((st.db, key), [])}
            claimed = []
            for eid in list(g["pending"].keys()):
                g["pending"][eid] = consumer
                flat: List[bytes] = []
                for k, v in stream_map.get(eid, []):
                    flat.append(encode_bulk(k))
                    flat.append(encode_bulk(v))
                claimed.append(encode_array([encode_bulk(eid), encode_array(flat)]))
            return encode_array([encode_bulk(b"0-0"), encode_array(claimed), encode_array([])])

        if cmd == "ACL":
            sub = argv[1].decode("latin-1").upper() if len(argv) >= 2 else ""
            if sub == "WHOAMI":
                return encode_bulk(self.require_auth_user or b"default")
            if sub == "LIST":
                return encode_array([encode_bulk(b"user default on nopass ~* &* +@all")])
            return encode_simple("OK")

        return encode_error(f"ERR unknown command '{cmd}'")

    def _publish_locked(self, ch: bytes, payload: bytes, now: float) -> int:
        delivered = 0
        for other in list(self._conns.values()):
            if other.closed:
                continue
            if ch in other.subscribed_channels:
                frame = [encode_bulk(b"message"), encode_bulk(ch), encode_bulk(payload)]
                other.queue_out(encode_push(frame) if other.resp_version == 3 else encode_array(frame))
                self._update_interest(other, now)
                delivered += 1
            for pat in other.subscribed_patterns:
                if self._glob_match(pat, ch):
                    frame = [encode_bulk(b"pmessage"), encode_bulk(pat), encode_bulk(ch), encode_bulk(payload)]
                    other.queue_out(encode_push(frame) if other.resp_version == 3 else encode_array(frame))
                    self._update_interest(other, now)
                    delivered += 1
        return delivered

    @staticmethod
    def _val_type_name(val: Any) -> str:
        if isinstance(val, bytes):
            return "string"
        if isinstance(val, dict):
            return "hash"
        if isinstance(val, list):
            return "list"
        if isinstance(val, set):
            return "set"
        if isinstance(val, tuple) and val:
            if val[0] in ("zset", "geo"):
                return "zset"
            if val[0] == "stream":
                return "stream"
        return "string"

    @staticmethod
    def _glob_match(pat: bytes, text: bytes) -> bool:
        import re
        p = pat.decode("latin-1")
        t = text.decode("latin-1")
        out = []
        i = 0
        n = len(p)
        while i < n:
            ch = p[i]
            if ch == "\\" and i + 1 < n:
                out.append(re.escape(p[i + 1]))
                i += 2
            elif ch == "*":
                out.append(".*")
                i += 1
            elif ch == "?":
                out.append(".")
                i += 1
            elif ch == "[":
                j = i + 1
                if j < n and p[j] == "^":
                    j += 1
                while j < n and p[j] != "]":
                    j += 1
                if j < n:
                    out.append(p[i : j + 1])
                    i = j + 1
                else:
                    out.append(re.escape(ch))
                    i += 1
            else:
                out.append(re.escape(ch))
                i += 1
        return re.fullmatch("".join(out), t, re.DOTALL) is not None

    def _handle_fake_control(self, st: _ConnState, argv: List[bytes], now: float) -> None:
        if len(argv) < 2:
            st.queue_out(encode_error("ERR FAKE requires a subcommand"))
            return
        sub = argv[1].decode("latin-1").upper()

        if sub == "RESET":
            self.reset()
            st.queue_out(encode_simple("OK"))
            return

        if sub == "CLEAR_LOG":
            self.command_log.clear()
            st.queue_out(encode_simple("OK"))
            return

        if sub == "CLEAR_FAULTS":
            self.faults.clear()
            st.queue_out(encode_simple("OK"))
            return

        if sub == "COUNT":
            target = argv[2].decode("latin-1").upper() if len(argv) >= 3 else "*"
            if target == "*":
                cnt = len(self.command_log)
            else:
                tb = target.encode("ascii")
                cnt = sum(1 for e in self.command_log if e["argv"] and e["argv"][0].upper() == tb)
            st.queue_out(encode_int(cnt))
            return

        if sub == "LOG":
            items = []
            for e in self.command_log:
                items.append(encode_array([encode_bulk(a) for a in e["argv"]]))
            st.queue_out(encode_array(items))
            return

        if sub == "APPLY_AND_DROP":
            target = argv[2].decode("latin-1").upper() if len(argv) >= 3 else "*"
            cnt = int(argv[3]) if len(argv) >= 4 else 1
            self.faults.append(FaultRule(kind="apply_and_drop", cmd=target, remaining=cnt))
            st.queue_out(encode_simple("OK"))
            return

        if sub == "DROP_NEXT":
            target = argv[2].decode("latin-1").upper() if len(argv) >= 3 else "*"
            cnt = int(argv[3]) if len(argv) >= 4 else 1
            self.faults.append(FaultRule(kind="drop_next", cmd=target, remaining=cnt))
            st.queue_out(encode_simple("OK"))
            return

        if sub == "STALL_READ":
            ms = int(argv[2]) if len(argv) >= 3 else 1000
            # Stall this connection immediately AFTER flushing +OK
            st.stall_after_flush_ms = ms
            st.queue_out(encode_simple("OK"))
            return

        if sub == "STALL_NEXT_CONN":
            ms = int(argv[2]) if len(argv) >= 3 else 1000
            self.next_conn_stall_ms = ms
            st.queue_out(encode_simple("OK"))
            return

        if sub == "DELAY_REPLY":
            ms = int(argv[2]) if len(argv) >= 3 else 500
            target = argv[3].decode("latin-1").upper() if len(argv) >= 4 else "*"
            cnt = int(argv[4]) if len(argv) >= 5 else 1
            self.faults.append(FaultRule(kind="delay_reply", cmd=target, delay_ms=ms, remaining=cnt))
            st.queue_out(encode_simple("OK"))
            return

        if sub == "RAW_REPLY":
            raw = argv[2] if len(argv) >= 3 else b""
            target = argv[3].decode("latin-1").upper() if len(argv) >= 4 else "*"
            close_after = len(argv) >= 5 and argv[4].decode("latin-1").upper() == "CLOSE"
            self.faults.append(FaultRule(kind="raw_reply", cmd=target, raw_bytes=raw, close_after=close_after))
            st.queue_out(encode_simple("OK"))
            return

        if sub == "RAW_REPLY_HEX":
            raw = binascii.unhexlify(argv[2]) if len(argv) >= 3 else b""
            target = argv[3].decode("latin-1").upper() if len(argv) >= 4 else "*"
            close_after = len(argv) >= 5 and argv[4].decode("latin-1").upper() == "CLOSE"
            self.faults.append(FaultRule(kind="raw_reply", cmd=target, raw_bytes=raw, close_after=close_after))
            st.queue_out(encode_simple("OK"))
            return

        if sub == "PARTIAL_REPLY":
            part1 = argv[2] if len(argv) >= 3 else b""
            ms = int(argv[3]) if len(argv) >= 4 else 500
            part2 = argv[4] if len(argv) >= 5 else b""
            target = argv[5].decode("latin-1").upper() if len(argv) >= 6 else "*"
            self.faults.append(
                FaultRule(kind="partial_reply", cmd=target, raw_bytes=part1, delay_ms=ms, part2_bytes=part2)
            )
            st.queue_out(encode_simple("OK"))
            return

        if sub == "PUBSUB_MSG_BEFORE_ACK":
            ch = argv[2] if len(argv) >= 3 else b"ch"
            payload = argv[3] if len(argv) >= 4 else b"early"
            target = argv[4].decode("latin-1").upper() if len(argv) >= 5 else "SUBSCRIBE"
            self.faults.append(
                FaultRule(kind="pubsub_msg_before_ack", cmd=target, channel=ch, payload=payload)
            )
            st.queue_out(encode_simple("OK"))
            return

        if sub == "EXECABORT_NEXT":
            self.faults.append(FaultRule(kind="execabort", cmd="EXEC", remaining=1))
            st.queue_out(encode_simple("OK"))
            return

        if sub == "REQUIRE_AUTH":
            if len(argv) == 2:
                self.require_auth_user = None
                self.require_auth_pass = None
            elif len(argv) == 3:
                self.require_auth_user = None
                self.require_auth_pass = argv[2]
            else:
                self.require_auth_user = argv[2]
                self.require_auth_pass = argv[3]
            st.queue_out(encode_simple("OK"))
            return

        if sub == "REDIRECT":
            # FAKE REDIRECT <err_str> [cmd] [count]
            err_str = argv[2].decode("latin-1") if len(argv) >= 3 else "TRYAGAIN try again"
            target = argv[3].decode("latin-1").upper() if len(argv) >= 4 else "*"
            cnt = int(argv[4]) if len(argv) >= 5 else 1
            self.faults.append(FaultRule(kind="redirect", cmd=target, remaining=cnt, extra={"err": err_str}))
            st.queue_out(encode_simple("OK"))
            return

        if sub == "CLUSTER_SLOTS_ERROR":
            err_str = argv[2].decode("latin-1") if len(argv) >= 3 else "LOADING Valkey is loading the dataset in memory"
            cnt = int(argv[3]) if len(argv) >= 4 else 1
            self.faults.append(FaultRule(kind="cluster_slots_error", cmd="CLUSTER", remaining=cnt, extra={"err": err_str}))
            st.queue_out(encode_simple("OK"))
            return

        if sub == "SET_CLUSTER_SLOTS":
            # FAKE SET_CLUSTER_SLOTS start end host port [start end host port ...]
            # host == "__NULL__" encodes a nil bulk string; "" encodes empty string
            table: List[Tuple[int, int, Optional[bytes], int]] = []
            i = 2
            while i + 3 < len(argv):
                s = int(argv[i])
                e = int(argv[i + 1])
                h = None if argv[i + 2] == b"__NULL__" else argv[i + 2]
                p = int(argv[i + 3])
                table.append((s, e, h, p))
                i += 4
            self.cluster_slots_table = table
            st.queue_out(encode_simple("OK"))
            return

        if sub == "SET_SENTINEL_MASTER":
            # FAKE SET_SENTINEL_MASTER <name> <host> <port>
            if len(argv) >= 5:
                self.sentinel_masters[argv[2]] = (argv[3], int(argv[4]))
            st.queue_out(encode_simple("OK"))
            return

        if sub == "SET_SENTINEL_REPLICAS":
            # FAKE SET_SENTINEL_REPLICAS <name> [host port flags ...]
            if len(argv) >= 3:
                reps: List[Tuple[bytes, int, bytes]] = []
                i = 3
                while i + 2 < len(argv):
                    reps.append((argv[i], int(argv[i + 1]), argv[i + 2]))
                    i += 3
                self.sentinel_replicas[argv[2]] = reps
            st.queue_out(encode_simple("OK"))
            return

        if sub == "SWITCH_MASTER":
            # FAKE SWITCH_MASTER <name> <new_host> <new_port>
            if len(argv) >= 5:
                name = argv[2]
                old = self.sentinel_masters.get(name, (b"127.0.0.1", 0))
                new_h, new_p = argv[3], int(argv[4])
                self.sentinel_masters[name] = (new_h, new_p)
                payload = (
                    name
                    + b" "
                    + old[0]
                    + b" "
                    + str(old[1]).encode("ascii")
                    + b" "
                    + new_h
                    + b" "
                    + str(new_p).encode("ascii")
                )
                delivered = self._publish_locked(b"+switch-master", payload, now)
                st.queue_out(encode_int(delivered))
                return
            st.queue_out(encode_error("ERR FAKE SWITCH_MASTER requires name new_host new_port"))
            return

        if sub == "SET_CLUSTER_SLOT_REPLICAS":
            # FAKE SET_CLUSTER_SLOT_REPLICAS start end [host port ...]
            if len(argv) >= 4:
                s, e = int(argv[2]), int(argv[3])
                reps_c: List[Tuple[bytes, int]] = []
                i = 4
                while i + 1 < len(argv):
                    reps_c.append((argv[i], int(argv[i + 1])))
                    i += 2
                self.cluster_slot_replicas[(s, e)] = reps_c
            st.queue_out(encode_simple("OK"))
            return

        if sub == "SET_REPLICA":
            # FAKE SET_REPLICA OFF | FAKE SET_REPLICA <master_host> <master_port>
            if len(argv) >= 3 and argv[2].decode("latin-1").upper() == "OFF":
                self.replica_of = None
            elif len(argv) >= 4:
                self.replica_of = (argv[2], int(argv[3]))
            st.queue_out(encode_simple("OK"))
            return

        if sub == "SET_INFO_REPLICAS":
            # FAKE SET_INFO_REPLICAS [host port ...]
            ireps: List[Tuple[bytes, int]] = []
            i = 2
            while i + 1 < len(argv):
                ireps.append((argv[i], int(argv[i + 1])))
                i += 2
            self.info_replicas = ireps
            st.queue_out(encode_simple("OK"))
            return

        if sub == "ASKING_COUNT":
            st.queue_out(encode_int(self.last_asking_seen))
            return

        if sub == "CONN_COUNT":
            st.queue_out(encode_int(len(self._conns)))
            return

        if sub == "DROP_TRACKING":
            dropped = 0
            for other in list(self._conns.values()):
                if not other.closed and other.tracking_enabled and other.conn_id != st.conn_id:
                    self._close_conn(other)
                    dropped += 1
            st.queue_out(encode_int(dropped))
            return

        st.queue_out(encode_error(f"ERR unknown FAKE subcommand '{sub}'"))


def main() -> int:
    parser = argparse.ArgumentParser(description="Zettuce scripted fake RESP2/RESP3 server")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=0)
    parser.add_argument("--unix", default=None)
    parser.add_argument("--backlog", type=int, default=128)
    parser.add_argument("--require-auth", default=None, help="password or user:password")
    parser.add_argument("--tls-cert", default=None, help="server TLS certificate PEM")
    parser.add_argument("--tls-key", default=None, help="server TLS private key PEM")
    parser.add_argument("--tls-ca", default=None, help="CA cert PEM to require mTLS client certs")
    parser.add_argument("--tls-min-version", default=None, choices=["1.2", "1.3"])
    args = parser.parse_args()

    srv = FakeRespServer(
        host=args.host,
        port=args.port,
        unix_path=args.unix,
        backlog=args.backlog,
        tls_cert=args.tls_cert,
        tls_key=args.tls_key,
        tls_ca=args.tls_ca,
        tls_min_version=args.tls_min_version,
    )
    if args.require_auth is not None:
        if ":" in args.require_auth:
            u, p = args.require_auth.split(":", 1)
            srv.set_require_auth(p.encode("utf-8"), u.encode("utf-8"))
        else:
            srv.set_require_auth(args.require_auth.encode("utf-8"))

    bound_host, bound_port = srv.start()
    if args.unix:
        print(f"FAKE_RESP_SERVER_READY unix {bound_host}", flush=True)
    else:
        print(f"FAKE_RESP_SERVER_READY {bound_host} {bound_port}", flush=True)

    stop_flag = threading.Event()

    def _on_sig(_signum: int, _frame: Any) -> None:
        stop_flag.set()

    signal.signal(signal.SIGTERM, _on_sig)
    signal.signal(signal.SIGINT, _on_sig)

    try:
        while not stop_flag.is_set():
            stop_flag.wait(0.2)
    finally:
        srv.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
