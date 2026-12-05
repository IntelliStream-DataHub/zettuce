"""Unit and live RDMA integration tests for the Python valkey_rdma package."""

from __future__ import annotations

import asyncio
from concurrent.futures import ThreadPoolExecutor
import os
from pathlib import Path
import subprocess
import time
import unittest

import zettuce as zt


def _find_mock_server() -> Path | None:
    p = Path(__file__).resolve().parents[2] / "zettuce-c" / "build" / "rdma_mock_valkey_server"
    return p if p.exists() and os.access(p, os.X_OK) else None


def _detect_rdma_ip() -> str | None:
    skip = os.environ.get("VALKEY_RDMA_SKIP", "").strip()
    if skip and skip != "0":
        return None
    env_host = os.environ.get("VALKEY_RDMA_HOST", "").strip()
    if env_host:
        if env_host.lower() in ("none", "skip"):
            return None
        return env_host
    if not Path("/dev/infiniband/rdma_cm").exists():
        return None
    ib_class = Path("/sys/class/infiniband")
    if not ib_class.is_dir():
        return None
    for dev in sorted(ib_class.iterdir()):
        ports_dir = dev / "ports"
        if not ports_dir.is_dir():
            continue
        for port_dir in sorted(ports_dir.iterdir()):
            state_file = port_dir / "state"
            if not state_file.is_file() or not state_file.read_text().strip().startswith("4:"):
                continue
            ndevs = port_dir / "gid_attrs" / "ndevs"
            if not ndevs.is_dir():
                continue
            for gid in sorted(ndevs.iterdir()):
                try:
                    iface = gid.read_text().strip()
                except OSError:
                    continue
                if not iface:
                    continue
                try:
                    out = subprocess.check_output(
                        ["ip", "-4", "-o", "addr", "show", "dev", iface],
                        text=True,
                        stderr=subprocess.DEVNULL,
                    )
                except (subprocess.CalledProcessError, FileNotFoundError):
                    continue
                for tok in out.split():
                    if "/" in tok and tok.split("/")[0].count(".") == 3:
                        return tok.split("/")[0]
    return None


def _start_mock_server(bin_path: Path, host: str, port: int, *extra: str) -> subprocess.Popen:
    proc = subprocess.Popen(
        [str(bin_path), host, str(port), *extra],
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )
    assert proc.stdout is not None
    line = proc.stdout.readline()
    if "RDMA_VALKEY_SERVER_READY" not in line:
        proc.kill()
        raise RuntimeError(f"Mock RDMA server failed on port {port}: {line!r}")
    return proc


def _stop_proc(proc: subprocess.Popen | None) -> None:
    if proc is None:
        return
    proc.terminate()
    try:
        proc.wait(timeout=3)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait()
    if proc.stdout is not None:
        proc.stdout.close()


class UnitTests(unittest.TestCase):
    def test_crc16_key_slot(self) -> None:
        self.assertEqual(zt.key_slot("foo"), 12182)
        self.assertEqual(zt.key_slot(b"foo"), 12182)
        self.assertEqual(zt.key_slot("user:{42}:profile"), zt.key_slot("user:{42}:orders"))
        self.assertNotEqual(zt.key_slot("foo{}bar"), zt.key_slot(""))

    def test_options_presets(self) -> None:
        self.assertFalse(zt.RdmaOptions.defaults().busy_poll)
        self.assertTrue(zt.RdmaOptions.low_latency().busy_poll)


class Phase2RetriesAndTransactionsTests(unittest.TestCase):
    def setUp(self) -> None:
        import sys
        tests_dir = str(Path(__file__).resolve().parents[2] / "tests")
        if tests_dir not in sys.path:
            sys.path.insert(0, tests_dir)
        from fake_resp_server import FakeRespServer, FaultRule
        self._FaultRule = FaultRule
        self.srv = FakeRespServer()
        self.host, self.port = self.srv.start()

    def tearDown(self) -> None:
        self.srv.stop()

    def test_rt1_retry_policy_single_apply(self) -> None:
        FaultRule = self._FaultRule
        for pol in (zt.RETRY_SAFE_ONLY, zt.RETRY_NONE):
            self.srv.reset()
            opts = zt.RdmaOptions(transport=zt.TRANSPORT_TCP, retry_policy=pol, io_timeout_ms=250)
            with zt.ValkeyRdmaConnection(self.host, self.port, opts) as c:
                self.srv.add_fault(FaultRule(kind="apply_and_drop", cmd="INCR"))
                with self.assertRaises(zt.RdmaError):
                    c.incr("rt1:incr")
                self.assertEqual(self.srv.get_db_value(b"rt1:incr"), b"1")

                self.srv.add_fault(FaultRule(kind="apply_and_drop", cmd="LPUSH"))
                with self.assertRaises(zt.RdmaError):
                    c.lpush("rt1:list", "x")
                self.assertEqual(self.srv.get_db_value(b"rt1:list"), [b"x"])

                self.srv.add_fault(FaultRule(kind="apply_and_drop", cmd="HSET"))
                with self.assertRaises(zt.RdmaError):
                    c.hset("rt1:h", "f", "v")
                self.assertEqual(self.srv.count_command("HSET"), 1)

                if pol == zt.RETRY_SAFE_ONLY:
                    self.srv.add_fault(FaultRule(kind="apply_and_drop", cmd="HGET"))
                    self.assertEqual(c.hget("rt1:h", "f"), "v")

                # Late reply after timeout
                self.srv.add_fault(FaultRule(kind="delay_reply", cmd="LPUSH", delay_ms=600))
                with self.assertRaises(zt.RdmaError):
                    c.lpush("rt1:late", "y")
                self.assertEqual(self.srv.get_db_value(b"rt1:late"), [b"y"])

                if pol == zt.RETRY_NONE:
                    self.srv.add_fault(FaultRule(kind="apply_and_drop", cmd="PING"))
                    with self.assertRaises(zt.RdmaError):
                        c.ping_burst(1)

    def test_rt2_cluster_retry_policy(self) -> None:
        FaultRule = self._FaultRule
        opts = zt.RdmaOptions(transport=zt.TRANSPORT_TCP, retry_policy=zt.RETRY_SAFE_ONLY, io_timeout_ms=2000)
        with zt.ValkeyRdmaClusterClient(self.host, self.port, opts) as cl:
            self.srv.add_fault(FaultRule(kind="apply_and_drop", cmd="INCRBY"))
            with self.assertRaises(zt.RdmaError):
                cl.incrby("rt2:pcnt", 1)
            self.assertEqual(self.srv.get_db_value(b"rt2:pcnt"), b"1")

    def test_rt3_never_continue_transaction_or_watch_after_drop(self) -> None:
        FaultRule = self._FaultRule
        opts = zt.RdmaOptions(transport=zt.TRANSPORT_TCP, retry_policy=zt.RETRY_ALWAYS, io_timeout_ms=2000)
        with zt.ValkeyRdmaConnection(self.host, self.port, opts) as c:
            c.multi()
            self.srv.add_fault(FaultRule(kind="drop_next", cmd="SET"))
            with self.assertRaises(zt.RdmaError):
                c.set("rt3:a", "1")
            with self.assertRaises(zt.RdmaError):
                c.set("rt3:b", "2")
            self.assertIsNone(self.srv.get_db_value(b"rt3:a"))
            self.assertIsNone(self.srv.get_db_value(b"rt3:b"))
            with self.assertRaises(zt.RdmaError):
                c.discard()
            self.assertTrue(c.set("rt3:c", "3"))
            self.assertEqual(self.srv.get_db_value(b"rt3:c"), b"3")

            # Repeat with WATCH and no MULTI
            c.execute("WATCH", "rt3:c")
            self.srv.add_fault(FaultRule(kind="drop_next", cmd="GET"))
            with self.assertRaises(zt.RdmaError):
                c.get("rt3:c")
            with self.assertRaises(zt.RdmaError):
                c.set("rt3:after_watch", "bad")
            self.assertIsNone(self.srv.get_db_value(b"rt3:after_watch"))
            with self.assertRaises(zt.RdmaError):
                c.discard()
            self.assertTrue(c.set("rt3:ok", "yes"))
            self.assertEqual(self.srv.get_db_value(b"rt3:ok"), b"yes")

            # Dropped EXEC under RETRY_ALWAYS must NOT retry EXEC on a fresh connection.
            self.srv.clear_log()
            c.multi()
            c.set("rt3:exec_k", "exec_v")
            self.srv.add_fault(FaultRule(kind="apply_and_drop", cmd="EXEC"))
            with self.assertRaises(zt.RdmaError):
                c.exec()
            self.assertEqual(self.srv.count_command("EXEC"), 1)
            self.assertTrue(c.set("rt3:after_exec", "ok"))

    def test_cl1_cluster_thread_safety_stress(self) -> None:
        from concurrent.futures import ThreadPoolExecutor

        opts = zt.RdmaOptions(transport=zt.TRANSPORT_TCP, io_timeout_ms=5000)
        with zt.ValkeyRdmaClusterClient("127.0.0.1", self.port, opts) as cl:
            keys = [f"pycl1:k{t}" for t in range(8)]
            vals = [
                (chr(ord("A") + t) * (3 * 1024 if t % 2 == 0 else 900 * 1024))
                for t in range(8)
            ]
            for k, v in zip(keys, vals):
                self.assertTrue(cl.set(k, v))
            self.assertEqual(cl.execute("pycl1:list", "LPUSH", "pycl1:list", "p3", "p2", "p1"), 3)

            def worker(tid: int) -> None:
                k = keys[tid]
                expected = vals[tid]
                iters = 20 if len(expected) > 100_000 else 80
                for i in range(iters):
                    got = cl.get(k)
                    if got != expected:
                        raise AssertionError(f"CL-1 Python mismatch tid={tid} iter={i} len={len(got) if got else -1}")
                    if (i & 7) == 0:
                        arr = cl.execute("pycl1:list", "LRANGE", "pycl1:list", "0", "-1")
                        if arr != ["p1", "p2", "p3"]:
                            raise AssertionError(f"CL-1 Python LRANGE mismatch: {arr!r}")
                # Also verify error path raises ValkeyCommandError and frees reply cleanly
                with self.assertRaises(zt.ValkeyCommandError):
                    cl.execute(k, "NO_SUCH_CLUSTER_CMD")

            with ThreadPoolExecutor(max_workers=8) as ex:
                futs = [ex.submit(worker, t) for t in range(8)]
                for f in futs:
                    f.result(timeout=30.0)

        # Verify rc < 0 transport error text is formatted cleanly (no "%.*s" on Python < 3.12)
        from fake_resp_server import FaultRule

        no_retry_opts = zt.RdmaOptions(
            transport=zt.TRANSPORT_TCP,
            retry_policy=zt.RETRY_NONE,
            io_timeout_ms=2000,
        )
        with zt.ValkeyRdmaClusterClient("127.0.0.1", self.port, no_retry_opts) as cl:
            self.srv.add_fault(FaultRule(kind="apply_and_drop", cmd="GET"))
            with self.assertRaises(zt.RdmaError) as ctx:
                cl.execute("pycl1:err", "GET", "pycl1:err")
            msg = str(ctx.exception)
            self.assertNotIn("%.*s", msg)
            self.assertTrue(msg.startswith("Cluster exec failed: ") and len(msg) > len("Cluster exec failed: "))

    def test_lc2_asyncio_cancellation_safe(self) -> None:
        import asyncio
        from fake_resp_server import FaultRule

        async def scenario() -> None:
            opts = zt.RdmaOptions(transport=zt.TRANSPORT_TCP, io_timeout_ms=5000, auto_reconnect=True)
            aconn = await zt.AsyncValkeyRdmaConnection.connect("127.0.0.1", self.port, opts)
            try:
                for i in range(4):
                    self.srv.add_fault(FaultRule(kind="delay_reply", cmd="GET", delay_ms=5000, remaining=1))
                    t0 = time.monotonic()
                    with self.assertRaises(asyncio.TimeoutError):
                        await asyncio.wait_for(aconn.get(f"lc2:slow:{i}"), timeout=0.08)
                    elapsed = time.monotonic() - t0
                    self.assertLess(elapsed, 0.8, f"cancelled slow GET did not release promptly: {elapsed:.2f}s")
                    # Immediately issue commands after cancellation — must reconnect cleanly, never segfault.
                    self.assertEqual(await aconn.ping(), "PONG")
                    self.assertTrue(await aconn.set(f"lc2:ok:{i}", f"v{i}"))
                    self.assertEqual(await aconn.get(f"lc2:ok:{i}"), f"v{i}")
            finally:
                await aconn.close()

        asyncio.run(scenario())

    def test_lc3_handle_guards_concurrent_use_and_close(self) -> None:
        import threading
        from fake_resp_server import FaultRule

        opts = zt.RdmaOptions(transport=zt.TRANSPORT_TCP, io_timeout_ms=5000, auto_reconnect=False)

        # 1. Concurrent use on the same connection raises RdmaError instead of corrupting memory.
        with zt.ValkeyRdmaClient("127.0.0.1", self.port, opts).connect() as conn:
            self.assertTrue(conn.set("lc3:k", "ok"))
            self.srv.add_fault(FaultRule(kind="delay_reply", cmd="GET", delay_ms=300, remaining=1))
            t1_res: list[object] = []

            def t1() -> None:
                t1_res.append(conn.get("lc3:k"))

            th = threading.Thread(target=t1)
            th.start()
            time.sleep(0.05)
            with self.assertRaises(zt.RdmaError) as ctx:
                conn.ping()
            self.assertIn("already in use", str(ctx.exception))
            th.join(timeout=3.0)
            self.assertEqual(t1_res, ["ok"])

        # 2. Concurrent close() during a blocking GET wakes promptly without UAF/crash.
        conn2 = zt.ValkeyRdmaClient("127.0.0.1", self.port, opts).connect()
        self.srv.add_fault(FaultRule(kind="delay_reply", cmd="GET", delay_ms=5000, remaining=1))
        closer = threading.Thread(target=lambda: (time.sleep(0.06), conn2.close()))
        closer.start()
        t0 = time.monotonic()
        with self.assertRaises(zt.RdmaError):
            conn2.get("lc3:slow")
        closer.join(timeout=3.0)
        self.assertLess(time.monotonic() - t0, 1.0)

        # 3. Concurrent cluster.close() during a blocking GET wakes promptly without UAF/crash.
        cl = zt.ValkeyRdmaClusterClient("127.0.0.1", self.port, opts)
        self.srv.add_fault(FaultRule(kind="delay_reply", cmd="GET", delay_ms=5000, remaining=1))
        ccloser = threading.Thread(target=lambda: (time.sleep(0.06), cl.close()))
        ccloser.start()
        t0 = time.monotonic()
        with self.assertRaises(zt.RdmaError):
            cl.get("lc3:cslow")
        ccloser.join(timeout=3.0)
        self.assertLess(time.monotonic() - t0, 1.0)

    def test_lc4_abandoned_and_overlapping_batches(self) -> None:
        from zettuce import _zettuce_ext as _ext

        opts = zt.RdmaOptions(transport=zt.TRANSPORT_TCP, io_timeout_ms=3000)
        with zt.ValkeyRdmaClient("127.0.0.1", self.port, opts).connect() as conn:
            # 1. Overlapping batches invalidate older batch.
            b1 = conn.batch()
            b1.ping()
            b2 = conn.batch()
            b2.ping()
            with self.assertRaises(zt.RdmaError):
                b1.execute()
            with self.assertRaises(zt.RdmaError):
                b1.ping()
            self.assertEqual(b2.execute(), ["PONG"])

            # 2. Direct C-extension count mismatch raises RdmaError without reading past reply buffer.
            _ext.batch_reset(conn._eng)
            _ext.batch_add_ping(conn._eng)
            _ext.batch_add_ping(conn._eng)
            _ext.batch_add_ping(conn._eng)
            with self.assertRaises(zt.RdmaError) as ctx:
                _ext.batch_exec(conn._eng, 1, True)
            self.assertIn("mismatch", str(ctx.exception))
            self.assertEqual(conn.ping(), "PONG")

            # 3. Abandoned context-manager batch resets on exit.
            with conn.batch() as b:
                b.set("lc4:py_abandoned", "nope")
            self.assertEqual(conn.ping(), "PONG")
            self.assertIsNone(conn.get("lc4:py_abandoned"))

        # 4. Pool release resets abandoned batch on pooled connection.
        pool = zt.ValkeyRdmaClient("127.0.0.1", self.port, opts).create_pool(max_size=1)
        try:
            c1 = pool.acquire()
            b = c1.batch()
            b.set("lc4:pool_abandoned", "nope")
            pool.release(c1)
            c2 = pool.acquire()
            try:
                self.assertEqual(c2.ping(), "PONG")
                self.assertIsNone(c2.get("lc4:pool_abandoned"))
            finally:
                pool.release(c2)
        finally:
            pool.close()

    def test_phase5_security_se3_se4_se6(self) -> None:
        # SE-6: RdmaOptions repr redacts password
        secret = "py-s3cr3t-p@ssword"
        opts_auth = zt.RdmaOptions(transport=zt.TRANSPORT_TCP, username="alice", password=secret)
        r = repr(opts_auth)
        self.assertNotIn(secret, r)
        self.assertIn("password='[REDACTED]'", r)
        self.assertIn("password=None", repr(zt.RdmaOptions.tcp()))

        # SE-6: Embedded NUL bytes in credentials/host/seeds are rejected with ValueError
        with self.assertRaises(ValueError):
            zt.ValkeyRdmaClient(
                "127.0.0.1",
                self.port,
                zt.RdmaOptions(transport=zt.TRANSPORT_TCP, password="abc\x00def"),
            ).connect()
        with self.assertRaises(ValueError):
            zt.ValkeyRdmaClusterClient(
                "127.0.0.1",
                self.port,
                zt.RdmaOptions(transport=zt.TRANSPORT_TCP, password="abc\x00def"),
            )

        opts = zt.RdmaOptions(transport=zt.TRANSPORT_TCP, io_timeout_ms=3000)
        with zt.ValkeyRdmaClient("127.0.0.1", self.port, opts).connect() as conn:
            # SE-4: 0, negative, NaN, inf, overflow, and both ex+px rejected without storing key
            for kwargs in (
                {"ex": 0},
                {"ex": -1},
                {"ex": 0.0},
                {"ex": -0.5},
                {"ex": float("nan")},
                {"ex": float("inf")},
                {"ex": 10**20},
                {"px": 0},
                {"px": -1},
                {"px": 0.0},
                {"px": float("nan")},
                {"px": 10**20},
                {"ex": 1, "px": 1000},
            ):
                with self.assertRaises(ValueError, msg=f"expected ValueError for {kwargs}"):
                    conn.set("se4:py_bad", "nope", **kwargs)
            self.assertIsNone(conn.get("se4:py_bad"))

            # SE-4: sub-second float ex=0.9 must NOT round down to 0 (key gets finite expiry)
            self.assertTrue(conn.set("se4:py_subsec", "yes", ex=0.9))
            pttl = int(conn.execute("PTTL", "se4:py_subsec"))
            self.assertGreater(pttl, 0)
            self.assertLessEqual(pttl, 1000)

            # SE-3: ping_burst rejects counts outside 32-bit range, and >=4 GiB arg rejected before u32 cast
            with self.assertRaises(OverflowError):
                conn.ping_burst(1 << 40)
            with self.assertRaises(OverflowError):
                conn.get(bytes(1 << 32))

            # Sync interrupt() clears _interrupted on exit so subsequent reconnect+command works
            import threading
            self.srv.add_fault(self._FaultRule(kind="delay_reply", cmd="GET", delay_ms=5000))
            def _wake() -> None:
                time.sleep(0.06)
                conn.interrupt()
            t = threading.Thread(target=_wake)
            t.start()
            with self.assertRaises(zt.RdmaError):
                conn.get("se5:slow_interrupt")
            t.join()
            self.assertEqual(conn.ping(), "PONG")

        with zt.ValkeyRdmaClusterClient("127.0.0.1", self.port, opts) as cl:
            for kwargs in ({"ex": 0}, {"ex": -2}, {"px": 0}, {"px": -5}, {"ex": 10**20}):
                with self.assertRaises(ValueError):
                    cl.set("se4:py_cbad", "nope", **kwargs)
            self.assertIsNone(cl.get("se4:py_cbad"))
            self.assertTrue(cl.set("se4:py_csubsec", "yes", ex=0.9))
            cpttl = int(cl.execute("se4:py_csubsec", "PTTL", "se4:py_csubsec"))
            self.assertGreater(cpttl, 0)

        # SE-6: Authenticated Sentinel lookup & connect_master
        from fake_resp_server import FakeRespServer
        sent_srv = FakeRespServer()
        _, sent_port = sent_srv.start()
        try:
            with zt.ValkeyRdmaClient("127.0.0.1", sent_port, opts).connect() as sctl:
                sctl.execute("FAKE", "SET_SENTINEL_MASTER", "mymaster", "127.0.0.1", str(self.port))
                sctl.execute("FAKE", "REQUIRE_AUTH", "suser", "spass")
            with self.assertRaises(zt.RdmaError):
                zt.ValkeyRdmaSentinel.resolve_master(
                    "127.0.0.1", sent_port, "mymaster", 2000, transport=zt.TRANSPORT_TCP
                )
            host, mport = zt.ValkeyRdmaSentinel.resolve_master(
                "127.0.0.1",
                sent_port,
                "mymaster",
                2000,
                transport=zt.TRANSPORT_TCP,
                username="suser",
                password="spass",
            )
            self.assertEqual((host, mport), ("127.0.0.1", self.port))
            with zt.ValkeyRdmaSentinel.connect_master(
                [("127.0.0.1", sent_port)],
                "mymaster",
                opts,
                sentinel_username="suser",
                sentinel_password="spass",
            ) as mc:
                self.assertEqual(mc.ping(), "PONG")
        finally:
            sent_srv.stop()

    def test_phase6_pools_pl1_pl3(self) -> None:
        import threading

        opts = zt.RdmaOptions(transport=zt.TRANSPORT_TCP, io_timeout_ms=3000)
        client = zt.ValkeyRdmaClient("127.0.0.1", self.port, opts)

        # PL-1 (D3): Pool evicts any connection whose session state changed
        # (SELECT, WATCH, MULTI, AUTH, SUBSCRIBE, CLIENT SETNAME) while reusing clean ones.
        with zt.ValkeyRdmaPool(client, max_size=1, borrow_timeout_s=2.0) as pool:
            with pool.connection() as c:
                clean_id1 = int(c.execute("CLIENT", "ID"))
            with pool.connection() as c:
                clean_id2 = int(c.execute("CLIENT", "ID"))
            self.assertEqual(clean_id1, clean_id2)
            # Cleanly completed MULTI..SET..EXEC without session mutations reuses the same connection.
            with pool.connection() as c:
                c.multi()
                c.set("pl1:py_clean_tx", "v")
                c.exec()
            with pool.connection() as c:
                clean_id3 = int(c.execute("CLIENT", "ID"))
            self.assertEqual(clean_id2, clean_id3)
            prev_id = clean_id3

            # 1. SELECT
            with pool.connection() as c:
                c.execute("SELECT", "2")
                c.set("pl1:py_db2", "secret_db2")
            with pool.connection() as c:
                cid = int(c.execute("CLIENT", "ID"))
                self.assertNotEqual(cid, prev_id)
                self.assertIsNone(c.get("pl1:py_db2"))
                prev_id = cid

            # 2. WATCH
            with pool.connection() as c:
                c.execute("WATCH", "pl1:py_w")
            with pool.connection() as c:
                cid = int(c.execute("CLIENT", "ID"))
                self.assertNotEqual(cid, prev_id)
                self.assertFalse(c.has_watch)
                prev_id = cid

            # 3. MULTI (batched)
            with pool.connection() as c:
                c.batch().command("MULTI").set("pl1:py_tx", "1").execute()
            with pool.connection() as c:
                cid = int(c.execute("CLIENT", "ID"))
                self.assertNotEqual(cid, prev_id)
                self.assertFalse(c.in_transaction)
                self.assertEqual(c.ping(), "PONG")
                prev_id = cid

            # 4. AUTH
            with pool.connection() as c:
                c.execute("AUTH", "otherpass")
            with pool.connection() as c:
                cid = int(c.execute("CLIENT", "ID"))
                self.assertNotEqual(cid, prev_id)
                prev_id = cid

            # 5. SUBSCRIBE
            with pool.connection() as c:
                c.execute("SUBSCRIBE", "pl1:py_ch")
            with pool.connection() as c:
                cid = int(c.execute("CLIENT", "ID"))
                self.assertNotEqual(cid, prev_id)
                self.assertFalse(c.is_subscribed)
                self.assertEqual(c.ping(), "PONG")
                prev_id = cid

            # 6. CLIENT SETNAME
            with pool.connection() as c:
                c.execute("CLIENT", "SETNAME", "dirty-py")
            with pool.connection() as c:
                cid = int(c.execute("CLIENT", "ID"))
                self.assertNotEqual(cid, prev_id)
                self.assertIsNone(c.execute("CLIENT", "GETNAME"))

        # PL-1 baseline check: configured DB=1 + client_name reuses clean connections!
        base_opts = zt.RdmaOptions(
            transport=zt.TRANSPORT_TCP, database=1, client_name="py-base", io_timeout_ms=3000
        )
        with zt.ValkeyRdmaPool(zt.ValkeyRdmaClient("127.0.0.1", self.port, base_opts), max_size=1) as bpool:
            with bpool.connection() as c:
                self.assertEqual(c.execute("CLIENT", "GETNAME"), "py-base")
                bid1 = int(c.execute("CLIENT", "ID"))
            with bpool.connection() as c:
                bid2 = int(c.execute("CLIENT", "ID"))
            self.assertEqual(bid1, bid2)

        # PL-3: Releasing a broken OR dirty connection wakes a blocked waiter immediately (no borrow timeout).
        with zt.ValkeyRdmaPool(client, max_size=1, borrow_timeout_s=3.0) as pool:
            for mode in ("broken", "dirty"):
                held = pool.acquire()
                result: list = []
                err: list = []

                def _waiter() -> None:
                    try:
                        t0 = time.monotonic()
                        c2 = pool.acquire()
                        try:
                            pong = c2.ping()
                            result.append((pong, time.monotonic() - t0))
                        finally:
                            pool.release(c2)
                    except Exception as exc:
                        err.append(exc)

                th = threading.Thread(target=_waiter)
                th.start()
                time.sleep(0.08)
                if mode == "broken":
                    held.close()
                else:
                    held.execute("SELECT", "3")
                pool.release(held)
                pool.release(held)  # double-release must be a safe no-op
                th.join(timeout=3.0)
                self.assertFalse(th.is_alive(), f"PL-3 waiter hung in mode={mode}")
                self.assertEqual(err, [], f"PL-3 waiter error in mode={mode}: {err}")
                self.assertEqual(len(result), 1)
                self.assertEqual(result[0][0], "PONG")
                self.assertLess(result[0][1], 1.5, f"PL-3 waiter did not wake promptly ({result[0][1]:.3f}s)")

    def test_phase7_client_bugs_cb1_cb2_cb3_cb4_cb5(self) -> None:
        import threading

        opts = zt.RdmaOptions(transport=zt.TRANSPORT_TCP, io_timeout_ms=2000)

        # CB-1 & CB-2: pre-ack Pub/Sub message is buffered and returned by poll(0),
        # and empty poll(0) returns None promptly without waiting io_timeout_ms.
        with zt.ValkeyRdmaClient("127.0.0.1", self.port, opts).connect() as ctl:
            ctl.execute("FAKE", "PUBSUB_MSG_BEFORE_ACK", "pcb1:ch", "py-pre-ack")
        with zt.ValkeyRdmaPubSub("127.0.0.1", self.port, opts) as ps:
            ps.subscribe("pcb1:ch")
            msg = ps.poll(0)
            self.assertIsNotNone(msg)
            self.assertEqual(msg.kind, 1)  # VK_PUBSUB_MESSAGE
            self.assertTrue(msg.is_message)
            self.assertEqual(msg.channel, "pcb1:ch")
            self.assertEqual(msg.payload, "py-pre-ack")
            t0 = time.monotonic()
            empty = ps.poll(0)
            dt = time.monotonic() - t0
            self.assertIsNone(empty)
            self.assertLess(dt, 0.2, f"CB-2 poll(0) spun for {dt:.3f}s")

        # CB-3 & CB-4: WRONGTYPE raises ValkeyCommandError on typed calls,
        # and returns ValkeyCommandError instances inside batch and MULTI/EXEC.
        with zt.ValkeyRdmaClient("127.0.0.1", self.port, opts).connect() as conn:
            conn.execute("LPUSH", "pcb3:list", "elem")
            for fn in (
                lambda: conn.get("pcb3:list"),
                lambda: conn.incr("pcb3:list"),
                lambda: conn.hget("pcb3:list", "f"),
            ):
                with self.assertRaises(zt.ValkeyCommandError) as ctx:
                    fn()
                self.assertIn("WRONGTYPE", str(ctx.exception))
            self.assertEqual(conn.ping(), "PONG")

            batch = conn.batch()
            batch.set("pcb4:k1", "v1").command("INCR", "pcb3:list").get("pcb4:k1")
            bres = batch.execute()
            self.assertEqual(len(bres), 3)
            self.assertEqual(bres[0], "OK")
            self.assertIsInstance(bres[1], zt.ValkeyCommandError)
            self.assertIn("WRONGTYPE", str(bres[1]))
            self.assertEqual(bres[2], "v1")

            conn.execute("MULTI")
            conn.execute("SET", "pcb4:txk", "txv")
            conn.execute("INCR", "pcb3:list")
            conn.execute("GET", "pcb4:txk")
            eres = conn.execute("EXEC")
            self.assertEqual(len(eres), 3)
            self.assertEqual(eres[0], "OK")
            self.assertIsInstance(eres[1], zt.ValkeyCommandError)
            self.assertIn("WRONGTYPE", str(eres[1]))
            self.assertEqual(eres[2], "txv")

            # CB-5: Buffer protocol (memoryview / bytearray) stores exact bytes,
            # rejects None / bool / arbitrary objects with TypeError,
            # and pins bytearray so concurrent resize raises BufferError instead of UAF.
            mv = memoryview(b"hello")[1:4]
            self.assertTrue(conn.set("pcb5:mv", mv))
            self.assertEqual(conn.get_bytes("pcb5:mv"), b"ell")

            ba = bytearray(b"mutable-val")
            self.assertTrue(conn.set("pcb5:ba", ba))
            self.assertEqual(conn.get_bytes("pcb5:ba"), b"mutable-val")

            for bad in (None, True, False, object(), [1, 2], {"a": 1}):
                with self.assertRaises(TypeError, msg=f"CB-5 expected TypeError for {bad!r}"):
                    conn.set("pcb5:bad", bad)  # type: ignore[arg-type]
                with self.assertRaises(TypeError, msg=f"CB-5 execute expected TypeError for {bad!r}"):
                    conn.execute("ECHO", bad)  # type: ignore[arg-type]

            # Pinning test: while SET is delayed on the server (GIL released in C),
            # another thread trying to resize the bytearray must hit BufferError.
            conn.execute("FAKE", "DELAY_REPLY", "180", "SET")
            pinned_buf = bytearray(b"X" * 4096)
            resize_errors: list[BaseException] = []
            started = threading.Event()

            def _resizer() -> None:
                started.wait(timeout=2.0)
                time.sleep(0.03)
                try:
                    pinned_buf.extend(b"Y" * 65536)
                except BaseException as exc:
                    resize_errors.append(exc)

            th = threading.Thread(target=_resizer)
            th.start()
            started.set()
            self.assertTrue(conn.set("pcb5:pinned", pinned_buf))
            th.join(timeout=2.0)
            self.assertEqual(conn.get_bytes("pcb5:pinned"), b"X" * 4096)
            self.assertTrue(
                len(resize_errors) == 1 and isinstance(resize_errors[0], BufferError),
                f"CB-5 expected BufferError while bytearray pinned across GIL release, got {resize_errors!r}",
            )

        with zt.ValkeyRdmaClusterClient("127.0.0.1", self.port, opts) as cl:
            with self.assertRaises(zt.ValkeyCommandError) as ctx:
                cl.get("pcb3:list")
            self.assertIn("WRONGTYPE", str(ctx.exception))
            with self.assertRaises(zt.ValkeyCommandError) as ctx:
                cl.incrby("pcb3:list", 1)
            self.assertIn("WRONGTYPE", str(ctx.exception))

    def test_phase8_pf6_batch_add_releases_gil(self) -> None:
        import threading

        opts = zt.RdmaOptions(transport=zt.TRANSPORT_TCP, io_timeout_ms=3000)
        with zt.ValkeyRdmaClient("127.0.0.1", self.port, opts).connect() as conn:
            # Stall server reads for 350ms and push >6MB in batch.set() so C auto-flush blocks on send().
            conn.execute("FAKE", "STALL_READ", "350")
            big_val = b"Z" * 131072
            stop = threading.Event()
            max_gap = [0.0]
            ticks = [0]

            def _monitor() -> None:
                prev = time.monotonic()
                while not stop.is_set():
                    time.sleep(0.01)
                    now = time.monotonic()
                    gap = now - prev
                    if gap > max_gap[0]:
                        max_gap[0] = gap
                    prev = now
                    ticks[0] += 1

            th = threading.Thread(target=_monitor)
            th.start()
            try:
                batch = conn.batch()
                for i in range(64):
                    batch.set(f"pf6:k:{i}", big_val)
                res = batch.execute()
                self.assertEqual(len(res), 64)
            finally:
                stop.set()
                th.join(timeout=2.0)

            self.assertGreater(ticks[0], 5, "PF-6 monitor thread did not run during batch_add")
            self.assertLess(max_gap[0], 0.25, f"PF-6 GIL appears held during batch_add (max_gap={max_gap[0]:.3f}s)")


class LiveRdmaIntegrationTests(unittest.TestCase):
    host: str | None = None
    server_bin: Path | None = None
    srv: subprocess.Popen | None = None
    port: int = 16540

    @classmethod
    def setUpClass(cls) -> None:
        if not zt.is_available():
            raise unittest.SkipTest("RDMA runtime not available")
        cls.host = _detect_rdma_ip()
        if not cls.host:
            raise unittest.SkipTest("No active RDMA interface found")
        cls.server_bin = _find_mock_server()
        if not cls.server_bin:
            raise unittest.SkipTest("rdma_mock_valkey_server binary not built")
        cls.srv = _start_mock_server(cls.server_bin, cls.host, cls.port)

    @classmethod
    def tearDownClass(cls) -> None:
        _stop_proc(cls.srv)

    def test_connection_commands_batch_and_auto_reconnect(self) -> None:
        assert self.host is not None
        client = zt.ValkeyRdmaClient(self.host, self.port, zt.RdmaOptions.low_latency())
        with client.connect() as conn:
            self.assertTrue(conn.is_open)
            self.assertEqual(conn.ping(), "PONG")
            self.assertEqual(conn.echo("py-rdma"), "py-rdma")

            self.assertTrue(conn.set("py:k1", "v1"))
            self.assertEqual(conn.get("py:k1"), "v1")
            self.assertIsNone(conn.get("py:missing"))
            self.assertFalse(conn.set("py:k1", "nope", nx=True))
            self.assertTrue(conn.set("py:k1", "v2", xx=True))
            self.assertEqual(conn.get("py:k1"), "v2")

            blob = bytes(i & 0xFF for i in range(4096))
            self.assertTrue(conn.set(b"py:bin", blob))
            self.assertEqual(conn.get_bytes(b"py:bin"), blob)

            conn.delete("py:cnt")
            self.assertEqual(conn.incr("py:cnt"), 1)
            self.assertEqual(conn.incrby("py:cnt", 9), 10)
            self.assertEqual(conn.decr("py:cnt"), 9)

            self.assertEqual(conn.hset("py:h", "f1", "hv1"), 1)
            self.assertEqual(conn.hget("py:h", "f1"), "hv1")
            self.assertEqual(conn.hdel("py:h", "f1"), 1)
            self.assertIsNone(conn.hget("py:h", "f1"))

            # C-side zero-copy batch + ping_burst
            replies = conn.batch().ping().set("py:b1", "bv1").get("py:b1").execute()
            self.assertEqual(replies, ["PONG", "OK", "bv1"])
            self.assertEqual(conn.ping_burst(16), 16)

            # Auto-reconnect after QUIT
            self.assertEqual(conn.execute("QUIT"), "OK")
            time.sleep(0.05)
            self.assertEqual(conn.ping(), "PONG")
            self.assertEqual(conn.get("py:k1"), "v2")

    def test_multithreaded_pool_and_asyncio(self) -> None:
        assert self.host is not None
        client = zt.ValkeyRdmaClient(self.host, self.port, zt.RdmaOptions.defaults())
        with client.create_pool(max_size=4) as pool:
            def worker(tid: int) -> None:
                for i in range(40):
                    k = f"py:pool:{tid}:{i}"
                    with pool.connection() as c:
                        c.set(k, "ok")
                        assert c.get(k) == "ok"

            with ThreadPoolExecutor(max_workers=4) as ex:
                list(ex.map(worker, range(4)))

        async def run_async() -> None:
            async with zt.AsyncValkeyRdmaPool(self.host, self.port, max_size=4) as apool:
                res = await asyncio.gather(*(apool.ping() for _ in range(16)))
                self.assertEqual(res, ["PONG"] * 16)
                await apool.set("py:aio", "async-ok")
                self.assertEqual(await apool.get("py:aio"), "async-ok")

        asyncio.run(run_async())

    def test_pubsub_and_sentinel(self) -> None:
        assert self.host is not None
        with zt.ValkeyRdmaPubSub(self.host, self.port) as sub, zt.ValkeyRdmaPubSub(self.host, self.port) as pub:
            sub.subscribe("py:chan")
            delivered = pub.publish("py:chan", "hello-py-pubsub")
            self.assertGreaterEqual(delivered, 1)
            msg = sub.poll(2000)
            self.assertIsNotNone(msg)
            assert msg is not None
            self.assertTrue(msg.is_message)
            self.assertEqual(msg.channel, "py:chan")
            self.assertEqual(msg.payload, "hello-py-pubsub")

        m_host, m_port = zt.ValkeyRdmaSentinel.resolve_master(self.host, self.port, "mymaster")
        self.assertEqual((m_host, m_port), (self.host, self.port))
        with zt.ValkeyRdmaSentinel.connect_master([(self.host, self.port)], "mymaster") as mc:
            self.assertEqual(mc.ping(), "PONG")

    def test_two_node_cluster_moved_and_ask_redirects(self) -> None:
        assert self.host is not None and self.server_bin is not None
        node_b_port = self.port + 1
        node_a_port = self.port + 2
        target_b = f"{self.host}:{node_b_port}"

        node_b = _start_mock_server(self.server_bin, self.host, node_b_port)
        node_a = _start_mock_server(
            self.server_bin,
            self.host,
            node_a_port,
            "--moved-target",
            target_b,
            "--ask-target",
            target_b,
        )
        try:
            with zt.ValkeyRdmaClusterClient(self.host, node_a_port) as cl:
                self.assertEqual(cl.node_count, 1)
                self.assertTrue(cl.set("local:py", "on-a"))
                self.assertEqual(cl.get("local:py"), "on-a")
                self.assertEqual(cl.node_count, 1)

                # ASK -> sends ASKING + command on Node B (one-shot; Node A stays in topology)
                self.assertTrue(cl.set("ask:py_key", "on-b-ask"))
                self.assertEqual(cl.node_count, 2)
                self.assertEqual(cl.get("ask:py_key"), "on-b-ask")

                # MOVED -> connects to Node B, refreshes full topology from Node B (pruning Node A)
                self.assertTrue(cl.set("moved:py_key", "on-b-moved"))
                self.assertEqual(cl.node_count, 1)
                self.assertEqual(cl.get("moved:py_key"), "on-b-moved")

            with zt.ValkeyRdmaClient(self.host, node_b_port).connect() as direct_b:
                self.assertEqual(direct_b.get("moved:py_key"), "on-b-moved")
                self.assertEqual(direct_b.get("ask:py_key"), "on-b-ask")
                self.assertIsNone(direct_b.get("local:py"))
        finally:
            _stop_proc(node_a)
            _stop_proc(node_b)

    def test_fragmentation_boundary_binary_and_abrupt_qp_drop(self) -> None:
        assert self.host is not None
        opts = zt.RdmaOptions(rx_buffer_size=16384, io_timeout_ms=5000, auto_reconnect=True)
        with zt.ValkeyRdmaClient(self.host, self.port, opts).connect() as conn:
            # Empty string vs None
            self.assertTrue(conn.set("py:empty", ""))
            self.assertEqual(conn.get("py:empty"), "")
            self.assertIsNone(conn.get("py:never_set"))

            # Binary + NUL + CRLF + fake RESP + UTF-8
            poison = bytes(range(256)) + b"\r\n-ERR fake\r\n$-1\r\n+PONG\r\n"
            self.assertTrue(conn.set(b"py:k\x00\r\n", poison))
            self.assertEqual(conn.get_bytes(b"py:k\x00\r\n"), poison)
            utf8 = "zettuce-🚀-日本語-éàü"
            self.assertTrue(conn.set("py:utf8", utf8))
            self.assertEqual(conn.get("py:utf8"), utf8)

            # Exact 16 KiB RX MR wrap boundaries
            for sz in (0, 1, 7, 256, 4096, 16375, 16383, 16384, 16385, 40000):
                payload = "P" * sz
                self.assertTrue(conn.set("py:bnd", payload))
                self.assertEqual(conn.get("py:bnd"), payload)

            # 1-byte fragmented RDMA replies
            conn.execute("NEMESIS", "FRAGMENT", "1")
            for i in range(15):
                val = f"py-frag1-{i}"
                self.assertTrue(conn.set("py:f1", val))
                self.assertEqual(conn.get("py:f1"), val)
            conn.execute("NEMESIS", "FRAGMENT", "0")

            # Server error raises ValkeyCommandError and keeps connection synchronized
            with self.assertRaises(zt.ValkeyCommandError):
                conn.execute("NO_SUCH_COMMAND")
            self.assertEqual(conn.ping(), "PONG")

            # Abrupt mid-flight QP sever WITHOUT reply -> transparent auto-reconnect
            conn.execute("NEMESIS", "DROP_NEXT", "1")
            self.assertEqual(conn.ping(), "PONG")
            self.assertTrue(conn.set("py:after_drop", "alive"))
            self.assertEqual(conn.get("py:after_drop"), "alive")


class TestTlsAndCredentialRotation(unittest.TestCase):
    def test_tls_mtls_and_credential_rotation(self) -> None:
        self.assertTrue(zt.is_tls_available())
        import shutil
        import tempfile
        from fake_resp_server import FakeRespServer
        from gen_test_certs import generate_certs

        cert_dir = tempfile.mkdtemp(prefix="zettuce_py_tls_")
        try:
            certs = generate_certs(cert_dir)
            with FakeRespServer(
                tls_cert=certs["server_cert"],
                tls_key=certs["server_key"],
            ) as tls_srv, FakeRespServer(
                tls_cert=certs["server_cert"],
                tls_key=certs["server_key"],
                tls_ca=certs["ca_cert"],
            ) as mtls_srv:
                mtls_srv.set_require_auth(b"py-pw-1", b"pyrot")
                full_tls = zt.TlsOptions(
                    ca_cert_file=certs["ca_cert"],
                    verify_mode=zt.TLS_VERIFY_FULL,
                    min_version=zt.TLS_VERSION_1_2,
                )

                # 1. Refuse cleartext RDMA when TLS is enabled
                with self.assertRaises(zt.RdmaError):
                    zt.ValkeyRdmaConnection("127.0.0.1", tls_srv.port, zt.RdmaOptions(transport=zt.TRANSPORT_RDMA, tls=full_tls))

                # 2. IP SAN + AUTO -> TLS-TCP on tcp_fallback_port (even when primary port is closed)
                import socket as _sock
                with _sock.socket(_sock.AF_INET, _sock.SOCK_STREAM) as _s:
                    _s.bind(("127.0.0.1", 0))
                    dead_port = _s.getsockname()[1]
                with zt.ValkeyRdmaConnection(
                    "127.0.0.1",
                    dead_port,
                    zt.RdmaOptions(transport=zt.TRANSPORT_AUTO, tcp_fallback_port=tls_srv.port, tls=full_tls),
                ) as conn:
                    self.assertTrue(conn.is_tls)
                    self.assertTrue(conn.set("pytls:k", "v-tls"))
                    conn.reconnect()
                    self.assertEqual(conn.get("pytls:k"), "v-tls")

                # 3. TLS 1.3 + DNS SNI ("localhost")
                sni_tls = zt.TlsOptions(
                    ca_cert_file=certs["ca_cert"],
                    sni_host="localhost",
                    min_version=zt.TLS_VERSION_1_3,
                )
                with zt.ValkeyRdmaConnection(
                    "127.0.0.1", tls_srv.port, zt.RdmaOptions(transport=zt.TRANSPORT_TCP, tls=sni_tls)
                ) as conn:
                    self.assertEqual(conn.ping(), "PONG")

                # 4. Wrong SNI fails FULL, passes CA
                wrong_sni = zt.TlsOptions(ca_cert_file=certs["ca_cert"], sni_host="wrong.example.com")
                with self.assertRaises(zt.RdmaError):
                    zt.ValkeyRdmaConnection("127.0.0.1", tls_srv.port, zt.RdmaOptions(transport=zt.TRANSPORT_TCP, tls=wrong_sni))
                with zt.ValkeyRdmaConnection(
                    "127.0.0.1",
                    tls_srv.port,
                    zt.RdmaOptions(
                        transport=zt.TRANSPORT_TCP,
                        tls=zt.TlsOptions(ca_cert_file=certs["ca_cert"], sni_host="wrong.example.com", verify_mode=zt.TLS_VERIFY_CA),
                    ),
                ) as conn:
                    self.assertEqual(conn.ping(), "PONG")

                # 5. Untrusted CA fails FULL, passes NONE
                with self.assertRaises(zt.RdmaError):
                    zt.ValkeyRdmaConnection(
                        "127.0.0.1",
                        tls_srv.port,
                        zt.RdmaOptions(transport=zt.TRANSPORT_TCP, tls=zt.TlsOptions(ca_cert_file=certs["other_ca_cert"])),
                    )
                with zt.ValkeyRdmaConnection(
                    "127.0.0.1",
                    tls_srv.port,
                    zt.RdmaOptions(
                        transport=zt.TRANSPORT_TCP,
                        tls=zt.TlsOptions(ca_cert_file=certs["other_ca_cert"], verify_mode=zt.TLS_VERIFY_NONE),
                    ),
                ) as conn:
                    self.assertEqual(conn.ping(), "PONG")

                # 6. mTLS + dynamic credentials_provider rotation across reconnect, Cluster, Sentinel, and asyncio
                mtls = zt.TlsOptions(
                    ca_cert_file=certs["ca_cert"],
                    client_cert_file=certs["client_cert"],
                    client_key_file=certs["client_key"],
                )
                state = {"pw": "py-pw-1", "calls": 0}

                def provider() -> zt.Credentials:
                    state["calls"] += 1
                    return zt.Credentials(username="pyrot", password=state["pw"])

                rot_opts = zt.RdmaOptions(
                    transport=zt.TRANSPORT_TCP,
                    tls=mtls,
                    credentials_provider=provider,
                )
                with zt.ValkeyRdmaConnection("127.0.0.1", mtls_srv.port, rot_opts) as mc:
                    self.assertEqual(state["calls"], 1)
                    self.assertTrue(mc.set("pyrot:k", "v1"))
                    mtls_srv.set_require_auth(b"py-pw-2", b"pyrot")
                    state["pw"] = "py-pw-2"
                    mc.reconnect()
                    self.assertEqual(state["calls"], 2)
                    self.assertEqual(mc.get("pyrot:k"), "v1")

                # Cluster & Sentinel over mTLS + credentials_provider
                mtls_srv.set_cluster_slots([(0, 16383, b"127.0.0.1", mtls_srv.port)])
                mtls_srv.set_sentinel_master(b"py-tls-m", b"127.0.0.1", mtls_srv.port)
                with zt.ValkeyRdmaClusterClient("127.0.0.1", mtls_srv.port, rot_opts) as cl:
                    self.assertTrue(cl.set("pycl:tls", "ok-cl"))
                    self.assertEqual(cl.get("pycl:tls"), "ok-cl")

                mhost, mport = zt.ValkeyRdmaSentinel.resolve_master(
                    "127.0.0.1",
                    mtls_srv.port,
                    "py-tls-m",
                    transport=zt.TRANSPORT_TCP,
                    tls=mtls,
                    credentials_provider=provider,
                )
                self.assertEqual((mhost, mport), ("127.0.0.1", mtls_srv.port))

                # Asyncio connection over mTLS + credentials_provider
                async def _run_async() -> None:
                    async with await zt.AsyncValkeyRdmaConnection.connect("127.0.0.1", mtls_srv.port, rot_opts) as ac:
                        self.assertEqual(await ac.get("pyrot:k"), "v1")

                asyncio.run(_run_async())

                # Exception in credentials_provider must fail cleanly as RdmaError
                def bad_provider() -> zt.Credentials:
                    raise RuntimeError("vault unreachable")

                with self.assertRaises(zt.RdmaError):
                    zt.ValkeyRdmaConnection(
                        "127.0.0.1",
                        mtls_srv.port,
                        zt.RdmaOptions(transport=zt.TRANSPORT_TCP, tls=mtls, credentials_provider=bad_provider),
                    )
        finally:
            shutil.rmtree(cert_dir, ignore_errors=True)


class TestReadFromAndLiveSentinelFailover(unittest.TestCase):
    def test_cluster_read_from_master_replica_and_live_sentinel_pool(self) -> None:
        from fake_resp_server import FakeRespServer

        with FakeRespServer() as srv_m1, FakeRespServer() as srv_m2, FakeRespServer() as srv_r1, FakeRespServer() as srv_r2, FakeRespServer() as srv_s:
            srv_m1.set_db_value(b"rf:k", b"from-m1")
            srv_m2.set_db_value(b"rf:k", b"from-m2")
            srv_r1.set_db_value(b"rf:k", b"from-r1")
            srv_r2.set_db_value(b"rf:k", b"from-r2")

            mr_opts = zt.RdmaOptions(transport=zt.TRANSPORT_TCP, read_from=zt.READ_FROM_REPLICA_PREFERRED)

            # 1. Standalone MasterReplicaPool via INFO REPLICATION discovery + LOWEST_LATENCY EWMA
            from fake_resp_server import FaultRule

            srv_m1.set_info_replicas([(b"127.0.0.1", srv_r1.port), (b"127.0.0.1", srv_r2.port)])
            with zt.ValkeyRdmaMasterReplicaPool.discover_from_master("127.0.0.1", srv_m1.port, mr_opts, max_size_per_node=2) as mr:
                self.assertEqual(len(mr.replicas), 2)
                vals = [mr.get("rf:k") for _ in range(6)]
                self.assertGreaterEqual(vals.count("from-r1"), 2)
                self.assertGreaterEqual(vals.count("from-r2"), 2)
                self.assertTrue(mr.set("pymr:w", "on-m1"))
                self.assertEqual(srv_m1.get_db_value(b"pymr:w"), b"on-m1")

                # Regression: LOWEST_LATENCY must record EWMA on MasterReplicaPool and converge on fastest replica r1
                srv_m1.add_fault(FaultRule(kind="delay_reply", cmd="GET", delay_ms=25, remaining=4))
                srv_r2.add_fault(FaultRule(kind="delay_reply", cmd="GET", delay_ms=25, remaining=4))
                mr.read_from = zt.READ_FROM_LOWEST_LATENCY
                ll_vals = [mr.get("rf:k") for _ in range(8)]
                self.assertGreaterEqual(ll_vals[3:].count("from-r1"), 4, f"LOWEST_LATENCY did not converge on r1: {ll_vals}")

                # Regression: penalized r1 recovers via periodic re-probe under LOWEST_LATENCY
                srv_m1.faults.clear()
                srv_r2.faults.clear()
                srv_r1.add_fault(FaultRule(kind="redirect", cmd="GET", remaining=1, extra={"err": "LOADING dataset"}))
                # Trigger LOADING fallback -> master (penalizes r1 to 10s)
                self.assertEqual(mr.get("rf:k"), "from-m1")
                # Now delay m1 and r2; rotating periodic re-probe must recover r1
                srv_m1.add_fault(FaultRule(kind="delay_reply", cmd="GET", delay_ms=10, remaining=60))
                srv_r2.add_fault(FaultRule(kind="delay_reply", cmd="GET", delay_ms=10, remaining=60))
                rec_vals = [mr.get("rf:k") for _ in range(56)]
                self.assertGreaterEqual(rec_vals[-6:].count("from-r1"), 4, f"Penalized r1 did not recover: {rec_vals[-10:]}")
                srv_m1.faults.clear()
                srv_r2.faults.clear()

            # Regression: strict READ_FROM_REPLICA with 1 dead + 1 live replica succeeds via remaining replica (never master)
            import socket as _sock

            with _sock.socket(_sock.AF_INET, _sock.SOCK_STREAM) as _s:
                _s.bind(("127.0.0.1", 0))
                dead_rep_port = _s.getsockname()[1]
            strict_rep_opts = zt.RdmaOptions(
                transport=zt.TRANSPORT_TCP, read_from=zt.READ_FROM_REPLICA, connect_timeout_ms=500
            )
            with zt.ValkeyRdmaMasterReplicaPool(
                ("127.0.0.1", srv_m1.port),
                [("127.0.0.1", dead_rep_port), ("127.0.0.1", srv_r1.port)],
                strict_rep_opts,
                max_size_per_node=2,
            ) as strict_mr:
                for _ in range(6):
                    self.assertEqual(strict_mr.get("rf:k"), "from-r1")

            # 2. Cluster ReadFrom with READONLY enforcement
            srv_m1.set_cluster_slots([(0, 16383, b"127.0.0.1", srv_m1.port)])
            srv_m1.set_cluster_slot_replicas(0, 16383, [(b"127.0.0.1", srv_r1.port), (b"127.0.0.1", srv_r2.port)])
            srv_r1.set_replica_of((b"127.0.0.1", srv_m1.port))
            srv_r2.set_replica_of((b"127.0.0.1", srv_m1.port))
            with zt.ValkeyRdmaClusterClient("127.0.0.1", srv_m1.port, mr_opts) as cl:
                self.assertEqual(cl.read_from, zt.READ_FROM_REPLICA_PREFERRED)
                vals = [cl.get("rf:k") for _ in range(6)]
                self.assertGreaterEqual(vals.count("from-r1"), 2)
                self.assertGreaterEqual(vals.count("from-r2"), 2)
                self.assertTrue(cl.set("pycl:w", "ok-m1"))
                self.assertEqual(srv_m1.get_db_value(b"pycl:w"), b"ok-m1")
                cl.set_read_from(zt.READ_FROM_MASTER)
                self.assertEqual(cl.get("rf:k"), "from-m1")

            # 3. Live SentinelPool (+switch-master promotion + replica reads)
            srv_r1.set_replica_of(None)
            srv_s.set_sentinel_master(b"pymaster", b"127.0.0.1", srv_m1.port)
            srv_s.set_sentinel_replicas(
                b"pymaster",
                [(b"127.0.0.1", srv_r1.port, b"slave"), (b"127.0.0.1", 6396, b"slave,s_down")],
            )
            with zt.ValkeyRdmaSentinelPool(
                [("127.0.0.1", srv_s.port)],
                "pymaster",
                mr_opts,
                max_size_per_node=2,
                poll_interval_ms=500,
            ) as sp:
                self.assertEqual(sp.current_master, ("127.0.0.1", srv_m1.port))
                self.assertEqual(sp.replicas, [("127.0.0.1", srv_r1.port)])
                self.assertEqual(sp.get("rf:k"), "from-r1")
                self.assertTrue(sp.set("pysp:before", "v1"))
                self.assertEqual(srv_m1.get_db_value(b"pysp:before"), b"v1")

                time.sleep(0.08)
                srv_s.switch_sentinel_master(b"pymaster", b"127.0.0.1", srv_m2.port)
                deadline = time.monotonic() + 3.0
                while time.monotonic() < deadline and sp.current_master[1] != srv_m2.port:
                    time.sleep(0.015)
                self.assertEqual(sp.current_master, ("127.0.0.1", srv_m2.port))
                self.assertTrue(sp.set("pysp:after", "v2"))
                self.assertEqual(srv_m2.get_db_value(b"pysp:after"), b"v2")

                # READONLY refresh-and-retry during silent master demotion
                srv_m2.set_replica_of((b"127.0.0.1", srv_m1.port))
                srv_s.set_sentinel_master(b"pymaster", b"127.0.0.1", srv_m1.port)
                self.assertTrue(sp.set("pysp:ro-retry", "v3"))
                self.assertEqual(srv_m1.get_db_value(b"pysp:ro-retry"), b"v3")
                srv_m2.set_replica_of(None)

                # LOADING on replica falls back to master in SentinelPool
                srv_r1.add_fault(FaultRule(kind="redirect", cmd="GET", remaining=1, extra={"err": "LOADING dataset"}))
                self.assertEqual(sp.get("rf:k"), "from-m1")


class TestPhase3ClusterScaling(unittest.TestCase):
    def test_cluster_pool_batch_scatter_gather_and_bg_refresh(self) -> None:
        import concurrent.futures
        from fake_resp_server import FakeRespServer, FaultRule

        with FakeRespServer() as srv_a, FakeRespServer() as srv_b, FakeRespServer() as srv_c:
            ka_list_keys: list[str] = []
            kb_keys: list[str] = []
            for i in range(1000):
                cand = f"pyp3:k:{i}"
                s = zt.key_slot(cand)
                if s <= 8191 and len(ka_list_keys) < 3:
                    ka_list_keys.append(cand)
                elif s >= 8192 and len(kb_keys) < 2:
                    kb_keys.append(cand)
                if len(ka_list_keys) == 3 and len(kb_keys) == 2:
                    break
            ka1, ka2, ka_list = ka_list_keys
            kb1, kb2 = kb_keys

            slots_ab = [(0, 8191, b"127.0.0.1", srv_a.port), (8192, 16383, b"127.0.0.1", srv_b.port)]
            srv_a.set_cluster_slots(slots_ab)
            srv_b.set_cluster_slots(slots_ab)
            srv_c.set_cluster_slots(slots_ab)

            opts = zt.RdmaOptions(transport=zt.TRANSPORT_TCP, connections_per_node=4)
            with zt.ValkeyRdmaClusterClient("127.0.0.1", srv_a.port, opts) as cl:
                self.assertEqual(cl.connections_per_node, 4)

                # CLU-1: Same-shard 2-thread parallelism (GIL released)
                self.assertTrue(cl.set(ka1, "hotval"))
                srv_a.add_fault(FaultRule(kind="delay_reply", cmd="GET", delay_ms=200, remaining=2))
                t0 = time.monotonic()
                with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
                    f1 = pool.submit(cl.get, ka1)
                    f2 = pool.submit(cl.get, ka1)
                    self.assertEqual(f1.result(), "hotval")
                    self.assertEqual(f2.result(), "hotval")
                dt = time.monotonic() - t0
                self.assertLess(dt, 0.36, f"CLU-1 same-shard GETs serialized: {dt:.3f}s")

                # CLU-3: Cross-slot scatter-gather MSET / MGET
                cl.mset({ka1: "va1", kb1: "vb1", ka2: "va2", kb2: "vb2"})
                self.assertEqual(cl.mget([kb2, ka1, "pyp3:missing", kb1, ka2]), ["vb2", "va1", None, "vb1", "va2"])

                # CLU-2: Cluster pipelined batch with WRONGTYPE + mid-batch ASK redirect
                cl.execute(ka_list, "LPUSH", ka_list, "elem")
                srv_c.set_db_value(kb1.encode(), b"ask-py-c")
                srv_b.add_fault(
                    FaultRule(
                        kind="redirect",
                        cmd="GET",
                        remaining=1,
                        extra={"err": f"ASK {zt.key_slot(kb1)} 127.0.0.1:{srv_c.port}"},
                    )
                )
                breps = cl.batch().get(ka1).get(kb1).get(ka_list).get(kb2).execute()
                self.assertEqual(len(breps), 4)
                self.assertEqual(breps[0], "va1")
                self.assertEqual(breps[1], "ask-py-c")
                self.assertIsInstance(breps[2], zt.ValkeyCommandError)
                self.assertIn("WRONGTYPE", str(breps[2]))
                self.assertEqual(breps[3], "vb2")

                # CLU-3: Cross-slot delete_multi
                self.assertEqual(cl.delete_multi([ka1, kb1, ka2, kb2]), 4)

                # Regression: mid-batch MOVED + MULTI rejected + APPLY_AND_DROP INCRBY not replayed
                srv_c.set_db_value(kb2.encode(), b"moved-py-c")
                srv_b.add_fault(
                    FaultRule(
                        kind="redirect",
                        cmd="GET",
                        remaining=1,
                        extra={"err": f"MOVED {zt.key_slot(kb2)} 127.0.0.1:{srv_c.port}"},
                    )
                )
                self.assertEqual(cl.batch().get(kb2).execute(), ["moved-py-c"])

                with self.assertRaises(zt.RdmaError):
                    cl.batch().command(ka1, "MULTI").execute()

                srv_a.add_fault(FaultRule(kind="apply_and_drop", cmd="INCRBY", remaining=1))
                drop_res = cl.batch().incrby(ka2, 1).execute()
                self.assertEqual(len(drop_res), 1)
                self.assertIsInstance(drop_res[0], zt.RdmaError)
                self.assertNotIsInstance(drop_res[0], zt.ValkeyCommandError)
                self.assertEqual(srv_a.get_db_value(ka2.encode()), b"1")

                # CLU-4: Background topology refresh discovers 3rd shard automatically
                cl.refresh_slots()
                self.assertEqual(cl.node_count, 2)
                slots_abc = [
                    (0, 5460, b"127.0.0.1", srv_a.port),
                    (5461, 10922, b"127.0.0.1", srv_b.port),
                    (10923, 16383, b"127.0.0.1", srv_c.port),
                ]
                srv_a.set_cluster_slots(slots_abc)
                srv_b.set_cluster_slots(slots_abc)
                cl.set_topology_refresh_ms(80)
                deadline = time.monotonic() + 2.0
                while time.monotonic() < deadline and cl.node_count != 3:
                    time.sleep(0.02)
                self.assertEqual(cl.node_count, 3)
                cl.set_topology_refresh_ms(0)

            # Regression: GC of unclosed ClusterClient with bg refresh + credentials_provider must NOT deadlock GIL!
            import gc

            srv_a.set_require_auth(b"gcpass", b"gcuser")
            srv_b.set_require_auth(b"gcpass", b"gcuser")
            gc_opts = zt.RdmaOptions(
                transport=zt.TRANSPORT_TCP,
                topology_refresh_ms=50,
                credentials_provider=lambda: zt.Credentials(username="gcuser", password="gcpass"),
            )
            gc_cl = zt.ValkeyRdmaClusterClient("127.0.0.1", srv_a.port, gc_opts)
            time.sleep(0.12)
            del gc_cl
            gc.collect()


class TestPhase4ObservabilityAndClientCache(unittest.TestCase):
    def test_latency_histogram_and_client_cache(self) -> None:
        # 1. OBS-1: LatencyHistogram accuracy, overflow, reset, multi-thread contention
        hist = zt.LatencyHistogram()
        self.assertEqual(hist.snapshot().count, 0)
        for us in range(1, 10001):
            hist.record_nanos(us * 1000)
        snap = hist.snapshot()
        self.assertEqual(snap.count, 10000)
        self.assertEqual(snap.min_nanos, 1000)
        self.assertEqual(snap.max_nanos, 10_000_000)
        self.assertLessEqual(abs(snap.p50_nanos - 5_000_000), 200_000)
        self.assertLessEqual(abs(snap.p99_nanos - 9_900_000), 400_000)
        hist.record_nanos(90_000_000_000)
        self.assertEqual(hist.snapshot().max_nanos, 90_000_000_000)
        hist.reset()
        self.assertEqual(hist.snapshot().count, 0)

        def rec_worker(tid: int) -> None:
            for i in range(1, 5001):
                hist.record_nanos((i + tid * 10) * 100)

        with ThreadPoolExecutor(max_workers=4) as ex:
            list(ex.map(rec_worker, range(4)))
        csnap = hist.snapshot()
        self.assertEqual(csnap.count, 20000)
        self.assertLessEqual(csnap.p50_nanos, csnap.p99_nanos)

        # 2. CSC-1: RESP3 CLIENT TRACKING ClientCache + invalidation + FLUSHDB + disconnect-flush
        from fake_resp_server import FakeRespServer, FaultRule

        with FakeRespServer() as srv:
            opts = zt.RdmaOptions(transport=zt.TRANSPORT_TCP, connect_timeout_ms=2000, io_timeout_ms=2000)
            with zt.ValkeyRdmaClient("127.0.0.1", srv.port, opts).connect() as ctl, \
                 zt.ValkeyRdmaClient("127.0.0.1", srv.port, opts).create_pool(max_size=4) as pool:
                ctl.set("app:k1", "v1")
                ctl.set("app:k2", "v2")
                ctl.set("app:k3", "v3")
                ctl.set("app:k4", "v4")
                ctl.set("other:x", "ox1")

                with zt.ClientCache(
                    pool,
                    "127.0.0.1",
                    srv.port,
                    opts,
                    max_entries=3,
                    prefixes=["app:"],
                    reconnect_delay_s=0.04,
                ) as cache:
                    self.assertTrue(cache.is_tracking_active)
                    srv.clear_log()

                    # Hit serves locally without extra server GET
                    self.assertEqual(cache.get("app:k1"), "v1")
                    self.assertEqual(cache.get("app:k1"), "v1")
                    self.assertEqual(cache.stats().hits, 1)
                    self.assertEqual(srv.count_command("GET"), 1)

                    # Untracked prefix never cached
                    self.assertEqual(cache.get("other:x"), "ox1")
                    ctl.set("other:x", "ox2")
                    self.assertEqual(cache.get("other:x"), "ox2")

                    # Server mutation triggers RESP3 invalidation push
                    ctl.set("app:k1", "v2")
                    deadline = time.monotonic() + 2.0
                    while time.monotonic() < deadline and cache.stats().invalidations == 0:
                        time.sleep(0.015)
                    self.assertGreaterEqual(cache.stats().invalidations, 1)
                    self.assertEqual(cache.get("app:k1"), "v2")

                    # Bounded max_entries=3
                    cache.get("app:k2")
                    cache.get("app:k3")
                    cache.get("app:k4")
                    self.assertLessEqual(cache.stats().size, 3)

                    # FLUSHDB full flush
                    flushes_before = cache.stats().flushes
                    ctl.execute("FLUSHDB")
                    deadline = time.monotonic() + 2.0
                    while time.monotonic() < deadline and cache.stats().flushes == flushes_before:
                        time.sleep(0.015)
                    self.assertEqual(cache.stats().size, 0)

                    # Disconnect-flush safety invariant
                    inv_before_warm = cache.stats().invalidations
                    ctl.set("app:k1", "before-drop")
                    deadline = time.monotonic() + 2.0
                    while time.monotonic() < deadline and cache.stats().invalidations == inv_before_warm:
                        time.sleep(0.01)
                    self.assertEqual(cache.get("app:k1"), "before-drop")
                    self.assertEqual(cache.stats().size, 1)
                    ctl.execute("FAKE", "DROP_TRACKING")
                    deadline = time.monotonic() + 2.0
                    while time.monotonic() < deadline and cache.stats().disconnect_flushes == 0:
                        time.sleep(0.015)
                    self.assertGreaterEqual(cache.stats().disconnect_flushes, 1)
                    ctl.set("app:k1", "after-drop")
                    deadline = time.monotonic() + 2.0
                    while time.monotonic() < deadline and not cache.is_tracking_active:
                        time.sleep(0.015)
                    self.assertTrue(cache.is_tracking_active)
                    self.assertEqual(cache.get("app:k1"), "after-drop")

                    # MUST-FIX #1 regression: 200 invalidate/reload cycles stay strictly bounded
                    for _ in range(200):
                        cache.invalidate("app:k1")
                        self.assertEqual(cache.get("app:k1"), "after-drop")
                    self.assertLessEqual(cache.stats().size, 3)

                    # SHOULD-FIX #3 regression: bytes keys rejected with TypeError
                    with self.assertRaises(TypeError):
                        cache.get(b"app:k1")  # type: ignore[arg-type]

                # SHOULD-FIX #3 regression: mid-load invalidate / flush MUST NOT cache stale value
                mode = [0]
                holder: list[Any] = [None]

                def race_loader(k: str) -> str:
                    if mode[0] == 1:
                        holder[0].invalidate(k)
                    elif mode[0] == 2:
                        holder[0].invalidate_all()
                    return "stale-py"

                with zt.ClientCache(pool, "127.0.0.1", srv.port, opts, max_entries=16, loader=race_loader) as rcache:
                    holder[0] = rcache
                    mode[0] = 1
                    self.assertEqual(rcache.get("race:k"), "stale-py")
                    self.assertEqual(rcache.stats().size, 0)
                    mode[0] = 2
                    self.assertEqual(rcache.get("race:k"), "stale-py")
                    self.assertEqual(rcache.stats().size, 0)

                # TTL + cache_nulls + silent-peer heartbeat blackhole test
                ctl.set("ttl:py", "t1")
                ctl.delete("null:py")
                with zt.ClientCache(
                    pool,
                    "127.0.0.1",
                    srv.port,
                    opts,
                    ttl_seconds=0.07,
                    cache_nulls=True,
                    reconnect_delay_s=0.04,
                    heartbeat_interval_s=0.06,
                    heartbeat_timeout_s=0.08,
                ) as hb_cache:
                    self.assertIsNone(hb_cache.get("null:py"))
                    self.assertIsNone(hb_cache.get("null:py"))
                    self.assertEqual(hb_cache.stats().hits, 1)

                    self.assertEqual(hb_cache.get("ttl:py"), "t1")
                    time.sleep(0.11)
                    misses_before = hb_cache.stats().misses
                    self.assertEqual(hb_cache.get("ttl:py"), "t1")
                    self.assertEqual(hb_cache.stats().misses, misses_before + 1)

                    # Verify healthy heartbeat PING/PONG cycles do NOT flush cache before fault injection
                    srv.clear_log()
                    h_deadline = time.monotonic() + 1.5
                    while time.monotonic() < h_deadline and srv.count_command("PING") < 2:
                        time.sleep(0.02)
                    self.assertGreaterEqual(srv.count_command("PING"), 2)
                    self.assertEqual(hb_cache.stats().disconnect_flushes, 0)
                    self.assertTrue(hb_cache.is_tracking_active)

                    # Silent peer (delayed PING, no FIN/RST) triggers heartbeat disconnect-flush!
                    srv.add_fault(FaultRule(kind="delay_reply", cmd="PING", delay_ms=2000, remaining=1))
                    deadline = time.monotonic() + 2.5
                    while time.monotonic() < deadline and hb_cache.stats().disconnect_flushes == 0:
                        time.sleep(0.015)
                    self.assertGreaterEqual(hb_cache.stats().disconnect_flushes, 1)
                    srv.faults.clear()


class TestPhase5ExpandedCommands(unittest.TestCase):
    def test_geo_hll_bitmaps_functions_streams_scans_acl(self) -> None:
        from fake_resp_server import FakeRespServer

        with FakeRespServer() as srv:
            opts = zt.RdmaOptions(transport=zt.TRANSPORT_TCP, io_timeout_ms=3000)
            with zt.ValkeyRdmaClient("127.0.0.1", srv.port, opts).connect() as c:
                # Strings & Keys
                self.assertIsNone(c.setget("py5:sg", "v1"))
                self.assertEqual(c.setget("py5:sg", "v2"), "v1")
                self.assertEqual(c.getex("py5:sg", ex=30), "v2")
                self.assertGreater(c.pttl("py5:sg"), 0)
                self.assertEqual(c.getex("py5:sg", persist=True), "v2")
                self.assertEqual(c.pttl("py5:sg"), -1)
                self.assertTrue(c.pexpire("py5:sg", 20000))
                self.assertTrue(c.persist("py5:sg"))
                self.assertTrue(c.copy("py5:sg", "py5:sg2"))
                self.assertFalse(c.copy("py5:sg", "py5:sg2"))
                self.assertTrue(c.copy("py5:sg", "py5:sg2", replace=True))
                self.assertEqual(c.getdel("py5:sg"), "v2")
                self.assertIsNone(c.get("py5:sg"))
                self.assertEqual(c.unlink("py5:sg2"), 1)

                # Hashes, Scans, Hash Expiry
                c.hset("py5:h", "f1", "a")
                c.hset("py5:h", "f2", "b")
                cur, entries = c.hscan("py5:h", "0", match="f*", count=10)
                self.assertEqual(cur, "0")
                self.assertEqual(entries, {"f1": "a", "f2": "b"})
                self.assertEqual(c.hexpire("py5:h", 60, "f1", "missing"), [1, -2])
                httls = c.httl("py5:h", "f1", "f2", "missing")
                self.assertTrue(httls[0] > 0 and httls[1] == -1 and httls[2] == -2)

                c.sadd("py5:s", "alpha", "apricot", "banana")
                self.assertEqual(len(c.sscan("py5:s", "0", match="a*", count=10).keys), 2)
                c.zadd("py5:z", 1.5, "m1")
                c.zadd("py5:z", 2.5, "m2")
                _, zent = c.zscan("py5:z", "0", match="m*", count=10)
                self.assertEqual(len(zent), 2)
                self.assertEqual(c.zrem("py5:z", "m1"), 1)

                # Geo
                self.assertEqual(c.geoadd("py5:geo", 10.7522, 59.9139, "oslo"), 1)
                self.assertEqual(c.geoadd("py5:geo", 5.3221, 60.3913, "bergen"), 1)
                pos = c.geopos("py5:geo", "oslo", "missing")
                self.assertIsNotNone(pos[0])
                self.assertIsNone(pos[1])
                dist = c.geodist("py5:geo", "oslo", "bergen", "km")
                self.assertIsNotNone(dist)
                assert dist is not None
                self.assertTrue(280.0 < dist < 330.0)
                self.assertEqual(c.geosearch("py5:geo", 10.75, 59.91, 50.0, "km"), ["oslo"])

                # HyperLogLog
                self.assertTrue(c.pfadd("py5:hll1", "a", "b", "c"))
                self.assertTrue(c.pfadd("py5:hll2", "c", "d"))
                self.assertEqual(c.pfcount("py5:hll1", "py5:hll2"), 4)
                self.assertEqual(c.pfmerge("py5:hll3", "py5:hll1", "py5:hll2"), "OK")
                self.assertEqual(c.pfcount("py5:hll3"), 4)

                # Bitmaps
                self.assertEqual(c.setbit("py5:b1", 7, 1), 0)
                self.assertEqual(c.getbit("py5:b1", 7), 1)
                self.assertEqual(c.bitcount("py5:b1"), 1)
                self.assertEqual(c.bitpos("py5:b1", 1), 7)
                c.setbit("py5:b2", 6, 1)
                self.assertEqual(c.bitop("OR", "py5:bor", "py5:b1", "py5:b2"), 1)
                self.assertEqual(c.bitcount("py5:bor"), 2)

                # Functions & Scripting
                sha = c.script_load("return KEYS[1]")
                self.assertEqual(len(sha), 40)
                self.assertEqual(c.evalsha(sha, ["pk1"]), "pk1")
                self.assertEqual(c.function_load("#!lua name=pylib\n", replace=True), "pylib")
                self.assertTrue(len(c.function_list()) >= 1)
                self.assertEqual(c.fcall("fn", args=["hi"]), "hi")
                self.assertEqual(c.fcall_ro("fn", args=["ro"]), "ro")
                self.assertEqual(c.function_delete("pylib"), "OK")

                # Streams Consumer Groups & ACL
                sid = c.xadd("py5:st", {"evt": "ok"})
                self.assertEqual(c.xgroup_create("py5:st", "g1", "0", mkstream=True), "OK")
                xrg = c.xreadgroup("g1", "c1", "py5:st", ">", count=10)
                self.assertEqual(xrg, [["py5:st", [[sid, ["evt", "ok"]]]]])
                xpend = c.xpending("py5:st", "g1")
                self.assertEqual(xpend[0], 1)
                self.assertEqual(xpend[1], sid)
                self.assertEqual(xpend[2], sid)
                xclaim = c.xautoclaim("py5:st", "g1", "c2", 0, "0-0", count=10)
                self.assertEqual(xclaim[1], [[sid, ["evt", "ok"]]])
                self.assertEqual(c.xack("py5:st", "g1", sid), 1)
                self.assertEqual(c.acl_whoami(), "default")
                self.assertTrue(len(c.acl_list()) >= 1)

                # SHOULD-FIX #2 & NIT regressions: bitcount single bound + fractional getex
                with self.assertRaises(ValueError):
                    c.bitcount("py5:b1", start=0)
                with self.assertRaises(ValueError):
                    c.bitcount("py5:b1", end=1)
                c.set("py5:frac", "fv")
                self.assertEqual(c.getex("py5:frac", ex=0.5), "fv")
                self.assertGreater(c.pttl("py5:frac"), 0)

            # MUST-FIX #3 regression: decode_responses=False returns clean str cursors/SHAs/OK (never "b'...'")
            raw_opts = zt.RdmaOptions(transport=zt.TRANSPORT_TCP, io_timeout_ms=3000, decode_responses=False)
            with zt.ValkeyRdmaClient("127.0.0.1", srv.port, raw_opts).connect() as rc:
                sc = rc.scan("0", match="py5:*", count=50)
                self.assertEqual(sc.cursor, "0")
                hc, hent = rc.hscan("py5:h", "0", match="f*", count=10)
                self.assertEqual(hc, "0")
                self.assertEqual(hent, {b"f1": b"a", b"f2": b"b"})
                ss = rc.sscan("py5:s", "0", match="a*", count=10)
                self.assertEqual(ss.cursor, "0")
                zc, zent = rc.zscan("py5:z", "0", match="m*", count=10)
                self.assertEqual(zc, "0")
                self.assertGreaterEqual(len(zent), 1)
                sha_raw = rc.script_load("return KEYS[1]")
                self.assertEqual(len(sha_raw), 40)
                self.assertFalse(sha_raw.startswith("b'"))
                self.assertEqual(rc.evalsha(sha_raw, ["rk1"]), b"rk1")
                self.assertEqual(rc.pfmerge("py5:hll_raw", "py5:hll1"), "OK")
                self.assertEqual(rc.xgroup_create("py5:st_raw", "gr", "0", mkstream=True), "OK")
                self.assertEqual(rc.acl_whoami(), "default")
                self.assertTrue(all(isinstance(r, str) and not r.startswith("b'") for r in rc.acl_list()))
                self.assertEqual(rc.function_load("#!lua name=rawlib\n", replace=True), "rawlib")
                self.assertEqual(rc.function_delete("rawlib"), "OK")


class TestServerOperationalErrors(unittest.TestCase):
    def test_operational_errors_clusterdown_resp3_push_and_tls_timeout(self) -> None:
        import shutil
        import tempfile
        from fake_resp_server import FakeRespServer, FaultRule
        from gen_test_certs import generate_certs

        # 1. Standalone operational server errors (OOM, MISCONF, BUSY, MAXCLIENTS, MASTERDOWN, CROSSSLOT)
        #    raise ValkeyCommandError while keeping the connection synchronized without reconnect.
        with FakeRespServer() as srv:
            opts = zt.RdmaOptions(transport=zt.TRANSPORT_TCP, io_timeout_ms=2000)
            with zt.ValkeyRdmaClient("127.0.0.1", srv.port, opts).connect() as conn:
                self.assertTrue(conn.set("pyerr:k", "steady"))
                cases = [
                    ("OOM command not allowed when used memory > 'maxmemory'.", "SET", "OOM"),
                    ("MISCONF Redis is configured to save RDB snapshots, but it is currently not able to persist on disk.", "SET", "MISCONF"),
                    ("BUSY Redis is busy running a script. You can only call SCRIPT KILL or SHUTDOWN NOSAVE.", "GET", "BUSY"),
                    ("ERR max number of clients reached", "GET", "max number of clients"),
                    ("MASTERDOWN Link with MASTER is down and replica-serve-stale-data is set to 'no'.", "GET", "MASTERDOWN"),
                    ("CROSSSLOT Keys in request don't hash to the same slot", "MGET", "CROSSSLOT"),
                ]
                for err_msg, cmd, needle in cases:
                    srv.add_fault(FaultRule(kind="redirect", cmd=cmd, remaining=1, extra={"err": err_msg}))
                    with self.assertRaises(zt.ValkeyCommandError) as ctx:
                        if cmd == "SET":
                            conn.set("pyerr:tmp", "v")
                        elif cmd == "MGET":
                            conn.execute("MGET", "a", "b")
                        else:
                            conn.get("pyerr:k")
                    self.assertIn(needle, str(ctx.exception))
                    self.assertEqual(conn.get("pyerr:k"), "steady")

                # 2. Unsolicited RESP3 push (invalidate) interleaved during a pipelined batch on a data connection
                r3_opts = zt.RdmaOptions(transport=zt.TRANSPORT_TCP, resp_version=3, io_timeout_ms=2000)
                with zt.ValkeyRdmaClient("127.0.0.1", srv.port, r3_opts).connect() as r3:
                    self.assertEqual(r3.execute("CLIENT", "TRACKING", "ON", "BCAST", "PREFIX", "pypush:"), "OK")
                    self.assertTrue(r3.set("pypush:a", "va"))
                    self.assertTrue(r3.set("pypush:b", "vb"))
                    # Mutate from separate control connection to enqueue RESP3 invalidate push frames on r3
                    self.assertTrue(conn.set("pypush:a", "va2"))
                    self.assertTrue(conn.set("pypush:b", "vb2"))
                    time.sleep(0.03)
                    breps = r3.batch().get("pypush:a").ping().get("pypush:b").execute()
                    self.assertEqual(breps, ["va2", "PONG", "vb2"])
                    self.assertEqual(r3.get("pypush:a"), "va2")

            # 3. CLUSTERDOWN transient recovery and permanent exhaustion on ValkeyRdmaClusterClient
            srv.set_cluster_slots([(0, 16383, b"127.0.0.1", srv.port)])
            with zt.ValkeyRdmaClusterClient("127.0.0.1", srv.port, opts) as cl:
                self.assertTrue(cl.set("pycd:k", "ok-cd"))
                srv.add_fault(FaultRule(kind="redirect", cmd="GET", remaining=2, extra={"err": "CLUSTERDOWN The cluster is down"}))
                self.assertEqual(cl.get("pycd:k"), "ok-cd")

                srv.add_fault(FaultRule(kind="redirect", cmd="GET", remaining=20, extra={"err": "CLUSTERDOWN Hash slot not served"}))
                with self.assertRaises(zt.ValkeyCommandError) as ctx:
                    cl.get("pycd:k")
                self.assertIn("CLUSTERDOWN", str(ctx.exception))
                srv.faults.clear()
                self.assertEqual(cl.get("pycd:k"), "ok-cd")

        # 4. TLS mid-stream stall (DELAY_REPLY > io_timeout_ms) + clean TLS reconnect & APPLY_AND_DROP retry safety
        cert_dir = tempfile.mkdtemp(prefix="zettuce_py_tls_fault_")
        try:
            certs = generate_certs(cert_dir)
            with FakeRespServer(tls_cert=certs["server_cert"], tls_key=certs["server_key"]) as tls_srv:
                tls_opts = zt.TlsOptions(ca_cert_file=certs["ca_cert"], verify_mode=zt.TLS_VERIFY_FULL)
                ropts = zt.RdmaOptions(
                    transport=zt.TRANSPORT_TCP,
                    tls=tls_opts,
                    io_timeout_ms=150,
                    auto_reconnect=True,
                )
                with zt.ValkeyRdmaConnection("127.0.0.1", tls_srv.port, ropts) as tc:
                    self.assertTrue(tc.set("pytlsf:k", "alive"))
                    # Single transient TLS stall on idempotent GET recovers transparently via auto-reconnect
                    tls_srv.add_fault(FaultRule(kind="delay_reply", cmd="GET", delay_ms=450, remaining=1))
                    self.assertEqual(tc.get("pytlsf:k"), "alive")

                    # Persistent TLS stall exceeding retry budget fails cleanly within bounded time, then recovers
                    tls_srv.add_fault(FaultRule(kind="delay_reply", cmd="GET", delay_ms=1000, remaining=10))
                    t0 = time.monotonic()
                    with self.assertRaises(zt.RdmaError):
                        tc.get("pytlsf:k")
                    self.assertLess(time.monotonic() - t0, 2.0)
                    tls_srv.faults.clear()
                    self.assertEqual(tc.get("pytlsf:k"), "alive")

                    # Non-idempotent INCR over TLS with APPLY_AND_DROP must NOT replay under default SAFE_ONLY
                    tls_srv.add_fault(FaultRule(kind="apply_and_drop", cmd="INCR", remaining=1))
                    with self.assertRaises(zt.RdmaError):
                        tc.incr("pytlsf:cnt")
                    self.assertEqual(tc.get("pytlsf:cnt"), "1")

                    # Read-only execute("MGET", ...) recovers under SAFE_ONLY, fails under NONE & after WATCH,
                    # and write execute("INCR", ...) applies strictly once on APPLY_AND_DROP
                    tc.set("pyro:k1", "v1")
                    tc.set("pyro:k2", "v2")
                    tls_srv.add_fault(FaultRule(kind="drop_next", cmd="MGET", remaining=1))
                    self.assertEqual(tc.execute("MGET", "pyro:k1", "pyro:k2"), ["v1", "v2"])

                    none_opts = zt.RdmaOptions(
                        transport=zt.TRANSPORT_TCP, tls=tls_opts, io_timeout_ms=1000, retry_policy=zt.RETRY_NONE
                    )
                    with zt.ValkeyRdmaConnection("127.0.0.1", tls_srv.port, none_opts) as tc_none:
                        tls_srv.add_fault(FaultRule(kind="drop_next", cmd="MGET", remaining=1))
                        with self.assertRaises(zt.RdmaError):
                            tc_none.execute("MGET", "pyro:k1", "pyro:k2")

                    tc.execute("WATCH", "pyro:k1")
                    tls_srv.add_fault(FaultRule(kind="drop_next", cmd="MGET", remaining=1))
                    with self.assertRaises(zt.RdmaError):
                        tc.execute("MGET", "pyro:k1", "pyro:k2")
                    tc.reconnect()

                    tls_srv.add_fault(FaultRule(kind="apply_and_drop", cmd="INCR", remaining=1))
                    with self.assertRaises(zt.RdmaError):
                        tc.execute("INCR", "pyro:cnt")
                    self.assertEqual(tc.get("pyro:cnt"), "1")
        finally:
            shutil.rmtree(cert_dir, ignore_errors=True)


if __name__ == "__main__":
    unittest.main()
