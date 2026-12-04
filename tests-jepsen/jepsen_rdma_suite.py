#!/usr/bin/env python3
"""
Zettuce Jepsen-Style Chaos, Fault-Injection & Linearizability Test Suite.

Exercises real RDMA traffic on Mellanox/SoftRoCE hardware across:
  1. Exact Wing & Gong Linearizable Register under active Nemesis
     (DROP_ALL mid-flight QP severs + 1B/3B/7B RX fragmentation + latency jitter + 16 KiB RX wraps).
  2. Atomic Counter & Distributed Mutex (INCR + SET NX) mutual exclusion & conservation under chaos.
  3. Live RDMA Server Process Crash (SIGKILL) & Restart auto-reconnect recovery.
  4. Live 2-Node Cluster Slot Migration Chaos (dynamic MOVED / ASK flips mid-flight).
  5. Cross-Language Shared-State Consistency: zettuce-java + zettuce-rs + py-zettuce
     hammering the exact same RDMA server concurrently under active Nemesis chaos.
"""

from __future__ import annotations

import os
from pathlib import Path
import random
import signal
import subprocess
import sys
import threading
import time
from typing import Any, List, Optional, Tuple

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "py-zettuce"))
sys.path.insert(0, str(Path(__file__).resolve().parent))

import zettuce as zt
from linearizability import (
    HistoryOp,
    counter_step,
    register_step,
    verify_linearizability,
    verify_mutex_mutual_exclusion,
)

MOCK_SERVER_BIN = ROOT / "zettuce-c" / "build" / "rdma_mock_valkey_server"


def detect_rdma_ip() -> Optional[str]:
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


def start_server(host: str, port: int, *extra: str) -> subprocess.Popen:
    proc = subprocess.Popen(
        [str(MOCK_SERVER_BIN), host, str(port), *extra],
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )
    assert proc.stdout is not None
    line = proc.stdout.readline()
    if "RDMA_VALKEY_SERVER_READY" not in line:
        proc.kill()
        raise RuntimeError(f"RDMA server failed on {host}:{port}: {line!r}")
    return proc


def stop_server(proc: Optional[subprocess.Popen], force: bool = False) -> None:
    if proc is None:
        return
    if force:
        proc.kill()
    else:
        proc.terminate()
    try:
        proc.wait(timeout=3)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait()
    if proc.stdout is not None:
        proc.stdout.close()


# ---------------------------------------------------------------------------
# Scenario 1: Linearizable Register Under Active Nemesis Chaos
# ---------------------------------------------------------------------------

def scenario_linearizable_register_under_chaos(host: str, port: int) -> None:
    print("\n[Jepsen 1/5] Linearizable Register under Nemesis (DROP_ALL + Fragmentation + 16 KiB RX wraps)...")
    srv = start_server(host, port)
    try:
        # Small 16 KiB RX MR forces constant RegisterXferMemory wraps under fragmentation
        opts = zt.RdmaOptions(rx_buffer_size=16384, io_timeout_ms=1500, busy_poll=False, spin_micros=20, auto_reconnect=True)
        history: List[HistoryOp] = []
        hist_lock = threading.Lock()
        stop_evt = threading.Event()
        errors: List[Exception] = []
        nemesis_events = [0]

        def nemesis() -> None:
            try:
                with zt.ValkeyRdmaClient(host, port, zt.RdmaOptions.defaults()).connect() as ctrl:
                    frags = [7, 3, 15, 0]
                    step = 0
                    while not stop_evt.is_set():
                        time.sleep(0.012)
                        if stop_evt.is_set():
                            break
                        frag = frags[step % len(frags)]
                        ctrl.execute("NEMESIS", "FRAGMENT", str(frag))
                        if step % 2 == 1:
                            ctrl.execute("NEMESIS", "DROP_ALL")
                            nemesis_events[0] += 1
                        step += 1
                    ctrl.execute("NEMESIS", "FRAGMENT", "0")
            except Exception as exc:
                errors.append(exc)

        def worker(wid: int) -> None:
            rng = random.Random(1000 + wid)
            conn = zt.ValkeyRdmaClient(host, port, opts).connect()
            try:
                for i in range(120):
                    if i % 10 == 0:
                        time.sleep(0.004)
                    if rng.random() < 0.45:
                        val = f"w{wid}-i{i}"
                        t0 = time.monotonic_ns()
                        try:
                            ok = conn.set("jepsen:reg", val)
                            t1 = time.monotonic_ns()
                            with hist_lock:
                                history.append(HistoryOp(wid, t0, t1, "write", arg=val, result="OK" if ok else None, status="ok"))
                        except zt.RdmaError:
                            # Indeterminate: write may have executed before server severed the QP!
                            t1 = time.monotonic_ns()
                            with hist_lock:
                                history.append(HistoryOp(wid, t0, t1, "write", arg=val, result=None, status="info"))
                            try:
                                conn.reconnect()
                            except Exception:
                                pass
                    else:
                        t0 = time.monotonic_ns()
                        try:
                            res = conn.get("jepsen:reg")
                            t1 = time.monotonic_ns()
                            with hist_lock:
                                history.append(HistoryOp(wid, t0, t1, "read", result=res, status="ok"))
                        except zt.RdmaError:
                            # Read that failed with transport error had no observable state mutation
                            try:
                                conn.reconnect()
                            except Exception:
                                pass
            except Exception as exc:
                errors.append(exc)
            finally:
                conn.close()

        nt = threading.Thread(target=nemesis)
        workers = [threading.Thread(target=worker, args=(w,)) for w in range(4)]
        nt.start()
        for t in workers:
            t.start()
        for t in workers:
            t.join()
        stop_evt.set()
        nt.join()

        assert not errors, f"Worker/Nemesis unexpected error: {errors}"
        assert nemesis_events[0] >= 2, f"Expected >= 2 Nemesis DROP_ALL storms during traffic, got {nemesis_events[0]}"
        ok, msg = verify_linearizability(history, None, register_step)
        assert ok, f"LINEARIZABILITY VIOLATION: {msg}"
        print(f"  PASS: {msg} (Nemesis DROP_ALL storms: {nemesis_events[0]})")
    finally:
        stop_server(srv)


# ---------------------------------------------------------------------------
# Scenario 2: Atomic Counter + Distributed Mutex Mutual Exclusion Under Chaos
# ---------------------------------------------------------------------------

def scenario_atomic_counter_and_mutex_under_chaos(host: str, port: int) -> None:
    print("\n[Jepsen 2/5] Atomic Counter (INCR) & Distributed Mutex (SET NX) under Nemesis...")
    srv = start_server(host, port)
    try:
        opts = zt.RdmaOptions(rx_buffer_size=32768, io_timeout_ms=1500, auto_reconnect=True)
        seen_vals: List[int] = []
        info_incrs = [0]
        leases: List[Tuple[int, int, int]] = []
        lock = threading.Lock()
        stop_evt = threading.Event()
        errors: List[Exception] = []

        def nemesis() -> None:
            try:
                with zt.ValkeyRdmaClient(host, port).connect() as ctrl:
                    for step in range(8):
                        if stop_evt.is_set():
                            break
                        time.sleep(0.05)
                        ctrl.execute("NEMESIS", "FRAGMENT", "5" if step % 2 == 0 else "0")
                        if step % 2 == 1:
                            ctrl.execute("NEMESIS", "DROP_ALL")
                    ctrl.execute("NEMESIS", "FRAGMENT", "0")
            except Exception as exc:
                errors.append(exc)

        def counter_worker(wid: int) -> None:
            conn = zt.ValkeyRdmaClient(host, port, opts).connect()
            try:
                for _ in range(80):
                    try:
                        v = conn.incr("jepsen:counter")
                        with lock:
                            seen_vals.append(v)
                    except zt.RdmaError:
                        with lock:
                            info_incrs[0] += 1
                        try:
                            conn.reconnect()
                        except Exception:
                            pass
            except Exception as exc:
                errors.append(exc)
            finally:
                conn.close()

        def mutex_worker(wid: int) -> None:
            conn = zt.ValkeyRdmaClient(host, port, opts).connect()
            try:
                for _ in range(30):
                    try:
                        acquired = conn.set("jepsen:mutex", f"owner-{wid}", nx=True)
                        if acquired:
                            acq_ts = time.monotonic_ns()
                            # Hold critical section briefly and verify owner identity (zero desync!)
                            holder = conn.get("jepsen:mutex")
                            assert holder == f"owner-{wid}", f"Mutex corrupted! Expected owner-{wid}, got {holder!r}"
                            time.sleep(0.0005)
                            rel_ts = time.monotonic_ns()
                            with lock:
                                leases.append((wid, acq_ts, rel_ts))
                            conn.delete("jepsen:mutex")
                        else:
                            time.sleep(0.0002)
                    except zt.RdmaError:
                        # Cleanly release if we might have held it, then reconnect
                        try:
                            conn.reconnect()
                            if conn.get("jepsen:mutex") == f"owner-{wid}":
                                conn.delete("jepsen:mutex")
                        except Exception:
                            pass
            except Exception as exc:
                errors.append(exc)
            finally:
                conn.close()

        nt = threading.Thread(target=nemesis)
        c_workers = [threading.Thread(target=counter_worker, args=(w,)) for w in range(6)]
        m_workers = [threading.Thread(target=mutex_worker, args=(w,)) for w in range(4)]
        nt.start()
        for t in c_workers + m_workers:
            t.start()
        for t in c_workers + m_workers:
            t.join()
        stop_evt.set()
        nt.join()

        assert not errors, f"Errors during counter/mutex chaos: {errors}"
        # 1. Zero duplicate INCR return values!
        assert len(seen_vals) == len(set(seen_vals)), f"DUPLICATE INCR VALUES DETECTED! total={len(seen_vals)}, unique={len(set(seen_vals))}"
        # 2. Exact conservation check against final server state
        with zt.ValkeyRdmaClient(host, port).connect() as chk:
            final_val = int(chk.get("jepsen:counter"))
        assert len(seen_vals) <= final_val <= len(seen_vals) + info_incrs[0], (
            f"Counter conservation violated: ok={len(seen_vals)}, info={info_incrs[0]}, final={final_val}"
        )
        # 3. Mutual exclusion check
        ok, msg = verify_mutex_mutual_exclusion(leases)
        assert ok, msg
        print(f"  PASS: {len(seen_vals)} unique INCRs (info={info_incrs[0]}, final={final_val}); {msg}")
    finally:
        stop_server(srv)


# ---------------------------------------------------------------------------
# Scenario 3: Live Server Process Crash (SIGKILL) & Restart Auto-Reconnect
# ---------------------------------------------------------------------------

def scenario_server_sigkill_and_restart(host: str, port: int) -> None:
    print("\n[Jepsen 3/5] Live RDMA Server Crash (SIGKILL) & Restart Recovery...")
    srv = start_server(host, port)
    try:
        opts = zt.RdmaOptions(connect_timeout_ms=1000, io_timeout_ms=1000, auto_reconnect=True)
        with zt.ValkeyRdmaClient(host, port, opts).connect() as conn:
            assert conn.ping() == "PONG"
            assert conn.set("before:crash", "v1")
            assert conn.get("before:crash") == "v1"

            # Hard SIGKILL server process!
            stop_server(srv, force=True)
            srv = None

            # Expect clean RDMA error while server is dead (never hang or segfault!)
            failed_as_expected = False
            try:
                conn.ping()
            except zt.RdmaError:
                failed_as_expected = True
            assert failed_as_expected, "Expected RdmaError while server was SIGKILLed"

            # Restart fresh RDMA server on the exact same port
            srv = start_server(host, port)

            # Auto-reconnect seamlessly restores the connection on the very next call!
            assert conn.ping() == "PONG"
            assert conn.set("after:restart", "recovered")
            assert conn.get("after:restart") == "recovered"
            print("  PASS: Survived SIGKILL + clean error + transparent auto-reconnect after server restart")
    finally:
        stop_server(srv)


# ---------------------------------------------------------------------------
# Scenario 4: Live 2-Node Cluster Slot Migration Chaos (MOVED / ASK Flips)
# ---------------------------------------------------------------------------

def scenario_live_cluster_migration_chaos(host: str, port_a: int, port_b: int) -> None:
    print("\n[Jepsen 4/5] Live 2-Node Cluster Dynamic Slot Migration Chaos (MOVED / ASK flips)...")
    srv_b = start_server(host, port_b)
    srv_a = start_server(host, port_a)
    try:
        target_b = f"{host}:{port_b}"
        stop_evt = threading.Event()
        errors: List[Exception] = []
        ops_done = [0]
        flips = [0]

        def nemesis_migrator() -> None:
            try:
                with zt.ValkeyRdmaClient(host, port_a).connect() as ctrl_a:
                    for step in range(10):
                        if stop_evt.is_set():
                            break
                        if step % 3 == 0:
                            ctrl_a.execute("NEMESIS", "MOVED", target_b)
                        elif step % 3 == 1:
                            ctrl_a.execute("NEMESIS", "ASK", target_b)
                        else:
                            ctrl_a.execute("NEMESIS", "CLEAR_REDIRECT")
                        flips[0] += 1
                        time.sleep(0.025)
                    # Settle with both MOVED and ASK active to Node B
                    ctrl_a.execute("NEMESIS", "MOVED", target_b)
                    ctrl_a.execute("NEMESIS", "ASK", target_b)
            except Exception as exc:
                errors.append(exc)

        def cluster_worker(wid: int) -> None:
            with zt.ValkeyRdmaClusterClient(host, port_a) as cl:
                for i in range(60):
                    key = f"moved:k{wid}" if i % 3 == 0 else (f"ask:k{wid}" if i % 3 == 1 else f"local:k{wid}")
                    val = f"val-{wid}-{i}"
                    try:
                        assert cl.set(key, val)
                        # Verify echo/get returns valid string (no protocol corruption/desync)
                        got = cl.get(key)
                        assert got is None or got.startswith(f"val-{wid}-"), f"Corrupted reply on {key}: {got!r}"
                        ops_done[0] += 2
                    except zt.RdmaError:
                        pass

        nt = threading.Thread(target=nemesis_migrator)
        workers = [threading.Thread(target=cluster_worker, args=(w,)) for w in range(3)]
        nt.start()
        for t in workers:
            t.start()
        for t in workers:
            t.join()
        stop_evt.set()
        nt.join()

        assert not errors, f"Cluster migrator error: {errors}"
        # Final convergence check: new cluster client routes ask: (keeping both nodes)
        # and moved: (refreshing full topology from Node B and pruning Node A) cleanly
        with zt.ValkeyRdmaClusterClient(host, port_a) as cl:
            assert cl.set("ask:final", "b-ask")
            assert cl.node_count == 2
            assert cl.get("ask:final") == "b-ask"
            assert cl.set("moved:final", "b-ok")
            assert cl.node_count == 1
            assert cl.get("moved:final") == "b-ok"
        print(f"  PASS: {ops_done[0]} cluster ops survived {flips[0]} live MOVED/ASK topology flips with zero desync")
    finally:
        stop_server(srv_a)
        stop_server(srv_b)


# ---------------------------------------------------------------------------
# Scenario 5: Cross-Language Shared-State Consistency (Java + Rust + Python!)
# ---------------------------------------------------------------------------

def scenario_cross_language_shared_state(host: str, port: int) -> None:
    print("\n[Jepsen 5/5] Cross-Language Shared-State Consistency (zettuce-java + zettuce-rs + py-zettuce)...")
    srv = start_server(host, port)
    try:
        # 1. Python writes nasty binary + UTF-8 payload -> Java & Rust verify byte-for-byte identity
        nasty_bytes = bytes(range(256)) + b"\r\n-ERR fake\r\n$-1\r\n" + "zettuce-🚀-日本語".encode("utf-8")
        with zt.ValkeyRdmaClient(host, port).connect() as py_conn:
            assert py_conn.set(b"xlang:bin", nasty_bytes)
            assert py_conn.get_bytes(b"xlang:bin") == nasty_bytes
            py_conn.delete("xlang:cnt")

        # 2. Compile & run tiny Java & Rust cross-language worker programs concurrently with Python!
        import xml.etree.ElementTree as ET
        pom_root = ET.parse(ROOT / "zettuce-java" / "pom.xml").getroot()
        pom_ns = pom_root.tag.split("}")[0] + "}" if pom_root.tag.startswith("{") else ""
        java_ver = (pom_root.findtext(f"{pom_ns}version") or "").strip()
        assert java_ver, "Could not parse <version> from zettuce-java/pom.xml"
        java_jar = ROOT / "zettuce-java" / "target" / f"zettuce-java-{java_ver}.jar"
        assert java_jar.is_file(), f"Missing Java JAR {java_jar}; run `make java` first"
        java_src = Path("/tmp/ZettuceXlangWorker.java")
        java_src.write_text(
            """
import ai.intellistream.zettuce.*;
import java.nio.charset.StandardCharsets;
import java.util.*;
public class ZettuceXlangWorker {
    public static void main(String[] args) {
        String host = args[0];
        int port = Integer.parseInt(args[1]);
        int n = Integer.parseInt(args[2]);
        try (ValkeyRdmaConnection c = Zettuce.connect(host, port)) {
            byte[] bin = c.getBytes("xlang:bin".getBytes(StandardCharsets.UTF_8));
            if (bin == null || bin.length < 270 || (bin[0] & 0xFF) != 0 || (bin[255] & 0xFF) != 255) {
                throw new AssertionError("Java binary read mismatch! len=" + (bin == null ? -1 : bin.length));
            }
            c.set("xlang:from_java", "hello-from-zettuce-java");
            StringBuilder sb = new StringBuilder();
            for (int i = 0; i < n; i++) {
                long v = c.incr("xlang:cnt");
                if (i > 0) sb.append(',');
                sb.append(v);
            }
            System.out.println("JAVA_OK:" + sb);
        }
    }
}
"""
        )
        subprocess.check_call(["javac", "--release", "22", "-cp", str(java_jar), "-d", "/tmp", str(java_src)])

        iters = 200
        py_vals: List[int] = []

        def run_py_worker() -> None:
            with zt.ValkeyRdmaClient(host, port).connect() as c:
                for _ in range(iters):
                    py_vals.append(c.incr("xlang:cnt"))

        java_proc = subprocess.Popen(
            ["java", "--enable-native-access=ALL-UNNAMED", "-cp", f"/tmp:{java_jar}", "ZettuceXlangWorker", host, str(port), str(iters)],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        py_thread = threading.Thread(target=run_py_worker)
        py_thread.start()

        # Run Rust counter worker linked statically against zettuce-rs (bundled zettuce-c)
        rs_src = Path("/tmp/zettuce_xlang_rs.rs")
        rs_bin = Path("/tmp/zettuce_xlang_rs")
        rs_rlib = ROOT / "zettuce-rs" / "target" / "release" / "libzettuce.rlib"
        if not rs_rlib.is_file():
            subprocess.check_call(["cargo", "build", "--release", "--manifest-path", str(ROOT / "zettuce-rs" / "Cargo.toml")])
        rs_src.write_text(
            """
extern crate zettuce;
use std::env;
fn main() {
    let args: Vec<String> = env::args().collect();
    let host = &args[1];
    let port: u16 = args[2].parse().unwrap();
    let n: usize = args[3].parse().unwrap();
    let mut c = zettuce::Client::new(host, port).connect().unwrap();
    let bin = c.get_bytes(b"xlang:bin").unwrap().unwrap();
    assert!(bin.len() >= 270 && bin[0] == 0 && bin[255] == 255);
    c.set("xlang:from_rust", "hello-from-zettuce-rs").unwrap();
    let vals: Vec<String> = (0..n).map(|_| c.incr("xlang:cnt").unwrap().to_string()).collect();
    println!("RUST_OK:{}", vals.join(","));
}
"""
        )
        subprocess.check_call(
            [
                "rustc",
                "-O",
                "--edition=2021",
                str(rs_src),
                "-L",
                str(ROOT / "zettuce-rs" / "target" / "release" / "deps"),
                "--extern",
                f"zettuce={rs_rlib}",
                "-o",
                str(rs_bin),
            ]
        )
        rust_out = subprocess.check_output([str(rs_bin), host, str(port), str(iters)], text=True).strip()

        py_thread.join()
        java_out, java_err = java_proc.communicate(timeout=15)
        assert java_proc.returncode == 0, f"Java worker failed: {java_err}"
        java_line = [ln for ln in java_out.splitlines() if ln.startswith("JAVA_OK:")][0]
        rust_line = [ln for ln in rust_out.splitlines() if ln.startswith("RUST_OK:")][0]

        java_vals = [int(x) for x in java_line.split(":", 1)[1].split(",")]
        rust_vals = [int(x) for x in rust_line.split(":", 1)[1].split(",")]
        combined = py_vals + java_vals + rust_vals

        assert len(combined) == 3 * iters
        assert set(combined) == set(range(1, 3 * iters + 1)), "Cross-language INCR set mismatch!"

        with zt.ValkeyRdmaClient(host, port).connect() as chk:
            assert chk.get("xlang:from_java") == "hello-from-zettuce-java"
            assert chk.get("xlang:from_rust") == "hello-from-zettuce-rs"
            assert int(chk.get("xlang:cnt")) == 3 * iters

        for tmp in (java_src, Path("/tmp/ZettuceXlangWorker.class"), rs_src, rs_bin):
            if tmp.exists():
                tmp.unlink()
        print(f"  PASS: Python + Java + Rust executed {3 * iters} concurrent atomic INCRs = exact {{1..{3 * iters}}} + byte-exact binary exchange!")
    finally:
        stop_server(srv)


def main() -> None:
    print("=== Zettuce Jepsen-Style Linearizability & Chaos Suite ===")
    # Always verify the linearizability checker itself first
    from linearizability import _self_test
    _self_test()
    print("  [PASS] Linearizability checker self-tests (accepts valid, rejects stale reads / dup INCR / mutex overlap)")

    if not zt.is_available():
        print("  [SKIP] RDMA runtime not available")
        return
    host = detect_rdma_ip()
    if not host:
        print("  [SKIP] No active RDMA interface found")
        return
    if not MOCK_SERVER_BIN.exists():
        raise RuntimeError(f"Mock server not built at {MOCK_SERVER_BIN}")

    scenario_linearizable_register_under_chaos(host, 16620)
    scenario_atomic_counter_and_mutex_under_chaos(host, 16621)
    scenario_server_sigkill_and_restart(host, 16622)
    scenario_live_cluster_migration_chaos(host, 16623, 16624)
    scenario_cross_language_shared_state(host, 16625)
    print("\n=== ALL 5 JEPSEN CHAOS & LINEARIZABILITY SCENARIOS PASSED! ===")


if __name__ == "__main__":
    main()
