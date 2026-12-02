#!/usr/bin/env python3
"""Python Valkey-over-RDMA (METH_FASTCALL C-ext) vs Python TCP benchmark."""

from __future__ import annotations

import socket
import sys
import time
from typing import List

import zettuce as zt


def report(label: str, ops: int, total_ns: int, lats_ns: List[int]) -> None:
    lats_ns.sort()
    n = len(lats_ns)
    ops_sec = ops * 1e9 / total_ns
    p50 = lats_ns[n // 2] / 1000.0
    p99 = lats_ns[(n * 99) // 100] / 1000.0
    p999 = lats_ns[(n * 999) // 1000] / 1000.0
    mx = lats_ns[-1] / 1000.0
    print(
        f"{label:<36} | {ops_sec:>10.0f} ops/s | p50={p50:>6.2f} us | p99={p99:>6.2f} us | p99.9={p999:>6.2f} us | max={mx:>7.2f} us"
    )


def main() -> None:
    if len(sys.argv) < 3:
        print(f"Usage: {sys.argv[0]} <host> <rdma_port> [iters=50000] [tcp_port]")
        sys.exit(1)

    host = sys.argv[1]
    rdma_port = int(sys.argv[2])
    iters = int(sys.argv[3]) if len(sys.argv) > 3 else 50_000
    tcp_port = int(sys.argv[4]) if len(sys.argv) > 4 else 0

    with zt.ValkeyRdmaClient(host, rdma_port, zt.RdmaOptions.low_latency()).connect() as conn:
        # 1. Python RDMA PING pipe=1
        for _ in range(3000):
            conn.ping()
        lats = [0] * iters
        t0 = time.perf_counter_ns()
        for i in range(iters):
            s = time.perf_counter_ns()
            conn.ping()
            lats[i] = time.perf_counter_ns() - s
        report("Python RDMA PING (pipe=1)", iters, time.perf_counter_ns() - t0, lats)

        # 2. Python RDMA GET 64B pipe=1
        conn.set("bench:py:64", "V" * 64)
        for _ in range(3000):
            conn.get("bench:py:64")
        lats = [0] * iters
        t0 = time.perf_counter_ns()
        for i in range(iters):
            s = time.perf_counter_ns()
            conn.get("bench:py:64")
            lats[i] = time.perf_counter_ns() - s
        report("Python RDMA GET 64B (pipe=1)", iters, time.perf_counter_ns() - t0, lats)

        # 3. Python RDMA ping_burst pipe=16
        pipe = 16
        bursts = max(iters // pipe, 1000)
        for _ in range(500):
            conn.ping_burst(pipe)
        blats = [0] * bursts
        t0 = time.perf_counter_ns()
        for i in range(bursts):
            s = time.perf_counter_ns()
            conn.ping_burst(pipe)
            blats[i] = time.perf_counter_ns() - s
        report("Python RDMA ping_burst (pipe=16)", bursts * pipe, time.perf_counter_ns() - t0, blats)

    if tcp_port > 0:
        with socket.create_connection((host, tcp_port)) as sock:
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            req = b"*1\r\n$4\r\nPING\r\n"
            for _ in range(2000):
                sock.sendall(req)
                got = 0
                while got < 7:
                    got += len(sock.recv(7 - got))
            tlats = [0] * iters
            t0 = time.perf_counter_ns()
            for i in range(iters):
                s = time.perf_counter_ns()
                sock.sendall(req)
                got = 0
                while got < 7:
                    got += len(sock.recv(7 - got))
                tlats[i] = time.perf_counter_ns() - s
            report("Python TCP  PING (pipe=1)", iters, time.perf_counter_ns() - t0, tlats)


if __name__ == "__main__":
    main()
