#!/usr/bin/env python3
"""Self-test for tests/fake_resp_server.py (TH-1)."""

import socket
import subprocess
import sys
import time
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from fake_resp_server import FakeRespServer, FaultRule, encode_array, encode_bulk


def send_cmd(sock: socket.socket, *args: bytes) -> None:
    sock.sendall(encode_array([encode_bulk(a) for a in args]))


def recv_line(sock: socket.socket) -> bytes:
    buf = bytearray()
    while not buf.endswith(b"\r\n"):
        b = sock.recv(1)
        if not b:
            break
        buf.extend(b)
    return bytes(buf)


class TestFakeRespServer(unittest.TestCase):
    def setUp(self) -> None:
        self.srv = FakeRespServer()
        self.host, self.port = self.srv.start()

    def tearDown(self) -> None:
        self.srv.stop()

    def _connect(self, timeout: float = 2.0) -> socket.socket:
        s = socket.create_connection((self.host, self.port), timeout=timeout)
        s.settimeout(timeout)
        return s

    def test_kv_state_and_log(self) -> None:
        with self._connect() as s:
            send_cmd(s, b"SET", b"k1", b"v1")
            self.assertEqual(recv_line(s), b"+OK\r\n")
            send_cmd(s, b"GET", b"k1")
            self.assertEqual(recv_line(s), b"$2\r\n")
            self.assertEqual(recv_line(s), b"v1\r\n")
            send_cmd(s, b"INCR", b"cnt")
            self.assertEqual(recv_line(s), b":1\r\n")
            send_cmd(s, b"LPUSH", b"list1", b"a")
            self.assertEqual(recv_line(s), b":1\r\n")

        self.assertEqual(self.srv.get_db_value(b"k1"), b"v1")
        self.assertEqual(self.srv.count_command("SET"), 1)
        self.assertEqual(self.srv.count_command("GET"), 1)
        self.assertEqual(self.srv.count_command("INCR"), 1)
        self.assertEqual(self.srv.count_command("LPUSH"), 1)

    def test_apply_and_drop(self) -> None:
        self.srv.add_fault(FaultRule(kind="apply_and_drop", cmd="INCR"))
        with self._connect() as s:
            send_cmd(s, b"INCR", b"drop_cnt")
            data = s.recv(64)
            self.assertEqual(data, b"")  # dropped before replying
        # State MUST have been updated!
        self.assertEqual(self.srv.get_db_value(b"drop_cnt"), b"1")

    def test_stall_read(self) -> None:
        with self._connect(timeout=2.0) as s:
            send_cmd(s, b"FAKE", b"STALL_READ", b"250")
            self.assertEqual(recv_line(s), b"+OK\r\n")
            t0 = time.monotonic()
            send_cmd(s, b"PING")
            self.assertEqual(recv_line(s), b"+PONG\r\n")
            elapsed = time.monotonic() - t0
            self.assertGreaterEqual(elapsed, 0.20)

    def test_delay_reply(self) -> None:
        self.srv.add_fault(FaultRule(kind="delay_reply", cmd="GET", delay_ms=200))
        with self._connect(timeout=2.0) as s:
            send_cmd(s, b"SET", b"a", b"first")
            self.assertEqual(recv_line(s), b"+OK\r\n")
            send_cmd(s, b"SET", b"b", b"second")
            self.assertEqual(recv_line(s), b"+OK\r\n")
            t0 = time.monotonic()
            # Pipeline GET a (delayed) followed immediately by GET b (not delayed).
            # Reply for a MUST still arrive before reply for b (strict FIFO).
            s.sendall(
                encode_array([encode_bulk(b"GET"), encode_bulk(b"a")])
                + encode_array([encode_bulk(b"GET"), encode_bulk(b"b")])
            )
            self.assertEqual(recv_line(s), b"$5\r\n")
            self.assertEqual(recv_line(s), b"first\r\n")
            elapsed = time.monotonic() - t0
            self.assertGreaterEqual(elapsed, 0.17)
            self.assertEqual(recv_line(s), b"$6\r\n")
            self.assertEqual(recv_line(s), b"second\r\n")

    def test_partial_reply_fifo_order(self) -> None:
        self.srv.add_fault(
            FaultRule(kind="partial_reply", cmd="GET", raw_bytes=b"$5\r\nhe", delay_ms=150, part2_bytes=b"llo\r\n")
        )
        with self._connect(timeout=2.0) as s:
            # Pipeline GET k (partial) followed by PING; PING's +PONG must NOT interleave between part1 & part2.
            s.sendall(
                encode_array([encode_bulk(b"GET"), encode_bulk(b"k")])
                + encode_array([encode_bulk(b"PING")])
            )
            self.assertEqual(recv_line(s), b"$5\r\n")
            self.assertEqual(recv_line(s), b"hello\r\n")
            self.assertEqual(recv_line(s), b"+PONG\r\n")

    def test_pipelined_stall_read_resumes_buffered_command(self) -> None:
        with self._connect(timeout=2.0) as s:
            t0 = time.monotonic()
            s.sendall(
                encode_array([encode_bulk(b"FAKE"), encode_bulk(b"STALL_READ"), encode_bulk(b"200")])
                + encode_array([encode_bulk(b"PING")])
            )
            self.assertEqual(recv_line(s), b"+OK\r\n")
            self.assertEqual(recv_line(s), b"+PONG\r\n")
            self.assertGreaterEqual(time.monotonic() - t0, 0.17)

    def test_hello_requires_auth_and_flushdb_is_per_db(self) -> None:
        self.srv.set_require_auth(b"secret", b"default")
        with self._connect(timeout=2.0) as s:
            send_cmd(s, b"HELLO", b"3")
            self.assertTrue(recv_line(s).startswith(b"-NOAUTH"))
            send_cmd(s, b"HELLO", b"3", b"AUTH", b"default", b"secret")
            self.assertEqual(recv_line(s), b"%2\r\n")
            for _ in range(7):
                recv_line(s)
            # Malformed LRANGE should return -ERR and keep server alive
            send_cmd(s, b"LRANGE", b"k", b"bad", b"args")
            self.assertTrue(recv_line(s).startswith(b"-ERR"))
            # DB 0 vs DB 1 isolation on FLUSHDB
            send_cmd(s, b"SET", b"k", b"db0val")
            self.assertEqual(recv_line(s), b"+OK\r\n")
            send_cmd(s, b"SELECT", b"1")
            self.assertEqual(recv_line(s), b"+OK\r\n")
            send_cmd(s, b"SET", b"k", b"db1val")
            self.assertEqual(recv_line(s), b"+OK\r\n")
            send_cmd(s, b"FLUSHDB")
            self.assertEqual(recv_line(s), b"+OK\r\n")
            send_cmd(s, b"SELECT", b"0")
            self.assertEqual(recv_line(s), b"+OK\r\n")
            send_cmd(s, b"GET", b"k")
            self.assertEqual(recv_line(s), b"$6\r\n")
            self.assertEqual(recv_line(s), b"db0val\r\n")

    def test_raw_reply(self) -> None:
        self.srv.add_fault(FaultRule(kind="raw_reply", cmd="PING", raw_bytes=b",3.14159\r\n"))
        with self._connect() as s:
            send_cmd(s, b"PING")
            self.assertEqual(recv_line(s), b",3.14159\r\n")

    def test_pubsub_msg_before_ack(self) -> None:
        self.srv.add_fault(
            FaultRule(kind="pubsub_msg_before_ack", cmd="SUBSCRIBE", channel=b"news", payload=b"hello")
        )
        with self._connect() as s:
            send_cmd(s, b"SUBSCRIBE", b"news")
            # First frame: message
            self.assertEqual(recv_line(s), b"*3\r\n")
            self.assertEqual(recv_line(s), b"$7\r\n")
            self.assertEqual(recv_line(s), b"message\r\n")
            self.assertEqual(recv_line(s), b"$4\r\n")
            self.assertEqual(recv_line(s), b"news\r\n")
            self.assertEqual(recv_line(s), b"$5\r\n")
            self.assertEqual(recv_line(s), b"hello\r\n")
            # Second frame: subscribe ack
            self.assertEqual(recv_line(s), b"*3\r\n")
            self.assertEqual(recv_line(s), b"$9\r\n")
            self.assertEqual(recv_line(s), b"subscribe\r\n")
            self.assertEqual(recv_line(s), b"$4\r\n")
            self.assertEqual(recv_line(s), b"news\r\n")
            self.assertEqual(recv_line(s), b":1\r\n")

    def test_large_pipeline_does_not_deadlock(self) -> None:
        count = 20000
        payload = encode_array([encode_bulk(b"PING")]) * count
        with self._connect(timeout=10.0) as s:
            s.sendall(payload)
            expected = len(b"+PONG\r\n") * count
            received = 0
            while received < expected:
                chunk = s.recv(65536)
                self.assertTrue(len(chunk) > 0)
                received += len(chunk)
            self.assertEqual(received, expected)

    def test_cli_subprocess_startup(self) -> None:
        script = str(Path(__file__).resolve().parent / "fake_resp_server.py")
        proc = subprocess.Popen(
            [sys.executable, script, "--port", "0"],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        try:
            assert proc.stdout is not None
            line = proc.stdout.readline().strip()
            self.assertTrue(line.startswith("FAKE_RESP_SERVER_READY "), line)
            _, host, port_s = line.split()
            with socket.create_connection((host, int(port_s)), timeout=2.0) as s:
                send_cmd(s, b"PING")
                self.assertEqual(recv_line(s), b"+PONG\r\n")
        finally:
            proc.terminate()
            proc.wait(timeout=5)
            if proc.stdout:
                proc.stdout.close()
            if proc.stderr:
                proc.stderr.close()


if __name__ == "__main__":
    unittest.main()
