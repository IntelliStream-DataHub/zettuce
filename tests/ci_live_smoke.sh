#!/usr/bin/env bash
# End-to-end live TCP + Unix domain socket smoke test across Python, Java 22+ FFM,
# and Rust against a real Valkey (or Redis) server for GitHub Actions CI.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
SERVER_BIN="$(command -v valkey-server || command -v redis-server || true)"
if [ -z "$SERVER_BIN" ]; then
    echo "ERROR: neither valkey-server nor redis-server found in PATH" >&2
    exit 1
fi

PORT=16399
SOCK=/tmp/zettuce-ci-live.sock
PID=/tmp/zettuce-ci-live.pid
LOG=/tmp/zettuce-ci-live.log
TMPDIR_TEST=/tmp/zettuce-ci-work

cleanup() {
    if [ -f "$PID" ]; then
        kill "$(cat "$PID")" 2>/dev/null || true
    fi
    rm -rf "$SOCK" "$PID" "$LOG" "$TMPDIR_TEST"
}
trap cleanup EXIT

rm -rf "$SOCK" "$PID" "$LOG" "$TMPDIR_TEST"
mkdir -p "$TMPDIR_TEST"

echo "=== Starting live server: $SERVER_BIN (TCP 127.0.0.1:$PORT + AF_UNIX $SOCK) ==="
"$SERVER_BIN" \
    --bind 127.0.0.1 \
    --port "$PORT" \
    --unixsocket "$SOCK" \
    --unixsocketperm 700 \
    --save "" \
    --appendonly no \
    --daemonize yes \
    --pidfile "$PID" \
    --logfile "$LOG"

for _ in $(seq 1 50); do
    [ -S "$SOCK" ] && break
    sleep 0.05
done
test -S "$SOCK"

echo "=== 1/3 Python live TCP (RESP2/3 + AUTO) & AF_UNIX ==="
PYTHONPATH="$ROOT/py-zettuce" python3 - "$PORT" "$SOCK" <<'PY'
import sys
from zettuce import ValkeyRdmaClient, RdmaOptions, TRANSPORT_TCP, TRANSPORT_UNIX

port = int(sys.argv[1])
sock = sys.argv[2]

for ver in (2, 3):
    opts = RdmaOptions(transport=TRANSPORT_TCP, resp_version=ver, client_name=f"ci-py-r{ver}")
    with ValkeyRdmaClient("127.0.0.1", port, opts).connect() as c:
        assert c.active_transport == TRANSPORT_TCP
        assert c.ping() == "PONG"
        c.set(f"ci:py:r{ver}", "ok-tcp")
        assert c.get(f"ci:py:r{ver}") == "ok-tcp"
        assert c.ping_burst(16) == 16
        c.reconnect()
        assert c.get(f"ci:py:r{ver}") == "ok-tcp"

# AUTO fallback to TCP when no RDMA listener is present
with ValkeyRdmaClient("127.0.0.1", port, RdmaOptions.auto(port)).connect() as c:
    assert c.active_transport == TRANSPORT_TCP
    assert c.ping() == "PONG"

# Unix domain socket (raw path + unix:// URI)
for target in (sock, f"unix://{sock}"):
    opts = RdmaOptions(transport=TRANSPORT_UNIX, resp_version=3, client_name="ci-py-uds")
    with ValkeyRdmaClient.unix(target, opts).connect() as c:
        assert c.active_transport == TRANSPORT_UNIX
        assert c.ping() == "PONG"
        c.set("ci:py:uds", "ok-uds")
        assert c.get("ci:py:uds") == "ok-uds"
        assert c.ping_burst(16) == 16
        c.reconnect()
        assert c.get("ci:py:uds") == "ok-uds"

print("PYTHON_CI_LIVE_OK")
PY

echo "=== 2/3 Java 22+ FFM live TCP (RESP2/3 + AUTO) & AF_UNIX ==="
JAVA_VER="$(python3 -c 'import xml.etree.ElementTree as ET, sys; r = ET.parse(sys.argv[1]).getroot(); ns = r.tag.split("}")[0] + "}" if r.tag.startswith("{") else ""; print((r.findtext(f"{ns}version") or "").strip())' "$ROOT/zettuce-java/pom.xml")"
JAR="$ROOT/zettuce-java/target/zettuce-java-${JAVA_VER}.jar"
test -f "$JAR"
cat > "$TMPDIR_TEST/CiLiveTest.java" <<'JAVA'
import ai.intellistream.zettuce.*;
public class CiLiveTest {
    public static void main(String[] args) throws Exception {
        int port = Integer.parseInt(args[0]);
        String sock = args[1];

        for (int ver : new int[]{2, 3}) {
            var opts = RdmaConnectionOptions.builder()
                    .transport(RdmaConnectionOptions.Transport.TCP)
                    .respVersion(ver)
                    .clientName("ci-java-r" + ver)
                    .build();
            try (var conn = Zettuce.connect("127.0.0.1", port, opts)) {
                if (conn.activeTransport() != RdmaConnectionOptions.Transport.TCP)
                    throw new AssertionError("expected TCP");
                if (!"PONG".equals(conn.ping())) throw new AssertionError("PING failed");
                conn.set("ci:java:r" + ver, "ok-tcp");
                if (!"ok-tcp".equals(conn.get("ci:java:r" + ver))) throw new AssertionError("GET mismatch");
                if (conn.pingBurst(16) != 16) throw new AssertionError("pingBurst failed");
                conn.reconnect();
                if (!"ok-tcp".equals(conn.get("ci:java:r" + ver))) throw new AssertionError("reconnect GET failed");
            }
        }

        try (var conn = Zettuce.connect("127.0.0.1", port, RdmaConnectionOptions.auto(port))) {
            if (conn.activeTransport() != RdmaConnectionOptions.Transport.TCP)
                throw new AssertionError("AUTO expected TCP fallback");
            if (!"PONG".equals(conn.ping())) throw new AssertionError("AUTO PING failed");
        }

        for (String target : new String[]{sock, "unix://" + sock}) {
            var opts = RdmaConnectionOptions.builder()
                    .transport(RdmaConnectionOptions.Transport.UNIX)
                    .respVersion(3)
                    .clientName("ci-java-uds")
                    .build();
            try (var conn = ValkeyRdmaClient.createUnix(target, opts).connect()) {
                if (conn.activeTransport() != RdmaConnectionOptions.Transport.UNIX)
                    throw new AssertionError("expected UNIX");
                if (!"PONG".equals(conn.ping())) throw new AssertionError("UNIX PING failed");
                conn.set("ci:java:uds", "ok-uds");
                if (!"ok-uds".equals(conn.get("ci:java:uds"))) throw new AssertionError("UNIX GET mismatch");
                if (conn.pingBurst(16) != 16) throw new AssertionError("UNIX pingBurst failed");
                conn.reconnect();
                if (!"ok-uds".equals(conn.get("ci:java:uds"))) throw new AssertionError("UNIX reconnect failed");
            }
        }

        try (var conn = Zettuce.connectUnix(sock)) {
            if (conn.activeTransport() != RdmaConnectionOptions.Transport.UNIX)
                throw new AssertionError("Zettuce.connectUnix expected UNIX");
            if (!"PONG".equals(conn.ping())) throw new AssertionError("Zettuce.connectUnix PING failed");
        }
        System.out.println("JAVA_CI_LIVE_OK");
    }
}
JAVA
javac -cp "$JAR" -d "$TMPDIR_TEST" "$TMPDIR_TEST/CiLiveTest.java"
java --enable-native-access=ALL-UNNAMED -cp "$TMPDIR_TEST:$JAR" CiLiveTest "$PORT" "$SOCK"

echo "=== 3/3 Rust live TCP (RESP2/3 + AUTO) & AF_UNIX ==="
cat > "$TMPDIR_TEST/ci_live_rs.rs" <<'RUST'
use zettuce::{Client, RdmaOptions, Transport};

fn main() {
    let port: u16 = std::env::args().nth(1).expect("port").parse().expect("u16");
    let sock = std::env::args().nth(2).expect("sock");

    for ver in [2, 3] {
        let mut conn = Client::with_options("127.0.0.1", port, RdmaOptions::tcp().resp_version(ver))
            .connect()
            .expect("tcp connect");
        assert_eq!(conn.active_transport(), Transport::Tcp);
        conn.ping().expect("ping");
        let k = format!("ci:rs:r{ver}");
        conn.set(&k, "ok-tcp").expect("set");
        assert_eq!(conn.get(&k).expect("get").as_deref(), Some("ok-tcp"));
        assert_eq!(conn.ping_burst(16).expect("ping_burst"), 16);
        conn.reconnect().expect("reconnect");
        assert_eq!(conn.get(&k).expect("reconnect get").as_deref(), Some("ok-tcp"));
    }

    let mut auto_conn = Client::with_options("127.0.0.1", port, RdmaOptions::auto(port))
        .connect()
        .expect("auto connect");
    assert_eq!(auto_conn.active_transport(), Transport::Tcp);
    auto_conn.ping().expect("auto ping");

    let uri = format!("unix://{sock}");
    for target in [&sock, &uri] {
        let mut conn = Client::unix_with_options(target, RdmaOptions::unix().resp_version(3))
            .connect()
            .expect("unix connect");
        assert_eq!(conn.active_transport(), Transport::Unix);
        conn.ping().expect("unix ping");
        conn.set("ci:rs:uds", "ok-uds").expect("unix set");
        assert_eq!(conn.get("ci:rs:uds").expect("unix get").as_deref(), Some("ok-uds"));
        assert_eq!(conn.ping_burst(16).expect("unix ping_burst"), 16);
        conn.reconnect().expect("unix reconnect");
        assert_eq!(conn.get("ci:rs:uds").expect("unix reconnect get").as_deref(), Some("ok-uds"));
    }
    println!("RUST_CI_LIVE_OK");
}
RUST
rustc --edition=2021 "$TMPDIR_TEST/ci_live_rs.rs" \
    -L "$ROOT/zettuce-rs/target/release/deps" \
    --extern "zettuce=$ROOT/zettuce-rs/target/release/libzettuce.rlib" \
    -o "$TMPDIR_TEST/ci_live_rs"
"$TMPDIR_TEST/ci_live_rs" "$PORT" "$SOCK"

echo "=== ALL LIVE CI SMOKE TESTS PASSED ==="
