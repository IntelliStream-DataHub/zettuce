#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
REQUIRE_NATIVE_IMAGE=0
if [[ "${1:-}" == "--require-native-image" ]]; then
    REQUIRE_NATIVE_IMAGE=1
fi

echo "=== [GRAAL-1] Verify reachability-metadata.json matches FFM descriptors ==="
python3 "$ROOT_DIR/scripts/gen_graalvm_metadata.py" --check

JAR="$(ls -t "$ROOT_DIR"/zettuce-java/target/zettuce-java-*.jar 2>/dev/null | grep -vE -- '-(sources|javadoc)\.jar$' | head -n 1 || true)"
if [[ -z "${JAR:-}" || ! -f "$JAR" ]]; then
    echo "Building zettuce-java jar..."
    make -C "$ROOT_DIR" java
    JAR="$(ls -t "$ROOT_DIR"/zettuce-java/target/zettuce-java-*.jar 2>/dev/null | grep -vE -- '-(sources|javadoc)\.jar$' | head -n 1 || true)"
fi
test -n "$JAR" && test -f "$JAR"

echo "=== [GRAAL-2] Verify native-image metadata is bundled inside JAR ==="
jar tf "$JAR" | grep -q "META-INF/native-image/ai.intellistream.zettuce/zettuce-java/reachability-metadata.json"
jar tf "$JAR" | grep -q "META-INF/native-image/ai.intellistream.zettuce/zettuce-java/native-image.properties"
echo "  [PASS] JAR contains reachability-metadata.json and native-image.properties"

TMP_DIR="$(mktemp -d /tmp/zettuce-graal-XXXXXX)"
cleanup() {
    if [[ -n "${SRV_PID:-}" ]]; then
        kill "$SRV_PID" 2>/dev/null || true
        wait "$SRV_PID" 2>/dev/null || true
    fi
    if [[ -n "${TLS_PID:-}" ]]; then
        kill "$TLS_PID" 2>/dev/null || true
        wait "$TLS_PID" 2>/dev/null || true
    fi
    rm -rf "$TMP_DIR"
}
trap cleanup EXIT

# Generate temporary test certs & start TCP + TLS fake servers
python3 - "$ROOT_DIR/tests" "$TMP_DIR" <<'PY'
import sys
sys.path.insert(0, sys.argv[1])
import gen_test_certs
gen_test_certs.generate_certs(sys.argv[2])
PY

python3 -u "$ROOT_DIR/tests/fake_resp_server.py" --host 127.0.0.1 --port 0 >"$TMP_DIR/tcp.log" 2>&1 &
SRV_PID=$!
python3 -u "$ROOT_DIR/tests/fake_resp_server.py" --host 127.0.0.1 --port 0 \
    --tls-cert "$TMP_DIR/server.crt" --tls-key "$TMP_DIR/server.key" >"$TMP_DIR/tls.log" 2>&1 &
TLS_PID=$!

TCP_PORT=""
TLS_PORT=""
for _ in $(seq 1 60); do
    if [[ -z "$TCP_PORT" ]] && grep -q "FAKE_RESP_SERVER_READY" "$TMP_DIR/tcp.log" 2>/dev/null; then
        TCP_PORT="$(awk '/FAKE_RESP_SERVER_READY/{print $3; exit}' "$TMP_DIR/tcp.log")"
    fi
    if [[ -z "$TLS_PORT" ]] && grep -q "FAKE_RESP_SERVER_READY" "$TMP_DIR/tls.log" 2>/dev/null; then
        TLS_PORT="$(awk '/FAKE_RESP_SERVER_READY/{print $3; exit}' "$TMP_DIR/tls.log")"
    fi
    if [[ -n "$TCP_PORT" && -n "$TLS_PORT" ]]; then
        break
    fi
    sleep 0.05
done
if [[ -z "$TCP_PORT" ]]; then
    echo "ERROR: TCP fake_resp_server.py failed to start:" >&2
    cat "$TMP_DIR/tcp.log" >&2 || true
    exit 1
fi
if [[ -z "$TLS_PORT" ]]; then
    echo "ERROR: TLS fake_resp_server.py failed to start:" >&2
    cat "$TMP_DIR/tls.log" >&2 || true
    exit 1
fi

javac --release 22 -cp "$JAR" -d "$TMP_DIR" "$ROOT_DIR/tests/graalvm/GraalSmokeApp.java"

echo "=== [GRAAL-3] Verify smoke app on standard JVM (native FFM + pure-Java fallback) ==="
java --enable-native-access=ALL-UNNAMED -cp "$JAR:$TMP_DIR" GraalSmokeApp "$TCP_PORT" "$TLS_PORT" "$TMP_DIR/ca.crt"
java --enable-native-access=ALL-UNNAMED -Dzettuce.force.java.fallback=true -cp "$JAR:$TMP_DIR" GraalSmokeApp "$TCP_PORT" "$TLS_PORT" "$TMP_DIR/ca.crt"

if ! command -v native-image >/dev/null 2>&1; then
    if [[ "$REQUIRE_NATIVE_IMAGE" -eq 1 ]]; then
        echo "ERROR: native-image binary not found (--require-native-image was set)" >&2
        exit 1
    fi
    echo "  [SKIP] native-image not installed on this host; metadata & JVM smoke checks passed"
    exit 0
fi

echo "=== [GRAAL-4] Build GraalVM Native Image executable (consuming bundled native-image.properties) ==="
native-image \
    --no-fallback \
    --enable-native-access=ALL-UNNAMED \
    --enable-url-protocols=https \
    -cp "$JAR:$TMP_DIR" \
    GraalSmokeApp \
    "$TMP_DIR/graal-smoke"

echo "=== [GRAAL-5] Run compiled native binary (FFM native mode + pure-Java fallback mode) ==="
"$TMP_DIR/graal-smoke" "$TCP_PORT" "$TLS_PORT" "$TMP_DIR/ca.crt"
"$TMP_DIR/graal-smoke" -Dzettuce.force.java.fallback=true "$TCP_PORT" "$TLS_PORT" "$TMP_DIR/ca.crt"
echo "=== GRAALVM NATIVE IMAGE VERIFICATION PASSED ==="
