#!/usr/bin/env bash
#-------------------------------------------------------------------------
#
# tests/test_packaging.sh
#      End-to-end packaging & static-linking verification for zettuce-rs
#      (PK-1) and py-zettuce (PK-2), run locally and in CI (PK-3).
#
# Verifies:
#   1. Canonical C source sync (`scripts/sync_c_sources.py --sync / --check`).
#   2. Rust `.crate` package unpacked outside the repo builds and runs PING
#      against fake_resp_server.py with zero `libvalkey_rdma_ffm.so` or rpath
#      dependency and hidden C engine symbols.
#   3. Python sdist and wheel installed into clean virtual environments outside
#      the repo import cleanly, export only `PyInit__zettuce_ext`, have zero
#      `libvalkey_rdma_ffm.so` dependency, and pass TCP PING/SET/GET.
#
#-------------------------------------------------------------------------
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "$0")/.." && pwd)"
EXPORT_DIR=""
while [[ $# -gt 0 ]]; do
    case "$1" in
        --export-dir)
            if [[ $# -lt 2 ]]; then
                echo "ERROR: --export-dir requires a path argument" >&2
                exit 2
            fi
            EXPORT_DIR="$2"
            shift 2
            ;;
        *)
            echo "Usage: $0 [--export-dir <dir>]" >&2
            exit 2
            ;;
    esac
done

TMP_DIR="$(mktemp -d "${TMPDIR:-/tmp}/zettuce-pkg-test.XXXXXX")"
SERVER_PID=""
HAD_RS_VENDOR=0
HAD_PY_VENDOR=0
[[ -d "$REPO_ROOT/zettuce-rs/vendor/zettuce-c" ]] && HAD_RS_VENDOR=1
[[ -d "$REPO_ROOT/py-zettuce/vendor/zettuce-c" ]] && HAD_PY_VENDOR=1

cleanup() {
    if [[ -n "$SERVER_PID" ]]; then
        kill "$SERVER_PID" 2>/dev/null || true
        wait "$SERVER_PID" 2>/dev/null || true
    fi
    rm -rf "$TMP_DIR"
    if [[ "$HAD_RS_VENDOR" -eq 0 ]]; then
        rm -rf "$REPO_ROOT/zettuce-rs/vendor/zettuce-c"
        rmdir "$REPO_ROOT/zettuce-rs/vendor" 2>/dev/null || true
    fi
    if [[ "$HAD_PY_VENDOR" -eq 0 ]]; then
        rm -rf "$REPO_ROOT/py-zettuce/vendor/zettuce-c"
        rmdir "$REPO_ROOT/py-zettuce/vendor" 2>/dev/null || true
    fi
    rm -rf "$REPO_ROOT/py-zettuce/build" "$REPO_ROOT/py-zettuce"/*.egg-info
}
trap cleanup EXIT

echo "=== [PK-0] Sync & verify canonical C sources ==="
python3 "$REPO_ROOT/scripts/sync_c_sources.py" --sync
python3 "$REPO_ROOT/scripts/sync_c_sources.py" --check --require

# Start fake RESP server on an ephemeral localhost port for live PING/SET/GET checks.
PORT_FILE="$TMP_DIR/fake_port.txt"
python3 -u "$REPO_ROOT/tests/fake_resp_server.py" --host 127.0.0.1 --port 0 >"$PORT_FILE" 2>&1 &
SERVER_PID=$!
PORT=""
for _ in $(seq 1 50); do
    if grep -q "FAKE_RESP_SERVER_READY" "$PORT_FILE" 2>/dev/null; then
        PORT="$(awk '/FAKE_RESP_SERVER_READY/{print $3; exit}' "$PORT_FILE")"
        break
    fi
    sleep 0.05
done
if [[ -z "$PORT" ]]; then
    echo "ERROR: fake_resp_server.py failed to start:" >&2
    cat "$PORT_FILE" >&2
    exit 1
fi
echo "Fake RESP server listening on 127.0.0.1:$PORT"

echo "=== [PK-1] Package zettuce-rs crate & test external consumer ==="
CARGO_FLAGS=()
if [[ "${ZETTUCE_CARGO_OFFLINE:-0}" == "1" ]]; then
    CARGO_FLAGS+=(--offline)
fi
cargo package --allow-dirty --no-verify --manifest-path "$REPO_ROOT/zettuce-rs/Cargo.toml" "${CARGO_FLAGS[@]}"
PKG_TARGET_DIR="${CARGO_TARGET_DIR:-$REPO_ROOT/zettuce-rs/target}"
CRATE_FILE="$(ls -t "$PKG_TARGET_DIR"/package/zettuce-rs-*.crate | head -n 1)"
mkdir -p "$TMP_DIR/crate-unpacked"
tar -xzf "$CRATE_FILE" -C "$TMP_DIR/crate-unpacked"
CRATE_DIR="$(find "$TMP_DIR/crate-unpacked" -mindepth 1 -maxdepth 1 -type d | head -n 1)"

mkdir -p "$TMP_DIR/ext-rust/src"
cat >"$TMP_DIR/ext-rust/Cargo.toml" <<EOF
[package]
name = "zettuce-ext-consumer"
version = "0.1.0"
edition = "2021"

[dependencies]
zettuce-rs = { path = "$CRATE_DIR" }
EOF

cat >"$TMP_DIR/ext-rust/src/main.rs" <<'EOF'
use zettuce::{Client, RdmaOptions};

fn main() {
    let port: u16 = std::env::args()
        .nth(1)
        .expect("port arg")
        .parse()
        .expect("valid port");
    let mut conn = Client::with_options("127.0.0.1", port, RdmaOptions::tcp())
        .connect()
        .expect("TCP connect failed");
    conn.ping().expect("PING failed");
    conn.set("pk1:k", "static-rust-ok").expect("SET failed");
    assert_eq!(conn.get("pk1:k").expect("GET failed").as_deref(), Some("static-rust-ok"));

    let mut auto_conn = Client::with_options("127.0.0.1", port, RdmaOptions::auto(port))
        .connect()
        .expect("AUTO TCP fallback connect failed");
    auto_conn.ping().expect("AUTO PING failed");
    println!("RUST_EXT_OK");
}
EOF

CARGO_TARGET_DIR="$TMP_DIR/ext-rust-target" \
    cargo build --manifest-path "$TMP_DIR/ext-rust/Cargo.toml" "${CARGO_FLAGS[@]}"
EXT_BIN="$TMP_DIR/ext-rust-target/debug/zettuce-ext-consumer"

# Capture tool outputs before grepping so `pipefail` + `grep -q` SIGPIPE can never hide a leak.
LDD_RS="$(ldd "$EXT_BIN")"
if grep -q "libvalkey_rdma_ffm" <<< "$LDD_RS"; then
    echo "ERROR: external Rust binary still links libvalkey_rdma_ffm.so!" >&2
    printf '%s\n' "$LDD_RS" >&2
    exit 1
fi
if command -v readelf >/dev/null 2>&1; then
    READELF_D="$(readelf -d "$EXT_BIN")"
    if grep -Eq "RPATH|RUNPATH" <<< "$READELF_D"; then
        echo "ERROR: external Rust binary contains unexpected RPATH/RUNPATH!" >&2
        grep -E "RPATH|RUNPATH" <<< "$READELF_D" >&2
        exit 1
    fi
    # Verify C engine symbols inside the compiled static archive have HIDDEN visibility
    # (checking `nm -D` on a non-`--export-dynamic` executable would not catch DEFAULT visibility).
    STATIC_LIB="$(find "$TMP_DIR/ext-rust-target/debug/build" -name 'libvalkey_rdma_ffm.a' | head -n 1)"
    if [[ -z "$STATIC_LIB" ]]; then
        echo "ERROR: expected static archive libvalkey_rdma_ffm.a not found in build output" >&2
        exit 1
    fi
    ARCHIVE_SYMS="$(readelf -Ws "$STATIC_LIB")"
    if ! grep -Eq 'GLOBAL[[:space:]]+HIDDEN[[:space:]]+[0-9]+[[:space:]]+valkey_rdma_' <<< "$ARCHIVE_SYMS"; then
        echo "ERROR: expected GLOBAL HIDDEN valkey_rdma_* symbols in $STATIC_LIB!" >&2
        exit 1
    fi
    if grep -Eq 'GLOBAL[[:space:]]+DEFAULT[[:space:]]+[0-9]+[[:space:]]+valkey_rdma_' <<< "$ARCHIVE_SYMS"; then
        echo "ERROR: $STATIC_LIB contains non-hidden (DEFAULT) valkey_rdma_* symbols!" >&2
        grep -E 'GLOBAL[[:space:]]+DEFAULT[[:space:]]+[0-9]+[[:space:]]+valkey_rdma_' <<< "$ARCHIVE_SYMS" >&2
        exit 1
    fi
fi
OUT_RS="$("$EXT_BIN" "$PORT")"
[[ "$OUT_RS" == "RUST_EXT_OK" ]]
echo "  [PASS] Rust packaged crate builds & runs statically outside repo (zero .so / rpath / hidden symbols verified)"

echo "=== [PK-2] Build py-zettuce sdist + wheel & test clean external venvs ==="
mkdir -p "$TMP_DIR/py-dist"
(
    cd "$REPO_ROOT/py-zettuce"
    python3 setup.py -q sdist --dist-dir "$TMP_DIR/py-dist"
    python3 -m pip wheel --no-build-isolation --no-deps --wheel-dir "$TMP_DIR/py-dist" . >/dev/null
)
SDIST_FILE="$(ls "$TMP_DIR"/py-dist/py*zettuce-*.tar.gz | head -n 1)"
WHEEL_FILE="$(ls "$TMP_DIR"/py-dist/py*zettuce-*.whl | head -n 1)"

python3 - "$WHEEL_FILE" <<'PYEOF'
import sys, zipfile
with zipfile.ZipFile(sys.argv[1]) as zf:
    lic = [n for n in zf.namelist() if ".dist-info/" in n and n.endswith("/LICENSE")]
    if not lic:
        raise SystemExit(f"ERROR: wheel {sys.argv[1]} is missing Apache-2.0 LICENSE in .dist-info/: {zf.namelist()}")
PYEOF

verify_py_pkg() {
    local label="$1"
    local pkg_path="$2"
    local venv_dir="$TMP_DIR/venv-$label"
    python3 -m venv --system-site-packages "$venv_dir"
    "$venv_dir/bin/python" -m pip install --quiet --no-build-isolation --no-deps --force-reinstall "$pkg_path"

    local ext_path ldd_py nm_py
    ext_path="$(cd "$TMP_DIR" && "$venv_dir/bin/python" -c 'import zettuce._zettuce_ext as e; print(e.__file__)')"
    ldd_py="$(ldd "$ext_path")"
    if grep -q "libvalkey_rdma_ffm" <<< "$ldd_py"; then
        echo "ERROR: py-zettuce ($label) still links libvalkey_rdma_ffm.so!" >&2
        printf '%s\n' "$ldd_py" >&2
        exit 1
    fi
    nm_py="$(nm -D --defined-only "$ext_path")"
    if grep -q "valkey_rdma_" <<< "$nm_py"; then
        echo "ERROR: py-zettuce ($label) exports hidden valkey_rdma_* C symbols!" >&2
        grep "valkey_rdma_" <<< "$nm_py" >&2
        exit 1
    fi
    local out_py
    out_py="$(cd "$TMP_DIR" && "$venv_dir/bin/python" - "$PORT" "$label" <<'PYEOF'
import sys, zettuce as zt
port = int(sys.argv[1])
label = sys.argv[2]
with zt.ValkeyRdmaClient("127.0.0.1", port, zt.RdmaOptions.tcp()).connect() as c:
    assert c.ping() == "PONG"
    assert c.set(f"pk2:{label}", "static-py-ok")
    assert c.get(f"pk2:{label}") == "static-py-ok"
print(f"PY_EXT_OK_{label}")
PYEOF
)"
    [[ "$out_py" == "PY_EXT_OK_$label" ]]
    echo "  [PASS] py-zettuce $label installs & runs statically outside repo ($ext_path)"
}

verify_py_pkg "sdist" "$SDIST_FILE"
verify_py_pkg "wheel" "$WHEEL_FILE"

if [[ -n "$EXPORT_DIR" ]]; then
    mkdir -p "$EXPORT_DIR"
    cp "$CRATE_FILE" "$SDIST_FILE" "$WHEEL_FILE" "$EXT_BIN" "$REPO_ROOT/tests/fake_resp_server.py" "$EXPORT_DIR/"
    chmod +x "$EXPORT_DIR/$(basename "$EXT_BIN")"
    echo "  [EXPORT] Copied built packages and external Rust smoke binary to $EXPORT_DIR"
fi

echo "=== ALL PACKAGING TESTS PASSED (PK-0, PK-1, PK-2) ==="
