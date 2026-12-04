#!/usr/bin/env python3
"""
Synchronize or verify vendored zettuce-c C11 sources for release packaging (PK-0 / D5).

`zettuce-c/` is the single source of truth edited in this repository. Because
`cargo package` (zettuce-rs) and `setuptools` sdist/wheel builds (py-zettuce)
cannot include files outside their own package directory, this script copies
`zettuce-c/src/`, `zettuce-c/include/`, and `LICENSE` into:
  - `zettuce-rs/vendor/zettuce-c/`
  - `py-zettuce/vendor/zettuce-c/`

Usage:
  python3 scripts/sync_c_sources.py --sync             # Populate vendored copies
  python3 scripts/sync_c_sources.py --check            # Fail if any present vendored copy drifts
  python3 scripts/sync_c_sources.py --check --require  # Also fail if vendored copies are missing
  python3 scripts/sync_c_sources.py --clean            # Remove generated vendored copies
"""

from __future__ import annotations

import argparse
import hashlib
from pathlib import Path
import shutil
import sys

REPO_ROOT = Path(__file__).resolve().parent.parent
C_ROOT = REPO_ROOT / "zettuce-c"
LICENSE_FILE = REPO_ROOT / "LICENSE"

TARGETS = (
    REPO_ROOT / "zettuce-rs" / "vendor" / "zettuce-c",
    REPO_ROOT / "py-zettuce" / "vendor" / "zettuce-c",
)

SOURCE_FILES = (
    "src/valkey_rdma_ffm.c",
    "src/valkey_rdma_resp.c",
    "src/valkey_rdma_cluster.c",
    "src/valkey_rdma_pubsub.c",
    "src/valkey_rdma_internal.h",
    "include/zettuce.h",
    "include/valkey_rdma_ffm.h",
    "include/valkey_rdma_resp.h",
    "include/valkey_rdma_cluster.h",
    "include/valkey_rdma_pubsub.h",
    "include/rdma_cma_compat.h",
)


def _sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def _expected_manifest() -> dict[str, Path]:
    # Verify SOURCE_FILES stays in sync with the actual .c/.h files in zettuce-c/{src,include}.
    actual_c_files = {
        p.relative_to(C_ROOT).as_posix()
        for sub in ("src", "include")
        for p in (C_ROOT / sub).rglob("*")
        if p.is_file() and p.suffix in (".c", ".h")
    }
    listed_c_files = set(SOURCE_FILES)
    unlisted = sorted(actual_c_files - listed_c_files)
    missing = sorted(listed_c_files - actual_c_files)
    if unlisted or missing:
        parts = []
        if unlisted:
            parts.append(f"unlisted in SOURCE_FILES: {', '.join(unlisted)}")
        if missing:
            parts.append(f"missing from zettuce-c: {', '.join(missing)}")
        raise RuntimeError(
            "scripts/sync_c_sources.py SOURCE_FILES mismatch with zettuce-c/{src,include}: "
            + "; ".join(parts)
        )

    manifest: dict[str, Path] = {}
    for rel in SOURCE_FILES:
        manifest[rel] = C_ROOT / rel
    if not LICENSE_FILE.is_file():
        raise FileNotFoundError(f"Missing canonical LICENSE file: {LICENSE_FILE}")
    manifest["LICENSE"] = LICENSE_FILE
    return manifest


def sync_all() -> int:
    manifest = _expected_manifest()
    for target in TARGETS:
        if target.exists():
            shutil.rmtree(target)
        for rel, src in manifest.items():
            dst = target / rel
            dst.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(src, dst)
        print(f"Synced {len(manifest)} files -> {target.relative_to(REPO_ROOT)}")
    return 0


def clean_all() -> int:
    for target in TARGETS:
        vendor_root = target.parent
        if target.exists():
            shutil.rmtree(target)
            print(f"Removed {target.relative_to(REPO_ROOT)}")
        if vendor_root.exists() and not any(vendor_root.iterdir()):
            vendor_root.rmdir()
    return 0


def check_all(require_present: bool) -> int:
    manifest = _expected_manifest()
    errors: list[str] = []

    for target in TARGETS:
        rel_target = target.relative_to(REPO_ROOT)
        if not target.exists():
            if require_present:
                errors.append(f"{rel_target} is missing (run scripts/sync_c_sources.py --sync)")
            continue

        actual_files = {
            p.relative_to(target).as_posix(): p
            for p in target.rglob("*")
            if p.is_file()
        }
        expected_keys = set(manifest.keys())
        actual_keys = set(actual_files.keys())

        for missing in sorted(expected_keys - actual_keys):
            errors.append(f"{rel_target}/{missing}: missing")
        for extra in sorted(actual_keys - expected_keys):
            errors.append(f"{rel_target}/{extra}: unexpected extra file")
        for rel in sorted(expected_keys & actual_keys):
            if _sha256(manifest[rel]) != _sha256(actual_files[rel]):
                errors.append(f"{rel_target}/{rel}: content differs from canonical zettuce-c/")

    if errors:
        print("C source sync check FAILED:", file=sys.stderr)
        for err in errors:
            print(f"  - {err}", file=sys.stderr)
        return 1

    status = "present and identical" if require_present else "zero drift"
    print(f"OK: zettuce-c vendor sync check passed ({status}, {len(manifest)} canonical files)")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description="Sync or check vendored zettuce-c C sources.")
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--sync", action="store_true", help="Copy canonical C sources into Rust and Python packages.")
    group.add_argument("--check", action="store_true", help="Verify vendored C sources match zettuce-c/.")
    group.add_argument("--clean", action="store_true", help="Remove generated vendor/zettuce-c directories.")
    parser.add_argument(
        "--require",
        action="store_true",
        help="With --check, fail if vendor/zettuce-c directories are absent.",
    )
    args = parser.parse_args()

    if args.sync:
        return sync_all()
    if args.clean:
        return clean_all()
    return check_all(require_present=args.require)


if __name__ == "__main__":
    raise SystemExit(main())
