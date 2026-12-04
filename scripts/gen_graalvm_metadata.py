#!/usr/bin/env python3
"""
Generate and verify GraalVM Native Image reachability-metadata.json for zettuce-java.

Parses every Panama FFM FunctionDescriptor downcall and upcall in RdmaNative.java
and RdmaEngineNative.java so the committed metadata stays 100% in sync with the
actual FFM signatures and Linker.Option.critical(false) flags.
"""

from __future__ import annotations

import argparse
import json
import pathlib
import re
import sys
from typing import Any

REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent
JAVA_SRC = REPO_ROOT / "zettuce-java/src/main/java/ai/intellistream/zettuce"
META_PATH = (
    REPO_ROOT
    / "zettuce-java/src/main/resources/META-INF/native-image"
    / "ai.intellistream.zettuce/zettuce-java/reachability-metadata.json"
)

LAYOUT_MAP = {
    "ValueLayout.ADDRESS": "void*",
    "ValueLayout.JAVA_INT": "jint",
    "ValueLayout.JAVA_LONG": "jlong",
    "ValueLayout.JAVA_DOUBLE": "jdouble",
    "ValueLayout.JAVA_FLOAT": "jfloat",
    "ValueLayout.JAVA_BYTE": "jbyte",
    "ValueLayout.JAVA_SHORT": "jshort",
    "ValueLayout.JAVA_CHAR": "jchar",
    "ValueLayout.JAVA_BOOLEAN": "jboolean",
}


def strip_comments(src: str) -> str:
    src = re.sub(r"/\*.*?\*/", "", src, flags=re.S)
    src = re.sub(r"//[^\n]*", "", src)
    return src


def extract_balanced_args(src: str, open_paren_idx: int) -> tuple[str, int]:
    depth = 0
    i = open_paren_idx
    while i < len(src):
        ch = src[i]
        if ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
            if depth == 0:
                return src[open_paren_idx + 1 : i], i + 1
        i += 1
    raise ValueError(f"Unbalanced parentheses starting at index {open_paren_idx}")


def split_top_level(args_str: str) -> list[str]:
    parts: list[str] = []
    depth = 0
    start = 0
    for idx, ch in enumerate(args_str):
        if ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
        elif ch == "," and depth == 0:
            parts.append(args_str[start:idx].strip())
            start = idx + 1
    tail = args_str[start:].strip()
    if tail:
        parts.append(tail)
    return parts


def parse_descriptor(expr: str) -> tuple[str, list[str]]:
    m = re.match(r"FunctionDescriptor\s*\.\s*(ofVoid|of)\s*\(", expr)
    if not m:
        raise ValueError(f"Unsupported FunctionDescriptor expression: {expr!r}")
    kind = m.group(1)
    inner, _ = extract_balanced_args(expr, m.end() - 1)
    raw_items = [x.strip() for x in split_top_level(inner) if x.strip()]
    mapped = []
    for item in raw_items:
        if item not in LAYOUT_MAP:
            raise ValueError(f"Unknown ValueLayout token in FunctionDescriptor: {item!r}")
        mapped.append(LAYOUT_MAP[item])
    if kind == "ofVoid":
        return "void", mapped
    if not mapped:
        raise ValueError("FunctionDescriptor.of(...) requires a return layout")
    return mapped[0], mapped[1:]


def extract_downcalls(path: pathlib.Path, helper_name: str) -> set[tuple[str, tuple[str, ...], bool]]:
    src = strip_comments(path.read_text(encoding="utf-8"))
    results: set[tuple[str, tuple[str, ...], bool]] = set()
    pattern = re.compile(rf"\b{helper_name}\s*\(\s*linker\s*,\s*lookup\s*,")
    pos = 0
    while True:
        m = pattern.search(src, pos)
        if not m:
            break
        open_idx = src.index("(", m.start())
        call_args, end_idx = extract_balanced_args(src, open_idx)
        pos = end_idx
        parts = split_top_level(call_args)
        if len(parts) < 4:
            raise ValueError(f"Expected >= 4 arguments in {helper_name}(...) call: {call_args!r}")
        desc_expr = parts[3]
        ret, params = parse_descriptor(desc_expr)
        is_critical = any("critical" in p for p in parts[4:])
        results.add((ret, tuple(params), is_critical))
    return results


def extract_upcalls(path: pathlib.Path) -> set[tuple[str, tuple[str, ...]]]:
    src = strip_comments(path.read_text(encoding="utf-8"))
    results: set[tuple[str, tuple[str, ...]]] = set()
    for m in re.finditer(r"CRED_CB_DESC\s*=\s*(FunctionDescriptor\.(?:ofVoid|of)\s*\()", src):
        open_idx = src.index("(", m.start(1))
        inner, _ = extract_balanced_args(src, open_idx)
        full_expr = src[m.start(1) : open_idx] + "(" + inner + ")"
        ret, params = parse_descriptor(full_expr)
        results.add((ret, tuple(params)))
    return results


def build_metadata() -> dict[str, Any]:
    downcalls = set()
    downcalls |= extract_downcalls(JAVA_SRC / "RdmaNative.java", "downcall")
    downcalls |= extract_downcalls(JAVA_SRC / "RdmaEngineNative.java", "bind")
    upcalls = extract_upcalls(JAVA_SRC / "RdmaEngineNative.java")

    if not downcalls:
        raise RuntimeError("No FFM downcalls found in RdmaNative.java / RdmaEngineNative.java")
    if not upcalls:
        raise RuntimeError("No FFM upcalls found in RdmaEngineNative.java")

    downcall_entries = []
    for ret, params, is_critical in sorted(downcalls, key=lambda x: (x[0], x[1], x[2])):
        entry: dict[str, Any] = {
            "returnType": ret,
            "parameterTypes": list(params),
        }
        if is_critical:
            entry["options"] = {"critical": {"allowHeapAccess": False}}
        downcall_entries.append(entry)

    upcall_entries = [
        {"returnType": ret, "parameterTypes": list(params)}
        for ret, params in sorted(upcalls, key=lambda x: (x[0], x[1]))
    ]

    return {
        "resources": [
            {"glob": "META-INF/native/**"},
        ],
        "reflection": [
            {
                "type": "ai.intellistream.zettuce.RdmaEngineNative",
                "methods": [
                    {
                        "name": "invokeCredentialsProvider",
                        "parameterTypes": [
                            "ai.intellistream.zettuce.CredentialsProvider",
                            "java.lang.foreign.MemorySegment",
                            "java.lang.foreign.MemorySegment",
                            "int",
                            "java.lang.foreign.MemorySegment",
                            "java.lang.foreign.MemorySegment",
                            "int",
                            "java.lang.foreign.MemorySegment",
                        ],
                    }
                ],
            }
        ],
        "foreign": {
            "downcalls": downcall_entries,
            "upcalls": upcall_entries,
        },
    }


def main() -> int:
    ap = argparse.ArgumentParser(description="Generate or validate GraalVM reachability-metadata.json")
    ap.add_argument("--check", action="store_true", help="Verify committed metadata matches current FFM sources")
    args = ap.parse_args()

    expected = json.dumps(build_metadata(), indent=2) + "\n"
    if args.check:
        if not META_PATH.is_file():
            print(f"ERROR: Missing {META_PATH}", file=sys.stderr)
            return 1
        actual = META_PATH.read_text(encoding="utf-8")
        if actual != expected:
            print(
                f"ERROR: {META_PATH} is out of sync with RdmaNative.java / RdmaEngineNative.java.\n"
                f"Run: python3 scripts/gen_graalvm_metadata.py",
                file=sys.stderr,
            )
            return 1
        data = json.loads(actual)
        allowed_top_keys = {"reflection", "jni", "resources", "bundles", "serialization", "foreign"}
        unknown_core = set(data.keys()) - allowed_top_keys
        if unknown_core:
            print(f"ERROR: Unknown top-level keys in {META_PATH}: {sorted(unknown_core)}", file=sys.stderr)
            return 1

        # Validate zettuce-spring metadata schema and cross-check every proxyFor(Iface, new Impl())
        spring_meta = (
            REPO_ROOT
            / "zettuce-spring/src/main/resources/META-INF/native-image"
            / "ai.intellistream.zettuce/zettuce-spring/reachability-metadata.json"
        )
        if not spring_meta.is_file():
            print(f"ERROR: Missing {spring_meta}", file=sys.stderr)
            return 1
        sdata = json.loads(spring_meta.read_text(encoding="utf-8"))
        unknown_spring = set(sdata.keys()) - allowed_top_keys
        if unknown_spring:
            print(f"ERROR: Unknown top-level keys in {spring_meta}: {sorted(unknown_spring)}", file=sys.stderr)
            return 1
        spring_src = (
            REPO_ROOT / "zettuce-spring/src/main/java/ai/intellistream/zettuce/spring/ZettuceRedisConnection.java"
        ).read_text(encoding="utf-8")
        proxy_pairs = re.findall(r"proxyFor\(\s*(\w+)\.class\s*,\s*new\s+(\w+)\s*\(\s*\)\s*\)", spring_src)
        if not proxy_pairs:
            print("ERROR: No proxyFor(...) calls found in ZettuceRedisConnection.java", file=sys.stderr)
            return 1
        refl = sdata.get("reflection", [])
        proxy_ifaces = {
            tuple(e["type"]["proxy"])
            for e in refl
            if isinstance(e.get("type"), dict) and isinstance(e["type"].get("proxy"), list)
        }
        all_pub_types = {
            e["type"] for e in refl if isinstance(e.get("type"), str) and e.get("allPublicMethods") is True
        }
        for iface_simple, impl_simple in proxy_pairs:
            fq_iface = f"org.springframework.data.redis.connection.{iface_simple}"
            fq_impl = f"ai.intellistream.zettuce.spring.ZettuceRedisConnection${impl_simple}"
            if (fq_iface,) not in proxy_ifaces:
                print(f"ERROR: Missing proxy registration in {spring_meta} for {fq_iface}", file=sys.stderr)
                return 1
            if fq_iface not in all_pub_types:
                print(f"ERROR: Missing allPublicMethods reflection in {spring_meta} for {fq_iface}", file=sys.stderr)
                return 1
            if fq_impl not in all_pub_types:
                print(f"ERROR: Missing allPublicMethods reflection in {spring_meta} for {fq_impl}", file=sys.stderr)
                return 1

        # Validate zettuce-micronaut metadata schema
        mn_meta = (
            REPO_ROOT
            / "zettuce-micronaut/src/main/resources/META-INF/native-image"
            / "ai.intellistream.zettuce/zettuce-micronaut/reachability-metadata.json"
        )
        if not mn_meta.is_file():
            print(f"ERROR: Missing {mn_meta}", file=sys.stderr)
            return 1
        mdata = json.loads(mn_meta.read_text(encoding="utf-8"))
        unknown_mn = set(mdata.keys()) - allowed_top_keys
        if unknown_mn:
            print(f"ERROR: Unknown top-level keys in {mn_meta}: {sorted(unknown_mn)}", file=sys.stderr)
            return 1
        has_pk_params = any(
            e.get("type") == "io.micronaut.cache.interceptor.ParametersKey"
            and any(f.get("name") == "params" for f in e.get("fields", []))
            for e in mdata.get("reflection", [])
        )
        if not has_pk_params:
            print(f"ERROR: Missing ParametersKey.params reflection entry in {mn_meta}", file=sys.stderr)
            return 1

        print(
            f"OK: GraalVM reachability-metadata.json verified "
            f"({len(data['foreign']['downcalls'])} unique downcall descriptors, "
            f"{len(data['foreign']['upcalls'])} upcall descriptors, "
            f"{len(proxy_pairs)} Spring proxy interfaces)"
        )
        return 0

    META_PATH.parent.mkdir(parents=True, exist_ok=True)
    META_PATH.write_text(expected, encoding="utf-8")
    data = json.loads(expected)
    print(
        f"Wrote {META_PATH} "
        f"({len(data['foreign']['downcalls'])} unique downcall descriptors, "
        f"{len(data['foreign']['upcalls'])} upcall descriptors)"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
