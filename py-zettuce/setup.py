"""Build configuration for py-zettuce with statically compiled zettuce-c (PK-2 / D5)."""

from pathlib import Path
from setuptools import Extension, find_packages, setup

HERE = Path(__file__).resolve().parent

ENGINE_SRCS = [
    "src/valkey_rdma_ffm.c",
    "src/valkey_rdma_resp.c",
    "src/valkey_rdma_cluster.c",
    "src/valkey_rdma_pubsub.c",
]

ENGINE_HDRS = [
    "src/valkey_rdma_internal.h",
    "include/zettuce.h",
    "include/valkey_rdma_ffm.h",
    "include/valkey_rdma_resp.h",
    "include/valkey_rdma_cluster.h",
    "include/valkey_rdma_pubsub.h",
    "include/rdma_cma_compat.h",
]


def _locate_c_root() -> Path:
    # Prefer vendored sources inside this package directory when present (required for sdist/PEP 517
    # builds because setuptools rejects `..` paths in Extension.sources during sdist creation).
    # If both vendor/zettuce-c and ../zettuce-c exist, verify they are byte-identical so a stale
    # manual sync can never silently shadow edited C sources in ../zettuce-c.
    vendored = HERE / "vendor" / "zettuce-c"
    sibling = HERE.parent / "zettuce-c"
    has_vendored = (vendored / "src" / "valkey_rdma_ffm.c").is_file()
    has_sibling = (sibling / "src" / "valkey_rdma_ffm.c").is_file()
    if has_vendored and has_sibling:
        for rel in (*ENGINE_SRCS, *ENGINE_HDRS):
            v_file = vendored / rel
            s_file = sibling / rel
            if not v_file.is_file() or not s_file.is_file() or v_file.read_bytes() != s_file.read_bytes():
                raise RuntimeError(
                    f"py-zettuce/vendor/zettuce-c/{rel} differs from ../zettuce-c/{rel}. "
                    "Run `python3 scripts/sync_c_sources.py --sync` or `--clean` before building."
                )
        return vendored
    if has_vendored:
        return vendored
    if has_sibling:
        return sibling
    raise RuntimeError(
        "zettuce-c C sources not found in vendor/zettuce-c or ../zettuce-c. "
        "Run `python3 scripts/sync_c_sources.py --sync` before building a source distribution."
    )


c_root = _locate_c_root()
rel_root = c_root.relative_to(HERE) if c_root.is_relative_to(HERE) else Path("..") / "zettuce-c"

sources = ["csrc/_zettuce_ext.c"] + [str(rel_root / rel) for rel in ENGINE_SRCS]
depends = [str(rel_root / rel) for rel in ENGINE_HDRS]

ext = Extension(
    "zettuce._zettuce_ext",
    sources=sources,
    depends=depends,
    include_dirs=[str(rel_root / "include"), str(rel_root / "src")],
    libraries=["dl", "pthread"],
    extra_compile_args=[
        "-std=c11",
        "-O3",
        "-Wall",
        "-Wextra",
        "-fPIC",
        "-fvisibility=hidden",
    ],
)

license_files = ["vendor/zettuce-c/LICENSE"] if (HERE / "vendor" / "zettuce-c" / "LICENSE").is_file() else []

setup(
    name="py-zettuce",
    version="0.9.3",
    packages=find_packages(),
    ext_modules=[ext],
    license_files=license_files,
)
