from pathlib import Path
import shutil
from setuptools import Extension, find_packages, setup

HERE = Path(__file__).resolve().parent
NATIVE_DIR = (HERE / "../zettuce-c").resolve()
PKG_DIR = HERE / "zettuce"

so_src = NATIVE_DIR / "build" / "libvalkey_rdma_ffm.so"
if so_src.exists():
    shutil.copy2(so_src, PKG_DIR / "libvalkey_rdma_ffm.so")

ext = Extension(
    "zettuce._zettuce_ext",
    sources=["csrc/_zettuce_ext.c"],
    include_dirs=[str(NATIVE_DIR / "include")],
    library_dirs=[str(PKG_DIR)],
    libraries=["valkey_rdma_ffm"],
    extra_compile_args=["-std=c11", "-O3", "-Wall", "-Wextra"],
    extra_link_args=["-Wl,-rpath,$ORIGIN"],
)

setup(
    name="py-zettuce",
    version="0.9.0",
    packages=find_packages(),
    package_data={"zettuce": ["libvalkey_rdma_ffm.so"]},
    ext_modules=[ext],
)
