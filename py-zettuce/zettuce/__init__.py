"""
Valkey-over-RDMA high-performance Python client backed by CPython METH_FASTCALL + statically linked zettuce-c.
"""

from . import _zettuce_ext as _ext
from .client import (
    RETRY_ALWAYS,
    RETRY_NONE,
    RETRY_SAFE_ONLY,
    TRANSPORT_AUTO,
    TRANSPORT_RDMA,
    TRANSPORT_TCP,
    TRANSPORT_UNIX,
    PubSubMessage,
    RdmaOptions,
    ScanResult,
    ValkeyRdmaBatch,
    ValkeyRdmaClient,
    ValkeyRdmaClusterClient,
    ValkeyRdmaConnection,
    ValkeyRdmaPool,
    ValkeyRdmaPubSub,
    ValkeyRdmaSentinel,
    is_available,
    key_slot,
)
from .aio import AsyncValkeyRdmaConnection, AsyncValkeyRdmaPool

__version__ = "0.9.2"

RdmaError = _ext.RdmaError
ValkeyCommandError = _ext.ValkeyCommandError

__all__ = [
    "RdmaError",
    "ValkeyCommandError",
    "RdmaOptions",
    "ScanResult",
    "PubSubMessage",
    "ValkeyRdmaClient",
    "ValkeyRdmaConnection",
    "ValkeyRdmaBatch",
    "ValkeyRdmaPool",
    "ValkeyRdmaClusterClient",
    "ValkeyRdmaPubSub",
    "ValkeyRdmaSentinel",
    "AsyncValkeyRdmaConnection",
    "AsyncValkeyRdmaPool",
    "is_available",
    "key_slot",
]
