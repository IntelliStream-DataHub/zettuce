"""
Valkey-over-RDMA high-performance Python client backed by CPython METH_FASTCALL + statically linked zettuce-c.
"""

from . import _zettuce_ext as _ext
from .client import (
    RETRY_ALWAYS,
    RETRY_NONE,
    RETRY_SAFE_ONLY,
    TLS_VERIFY_CA,
    TLS_VERIFY_FULL,
    TLS_VERIFY_NONE,
    TLS_VERSION_1_2,
    TLS_VERSION_1_3,
    TLS_VERSION_DEFAULT,
    TRANSPORT_AUTO,
    TRANSPORT_RDMA,
    TRANSPORT_TCP,
    TRANSPORT_UNIX,
    Credentials,
    PubSubMessage,
    RdmaOptions,
    ScanResult,
    TlsOptions,
    ValkeyRdmaBatch,
    ValkeyRdmaClient,
    ValkeyRdmaClusterClient,
    ValkeyRdmaConnection,
    ValkeyRdmaPool,
    ValkeyRdmaPubSub,
    ValkeyRdmaSentinel,
    is_available,
    is_tls_available,
    key_slot,
)
from .aio import AsyncValkeyRdmaConnection, AsyncValkeyRdmaPool

__version__ = "0.9.3"

RdmaError = _ext.RdmaError
ValkeyCommandError = _ext.ValkeyCommandError

__all__ = [
    "RdmaError",
    "ValkeyCommandError",
    "Credentials",
    "TlsOptions",
    "TLS_VERIFY_FULL",
    "TLS_VERIFY_CA",
    "TLS_VERIFY_NONE",
    "TLS_VERSION_DEFAULT",
    "TLS_VERSION_1_2",
    "TLS_VERSION_1_3",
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
    "is_tls_available",
    "key_slot",
]
