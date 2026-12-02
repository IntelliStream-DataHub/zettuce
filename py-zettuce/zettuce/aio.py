"""
Asyncio interface to Valkey-over-RDMA leveraging GIL-released CPython native calls.
"""

from __future__ import annotations

import asyncio
from typing import Any, Optional

from .client import BytesOrStr, RdmaOptions, ValkeyRdmaClient, ValkeyRdmaConnection, ValkeyRdmaPool


class AsyncValkeyRdmaConnection:
    """Asyncio wrapper over a single ValkeyRdmaConnection (serialized via asyncio.Lock)."""

    def __init__(self, conn: ValkeyRdmaConnection) -> None:
        self._conn = conn
        self._lock = asyncio.Lock()

    @classmethod
    async def connect(cls, host: str, port: int = 6379, options: Optional[RdmaOptions] = None) -> "AsyncValkeyRdmaConnection":
        conn = await asyncio.to_thread(ValkeyRdmaConnection, host, port, options)
        return cls(conn)

    async def ping(self) -> str:
        async with self._lock:
            return await asyncio.to_thread(self._conn.ping)

    async def get(self, key: BytesOrStr) -> Any:
        async with self._lock:
            return await asyncio.to_thread(self._conn.get, key)

    async def set(self, key: BytesOrStr, value: BytesOrStr, **kwargs: Any) -> bool:
        async with self._lock:
            return await asyncio.to_thread(lambda: self._conn.set(key, value, **kwargs))

    async def delete(self, *keys: BytesOrStr) -> int:
        async with self._lock:
            return await asyncio.to_thread(self._conn.delete, *keys)

    async def incrby(self, key: BytesOrStr, delta: int) -> int:
        async with self._lock:
            return await asyncio.to_thread(self._conn.incrby, key, delta)

    async def execute(self, *args: Any) -> Any:
        async with self._lock:
            return await asyncio.to_thread(self._conn.execute, *args)

    async def close(self) -> None:
        async with self._lock:
            await asyncio.to_thread(self._conn.close)

    async def __aenter__(self) -> "AsyncValkeyRdmaConnection":
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        await self.close()


class AsyncValkeyRdmaPool:
    """Concurrent asyncio pool executing GIL-released RDMA commands across pooled connections."""

    def __init__(self, host: str, port: int = 6379, max_size: int = 8, options: Optional[RdmaOptions] = None) -> None:
        self._pool = ValkeyRdmaClient(host, port, options).create_pool(max_size=max_size)

    async def ping(self) -> str:
        return await asyncio.to_thread(self._pool.execute, lambda c: c.ping())

    async def get(self, key: BytesOrStr) -> Any:
        return await asyncio.to_thread(self._pool.execute, lambda c: c.get(key))

    async def set(self, key: BytesOrStr, value: BytesOrStr, **kwargs: Any) -> bool:
        return await asyncio.to_thread(self._pool.execute, lambda c: c.set(key, value, **kwargs))

    async def execute(self, *args: Any) -> Any:
        return await asyncio.to_thread(self._pool.execute, lambda c: c.execute(*args))

    async def close(self) -> None:
        await asyncio.to_thread(self._pool.close)

    async def __aenter__(self) -> "AsyncValkeyRdmaPool":
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        await self.close()
