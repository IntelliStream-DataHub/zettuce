"""
Asyncio interface to Valkey-over-RDMA leveraging GIL-released CPython native calls.
"""

from __future__ import annotations

import asyncio
import threading
from typing import Any, Callable, Optional

from .client import BytesOrStr, RdmaOptions, ValkeyRdmaClient, ValkeyRdmaConnection, ValkeyRdmaPool


class AsyncValkeyRdmaConnection:
    """
    Asyncio wrapper over a single ValkeyRdmaConnection (serialized via asyncio.Lock).

    Cancellation safety (LC-2): if an awaiting coroutine is cancelled (e.g. via
    `asyncio.wait_for`), the underlying native connection is interrupted so any
    blocking command (such as `BLPOP` or a stalled read) wakes promptly, and
    `self._lock` is held until the worker thread has fully exited the C engine.
    """

    def __init__(self, conn: ValkeyRdmaConnection) -> None:
        self._conn = conn
        self._lock = asyncio.Lock()

    @classmethod
    async def connect(cls, host: str, port: int = 6379, options: Optional[RdmaOptions] = None) -> "AsyncValkeyRdmaConnection":
        conn = await asyncio.to_thread(ValkeyRdmaConnection, host, port, options)
        return cls(conn)

    async def _run(self, fn: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
        await self._lock.acquire()
        try:
            self._conn._clear_interrupt()
            loop = asyncio.get_running_loop()
            worker_done = asyncio.Event()
            state_lock = threading.Lock()
            started = False
            cancelled = False
            result_box: list[Any] = []
            exc_box: list[BaseException] = []

            def _worker() -> None:
                nonlocal started
                with state_lock:
                    if cancelled:
                        loop.call_soon_threadsafe(worker_done.set)
                        return
                    started = True
                try:
                    result_box.append(fn(*args, **kwargs))
                except BaseException as exc:
                    exc_box.append(exc)
                finally:
                    loop.call_soon_threadsafe(worker_done.set)

            loop.run_in_executor(None, _worker)
            try:
                await worker_done.wait()
            except asyncio.CancelledError:
                with state_lock:
                    cancelled = True
                    was_started = started
                if was_started:
                    self._conn.interrupt()
                    # Never release self._lock until the running worker thread has fully exited C.
                    while not worker_done.is_set():
                        try:
                            await worker_done.wait()
                        except asyncio.CancelledError:
                            continue
                raise
            if exc_box:
                raise exc_box[0]
            return result_box[0]
        finally:
            self._lock.release()

    async def ping(self) -> str:
        return await self._run(self._conn.ping)

    async def get(self, key: BytesOrStr) -> Any:
        return await self._run(self._conn.get, key)

    async def set(self, key: BytesOrStr, value: BytesOrStr, **kwargs: Any) -> bool:
        return await self._run(self._conn.set, key, value, **kwargs)

    async def delete(self, *keys: BytesOrStr) -> int:
        return await self._run(self._conn.delete, *keys)

    async def incrby(self, key: BytesOrStr, delta: int) -> int:
        return await self._run(self._conn.incrby, key, delta)

    async def execute(self, *args: Any) -> Any:
        return await self._run(self._conn.execute, *args)

    async def close(self) -> None:
        # Interrupt any in-flight blocking call before waiting for the lock so close() does not hang.
        self._conn.interrupt()
        await self._run(self._conn.close)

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
