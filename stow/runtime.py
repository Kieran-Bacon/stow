"""Async runtime for stow.

stow's storage SDKs (boto3, paramiko, the kubernetes client, ...) are all blocking. stow runs their calls on a bounded
thread pool and uses asyncio purely for orchestration: scheduling, back-pressure, cancellation, error propagation and
ordering (e.g. "delete the source only once every upload has finished").

There is a single process-wide `Runtime` (see `get_runtime`) which owns:

* the thread pool used for blocking I/O (`Runtime.to_thread`),
* a background event loop thread, used by `Runtime.run` and `Runtime.iterate` so the synchronous API can drive the
  async implementation - even when the calling thread already has a running loop (e.g. Jupyter).

The synchronous API may be called from inside an I/O thread (for example a backend localising a remote artefact during
an upload). That thread is blocked while it waits, so the nested operation is given a thread pool of its own; sharing
the main pool could deadlock once every thread was waiting on work that needed a thread.
"""

from __future__ import annotations

import asyncio
import concurrent.futures
import contextlib
import contextvars
import functools
import itertools
import logging
import os
import threading
from collections.abc import (
    AsyncIterator,
    Awaitable,
    Callable,
    Coroutine,
    Iterable,
    Iterator,
)
from typing import Any, Self

log = logging.getLogger(__name__)

DEFAULT_MAX_CONCURRENCY = min(32, (os.cpu_count() or 1) + 4)

# The in-flight task limit for the current operation (see `concurrency_limit`)
_max_concurrency: contextvars.ContextVar[int | None] = contextvars.ContextVar(
    "stow_max_concurrency", default=None
)
# True while running on an I/O pool thread
_in_worker: contextvars.ContextVar[bool] = contextvars.ContextVar(
    "stow_in_worker", default=False
)
# The pool `to_thread` should use instead of the shared one (set for operations started from an I/O thread)
_executor_override: contextvars.ContextVar[concurrent.futures.Executor | None] = (
    contextvars.ContextVar("stow_executor_override", default=None)
)


def _worker_call[T](fn: Callable[..., T], args, kwargs) -> T:
    _in_worker.set(True)
    return fn(*args, **kwargs)


class Runtime:
    """Process-wide owner of stow's I/O thread pool and background event loop.

    Args:
        max_concurrency: The number of threads available for blocking storage calls, and the default limit on the
            number of in-flight tasks per transfer.
    """

    def __init__(self, max_concurrency: int = DEFAULT_MAX_CONCURRENCY):
        if max_concurrency < 1:
            raise ValueError(f"max_concurrency must be >= 1, got {max_concurrency}")

        self._max_concurrency = max_concurrency
        self._lock = threading.Lock()
        self._executor: concurrent.futures.ThreadPoolExecutor | None = None
        self._loop: asyncio.AbstractEventLoop | None = None
        self._thread: threading.Thread | None = None

    def __repr__(self):
        return f"<stow.Runtime max_concurrency={self._max_concurrency}>"

    @property
    def max_concurrency(self) -> int:
        return self._max_concurrency

    def configure(self, *, max_concurrency: int):
        """Change the size of the I/O thread pool.

        Work already submitted finishes on the old pool; new work goes to a pool of the new size.
        """
        if max_concurrency < 1:
            raise ValueError(f"max_concurrency must be >= 1, got {max_concurrency}")

        with self._lock:
            self._max_concurrency = max_concurrency
            old, self._executor = self._executor, None

        if old is not None:
            old.shutdown(wait=False)

    # ------------------------------------------------------------------------------------------------- thread offload

    def _submit[T](
        self, fn: Callable[..., T], args, kwargs
    ) -> concurrent.futures.Future[T]:
        call = functools.partial(
            contextvars.copy_context().run, _worker_call, fn, args, kwargs
        )

        override = _executor_override.get()
        if override is not None:
            return override.submit(call)

        with self._lock:
            if self._executor is None:
                self._executor = concurrent.futures.ThreadPoolExecutor(
                    max_workers=self._max_concurrency, thread_name_prefix="stow-io"
                )
            return self._executor.submit(call)

    async def to_thread[**P, T](
        self, fn: Callable[P, T], /, *args: P.args, **kwargs: P.kwargs
    ) -> T:
        """Run a blocking callable on the I/O pool and await its result. Safe to call from any event loop."""
        return await asyncio.wrap_future(self._submit(fn, args, kwargs))

    # ------------------------------------------------------------------------------------------- background event loop

    def _ensure_loop(self) -> asyncio.AbstractEventLoop:
        with self._lock:
            if (
                self._loop is None
                or self._loop.is_closed()
                or self._thread is None
                or not self._thread.is_alive()
            ):
                loop = asyncio.new_event_loop()
                ready = threading.Event()

                def _main():
                    asyncio.set_event_loop(loop)
                    loop.call_soon(ready.set)
                    loop.run_forever()

                thread = threading.Thread(
                    target=_main, name="stow-event-loop", daemon=True
                )
                thread.start()
                ready.wait()
                self._loop, self._thread = loop, thread

            return self._loop

    def _check_not_loop_thread(self):
        if self._thread is not None and threading.current_thread() is self._thread:
            raise RuntimeError(
                "stow's synchronous API cannot be called from inside a stow async operation - await the async "
                "equivalent (aget/aput/acp/amv/arm/aiterls/async_sync) instead"
            )

    def _nested_executor(self) -> concurrent.futures.ThreadPoolExecutor | None:
        """A private pool for an operation started from an I/O thread, else None to use the shared pool"""
        if not _in_worker.get():
            return None
        return concurrent.futures.ThreadPoolExecutor(
            max_workers=self._max_concurrency, thread_name_prefix="stow-io-nested"
        )

    def _call[T](self, coro: Coroutine[Any, Any, T]) -> T:
        future = asyncio.run_coroutine_threadsafe(coro, self._ensure_loop())
        try:
            return future.result()
        except BaseException:
            future.cancel()
            raise

    def run[T](self, coro: Coroutine[Any, Any, T]) -> T:
        """Run a coroutine on stow's background loop and block until it completes.

        Works whether or not the calling thread already has a running event loop. It must not be called from the
        background loop itself (for instance from a callback invoked during an async transfer); use the async API
        there instead.
        """
        try:
            self._check_not_loop_thread()
        except RuntimeError:
            coro.close()
            raise

        executor = self._nested_executor()

        async def bound() -> T:
            if executor is not None:
                _executor_override.set(executor)
            return await coro

        try:
            return self._call(bound())
        finally:
            if executor is not None:
                executor.shutdown(wait=False)

    def iterate[T](
        self, iterator: AsyncIterator[T], chunk_size: int = 256
    ) -> Iterator[T]:
        """Consume an async iterator from synchronous code, driving it on stow's background loop.

        Items are fetched `chunk_size` at a time per round trip to the loop. Closing the returned generator early
        closes the async iterator (and so cancels any work it has outstanding).
        """
        self._check_not_loop_thread()
        executor = self._nested_executor()

        async def step() -> tuple[list[T], bool]:
            if executor is not None:
                _executor_override.set(executor)
            items: list[T] = []
            try:
                while len(items) < chunk_size:
                    items.append(await anext(iterator))
            except StopAsyncIteration:
                return items, True
            return items, False

        async def close():
            aclose = getattr(iterator, "aclose", None)
            if aclose is not None:
                try:
                    await aclose()
                except RuntimeError:
                    # The iterator is still running (the consumer was interrupted mid-step)
                    log.debug(
                        "Async iterator could not be closed cleanly", exc_info=True
                    )

        try:
            finished = False
            while not finished:
                items, finished = self._call(step())
                yield from items

        finally:
            try:
                self._call(close())
            finally:
                if executor is not None:
                    executor.shutdown(wait=False)

    def close(self):
        """Stop the background loop and shut down the thread pool. The runtime restarts lazily if used again."""
        with self._lock:
            loop, thread, executor = self._loop, self._thread, self._executor
            self._loop = self._thread = self._executor = None

        if loop is not None and not loop.is_closed():
            loop.call_soon_threadsafe(loop.stop)
            if thread is not None:
                thread.join()
            loop.close()

        if executor is not None:
            executor.shutdown(wait=True)


_RUNTIME = Runtime()


def get_runtime() -> Runtime:
    """Return the process-wide stow runtime."""
    return _RUNTIME


# ------------------------------------------------------------------------------------------------ per-operation limits


def current_max_concurrency() -> int:
    """The in-flight task limit for the current operation (set by `concurrency_limit`, else the runtime default)."""
    return _max_concurrency.get() or get_runtime().max_concurrency


@contextlib.contextmanager
def concurrency_limit(max_concurrency: int | None) -> Iterator[None]:
    """Set the in-flight task limit for every `TaskPool` created within this context. `None` leaves it unchanged."""
    if max_concurrency is None:
        yield
        return

    if max_concurrency < 1:
        raise ValueError(f"max_concurrency must be >= 1, got {max_concurrency}")

    token = _max_concurrency.set(max_concurrency)
    try:
        yield
    finally:
        _max_concurrency.reset(token)


def _leaves(group: BaseExceptionGroup) -> list[BaseException]:
    leaves = []
    for exc in group.exceptions:
        if isinstance(exc, BaseExceptionGroup):
            leaves.extend(_leaves(exc))
        else:
            leaves.append(exc)
    return leaves


class TaskPool:
    """An `asyncio.TaskGroup` with a cap on in-flight tasks.

    `spawn` waits for a free slot before creating the task, so walking a directory of a million files never holds a
    million pending tasks in memory. When any task fails the rest are cancelled and the first failure is raised as
    itself rather than wrapped in an `ExceptionGroup`.

    Don't `yield` from inside a pool in an async generator - the pool's cancellation would be delivered to whatever
    the consumer is doing at the time.

    Example:
        async with TaskPool() as pool:
            for file in files:
                await pool.spawn_thread(upload, file)
        # every upload has finished here
    """

    def __init__(self, max_concurrency: int | None = None):
        limit = max_concurrency or current_max_concurrency()
        self._slots = asyncio.Semaphore(limit)
        self._group = asyncio.TaskGroup()

    async def __aenter__(self) -> Self:
        await self._group.__aenter__()
        return self

    async def __aexit__(self, exc_type, exc, tb):
        try:
            return await self._group.__aexit__(exc_type, exc, tb)

        except BaseExceptionGroup as group:
            first, *others = _leaves(group)
            for other in others:
                log.warning("Additional task failure suppressed: %r", other)
            if others:
                first.add_note(
                    f"({len(others)} other concurrent task failure(s) were logged)"
                )
            raise first from None

    async def spawn[**P, T](
        self, fn: Callable[P, Awaitable[T]], /, *args: P.args, **kwargs: P.kwargs
    ) -> asyncio.Task[T]:
        """Wait for a free slot, then start `fn(*args, **kwargs)` as a task in this pool."""
        await self._slots.acquire()

        async def _run() -> T:
            try:
                return await fn(*args, **kwargs)
            finally:
                self._slots.release()

        try:
            return self._group.create_task(_run())
        except BaseException:
            self._slots.release()
            raise

    async def spawn_thread[**P, T](
        self, fn: Callable[P, T], /, *args: P.args, **kwargs: P.kwargs
    ) -> asyncio.Task[T]:
        """Wait for a free slot, then run the blocking `fn(*args, **kwargs)` on the I/O pool as a task in this pool."""
        return await self.spawn(get_runtime().to_thread, fn, *args, **kwargs)


async def iterate_in_thread[T](
    iterable: Iterable[T], chunk_size: int = 1
) -> AsyncIterator[T]:
    """Consume a blocking iterable (e.g. a paginated listing) from async code without blocking the event loop.

    Items are pulled `chunk_size` at a time per thread hop. Keep it at 1 for iterables where each item is a network
    round trip (so work can start on the first page straight away); raise it for cheap local iteration.
    """
    iterator = iter(iterable)
    runtime = get_runtime()

    while chunk := await runtime.to_thread(
        lambda: list(itertools.islice(iterator, chunk_size))
    ):
        for item in chunk:
            yield item
