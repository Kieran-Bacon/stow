"""Tests for the async runtime that backs stow's async API"""

import asyncio
import threading
import time
import unittest

import pytest

from stow.runtime import (
    Runtime,
    TaskPool,
    concurrency_limit,
    current_max_concurrency,
    get_runtime,
    iterate_in_thread,
)


class Test_Runtime(unittest.TestCase):
    def setUp(self):
        self.runtime = Runtime(max_concurrency=4)

    def tearDown(self):
        self.runtime.close()

    def test_invalid_concurrency(self):
        with pytest.raises(ValueError):
            Runtime(max_concurrency=0)

    def test_run_returns_result(self):
        async def add(a, b):
            await asyncio.sleep(0)
            return a + b

        self.assertEqual(self.runtime.run(add(1, 2)), 3)

    def test_run_propagates_exception(self):
        async def fail():
            raise KeyError("missing")

        with pytest.raises(KeyError):
            self.runtime.run(fail())

    def test_run_inside_running_loop(self):
        """The sync facade must work when the caller already has a running loop (e.g. Jupyter)"""

        async def value():
            return "ok"

        async def caller():
            return self.runtime.run(value())

        self.assertEqual(asyncio.run(caller()), "ok")

    def test_run_from_loop_thread_raises(self):
        async def inner():
            return 1

        async def reentrant():
            return self.runtime.run(inner())

        with pytest.raises(RuntimeError, match="async equivalent"):
            self.runtime.run(reentrant())

    def test_to_thread_runs_off_loop(self):
        async def main():
            return await self.runtime.to_thread(threading.current_thread)

        thread = asyncio.run(main())
        self.assertTrue(thread.name.startswith("stow-io"))

    def test_to_thread_from_multiple_loops(self):
        async def main():
            return await self.runtime.to_thread(lambda: 5)

        self.assertEqual(asyncio.run(main()), 5)
        self.assertEqual(asyncio.run(main()), 5)

    def test_configure_resizes_pool(self):
        self.runtime.configure(max_concurrency=2)
        self.assertEqual(self.runtime.max_concurrency, 2)

        async def main():
            return await self.runtime.to_thread(lambda: "after")

        self.assertEqual(asyncio.run(main()), "after")

    def test_run_from_worker_thread_uses_own_pool(self):
        """A sync call made from inside an I/O thread must not deadlock, even when every I/O thread does it"""
        runtime = Runtime(max_concurrency=2)

        async def leaf():
            return await runtime.to_thread(threading.current_thread)

        def blocking_caller():
            # Re-enter the sync API from an I/O pool thread
            return runtime.run(leaf())

        async def main():
            return await asyncio.gather(
                *(runtime.to_thread(blocking_caller) for _ in range(4))
            )

        try:
            threads = asyncio.run(asyncio.wait_for(main(), timeout=10))
        finally:
            runtime.close()

        self.assertTrue(all(t.name.startswith("stow-io-nested") for t in threads))

    def test_iterate(self):
        async def numbers():
            for i in range(10):
                await asyncio.sleep(0)
                yield i

        self.assertEqual(
            list(self.runtime.iterate(numbers(), chunk_size=3)), list(range(10))
        )

    def test_iterate_closed_early_closes_source(self):
        closed = []

        async def numbers():
            try:
                for i in range(1000):
                    yield i
            finally:
                closed.append(True)

        iterator = self.runtime.iterate(numbers(), chunk_size=2)
        self.assertEqual(next(iterator), 0)
        iterator.close()
        self.assertEqual(closed, [True])

    def test_iterate_propagates_error(self):
        async def failing():
            yield 1
            raise KeyError("boom")

        with pytest.raises(KeyError):
            list(self.runtime.iterate(failing()))


class Test_TaskPool(unittest.TestCase):
    def test_limits_in_flight_tasks(self):
        lock = threading.Lock()
        state = {"active": 0, "peak": 0}

        def work():
            with lock:
                state["active"] += 1
                state["peak"] = max(state["peak"], state["active"])
            time.sleep(0.02)
            with lock:
                state["active"] -= 1

        async def main():
            async with TaskPool(max_concurrency=3) as pool:
                for _ in range(15):
                    await pool.spawn_thread(work)

        asyncio.run(main())
        self.assertLessEqual(state["peak"], 3)
        self.assertGreaterEqual(state["peak"], 2)

    def test_waits_for_all_tasks(self):
        results = []

        async def work(i):
            await asyncio.sleep(0.01)
            results.append(i)

        async def main():
            async with TaskPool() as pool:
                for i in range(10):
                    await pool.spawn(work, i)
            return len(results)

        self.assertEqual(asyncio.run(main()), 10)

    def test_failure_raises_unwrapped_and_cancels_siblings(self):
        cancelled = []

        async def slow():
            try:
                await asyncio.sleep(10)
            except asyncio.CancelledError:
                cancelled.append(True)
                raise

        async def fail():
            raise FileNotFoundError("gone")

        async def main():
            async with TaskPool(max_concurrency=10) as pool:
                for _ in range(3):
                    await pool.spawn(slow)
                await pool.spawn(fail)

        start = time.monotonic()
        with pytest.raises(FileNotFoundError):
            asyncio.run(main())

        self.assertLess(time.monotonic() - start, 5)
        self.assertEqual(len(cancelled), 3)

    def test_concurrency_limit_context(self):
        default = get_runtime().max_concurrency
        self.assertEqual(current_max_concurrency(), default)

        with concurrency_limit(2):
            self.assertEqual(current_max_concurrency(), 2)
            with concurrency_limit(None):
                self.assertEqual(current_max_concurrency(), 2)

        self.assertEqual(current_max_concurrency(), default)

        with pytest.raises(ValueError), concurrency_limit(0):
            pass

    def test_iterate_in_thread(self):
        def generate():
            yield from range(10)

        async def main(chunk_size):
            return [i async for i in iterate_in_thread(generate(), chunk_size)]

        self.assertEqual(asyncio.run(main(1)), list(range(10)))
        self.assertEqual(asyncio.run(main(4)), list(range(10)))
