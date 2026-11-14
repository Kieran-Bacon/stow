from __future__ import annotations

import concurrent.futures
import logging
from typing import Callable, TypeVar

from typing_extensions import ParamSpec

logger = logging.getLogger(__name__)

_P = ParamSpec("_P")
_T = TypeVar("_T")


class SequencialExecutor(concurrent.futures.Executor):
    def submit(
        self, __fn: Callable[_P, _T], *args: _P.args, **kwargs: _P.kwargs
    ) -> concurrent.futures.Future[_T]:

        future = concurrent.futures.Future()
        future.set_result(__fn(*args, **kwargs))
        return future


# class ThreadPoolExecutorWithQueueSizeLimit(concurrent.futures.ThreadPoolExecutor):
#     def __init__(self, maxsize=50, *args, **kwargs):
#         super(ThreadPoolExecutorWithQueueSizeLimit, self).__init__(*args, **kwargs)
#         self._work_queue = queue.Queue(maxsize=maxsize) # type: ignore


class WorkerPoolConfig:
    __WORKER_POOL: concurrent.futures.ThreadPoolExecutor | None = None

    @classmethod
    def _workerPool(
        cls, max_workers: int | None = None
    ) -> concurrent.futures.ThreadPoolExecutor:
        if cls.__WORKER_POOL is None:
            logger.debug(
                "Initialising stow worker pool executor with %s workers", max_workers
            )
            cls.__WORKER_POOL = concurrent.futures.ThreadPoolExecutor(
                max_workers=max_workers
            )
        return cls.__WORKER_POOL

    def __init__(
        self,
        executor: concurrent.futures.Executor | None = None,
        join: bool = True,
        shutdown: bool = False,
        max_workers: int | None = 4,
    ):

        self._externalExecutor = True
        self.will_shutdown = shutdown
        if executor is None:
            if max_workers == 0:
                self._executor = SequencialExecutor()
            else:
                self._executor = None
                self._externalExecutor = False
                self.will_shutdown &= not self.__WORKER_POOL  # You will only be able to shutdown if a pool hasn't already been created

        else:
            self._executor = executor

        self.max_workers = max_workers

        self.will_join = join

        self.executing: list[concurrent.futures.Future] = []
        self.futures: list[concurrent.futures.Future] = []

    @property
    def executor(self):
        if self._executor is None:
            self._executor = self._workerPool(self.max_workers)
        return self._executor

    def submit(self, *args, **kwargs):

        future = self.executor.submit(*args, **kwargs)

        # self.executing.append(future)
        self.futures.append(future)

        # while len(self.executing) > 100:
        #     self.executing = [future for future in self.executing if not future.done()]
        #     time.sleep(0.01)

    def extend(self, join: bool = False, shutdown: bool = False) -> WorkerPoolConfig:
        config = WorkerPoolConfig(self._executor, join=join, shutdown=shutdown)
        config.futures = self.futures
        return config

    def detach(self):
        return WorkerPoolConfig(self._executor, join=True, shutdown=False)

    def join(self):
        """Join the active tasks - for all enqueued futures iterate through them and wait for them to complete."""
        for future in concurrent.futures.as_completed(self.futures):
            future.result()

    def conclude(self, cancel: bool = False):
        """Trigger as per the config the finalisation of the work - If the join and shutdown is False then do nothing
        else do what ever the config declares. Handle exceptions from the futures and ensure the internal worker pool is
        cleaned up

        Args:
            cancel (bool): Interupt the work, cancelling any unstarted tasks and return early. Will still wait in-progress
                tasks to finish.

        """
        exception = None
        try:
            if (
                not cancel
                and self._executor is not None
                and (self.will_shutdown or self.will_join)
            ):
                self.join()

        except Exception as e:
            logger.exception("Exception in worker pool - cancelling command")
            exception = e
            cancel = True
            raise

        finally:
            if self._executor is not None and (self.will_shutdown or cancel):
                operation = "cancelling" if cancel else "waiting for"
                logger.debug(
                    f"Shutting down worker pool executor and {operation} remaining tasks"
                )
                if exception:
                    logger.warning(
                        "Shutting down command due to exception %s", exception
                    )
                self._executor.shutdown(wait=cancel, cancel_futures=cancel)
                if not self._externalExecutor:
                    self.__class__.__WORKER_POOL = None
