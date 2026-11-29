#!/usr/bin/env python3

import logging
import threading
import time
from concurrent.futures import Future, ThreadPoolExecutor
from contextlib import suppress
from typing import TYPE_CHECKING, Any

from ytmusicfs.logging_utils import add_secret_redaction

if TYPE_CHECKING:
    from collections.abc import Callable


class ThreadManager:
    """
    Centralized manager for thread pools and thread synchronization.

    Provides shared thread pools for different types of operations and
    ensures proper shutdown of all thread resources.
    """

    def __init__(self, logger: logging.Logger | None = None) -> None:
        """
        Initialize the ThreadManager.

        Args:
            logger: Logger instance for logging thread-related operations.
        """
        self.logger = add_secret_redaction(logger or logging.getLogger("ThreadManager"))
        self.logger.info("Initializing ThreadManager")

        self._pools: dict[str, ThreadPoolExecutor] = {}
        self._default_configs: dict[str, tuple[int, str]] = {
            "io": (8, "io_pool"),
            "api": (4, "api_pool"),
            "extraction": (4, "extract_pool"),
            "processing": (2, "process_pool"),
        }

        self._pools_lock = threading.RLock()
        self._shutdown = False
        self._active_tasks = 0
        self._active_tasks_lock = threading.RLock()

        for pool_name, (max_workers, prefix) in self._default_configs.items():
            self.get_pool(
                pool_name,
                max_workers=max_workers,
                thread_name_prefix=prefix,
            )

        self.logger.debug("ThreadManager initialized with default pools")

    def get_pool(
        self,
        pool_name: str,
        *,
        max_workers: int | None = None,
        thread_name_prefix: str | None = None,
    ) -> ThreadPoolExecutor:
        """
        Get or create a thread pool with the specified name.

        Args:
            pool_name: Name of the thread pool.
            **kwargs: Additional arguments for ThreadPoolExecutor.

        Returns:
            The requested ThreadPoolExecutor instance.
        """
        with self._pools_lock:
            if self._shutdown:
                raise RuntimeError("ThreadManager is shut down")
            if pool_name in self._pools and not self._pools[pool_name]._shutdown:
                return self._pools[pool_name]

            default_workers, default_prefix = self._default_configs.get(
                pool_name, (4, f"{pool_name}_pool")
            )
            worker_count = max_workers or default_workers
            prefix = thread_name_prefix or default_prefix

            self.logger.debug(
                "Creating thread pool '%s' with %d workers", pool_name, worker_count
            )
            pool = ThreadPoolExecutor(
                max_workers=worker_count,
                thread_name_prefix=prefix,
            )
            self._pools[pool_name] = pool
            return pool

    def submit_task(
        self, pool_name: str, fn: Callable[..., Any], *args: Any, **kwargs: Any
    ) -> Future[Any]:
        """
        Submit a task to the specified thread pool and track it.

        Args:
            pool_name: Name of the thread pool to use.
            fn: Function to execute.
            *args: Arguments to pass to the function.
            **kwargs: Keyword arguments to pass to the function.

        Returns:
            Future object representing the submitted task.
        """
        with self._pools_lock:
            pool = self.get_pool(pool_name)
            with self._active_tasks_lock:
                self._active_tasks += 1

            try:
                future = pool.submit(fn, *args, **kwargs)
            except BaseException:
                # A rejected task must not count as active.
                with self._active_tasks_lock:
                    self._active_tasks -= 1
                raise

        future.add_done_callback(self._task_done_callback)
        return future

    def _task_done_callback(self, future: Future[Any]) -> None:
        """
        Callback for when a task is completed.

        Args:
            future: The completed Future object.
        """
        with self._active_tasks_lock:
            self._active_tasks -= 1

        if future.exception():
            self.logger.error(f"Task failed with exception: {future.exception()}")

    def create_lock(self) -> threading.RLock:
        """
        Create a reentrant lock for thread synchronization.

        Returns:
            A new RLock instance.
        """
        return threading.RLock()

    def is_shutdown(self) -> bool:
        """Return whether shutdown has started."""
        return self._shutdown

    def shutdown(self, wait: bool = True, timeout: float | None = None) -> bool:
        """
        Shutdown all thread pools managed by this ThreadManager.

        Args:
            wait: Whether to wait for tasks to complete before shutdown.
            timeout: Maximum time to wait for tasks to complete (in seconds).
                     None means wait indefinitely.

        Returns:
            True if shutdown was clean, False if there were still active tasks.
        """
        with self._pools_lock:
            if self._shutdown:
                return True
            self._shutdown = True
            pools = tuple(self._pools.items())

        self.logger.info(
            f"Shutting down ThreadManager (wait={wait}, timeout={timeout})"
        )

        deadline = time.monotonic() + timeout if wait and timeout is not None else None
        # The executor's join has no deadline. Close admission and join only
        # for an unbounded shutdown, without holding the admission lock.
        join = wait and deadline is None
        for pool_name, pool in pools:
            self.logger.debug(f"Shutting down '{pool_name}' thread pool")
            try:
                pool.shutdown(wait=join)
            except Exception as e:
                self.logger.error(f"Error shutting down '{pool_name}' pool: {e}")

        if deadline is not None:
            while self.get_active_tasks():
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                time.sleep(min(0.1, remaining))

        clean_shutdown = self.get_active_tasks() == 0
        if not clean_shutdown:
            self.logger.warning(
                f"Shutdown with {self._active_tasks} tasks still active"
            )
        else:
            self.logger.info("All thread pools shut down cleanly")

        return clean_shutdown

    def get_active_tasks(self) -> int:
        """
        Get the number of active tasks across all pools.

        Returns:
            The number of active tasks.
        """
        with self._active_tasks_lock:
            return self._active_tasks

    def __del__(self) -> None:
        """
        Ensure thread pools are shut down when the manager is deleted.
        """
        if not self._shutdown:
            with suppress(Exception):
                self.shutdown(wait=False)
