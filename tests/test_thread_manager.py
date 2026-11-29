#!/usr/bin/env python3

import threading
import time
from unittest.mock import Mock, patch

import pytest

from ytmusicfs.thread_manager import ThreadManager


@pytest.fixture
def manager():
    tm = ThreadManager(logger=Mock())
    yield tm
    tm.shutdown(timeout=0)


class TestThreadManager:
    def test_init_creates_default_pools(self, manager):
        assert set(manager._pools) == {"io", "api", "extraction", "processing"}
        assert manager.get_pool("io")._max_workers == 8
        assert manager.get_pool("processing")._max_workers == 2

    @pytest.mark.parametrize(
        ("name", "worker_limit", "prefix"),
        [
            ("io", 8, "io_pool"),
            ("api", 4, "api_pool"),
            ("extraction", 4, "extract_pool"),
            ("processing", 2, "process_pool"),
        ],
    )
    def test_submitted_job_uses_its_configured_pool(
        self, manager, name, worker_limit, prefix
    ):
        def callback():
            return threading.current_thread().name

        assert manager.get_pool(name)._max_workers == worker_limit
        assert (
            manager.submit_task(name, callback)
            .result(timeout=5)
            .startswith(f"{prefix}_")
        )

    def test_default_logger_can_be_configured_by_name(self):
        manager = ThreadManager()
        try:
            assert manager.logger.name == "ThreadManager"
        finally:
            manager.shutdown(timeout=0)

    def test_get_pool_returns_same_pool_for_same_name(self, manager):
        assert manager.get_pool("api") is manager.get_pool("api")

    def test_get_pool_creates_unknown_pool_with_generic_defaults(self, manager):
        pool = manager.get_pool("custom")

        assert pool._max_workers == 4
        assert pool._thread_name_prefix == "custom_pool"

    def test_get_pool_honours_explicit_worker_count_and_prefix(self, manager):
        pool = manager.get_pool("custom", max_workers=1, thread_name_prefix="mine")

        assert pool._max_workers == 1
        assert pool._thread_name_prefix == "mine"

    def test_get_pool_replaces_pool_that_was_shut_down(self, manager):
        old_pool = manager.get_pool("io")
        old_pool.shutdown(wait=True)

        new_pool = manager.get_pool("io")

        assert new_pool is not old_pool
        assert new_pool._max_workers == 8
        assert new_pool._thread_name_prefix == "io_pool"
        assert new_pool.submit(lambda: 5).result(timeout=1) == 5

    def test_submit_task_runs_function_and_tracks_completion(self, manager):
        future = manager.submit_task("io", lambda a, b=0: a + b, 2, b=3)

        assert future.result(timeout=1) == 5
        deadline = time.monotonic() + 1
        while manager.get_active_tasks() and time.monotonic() < deadline:
            time.sleep(0.001)
        assert manager.get_active_tasks() == 0

    def test_submit_task_counts_work_in_two_pools_until_both_finish(self, manager):
        release = threading.Event()
        started = [threading.Event(), threading.Event()]
        finished = [threading.Event(), threading.Event()]

        def wait_for_release(event):
            event.set()
            return release.wait(5)

        futures = [
            manager.submit_task(pool, wait_for_release, event)
            for pool, event in zip(("io", "api"), started, strict=True)
        ]
        for future, completed in zip(futures, finished, strict=True):
            future.add_done_callback(lambda _, event=completed: event.set())
        try:
            assert all(event.wait(5) for event in started)
            assert manager.get_active_tasks() == 2
        finally:
            release.set()
            assert all(future.result(timeout=5) for future in futures)
            assert all(event.wait(5) for event in finished)

        assert manager.get_active_tasks() == 0

    def test_submit_task_logs_task_exceptions(self, manager):
        def fail():
            raise ValueError("task broke")

        pool = manager.get_pool("io")
        future = manager.submit_task("io", fail)

        with pytest.raises(ValueError, match="task broke"):
            future.result(timeout=1)
        pool.shutdown(wait=True)
        manager.logger.error.assert_called_once()
        assert "task broke" in manager.logger.error.call_args.args[0]

    def test_create_lock_returns_reentrant_lock(self, manager):
        lock = manager.create_lock()

        with lock, lock:
            pass
        assert lock is not manager.create_lock()

    def test_shutdown_is_clean_and_idempotent(self, manager):
        assert manager.is_shutdown() is False

        assert manager.shutdown(timeout=0) is True
        assert manager.is_shutdown() is True
        assert manager.shutdown(timeout=0) is True

    def test_shutdown_waits_for_active_tasks_to_finish(self, manager):
        release = threading.Event()
        completed = threading.Event()
        future = manager.submit_task("io", release.wait, 5)
        future.add_done_callback(lambda _: completed.set())
        pool = manager.get_pool("io")
        close = pool.shutdown

        def fake_sleep(_seconds):
            # Finish the task during the wait instead of racing a real timer.
            release.set()
            assert completed.wait(5)

        try:
            with (
                patch(
                    "ytmusicfs.thread_manager.time.monotonic", side_effect=[100, 100]
                ),
                patch.object(
                    pool, "shutdown", side_effect=lambda wait: close(wait=False)
                ),
                patch(
                    "ytmusicfs.thread_manager.time.sleep", side_effect=fake_sleep
                ) as sleep,
            ):
                clean = manager.shutdown(wait=True, timeout=1.0)
        finally:
            release.set()
            future.result(timeout=5)

        assert clean is True
        assert manager.get_active_tasks() == 0
        sleep.assert_called_once_with(0.1)

    def test_shutdown_deadline_never_blocks_on_a_pool_with_active_work(self, manager):
        release = threading.Event()
        future = manager.submit_task("io", release.wait, 5)
        io = manager.get_pool("io")

        try:
            with (
                patch.object(io, "shutdown", wraps=io.shutdown) as shutdown,
                patch(
                    "ytmusicfs.thread_manager.time.monotonic",
                    side_effect=[100.0, 100.9375, 101.0],
                ),
                patch("ytmusicfs.thread_manager.time.sleep") as sleep,
            ):
                assert manager.shutdown(timeout=1.0) is False
                assert not future.done()

            sleep.assert_called_once_with(0.0625)
            shutdown.assert_called_once_with(wait=False)
        finally:
            release.set()
            future.result(timeout=5)

    def test_shutdown_waits_by_default_without_a_deadline(self, manager):
        io = manager.get_pool("io")
        with (
            patch.object(io, "shutdown", wraps=io.shutdown) as shutdown,
            patch.object(
                threading.Condition,
                "wait",
                side_effect=AssertionError("idle shutdown must not wait"),
            ),
        ):
            assert manager.shutdown() is True

        shutdown.assert_called_once_with(wait=True)

    def test_shutdown_with_a_deadline_never_sleeps_when_pools_are_idle(self, manager):
        with patch(
            "ytmusicfs.thread_manager.time.sleep",
            side_effect=AssertionError("idle shutdown must not wait"),
        ) as sleep:
            assert manager.shutdown(wait=True, timeout=1.0) is True

        sleep.assert_not_called()

    @pytest.mark.parametrize("release_before_deadline", [False, True])
    def test_finite_shutdown_waits_for_directly_submitted_work(
        self, manager, release_before_deadline
    ):
        pool = manager.get_pool("io")
        started = threading.Event()
        release = threading.Event()
        completed = threading.Event()

        def work():
            started.set()
            return release.wait(5)

        future = pool.submit(work)
        future.add_done_callback(lambda _: completed.set())
        now = 100.0
        timeout = 0.03125

        def advance_clock(seconds):
            nonlocal now
            assert 0 < seconds <= timeout
            if release_before_deadline:
                release.set()
                assert future.result(timeout=5)
                assert completed.wait(5)
                now += seconds / 2
            else:
                now += seconds

        try:
            assert started.wait(5)
            with (
                patch(
                    "ytmusicfs.thread_manager.time.monotonic", side_effect=lambda: now
                ),
                patch(
                    "ytmusicfs.thread_manager.time.sleep", side_effect=advance_clock
                ) as sleep,
            ):
                assert (
                    manager.shutdown(wait=True, timeout=timeout)
                    is release_before_deadline
                )

            sleep.assert_called_once_with(timeout)
            if not release_before_deadline:
                assert not future.done()
                assert manager.shutdown(timeout=0) is False
        finally:
            release.set()
            future.result(timeout=5)
            assert completed.wait(5)

        assert manager.shutdown(timeout=0) is True

    def test_finite_shutdown_waits_for_work_in_a_replaced_pool(self, manager):
        original = manager.get_pool("io")
        release = threading.Event()
        completed = threading.Event()
        future = original.submit(release.wait, 5)
        future.add_done_callback(lambda _: completed.set())

        try:
            original.shutdown(wait=False)
            assert manager.get_pool("io") is not original
            assert manager.shutdown(timeout=0) is False
        finally:
            release.set()
            assert future.result(timeout=5)
            assert completed.wait(5)

        assert manager.shutdown(timeout=0) is True

    def test_unbounded_shutdown_waits_for_work_in_a_replaced_pool(self, manager):
        original = manager.get_pool("io")
        started = threading.Event()
        release = threading.Event()

        def hold_worker():
            started.set()
            return release.wait(5)

        future = original.submit(hold_worker)
        caller = threading.current_thread()
        wait = threading.Condition.wait

        def release_when_shutdown_waits(condition, timeout=None):
            if threading.current_thread() is not caller:
                return wait(condition, timeout)
            assert not release.is_set()
            release.set()
            # Bound the regression if a mutant loses the completion wakeup.
            assert wait(condition, 1), "worker completion did not wake shutdown"
            return True

        try:
            assert started.wait(5)
            original.shutdown(wait=False)
            assert manager.get_pool("io") is not original

            with patch.object(threading.Condition, "wait", release_when_shutdown_waits):
                clean = manager.shutdown(wait=True)

            assert clean is True
            assert future.done()
            assert future.result() is True
        finally:
            release.set()
            future.result(timeout=5)

    def test_cancelling_queued_work_leaves_only_the_running_task(self, manager, caplog):
        pool = manager.get_pool("single", max_workers=1)
        started = threading.Event()
        release = threading.Event()

        def hold_worker():
            started.set()
            return release.wait(5)

        running = pool.submit(hold_worker)
        queued_job = Mock()
        try:
            assert started.wait(5)
            queued = manager.submit_task("single", queued_job)
            assert manager.get_active_tasks() == 2
            pool.shutdown(wait=False, cancel_futures=True)
            assert queued.cancelled()
            assert manager.get_active_tasks() == 1
            assert manager.shutdown(timeout=0) is False
            queued_job.assert_not_called()
            assert not caplog.records
        finally:
            release.set()
            assert running.result(timeout=5)
            pool.shutdown()

        assert manager.shutdown(timeout=0) is True

    def test_rejected_direct_submission_does_not_leave_active_work(self, manager):
        pool = manager.get_pool("io")
        pool.shutdown()

        with pytest.raises(RuntimeError):
            pool.submit(lambda: None)

        assert manager.get_active_tasks() == 0
        assert manager.shutdown(timeout=0) is True

    def test_shutdown_stops_admission_on_already_borrowed_executors(self, manager):
        first = manager.get_pool("io")
        borrowed = manager.get_pool("api")
        original_shutdown = first.shutdown
        task = Mock()
        rejected = []

        def close_first(*, wait):
            try:
                borrowed.submit(task)
            except RuntimeError as error:
                rejected.append(str(error))
            original_shutdown(wait=wait)

        with patch.object(first, "shutdown", side_effect=close_first):
            assert manager.shutdown(timeout=0) is True

        assert len(rejected) == 1
        assert rejected[0].lower().split()[-2:] == ["shut", "down"]
        task.assert_not_called()

    def test_shutdown_rejects_new_work_after_observing_an_idle_pool(self, manager):
        pool = manager.get_pool("io")
        active_tasks = manager.get_active_tasks
        release = threading.Event()
        late_attempts = []

        def inspect_idle_pool():
            active = active_tasks()
            if not late_attempts:
                try:
                    late_attempts.append(manager.submit_task("io", release.wait))
                except RuntimeError:
                    late_attempts.append("rejected")
            return active

        def reject_unbounded_join(*, wait):
            if wait:
                release.set()
            close_pool(wait=wait)

        close_pool = pool.shutdown
        try:
            with (
                patch.object(manager, "get_active_tasks", inspect_idle_pool),
                patch.object(
                    pool, "shutdown", side_effect=reject_unbounded_join
                ) as close,
            ):
                assert manager.shutdown(timeout=0) is True

            assert late_attempts == ["rejected"]
            close.assert_called_once_with(wait=False)
        finally:
            release.set()

    def test_shutdown_cannot_recreate_a_closed_pool(self, manager):
        manager.shutdown(timeout=0)

        for name in ("io", "new"):
            with pytest.raises(RuntimeError, match=r"(?i)\bshut down\b"):
                manager.get_pool(name)
            with pytest.raises(RuntimeError, match=r"(?i)\bshut down\b"):
                manager.submit_task(name, lambda: None)

        assert manager.get_active_tasks() == 0

    def test_shutdown_at_exact_deadline_does_not_sleep_even_with_active_work(
        self, manager
    ):
        release = threading.Event()
        pending = manager.submit_task("io", release.wait, 5)
        pool = manager.get_pool("io")
        close = pool.shutdown

        try:
            with (
                patch("ytmusicfs.thread_manager.time.time", return_value=100),
                patch("ytmusicfs.thread_manager.time.monotonic", return_value=100),
                patch.object(
                    pool, "shutdown", side_effect=lambda wait: close(wait=False)
                ),
                patch(
                    "ytmusicfs.thread_manager.time.sleep",
                    side_effect=AssertionError("deadline expired"),
                ) as sleep,
            ):
                assert manager.shutdown(timeout=0) is False
            sleep.assert_not_called()
        finally:
            release.set()
            pending.result(timeout=5)

    def test_submit_task_rejected_by_pool_is_not_counted(self, manager):
        rejecting_pool = Mock()
        rejecting_pool.submit.side_effect = RuntimeError("pool shut down")

        with (
            patch.object(manager, "get_pool", return_value=rejecting_pool),
            pytest.raises(RuntimeError),
        ):
            manager.submit_task("io", lambda: None)

        assert manager.get_active_tasks() == 0

    @pytest.mark.parametrize("timeout", [None, 1.0])
    def test_shutdown_without_wait_reports_active_tasks(self, manager, timeout):
        release = threading.Event()
        started = threading.Event()

        def block():
            started.set()
            release.wait(1)

        future = manager.submit_task("io", block)
        started.wait(1)

        try:
            with patch(
                "ytmusicfs.thread_manager.time.sleep",
                side_effect=AssertionError("nonblocking shutdown must not sleep"),
            ):
                assert manager.shutdown(wait=False, timeout=timeout) is False
            manager.logger.warning.assert_called_once()
        finally:
            release.set()
            future.result(timeout=1)

    def test_shutdown_logs_pool_shutdown_errors_and_continues(self, manager):
        broken_pool = Mock(_shutdown=False)
        broken_pool.shutdown.side_effect = RuntimeError("stuck")
        manager._pools["broken"] = broken_pool

        assert manager.shutdown(timeout=0) is True
        assert all(
            pool._shutdown for name, pool in manager._pools.items() if name != "broken"
        )
        assert any(
            "broken" in call.args[0] for call in manager.logger.error.call_args_list
        )

    def test_del_shuts_down_pools_when_not_shut_down(self):
        tm = ThreadManager(logger=Mock())
        pools = list(tm._pools.values())

        tm.__del__()

        assert tm.is_shutdown() is True
        assert all(pool._shutdown for pool in pools)

    def test_del_is_noop_after_shutdown(self, manager):
        manager.shutdown(timeout=0)
        manager.logger.reset_mock()

        manager.__del__()

        manager.logger.info.assert_not_called()

    def test_destructor_does_not_leak_shutdown_errors_or_ask_to_wait(self, manager):
        shutdown_error = RuntimeError("pool unavailable during cleanup")
        with patch.object(manager, "shutdown", side_effect=shutdown_error) as shutdown:
            manager.__del__()

        shutdown.assert_called_once_with(wait=False)
