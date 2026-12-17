"""
Idle actors sleep instead of polling.

The broker and authority main threads polled for a shutdown signal every 0.1 ms, about 7,600 wakeups a
second; they now check once a second. The handler still only sets a flag, as a signal handler that
takes a lock can deadlock the main thread. The orchestrator's SliceDeferThread and
AdvanceSchedulingThread polled their queues every 1 ms; they now block on them. Each wakeup also took
the GIL from the threads doing real work. FimHelper.get_matching_nodes_with_components also printed
every Cypher query it built to the container console; it now logs it at debug level.
"""
import os
import queue
import signal
import threading
import time
import unittest
from unittest import mock

from fabric_cf.actor.core.container.globals import GlobalsSingleton
from fabric_cf.actor.core.util.graceful_interrupt_handler import GracefulInterruptHandler
from fabric_cf.actor.core.util.iterable_queue import wait_for_batch
from fabric_cf.actor.fim.fim_helper import FimHelper
from fabric_cf.orchestrator.core.advance_scheduling_thread import AdvanceSchedulingThread
from fabric_cf.orchestrator.core.slice_defer_thread import SliceDeferThread


class CountingQueue(queue.Queue):
    """Counts how often the reader looked at the queue: blocking reads and empty() checks."""
    def __init__(self):
        super().__init__()
        self.waits = 0

    def get(self, block=True, timeout=None):
        if block:
            self.waits += 1
        return super().get(block=block, timeout=timeout)

    def empty(self):
        self.waits += 1
        return super().empty()


class WaitForBatchTest(unittest.TestCase):
    def test_returns_nothing_when_nothing_arrives(self):
        begin = time.monotonic()
        self.assertEqual([], wait_for_batch(source_queue=queue.Queue(), timeout=0.1))
        self.assertGreaterEqual(time.monotonic() - begin, 0.09)

    def test_returns_everything_queued_in_order(self):
        q = queue.Queue()
        for item in (1, 2, 3):
            q.put(item)
        self.assertEqual([1, 2, 3], wait_for_batch(source_queue=q, timeout=0.1))
        self.assertTrue(q.empty())

    def test_wakes_as_soon_as_an_item_is_queued(self):
        q = queue.Queue()
        threading.Timer(0.1, q.put, args=("slice",)).start()
        begin = time.monotonic()
        self.assertEqual(["slice"], wait_for_batch(source_queue=q, timeout=10))
        self.assertLess(time.monotonic() - begin, 2)


class OrchestratorQueueThreadTest(unittest.TestCase):
    THREADS = (SliceDeferThread, AdvanceSchedulingThread)

    def setUp(self):
        patcher = mock.patch.object(GlobalsSingleton, "get")
        patcher.start()
        self.addCleanup(patcher.stop)

    def start(self, cls):
        worker = cls(kernel=mock.MagicMock())
        worker.slice_queue = CountingQueue()
        worker.processed = []
        processed_event = threading.Event()

        def process_slice(*, controller_slice):
            worker.processed.append(controller_slice)
            processed_event.set()

        worker.process_slice = process_slice
        worker.processed_event = processed_event
        worker.start()
        self.addCleanup(worker.stop)
        return worker

    def test_idle_thread_does_not_poll(self):
        for cls in self.THREADS:
            with self.subTest(cls=cls.__name__):
                worker = self.start(cls)
                time.sleep(0.5)
                # One blocking read covers the whole idle period; polling every 1 ms gave hundreds
                self.assertLessEqual(worker.slice_queue.waits, 1)
                self.assertEqual([], worker.processed)

    def test_queued_slice_is_processed_at_once(self):
        for cls in self.THREADS:
            with self.subTest(cls=cls.__name__):
                worker = self.start(cls)
                slice_wrapper = mock.MagicMock()
                worker.queue_slice(controller_slice=slice_wrapper)
                self.assertTrue(worker.processed_event.wait(timeout=2))
                self.assertEqual([slice_wrapper], worker.processed)

    def test_stop_wakes_an_idle_thread(self):
        for cls in self.THREADS:
            with self.subTest(cls=cls.__name__):
                worker = self.start(cls)
                thread = worker.thread
                time.sleep(0.1)
                begin = time.monotonic()
                worker.stop()
                # Well under IDLE_WAIT_SECONDS: stop() wakes the wait rather than waiting it out
                self.assertLess(time.monotonic() - begin, cls.IDLE_WAIT_SECONDS / 2)
                self.assertFalse(thread.is_alive())
                self.assertEqual([], worker.processed)


class GracefulInterruptHandlerTest(unittest.TestCase):
    def test_wait_for_interrupt_returns_on_sigterm(self):
        if threading.current_thread() is not threading.main_thread():
            self.skipTest("signal handlers can only be set from the main thread")
        with GracefulInterruptHandler() as h:
            threading.Timer(0.2, os.kill, args=(os.getpid(), signal.SIGTERM)).start()
            begin = time.monotonic()
            h.wait_for_interrupt(poll_seconds=0.5)
            elapsed = time.monotonic() - begin
        self.assertTrue(h.interrupted)
        # Noticed within one poll step of the signal
        self.assertLess(elapsed, 1.5)

    def test_handlers_are_restored_after_the_signal(self):
        if threading.current_thread() is not threading.main_thread():
            self.skipTest("signal handlers can only be set from the main thread")
        original = signal.getsignal(signal.SIGTERM)
        with GracefulInterruptHandler() as h:
            h.handler(signal.SIGTERM, None)
            h.wait_for_interrupt(poll_seconds=0.1)
            self.assertEqual(original, signal.getsignal(signal.SIGTERM))


class CandidateNodeQueryTest(unittest.TestCase):
    def test_query_is_logged_not_printed(self):
        logger = mock.MagicMock()
        globals_mock = mock.MagicMock()
        globals_mock.get_logger.return_value = logger
        cbm = mock.MagicMock()
        cbm.driver.session.return_value.__enter__.return_value.run.return_value.single.return_value = None

        with mock.patch.object(GlobalsSingleton, "get", return_value=globals_mock), \
                mock.patch("builtins.print") as printed:
            result = FimHelper.get_matching_nodes_with_components(combined_broker_model=cbm,
                                                                  label="NetworkNode",
                                                                  props={"Site": "RENC"})
        self.assertEqual([], result)
        printed.assert_not_called()
        logger.debug.assert_called_once()
        self.assertIn('Site: "RENC"', logger.debug.call_args.args[0])


if __name__ == "__main__":
    unittest.main()
