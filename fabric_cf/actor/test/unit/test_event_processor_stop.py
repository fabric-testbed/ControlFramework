"""EventProcessor.stop() ends the worker thread and returns.

The worker waits on a condition while its queue is empty. stop() used to set the shutdown flag
without waking it, and joined it while holding the lock the worker takes to find out which thread
it is on, so stopping an actor could hang.
"""
import logging
import threading
import unittest

from fabric_cf.actor.core.core.event_processor import EventProcessor

TIMEOUT = 5


class Event:
    """An event which reports when it is being processed and waits to be let go."""
    def __init__(self, *, action=None):
        self.started = threading.Event()
        self.release = threading.Event()
        self.action = action

    def process(self):
        self.started.set()
        if self.action is not None:
            self.action()
        self.release.wait(TIMEOUT)


class EventProcessorStopTest(unittest.TestCase):
    def setUp(self):
        self.processor = EventProcessor(name="test", logger=logging.getLogger("test"))

    def stop_in_background(self) -> threading.Thread:
        stopper = threading.Thread(target=self.processor.stop, daemon=True)
        stopper.start()
        return stopper

    def assert_stops(self, stopper: threading.Thread, worker: threading.Thread):
        stopper.join(TIMEOUT)
        self.assertFalse(stopper.is_alive(), "stop() did not return")
        self.assertFalse(worker.is_alive(), "worker thread is still running")

    def test_stops_a_worker_waiting_for_events(self):
        self.processor.start()
        worker = self.processor.thread
        self.assert_stops(self.stop_in_background(), worker)

    def test_stops_after_the_event_being_processed(self):
        self.processor.start()
        worker = self.processor.thread
        event = Event()
        self.processor.enqueue(event)
        self.assertTrue(event.started.wait(TIMEOUT))

        stopper = self.stop_in_background()
        event.release.set()
        self.assert_stops(stopper, worker)

    def test_stops_while_the_worker_checks_which_thread_it_is_on(self):
        # execute_on_thread_async takes thread_lock to make that check; stop() must not hold it
        # while it waits for the worker.
        ran = threading.Event()

        class Runnable:
            @staticmethod
            def run():
                ran.set()

        self.processor.start()
        worker = self.processor.thread
        stop_called = threading.Event()

        def action():
            stop_called.wait(TIMEOUT)
            self.processor.execute_on_thread_async(runnable=Runnable())

        event = Event(action=action)
        self.processor.enqueue(event)
        self.assertTrue(event.started.wait(TIMEOUT))

        stopper = self.stop_in_background()
        stop_called.set()
        event.release.set()
        self.assert_stops(stopper, worker)

    def test_stop_called_from_the_worker_does_not_wait_for_itself(self):
        self.processor.start()
        worker = self.processor.thread
        event = Event(action=self.processor.stop)
        event.release.set()
        self.processor.enqueue(event)
        worker.join(TIMEOUT)
        self.assertFalse(worker.is_alive())

    def test_stop_without_start_returns(self):
        self.processor.stop()

    def test_can_be_started_again_after_stop(self):
        self.processor.start()
        first_worker = self.processor.thread
        self.assert_stops(self.stop_in_background(), first_worker)
        self.processor.start()
        worker = self.processor.thread
        event = Event()
        event.release.set()
        self.processor.enqueue(event)
        self.assertTrue(event.started.wait(TIMEOUT), "restarted processor did not process the event")
        self.assert_stops(self.stop_in_background(), worker)

    def test_start_during_stop_does_not_keep_the_old_worker(self):
        # stop() has told the worker to exit, but the worker is still inside an event when the
        # processor is started again. The old worker must exit all the same, and stop() return.
        self.processor.start()
        old_worker = self.processor.thread
        event = Event()
        self.processor.enqueue(event)
        self.assertTrue(event.started.wait(TIMEOUT))

        stopper = self.stop_in_background()
        deadline = threading.Event()
        while self.processor.thread is not None and not deadline.wait(0.01):
            pass
        self.processor.start()
        new_worker = self.processor.thread
        event.release.set()

        self.assert_stops(stopper, old_worker)
        self.assertTrue(new_worker.is_alive())
        self.assert_stops(self.stop_in_background(), new_worker)

    def test_stopping_twice_returns(self):
        self.processor.start()
        worker = self.processor.thread
        self.assert_stops(self.stop_in_background(), worker)
        self.assert_stops(self.stop_in_background(), worker)


if __name__ == "__main__":
    unittest.main()
