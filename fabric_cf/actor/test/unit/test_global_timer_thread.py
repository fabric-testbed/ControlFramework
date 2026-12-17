#!/usr/bin/env python3
# MIT License
#
# Copyright (c) 2020 FABRIC Testbed
#
# Permission is hereby granted, free of charge, to any person obtaining a copy
# of this software and associated documentation files (the "Software"), to deal
# in the Software without restriction, including without limitation the rights
# to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
# copies of the Software, and to permit persons to whom the Software is
# furnished to do so, subject to the following conditions:
#
# The above copyright notice and this permission notice shall be included in all
# copies or substantial portions of the Software.
#
# THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
# IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
# FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
# AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
# LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
# OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
# SOFTWARE.
#
#
# Author: Komal Thareja (kthare10@renci.org)
"""
Unit tests: the global timer thread sleeps until a timer is due.

The loop used to poll the scheduler without waiting for as long as any timer was pending,
which kept a core busy for the length of every RPC timeout, and it could not exit on stop
while a timer was still scheduled. These tests need no Kafka/Postgres/Neo4j.
"""
import logging
import threading
import time
import unittest
from unittest import mock

from fabric_cf.actor.core.container.globals import Globals, GlobalsSingleton
from fabric_cf.actor.core.util.kernel_timer import KernelTimer

DELAY = 0.3
# Generous bound for a loaded CI runner; the timers here are due within DELAY.
WAIT = 5


class TimerQueue:
    """Stands in for the actor a timer is queued on when it fires."""
    def __init__(self):
        self.logger = logging.getLogger(self.__class__.__name__)
        self.fired = []
        self.event = threading.Event()

    def queue_timer(self, timer):
        self.fired.append((timer, time.monotonic()))
        self.event.set()


class GlobalTimerThreadTest(unittest.TestCase):
    def setUp(self):
        self.globals = Globals()
        self.globals.log = logging.getLogger(self.__class__.__name__)
        self.globals.started = True
        patcher = mock.patch.object(GlobalsSingleton, "get", return_value=self.globals)
        patcher.start()
        self.addCleanup(patcher.stop)
        self.addCleanup(self.stop)

        # Count how often the loop asks the scheduler for work.
        self.polls = 0
        run = self.globals.timer_scheduler.run

        def counting_run(*args, **kwargs):
            self.polls += 1
            return run(*args, **kwargs)

        self.globals.timer_scheduler.run = counting_run
        self.queue = TimerQueue()

    def stop(self):
        self.globals.started = False
        thread = self.globals.timer_thread
        self.globals.stop_timer_thread()
        return thread

    def test_timer_fires_when_due_without_polling(self):
        self.globals.start_timer_thread()
        scheduled_at = time.monotonic()
        KernelTimer.schedule(queue=self.queue, task="task", delay=DELAY)

        self.assertTrue(self.queue.event.wait(WAIT))
        task, fired_at = self.queue.fired[0]
        self.assertEqual("task", task)
        self.assertGreaterEqual(fired_at - scheduled_at, DELAY)
        # A loop that sleeps asks a handful of times; one that polls asks many thousands.
        self.assertLess(self.polls, 10)

    def test_timer_scheduled_later_but_due_earlier_fires_first(self):
        self.globals.start_timer_thread()
        KernelTimer.schedule(queue=self.queue, task="late", delay=60)
        KernelTimer.schedule(queue=self.queue, task="early", delay=DELAY)

        self.assertTrue(self.queue.event.wait(WAIT))
        self.assertEqual(["early"], [task for task, _ in self.queue.fired])

    def test_cancelled_timer_does_not_fire(self):
        self.globals.start_timer_thread()
        cancelled = KernelTimer.schedule(queue=self.queue, task="cancelled", delay=DELAY / 2)
        KernelTimer.schedule(queue=self.queue, task="kept", delay=DELAY)
        self.globals.timer_scheduler.cancel(cancelled)

        self.assertTrue(self.queue.event.wait(WAIT))
        self.assertEqual(["kept"], [task for task, _ in self.queue.fired])

    def test_a_failing_timer_does_not_stop_the_thread(self):
        self.globals.start_timer_thread()
        with self.globals.timer_condition:
            self.globals.timer_scheduler.enter(delay=0, priority=1, action=mock.Mock(side_effect=Exception("boom")))
            self.globals.timer_condition.notify_all()
        KernelTimer.schedule(queue=self.queue, task="next", delay=DELAY)

        self.assertTrue(self.queue.event.wait(WAIT))
        self.assertEqual(["next"], [task for task, _ in self.queue.fired])

    def test_stop_exits_with_a_timer_still_pending(self):
        self.globals.start_timer_thread()
        KernelTimer.schedule(queue=self.queue, task="pending", delay=60)

        stopper = threading.Thread(target=self.stop, daemon=True)
        stopper.start()
        stopper.join(WAIT)
        self.assertFalse(stopper.is_alive(), "stop did not return while a timer was pending")
        self.assertEqual([], self.queue.fired)


if __name__ == "__main__":
    unittest.main()
