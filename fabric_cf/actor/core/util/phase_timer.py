#!/usr/bin/env python3
# MIT License
#
# Copyright (c) 2026 FABRIC Testbed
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
Time the phases of one operation that runs on a single thread, across the functions it calls.

    with PhaseTimer.collect() as timings:
        ...                         # anywhere below, on the same thread:
        with PhaseTimer.phase("db_fetch"):
            ...
    logger.info(PhaseTimer.format(timings))

phase() does nothing when no collect() is active on the thread, so shared code (the database layer, for
instance) can mark its phases without knowing who, if anyone, is timing it. Phases may nest; each one is
timed on its own, so nested times are also contained in the outer phase's time.
"""
import functools
import threading
from contextlib import contextmanager
from time import perf_counter
from typing import Dict, List

_local = threading.local()


class PhaseTimer:
    @staticmethod
    @contextmanager
    def collect():
        """
        Collect phase timings on this thread until the block ends
        @return dict of phase name -> [seconds, count, items]
        """
        previous = getattr(_local, "timings", None)
        timings: Dict[str, List] = {}
        _local.timings = timings
        try:
            yield timings
        finally:
            _local.timings = previous

    @staticmethod
    @contextmanager
    def phase(name: str):
        """
        Time a phase, if timings are being collected on this thread
        @param name phase name
        """
        timings = getattr(_local, "timings", None)
        if timings is None:
            yield
            return
        begin = perf_counter()
        try:
            yield
        finally:
            entry = timings.setdefault(name, [0.0, 0, 0])
            entry[0] += perf_counter() - begin
            entry[1] += 1

    @staticmethod
    def start(name: str) -> "_Stopwatch":
        """
        Start timing a phase that spans a long stretch of code; call stop() on the result to end it.
        Unlike phase(), nothing is recorded if an exception skips the stop() call.
        @param name phase name
        """
        return _Stopwatch(name=name, timings=getattr(_local, "timings", None))

    @staticmethod
    def timed(name: str):
        """
        Decorator: time every call of the function as the phase name
        @param name phase name
        """
        def decorator(func):
            @functools.wraps(func)
            def wrapper(*args, **kwargs):
                with PhaseTimer.phase(name):
                    return func(*args, **kwargs)
            return wrapper
        return decorator

    @staticmethod
    def add_items(name: str, count: int):
        """
        Count items handled in a phase, e.g. rows read
        @param name phase name
        @param count number of items
        """
        timings = getattr(_local, "timings", None)
        if timings is not None and count:
            timings.setdefault(name, [0.0, 0, 0])[2] += count

    @staticmethod
    def format(timings: Dict[str, List]) -> str:
        """
        One-line summary, slowest phase first: name=seconds/calls[/items]
        """
        parts = []
        for name, (seconds, calls, items) in sorted(timings.items(), key=lambda kv: -kv[1][0]):
            part = f"{name}={seconds:.3f}s/{calls}"
            if items:
                part += f"/{items}"
            parts.append(part)
        return " ".join(parts)


class _Stopwatch:
    def __init__(self, *, name: str, timings):
        self.name = name
        self.timings = timings
        self.begin = perf_counter() if timings is not None else None

    def stop(self):
        if self.timings is None or self.begin is None:
            return
        entry = self.timings.setdefault(self.name, [0.0, 0, 0])
        entry[0] += perf_counter() - self.begin
        entry[1] += 1
        self.begin = None
