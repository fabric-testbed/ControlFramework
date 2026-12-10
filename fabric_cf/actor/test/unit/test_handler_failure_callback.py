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
Unit tests: the authority is told the outcome of every handler, including one that failed
to return a result.

AnsibleHandlerProcessor.process read future.result() in a log line before anything else. A
handler that raised, a worker process that died, or a handler that returned None made that
line raise, the error was only logged, and the plugin never heard about the unit, which then
stayed in its pending state. These tests need no Kafka/Postgres/Neo4j.
"""
import concurrent.futures
import logging
import threading
import unittest
from concurrent.futures.process import BrokenProcessPool
from unittest import mock

from fabric_cf.actor.core.common.constants import Constants
from fabric_cf.actor.core.plugins.handlers.ansible_handler_processor import AnsibleHandlerProcessor

SEQUENCE = 3


def done(*, result=None, error: BaseException = None) -> concurrent.futures.Future:
    future = concurrent.futures.Future()
    if error is not None:
        future.set_exception(error)
    else:
        future.set_result(result)
    return future


class HandlerFailureCallbackTest(unittest.TestCase):
    def setUp(self):
        self.processor = AnsibleHandlerProcessor.__new__(AnsibleHandlerProcessor)
        self.processor.logger = logging.getLogger(self.__class__.__name__)
        self.processor.lock = threading.Lock()
        self.processor.future_lock = threading.Condition()
        self.processor.futures = []
        self.processor.plugin = mock.MagicMock()
        self.unit = mock.MagicMock()
        self.unit.get_sequence.return_value = SEQUENCE

    def reported(self) -> dict:
        """Properties the plugin was given for the unit."""
        self.processor.plugin.configuration_complete.assert_called_once()
        kwargs = self.processor.plugin.configuration_complete.call_args.kwargs
        self.assertIs(self.unit, kwargs["token"])
        return kwargs["properties"]

    def assert_failure_reported(self, *, operation: str, reason: str):
        properties = self.reported()
        self.assertEqual(operation, properties[Constants.PROPERTY_TARGET_NAME])
        self.assertEqual(Constants.RESULT_CODE_EXCEPTION, properties[Constants.PROPERTY_TARGET_RESULT_CODE])
        # The plugin ignores a result whose sequence number is not the unit's.
        self.assertEqual(SEQUENCE, properties[Constants.PROPERTY_ACTION_SEQUENCE_NUMBER])
        self.assertIn(reason, properties[Constants.PROPERTY_EXCEPTION_MESSAGE])

    def test_result_of_a_handler_is_passed_on(self):
        result = {Constants.PROPERTY_TARGET_NAME: Constants.TARGET_CREATE,
                  Constants.PROPERTY_TARGET_RESULT_CODE: Constants.RESULT_CODE_OK,
                  Constants.PROPERTY_ACTION_SEQUENCE_NUMBER: SEQUENCE}
        updated_unit = mock.MagicMock()
        self.processor.process(future=done(result=(result, updated_unit)), old_unit=self.unit,
                               operation=Constants.TARGET_CREATE)
        self.assertIs(result, self.reported())
        self.unit.update_sliver.assert_called_once_with(sliver=updated_unit.get_sliver())

    def test_handler_that_raised_is_reported_as_failed(self):
        self.processor.process(future=done(error=RuntimeError("playbook blew up")), old_unit=self.unit,
                               operation=Constants.TARGET_CREATE)
        self.assert_failure_reported(operation=Constants.TARGET_CREATE, reason="playbook blew up")

    def test_dead_worker_process_is_reported_as_failed(self):
        self.processor.process(future=done(error=BrokenProcessPool("worker terminated abruptly")),
                               old_unit=self.unit, operation=Constants.TARGET_DELETE)
        self.assert_failure_reported(operation=Constants.TARGET_DELETE, reason="BrokenProcessPool")

    def test_handler_that_returned_nothing_is_reported_as_failed(self):
        self.processor.process(future=done(result=None), old_unit=self.unit, operation=Constants.TARGET_MODIFY)
        self.assert_failure_reported(operation=Constants.TARGET_MODIFY, reason="TypeError")

    def test_handler_that_returned_no_unit_is_reported_as_failed(self):
        result = {Constants.PROPERTY_TARGET_NAME: Constants.TARGET_CREATE,
                  Constants.PROPERTY_TARGET_RESULT_CODE: Constants.RESULT_CODE_OK,
                  Constants.PROPERTY_ACTION_SEQUENCE_NUMBER: SEQUENCE}
        self.processor.process(future=done(result=(result, None)), old_unit=self.unit,
                               operation=Constants.TARGET_CREATE)
        self.assert_failure_reported(operation=Constants.TARGET_CREATE, reason="TypeError")

    def test_failed_poa_names_the_poa_to_answer(self):
        # The authority looks the POA up by the id in poa_info; without it the request gets no answer.
        data = {"operation": "reboot", Constants.POA_ID: "poa-1"}
        self.processor.process(future=done(error=RuntimeError("boom")), old_unit=self.unit,
                               operation=Constants.TARGET_POA, data=data)
        self.assert_failure_reported(operation=Constants.TARGET_POA, reason="boom")
        self.assertEqual({"operation": "reboot", Constants.POA_ID: "poa-1",
                          Constants.PROPERTY_CODE: Constants.RESULT_CODE_EXCEPTION},
                         self.reported()[Constants.PROPERTY_POA_INFO])
        # A POA result does not carry a sliver to copy back.
        self.unit.update_sliver.assert_not_called()

    def test_handler_that_cannot_be_invoked_is_reported_as_failed(self):
        self.processor.config_mappings = {}
        data = {"operation": "reboot", Constants.POA_ID: "poa-2"}
        self.processor.invoke_handler(unit=self.unit, operation=Constants.TARGET_POA, data=data)
        self.assert_failure_reported(operation=Constants.TARGET_POA, reason="No handler found")
        self.assertEqual("poa-2", self.reported()[Constants.PROPERTY_POA_INFO][Constants.POA_ID])

    def test_cancelled_handler_is_reported_as_failed(self):
        future = concurrent.futures.Future()
        future.cancel()
        self.processor.process(future=future, old_unit=self.unit, operation=Constants.TARGET_MODIFY)
        self.assert_failure_reported(operation=Constants.TARGET_MODIFY, reason="CancelledError")

    def test_clean_restart_has_no_unit_to_report_on(self):
        self.processor.process(future=done(error=RuntimeError("boom")), old_unit=None,
                               operation=Constants.TARGET_CLEAN_RESTART)
        self.processor.plugin.configuration_complete.assert_not_called()

    def test_operation_and_data_are_kept_with_the_queued_future(self):
        future = done(result=None)
        data = {Constants.POA_ID: "poa-3"}
        self.processor.queue_future(future=future, unit=self.unit, operation=Constants.TARGET_POA, data=data)
        self.assertEqual([(future, self.unit, Constants.TARGET_POA, data)], self.processor.futures)


if __name__ == "__main__":
    unittest.main()
