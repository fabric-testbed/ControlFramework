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
Unit tests: an outbound RPC that fails is reported to the actor as a FailedRPCEvent.

RPCExecutor.post_exception called RPCManager.remove_pending_request with a positional
argument, although it only takes guid as a keyword. The TypeError was swallowed and the
event was never queued, so the reservation waited for a reply that could not come.
These tests need no Kafka/Postgres/Neo4j.
"""
import unittest
from unittest import mock

from fabric_cf.actor.core.kernel.failed_rpc_event import FailedRPCEvent
from fabric_cf.actor.core.kernel.rpc_executor import RPCExecutor
from fabric_cf.actor.core.kernel.rpc_manager import RPCManager
from fabric_cf.actor.core.kernel.rpc_manager_singleton import RPCManagerSingleton
from fabric_cf.actor.core.kernel.rpc_request_type import RPCRequestType
from fabric_cf.actor.core.util.id import ID
from fabric_cf.actor.core.util.rpc_exception import RPCError, RPCException


class FailedRPCDeliveryTest(unittest.TestCase):
    def setUp(self):
        # Autospec keeps the real signatures, so a call RPCManager would reject is rejected here.
        self.rpc_manager = mock.create_autospec(RPCManager, instance=True)
        patcher = mock.patch.object(RPCManagerSingleton, "get", return_value=self.rpc_manager)
        patcher.start()
        self.addCleanup(patcher.stop)

        self.message_id = ID()
        self.rid = ID()
        self.request = mock.MagicMock()
        self.request.request.get_message_id.return_value = self.message_id
        self.request.get_reservation.return_value.get_reservation_id.return_value = self.rid
        self.request.get_request_type.return_value = RPCRequestType.Ticket
        self.error = RPCException(message="broker unreachable", error=RPCError.NetworkError)

    def assert_failure_delivered(self):
        self.rpc_manager.remove_pending_request.assert_called_once_with(guid=self.message_id)
        self.request.actor.queue_event.assert_called_once()
        event = self.request.actor.queue_event.call_args.kwargs["incoming"]
        self.assertIsInstance(event, FailedRPCEvent)
        self.assertIs(event.actor, self.request.actor)
        self.assertIs(event.failed.error, self.error)
        self.assertEqual(event.failed.rid, self.rid)
        self.assertEqual(event.failed.request_type, RPCRequestType.Ticket)

    def test_post_exception_queues_a_failed_rpc_event(self):
        RPCExecutor.post_exception(request=self.request, e=self.error)
        self.assert_failure_delivered()

    def test_run_reports_an_rpc_that_could_not_be_sent(self):
        self.request.proxy.execute.side_effect = self.error
        RPCExecutor.run(request=self.request, producer=mock.MagicMock())
        self.assert_failure_delivered()
        self.rpc_manager.de_queued.assert_called_once_with()

    def test_run_queues_nothing_for_an_rpc_that_was_sent(self):
        RPCExecutor.run(request=self.request, producer=mock.MagicMock())
        self.request.actor.queue_event.assert_not_called()
        self.rpc_manager.remove_pending_request.assert_not_called()
        self.rpc_manager.de_queued.assert_called_once_with()


if __name__ == "__main__":
    unittest.main()
