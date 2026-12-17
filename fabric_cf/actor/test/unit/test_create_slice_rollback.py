"""create_slice only rolls a slice back while it still owns it.

Once the slice is queued, another thread demands its reservations as soon as create_slice lets go
of the slice. Removing the slice and its graph after that point leaves those reservations pointing
at a slice that is gone.
"""
import logging
import unittest
from unittest import mock

from fabric_cf.actor.core.common.constants import Constants
from fabric_cf.actor.security.fabric_token import FabricToken
from fabric_cf.orchestrator.core.orchestrator_handler import OrchestratorHandler

MODULE = "fabric_cf.orchestrator.core.orchestrator_handler"
SLICE_ID = "slice-1"
GRAPH_ID = "graph-1"


class CreateSliceRollbackTest(unittest.TestCase):
    def setUp(self):
        self.handler = OrchestratorHandler.__new__(OrchestratorHandler)
        self.handler.logger = logging.getLogger(self.__class__.__name__)
        self.controller = mock.MagicMock()
        self.controller.get_slices.return_value = []
        self.controller.add_slice.return_value = SLICE_ID
        self.handler.controller_state = mock.MagicMock()
        self.handler.controller_state.get_management_actor.return_value = self.controller
        self.defer_thread = self.handler.controller_state.get_defer_thread.return_value
        self.advance_thread = self.handler.controller_state.get_advance_scheduling_thread.return_value
        self.handler.get_broker = mock.MagicMock()
        self.handler.check_maintenance_mode = mock.MagicMock()

        token = FabricToken(decoded_token={Constants.UUID: "user", "sub": "sub", "email": "a@example.org",
                                           Constants.CLAIMS_PROJECTS: [{Constants.UUID: "project",
                                                                        Constants.TAGS: [],
                                                                        Constants.NAME: "P"}]},
                            token_hash="hash")

        def patch(target, **kwargs):
            patcher = mock.patch(target, **kwargs)
            self.addCleanup(patcher.stop)
            return patcher.start()

        patch("fabric_cf.actor.security.access_checker.AccessChecker.validate_and_decode_token",
              return_value=token)
        for name, value in (("_OrchestratorHandler__authorize_request", token),
                            ("_OrchestratorHandler__compute_lease_end_time", (mock.MagicMock(), mock.MagicMock()))):
            patcher = mock.patch.object(OrchestratorHandler, name, return_value=value)
            patcher.start()
            self.addCleanup(patcher.stop)

        patch(f"{MODULE}.ExperimentTopology")
        self.fim_helper = patch(f"{MODULE}.FimHelper")
        self.fim_helper.get_neo4j_asm_graph.return_value.graph_id = GRAPH_ID
        self.fim_helper.get_neo4j_asm_graph.return_value.get_graph_id.return_value = GRAPH_ID
        self.slice_wrapper = patch(f"{MODULE}.OrchestratorSliceWrapper").return_value
        self.event_logger = patch(f"{MODULE}.EventLoggerSingleton").get.return_value
        self.response_builder = patch(f"{MODULE}.ResponseBuilder")
        self.response_builder.get_reservation_summary.return_value = ["summary"]

    def create(self, **kwargs):
        return self.handler.create_slice(token="token", slice_name="s", slice_graph="graph", ssh_key="key",
                                         **kwargs)

    def assert_rolled_back(self):
        self.fim_helper.delete_graph.assert_called_once_with(graph_id=GRAPH_ID)
        self.controller.remove_slice.assert_called_once_with(slice_id=SLICE_ID)

    def assert_left_in_place(self):
        self.fim_helper.delete_graph.assert_not_called()
        self.controller.remove_slice.assert_not_called()

    def test_slice_is_queued_and_nothing_is_rolled_back(self):
        self.assertEqual(["summary"], self.create())
        self.defer_thread.queue_slice.assert_called_once_with(controller_slice=self.slice_wrapper)
        self.assert_left_in_place()
        self.slice_wrapper.unlock.assert_called_once()

    def test_failure_before_queueing_rolls_the_slice_back(self):
        self.slice_wrapper.add_reservations.side_effect = RuntimeError("database down")
        with self.assertRaises(RuntimeError):
            self.create()
        self.defer_thread.queue_slice.assert_not_called()
        self.assert_rolled_back()
        self.slice_wrapper.unlock.assert_called_once()

    def test_failure_to_queue_rolls_the_slice_back(self):
        self.defer_thread.queue_slice.side_effect = RuntimeError("queue closed")
        with self.assertRaises(RuntimeError):
            self.create()
        self.assert_rolled_back()

    def test_failure_to_log_the_event_does_not_fail_a_queued_slice(self):
        self.event_logger.log_slice_event.side_effect = RuntimeError("log failed")
        self.assertEqual(["summary"], self.create())
        self.assert_left_in_place()

    def test_failure_to_update_metrics_does_not_fail_a_queued_slice(self):
        self.controller.increment_metrics.side_effect = RuntimeError("metrics failed")
        self.assertEqual(["summary"], self.create())
        self.assert_left_in_place()

    def test_failure_after_queueing_leaves_the_slice_in_place(self):
        self.response_builder.get_reservation_summary.side_effect = RuntimeError("cannot build response")
        with self.assertRaises(RuntimeError):
            self.create()
        self.assert_left_in_place()
        self.slice_wrapper.unlock.assert_called_once()

    def test_failure_after_queueing_a_future_slice_leaves_it_in_place(self):
        self.response_builder.get_reservation_summary.side_effect = RuntimeError("cannot build response")
        with self.assertRaises(RuntimeError):
            self.create(lease_start_time=mock.MagicMock(), lease_end_time=mock.MagicMock(), lifetime=24)
        self.advance_thread.queue_slice.assert_called_once_with(controller_slice=self.slice_wrapper)
        self.assert_left_in_place()


if __name__ == "__main__":
    unittest.main()
