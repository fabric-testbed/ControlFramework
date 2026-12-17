"""modify_slice never leaves a slice without its graph.

A modify loads the new slice graph next to the old one. The old graph may only be removed once the
slice is saved with the new one, and the new graph may only be removed while the slice does not
refer to it.
"""
import logging
import unittest
from unittest import mock

from fabric_cf.actor.core.common.constants import Constants
from fabric_cf.actor.core.kernel.slice_state_machine import SliceState
from fabric_cf.actor.security.fabric_token import FabricToken
from fabric_cf.orchestrator.core.orchestrator_handler import OrchestratorHandler

MODULE = "fabric_cf.orchestrator.core.orchestrator_handler"
SLICE_ID = "slice-1"
OLD_GRAPH = "old-graph"
NEW_GRAPH = "new-graph"


class ModifySliceRollbackTest(unittest.TestCase):
    def setUp(self):
        self.handler = OrchestratorHandler.__new__(OrchestratorHandler)
        self.handler.logger = logging.getLogger(self.__class__.__name__)
        self.controller = mock.MagicMock()
        self.controller.update_slice.return_value = True
        self.handler.controller_state = mock.MagicMock()
        self.handler.controller_state.get_management_actor.return_value = self.controller
        self.defer_thread = self.handler.controller_state.get_defer_thread.return_value
        self.handler.get_broker = mock.MagicMock()
        self.handler.check_maintenance_mode = mock.MagicMock()

        # The slice as loaded from the database; graph_id follows what modify_slice assigns
        self.slice_obj = mock.MagicMock()
        self.slice_obj.graph_id = OLD_GRAPH
        self.slice_obj.get_graph_id.side_effect = lambda: self.slice_obj.graph_id
        self.slice_obj.get_state.return_value = SliceState.StableOK.value
        self.slice_obj.get_config_properties.return_value = {}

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
                            ("_OrchestratorHandler__get_owned_slice", self.slice_obj)):
            patcher = mock.patch.object(OrchestratorHandler, name, return_value=value)
            patcher.start()
            self.addCleanup(patcher.stop)

        patch(f"{MODULE}.ExperimentTopology")
        self.fim_helper = patch(f"{MODULE}.FimHelper")
        self.fim_helper.get_neo4j_asm_graph.return_value.get_graph_id.return_value = NEW_GRAPH
        self.slice_wrapper = patch(f"{MODULE}.OrchestratorSliceWrapper").return_value
        self.slice_wrapper.modify.return_value = (mock.MagicMock(), [])
        self.slice_wrapper.has_sliver_updates_at_authority.return_value = True
        self.event_logger = patch(f"{MODULE}.EventLoggerSingleton").get.return_value
        self.response_builder = patch(f"{MODULE}.ResponseBuilder")
        self.response_builder.get_reservation_summary.return_value = ["summary"]

    def modify(self):
        return self.handler.modify_slice(token="token", slice_id=SLICE_ID, slice_graph="graph")

    def deleted_graphs(self) -> list:
        return [c.kwargs["graph_id"] for c in self.fim_helper.delete_graph.call_args_list]

    def test_old_graph_is_replaced_by_the_new_one(self):
        self.assertEqual(["summary"], self.modify())
        self.assertEqual(NEW_GRAPH, self.slice_obj.graph_id)
        self.assertEqual([OLD_GRAPH], self.deleted_graphs())
        self.defer_thread.queue_slice.assert_called_once_with(controller_slice=self.slice_wrapper)

    def test_old_graph_is_removed_only_after_the_slice_is_saved(self):
        def update_slice(**kwargs):
            self.assertEqual([], self.deleted_graphs())
            return True

        self.controller.update_slice.side_effect = update_slice
        self.modify()
        self.assertEqual([OLD_GRAPH], self.deleted_graphs())

    def test_failure_before_the_new_graph_is_adopted_removes_only_the_new_graph(self):
        self.slice_wrapper.add_reservations.side_effect = RuntimeError("database down")
        with self.assertRaises(RuntimeError):
            self.modify()
        self.assertEqual([NEW_GRAPH], self.deleted_graphs())
        self.assertEqual(OLD_GRAPH, self.slice_obj.graph_id)

    def test_failure_to_save_the_slice_keeps_the_old_graph(self):
        self.controller.update_slice.side_effect = RuntimeError("database down")
        with self.assertRaises(RuntimeError):
            self.modify()
        self.assertEqual([NEW_GRAPH], self.deleted_graphs())

    def test_slice_that_could_not_be_saved_keeps_the_old_graph(self):
        self.controller.update_slice.return_value = False
        self.modify()
        self.assertEqual([], self.deleted_graphs())

    def test_failure_after_the_new_graph_is_adopted_keeps_it(self):
        self.defer_thread.queue_slice.side_effect = RuntimeError("queue closed")
        with self.assertRaises(RuntimeError):
            self.modify()
        self.assertEqual([OLD_GRAPH], self.deleted_graphs())

    def test_failure_after_queueing_keeps_the_new_graph(self):
        self.response_builder.get_reservation_summary.side_effect = RuntimeError("cannot build response")
        with self.assertRaises(RuntimeError):
            self.modify()
        self.assertEqual([OLD_GRAPH], self.deleted_graphs())

    def test_failure_after_queueing_a_slice_that_could_not_be_saved_keeps_both_graphs(self):
        self.controller.update_slice.return_value = False
        self.response_builder.get_reservation_summary.side_effect = RuntimeError("cannot build response")
        with self.assertRaises(RuntimeError):
            self.modify()
        self.assertEqual([], self.deleted_graphs())

    def test_failure_to_remove_the_old_graph_does_not_stop_the_modify(self):
        # The slice is already saved with the new graph and as Modifying; it has to be queued.
        self.fim_helper.delete_graph.side_effect = RuntimeError("neo4j down")
        self.assertEqual(["summary"], self.modify())
        self.assertEqual([OLD_GRAPH], self.deleted_graphs())
        self.defer_thread.queue_slice.assert_called_once_with(controller_slice=self.slice_wrapper)

    def test_failure_to_log_the_event_does_not_fail_the_modify(self):
        self.event_logger.log_slice_event.side_effect = RuntimeError("log failed")
        self.assertEqual(["summary"], self.modify())
        self.assertEqual([OLD_GRAPH], self.deleted_graphs())

    def no_changes(self):
        self.slice_wrapper.has_sliver_updates_at_authority.return_value = False
        self.slice_wrapper.has_meta_data_updates.return_value = False

    def test_modify_without_changes_keeps_the_old_graph_and_removes_the_new_one(self):
        # Nothing refers to the graph loaded for the request; it used to be left behind
        self.no_changes()
        self.assertEqual(["summary"], self.modify())
        self.assertEqual(OLD_GRAPH, self.slice_obj.graph_id)
        self.assertEqual([NEW_GRAPH], self.deleted_graphs())
        self.defer_thread.queue_slice.assert_not_called()

    def test_modify_without_a_topology_difference_removes_the_new_graph(self):
        self.slice_wrapper.modify.return_value = (None, [])
        self.slice_wrapper.has_sliver_updates_at_authority.return_value = False
        self.assertEqual(["summary"], self.modify())
        self.assertEqual(OLD_GRAPH, self.slice_obj.graph_id)
        self.assertEqual([NEW_GRAPH], self.deleted_graphs())

    def test_failure_to_remove_the_unused_graph_does_not_fail_the_modify(self):
        self.no_changes()
        self.fim_helper.delete_graph.side_effect = RuntimeError("neo4j down")
        self.assertEqual(["summary"], self.modify())
        self.assertEqual([NEW_GRAPH], self.deleted_graphs())

    def test_unused_graph_is_removed_once_when_the_modify_fails_at_the_end(self):
        self.no_changes()
        self.response_builder.get_reservation_summary.side_effect = RuntimeError("cannot build response")
        with self.assertRaises(RuntimeError):
            self.modify()
        self.assertEqual([NEW_GRAPH], self.deleted_graphs())

    def test_modify_of_user_data_only_adopts_the_new_graph_without_queueing(self):
        self.slice_wrapper.has_sliver_updates_at_authority.return_value = False
        self.slice_wrapper.has_meta_data_updates.return_value = True
        self.modify()
        self.assertEqual(NEW_GRAPH, self.slice_obj.graph_id)
        self.assertEqual([OLD_GRAPH], self.deleted_graphs())
        self.defer_thread.queue_slice.assert_not_called()

    def test_new_graph_is_kept_when_slivers_change_but_the_slice_is_not_saved_with_it(self):
        # Queued for the sliver updates; the queued slice works with the new graph
        self.controller.update_slice.return_value = False
        self.modify()
        self.assertEqual([], self.deleted_graphs())
        self.defer_thread.queue_slice.assert_called_once()


if __name__ == "__main__":
    unittest.main()
