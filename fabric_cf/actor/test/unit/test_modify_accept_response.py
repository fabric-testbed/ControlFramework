"""modify_accept answers with the slice it accepted.

#466 replaced the slice lookup with __get_owned_slice but kept returning slice_list, which no longer
existed: every accept of a modified slice failed with a NameError, after the modify had been
accepted. fablib retries the accept; the slice was by then no longer in a modified state, and the
plain property graph loaded for it has no serialize(), so the retry failed with an AttributeError.
"""
import logging
import unittest
from unittest import mock

from fabric_cf.actor.core.common.constants import Constants
from fabric_cf.actor.core.kernel.slice_state_machine import SliceState
from fabric_cf.actor.security.fabric_token import FabricToken
from fabric_cf.orchestrator.core.orchestrator_handler import OrchestratorHandler

MODULE = "fabric_cf.orchestrator.core.orchestrator_handler"
SLICE_ID = "6a0f9a5e-8f0e-4d6c-9e70-2f8c4e1b7a11"


class ModifyAcceptResponseTest(unittest.TestCase):
    def setUp(self):
        self.handler = OrchestratorHandler.__new__(OrchestratorHandler)
        self.handler.logger = logging.getLogger(self.__class__.__name__)
        self.controller = mock.MagicMock()
        self.handler.controller_state = mock.MagicMock()
        self.handler.controller_state.get_management_actor.return_value = self.controller

        self.slice_obj = mock.MagicMock()
        self.slice_obj.get_graph_id.return_value = "graph-1"

        token = FabricToken(decoded_token={Constants.UUID: "user", "sub": "sub", "email": "a@example.org",
                                           Constants.CLAIMS_PROJECTS: [{Constants.UUID: "project",
                                                                        Constants.TAGS: [],
                                                                        Constants.NAME: "P"}]},
                            token_hash="hash")
        for name, value in (("_OrchestratorHandler__authorize_request", token),
                            ("_OrchestratorHandler__get_owned_slice", self.slice_obj)):
            patcher = mock.patch.object(OrchestratorHandler, name, return_value=value)
            patcher.start()
            self.addCleanup(patcher.stop)

        patcher = mock.patch(f"{MODULE}.FimHelper")
        self.fim_helper = patcher.start()
        self.addCleanup(patcher.stop)
        self.fim_helper.prune_graph.return_value.serialize.return_value = "pruned-model"
        self.fim_helper.get_experiment_topology.return_value.serialize.return_value = "model"

        patcher = mock.patch(f"{MODULE}.ResponseBuilder")
        self.response_builder = patcher.start()
        self.addCleanup(patcher.stop)
        self.response_builder.get_slice_summary.return_value = ["summary"]

    def accept(self):
        return self.handler.modify_accept(token="token", slice_id=SLICE_ID)

    def test_modified_slice_is_accepted_and_returned(self):
        self.slice_obj.get_state.return_value = SliceState.ModifyOK.value
        self.assertEqual("summary", self.accept())
        self.controller.accept_update_slice.assert_called_once()
        self.response_builder.get_slice_summary.assert_called_once_with(slice_list=[self.slice_obj],
                                                                        slice_model="pruned-model")

    def test_slice_which_is_not_modified_is_returned_with_its_topology(self):
        # fablib retries an accept; the second one finds the slice stable
        self.slice_obj.get_state.return_value = SliceState.StableOK.value
        self.assertEqual("summary", self.accept())
        self.controller.accept_update_slice.assert_not_called()
        self.fim_helper.get_experiment_topology.assert_called_once_with(graph_id="graph-1")
        self.response_builder.get_slice_summary.assert_called_once_with(slice_list=[self.slice_obj],
                                                                        slice_model="model")


if __name__ == "__main__":
    unittest.main()
