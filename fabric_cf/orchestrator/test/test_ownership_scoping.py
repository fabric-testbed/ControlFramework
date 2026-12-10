"""
Unit tests: orchestrator lookups by slice / sliver id are scoped to the caller.

POA, modify, modify-accept and renew act only on the caller's own slices; get_slivers and
get_slice_graph with as_self=False stay within the caller's project. These tests need no
Kafka/Postgres/Neo4j.
"""
import logging
import unittest
from http.client import NOT_FOUND
from unittest import mock

from fabric_mb.message_bus.messages.poa_avro import PoaAvro

from fabric_cf.actor.core.common.constants import Constants
from fabric_cf.actor.core.manage.actor_management_object import ActorManagementObject
from fabric_cf.actor.security.fabric_token import FabricToken
from fabric_cf.orchestrator.core.exceptions import OrchestratorException
from fabric_cf.orchestrator.core.orchestrator_handler import OrchestratorHandler

USER = "user-a"
PROJECT = "project-a"


def make_token(*, uuid: str = USER, projects=None) -> FabricToken:
    if projects is None:
        projects = [{Constants.UUID: PROJECT, Constants.TAGS: [], Constants.NAME: "A"}]
    return FabricToken(decoded_token={Constants.UUID: uuid, Constants.CLAIMS_PROJECTS: projects,
                                      "sub": "sub", "email": "a@example.org"},
                       token_hash="hash")


def make_reservation(*, slice_id: str):
    r = mock.MagicMock()
    r.get_slice_id.return_value = slice_id
    return r


class OwnershipScopingTest(unittest.TestCase):
    def setUp(self):
        self.handler = OrchestratorHandler.__new__(OrchestratorHandler)
        self.handler.logger = logging.getLogger(self.__class__.__name__)
        self.controller = mock.MagicMock()
        self.controller.get_last_error.return_value = None
        self.handler.controller_state = mock.MagicMock()
        self.handler.controller_state.get_management_actor.return_value = self.controller
        self.token = make_token()
        patcher = mock.patch.object(OrchestratorHandler, "_OrchestratorHandler__authorize_request",
                                    return_value=self.token)
        patcher.start()
        self.addCleanup(patcher.stop)
        patcher = mock.patch("fabric_cf.actor.security.access_checker.AccessChecker.validate_and_decode_token",
                             return_value=self.token)
        patcher.start()
        self.addCleanup(patcher.stop)

    def assert_not_found(self, fn, **kwargs):
        with self.assertRaises(OrchestratorException) as ctx:
            fn(**kwargs)
        self.assertEqual(NOT_FOUND, ctx.exception.get_http_error_code())

    # ---- scope helper
    def test_scope_as_self(self):
        scope = OrchestratorHandler._OrchestratorHandler__get_query_scope
        self.assertEqual((USER, PROJECT), scope(fabric_token=self.token, as_self=True))
        self.assertEqual((None, PROJECT), scope(fabric_token=self.token, as_self=False))

    def test_scope_falls_back_to_self_without_single_project(self):
        scope = OrchestratorHandler._OrchestratorHandler__get_query_scope
        two = [{Constants.UUID: "p1"}, {Constants.UUID: "p2"}]
        self.assertEqual((USER, None), scope(fabric_token=make_token(projects=two), as_self=False))
        self.assertEqual((USER, None), scope(fabric_token=make_token(projects=[]), as_self=False))

    # ---- POA
    def test_poa_looks_up_sliver_by_owner(self):
        self.controller.get_reservations.return_value = []
        self.assert_not_found(self.handler.poa, token="t", sliver_id="0f6a6c38-6a4f-4f6e-9f3e-111111111111",
                              poa=PoaAvro(operation="cpupin"))
        self.assertEqual(USER, self.controller.get_reservations.call_args.kwargs["oidc_claim_sub"])
        self.controller.poa.assert_not_called()

    # ---- slice mutations
    def test_renew_other_users_slice_not_found(self):
        self.controller.get_slices.return_value = []
        self.assert_not_found(self.handler.renew_slice, token="t",
                              slice_id="0f6a6c38-6a4f-4f6e-9f3e-222222222222", new_lease_end_time=None)
        kwargs = self.controller.get_slices.call_args.kwargs
        self.assertEqual((USER, PROJECT), (kwargs["user_id"], kwargs["project"]))
        self.controller.renew_slice.assert_not_called()

    def test_modify_other_users_slice_not_found(self):
        self.controller.get_slices.return_value = []
        self.assert_not_found(self.handler.modify_slice, token="t",
                              slice_id="0f6a6c38-6a4f-4f6e-9f3e-333333333333", slice_graph="{}")
        kwargs = self.controller.get_slices.call_args.kwargs
        self.assertEqual((USER, PROJECT), (kwargs["user_id"], kwargs["project"]))

    def test_modify_accept_other_users_slice_not_found(self):
        self.controller.get_slices.return_value = []
        self.assert_not_found(self.handler.modify_accept, token="t",
                              slice_id="0f6a6c38-6a4f-4f6e-9f3e-444444444444")
        kwargs = self.controller.get_slices.call_args.kwargs
        self.assertEqual((USER, PROJECT), (kwargs["user_id"], kwargs["project"]))

    # ---- reads
    def test_get_slivers_as_self_filters_by_owner(self):
        self.controller.get_reservations.return_value = [make_reservation(slice_id="s1")]
        with mock.patch("fabric_cf.orchestrator.core.orchestrator_handler.ResponseBuilder") as rb:
            self.handler.get_slivers(token="t", slice_id="0f6a6c38-6a4f-4f6e-9f3e-555555555555")
        self.assertEqual(USER, self.controller.get_reservations.call_args.kwargs["oidc_claim_sub"])
        self.assertEqual(1, len(rb.get_reservation_summary.call_args.kwargs["res_list"]))

    def test_get_slivers_project_wide_drops_other_projects(self):
        mine = make_reservation(slice_id="0f6a6c38-6a4f-4f6e-9f3e-666666666666")
        other = make_reservation(slice_id="0f6a6c38-6a4f-4f6e-9f3e-777777777777")
        self.controller.get_reservations.return_value = [mine, other]
        self.controller.get_slices.side_effect = \
            lambda slice_id, project: [object()] if str(slice_id) == mine.get_slice_id() else []
        with mock.patch("fabric_cf.orchestrator.core.orchestrator_handler.ResponseBuilder") as rb:
            self.handler.get_slivers(token="t", slice_id=None, as_self=False)
        self.assertIsNone(self.controller.get_reservations.call_args.kwargs["oidc_claim_sub"])
        self.assertEqual([mine], rb.get_reservation_summary.call_args.kwargs["res_list"])

    def test_get_slivers_project_wide_other_project_not_found(self):
        self.controller.get_reservations.return_value = [
            make_reservation(slice_id="0f6a6c38-6a4f-4f6e-9f3e-888888888888")]
        self.controller.get_slices.return_value = []
        self.assert_not_found(self.handler.get_slivers, token="t",
                              slice_id="0f6a6c38-6a4f-4f6e-9f3e-888888888888", as_self=False)

    def test_get_slice_graph_project_wide_scoped_to_project(self):
        self.controller.get_slices.return_value = []
        self.assert_not_found(self.handler.get_slice_graph, token="t",
                              slice_id="0f6a6c38-6a4f-4f6e-9f3e-999999999999", graph_format_str="NONE",
                              as_self=False)
        kwargs = self.controller.get_slices.call_args.kwargs
        self.assertEqual((None, PROJECT), (kwargs["user_id"], kwargs["project"]))


class ActorManagementObjectReservationFilterTest(unittest.TestCase):
    def test_oidc_claim_sub_reaches_db_query(self):
        amo = ActorManagementObject.__new__(ActorManagementObject)
        amo.logger = logging.getLogger(self.__class__.__name__)
        amo.db = mock.MagicMock()
        amo.db.get_reservations.return_value = []
        amo.get_reservations(caller=mock.MagicMock(), rid="r1", oidc_claim_sub=USER)
        self.assertEqual(USER, amo.db.get_reservations.call_args.kwargs["oidc_sub"])


if __name__ == '__main__':
    unittest.main()
