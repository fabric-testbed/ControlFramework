"""
Unit tests: an agent token reaches only the slices in its agent_scope.

The Credential Manager mints agent tokens (POST /tokens/create_agent) with actor "agent", a jti and
agent_scope.slices: slice ids and/or "new" (slices that token creates). A user's own token is not
affected. These tests need no Kafka/Postgres/Neo4j.
"""
import logging
import unittest
from http.client import NOT_FOUND, FORBIDDEN
from unittest import mock

from fabric_mb.message_bus.messages.poa_avro import PoaAvro

from fabric_cf.actor.core.common.constants import Constants
from fabric_cf.actor.security.fabric_token import FabricToken
from fabric_cf.orchestrator.core.exceptions import OrchestratorException
from fabric_cf.orchestrator.core.orchestrator_handler import OrchestratorHandler

USER = "user-a"
PROJECT = "project-a"
JTI = "4b2f8e1c-0000-4000-8000-000000000001"
IN_SCOPE = "0f6a6c38-6a4f-4f6e-9f3e-aaaaaaaaaaaa"
OUT_OF_SCOPE = "0f6a6c38-6a4f-4f6e-9f3e-bbbbbbbbbbbb"
CREATED_BY_AGENT = "0f6a6c38-6a4f-4f6e-9f3e-cccccccccccc"


def make_token(*, agent_scope=None, actor=Constants.ACTOR_AGENT, jti=JTI) -> FabricToken:
    claims = {Constants.UUID: USER, "sub": "sub", "email": "a@example.org",
              Constants.CLAIMS_PROJECTS: [{Constants.UUID: PROJECT, Constants.TAGS: [], Constants.NAME: "A"}]}
    if actor is not None:
        claims[Constants.CLAIMS_ACTOR] = actor
        claims[Constants.CLAIMS_JTI] = jti
    if agent_scope is not None:
        claims[Constants.CLAIMS_AGENT_SCOPE] = agent_scope
    return FabricToken(decoded_token=claims, token_hash="hash")


def make_slice(slice_id: str, *, agent_jti: str = None):
    s = mock.MagicMock()
    s.get_slice_id.return_value = slice_id
    s.get_config_properties.return_value = {Constants.AGENT_JTI: agent_jti} if agent_jti else {}
    s.get_state.return_value = 3  # StableOK
    return s


SLICES = {IN_SCOPE: make_slice(IN_SCOPE),
          OUT_OF_SCOPE: make_slice(OUT_OF_SCOPE),
          CREATED_BY_AGENT: make_slice(CREATED_BY_AGENT, agent_jti=JTI)}


def get_slices(slice_id=None, **kwargs):
    """The controller's slice lookup: one slice by id, or all of them"""
    if slice_id is not None:
        s = SLICES.get(str(slice_id))
        return [s] if s else []
    return list(SLICES.values())


class FabricTokenAgentClaimsTest(unittest.TestCase):
    def test_user_token_is_not_an_agent(self):
        token = make_token(actor=None)
        self.assertFalse(token.is_agent)
        self.assertIsNone(token.jti)

    def test_agent_claims(self):
        token = make_token(agent_scope={"slices": ["new", IN_SCOPE.upper()]})
        self.assertTrue(token.is_agent)
        self.assertEqual(JTI, token.jti)
        self.assertEqual(["new", IN_SCOPE], token.agent_slices)

    def test_malformed_scope_reaches_nothing(self):
        for scope in (None, "new", {"slices": "new"}, {"other": []}, {"slices": [1, None]}):
            self.assertEqual([], make_token(agent_scope=scope).agent_slices, scope)


class AgentScopeTest(unittest.TestCase):
    def setUp(self):
        self.handler = OrchestratorHandler.__new__(OrchestratorHandler)
        self.handler.logger = logging.getLogger(self.__class__.__name__)
        self.controller = mock.MagicMock()
        self.controller.get_last_error.return_value = None
        self.controller.get_slices.side_effect = get_slices
        self.handler.controller_state = mock.MagicMock()
        self.handler.controller_state.get_management_actor.return_value = self.controller
        self.use_token(make_token(agent_scope={"slices": ["new", IN_SCOPE]}))

    def use_token(self, token: FabricToken):
        self.token = token
        for target in ("fabric_cf.orchestrator.core.orchestrator_handler.OrchestratorHandler."
                       "_OrchestratorHandler__authorize_request",
                       "fabric_cf.actor.security.access_checker.AccessChecker.validate_and_decode_token"):
            patcher = mock.patch(target, return_value=token)
            patcher.start()
            self.addCleanup(patcher.stop)

    def assert_http(self, code, fn, **kwargs):
        with self.assertRaises(OrchestratorException) as ctx:
            fn(**kwargs)
        self.assertEqual(code, ctx.exception.get_http_error_code())

    # ---- slice list and graph
    def test_get_slices_keeps_only_scoped_and_created(self):
        with mock.patch("fabric_cf.orchestrator.core.orchestrator_handler.ResponseBuilder") as rb:
            self.handler.get_slices(token="t", states=None, name=None, limit=20, offset=0)
        ids = [s.get_slice_id() for s in rb.get_slice_summary.call_args.kwargs["slice_list"]]
        self.assertEqual([IN_SCOPE, CREATED_BY_AGENT], ids)

    def test_get_slices_pages_after_filtering(self):
        """Out of scope slices come first in the controller's order; paging must not count them"""
        many = [make_slice(f"0f6a6c38-6a4f-4f6e-9f3e-{i:012d}") for i in range(5)]
        ordered = many + [SLICES[IN_SCOPE], SLICES[CREATED_BY_AGENT]]

        def paged(limit=None, offset=None, **kwargs):
            return ordered[offset:offset + limit] if limit is not None and offset is not None else list(ordered)
        self.controller.get_slices.side_effect = paged

        pages = []
        for offset in (0, 1):
            with mock.patch("fabric_cf.orchestrator.core.orchestrator_handler.ResponseBuilder") as rb:
                self.handler.get_slices(token="t", states=None, name=None, limit=1, offset=offset)
            pages.append([s.get_slice_id() for s in rb.get_slice_summary.call_args.kwargs["slice_list"]])
        self.assertEqual([[IN_SCOPE], [CREATED_BY_AGENT]], pages)

    def test_get_slices_unchanged_for_a_user_token(self):
        self.use_token(make_token(actor=None))
        with mock.patch("fabric_cf.orchestrator.core.orchestrator_handler.ResponseBuilder") as rb:
            self.handler.get_slices(token="t", states=None, name=None, limit=20, offset=0)
        self.assertEqual(3, len(rb.get_slice_summary.call_args.kwargs["slice_list"]))

    def test_created_slice_needs_new_in_scope(self):
        self.use_token(make_token(agent_scope={"slices": [IN_SCOPE]}))
        self.assert_http(NOT_FOUND, self.handler.get_slice_graph, token="t", slice_id=CREATED_BY_AGENT,
                         graph_format_str="NONE", as_self=True)

    def test_created_slice_needs_the_same_jti(self):
        self.use_token(make_token(agent_scope={"slices": ["new"]}, jti="another-agent-token"))
        self.assert_http(NOT_FOUND, self.handler.get_slice_graph, token="t", slice_id=CREATED_BY_AGENT,
                         graph_format_str="NONE", as_self=True)

    def test_get_slice_graph_out_of_scope_not_found(self):
        self.assert_http(NOT_FOUND, self.handler.get_slice_graph, token="t", slice_id=OUT_OF_SCOPE,
                         graph_format_str="NONE", as_self=True)

    def test_agent_without_scope_reaches_nothing(self):
        self.use_token(make_token(agent_scope=None))
        self.assert_http(NOT_FOUND, self.handler.get_slice_graph, token="t", slice_id=IN_SCOPE,
                         graph_format_str="NONE", as_self=True)

    # ---- mutations through __get_owned_slice
    def test_renew_out_of_scope_not_found(self):
        self.assert_http(NOT_FOUND, self.handler.renew_slice, token="t", slice_id=OUT_OF_SCOPE,
                         new_lease_end_time=None)
        self.controller.renew_slice.assert_not_called()

    def test_modify_out_of_scope_not_found(self):
        self.assert_http(NOT_FOUND, self.handler.modify_slice, token="t", slice_id=OUT_OF_SCOPE,
                         slice_graph="{}")
        self.controller.update_slice.assert_not_called()

    def test_modify_accept_out_of_scope_not_found(self):
        self.assert_http(NOT_FOUND, self.handler.modify_accept, token="t", slice_id=OUT_OF_SCOPE)
        self.controller.accept_update_slice.assert_not_called()

    # ---- delete
    def test_delete_out_of_scope_not_found(self):
        self.assert_http(NOT_FOUND, self.handler.delete_slices, token="t", slice_id=OUT_OF_SCOPE)
        self.controller.close_reservations.assert_not_called()

    def test_delete_all_closes_only_scoped_slices(self):
        self.handler.delete_slices(token="t", slice_id=None)
        closed = sorted(str(c.kwargs["slice_id"]) for c in self.controller.close_reservations.call_args_list)
        self.assertEqual(sorted([IN_SCOPE, CREATED_BY_AGENT]), closed)

    # ---- slivers and POAs
    def test_get_slivers_drops_out_of_scope_slices(self):
        mine, other = mock.MagicMock(), mock.MagicMock()
        mine.get_slice_id.return_value = IN_SCOPE
        other.get_slice_id.return_value = OUT_OF_SCOPE
        self.controller.get_reservations.return_value = [mine, other]
        with mock.patch("fabric_cf.orchestrator.core.orchestrator_handler.ResponseBuilder") as rb:
            self.handler.get_slivers(token="t", slice_id=None)
        self.assertEqual([mine], rb.get_reservation_summary.call_args.kwargs["res_list"])

    def test_get_slivers_of_out_of_scope_slice_not_found(self):
        other = mock.MagicMock()
        other.get_slice_id.return_value = OUT_OF_SCOPE
        self.controller.get_reservations.return_value = [other]
        self.assert_http(NOT_FOUND, self.handler.get_slivers, token="t", slice_id=OUT_OF_SCOPE)

    def test_poa_on_out_of_scope_sliver_not_found(self):
        r = mock.MagicMock()
        r.get_slice_id.return_value = OUT_OF_SCOPE
        self.controller.get_reservations.return_value = [r]
        self.assert_http(NOT_FOUND, self.handler.poa, token="t",
                         sliver_id="0f6a6c38-6a4f-4f6e-9f3e-dddddddddddd", poa=PoaAvro(operation="cpupin"))
        self.controller.poa.assert_not_called()

    def test_get_poas_drops_out_of_scope_slices(self):
        mine, other = mock.MagicMock(), mock.MagicMock()
        mine.get_slice_id.return_value = IN_SCOPE
        other.get_slice_id.return_value = OUT_OF_SCOPE
        self.controller.get_poas.return_value = [mine, other]
        with mock.patch("fabric_cf.orchestrator.core.orchestrator_handler.ResponseBuilder") as rb:
            self.handler.get_poas(token="t")
        self.assertEqual([mine], rb.get_poa_summary.call_args.kwargs["poa_list"])

    # ---- create
    def test_create_without_new_is_forbidden(self):
        self.use_token(make_token(agent_scope={"slices": [IN_SCOPE]}))
        self.assert_http(FORBIDDEN, self.handler.create_slice, token="t", slice_name="s", slice_graph="{}",
                         ssh_key="k")
        self.controller.add_slice.assert_not_called()

    def _create_and_capture(self):
        """Run create_slice up to adding the slice, and return the slice record it built"""
        self.controller.get_slices.side_effect = None
        self.controller.get_slices.return_value = []
        self.controller.add_slice.return_value = None  # stop right after the record is built
        H = "fabric_cf.orchestrator.core.orchestrator_handler"
        with mock.patch.object(OrchestratorHandler, "_OrchestratorHandler__compute_lease_end_time",
                               return_value=(None, None)), \
                mock.patch.object(OrchestratorHandler, "_OrchestratorHandler__load_topology"), \
                mock.patch.object(OrchestratorHandler, "get_broker", return_value="broker"), \
                mock.patch(f"{H}.FimHelper"):
            with self.assertRaises(OrchestratorException):
                self.handler.create_slice(token="t", slice_name="s", slice_graph="{}", ssh_key="k")
        return self.controller.add_slice.call_args.kwargs["slice_obj"]

    def test_create_records_the_agent_jti(self):
        slice_obj = self._create_and_capture()
        self.assertEqual(JTI, slice_obj.get_config_properties()[Constants.AGENT_JTI])

    def test_create_by_a_user_records_no_agent_jti(self):
        self.use_token(make_token(actor=None))
        slice_obj = self._create_and_capture()
        self.assertNotIn(Constants.AGENT_JTI, slice_obj.get_config_properties())


if __name__ == '__main__':
    unittest.main()
