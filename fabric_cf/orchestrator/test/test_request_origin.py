"""
Unit tests: requests are counted by client and actor, and a new slice records both.

client comes from headers the client declares (X-LoomAI-Version, User-Agent fabrictestbed/<v>);
actor is "agent" only for an agent token, "agent-declared" when only X-LoomAI-Actor says agent.
These tests need no Kafka/Postgres/Neo4j.
"""
import base64
import json
import logging
import unittest
from unittest import mock

import prometheus_client
from flask import Flask

from fabric_cf.actor.core.common.constants import Constants
from fabric_cf.orchestrator.core.exceptions import OrchestratorException
from fabric_cf.orchestrator.core.orchestrator_handler import OrchestratorHandler
from fabric_cf.orchestrator.swagger_server import received_counter
from fabric_cf.orchestrator.swagger_server.request_origin import origin_from_headers, request_origin, \
    RequestOrigin, actor_for_token
from fabric_cf.orchestrator.test.test_agent_scope import make_token


def bearer(claims: dict) -> str:
    def b64(d):
        return base64.urlsafe_b64encode(json.dumps(d).encode()).decode().rstrip("=")
    return f"Bearer {b64({'alg': 'RS256'})}.{b64(claims)}.sig"


class OriginFromHeadersTest(unittest.TestCase):
    def test_loomai(self):
        o = origin_from_headers({"X-LoomAI-Version": "0.10.1", "User-Agent": "fabrictestbed/2.0.13"})
        self.assertEqual(RequestOrigin("loomai", "0.10.1", "user"), o)

    def test_fabrictestbed(self):
        o = origin_from_headers({"User-Agent": "fabrictestbed/2.0.13"})
        self.assertEqual(RequestOrigin("fabrictestbed", "2.0.13", "user"), o)

    def test_other(self):
        self.assertEqual(RequestOrigin(), origin_from_headers({"User-Agent": "curl/8.0"}))
        self.assertEqual(RequestOrigin(), origin_from_headers({}))

    def test_agent_token(self):
        o = origin_from_headers({"Authorization": bearer({"actor": "agent"})})
        self.assertEqual("agent", o.actor)

    def test_agent_header_only(self):
        o = origin_from_headers({"X-LoomAI-Actor": "Agent", "Authorization": bearer({"sub": "x"})})
        self.assertEqual("agent-declared", o.actor)

    def test_unreadable_token_is_a_user(self):
        for auth in ("Bearer not-a-jwt", "Bearer a.%%%.c", "Basic abc", None):
            self.assertEqual("user", origin_from_headers({"Authorization": auth}).actor, auth)

    def test_odd_version_is_not_recorded(self):
        for v in ("", " ", "x" * 40, "1.0; DROP", "../1"):
            self.assertIsNone(origin_from_headers({"X-LoomAI-Version": v}).client_version, v)
            self.assertEqual("loomai", origin_from_headers({"X-LoomAI-Version": v}).client)

    def test_outside_a_request(self):
        self.assertEqual(RequestOrigin(), request_origin())

    def test_actor_for_verified_token(self):
        declared = RequestOrigin(actor="agent-declared")
        self.assertEqual("agent", actor_for_token(is_agent=True, origin=RequestOrigin()))
        self.assertEqual("agent-declared", actor_for_token(is_agent=False, origin=declared))
        # An actor claim read without verification does not make a user token an agent token
        self.assertEqual("agent-declared", actor_for_token(is_agent=False, origin=RequestOrigin(actor="agent")))
        self.assertEqual("user", actor_for_token(is_agent=False, origin=RequestOrigin()))


class CounterLabelsTest(unittest.TestCase):
    @staticmethod
    def value(**labels):
        return prometheus_client.REGISTRY.get_sample_value("Requests_Received_total", labels) or 0

    def test_counted_by_client_and_actor(self):
        labels = dict(method="GET", endpoint="/test-origin", client="loomai", actor="agent")
        before = self.value(**labels)
        headers = {"X-LoomAI-Version": "0.10.1", "Authorization": bearer({"actor": "agent"})}
        with Flask(__name__).test_request_context("/slices", headers=headers):
            received_counter.labels("GET", "/test-origin").inc()
        self.assertEqual(before + 1, self.value(**labels))

    def test_outside_a_request_counts_as_other_user(self):
        labels = dict(method="GET", endpoint="/test-origin-none", client="other", actor="user")
        before = self.value(**labels)
        received_counter.labels("GET", "/test-origin-none").inc()
        self.assertEqual(before + 1, self.value(**labels))


class CreateRecordsOriginTest(unittest.TestCase):
    def setUp(self):
        self.handler = OrchestratorHandler.__new__(OrchestratorHandler)
        self.handler.logger = logging.getLogger(self.__class__.__name__)
        self.controller = mock.MagicMock()
        self.controller.get_last_error.return_value = None
        self.controller.get_slices.return_value = []
        self.controller.add_slice.return_value = None  # stop right after the record is built
        self.handler.controller_state = mock.MagicMock()
        self.handler.controller_state.get_management_actor.return_value = self.controller

    def create(self, token, origin):
        H = "fabric_cf.orchestrator.core.orchestrator_handler"
        with mock.patch("fabric_cf.actor.security.access_checker.AccessChecker.validate_and_decode_token",
                        return_value=token), \
                mock.patch.object(OrchestratorHandler, "_OrchestratorHandler__authorize_request",
                                  return_value=token), \
                mock.patch.object(OrchestratorHandler, "_OrchestratorHandler__compute_lease_end_time",
                                  return_value=(None, None)), \
                mock.patch.object(OrchestratorHandler, "_OrchestratorHandler__load_topology"), \
                mock.patch.object(OrchestratorHandler, "get_broker", return_value="broker"), \
                mock.patch(f"{H}.FimHelper"):
            with self.assertRaises(OrchestratorException):
                self.handler.create_slice(token="t", slice_name="s", slice_graph="{}", ssh_key="k", origin=origin)
        return self.controller.add_slice.call_args.kwargs["slice_obj"].get_config_properties()

    def test_loomai_agent(self):
        props = self.create(make_token(agent_scope={"slices": ["new"]}), RequestOrigin("loomai", "0.10.1", "agent"))
        self.assertEqual(("loomai", "0.10.1", "agent"), (props[Constants.SLICE_CLIENT],
                                                          props[Constants.SLICE_CLIENT_VERSION],
                                                          props[Constants.SLICE_ACTOR]))

    def test_user_via_fablib_with_declared_agent(self):
        props = self.create(make_token(actor=None), RequestOrigin("fabrictestbed", "2.0.13", "agent-declared"))
        self.assertEqual(("fabrictestbed", "agent-declared"), (props[Constants.SLICE_CLIENT],
                                                               props[Constants.SLICE_ACTOR]))

    def test_no_origin(self):
        props = self.create(make_token(actor=None), None)
        self.assertEqual(("other", "user"), (props[Constants.SLICE_CLIENT], props[Constants.SLICE_ACTOR]))
        self.assertNotIn(Constants.SLICE_CLIENT_VERSION, props)


if __name__ == '__main__':
    unittest.main()


class OpIdTest(unittest.TestCase):
    def test_op_id_is_read_when_plain(self):
        op = "3f2b1c9e-8a7d-4e6f-9b0a-1c2d3e4f5a6b"
        self.assertEqual(op, origin_from_headers({"X-LoomAI-Op-Id": op}).op_id)
        self.assertEqual("tool:42", origin_from_headers({"X-LoomAI-Op-Id": " tool:42 "}).op_id)

    def test_odd_op_ids_are_dropped(self):
        for bad in ("", " ", "x" * 65, "a b", "a\nb", "-leading", "id;drop"):
            self.assertIsNone(origin_from_headers({"X-LoomAI-Op-Id": bad}).op_id, repr(bad))
        self.assertIsNone(origin_from_headers({}).op_id)


class RequestLogTest(unittest.TestCase):
    def setUp(self):
        from fabric_cf.orchestrator.swagger_server.request_origin import install_request_log
        self.app = Flask(__name__)

        @self.app.route("/slices")
        def slices():
            return "[]"
        self.logger = logging.getLogger("test-request-log")
        self.logger.setLevel(logging.DEBUG)
        install_request_log(self.app, self.logger)
        self.client = self.app.test_client()

    def test_request_with_op_id_is_logged_and_echoed(self):
        headers = {"X-LoomAI-Op-Id": "op-123", "X-LoomAI-Version": "0.10.1",
                   "Authorization": bearer({"actor": "agent"})}
        with self.assertLogs(self.logger, level="INFO") as logs:
            resp = self.client.get("/slices", headers=headers)
        self.assertEqual("op-123", resp.headers.get("X-LoomAI-Op-Id"))
        self.assertIn("request op_id=op-123 actor=agent client=loomai method=GET path=/slices status=200",
                      logs.output[0])

    def test_request_without_op_id_is_debug_only(self):
        with self.assertLogs(self.logger, level="DEBUG") as logs:
            resp = self.client.get("/slices")
        self.assertNotIn("X-LoomAI-Op-Id", resp.headers)
        self.assertTrue(all(r.startswith("DEBUG") for r in logs.output))
        self.assertIn("op_id=-", logs.output[0])
