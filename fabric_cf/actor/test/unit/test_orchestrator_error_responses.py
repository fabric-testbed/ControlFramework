"""What the orchestrator tells a client about an error.

An unexpected exception may name hosts, graph ids or code. Its text stays in the log; the client
gets a reference to the log entry. Errors the user can act on are reported as bad requests with
their message. No error text is sent in a response header.
"""
import json
import logging
import unittest
from datetime import datetime, timedelta, timezone
from http.client import BAD_REQUEST, FORBIDDEN, NOT_FOUND, UNAUTHORIZED
from unittest import mock

from flask import Flask

from fim.user.model_element import TopologyException

from fabric_cf.actor.security.fabric_token import TokenException
from fabric_cf.orchestrator.core.exceptions import OrchestratorException
from fabric_cf.orchestrator.core.orchestrator_handler import OrchestratorHandler
from fabric_cf.orchestrator.swagger_server.response import utils
from fabric_cf.orchestrator.swagger_server.response.cors_response import cors_200_no_content

SECRET = "Couldn't connect to neo4j-internal.example.org:7687"


class ErrorResponseTest(unittest.TestCase):
    def setUp(self):
        context = Flask(__name__).test_request_context("/slices", headers={"Origin": "https://portal"})
        context.push()
        self.addCleanup(context.pop)
        self.logger = logging.getLogger("test-orchestrator-errors")
        patcher = mock.patch.object(utils, "_logger", return_value=self.logger)
        patcher.start()
        self.addCleanup(patcher.stop)

    @staticmethod
    def details(response) -> str:
        return json.loads(response.get_data(as_text=True))["errors"][0]["details"]

    def test_unexpected_error_is_not_sent_to_the_client(self):
        with self.assertLogs(self.logger, level="ERROR"):
            response = utils.cors_error_response(error=RuntimeError(SECRET))
        self.assertEqual(500, response.status_code)
        self.assertNotIn("neo4j", response.get_data(as_text=True))
        self.assertNotIn("neo4j", str(response.headers))

    def test_unexpected_error_is_logged_under_the_reference_given_to_the_client(self):
        with self.assertLogs(self.logger, level="ERROR") as logs:
            response = utils.cors_error_response(error=RuntimeError(SECRET))
        details = self.details(response)
        self.assertTrue(details.startswith("Internal server error. Reference: "))
        reference = details.rsplit(" ", 1)[1]
        self.assertEqual(12, len(reference))
        self.assertIn(reference, logs.output[0])
        self.assertIn(SECRET, logs.output[0])
        self.assertIn("RuntimeError", logs.output[0])

    def test_every_unexpected_error_gets_its_own_reference(self):
        with self.assertLogs(self.logger, level="ERROR"):
            first = self.details(utils.cors_error_response(error=RuntimeError("a")))
            second = self.details(utils.cors_error_response(error=RuntimeError("a")))
        self.assertNotEqual(first, second)

    def test_message_written_for_the_client_is_passed_on(self):
        for code in (BAD_REQUEST, UNAUTHORIZED, FORBIDDEN, NOT_FOUND, 500):
            response = utils.cors_error_response(
                error=OrchestratorException(message="Slice s1 already exists", http_error_code=code))
            self.assertEqual(code, response.status_code)
            self.assertEqual("Slice s1 already exists", self.details(response))

    def test_rejected_token_is_unauthorized(self):
        for message in ("Unauthorized: Token: 5d31 is revoked!",
                        "Unable to validate provided token: ValidateCode.INVALID/Signature has expired"):
            response = utils.cors_error_response(error=TokenException(message))
            self.assertEqual(UNAUTHORIZED, response.status_code)
            self.assertEqual(message, self.details(response))

    def test_error_text_is_not_sent_in_a_header(self):
        responses = [utils.cors_error_response(error=OrchestratorException(message="not found",
                                                                           http_error_code=NOT_FOUND)),
                     utils.cors_error_response(error=OrchestratorException(message="bad",
                                                                           http_error_code=BAD_REQUEST)),
                     cors_200_no_content(details="deleted")]
        for response in responses:
            self.assertNotIn("X-Error", response.headers)
            self.assertNotIn("X-Error", response.headers["Access-Control-Expose-Headers"])


class UserErrorsAreBadRequestsTest(unittest.TestCase):
    def setUp(self):
        self.handler = OrchestratorHandler.__new__(OrchestratorHandler)
        self.handler.logger = logging.getLogger(self.__class__.__name__)

    def assert_bad_request(self, fn, *args, **kwargs) -> str:
        with self.assertRaises(OrchestratorException) as ctx:
            fn(*args, **kwargs)
        self.assertEqual(BAD_REQUEST, ctx.exception.get_http_error_code())
        return str(ctx.exception)

    def test_lease_end_time_in_the_past(self):
        message = self.assert_bad_request(
            self.handler._OrchestratorHandler__compute_lease_end_time,
            lease_end_time=datetime.now(timezone.utc) - timedelta(hours=1))
        self.assertEqual("Requested lease end time is in the past.", message)

    def test_slice_graph_that_cannot_be_read(self):
        # FIM's message names the temporary file it read the graph from
        message = self.assert_bad_request(self.handler._OrchestratorHandler__load_topology,
                                          slice_graph="this is not a graph")
        self.assertEqual("Invalid slice graph: the graph could not be read", message)

    def test_slice_graph_that_fails_validation_says_why_and_is_cleaned_up(self):
        with mock.patch("fabric_cf.orchestrator.core.orchestrator_handler.ExperimentTopology") as topology_class:
            topology = topology_class.return_value
            topology.validate.side_effect = TopologyException("node n1 has no site")
            message = self.assert_bad_request(self.handler._OrchestratorHandler__load_topology,
                                              slice_graph="graph")
        self.assertEqual("Invalid slice graph: node n1 has no site", message)
        topology.graph_model.delete_graph.assert_called_once()

    def test_unexpected_failure_while_loading_the_graph_is_not_passed_on(self):
        # Not about the user's graph: it must reach the client as an internal error, not as a 400
        with mock.patch("fabric_cf.orchestrator.core.orchestrator_handler.ExperimentTopology") as topology_class:
            topology = topology_class.return_value
            topology.validate.side_effect = RuntimeError(SECRET)
            with self.assertRaises(RuntimeError):
                self.handler._OrchestratorHandler__load_topology(slice_graph="graph")
        topology.graph_model.delete_graph.assert_called_once()

    def test_valid_slice_graph_is_returned(self):
        with mock.patch("fabric_cf.orchestrator.core.orchestrator_handler.ExperimentTopology") as topology_class:
            topology = self.handler._OrchestratorHandler__load_topology(slice_graph="graph")
        self.assertIs(topology_class.return_value, topology)
        topology.validate.assert_called_once()
        topology.graph_model.delete_graph.assert_not_called()


if __name__ == "__main__":
    unittest.main()
