#!/usr/bin/env python3
# MIT License
#
# Copyright (c) 2020 FABRIC Testbed
#
# Author: Komal Thareja (kthare10@renci.org)
"""
Unit tests: ActorDatabase.get_components / get_links answer a database error with an empty
dictionary and log the error.

Callers expect a dictionary back. The empty one is read by the allocation logic as "nothing in
use", so the error has to be in the log, with the node or link it was for.

The ActorDatabase is instantiated via __new__ to avoid constructing a real
PsqlDatabase (no running Postgres required); only the small surface used by the
methods under test is stubbed.
"""
import threading
import unittest
from unittest import mock

from fabric_cf.actor.core.plugins.db.actor_database import ActorDatabase
from fabric_cf.actor.core.common.exceptions import DatabaseException


class TestActorDatabaseReadErrors(unittest.TestCase):
    def _make(self):
        db = ActorDatabase.__new__(ActorDatabase)
        db.db = mock.Mock()
        db.lock = threading.Lock()
        db.logger = mock.Mock()
        return db

    def test_get_components_success_returns_dict(self):
        db = self._make()
        db.db.get_components.return_value = {}
        self.assertEqual(db.get_components(node_id="n", states=[1], rsv_type=["t"]), {})

    def test_get_links_success_returns_dict(self):
        db = self._make()
        db.db.get_links.return_value = {"n": 10}
        self.assertEqual(db.get_links(node_id="n", states=[1], rsv_type=["t"]), {"n": 10})

    def logged(self, db) -> str:
        return " ".join(str(call.args[0]) for call in db.logger.error.call_args_list)

    def test_get_components_returns_an_empty_dictionary_on_a_database_error(self):
        db = self._make()
        db.db.get_components.side_effect = DatabaseException("postgres down")
        self.assertEqual({}, db.get_components(node_id="n", states=[1], rsv_type=["t"]))

    def test_get_links_returns_an_empty_dictionary_on_a_database_error(self):
        db = self._make()
        db.db.get_links.side_effect = DatabaseException("postgres down")
        self.assertEqual({}, db.get_links(node_id="n", states=[1], rsv_type=["t"]))

    def test_get_components_returns_an_empty_dictionary_on_a_driver_error(self):
        db = self._make()
        db.db.get_components.side_effect = RuntimeError("connection reset")
        self.assertEqual({}, db.get_components(node_id="n", states=[1], rsv_type=["t"]))

    def test_get_components_logs_the_error_and_the_node(self):
        db = self._make()
        db.db.get_components.side_effect = DatabaseException("postgres down")
        db.get_components(node_id="node-7", states=[1], rsv_type=["t"])
        self.assertIn("postgres down", self.logged(db))
        self.assertIn("node-7", self.logged(db))

    def test_get_links_logs_the_error_and_the_link(self):
        db = self._make()
        db.db.get_links.side_effect = DatabaseException("postgres down")
        db.get_links(node_id="link-3", states=[1], rsv_type=["t"])
        self.assertIn("postgres down", self.logged(db))
        self.assertIn("link-3", self.logged(db))

    def test_result_can_be_used_as_the_callers_use_it(self):
        # The allocation code calls .get() and .keys() on the result without a None check
        db = self._make()
        db.db.get_components.side_effect = DatabaseException("postgres down")
        result = db.get_components(node_id="n", states=[1], rsv_type=["t"])
        self.assertIsNone(result.get("n"))
        self.assertEqual([], list(result.keys()))


if __name__ == "__main__":
    unittest.main()
