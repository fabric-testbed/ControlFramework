"""
The broker logs one INFO line per query with the time it took and where it went.

On production a BQM query takes 13-38 s on the broker's message thread, which holds up every other
message to the broker meanwhile, and the INFO logs say nothing about where the time goes. The query
now logs the total and the phases: listing and building the CBM nodes, the per-host capacity, link and
VLAN lookups, the reservation reads and unpickling under them, and serialization.
"""
import time
import unittest
from unittest import mock

from fabric_cf.actor.core.common.constants import Constants
from fabric_cf.actor.core.common.exceptions import BrokerException
from fabric_cf.actor.core.plugins.db.actor_database import ActorDatabase
from fabric_cf.actor.core.policy.broker_simpler_units_policy import BrokerSimplerUnitsPolicy
from fabric_cf.actor.core.util.phase_timer import PhaseTimer
from fabric_cf.actor.fim.plugins.broker.aggregate_bqm_plugin import AggregatedBQMPlugin
from fabric_cf.actor.test.unit.test_bqm_maintenance import FakeActor, FakeCbm, FakeDatabase
from fim.slivers.capacities_labels import Capacities
from fim.slivers.maintenance_mode import MaintenanceInfo


class PhaseTimerTest(unittest.TestCase):
    def test_phase_is_a_no_op_without_collect(self):
        with PhaseTimer.phase("x"):
            pass
        PhaseTimer.add_items("x", 3)

        @PhaseTimer.timed("y")
        def f():
            return 7
        self.assertEqual(7, f())

    def test_collects_time_calls_and_items(self):
        @PhaseTimer.timed("lookup")
        def lookup():
            time.sleep(0.01)
            return "v"

        with PhaseTimer.collect() as timings:
            self.assertEqual("v", lookup())
            lookup()
            with PhaseTimer.phase("read"):
                with PhaseTimer.phase("inner"):
                    pass
            PhaseTimer.add_items("read", 5)
        self.assertEqual(2, timings["lookup"][1])
        self.assertGreaterEqual(timings["lookup"][0], 0.02)
        self.assertEqual([1, 5], timings["read"][1:])
        self.assertEqual(1, timings["inner"][1])
        # Collection ends with the block
        with PhaseTimer.phase("after"):
            pass
        self.assertNotIn("after", timings)

    def test_phase_is_timed_when_it_raises(self):
        with PhaseTimer.collect() as timings:
            with self.assertRaises(ValueError):
                with PhaseTimer.phase("boom"):
                    raise ValueError()
        self.assertEqual(1, timings["boom"][1])

    def test_nested_collect_restores_the_outer_one(self):
        with PhaseTimer.collect() as outer:
            with PhaseTimer.collect() as inner:
                with PhaseTimer.phase("a"):
                    pass
            with PhaseTimer.phase("b"):
                pass
        self.assertEqual(["a"], list(inner))
        self.assertEqual(["b"], list(outer))

    def test_start_stop_times_a_stretch_of_code(self):
        with PhaseTimer.collect() as timings:
            watch = PhaseTimer.start("stretch")
            time.sleep(0.01)
            watch.stop()
            watch.stop()  # a second stop does not count twice
        self.assertEqual(1, timings["stretch"][1])
        self.assertGreaterEqual(timings["stretch"][0], 0.01)

    def test_start_is_a_no_op_without_collect(self):
        PhaseTimer.start("x").stop()
        with PhaseTimer.collect() as timings:
            pass
        self.assertEqual({}, timings)

    def test_format_lists_the_slowest_first(self):
        text = PhaseTimer.format({"fast": [0.001, 4, 0], "slow": [2.5, 1, 120]})
        self.assertEqual("slow=2.500s/1/120 fast=0.001s/4", text)


class ReservationReadPhasesTest(unittest.TestCase):
    def test_db_read_and_unpickle_are_timed_apart(self):
        db = ActorDatabase.__new__(ActorDatabase)
        db.logger = mock.MagicMock()
        db.lock = mock.MagicMock()
        db.lock.locked.return_value = False
        db.db = mock.MagicMock()
        db.db.get_reservations.return_value = [{"r": 1}, {"r": 2}, {"r": 3}]
        db._load_reservations_from_db = mock.MagicMock(return_value=["a", "b", "c"])

        with PhaseTimer.collect() as timings:
            result = db.get_reservations(graph_node_id="node")
        self.assertEqual(["a", "b", "c"], result)
        self.assertEqual(1, timings["reservations_db_read"][1])
        self.assertEqual([1, 3], timings["reservations_unpickle"][1:])


class FullModelPhasesTest(unittest.TestCase):
    """
    On production about 18 s of a level-1 query and 24 s of a level-2 query were outside every timed
    phase. The full model's per-site, intersite-link and facility sections, the CBM queries in them and
    the additions to the aggregated graph are now timed too.
    """
    def setUp(self):
        info = MaintenanceInfo()
        info.finalize()

        class Plugin(AggregatedBQMPlugin):
            @staticmethod
            def occupied_node_capacity(*, db, node_id, start, end):
                return Capacities(core=1), {}

        self.plugin = Plugin(actor=FakeActor(FakeDatabase("SITE", info)), logger=None)
        self.cbm = FakeCbm("SITE", {"w1": (32, 0), "w2": (32, 0)})

    def test_sections_and_graph_additions_are_timed(self):
        for level in (1, 2):
            with self.subTest(level=level):
                with PhaseTimer.collect() as timings:
                    abqm = self.plugin.plug_produce_bqm(cbm=self.cbm, query_level=level)
                for name in ("bqm_sites", "bqm_intersite_links", "bqm_facilities", "site_maintenance_info",
                             "cbm_queries", "abqm_add_node", "abqm_add_link"):
                    self.assertIn(name, timings)
                self.assertEqual(1, timings["bqm_sites"][1])
                # The wrapped additions still build the graph
                self.assertTrue(abqm.get_all_nodes_by_class(label="CompositeNode"))

    def test_graph_additions_are_only_wrapped_on_this_graph(self):
        with PhaseTimer.collect():
            abqm = self.plugin.plug_produce_bqm(cbm=self.cbm, query_level=1)
        self.assertNotIn("add_node", type(abqm).__dict__)
        self.assertIn("add_node", vars(abqm))


class BrokerQueryTimingTest(unittest.TestCase):
    def policy(self):
        policy = BrokerSimplerUnitsPolicy.__new__(BrokerSimplerUnitsPolicy)
        policy.logger = mock.MagicMock()
        policy.query_cbm = mock.MagicMock()
        return policy

    @staticmethod
    def query_line(policy) -> str:
        lines = [c.args[0] for c in policy.logger.info.call_args_list if c.args[0].startswith("Query action=")]
        assert len(lines) == 1, lines
        return lines[0]

    def test_bqm_query_logs_total_and_phases(self):
        policy = self.policy()
        graph = mock.MagicMock()
        graph.serialize_graph.return_value = "x" * 42

        def get_bqm(**kwargs):
            # Stands in for the plugin's work, which runs on the same thread
            with PhaseTimer.phase("cbm_deep_node_sliver"):
                time.sleep(0.01)
            return graph

        policy.query_cbm.get_bqm.side_effect = get_bqm
        result = policy.query(p={Constants.QUERY_ACTION: Constants.QUERY_ACTION_DISCOVER_BQM,
                                 Constants.QUERY_DETAIL_LEVEL: "1",
                                 Constants.BROKER_QUERY_MODEL_FORMAT: "2"})
        self.assertEqual("True", result[Constants.QUERY_RESPONSE_STATUS])
        line = self.query_line(policy)
        self.assertIn("action=discover.bqm level=1 format=2", line)
        self.assertIn("status=True bytes=42", line)
        self.assertIn("elapsed=", line)
        self.assertIn("cbm_deep_node_sliver=", line)
        self.assertIn("serialize=", line)
        # The slowest phase comes first
        self.assertLess(line.index("cbm_deep_node_sliver="), line.index("serialize="))

    def test_failed_bqm_is_logged_with_its_status(self):
        policy = self.policy()
        policy.query_cbm.get_bqm.side_effect = RuntimeError("neo4j down")
        result = policy.query(p={Constants.QUERY_ACTION: Constants.QUERY_ACTION_DISCOVER_BQM,
                                 Constants.QUERY_DETAIL_LEVEL: "2"})
        self.assertEqual("False", result[Constants.QUERY_RESPONSE_STATUS])
        self.assertIn("status=False bytes=0", self.query_line(policy))

    def test_rejected_query_is_logged_and_still_raises(self):
        policy = self.policy()
        with self.assertRaises(BrokerException):
            policy.query(p={Constants.QUERY_ACTION: "something.else"})
        self.assertIn("status=Exception", self.query_line(policy))


if __name__ == "__main__":
    unittest.main()
