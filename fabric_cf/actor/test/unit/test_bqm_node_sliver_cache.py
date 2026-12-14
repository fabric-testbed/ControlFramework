"""
The broker builds the CBM node slivers once and reuses them across BQM queries.

On production every BQM query spent ~8 s of its 13-19 s rebuilding the deep sliver of each of ~300
CBM nodes from Neo4j, although they change only when a delegation is merged or unmerged. The broker
now caches them on the policy and drops the cache whenever the query CBM is replaced or a merge or
unmerge runs, however it ends. Capacity in use and maintenance are still read on every query.
"""
import pickle
import threading
import unittest
from unittest import mock

from fim.slivers.capacities_labels import Capacities
from fim.slivers.maintenance_mode import MaintenanceInfo

from fabric_cf.actor.core.common.constants import Constants
from fabric_cf.actor.core.policy.broker_simpler_units_policy import BrokerSimplerUnitsPolicy
from fabric_cf.actor.fim.plugins.broker.aggregate_bqm_plugin import AggregatedBQMPlugin
from fabric_cf.actor.test.unit.test_bqm_maintenance import FakeActor, FakeCbm, FakeDatabase

SITE = "CERN"
WORKERS = {"cern-w1.fabric-testbed.net": (128, 96),
           "cern-w2.fabric-testbed.net": (64, 4)}


class CountingCbm(FakeCbm):
    def __init__(self, on_build=None):
        super().__init__(SITE, WORKERS)
        self.builds = 0
        self.on_build = on_build

    def build_deep_node_sliver(self, *, node_id):
        self.builds += 1
        if self.on_build is not None:
            self.on_build()
        return super().build_deep_node_sliver(node_id=node_id)


class Plugin(AggregatedBQMPlugin):
    @staticmethod
    def occupied_node_capacity(*, db, node_id, start, end):
        _, allocated = WORKERS[node_id]
        return Capacities(core=allocated), {}


def plugin() -> Plugin:
    info = MaintenanceInfo()
    info.finalize()
    return Plugin(actor=FakeActor(FakeDatabase(SITE, info)), logger=None)


class PluginNodeSliversTest(unittest.TestCase):
    def test_given_slivers_are_used_instead_of_the_cbm(self):
        cbm = CountingCbm()
        expected = plugin().plug_produce_bqm_summary(cbm=cbm, query_level=2)
        self.assertEqual(len(WORKERS), cbm.builds)

        node_slivers = AggregatedBQMPlugin.build_node_slivers(cbm=cbm)
        cbm.builds = 0
        out = plugin().plug_produce_bqm_summary(cbm=cbm, query_level=2, node_slivers=node_slivers)
        self.assertEqual(0, cbm.builds)
        self.assertEqual(expected, out)

        plugin().plug_produce_bqm(cbm=cbm, query_level=2, node_slivers=node_slivers)
        self.assertEqual(0, cbm.builds)

    def test_queries_do_not_change_the_shared_slivers(self):
        node_slivers = AggregatedBQMPlugin.build_node_slivers(cbm=CountingCbm())
        before = pickle.dumps(node_slivers)
        for level in (1, 2):
            plugin().plug_produce_bqm_summary(cbm=CountingCbm(), query_level=level, node_slivers=node_slivers)
            plugin().plug_produce_bqm(cbm=CountingCbm(), query_level=level, node_slivers=node_slivers)
        self.assertEqual(before, pickle.dumps(node_slivers))


class PolicyNodeSliverCacheTest(unittest.TestCase):
    def policy(self, cbm) -> BrokerSimplerUnitsPolicy:
        policy = BrokerSimplerUnitsPolicy.__new__(BrokerSimplerUnitsPolicy)
        policy.logger = mock.MagicMock()
        policy.actor = mock.MagicMock()
        policy.query_cbm = cbm
        return policy

    def test_slivers_are_built_once_across_queries(self):
        cbm = CountingCbm()
        policy = self.policy(cbm)
        first = policy.query_node_slivers()
        self.assertIs(first, policy.query_node_slivers())
        self.assertEqual(len(WORKERS), cbm.builds)

    def test_replacing_the_query_cbm_drops_the_cache(self):
        policy = self.policy(CountingCbm())
        policy.query_node_slivers()
        new_cbm = CountingCbm()
        policy.query_cbm = new_cbm
        policy.query_node_slivers()
        self.assertEqual(len(WORKERS), new_cbm.builds)

    def test_invalidate_drops_the_cache(self):
        cbm = CountingCbm()
        policy = self.policy(cbm)
        policy.query_node_slivers()
        policy.invalidate_node_slivers()
        policy.query_node_slivers()
        self.assertEqual(2 * len(WORKERS), cbm.builds)

    def test_no_query_cbm_gives_no_slivers(self):
        self.assertIsNone(self.policy(None).query_node_slivers())

    def test_build_overtaken_by_a_cbm_change_is_not_kept(self):
        holder = {}
        cbm = CountingCbm(on_build=lambda: holder["policy"].invalidate_node_slivers())
        policy = self.policy(cbm)
        holder["policy"] = policy
        self.assertEqual(len(WORKERS), len(policy.query_node_slivers()))
        cbm.on_build = None
        policy.query_node_slivers()
        self.assertEqual(2 * len(WORKERS), cbm.builds)

    def test_failed_merge_and_unmerge_drop_the_cache(self):
        for method, kwargs in (("merge_adm", {"adm_graph": mock.MagicMock()}),
                               ("unmerge_adm", {"graph_id": "g"})):
            with self.subTest(method):
                cbm = CountingCbm()
                policy = self.policy(cbm)
                policy.combined_broker_model = mock.MagicMock()
                getattr(policy.combined_broker_model, method).side_effect = RuntimeError("neo4j down")
                policy.query_node_slivers()
                with self.assertRaises(RuntimeError):
                    getattr(policy, method)(**kwargs)
                policy.query_node_slivers()
                self.assertEqual(2 * len(WORKERS), cbm.builds)

    def test_summary_and_bqm_queries_share_the_cached_slivers(self):
        cbm = CountingCbm()
        policy = self.policy(cbm)
        policy.actor = plugin().actor
        with mock.patch.object(AggregatedBQMPlugin, "occupied_node_capacity",
                               staticmethod(Plugin.occupied_node_capacity)):
            for level in ("1", "2"):
                result = policy.query(p={Constants.QUERY_ACTION: Constants.QUERY_ACTION_DISCOVER_BQM_SUMMARY,
                                         Constants.QUERY_DETAIL_LEVEL: level})
                self.assertEqual("True", result[Constants.QUERY_RESPONSE_STATUS])
        self.assertEqual(len(WORKERS), cbm.builds)

        cbm.get_bqm = mock.MagicMock()
        policy.query(p={Constants.QUERY_ACTION: Constants.QUERY_ACTION_DISCOVER_BQM,
                        Constants.QUERY_DETAIL_LEVEL: "2"})
        self.assertIs(policy.query_node_slivers(), cbm.get_bqm.call_args.kwargs["node_slivers"])
        self.assertEqual(len(WORKERS), cbm.builds)

    def test_full_cbm_query_does_not_build_slivers(self):
        cbm = CountingCbm()
        cbm.get_bqm = mock.MagicMock()
        policy = self.policy(cbm)
        policy.query(p={Constants.QUERY_ACTION: Constants.QUERY_ACTION_DISCOVER_BQM,
                        Constants.QUERY_DETAIL_LEVEL: "3"})
        self.assertIsNone(cbm.get_bqm.call_args.kwargs["node_slivers"])
        self.assertEqual(0, cbm.builds)

    def test_pickled_state_leaves_out_the_cache(self):
        policy = self.policy(CountingCbm())
        policy.query_node_slivers()
        # attributes __getstate__ drops, normally set by __init__ and the actor
        for k in ("clock", "initialized", "delegations", "combined_broker_model", "abqm", "lock", "abqm_lock",
                  "calendar", "last_allocation", "allocation_horizon", "ready", "queue", "pluggable_registry"):
            setattr(policy, k, None)
        state = policy.__getstate__()
        for k in ("_query_cbm", "_node_slivers", "_node_sliver_generation", "_node_sliver_lock"):
            self.assertNotIn(k, state)

        restored = BrokerSimplerUnitsPolicy.__new__(BrokerSimplerUnitsPolicy)
        restored.__setstate__(state)
        self.assertIsNone(restored.query_cbm)
        self.assertIsNone(restored.query_node_slivers())
        self.assertIsInstance(restored._node_sliver_lock, type(threading.Lock()))

if __name__ == "__main__":
    unittest.main()
