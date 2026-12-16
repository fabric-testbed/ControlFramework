#!/usr/bin/env python3
# MIT License
#
# Copyright (c) 2020 FABRIC Testbed
#
# Permission is hereby granted, free of charge, to any person obtaining a copy
# of this software and associated documentation files (the "Software"), to deal
# in the Software without restriction, including without limitation the rights
# to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
# copies of the Software, and to permit persons to whom the Software is
# furnished to do so, subject to the following conditions:
#
# The above copyright notice and this permission notice shall be included in all
# copies or substantial portions of the Software.
#
# THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
# IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
# FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
# AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
# LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
# OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
# SOFTWARE.
#
#
# Author: Komal Thareja (kthare10@renci.org)
"""
Inter-site link bandwidth in the resources summary: capacity is what was delegated to the
broker (as the BQM advertises it), allocated is what reservations hold, and available is
capacity minus allocated. No infrastructure (Neo4j/Postgres/Kafka) required.
"""
import unittest

from fim.graph.abc_property_graph import ABCPropertyGraph
from fim.slivers.capacities_labels import Capacities
from fim.slivers.maintenance_mode import MaintenanceInfo

from fabric_cf.actor.fim.plugins.broker.aggregate_bqm_plugin import AggregatedBQMPlugin
from fabric_cf.actor.test.unit.test_bqm_maintenance import FakeActor, FakeCbm, FakeDatabase

CAP = ABCPropertyGraph.PROP_CAPACITIES
DELEGATED = ABCPropertyGraph.PROP_CAPACITY_ALLOCATIONS


def _props(capacity=None, delegated=None) -> dict:
    props = {}
    if capacity is not None:
        props[CAP] = Capacities(bw=capacity).to_json()
    if delegated is not None:
        props[DELEGATED] = Capacities(bw=delegated).to_json()
    return props


class TestLinkBandwidthSummary(unittest.TestCase):
    summary = staticmethod(AggregatedBQMPlugin.link_bandwidth_summary)

    def test_reservations_are_subtracted_from_delegated_capacity(self):
        self.assertEqual((960, 100, 860),
                         self.summary(cbm_link_props=_props(1200, 960),
                                      occupied=Capacities(bw=100).to_json()))

    def test_no_reservations_is_zero_allocated_not_unknown(self):
        self.assertEqual((960, 0, 960), self.summary(cbm_link_props=_props(1200, 960)))

    def test_capacity_is_used_when_nothing_was_delegated(self):
        self.assertEqual((10, 2, 8),
                         self.summary(cbm_link_props=_props(10), occupied=Capacities(bw=2)))

    def test_over_allocated_link_has_nothing_available(self):
        self.assertEqual((10, 12, 0),
                         self.summary(cbm_link_props=_props(10), occupied=Capacities(bw=12)))

    def test_unadvertised_capacity_is_unknown(self):
        self.assertEqual((None, 5, None),
                         self.summary(cbm_link_props={}, occupied=Capacities(bw=5)))

    def test_occupancy_not_computed_is_unknown_not_capacity(self):
        self.assertEqual((960, None, None),
                         self.summary(cbm_link_props=_props(1200, 960), occupancy_known=False))

    def test_unreadable_occupancy_is_unknown_not_zero(self):
        self.assertEqual((960, None, None),
                         self.summary(cbm_link_props=_props(1200, 960), occupied="not json"))


class LinkCbm(FakeCbm):
    """FakeCbm with no hosts and two inter-site links."""

    def __init__(self, links: dict):
        super().__init__("CERN", {})
        self.links = links

    def get_intersite_links(self):
        return [(f"{a}-sw", name, f"{b}-sw", a, b, f"{name}-cp-a", f"{name}-cp-b")
                for name, (a, b, _) in self.links.items()]

    def get_node_properties(self, *, node_id):
        if node_id in self.links:
            props = dict(self.links[node_id][2])
            props[ABCPropertyGraph.PROP_NAME] = node_id
            props[ABCPropertyGraph.PROP_LAYER] = "L2"
            return None, props
        return None, {ABCPropertyGraph.PROP_NAME: node_id}


class TestSummaryLinks(unittest.TestCase):
    LINKS = {"atla-dall": ("ATLA", "DALL", _props(1200, 960)),
             "gatech-wash": ("GATECH", "WASH", _props(10))}
    OCCUPIED = {"atla-dall": 100}

    def _summary(self, **kwargs):
        occupied = self.OCCUPIED

        class Plugin(AggregatedBQMPlugin):
            @staticmethod
            def occupied_link_capacity(*, db, node_id, start, end):
                bw = occupied.get(node_id)
                return Capacities(bw=bw).to_json() if bw else None

        plugin = Plugin(actor=FakeActor(FakeDatabase("CERN", MaintenanceInfo())), logger=None)
        out = plugin.plug_produce_bqm_summary(cbm=LinkCbm(self.LINKS), **kwargs)
        return {link["name"]: link for link in out["links"]}

    def test_summary_links_report_delegated_capacity_minus_reservations(self):
        links = self._summary(query_level=2)
        atla = links["atla-dall"]
        self.assertEqual((960, 100, 860), (atla["bandwidth"], atla["allocated_bandwidth"],
                                            atla["available_bandwidth"]))
        gatech = links["gatech-wash"]
        self.assertEqual((10, 0, 10), (gatech["bandwidth"], gatech["allocated_bandwidth"],
                                        gatech["available_bandwidth"]))

    def test_level_zero_summary_does_not_claim_availability(self):
        atla = self._summary(query_level=0)["atla-dall"]
        self.assertEqual(960, atla["bandwidth"])
        self.assertIsNone(atla["allocated_bandwidth"])
        self.assertIsNone(atla["available_bandwidth"])


if __name__ == "__main__":
    unittest.main()
