"""First fit tries each candidate worker with the sliver as it was requested.

The inventory annotates the sliver while it allocates, component by component. A worker which
fails part way must not leave its annotations behind: the next worker would take a component
which already has a node map for one it allocated itself, and the ticket would place the VM on
one worker with a component of another.
"""
import logging
import unittest
from unittest import mock

from fim.slivers.attached_components import AttachedComponentsInfo, ComponentSliver, ComponentType
from fim.slivers.network_node import NodeSliver, NodeType

from fabric_cf.actor.core.common.exceptions import BrokerException, ExceptionErrorCode
from fabric_cf.actor.core.policy.broker_simpler_units_policy import BrokerSimplerUnitsPolicy

GRAPH_ID = "cbm"


def requested_sliver() -> NodeSliver:
    sliver = NodeSliver()
    sliver.set_properties(name="vm", type=NodeType.VM, site="SITE")
    sliver.attached_components_info = AttachedComponentsInfo()
    for name, ctype in (("gpu", ComponentType.GPU), ("nvme", ComponentType.NVME)):
        component = ComponentSliver()
        component.set_properties(name=name, type=ctype)
        sliver.attached_components_info.add_device(device_info=component)
    return sliver


def component(sliver: NodeSliver, name: str) -> ComponentSliver:
    return sliver.attached_components_info.get_device(name)


class FakeInventory:
    """
    Allocates as NetworkNodeInventory does: annotates the sliver it is given as it goes, and takes
    a component which already has a node map for one it has allocated.
    """
    def __init__(self, *, has: dict):
        # worker node id -> names of the requested components that worker can serve
        self.has = has
        self.given = []

    def allocate(self, *, requested_sliver, graph_node, **kwargs):
        self.given.append(requested_sliver)
        for name in ("gpu", "nvme"):
            requested = component(requested_sliver, name)
            if name in self.has[graph_node.node_id]:
                requested.set_node_map(node_map=(GRAPH_ID, f"{graph_node.node_id}-{name}"))
            if requested.get_node_map() is None:
                raise BrokerException(error_code=ExceptionErrorCode.INSUFFICIENT_RESOURCES,
                                      msg=f"{name} not available on {graph_node.node_id}")
        requested_sliver.set_node_map(node_map=(GRAPH_ID, graph_node.node_id))
        return f"delegation-{graph_node.node_id}", requested_sliver


class FirstFitCandidateIsolationTest(unittest.TestCase):
    def setUp(self):
        self.policy = BrokerSimplerUnitsPolicy(actor=mock.MagicMock())
        self.policy.logger = logging.getLogger("test")
        self.policy.combined_broker_model_graph_id = GRAPH_ID
        self.policy.get_existing_reservations = lambda **kwargs: []
        self.policy.get_existing_components = lambda **kwargs: {}

        def graph_node(*, node_id):
            node = mock.MagicMock()
            node.node_id = node_id
            node.get_name.return_value = node_id
            return node

        self.policy.get_network_node_from_graph = graph_node

        patcher = mock.patch("fabric_cf.actor.core.policy.broker_simpler_units_policy.Maintenance")
        patcher.start().is_site_in_maintenance.return_value = (False, None)
        self.addCleanup(patcher.stop)

    def first_fit(self, *, inv: FakeInventory, sliver: NodeSliver, candidates: list):
        return self.policy._BrokerSimplerUnitsPolicy__find_first_fit(
            node_id_list=candidates, node_id_to_reservations={}, inv=inv, reservation=mock.MagicMock(),
            term=mock.MagicMock(), sliver=sliver)

    def test_component_of_a_failed_worker_is_not_carried_to_the_next(self):
        # Worker a has the GPU but not the NVMe. Worker b has only the NVMe, so it cannot serve
        # the request either; with a's GPU left on the sliver it would appear to.
        inv = FakeInventory(has={"a": {"gpu"}, "b": {"nvme"}})
        delegation_id, sliver, error_msg = self.first_fit(inv=inv, sliver=requested_sliver(), candidates=["a", "b"])
        self.assertIsNone(delegation_id)
        self.assertIn("gpu not available on b", error_msg)

    def test_worker_that_fits_is_allocated_after_one_that_failed_part_way(self):
        inv = FakeInventory(has={"a": {"gpu"}, "b": {"gpu", "nvme"}})
        delegation_id, sliver, error_msg = self.first_fit(inv=inv, sliver=requested_sliver(), candidates=["a", "b"])
        self.assertEqual("delegation-b", delegation_id)
        self.assertEqual((GRAPH_ID, "b"), sliver.get_node_map())
        self.assertEqual((GRAPH_ID, "b-gpu"), component(sliver, "gpu").get_node_map())
        self.assertEqual((GRAPH_ID, "b-nvme"), component(sliver, "nvme").get_node_map())

    def test_requested_sliver_is_left_as_requested_when_no_worker_fits(self):
        inv = FakeInventory(has={"a": {"gpu"}, "b": set()})
        requested = requested_sliver()
        delegation_id, sliver, error_msg = self.first_fit(inv=inv, sliver=requested, candidates=["a", "b"])
        self.assertIsNone(delegation_id)
        self.assertIs(requested, sliver)
        self.assertIsNone(component(requested, "gpu").get_node_map())

    def test_every_worker_is_given_its_own_copy(self):
        inv = FakeInventory(has={"a": set(), "b": set()})
        requested = requested_sliver()
        self.first_fit(inv=inv, sliver=requested, candidates=["a", "b"])
        self.assertEqual(2, len(inv.given))
        self.assertIsNot(inv.given[0], inv.given[1])
        self.assertIsNot(requested, inv.given[0])


if __name__ == "__main__":
    unittest.main()
