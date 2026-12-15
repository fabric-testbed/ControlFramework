"""
An allocated component's labels are a copy of its label allocations, not the same lists.

Labels.update copies attributes by reference, so the broker's allocation left a GPU's or SmartNIC's
labels.bdf / numa as the very lists in label_allocations. Pickle kept them one list: the AM's
vm_handler appends the PCI addresses it discovers to label_allocations.bdf, and they appeared in
labels.bdf as well, which the AM records as the component's devices and compares in its conflict
check. JSON keeps them apart, as they now are from the start.

No infrastructure (Neo4j/Postgres/Kafka) required.
"""
import logging
import unittest

from fim.slivers.attached_components import ComponentSliver, ComponentType
from fim.slivers.capacities_labels import Capacities, Labels
from fim.slivers.delegations import Delegation, Delegations, DelegationType

from fabric_cf.actor.core.policy.network_node_inventory import NetworkNodeInventory
from fabric_cf.actor.core.util.json_codec import JsonCodec
from fabric_cf.actor.test.unit.json_round_trip import sharing


def delegations(details, atype: DelegationType) -> Delegations:
    delegation = Delegation(atype=atype, delegation_id="del1")
    delegation.set_details(details)
    result = Delegations(atype=atype)
    result.add_delegations(delegation)
    return result


def available_gpu() -> ComponentSliver:
    c = ComponentSliver()
    c.set_type(ComponentType.GPU)
    c.set_name(resource_name="renc-w1-gpu1")
    c.set_model(resource_model="RTX6000")
    c.node_id = "gpu1-id"
    c.set_capacity_delegations(delegations(Capacities(unit=1), DelegationType.CAPACITY))
    c.set_label_delegations(delegations(Labels(bdf=["0000:25:00.0", "0000:25:00.1"], numa=["0", "0"]),
                                        DelegationType.LABEL))
    return c


def requested_gpu() -> ComponentSliver:
    c = ComponentSliver()
    c.set_type(ComponentType.GPU)
    c.set_name(resource_name="gpu1")
    c.set_model(resource_model="RTX6000")
    return c


class ComponentLabelCopiesTest(unittest.TestCase):
    logger = logging.getLogger("test-component-label-copies")

    def allocate(self) -> ComponentSliver:
        return NetworkNodeInventory._NetworkNodeInventory__check_component_labels_and_capacities(
            available=available_gpu(), graph_id="graph", requested=requested_gpu(), logger=self.logger)

    def test_labels_are_a_copy_of_the_allocation(self):
        gpu = self.allocate()
        self.assertEqual(["0000:25:00.0", "0000:25:00.1"], gpu.labels.bdf)
        self.assertEqual(gpu.label_allocations.bdf, gpu.labels.bdf)
        self.assertIsNot(gpu.label_allocations.bdf, gpu.labels.bdf)
        self.assertIsNot(gpu.label_allocations.numa, gpu.labels.numa)

    def test_addresses_the_am_adds_stay_in_the_allocation(self):
        gpu = self.allocate()
        gpu.label_allocations.bdf.append("0000:25:00.2")
        self.assertEqual(["0000:25:00.0", "0000:25:00.1"], gpu.labels.bdf)

    def test_json_reads_back_what_was_allocated(self):
        gpu = self.allocate()
        self.assertEqual([], [s for s in sharing(gpu) if "bdf" in s or "numa" in s])
        back = JsonCodec.loads(JsonCodec.dumps(gpu))
        self.assertEqual(gpu.labels.bdf, back.labels.bdf)
        self.assertEqual(gpu.label_allocations.bdf, back.label_allocations.bdf)


if __name__ == "__main__":
    unittest.main()
