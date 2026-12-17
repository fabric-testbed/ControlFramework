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
import logging
import unittest

from fim.slivers.attached_components import ComponentSliver, ComponentType
from fim.slivers.capacities_labels import Capacities, Labels
from fim.slivers.delegations import Delegation, Delegations, DelegationType

from fabric_cf.actor.core.policy.network_node_inventory import NetworkNodeInventory


class TestComponentLabelsCopy(unittest.TestCase):
    """
    The broker sets an allocated component's labels from its label_allocations. Labels.update copies
    the attributes but not the lists in them, so labels.bdf and label_allocations.bdf were one list.
    The AM appends the PCI addresses it finds inside the VM to label_allocations.bdf; through the
    shared list they also landed in labels.bdf, which the AM records as host devices (Components
    table) and compares in its conflict check.

    No infrastructure (Neo4j/Postgres/Kafka) required.
    """
    logger = logging.getLogger("test-component-labels-copy")
    HOST_BDF = "0000:25:00.0"
    VM_BDF = "0000:07:00.0"

    @staticmethod
    def _delegations(details, atype: DelegationType) -> Delegations:
        delegation = Delegation(atype=atype, delegation_id="del1")
        delegation.set_details(details)
        delegations = Delegations(atype=atype)
        delegations.add_delegations(delegation)
        return delegations

    def _available_gpu(self) -> ComponentSliver:
        component = ComponentSliver()
        component.set_type(ComponentType.GPU)
        component.set_name(resource_name="renc-w1-gpu1")
        component.set_model(resource_model="Tesla T4")
        component.set_capacity_delegations(self._delegations(Capacities(unit=1), DelegationType.CAPACITY))
        component.set_label_delegations(self._delegations(Labels(bdf=[self.HOST_BDF], numa=["1"]),
                                                          DelegationType.LABEL))
        component.node_id = "gpu-node-id"
        return component

    def _requested_gpu(self) -> ComponentSliver:
        component = ComponentSliver()
        component.set_type(ComponentType.GPU)
        component.set_name(resource_name="gpu1")
        component.set_model(resource_model="Tesla T4")
        return component

    def test_labels_do_not_share_lists_with_label_allocations(self):
        requested = NetworkNodeInventory._NetworkNodeInventory__check_component_labels_and_capacities(
            available=self._available_gpu(), graph_id="graph-1", requested=self._requested_gpu(),
            logger=self.logger)

        self.assertEqual([self.HOST_BDF], requested.labels.bdf)
        self.assertEqual([self.HOST_BDF], requested.label_allocations.bdf)
        self.assertIsNot(requested.labels.bdf, requested.label_allocations.bdf)
        self.assertIsNot(requested.labels.numa, requested.label_allocations.numa)

    def test_in_vm_addresses_stay_out_of_labels(self):
        requested = NetworkNodeInventory._NetworkNodeInventory__check_component_labels_and_capacities(
            available=self._available_gpu(), graph_id="graph-1", requested=self._requested_gpu(),
            logger=self.logger)

        # What the AM's VM handler does with the addresses it discovers in the VM
        requested.label_allocations.bdf.append(self.VM_BDF)

        self.assertEqual([self.HOST_BDF], requested.labels.bdf)
        self.assertEqual([self.HOST_BDF, self.VM_BDF], requested.label_allocations.bdf)


if __name__ == '__main__':
    unittest.main()
