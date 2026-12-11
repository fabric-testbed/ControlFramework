"""A ticketed node reservation carries the node it was placed on.

First fit allocates on a copy of the requested sliver (#476). The reservation takes its graph node
from the sliver of its resource set, and the database records the node and the components in use
from it. Left pointing at the unallocated request, the reservation had no graph node: it was
stored without its node and components, and the next allocation on that worker did not see it.
Two VMs of one slice were given the same PCI device of a Shared NIC this way.
"""
import logging
import unittest
from unittest import mock

from fim.slivers.network_node import NodeSliver, NodeType

from fabric_cf.actor.core.kernel.reservation import Reservation
from fabric_cf.actor.core.kernel.resource_set import ResourceSet
from fabric_cf.actor.core.policy.broker_simpler_units_policy import BrokerSimplerUnitsPolicy, ReservationOperation
from fabric_cf.actor.core.util.resource_type import ResourceType

GRAPH_ID = "cbm"
WORKER = "worker-1"
MODULE = "fabric_cf.actor.core.policy.broker_simpler_units_policy"


def vm(name: str = "vm", node_map: tuple = None) -> NodeSliver:
    sliver = NodeSliver()
    sliver.set_properties(name=name, type=NodeType.VM, site="SITE")
    if node_map is not None:
        sliver.set_node_map(node_map=node_map)
    return sliver


class TicketRecordsGraphNodeTest(unittest.TestCase):
    def setUp(self):
        self.policy = BrokerSimplerUnitsPolicy(actor=mock.MagicMock())
        self.policy.logger = logging.getLogger("test")
        self.policy.issue_ticket = lambda *, reservation, **kwargs: reservation

        patcher = mock.patch("fabric_cf.actor.core.container.globals.GlobalsSingleton")
        patcher.start().get.return_value.get_quota_mgr.return_value = None
        self.addCleanup(patcher.stop)

        # A broker reservation: only what ticket_inventory and get_graph_node_id use
        self.requested = ResourceSet(units=1, rtype=ResourceType(resource_type="VM"), sliver=vm())
        self.current = ResourceSet(units=1, rtype=ResourceType(resource_type="VM"),
                                   sliver=vm(node_map=(GRAPH_ID, WORKER)))
        self.reservation = mock.MagicMock()
        self.reservation.get_requested_resources.return_value = self.requested
        self.reservation.get_resources.return_value = self.current
        self.reservation.get_reservation_id.return_value = "r1"

    def allocate_with(self, allocated: NodeSliver, operation=ReservationOperation.Create):
        with mock.patch.object(BrokerSimplerUnitsPolicy, "_BrokerSimplerUnitsPolicy__allocate_nodes",
                               return_value=("delegation-1", allocated, None)):
            return self.policy.ticket_inventory(reservation=self.reservation, inv=mock.MagicMock(),
                                                term=mock.MagicMock(), node_id_to_reservations={},
                                                operation=operation)

    @staticmethod
    def graph_node_of(rset: ResourceSet) -> str:
        # Reservation.get_graph_node_id, called on a stand-in which has only the requested resources
        holder = mock.MagicMock()
        holder.requested_resources = rset
        return Reservation.get_graph_node_id(holder)

    def test_new_reservation_carries_the_node_it_was_placed_on(self):
        allocated = vm(node_map=(GRAPH_ID, WORKER))
        status, node_id_to_reservations, _ = self.allocate_with(allocated)
        self.assertTrue(status)
        self.assertIs(allocated, self.requested.get_sliver())
        self.assertEqual(WORKER, self.graph_node_of(self.requested))
        self.assertIn(WORKER, node_id_to_reservations)

    def test_renewed_reservation_keeps_the_allocated_sliver(self):
        allocated = vm(node_map=(GRAPH_ID, WORKER))
        self.allocate_with(allocated, operation=ReservationOperation.Extend)
        self.assertIs(allocated, self.current.get_sliver())

    def test_nothing_changes_when_no_worker_fits(self):
        request = self.requested.get_sliver()
        with mock.patch.object(BrokerSimplerUnitsPolicy, "_BrokerSimplerUnitsPolicy__allocate_nodes",
                               return_value=(None, request, "no worker")):
            status, _, _ = self.policy.ticket_inventory(reservation=self.reservation, inv=mock.MagicMock(),
                                                        term=mock.MagicMock(), node_id_to_reservations={})
        self.assertFalse(status)
        self.assertIs(request, self.requested.get_sliver())
        self.assertIsNone(self.graph_node_of(self.requested))


if __name__ == "__main__":
    unittest.main()
