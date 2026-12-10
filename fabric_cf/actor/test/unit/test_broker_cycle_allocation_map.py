"""The broker's allocation phases share one map of what was allocated in the cycle.

A reservation allocated in a cycle is not in the database until the cycle is over. The phases
that follow can only take it into account through the node id to reservations map, so the map
has to be the same one for renewals, queued requests and new requests.
"""
import logging
import unittest
from unittest import mock

from fabric_cf.actor.core.policy.broker_simpler_units_policy import BrokerSimplerUnitsPolicy
from fabric_cf.actor.core.util.reservation_set import ReservationSet

NODE_ID = "node-1"


def reservation(rid: str, *, extending: bool = False, ticketing: bool = False):
    r = mock.MagicMock()
    r.get_reservation_id.return_value = rid
    r.is_extending_ticket.return_value = extending
    r.is_ticketing.return_value = ticketing
    r.is_closed.return_value = False
    r.is_failed.return_value = False
    return r


class BrokerCycleAllocationMapTest(unittest.TestCase):
    def setUp(self):
        self.policy = BrokerSimplerUnitsPolicy(actor=None)
        self.policy.logger = logging.getLogger("test")
        self.policy.get_next_allocation = lambda *, cycle: cycle
        self.policy.get_start_for_allocation = lambda *, allocation_cycle: allocation_cycle
        self.policy.get_end_for_allocation = lambda *, allocation_cycle: allocation_cycle
        self.policy.align_end = lambda *, when: when
        self.policy.inventory = mock.MagicMock()
        self.policy.calendar = mock.MagicMock()
        self.policy.clock = mock.MagicMock()
        self.policy.queue = None

        # What each allocation saw as already allocated on the node, by reservation id.
        self.seen = {}

        def allocate(reservation, node_id_to_reservations):
            already = node_id_to_reservations.get(NODE_ID)
            self.seen[reservation.get_reservation_id()] = \
                [] if already is None else [r.get_reservation_id() for r in already.values()]
            if already is None:
                node_id_to_reservations[NODE_ID] = ReservationSet()
            node_id_to_reservations[NODE_ID].add(reservation=reservation)

        def extend_private(*, reservation, inv, term, node_id_to_reservations):
            allocate(reservation, node_id_to_reservations)

        def ticket(*, reservation, node_id_to_reservations):
            allocate(reservation, node_id_to_reservations)
            return True, node_id_to_reservations, None

        self.policy.extend_private = extend_private
        self.policy.ticket = ticket

        # Building a Term needs the container's clock; the term is not looked at here.
        patcher = mock.patch("fabric_cf.actor.core.policy.broker_simpler_units_policy.Term")
        patcher.start()
        self.addCleanup(patcher.stop)

    def requests(self, *reservations) -> ReservationSet:
        result = ReservationSet()
        for r in reservations:
            result.add(reservation=r)
        self.policy.calendar.get_all_requests.return_value = result
        return result

    def test_new_request_sees_a_renewal_allocated_in_the_same_cycle(self):
        self.requests(reservation("renewal", extending=True), reservation("new", ticketing=True))
        self.policy.allocate(cycle=1)
        self.assertEqual([], self.seen["renewal"])
        self.assertEqual(["renewal"], self.seen["new"])

    def test_new_request_sees_a_queued_request_allocated_in_the_same_cycle(self):
        self.requests(reservation("new", ticketing=True))
        self.policy.queue = ReservationSet()
        self.policy.queue.add(reservation=reservation("queued"))
        self.policy.allocate(cycle=1)
        self.assertEqual([], self.seen["queued"])
        self.assertEqual(["queued"], self.seen["new"])

    def test_queued_request_sees_a_renewal_allocated_in_the_same_cycle(self):
        self.requests(reservation("renewal", extending=True))
        self.policy.queue = ReservationSet()
        self.policy.queue.add(reservation=reservation("queued"))
        self.policy.allocate(cycle=1)
        self.assertEqual(["renewal"], self.seen["queued"])

    def test_map_does_not_carry_over_to_the_next_cycle(self):
        self.requests(reservation("first", ticketing=True))
        self.policy.allocate(cycle=1)
        self.requests(reservation("second", ticketing=True))
        self.policy.allocate(cycle=2)
        self.assertEqual([], self.seen["second"])

    def test_a_phase_called_on_its_own_starts_with_an_empty_map(self):
        self.policy.allocate_ticketing(requests=self.requests(reservation("new", ticketing=True)))
        self.assertEqual([], self.seen["new"])


class LinkUsageCountsAReservationOnceTest(unittest.TestCase):
    """
    A renewal allocated in this cycle is in the map and, under its current lease, in the database.
    Its bandwidth on a link has to be counted once.
    """
    LINK_ID = "link:1"

    def setUp(self):
        self.policy = BrokerSimplerUnitsPolicy(actor=mock.MagicMock())
        self.policy.logger = logging.getLogger("test")
        # Bandwidth held on the link in the database, by reservation id.
        self.in_database = {}

        def get_links(*, node_id, rsv_type, states, start, end, excludes, peak):
            used = sum(bw for rid, bw in self.in_database.items() if rid not in (excludes or []))
            return {node_id: used} if used else {}

        self.policy.actor.get_plugin().get_database().get_links = get_links

    @staticmethod
    def allocated(rid: str, bw: int = None, *, approved_bw: int = None):
        """A reservation holding bw, with approved_bw just approved for it in this cycle."""
        def resources(value):
            if value is None:
                return None
            result = mock.MagicMock()
            result.get_sliver().capacities.bw = value
            return result

        r = reservation(rid)
        r.get_resources.return_value = resources(bw)
        r.get_approved_resources.return_value = resources(approved_bw)
        return r

    def usage(self, *in_cycle, excludes=None) -> int:
        node_id_to_reservations = {}
        if in_cycle:
            node_id_to_reservations[self.LINK_ID] = ReservationSet()
            for r in in_cycle:
                node_id_to_reservations[self.LINK_ID].add(reservation=r)
        existing = self.policy.get_existing_links(node_id=self.LINK_ID, excludes=excludes,
                                                  node_id_to_reservations=node_id_to_reservations)
        return (existing or {}).get(self.LINK_ID, 0)

    def test_renewal_allocated_in_this_cycle_is_counted_once(self):
        self.in_database = {"renewal": 10}
        self.assertEqual(10, self.usage(self.allocated("renewal", 10)))

    def test_other_reservations_in_the_database_are_still_counted(self):
        self.in_database = {"renewal": 10, "other": 5}
        self.assertEqual(15, self.usage(self.allocated("renewal", 10)))

    def test_new_reservation_allocated_in_this_cycle_is_counted(self):
        self.in_database = {"other": 5}
        self.assertEqual(13, self.usage(self.allocated("new", 8)))

    def test_new_reservation_is_counted_at_its_approved_bandwidth(self):
        self.assertEqual(8, self.usage(self.allocated("new", approved_bw=8)))

    def test_modify_which_raises_the_bandwidth_is_counted_at_the_new_one(self):
        self.in_database = {"modified": 10, "other": 5}
        self.assertEqual(25, self.usage(self.allocated("modified", 10, approved_bw=20)))

    def test_modify_which_lowers_the_bandwidth_is_counted_at_the_one_still_held(self):
        self.in_database = {"modified": 10}
        self.assertEqual(10, self.usage(self.allocated("modified", 10, approved_bw=4)))

    def test_reservation_without_a_bandwidth_counts_as_none(self):
        r = self.allocated("renewal", 10)
        r.get_resources().get_sliver().capacities = None
        self.assertEqual(0, self.usage(r))

    def test_excluded_reservation_is_not_counted_from_either_side(self):
        self.in_database = {"renewal": 10, "other": 5}
        self.assertEqual(5, self.usage(self.allocated("renewal", 10), excludes=["renewal"]))

    def test_without_anything_allocated_in_this_cycle_the_database_answer_is_used(self):
        self.in_database = {"other": 5}
        self.assertEqual(5, self.usage())


if __name__ == "__main__":
    unittest.main()
