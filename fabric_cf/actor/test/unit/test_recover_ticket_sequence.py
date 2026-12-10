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
Unit tests: recovery re-issues a ticket request under the sequence number it had.

A client reservation numbers its ticket/extend ticket requests and its redeem/extend lease
requests separately. When a request was in flight at restart, recovery steps the matching
counter back by one before sending it again, so that a broker which already served the
request sees a duplicate and resends its answer.
A request still blocked on its predecessors was never sent and keeps the counter as it is.

set_ticket_sequence_out wrote the lease counter instead, so the ticket request went out under
a new number and the lease counter was overwritten with a ticket number.
These tests need no Kafka/Postgres/Neo4j.
"""
import logging
import unittest
from unittest import mock

from fabric_cf.actor.core.kernel.reservation_client import ReservationClient
from fabric_cf.actor.core.kernel.reservation_states import ReservationPendingStates, ReservationStates, JoinState
from fabric_cf.actor.core.util.id import ID

TICKET_OUT, TICKET_IN, LEASE_OUT, LEASE_IN = 4, 2, 9, 7


class RecoverTicketSequenceTest(unittest.TestCase):
    def make_reservation(self, *, state: ReservationStates, pending: ReservationPendingStates,
                         join: JoinState = JoinState.NoJoin) -> ReservationClient:
        reservation = ReservationClient(rid=ID())
        reservation.logger = logging.getLogger(self.__class__.__name__)
        reservation.actor = mock.MagicMock()
        reservation.state = state
        reservation.pending_state = pending
        reservation.joinstate = join
        # Four different values, so that reading or writing the wrong counter shows.
        reservation.sequence_ticket_out = TICKET_OUT
        reservation.sequence_ticket_in = TICKET_IN
        reservation.sequence_lease_out = LEASE_OUT
        reservation.sequence_lease_in = LEASE_IN
        return reservation

    def assert_ticket_request_reissued(self, reservation: ReservationClient, reissue: mock.Mock,
                                       sequence: int = TICKET_OUT - 1):
        reissue.assert_called_once_with(reservation=reservation)
        self.assertTrue(reservation.pending_recover)
        self.assertEqual(sequence, reservation.get_ticket_sequence_out())
        self.assertEqual(TICKET_IN, reservation.get_ticket_sequence_in())
        self.assertEqual(LEASE_OUT, reservation.get_lease_sequence_out())
        self.assertEqual(LEASE_IN, reservation.get_lease_sequence_in())

    def test_setter_writes_the_ticket_sequence(self):
        reservation = self.make_reservation(state=ReservationStates.Nascent, pending=ReservationPendingStates.None_)
        reservation.set_ticket_sequence_out(sequence=1)
        self.assertEqual(1, reservation.get_ticket_sequence_out())
        self.assertEqual(LEASE_OUT, reservation.get_lease_sequence_out())

    def test_recover_nascent_while_ticketing(self):
        reservation = self.make_reservation(state=ReservationStates.Nascent,
                                            pending=ReservationPendingStates.Ticketing)
        reservation.recover_nascent()
        self.assert_ticket_request_reissued(reservation, reservation.actor.ticket)

    def test_recover_ticketed_while_extending_ticket(self):
        reservation = self.make_reservation(state=ReservationStates.Ticketed,
                                            pending=ReservationPendingStates.ExtendingTicket)
        reservation.recover_ticketed()
        self.assert_ticket_request_reissued(reservation, reservation.actor.extend_ticket)

    def test_recover_active_while_extending_ticket(self):
        reservation = self.make_reservation(state=ReservationStates.Active,
                                            pending=ReservationPendingStates.ExtendingTicket)
        reservation.recover_active_extending_ticket()
        self.assert_ticket_request_reissued(reservation, reservation.actor.extend_ticket)

    # A request blocked on its predecessors was never sent, so it has no number to reuse.

    def test_recover_nascent_with_the_ticket_still_blocked(self):
        reservation = self.make_reservation(state=ReservationStates.Nascent,
                                            pending=ReservationPendingStates.Ticketing,
                                            join=JoinState.BlockedTicket)
        reservation.recover_nascent()
        self.assert_ticket_request_reissued(reservation, reservation.actor.ticket, sequence=TICKET_OUT)

    def test_recover_ticketed_with_the_extend_ticket_still_blocked(self):
        reservation = self.make_reservation(state=ReservationStates.Ticketed,
                                            pending=ReservationPendingStates.ExtendingTicket,
                                            join=JoinState.BlockedExtendTicket)
        reservation.recover_ticketed()
        self.assert_ticket_request_reissued(reservation, reservation.actor.extend_ticket, sequence=TICKET_OUT)

    def test_recover_active_with_the_extend_ticket_still_blocked(self):
        reservation = self.make_reservation(state=ReservationStates.Active,
                                            pending=ReservationPendingStates.ExtendingTicket,
                                            join=JoinState.BlockedExtendTicket)
        reservation.recover_active_extending_ticket()
        self.assert_ticket_request_reissued(reservation, reservation.actor.extend_ticket, sequence=TICKET_OUT)

    def test_recover_ticketed_while_redeeming_steps_back_the_lease_sequence_only(self):
        reservation = self.make_reservation(state=ReservationStates.Ticketed,
                                            pending=ReservationPendingStates.Redeeming)
        reservation.recover_ticketed()
        reservation.actor.redeem.assert_called_once_with(reservation=reservation)
        self.assertEqual(TICKET_OUT, reservation.get_ticket_sequence_out())
        self.assertEqual(LEASE_OUT - 1, reservation.get_lease_sequence_out())


if __name__ == "__main__":
    unittest.main()
