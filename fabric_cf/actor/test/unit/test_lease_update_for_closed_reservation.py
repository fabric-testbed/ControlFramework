"""A lease update for a reservation which is no longer registered is ignored with a warning.

The authority sends its lease updates to the client and to the broker. When a reservation is
closed, the client or the broker purges it, and the authority's confirmation of the close can
arrive afterwards. That raised ReservationNotFoundException, logged as an ERROR with a traceback
on every slice delete, although there was nothing left to update.
"""
import logging
import unittest
from unittest import mock

from fabric_cf.actor.core.common.exceptions import KernelException
from fabric_cf.actor.core.kernel.kernel_wrapper import KernelWrapper
from fabric_cf.actor.core.util.id import ID

RID = ID(uid="06d375ab-1936-4df7-a523-40f66b9aad2d")


class LeaseUpdateForClosedReservationTest(unittest.TestCase):
    def setUp(self):
        self.wrapper = KernelWrapper.__new__(KernelWrapper)
        self.wrapper.logger = logging.getLogger("test-lease-update")
        self.wrapper.kernel = mock.MagicMock()
        self.update = mock.MagicMock()
        self.update.get_reservation_id.return_value = RID

    def update_lease(self):
        self.wrapper.update_lease(reservation=self.update, update_data=mock.MagicMock(), caller=mock.MagicMock())

    def test_update_for_a_reservation_which_is_gone_is_ignored_with_a_warning(self):
        self.wrapper.kernel.soft_validate.return_value = None
        with self.assertLogs(self.wrapper.logger, level="WARNING") as logs:
            self.update_lease()
        self.assertIn(str(RID), logs.output[0])
        self.assertTrue(logs.output[0].startswith("WARNING"))
        self.wrapper.kernel.update_lease.assert_not_called()
        self.wrapper.kernel.validate.assert_not_called()

    def test_update_for_a_registered_reservation_is_applied(self):
        target = mock.MagicMock()
        self.wrapper.kernel.soft_validate.return_value = target
        self.update_lease()
        self.wrapper.kernel.soft_validate.assert_called_once_with(rid=RID)
        self.update.validate_incoming.assert_called_once()
        self.wrapper.kernel.update_lease.assert_called_once()
        self.assertIs(target, self.wrapper.kernel.update_lease.call_args.kwargs["reservation"])

    def test_incomplete_request_is_still_refused(self):
        with self.assertRaises(KernelException):
            self.wrapper.update_lease(reservation=self.update, update_data=None, caller=mock.MagicMock())


if __name__ == "__main__":
    unittest.main()
