"""The kernel tick does not hold the kernel lock while it locks a delegation or a slice.

Registration locks the delegation and its slice first and takes the kernel lock last. The tick
runs on its own thread; if it held the kernel lock while waiting for a delegation or a slice, the
two could wait for each other for ever.
"""
import logging
import threading
import unittest
from unittest import mock

from fabric_cf.actor.core.kernel.kernel import Kernel

TIMEOUT = 5


class KernelTickLockOrderTest(unittest.TestCase):
    def setUp(self):
        self.kernel = Kernel(plugin=mock.MagicMock(), policy=mock.MagicMock(), logger=logging.getLogger("test"))
        self.kernel.slices = mock.MagicMock()
        self.kernel.slices.get_client_slices.return_value = []
        # Whether the kernel lock was free each time the tick held a delegation or a slice
        self.kernel_lock_was_free = []

    def record_kernel_lock(self, *args, **kwargs):
        """Called from within the tick; another thread tries to take the kernel lock."""
        acquired = []

        def take():
            if self.kernel.lock.acquire(timeout=0.5):
                acquired.append(True)
                self.kernel.lock.release()

        other = threading.Thread(target=take, daemon=True)
        other.start()
        other.join(TIMEOUT)
        self.kernel_lock_was_free.append(bool(acquired))

    def delegation(self, did: str, *, closed: bool = False):
        d = mock.MagicMock()
        d.get_delegation_id.return_value = did
        d.is_closed.return_value = closed
        self.kernel.delegations[did] = d
        return d

    def test_kernel_lock_is_free_while_a_delegation_is_probed(self):
        d = self.delegation("d1")
        d.probe_pending.side_effect = self.record_kernel_lock
        self.kernel.tick()
        d.probe_pending.assert_called_once()
        self.assertEqual([True], self.kernel_lock_was_free)

    def test_kernel_lock_is_free_while_a_slice_is_probed(self):
        slice_obj = mock.MagicMock()
        slice_obj.is_broker_client.return_value = False
        slice_obj.transition_slice.side_effect = \
            lambda **kwargs: (self.record_kernel_lock(), (False, None))[1]
        self.kernel.slices.get_client_slices.return_value = [slice_obj]
        self.kernel.tick()
        slice_obj.transition_slice.assert_called_once()
        self.assertEqual([True], self.kernel_lock_was_free)

    def test_purge_locks_the_slice_before_the_kernel(self):
        d = self.delegation("d1", closed=True)
        d.get_slice_object().lock_slice.side_effect = self.record_kernel_lock
        self.kernel.tick()
        d.get_slice_object().lock_slice.assert_called_once()
        self.assertEqual([True], self.kernel_lock_was_free)

    def test_closed_delegation_is_purged_and_open_one_is_kept(self):
        closed = self.delegation("closed", closed=True)
        self.delegation("open")
        self.kernel.tick()
        closed.get_slice_object().unregister_delegation.assert_called_once_with(delegation=closed)
        closed.get_slice_object().unlock_slice.assert_called_once()
        self.assertEqual(["open"], list(self.kernel.delegations.keys()))

    def test_delegation_registered_under_the_id_of_one_being_purged_is_left_alone(self):
        # Between the purge finding d1 closed and locking its slice, d1 is removed and its id
        # registered again. The new delegation must stay in the kernel table and in the slice.
        closed = self.delegation("d1", closed=True)
        replacement = mock.MagicMock()
        replacement.is_closed.return_value = False

        def register_again(*args, **kwargs):
            self.kernel.delegations["d1"] = replacement

        closed.get_slice_object().lock_slice.side_effect = register_again
        self.kernel.tick()
        self.assertIs(replacement, self.kernel.delegations.get("d1"))
        closed.get_slice_object().unregister_delegation.assert_not_called()
        closed.get_slice_object().unlock_slice.assert_called_once()

    def test_delegation_removed_while_being_purged_is_not_unregistered_again(self):
        closed = self.delegation("d1", closed=True)
        closed.get_slice_object().lock_slice.side_effect = lambda: self.kernel.delegations.pop("d1")
        self.kernel.tick()
        closed.get_slice_object().unregister_delegation.assert_not_called()

    def test_closed_delegation_is_dropped_even_if_its_slice_does_not_know_it(self):
        closed = self.delegation("d1", closed=True)
        closed.get_slice_object().unregister_delegation.side_effect = RuntimeError("not registered")
        self.kernel.tick()
        self.assertEqual({}, self.kernel.delegations)
        closed.get_slice_object().unlock_slice.assert_called_once()

    def test_delegation_registered_during_the_tick_does_not_break_it(self):
        d = self.delegation("d1")
        d.probe_pending.side_effect = lambda: self.delegation("d2")
        self.kernel.error = mock.MagicMock()
        self.kernel.tick()
        self.kernel.error.assert_not_called()
        self.assertEqual({"d1", "d2"}, set(self.kernel.delegations.keys()))

    def test_tick_does_not_deadlock_with_a_registration_holding_the_slice(self):
        # The other thread holds the slice, as registration does, and then asks for the kernel lock.
        slice_lock = threading.Lock()
        slice_obj = mock.MagicMock()
        slice_obj.is_broker_client.return_value = False
        slice_obj.transition_slice.return_value = (False, None)
        slice_obj.lock_slice.side_effect = slice_lock.acquire
        slice_obj.unlock_slice.side_effect = slice_lock.release
        self.kernel.slices.get_client_slices.return_value = [slice_obj]

        holds_slice = threading.Event()
        tick_started = threading.Event()
        self.kernel.slices.get_client_slices.side_effect = lambda: (tick_started.set(), [slice_obj])[1]

        def registration():
            with slice_lock:
                holds_slice.set()
                tick_started.wait(TIMEOUT)
                with self.kernel.lock:
                    pass

        registering = threading.Thread(target=registration, daemon=True)
        registering.start()
        self.assertTrue(holds_slice.wait(TIMEOUT))
        ticking = threading.Thread(target=self.kernel.tick, daemon=True)
        ticking.start()

        registering.join(TIMEOUT)
        ticking.join(TIMEOUT)
        self.assertFalse(registering.is_alive(), "registration is stuck waiting for the kernel lock")
        self.assertFalse(ticking.is_alive(), "tick is stuck waiting for the slice")


if __name__ == "__main__":
    unittest.main()
