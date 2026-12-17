"""A database session lives for one call into PsqlDatabase.

Sessions used to be kept per thread for ever. A read never ended its transaction, so the thread's
connection stayed "idle in transaction" until the thread's next write, and a session was kept for
every thread that had ever used the database.

Runs against a SQLite file with a connection pool; no Postgres needed.
"""
import logging
import os
import tempfile
import threading
import unittest
from datetime import datetime, timezone
from unittest import mock

from sqlalchemy import create_engine
from sqlalchemy.pool import QueuePool

from fabric_cf.actor.core.common.exceptions import DatabaseException
from fabric_cf.actor.db import Base
from fabric_cf.actor.db.psql_database import PsqlDatabase

NOW = datetime.now(timezone.utc)


class DbSessionPerCallTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        engine = create_engine(f"sqlite:///{os.path.join(directory.name, 'test.db')}", poolclass=QueuePool,
                               connect_args={"check_same_thread": False})
        self.addCleanup(engine.dispose)
        self.db = PsqlDatabase(logger=logging.getLogger("test"), engine=engine)
        Base.metadata.create_all(engine)

    def connections_in_use(self) -> int:
        return self.db.db_engine.pool.checkedout()

    def add_slice(self, guid: str = "s1"):
        self.db.add_slice(slc_guid=guid, slc_name=guid, slc_type=1, slc_state=1, slc_resource_type="vm",
                          properties=b"slice", lease_start=NOW, lease_end=NOW)

    def add_reservation(self, rid: str = "r1", slice_guid: str = "s1"):
        self.db.add_reservation(slc_guid=slice_guid, rsv_resid=rid, rsv_category=1, rsv_state=1, rsv_pending=1,
                                rsv_joining=1, properties=b"reservation", lease_start=NOW, lease_end=NOW)

    def test_read_gives_its_connection_back(self):
        self.add_slice()
        self.assertEqual(1, len(self.db.get_slices()))
        self.assertEqual(0, self.connections_in_use())

    def test_write_gives_its_connection_back(self):
        self.add_slice()
        self.assertEqual(0, self.connections_in_use())

    def test_failed_call_gives_its_connection_back(self):
        with self.assertRaises(DatabaseException):
            self.db.get_slc_id_by_slice_id(slice_id="no-such-slice")
        self.assertEqual(0, self.connections_in_use())

    def test_method_called_by_another_shares_its_session(self):
        # add_reservation looks up the key of the slice through another method of the class. That
        # inner call must not close the session the outer one is still working with.
        self.add_slice()
        with mock.patch.object(self.db.session_registry, "remove",
                               wraps=self.db.session_registry.remove) as remove:
            self.add_reservation()
            self.assertEqual(1, remove.call_count)
        self.assertEqual(["r1"], [r["rsv_resid"] for r in self.db.get_reservations(slice_id="s1")])
        self.assertEqual(0, self.connections_in_use())

    def test_every_call_gets_a_new_session(self):
        seen = []
        original = self.db.get_session

        def get_session():
            session = original()
            seen.append(session)
            return session

        with mock.patch.object(self.db, "get_session", side_effect=get_session):
            self.db.get_slices()
            self.db.get_slices()
        self.assertEqual(2, len(seen))
        self.assertIsNot(seen[0], seen[1])

    def test_what_one_thread_writes_another_reads(self):
        self.add_slice("s1")
        result = []
        reader = threading.Thread(target=lambda: result.append(len(self.db.get_slices())))
        reader.start()
        reader.join()
        self.add_slice("s2")
        reader = threading.Thread(target=lambda: result.append(len(self.db.get_slices())))
        reader.start()
        reader.join()
        self.assertEqual([1, 2], result)

    def test_threads_leave_nothing_behind(self):
        self.add_slice()
        errors = []

        def work():
            try:
                for _ in range(5):
                    self.db.get_slices()
                    self.db.get_slc_id_by_slice_id(slice_id="s1")
            except Exception as e:
                errors.append(e)

        threads = [threading.Thread(target=work) for _ in range(20)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertEqual([], errors)
        self.assertEqual(0, self.connections_in_use())
        self.assertFalse(hasattr(self.db, "sessions"))

    def test_calls_made_at_the_same_time_do_not_share_a_session(self):
        sessions = {}
        barrier = threading.Barrier(2)
        original = self.db.get_session

        def get_session():
            session = original()
            sessions[threading.get_ident()] = session
            return session

        def work():
            barrier.wait(5)
            self.db.get_slices()

        with mock.patch.object(self.db, "get_session", side_effect=get_session):
            threads = [threading.Thread(target=work) for _ in range(2)]
            for t in threads:
                t.start()
            for t in threads:
                t.join()
        self.assertEqual(2, len(sessions))
        first, second = sessions.values()
        self.assertIsNot(first, second)


if __name__ == "__main__":
    unittest.main()
