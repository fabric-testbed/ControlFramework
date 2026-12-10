"""Looking up the primary key of a slice or reservation reads the key, not the pickled row.

The keys are looked up on every reservation add and every query by slice. get_delegations()
without a slice must not look a slice up at all: it used to load every slice in the table.

Runs against an in-memory SQLite database; no Postgres needed.
"""
import logging
import unittest
from datetime import datetime, timedelta, timezone

from sqlalchemy import create_engine, event
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from fabric_cf.actor.core.common.exceptions import DatabaseException
from fabric_cf.actor.db import Base
from fabric_cf.actor.db.psql_database import PsqlDatabase

NOW = datetime.now(timezone.utc)


class DbIdLookupsTest(unittest.TestCase):
    def setUp(self):
        self.db = PsqlDatabase.__new__(PsqlDatabase)
        self.db.logger = logging.getLogger("test")
        self.db.db_engine = create_engine("sqlite://", poolclass=StaticPool,
                                          connect_args={"check_same_thread": False})
        self.db.session_factory = sessionmaker(bind=self.db.db_engine)
        self.db.sessions = {}
        Base.metadata.create_all(self.db.db_engine)

        # Every statement sent to the database, to see what a lookup reads
        self.statements = []
        event.listen(self.db.db_engine, "before_cursor_execute",
                     lambda conn, cursor, statement, *args: self.statements.append(statement))

    def add_slice(self, guid: str, *, lease_end: datetime = NOW) -> None:
        self.db.add_slice(slc_guid=guid, slc_name=guid, slc_type=1, slc_state=1, slc_resource_type="vm",
                          properties=b"pickled-slice", lease_start=NOW, lease_end=lease_end)

    def add_reservation(self, slice_guid: str, rid: str) -> None:
        self.db.add_reservation(slc_guid=slice_guid, rsv_resid=rid, rsv_category=1, rsv_state=1,
                                rsv_pending=1, rsv_joining=1, properties=b"pickled-reservation",
                                lease_start=NOW, lease_end=NOW)

    def selects(self) -> list:
        return [s for s in self.statements if s.lstrip().upper().startswith("SELECT")]

    # ---- slices
    def test_slice_key_is_found(self):
        self.add_slice("s1")
        self.add_slice("s2")
        expected = {s["slc_guid"]: s["slc_id"] for s in self.db.get_slices()}
        self.assertEqual(expected["s1"], self.db.get_slc_id_by_slice_id(slice_id="s1"))
        self.assertEqual(expected["s2"], self.db.get_slc_id_by_slice_id(slice_id="s2"))

    def test_slice_key_lookup_does_not_read_the_pickled_slice(self):
        self.add_slice("s1")
        self.statements.clear()
        self.db.get_slc_id_by_slice_id(slice_id="s1")
        self.assertEqual(1, len(self.selects()))
        self.assertNotIn("properties", self.selects()[0])

    def test_latest_slice_is_chosen_when_a_guid_has_more_than_one_row(self):
        # As get_slices() orders them: latest lease end first
        self.add_slice("s1", lease_end=NOW)
        self.add_slice("s1", lease_end=NOW + timedelta(days=1))
        expected = self.db.get_slices(slice_id="s1")[0]["slc_id"]
        self.assertEqual(expected, self.db.get_slc_id_by_slice_id(slice_id="s1"))

    def test_unknown_slice_is_reported(self):
        self.add_slice("s1")
        with self.assertRaises(DatabaseException):
            self.db.get_slc_id_by_slice_id(slice_id="no-such-slice")

    def test_slice_without_an_id_is_not_some_other_slice(self):
        self.add_slice("s1")
        with self.assertRaises(DatabaseException):
            self.db.get_slc_id_by_slice_id(slice_id=None)

    # ---- reservations
    def test_reservation_key_is_found(self):
        self.add_slice("s1")
        self.add_reservation("s1", "r1")
        self.add_reservation("s1", "r2")
        expected = {r["rsv_resid"]: r["rsv_id"] for r in self.db.get_reservations()}
        self.assertEqual(expected["r1"], self.db.get_rsv_id_by_reservation_id(reservation_id="r1"))
        self.assertEqual(expected["r2"], self.db.get_rsv_id_by_reservation_id(reservation_id="r2"))

    def test_reservation_key_lookup_does_not_read_the_pickled_reservation(self):
        self.add_slice("s1")
        self.add_reservation("s1", "r1")
        self.statements.clear()
        self.db.get_rsv_id_by_reservation_id(reservation_id="r1")
        self.assertEqual(1, len(self.selects()))
        self.assertNotIn("properties", self.selects()[0])

    def test_unknown_reservation_is_reported(self):
        with self.assertRaises(DatabaseException):
            self.db.get_rsv_id_by_reservation_id(reservation_id="no-such-reservation")

    # ---- delegations
    def test_delegations_of_a_slice(self):
        self.add_slice("s1")
        self.add_slice("s2")
        self.db.add_delegation(slice_id="s1", dlg_graph_id="d1", dlg_state=1, properties=b"p")
        self.db.add_delegation(slice_id="s2", dlg_graph_id="d2", dlg_state=1, properties=b"p")
        self.assertEqual(["d1"], [d["dlg_graph_id"] for d in self.db.get_delegations(slc_guid="s1")])

    def test_all_delegations_are_listed_without_reading_the_slices(self):
        self.add_slice("s1")
        self.add_slice("s2")
        self.db.add_delegation(slice_id="s1", dlg_graph_id="d1", dlg_state=1, properties=b"p")
        self.db.add_delegation(slice_id="s2", dlg_graph_id="d2", dlg_state=1, properties=b"p")
        self.statements.clear()
        self.assertEqual({"d1", "d2"}, {d["dlg_graph_id"] for d in self.db.get_delegations()})
        self.assertFalse([s for s in self.selects() if '"Slices"' in s], "the Slices table was read")

    def test_all_delegations_are_listed_when_there_is_no_slice(self):
        # Used to fail with "Slice Not Found" on an empty Slices table
        self.assertEqual([], self.db.get_delegations())

    def test_delegations_of_an_unknown_slice_are_reported(self):
        with self.assertRaises(DatabaseException):
            self.db.get_delegations(slc_guid="no-such-slice")


if __name__ == "__main__":
    unittest.main()
