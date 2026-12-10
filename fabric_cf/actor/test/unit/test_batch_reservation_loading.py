"""Reservations are rebuilt from the database with one query for their slices and one for their POAs.

Reading the slice and the POAs of every reservation with queries of its own made a load of N
reservations cost 2N extra queries. That is paid on every allocation, which reads the reservations
of each candidate node, and for the whole table at restart.
"""
import logging
import pickle
import unittest
from datetime import datetime, timezone
from unittest import mock

from sqlalchemy import create_engine, event
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from fabric_cf.actor.core.common.constants import Constants
from fabric_cf.actor.core.kernel.poa import PoaStates
from fabric_cf.actor.core.plugins.db.actor_database import ActorDatabase
from fabric_cf.actor.db import Base
from fabric_cf.actor.db.psql_database import PsqlDatabase

NOW = datetime.now(timezone.utc)
MODULE = "fabric_cf.actor.core.plugins.db.actor_database"


def sqlite_database() -> PsqlDatabase:
    db = PsqlDatabase.__new__(PsqlDatabase)
    db.logger = logging.getLogger("test")
    db.db_engine = create_engine("sqlite://", poolclass=StaticPool, connect_args={"check_same_thread": False})
    db.session_factory = sessionmaker(bind=db.db_engine)
    db.sessions = {}
    Base.metadata.create_all(db.db_engine)
    return db


class BatchQueriesTest(unittest.TestCase):
    """The two queries, against an in-memory SQLite database"""
    def setUp(self):
        self.db = sqlite_database()
        self.statements = []
        event.listen(self.db.db_engine, "before_cursor_execute",
                     lambda conn, cursor, statement, *args: self.statements.append(statement))

    def add_slice(self, guid: str) -> int:
        self.db.add_slice(slc_guid=guid, slc_name=guid, slc_type=1, slc_state=1, slc_resource_type="vm",
                          properties=guid.encode(), lease_start=NOW, lease_end=NOW)
        return self.db.get_slc_id_by_slice_id(slice_id=guid)

    def add_poa(self, guid: str, sliver_id: str, state: int):
        self.db.add_poa(poa_guid=guid, properties=guid.encode(), email="a@example.org", project_id="p",
                        sliver_id=sliver_id, slice_id="s", state=state)

    def selects(self) -> list:
        return [s for s in self.statements if s.lstrip().upper().startswith("SELECT")]

    def test_slices_are_read_with_one_query(self):
        ids = [self.add_slice(f"s{i}") for i in range(5)]
        self.statements.clear()
        result = self.db.get_slice_properties_by_ids(slc_ids=ids + ids)
        self.assertEqual({ids[i]: f"s{i}".encode() for i in range(5)}, result)
        self.assertEqual(1, len(self.selects()))

    def test_slice_without_a_row_is_left_out(self):
        slc_id = self.add_slice("s1")
        self.assertEqual({slc_id: b"s1"}, self.db.get_slice_properties_by_ids(slc_ids=[slc_id, 999, None]))

    def test_no_slices_asked_for_is_no_query(self):
        self.statements.clear()
        self.assertEqual({}, self.db.get_slice_properties_by_ids(slc_ids=[]))
        self.assertEqual([], self.selects())

    def test_long_list_of_slices_is_read_in_chunks(self):
        ids = [self.add_slice(f"s{i}") for i in range(5)]
        with mock.patch.object(PsqlDatabase, "ID_CHUNK", 2):
            self.statements.clear()
            result = self.db.get_slice_properties_by_ids(slc_ids=ids)
        self.assertEqual(set(ids), set(result.keys()))
        self.assertEqual(3, len(self.selects()))

    def test_poas_of_the_slivers_in_the_given_states_are_read_with_one_query(self):
        self.add_poa("p1", "r1", PoaStates.Nascent.value)
        self.add_poa("p2", "r2", PoaStates.Performing.value)
        self.add_poa("p3", "r2", PoaStates.Success.value)
        self.add_poa("p4", "r3", PoaStates.Nascent.value)
        self.statements.clear()
        result = self.db.get_poas_by_sliver_ids(sliver_ids=["r1", "r2"],
                                                states=[PoaStates.Nascent.value, PoaStates.Performing.value])
        self.assertEqual({"p1", "p2"}, {p["poa_guid"] for p in result})
        self.assertEqual(1, len(self.selects()))

    def test_no_slivers_asked_for_is_no_query(self):
        self.statements.clear()
        self.assertEqual([], self.db.get_poas_by_sliver_ids(sliver_ids=[]))
        self.assertEqual([], self.selects())


class Slice:
    def __init__(self, name: str):
        self.name = name


class Reservation:
    """Stands in for a reservation which does not carry POAs, such as a broker reservation"""
    def __init__(self, rid: str):
        self.rid = rid
        self.slice_obj = None
        self.poas = {}

    def get_reservation_id(self):
        return self.rid

    def restore(self, *, actor, slice_obj):
        self.slice_obj = slice_obj


class PoaHolder(Reservation):
    """Stands in for a client or authority reservation"""


class Poa:
    def __init__(self, poa_id: str, sliver_id: str):
        self.poa_id, self.sliver_id, self.reservation = poa_id, sliver_id, None

    def get_poa_id(self):
        return self.poa_id

    def get_sliver_id(self):
        return self.sliver_id

    def restore(self, *, actor, reservation):
        self.reservation = reservation


class LoadReservationsTest(unittest.TestCase):
    """How ActorDatabase puts the reservations together, with the database layer mocked"""
    def setUp(self):
        self.actor_db = ActorDatabase.__new__(ActorDatabase)
        self.actor_db.logger = logging.getLogger("test")
        self.actor_db.actor = mock.MagicMock()
        self.db = mock.MagicMock()
        self.actor_db.db = self.db
        self.db.get_slice_properties_by_ids.return_value = {}
        self.db.get_poas_by_sliver_ids.return_value = []

        for target, value in ((f"{MODULE}.restricted_loads", pickle.loads),):
            patcher = mock.patch(target, side_effect=value)
            patcher.start()
            self.addCleanup(patcher.stop)
        patcher = mock.patch.object(ActorDatabase, "_holds_poas",
                                    side_effect=lambda reservation: isinstance(reservation, PoaHolder))
        patcher.start()
        self.addCleanup(patcher.stop)

    @staticmethod
    def row(reservation: Reservation, slc_id: int) -> dict:
        return {Constants.PROPERTY_PICKLE_PROPERTIES: pickle.dumps(reservation), Constants.RSV_SLC_ID: slc_id}

    @staticmethod
    def poa_row(poa: Poa) -> dict:
        return {Constants.PROPERTY_PICKLE_PROPERTIES: pickle.dumps(poa)}

    def load(self, rows: list) -> list:
        return self.actor_db._load_reservations_from_db(res_dict_list=rows)

    def test_slices_of_all_reservations_are_asked_for_once(self):
        self.db.get_slice_properties_by_ids.return_value = {1: pickle.dumps(Slice("one")),
                                                           2: pickle.dumps(Slice("two"))}
        result = self.load([self.row(Reservation("r1"), 1), self.row(Reservation("r2"), 2),
                            self.row(Reservation("r3"), 1)])
        self.db.get_slice_properties_by_ids.assert_called_once_with(slc_ids=[1, 2, 1])
        self.db.get_slice_by_id.assert_not_called()
        self.assertEqual(["r1", "r2", "r3"], [r.rid for r in result])
        self.assertEqual(["one", "two", "one"], [r.slice_obj.name for r in result])

    def test_every_reservation_gets_a_slice_object_of_its_own(self):
        self.db.get_slice_properties_by_ids.return_value = {1: pickle.dumps(Slice("one"))}
        first, second = self.load([self.row(Reservation("r1"), 1), self.row(Reservation("r2"), 1)])
        self.assertIsNot(first.slice_obj, second.slice_obj)

    def test_reservation_whose_slice_is_missing_is_rebuilt_without_it(self):
        result = self.load([self.row(Reservation("r1"), 7)])
        self.assertIsNone(result[0].slice_obj)

    def test_reservations_are_rebuilt_without_slices_when_the_slices_cannot_be_read(self):
        self.db.get_slice_properties_by_ids.side_effect = RuntimeError("database down")
        result = self.load([self.row(Reservation("r1"), 1)])
        self.assertEqual("r1", result[0].rid)
        self.assertIsNone(result[0].slice_obj)

    def test_poas_in_progress_are_asked_for_once_and_attached(self):
        self.db.get_poas_by_sliver_ids.return_value = [self.poa_row(Poa("p1", "r1")), self.poa_row(Poa("p2", "r2")),
                                                       self.poa_row(Poa("p3", "r1"))]
        first, second = self.load([self.row(PoaHolder("r1"), 1), self.row(PoaHolder("r2"), 1)])
        self.db.get_poas_by_sliver_ids.assert_called_once_with(sliver_ids=["r1", "r2"],
                                                               states=ActorDatabase.IN_PROGRESS_POA_STATES)
        self.db.get_poas.assert_not_called()
        self.assertEqual({"p1", "p3"}, set(first.poas.keys()))
        self.assertEqual({"p2"}, set(second.poas.keys()))
        self.assertIs(first, first.poas["p1"].reservation)

    def test_poas_are_not_asked_for_when_no_reservation_carries_them(self):
        self.load([self.row(Reservation("r1"), 1), self.row(Reservation("r2"), 1)])
        self.db.get_poas_by_sliver_ids.assert_not_called()

    def test_poas_are_asked_for_only_for_the_reservations_which_carry_them(self):
        self.load([self.row(Reservation("r1"), 1), self.row(PoaHolder("r2"), 1)])
        self.db.get_poas_by_sliver_ids.assert_called_once_with(sliver_ids=["r2"],
                                                               states=ActorDatabase.IN_PROGRESS_POA_STATES)

    def test_reservations_are_returned_when_the_poas_cannot_be_read(self):
        self.db.get_poas_by_sliver_ids.side_effect = RuntimeError("database down")
        result = self.load([self.row(PoaHolder("r1"), 1)])
        self.assertEqual("r1", result[0].rid)
        self.assertEqual({}, result[0].poas)

    def test_poa_which_cannot_be_rebuilt_does_not_cost_the_others_theirs(self):
        corrupt = {Constants.PROPERTY_PICKLE_PROPERTIES: b"not a pickle", "sliver_id": "r1"}
        self.db.get_poas_by_sliver_ids.return_value = [self.poa_row(Poa("p1", "r1")), corrupt,
                                                       self.poa_row(Poa("p2", "r2"))]
        first, second = self.load([self.row(PoaHolder("r1"), 1), self.row(PoaHolder("r2"), 1)])
        self.assertEqual({"p1"}, set(first.poas.keys()))
        self.assertEqual({"p2"}, set(second.poas.keys()))

    def test_reservation_which_cannot_be_rebuilt_keeps_its_place_as_none(self):
        rows = [self.row(Reservation("r1"), 1),
                {Constants.PROPERTY_PICKLE_PROPERTIES: b"not a pickle", Constants.RSV_SLC_ID: 1},
                self.row(PoaHolder("r3"), 1)]
        result = self.load(rows)
        self.assertEqual("r1", result[0].rid)
        self.assertIsNone(result[1])
        self.assertEqual("r3", result[2].rid)

    def test_no_rows(self):
        self.assertEqual([], self.load(None))
        self.assertEqual([], self.load([]))


if __name__ == "__main__":
    unittest.main()
