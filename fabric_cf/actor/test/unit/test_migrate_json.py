"""
tools/migrate_json.py rewrites pickled rows as JSON only when the JSON reads back the same object, and
only if the row still holds the pickle it read.

Uses an SQLite file in place of Postgres; no infrastructure required.
"""
import copy
import importlib.util
import logging
import os
import pickle
import tempfile
import unittest
from pathlib import Path

from fim.slivers.capacities_labels import Labels
from sqlalchemy import create_engine, text

from fabric_cf.actor.core.time.actor_clock import ActorClock
from fabric_cf.actor.core.time.term import Term
from fabric_cf.actor.core.util.json_codec import JsonCodec
from fabric_cf.actor.core.util.json_compare import differences
from fabric_cf.actor.test.unit.test_json_codec import unit

_spec = importlib.util.spec_from_file_location(
    'migrate_json', Path(__file__).resolve().parents[4] / 'tools' / 'migrate_json.py')
migrate_json = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(migrate_json)

LOG = logging.getLogger('test-migrate-json')


def setUpModule():
    global _saved_clock
    _saved_clock = Term.clock
    Term.clock = ActorClock(beginning_of_time=0, cycle_millis=1000)


def tearDownModule():
    Term.clock = _saved_clock


def component(u):
    return next(iter(u.sliver.attached_components_info.devices.values()))


def unit_with_aliased_labels():
    """As the broker allocated before 2.1.0: labels.bdf / numa are the lists in label_allocations."""
    u = unit()
    c = component(u)
    c.set_label_allocations(Labels(bdf=["0000:e2:00.0", "0000:e2:00.1"], numa=["1", "1"]))
    c.set_labels(Labels())
    c.labels.bdf = c.label_allocations.bdf
    c.labels.numa = c.label_allocations.numa
    return u


def unit_with_other_sharing_json_loses():
    """Two different components holding one list: not a sharing the migration may drop."""
    u = unit_with_aliased_labels()
    c = component(u)
    other = copy.deepcopy(c)
    other.set_name("nic2")
    other.node_id = "nic2-id"
    other.label_allocations.bdf = c.label_allocations.bdf
    u.sliver.attached_components_info.add_device(other)
    return u


class MigrateJsonTest(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.TemporaryDirectory()
        self.engine = create_engine(f"sqlite:///{os.path.join(self.dir.name, 'actor.db')}")
        self.objects = {
            1: unit(),
            5: unit_with_aliased_labels(),
        }
        with self.engine.begin() as conn:
            conn.execute(text('create table "Units" (unt_id integer primary key, properties blob)'))
            conn.execute(text('create table "Links" (reservation_id integer, node_id varchar, properties blob, '
                              'primary key (reservation_id, node_id))'))
            rows = [(1, pickle.dumps(self.objects[1])),
                    (2, JsonCodec.dumps(unit()).encode()),
                    (3, None),
                    (4, b'\x80\x04\x95not a pickle'),
                    (5, pickle.dumps(self.objects[5])),
                    (6, pickle.dumps(unit_with_other_sharing_json_loses()))]
            for pk, blob in rows:
                conn.execute(text('insert into "Units" values (:k, :b)'), {'k': pk, 'b': blob})
            for rid in (1, 2):
                for node in ('a', 'b', 'c'):
                    conn.execute(text('insert into "Links" values (:r, :n, :b)'),
                                 {'r': rid, 'n': node, 'b': pickle.dumps(unit())})

    def tearDown(self):
        self.engine.dispose()
        self.dir.cleanup()

    def rows(self, table='Units'):
        with self.engine.connect() as conn:
            return {tuple(r[:-1]): (bytes(r[-1]) if r[-1] is not None else None)
                    for r in conn.execute(text(f'select * from "{table}"'))}

    def run_migration(self, apply, page=2):
        return migrate_json.migrate(self.engine, tables=['Units', 'Links'], apply=apply, page=page, log=LOG)

    def test_dry_run_writes_nothing(self):
        before = self.rows(), self.rows('Links')
        report = self.run_migration(apply=False)
        self.assertEqual(before, (self.rows(), self.rows('Links')))
        units = report['tables']['Units']
        self.assertEqual((6, 1, 1, 4, 2, 2), (units['rows'], units['json'], units['empty'], units['pickle'],
                                               units['convertible'], units['refused']))
        self.assertEqual(6, report['tables']['Links']['convertible'])

    def test_converts_only_what_reads_back_the_same(self):
        report = self.run_migration(apply=True)
        self.assertEqual(2, report['tables']['Units']['converted'])
        self.assertEqual(6, report['tables']['Links']['converted'])
        rows = self.rows()
        for pk in (1, 5):
            self.assertEqual(b'{', rows[(pk,)][:1])
            self.assertEqual([], differences(self.objects[pk], JsonCodec.from_bytes(rows[(pk,)])))
        for pk in (4, 6):
            self.assertEqual(b'\x80', rows[(pk,)][:1])
        problems = '\n'.join(report['problems'])
        self.assertIn('pickle load failed', problems)
        self.assertIn('sharing only in pickle', problems)
        self.assertNotIn("['labels']['bdf']", problems)
        self.assertTrue(all(b[:1] == b'{' for b in self.rows('Links').values()))

        again = self.run_migration(apply=True)
        self.assertEqual(0, again['tables']['Units'].get('converted', 0))
        self.assertEqual(2, again['tables']['Units']['pickle'])

    def test_aliased_labels_are_separate_lists_after_migration(self):
        self.run_migration(apply=True)
        c = component(JsonCodec.from_bytes(self.rows()[(5,)]))
        self.assertEqual(["0000:e2:00.0", "0000:e2:00.1"], c.labels.bdf)
        self.assertIsNot(c.labels.bdf, c.label_allocations.bdf)
        c.label_allocations.bdf.append("0000:e3:00.0")
        self.assertEqual(2, len(c.labels.bdf))

    def test_row_saved_meanwhile_is_left_as_saved(self):
        convert = migrate_json.convert
        saved = JsonCodec.dumps(unit()).encode() + b' '

        def actor_saves_row_1(blob):
            result = convert(blob)
            if blob == self.rows()[(1,)]:
                with self.engine.begin() as conn:
                    conn.execute(text('update "Units" set properties = :b where unt_id = 1'), {'b': saved})
            return result

        migrate_json.convert = actor_saves_row_1
        try:
            report = self.run_migration(apply=True)
        finally:
            migrate_json.convert = convert
        self.assertEqual(1, report['tables']['Units']['changed_meanwhile'])
        self.assertEqual(1, report['tables']['Units']['converted'])
        self.assertEqual(saved, self.rows()[(1,)])


if __name__ == "__main__":
    unittest.main()
