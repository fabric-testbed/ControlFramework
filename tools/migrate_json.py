#!/usr/bin/env python3
# MIT License
#
# Copyright (c) 2026 FABRIC Testbed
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
Rewrite the actor state that is still stored as pickle as JSON.

From 2.2.0 an actor reads both formats and, with FABRIC_SERIALIZATION_WRITE=json, writes JSON; a row it
has not saved since keeps its pickle. This tool converts those rows, so that reading pickle can later be
removed.

For every pickled row it loads the pickle through the restricted unpickler, as the actor does, encodes it
as JSON, decodes that, and compares the result with the pickle load field by field and in which objects
are shared. A row is written only if the two agree. The one difference allowed is the one 2.1.0 removed on
purpose: a component's labels.bdf / labels.numa being the same list as its label_allocations.bdf / numa.
JSON keeps them as separate lists, as new allocations already are.

A row is rewritten only if it still holds the pickle that was read, so the actor may keep running: a row it
saves in the meantime is left as the actor wrote it. Rows are read in pages ordered by primary key, so no
long transaction is held open.

Without --apply nothing is written, and on Postgres the connection is read-only.

Once rows are JSON, 2.1.0 and earlier cannot read them. Run with --apply only after every actor runs 2.2.0
with FABRIC_SERIALIZATION_WRITE=json and going back to 2.1.0 is no longer needed.

Run inside the actor container (the images install it in /usr/src/app):
  docker exec <actor> python3 /usr/src/app/migrate_json.py              # dry run
  docker exec <actor> python3 /usr/src/app/migrate_json.py --apply
It exits with 2 if any row was refused; those rows stay pickle and are listed with their primary keys.
"""
import argparse
import json
import logging
import re
import sys
import time
from collections import Counter, defaultdict
from typing import Dict, List, Optional, Tuple

import yaml
from sqlalchemy import create_engine, inspect, text
from sqlalchemy.engine import Engine

# Tables whose properties column holds a serialized object, and their primary keys
TABLES: Dict[str, Tuple[str, ...]] = {
    'Actors': ('act_id',),
    'Clients': ('clt_id',),
    'ConfigMappings': ('cfgm_id',),
    'Proxies': ('prx_id',),
    'Sites': ('site_id',),
    'Delegations': ('dlg_id',),
    'Poas': ('poa_id',),
    'Slices': ('slc_id',),
    'Units': ('unt_id',),
    'Links': ('reservation_id', 'node_id'),
    'Reservations': ('rsv_id',),
}

DEFAULT_CONFIG = '/etc/fabric/actor/config/config.yaml'

# A pickle starts with the PROTO opcode; a JSON document with '{'
_PICKLE_START = b'\x80'

# Sharing that pickle has and JSON intentionally does not: a component's labels.bdf / numa being the very
# list in its label_allocations (see NetworkNodeInventory, which now copies them)
_ALLOWED_LOST_SHARING = re.compile(
    r"(?P<p>.*)\['labels'\]\['(?P<f>bdf|numa)'\] -> (?P=p)\['label_allocations'\]\['(?P=f)'\]")

_INDEX = re.compile(r"\[(?:\d+|'[^']*'|\"[^\"]*\")\]")


class _Config:
    """
    The container configuration as decoding needs it. ActorDatabase.__setstate__ reads the database
    settings (it builds an engine but does not connect). No peers are listed, so a stored proxy keeps
    the Kafka topic it was saved with rather than taking this container's; the migration does not change
    what is stored.
    """
    def __init__(self, database: dict):
        self.database = database

    def get_peers_dict(self) -> dict:
        return {}

    def get_global_config(self):
        return self

    def get_database(self) -> dict:
        return self.database


def setup_globals(database: dict, log: logging.Logger):
    from fabric_cf.actor.core.container.globals import GlobalsSingleton
    g = GlobalsSingleton.get()
    g.config = _Config(database)
    g.log = log
    g.initialized = True


_UUID = re.compile(r'[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}')
_ERRORS = ('pickle load failed', 'json encode failed', 'json decode failed', 'compare failed')


def _shape(problem: str) -> str:
    """A problem without stored values or names, to aggregate: field path and kind of difference."""
    if problem.startswith(_ERRORS):
        return _UUID.sub('<id>', problem)
    path, _, rest = problem.partition(': ')
    # Field names stay; dict keys (component, interface, reservation names) and indices go
    path = _INDEX.sub(lambda m: m.group(0) if re.fullmatch(r"\['_?[a-z_]+'\]", m.group(0)) else '[k]',
                      _UUID.sub('<id>', path))
    if rest.startswith('length'):
        return f'{path}: length differs'
    if rest.startswith(('only in', 'sharing only in')):
        return f'{path}: {rest}'
    m = re.match(r'(\w+) .* != (\w+) ', rest)
    if m and m.group(1) != m.group(2):
        return f'{path}: {m.group(1)} != {m.group(2)}'
    return f'{path}: value differs'


def _error(stage: str, e: Exception) -> str:
    return f'{stage}: {type(e).__name__}: {str(e)[:200]}'


def convert(blob: bytes) -> Tuple[Optional[bytes], List[str]]:
    """
    The JSON to store in place of a pickled row, or None and the reasons it is not safe to write.
    """
    from fabric_cf.actor.core.util.json_codec import JsonCodec
    from fabric_cf.actor.core.util.json_compare import differences, sharing
    from fabric_cf.actor.security.restricted_unpickler import restricted_loads

    try:
        obj = restricted_loads(blob)
    except Exception as e:
        return None, [_error('pickle load failed', e)]
    try:
        encoded = JsonCodec.dumps(obj).encode('utf-8')
    except Exception as e:
        return None, [_error('json encode failed', e)]
    try:
        from_json = JsonCodec.from_bytes(encoded)
    except Exception as e:
        return None, [_error('json decode failed', e)]
    try:
        # A fresh load: obj itself may have been touched by encoding
        from_pickle = restricted_loads(blob)
        problems = differences(from_pickle, from_json)
        shared_pickle, shared_json = set(sharing(from_pickle)), set(sharing(from_json))
    except Exception as e:
        return None, [_error('compare failed', e)]
    problems += [f'{s.split(" -> ")[0]}: sharing only in pickle' for s in sorted(shared_pickle - shared_json)
                 if not _ALLOWED_LOST_SHARING.fullmatch(s)]
    problems += [f'{s.split(" -> ")[0]}: sharing only in json' for s in sorted(shared_json - shared_pickle)]
    if problems:
        return None, problems
    return encoded, []


def migrate(engine: Engine, *, tables: List[str], apply: bool, page: int = 200,
            log: logging.Logger = logging.getLogger(__name__)) -> dict:
    """Convert the pickled rows of the given tables; returns counts per table and the problems found."""
    report = {'apply': apply, 'tables': {}, 'problems': {}}
    problems = defaultdict(lambda: {'rows': 0, 'samples': []})
    existing = set(inspect(engine).get_table_names())

    for table in tables:
        keys = TABLES[table]
        if table not in existing:
            continue
        cols = ', '.join(keys)
        after = ' and '.join(f'{k} = :k{i}' for i, k in enumerate(keys))
        stats = Counter()
        started = time.time()
        last = None
        while True:
            where = ''
            params = {'n': page}
            if last is not None:
                where = f"where ({cols}) > ({', '.join(f':k{i}' for i in range(len(keys)))})"
                params.update({f'k{i}': v for i, v in enumerate(last)})
            with engine.connect() as conn:
                rows = conn.execute(text(f'select {cols}, properties from "{table}" {where} '
                                         f'order by {cols} limit :n'), params).fetchall()
            if not rows:
                break
            last = tuple(rows[-1][:len(keys)])

            updates = []
            for row in rows:
                pk, blob = tuple(row[:len(keys)]), row[-1]
                stats['rows'] += 1
                if blob is None:
                    stats['empty'] += 1
                    continue
                blob = bytes(blob)
                if blob[:1] != _PICKLE_START:
                    stats['json'] += 1
                    continue
                stats['pickle'] += 1
                encoded, found = convert(blob)
                if found:
                    stats['refused'] += 1
                    for shape in sorted({_shape(p) for p in found})[:10]:
                        entry = problems[f'{table} | {shape}']
                        entry['rows'] += 1
                        if len(entry['samples']) < 5:
                            entry['samples'].append(pk[0] if len(pk) == 1 else list(pk))
                    continue
                stats['pickle_bytes'] += len(blob)
                stats['json_bytes'] += len(encoded)
                updates.append((pk, blob, encoded))

            if not apply:
                stats['convertible'] += len(updates)
                continue
            with engine.begin() as conn:
                for pk, old, new in updates:
                    params = {f'k{i}': v for i, v in enumerate(pk)}
                    params.update(old=old, new=new)
                    result = conn.execute(text(f'update "{table}" set properties = :new '
                                               f'where {after} and properties = :old'), params)
                    # Not 1: the actor saved or removed the row after it was read; leave it be
                    stats['converted' if result.rowcount == 1 else 'changed_meanwhile'] += 1
            log.info(f'{table}: {stats["rows"]} rows read, {stats["converted"]} converted')

        stats['seconds'] = round(time.time() - started, 1)
        report['tables'][table] = dict(stats)
        log.info(f'{table}: {dict(stats)}')

    report['problems'] = {k: dict(v) for k, v in sorted(problems.items(), key=lambda kv: -kv[1]['rows'])}
    return report


def engine_from_config(database: dict, apply: bool) -> Engine:
    url = (f"postgresql+psycopg2://{database['db-user']}:{database['db-password']}@{database['db-host']}/"
           f"{database['db-name']}")
    # A dry run cannot write: Postgres rejects any write on these connections
    connect_args = {} if apply else {'options': '-c default_transaction_read_only=on'}
    return create_engine(url, connect_args=connect_args)


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description='Rewrite pickled actor state as JSON (dry run unless --apply)')
    parser.add_argument('-c', '--config', default=DEFAULT_CONFIG, help=f'actor config (default {DEFAULT_CONFIG})')
    parser.add_argument('--apply', action='store_true', help='write the converted rows (default: only report)')
    parser.add_argument('--tables', default=','.join(TABLES),
                        help='comma-separated tables (default: all with stored objects)')
    parser.add_argument('--page', type=int, default=200, help='rows read and written per transaction')
    parser.add_argument('--report', help='also write the report as JSON to this file')
    parser.add_argument('-v', '--verbose', action='store_true')
    args = parser.parse_args(argv)

    tables = [t.strip() for t in args.tables.split(',') if t.strip()]
    unknown = [t for t in tables if t not in TABLES]
    if unknown:
        parser.error(f'unknown tables {unknown}; choose from {list(TABLES)}')

    log = logging.getLogger('migrate_json')
    logging.basicConfig(stream=sys.stderr, level=logging.INFO if args.verbose else logging.WARNING,
                        format='%(asctime)s %(levelname)s %(message)s')
    with open(args.config) as f:
        database = yaml.safe_load(f)['database']
    setup_globals(database, log)

    if args.apply:
        from fabric_mb.message_bus.json_payload import write_format, WRITE_JSON
        if write_format() != WRITE_JSON:
            log.warning('FABRIC_SERIALIZATION_WRITE is not json here; an actor still writing pickle turns '
                        'the rows it saves back into pickle')

    report = migrate(engine_from_config(database, args.apply), tables=tables, apply=args.apply,
                     page=args.page, log=log)
    if args.report:
        with open(args.report, 'w') as f:
            json.dump(report, f, indent=1, default=str)

    done = 'converted' if args.apply else 'convertible'
    print(f"{'Applied' if args.apply else 'Dry run (nothing written)'}")
    for table, s in report['tables'].items():
        print(f"  {table:15} rows {s.get('rows', 0):>8}  json {s.get('json', 0):>8}  "
              f"pickle {s.get('pickle', 0):>8}  {done} {s.get(done, 0):>8}  refused {s.get('refused', 0):>6}"
              + (f"  changed meanwhile {s['changed_meanwhile']}" if s.get('changed_meanwhile') else ''))
    if report['problems']:
        print('Refused (left as pickle):')
        for shape, p in report['problems'].items():
            print(f"  {p['rows']:>6}  {shape}  e.g. {p['samples']}")
    return 2 if report['problems'] else 0


if __name__ == '__main__':
    sys.exit(main())
