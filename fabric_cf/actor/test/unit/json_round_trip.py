"""
Round-trip harness: an object read back from JSON must equal the same object read back from pickle,
field by field, at any depth. Pickle is the reference because it is what the actors use today.
"""
import ipaddress
import pickle
from datetime import datetime, date, timedelta
from enum import Enum
from typing import Any, List

from fabric_cf.actor.core.util.json_codec import JsonCodec

_SCALARS = (type(None), bool, int, float, str, bytes, datetime, date, timedelta, Enum)


def _empty_gateway(v: Any) -> bool:
    # Slivers read from a graph by fabric-fim before 2.0.2 carry a Gateway without labels where no
    # gateway was set; from JSON they come back with None. Every reader treats the two alike: the
    # broker checks gateway and gateway.lab, the AM net handler rejects both, and Gateway.subnet is
    # None for both.
    return type(v).__name__ == "Gateway" and getattr(v, "lab", None) is None


def _same_ip(a: Any, b: Any) -> bool:
    # The AM stores management_ip as a str, bypassing NodeSliver.set_management_ip; JSON reads it back
    # through the setter as an IPv4Address/IPv6Address. Every reader passes it through str() or only
    # tests it for None.
    kinds = (str, ipaddress.IPv4Address, ipaddress.IPv6Address)
    return isinstance(a, kinds) and isinstance(b, kinds) and type(a) is not type(b) and str(a) == str(b)


def differences(a: Any, b: Any, path: str = "", out: List[str] = None, visited: set = None) -> List[str]:
    out = [] if out is None else out
    # Loaded objects link back to their owners (e.g. policy.actor), so pairs already compared are skipped
    visited = set() if visited is None else visited
    if (a is None or _empty_gateway(a)) and (b is None or _empty_gateway(b)) or _same_ip(a, b):
        return out
    if not isinstance(a, _SCALARS):
        if (id(a), id(b)) in visited:
            return out
        visited.add((id(a), id(b)))
    if type(a) is not type(b):
        out.append(f"{path or '.'}: {type(a).__name__} {a!r:.80} != {type(b).__name__} {b!r:.80}")
        return out
    if isinstance(a, _SCALARS):
        if not _equal(a, b):
            out.append(f"{path or '.'}: {a!r:.80} != {b!r:.80}")
    elif isinstance(a, dict):
        _compare_dicts(a, b, path, out, visited)
    elif isinstance(a, (list, tuple)):
        if len(a) != len(b):
            out.append(f"{path}: length {len(a)} != {len(b)}")
        for i, (x, y) in enumerate(zip(a, b)):
            differences(x, y, f"{path}[{i}]", out, visited)
    elif isinstance(a, (set, frozenset)):
        if {_key(v) for v in a} != {_key(v) for v in b}:
            out.append(f"{path}: {sorted(_key(v) for v in a)!r:.80} != {sorted(_key(v) for v in b)!r:.80}")
    elif hasattr(a, "__dict__"):
        # Not through differences(): the state dicts are temporaries whose ids can be reused
        _compare_dicts(_state(a), _state(b), path, out, visited)
    elif not _equal(a, b):
        out.append(f"{path or '.'}: {a!r:.80} != {b!r:.80}")
    return out


def _equal(a: Any, b: Any) -> bool:
    try:
        return bool(a == b)
    except (ValueError, TypeError):
        # e.g. numpy arrays, whose == is element-wise
        return repr(a) == repr(b)


def _compare_dicts(a: dict, b: dict, path: str, out: List[str], visited: set):
    ka, kb = _keys(a), _keys(b)
    for k in sorted(set(ka) | set(kb)):
        if k not in ka or k not in kb:
            out.append(f"{path}[{k}]: only in {'pickle' if k in ka else 'json'}")
        else:
            differences(a[ka[k]], b[kb[k]], f"{path}[{k}]", out, visited)


def _keys(d: dict) -> dict:
    # Keys may be objects (IDs, enums); compare them by a stable rendering
    return {_key(k): k for k in d}


def _key(k: Any) -> str:
    if hasattr(k, "__dict__") and not isinstance(k, Enum):
        return f"{type(k).__name__}{sorted((n, repr(v)) for n, v in vars(k).items())}"
    return repr(k)


# Runtime objects that __setstate__ builds the same way after either load (database connections,
# loggers, locks, queues); they never compare equal, and are not stored
_RUNTIME_MODULES = ("sqlalchemy", "logging", "threading", "queue", "_thread", "fabric_cf.actor.db.psql_database",
                    "multiprocessing", "concurrent")


def _state(obj: Any) -> dict:
    # Compare what each object holds after loading, the runtime fields __setstate__ resets included
    return {k: v for k, v in vars(obj).items()
            if not type(v).__module__.startswith(_RUNTIME_MODULES) and "lock" not in type(v).__name__.lower()}


def sharing(obj: Any) -> List[str]:
    """Every place an object is reached again, as 'path -> path where it was first reached'."""
    first = {}
    out = []

    def walk(v, path):
        if isinstance(v, _SCALARS):
            return
        # Sharing of an immutable value cannot be observed (and Python shares equal constant tuples)
        if isinstance(v, (tuple, frozenset)):
            for i, x in enumerate(v if isinstance(v, tuple) else ()):
                walk(x, f"{path}[{i}]")
            return
        if id(v) in first:
            out.append(f"{path} -> {first[id(v)]}")
            return
        first[id(v)] = path
        if isinstance(v, dict):
            for k in sorted(v, key=_key):
                walk(v[k], f"{path}[{_key(k)}]")
        elif isinstance(v, (list, tuple)):
            for i, x in enumerate(v):
                walk(x, f"{path}[{i}]")
        elif isinstance(v, (set, frozenset)):
            return
        elif hasattr(v, "__dict__"):
            # Not through walk(): the state dict is a temporary, and its id could be reused
            state = _state(v)
            for k in sorted(state):
                walk(state[k], f"{path}[{k!r}]")

    walk(obj, "")
    return out


def round_trip(obj: Any) -> Any:
    """Encode to JSON text and decode; fails on any difference from pickle, in values or in which
    objects are shared."""
    from_json = JsonCodec.loads(JsonCodec.dumps(obj))
    from_pickle = pickle.loads(pickle.dumps(obj))
    diffs = differences(from_pickle, from_json)
    shared_pickle, shared_json = sharing(from_pickle), sharing(from_json)
    if shared_pickle != shared_json:
        diffs.append("sharing differs: pickle shares " + "; ".join(sorted(set(shared_pickle) - set(shared_json))[:5])
                     + " | json shares " + "; ".join(sorted(set(shared_json) - set(shared_pickle))[:5]))
    if diffs:
        raise AssertionError("JSON round trip differs from pickle:\n  " + "\n  ".join(diffs[:40]))
    return from_json
