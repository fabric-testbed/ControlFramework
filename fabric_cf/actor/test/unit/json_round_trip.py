"""
Round-trip harness: an object read back from JSON must equal the same object read back from pickle,
field by field, at any depth. Pickle is the reference because it is what the actors use today.
"""
import pickle
from datetime import datetime, date, timedelta
from enum import Enum
from typing import Any, List

from fabric_cf.actor.core.util.json_codec import JsonCodec

_SCALARS = (type(None), bool, int, float, str, bytes, datetime, date, timedelta, Enum)


def differences(a: Any, b: Any, path: str = "", out: List[str] = None) -> List[str]:
    out = [] if out is None else out
    if type(a) is not type(b):
        out.append(f"{path or '.'}: {type(a).__name__} {a!r:.80} != {type(b).__name__} {b!r:.80}")
        return out
    if isinstance(a, _SCALARS):
        if a != b:
            out.append(f"{path or '.'}: {a!r:.80} != {b!r:.80}")
    elif isinstance(a, dict):
        ka, kb = _keys(a), _keys(b)
        for k in sorted(set(ka) | set(kb)):
            if k not in ka or k not in kb:
                out.append(f"{path}[{k}]: only in {'pickle' if k in ka else 'json'}")
            else:
                differences(a[ka[k]], b[kb[k]], f"{path}[{k}]", out)
    elif isinstance(a, (list, tuple)):
        if len(a) != len(b):
            out.append(f"{path}: length {len(a)} != {len(b)}")
        for i, (x, y) in enumerate(zip(a, b)):
            differences(x, y, f"{path}[{i}]", out)
    elif isinstance(a, (set, frozenset)):
        if {repr(v) for v in a} != {repr(v) for v in b}:
            out.append(f"{path}: {a!r:.80} != {b!r:.80}")
    elif hasattr(a, "__dict__"):
        differences(_state(a), _state(b), path, out)
    elif a != b:
        out.append(f"{path or '.'}: {a!r:.80} != {b!r:.80}")
    return out


def _keys(d: dict) -> dict:
    # Keys may be objects (IDs, enums); compare them by a stable rendering
    return {_key(k): k for k in d}


def _key(k: Any) -> str:
    if hasattr(k, "__dict__") and not isinstance(k, Enum):
        return f"{type(k).__name__}{sorted((n, repr(v)) for n, v in vars(k).items())}"
    return repr(k)


def _state(obj: Any) -> dict:
    # Compare what each object holds after loading, the runtime fields __setstate__ resets included,
    # skipping locks, which never compare equal
    return {k: v for k, v in vars(obj).items() if "lock" not in type(v).__name__.lower()}


def round_trip(obj: Any) -> Any:
    """Encode to JSON text and decode; fails on any difference from pickle."""
    from_json = JsonCodec.loads(JsonCodec.dumps(obj))
    from_pickle = pickle.loads(pickle.dumps(obj))
    diffs = differences(from_pickle, from_json)
    if diffs:
        raise AssertionError("JSON round trip differs from pickle:\n  " + "\n  ".join(diffs[:40]))
    return from_json
