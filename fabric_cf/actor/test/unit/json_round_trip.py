"""
Round-trip harness: an object read back from JSON must equal the same object read back from pickle,
field by field, at any depth. Pickle is the reference because it is what the actors use today.
"""
import pickle
from typing import Any

from fabric_cf.actor.core.util.json_codec import JsonCodec
from fabric_cf.actor.core.util.json_compare import differences, sharing  # noqa: F401 (used by the tests)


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
