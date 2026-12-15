#!/usr/bin/env python3
# MIT License
#
# Copyright (c) 2020 FABRIC Testbed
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
JSON encoding of the objects the actors persist and exchange, in place of pickle.

Each persisted class already says what it keeps through __getstate__ / __setstate__. The codec
writes that state as a JSON tree in which every object carries a type tag, and reads it back by
creating the object without __init__ and handing the decoded state to __setstate__, as pickle does.

Unlike pickle, decoding only creates the types listed in json_types.TYPES, so a stored or received
document cannot run code. Encoding an unlisted type fails, so a new persisted class must be listed.

Format:
  None, bool, int, float, str        as themselves
  list                               JSON array
  dict with str keys, no "$t" key    JSON object
  any other dict                     {"$t": "dict", "items": [[key, value], ...]}
  tuple / set / frozenset            {"$t": "tuple" | "set" | "frozenset", "items": [...]}
  bytes                              {"$t": "bytes", "v": base64}
  datetime / date / timedelta        {"$t": "datetime" | "date" | "timedelta", "v": ...}
  listed Enum                        {"$t": tag, "v": member name}
  listed FIM sliver                  {"$t": tag, "v": ABCPropertyGraph.sliver_to_dict(...)}
  listed FIM value (to_json)         {"$t": tag, "v": to_json() string}
  listed class                       {"$t": tag, "$v": version, "s": encoded state}

A cycle raises; an object reached twice is written twice and read back as two copies.
"""
from __future__ import annotations

import base64
import importlib
import json
import threading
from datetime import datetime, date, timedelta
from enum import Enum
from typing import Any, Dict, Tuple

TAG = "$t"
VERSION = "$v"
STATE = "s"
VALUE = "v"
ITEMS = "items"

KIND_CLASS = "class"
KIND_ENUM = "enum"
KIND_SLIVER = "sliver"
KIND_FIM_VALUE = "fim_value"

RESERVED_TAGS = {"dict", "tuple", "set", "frozenset", "bytes", "datetime", "date", "timedelta"}


class JsonCodecException(Exception):
    pass


class _Entry:
    __slots__ = ("tag", "path", "kind", "version", "cls")

    def __init__(self, tag: str, path: str, kind: str, version: int):
        self.tag = tag
        self.path = path
        self.kind = kind
        self.version = version
        self.cls = None


class JsonCodec:
    """
    Encodes to and decodes from JSON the types listed in json_types.TYPES.
    """
    _lock = threading.Lock()
    _by_tag: Dict[str, _Entry] = None
    _by_type: Dict[type, _Entry] = None

    @classmethod
    def _load(cls):
        if cls._by_tag is not None:
            return
        with cls._lock:
            if cls._by_tag is not None:
                return
            from fabric_cf.actor.core.util.json_types import TYPES
            by_tag = {}
            by_type = {}
            for tag, path, kind, version in TYPES:
                if tag in RESERVED_TAGS or tag in by_tag:
                    raise JsonCodecException(f"Duplicate or reserved JSON tag {tag}")
                entry = _Entry(tag=tag, path=path, kind=kind, version=version)
                module_name, _, qualname = path.partition(":")
                target = importlib.import_module(module_name)
                for part in qualname.split("."):
                    target = getattr(target, part)
                entry.cls = target
                if target in by_type:
                    raise JsonCodecException(f"{path} is listed twice")
                by_tag[tag] = entry
                by_type[target] = entry
            cls._by_type = by_type
            cls._by_tag = by_tag

    # ---------------------------------------------------------------- encoding
    @classmethod
    def dumps(cls, obj: Any) -> str:
        return json.dumps(cls.encode(obj), separators=(",", ":"))

    @classmethod
    def encode(cls, obj: Any) -> Any:
        cls._load()
        return cls._encode(obj, set())

    @classmethod
    def _encode(cls, obj: Any, active: set) -> Any:
        if obj is None or isinstance(obj, (bool, int, float, str)) and not isinstance(obj, Enum):
            return obj

        oid = id(obj)
        if oid in active:
            raise JsonCodecException(f"Cycle through {type(obj).__qualname__}")
        active.add(oid)
        try:
            return cls._encode_value(obj, active)
        finally:
            active.discard(oid)

    @classmethod
    def _encode_value(cls, obj: Any, active: set) -> Any:
        t = type(obj)
        if t is list:
            return [cls._encode(v, active) for v in obj]
        if t is dict:
            if all(type(k) is str for k in obj) and TAG not in obj:
                return {k: cls._encode(v, active) for k, v in obj.items()}
            return {TAG: "dict", ITEMS: [[cls._encode(k, active), cls._encode(v, active)] for k, v in obj.items()]}
        if t in (tuple, set, frozenset):
            items = obj if t is tuple else sorted(obj, key=repr)
            return {TAG: t.__name__, ITEMS: [cls._encode(v, active) for v in items]}
        if t is bytes:
            return {TAG: "bytes", VALUE: base64.b64encode(obj).decode("ascii")}
        if t is datetime:
            return {TAG: "datetime", VALUE: obj.isoformat()}
        if t is date:
            return {TAG: "date", VALUE: obj.isoformat()}
        if t is timedelta:
            return {TAG: "timedelta", VALUE: [obj.days, obj.seconds, obj.microseconds]}

        entry = cls._by_type.get(t)
        if entry is None:
            raise JsonCodecException(f"{t.__module__}.{t.__qualname__} is not listed in json_types.TYPES")

        if entry.kind == KIND_ENUM:
            return {TAG: entry.tag, VALUE: obj.name}
        if entry.kind == KIND_SLIVER:
            from fim.graph.abc_property_graph import ABCPropertyGraph
            return {TAG: entry.tag, VALUE: ABCPropertyGraph.sliver_to_dict(obj)}
        if entry.kind == KIND_FIM_VALUE:
            return {TAG: entry.tag, VALUE: obj.to_json()}

        getstate = getattr(obj, "__getstate__", None)
        # object.__getstate__ only exists from Python 3.11; it returns None for an empty __dict__
        state = getstate() if getstate is not None else obj.__dict__
        if state is None:
            state = {}
        if not isinstance(state, dict):
            raise JsonCodecException(f"{entry.tag}.__getstate__ must return a dict, not {type(state).__name__}")
        return {TAG: entry.tag, VERSION: entry.version, STATE: cls._encode(state, active)}

    # ---------------------------------------------------------------- decoding
    @classmethod
    def loads(cls, s: str | bytes) -> Any:
        return cls.decode(json.loads(s))

    @classmethod
    def decode(cls, data: Any) -> Any:
        cls._load()
        return cls._decode(data)

    @classmethod
    def _decode(cls, data: Any) -> Any:
        if data is None or isinstance(data, (bool, int, float, str)):
            return data
        if isinstance(data, list):
            return [cls._decode(v) for v in data]
        if not isinstance(data, dict):
            raise JsonCodecException(f"Unexpected JSON value {type(data).__name__}")
        tag = data.get(TAG)
        if tag is None:
            return {k: cls._decode(v) for k, v in data.items()}

        if tag == "dict":
            return {cls._hashable(cls._decode(k)): cls._decode(v) for k, v in data[ITEMS]}
        if tag == "tuple":
            return tuple(cls._decode(v) for v in data[ITEMS])
        if tag == "set":
            return {cls._hashable(cls._decode(v)) for v in data[ITEMS]}
        if tag == "frozenset":
            return frozenset(cls._hashable(cls._decode(v)) for v in data[ITEMS])
        if tag == "bytes":
            return base64.b64decode(data[VALUE])
        if tag == "datetime":
            return datetime.fromisoformat(data[VALUE])
        if tag == "date":
            return date.fromisoformat(data[VALUE])
        if tag == "timedelta":
            days, seconds, microseconds = data[VALUE]
            return timedelta(days=days, seconds=seconds, microseconds=microseconds)

        entry = cls._by_tag.get(tag)
        if entry is None:
            raise JsonCodecException(f"Unknown JSON type tag {tag!r}")

        if entry.kind == KIND_ENUM:
            return entry.cls[data[VALUE]]
        if entry.kind == KIND_SLIVER:
            return cls._sliver_from_dict(entry, data[VALUE])
        if entry.kind == KIND_FIM_VALUE:
            return entry.cls.from_json(data[VALUE])

        state = cls._decode(data.get(STATE, {}))
        version = data.get(VERSION, entry.version)
        if version != entry.version:
            migrate = getattr(entry.cls, "json_migrate", None)
            if version > entry.version or migrate is None:
                raise JsonCodecException(f"{tag} version {version} cannot be read by version {entry.version}")
            state = migrate(state=state, from_version=version)
        obj = entry.cls.__new__(entry.cls)
        setstate = getattr(obj, "__setstate__", None)
        if setstate is not None:
            setstate(state)
        else:
            obj.__dict__.update(state)
        return obj

    @staticmethod
    def _hashable(v: Any) -> Any:
        if isinstance(v, list):
            return tuple(v)
        return v

    @staticmethod
    def _sliver_from_dict(entry: _Entry, d: dict):
        from fim.graph.abc_property_graph import ABCPropertyGraph
        name = entry.cls.__name__
        builders = {
            "NodeSliver": ABCPropertyGraph.build_deep_node_sliver_from_dict,
            "NetworkServiceSliver": ABCPropertyGraph.build_deep_ns_sliver_from_dict,
            "ComponentSliver": ABCPropertyGraph.build_deep_component_sliver_from_dict,
            "InterfaceSliver": ABCPropertyGraph.build_deep_interface_sliver_from_dict,
        }
        builder = builders.get(name)
        if builder is None:
            raise JsonCodecException(f"No JSON builder for sliver type {name}")
        return builder(props=d)

    @classmethod
    def listed_types(cls) -> Tuple[type, ...]:
        cls._load()
        return tuple(cls._by_type)
