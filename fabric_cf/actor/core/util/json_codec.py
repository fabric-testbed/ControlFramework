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
  listed object reached again        {"$t": "ref", "$id": n}, the first copy carrying "$id": n

As with pickle, a listed object (class, sliver or FIM value) reached more than once in a document is
read back as one shared object, and cycles through listed classes are kept. Lists, dicts and sets
reached twice are written twice and read back as copies.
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
REF = "ref"
REF_ID = "$id"

KIND_CLASS = "class"
KIND_ENUM = "enum"
KIND_SLIVER = "sliver"
KIND_FIM_VALUE = "fim_value"

RESERVED_TAGS = {"dict", "tuple", "set", "frozenset", "bytes", "datetime", "date", "timedelta", REF}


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
        return _Encoder(cls._by_type).encode(obj)

    # ---------------------------------------------------------------- storage
    @classmethod
    def to_bytes(cls, obj: Any) -> bytes:
        """
        Encode an object for a database properties column, in the format chosen by
        FABRIC_SERIALIZATION_WRITE ("pickle" unless set to "json"), the same setting the message bus
        uses. from_bytes reads both, so a release that reads JSON can be deployed everywhere while it
        still writes pickle, and JSON switched on once every actor runs it.
        """
        from fabric_mb.message_bus.json_payload import write_format, WRITE_PICKLE
        if write_format() == WRITE_PICKLE:
            import pickle
            return pickle.dumps(obj)
        return cls.dumps(obj).encode("utf-8")

    @classmethod
    def from_bytes(cls, blob: bytes | memoryview | None) -> Any:
        """
        Decode a database properties column. A row written before the switch to JSON is a pickle, which
        always starts with the protocol byte 0x80 where a JSON document starts with '{'; it is read
        through the restricted unpickler and is rewritten as JSON the next time it is saved.
        """
        if blob is None:
            return None
        blob = bytes(blob)
        if blob[:1] == b"\x80":
            from fabric_cf.actor.security.restricted_unpickler import restricted_loads
            return restricted_loads(blob)
        return cls.loads(blob)

    # ---------------------------------------------------------------- decoding
    @classmethod
    def loads(cls, s: str | bytes) -> Any:
        return cls.decode(json.loads(s))

    @classmethod
    def decode(cls, data: Any) -> Any:
        cls._load()
        return _Decoder(cls._by_tag).decode(data)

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


class _Encoder:
    """One encoding: remembers the listed objects it has written, so that an object reached again is
    written as a reference to the first copy and read back as the same object, as with pickle."""

    def __init__(self, by_type: Dict[type, _Entry]):
        self.by_type = by_type
        # id(obj) -> [obj, written document]; obj is kept so that its id is not reused meanwhile
        self.written: Dict[int, list] = {}
        self.next_id = 0
        self.containers = set()

    def _container(self, obj: Any, t: type) -> Any:
        if t is list:
            return [self.encode(v) for v in obj]
        if t is dict:
            if all(type(k) is str for k in obj) and TAG not in obj:
                return {k: self.encode(v) for k, v in obj.items()}
            return {TAG: "dict", ITEMS: [[self.encode(k), self.encode(v)] for k, v in obj.items()]}
        items = obj if t is tuple else sorted(obj, key=repr)
        return {TAG: t.__name__, ITEMS: [self.encode(v) for v in items]}

    def encode(self, obj: Any) -> Any:
        if obj is None or isinstance(obj, (bool, int, float, str)) and not isinstance(obj, Enum):
            return obj
        t = type(obj)
        if t in (list, dict, tuple, set, frozenset):
            # Containers are not shared by reference, so one that contains itself cannot be written
            if id(obj) in self.containers:
                raise JsonCodecException(f"Cycle through a {t.__name__}")
            self.containers.add(id(obj))
            try:
                return self._container(obj, t)
            finally:
                self.containers.discard(id(obj))
        if t is bytes:
            return {TAG: "bytes", VALUE: base64.b64encode(obj).decode("ascii")}
        if t is datetime:
            return {TAG: "datetime", VALUE: obj.isoformat()}
        if t is date:
            return {TAG: "date", VALUE: obj.isoformat()}
        if t is timedelta:
            return {TAG: "timedelta", VALUE: [obj.days, obj.seconds, obj.microseconds]}

        entry = self.by_type.get(t)
        if entry is None:
            raise JsonCodecException(f"{t.__module__}.{t.__qualname__} is not listed in json_types.TYPES")
        if entry.kind == KIND_ENUM:
            return {TAG: entry.tag, VALUE: obj.name}

        seen = self.written.get(id(obj))
        if seen is not None:
            doc = seen[1]
            if REF_ID not in doc:
                doc[REF_ID] = self.next_id
                self.next_id += 1
            return {TAG: REF, REF_ID: doc[REF_ID]}

        if entry.kind == KIND_SLIVER:
            from fim.graph.abc_property_graph import ABCPropertyGraph
            doc = {TAG: entry.tag, VALUE: ABCPropertyGraph.sliver_to_dict(obj)}
            self.written[id(obj)] = [obj, doc]
            return doc
        if entry.kind == KIND_FIM_VALUE:
            doc = {TAG: entry.tag, VALUE: obj.to_json()}
            self.written[id(obj)] = [obj, doc]
            return doc

        # Registered before its state is written, so that a cycle back to it becomes a reference
        doc = {TAG: entry.tag, VERSION: entry.version}
        self.written[id(obj)] = [obj, doc]
        getstate = getattr(obj, "__getstate__", None)
        # object.__getstate__ only exists from Python 3.11; it returns None for an empty __dict__
        state = getstate() if getstate is not None else obj.__dict__
        if state is None:
            state = {}
        if not isinstance(state, dict):
            raise JsonCodecException(f"{entry.tag}.__getstate__ must return a dict, not {type(state).__name__}")
        doc[STATE] = self.encode(state)
        return doc


class _Decoder:
    """One decoding: reads documents in the order they were written, so the first copy of a shared
    object is always read before any reference to it."""

    def __init__(self, by_tag: Dict[str, _Entry]):
        self.by_tag = by_tag
        self.read: Dict[int, Any] = {}

    def decode(self, data: Any) -> Any:
        if data is None or isinstance(data, (bool, int, float, str)):
            return data
        if isinstance(data, list):
            return [self.decode(v) for v in data]
        if not isinstance(data, dict):
            raise JsonCodecException(f"Unexpected JSON value {type(data).__name__}")
        tag = data.get(TAG)
        if tag is None:
            return {k: self.decode(v) for k, v in data.items()}

        if tag == "dict":
            result = {}
            for k, v in data[ITEMS]:
                key = JsonCodec._hashable(self.decode(k))
                result[key] = self.decode(v)
            return result
        if tag == "tuple":
            return tuple(self.decode(v) for v in data[ITEMS])
        if tag == "set":
            return {JsonCodec._hashable(self.decode(v)) for v in data[ITEMS]}
        if tag == "frozenset":
            return frozenset(JsonCodec._hashable(self.decode(v)) for v in data[ITEMS])
        if tag == "bytes":
            return base64.b64decode(data[VALUE])
        if tag == "datetime":
            return datetime.fromisoformat(data[VALUE])
        if tag == "date":
            return date.fromisoformat(data[VALUE])
        if tag == "timedelta":
            days, seconds, microseconds = data[VALUE]
            return timedelta(days=days, seconds=seconds, microseconds=microseconds)
        if tag == REF:
            ref = data.get(REF_ID)
            if ref not in self.read:
                raise JsonCodecException(f"Reference to unknown object {ref!r}")
            return self.read[ref]

        entry = self.by_tag.get(tag)
        if entry is None:
            raise JsonCodecException(f"Unknown JSON type tag {tag!r}")

        if entry.kind == KIND_ENUM:
            return entry.cls[data[VALUE]]
        if entry.kind == KIND_SLIVER:
            return self._remember(data, JsonCodec._sliver_from_dict(entry, data[VALUE]))
        if entry.kind == KIND_FIM_VALUE:
            return self._remember(data, entry.cls.from_json(data[VALUE]))

        # Created and remembered before its state is read, so that a cycle back to it resolves
        obj = self._remember(data, entry.cls.__new__(entry.cls))
        state = self.decode(data.get(STATE, {}))
        version = data.get(VERSION, entry.version)
        if version != entry.version:
            migrate = getattr(entry.cls, "json_migrate", None)
            if version > entry.version or migrate is None:
                raise JsonCodecException(f"{tag} version {version} cannot be read by version {entry.version}")
            state = migrate(state=state, from_version=version)
        setstate = getattr(obj, "__setstate__", None)
        if setstate is not None:
            setstate(state)
        else:
            obj.__dict__.update(state)
        return obj

    def _remember(self, data: dict, obj: Any) -> Any:
        ref = data.get(REF_ID)
        if ref is not None:
            if ref in self.read:
                raise JsonCodecException(f"Object id {ref!r} is defined twice")
            self.read[ref] = obj
        return obj
