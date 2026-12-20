"""
JsonCodec replaces pickle for the objects the actors persist and exchange. Every object read back
from JSON must equal the one pickle reads back, and decoding must only ever create listed types.
"""
import json
import os
import pickle
import unittest
from datetime import datetime, timezone, timedelta, date

from fim.slivers.attached_components import ComponentSliver, ComponentType, AttachedComponentsInfo
from fim.slivers.capacities_labels import Capacities, Labels, ReservationInfo
from fim.slivers.gateway import Gateway
from fim.slivers.interface_info import InterfaceSliver, InterfaceInfo, InterfaceType
from fim.slivers.network_node import NodeSliver, NodeType
from fim.slivers.network_service import NetworkServiceSliver, ServiceType, NSLayer, NetworkServiceInfo

from fabric_cf.actor.core.core.ticket import Ticket
from fabric_cf.actor.core.core.unit import Unit, UnitState
from fabric_cf.actor.core.core.unit_set import UnitSet
from fabric_cf.actor.core.delegation.resource_ticket import ResourceTicket
from fabric_cf.actor.core.kernel.resource_set import ResourceSet
from fabric_cf.actor.core.time.actor_clock import ActorClock
from fabric_cf.actor.core.time.term import Term
from fabric_cf.actor.core.util.id import ID
from fabric_cf.actor.core.util.json_codec import JsonCodec, JsonCodecException
from fabric_cf.actor.core.util.notice import Notice
from fabric_cf.actor.core.util.resource_type import ResourceType
from fabric_cf.actor.test.unit.json_round_trip import round_trip, differences

START = datetime(2026, 12, 14, 10, 0, tzinfo=timezone.utc)
END = START + timedelta(days=1)


def setUpModule():
    # Term() asks the actor container for its clock; give it one as an actor would have
    global _saved_clock
    _saved_clock = Term.clock
    Term.clock = ActorClock(beginning_of_time=0, cycle_millis=1000)


def tearDownModule():
    Term.clock = _saved_clock


def interface(name: str) -> InterfaceSliver:
    i = InterfaceSliver()
    i.set_name(name)
    i.node_id = f"{name}-id"
    i.set_type(InterfaceType.DedicatedPort)
    i.set_label_allocations(Labels(vlan="100", mac="0C:42:A1:00:00:01", local_name=name))
    i.set_capacities(Capacities(bw=25))
    return i


def vm_sliver() -> NodeSliver:
    n = NodeSliver()
    n.set_name("vm1")
    n.node_id = "vm1-id"
    n.set_type(NodeType.VM)
    n.set_site("RENC")
    n.set_capacities(Capacities(core=4, ram=16, disk=100))
    n.set_capacity_allocations(Capacities(core=4, ram=16, disk=100))
    n.set_label_allocations(Labels(instance="inst-1", instance_parent="renc-w1.fabric-testbed.net"))
    n.set_management_ip("10.1.2.3")
    n.set_reservation_info(ReservationInfo(reservation_id="rid", reservation_state="Active"))
    n.set_node_map(("graph", "bqm-node"))
    c = ComponentSliver()
    c.set_name("nic1")
    c.node_id = "nic1-id"
    c.set_type(ComponentType.SmartNIC)
    c.set_model("ConnectX-6")
    c.set_label_allocations(Labels(bdf=["0000:e2:00.0", "0000:e2:00.1"]))
    ns = NetworkServiceSliver()
    ns.set_name("nic1-l2ovs")
    ns.node_id = "nic1-l2ovs-id"
    ns.set_type(ServiceType.OVS)
    ns.set_layer(NSLayer.L2)
    ns.interface_info = InterfaceInfo()
    ns.interface_info.add_interface(interface("p1"))
    c.network_service_info = NetworkServiceInfo()
    c.network_service_info.add_network_service(ns)
    n.attached_components_info = AttachedComponentsInfo()
    n.attached_components_info.add_device(c)
    return n


def network_sliver() -> NetworkServiceSliver:
    s = NetworkServiceSliver()
    s.set_name("net1")
    s.node_id = "net1-id"
    s.set_type(ServiceType.FABNetv4)
    s.set_layer(NSLayer.L3)
    s.set_site("RENC")
    s.set_gateway(Gateway(lab=Labels(ipv4_subnet="10.133.1.0/24", ipv4="10.133.1.1")))
    s.set_label_allocations(Labels(vlan="200"))
    s.interface_info = InterfaceInfo()
    s.interface_info.add_interface(interface("p2"))
    return s


def unit(sliver=None) -> Unit:
    u = Unit(rid=ID(uid="rid-1"), sliver=sliver or vm_sliver(), slice_id=ID(uid="slice-1"),
             actor_id=ID(uid="actor-1"), properties={"k": "v"}, state=UnitState.ACTIVE,
             rtype=ResourceType(resource_type="VM"))
    u.notices.add(msg="provisioned")
    u.modified = vm_sliver()
    return u


class ValueTest(unittest.TestCase):
    def test_scalars_and_containers(self):
        for v in (None, True, 3, 2.5, "s", [1, "a"], {"a": [1, {"b": None}]}, (1, 2), {3, 1}, frozenset({"x"}),
                  b"\x00\xff", START, START.replace(tzinfo=None), date(2026, 1, 11), timedelta(days=2, seconds=5)):
            with self.subTest(v=v):
                self.assertEqual(v, JsonCodec.loads(JsonCodec.dumps(v)))
                self.assertIs(type(v), type(JsonCodec.loads(JsonCodec.dumps(v))))

    def test_dict_with_object_keys_or_a_tag_key(self):
        d = {ID(uid="a"): 1, ID(uid="b"): 2}
        self.assertEqual(d, JsonCodec.loads(JsonCodec.dumps(d)))
        tagged = {"$t": "Term", "x": 1}
        self.assertEqual(tagged, JsonCodec.loads(JsonCodec.dumps(tagged)))

    def test_output_is_plain_json(self):
        doc = json.loads(JsonCodec.dumps(unit()))
        self.assertEqual("Unit", doc["$t"])
        self.assertEqual(1, doc["$v"])
        self.assertEqual("rid-1", doc["s"]["reservation_id"]["s"]["uid"])
        self.assertEqual({"$t": "UnitState", "v": "ACTIVE"}, doc["s"]["state"])


class RoundTripTest(unittest.TestCase):
    def test_term(self):
        t = round_trip(Term(start=START, end=END, new_start=START + timedelta(hours=1)))
        # __setstate__ resets the cycles; recomputing them works as after pickle
        self.assertEqual(0, t.cycle_start)

    def test_slivers(self):
        round_trip(vm_sliver())
        round_trip(network_sliver())

    def test_empty_slivers_and_empty_containers(self):
        empty = [NodeSliver(), NetworkServiceSliver(), ComponentSliver(), InterfaceSliver()]
        n = NodeSliver()
        n.set_name("vm1")
        n.attached_components_info = AttachedComponentsInfo()
        n.network_service_info = NetworkServiceInfo()
        s = NetworkServiceSliver()
        s.set_name("net1")
        s.interface_info = InterfaceInfo()
        c = ComponentSliver()
        c.set_name("nic1")
        c.network_service_info = NetworkServiceInfo()
        i = InterfaceSliver()
        i.set_name("p1")
        i.interface_info = InterfaceInfo()
        for sliver in empty + [n, s, c, i]:
            with self.subTest(sliver=type(sliver).__name__):
                round_trip(sliver)

    def test_unit(self):
        u = round_trip(unit())
        self.assertEqual("vm1-id", u.get_sliver().node_id)
        self.assertIsNotNone(u.lock)
        round_trip(unit(sliver=network_sliver()))

    def test_ticket(self):
        rt = ResourceTicket(units=1, term=Term(start=START, end=END), rtype=ResourceType(resource_type="VM"),
                            properties={"p": 1}, issuer=ID(uid="broker"), holder=ID(uid="orchestrator"))
        round_trip(Ticket(resource_ticket=rt, delegation_id="del-1"))

    def test_resource_set_with_units(self):
        u = unit()
        us = UnitSet(plugin=None, units={u.get_id(): u})
        rset = ResourceSet(concrete=us, rtype=ResourceType(resource_type="VM"), sliver=vm_sliver())
        rset.previous_sliver = vm_sliver()
        back = round_trip(rset)
        self.assertEqual([u.get_id()], list(back.resources.units.keys()))

    def test_poa_with_request_models(self):
        # A POA stored before the API sent plain dicts (#448) holds the request models; one is on production
        from fabric_cf.actor.core.kernel.poa import Poa
        from fabric_cf.orchestrator.swagger_server.models.poa_post_data_keys import PoaPostDataKeys
        from fabric_cf.orchestrator.swagger_server.models.poa_post_data_vcpu_cpu_map import PoaPostDataVcpuCpuMap
        poa = Poa(poa_id="poa-1", operation="cpupin", sliver_id=ID(uid="sliver-1"),
                  vcpu_cpu_map=[PoaPostDataVcpuCpuMap(vcpu="0", cpu="12")],
                  keys=[PoaPostDataKeys(key="ssh-ed25519 AAAA", comment="c")])
        back = round_trip(poa)
        self.assertEqual("12", back.vcpu_cpu_map[0].cpu)
        self.assertEqual("c", back.keys[0].comment)


class SafetyTest(unittest.TestCase):
    def test_unlisted_type_is_not_written(self):
        class NotListed:
            pass
        with self.assertRaises(JsonCodecException):
            JsonCodec.dumps({"x": NotListed()})

    def test_unknown_tag_is_not_created(self):
        for doc in ('{"$t": "os.system", "s": {}}', '{"$t": "Nope", "v": 1}'):
            with self.assertRaises(JsonCodecException):
                JsonCodec.loads(doc)

    def test_cycle_raises(self):
        a = []
        a.append(a)
        with self.assertRaises(JsonCodecException):
            JsonCodec.dumps(a)

    def test_shared_object_is_read_back_shared(self):
        i = ID(uid="x")
        s = vm_sliver()
        doc = JsonCodec.dumps([i, s, i, s, ID(uid="x")])
        a, b, c, d, e = JsonCodec.loads(doc)
        self.assertIs(a, c)
        self.assertIs(b, d)
        self.assertIsNot(a, e)
        self.assertEqual(2, doc.count('"$t":"ref"'))

    def test_cycle_through_an_object_is_kept(self):
        a = Notice()
        b = Notice()
        a.notice_string = [b]
        b.notice_string = [a]
        ra = JsonCodec.loads(JsonCodec.dumps(a))
        self.assertIs(ra, ra.notice_string[0].notice_string[0])

    def test_reference_to_unknown_object_is_refused(self):
        with self.assertRaises(JsonCodecException):
            JsonCodec.loads('{"$t": "ref", "$id": 7}')

    def test_newer_version_is_refused_older_needs_migration(self):
        doc = json.loads(JsonCodec.dumps(ID(uid="x")))
        doc["$v"] = 2
        with self.assertRaises(JsonCodecException):
            JsonCodec.decode(doc)
        doc["$v"] = 0
        with self.assertRaises(JsonCodecException):
            JsonCodec.decode(doc)

    def test_older_version_is_migrated(self):
        doc = json.loads(JsonCodec.dumps(ID(uid="x")))
        doc["$v"] = 0
        doc["s"] = {"old_uid": "x"}

        def json_migrate(*, state, from_version):
            self.assertEqual(0, from_version)
            return {"uid": state["old_uid"]}
        ID.json_migrate = staticmethod(json_migrate)
        try:
            self.assertEqual(ID(uid="x"), JsonCodec.decode(doc))
        finally:
            del ID.json_migrate


class WriteFormatTest(unittest.TestCase):
    ENV = "FABRIC_SERIALIZATION_WRITE"

    def setUp(self):
        saved = os.environ.get(self.ENV)
        self.addCleanup(lambda: os.environ.pop(self.ENV, None) if saved is None
                        else os.environ.__setitem__(self.ENV, saved))

    def test_pickle_is_written_by_default(self):
        os.environ.pop(self.ENV, None)
        blob = JsonCodec.to_bytes(unit())
        self.assertEqual(b"\x80", blob[:1])
        self.assertEqual("vm1-id", JsonCodec.from_bytes(blob).get_sliver().node_id)

    def test_json_is_written_when_set_and_both_are_read(self):
        os.environ[self.ENV] = "json"
        blob = JsonCodec.to_bytes(unit())
        self.assertEqual("Unit", json.loads(blob)["$t"])
        self.assertEqual("vm1-id", JsonCodec.from_bytes(blob).get_sliver().node_id)
        self.assertEqual("vm1-id", JsonCodec.from_bytes(pickle.dumps(unit())).get_sliver().node_id)


class HarnessTest(unittest.TestCase):
    def test_harness_reports_lost_sharing(self):
        from fabric_cf.actor.test.unit.json_round_trip import sharing
        s = vm_sliver()
        self.assertIn("[1] -> [0]", sharing([s, s]))
        self.assertNotIn("[1] -> [0]", sharing([s, vm_sliver()]))

    def test_harness_reports_a_dropped_field(self):
        u = unit()
        back = pickle.loads(pickle.dumps(u))
        back.sliver.node_id = None
        self.assertTrue(any("node_id" in d for d in differences(pickle.loads(pickle.dumps(u)), back)))


if __name__ == "__main__":
    unittest.main()
