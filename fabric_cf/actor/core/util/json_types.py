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
The only types JsonCodec writes and creates: (tag, "module:QualName", kind, version).

The tag is what a document stores, so a class can move or be renamed by changing its path here
without touching stored data. Never reuse or change a tag. Bump the version when a class's
__getstate__ changes in a way older documents cannot satisfy, and give the class a
json_migrate(*, state, from_version) classmethod that upgrades older state.
"""
from fabric_cf.actor.core.util.json_codec import KIND_CLASS, KIND_ENUM, KIND_SLIVER, KIND_FIM_VALUE

TYPES = [
    # Values
    ("ID", "fabric_cf.actor.core.util.id:ID", KIND_CLASS, 1),
    ("ResourceType", "fabric_cf.actor.core.util.resource_type:ResourceType", KIND_CLASS, 1),
    ("Notice", "fabric_cf.actor.core.util.notice:Notice", KIND_CLASS, 1),
    ("Term", "fabric_cf.actor.core.time.term:Term", KIND_CLASS, 1),

    # Tickets and units
    ("ResourceTicket", "fabric_cf.actor.core.delegation.resource_ticket:ResourceTicket", KIND_CLASS, 1),
    ("Ticket", "fabric_cf.actor.core.core.ticket:Ticket", KIND_CLASS, 1),
    ("UnitState", "fabric_cf.actor.core.core.unit:UnitState", KIND_ENUM, 1),
    ("Unit", "fabric_cf.actor.core.core.unit:Unit", KIND_CLASS, 1),
    ("UnitSet", "fabric_cf.actor.core.core.unit_set:UnitSet", KIND_CLASS, 1),
    ("ResourceSet", "fabric_cf.actor.core.kernel.resource_set:ResourceSet", KIND_CLASS, 1),

    # FIM
    ("fim.NodeSliver", "fim.slivers.network_node:NodeSliver", KIND_SLIVER, 1),
    ("fim.NetworkServiceSliver", "fim.slivers.network_service:NetworkServiceSliver", KIND_SLIVER, 1),
    ("fim.ComponentSliver", "fim.slivers.attached_components:ComponentSliver", KIND_SLIVER, 1),
    ("fim.InterfaceSliver", "fim.slivers.interface_info:InterfaceSliver", KIND_SLIVER, 1),
    ("fim.Capacities", "fim.slivers.capacities_labels:Capacities", KIND_FIM_VALUE, 1),
    ("fim.Labels", "fim.slivers.capacities_labels:Labels", KIND_FIM_VALUE, 1),
]
