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

    # Slices, clients, sites
    ("AuthToken", "fabric_cf.actor.security.auth_token:AuthToken", KIND_CLASS, 1),
    ("SliceTypes", "fabric_cf.actor.core.kernel.slice:SliceTypes", KIND_ENUM, 1),
    ("SliceState", "fabric_cf.actor.core.kernel.slice_state_machine:SliceState", KIND_ENUM, 1),
    ("SliceStateMachine", "fabric_cf.actor.core.kernel.slice_state_machine:SliceStateMachine", KIND_CLASS, 1),
    ("Slice", "fabric_cf.actor.core.kernel.slice:Slice", KIND_CLASS, 1),
    ("Client", "fabric_cf.actor.core.util.client:Client", KIND_CLASS, 1),
    ("Site", "fabric_cf.actor.core.container.maintenance:Site", KIND_CLASS, 1),

    # Reservations
    ("ReservationStates", "fabric_cf.actor.core.kernel.reservation_states:ReservationStates", KIND_ENUM, 1),
    ("ReservationPendingStates", "fabric_cf.actor.core.kernel.reservation_states:ReservationPendingStates",
     KIND_ENUM, 1),
    ("ReservationOperation", "fabric_cf.actor.core.kernel.reservation_states:ReservationOperation", KIND_ENUM, 1),
    ("JoinState", "fabric_cf.actor.core.kernel.reservation_states:JoinState", KIND_ENUM, 1),
    ("ReservationCategory", "fabric_cf.actor.core.apis.abc_reservation_mixin:ReservationCategory", KIND_ENUM, 1),
    ("UpdateData", "fabric_cf.actor.core.util.update_data:UpdateData", KIND_CLASS, 1),
    ("PredecessorState", "fabric_cf.actor.core.kernel.predecessor_state:PredecessorState", KIND_CLASS, 1),
    ("ReservationClient", "fabric_cf.actor.core.kernel.reservation_client:ReservationClient", KIND_CLASS, 1),
    ("BrokerReservation", "fabric_cf.actor.core.kernel.broker_reservation:BrokerReservation", KIND_CLASS, 1),
    ("AuthorityReservation", "fabric_cf.actor.core.kernel.authority_reservation:AuthorityReservation", KIND_CLASS, 1),

    # Delegations and POAs
    ("DelegationState", "fabric_cf.actor.core.apis.abc_delegation:DelegationState", KIND_ENUM, 1),
    ("Delegation", "fabric_cf.actor.core.delegation.delegation:Delegation", KIND_CLASS, 1),
    ("BrokerDelegation", "fabric_cf.actor.core.delegation.broker_delegation:BrokerDelegation", KIND_CLASS, 1),
    ("PoaStates", "fabric_cf.actor.core.kernel.poa:PoaStates", KIND_ENUM, 1),
    ("Poa", "fabric_cf.actor.core.kernel.poa:Poa", KIND_CLASS, 1),
    # POAs created before the API sent plain dicts (#448) hold these request models
    ("PoaPostDataVcpuCpuMap",
     "fabric_cf.orchestrator.swagger_server.models.poa_post_data_vcpu_cpu_map:PoaPostDataVcpuCpuMap", KIND_CLASS, 1),
    ("PoaPostDataKeys", "fabric_cf.orchestrator.swagger_server.models.poa_post_data_keys:PoaPostDataKeys",
     KIND_CLASS, 1),

    # Proxies to other actors
    ("KafkaProxy", "fabric_cf.actor.core.proxies.kafka.kafka_proxy:KafkaProxy", KIND_CLASS, 1),
    ("KafkaAuthorityProxy", "fabric_cf.actor.core.proxies.kafka.kafka_authority_proxy:KafkaAuthorityProxy",
     KIND_CLASS, 1),
    ("KafkaBrokerProxy", "fabric_cf.actor.core.proxies.kafka.kafka_broker_proxy:KafkaBrokerProxy", KIND_CLASS, 1),
    ("KafkaReturn", "fabric_cf.actor.core.proxies.kafka.kafka_retun:KafkaReturn", KIND_CLASS, 1),

    # Actors, with their plugins and policies
    ("ActorType", "fabric_cf.actor.core.apis.abc_actor_mixin:ActorType", KIND_ENUM, 1),
    ("Authority", "fabric_cf.actor.core.core.authority:Authority", KIND_CLASS, 1),
    ("Broker", "fabric_cf.actor.core.core.broker:Broker", KIND_CLASS, 1),
    ("Controller", "fabric_cf.actor.core.core.controller:Controller", KIND_CLASS, 1),
    ("BasePlugin", "fabric_cf.actor.core.plugins.base_plugin:BasePlugin", KIND_CLASS, 1),
    ("SubstrateMixin", "fabric_cf.actor.core.plugins.substrate.substrate_mixin:SubstrateMixin", KIND_CLASS, 1),
    ("AuthoritySubstrate", "fabric_cf.actor.core.plugins.substrate.authority_substrate:AuthoritySubstrate",
     KIND_CLASS, 1),
    ("ServerActorDatabase", "fabric_cf.actor.core.plugins.db.server_actor_database:ServerActorDatabase", KIND_CLASS, 1),
    ("SubstrateActorDatabase", "fabric_cf.actor.core.plugins.substrate.db.substrate_actor_database:SubstrateActorDatabase",
     KIND_CLASS, 1),
    ("HandlerProcessor", "fabric_cf.actor.core.plugins.handlers.handler_processor:HandlerProcessor", KIND_CLASS, 1),
    ("AnsibleHandlerProcessor",
     "fabric_cf.actor.core.plugins.handlers.ansible_handler_processor:AnsibleHandlerProcessor", KIND_CLASS, 1),
    ("ConfigurationMapping", "fabric_cf.actor.core.plugins.handlers.configuration_mapping:ConfigurationMapping",
     KIND_CLASS, 1),
    ("BrokerSimplerUnitsPolicy", "fabric_cf.actor.core.policy.broker_simpler_units_policy:BrokerSimplerUnitsPolicy",
     KIND_CLASS, 1),
    ("AuthorityCalendarPolicy", "fabric_cf.actor.core.policy.authority_calendar_policy:AuthorityCalendarPolicy",
     KIND_CLASS, 1),
    ("ControllerTicketReviewPolicy",
     "fabric_cf.actor.core.policy.controller_ticket_review_policy:ControllerTicketReviewPolicy", KIND_CLASS, 1),
    ("Inventory", "fabric_cf.actor.core.policy.inventory:Inventory", KIND_CLASS, 1),
    ("NetworkNodeInventory", "fabric_cf.actor.core.policy.network_node_inventory:NetworkNodeInventory", KIND_CLASS, 1),
    ("NetworkServiceInventory", "fabric_cf.actor.core.policy.network_service_inventory:NetworkServiceInventory",
     KIND_CLASS, 1),
    ("NetworkNodeControl", "fabric_cf.actor.core.policy.network_node_control:NetworkNodeControl", KIND_CLASS, 1),
    ("NetworkServiceControl", "fabric_cf.actor.core.policy.network_service_control:NetworkServiceControl",
     KIND_CLASS, 1),

    # FIM
    ("fim.MaintenanceInfo", "fim.slivers.maintenance_mode:MaintenanceInfo", KIND_FIM_VALUE, 1),
    ("fim.NodeSliver", "fim.slivers.network_node:NodeSliver", KIND_SLIVER, 1),
    ("fim.NetworkServiceSliver", "fim.slivers.network_service:NetworkServiceSliver", KIND_SLIVER, 1),
    ("fim.ComponentSliver", "fim.slivers.attached_components:ComponentSliver", KIND_SLIVER, 1),
    ("fim.InterfaceSliver", "fim.slivers.interface_info:InterfaceSliver", KIND_SLIVER, 1),
    ("fim.Capacities", "fim.slivers.capacities_labels:Capacities", KIND_FIM_VALUE, 1),
    ("fim.Labels", "fim.slivers.capacities_labels:Labels", KIND_FIM_VALUE, 1),
]
