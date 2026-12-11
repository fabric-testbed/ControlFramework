"""
FimHelper.update_node finds removed components by name, without rebuilding the node from the graph.

Before, it built a deep sliver of the node from the slice graph and diffed it against the sliver from the
AM, only to use the removed components. That rebuild was about 39% of update_node's time on production.
The diff's removed set also held component slivers rather than names, so looking them up in the
name-keyed node.components raised KeyError: the update stopped there and was logged as FAILED, leaving
the node's state, errors and addresses unwritten. node.components reads the same graph, so comparing
names gives the same set.
"""
import unittest
from unittest import mock

from fim.slivers.attached_components import AttachedComponentsInfo, ComponentSliver, ComponentType
from fim.slivers.network_node import NodeSliver

from fabric_cf.actor.core.kernel.reservation_states import ReservationStates
from fabric_cf.actor.fim.fim_helper import FimHelper


def component(name: str) -> ComponentSliver:
    c = ComponentSliver()
    c.set_name(name)
    c.set_type(ComponentType.GPU)
    return c


def node_sliver(*component_names: str) -> NodeSliver:
    sliver = NodeSliver()
    sliver.set_name("node1")
    sliver.node_id = "node1-id"
    aci = AttachedComponentsInfo()
    for name in component_names:
        aci.add_device(component(name))
    sliver.attached_components_info = aci
    return sliver


class UpdateNodeRemovedComponentsTest(unittest.TestCase):
    def setUp(self):
        self.logger = mock.MagicMock()
        globals_patch = mock.patch("fabric_cf.actor.core.container.globals.GlobalsSingleton")
        globals_patch.start().get.return_value.get_logger.return_value = self.logger
        self.addCleanup(globals_patch.stop)

        self.topo_components = {"nic1": mock.MagicMock(), "gpu1": mock.MagicMock()}
        self.node_obj = mock.MagicMock()
        self.node_obj.components = self.topo_components
        topo_patch = mock.patch("fabric_cf.actor.fim.fim_helper.ExperimentTopology")
        topo_patch.start().return_value._get_node_by_id.return_value = self.node_obj
        self.addCleanup(topo_patch.stop)

        # What the old code rebuilt from the graph: the same components node_obj.components lists
        self.asm_graph = mock.MagicMock()
        self.asm_graph.build_deep_node_sliver.return_value = node_sliver(*self.topo_components)

    def update(self, sliver):
        FimHelper.update_node(sliver=sliver, reservation_id="rid", state="Active", error_message=None,
                              asm_graph=self.asm_graph)

    @staticmethod
    def failed_marks(topo_component) -> list:
        return [c.kwargs["reservation_info"] for c in topo_component.set_properties.call_args_list
                if "reservation_info" in c.kwargs]

    def test_component_missing_from_sliver_is_marked_failed(self):
        self.update(node_sliver("nic1"))

        marks = self.failed_marks(self.topo_components["gpu1"])
        self.assertEqual(1, len(marks))
        self.assertEqual(ReservationStates.Failed.name, marks[0].reservation_state)
        self.assertEqual("rid", marks[0].reservation_id)
        self.assertEqual([], self.failed_marks(self.topo_components["nic1"]))
        # The rest of the update still happens
        self.topo_components["nic1"].set_properties.assert_called()
        self.logger.error.assert_not_called()
        self.assertTrue(self.logger.info.call_args.args[0].startswith("ASM update_node OK"))

    def test_nothing_marked_failed_when_all_components_present(self):
        self.update(node_sliver("nic1", "gpu1"))

        for topo_component in self.topo_components.values():
            self.assertEqual([], self.failed_marks(topo_component))
        self.logger.error.assert_not_called()

    def test_node_is_not_rebuilt_from_the_graph(self):
        self.update(node_sliver("nic1"))
        self.asm_graph.build_deep_node_sliver.assert_not_called()


if __name__ == "__main__":
    unittest.main()
