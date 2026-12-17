"""An actor which is recovering does not consume messages from Kafka until it has recovered.

An actor which has not recovered refuses the requests it is sent. The consumers used to be started
before recovery, so messages which arrived in the meantime were consumed, refused and lost. They
now wait in Kafka until recovery is over.
"""
import inspect
import logging
import unittest
from unittest import mock

from fabric_cf.actor.core.container.container import Container
from fabric_cf.actor.core.core.actor import ActorMixin
from fabric_cf.actor.core.core.authority import Authority
from fabric_cf.actor.core.core.broker import Broker
from fabric_cf.actor.core.core.controller import Controller


class ActorStartTest(unittest.TestCase):
    def actor(self, actor_class=ActorMixin):
        actor = actor_class.__new__(actor_class)
        actor.logger = logging.getLogger("test")
        # One recorder for everything the actor starts, to see the order
        self.started = mock.MagicMock()
        actor.event_processors = {"tick": self.started.event_processor}
        actor.rpc_consumer = self.started.rpc_consumer
        actor.message_service = [self.started.message_service]
        actor.plugin = mock.MagicMock()
        actor.plugin.get_handler_processor.return_value = self.started.handler_processor
        return actor

    def names(self) -> list:
        return [call[0] for call in self.started.mock_calls]

    def test_start_starts_everything_by_default(self):
        self.actor().start()
        self.assertEqual(["event_processor.start", "rpc_consumer.start", "message_service.start",
                          "handler_processor.start"], self.names())

    def test_start_without_consuming_leaves_the_consumers_alone(self):
        self.actor().start(consume=False)
        self.assertEqual(["event_processor.start", "handler_processor.start"], self.names())

    def test_start_consuming_starts_the_consumers_only(self):
        actor = self.actor()
        actor.start(consume=False)
        self.started.reset_mock()
        actor.start_consuming()
        self.assertEqual(["rpc_consumer.start", "message_service.start"], self.names())

    def test_every_actor_type_can_be_started_without_consuming(self):
        # Controller has a start() of its own
        for actor_class in (Authority, Broker, Controller):
            parameters = inspect.signature(actor_class.start).parameters
            self.assertIn("consume", parameters, actor_class.__name__)
            self.assertTrue(callable(getattr(actor_class, "start_consuming")), actor_class.__name__)

    def test_controller_passes_consume_on(self):
        actor = self.actor(Controller)
        actor.pluggable_registry = mock.MagicMock()
        actor.asm_update_thread = mock.MagicMock()
        actor.start(consume=False)
        self.assertEqual(["event_processor.start", "handler_processor.start"], self.names())
        actor.asm_update_thread.start.assert_called_once()


class ContainerRecoveryOrderTest(unittest.TestCase):
    def setUp(self):
        self.container = Container.__new__(Container)
        self.container.logger = logging.getLogger("test")
        self.container.config = mock.MagicMock()
        self.container.management_object_manager = mock.MagicMock()
        self.container.register_common = mock.MagicMock()
        self.container.ticker = mock.MagicMock()
        self.actor = mock.MagicMock()
        self.actor.get_name.return_value = "broker"

        for target in ("fabric_cf.actor.core.container.globals.GlobalsSingleton",
                       "fabric_cf.actor.core.kernel.rpc_manager_singleton.RPCManagerSingleton"):
            patcher = mock.patch(target)
            patcher.start()
            self.addCleanup(patcher.stop)

    def calls(self) -> list:
        wanted = ("start", "recover", "start_consuming")
        return [(name, kwargs) for name, args, kwargs in self.actor.mock_calls if name in wanted]

    def test_recovering_actor_consumes_only_after_it_has_recovered(self):
        self.container.recover_actor(actor=self.actor)
        self.assertEqual([("start", {"consume": False}), ("recover", {}), ("start_consuming", {})], self.calls())

    def test_tick_is_registered_after_consuming_starts(self):
        order = mock.MagicMock()
        self.actor.start_consuming.side_effect = order.start_consuming
        self.container.ticker.add_tickable.side_effect = lambda **kwargs: order.add_tickable()
        self.container.recover_actor(actor=self.actor)
        self.assertEqual(["start_consuming", "add_tickable"], [call[0] for call in order.mock_calls])

    def test_actor_which_fails_to_recover_never_consumes(self):
        self.actor.recover.side_effect = RuntimeError("database down")
        with self.assertRaises(RuntimeError):
            self.container.recover_actor(actor=self.actor)
        self.actor.start_consuming.assert_not_called()

    def test_new_actor_consumes_from_the_start(self):
        # Nothing to recover
        self.container.db = mock.MagicMock()
        self.container.register_management_object = mock.MagicMock()
        self.container.register_actor(actor=self.actor)
        self.assertEqual([("start", {"consume": True})], self.calls())


if __name__ == "__main__":
    unittest.main()
