"""The restricted unpicklers' warnings are written to the actor log.

They log through loggers of their own. The actor log's handler is on the actor's logger only, and
the root logger has just a console handler which drops everything below CRITICAL, so the audit of
unlisted pickle globals was lost.
"""
import fractions
import logging
import os
import pickle
import tempfile
import unittest
from unittest import mock

from fabric_cf.actor.core.container.globals import Globals
from fabric_cf.actor.core.util.log_helper import LogHelper
from fabric_cf.actor.security import restricted_unpickler


class UnpicklerWarningsInActorLogTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.directory = directory.name
        self.path = os.path.join(self.directory, "actor.log")
        self.saved = {name: (logging.getLogger(name).handlers[:], logging.getLogger(name).level)
                      for name in Globals.LOGGERS_IN_ACTOR_LOG + ["test-actor"]}
        self.addCleanup(self.restore)

    def restore(self):
        for name, (handlers, level) in self.saved.items():
            logger = logging.getLogger(name)
            for handler in logger.handlers:
                if handler not in handlers:
                    handler.close()
            logger.handlers = handlers
            logger.setLevel(level)

    def actor_log(self) -> logging.Logger:
        return LogHelper.make_logger(log_dir=self.directory, log_file="actor.log", log_level=logging.INFO,
                                     log_retain=1, log_size=100000, logger="test-actor")

    def text(self) -> str:
        for handler in logging.getLogger("test-actor").handlers:
            handler.flush()
        with open(self.path) as f:
            return f.read()

    def test_audit_warning_of_an_unlisted_global_is_in_the_actor_log(self):
        log = self.actor_log()
        LogHelper.share_handlers(log=log, names=Globals.LOGGERS_IN_ACTOR_LOG)
        # fractions is not on the allowlist: audited and allowed
        value = restricted_unpickler.restricted_loads(pickle.dumps(fractions.Fraction(1, 3)))
        self.assertEqual(fractions.Fraction(1, 3), value)
        self.assertIn("allowing unlisted pickle global fractions.Fraction", self.text())

    def test_message_bus_unpickler_logger_is_in_the_actor_log(self):
        log = self.actor_log()
        LogHelper.share_handlers(log=log, names=Globals.LOGGERS_IN_ACTOR_LOG)
        logging.getLogger("fabric_mb.message_bus.restricted_unpickler").warning("message bus audit")
        self.assertIn("message bus audit", self.text())

    def test_info_is_not_routed(self):
        log = self.actor_log()
        LogHelper.share_handlers(log=log, names=Globals.LOGGERS_IN_ACTOR_LOG)
        logging.getLogger("fabric_cf.actor.security.restricted_unpickler").info("not wanted")
        self.assertNotIn("not wanted", self.text())

    def test_routing_again_does_not_write_twice(self):
        log = self.actor_log()
        LogHelper.share_handlers(log=log, names=Globals.LOGGERS_IN_ACTOR_LOG)
        LogHelper.share_handlers(log=log, names=Globals.LOGGERS_IN_ACTOR_LOG)
        logging.getLogger("fabric_cf.actor.security.restricted_unpickler").warning("once")
        self.assertEqual(1, self.text().count("once"))

    def test_globals_routes_the_unpicklers_when_it_makes_the_actor_log(self):
        globals_ = Globals.__new__(Globals)
        globals_.config = mock.MagicMock()
        globals_.config.get_global_config().get_logging.return_value = {
            "log-directory": self.directory, "log-file": "actor.log", "log-level": "INFO",
            "log-retain": 1, "log-size": 100000, "logger": "test-actor"}
        with mock.patch("fabric_cf.actor.core.container.globals.EventLoggerSingleton"):
            globals_.make_logger()
        logging.getLogger("fabric_cf.actor.security.restricted_unpickler").warning("from globals")
        self.assertIn("from globals", self.text())


if __name__ == "__main__":
    unittest.main()
