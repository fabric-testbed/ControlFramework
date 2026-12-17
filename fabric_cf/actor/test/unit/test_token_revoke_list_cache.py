#!/usr/bin/env python3
# MIT License
#
# Copyright (c) 2026 FABRIC Testbed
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
"""The revoke list is cached per project.

CM returns the revoke list for one project. A single cached list meant a token
for project B was checked against project A's list until the cache expired, so
a revoked token for B was accepted.
"""
import datetime
import unittest
from unittest import mock

from fabric_cm.credmgr.credmgr_proxy import Status
from fss_utils.jwt_manager import ValidateCode

from fabric_cf.actor.core.util.utils import generate_sha256
from fabric_cf.actor.security.fabric_token import TokenException
from fabric_cf.actor.security.token_validator import TokenValidator


class RevokeListCacheTest(unittest.TestCase):
    def setUp(self):
        self.claims = {}
        jwt_validator = mock.Mock()
        jwt_validator.validate_jwt.side_effect = lambda token, verify_exp: (ValidateCode.VALID,
                                                                            self.claims[token])
        self.validator = TokenValidator(credmgr_host="cm.invalid", refresh_period=datetime.timedelta(minutes=5),
                                        jwt_validator=jwt_validator)
        self.revoked = {}
        self.validator.credmgr_proxy = mock.Mock()
        self.validator.credmgr_proxy.token_revoke_list.side_effect = \
            lambda project_id: (Status.OK, list(self.revoked.get(project_id, [])))

    def token(self, name, project_id):
        self.claims[name] = {"sub": name, "uuid": name, "email": f"{name}@example.org",
                             "projects": [{"uuid": project_id, "name": project_id, "tags": []}]}
        return name

    def fetches(self):
        return [c.kwargs["project_id"] for c in self.validator.credmgr_proxy.token_revoke_list.call_args_list]

    def test_revoked_token_rejected_after_another_projects_list_is_cached(self):
        a = self.token("a-token", "A")
        b = self.token("b-token", "B")
        self.revoked["B"] = [generate_sha256(token=b)]

        self.validator.validate_token(token=a)
        with self.assertRaises(TokenException):
            self.validator.validate_token(token=b)
        self.assertEqual(self.fetches(), ["A", "B"])

    def test_list_is_cached_per_project(self):
        a1 = self.token("a1", "A")
        a2 = self.token("a2", "A")
        b = self.token("b", "B")
        for t in (a1, a2, b, a1, b):
            self.validator.validate_token(token=t)
        self.assertEqual(self.fetches(), ["A", "B"])

    def test_expired_entry_is_fetched_again(self):
        a = self.token("a", "A")
        self.validator.validate_token(token=a)
        self.revoked["A"] = [generate_sha256(token=a)]
        trl, fetched = self.validator.trl["A"]
        self.validator.trl["A"] = (trl, fetched - datetime.timedelta(minutes=6))
        with self.assertRaises(TokenException):
            self.validator.validate_token(token=a)
        self.assertEqual(self.fetches(), ["A", "A"])

    def test_no_cache_period_fetches_every_time(self):
        self.validator.cache_period = None
        a = self.token("a", "A")
        self.validator.validate_token(token=a)
        self.validator.validate_token(token=a)
        self.assertEqual(self.fetches(), ["A", "A"])


if __name__ == '__main__':
    unittest.main()
