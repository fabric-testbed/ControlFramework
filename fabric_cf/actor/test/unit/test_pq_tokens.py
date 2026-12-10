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
"""Tokens must keep validating when the Credential Manager publishes an ML-DSA key.

/certs lists the RSA key first and, once a post-quantum key is configured,
an AKP (ML-DSA) key after it. fss_utils before 1.8.0 parsed every key as RSA
and rejected all tokens, RS256 ones included, as soon as the second key
appeared. Once the Credential Manager switches jwt-algorithm, tokens are
signed with the ML-DSA key instead.
"""
import base64
import datetime
import json
import os
import time
import unittest
from unittest import mock

import jwt
import requests
from cryptography.hazmat.primitives.asymmetric import rsa
from fabric_cm.credmgr.credmgr_proxy import Status
from fss_utils.jwt_validate import JWTValidator

from fabric_cf.actor.core.util.utils import generate_sha256
from fabric_cf.actor.security.fabric_token import TokenException
from fabric_cf.actor.security.token_validator import TokenValidator

try:
    from cryptography.hazmat.primitives.asymmetric import mldsa as crypto_mldsa
    from fss_utils import mldsa
    MLDSA = mldsa.is_supported()
except ImportError:
    MLDSA = False

RSA_KID, PQ_KID = "rsa-kid", "pq-kid"
MLDSA_SKIP = "ML-DSA needs cryptography >= 48 built against OpenSSL >= 3.5"


def b64url(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def certs(keys):
    r = requests.Response()
    r.status_code = 200
    r._content = json.dumps({"keys": keys}).encode()
    return r


def claims():
    return {"sub": "user", "uuid": "u1", "email": "user@example.org",
            "projects": [{"uuid": "p1", "name": "Project", "tags": []}], "exp": int(time.time()) + 600}


class PostQuantumKeysTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.rsa_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
        cls.rsa_jwk = dict(json.loads(jwt.algorithms.RSAAlgorithm.to_jwk(cls.rsa_key.public_key())),
                           kid=RSA_KID, alg="RS256", use="sig")
        if MLDSA:
            cls.pq_key = crypto_mldsa.MLDSA65PrivateKey.generate()
            pub = cls.pq_key.public_key().public_bytes_raw()
        else:
            pub = os.urandom(1952)
        cls.pq_jwk = {"kty": "AKP", "alg": "ML-DSA-65", "kid": PQ_KID, "use": "sig", "pub": b64url(pub)}

    def validate(self, token, keys, revoked=()):
        """Validate a token the way the actors do, with /certs and the revoke list served locally."""
        period = datetime.timedelta(minutes=5)
        validator = TokenValidator(credmgr_host="cm.invalid", refresh_period=period,
                                   jwt_validator=JWTValidator(url="https://cm.invalid/certs",
                                                              refresh_period=period))
        validator.credmgr_proxy = mock.Mock()
        validator.credmgr_proxy.token_revoke_list.return_value = (Status.OK, list(revoked))
        with mock.patch("fss_utils.jwt_validate.requests.get", return_value=certs(keys)):
            return validator.validate_token(token=token, verify_exp=True)

    def test_rs256_token_validates_beside_a_post_quantum_key(self):
        token = jwt.encode(claims(), self.rsa_key, algorithm="RS256", headers={"kid": RSA_KID})
        fabric_token = self.validate(token, [self.rsa_jwk, self.pq_jwk])
        self.assertEqual(fabric_token.uuid, "u1")

    def test_rs256_token_validates_beside_a_key_of_an_unknown_type(self):
        token = jwt.encode(claims(), self.rsa_key, algorithm="RS256", headers={"kid": RSA_KID})
        unknown = {"kty": "FUTURE", "alg": "X-1", "kid": "future-kid", "use": "sig", "pub": "AAAA"}
        fabric_token = self.validate(token, [self.rsa_jwk, unknown])
        self.assertEqual(fabric_token.first_project[0], "p1")

    @unittest.skipUnless(MLDSA, MLDSA_SKIP)
    def test_ml_dsa_token_validates(self):
        token = jwt.encode(claims(), self.pq_key, algorithm="ML-DSA-65", headers={"kid": PQ_KID})
        fabric_token = self.validate(token, [self.rsa_jwk, self.pq_jwk])
        self.assertEqual(fabric_token.email, "user@example.org")
        self.assertEqual(fabric_token.token_hash, generate_sha256(token=token))

    @unittest.skipUnless(MLDSA, MLDSA_SKIP)
    def test_ml_dsa_token_signed_with_another_key_is_rejected(self):
        other = crypto_mldsa.MLDSA65PrivateKey.generate()
        token = jwt.encode(claims(), other, algorithm="ML-DSA-65", headers={"kid": PQ_KID})
        with self.assertRaises(TokenException):
            self.validate(token, [self.rsa_jwk, self.pq_jwk])

    @unittest.skipUnless(MLDSA, MLDSA_SKIP)
    def test_revoked_ml_dsa_token_is_rejected(self):
        token = jwt.encode(claims(), self.pq_key, algorithm="ML-DSA-65", headers={"kid": PQ_KID})
        with self.assertRaises(TokenException):
            self.validate(token, [self.rsa_jwk, self.pq_jwk], revoked=[generate_sha256(token=token)])


if __name__ == "__main__":
    unittest.main()
