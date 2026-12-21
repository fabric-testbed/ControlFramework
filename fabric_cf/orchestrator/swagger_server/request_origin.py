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
#
#
# Author: Komal Thareja (kthare10@renci.org)
"""
Which client sent a request, and whether a user or an agent asked for it. Used for metrics and to
record on a slice how it was created; never for access decisions.

- client: "loomai" when the request carries X-LoomAI-Version, "fabrictestbed" when its User-Agent
  is fabrictestbed/<version>, otherwise "other". Both are declared by the client.
- actor: "agent" when the bearer token is an agent token (actor claim "agent"), "agent-declared"
  when only the X-LoomAI-Actor header says agent, otherwise "user".

For the metric labels the token's claims are read without verifying it: a request whose token is
not valid is still counted, and then fails. Where the token has been verified (creating a slice),
use actor_for_token.
"""
import base64
import json
import re
from dataclasses import dataclass
from typing import Optional

CLIENT_LOOMAI = "loomai"
CLIENT_FABRICTESTBED = "fabrictestbed"
CLIENT_OTHER = "other"

ACTOR_AGENT = "agent"
ACTOR_AGENT_DECLARED = "agent-declared"
ACTOR_USER = "user"

LOOMAI_VERSION_HEADER = "X-LoomAI-Version"
LOOMAI_ACTOR_HEADER = "X-LoomAI-Actor"
FABRICTESTBED_AGENT_PREFIX = "fabrictestbed/"

# A version is stored on the slice; keep it short and plain
_VERSION_RE = re.compile(r"^[0-9A-Za-z][0-9A-Za-z.+_-]{0,31}$")


@dataclass(frozen=True)
class RequestOrigin:
    client: str = CLIENT_OTHER
    client_version: Optional[str] = None
    actor: str = ACTOR_USER


def _version(value: Optional[str]) -> Optional[str]:
    if value is None:
        return None
    value = value.strip()
    return value if _VERSION_RE.match(value) else None


def _unverified_claims(authorization: Optional[str]) -> dict:
    if not authorization or not authorization.startswith("Bearer "):
        return {}
    try:
        payload = authorization[len("Bearer "):].strip().split(".")[1]
        payload += "=" * (-len(payload) % 4)
        claims = json.loads(base64.urlsafe_b64decode(payload))
        return claims if isinstance(claims, dict) else {}
    except Exception:
        return {}


def origin_from_headers(headers) -> RequestOrigin:
    """
    :param headers: request headers (any mapping with get)
    """
    loomai_version = headers.get(LOOMAI_VERSION_HEADER)
    user_agent = headers.get("User-Agent") or ""
    if loomai_version is not None:
        client, version = CLIENT_LOOMAI, _version(loomai_version)
    elif user_agent.startswith(FABRICTESTBED_AGENT_PREFIX):
        client = CLIENT_FABRICTESTBED
        version = _version(user_agent[len(FABRICTESTBED_AGENT_PREFIX):].split(" ", 1)[0])
    else:
        client, version = CLIENT_OTHER, None

    if _unverified_claims(headers.get("Authorization")).get("actor") == ACTOR_AGENT:
        actor = ACTOR_AGENT
    elif (headers.get(LOOMAI_ACTOR_HEADER) or "").strip().lower() == ACTOR_AGENT:
        actor = ACTOR_AGENT_DECLARED
    else:
        actor = ACTOR_USER
    return RequestOrigin(client=client, client_version=version, actor=actor)


def request_origin() -> RequestOrigin:
    """Origin of the request being served, or the defaults outside a request."""
    try:
        from flask import has_request_context, request
        if not has_request_context():
            return RequestOrigin()
        return origin_from_headers(request.headers)
    except Exception:
        return RequestOrigin()


def actor_for_token(*, is_agent: bool, origin: RequestOrigin) -> str:
    """Actor for a request whose token has been verified"""
    if is_agent:
        return ACTOR_AGENT
    if origin.actor in (ACTOR_AGENT, ACTOR_AGENT_DECLARED):
        # The token is not an agent token, so an agent claim can only come from the header
        return ACTOR_AGENT_DECLARED
    return ACTOR_USER
