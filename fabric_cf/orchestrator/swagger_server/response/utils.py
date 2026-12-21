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
import logging
import uuid
from http.client import BAD_REQUEST, UNAUTHORIZED, FORBIDDEN, NOT_FOUND
from typing import Union

import connexion

from fabric_cf.actor.security.fabric_token import TokenException
from fabric_cf.orchestrator.core.exceptions import OrchestratorException
from fabric_cf.orchestrator.swagger_server.response.cors_response import cors_400, cors_401, cors_403, cors_404, \
    cors_response, cors_500, cors_200


def get_token() -> str:
    result = None
    token = connexion.request.headers.get('Authorization', None)
    if token is not None:
        token = token.replace('Bearer ', '')
        result = f"{token}"
    return result


INTERNAL_ERROR_MESSAGE = "Internal server error. Reference: {}"


def _logger() -> logging.Logger:
    """
    Orchestrator logger, or the module logger when the container is not initialized
    """
    try:
        from fabric_cf.actor.core.container.globals import GlobalsSingleton
        return GlobalsSingleton.get().get_logger()
    except Exception:
        return logging.getLogger(__name__)


def cors_error_response(error: Union[OrchestratorException, Exception]) -> cors_response:
    """
    Turn an exception into the error response sent to the client.

    The message of an OrchestratorException is written for the client and is passed on. Any other
    exception is unexpected; its text may name hosts, graph ids or code and stays in the log. The
    client gets a reference which identifies the log entry.
    """
    if isinstance(error, TokenException):
        # The caller's token is invalid, expired or revoked
        return cors_401(details=str(error))

    if isinstance(error, OrchestratorException):
        if error.get_http_error_code() == BAD_REQUEST:
            return cors_400(details=str(error))
        elif error.get_http_error_code() == UNAUTHORIZED:
            return cors_401(details=str(error))
        elif error.get_http_error_code() == FORBIDDEN:
            return cors_403(details=str(error))
        elif error.get_http_error_code() == NOT_FOUND:
            return cors_404(details=str(error))
        else:
            return cors_500(details=str(error))

    reference = uuid.uuid4().hex[:12]
    _logger().error(f"Internal server error reference {reference}: {type(error).__name__}: {error}",
                    exc_info=(type(error), error, error.__traceback__))
    return cors_500(details=INTERNAL_ERROR_MESSAGE.format(reference))


def cors_success_response(response_body) -> cors_response:
    return cors_200(response_body=response_body)