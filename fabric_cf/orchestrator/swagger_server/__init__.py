import logging

import prometheus_client

from fabric_cf.orchestrator.swagger_server.request_origin import request_origin


class RequestCounter:
    """
    A request counter labelled by method and endpoint, as the controllers call it, and also by the
    client that sent the request and whether a user or an agent asked for it (see request_origin)
    """
    LABELS = ['method', 'endpoint', 'client', 'actor']

    def __init__(self, name: str, documentation: str):
        self.counter = prometheus_client.Counter(name, documentation, self.LABELS)

    def labels(self, method: str, endpoint: str):
        origin = request_origin()
        return self.counter.labels(method, endpoint, origin.client, origin.actor)


received_counter = RequestCounter('Requests_Received', 'HTTP Requests')
success_counter = RequestCounter('Requests_Success', 'HTTP Success')
failure_counter = RequestCounter('Requests_Failed', 'HTTP Failures')

__API_REFERENCE__ = 'https://github.com/fabric-testbed/ControlFramework'
