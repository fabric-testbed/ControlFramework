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
import enum
import json
import os
from typing import Tuple, Union, List

import requests
from fim.user import GraphFormat

@enum.unique
class Status(enum.Enum):
    OK = 1
    INVALID_ARGUMENTS = 2
    FAILURE = 3


class OrchestratorHelper:
    HTTP_OK = 200
    # (connect, read) timeout in seconds so helper calls cannot hang indefinitely.
    HTTP_TIMEOUT = (10, 60)
    PROP_DATA = "data"
    PROP_SLIVERS = "slivers"
    PROP_SLICES = "slices"

    def __init__(self):
        self.host = "http://localhost:8700"
        self.token = self.load_token()
        self.headers = {
            'accept': 'application/json',
            'Authorization': f"Bearer {self.token}"
        }
        self.ssh_key = "empty ssh string"

    @staticmethod
    def load_token() -> str:
        """
        Identity token for the integration tests, from FABRIC_ID_TOKEN or, as FABlib does, from the
        id_token in the JSON file named by FABRIC_TOKEN_LOCATION. Never commit a token to this file.
        """
        token = os.environ.get("FABRIC_ID_TOKEN")
        if token:
            return token.strip()
        location = os.environ.get("FABRIC_TOKEN_LOCATION")
        if location:
            with open(os.path.expanduser(location)) as f:
                token = json.load(f).get("id_token")
            if token:
                return token
            raise ValueError(f"No id_token in {location}")
        raise ValueError("Set FABRIC_ID_TOKEN or FABRIC_TOKEN_LOCATION to run the integration tests")

    def resources(self, level: int = 1):
        url = f"{self.host}/resources?level={level}&force_refresh=true"
        return requests.get(url, headers=self.headers, verify=False, timeout=self.HTTP_TIMEOUT)

    def portal_resources(self, graph_format: GraphFormat = GraphFormat.JSON_NODELINK):
        url = f"{self.host}/portalresources?graph_format={graph_format.name}"
        headers = {'accept': 'application/json'}
        return requests.get(url, headers=headers, verify=False, timeout=self.HTTP_TIMEOUT)

    def create(self, slice_graph: str, slice_name: str,
               lease_end_time: str = None) -> Tuple[Status, Union[list, requests.Response]]:
        params = {'name': slice_name}
        if lease_end_time is not None:
            params['lease_end_time'] = lease_end_time
        body = {'graph_model': slice_graph, 'ssh_keys': [self.ssh_key]}
        response = requests.post(f"{self.host}/slices/creates", params=params, headers=self.headers, json=body,
                                 verify=False, timeout=self.HTTP_TIMEOUT)
        if response.status_code == self.HTTP_OK:
            reservations = response.json()[self.PROP_DATA]
            return Status.OK, reservations
        else:
            return Status.FAILURE, response

    def delete(self, slice_id: str) -> Tuple[Status, requests.Response]:
        url = f"{self.host}/slices/delete/{slice_id}"
        response = requests.delete(url, headers=self.headers, verify=False, timeout=self.HTTP_TIMEOUT)
        if response.status_code == self.HTTP_OK:
            return Status.OK, response
        else:
            return Status.FAILURE, response

    def slices(self, slice_id: str = None,
               state: str = "Active") -> Tuple[Status, Union[list, str, requests.Response]]:
        url = f"{self.host}/slices?state={state}"
        if slice_id is not None:
            url = f"{self.host}/slices/{slice_id}?graph_format=GRAPHML"

        response = requests.get(url, headers=self.headers, verify=False, timeout=self.HTTP_TIMEOUT)
        if response.status_code == self.HTTP_OK:
            slices = response.json()[self.PROP_DATA]
            return Status.OK, slices
        else:
            return Status.FAILURE, response

    def slivers(self, slice_id: str, sliver_id: str = None) -> Tuple[Status, Union[list, str, requests.Response]]:
        url = f"{self.host}/slivers?slice_id={slice_id}"
        if sliver_id is not None:
            url = f"{self.host}/slivers/{sliver_id}?slice_id={slice_id}"

        response = requests.get(url, headers=self.headers, verify=False, timeout=self.HTTP_TIMEOUT)
        if response.status_code == self.HTTP_OK:
            reservations = response.json()[self.PROP_DATA]
            return Status.OK, reservations
        else:
            return Status.FAILURE, response

    def renew(self, slice_id: str, new_lease_end_time: str) -> Tuple[Status, Union[requests.Response, None]]:
        """
        Renew a slice
        @param token fabric token
        @param slice_id slice_id
        @param new_lease_end_time new_lease_end_time
        @return Tuple containing Status and List of Reservation Id failed to extend
        """
        response = None
        try:
            # Set the tokens
            url = f"{self.host}/slices/renew/{slice_id}?new_lease_end_time={new_lease_end_time}"
            response = requests.post(url, headers=self.headers, verify=False, timeout=self.HTTP_TIMEOUT)
            if response.status_code != self.HTTP_OK:
                return Status.FAILURE, response

            return Status.OK, response
        except Exception as e:
            return Status.FAILURE, response