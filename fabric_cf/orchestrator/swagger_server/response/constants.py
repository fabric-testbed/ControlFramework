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

GET_METHOD = 'get'
POST_METHOD = 'post'
PUT_METHOD = 'put'
DELETE_METHOD = 'delete'

RESOURCES_PATH = '/resources'
RESOURCES_SUMMARY_PATH = '/resources/summary'
RESOURCES_CALENDAR_PATH = '/resources/calendar'
RESOURCES_FIND_SLOT_PATH = '/resources/find-slot'
PORTAL_RESOURCES_PATH = '/portalresources'
PORTAL_RESOURCES_SUMMARY_PATH = '/portalresources/summary'

# Metrics label for POST /slices/creates. The /slices/create endpoint was removed; the value is kept so
# existing Prometheus series and dashboards do not change.
SLICES_CREATE_PATH = '/slices/create'
SLICES_MODIFY_PATH = '/slices/modify/{slice_id}'
SLICES_MODIFY_ACCEPT_PATH = '/slices/modify/{slice_id}/accept'
SLICES_DELETE_PATH = '/slices/delete'
SLICES_DELETE_SLICE_ID_PATH = '/slices/delete/{slice_id}'
SLICES_GET_PATH = '/slices'
SLICES_GET_SLICE_ID_PATH = '/slices/{slice_id}'
SLICES_RENEW_PATH = '/slices/renew/{slice_id}'
SLICE_STATUS_SLICE_ID_PATH = '/slices/status/{slice_id}'


SLIVERS_GET_PATH = '/slivers'
SLIVERS_GET_SLIVER_ID_PATH = '/slivers/{sliver_id}'
POAS_POST_SLIVER_ID_PATH = '/poas/create/{sliver_id}'
POAS_GET_PATH = '/poas'
POAS_GET_POA_ID_PATH = '/poas/{poa_id}'

VERSIONS_PATH = '/version'

METRICS_GET_PATH = '/metrics/overview'
