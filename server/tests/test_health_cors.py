# Copyright 2026 Dennis Logghe
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""REQ-BUG-022 criterion 1: /health and its CORS preflight answer cross-origin.

A browser client on another origin can read the ``/health`` reply only when it
carries ``Access-Control-Allow-Origin``, and a request with an ``Authorization``
header is preceded by an ``OPTIONS /health`` preflight that must be answered too.
"""

import asyncio
import json

import requests
import websockets

from artalized_server.api import WebSocketAPI
from tests.test_public_api import _build_api, _port

_ORIGIN = "http://localhost:5555"


async def _request(api: WebSocketAPI, method: str, path: str, headers: dict) -> requests.Response:
    url = f"http://127.0.0.1:{_port(api)}{path}"
    return await asyncio.to_thread(requests.request, method, url, headers=headers, timeout=5)


class TestHealthCors:
    async def test_health_get_allows_any_origin_without_credentials(self, tmp_path):
        api = await _build_api(tmp_path)
        try:
            response = await _request(api, "GET", "/health", {"Origin": _ORIGIN})
        finally:
            await api.stop()
        assert response.status_code == 200
        assert response.text == "OK"
        assert response.headers["Access-Control-Allow-Origin"] == "*"
        assert "Access-Control-Allow-Credentials" not in response.headers

    async def test_health_preflight_is_answered_with_cors_headers(self, tmp_path):
        api = await _build_api(tmp_path)
        try:
            response = await _request(
                api,
                "OPTIONS",
                "/health",
                {
                    "Origin": _ORIGIN,
                    "Access-Control-Request-Method": "GET",
                    "Access-Control-Request-Headers": "authorization",
                },
            )
        finally:
            await api.stop()
        assert 200 <= response.status_code < 300
        assert response.headers["Access-Control-Allow-Origin"] == "*"
        assert "GET" in response.headers["Access-Control-Allow-Methods"]
        assert "Authorization" in response.headers["Access-Control-Allow-Headers"]

    async def test_preflight_is_scoped_to_health(self, tmp_path):
        api = await _build_api(tmp_path)
        try:
            outcome = await _request_or_none(api, "OPTIONS", "/api")
        finally:
            await api.stop()
        assert outcome is None or "Access-Control-Allow-Origin" not in outcome.headers

    async def test_discovery_reply_is_unchanged(self, tmp_path):
        api = await _build_api(tmp_path)
        try:
            response = await _request(api, "GET", "/api", {"Origin": _ORIGIN})
        finally:
            await api.stop()
        assert response.status_code == 200
        assert "Access-Control-Allow-Origin" not in response.headers

    async def test_websocket_auth_still_works(self, tmp_path):
        api = await _build_api(tmp_path)
        try:
            async with await websockets.connect(f"ws://127.0.0.1:{_port(api)}") as ws:
                await ws.send(json.dumps({"type": "auth", "id_token": "good"}))
                reply = json.loads(await ws.recv())
        finally:
            await api.stop()
        assert reply["type"] == "auth_ok"


async def _request_or_none(api: WebSocketAPI, method: str, path: str):
    headers = {"Origin": _ORIGIN, "Access-Control-Request-Method": "GET"}
    try:
        return await _request(api, method, path, headers)
    except requests.exceptions.RequestException:
        return None
