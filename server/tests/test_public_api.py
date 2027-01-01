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

"""The public API version line and its pre-authentication discovery document.

Covers the one machine-readable version declaration, the derived major, and the
plain-HTTP discovery endpoint that must be readable before any credential is
presented -- including that the document reports the connection auth mode the
instance actually runs.
"""

import asyncio
import json
import re
from pathlib import Path

import requests
import websockets

from artalized_server.api import WebSocketAPI
from artalized_server.auth import (
    DevIdentityVerifier,
    SessionStore,
    TokenVerificationError,
    VerifiedIdentity,
)
from artalized_server.projects import ProjectRegistry
from artalized_server.public_api import (
    ADDON_AUTH_SCHEME,
    PUBLIC_API_MAJOR,
    PUBLIC_API_VERSION,
    ConnectionAuthMode,
    discovery_document,
)
from artalized_server.registry import PipelineRegistry
from artalized_server.run_monitor import RunMonitorStore
from artalized_server.runner import PipelineRunner
from artalized_server.store import SQLiteStateStore

# Semantic version with an optional pre-release identifier.
_SEMVER = re.compile(r"^(\d+)\.(\d+)\.(\d+)(?:-[0-9A-Za-z.-]+)?$")


class _FakeVerifier:
    def verify(self, id_token: str) -> VerifiedIdentity:
        if id_token == "good":
            return VerifiedIdentity(user_sub="user-sub", email="user@example.com")
        raise TokenVerificationError(f"invalid token: {id_token!r}")


class _NoopDeployer:
    def is_git_repo(self, path: Path) -> bool:  # pragma: no cover - unused
        return False

    def git_init(self, path: Path) -> None:  # pragma: no cover - unused
        pass

    def base_deploy(self, path: Path) -> None:  # pragma: no cover - unused
        pass

    def install_packs(self, path, pack_names):  # pragma: no cover - unused
        return []


async def _build_api(tmp_path: Path, *, verifier=None, no_auth: bool = False) -> WebSocketAPI:
    store = SQLiteStateStore(db_path=tmp_path / "state.db")
    store.open()
    session_store = SessionStore(tmp_path / "sessions.db")
    session_store.open()
    registry = PipelineRegistry(store)
    runner = PipelineRunner(registry, pipeline_fn=lambda pid, ws, cfg: None)
    api = WebSocketAPI(
        registry,
        store,
        runner,
        ProjectRegistry(store),
        _NoopDeployer(),
        RunMonitorStore(db_path=tmp_path / "state.db"),
        artalized_root=tmp_path,
        verifier=verifier or _FakeVerifier(),
        session_store=session_store,
        no_auth=no_auth,
    )
    await api.start(host="127.0.0.1", port=0)
    return api


def _port(api: WebSocketAPI) -> int:
    return api._server.sockets[0].getsockname()[1]


async def _get_discovery(api: WebSocketAPI) -> dict:
    port = _port(api)
    response = await asyncio.to_thread(requests.get, f"http://127.0.0.1:{port}/api", timeout=5)
    assert response.status_code == 200
    assert response.headers["Content-Type"] == "application/json"
    return response.json()


class TestVersionLine:
    def test_version_is_semantic(self):
        assert _SEMVER.match(PUBLIC_API_VERSION)

    def test_major_is_derived_from_the_version(self):
        assert PUBLIC_API_MAJOR == int(PUBLIC_API_VERSION.split(".", 1)[0])

    def test_node_replay_verbs_are_an_additive_minor_bump_past_1_3(self):
        # REQ-PIPELINE-108 added three public verbs: a minor bump within major 1.
        major, minor, _ = PUBLIC_API_VERSION.split(".", 2)
        assert (int(major), int(minor)) >= (1, 4)

    def test_pack_readiness_verb_is_an_additive_minor_bump_past_1_4(self):
        # REQ-PLATFORM-075 added the public packs.readiness verb: a minor bump within major 1.
        major, minor, _ = PUBLIC_API_VERSION.split(".", 2)
        assert (int(major), int(minor)) >= (1, 5)

    def test_discovery_document_shape_is_frozen(self):
        document = discovery_document(ConnectionAuthMode.GOOGLE_OAUTH)
        assert set(document) == {
            "service",
            "public_api_version",
            "public_api_major",
            "authentication",
        }
        assert set(document["authentication"]) == {"connection", "addon"}
        assert document["service"] == "artalized"
        assert document["public_api_version"] == PUBLIC_API_VERSION
        assert document["public_api_major"] == PUBLIC_API_MAJOR
        assert document["authentication"]["addon"] == ADDON_AUTH_SCHEME


class TestDiscoveryEndpoint:
    async def test_discovery_is_readable_without_any_credential(self, tmp_path):
        api = await _build_api(tmp_path)
        try:
            document = await _get_discovery(api)
        finally:
            await api.stop()
        assert document["public_api_version"] == PUBLIC_API_VERSION
        assert document["public_api_major"] == PUBLIC_API_MAJOR
        assert document["authentication"]["connection"] == "google-oauth"
        assert document["authentication"]["addon"] == ADDON_AUTH_SCHEME

    async def test_discovery_reports_dev_identities_mode(self, tmp_path):
        verifier = DevIdentityVerifier(
            {
                "owner-token": VerifiedIdentity(user_sub="o", email="owner@example.com"),
                "addon-token": VerifiedIdentity(user_sub="a", email="addon@example.com"),
            }
        )
        api = await _build_api(tmp_path, verifier=verifier)
        try:
            document = await _get_discovery(api)
        finally:
            await api.stop()
        assert document["authentication"]["connection"] == "dev-identities"

    async def test_discovery_reports_no_auth_mode(self, tmp_path):
        api = await _build_api(tmp_path, no_auth=True)
        try:
            document = await _get_discovery(api)
        finally:
            await api.stop()
        assert document["authentication"]["connection"] == "none"

    async def test_health_endpoint_is_unaffected(self, tmp_path):
        api = await _build_api(tmp_path)
        try:
            port = _port(api)
            response = await asyncio.to_thread(
                requests.get, f"http://127.0.0.1:{port}/health", timeout=5
            )
        finally:
            await api.stop()
        assert response.status_code == 200
        assert response.text == "OK"


class TestServerInfoDerivation:
    async def test_server_info_reports_the_version_from_the_one_place(self, tmp_path):
        api = await _build_api(tmp_path)
        try:
            async with await websockets.connect(f"ws://127.0.0.1:{_port(api)}") as ws:
                await ws.send(json.dumps({"type": "auth", "id_token": "good"}))
                auth_ok = json.loads(await ws.recv())
                assert auth_ok["type"] == "auth_ok"
                await ws.send(json.dumps({"type": "server.info"}))
                info = json.loads(await ws.recv())
        finally:
            await api.stop()
        assert info["type"] == "server.info"
        assert info["public_api_version"] == PUBLIC_API_VERSION
