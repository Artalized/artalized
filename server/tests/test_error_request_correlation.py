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

"""REQ-UI-083 bug-002: an ``error`` reply names the request that caused it.

A client multiplexes many one-shot requests over one socket. Without a
correlation id on the error path the only safe reading of an error frame is
"one of my requests failed", so the client has to fail all of them -- which is
how an error for one request surfaced as a spurious failure of an unrelated
request that merely happened to be in flight. The echo tested here is what lets
a client fail exactly one.
"""

import json
from pathlib import Path

import pytest
import websockets

from artalized_server.api import WebSocketAPI
from artalized_server.auth import SessionStore, TokenVerificationError, VerifiedIdentity
from artalized_server.projects import ProjectRegistry
from artalized_server.registry import PipelineRegistry
from artalized_server.run_monitor import RunMonitorStore
from artalized_server.runner import PipelineRunner
from artalized_server.store import SQLiteStateStore

USER_EMAIL = "user@example.com"


class _FakeVerifier:
    def verify(self, id_token: str) -> VerifiedIdentity:
        if id_token.startswith("good"):
            return VerifiedIdentity(user_sub="user-sub", email=USER_EMAIL)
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


async def _build_api(tmp_path: Path) -> WebSocketAPI:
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
        verifier=_FakeVerifier(),
        session_store=session_store,
    )
    await api.start(host="127.0.0.1", port=0)
    return api


async def _send_recv(ws, message: dict) -> dict:
    await ws.send(json.dumps(message))
    return json.loads(await ws.recv())


@pytest.fixture
async def api(tmp_path):
    api = await _build_api(tmp_path)
    yield api
    await api.stop()


async def _connect_as_user(api: WebSocketAPI):
    port = api._server.sockets[0].getsockname()[1]
    ws = await websockets.connect(f"ws://127.0.0.1:{port}")
    response = await _send_recv(ws, {"type": "auth", "id_token": "good"})
    assert response["type"] == "auth_ok"
    return ws


class TestErrorRequestCorrelation:
    async def test_an_unknown_verb_error_echoes_the_request_id(self, api):
        ws = await _connect_as_user(api)
        try:
            response = await _send_recv(ws, {"type": "no_such_verb", "request_id": "req-7"})
        finally:
            await ws.close()
        assert response["type"] == "error"
        assert response["request_id"] == "req-7"

    async def test_a_handler_raised_error_echoes_the_request_id(self, api):
        """The echo is stamped on the shared send path, so it reaches error
        replies emitted from inside a handler, not only the dispatch-level
        unknown-verb reply."""
        ws = await _connect_as_user(api)
        try:
            response = await _send_recv(ws, {"type": "runs.dag", "request_id": "req-42"})
        finally:
            await ws.close()
        assert response["type"] == "error"
        assert response["request_id"] == "req-42"

    async def test_a_request_without_an_id_gets_an_unstamped_error(self, api):
        """A client that sends no id is unaffected -- the frame is exactly what
        it was before, so nothing depending on the old shape breaks."""
        ws = await _connect_as_user(api)
        try:
            response = await _send_recv(ws, {"type": "no_such_verb"})
        finally:
            await ws.close()
        assert response["type"] == "error"
        assert "request_id" not in response

    async def test_an_id_is_not_inherited_by_a_later_request(self, api):
        """The context var is reset per dispatch, so an un-tagged request that
        follows a tagged one cannot be mis-attributed to it."""
        ws = await _connect_as_user(api)
        try:
            tagged = await _send_recv(ws, {"type": "no_such_verb", "request_id": "req-1"})
            untagged = await _send_recv(ws, {"type": "no_such_verb"})
        finally:
            await ws.close()
        assert tagged["request_id"] == "req-1"
        assert "request_id" not in untagged
