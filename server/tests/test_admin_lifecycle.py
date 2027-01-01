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

"""Server-side coverage for the REQ-CLI-011 admin restart endpoint.

Each test wires a fresh ``WebSocketAPI`` against the per-test SQLite store
provided by ``tmp_path``; the websocket client connects, completes the auth
handshake using ``_FakeVerifier``, then exchanges a single ``admin_restart``
message. The fixtures intentionally do not reuse the ``api`` fixture from
``test_api.py`` because these tests need to vary ``owner_email`` and
``on_restart_requested`` per scenario.
"""

import json
from pathlib import Path

import websockets

from artalized_server.api import WebSocketAPI
from artalized_server.auth import SessionStore, TokenVerificationError, VerifiedIdentity
from artalized_server.projects import ProjectRegistry
from artalized_server.registry import PipelineRegistry
from artalized_server.run_monitor import RunMonitorStore
from artalized_server.runner import PipelineRunner
from artalized_server.store import SQLiteStateStore


class _FakeVerifier:
    """Stand-in token verifier — accepts ``good[:<email>]`` and rejects all else.

    The email suffix lets a single test exercise non-owner sessions without
    rebuilding the verifier per call.
    """

    def __init__(self, default_email: str = "owner@example.com") -> None:
        self._default_email = default_email

    def verify(self, id_token: str) -> VerifiedIdentity:
        if id_token.startswith("good"):
            _, _, email = id_token.partition(":")
            return VerifiedIdentity(
                user_sub=email or "owner-sub",
                email=email or self._default_email,
            )
        raise TokenVerificationError(f"invalid token: {id_token!r}")


class _NoopDeployer:
    """Minimal deployer stand-in — admin lifecycle never invokes it."""

    def is_git_repo(self, path: Path) -> bool:  # pragma: no cover - unused
        return False

    def git_init(self, path: Path) -> None:  # pragma: no cover - unused
        pass

    def base_deploy(self, path: Path) -> None:  # pragma: no cover - unused
        pass

    def install_packs(
        self, path: Path, pack_names: list[str]
    ) -> list[str]:  # pragma: no cover - unused
        return []


def _make_session_store(tmp_path: Path) -> SessionStore:
    store = SessionStore(tmp_path / "sessions.db")
    store.open()
    return store


async def _build_api(
    tmp_path: Path,
    *,
    owner_email: str | None = None,
    on_restart_requested=None,
    server_updates=None,
) -> tuple[WebSocketAPI, PipelineRegistry]:
    store = SQLiteStateStore(db_path=tmp_path / "state.db")
    store.open()
    registry = PipelineRegistry(store)
    runner = PipelineRunner(registry, pipeline_fn=lambda pid, ws, cfg: None)
    project_registry = ProjectRegistry(store)
    run_monitor = RunMonitorStore(
        db_path=tmp_path / "state.db",
        start_gate=server_updates.run_start_gate if server_updates is not None else None,
    )
    api = WebSocketAPI(
        registry,
        store,
        runner,
        project_registry,
        _NoopDeployer(),
        run_monitor,
        artalized_root=tmp_path,
        verifier=_FakeVerifier(),
        session_store=_make_session_store(tmp_path),
        owner_email=owner_email,
        on_restart_requested=on_restart_requested,
        server_updates=server_updates,
    )
    await api.start(host="127.0.0.1", port=0)
    return api, registry


def start_run(api: WebSocketAPI, pipeline_id: str, status: str = "running") -> str:
    """The row of a run of a registered pipeline, as a trigger leaves it; returns its id."""
    monitor = api._run_monitor
    run = monitor.create_run(
        pipeline_id=pipeline_id,
        branch_id=monitor.get_or_create_branch(pipeline_id, "main")["id"],
        trigger_source="api",
        dag_snapshot_id="",
    )
    monitor.transition_run(run["id"], status)
    return run["id"]


def _port(api: WebSocketAPI) -> int:
    return api._server.sockets[0].getsockname()[1]


async def _send_recv(ws, message: dict) -> dict:
    await ws.send(json.dumps(message))
    return json.loads(await ws.recv())


async def _connect_as(api: WebSocketAPI, token: str):
    ws = await websockets.connect(f"ws://127.0.0.1:{_port(api)}")
    response = await _send_recv(ws, {"type": "auth", "id_token": token})
    assert response["type"] == "auth_ok", f"auth failed: {response}"
    return ws


class TestAdminRestart:
    async def test_restart_without_running_pipelines_initiates_immediately(self, tmp_path) -> None:
        triggers: list[bool] = []
        api, _ = await _build_api(
            tmp_path,
            on_restart_requested=lambda: triggers.append(True),
        )
        try:
            async with await _connect_as(api, "good:owner@example.com") as ws:
                response = await _send_recv(ws, {"type": "admin_restart"})
        finally:
            await api.stop()
        assert response == {"type": "admin_restart_initiated"}
        assert triggers == [True]

    async def test_check_only_clears_the_gate_without_restarting_the_server(self, tmp_path) -> None:
        triggers: list[bool] = []
        api, _ = await _build_api(tmp_path, on_restart_requested=lambda: triggers.append(True))
        try:
            async with await _connect_as(api, "good:owner@example.com") as ws:
                response = await _send_recv(ws, {"type": "admin_restart", "check_only": True})
        finally:
            await api.stop()
        assert response == {"type": "admin_restart_allowed"}
        assert triggers == []

    async def test_check_only_still_warns_while_pipelines_run(self, tmp_path) -> None:
        triggers: list[bool] = []
        api, registry = await _build_api(
            tmp_path, on_restart_requested=lambda: triggers.append(True)
        )
        record = registry.register("/ws-c", ".artalized/pipelines/dev.yaml")
        start_run(api, record.id)
        try:
            async with await _connect_as(api, "good:owner@example.com") as ws:
                warning = await _send_recv(ws, {"type": "admin_restart", "check_only": True})
                allowed = await _send_recv(
                    ws, {"type": "admin_restart", "check_only": True, "confirm": True}
                )
        finally:
            await api.stop()
        assert warning["type"] == "restart_warning"
        assert allowed == {"type": "admin_restart_allowed"}
        assert triggers == []

    async def test_restart_with_running_pipelines_warns_until_confirmed(self, tmp_path) -> None:
        triggers: list[bool] = []
        api, registry = await _build_api(
            tmp_path,
            on_restart_requested=lambda: triggers.append(True),
        )
        # Seed a running pipeline so the warning gate trips.
        record = registry.register("/ws-a", ".artalized/pipelines/dev.yaml")
        run_id = start_run(api, record.id)
        try:
            async with await _connect_as(api, "good:owner@example.com") as ws:
                warning = await _send_recv(ws, {"type": "admin_restart"})
                assert warning["type"] == "restart_warning"
                assert warning["running_pipelines"] == [
                    {
                        "run_id": run_id,
                        "pipeline_id": record.id,
                        "name": "dev",
                        "workspace_path": "/ws-a",
                    }
                ]
                # Without confirm=true the server must NOT have triggered the
                # callback yet.
                assert triggers == []

                confirmed = await _send_recv(ws, {"type": "admin_restart", "confirm": True})
        finally:
            await api.stop()
        assert confirmed == {"type": "admin_restart_initiated"}
        assert triggers == [True]

    async def test_restart_rejects_non_owner_when_owner_email_configured(self, tmp_path) -> None:
        triggers: list[bool] = []
        api, _ = await _build_api(
            tmp_path,
            owner_email="owner@example.com",
            on_restart_requested=lambda: triggers.append(True),
        )
        try:
            async with await _connect_as(api, "good:intruder@example.com") as ws:
                response = await _send_recv(ws, {"type": "admin_restart", "confirm": True})
        finally:
            await api.stop()
        assert response["type"] == "error"
        assert response["code"] == "not_authorized"
        assert triggers == []

    async def test_restart_accepts_confirm_immediately_when_pipelines_running(
        self, tmp_path
    ) -> None:
        """``confirm=true`` on the first request bypasses the warning even when pipelines are active."""
        triggers: list[bool] = []
        api, registry = await _build_api(
            tmp_path,
            on_restart_requested=lambda: triggers.append(True),
        )
        record = registry.register("/ws-b", ".artalized/pipelines/dev.yaml")
        start_run(api, record.id)
        try:
            async with await _connect_as(api, "good:owner@example.com") as ws:
                response = await _send_recv(ws, {"type": "admin_restart", "confirm": True})
        finally:
            await api.stop()
        assert response == {"type": "admin_restart_initiated"}
        assert triggers == [True]


class TestWorkspaceOwnerDefault:
    """Without ``owner_email`` any authenticated session is the owner."""

    async def test_any_authenticated_session_can_restart(self, tmp_path) -> None:
        triggers: list[bool] = []
        api, _ = await _build_api(
            tmp_path,
            owner_email=None,
            on_restart_requested=lambda: triggers.append(True),
        )
        try:
            async with await _connect_as(api, "good:anyone@example.com") as ws:
                response = await _send_recv(ws, {"type": "admin_restart"})
        finally:
            await api.stop()
        assert response == {"type": "admin_restart_initiated"}
        assert triggers == [True]
