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

"""Server-side coverage for the read-only config/audit WebSocket handlers.

Each test wires a fresh ``WebSocketAPI`` against a per-test SQLite store and
exchanges authenticated WebSocket messages. Loopback connections are owners by
construction; the owner-gate test flips the ``_is_localhost_connection`` seam so
the connection is treated as a non-owner remote caller.
"""

import json
from pathlib import Path

import websockets

from artalized_server.api import WebSocketAPI
from artalized_server.auth import SessionStore, TokenVerificationError, VerifiedIdentity
from artalized_server.auth_mode import AuthMode
from artalized_server.projects import ProjectRegistry
from artalized_server.registry import PipelineRegistry
from artalized_server.run_monitor import RunMonitorStore
from artalized_server.runner import PipelineRunner
from artalized_server.state import AuditEvent, Project
from artalized_server.store import SQLiteStateStore
from tests.remote_callers import treat_as_remote_accounts


class _FakeVerifier:
    def verify(self, id_token: str) -> VerifiedIdentity:
        if id_token.startswith("good"):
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


def _make_session_store(tmp_path: Path) -> SessionStore:
    store = SessionStore(tmp_path / "sessions.db")
    store.open()
    return store


async def _build_api(
    tmp_path: Path,
    *,
    auth_mode: AuthMode = AuthMode.API_KEY,
) -> WebSocketAPI:
    store = SQLiteStateStore(db_path=tmp_path / "state.db")
    store.open()
    registry = PipelineRegistry(store)
    runner = PipelineRunner(registry, pipeline_fn=lambda pid, ws, cfg: None)
    project_registry = ProjectRegistry(store)
    run_monitor = RunMonitorStore(db_path=tmp_path / "state.db")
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
        auth_mode=auth_mode,
    )
    await api.start(host="127.0.0.1", port=0)
    return api


def _port(api: WebSocketAPI) -> int:
    return api._server.sockets[0].getsockname()[1]


async def _send_recv(ws, message: dict) -> dict:
    await ws.send(json.dumps(message))
    return json.loads(await ws.recv())


async def _connect_authenticated(api: WebSocketAPI):
    ws = await websockets.connect(f"ws://127.0.0.1:{_port(api)}")
    response = await _send_recv(ws, {"type": "auth", "id_token": "good"})
    assert response["type"] == "auth_ok", f"auth failed: {response}"
    return ws


def _seed_project(store: SQLiteStateStore, name: str, emails: list[str]) -> Project:
    project = Project.new(name=name, workspace_path=f"/ws/{name}")
    store.save_project(project)
    for email in emails:
        store.add_allowlist_entry(project.id, email)
    return project


def _seed_audit_event(
    store: SQLiteStateStore,
    *,
    event_id: str,
    event_type: str,
    timestamp: str,
    code: str | None = None,
) -> AuditEvent:
    event = AuditEvent(
        id=event_id,
        event_type=event_type,
        timestamp=timestamp,
        caller_identity=None,
        client_kind="server",
        source_endpoint=None,
        code=code,
        node_id=None,
        requested_resource=None,
    )
    store.save_audit_event(event)
    return event


def _seeded(entries: list[dict]) -> list[str]:
    """The ids of the entries, without the test's own sign-in, which is recorded as well."""
    return [entry["id"] for entry in entries if entry["event_type"] != "account.signed_in"]


class TestConfigShow:
    async def test_reports_mode_bind_address_and_per_project_counts(self, tmp_path):
        api = await _build_api(tmp_path, auth_mode=AuthMode.API_KEY)
        _seed_project(api._store, "alpha", ["a@x.com", "b@x.com"])
        _seed_project(api._store, "beta", ["c@x.com"])
        try:
            async with await _connect_authenticated(api) as ws:
                response = await _send_recv(ws, {"type": "config_show"})
        finally:
            await api.stop()
        assert response["type"] == "config"
        assert response["auth_mode"] == "api-key"
        assert response["bind_address"].startswith("127.0.0.1:")
        assert response["registration_policy"]
        counts = {row["name"]: row["count"] for row in response["allowlist_counts"]}
        assert counts == {"alpha": 2, "beta": 1}

    async def test_no_projects_yields_empty_counts(self, tmp_path):
        api = await _build_api(tmp_path)
        try:
            async with await _connect_authenticated(api) as ws:
                response = await _send_recv(ws, {"type": "config_show"})
        finally:
            await api.stop()
        assert response["allowlist_counts"] == []


class TestAuditList:
    async def test_lists_all_events_in_timestamp_order(self, tmp_path):
        api = await _build_api(tmp_path)
        _seed_audit_event(
            api._store,
            event_id="e1",
            event_type="auth_mode.startup",
            timestamp="2026-01-01T00:00:00+00:00",
        )
        _seed_audit_event(
            api._store,
            event_id="e2",
            event_type="agent_thread.write_allowed",
            timestamp="2026-03-01T00:00:00+00:00",
        )
        try:
            async with await _connect_authenticated(api) as ws:
                response = await _send_recv(ws, {"type": "audit_list"})
        finally:
            await api.stop()
        assert response["type"] == "audit_entries"
        assert _seeded(response["entries"]) == ["e1", "e2"]

    async def test_response_carries_total_limit_and_truncation_signal(self, tmp_path):
        # arch-003: the audit_entries payload reports the full match count, the
        # applied cap, and whether older matches were dropped, so a caller is
        # never silently handed a capped view mistaken for the whole set.
        api = await _build_api(tmp_path)
        _seed_audit_event(
            api._store,
            event_id="e1",
            event_type="auth_mode.startup",
            timestamp="2026-01-01T00:00:00+00:00",
        )
        _seed_audit_event(
            api._store,
            event_id="e2",
            event_type="auth_mode.startup",
            timestamp="2026-02-01T00:00:00+00:00",
        )
        try:
            async with await _connect_authenticated(api) as ws:
                response = await _send_recv(ws, {"type": "audit_list"})
        finally:
            await api.stop()
        assert response["type"] == "audit_entries"
        # The two seeded events and the sign-in of this test.
        assert response["total"] == 3
        assert response["limit"] == 500
        assert response["truncated"] is False

    async def test_since_filters_out_earlier_events(self, tmp_path):
        api = await _build_api(tmp_path)
        _seed_audit_event(
            api._store,
            event_id="old",
            event_type="auth_mode.startup",
            timestamp="2026-01-01T00:00:00+00:00",
        )
        _seed_audit_event(
            api._store,
            event_id="new",
            event_type="auth_mode.startup",
            timestamp="2026-06-01T00:00:00+00:00",
        )
        try:
            async with await _connect_authenticated(api) as ws:
                response = await _send_recv(
                    ws, {"type": "audit_list", "since": "2026-03-01T00:00:00+00:00"}
                )
        finally:
            await api.stop()
        assert _seeded(response["entries"]) == ["new"]

    async def test_event_type_filters(self, tmp_path):
        api = await _build_api(tmp_path)
        _seed_audit_event(
            api._store,
            event_id="startup",
            event_type="auth_mode.startup",
            timestamp="2026-01-01T00:00:00+00:00",
        )
        _seed_audit_event(
            api._store,
            event_id="write",
            event_type="agent_thread.write_denied",
            timestamp="2026-02-01T00:00:00+00:00",
        )
        try:
            async with await _connect_authenticated(api) as ws:
                response = await _send_recv(
                    ws,
                    {"type": "audit_list", "event_type": "agent_thread.write_denied"},
                )
        finally:
            await api.stop()
        ids = [entry["id"] for entry in response["entries"]]
        assert ids == ["write"]

    async def test_malformed_since_rejected(self, tmp_path):
        api = await _build_api(tmp_path)
        try:
            async with await _connect_authenticated(api) as ws:
                response = await _send_recv(ws, {"type": "audit_list", "since": "not-a-timestamp"})
        finally:
            await api.stop()
        assert response["type"] == "error"
        assert response["code"] == "invalid_timestamp"
        assert response["field"] == "since"

    async def test_tz_naive_since_filters_without_crashing(self, tmp_path):
        # bug-001 regression: a valid tz-naive --since (date only) must filter the
        # audit list, not raise and tear down the WebSocket connection.
        api = await _build_api(tmp_path)
        _seed_audit_event(
            api._store,
            event_id="before",
            event_type="auth_mode.startup",
            timestamp="2026-07-09T23:00:00+00:00",
        )
        _seed_audit_event(
            api._store,
            event_id="after",
            event_type="auth_mode.startup",
            timestamp="2026-07-10T01:00:00+00:00",
        )
        try:
            async with await _connect_authenticated(api) as ws:
                response = await _send_recv(ws, {"type": "audit_list", "since": "2026-07-10"})
        finally:
            await api.stop()
        assert response["type"] == "audit_entries"
        ids = _seeded(response["entries"])
        assert ids == ["after"]


class TestAuditShow:
    async def test_returns_full_event_payload(self, tmp_path):
        api = await _build_api(tmp_path)
        _seed_audit_event(
            api._store,
            event_id="evt-1",
            event_type="auth_mode.startup",
            timestamp="2026-01-01T00:00:00+00:00",
            code="api-key",
        )
        try:
            async with await _connect_authenticated(api) as ws:
                response = await _send_recv(ws, {"type": "audit_show", "event_id": "evt-1"})
        finally:
            await api.stop()
        assert response["type"] == "audit_event"
        event = response["event"]
        assert event["id"] == "evt-1"
        assert event["event_type"] == "auth_mode.startup"
        assert event["code"] == "api-key"
        assert event["client_kind"] == "server"

    async def test_unknown_id_returns_not_found(self, tmp_path):
        api = await _build_api(tmp_path)
        try:
            async with await _connect_authenticated(api) as ws:
                response = await _send_recv(ws, {"type": "audit_show", "event_id": "ghost"})
        finally:
            await api.stop()
        assert response["type"] == "error"
        assert response["code"] == "not_found"

    async def test_missing_event_id_rejected(self, tmp_path):
        api = await _build_api(tmp_path)
        try:
            async with await _connect_authenticated(api) as ws:
                response = await _send_recv(ws, {"type": "audit_show"})
        finally:
            await api.stop()
        assert response["type"] == "error"
        assert response["field"] == "event_id"


class TestReadOnly:
    async def test_config_and_audit_commands_do_not_mutate_audit_store(self, tmp_path):
        api = await _build_api(tmp_path)
        _seed_audit_event(
            api._store,
            event_id="e1",
            event_type="auth_mode.startup",
            timestamp="2026-01-01T00:00:00+00:00",
        )
        _seed_project(api._store, "alpha", ["a@x.com"])
        try:
            async with await _connect_authenticated(api) as ws:
                before = [_row_to_tuple(evt) for evt in api._store.list_audit_events()]
                await _send_recv(ws, {"type": "config_show"})
                await _send_recv(ws, {"type": "audit_list"})
                await _send_recv(ws, {"type": "audit_show", "event_id": "e1"})
        finally:
            after = [_row_to_tuple(evt) for evt in api._store.list_audit_events()]
            await api.stop()
        assert before == after


class TestConfigAuditOwnerGate:
    async def test_non_owner_reads_rejected(self, tmp_path):
        api = await _build_api(tmp_path)
        # No owner_subject configured, so a non-localhost caller is never owner.
        treat_as_remote_accounts(api, "user@example.com")
        try:
            async with await _connect_authenticated(api) as ws:
                config = await _send_recv(ws, {"type": "config_show"})
                audit_list = await _send_recv(ws, {"type": "audit_list"})
                audit_show = await _send_recv(ws, {"type": "audit_show", "event_id": "x"})
        finally:
            await api.stop()
        for response in (config, audit_list, audit_show):
            assert response["type"] == "error"
            assert response["code"] == "not_authorized"


def _row_to_tuple(event: AuditEvent) -> tuple:
    return (
        event.id,
        event.event_type,
        event.timestamp,
        event.caller_identity,
        event.client_kind,
        event.source_endpoint,
        event.code,
        event.node_id,
        event.requested_resource,
    )
