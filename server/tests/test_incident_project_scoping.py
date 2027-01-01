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

"""REQ-BUG-016: incidents.list and incidents.resolve honor a project scope.

Each test drives a real WebSocket connection against a real ``WebSocketAPI``
backed by two registered projects that each own a failed run, so the project
boundary under test is a genuine registry boundary and not a mocked service.
"""

import asyncio
import json
from dataclasses import dataclass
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


@dataclass(frozen=True)
class _Project:
    project_id: str
    pipeline_id: str
    run_id: str
    incident_id: int


@dataclass
class _Server:
    api: WebSocketAPI
    alpha: _Project
    beta: _Project


def _seed_project_with_failed_run(
    api: WebSocketAPI, name: str, root: Path, registry: PipelineRegistry
) -> _Project:
    workspace_path = root / name
    workspace_path.mkdir(parents=True, exist_ok=True)
    project = ProjectRegistry(api._store).register(name, str(workspace_path))
    pipeline = registry.register(str(workspace_path), f"{name}.yaml")
    monitor = api._run_monitor
    snapshot_id = monitor.save_dag_snapshot(pipeline.id, [], [])
    branch = monitor.get_or_create_branch(pipeline.id, "main")
    run = monitor.create_run(
        pipeline_id=pipeline.id,
        branch_id=branch["id"],
        trigger_source="api",
        dag_snapshot_id=snapshot_id,
    )
    # The engine stamps incidents with its own config id, never the registry id.
    incident = monitor.record_incident(
        run_id=run["id"],
        pipeline_id=f"{name}-engine-config",
        failure_reason=f"{name} failed",
        node_id="build",
        node_type="script",
    )
    return _Project(
        project_id=project.id,
        pipeline_id=pipeline.id,
        run_id=run["id"],
        incident_id=incident["id"],
    )


@pytest.fixture
async def server(tmp_path):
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
    alpha = _seed_project_with_failed_run(api, "alpha", tmp_path, registry)
    beta = _seed_project_with_failed_run(api, "beta", tmp_path, registry)
    yield _Server(api=api, alpha=alpha, beta=beta)
    await api.stop()


async def _send_recv(ws, message: dict) -> dict:
    await ws.send(json.dumps(message))
    return json.loads(await ws.recv())


async def _connect_first_party(api: WebSocketAPI):
    port = api._server.sockets[0].getsockname()[1]
    ws = await websockets.connect(f"ws://127.0.0.1:{port}")
    response = await _send_recv(ws, {"type": "auth", "id_token": "good-token"})
    assert response["type"] == "auth_ok"
    return ws


async def _list_incidents(ws, **filters) -> list[dict]:
    response = await _send_recv(ws, {"type": "incidents.list", **filters})
    assert response["type"] == "incidents_list", response
    return response["incidents"]


class TestIncidentsListScopedToAProject:
    async def test_each_project_lists_only_its_own_incident(self, server):
        ws = await _connect_first_party(server.api)
        try:
            alpha = await _list_incidents(ws, project_id=server.alpha.project_id)
            beta = await _list_incidents(ws, project_id=server.beta.project_id)
        finally:
            await ws.close()

        assert [i["id"] for i in alpha] == [server.alpha.incident_id]
        assert [i["id"] for i in beta] == [server.beta.incident_id]

    async def test_a_request_without_project_id_still_returns_every_incident(self, server):
        ws = await _connect_first_party(server.api)
        try:
            everything = await _list_incidents(ws)
        finally:
            await ws.close()

        assert {i["id"] for i in everything} == {
            server.alpha.incident_id,
            server.beta.incident_id,
        }

    async def test_the_open_count_per_project_is_its_own(self, server):
        ws = await _connect_first_party(server.api)
        try:
            counts = {}
            for name, project in (("alpha", server.alpha), ("beta", server.beta)):
                open_incidents = await _list_incidents(
                    ws, project_id=project.project_id, resolved=False
                )
                counts[name] = len(open_incidents)
        finally:
            await ws.close()

        assert counts == {"alpha": 1, "beta": 1}

    async def test_the_wire_object_names_the_owning_runs_registry_pipeline(self, server):
        ws = await _connect_first_party(server.api)
        try:
            alpha = await _list_incidents(ws, project_id=server.alpha.project_id)
        finally:
            await ws.close()

        assert alpha[0]["run_pipeline_id"] == server.alpha.pipeline_id
        assert alpha[0]["pipeline_id"] == "alpha-engine-config"

    async def test_an_incident_whose_run_row_is_gone_is_only_in_the_unscoped_list(self, server):
        orphan = server.api._run_monitor.record_incident(
            run_id="deleted-run",
            pipeline_id="ghost-engine-config",
            failure_reason="orphan",
            node_id="build",
        )
        ws = await _connect_first_party(server.api)
        try:
            scoped = await _list_incidents(ws, project_id=server.alpha.project_id)
            unscoped = await _list_incidents(ws)
        finally:
            await ws.close()

        assert orphan["id"] not in {i["id"] for i in scoped}
        assert orphan["id"] in {i["id"] for i in unscoped}
        orphan_wire = next(i for i in unscoped if i["id"] == orphan["id"])
        assert orphan_wire["run_pipeline_id"] is None

    async def test_a_sub_pipeline_incident_is_attributed_through_its_root_run(self, server):
        sub = server.api._run_monitor.record_incident(
            run_id=f"{server.alpha.run_id}/invoke-node",
            pipeline_id="alpha-engine-config",
            failure_reason="sub failed",
            node_id="inner",
        )
        ws = await _connect_first_party(server.api)
        try:
            alpha = await _list_incidents(ws, project_id=server.alpha.project_id)
            beta = await _list_incidents(ws, project_id=server.beta.project_id)
        finally:
            await ws.close()

        assert sub["id"] in {i["id"] for i in alpha}
        assert sub["id"] not in {i["id"] for i in beta}

    async def test_a_non_string_project_id_is_rejected(self, server):
        ws = await _connect_first_party(server.api)
        try:
            response = await _send_recv(ws, {"type": "incidents.list", "project_id": 7})
        finally:
            await ws.close()

        assert response["type"] == "error"
        assert response["field"] == "project_id"


class TestIncidentsResolveScopedToAProject:
    async def test_resolving_another_projects_incident_is_not_found_and_changes_nothing(
        self, server
    ):
        ws = await _connect_first_party(server.api)
        try:
            response = await _send_recv(
                ws,
                {
                    "type": "incidents.resolve",
                    "incident_id": server.beta.incident_id,
                    "project_id": server.alpha.project_id,
                },
            )
            beta_open = await _list_incidents(ws, project_id=server.beta.project_id, resolved=False)
        finally:
            await ws.close()

        assert response["type"] == "error"
        assert response["code"] == "not_found"
        assert [i["id"] for i in beta_open] == [server.beta.incident_id]

    async def test_resolving_the_projects_own_incident_succeeds_and_leaves_the_other_open(
        self, server
    ):
        ws = await _connect_first_party(server.api)
        try:
            response = await _send_recv(
                ws,
                {
                    "type": "incidents.resolve",
                    "incident_id": server.alpha.incident_id,
                    "project_id": server.alpha.project_id,
                },
            )
            alpha_open = await _list_incidents(
                ws, project_id=server.alpha.project_id, resolved=False
            )
            beta_open = await _list_incidents(ws, project_id=server.beta.project_id, resolved=False)
        finally:
            await ws.close()

        assert response["type"] == "incident_resolved"
        assert response["incident"]["resolved"] is True
        assert alpha_open == []
        assert [i["id"] for i in beta_open] == [server.beta.incident_id]

    async def test_an_orphan_incident_is_not_found_when_a_project_is_given(self, server):
        orphan = server.api._run_monitor.record_incident(
            run_id="deleted-run",
            pipeline_id="ghost-engine-config",
            failure_reason="orphan",
            node_id="build",
        )
        ws = await _connect_first_party(server.api)
        try:
            response = await _send_recv(
                ws,
                {
                    "type": "incidents.resolve",
                    "incident_id": orphan["id"],
                    "project_id": server.alpha.project_id,
                },
            )
        finally:
            await ws.close()

        assert response["code"] == "not_found"

    async def test_resolve_without_a_project_id_keeps_resolving_any_incident(self, server):
        ws = await _connect_first_party(server.api)
        try:
            response = await _send_recv(
                ws, {"type": "incidents.resolve", "incident_id": server.beta.incident_id}
            )
        finally:
            await ws.close()

        assert response["type"] == "incident_resolved"


async def _receive_until(ws, message_type: str) -> dict:
    async with asyncio.timeout(10):
        while True:
            message = json.loads(await ws.recv())
            if message["type"] == message_type:
                return message


class TestIncidentsResolveMany:
    async def test_only_the_projects_own_named_incidents_are_closed(self, server):
        unnamed = server.api._run_monitor.record_incident(
            run_id=server.alpha.run_id,
            pipeline_id="alpha-engine-config",
            failure_reason="recorded after the list was read",
            node_id="build",
            node_type="script",
        )
        ws = await _connect_first_party(server.api)
        try:
            response = await _send_recv(
                ws,
                {
                    "type": "incidents.resolve_many",
                    "project_id": server.alpha.project_id,
                    "incident_ids": [server.alpha.incident_id, server.beta.incident_id, 999_999],
                },
            )
            still_open = await _list_incidents(ws, resolved=False)
        finally:
            await ws.close()

        assert response == {
            "type": "incidents_resolved",
            "incident_ids": [server.alpha.incident_id],
        }
        assert {i["id"] for i in still_open} == {unnamed["id"], server.beta.incident_id}

    async def test_a_backlog_larger_than_the_sql_parameter_limit_is_accepted(self, server):
        ws = await _connect_first_party(server.api)
        try:
            response = await _send_recv(
                ws,
                {
                    "type": "incidents.resolve_many",
                    "project_id": server.alpha.project_id,
                    "incident_ids": list(range(1, 40_001)),
                },
            )
        finally:
            await ws.close()

        assert response["incident_ids"] == [server.alpha.incident_id]

    @pytest.mark.parametrize(
        ("fields", "invalid_field"),
        [
            ({"incident_ids": [1]}, "project_id"),
            ({"project_id": "p"}, "incident_ids"),
            ({"project_id": "p", "incident_ids": ["1"]}, "incident_ids"),
            ({"project_id": "p", "incident_ids": [True]}, "incident_ids"),
        ],
    )
    async def test_a_malformed_request_names_the_field(self, server, fields, invalid_field):
        ws = await _connect_first_party(server.api)
        try:
            response = await _send_recv(ws, {"type": "incidents.resolve_many", **fields})
        finally:
            await ws.close()

        assert response["type"] == "error"
        assert response["field"] == invalid_field


class TestIncidentsClosedBroadcast:
    async def test_an_incident_closed_in_the_store_is_announced_with_its_pipeline(self, server):
        ws = await _connect_first_party(server.api)
        try:
            await server.api._check_incident_closures()
            # The engine closes an incident by writing the store, not by calling the server.
            server.api._run_monitor.resolve_incident(server.alpha.incident_id)
            await server.api._check_incident_closures()
            message = await _receive_until(ws, "incidents_closed")
        finally:
            await ws.close()

        assert message == {
            "type": "incidents_closed",
            "pipeline_id": server.alpha.pipeline_id,
            "incident_ids": [server.alpha.incident_id],
        }
