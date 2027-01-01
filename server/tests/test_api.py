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

import asyncio
import contextlib
import hashlib
import json
import logging
import os
import shutil
import signal
import sqlite3
import subprocess
import sys
import tarfile
import threading
import time
from collections.abc import Sequence
from pathlib import Path

import pytest
import requests
import websockets
import yaml

from artalized_pipeline.audit_model import SCOPES
from artalized_pipeline.identity import IdentityStore
from artalized_server.api import (
    WebSocketAPI,
    _invoke_stub_coverage_generate_cli,
    _invoke_stub_run_cli,
    _list_local_branches,
    _StubRunInvocationError,
)
from artalized_server.auth import (
    SessionStore,
    TokenVerificationError,
    VerifiedIdentity,
)
from artalized_server.capabilities import PackSandboxCapability
from artalized_server.hitl import HitLPoller
from artalized_server.pack_resolution import PACK_SOURCE_DIRNAME, PACK_SOURCE_ENV_VAR
from artalized_server.projects import ProjectRegistry
from artalized_server.registry import PipelineRegistry
from artalized_server.run_monitor import (
    RunMonitorStore,
    incident_key,
)
from artalized_server.run_monitor import (
    _normalize_failure_signature as normalize_failure_signature,
)
from artalized_server.runner import PipelineRunner
from artalized_server.scheduler import Scheduler
from artalized_server.state import Draft, HitLItem, HitLStatus, ThreadType
from artalized_server.store import SQLiteStateStore
from artalized_server.workspace_config import EXPECTED_ARTALIZED_VERSION
from artalized_server.workspace_deployer import DeployerError, SubprocessWorkspaceDeployer
from tests.held_call import GIVE_UP_SECONDS, HeldCall
from tests.legacy_audit_rows import insert_audit_verdict, record_audit_cost, upsert_run_audit
from tests.remote_callers import treat_as_remote_accounts
from tests.state_poll import stop_state_poll


class _FakeVerifier:
    """In-test verifier: 'good' tokens succeed, anything else raises."""

    def __init__(self, identity: VerifiedIdentity | None = None) -> None:
        self._identity = identity or VerifiedIdentity(
            user_sub="test-user", email="test@example.com"
        )
        self.calls: list[str] = []

    def verify(self, id_token: str) -> VerifiedIdentity:
        self.calls.append(id_token)
        if id_token == "good":
            return self._identity
        raise TokenVerificationError(f"Invalid token: {id_token!r}")


@pytest.fixture
def store(tmp_path):
    s = SQLiteStateStore(db_path=tmp_path / "state.db")
    s.open()
    yield s
    s.close()


@pytest.fixture
def registry(store):
    return PipelineRegistry(store)


@pytest.fixture
def runner(registry):
    return PipelineRunner(registry, pipeline_fn=lambda *args, **kwargs: None)


@pytest.fixture
def project_registry(store):
    return ProjectRegistry(store)


class FakeWorkspaceDeployer:
    """Test double that records calls and synthesizes a deployed layout.

    Writes just enough of `.artalized/` for `inspect_artalized_config` to
    classify the directory as VALID after `base_deploy`, and writes a
    `manifest.json` per installed pack so pack-listing endpoints see the
    install. `is_git_repo` reads the real filesystem so tests can seed a
    `.git/` directory to simulate an already-initialized repo.

    `pack_pipelines` declares what each pack ships, keyed by pack name then by
    file name; installing a pack purges and rewrites its `pipelines/` directory
    from that mapping, mirroring the real installer's purge-then-write so a test
    can model a pack upgrade by mutating the mapping between two installs.
    `declared_packs` names the packs `install_declared_packs` should install.
    """

    def __init__(self) -> None:
        self.calls: list[tuple] = []
        self.pack_pipelines: dict[str, dict[str, str]] = {}
        # Extra manifest.json fields per pack name (for example `config_sources`).
        self.pack_manifests: dict[str, dict] = {}
        self.declared_packs: list[str] = []

    def is_git_repo(self, path: Path) -> bool:
        self.calls.append(("is_git_repo", path))
        return (path / ".git").exists()

    def git_init(self, path: Path) -> None:
        self.calls.append(("git_init", path))
        (path / ".git").mkdir(exist_ok=True)

    def base_deploy(self, path: Path) -> None:
        self.calls.append(("base_deploy", path))
        artalized = path / ".artalized"
        artalized.mkdir(exist_ok=True)
        (artalized / "schemas").mkdir(exist_ok=True)
        (artalized / "scripts").mkdir(exist_ok=True)
        (artalized / "VERSION").write_text(f"{EXPECTED_ARTALIZED_VERSION}\n")
        (artalized / "schemas" / "pipeline.schema.json").write_text("{}")
        (artalized / "scripts" / "check-version.sh").write_text("#!/bin/sh\n")

    def install_packs(self, path: Path, pack_names: list[str]) -> list[str]:
        self.calls.append(("install_packs", path, list(pack_names)))
        self._deploy(path, pack_names)
        return list(pack_names)

    def ensure_local_exclude(self, path: Path) -> None:
        self.calls.append(("ensure_local_exclude", path))

    def tracked_artalized_files(self, path: Path) -> list[str]:
        self.calls.append(("tracked_artalized_files", path))
        return []

    def install_declared_packs(self, path: Path) -> list[str]:
        self.calls.append(("install_declared_packs", path))
        self._deploy(path, self.declared_packs)
        return list(self.declared_packs)

    def _deploy(self, path: Path, pack_names: list[str]) -> None:
        for name in pack_names:
            pack_dir = path / ".artalized" / "packs" / name
            pack_dir.mkdir(parents=True, exist_ok=True)
            (pack_dir / "manifest.json").write_text(
                json.dumps(
                    {
                        "name": name,
                        "supported_artalized_version": "0.1.0",
                        **self.pack_manifests.get(name, {}),
                    }
                )
            )
            pipelines_dir = pack_dir / "pipelines"
            if pipelines_dir.exists():
                shutil.rmtree(pipelines_dir)
            shipped = self.pack_pipelines.get(name)
            if not shipped:
                continue
            pipelines_dir.mkdir()
            for file_name, content in shipped.items():
                (pipelines_dir / file_name).write_text(content)


@pytest.fixture
def run_monitor(tmp_path):
    return RunMonitorStore(db_path=tmp_path / "state.db")


@pytest.fixture
def deployer():
    return FakeWorkspaceDeployer()


@pytest.fixture
def session_store(tmp_path):
    store = SessionStore(tmp_path / "sessions.db")
    store.open()
    return store


@pytest.fixture
def verifier():
    return _FakeVerifier()


@pytest.fixture
async def api(
    registry,
    store,
    runner,
    project_registry,
    run_monitor,
    deployer,
    verifier,
    session_store,
    tmp_path,
):
    server = WebSocketAPI(
        registry,
        store,
        runner,
        project_registry,
        deployer,
        run_monitor,
        artalized_root=tmp_path,
        verifier=verifier,
        session_store=session_store,
    )
    await server.start(host="127.0.0.1", port=0)
    yield server
    await server.stop()


@pytest.fixture
async def manual_state_poll(api):
    await stop_state_poll(api)


def _port(api: WebSocketAPI) -> int:
    return api._server.sockets[0].getsockname()[1]


async def _connect(api: WebSocketAPI):
    """Open a WS connection AND complete the auth handshake using the fake verifier.

    All existing handler tests use this and therefore reach the dispatcher already
    authenticated. Tests that need a raw, unauthenticated connection should use
    `_connect_unauthed` instead.
    """
    ws = await websockets.connect(f"ws://127.0.0.1:{_port(api)}")
    resp = await _send_recv(ws, {"type": "auth", "id_token": "good"})
    assert resp["type"] == "auth_ok", f"Auth handshake failed: {resp}"
    return ws


async def _connect_unauthed(api: WebSocketAPI):
    """Open a WS connection without performing the auth handshake."""
    return await websockets.connect(f"ws://127.0.0.1:{_port(api)}")


async def _send_recv(ws, message: dict) -> dict:
    await ws.send(json.dumps(message))
    return json.loads(await ws.recv())


async def _recv_until(ws, expected_type: str, timeout: float = 2.0) -> dict:
    """Receive frames until one of ``expected_type`` arrives, skipping others.

    A run-scope subscribe replays the run's current run-level and node-level
    state (REQ-CLI-012) plus any pending HITL items (REQ-UI-044 FB-001) before
    the subsequent live broadcast under test arrives; this drains those replay
    frames so the assertion targets the broadcast it cares about.
    """
    while True:
        frame = json.loads(await asyncio.wait_for(ws.recv(), timeout=timeout))
        if frame.get("type") == expected_type:
            return frame


async def test_register_pipeline(api):
    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "register_pipeline",
                "workspace": "/test/workspace",
                "pipeline_config": ".artalized/pipelines/dev.yaml",
            },
        )

    assert resp["type"] == "pipeline_registered"
    assert "pipeline_id" in resp


async def test_register_pipeline_missing_workspace(api):
    async with await _connect(api) as ws:
        resp = await _send_recv(ws, {"type": "register_pipeline"})

    assert resp["type"] == "error"
    assert "workspace" in resp["message"]


async def test_list_pipelines_empty(api):
    async with await _connect(api) as ws:
        resp = await _send_recv(ws, {"type": "list_pipelines"})

    assert resp["type"] == "pipelines_list"
    assert resp["pipelines"] == []


async def test_list_pipelines_returns_registered(api):
    async with await _connect(api) as ws:
        await _send_recv(
            ws,
            {
                "type": "register_pipeline",
                "workspace": "/ws",
            },
        )
        resp = await _send_recv(ws, {"type": "list_pipelines"})

    assert resp["type"] == "pipelines_list"
    assert len(resp["pipelines"]) == 1
    assert resp["pipelines"][0]["workspace_path"] == "/ws"
    assert resp["pipelines"][0]["name"] == "development"


async def test_list_pipelines_includes_name_derived_from_config(api, registry):
    registry.register("/ws", ".artalized/pipelines/development.yaml")
    async with await _connect(api) as ws:
        resp = await _send_recv(ws, {"type": "list_pipelines"})

    assert resp["pipelines"][0]["name"] == "development"


async def test_list_pipelines_filtered_by_project_id(api, project_registry, registry, tmp_path):
    project_a = project_registry.register("alpha", str(tmp_path / "alpha"))
    project_registry.register("beta", str(tmp_path / "beta"))
    registry.register(str(tmp_path / "alpha"), "pipeline.yaml")
    registry.register(str(tmp_path / "beta"), "other.yaml")

    async with await _connect(api) as ws:
        resp = await _send_recv(ws, {"type": "list_pipelines", "project_id": project_a.id})

    assert resp["type"] == "pipelines_list"
    assert len(resp["pipelines"]) == 1
    assert resp["pipelines"][0]["workspace_path"] == str(tmp_path / "alpha")


# REQ-PIPELINE-107 bug-013: a name-scoped lookup returns only that pipeline,
# with or without a project scope, so resolving one pipeline by name does not
# enrich the whole registry.
async def test_list_pipelines_filtered_by_name(api, project_registry, registry, tmp_path):
    project_a = project_registry.register("alpha", str(tmp_path / "alpha"))
    registry.register(str(tmp_path / "alpha"), ".artalized/pipelines/deep-audit-target.yaml")
    registry.register(str(tmp_path / "alpha"), "artalized/reference:pipelines/other.yaml")
    registry.register(
        str(tmp_path / "beta"), "artalized/reference:pipelines/deep-audit-target.yaml"
    )

    async with await _connect(api) as ws:
        unscoped = await _send_recv(ws, {"type": "list_pipelines", "name": "deep-audit-target"})
        scoped = await _send_recv(
            ws, {"type": "list_pipelines", "project_id": project_a.id, "name": "deep-audit-target"}
        )
        absent = await _send_recv(ws, {"type": "list_pipelines", "name": "no-such-pipeline"})

    assert sorted(p["workspace_path"] for p in unscoped["pipelines"]) == [
        str(tmp_path / "alpha"),
        str(tmp_path / "beta"),
    ]
    assert {p["name"] for p in unscoped["pipelines"]} == {"deep-audit-target"}
    assert [p["pipeline_config"] for p in scoped["pipelines"]] == [
        ".artalized/pipelines/deep-audit-target.yaml"
    ]
    assert absent == {"type": "pipelines_list", "pipelines": []}


async def test_list_pipelines_rejects_a_non_string_name(api):
    async with await _connect(api) as ws:
        resp = await _send_recv(ws, {"type": "list_pipelines", "name": 7})

    assert resp["type"] == "error"


async def test_list_pipelines_unknown_project_id_returns_error(api):
    async with await _connect(api) as ws:
        resp = await _send_recv(ws, {"type": "list_pipelines", "project_id": "no-such-id"})

    assert resp["type"] == "error"


# REQ-PIPELINE-016 AC-002: server's pipelines_list surfaces the user_invocable flag.
def _write_minimal_pipeline_yaml(path: Path, *, user_invocable=None) -> None:
    body = "pipeline:\n  id: p\n  nodes:\n    s:\n      type: script\n      script: x.sh\n"
    if user_invocable is not None:
        body += f"  user_invocable: {str(user_invocable).lower()}\n"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(body)


async def test_list_pipelines_includes_user_invocable_default_true(api, registry, tmp_path):
    workspace = tmp_path / "ws"
    config_rel = "pipeline.yaml"
    _write_minimal_pipeline_yaml(workspace / config_rel)
    registry.register(str(workspace), config_rel)

    async with await _connect(api) as ws:
        resp = await _send_recv(ws, {"type": "list_pipelines"})

    assert resp["type"] == "pipelines_list"
    assert len(resp["pipelines"]) == 1
    assert resp["pipelines"][0]["user_invocable"] is True


async def test_list_pipelines_includes_user_invocable_explicit_false(api, registry, tmp_path):
    workspace = tmp_path / "ws"
    config_rel = "pipeline.yaml"
    _write_minimal_pipeline_yaml(workspace / config_rel, user_invocable=False)
    registry.register(str(workspace), config_rel)

    async with await _connect(api) as ws:
        resp = await _send_recv(ws, {"type": "list_pipelines"})

    assert resp["pipelines"][0]["user_invocable"] is False


async def test_list_pipelines_user_invocable_when_yaml_missing_defaults_true(
    api, registry, tmp_path
):
    # Register a pipeline whose YAML does not exist on disk; the lazy reader
    # must still return True (default) rather than raising.
    registry.register(str(tmp_path / "ws"), "missing.yaml")

    async with await _connect(api) as ws:
        resp = await _send_recv(ws, {"type": "list_pipelines"})
    assert resp["pipelines"][0]["user_invocable"] is True


# REQ-UI-064 AC-001: server's pipelines_list surfaces the pipeline YAML's
# declared `binding_profile`, which the launcher preselects.
def _write_pipeline_yaml_with_binding_profile(path: Path, *, binding_profile: str | None) -> None:
    body = "pipeline:\n  id: p\n"
    if binding_profile is not None:
        body += f"  binding_profile: {binding_profile}\n"
    body += "  nodes:\n    s:\n      type: script\n      script: x.sh\n"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(body)


async def test_list_pipelines_includes_declared_binding_profile_mock(api, registry, tmp_path):
    workspace = tmp_path / "ws"
    config_rel = "pipeline.yaml"
    _write_pipeline_yaml_with_binding_profile(workspace / config_rel, binding_profile="mock")
    registry.register(str(workspace), config_rel)

    async with await _connect(api) as ws:
        resp = await _send_recv(ws, {"type": "list_pipelines"})

    assert resp["pipelines"][0]["declared_binding_profile"] == "mock"


async def test_list_pipelines_declared_binding_profile_defaults_to_default(api, registry, tmp_path):
    workspace = tmp_path / "ws"
    config_rel = "pipeline.yaml"
    _write_pipeline_yaml_with_binding_profile(workspace / config_rel, binding_profile=None)
    registry.register(str(workspace), config_rel)

    async with await _connect(api) as ws:
        resp = await _send_recv(ws, {"type": "list_pipelines"})

    assert resp["pipelines"][0]["declared_binding_profile"] == "default"


async def test_list_pipelines_carries_flag_per_pipeline(api, registry, tmp_path):
    ws_dir = tmp_path / "ws"
    _write_minimal_pipeline_yaml(ws_dir / "user.yaml")
    _write_minimal_pipeline_yaml(ws_dir / "sub.yaml", user_invocable=False)
    registry.register(str(ws_dir), "user.yaml")
    registry.register(str(ws_dir), "sub.yaml")

    async with await _connect(api) as ws:
        resp = await _send_recv(ws, {"type": "list_pipelines"})

    by_name = {p["name"]: p["user_invocable"] for p in resp["pipelines"]}
    assert by_name == {"user": True, "sub": False}


# REQ-PIPELINE-016 AC-002: lazy reader behaviour matches the read_auto_start
# precedent (defensive defaults, no exceptions for malformed inputs).
class TestReadUserInvocable:
    def _import(self):
        from artalized_server.api import read_user_invocable

        return read_user_invocable

    def test_returns_true_when_field_absent(self, tmp_path):
        path = tmp_path / "p.yaml"
        path.write_text("pipeline:\n  id: p\n  nodes: {}\n")
        assert self._import()(path) is True

    def test_returns_explicit_true(self, tmp_path):
        path = tmp_path / "p.yaml"
        path.write_text("pipeline:\n  id: p\n  user_invocable: true\n  nodes: {}\n")
        assert self._import()(path) is True

    def test_returns_explicit_false(self, tmp_path):
        path = tmp_path / "p.yaml"
        path.write_text("pipeline:\n  id: p\n  user_invocable: false\n  nodes: {}\n")
        assert self._import()(path) is False

    def test_returns_true_when_file_missing(self, tmp_path):
        assert self._import()(tmp_path / "absent.yaml") is True

    def test_returns_true_when_yaml_malformed(self, tmp_path):
        path = tmp_path / "p.yaml"
        path.write_text("pipeline:\n  id: [unterminated\n")
        assert self._import()(path) is True

    def test_returns_true_when_pipeline_section_missing(self, tmp_path):
        path = tmp_path / "p.yaml"
        path.write_text("not_a_pipeline: true\n")
        assert self._import()(path) is True

    def test_returns_true_when_value_not_boolean(self, tmp_path):
        # Defensive: schema validation is the engine's job; the lazy reader
        # falls back to the safe default rather than raising.
        path = tmp_path / "p.yaml"
        path.write_text("pipeline:\n  id: p\n  user_invocable: yes_string\n  nodes: {}\n")
        assert self._import()(path) is True


# REQ-PIPELINE-040 AC-001 / AC-002: read_pack helper and pipelines_list pack field.
class TestReadPack:
    def _import(self):
        from artalized_server.api import read_pack

        return read_pack

    def test_returns_namespaced_value(self, tmp_path):
        path = tmp_path / "p.yaml"
        path.write_text(
            "pipeline:\n  id: p\n  ai_tool: noop\n  pack: artalized/demo\n  nodes: {}\n"
        )
        assert self._import()(path) == "artalized/demo"

    def test_returns_none_when_field_absent(self, tmp_path):
        path = tmp_path / "p.yaml"
        path.write_text("pipeline:\n  id: p\n  ai_tool: noop\n  nodes: {}\n")
        assert self._import()(path) is None

    def test_returns_none_when_file_missing(self, tmp_path):
        assert self._import()(tmp_path / "absent.yaml") is None

    def test_returns_none_when_yaml_malformed(self, tmp_path):
        path = tmp_path / "p.yaml"
        path.write_text("pipeline:\n  id: [unterminated\n")
        assert self._import()(path) is None

    def test_returns_none_when_pipeline_section_missing(self, tmp_path):
        path = tmp_path / "p.yaml"
        path.write_text("not_a_pipeline: true\n")
        assert self._import()(path) is None

    def test_returns_none_when_value_not_string(self, tmp_path):
        path = tmp_path / "p.yaml"
        path.write_text("pipeline:\n  id: p\n  ai_tool: noop\n  pack: 123\n  nodes: {}\n")
        assert self._import()(path) is None

    def test_returns_none_when_value_empty_string(self, tmp_path):
        path = tmp_path / "p.yaml"
        path.write_text("pipeline:\n  id: p\n  ai_tool: noop\n  pack: ''\n  nodes: {}\n")
        assert self._import()(path) is None


def _write_pipeline_yaml_with_pack(path, pack: str | None = None) -> None:
    body = "pipeline:\n  id: p\n  ai_tool: noop\n  nodes:\n    s:\n      type: script\n      script: x.sh\n"
    if pack is not None:
        body += f"  pack: {pack}\n"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(body)


async def test_list_pipelines_includes_pack_when_annotated(api, registry, tmp_path):
    workspace = tmp_path / "ws"
    config_rel = "pipeline.yaml"
    _write_pipeline_yaml_with_pack(workspace / config_rel, pack="artalized/demo")
    registry.register(str(workspace), config_rel)

    async with await _connect(api) as ws:
        resp = await _send_recv(ws, {"type": "list_pipelines"})

    assert resp["type"] == "pipelines_list"
    assert len(resp["pipelines"]) == 1
    assert resp["pipelines"][0]["pack"] == "artalized/demo"


async def test_list_pipelines_pack_null_when_absent(api, registry, tmp_path):
    workspace = tmp_path / "ws"
    config_rel = "pipeline.yaml"
    _write_pipeline_yaml_with_pack(workspace / config_rel)
    registry.register(str(workspace), config_rel)

    async with await _connect(api) as ws:
        resp = await _send_recv(ws, {"type": "list_pipelines"})

    assert resp["type"] == "pipelines_list"
    assert resp["pipelines"][0]["pack"] is None


async def test_list_pipelines_pack_null_when_yaml_missing(api, registry, tmp_path):
    registry.register(str(tmp_path / "ws"), "missing.yaml")

    async with await _connect(api) as ws:
        resp = await _send_recv(ws, {"type": "list_pipelines"})

    assert resp["pipelines"][0]["pack"] is None


async def test_list_pipelines_pack_per_pipeline(api, registry, tmp_path):
    ws_dir = tmp_path / "ws"
    _write_pipeline_yaml_with_pack(ws_dir / "demo.yaml", pack="artalized/demo")
    _write_pipeline_yaml_with_pack(ws_dir / "user.yaml")
    registry.register(str(ws_dir), "demo.yaml")
    registry.register(str(ws_dir), "user.yaml")

    async with await _connect(api) as ws:
        resp = await _send_recv(ws, {"type": "list_pipelines"})

    by_name = {p["name"]: p["pack"] for p in resp["pipelines"]}
    assert by_name == {"demo": "artalized/demo", "user": None}


async def test_trigger_pipeline(api, registry, tmp_path):
    (tmp_path / "pipeline.yaml").write_text("pipeline:\n  id: p\n  nodes: {}\n")
    record = registry.register(str(tmp_path), "pipeline.yaml")
    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "trigger_pipeline",
                "pipeline_id": record.id,
            },
        )

    assert resp["type"] == "pipeline_triggered"
    assert resp["pipeline_id"] == record.id


async def test_trigger_unknown_pipeline(api):
    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "trigger_pipeline",
                "pipeline_id": "nonexistent",
            },
        )

    assert resp["type"] == "error"


# REQ-PIPELINE-016 AC-003: trigger_pipeline does not gate invocation on the flag.
async def test_trigger_pipeline_with_user_invocable_false(api, registry, tmp_path):
    workspace = tmp_path / "ws"
    config_rel = "hidden.yaml"
    _write_minimal_pipeline_yaml(workspace / config_rel, user_invocable=False)
    record = registry.register(str(workspace), config_rel)

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "trigger_pipeline",
                "pipeline_id": record.id,
            },
        )

    assert resp["type"] == "pipeline_triggered"
    assert resp["pipeline_id"] == record.id


# REQ-SERVER-016 AC-001 / AC-007: trigger_pipeline materialises a runs row.
async def test_trigger_pipeline_creates_running_runs_row(api, registry, tmp_path):
    workspace = tmp_path / "ws"
    config_rel = "test.yaml"
    _write_minimal_pipeline_yaml(workspace / config_rel)
    record = registry.register(str(workspace), config_rel)
    _record_runner_calls(api)  # stub runner so test doesn't dispatch real execution

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "trigger_pipeline",
                "pipeline_id": record.id,
            },
        )

    assert resp["type"] == "pipeline_triggered"
    assert "run_id" in resp
    run = api._run_monitor.get_run_raw(resp["run_id"])
    assert run is not None
    assert run["pipeline_id"] == record.id
    assert run["status"] == "running"
    assert run["trigger_source"] == "api"
    assert run["run_number"] == 1
    assert run["start_timestamp"] is not None
    assert run["end_timestamp"] is None


# REQ-UI-064 AC-004: the triggering binding_profile is persisted on the run
# row and forwarded to the runner, and an invalid profile is rejected BEFORE
# any run row is created (bounded repair of the pre-existing ordering bug
# where an invalid profile still left an orphaned `running` row behind).


def _record_runner_calls_with_binding_profile(
    api: WebSocketAPI,
) -> list[tuple[str, str | None]]:
    """Like `_record_runner_calls`, but also captures the `binding_profile`
    kwarg the API forwarded to `Runner.run`."""
    triggered: list[tuple[str, str | None]] = []

    async def _record(
        pid: str,
        run_id: str | None = None,
        binding_profile: str | None = None,
    ) -> None:
        triggered.append((pid, binding_profile))

    api._runner.run = _record  # type: ignore[method-assign]
    return triggered


async def test_trigger_pipeline_persists_binding_profile(api, registry, tmp_path):
    workspace = tmp_path / "ws"
    config_rel = "test.yaml"
    _write_minimal_pipeline_yaml(workspace / config_rel)
    record = registry.register(str(workspace), config_rel)
    triggered = _record_runner_calls_with_binding_profile(api)

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "trigger_pipeline",
                "pipeline_id": record.id,
                "binding_profile": "mock",
            },
        )

    assert resp["type"] == "pipeline_triggered"
    run = api._run_monitor.get_run_raw(resp["run_id"])
    assert run["binding_profile"] == "mock"
    assert triggered == [(record.id, "mock")]


async def test_trigger_pipeline_without_a_profile_stores_the_resolved_one(api, registry, tmp_path):
    """REQ-BUG-030 AC-003: a launch without the option stores `default` for a pipeline that
    declares nothing, and hands that resolved profile to the runner and to runs.get."""
    workspace = tmp_path / "ws"
    config_rel = "test.yaml"
    _write_minimal_pipeline_yaml(workspace / config_rel)
    record = registry.register(str(workspace), config_rel)
    triggered = _record_runner_calls_with_binding_profile(api)

    async with await _connect(api) as ws:
        resp = await _send_recv(ws, {"type": "trigger_pipeline", "pipeline_id": record.id})

    run = api._run_monitor.get_run_raw(resp["run_id"])
    assert run["binding_profile"] == "default"
    assert triggered == [(record.id, "default")]


async def test_trigger_pipeline_without_a_profile_stores_the_declared_one(api, registry, tmp_path):
    """REQ-BUG-030 AC-003: the declared profile of the top-level pipeline is the fallback."""
    workspace = tmp_path / "ws"
    config_rel = "test.yaml"
    _write_minimal_pipeline_yaml(workspace / config_rel)
    declared = (
        (workspace / config_rel)
        .read_text()
        .replace("pipeline:\n", "pipeline:\n  binding_profile: mock\n", 1)
    )
    (workspace / config_rel).write_text(declared)
    record = registry.register(str(workspace), config_rel)
    _record_runner_calls_with_binding_profile(api)

    async with await _connect(api) as ws:
        resp = await _send_recv(ws, {"type": "trigger_pipeline", "pipeline_id": record.id})

    assert api._run_monitor.get_run_raw(resp["run_id"])["binding_profile"] == "mock"


def _write_contract_pipeline(workspace: Path, *, mapped_to: str) -> str:
    """Write a one-agent pipeline whose `default` binding maps its contract to *mapped_to*."""
    config_rel = "test.yaml"
    (workspace).mkdir(parents=True, exist_ok=True)
    (workspace / config_rel).write_text(
        "pipeline:\n  id: mocky\n  nodes:\n    brain:\n      type: agent\n      contract: analyse\n"
    )
    bindings = workspace / ".artalized" / "bindings"
    bindings.mkdir(parents=True, exist_ok=True)
    (bindings / "mocky.default.binding.yaml").write_text(
        "binding:\n  pipeline: mocky\n  profile: default\n  ai_tool: claude\n"
        f"  resolve:\n    analyse: {mapped_to}\n"
    )
    return config_rel


async def test_trigger_without_a_profile_on_mock_contracts_returns_a_notice(
    api, registry, tmp_path
):
    """REQ-BUG-030 AC-004 (D-7): the reply names the resolved profile and `--binding-profile`."""
    workspace = tmp_path / "ws"
    config_rel = _write_contract_pipeline(workspace, mapped_to="mock:analyse")
    record = registry.register(str(workspace), config_rel)
    _record_runner_calls_with_binding_profile(api)

    async with await _connect(api) as ws:
        resp = await _send_recv(ws, {"type": "trigger_pipeline", "pipeline_id": record.id})

    assert resp["type"] == "pipeline_triggered"
    assert "'default'" in resp["notice"]
    assert "mock" in resp["notice"]
    assert "--binding-profile" in resp["notice"]


async def test_trigger_with_an_explicit_profile_carries_no_notice(api, registry, tmp_path):
    workspace = tmp_path / "ws"
    config_rel = _write_contract_pipeline(workspace, mapped_to="mock:analyse")
    record = registry.register(str(workspace), config_rel)
    _record_runner_calls_with_binding_profile(api)

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {"type": "trigger_pipeline", "pipeline_id": record.id, "binding_profile": "default"},
        )

    assert resp["type"] == "pipeline_triggered"
    assert "notice" not in resp


async def test_trigger_without_a_profile_on_real_workflows_carries_no_notice(
    api, registry, tmp_path
):
    workspace = tmp_path / "ws"
    config_rel = _write_contract_pipeline(workspace, mapped_to="example-pack:analyse")
    record = registry.register(str(workspace), config_rel)
    _record_runner_calls_with_binding_profile(api)

    async with await _connect(api) as ws:
        resp = await _send_recv(ws, {"type": "trigger_pipeline", "pipeline_id": record.id})

    assert resp["type"] == "pipeline_triggered"
    assert "notice" not in resp


async def test_trigger_pipeline_invalid_binding_profile_creates_no_run(
    api, registry, project_registry, tmp_path
):
    """REQ-UI-064: `binding_profile` is parsed/validated BEFORE run
    activation, so a rejected trigger leaves no orphaned `running` row --
    unlike the pre-fix ordering, where activation happened first."""
    workspace = tmp_path / "ws"
    config_rel = "test.yaml"
    _write_minimal_pipeline_yaml(workspace / config_rel)
    record = registry.register(str(workspace), config_rel)
    project = project_registry.register(name="demo", workspace_path=str(workspace))
    _record_runner_calls_with_binding_profile(api)

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "trigger_pipeline",
                "pipeline_id": record.id,
                "binding_profile": "   ",
            },
        )

    assert resp["type"] == "error"
    assert "binding_profile" in resp["message"]
    runs, _ = api._run_monitor.list_runs(record.id, project_id=project.id)
    assert runs == []


# REQ-CLI-028 AC-002: a trigger may carry a run-level retry limit and a
# run-level compute timeout. Both are persisted on the run row and forwarded to
# the runner; a trigger without them records NULL and forwards nothing extra.


def _record_runner_kwargs(api: WebSocketAPI) -> list[dict]:
    """Replace `api._runner.run` with a recorder of every keyword it receives."""
    calls: list[dict] = []

    async def _record(pipeline_id: str, **kwargs) -> None:
        calls.append({"pipeline_id": pipeline_id, **kwargs})

    api._runner.run = _record  # type: ignore[method-assign]
    return calls


async def test_trigger_pipeline_persists_and_forwards_run_level_retry_and_timeout(
    api, registry, tmp_path
):
    workspace = tmp_path / "ws"
    _write_minimal_pipeline_yaml(workspace / "test.yaml")
    record = registry.register(str(workspace), "test.yaml")
    calls = _record_runner_kwargs(api)

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "trigger_pipeline",
                "pipeline_id": record.id,
                "max_retries": 0,
                "timeout_seconds": 5400,
            },
        )

    assert resp["type"] == "pipeline_triggered"
    run = api._run_monitor.get_run_raw(resp["run_id"])
    assert run["max_retries"] == 0
    assert run["timeout_seconds"] == 5400
    assert calls[0]["max_retries"] == 0
    assert calls[0]["timeout_seconds"] == 5400


async def test_trigger_pipeline_without_run_level_controls_records_null(api, registry, tmp_path):
    workspace = tmp_path / "ws"
    _write_minimal_pipeline_yaml(workspace / "test.yaml")
    record = registry.register(str(workspace), "test.yaml")
    calls = _record_runner_kwargs(api)

    async with await _connect(api) as ws:
        resp = await _send_recv(ws, {"type": "trigger_pipeline", "pipeline_id": record.id})

    run = api._run_monitor.get_run_raw(resp["run_id"])
    assert run["max_retries"] is None
    assert run["timeout_seconds"] is None
    assert "max_retries" not in calls[0]
    assert "timeout_seconds" not in calls[0]


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("max_retries", -1),
        ("max_retries", "2"),
        ("max_retries", True),
        ("max_retries", 1.5),
        ("timeout_seconds", 0),
        ("timeout_seconds", -30),
        ("timeout_seconds", "60"),
        ("timeout_seconds", True),
        ("timeout_seconds", 2.5),
    ],
)
async def test_trigger_pipeline_invalid_run_level_control_creates_no_run(
    api, registry, project_registry, tmp_path, field, value
):
    workspace = tmp_path / "ws"
    _write_minimal_pipeline_yaml(workspace / "test.yaml")
    record = registry.register(str(workspace), "test.yaml")
    project = project_registry.register(name="demo", workspace_path=str(workspace))
    _record_runner_kwargs(api)

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws, {"type": "trigger_pipeline", "pipeline_id": record.id, field: value}
        )

    assert resp["type"] == "error"
    assert field in resp["message"]
    runs, _ = api._run_monitor.list_runs(record.id, project_id=project.id)
    assert runs == []


# REQ-PIPELINE-126 AC-003: a trigger may mark the run non-interactive; the flag is
# persisted on the run row, which the engine reads when the run starts, and an
# unflagged trigger is interactive exactly as before.


async def test_trigger_pipeline_persists_the_non_interactive_flag(api, registry, tmp_path):
    workspace = tmp_path / "ws"
    _write_minimal_pipeline_yaml(workspace / "test.yaml")
    record = registry.register(str(workspace), "test.yaml")
    _record_runner_kwargs(api)

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {"type": "trigger_pipeline", "pipeline_id": record.id, "non_interactive": True},
        )

    assert resp["type"] == "pipeline_triggered"
    assert api._run_monitor.get_run_raw(resp["run_id"])["non_interactive"] == 1


async def test_trigger_pipeline_without_the_flag_is_interactive(api, registry, tmp_path):
    workspace = tmp_path / "ws"
    _write_minimal_pipeline_yaml(workspace / "test.yaml")
    record = registry.register(str(workspace), "test.yaml")
    _record_runner_kwargs(api)

    async with await _connect(api) as ws:
        resp = await _send_recv(ws, {"type": "trigger_pipeline", "pipeline_id": record.id})

    assert api._run_monitor.get_run_raw(resp["run_id"])["non_interactive"] == 0


@pytest.mark.parametrize("value", ["true", 1, None])
async def test_trigger_pipeline_refuses_a_non_boolean_non_interactive_flag(
    api, registry, project_registry, tmp_path, value
):
    workspace = tmp_path / "ws"
    _write_minimal_pipeline_yaml(workspace / "test.yaml")
    record = registry.register(str(workspace), "test.yaml")
    project = project_registry.register(name="demo", workspace_path=str(workspace))
    _record_runner_kwargs(api)

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {"type": "trigger_pipeline", "pipeline_id": record.id, "non_interactive": value},
        )

    assert resp["type"] == "error"
    assert resp["code"] == "invalid_input"
    assert resp["field"] == "non_interactive"
    runs, _ = api._run_monitor.list_runs(record.id, project_id=project.id)
    assert runs == []


# REQ-PIPELINE-152 AC-005: the per-run audit option is removed; a trigger that still carries an
# `audit` key is refused before a run row exists, naming the deep audit.


async def test_trigger_pipeline_without_audit_stores_null(api, registry, tmp_path):
    workspace = tmp_path / "ws"
    _write_minimal_pipeline_yaml(workspace / "test.yaml")
    record = registry.register(str(workspace), "test.yaml")
    _record_runner_kwargs(api)

    async with await _connect(api) as ws:
        resp = await _send_recv(ws, {"type": "trigger_pipeline", "pipeline_id": record.id})

    run = api._run_monitor.get_run_raw(resp["run_id"])
    assert run["audit_option"] is None


@pytest.mark.parametrize(
    "audit",
    [
        {"scopes": ["intent"]},
        {"scopes": ["fit", "intent"], "agent_sample": 2},
        {"scopes": []},
        None,
        ["intent"],
        "intent",
    ],
)
async def test_trigger_pipeline_carrying_an_audit_key_is_refused_and_creates_no_run(
    api, registry, project_registry, tmp_path, audit
):
    workspace = tmp_path / "ws"
    _write_minimal_pipeline_yaml(workspace / "test.yaml")
    record = registry.register(str(workspace), "test.yaml")
    project = project_registry.register(name="demo", workspace_path=str(workspace))
    calls = _record_runner_kwargs(api)

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws, {"type": "trigger_pipeline", "pipeline_id": record.id, "audit": audit}
        )

    assert resp["type"] == "error"
    assert resp["code"] == "invalid_input"
    assert resp["field"] == "audit"
    assert "artalized deep-audit" in resp["message"]
    runs, _ = api._run_monitor.list_runs(record.id, project_id=project.id)
    assert runs == []
    assert calls == []


# REQ-CLI-018 AC-002/AC-003/AC-004: a terminal caller's invocation facts are
# resolved server-side and persisted as the invocation-context contract.
async def test_trigger_pipeline_persists_invocation_context(
    api, registry, project_registry, tmp_path
):
    from artalized_server.invocation_context import InvocationContext

    workspace = tmp_path / "ws"
    config_rel = "test.yaml"
    _write_minimal_pipeline_yaml(workspace / config_rel)
    registry.register(str(workspace), config_rel)
    project_registry.register(name="demo", workspace_path=str(workspace))
    record = registry.list()[0]
    _record_runner_calls(api)

    worktree = workspace / ".worktrees" / "feat"
    worktree.mkdir(parents=True)
    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "trigger_pipeline",
                "pipeline_id": record.id,
                "invocation_context": {
                    "cwd": str(worktree),
                    "branch": "feat",
                    "worktree": str(worktree),
                    "repo_root": str(workspace),
                },
            },
        )

    assert resp["type"] == "pipeline_triggered"
    run = api._run_monitor.get_run_raw(resp["run_id"])
    context = InvocationContext.from_json(run["invocation_context"])
    assert context is not None
    assert context.exec_cwd == str(worktree.resolve())
    assert context.branch == "feat"


async def test_trigger_pipeline_rejects_cwd_outside_registered_workspace(
    api, registry, project_registry, tmp_path
):
    workspace = tmp_path / "ws"
    config_rel = "test.yaml"
    _write_minimal_pipeline_yaml(workspace / config_rel)
    record = registry.register(str(workspace), config_rel)
    project_registry.register(name="demo", workspace_path=str(workspace))
    _record_runner_calls(api)

    outside = tmp_path / "somewhere-else"
    outside.mkdir()
    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "trigger_pipeline",
                "pipeline_id": record.id,
                "invocation_context": {"cwd": str(outside)},
            },
        )

    assert resp["type"] == "error"
    assert resp["code"] == "invocation_context_unresolved"


async def test_trigger_pipeline_assigns_consecutive_run_numbers(api, registry, tmp_path):
    """REQ-SERVER-016 AC-007: per-pipeline monotonic run_number across triggers."""
    workspace = tmp_path / "ws"
    config_rel = "test.yaml"
    _write_minimal_pipeline_yaml(workspace / config_rel)
    record = registry.register(str(workspace), config_rel)
    _record_runner_calls(api)

    run_ids = []
    async with await _connect(api) as ws:
        for _ in range(3):
            resp = await _send_recv(
                ws,
                {
                    "type": "trigger_pipeline",
                    "pipeline_id": record.id,
                },
            )
            run_ids.append(resp["run_id"])

    numbers = [api._run_monitor.get_run_raw(rid)["run_number"] for rid in run_ids]
    assert numbers == [1, 2, 3]


# ---------------------------------------------------------------------------
# REQ-PIPELINE-018: pipeline.scan_hitl (real scan)
# ---------------------------------------------------------------------------


async def test_pipeline_scan_hitl_returns_empty_scan_when_yaml_missing(api, registry):
    # Pipeline registered without a real YAML file: the scan returns an empty
    # descriptor list rather than failing, so the launcher can still render
    # its empty state (REQ-UI-015 Q-001).
    record = registry.register("/ws", "pipeline.yaml")
    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "pipeline.scan_hitl",
                "pipeline_id": record.id,
            },
        )

    assert resp["type"] == "pipeline.scan_hitl"
    assert resp["pipeline_id"] == record.id
    assert resp["descriptors"] == []


async def test_pipeline_scan_hitl_unknown_pipeline_returns_error(api):
    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "pipeline.scan_hitl",
                "pipeline_id": "nonexistent",
            },
        )

    assert resp["type"] == "error"


async def test_pipeline_scan_hitl_missing_pipeline_id_returns_error(api):
    async with await _connect(api) as ws:
        resp = await _send_recv(ws, {"type": "pipeline.scan_hitl"})

    assert resp["type"] == "error"
    assert "pipeline_id" in resp["message"]


def _write_hitl_pipeline_yaml(workspace: Path, pipeline_config: str, body: dict) -> Path:
    """Write a pipeline YAML file at workspace/pipeline_config. Returns the path."""
    import yaml as _yaml  # pyyaml; import locally to avoid module-level side effects

    yaml_path = workspace / pipeline_config
    yaml_path.parent.mkdir(parents=True, exist_ok=True)
    yaml_path.write_text(_yaml.dump(body))
    return yaml_path


def _pipeline_with_hitl(nodes: dict) -> dict:
    return {"pipeline": {"id": "test", "ai_tool": "noop", "nodes": nodes}}


async def test_pipeline_scan_hitl_returns_descriptors(api, registry, tmp_path):
    # AC-001 + AC-002: pipeline with two annotated HITL nodes; scan returns
    # one descriptor per node with node_id, input_id, label, type, dynamic.
    _write_hitl_pipeline_yaml(
        tmp_path,
        "pipeline.yaml",
        _pipeline_with_hitl(
            {
                "start": {"type": "start", "run_lane": "main"},
                "describe": {
                    "type": "hitl",
                    "label": "Describe",
                    "script": "scripts/ask.py",
                    "input": {"upstream_output": "${nodes.start.output}"},
                    "hitl": {
                        "input_id": "desc",
                        "label": "Describe the change",
                        "type": "text",
                    },
                },
                "approve": {
                    "type": "hitl",
                    "label": "Approve",
                    "script": "scripts/ask.py",
                    "input": {"upstream_output": "${nodes.describe.output}"},
                    "hitl": {
                        "input_id": "approval",
                        "label": "Approve?",
                        "type": "choice",
                    },
                },
            }
        ),
    )
    record = registry.register(str(tmp_path), "pipeline.yaml")
    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "pipeline.scan_hitl",
                "pipeline_id": record.id,
            },
        )

    assert resp["type"] == "pipeline.scan_hitl"
    assert resp["pipeline_id"] == record.id
    by_id = {d["input_id"]: d for d in resp["descriptors"]}
    assert set(by_id) == {"desc", "approval"}
    assert by_id["desc"]["type"] == "text"
    assert by_id["desc"]["dynamic"] is False
    assert by_id["desc"]["hitl_node"] == "describe"
    assert by_id["approval"]["type"] == "choice"
    assert by_id["approval"]["dynamic"] is False


async def test_pipeline_scan_hitl_marks_descendants_of_fan_out_dynamic(api, registry, tmp_path):
    # AC-003: HITL nodes transitively downstream of a fan-out are returned
    # with dynamic=true and no per-instance enumeration.
    _write_hitl_pipeline_yaml(
        tmp_path,
        "pipeline.yaml",
        _pipeline_with_hitl(
            {
                "start": {"type": "start", "run_lane": "main"},
                "regions": {
                    "type": "fan-out",
                    "items": ["us", "eu"],
                    "input": {"upstream_output": "${nodes.start.output}"},
                },
                "review": {
                    "type": "hitl",
                    "label": "Per-region review",
                    "script": "scripts/ask.py",
                    "input": {"upstream_output": "${nodes.regions.output}"},
                    "hitl": {
                        "input_id": "region_review",
                        "label": "Review region output",
                        "type": "text",
                    },
                },
            }
        ),
    )
    record = registry.register(str(tmp_path), "pipeline.yaml")
    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "pipeline.scan_hitl",
                "pipeline_id": record.id,
            },
        )

    assert len(resp["descriptors"]) == 1
    assert resp["descriptors"][0]["dynamic"] is True


async def test_pipeline_scan_hitl_is_idempotent(api, registry, tmp_path):
    # AC-004: repeated calls return identical results when the YAML is
    # unchanged. Asserts byte-for-byte equality of the descriptor list.
    _write_hitl_pipeline_yaml(
        tmp_path,
        "pipeline.yaml",
        _pipeline_with_hitl(
            {
                "start": {"type": "start", "run_lane": "main"},
                "approve": {
                    "type": "hitl",
                    "label": "Approve",
                    "script": "scripts/ask.py",
                    "input": {"upstream_output": "${nodes.start.output}"},
                    "hitl": {"input_id": "approval", "label": "Approve?", "type": "choice"},
                },
            }
        ),
    )
    record = registry.register(str(tmp_path), "pipeline.yaml")
    async with await _connect(api) as ws:
        first = await _send_recv(
            ws,
            {
                "type": "pipeline.scan_hitl",
                "pipeline_id": record.id,
            },
        )
        second = await _send_recv(
            ws,
            {
                "type": "pipeline.scan_hitl",
                "pipeline_id": record.id,
            },
        )
    assert first == second


async def test_pipeline_scan_hitl_does_not_change_pipeline_status(api, registry, tmp_path):
    # AC-004: scan is read-only — it does not create runs, change the
    # pipeline's persisted status, or invoke node scripts.
    _write_hitl_pipeline_yaml(
        tmp_path,
        "pipeline.yaml",
        _pipeline_with_hitl(
            {
                "start": {"type": "start", "run_lane": "main"},
                "approve": {
                    "type": "hitl",
                    "label": "Approve",
                    "script": "scripts/ask.py",
                    "input": {"upstream_output": "${nodes.start.output}"},
                    "hitl": {"input_id": "approval", "label": "Approve?", "type": "choice"},
                },
            }
        ),
    )
    record = registry.register(str(tmp_path), "pipeline.yaml")
    status_before = registry.get(record.id).status
    async with await _connect(api) as ws:
        await _send_recv(
            ws,
            {
                "type": "pipeline.scan_hitl",
                "pipeline_id": record.id,
            },
        )
    status_after = registry.get(record.id).status
    assert status_before == status_after


# ---------------------------------------------------------------------------
# REQ-SERVER-019: pipeline.scan_inputs and trigger_pipeline.inputs
# ---------------------------------------------------------------------------


def _write_inputs_pipeline_yaml(path: Path, inputs: dict, nodes: dict | None = None) -> None:
    effective_nodes = nodes or {"s": {"type": "script", "script": "x.sh"}}
    body = {
        "pipeline": {
            "id": "p",
            "nodes": effective_nodes,
            "inputs": inputs,
        }
    }
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(yaml.dump(body))


def _write_context_pipeline_yaml(path: Path, context: dict, nodes: dict | None = None) -> None:
    effective_nodes = nodes or {"s": {"type": "script", "script": "x.sh"}}
    body = {
        "pipeline": {
            "id": "p",
            "nodes": effective_nodes,
            "context": context,
        }
    }
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(yaml.dump(body))


# ---------------------------------------------------------------------------
# REQ-UI-063: declared context: fields surfaced through pipeline.scan_inputs
# and routed through the trigger's invocation-context resolution
# ---------------------------------------------------------------------------


async def test_scan_inputs_includes_declared_context_descriptor(api, tmp_path):
    # AC-001/AC-003: a declared context: field is surfaced through the SAME
    # pipeline.scan_inputs response as inputs:-declared descriptors, with
    # source: "context" so the launcher renders it identically to any other
    # descriptor (the Dart InputDescriptor model does not branch on source).
    async with await _connect(api) as ws:
        reg = await _send_recv(
            ws,
            {
                "type": "register_pipeline",
                "workspace": str(tmp_path / "ws"),
                "pipeline_config": "pipeline.yaml",
            },
        )
        _write_context_pipeline_yaml(tmp_path / "ws" / "pipeline.yaml", {"branch": "relevant"})
        # Re-register so the cache is populated from the YAML that now exists.
        reg = await _send_recv(
            ws,
            {
                "type": "register_pipeline",
                "workspace": str(tmp_path / "ws"),
                "pipeline_config": "pipeline.yaml",
            },
        )
        resp = await _send_recv(
            ws,
            {
                "type": "pipeline.scan_inputs",
                "pipeline_id": reg["pipeline_id"],
            },
        )

    assert resp["type"] == "pipeline.scan_inputs"
    [descriptor] = resp["descriptors"]
    assert descriptor["input_id"] == "branch"
    assert descriptor["type"] == "branch"
    assert descriptor["source"] == "context"
    # Never required: a context field always falls back to the run's
    # ambient/absent invocation context rather than blocking the trigger.
    assert descriptor["required"] is False


async def test_trigger_pipeline_with_launcher_supplied_context_value_persists_it(
    api, tmp_path, project_registry
):
    # AC-004: a launcher-supplied value for a declared context: field arrives
    # through the same unified `inputs` map as any other descriptor, and is
    # routed into the run's persisted invocation_context column via the SAME
    # resolve_invocation_context call a terminal caller's ambient facts use —
    # so the two triggering paths are byte-identical at the column level.
    from artalized_server.invocation_context import InvocationContext

    workspace = tmp_path / "ws"
    project_registry.register(name="demo", workspace_path=str(workspace))
    _record_runner_calls(api)

    async with await _connect(api) as ws:
        reg = await _send_recv(
            ws,
            {
                "type": "register_pipeline",
                "workspace": str(workspace),
                "pipeline_config": "pipeline.yaml",
            },
        )
        _write_context_pipeline_yaml(workspace / "pipeline.yaml", {"branch": "relevant"})
        reg = await _send_recv(
            ws,
            {
                "type": "register_pipeline",
                "workspace": str(workspace),
                "pipeline_config": "pipeline.yaml",
            },
        )
        resp = await _send_recv(
            ws,
            {
                "type": "trigger_pipeline",
                "pipeline_id": reg["pipeline_id"],
                "inputs": {"branch": "release/1.4"},
            },
        )

    assert resp["type"] == "pipeline_triggered"
    run = api._run_monitor.get_run_raw(resp["run_id"])
    context = InvocationContext.from_json(run["invocation_context"])
    assert context is not None
    assert context.branch == "release/1.4"
    # No `invocation_context` ambient-facts payload was sent at all (the UI
    # has no ambient facts of its own) — cwd falls back to the registered
    # workspace path, proving the launcher value alone is sufficient to
    # resolve and persist the contract.
    assert context.cwd == str(workspace.resolve())


async def test_trigger_pipeline_context_value_survives_a_server_restart(
    registry,
    store,
    runner,
    project_registry,
    run_monitor,
    deployer,
    verifier,
    session_store,
    tmp_path,
):
    # bug-001: `_inputs_schema_cache` is populated ONLY by `register_pipeline`'s
    # handler. A pipeline's registration is persisted in the registry (this
    # test's `registry`/`store`/`run_monitor` fixtures, shared across BOTH
    # `WebSocketAPI` instances below), so a pipeline registered by an EARLIER
    # server process is still present after a restart — but a restarted
    # process's in-memory cache starts empty, and nothing re-registers an
    # already-registered pipeline (an idempotent registration client, like
    # `demo/register.sh`, skips the RPC entirely once a matching registration
    # exists). Without priming that cache at startup, a launcher-supplied
    # declared `context:` field value is silently dropped on every trigger for
    # the remainder of that process's lifetime, and `runs.invocation_context`
    # persists empty.
    from artalized_server.invocation_context import InvocationContext

    workspace = tmp_path / "ws"
    project_registry.register(name="demo", workspace_path=str(workspace))
    _write_context_pipeline_yaml(workspace / "pipeline.yaml", {"branch": "relevant"})

    first_server = WebSocketAPI(
        registry,
        store,
        runner,
        project_registry,
        deployer,
        run_monitor,
        artalized_root=tmp_path,
        verifier=verifier,
        session_store=session_store,
    )
    await first_server.start(host="127.0.0.1", port=0)
    async with await _connect(first_server) as ws:
        reg = await _send_recv(
            ws,
            {
                "type": "register_pipeline",
                "workspace": str(workspace),
                "pipeline_config": "pipeline.yaml",
            },
        )
    await first_server.stop()

    # A fresh `WebSocketAPI` against the SAME persisted registry/store,
    # simulating a server restart. It never receives a `register_pipeline`
    # call for this pipeline — exactly the idempotent-registration-client
    # scenario the bug depends on.
    second_server = WebSocketAPI(
        registry,
        store,
        runner,
        project_registry,
        deployer,
        run_monitor,
        artalized_root=tmp_path,
        verifier=verifier,
        session_store=session_store,
    )
    await second_server.start(host="127.0.0.1", port=0)
    _record_runner_calls(second_server)  # stub runner so test doesn't dispatch real execution
    try:
        async with await _connect(second_server) as ws:
            resp = await _send_recv(
                ws,
                {
                    "type": "trigger_pipeline",
                    "pipeline_id": reg["pipeline_id"],
                    "inputs": {"branch": "release/1.4"},
                },
            )
        assert resp["type"] == "pipeline_triggered"
        run = second_server._run_monitor.get_run_raw(resp["run_id"])
        context = InvocationContext.from_json(run["invocation_context"])
        assert context is not None
        assert context.branch == "release/1.4"
    finally:
        await second_server.stop()


_PACK_ADDRESS_INPUTS_PIPELINE = (
    "pipeline:\n"
    "  id: with-inputs\n"
    "  inputs:\n"
    "    tag:\n"
    "      type: text\n"
    "      label: Requirement tag\n"
    "      source: external\n"
    "  nodes:\n"
    "    s:\n"
    "      type: script\n"
    "      script: x.sh\n"
)


def _server_over(shared: tuple, tmp_path: Path) -> WebSocketAPI:
    """Build a `WebSocketAPI` over already-persisted state, as a restarted process would."""
    registry, store, runner, project_registry, run_monitor, deployer, verifier, session_store = (
        shared
    )
    return WebSocketAPI(
        registry,
        store,
        runner,
        project_registry,
        deployer,
        run_monitor,
        artalized_root=tmp_path,
        verifier=verifier,
        session_store=session_store,
    )


async def test_restart_primes_the_inputs_schema_of_a_pack_address_registration(
    registry,
    store,
    runner,
    project_registry,
    run_monitor,
    deployer,
    verifier,
    session_store,
    tmp_path,
    monkeypatch,
):
    """REQ-PIPELINE-121 AC-001: a pack-address registration declares its inputs after a restart."""
    workspace = tmp_path / "ws"
    workspace.mkdir()
    project_registry.register(name="demo", workspace_path=str(workspace))
    _ship_platform_pack(
        tmp_path,
        monkeypatch,
        "reference",
        {"pipelines/with-inputs.yaml": _PACK_ADDRESS_INPUTS_PIPELINE},
    )
    shared = (
        registry,
        store,
        runner,
        project_registry,
        run_monitor,
        deployer,
        verifier,
        session_store,
    )

    first_server = _server_over(shared, tmp_path)
    await first_server.start(host="127.0.0.1", port=0)
    async with await _connect(first_server) as ws:
        reg = await _send_recv(
            ws,
            {
                "type": "register_pipeline",
                "workspace": str(workspace),
                "pipeline_config": "reference:pipelines/with-inputs.yaml",
            },
        )
        scanned_before = await _send_recv(
            ws, {"type": "pipeline.scan_inputs", "pipeline_id": reg["pipeline_id"]}
        )
    await first_server.stop()

    second_server = _server_over(shared, tmp_path)
    await second_server.start(host="127.0.0.1", port=0)
    _record_runner_calls(second_server)
    try:
        async with await _connect(second_server) as ws:
            scanned_after = await _send_recv(
                ws, {"type": "pipeline.scan_inputs", "pipeline_id": reg["pipeline_id"]}
            )
            resp = await _send_recv(
                ws,
                {
                    "type": "trigger_pipeline",
                    "pipeline_id": reg["pipeline_id"],
                    "inputs": {"tag": "REQ-X-001"},
                },
            )
    finally:
        await second_server.stop()

    assert [d["input_id"] for d in scanned_before["descriptors"]] == ["tag"]
    assert scanned_after["descriptors"] == scanned_before["descriptors"]
    assert resp["type"] == "pipeline_triggered", resp


async def test_restart_refuses_a_run_of_an_unresolvable_pack_address_registration(
    registry,
    store,
    runner,
    project_registry,
    run_monitor,
    deployer,
    verifier,
    session_store,
    tmp_path,
    monkeypatch,
    caplog,
):
    """REQ-PIPELINE-121 AC-002: an unresolvable restored registration is warned about and refused."""
    workspace = tmp_path / "ws"
    workspace.mkdir()
    project_registry.register(name="demo", workspace_path=str(workspace))
    pack_source = _ship_platform_pack(
        tmp_path,
        monkeypatch,
        "reference",
        {"pipelines/with-inputs.yaml": _PACK_ADDRESS_INPUTS_PIPELINE},
    )
    shared = (
        registry,
        store,
        runner,
        project_registry,
        run_monitor,
        deployer,
        verifier,
        session_store,
    )

    first_server = _server_over(shared, tmp_path)
    await first_server.start(host="127.0.0.1", port=0)
    async with await _connect(first_server) as ws:
        reg = await _send_recv(
            ws,
            {
                "type": "register_pipeline",
                "workspace": str(workspace),
                "pipeline_config": "reference:pipelines/with-inputs.yaml",
            },
        )
    await first_server.stop()

    (pack_source / "reference" / "pipelines" / "with-inputs.yaml").unlink()

    second_server = _server_over(shared, tmp_path)
    with caplog.at_level("WARNING"):
        await second_server.start(host="127.0.0.1", port=0)
    _record_runner_calls(second_server)
    try:
        async with await _connect(second_server) as ws:
            resp = await _send_recv(
                ws,
                {
                    "type": "trigger_pipeline",
                    "pipeline_id": reg["pipeline_id"],
                    "inputs": {"tag": "REQ-X-001"},
                },
            )
    finally:
        await second_server.stop()

    assert "reference:pipelines/with-inputs.yaml" in caplog.text
    assert resp["type"] == "error"
    assert resp["code"] == "pipeline_unresolved"
    assert reg["pipeline_id"] in resp["message"]
    assert "reference:pipelines/with-inputs.yaml" in resp["message"]


async def test_restart_refuses_a_trigger_of_a_waiting_build_by_name(
    registry,
    store,
    runner,
    project_registry,
    run_monitor,
    deployer,
    verifier,
    session_store,
    tmp_path,
    monkeypatch,
):
    """REQ-EXTENSION-133 AC-002: a trigger of a pipeline whose selected build is waiting names the build."""
    workspace = tmp_path / "ws"
    (workspace / ".artalized" / "reference").mkdir(parents=True)
    project_registry.register(name="demo", workspace_path=str(workspace))
    pack_source = _ship_platform_pack(
        tmp_path,
        monkeypatch,
        "reference",
        {
            "pipelines/with-inputs.yaml": _PACK_ADDRESS_INPUTS_PIPELINE,
            "manifest.json": json.dumps(
                {
                    "name": "reference",
                    "config_sources": {
                        "files": [{"file": ".artalized/reference/config.json", "scope": "project"}]
                    },
                    "builds": {
                        "no-remote": {
                            "setting": "git.remote_provider",
                            "value": "none",
                            "pipelines": [],
                            "waiting": {"with-inputs": "waits on the upstream requirement UP-1"},
                        }
                    },
                }
            ),
        },
    )
    assert pack_source.is_dir()
    shared = (
        registry,
        store,
        runner,
        project_registry,
        run_monitor,
        deployer,
        verifier,
        session_store,
    )

    first_server = _server_over(shared, tmp_path)
    await first_server.start(host="127.0.0.1", port=0)
    async with await _connect(first_server) as ws:
        reg = await _send_recv(
            ws,
            {
                "type": "register_pipeline",
                "workspace": str(workspace),
                "pipeline_config": "reference:pipelines/with-inputs.yaml",
            },
        )
    await first_server.stop()

    (workspace / ".artalized" / "reference" / "config.json").write_text(
        json.dumps({"git": {"remote_provider": "none"}})
    )

    second_server = _server_over(shared, tmp_path)
    await second_server.start(host="127.0.0.1", port=0)
    _record_runner_calls(second_server)
    try:
        async with await _connect(second_server) as ws:
            resp = await _send_recv(
                ws,
                {
                    "type": "trigger_pipeline",
                    "pipeline_id": reg["pipeline_id"],
                    "inputs": {"tag": "REQ-X-001"},
                },
            )
    finally:
        await second_server.stop()

    assert resp["type"] == "error"
    assert resp["code"] == "pipeline_unresolved"
    assert "no-remote" in resp["message"]
    assert "waits on the upstream requirement UP-1" in resp["message"]


# ---------------------------------------------------------------------------
# REQ-PIPELINE-039: pipeline.bindings.list
# ---------------------------------------------------------------------------


async def test_bindings_list_returns_available_profiles(api, tmp_path):
    workspace = tmp_path / "ws"
    bindings_dir = workspace / ".artalized" / "bindings"
    bindings_dir.mkdir(parents=True)
    for profile in ("default", "mock", "staging"):
        (bindings_dir / f"p.{profile}.binding.yaml").write_text("binding: {}\n")
    (workspace / "pipeline.yaml").write_text("pipeline:\n  id: p\n  nodes: {}\n")
    async with await _connect(api) as ws:
        reg = await _send_recv(
            ws,
            {
                "type": "register_pipeline",
                "workspace": str(workspace),
                "pipeline_config": "pipeline.yaml",
            },
        )
        resp = await _send_recv(
            ws,
            {
                "type": "pipeline.bindings.list",
                "pipeline_id": reg["pipeline_id"],
            },
        )
    assert resp["type"] == "pipeline.bindings.list"
    assert resp["pipeline_id"] == reg["pipeline_id"]
    assert resp["profiles"] == ["default", "mock", "staging"]


async def test_bindings_list_empty_when_no_bindings(api, tmp_path):
    workspace = tmp_path / "ws"
    workspace.mkdir(parents=True)
    (workspace / "pipeline.yaml").write_text("pipeline:\n  id: p\n  nodes: {}\n")
    async with await _connect(api) as ws:
        reg = await _send_recv(
            ws,
            {
                "type": "register_pipeline",
                "workspace": str(workspace),
                "pipeline_config": "pipeline.yaml",
            },
        )
        resp = await _send_recv(
            ws,
            {
                "type": "pipeline.bindings.list",
                "pipeline_id": reg["pipeline_id"],
            },
        )
    assert resp["profiles"] == []


async def test_bindings_list_unknown_pipeline_returns_error(api):
    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "pipeline.bindings.list",
                "pipeline_id": "missing",
            },
        )
    assert resp["type"] == "error"


# ---------------------------------------------------------------------------
# REQ-PLATFORM-018: pipeline.test.list and pipeline.test.read
# ---------------------------------------------------------------------------


async def test_pipeline_test_list_returns_cases(api, tmp_path):
    workspace = tmp_path / "ws"
    tests_dir = workspace / "pipelines" / "development" / "tests"
    tests_dir.mkdir(parents=True)
    (tests_dir / "happy_path.yaml").write_text(
        "name: Happy Path\ndescription: Full run\nagent: mock\nsteps: []\n"
    )
    (tests_dir / "validation_fail.yaml").write_text(
        "name: Validation Failure\ndescription: Fail path\nagent: mock\nsteps: []\n"
    )
    (workspace / "pipelines" / "development.yaml").write_text(
        "pipeline:\n  id: development\n  nodes: {}\n"
    )
    async with await _connect(api) as ws:
        reg = await _send_recv(
            ws,
            {
                "type": "register_pipeline",
                "workspace": str(workspace),
                "pipeline_config": "pipelines/development.yaml",
            },
        )
        resp = await _send_recv(
            ws,
            {
                "type": "pipeline.test.list",
                "pipeline_id": reg["pipeline_id"],
            },
        )
    assert resp["type"] == "pipeline.test.list"
    assert resp["pipeline_id"] == reg["pipeline_id"]
    names = [entry["filename"] for entry in resp["test_cases"]]
    assert "happy_path.yaml" in names
    assert "validation_fail.yaml" in names
    assert all("name" in entry and "description" in entry for entry in resp["test_cases"])


async def test_pipeline_test_list_empty_when_no_tests_dir(api, tmp_path):
    workspace = tmp_path / "ws"
    workspace.mkdir(parents=True)
    (workspace / "pipeline.yaml").write_text("pipeline:\n  id: p\n  nodes: {}\n")
    async with await _connect(api) as ws:
        reg = await _send_recv(
            ws,
            {
                "type": "register_pipeline",
                "workspace": str(workspace),
                "pipeline_config": "pipeline.yaml",
            },
        )
        resp = await _send_recv(
            ws,
            {
                "type": "pipeline.test.list",
                "pipeline_id": reg["pipeline_id"],
            },
        )
    assert resp["type"] == "pipeline.test.list"
    assert resp["test_cases"] == []


async def test_pipeline_test_list_unknown_pipeline_returns_error(api):
    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "pipeline.test.list",
                "pipeline_id": "not-registered",
            },
        )
    assert resp["type"] == "error"


async def test_pipeline_test_list_missing_pipeline_id_returns_error(api):
    async with await _connect(api) as ws:
        resp = await _send_recv(ws, {"type": "pipeline.test.list"})
    assert resp["type"] == "error"
    assert "pipeline_id" in resp["message"]


async def test_pipeline_test_read_returns_parsed_case(api, tmp_path):
    workspace = tmp_path / "ws"
    tests_dir = workspace / "pipelines" / "development" / "tests"
    tests_dir.mkdir(parents=True)
    (tests_dir / "happy_path.yaml").write_text(
        "name: Happy Path\ndescription: Full run\nagent: mock\nsteps:\n  - trigger: {}\n"
    )
    (workspace / "pipelines" / "development.yaml").write_text(
        "pipeline:\n  id: development\n  nodes: {}\n"
    )
    async with await _connect(api) as ws:
        reg = await _send_recv(
            ws,
            {
                "type": "register_pipeline",
                "workspace": str(workspace),
                "pipeline_config": "pipelines/development.yaml",
            },
        )
        resp = await _send_recv(
            ws,
            {
                "type": "pipeline.test.read",
                "pipeline_id": reg["pipeline_id"],
                "case_name": "happy_path.yaml",
            },
        )
    assert resp["type"] == "pipeline.test.read"
    assert resp["case_name"] == "happy_path.yaml"
    assert resp["test_case"]["name"] == "Happy Path"
    assert resp["test_case"]["agent"] == "mock"
    assert resp["test_case"]["steps"] == [{"trigger": {}}]


async def test_pipeline_test_read_case_name_without_extension(api, tmp_path):
    workspace = tmp_path / "ws"
    tests_dir = workspace / "pipelines" / "dev" / "tests"
    tests_dir.mkdir(parents=True)
    (tests_dir / "my_case.yaml").write_text("name: My Case\nsteps: []\n")
    (workspace / "pipelines" / "dev.yaml").write_text("pipeline:\n  id: dev\n  nodes: {}\n")
    async with await _connect(api) as ws:
        reg = await _send_recv(
            ws,
            {
                "type": "register_pipeline",
                "workspace": str(workspace),
                "pipeline_config": "pipelines/dev.yaml",
            },
        )
        resp = await _send_recv(
            ws,
            {
                "type": "pipeline.test.read",
                "pipeline_id": reg["pipeline_id"],
                "case_name": "my_case",
            },
        )
    assert resp["type"] == "pipeline.test.read"
    assert resp["test_case"]["name"] == "My Case"


async def test_pipeline_test_read_not_found_returns_error(api, tmp_path):
    workspace = tmp_path / "ws"
    (workspace / "pipelines").mkdir(parents=True)
    (workspace / "pipelines" / "dev.yaml").write_text("pipeline:\n  id: dev\n  nodes: {}\n")
    async with await _connect(api) as ws:
        reg = await _send_recv(
            ws,
            {
                "type": "register_pipeline",
                "workspace": str(workspace),
                "pipeline_config": "pipelines/dev.yaml",
            },
        )
        resp = await _send_recv(
            ws,
            {
                "type": "pipeline.test.read",
                "pipeline_id": reg["pipeline_id"],
                "case_name": "nonexistent.yaml",
            },
        )
    assert resp["type"] == "error"
    assert "not found" in resp["message"]


async def test_pipeline_test_read_path_traversal_rejected(api, tmp_path):
    workspace = tmp_path / "ws"
    (workspace / "pipelines").mkdir(parents=True)
    (workspace / "pipelines" / "dev.yaml").write_text("pipeline:\n  id: dev\n  nodes: {}\n")
    async with await _connect(api) as ws:
        reg = await _send_recv(
            ws,
            {
                "type": "register_pipeline",
                "workspace": str(workspace),
                "pipeline_config": "pipelines/dev.yaml",
            },
        )
        resp = await _send_recv(
            ws,
            {
                "type": "pipeline.test.read",
                "pipeline_id": reg["pipeline_id"],
                "case_name": "../../../etc/passwd",
            },
        )
    assert resp["type"] == "error"


async def test_pipeline_test_read_missing_fields_returns_error(api, tmp_path):
    workspace = tmp_path / "ws"
    workspace.mkdir(parents=True)
    (workspace / "pipeline.yaml").write_text("pipeline:\n  id: p\n  nodes: {}\n")
    async with await _connect(api) as ws:
        reg = await _send_recv(
            ws,
            {
                "type": "register_pipeline",
                "workspace": str(workspace),
                "pipeline_config": "pipeline.yaml",
            },
        )
        resp_no_case = await _send_recv(
            ws,
            {
                "type": "pipeline.test.read",
                "pipeline_id": reg["pipeline_id"],
            },
        )
        resp_no_pipeline = await _send_recv(
            ws,
            {
                "type": "pipeline.test.read",
                "case_name": "some.yaml",
            },
        )
    assert resp_no_case["type"] == "error"
    assert resp_no_pipeline["type"] == "error"


async def test_scan_inputs_returns_both_source_kinds(api, tmp_path):
    # AC-001: pipeline.scan_inputs returns descriptors for both external and
    # hitl-sourced inputs declared in the pipeline's inputs: block.
    nodes = {
        "start": {"type": "start", "run_lane": "main"},
        "review": {
            "type": "hitl",
            "label": "Review",
            "hitl": {"input_id": "approval", "label": "Approve?", "type": "choice"},
        },
    }
    inputs = {
        "region": {"type": "text", "label": "AWS region", "source": "external"},
        "approval": {
            "type": "choice",
            "label": "Approve?",
            "source": "hitl",
            "hitl_node": "review",
            "choices": ["yes", "no"],
        },
    }
    async with await _connect(api) as ws:
        reg = await _send_recv(
            ws,
            {
                "type": "register_pipeline",
                "workspace": str(tmp_path / "ws"),
                "pipeline_config": "pipeline.yaml",
            },
        )
        _write_inputs_pipeline_yaml(tmp_path / "ws" / "pipeline.yaml", inputs, nodes)
        # Re-register so the cache is populated from the YAML that now exists.
        reg = await _send_recv(
            ws,
            {
                "type": "register_pipeline",
                "workspace": str(tmp_path / "ws"),
                "pipeline_config": "pipeline.yaml",
            },
        )
        resp = await _send_recv(
            ws,
            {
                "type": "pipeline.scan_inputs",
                "pipeline_id": reg["pipeline_id"],
            },
        )

    assert resp["type"] == "pipeline.scan_inputs"
    assert resp["pipeline_id"] == reg["pipeline_id"]
    sources = {d["source"] for d in resp["descriptors"]}
    assert sources == {"external", "hitl"}


async def test_scan_inputs_descriptors_carry_required_and_default(api, tmp_path):
    # AC-008: scan_inputs descriptors carry required on every entry and default
    # when declared. external w/o default -> required; external w/ default ->
    # optional + default; hitl -> not required.
    nodes = {
        "start": {"type": "start", "run_lane": "main"},
        "review": {
            "type": "hitl",
            "label": "Review",
            "hitl": {"input_id": "approval", "label": "Approve?", "type": "text"},
        },
    }
    inputs = {
        "region": {"type": "text", "label": "AWS region", "source": "external"},
        "tier": {"type": "text", "label": "Tier", "source": "external", "default": "free"},
        "approval": {
            "type": "text",
            "label": "Approve?",
            "source": "hitl",
            "hitl_node": "review",
        },
    }
    async with await _connect(api) as ws:
        await _send_recv(
            ws,
            {
                "type": "register_pipeline",
                "workspace": str(tmp_path / "ws"),
                "pipeline_config": "pipeline.yaml",
            },
        )
        _write_inputs_pipeline_yaml(tmp_path / "ws" / "pipeline.yaml", inputs, nodes)
        reg = await _send_recv(
            ws,
            {
                "type": "register_pipeline",
                "workspace": str(tmp_path / "ws"),
                "pipeline_config": "pipeline.yaml",
            },
        )
        resp = await _send_recv(
            ws,
            {
                "type": "pipeline.scan_inputs",
                "pipeline_id": reg["pipeline_id"],
            },
        )

    by_id = {d["input_id"]: d for d in resp["descriptors"]}
    assert by_id["region"]["required"] is True
    assert "default" not in by_id["region"]
    assert by_id["tier"]["required"] is False
    assert by_id["tier"]["default"] == "free"
    assert by_id["approval"]["required"] is False
    assert "default" not in by_id["approval"]


async def test_scan_hitl_descriptors_omit_required_and_default(api, tmp_path):
    # AC-008: the legacy scan_hitl descriptor shape is unaffected by the
    # required/default fields added to scan_inputs.
    nodes = {
        "start": {"type": "start", "run_lane": "main"},
        "review": {
            "type": "hitl",
            "label": "Review",
            "hitl": {"input_id": "approval", "label": "Approve?", "type": "text"},
        },
    }
    inputs = {
        "region": {"type": "text", "label": "AWS region", "source": "external"},
        "approval": {
            "type": "text",
            "label": "Approve?",
            "source": "hitl",
            "hitl_node": "review",
        },
    }
    async with await _connect(api) as ws:
        await _send_recv(
            ws,
            {
                "type": "register_pipeline",
                "workspace": str(tmp_path / "ws"),
                "pipeline_config": "pipeline.yaml",
            },
        )
        _write_inputs_pipeline_yaml(tmp_path / "ws" / "pipeline.yaml", inputs, nodes)
        reg = await _send_recv(
            ws,
            {
                "type": "register_pipeline",
                "workspace": str(tmp_path / "ws"),
                "pipeline_config": "pipeline.yaml",
            },
        )
        resp = await _send_recv(
            ws,
            {
                "type": "pipeline.scan_hitl",
                "pipeline_id": reg["pipeline_id"],
            },
        )

    assert resp["descriptors"], "expected at least one hitl descriptor"
    for d in resp["descriptors"]:
        assert "required" not in d
        assert "default" not in d


async def test_scan_inputs_empty_for_pipeline_without_inputs_block(api, registry):
    # AC-001: pipelines with no inputs: block return an empty descriptor list.
    record = registry.register("/ws", "pipeline.yaml")
    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "pipeline.scan_inputs",
                "pipeline_id": record.id,
            },
        )
    assert resp["type"] == "pipeline.scan_inputs"
    assert resp["descriptors"] == []


async def _register_and_scan(api, workspace: Path, nodes: dict) -> dict:
    """Register a pipeline whose YAML declares ``nodes`` and scan its inputs."""
    _write_inputs_pipeline_yaml(workspace / "pipeline.yaml", {}, nodes)
    async with await _connect(api) as ws:
        reg = await _send_recv(
            ws,
            {
                "type": "register_pipeline",
                "workspace": str(workspace),
                "pipeline_config": "pipeline.yaml",
            },
        )
        return await _send_recv(
            ws,
            {
                "type": "pipeline.scan_inputs",
                "pipeline_id": reg["pipeline_id"],
            },
        )


async def test_scan_inputs_carries_derived_interactive_trait(api, tmp_path):
    # The single derived trait rides the pre-trigger scan_inputs round-trip.
    workspace = tmp_path / "ws"
    resp = await _register_and_scan(
        api,
        workspace,
        {"s": {"type": "script", "script": "x.sh", "interactive": True}},
    )
    assert resp["traits"] == {"interactive": True}


async def test_scan_inputs_trait_false_for_non_interactive_pipeline(api, tmp_path):
    workspace = tmp_path / "ws"
    resp = await _register_and_scan(api, workspace, {"s": {"type": "script", "script": "x.sh"}})
    assert resp["traits"] == {"interactive": False}


async def test_scan_inputs_trait_derived_through_subpipeline(api, tmp_path):
    # A pipeline whose only interactive node lives in an invoked subpipeline is
    # itself interactive — the trait is derived transitively, not declared.
    workspace = tmp_path / "ws"
    child_dir = workspace / ".artalized" / "pipelines"
    child_dir.mkdir(parents=True, exist_ok=True)
    (child_dir / "child.yaml").write_text(
        yaml.dump(
            {
                "pipeline": {
                    "id": "child",
                    "nodes": {"c": {"type": "agent", "prompt": "hi", "interactive": True}},
                }
            }
        )
    )
    resp = await _register_and_scan(
        api, workspace, {"call": {"type": "pipeline", "pipeline": "child"}}
    )
    assert resp["traits"] == {"interactive": True}


async def test_scan_inputs_ignores_pipeline_declared_run_mode(api, tmp_path):
    # The pipeline definition must not declare a run-mode default; such a field
    # is inert and never becomes a trait.
    workspace = tmp_path / "ws"
    path = workspace / "pipeline.yaml"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        yaml.dump(
            {
                "pipeline": {
                    "id": "p",
                    "default_run_mode": "detached",
                    "nodes": {"s": {"type": "script", "script": "x.sh"}},
                    "inputs": {},
                }
            }
        )
    )
    async with await _connect(api) as ws:
        reg = await _send_recv(
            ws,
            {
                "type": "register_pipeline",
                "workspace": str(workspace),
                "pipeline_config": "pipeline.yaml",
            },
        )
        resp = await _send_recv(
            ws,
            {
                "type": "pipeline.scan_inputs",
                "pipeline_id": reg["pipeline_id"],
            },
        )
    assert resp["traits"] == {"interactive": False}
    assert "default_run_mode" not in resp


async def _write_pipeline_and_scan(api, ws, workspace: Path, pipeline_id: str, nodes: dict) -> dict:
    """Rewrite the registered pipeline's YAML through the editor, then rescan."""
    write = await _send_recv(
        ws,
        {
            "type": "pipeline.write",
            "workspace": str(workspace),
            "pipeline_config": "pipeline.yaml",
            "yaml": yaml.dump({"pipeline": {"id": "p", "nodes": nodes, "inputs": {}}}),
        },
    )
    assert write["type"] == "pipeline.write_ok"
    return await _send_recv(
        ws,
        {
            "type": "pipeline.scan_inputs",
            "pipeline_id": pipeline_id,
        },
    )


async def test_scan_inputs_trait_follows_a_pipeline_edit(api, tmp_path):
    # The trait is derived from the nodes precisely so it cannot drift from
    # them. Editing the pipeline through pipeline.write must therefore change
    # the answer -- a trait memoized at registration and never invalidated is
    # the second source of truth the derivation exists to avoid, and it would
    # leave `--detach` silently un-warned about a now-interactive pipeline.
    workspace = tmp_path / "ws"
    _write_inputs_pipeline_yaml(
        workspace / "pipeline.yaml", {}, {"s": {"type": "script", "script": "x.sh"}}
    )
    async with await _connect(api) as ws:
        reg = await _send_recv(
            ws,
            {
                "type": "register_pipeline",
                "workspace": str(workspace),
                "pipeline_config": "pipeline.yaml",
            },
        )
        before = await _send_recv(
            ws,
            {
                "type": "pipeline.scan_inputs",
                "pipeline_id": reg["pipeline_id"],
            },
        )
        assert before["traits"] == {"interactive": False}

        after = await _write_pipeline_and_scan(
            api,
            ws,
            workspace,
            reg["pipeline_id"],
            {"s": {"type": "script", "script": "x.sh", "interactive": True}},
        )
    assert after["traits"] == {"interactive": True}


async def test_scan_inputs_trait_follows_an_edit_that_removes_interactivity(api, tmp_path):
    # The inverse drift: a stale cache would keep warning about a pipeline that
    # no longer pauses at a gate.
    workspace = tmp_path / "ws"
    _write_inputs_pipeline_yaml(
        workspace / "pipeline.yaml",
        {},
        {"s": {"type": "script", "script": "x.sh", "interactive": True}},
    )
    async with await _connect(api) as ws:
        reg = await _send_recv(
            ws,
            {
                "type": "register_pipeline",
                "workspace": str(workspace),
                "pipeline_config": "pipeline.yaml",
            },
        )
        before = await _send_recv(
            ws,
            {
                "type": "pipeline.scan_inputs",
                "pipeline_id": reg["pipeline_id"],
            },
        )
        assert before["traits"] == {"interactive": True}

        after = await _write_pipeline_and_scan(
            api,
            ws,
            workspace,
            reg["pipeline_id"],
            {"s": {"type": "script", "script": "x.sh"}},
        )
    assert after["traits"] == {"interactive": False}


async def test_scan_inputs_trait_follows_an_edit_to_a_nested_pipeline(api, tmp_path):
    # The derivation is transitive: it recurses into every `type: pipeline`
    # node's nested YAML. So an edit to a *nested* pipeline changes the
    # *invoking* pipeline's trait while touching neither the invoker's file nor
    # its registration. Any invalidator keyed on the written file is blind to
    # that dependency, which is why the trait is not cached at all. Without
    # this, `artalized run parent --detach` stays silent about a pipeline that
    # now pauses server-side at a human-input gate -- precisely what AC-005's
    # warning exists to prevent.
    workspace = tmp_path / "ws"
    child_dir = workspace / ".artalized" / "pipelines"
    child_dir.mkdir(parents=True, exist_ok=True)
    child_path = child_dir / "child.yaml"
    child_yaml = {
        "pipeline": {
            "id": "child",
            "nodes": {"c": {"type": "agent", "prompt": "hi"}},
        }
    }
    child_path.write_text(yaml.dump(child_yaml))
    _write_inputs_pipeline_yaml(
        workspace / "pipeline.yaml", {}, {"call": {"type": "pipeline", "pipeline": "child"}}
    )
    async with await _connect(api) as ws:
        reg = await _send_recv(
            ws,
            {
                "type": "register_pipeline",
                "workspace": str(workspace),
                "pipeline_config": "pipeline.yaml",
            },
        )
        before = await _send_recv(
            ws,
            {
                "type": "pipeline.scan_inputs",
                "pipeline_id": reg["pipeline_id"],
            },
        )
        assert before["traits"] == {"interactive": False}

        # Edit the child only -- the parent is never rewritten or re-registered.
        child_yaml["pipeline"]["nodes"]["c"]["interactive"] = True
        write = await _send_recv(
            ws,
            {
                "type": "pipeline.write",
                "workspace": str(workspace),
                "pipeline_config": ".artalized/pipelines/child.yaml",
                "yaml": yaml.dump(child_yaml),
            },
        )
        assert write["type"] == "pipeline.write_ok"
        after = await _send_recv(
            ws,
            {
                "type": "pipeline.scan_inputs",
                "pipeline_id": reg["pipeline_id"],
            },
        )
    assert after["traits"] == {"interactive": True}


async def test_scan_inputs_descriptors_follow_a_pipeline_edit(api, tmp_path):
    # The inputs schema is memoized at registration alongside the traits and
    # goes stale the same way, so it is invalidated by the same edit.
    workspace = tmp_path / "ws"
    _write_inputs_pipeline_yaml(workspace / "pipeline.yaml", {})
    async with await _connect(api) as ws:
        reg = await _send_recv(
            ws,
            {
                "type": "register_pipeline",
                "workspace": str(workspace),
                "pipeline_config": "pipeline.yaml",
            },
        )
        before = await _send_recv(
            ws,
            {
                "type": "pipeline.scan_inputs",
                "pipeline_id": reg["pipeline_id"],
            },
        )
        assert before["descriptors"] == []

        write = await _send_recv(
            ws,
            {
                "type": "pipeline.write",
                "workspace": str(workspace),
                "pipeline_config": "pipeline.yaml",
                "yaml": yaml.dump(
                    {
                        "pipeline": {
                            "id": "p",
                            "nodes": {"s": {"type": "script", "script": "x.sh"}},
                            "inputs": {
                                "region": {
                                    "type": "text",
                                    "label": "Region",
                                    "source": "external",
                                }
                            },
                        }
                    }
                ),
            },
        )
        assert write["type"] == "pipeline.write_ok"
        after = await _send_recv(
            ws,
            {
                "type": "pipeline.scan_inputs",
                "pipeline_id": reg["pipeline_id"],
            },
        )
    assert [d["input_id"] for d in after["descriptors"]] == ["region"]


async def test_scan_inputs_unknown_pipeline_returns_error(api):
    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "pipeline.scan_inputs",
                "pipeline_id": "nonexistent",
            },
        )
    assert resp["type"] == "error"


async def test_trigger_pipeline_with_inputs_accepted(api, tmp_path):
    # AC-002: valid inputs: map triggers the pipeline successfully.
    _write_inputs_pipeline_yaml(
        tmp_path / "ws" / "pipeline.yaml",
        {"region": {"type": "text", "label": "Region", "source": "external"}},
    )
    async with await _connect(api) as ws:
        reg = await _send_recv(
            ws,
            {
                "type": "register_pipeline",
                "workspace": str(tmp_path / "ws"),
                "pipeline_config": "pipeline.yaml",
            },
        )
        _record_runner_calls(api)
        resp = await _send_recv(
            ws,
            {
                "type": "trigger_pipeline",
                "pipeline_id": reg["pipeline_id"],
                "inputs": {"region": "us-east-1"},
            },
        )
    assert resp["type"] == "pipeline_triggered"


async def test_trigger_pipeline_missing_required_input_rejected(api, tmp_path):
    # AC-002: missing a required input (no default declared) returns an error.
    _write_inputs_pipeline_yaml(
        tmp_path / "ws" / "pipeline.yaml",
        {"region": {"type": "text", "label": "Region", "source": "external"}},
    )
    async with await _connect(api) as ws:
        reg = await _send_recv(
            ws,
            {
                "type": "register_pipeline",
                "workspace": str(tmp_path / "ws"),
                "pipeline_config": "pipeline.yaml",
            },
        )
        resp = await _send_recv(
            ws,
            {
                "type": "trigger_pipeline",
                "pipeline_id": reg["pipeline_id"],
                "inputs": {},
            },
        )
    assert resp["type"] == "error"
    assert "region" in resp["message"]


async def test_trigger_pipeline_invalid_choice_value_rejected(api, tmp_path):
    # AC-002: choice input with a value not in the choices list returns an error.
    _write_inputs_pipeline_yaml(
        tmp_path / "ws" / "pipeline.yaml",
        {
            "env": {
                "type": "choice",
                "label": "Env",
                "source": "external",
                "choices": ["dev", "prod"],
            }
        },
    )
    async with await _connect(api) as ws:
        reg = await _send_recv(
            ws,
            {
                "type": "register_pipeline",
                "workspace": str(tmp_path / "ws"),
                "pipeline_config": "pipeline.yaml",
            },
        )
        resp = await _send_recv(
            ws,
            {
                "type": "trigger_pipeline",
                "pipeline_id": reg["pipeline_id"],
                "inputs": {"env": "staging"},
            },
        )
    assert resp["type"] == "error"
    assert "staging" in resp["message"] or "env" in resp["message"]


async def test_trigger_pipeline_inputs_stored_in_trigger_metadata(api, tmp_path):
    # AC-003 (server side): inputs are persisted in trigger_metadata on the run row
    # so the engine can read them when it starts.
    _write_inputs_pipeline_yaml(
        tmp_path / "ws" / "pipeline.yaml",
        {"region": {"type": "text", "label": "Region", "source": "external"}},
    )
    async with await _connect(api) as ws:
        reg = await _send_recv(
            ws,
            {
                "type": "register_pipeline",
                "workspace": str(tmp_path / "ws"),
                "pipeline_config": "pipeline.yaml",
            },
        )
        _record_runner_calls(api)
        resp = await _send_recv(
            ws,
            {
                "type": "trigger_pipeline",
                "pipeline_id": reg["pipeline_id"],
                "inputs": {"region": "eu-west-1"},
            },
        )
    run = api._run_monitor.get_run_raw(resp["run_id"])
    assert run is not None
    metadata = json.loads(run["trigger_metadata"])
    assert metadata == {"region": "eu-west-1"}


async def test_scan_hitl_logs_deprecation_warning_once_per_session(api, registry, tmp_path, caplog):
    # AC-004: the server logs a single deprecation warning per session regardless
    # of how many pipeline.scan_hitl calls are made in that session.
    record = registry.register("/ws", "pipeline.yaml")
    with caplog.at_level(logging.WARNING, logger="artalized_server.api"):
        async with await _connect(api) as ws:
            await _send_recv(
                ws,
                {
                    "type": "pipeline.scan_hitl",
                    "pipeline_id": record.id,
                },
            )
            await _send_recv(
                ws,
                {
                    "type": "pipeline.scan_hitl",
                    "pipeline_id": record.id,
                },
            )
    deprecation_warnings = [
        r for r in caplog.records if "scan_hitl" in r.message and "deprecated" in r.message
    ]
    assert len(deprecation_warnings) == 1


async def test_scan_hitl_returns_only_hitl_sourced_subset(api, tmp_path):
    # AC-004: pipeline.scan_hitl filters to source=hitl only when the pipeline
    # has an inputs: block with both external and hitl-sourced entries.
    nodes = {
        "start": {"type": "start", "run_lane": "main"},
        "review": {
            "type": "hitl",
            "label": "Review",
            "hitl": {"input_id": "approval", "label": "Approve?", "type": "text"},
        },
    }
    inputs = {
        "region": {"type": "text", "label": "AWS region", "source": "external"},
        "approval": {"type": "text", "label": "Approve?", "source": "hitl", "hitl_node": "review"},
    }
    async with await _connect(api) as ws:
        reg = await _send_recv(
            ws,
            {
                "type": "register_pipeline",
                "workspace": str(tmp_path / "ws"),
                "pipeline_config": "pipeline.yaml",
            },
        )
        _write_inputs_pipeline_yaml(tmp_path / "ws" / "pipeline.yaml", inputs, nodes)
        reg = await _send_recv(
            ws,
            {
                "type": "register_pipeline",
                "workspace": str(tmp_path / "ws"),
                "pipeline_config": "pipeline.yaml",
            },
        )
        resp = await _send_recv(
            ws,
            {
                "type": "pipeline.scan_hitl",
                "pipeline_id": reg["pipeline_id"],
            },
        )
    assert resp["type"] == "pipeline.scan_hitl"
    sources = {d["source"] for d in resp["descriptors"]}
    assert sources == {"hitl"}
    assert all("external" not in d.get("source", "") for d in resp["descriptors"])


async def test_trigger_pipeline_hitl_inputs_accepted_with_overlap_warning(api, tmp_path, caplog):
    # AC-005: when both inputs: and hitl_inputs: are present, inputs: wins on
    # overlap and the server emits a warning naming the duplicated keys.
    _write_inputs_pipeline_yaml(
        tmp_path / "ws" / "pipeline.yaml",
        {"region": {"type": "text", "label": "Region", "source": "external"}},
    )
    with caplog.at_level(logging.WARNING, logger="artalized_server.api"):
        async with await _connect(api) as ws:
            reg = await _send_recv(
                ws,
                {
                    "type": "register_pipeline",
                    "workspace": str(tmp_path / "ws"),
                    "pipeline_config": "pipeline.yaml",
                },
            )
            _record_runner_calls(api)
            resp = await _send_recv(
                ws,
                {
                    "type": "trigger_pipeline",
                    "pipeline_id": reg["pipeline_id"],
                    "inputs": {"region": "inputs-wins"},
                    "hitl_inputs": {"region": "hitl-loses"},
                },
            )
    assert resp["type"] == "pipeline_triggered"
    run = api._run_monitor.get_run_raw(resp["run_id"])
    metadata = json.loads(run["trigger_metadata"])
    assert metadata["region"] == "inputs-wins"
    overlap_warnings = [
        r for r in caplog.records if "overlap" in r.message.lower() or "region" in r.message
    ]
    assert len(overlap_warnings) >= 1


async def test_register_rejects_pipeline_with_missing_hitl_block(api, tmp_path):
    # AC-007: hitl node without a hitl: block is rejected at registration.
    _write_hitl_pipeline_yaml(
        tmp_path,
        "pipeline.yaml",
        _pipeline_with_hitl(
            {
                "start": {"type": "start", "run_lane": "main"},
                "approve": {"type": "hitl", "label": "Approve"},
            }
        ),
    )
    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "register_pipeline",
                "workspace": str(tmp_path),
                "pipeline_config": "pipeline.yaml",
            },
        )

    assert resp["type"] == "error"
    assert "hitl" in resp["message"].lower()


async def test_register_rejects_duplicate_input_id(api, tmp_path):
    # AC-006: two HITL nodes with the same input_id are rejected at
    # registration time.
    _write_hitl_pipeline_yaml(
        tmp_path,
        "pipeline.yaml",
        _pipeline_with_hitl(
            {
                "start": {"type": "start", "run_lane": "main"},
                "a": {
                    "type": "hitl",
                    "label": "A",
                    "script": "scripts/ask.py",
                    "input": {"upstream_output": "${nodes.start.output}"},
                    "hitl": {"input_id": "shared", "label": "x", "type": "text"},
                },
                "b": {
                    "type": "hitl",
                    "label": "B",
                    "script": "scripts/ask.py",
                    "input": {"upstream_output": "${nodes.start.output}"},
                    "hitl": {"input_id": "shared", "label": "y", "type": "text"},
                },
            }
        ),
    )
    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "register_pipeline",
                "workspace": str(tmp_path),
                "pipeline_config": "pipeline.yaml",
            },
        )

    assert resp["type"] == "error"
    assert "duplicate" in resp["message"].lower()
    assert resp.get("field") == "input_id"


# ---------------------------------------------------------------------------
# REQ-SERVER-008: HITL Bidirectional contract
# ---------------------------------------------------------------------------


async def _recv_hitl_chunks(ws, timeout: float = 2.0) -> list[dict]:
    """Collect hitl.get_chunk messages until final=True."""
    chunks = []
    while True:
        raw = await asyncio.wait_for(ws.recv(), timeout=timeout)
        msg = json.loads(raw)
        chunks.append(msg)
        if msg.get("final"):
            break
    return chunks


async def test_hitl_get_single_chunk(api, store, registry):
    record = registry.register("/ws", "pipeline.yaml")
    item = HitLItem.new(
        record.id,
        "Approve deployment?",
        run_id="run-1",
        node_run_id="nr-1",
        node_label="approve",
    )
    store.save_hitl_item(item)

    async with await _connect(api) as ws:
        await ws.send(json.dumps({"type": "hitl.get", "run_id": "run-1", "node_run_id": "nr-1"}))
        chunks = await _recv_hitl_chunks(ws)

    assert len(chunks) == 1
    assert chunks[0]["type"] == "hitl.get_chunk"
    assert chunks[0]["run_id"] == "run-1"
    assert chunks[0]["node_run_id"] == "nr-1"
    assert chunks[0]["index"] == 0
    assert chunks[0]["content"] == "Approve deployment?"
    assert chunks[0]["final"] is True


async def test_hitl_get_chunks_carry_created_at_and_reprompt(api, store, registry):
    """REQ-CLI-035: every chunk names the turn's creation time and whether it was re-asked."""
    record = registry.register("/ws", "pipeline.yaml")
    plain = HitLItem.new(record.id, "A" * 2500, run_id="run-cr-1", node_run_id="nr-cr-1")
    reasked = HitLItem.new(record.id, "Pick again", run_id="run-cr-2", node_run_id="nr-cr-2")
    reasked.reprompt = True
    store.save_hitl_item(plain)
    store.save_hitl_item(reasked)

    async with await _connect(api) as ws:
        await ws.send(
            json.dumps({"type": "hitl.get", "run_id": "run-cr-1", "node_run_id": "nr-cr-1"})
        )
        plain_chunks = await _recv_hitl_chunks(ws)
        await ws.send(
            json.dumps({"type": "hitl.get", "run_id": "run-cr-2", "node_run_id": "nr-cr-2"})
        )
        reasked_chunks = await _recv_hitl_chunks(ws)

    assert len(plain_chunks) == 3
    assert all(chunk["created_at"] == plain.created_at for chunk in plain_chunks)
    assert all(chunk["reprompt"] is False for chunk in plain_chunks)
    assert reasked_chunks[0]["created_at"] == reasked.created_at
    assert reasked_chunks[0]["reprompt"] is True


async def test_hitl_history_turns_carry_created_at_and_reprompt(api, store, registry):
    """REQ-CLI-035: each replayed turn carries its creation time and re-ask flag."""
    record = registry.register("/ws", "pipeline.yaml")
    _seed_history_node_run(
        store, node_run_id="nr-hcr", run_id="run-hcr", node_id="pick", status="hitl_needed"
    )
    first = HitLItem.new(
        record.id,
        "Pick one",
        run_id="run-hcr",
        node_run_id="nr-hcr",
        node_label="pick",
        turn_index=0,
    )
    first.status = HitLStatus.RESOLVED
    first.response = "purple"
    second = HitLItem.new(
        record.id,
        "Pick again",
        run_id="run-hcr",
        node_run_id="nr-hcr",
        node_label="pick",
        turn_index=1,
    )
    second.reprompt = True
    store.save_hitl_item(first)
    store.save_hitl_item(second)

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws, {"type": "hitl.history", "run_id": "run-hcr", "node_id": "pick"}
        )

    turns = resp["turns"]
    assert [turn["reprompt"] for turn in turns] == [False, True]
    assert turns[0]["created_at"] == first.created_at
    assert turns[1]["created_at"] == second.created_at


async def _hitl_get_chunks(api, run_id: str, node_run_id: str) -> list[dict]:
    async with await _connect(api) as ws:
        await ws.send(
            json.dumps({"type": "hitl.get", "run_id": run_id, "node_run_id": node_run_id})
        )
        return await _recv_hitl_chunks(ws)


async def test_hitl_get_final_chunk_carries_recommended_value_and_reason(api, store, registry):
    """REQ-CLI-037: the recommended answer and its reason ride the final chunk."""
    record = registry.register("/ws", "pipeline.yaml")
    item = HitLItem.new(record.id, "Pick", run_id="run-rc-1", node_run_id="nr-rc-1")
    item.recommended = "green"
    item.recommended_reason = "safest option"
    store.save_hitl_item(item)

    chunks = await _hitl_get_chunks(api, "run-rc-1", "nr-rc-1")

    assert chunks[-1]["recommended"] == {"value": "green", "reason": "safest option"}


async def test_hitl_get_recommended_without_reason_omits_reason(api, store, registry):
    record = registry.register("/ws", "pipeline.yaml")
    item = HitLItem.new(record.id, "Pick", run_id="run-rc-2", node_run_id="nr-rc-2")
    item.recommended = "green"
    store.save_hitl_item(item)

    chunks = await _hitl_get_chunks(api, "run-rc-2", "nr-rc-2")

    assert chunks[-1]["recommended"] == {"value": "green"}


async def test_hitl_get_without_recommended_keeps_the_prior_chunk_shape(api, store, registry):
    record = registry.register("/ws", "pipeline.yaml")
    item = HitLItem.new(record.id, "Pick", run_id="run-rc-3", node_run_id="nr-rc-3")
    store.save_hitl_item(item)

    chunks = await _hitl_get_chunks(api, "run-rc-3", "nr-rc-3")

    assert set(chunks[0]) == {
        "type",
        "run_id",
        "node_run_id",
        "index",
        "content",
        "turn_index",
        "final",
        "created_at",
        "reprompt",
    }


async def test_hitl_get_multi_chunk_prompt_carries_recommended_on_final_chunk_only(
    api, store, registry
):
    record = registry.register("/ws", "pipeline.yaml")
    item = HitLItem.new(record.id, "A" * 2500, run_id="run-rc-4", node_run_id="nr-rc-4")
    item.recommended = "yes"
    store.save_hitl_item(item)

    chunks = await _hitl_get_chunks(api, "run-rc-4", "nr-rc-4")

    assert len(chunks) == 3
    assert all("recommended" not in chunk for chunk in chunks[:-1])
    assert chunks[-1]["recommended"] == {"value": "yes"}


async def test_hitl_get_review_turn_carries_no_recommended(api, store, registry):
    record = registry.register("/ws", "pipeline.yaml")
    item = HitLItem.new(
        record.id,
        "Review this",
        run_id="run-rc-5",
        node_run_id="nr-rc-5",
        node_label="review",
    )
    store.save_hitl_item(item)

    chunks = await _hitl_get_chunks(api, "run-rc-5", "nr-rc-5")

    assert "recommended" not in chunks[-1]


async def test_hitl_get_multiple_chunks(api, store, registry):
    record = registry.register("/ws", "pipeline.yaml")
    long_content = "A" * 2500
    item = HitLItem.new(
        record.id,
        long_content,
        run_id="run-2",
        node_run_id="nr-2",
        node_label="review",
    )
    store.save_hitl_item(item)

    async with await _connect(api) as ws:
        await ws.send(json.dumps({"type": "hitl.get", "run_id": "run-2", "node_run_id": "nr-2"}))
        chunks = await _recv_hitl_chunks(ws)

    assert len(chunks) == 3  # 2500 / 1024 = ceil(2.44) = 3 chunks
    assert all(c["type"] == "hitl.get_chunk" for c in chunks)
    assert [c["index"] for c in chunks] == [0, 1, 2]
    assert all(not c["final"] for c in chunks[:-1])
    assert chunks[-1]["final"] is True
    assert "".join(c["content"] for c in chunks) == long_content


async def test_hitl_get_unknown_item_returns_structured_error(api):
    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "hitl.get",
                "run_id": "no-such-run",
                "node_run_id": "no-such-nr",
            },
        )

    assert resp["type"] == "error"
    assert resp["code"] == "not_found"


async def test_hitl_get_missing_run_id_returns_error(api):
    async with await _connect(api) as ws:
        resp = await _send_recv(ws, {"type": "hitl.get", "node_run_id": "nr-x"})

    assert resp["type"] == "error"
    assert resp["code"] == "missing_field"
    assert resp["field"] == "run_id"


async def test_hitl_get_missing_node_run_id_returns_error(api):
    async with await _connect(api) as ws:
        resp = await _send_recv(ws, {"type": "hitl.get", "run_id": "run-x"})

    assert resp["type"] == "error"
    assert resp["code"] == "missing_field"
    assert resp["field"] == "node_run_id"


# REQ-UI-050 AC-016: hitl.history replay tests
# ---------------------------------------------------------------------------


def _seed_history_node_run(store, *, node_run_id, run_id, node_id, status="complete"):
    conn = store._require_open()
    conn.execute("PRAGMA foreign_keys = OFF")
    conn.execute(
        "INSERT INTO node_runs (id, run_id, node_id, status, start_timestamp) "
        "VALUES (?, ?, ?, ?, '2026-01-01Z')",
        (node_run_id, run_id, node_id, status),
    )
    conn.commit()


async def test_hitl_history_replays_all_turns_for_terminal_node(api, store, registry):
    """A terminal node opened fresh (by node_id only) replays its full conversation."""
    record = registry.register("/ws", "pipeline.yaml")
    _seed_history_node_run(store, node_run_id="nr-h1", run_id="run-h1", node_id="gate")
    turn0 = HitLItem.new(
        record.id,
        "Confirm the plan?",
        run_id="run-h1",
        node_run_id="nr-h1",
        node_label="gate",
        turn_index=0,
    )
    turn0.status = HitLStatus.RESOLVED
    turn0.response = "Approved."
    store.save_hitl_item(turn0)
    turn1 = HitLItem.new(
        record.id,
        "Ready to finalise?",
        run_id="run-h1",
        node_run_id="nr-h1",
        node_label="gate",
        turn_index=1,
    )
    turn1.status = HitLStatus.RESOLVED
    turn1.response = "Yes, accept."
    store.save_hitl_item(turn1)

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "hitl.history",
                "run_id": "run-h1",
                "node_id": "gate",
            },
        )

    assert resp["type"] == "hitl.history"
    assert resp["run_id"] == "run-h1"
    assert resp["node_id"] == "gate"
    assert resp["node_run_id"] == "nr-h1"
    assert [t["turn_index"] for t in resp["turns"]] == [0, 1]
    assert resp["turns"][0]["prompt"] == "Confirm the plan?"
    assert resp["turns"][0]["response"] == "Approved."
    assert resp["turns"][1]["prompt"] == "Ready to finalise?"
    assert resp["turns"][1]["response"] == "Yes, accept."


async def test_hitl_history_open_turn_has_null_response(api, store, registry):
    """The currently-open turn replays its prompt with a null response."""
    record = registry.register("/ws", "pipeline.yaml")
    _seed_history_node_run(
        store,
        node_run_id="nr-h2",
        run_id="run-h2",
        node_id="review",
        status="hitl_needed",
    )
    item = HitLItem.new(
        record.id,
        "Awaiting your input.",
        run_id="run-h2",
        node_run_id="nr-h2",
        node_label="review",
        turn_index=0,
    )
    store.save_hitl_item(item)

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "hitl.history",
                "run_id": "run-h2",
                "node_id": "review",
            },
        )

    assert resp["type"] == "hitl.history"
    assert len(resp["turns"]) == 1
    assert resp["turns"][0]["prompt"] == "Awaiting your input."
    assert resp["turns"][0]["response"] is None


async def test_hitl_history_carries_the_open_review_turns_content_blocks(api, store, registry):
    """A review gate opened while already paused must still be answerable with
    approve/reject: its turn's structured `review` block travels with the history,
    while a plain text turn carries no `content_blocks` key at all."""
    record = registry.register("/ws", "pipeline.yaml")
    _seed_history_node_run(
        store, node_run_id="nr-h7", run_id="run-h7", node_id="gate", status="hitl_needed"
    )
    plain = HitLItem.new(
        record.id,
        "Any notes?",
        run_id="run-h7",
        node_run_id="nr-h7",
        node_label="gate",
        turn_index=0,
    )
    plain.status = HitLStatus.RESOLVED
    plain.response = "None."
    store.save_hitl_item(plain)
    review_block = {
        "type": "review",
        "producer_node_id": "draft_patch",
        "in_band_output": "patch v1",
        "out_of_band_paths": [],
    }
    review = HitLItem.new(
        record.id,
        "Review requested for the output of node 'draft_patch'",
        run_id="run-h7",
        node_run_id="nr-h7",
        node_label="gate",
        turn_index=1,
    )
    review.content_blocks = [review_block]
    store.save_hitl_item(review)

    async with await _connect(api) as ws:
        resp = await _send_recv(ws, {"type": "hitl.history", "run_id": "run-h7", "node_id": "gate"})

    assert "content_blocks" not in resp["turns"][0]
    assert resp["turns"][1]["content_blocks"] == [review_block]
    assert resp["turns"][1]["response"] is None


async def test_hitl_history_resolves_node_run_by_short_id(api, store, registry):
    """node_id may match the node_run short_id alias, not just the storage key."""
    record = registry.register("/ws", "pipeline.yaml")
    conn = store._require_open()
    conn.execute("PRAGMA foreign_keys = OFF")
    conn.execute(
        "INSERT INTO node_runs (id, run_id, node_id, short_id, status, start_timestamp) "
        "VALUES ('nr-h3', 'run-h3', 'uuid-storage-key', 'approve', 'complete', '2026-01-01Z')"
    )
    conn.commit()
    item = HitLItem.new(
        record.id,
        "Decision?",
        run_id="run-h3",
        node_run_id="nr-h3",
        node_label="approve",
        turn_index=0,
    )
    item.status = HitLStatus.RESOLVED
    item.response = "Done."
    store.save_hitl_item(item)

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "hitl.history",
                "run_id": "run-h3",
                "node_id": "approve",
            },
        )

    assert resp["node_run_id"] == "nr-h3"
    assert resp["turns"][0]["response"] == "Done."


async def test_hitl_history_resolves_latest_node_run_attempt(api, store, registry):
    """arch-002: a re-run node resolves to its newest attempt, not an arbitrary one.

    Two node-run attempts share the same DAG node id. The history query must
    pick the latest by `start_timestamp` (the explicit recency contract in
    `list_run_node_run_states`) regardless of insertion order, so `hitl.history`
    replays the newest attempt's conversation.
    """
    record = registry.register("/ws", "pipeline.yaml")
    conn = store._require_open()
    conn.execute("PRAGMA foreign_keys = OFF")
    # Insert the NEWER attempt first so insertion order does NOT coincide with
    # recency order — a query relying on implicit scan order would pick wrong.
    conn.execute(
        "INSERT INTO node_runs (id, run_id, node_id, status, start_timestamp) "
        "VALUES ('nr-new', 'run-h4', 'retry', 'hitl_needed', '2026-01-02T00:00:00Z')"
    )
    conn.execute(
        "INSERT INTO node_runs (id, run_id, node_id, status, start_timestamp) "
        "VALUES ('nr-old', 'run-h4', 'retry', 'complete', '2026-01-01T00:00:00Z')"
    )
    conn.commit()
    old_turn = HitLItem.new(
        record.id,
        "First attempt prompt.",
        run_id="run-h4",
        node_run_id="nr-old",
        node_label="retry",
        turn_index=0,
    )
    old_turn.status = HitLStatus.RESOLVED
    old_turn.response = "First attempt reply."
    store.save_hitl_item(old_turn)
    new_turn = HitLItem.new(
        record.id,
        "Second attempt prompt.",
        run_id="run-h4",
        node_run_id="nr-new",
        node_label="retry",
        turn_index=0,
    )
    store.save_hitl_item(new_turn)

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "hitl.history",
                "run_id": "run-h4",
                "node_id": "retry",
            },
        )

    assert resp["node_run_id"] == "nr-new"
    assert len(resp["turns"]) == 1
    assert resp["turns"][0]["prompt"] == "Second attempt prompt."
    assert resp["turns"][0]["response"] is None


async def test_hitl_history_ignores_node_runs_from_inside_a_subpipeline(api, store, registry):
    """bug-010: a node id colliding across the subpipeline boundary must not
    misroute a per-node action onto the sub-run's node run.

    A subpipeline's node runs are recorded under the INVOKING run's id, so the
    "latest attempt wins" recency rule alone resolves a parent node id onto the
    sub-run's row whenever the two sides share a node id. The row's
    `variable_scope` is what distinguishes them: the parent's own nodes carry
    the bare run id (or NULL for legacy rows), a subpipeline's carry the
    invocation-qualified namespace.
    """
    record = registry.register("/ws", "pipeline.yaml")
    conn = store._require_open()
    conn.execute("PRAGMA foreign_keys = OFF")
    # The sub-run's row is NEWER, so recency alone would pick it.
    conn.execute(
        "INSERT INTO node_runs "
        "(id, run_id, node_id, status, start_timestamp, variable_scope) "
        "VALUES ('nr-sub', 'run-h5', 'check', 'failed', '2026-01-02T00:00:00Z', "
        "'run-h5/sub')"
    )
    conn.execute(
        "INSERT INTO node_runs "
        "(id, run_id, node_id, status, start_timestamp, variable_scope) "
        "VALUES ('nr-parent', 'run-h5', 'check', 'hitl_needed', "
        "'2026-01-01T00:00:00Z', 'run-h5')"
    )
    conn.commit()
    parent_turn = HitLItem.new(
        record.id,
        "Parent node prompt.",
        run_id="run-h5",
        node_run_id="nr-parent",
        node_label="check",
        turn_index=0,
    )
    store.save_hitl_item(parent_turn)

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "hitl.history",
                "run_id": "run-h5",
                "node_id": "check",
            },
        )

    assert resp["node_run_id"] == "nr-parent"
    assert resp["turns"][0]["prompt"] == "Parent node prompt."


async def test_hitl_history_resolves_a_node_that_only_ran_inside_a_subpipeline(
    api, store, registry
):
    """bug-013: the scope filter is a PREFERENCE, not an exclusion.

    A HITL/agent node inside a subpipeline has exactly one node run and it is
    invocation-scoped. Applying `belongs_to_run_scope` unconditionally drops it,
    so `hitl.history` resolves nothing and returns an empty conversation for a
    thread the chat drawer legitimately lists (bug-013 regression of bug-010).
    """
    record = registry.register("/ws", "pipeline.yaml")
    conn = store._require_open()
    conn.execute("PRAGMA foreign_keys = OFF")
    conn.execute(
        "INSERT INTO node_runs "
        "(id, run_id, node_id, status, start_timestamp, variable_scope) "
        "VALUES ('nr-inner', 'run-h6', 'inner_ask', 'hitl_needed', "
        "'2026-01-01T00:00:00Z', 'run-h6/sub')"
    )
    conn.commit()
    inner_turn = HitLItem.new(
        record.id,
        "Inner node prompt.",
        run_id="run-h6",
        node_run_id="nr-inner",
        node_label="inner_ask",
        turn_index=0,
    )
    store.save_hitl_item(inner_turn)
    _seed_output_chunks(store._db_path, "run-h6", "nr-inner", ["inner stdout\n"])

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "hitl.history",
                "run_id": "run-h6",
                "node_id": "inner_ask",
            },
        )

    assert resp["node_run_id"] == "nr-inner"
    assert resp["turns"][0]["prompt"] == "Inner node prompt."
    assert [c["content"] for c in resp["output_chunks"]] == ["inner stdout\n"]


async def test_hitl_history_variable_scope_selects_that_scopes_node_run(api, store, registry):
    """REQ-UI-113 AC-002: with `variable_scope` the thread of a node inside a
    sub-pipeline resolves that exact scope's row, even when the parent has a
    colliding node id and another sub-scope (a fan-out sibling) is newer."""
    record = registry.register("/ws", "pipeline.yaml")
    conn = store._require_open()
    conn.execute("PRAGMA foreign_keys = OFF")
    for row_id, scope, start in (
        ("nr-p", "run-h8", "2026-01-01T00:00:00Z"),
        ("nr-a", "run-h8/sub#1", "2026-01-02T00:00:00Z"),
        ("nr-b", "run-h8/sub#2", "2026-01-03T00:00:00Z"),
    ):
        conn.execute(
            "INSERT INTO node_runs "
            "(id, run_id, node_id, status, start_timestamp, variable_scope) "
            "VALUES (?, 'run-h8', 'ask', 'hitl_needed', ?, ?)",
            (row_id, start, scope),
        )
    conn.commit()
    for row_id in ("nr-p", "nr-a", "nr-b"):
        store.save_hitl_item(
            HitLItem.new(
                record.id,
                f"prompt {row_id}",
                run_id="run-h8",
                node_run_id=row_id,
                node_label="ask",
                turn_index=0,
            )
        )

    async with await _connect(api) as ws:
        scoped = await _send_recv(
            ws,
            {
                "type": "hitl.history",
                "run_id": "run-h8",
                "node_id": "ask",
                "variable_scope": "run-h8/sub#1",
            },
        )
        top = await _send_recv(
            ws,
            {
                "type": "hitl.history",
                "run_id": "run-h8",
                "node_id": "ask",
                "variable_scope": "run-h8",
            },
        )
        unknown = await _send_recv(
            ws,
            {
                "type": "hitl.history",
                "run_id": "run-h8",
                "node_id": "ask",
                "variable_scope": "run-h8/nope",
            },
        )

    assert scoped["node_run_id"] == "nr-a"
    assert scoped["turns"][0]["prompt"] == "prompt nr-a"
    assert top["node_run_id"] == "nr-p"
    assert unknown["node_run_id"] is None
    assert unknown["turns"] == []


async def test_hitl_history_prefers_the_parent_row_over_a_colliding_sub_row(api, store, registry):
    """bug-013: both halves of the rule pinned together.

    With a parent row AND a sub-scoped row sharing a node id, the parent's row
    wins (bug-010). With only the sub-scoped row, the sub-run's row resolves
    (bug-013). One test so a future change cannot satisfy one half by breaking
    the other.
    """
    record = registry.register("/ws", "pipeline.yaml")
    conn = store._require_open()
    conn.execute("PRAGMA foreign_keys = OFF")
    # `both` collides across the boundary; `only_sub` exists on the sub side only.
    conn.execute(
        "INSERT INTO node_runs "
        "(id, run_id, node_id, status, start_timestamp, variable_scope) "
        "VALUES ('nr-both-sub', 'run-h7', 'both', 'failed', "
        "'2026-01-02T00:00:00Z', 'run-h7/sub')"
    )
    conn.execute(
        "INSERT INTO node_runs "
        "(id, run_id, node_id, status, start_timestamp, variable_scope) "
        "VALUES ('nr-both-parent', 'run-h7', 'both', 'hitl_needed', "
        "'2026-01-01T00:00:00Z', 'run-h7')"
    )
    conn.execute(
        "INSERT INTO node_runs "
        "(id, run_id, node_id, status, start_timestamp, variable_scope) "
        "VALUES ('nr-only-sub', 'run-h7', 'only_sub', 'hitl_needed', "
        "'2026-01-03T00:00:00Z', 'run-h7/sub')"
    )
    conn.commit()
    store.save_hitl_item(
        HitLItem.new(
            record.id,
            "Parent side.",
            run_id="run-h7",
            node_run_id="nr-both-parent",
            node_label="both",
            turn_index=0,
        )
    )
    store.save_hitl_item(
        HitLItem.new(
            record.id,
            "Sub side only.",
            run_id="run-h7",
            node_run_id="nr-only-sub",
            node_label="only_sub",
            turn_index=0,
        )
    )

    async with await _connect(api) as ws:
        colliding = await _send_recv(
            ws,
            {
                "type": "hitl.history",
                "run_id": "run-h7",
                "node_id": "both",
            },
        )
        sub_only = await _send_recv(
            ws,
            {
                "type": "hitl.history",
                "run_id": "run-h7",
                "node_id": "only_sub",
            },
        )

    assert colliding["node_run_id"] == "nr-both-parent"
    assert colliding["turns"][0]["prompt"] == "Parent side."
    assert sub_only["node_run_id"] == "nr-only-sub"
    assert sub_only["turns"][0]["prompt"] == "Sub side only."


async def test_hitl_history_unknown_node_returns_empty_turns(api):
    """A node that never produced a HITL turn yields an empty (not error) history."""
    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "hitl.history",
                "run_id": "no-run",
                "node_id": "no-node",
            },
        )

    assert resp["type"] == "hitl.history"
    assert resp["node_run_id"] is None
    assert resp["turns"] == []
    assert resp["output_chunks"] == []


async def test_hitl_history_replays_persisted_output_chunks_in_seq_order(api, store):
    """bug-010: the history response replays the node run's persisted agent
    output stream (REQ-PIPELINE-058) in seq order, so a thread reopened on a
    terminal streaming node seeds the full transcript — not an empty panel.
    """
    _seed_history_node_run(store, node_run_id="nr-h5", run_id="run-h5", node_id="stream")
    _seed_output_chunks(
        store._db_path,
        "run-h5",
        "nr-h5",
        ["[thinking] planning the narration\n", "step one\n", "step two\n"],
    )

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "hitl.history",
                "run_id": "run-h5",
                "node_id": "stream",
            },
        )

    assert resp["type"] == "hitl.history"
    assert resp["node_run_id"] == "nr-h5"
    assert resp["turns"] == []
    assert [c["seq"] for c in resp["output_chunks"]] == [0, 1, 2]
    assert [c["content"] for c in resp["output_chunks"]] == [
        "[thinking] planning the narration\n",
        "step one\n",
        "step two\n",
    ]
    assert all(c["stream"] == "stdout" for c in resp["output_chunks"])


async def test_hitl_history_output_chunks_scoped_to_latest_node_run(api, store):
    """A re-run node replays only its newest attempt's stream, matching the
    node-run resolution the turns already use.
    """
    conn = store._require_open()
    conn.execute("PRAGMA foreign_keys = OFF")
    conn.execute(
        "INSERT INTO node_runs (id, run_id, node_id, status, start_timestamp) "
        "VALUES ('nr-h6-new', 'run-h6', 'retry', 'complete', '2026-01-02T00:00:00Z')"
    )
    conn.execute(
        "INSERT INTO node_runs (id, run_id, node_id, status, start_timestamp) "
        "VALUES ('nr-h6-old', 'run-h6', 'retry', 'failed', '2026-01-01T00:00:00Z')"
    )
    conn.commit()
    _seed_output_chunks(store._db_path, "run-h6", "nr-h6-old", ["old attempt output"])
    _seed_output_chunks(store._db_path, "run-h6", "nr-h6-new", ["new attempt output"])

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "hitl.history",
                "run_id": "run-h6",
                "node_id": "retry",
            },
        )

    assert resp["node_run_id"] == "nr-h6-new"
    assert [c["content"] for c in resp["output_chunks"]] == ["new attempt output"]


async def test_hitl_history_missing_run_id_returns_error(api):
    async with await _connect(api) as ws:
        resp = await _send_recv(ws, {"type": "hitl.history", "node_id": "n"})

    assert resp["type"] == "error"
    assert resp["code"] == "missing_field"
    assert resp["field"] == "run_id"


async def test_hitl_history_missing_node_id_returns_error(api):
    async with await _connect(api) as ws:
        resp = await _send_recv(ws, {"type": "hitl.history", "run_id": "r"})

    assert resp["type"] == "error"
    assert resp["code"] == "missing_field"
    assert resp["field"] == "node_id"


# REQ-SERVER-021: hitl.respond.accept tests
# ---------------------------------------------------------------------------


async def test_hitl_respond_accept_resolves_item(api, store, registry):
    record = registry.register("/ws", "pipeline.yaml")
    item = HitLItem.new(
        record.id,
        "Continue?",
        run_id="run-3",
        node_run_id="nr-3",
        node_label="gate",
    )
    store.save_hitl_item(item)

    conn = store._require_open()
    conn.execute("PRAGMA foreign_keys = OFF")
    conn.execute(
        "INSERT INTO node_runs (id, run_id, node_id, status, start_timestamp) "
        "VALUES ('nr-3', 'run-3', 'gate', 'hitl_needed', '2026-01-01Z')"
    )
    conn.commit()

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "hitl.respond.accept",
                "run_id": "run-3",
                "node_run_id": "nr-3",
                "turn_index": 0,
            },
        )

    assert resp["type"] == "hitl.respond.accept_ok"
    assert resp["run_id"] == "run-3"
    assert resp["node_run_id"] == "nr-3"

    updated = store.get_hitl_item_by_node_run("run-3", "nr-3")
    assert updated.status == HitLStatus.RESOLVED

    row = conn.execute("SELECT status FROM node_runs WHERE id = 'nr-3'").fetchone()
    assert row["status"] == "running"


async def test_hitl_respond_accept_rejects_non_owner_agent_thread_write(api, store, registry):
    """REQ-SERVER-013 AC-001/AC-004: accept is an agent-thread write, gated by the
    same enforcement as hitl.respond.message. A non-owner caller (here forced by
    flipping the localhost-trust seam off, with no owner_subject configured) is
    rejected with the shared not_authorized envelope and the turn stays open."""
    record = registry.register("/ws", "pipeline.yaml")
    item = HitLItem.new(
        record.id,
        "Continue?",
        run_id="run-nonowner",
        node_run_id="nr-nonowner",
        node_label="gate",
    )
    store.save_hitl_item(item)

    # Force every connection to be treated as non-localhost so ownership is
    # decided by owner_subject (unset on this fixture) → caller is a non-owner.
    treat_as_remote_accounts(api, "test@example.com")

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "hitl.respond.accept",
                "run_id": "run-nonowner",
                "node_run_id": "nr-nonowner",
                "turn_index": 0,
            },
        )

    assert resp["type"] == "error"
    assert resp["code"] == "not_authorized"

    # The turn must NOT have been resolved by the rejected accept.
    unchanged = store.get_hitl_item_by_node_run("run-nonowner", "nr-nonowner")
    assert unchanged.status != HitLStatus.RESOLVED


async def test_hitl_respond_accept_already_resolved_returns_error(api, store, registry):
    record = registry.register("/ws", "pipeline.yaml")
    item = HitLItem.new(
        record.id,
        "Already done.",
        run_id="run-4",
        node_run_id="nr-4",
        node_label="gate",
    )
    item.status = HitLStatus.RESOLVED
    store.save_hitl_item(item)

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "hitl.respond.accept",
                "run_id": "run-4",
                "node_run_id": "nr-4",
                "turn_index": 0,
            },
        )

    assert resp["type"] == "error"
    assert resp["code"] == "already_resolved"


async def test_hitl_respond_accept_refuses_an_answer_to_an_ended_run(
    api, store, registry, run_monitor
):
    record = registry.register("/ws", "pipeline.yaml")
    branch = run_monitor.get_or_create_branch(record.id, "main")
    snapshot_id = run_monitor.save_dag_snapshot(record.id, [], [])
    run = run_monitor.create_run(
        pipeline_id=record.id,
        branch_id=branch["id"],
        trigger_source="api",
        dag_snapshot_id=snapshot_id,
    )
    run_monitor.transition_run(run["id"], "running")
    run_monitor.transition_run(run["id"], "failed", failure_reason="boom")
    store.save_hitl_item(
        HitLItem.new(record.id, "Which?", run_id=run["id"], node_run_id="nr-5", node_label="ask")
    )

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "hitl.respond.accept",
                "run_id": run["id"],
                "node_run_id": "nr-5",
                "turn_index": 0,
            },
        )

    assert resp["code"] == "run_ended"
    assert store.get_hitl_item_by_node_run(run["id"], "nr-5").status != HitLStatus.RESOLVED


async def test_hitl_respond_accept_unknown_item_returns_structured_error(api):
    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "hitl.respond.accept",
                "run_id": "no-run",
                "node_run_id": "no-nr",
                "turn_index": 0,
            },
        )

    assert resp["type"] == "error"
    assert resp["code"] == "not_found"


async def test_hitl_respond_accept_missing_field_returns_error(api):
    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "hitl.respond.accept",
                "run_id": "run-x",
            },
        )

    assert resp["type"] == "error"
    assert resp["code"] == "missing_field"
    assert resp["field"] == "node_run_id"


@pytest.mark.usefixtures("manual_state_poll")
async def test_hitl_respond_accept_emits_state_transition_push_to_run_subscribers(
    api, store, registry, run_monitor
):
    record = registry.register("/ws", "pipeline.yaml")
    item = HitLItem.new(
        record.id,
        "Gate decision",
        run_id="run-sub",
        node_run_id="nr-sub",
        node_label="gate",
    )
    store.save_hitl_item(item)

    conn = store._require_open()
    conn.execute("PRAGMA foreign_keys = OFF")
    conn.execute(
        "INSERT INTO node_runs (id, run_id, node_id, status, start_timestamp) "
        "VALUES ('nr-sub', 'run-sub', 'gate', 'hitl_needed', '2026-01-01Z')"
    )
    conn.commit()

    async with await _connect(api) as ws_caller, await _connect(api) as ws_sub:
        await _send_recv(
            ws_sub,
            {
                "type": "runs.subscribe",
                "scope": "run",
                "scope_id": "run-sub",
            },
        )
        # Drain the subscribe-time replay (node state + hitl.pending). The
        # hitl.pending frame is the last replay event, so receiving it confirms
        # the replayed node_run_state_changed has been consumed and the next
        # node event is the live transition under test.
        replayed = await _recv_until(ws_sub, "hitl.pending")
        assert replayed["type"] == "hitl.pending"

        resp = await _send_recv(
            ws_caller,
            {
                "type": "hitl.respond.accept",
                "run_id": "run-sub",
                "node_run_id": "nr-sub",
                "turn_index": 0,
            },
        )
        assert resp["type"] == "hitl.respond.accept_ok"

        push = await _recv_until(ws_sub, "node_run_state_changed")

    assert push["type"] == "node_run_state_changed"
    assert push["run_id"] == "run-sub"
    assert push["node_run_id"] == "nr-sub"
    assert push["status"] == "running"
    assert push["node_id"] == "gate"
    assert push["node_name"] == "gate"


# REQ-PIPELINE-051: hitl.review.decide tests
# ---------------------------------------------------------------------------


def _review_item(record_id: str, run_id: str, node_run_id: str) -> HitLItem:
    """Build a review-node HITL item carrying the review content block."""
    return HitLItem.new(
        record_id,
        "Review requested for the output of node 'producer'",
        run_id=run_id,
        node_run_id=node_run_id,
        node_label="gate",
        content_blocks=[
            {
                "type": "review",
                "producer_node_id": "producer",
                "in_band_output": "draft-v1",
                "out_of_band_paths": [],
            }
        ],
    )


def _insert_node_run(store, node_run_id: str, run_id: str) -> None:
    conn = store._require_open()
    conn.execute("PRAGMA foreign_keys = OFF")
    conn.execute(
        "INSERT INTO node_runs (id, run_id, node_id, status, start_timestamp) "
        "VALUES (?, ?, 'gate', 'hitl_needed', '2026-01-01Z')",
        (node_run_id, run_id),
    )
    conn.commit()


async def test_hitl_review_decide_approve_resolves_item(api, store, registry):
    record = registry.register("/ws", "pipeline.yaml")
    store.save_hitl_item(_review_item(record.id, "run-rev-1", "nr-rev-1"))
    _insert_node_run(store, "nr-rev-1", "run-rev-1")

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "hitl.review.decide",
                "run_id": "run-rev-1",
                "node_run_id": "nr-rev-1",
                "decision": "approved",
            },
        )

    assert resp["type"] == "hitl.review.decide_ok"
    assert resp["decision"] == "approved"

    updated = store.get_hitl_item_by_node_run("run-rev-1", "nr-rev-1")
    assert updated.status == HitLStatus.RESOLVED
    assert json.loads(updated.response) == {"decision": "approved", "feedback": None}


async def test_hitl_review_decide_reject_with_feedback_resolves_item(api, store, registry):
    record = registry.register("/ws", "pipeline.yaml")
    store.save_hitl_item(_review_item(record.id, "run-rev-2", "nr-rev-2"))
    _insert_node_run(store, "nr-rev-2", "run-rev-2")

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "hitl.review.decide",
                "run_id": "run-rev-2",
                "node_run_id": "nr-rev-2",
                "decision": "rejected",
                "feedback": "please shorten the summary",
            },
        )

    assert resp["type"] == "hitl.review.decide_ok"
    assert resp["decision"] == "rejected"

    updated = store.get_hitl_item_by_node_run("run-rev-2", "nr-rev-2")
    assert updated.status == HitLStatus.RESOLVED
    assert json.loads(updated.response) == {
        "decision": "rejected",
        "feedback": "please shorten the summary",
    }


async def test_hitl_review_decide_reject_without_feedback_returns_error(api, store, registry):
    """AC-004: rejection feedback is the input the re-run producer receives —
    a reject decision carrying none is refused rather than silently accepted."""
    record = registry.register("/ws", "pipeline.yaml")
    store.save_hitl_item(_review_item(record.id, "run-rev-3", "nr-rev-3"))
    _insert_node_run(store, "nr-rev-3", "run-rev-3")

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "hitl.review.decide",
                "run_id": "run-rev-3",
                "node_run_id": "nr-rev-3",
                "decision": "rejected",
            },
        )

    assert resp["type"] == "error"
    assert resp["code"] == "missing_field"
    assert resp["field"] == "feedback"

    unchanged = store.get_hitl_item_by_node_run("run-rev-3", "nr-rev-3")
    assert unchanged.status == HitLStatus.PENDING


async def test_hitl_review_decide_invalid_decision_returns_error(api, store, registry):
    record = registry.register("/ws", "pipeline.yaml")
    store.save_hitl_item(_review_item(record.id, "run-rev-4", "nr-rev-4"))
    _insert_node_run(store, "nr-rev-4", "run-rev-4")

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "hitl.review.decide",
                "run_id": "run-rev-4",
                "node_run_id": "nr-rev-4",
                "decision": "maybe",
            },
        )

    assert resp["type"] == "error"
    assert resp["code"] == "invalid_field"
    assert resp["field"] == "decision"


async def test_hitl_review_decide_rejects_non_review_item(api, store, registry):
    """AC-006: hitl.review.decide only applies to a review-node item — a plain
    agent-dialogue turn (no review content block) must go through
    hitl.respond.accept instead, keeping the two decision surfaces distinct."""
    record = registry.register("/ws", "pipeline.yaml")
    item = HitLItem.new(
        record.id,
        "Continue?",
        run_id="run-rev-5",
        node_run_id="nr-rev-5",
        node_label="gate",
    )
    store.save_hitl_item(item)
    _insert_node_run(store, "nr-rev-5", "run-rev-5")

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "hitl.review.decide",
                "run_id": "run-rev-5",
                "node_run_id": "nr-rev-5",
                "decision": "approved",
            },
        )

    assert resp["type"] == "error"
    assert resp["code"] == "not_a_review_item"


async def test_hitl_review_decide_already_resolved_returns_error(api, store, registry):
    record = registry.register("/ws", "pipeline.yaml")
    item = _review_item(record.id, "run-rev-6", "nr-rev-6")
    item.status = HitLStatus.RESOLVED
    store.save_hitl_item(item)
    _insert_node_run(store, "nr-rev-6", "run-rev-6")

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "hitl.review.decide",
                "run_id": "run-rev-6",
                "node_run_id": "nr-rev-6",
                "decision": "approved",
            },
        )

    assert resp["type"] == "error"
    assert resp["code"] == "already_resolved"


# REQ-SERVER-041: edited approval


_EDIT_SCHEMA = {
    "score": {"type": "number", "required": True},
    "verdict": {"type": "enum", "values": ["ok", "no"], "required": False},
}


def _typed_review_item(record_id: str, run_id: str, node_run_id: str) -> HitLItem:
    """A review item whose producer declares a typed output schema."""
    item = _review_item(record_id, run_id, node_run_id)
    item.content_blocks[0].update(
        {
            "in_band_output": json.dumps({"score": 1}),
            "in_band": True,
            "output_schema": _EDIT_SCHEMA,
        }
    )
    return item


async def _decide(api, run_id: str, node_run_id: str, **fields) -> dict:
    async with await _connect(api) as ws:
        return await _send_recv(
            ws,
            {
                "type": "hitl.review.decide",
                "run_id": run_id,
                "node_run_id": node_run_id,
                **fields,
            },
        )


async def test_hitl_review_decide_typed_edited_approval_records_edit(api, store, registry):
    record = registry.register("/ws", "pipeline.yaml")
    store.save_hitl_item(_typed_review_item(record.id, "run-edit-1", "nr-edit-1"))
    _insert_node_run(store, "nr-edit-1", "run-edit-1")

    resp = await _decide(
        api,
        "run-edit-1",
        "nr-edit-1",
        decision="approved",
        edited_output={"score": 7, "verdict": "ok"},
    )

    assert resp["type"] == "hitl.review.decide_ok"
    updated = store.get_hitl_item_by_node_run("run-edit-1", "nr-edit-1")
    assert updated.status == HitLStatus.RESOLVED
    recorded = json.loads(updated.response)
    assert recorded["decision"] == "approved"
    assert recorded["edited"] is True
    assert recorded["original_output"] == json.dumps({"score": 1})
    assert recorded["edited_output"] == {"score": 7, "verdict": "ok"}
    assert recorded["deciding_identity"]["kind"] == "user"
    assert recorded["deciding_identity"]["id"]


async def test_hitl_review_decide_untyped_edited_approval_takes_a_string(api, store, registry):
    record = registry.register("/ws", "pipeline.yaml")
    store.save_hitl_item(_review_item(record.id, "run-edit-2", "nr-edit-2"))
    _insert_node_run(store, "nr-edit-2", "run-edit-2")

    resp = await _decide(
        api, "run-edit-2", "nr-edit-2", decision="approved", edited_output="my own text"
    )

    assert resp["type"] == "hitl.review.decide_ok"
    recorded = json.loads(store.get_hitl_item_by_node_run("run-edit-2", "nr-edit-2").response)
    assert recorded["edited"] is True
    assert recorded["original_output"] == "draft-v1"
    assert recorded["edited_output"] == "my own text"


@pytest.mark.parametrize(
    ("edited_output", "field"),
    [
        ({"score": "high"}, "edited_output.score"),
        ({"verdict": "ok"}, "edited_output.score"),
        ({"score": 1, "extra": True}, "edited_output.extra"),
        ({"score": 1, "verdict": "maybe"}, "edited_output.verdict"),
        ("a string", "edited_output"),
    ],
)
async def test_hitl_review_decide_invalid_typed_edit_is_refused_and_item_stays_open(
    api, store, registry, edited_output, field
):
    record = registry.register("/ws", "pipeline.yaml")
    store.save_hitl_item(_typed_review_item(record.id, "run-edit-3", "nr-edit-3"))
    _insert_node_run(store, "nr-edit-3", "run-edit-3")

    resp = await _decide(
        api, "run-edit-3", "nr-edit-3", decision="approved", edited_output=edited_output
    )

    assert resp["type"] == "error"
    assert resp["code"] == "invalid_edited_output"
    assert resp["field"] == field
    item = store.get_hitl_item_by_node_run("run-edit-3", "nr-edit-3")
    assert item.status != HitLStatus.RESOLVED
    assert item.response is None
    node_status = (
        store._require_open()
        .execute("SELECT status FROM node_runs WHERE id = 'nr-edit-3'")
        .fetchone()[0]
    )
    assert node_status == "hitl_needed"


async def test_hitl_review_decide_untyped_edit_must_be_a_string(api, store, registry):
    record = registry.register("/ws", "pipeline.yaml")
    store.save_hitl_item(_review_item(record.id, "run-edit-4", "nr-edit-4"))
    _insert_node_run(store, "nr-edit-4", "run-edit-4")

    resp = await _decide(
        api, "run-edit-4", "nr-edit-4", decision="approved", edited_output={"a": 1}
    )

    assert resp["code"] == "invalid_edited_output"
    assert resp["field"] == "edited_output"
    assert store.get_hitl_item_by_node_run("run-edit-4", "nr-edit-4").status != HitLStatus.RESOLVED


async def test_hitl_review_decide_edit_with_rejection_is_refused(api, store, registry):
    record = registry.register("/ws", "pipeline.yaml")
    store.save_hitl_item(_review_item(record.id, "run-edit-5", "nr-edit-5"))
    _insert_node_run(store, "nr-edit-5", "run-edit-5")

    resp = await _decide(
        api,
        "run-edit-5",
        "nr-edit-5",
        decision="rejected",
        feedback="no",
        edited_output="text",
    )

    assert resp["type"] == "error"
    assert resp["code"] == "invalid_field"
    assert resp["field"] == "edited_output"
    assert store.get_hitl_item_by_node_run("run-edit-5", "nr-edit-5").status != HitLStatus.RESOLVED


async def test_hitl_review_decide_edit_for_producer_without_in_band_output_is_refused(
    api, store, registry
):
    record = registry.register("/ws", "pipeline.yaml")
    item = _review_item(record.id, "run-edit-6", "nr-edit-6")
    item.content_blocks[0].update({"in_band": False, "in_band_output": None})
    store.save_hitl_item(item)
    _insert_node_run(store, "nr-edit-6", "run-edit-6")

    resp = await _decide(api, "run-edit-6", "nr-edit-6", decision="approved", edited_output="text")

    assert resp["code"] == "invalid_field"
    assert resp["field"] == "edited_output"
    assert store.get_hitl_item_by_node_run("run-edit-6", "nr-edit-6").status != HitLStatus.RESOLVED


# REQ-PIPELINE-129: decision-form edit refusal

_FORM_SCHEMA = {"rows": {"type": "list", "required": True}}
_FORM_DECLARATION = {
    "rows": "rows",
    "label": "label",
    "context": "context",
    "choice": {"key": "decision", "choices": ["keep", "drop"]},
    "text_fields": ["note"],
}
_FORM_ROWS = [
    {"label": "Alpha", "context": "first", "decision": "keep", "note": ""},
    {"label": "Beta", "context": "second", "decision": "keep", "note": ""},
    {"label": "Gamma", "context": "third", "decision": "drop", "note": "n"},
]


def _form_review_item(record_id: str, run_id: str, node_run_id: str) -> HitLItem:
    """A review item whose producer declares a typed schema and a decision form."""
    item = _review_item(record_id, run_id, node_run_id)
    item.content_blocks[0].update(
        {
            "in_band_output": json.dumps({"rows": _FORM_ROWS}),
            "in_band": True,
            "output_schema": _FORM_SCHEMA,
            "decision_form": _FORM_DECLARATION,
        }
    )
    return item


def _edited_rows(mutate) -> dict:
    rows = json.loads(json.dumps(_FORM_ROWS))
    mutate(rows)
    return {"rows": rows}


def _edit_choice_and_note(rows: list) -> None:
    rows[1]["decision"] = "drop"
    rows[2]["note"] = "revised"


def _add_row(rows: list) -> None:
    rows.append({"label": "Delta", "context": "fourth", "decision": "keep", "note": ""})


def _swap_rows(rows: list) -> None:
    rows[0], rows[1] = rows[1], rows[0]


def _change_label(rows: list) -> None:
    rows[1]["label"] = "Renamed"


def _change_context(rows: list) -> None:
    rows[2]["context"] = "changed"


def _choice_outside_set(rows: list) -> None:
    rows[0]["decision"] = "maybe"


def _text_not_string(rows: list) -> None:
    rows[1]["note"] = 5


async def test_hitl_review_decide_form_edit_records_choice_and_text_changes(api, store, registry):
    record = registry.register("/ws", "pipeline.yaml")
    store.save_hitl_item(_form_review_item(record.id, "run-form-1", "nr-form-1"))
    _insert_node_run(store, "nr-form-1", "run-form-1")
    edit = _edited_rows(_edit_choice_and_note)

    resp = await _decide(api, "run-form-1", "nr-form-1", decision="approved", edited_output=edit)

    assert resp["type"] == "hitl.review.decide_ok"
    updated = store.get_hitl_item_by_node_run("run-form-1", "nr-form-1")
    assert updated.status == HitLStatus.RESOLVED
    assert json.loads(updated.response)["edited_output"] == edit


@pytest.mark.parametrize(
    ("mutate", "field"),
    [
        (_add_row, "edited_output.rows"),
        (lambda rows: rows.pop(), "edited_output.rows"),
        (_swap_rows, "edited_output.rows[0].label"),
        (_change_label, "edited_output.rows[1].label"),
        (_change_context, "edited_output.rows[2].context"),
        (_choice_outside_set, "edited_output.rows[0].decision"),
        (_text_not_string, "edited_output.rows[1].note"),
    ],
)
async def test_hitl_review_decide_form_breaking_edit_is_refused_and_item_stays_open(
    api, store, registry, mutate, field
):
    record = registry.register("/ws", "pipeline.yaml")
    store.save_hitl_item(_form_review_item(record.id, "run-form-2", "nr-form-2"))
    _insert_node_run(store, "nr-form-2", "run-form-2")

    resp = await _decide(
        api,
        "run-form-2",
        "nr-form-2",
        decision="approved",
        edited_output=_edited_rows(mutate),
    )

    assert resp["type"] == "error"
    assert resp["code"] == "invalid_edited_output"
    assert resp["field"] == field
    item = store.get_hitl_item_by_node_run("run-form-2", "nr-form-2")
    assert item.status != HitLStatus.RESOLVED
    assert item.response is None


async def test_hitl_review_decide_form_edit_with_unparseable_original_is_refused(
    api, store, registry
):
    record = registry.register("/ws", "pipeline.yaml")
    item = _form_review_item(record.id, "run-form-3", "nr-form-3")
    item.content_blocks[0]["in_band_output"] = "not json"
    store.save_hitl_item(item)
    _insert_node_run(store, "nr-form-3", "run-form-3")

    resp = await _decide(
        api,
        "run-form-3",
        "nr-form-3",
        decision="approved",
        edited_output=_edited_rows(_edit_choice_and_note),
    )

    assert resp["code"] == "invalid_edited_output"
    assert store.get_hitl_item_by_node_run("run-form-3", "nr-form-3").status != HitLStatus.RESOLVED


async def test_hitl_review_decide_form_edit_decodes_original_rows_stored_as_a_string(
    api, store, registry
):
    record = registry.register("/ws", "pipeline.yaml")
    item = _form_review_item(record.id, "run-form-4", "nr-form-4")
    item.content_blocks[0]["in_band_output"] = json.dumps({"rows": json.dumps(_FORM_ROWS)})
    store.save_hitl_item(item)
    _insert_node_run(store, "nr-form-4", "run-form-4")

    refused = await _decide(
        api,
        "run-form-4",
        "nr-form-4",
        decision="approved",
        edited_output=_edited_rows(_change_label),
    )
    accepted = await _decide(
        api,
        "run-form-4",
        "nr-form-4",
        decision="approved",
        edited_output=_edited_rows(_edit_choice_and_note),
    )

    assert refused["field"] == "edited_output.rows[1].label"
    assert accepted["type"] == "hitl.review.decide_ok"


async def test_hitl_review_decide_unknown_item_returns_error(api):
    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "hitl.review.decide",
                "run_id": "run-missing",
                "node_run_id": "nr-missing",
                "decision": "approved",
            },
        )

    assert resp["type"] == "error"
    assert resp["code"] == "not_found"


# REQ-SERVER-021: hitl.respond.message tests
# ---------------------------------------------------------------------------


@pytest.mark.usefixtures("manual_state_poll")
async def test_hitl_respond_message_keeps_node_paused(api, store, registry):
    record = registry.register("/ws", "pipeline.yaml")
    item = HitLItem.new(
        record.id,
        "What should I do?",
        run_id="run-msg-1",
        node_run_id="nr-msg-1",
        node_label="dialogue",
    )
    store.save_hitl_item(item)

    conn = store._require_open()
    conn.execute("PRAGMA foreign_keys = OFF")
    conn.execute(
        "INSERT INTO node_runs (id, run_id, node_id, status, start_timestamp) "
        "VALUES ('nr-msg-1', 'run-msg-1', 'dialogue', 'hitl_needed', '2026-01-01Z')"
    )
    conn.commit()

    async with await _connect(api) as ws, await _connect(api) as ws_sub:
        await _send_recv(
            ws_sub,
            {
                "type": "runs.subscribe",
                "scope": "run",
                "scope_id": "run-msg-1",
            },
        )
        # Drain the subscribe-time replay (node state + hitl.pending). The
        # hitl.pending frame is the last replay event.
        replayed = await _recv_until(ws_sub, "hitl.pending")
        assert replayed["type"] == "hitl.pending"

        resp = await _send_recv(
            ws,
            {
                "type": "hitl.respond.message",
                "run_id": "run-msg-1",
                "node_run_id": "nr-msg-1",
                "turn_index": 0,
                "response": "Please clarify option A.",
            },
        )

        # No node_run_state_changed broadcast must be emitted for a mid-dialogue
        # message — the node stays paused and no downstream unblocking occurs.
        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(ws_sub.recv(), timeout=0.2)

    assert resp["type"] == "hitl.respond.message_ok"
    assert resp["run_id"] == "run-msg-1"
    assert resp["node_run_id"] == "nr-msg-1"

    # Node run must remain in hitl_needed — not transitioned to running.
    row = conn.execute("SELECT status FROM node_runs WHERE id = 'nr-msg-1'").fetchone()
    assert row["status"] == "hitl_needed"

    # HITL item must remain unresolved.
    updated = store.get_hitl_item_by_node_run("run-msg-1", "nr-msg-1")
    assert updated.status == HitLStatus.PENDING


async def test_runs_pause_leaves_hitl_needed_node_and_item_untouched(
    api, run_monitor, store, project_registry, registry, tmp_path
):
    """REQ-SERVER-037 AC-004: `runs.pause` must not touch an open HITL turn.

    A node already in `hitl_needed` has no live subprocess to suspend from
    the run's point of view (task-02's `_suspend_running_nodes` only signals
    `running` rows) -- the turn and its item stay exactly as they were, and
    `hitl.get` / `hitl.respond.message` keep working normally while paused.
    """
    ws_dir = tmp_path / "ws-runpause-hitl"
    ws_dir.mkdir()
    project = project_registry.register("runpause-hitl-proj", str(ws_dir))
    pipeline = registry.register(str(ws_dir), "pipeline.yaml")
    seeded = _seed_run_data(store._db_path, pipeline.id, project.id)
    run_id = seeded["run_id"]

    item = HitLItem.new(
        pipeline.id,
        "Continue?",
        run_id=run_id,
        node_run_id="nr-runpause-hitl",
        node_label="gate",
    )
    store.save_hitl_item(item)
    conn = sqlite3.connect(store._db_path)
    conn.execute("PRAGMA foreign_keys = OFF")
    conn.execute(
        "INSERT INTO node_runs (id, run_id, node_id, status, start_timestamp) "
        "VALUES ('nr-runpause-hitl', ?, 'gate', 'hitl_needed', '2026-04-01T00:00:03Z')",
        (run_id,),
    )
    conn.commit()
    conn.close()

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "runs.pause",
                "run_id": run_id,
                "project_id": project.id,
            },
        )

    assert resp["type"] == "runs.pause_ok"
    assert resp["suspended_node_run_ids"] == []
    assert run_monitor.get_node_run("nr-runpause-hitl")["status"] == "hitl_needed"

    unchanged = store.get_hitl_item_by_node_run(run_id, "nr-runpause-hitl")
    assert unchanged.status == HitLStatus.PENDING


async def test_hitl_respond_accept_on_paused_run_suspends_node_instead_of_running(
    api, run_monitor, store, project_registry, registry, tmp_path
):
    """REQ-SERVER-037 AC-004: an accepted reply on a paused run is never
    rejected, but the node it targets is frozen (SIGSTOP) rather than
    continued -- it makes no progress until `runs.resume`."""
    ws_dir = tmp_path / "ws-hitl-accept-paused"
    ws_dir.mkdir()
    project = project_registry.register("hitl-accept-paused-proj", str(ws_dir))
    pipeline = registry.register(str(ws_dir), "pipeline.yaml")
    seeded = _seed_run_data(store._db_path, pipeline.id, project.id)
    run_id = seeded["run_id"]
    run_monitor.transition_run(run_id, "paused")

    item = HitLItem.new(
        pipeline.id,
        "Continue?",
        run_id=run_id,
        node_run_id="nr-hitl-accept-paused",
        node_label="gate",
    )
    store.save_hitl_item(item)

    proc = _spawn_sleeper()
    try:
        _seed_running_node_with_pid(
            store._db_path, "nr-hitl-accept-paused", run_id, "gate", proc.pid
        )
        run_monitor.update_node_run_status("nr-hitl-accept-paused", "hitl_needed")

        async with await _connect(api) as ws:
            resp = await _send_recv(
                ws,
                {
                    "type": "hitl.respond.accept",
                    "run_id": run_id,
                    "node_run_id": "nr-hitl-accept-paused",
                    "turn_index": 0,
                },
            )

        # The reply itself is accepted, not rejected, by a paused run.
        assert resp["type"] == "hitl.respond.accept_ok"
        updated = store.get_hitl_item_by_node_run(run_id, "nr-hitl-accept-paused")
        assert updated.status == HitLStatus.RESOLVED

        # The node is frozen rather than transitioned to `running`.
        assert run_monitor.get_node_run("nr-hitl-accept-paused")["status"] == "paused"
        _, status = os.waitpid(proc.pid, os.WUNTRACED)
        assert os.WIFSTOPPED(status)
        # No `paused_nodes` row: a run-paused node stays distinct from a
        # debug-paused one, exactly like `runs.pause`'s own suspension.
        assert run_monitor.get_paused_node_record("nr-hitl-accept-paused") is None

        # Resume continues it: task-02's resume sweep already covers every
        # `paused` node run with no `paused_nodes` row, including this one.
        api._runner._process_registry.register(run_id, proc)
        async with await _connect(api) as ws:
            resume_resp = await _send_recv(
                ws,
                {
                    "type": "runs.resume",
                    "run_id": run_id,
                    "project_id": project.id,
                },
            )

        assert resume_resp["type"] == "runs.resume_ok"
        assert resume_resp["resumed_node_run_ids"] == ["nr-hitl-accept-paused"]
        assert run_monitor.get_node_run("nr-hitl-accept-paused")["status"] == "running"
    finally:
        api._runner._process_registry.unregister(run_id)
        _reap_sleeper(proc)


async def test_hitl_respond_message_persists_to_agent_thread(api, store, registry):
    record = registry.register("/ws", "pipeline.yaml")
    item = HitLItem.new(
        record.id,
        "Draft ready.",
        run_id="run-msg-2",
        node_run_id="nr-msg-2",
        node_label="review",
    )
    store.save_hitl_item(item)

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "hitl.respond.message",
                "run_id": "run-msg-2",
                "node_run_id": "nr-msg-2",
                "turn_index": 0,
                "response": "Looks good, add one more detail.",
            },
        )

    assert resp["type"] == "hitl.respond.message_ok"

    # Message must appear in the agent thread for this pipeline+node.
    messages = store.list_node_messages(record.id, "review", ThreadType.AGENT)
    assert len(messages) == 1
    assert messages[0].content == "Looks good, add one more detail."
    assert messages[0].pipeline_id == record.id
    assert messages[0].node_label == "review"


async def test_hitl_respond_message_does_not_echo_user_text_as_prompt_chunk(api, store, registry):
    """bug-001: a mid-dialogue reply must NOT be echoed back as a hitl.get_chunk.

    The UI renders the human turn as its own reply bubble; echoing the reply
    into the open prompt buffer made the answer appear twice (inlined as a
    "You: …" line in the agent prompt block and again as the reply bubble).
    Only the message_ok ack is sent — no further frame follows it."""
    record = registry.register("/ws", "pipeline.yaml")
    item = HitLItem.new(
        record.id,
        "Describe the change.",
        run_id="run-echo",
        node_run_id="nr-echo",
        node_label="describe",
    )
    store.save_hitl_item(item)

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "hitl.respond.message",
                "run_id": "run-echo",
                "node_run_id": "nr-echo",
                "turn_index": 0,
                "response": "Add dark mode to the settings screen.",
            },
        )
        assert resp["type"] == "hitl.respond.message_ok"

        # No echo chunk (or any other frame) must follow the ack.
        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(ws.recv(), timeout=0.5)


async def test_hitl_respond_message_already_resolved_returns_error(api, store, registry):
    record = registry.register("/ws", "pipeline.yaml")
    item = HitLItem.new(
        record.id,
        "Done.",
        run_id="run-msg-3",
        node_run_id="nr-msg-3",
        node_label="gate",
    )
    item.status = HitLStatus.RESOLVED
    store.save_hitl_item(item)

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "hitl.respond.message",
                "run_id": "run-msg-3",
                "node_run_id": "nr-msg-3",
                "turn_index": 0,
                "response": "too late",
            },
        )

    assert resp["type"] == "error"
    assert resp["code"] == "already_resolved"


async def test_hitl_respond_message_unknown_item_returns_structured_error(api):
    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "hitl.respond.message",
                "run_id": "no-run",
                "node_run_id": "no-nr",
                "turn_index": 0,
                "response": "hello",
            },
        )

    assert resp["type"] == "error"
    assert resp["code"] == "not_found"


async def test_hitl_respond_message_missing_field_returns_error(api):
    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "hitl.respond.message",
                "run_id": "run-x",
                "node_run_id": "nr-x",
            },
        )

    assert resp["type"] == "error"
    assert resp["code"] == "missing_field"
    assert resp["field"] == "response"


async def test_hitl_respond_accept_after_multiple_mid_dialogue_exchanges(api, store, registry):
    """AC-005: accept after multiple mid-dialogue exchanges resolves item and transitions node."""
    record = registry.register("/ws", "pipeline.yaml")
    item = HitLItem.new(
        record.id,
        "Multi-turn dialogue prompt.",
        run_id="run-multi",
        node_run_id="nr-multi",
        node_label="chat",
    )
    store.save_hitl_item(item)

    conn = store._require_open()
    conn.execute("PRAGMA foreign_keys = OFF")
    conn.execute(
        "INSERT INTO node_runs (id, run_id, node_id, status, start_timestamp) "
        "VALUES ('nr-multi', 'run-multi', 'chat', 'hitl_needed', '2026-01-01Z')"
    )
    conn.commit()

    async with await _connect(api) as ws:
        for msg_text in ("First question?", "Follow-up detail.", "One more clarification."):
            resp = await _send_recv(
                ws,
                {
                    "type": "hitl.respond.message",
                    "run_id": "run-multi",
                    "node_run_id": "nr-multi",
                    "turn_index": 0,
                    "response": msg_text,
                },
            )
            assert resp["type"] == "hitl.respond.message_ok"
            # The ack is the only frame per message — the reply is no longer
            # echoed back as a prompt chunk (bug-001).

        # Node must still be paused after all mid-dialogue messages.
        row = conn.execute("SELECT status FROM node_runs WHERE id = 'nr-multi'").fetchone()
        assert row["status"] == "hitl_needed"

        # Finalising accept unblocks the node.
        resp = await _send_recv(
            ws,
            {
                "type": "hitl.respond.accept",
                "run_id": "run-multi",
                "node_run_id": "nr-multi",
                "turn_index": 0,
            },
        )
        assert resp["type"] == "hitl.respond.accept_ok"

    # All three mid-dialogue messages must be persisted in the agent thread.
    messages = store.list_node_messages(record.id, "chat", ThreadType.AGENT)
    assert len(messages) == 3

    # Item resolved, node transitioned.
    updated = store.get_hitl_item_by_node_run("run-multi", "nr-multi")
    assert updated.status == HitLStatus.RESOLVED

    row = conn.execute("SELECT status FROM node_runs WHERE id = 'nr-multi'").fetchone()
    assert row["status"] == "running"


async def test_unknown_hitl_respond_type_returns_structured_error(api):
    """AC-005: invalid/unknown signal → structured error without state mutation."""
    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "hitl.respond",
                "run_id": "run-x",
                "node_run_id": "nr-x",
                "response": "anything",
            },
        )

    assert resp["type"] == "error"


# ---------------------------------------------------------------------------
# REQ-SERVER-018: turn_index propagation tests (AC-001, AC-002, AC-005, AC-006)
# ---------------------------------------------------------------------------


async def test_hitl_get_exposes_turn_index_on_chunks(api, store, registry):
    """AC-001: hitl.get_chunk carries turn_index matching the stored item."""
    record = registry.register("/ws", "pipeline.yaml")
    item = HitLItem.new(
        record.id,
        "Review this output.",
        run_id="run-ti-1",
        node_run_id="nr-ti-1",
        node_label="gate",
        turn_index=0,
    )
    store.save_hitl_item(item)

    async with await _connect(api) as ws:
        await ws.send(
            json.dumps({"type": "hitl.get", "run_id": "run-ti-1", "node_run_id": "nr-ti-1"})
        )
        chunks = await _recv_hitl_chunks(ws)

    assert len(chunks) == 1
    assert chunks[0]["type"] == "hitl.get_chunk"
    assert chunks[0]["turn_index"] == 0
    assert chunks[0]["final"] is True


async def test_hitl_get_exposes_nonzero_turn_index(api, store, registry):
    """AC-001: hitl.get_chunk carries turn_index=1 for a second-turn item."""
    record = registry.register("/ws", "pipeline.yaml")
    resolved = HitLItem.new(
        record.id,
        "First prompt.",
        run_id="run-ti-2",
        node_run_id="nr-ti-2",
        node_label="gate",
        turn_index=0,
    )
    resolved.status = HitLStatus.RESOLVED
    store.save_hitl_item(resolved)

    second = HitLItem.new(
        record.id,
        "Second prompt.",
        run_id="run-ti-2",
        node_run_id="nr-ti-2",
        node_label="gate",
        turn_index=1,
    )
    store.save_hitl_item(second)

    async with await _connect(api) as ws:
        await ws.send(
            json.dumps({"type": "hitl.get", "run_id": "run-ti-2", "node_run_id": "nr-ti-2"})
        )
        chunks = await _recv_hitl_chunks(ws)

    assert chunks[0]["turn_index"] == 1


async def test_hitl_respond_accept_requires_turn_index(api):
    """AC-002: missing turn_index on hitl.respond.accept returns missing_field error."""
    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "hitl.respond.accept",
                "run_id": "run-x",
                "node_run_id": "nr-x",
            },
        )

    assert resp["type"] == "error"
    assert resp["code"] == "missing_field"
    assert resp["field"] == "turn_index"


async def test_hitl_respond_message_requires_turn_index(api):
    """AC-002: missing turn_index on hitl.respond.message returns missing_field error."""
    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "hitl.respond.message",
                "run_id": "run-x",
                "node_run_id": "nr-x",
                "response": "hello",
            },
        )

    assert resp["type"] == "error"
    assert resp["code"] == "missing_field"
    assert resp["field"] == "turn_index"


async def test_hitl_respond_accept_with_wrong_turn_index_returns_error(api, store, registry):
    """AC-002: turn_index mismatch on hitl.respond.accept is rejected with field=turn_index."""
    record = registry.register("/ws", "pipeline.yaml")
    item = HitLItem.new(
        record.id,
        "Gate?",
        run_id="run-bad-ti",
        node_run_id="nr-bad-ti",
        node_label="gate",
        turn_index=0,
    )
    store.save_hitl_item(item)

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "hitl.respond.accept",
                "run_id": "run-bad-ti",
                "node_run_id": "nr-bad-ti",
                "turn_index": 99,
            },
        )

    assert resp["type"] == "error"
    assert resp["code"] == "turn_index_mismatch"
    assert resp["field"] == "turn_index"

    # Item must remain pending — no state mutation on mismatch.
    not_resolved = store.get_hitl_item_by_node_run("run-bad-ti", "nr-bad-ti")
    assert not_resolved.status == HitLStatus.PENDING


async def test_hitl_respond_message_with_wrong_turn_index_returns_error(api, store, registry):
    """AC-002: turn_index mismatch on hitl.respond.message is rejected with field=turn_index."""
    record = registry.register("/ws", "pipeline.yaml")
    item = HitLItem.new(
        record.id,
        "Dialogue prompt.",
        run_id="run-bad-msg-ti",
        node_run_id="nr-bad-msg-ti",
        node_label="chat",
        turn_index=0,
    )
    store.save_hitl_item(item)

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "hitl.respond.message",
                "run_id": "run-bad-msg-ti",
                "node_run_id": "nr-bad-msg-ti",
                "turn_index": 5,
                "response": "some message",
            },
        )

    assert resp["type"] == "error"
    assert resp["code"] == "turn_index_mismatch"
    assert resp["field"] == "turn_index"


async def test_hitl_multi_turn_increments_turn_index(api, store, registry):
    """AC-001 / AC-002: second pending item for the same node-run has turn_index=1."""
    record = registry.register("/ws", "pipeline.yaml")

    resolved = HitLItem.new(
        record.id,
        "First turn prompt.",
        run_id="run-mt",
        node_run_id="nr-mt",
        node_label="chat",
        turn_index=0,
    )
    resolved.status = HitLStatus.RESOLVED
    store.save_hitl_item(resolved)

    pending = HitLItem.new(
        record.id,
        "Second turn prompt.",
        run_id="run-mt",
        node_run_id="nr-mt",
        node_label="chat",
        turn_index=1,
    )
    store.save_hitl_item(pending)

    conn = store._require_open()
    conn.execute("PRAGMA foreign_keys = OFF")
    conn.execute(
        "INSERT INTO node_runs (id, run_id, node_id, status, start_timestamp) "
        "VALUES ('nr-mt', 'run-mt', 'chat', 'hitl_needed', '2026-01-01Z')"
    )
    conn.commit()

    async with await _connect(api) as ws:
        await ws.send(json.dumps({"type": "hitl.get", "run_id": "run-mt", "node_run_id": "nr-mt"}))
        chunks = await _recv_hitl_chunks(ws)

    assert chunks[0]["turn_index"] == 1

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "hitl.respond.accept",
                "run_id": "run-mt",
                "node_run_id": "nr-mt",
                "turn_index": 1,
            },
        )
    assert resp["type"] == "hitl.respond.accept_ok"


async def test_hitl_pending_broadcast_includes_turn_index(api, store, registry):
    """AC-006: hitl.pending broadcast envelope includes turn_index from the hitl_items row."""
    record = registry.register("/ws", "pipeline.yaml")
    item = HitLItem.new(
        record.id,
        "Broadcast check.",
        run_id="run-bc",
        node_run_id="nr-bc",
        node_label="gate",
        turn_index=2,
    )
    store.save_hitl_item(item)

    broadcasts: list[dict] = []

    async def _on_items(items: list[HitLItem]) -> None:
        for it in items:
            broadcasts.append(
                {
                    "type": "hitl.pending",
                    "run_id": it.run_id,
                    "node_run_id": it.node_run_id,
                    "turn_index": it.turn_index,
                }
            )

    poller = HitLPoller(store, on_items=_on_items)
    await poller._poll_once()

    assert len(broadcasts) == 1
    assert broadcasts[0]["turn_index"] == 2


async def test_unknown_message_type(api):
    async with await _connect(api) as ws:
        resp = await _send_recv(ws, {"type": "not_a_real_type"})

    assert resp["type"] == "error"


# ---------------------------------------------------------------------------
# REQ-SERVER-022: HITL draft artifact read path
# ---------------------------------------------------------------------------


def _seed_node_run(
    store: SQLiteStateStore,
    *,
    pipeline_id: str,
    run_id: str,
    node_run_id: str,
    node_id: str = "hitl_gate",
) -> None:
    """Seed minimal runs / node_runs rows needed for ``node_run.draft.get``."""
    conn = store._require_open()
    conn.execute("PRAGMA foreign_keys = OFF")
    conn.execute(
        "INSERT INTO dag_snapshots (id, pipeline_id, nodes, edges, created_at) "
        "VALUES (?, ?, '[]', '[]', '2026-05-12T00:00:00Z')",
        (f"snap-{run_id}", pipeline_id),
    )
    conn.execute(
        "INSERT INTO branches (id, pipeline_id, branch_name, "
        "max_concurrent_runs, on_cap_reached, created_at) "
        "VALUES (?, ?, 'main', 1, 'queue', '2026-05-12T00:00:00Z')",
        (f"branch-{run_id}", pipeline_id),
    )
    conn.execute(
        "INSERT INTO runs (id, pipeline_id, branch_id, run_number, "
        "trigger_source, dag_snapshot_id, status, start_timestamp) "
        "VALUES (?, ?, ?, 1, 'api', ?, 'running', '2026-05-12T00:00:01Z')",
        (run_id, pipeline_id, f"branch-{run_id}", f"snap-{run_id}"),
    )
    conn.execute(
        "INSERT INTO node_runs (id, run_id, node_id, status, start_timestamp) "
        "VALUES (?, ?, ?, 'hitl_needed', '2026-05-12T00:00:02Z')",
        (node_run_id, run_id, node_id),
    )
    conn.commit()


async def test_node_run_draft_get_returns_empty_state_when_no_draft(
    api,
    store,
    registry,
    project_registry,
    tmp_path,
):
    workspace = tmp_path / "owned-ws"
    workspace.mkdir()
    project_registry.register(
        name="owned-ws",
        workspace_path=str(workspace),
        owner_id="test-user",
    )
    record = registry.register(str(workspace), "pipeline.yaml")
    _seed_node_run(store, pipeline_id=record.id, run_id="run-d1", node_run_id="nr-d1")

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "node_run.draft.get",
                "node_run_id": "nr-d1",
            },
        )

    assert resp == {
        "type": "node_run.draft",
        "node_run_id": "nr-d1",
        "draft": None,
    }


async def test_node_run_draft_get_returns_persisted_draft(
    api,
    store,
    registry,
    project_registry,
    tmp_path,
):
    workspace = tmp_path / "owned-ws"
    workspace.mkdir()
    project_registry.register(
        name="owned-ws",
        workspace_path=str(workspace),
        owner_id="test-user",
    )
    record = registry.register(str(workspace), "pipeline.yaml")
    _seed_node_run(store, pipeline_id=record.id, run_id="run-d2", node_run_id="nr-d2")

    draft = Draft.from_wire(
        "nr-d2",
        record.id,
        {
            "type": "variables",
            "variables": {"summary": "done", "next": "ship"},
        },
    )
    store.save_draft(draft)

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "node_run.draft.get",
                "node_run_id": "nr-d2",
            },
        )

    assert resp["type"] == "node_run.draft"
    assert resp["draft"] == {
        "type": "variables",
        "variables": {"summary": "done", "next": "ship"},
    }


async def test_node_run_draft_get_cross_user_is_forbidden(
    api,
    store,
    registry,
    project_registry,
    tmp_path,
    monkeypatch,
):
    workspace = tmp_path / "other-user-ws"
    workspace.mkdir()
    project_registry.register(
        name="other-user-ws",
        workspace_path=str(workspace),
        owner_id="some-other-user",
    )
    record = registry.register(str(workspace), "pipeline.yaml")
    _seed_node_run(store, pipeline_id=record.id, run_id="run-x", node_run_id="nr-x")

    draft = Draft.from_wire(
        "nr-x",
        record.id,
        {
            "type": "json_blob",
            "blob": {"secret": "yes"},
        },
    )
    store.save_draft(draft)

    async with await _connect(api) as ws:
        # From here on the caller is not a program of the operator, who may read every draft.
        monkeypatch.setattr(api, "_is_localhost_connection", lambda ws: False)
        resp = await _send_recv(
            ws,
            {
                "type": "node_run.draft.get",
                "node_run_id": "nr-x",
            },
        )

    assert resp["type"] == "error"
    assert resp["code"] == "forbidden"


async def test_node_run_draft_get_unknown_node_run_returns_not_found(api):
    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "node_run.draft.get",
                "node_run_id": "no-such-node-run",
            },
        )

    assert resp["type"] == "error"
    assert resp["code"] == "not_found"


async def test_node_run_draft_get_missing_field_returns_error(api):
    async with await _connect(api) as ws:
        resp = await _send_recv(ws, {"type": "node_run.draft.get"})

    assert resp["type"] == "error"
    assert resp["code"] == "missing_field"
    assert resp["field"] == "node_run_id"


async def test_broadcast_reaches_all_clients(api):
    received_1: list[dict] = []
    received_2: list[dict] = []

    async with await _connect(api) as ws1, await _connect(api) as ws2:
        # Give connections time to register
        await asyncio.sleep(0.05)
        await api.broadcast({"type": "test_push", "value": 42})

        received_1.append(json.loads(await asyncio.wait_for(ws1.recv(), timeout=1.0)))
        received_2.append(json.loads(await asyncio.wait_for(ws2.recv(), timeout=1.0)))

    assert received_1[0] == {"type": "test_push", "value": 42}
    assert received_2[0] == {"type": "test_push", "value": 42}


async def test_invalid_json_returns_error(api):
    async with await _connect(api) as ws:
        await ws.send("not json at all")
        resp = json.loads(await ws.recv())

    assert resp["type"] == "error"
    assert "JSON" in resp["message"]


# ---------------------------------------------------------------------------
# REQ-PLATFORM-009 AC-007 — list_installed_packs endpoint
# ---------------------------------------------------------------------------


def _deploy_fake_pack(
    workspace: Path,
    name: str,
    supported_version: str | None = None,
    version: str | None = None,
) -> None:
    pack_root = workspace / ".artalized" / "packs" / name
    pack_root.mkdir(parents=True)
    manifest = {"name": name}
    if version is not None:
        manifest["version"] = version
    if supported_version is not None:
        manifest["supported_artalized_version"] = supported_version
    (pack_root / "manifest.json").write_text(json.dumps(manifest))


async def test_list_installed_packs_reports_each_packs_own_version(api, tmp_path):
    """A workspace can answer which revision of a pack it holds."""
    workspace = tmp_path / "ws"
    _deploy_fake_pack(workspace, "alpha", "0.1.0", version="2.4.0")

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "list_installed_packs",
                "workspace": str(workspace),
            },
        )

    assert resp["packs"] == [
        {
            "name": "alpha",
            "version": "2.4.0",
            "supported_artalized_version": "0.1.0",
            "signature": {"status": "unsigned"},
            "provenance": "authored",
            "pipelines_shipped": 0,
            "pipelines_registered": 0,
            "state": "installed",
            "permissions": [],
            "usable": True,
        },
    ]


async def test_list_installed_packs_marks_a_vendored_pack(api, tmp_path):
    """REQ-PLATFORM-037 AC-004: a vendored pack is visibly marked, never
    indistinguishable from the pristine pack it was forked from."""
    workspace = tmp_path / "ws"
    _deploy_fake_pack(workspace, "alpha", "0.1.0", version="2.4.0")
    _deploy_fake_pack(workspace, "beta", "0.1.0", version="1.0.0")
    (workspace / ".artalized" / "pack-vendored.json").write_text(
        json.dumps(
            {
                "version": 1,
                "packs": {
                    "alpha": {
                        "source": "sha256:" + "a" * 64,
                        "vendored_at": "2026-01-01T00:00:00+00:00",
                    }
                },
            }
        )
    )

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "list_installed_packs",
                "workspace": str(workspace),
            },
        )

    by_name = {entry["name"]: entry for entry in resp["packs"]}
    assert by_name["alpha"]["vendored"] is True
    assert "vendored" not in by_name["beta"]


async def test_list_installed_packs_returns_installed_set(api, tmp_path):
    workspace = tmp_path / "ws"
    _deploy_fake_pack(workspace, "alpha", "0.1.0")
    _deploy_fake_pack(workspace, "beta", "0.2.0")

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "list_installed_packs",
                "workspace": str(workspace),
            },
        )

    assert resp["type"] == "installed_packs_list"
    assert resp["packs"] == [
        {
            "name": "alpha",
            "supported_artalized_version": "0.1.0",
            "signature": {"status": "unsigned"},
            "provenance": "authored",
            "pipelines_shipped": 0,
            "pipelines_registered": 0,
            "state": "installed",
            "permissions": [],
            "usable": True,
        },
        {
            "name": "beta",
            "supported_artalized_version": "0.2.0",
            "signature": {"status": "unsigned"},
            "provenance": "authored",
            "pipelines_shipped": 0,
            "pipelines_registered": 0,
            "state": "installed",
            "permissions": [],
            "usable": True,
        },
    ]


async def test_list_installed_packs_includes_platform_resolved_packs(api, tmp_path, monkeypatch):
    """REQ-PLATFORM-031: a first-party pack is usable without being installed.

    Omitting it would report a project whose packs plainly work as having none.
    """
    workspace = tmp_path / "ws"
    _deploy_fake_pack(workspace, "alpha", "0.1.0")
    pack_source = tmp_path / "platform" / "packs"
    (pack_source / "reference").mkdir(parents=True)
    (pack_source / "reference" / "manifest.json").write_text(
        json.dumps({"name": "reference", "supported_artalized_version": "0.3.0"})
    )
    monkeypatch.setenv(PACK_SOURCE_ENV_VAR, str(pack_source))

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "list_installed_packs",
                "workspace": str(workspace),
            },
        )

    assert resp["packs"] == [
        {
            "name": "alpha",
            "supported_artalized_version": "0.1.0",
            "signature": {"status": "unsigned"},
            "provenance": "authored",
            "pipelines_shipped": 0,
            "pipelines_registered": 0,
            "state": "installed",
            "permissions": [],
            "usable": True,
        },
        {
            "name": "reference",
            "supported_artalized_version": "0.3.0",
            "signature": {"status": "first_party"},
            "provenance": "first_party",
            "pipelines_shipped": 0,
            "pipelines_registered": 0,
            "state": "installed",
            "permissions": [],
            "usable": True,
        },
    ]


async def test_list_installed_packs_empty_workspace(api, tmp_path):
    empty = tmp_path / "empty_ws"
    empty.mkdir()

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "list_installed_packs",
                "workspace": str(empty),
            },
        )

    assert resp == {"type": "installed_packs_list", "packs": []}


async def test_list_installed_packs_missing_workspace_field(api):
    async with await _connect(api) as ws:
        resp = await _send_recv(ws, {"type": "list_installed_packs"})

    assert resp["type"] == "error"
    assert "workspace" in resp["message"]


# ---------------------------------------------------------------------------
# REQ-BUG-008 AC-001/AC-004 — per-pack registration state on installed_packs_list
# ---------------------------------------------------------------------------


def _deploy_pack_with_pipelines(workspace: Path, name: str, file_names: list[str]) -> None:
    """Deploy a pack's manifest and pipeline files without registering any of them.

    Models the exact defect this requirement fixes: a pack whose pipelines are
    resolvable on disk but never reached the registry, e.g. a first-party pack
    the platform ships (REQ-PLATFORM-031) before anything registers it.
    """
    pack_root = workspace / ".artalized" / "packs" / name
    pipelines_dir = pack_root / "pipelines"
    pipelines_dir.mkdir(parents=True)
    (pack_root / "manifest.json").write_text(json.dumps({"name": name}))
    for file_name in file_names:
        (pipelines_dir / file_name).write_text(
            _pack_pipeline_yaml(Path(file_name).stem, f"artalized/{name}")
        )


async def _find_pack_entry(ws, workspace: Path, name: str) -> dict:
    resp = await _send_recv(
        ws,
        {
            "type": "list_installed_packs",
            "workspace": str(workspace),
        },
    )
    return next(entry for entry in resp["packs"] if entry["name"] == name)


async def test_list_installed_packs_reports_unregistered_for_shipped_but_unregistered_pipelines(
    api, tmp_path
):
    """AC-001: a pack shipping pipelines with none registered is reported distinctly."""
    workspace = tmp_path / "ws"
    _deploy_pack_with_pipelines(workspace, "alpha", ["a.yaml", "b.yaml"])

    async with await _connect(api) as ws:
        entry = await _find_pack_entry(ws, workspace, "alpha")

    assert entry["pipelines_shipped"] == 2
    assert entry["pipelines_registered"] == 0
    assert entry["state"] == "unregistered"


async def test_list_installed_packs_reports_installed_once_pipelines_are_registered(api, tmp_path):
    """AC-001: registering a pack's pipelines flips it from unregistered to installed."""
    workspace = tmp_path / "ws"
    _deploy_pack_with_pipelines(workspace, "alpha", ["a.yaml", "b.yaml"])

    async with await _connect(api) as ws:
        for file_name in ("a.yaml", "b.yaml"):
            registered = await _send_recv(
                ws,
                {
                    "type": "register_pipeline",
                    "workspace": str(workspace),
                    "pipeline_config": _pack_config("alpha", file_name),
                },
            )
            assert registered["type"] == "pipeline_registered", registered

        entry = await _find_pack_entry(ws, workspace, "alpha")

    assert entry["pipelines_shipped"] == 2
    assert entry["pipelines_registered"] == 2
    assert entry["state"] == "installed"


async def test_list_installed_packs_does_not_count_a_retired_registration(api, tmp_path):
    """A retired registration left the observable pipeline list, so it must not
    count toward `pipelines_registered` -- the trap `list_by_config_prefix`'s
    docstring calls out (it returns retired rows by design)."""
    workspace = tmp_path / "ws"
    _deploy_pack_with_pipelines(workspace, "alpha", ["a.yaml"])

    async with await _connect(api) as ws:
        registered = await _send_recv(
            ws,
            {
                "type": "register_pipeline",
                "workspace": str(workspace),
                "pipeline_config": _pack_config("alpha", "a.yaml"),
            },
        )
        assert registered["type"] == "pipeline_registered", registered
        api._registry.set_retired(registered["pipeline_id"], True)

        entry = await _find_pack_entry(ws, workspace, "alpha")

    assert entry["pipelines_shipped"] == 1
    assert entry["pipelines_registered"] == 0
    assert entry["state"] == "unregistered"


async def test_list_installed_packs_reports_installed_for_a_pack_shipping_no_pipelines(
    api, tmp_path
):
    """A contract/node-only pack ships zero pipelines and stays installed -- it
    is legitimately usable, not the defect this requirement describes."""
    workspace = tmp_path / "ws"
    _deploy_fake_pack(workspace, "barren", "0.1.0")

    async with await _connect(api) as ws:
        entry = await _find_pack_entry(ws, workspace, "barren")

    assert entry["pipelines_shipped"] == 0
    assert entry["pipelines_registered"] == 0
    assert entry["state"] == "installed"


# ---------------------------------------------------------------------------
# REQ-PLATFORM-009 AC-008 — list_available_packs endpoint
# ---------------------------------------------------------------------------


def _make_source_pack(
    artalized_root: Path, name: str, supported_version: str | None = None
) -> None:
    pack_dir = artalized_root / "packs" / name
    pack_dir.mkdir(parents=True)
    manifest = {"name": name}
    if supported_version is not None:
        manifest["supported_artalized_version"] = supported_version
    (pack_dir / "manifest.json").write_text(json.dumps(manifest))


async def test_list_available_packs_returns_source_packs(api, tmp_path):
    # The api fixture uses tmp_path as artalized_root
    _make_source_pack(tmp_path, "alpha", "0.1.0")
    _make_source_pack(tmp_path, "beta", "0.2.0")

    async with await _connect(api) as ws:
        resp = await _send_recv(ws, {"type": "list_available_packs"})

    assert resp["type"] == "available_packs_list"
    assert resp["packs"] == [
        {"name": "alpha", "supported_artalized_version": "0.1.0"},
        {"name": "beta", "supported_artalized_version": "0.2.0"},
    ]


async def test_list_available_packs_reflects_filesystem_additions(api, tmp_path):
    _make_source_pack(tmp_path, "alpha")

    async with await _connect(api) as ws:
        first = await _send_recv(ws, {"type": "list_available_packs"})
        assert [entry["name"] for entry in first["packs"]] == ["alpha"]

        _make_source_pack(tmp_path, "beta")

        second = await _send_recv(ws, {"type": "list_available_packs"})
        assert [entry["name"] for entry in second["packs"]] == ["alpha", "beta"]


async def test_list_available_packs_empty_when_no_packs_dir(api, tmp_path):
    # tmp_path has no packs/ directory yet
    async with await _connect(api) as ws:
        resp = await _send_recv(ws, {"type": "list_available_packs"})

    assert resp == {"type": "available_packs_list", "packs": []}


async def test_list_available_packs_carries_the_manifest_description_when_declared(api, tmp_path):
    """REQ-UI-123 AC-006: `description` is projected only when the manifest declares one."""
    described = tmp_path / "packs" / "described"
    described.mkdir(parents=True)
    (described / "manifest.json").write_text(
        json.dumps({"name": "described", "description": "Does the described thing."})
    )
    _make_source_pack(tmp_path, "plain")

    async with await _connect(api) as ws:
        resp = await _send_recv(ws, {"type": "list_available_packs"})

    by_name = {entry["name"]: entry for entry in resp["packs"]}
    assert by_name["described"]["description"] == "Does the described thing."
    assert "description" not in by_name["plain"]


async def test_list_installed_packs_carries_the_manifest_description(api, tmp_path, monkeypatch):
    """REQ-UI-123 AC-006: workspace-held and platform-resolved packs both report it."""
    workspace = tmp_path / "ws"
    held = workspace / ".artalized" / "packs" / "held"
    held.mkdir(parents=True)
    (held / "manifest.json").write_text(
        json.dumps({"name": "held", "description": "Held by the project."})
    )
    _deploy_fake_pack(workspace, "undescribed", "0.1.0")
    _platform_pack_source_with_pipeline(tmp_path, monkeypatch, "platformpack")

    async with await _connect(api) as ws:
        held_entry = await _find_pack_entry(ws, workspace, "held")
        undescribed_entry = await _find_pack_entry(ws, workspace, "undescribed")
        platform_entry = await _find_pack_entry(ws, workspace, "platformpack")

    assert held_entry["description"] == "Held by the project."
    assert "description" not in undescribed_entry
    assert platform_entry["description"] == "The platformpack pack."


def test_every_first_party_pack_declares_a_description():
    """REQ-UI-123 AC-006: the shipped packs each describe themselves for the Packs screen."""
    shipped = [
        manifest_path
        for manifest_path in sorted(
            (_ARTALIZED_PROJECT_ROOT / PACK_SOURCE_DIRNAME).glob("*/manifest.json")
        )
        if not manifest_path.parent.name.startswith("_")
    ]

    assert shipped
    for manifest_path in shipped:
        description = json.loads(manifest_path.read_text()).get("description")
        assert isinstance(description, str) and description.strip(), manifest_path


# ---------------------------------------------------------------------------
# REQ-UI-068 AC-001 — list_contracts endpoint
# ---------------------------------------------------------------------------


def _deploy_fake_contract(workspace: Path, file_stem: str, description: str) -> None:
    contracts_dir = workspace / ".artalized" / "contracts"
    contracts_dir.mkdir(parents=True, exist_ok=True)
    (contracts_dir / f"{file_stem}.json").write_text(
        json.dumps({"name": file_stem, "description": description})
    )


async def test_list_contracts_returns_workspace_contracts(api, tmp_path):
    workspace = tmp_path / "ws"
    _deploy_fake_contract(workspace, "concierge", "Interactive travel-concierge agent.")
    _deploy_fake_contract(workspace, "analyse", "Analyses input text.")

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "list_contracts",
                "workspace": str(workspace),
            },
        )

    assert resp["type"] == "contracts_list"
    assert resp["contracts"] == [
        {"name": "analyse", "description": "Analyses input text."},
        {"name": "concierge", "description": "Interactive travel-concierge agent."},
    ]


async def test_list_contracts_empty_workspace(api, tmp_path):
    empty = tmp_path / "empty_ws"
    empty.mkdir()

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "list_contracts",
                "workspace": str(empty),
            },
        )

    assert resp == {"type": "contracts_list", "contracts": []}


async def test_list_contracts_missing_workspace_field(api):
    async with await _connect(api) as ws:
        resp = await _send_recv(ws, {"type": "list_contracts"})

    assert resp["type"] == "error"
    assert "workspace" in resp["message"]


# ---------------------------------------------------------------------------
# REQ-SERVER-005 AC-002, AC-006 — list_projects endpoint and status derivation
# ---------------------------------------------------------------------------


async def test_list_projects_empty(api):
    async with await _connect(api) as ws:
        resp = await _send_recv(ws, {"type": "list_projects"})

    assert resp == {"type": "projects_list", "projects": []}


async def test_list_projects_returns_registered_projects(api, project_registry, tmp_path):
    ws_dir = tmp_path / "demo-ws"
    ws_dir.mkdir()
    project = project_registry.register(name="demo", workspace_path=str(ws_dir))

    async with await _connect(api) as ws:
        resp = await _send_recv(ws, {"type": "list_projects"})

    assert resp["type"] == "projects_list"
    assert len(resp["projects"]) == 1
    entry = resp["projects"][0]
    assert entry["id"] == project.id
    assert entry["name"] == "demo"
    assert entry["workspace_path"] == str(ws_dir)
    assert entry["status"] == "idle"
    assert "owner_id" in entry  # nullable, but field always present
    assert "created_at" in entry
    assert "updated_at" in entry


async def test_list_projects_carries_owner_id_when_set(api, project_registry, tmp_path):
    # REQ-SERVER-016 follow-on: the UI keys agent-thread ownership on
    # project.owner_id; the list_projects response must surface it.
    ws_dir = tmp_path / "demo-owned"
    ws_dir.mkdir()
    project_registry.register(
        name="demo-owned",
        workspace_path=str(ws_dir),
        owner_id="demo",
    )

    async with await _connect(api) as ws:
        resp = await _send_recv(ws, {"type": "list_projects"})

    assert resp["projects"][0]["owner_id"] == "demo"


async def test_list_projects_status_reflects_running_pipeline(
    api, project_registry, registry, tmp_path
):
    ws_dir = tmp_path / "active-ws"
    ws_dir.mkdir()
    project_registry.register(name="active", workspace_path=str(ws_dir))

    pipeline = registry.register(str(ws_dir), "pipeline.yaml")
    registry.set_running(pipeline.id, pid=1234)

    async with await _connect(api) as ws:
        resp = await _send_recv(ws, {"type": "list_projects"})

    assert resp["projects"][0]["status"] == "pipeline running"


async def test_list_projects_status_orphaned_when_dir_missing(api, project_registry, tmp_path):
    ws_dir = tmp_path / "gone-ws"
    ws_dir.mkdir()
    project_registry.register(name="gone", workspace_path=str(ws_dir))

    ws_dir.rmdir()

    async with await _connect(api) as ws:
        resp = await _send_recv(ws, {"type": "list_projects"})

    assert resp["projects"][0]["status"] == "orphaned"


async def test_list_projects_orphaned_beats_running_pipeline(
    api, project_registry, registry, tmp_path
):
    ws_dir = tmp_path / "orphaned-but-running"
    ws_dir.mkdir()
    project_registry.register(name="or", workspace_path=str(ws_dir))
    pipeline = registry.register(str(ws_dir), "pipeline.yaml")
    registry.set_running(pipeline.id, pid=99)

    ws_dir.rmdir()

    async with await _connect(api) as ws:
        resp = await _send_recv(ws, {"type": "list_projects"})

    assert resp["projects"][0]["status"] == "orphaned"


async def test_list_projects_status_ignores_non_running_pipelines(
    api, project_registry, registry, tmp_path
):
    ws_dir = tmp_path / "completed-ws"
    ws_dir.mkdir()
    project_registry.register(name="c", workspace_path=str(ws_dir))
    pipeline = registry.register(str(ws_dir), "pipeline.yaml")
    registry.set_running(pipeline.id, pid=1)
    registry.set_completed(pipeline.id)

    async with await _connect(api) as ws:
        resp = await _send_recv(ws, {"type": "list_projects"})

    assert resp["projects"][0]["status"] == "idle"


async def test_list_projects_no_status_column_on_projects_table(store):
    conn = store._require_open()
    cols = [row["name"] for row in conn.execute("PRAGMA table_info(projects)")]
    assert "status" not in cols
    # Defense-in-depth: the AC-001 set plus the REQ-SERVER-016 owner_id
    # follow-on. status remains a computed field and never enters the schema.
    assert set(cols) == {
        "id",
        "name",
        "workspace_path",
        "created_at",
        "updated_at",
        "owner_id",
        "ignore_mode",
        "config_root",
    }


# ---------------------------------------------------------------------------
# REQ-SERVER-005 AC-003, AC-004, AC-007 — add_project endpoint
# ---------------------------------------------------------------------------


def _snapshot_tree(root: Path) -> dict[str, bytes]:
    """Return a `{relative_path: sha256}` snapshot of every regular file under root.

    Directory contents are traversed recursively; symlinks are followed via
    default `rglob` behavior. Empty directories are not recorded — the
    comparison only concerns file byte content.
    """
    import hashlib

    snapshot: dict[str, bytes] = {}
    for path in sorted(root.rglob("*")):
        if path.is_file():
            snapshot[str(path.relative_to(root))] = hashlib.sha256(path.read_bytes()).digest()
    return snapshot


async def test_add_project_init_branch_empty_workspace(api, deployer, tmp_path):
    workspace = tmp_path / "ws"
    workspace.mkdir()

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "add_project",
                "name": "demo",
                "workspace_path": str(workspace),
                "packs": ["alpha", "beta"],
            },
        )

    assert resp["type"] == "project_added"
    assert resp["branch"] == "init"
    assert resp["name"] == "demo"
    assert resp["workspace_path"] == str(workspace)

    recorded_methods = [call[0] for call in deployer.calls]
    assert recorded_methods == [
        "is_git_repo",
        "git_init",
        "base_deploy",
        "install_packs",
        "install_declared_packs",
    ]
    # install_packs receives the explicit pack list; install_declared_packs
    # follows to auto-install any additionally declared deps (AC-002).
    install_call = next(c for c in deployer.calls if c[0] == "install_packs")
    assert install_call == ("install_packs", workspace, ["alpha", "beta"])


async def test_add_project_init_branch_skips_git_init_when_repo_exists(api, deployer, tmp_path):
    workspace = tmp_path / "existing-repo"
    workspace.mkdir()
    (workspace / ".git").mkdir()

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "add_project",
                "name": "demo",
                "workspace_path": str(workspace),
                "packs": [],
            },
        )

    assert resp["type"] == "project_added"
    assert resp["branch"] == "init"
    recorded_methods = [call[0] for call in deployer.calls]
    assert "git_init" not in recorded_methods
    assert recorded_methods == [
        "is_git_repo",
        "base_deploy",
        "install_packs",
        "install_declared_packs",
    ]


async def test_add_project_init_branch_with_empty_pack_list(api, deployer, tmp_path):
    workspace = tmp_path / "ws"
    workspace.mkdir()

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "add_project",
                "name": "demo",
                "workspace_path": str(workspace),
            },
        )

    assert resp["type"] == "project_added"
    assert resp["branch"] == "init"
    # install_packs is followed by install_declared_packs (AC-002); check both present
    methods = [call[0] for call in deployer.calls]
    assert "install_packs" in methods
    assert "install_declared_packs" in methods
    install_call = next(c for c in deployer.calls if c[0] == "install_packs")
    assert install_call == ("install_packs", workspace, [])


async def test_add_project_register_branch_preserves_existing_config(api, deployer, tmp_path):
    workspace = tmp_path / "ws"
    workspace.mkdir()
    # Pre-seed a VALID .artalized/ layout plus one existing pack so we can
    # assert the register branch leaves everything byte-identical.
    deployer.base_deploy(workspace)
    deployer.install_packs(workspace, ["preexisting"])
    # Reset call log so the assertions below reason only about the handler path.
    deployer.calls.clear()

    pre_snapshot = _snapshot_tree(workspace)

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "add_project",
                "name": "demo",
                "workspace_path": str(workspace),
                "packs": ["additional"],
            },
        )

    assert resp["type"] == "project_added"
    assert resp["branch"] == "register"

    recorded_methods = [call[0] for call in deployer.calls]
    assert "git_init" not in recorded_methods
    assert "base_deploy" not in recorded_methods
    assert recorded_methods == ["install_packs", "install_declared_packs"]
    install_call = next(c for c in deployer.calls if c[0] == "install_packs")
    assert install_call == ("install_packs", workspace, ["additional"])

    post_snapshot = _snapshot_tree(workspace)
    for rel_path, digest in pre_snapshot.items():
        assert post_snapshot[rel_path] == digest, f"file changed: {rel_path}"


async def test_add_project_corrupt_config_returns_structured_error(api, deployer, tmp_path):
    workspace = tmp_path / "ws"
    artalized = workspace / ".artalized"
    artalized.mkdir(parents=True)
    (artalized / "schemas").mkdir()
    (artalized / "scripts").mkdir()
    # VERSION missing → CORRUPT
    (artalized / "schemas" / "pipeline.schema.json").write_text("{}")
    (artalized / "scripts" / "check-version.sh").write_text("#!/bin/sh\n")

    pre_snapshot = _snapshot_tree(workspace)

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "add_project",
                "name": "demo",
                "workspace_path": str(workspace),
                "packs": [],
            },
        )

    assert resp["type"] == "error"
    assert resp["code"] == "invalid_config"
    assert resp["kind"] == "corrupt"
    assert resp["details"]
    # The client renders `message` verbatim, so an envelope without one leaves
    # the user staring at "Unknown error" -- or, before the client was made
    # null-safe, at a cast crash.
    assert resp["message"]
    assert "corrupt" in resp["message"]
    assert resp["details"] in resp["message"]

    # Workspace is untouched
    assert _snapshot_tree(workspace) == pre_snapshot
    # Deployer is not invoked
    assert deployer.calls == []


async def test_add_project_packs_only_config_takes_init_branch_and_keeps_authored_packs(
    api, deployer, tmp_path
):
    workspace = tmp_path / "ws"
    (workspace / ".git").mkdir(parents=True)
    pack_dir = workspace / ".artalized" / "packs" / "demo"
    (pack_dir / "pipelines").mkdir(parents=True)
    (pack_dir / "manifest.json").write_text('{"name": "demo"}')
    (pack_dir / "pipelines" / "p.yaml").write_text("pipeline: {}\n")
    authored_snapshot = _snapshot_tree(workspace / ".artalized" / "packs")

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "add_project",
                "name": "demo",
                "workspace_path": str(workspace),
                "packs": [],
            },
        )

    assert resp["type"] == "project_added"
    assert resp["branch"] == "init"
    recorded_methods = [call[0] for call in deployer.calls]
    assert "base_deploy" in recorded_methods
    assert "git_init" not in recorded_methods
    artalized = workspace / ".artalized"
    assert (artalized / "VERSION").is_file()
    assert (artalized / "schemas" / "pipeline.schema.json").is_file()
    assert (artalized / "scripts" / "check-version.sh").is_file()
    post_snapshot = _snapshot_tree(artalized / "packs")
    for rel_path, digest in authored_snapshot.items():
        assert post_snapshot[rel_path] == digest, f"file changed: {rel_path}"


async def test_add_project_partially_generated_config_is_still_refused_as_corrupt(
    api, deployer, tmp_path
):
    workspace = tmp_path / "ws"
    artalized = workspace / ".artalized"
    (artalized / "packs" / "demo").mkdir(parents=True)
    (artalized / "packs" / "demo" / "manifest.json").write_text('{"name": "demo"}')
    (artalized / "VERSION").write_text(f"{EXPECTED_ARTALIZED_VERSION}\n")
    pre_snapshot = _snapshot_tree(workspace)

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "add_project",
                "name": "demo",
                "workspace_path": str(workspace),
                "packs": [],
            },
        )

    assert resp["type"] == "error"
    assert resp["code"] == "invalid_config"
    assert resp["kind"] == "corrupt"
    assert _snapshot_tree(workspace) == pre_snapshot
    assert deployer.calls == []


async def test_add_project_outdated_config_returns_structured_error(api, deployer, tmp_path):
    workspace = tmp_path / "ws"
    artalized = workspace / ".artalized"
    artalized.mkdir(parents=True)
    (artalized / "schemas").mkdir()
    (artalized / "scripts").mkdir()
    (artalized / "VERSION").write_text("0.0.9\n")
    (artalized / "schemas" / "pipeline.schema.json").write_text("{}")
    (artalized / "scripts" / "check-version.sh").write_text("#!/bin/sh\n")

    pre_snapshot = _snapshot_tree(workspace)

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "add_project",
                "name": "demo",
                "workspace_path": str(workspace),
            },
        )

    assert resp["type"] == "error"
    assert resp["code"] == "invalid_config"
    assert resp["kind"] == "outdated"
    assert resp["message"]
    assert "outdated" in resp["message"]

    assert _snapshot_tree(workspace) == pre_snapshot
    assert deployer.calls == []


async def test_add_project_rejects_relative_path(api):
    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "add_project",
                "name": "demo",
                "workspace_path": "relative/path",
            },
        )

    assert resp["type"] == "error"
    assert resp["field"] == "workspace_path"
    assert "absolute" in resp["message"]


async def test_add_project_rejects_nonexistent_path(api, tmp_path):
    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "add_project",
                "name": "demo",
                "workspace_path": str(tmp_path / "does-not-exist"),
            },
        )

    assert resp["type"] == "error"
    assert resp["field"] == "workspace_path"
    assert "does not exist" in resp["message"]


async def test_add_project_missing_name_returns_error(api, tmp_path):
    workspace = tmp_path / "ws"
    workspace.mkdir()

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "add_project",
                "workspace_path": str(workspace),
            },
        )

    assert resp["type"] == "error"
    assert resp["field"] == "name"


async def test_add_project_missing_workspace_path_returns_error(api):
    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "add_project",
                "name": "demo",
            },
        )

    assert resp["type"] == "error"
    assert resp["field"] == "workspace_path"


async def test_add_project_rejects_non_list_packs(api, tmp_path):
    workspace = tmp_path / "ws"
    workspace.mkdir()

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "add_project",
                "name": "demo",
                "workspace_path": str(workspace),
                "packs": "alpha,beta",
            },
        )

    assert resp["type"] == "error"
    assert resp["field"] == "packs"


async def test_add_project_duplicate_name_rejected(api, tmp_path):
    workspace_a = tmp_path / "a"
    workspace_b = tmp_path / "b"
    workspace_a.mkdir()
    workspace_b.mkdir()

    async with await _connect(api) as ws:
        first = await _send_recv(
            ws,
            {
                "type": "add_project",
                "name": "demo",
                "workspace_path": str(workspace_a),
            },
        )
        assert first["type"] == "project_added"

        second = await _send_recv(
            ws,
            {
                "type": "add_project",
                "name": "demo",
                "workspace_path": str(workspace_b),
            },
        )

    assert second["type"] == "error"
    assert second["field"] == "name"


async def test_add_project_duplicate_workspace_rejected(api, tmp_path):
    workspace = tmp_path / "shared"
    workspace.mkdir()

    async with await _connect(api) as ws:
        first = await _send_recv(
            ws,
            {
                "type": "add_project",
                "name": "alpha",
                "workspace_path": str(workspace),
            },
        )
        assert first["type"] == "project_added"

        second = await _send_recv(
            ws,
            {
                "type": "add_project",
                "name": "beta",
                "workspace_path": str(workspace),
            },
        )

    assert second["type"] == "error"
    assert second["field"] == "workspace_path"


async def test_add_project_accepts_empty_existing_directory(api, tmp_path):
    workspace = tmp_path / "empty"
    workspace.mkdir()
    assert list(workspace.iterdir()) == []

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "add_project",
                "name": "demo",
                "workspace_path": str(workspace),
            },
        )

    assert resp["type"] == "project_added"
    assert resp["branch"] == "init"


async def test_add_project_deployer_error_surfaced_to_client(api, deployer, tmp_path):
    workspace = tmp_path / "ws"
    workspace.mkdir()

    original = deployer.base_deploy

    def _fail_base_deploy(path):
        deployer.calls.append(("base_deploy", path))
        raise DeployerError("artalized deploy", "fatal: simulated")

    deployer.base_deploy = _fail_base_deploy

    try:
        async with await _connect(api) as ws:
            resp = await _send_recv(
                ws,
                {
                    "type": "add_project",
                    "name": "demo",
                    "workspace_path": str(workspace),
                },
            )
    finally:
        deployer.base_deploy = original

    assert resp["type"] == "error"
    assert "artalized deploy" in resp["message"]


# ---------------------------------------------------------------------------
# REQ-PLATFORM-020 AC-002 — install_declared_packs called during add_project
# ---------------------------------------------------------------------------


async def test_add_project_calls_install_declared_packs_after_explicit_install(
    api, deployer, tmp_path
):
    workspace = tmp_path / "ws"
    workspace.mkdir()

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "add_project",
                "name": "demo",
                "workspace_path": str(workspace),
                "packs": ["alpha"],
            },
        )

    assert resp["type"] == "project_added"
    # install_packs for explicit pack list followed by install_declared_packs
    methods = [call[0] for call in deployer.calls]
    assert "install_packs" in methods
    assert "install_declared_packs" in methods
    # install_declared_packs must come after install_packs
    assert methods.index("install_declared_packs") > methods.index("install_packs")


async def test_add_project_calls_install_declared_packs_with_empty_packs(api, deployer, tmp_path):
    workspace = tmp_path / "ws"
    workspace.mkdir()

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "add_project",
                "name": "demo",
                "workspace_path": str(workspace),
            },
        )

    assert resp["type"] == "project_added"
    methods = [call[0] for call in deployer.calls]
    assert "install_declared_packs" in methods


async def test_add_project_install_declared_packs_called_with_workspace_path(
    api, deployer, tmp_path
):
    workspace = tmp_path / "ws"
    workspace.mkdir()

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "add_project",
                "name": "demo",
                "workspace_path": str(workspace),
            },
        )

    assert resp["type"] == "project_added"
    declared_calls = [c for c in deployer.calls if c[0] == "install_declared_packs"]
    assert len(declared_calls) == 1
    assert declared_calls[0][1] == workspace


async def test_add_project_install_declared_packs_deployer_error_surfaced_to_client(
    api, deployer, tmp_path
):
    """AC-003: DeployerError from install_declared_packs is sent to the client as an error response."""
    workspace = tmp_path / "ws"
    workspace.mkdir()

    original = deployer.install_declared_packs

    def _fail_install_declared_packs(path: Path) -> None:
        deployer.calls.append(("install_declared_packs", path))
        raise DeployerError("install_declared_packs", "missing pack: missing-pack")

    deployer.install_declared_packs = _fail_install_declared_packs

    try:
        async with await _connect(api) as ws:
            resp = await _send_recv(
                ws,
                {
                    "type": "add_project",
                    "name": "demo",
                    "workspace_path": str(workspace),
                },
            )
    finally:
        deployer.install_declared_packs = original

    assert resp["type"] == "error"
    assert "missing pack: missing-pack" in resp["message"]


# ---------------------------------------------------------------------------
# REQ-UI-075 — rename_project endpoint
# ---------------------------------------------------------------------------


async def test_rename_project_persists_name_and_leaves_other_fields(
    api, project_registry, tmp_path
):
    ws_dir = tmp_path / "rename-ws"
    ws_dir.mkdir()
    project = project_registry.register(
        name="old-name",
        workspace_path=str(ws_dir),
        owner_id="test-user",
    )

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "rename_project",
                "project_id": project.id,
                "name": "new-name",
            },
        )
        listing = await _send_recv(ws, {"type": "list_projects"})

    assert resp["type"] == "project_renamed"
    assert resp["id"] == project.id
    assert resp["name"] == "new-name"
    assert resp["workspace_path"] == str(ws_dir)
    assert resp["owner_id"] == "test-user"
    assert resp["created_at"] == project.created_at

    entry = listing["projects"][0]
    assert entry["name"] == "new-name"
    assert entry["id"] == project.id
    assert entry["workspace_path"] == str(ws_dir)
    assert entry["owner_id"] == "test-user"
    assert entry["created_at"] == project.created_at


async def test_rename_project_missing_project_id_returns_error(api):
    async with await _connect(api) as ws:
        resp = await _send_recv(ws, {"type": "rename_project", "name": "new-name"})

    assert resp["type"] == "error"
    assert resp["field"] == "project_id"


async def test_rename_project_missing_name_returns_error(api, project_registry, tmp_path):
    ws_dir = tmp_path / "rename-missing-name"
    ws_dir.mkdir()
    project = project_registry.register(name="old-name", workspace_path=str(ws_dir))

    async with await _connect(api) as ws:
        resp = await _send_recv(ws, {"type": "rename_project", "project_id": project.id})

    assert resp["type"] == "error"
    assert resp["field"] == "name"


async def test_rename_project_unknown_project_returns_not_found(api):
    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "rename_project",
                "project_id": "nonexistent",
                "name": "new-name",
            },
        )

    assert resp["type"] == "error"
    assert resp["code"] == "not_found"
    assert resp["field"] == "project_id"


async def test_rename_project_duplicate_name_rejected(api, project_registry, tmp_path):
    ws_a = tmp_path / "a"
    ws_a.mkdir()
    ws_b = tmp_path / "b"
    ws_b.mkdir()
    project_registry.register(name="taken", workspace_path=str(ws_a))
    project = project_registry.register(name="mine", workspace_path=str(ws_b))

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "rename_project",
                "project_id": project.id,
                "name": "taken",
            },
        )

    assert resp["type"] == "error"
    assert resp["field"] == "name"
    assert "taken" in resp["message"]


async def test_rename_project_non_owner_refused(api, project_registry, tmp_path):
    # Same seam TestAllowlistOwnerGate uses: treat the loopback test connection
    # as a remote, non-owner caller (no owner_subject configured, so a remote
    # caller is never the owner).
    treat_as_remote_accounts(api, "test@example.com")
    ws_dir = tmp_path / "rename-non-owner"
    ws_dir.mkdir()
    project = project_registry.register(name="old-name", workspace_path=str(ws_dir))

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "rename_project",
                "project_id": project.id,
                "name": "new-name",
            },
        )

    assert resp["type"] == "error"
    assert resp["code"] == "not_authorized"
    assert project_registry.get(project.id).name == "old-name"


async def test_rename_project_preserves_associations(
    api, project_registry, registry, deployer, tmp_path
):
    """AC-005: pipelines, packs, runs, and allowlist entries survive a rename.

    They key off `project.id` / `workspace_path`, never `name`, so a rename
    (which only touches the `name` column) must leave every association
    intact.
    """
    workspace = tmp_path / "ws"
    workspace.mkdir()
    deployer.pack_pipelines["reference"] = {
        "alpha.yaml": _pack_pipeline_yaml("alpha", "artalized/reference"),
    }

    async with await _connect(api) as ws:
        added = await _add_project(ws, "before-rename", workspace, packs=["reference"])
        assert added["type"] == "project_added", added
        project_id = added["id"]

        pipelines_before = await _send_recv(ws, {"type": "list_pipelines"})
        pipeline_id = pipelines_before["pipelines"][0]["id"]
        registry.set_running(pipeline_id, pid=4321)

        allowlisted = await _send_recv(
            ws,
            {
                "type": "allowlist_add",
                "project_id": project_id,
                "email": "participant@example.com",
            },
        )
        assert allowlisted["type"] == "allowlist_added", allowlisted

        renamed = await _send_recv(
            ws,
            {
                "type": "rename_project",
                "project_id": project_id,
                "name": "after-rename",
            },
        )
        assert renamed["type"] == "project_renamed", renamed

        pipelines_after = await _send_recv(
            ws,
            {
                "type": "list_pipelines",
                "project_id": project_id,
            },
        )
        installed_packs_after = await _send_recv(
            ws,
            {
                "type": "list_installed_packs",
                "workspace": str(workspace),
            },
        )
        allowlist_after = await _send_recv(
            ws,
            {
                "type": "list_allowlist",
                "project_id": project_id,
            },
        )
        projects_after = await _send_recv(ws, {"type": "list_projects"})

    assert {p["id"] for p in pipelines_after["pipelines"]} == {pipeline_id}
    assert pipelines_after["pipelines"][0]["status"] == "running"
    assert {p["name"] for p in installed_packs_after["packs"]} == {"reference"}
    assert {e["email"] for e in allowlist_after["entries"]} == {"participant@example.com"}
    assert projects_after["projects"][0]["id"] == project_id
    assert projects_after["projects"][0]["name"] == "after-rename"
    assert projects_after["projects"][0]["status"] == "pipeline running"


# ---------------------------------------------------------------------------
# REQ-UI-076 — remove_project endpoint
# ---------------------------------------------------------------------------


def _seed_run_with_status(db_path: Path, pipeline_id: str, run_id: str, status: str) -> None:
    """Seed one branch + one run in *status* for *pipeline_id*."""
    import sqlite3 as _sqlite3

    branch_id = f"branch-{run_id}"
    snap_id = f"snap-{run_id}"
    conn = _sqlite3.connect(db_path)
    conn.execute("PRAGMA foreign_keys = OFF")
    conn.execute(
        "INSERT OR IGNORE INTO dag_snapshots (id, pipeline_id, nodes, edges, created_at) "
        "VALUES (?, ?, '[]', '[]', '2026-01-01Z')",
        (snap_id, pipeline_id),
    )
    conn.execute(
        "INSERT OR IGNORE INTO branches (id, pipeline_id, branch_name, "
        "max_concurrent_runs, on_cap_reached, created_at) "
        "VALUES (?, ?, 'main', 1, 'queue', '2026-01-01Z')",
        (branch_id, pipeline_id),
    )
    conn.execute(
        "INSERT OR IGNORE INTO runs "
        "(id, pipeline_id, branch_id, run_number, trigger_source, dag_snapshot_id, "
        "status, start_timestamp) "
        "VALUES (?, ?, ?, 1, 'api', ?, ?, '2026-04-01T00:00:00Z')",
        (run_id, pipeline_id, branch_id, snap_id, status),
    )
    conn.commit()
    conn.close()


async def test_remove_project_deletes_project_and_dependent_rows(api, store, deployer, tmp_path):
    """AC-002: the project row, its allowlist entries and its pipelines all go."""
    workspace = tmp_path / "ws-remove"
    workspace.mkdir()
    deployer.pack_pipelines["reference"] = {
        "alpha.yaml": _pack_pipeline_yaml("alpha", "artalized/reference"),
    }

    async with await _connect(api) as ws:
        added = await _add_project(ws, "doomed", workspace, packs=["reference"])
        assert added["type"] == "project_added", added
        project_id = added["id"]

        allowlisted = await _send_recv(
            ws,
            {
                "type": "allowlist_add",
                "project_id": project_id,
                "email": "participant@example.com",
            },
        )
        assert allowlisted["type"] == "allowlist_added", allowlisted

        removed = await _send_recv(
            ws,
            {
                "type": "remove_project",
                "project_id": project_id,
            },
        )
        listing = await _send_recv(ws, {"type": "list_projects"})
        pipelines_after = await _send_recv(ws, {"type": "list_pipelines"})

    assert removed["type"] == "project_removed", removed
    assert removed["id"] == project_id
    assert removed["name"] == "doomed"
    assert removed["workspace_path"] == str(workspace)
    assert removed["pipelines_removed"] == 1
    assert removed["allowlist_entries_removed"] == 1

    assert listing["projects"] == []
    assert pipelines_after["pipelines"] == []
    assert store.get_project(project_id) is None
    assert store.list_allowlist_entries(project_id) == []
    assert store.list_pipelines_by_workspace(str(workspace)) == []


async def test_remove_project_leaves_workspace_directory_on_disk(api, project_registry, tmp_path):
    """AC-003: deregistration only — nothing under the workspace is touched."""
    workspace = tmp_path / "ws-untouched"
    workspace.mkdir()
    marker = workspace / "keep-me.txt"
    marker.write_text("original contents")
    project = project_registry.register(
        name="untouched",
        workspace_path=str(workspace),
        owner_id="test-user",
    )

    async with await _connect(api) as ws:
        removed = await _send_recv(
            ws,
            {
                "type": "remove_project",
                "project_id": project.id,
            },
        )

    assert removed["type"] == "project_removed", removed
    assert workspace.is_dir()
    assert marker.read_text() == "original contents"


async def test_remove_project_leaves_run_history_in_place(
    api, project_registry, registry, run_monitor, tmp_path
):
    """Open Question 4: run rows are audit state and survive deregistration."""
    workspace = tmp_path / "ws-history"
    workspace.mkdir()
    project = project_registry.register(
        name="history",
        workspace_path=str(workspace),
        owner_id="test-user",
    )
    record = registry.register(str(workspace), ".artalized/pipelines/dev.yaml")
    _seed_run_with_status(run_monitor._db_path, record.id, "run-history-1", "completed")

    async with await _connect(api) as ws:
        removed = await _send_recv(
            ws,
            {
                "type": "remove_project",
                "project_id": project.id,
            },
        )

    assert removed["type"] == "project_removed", removed
    assert removed["pipelines_removed"] == 1
    assert run_monitor.get_run_state("run-history-1") is not None


@pytest.mark.parametrize("blocking_status", ["pending", "running", "paused"])
async def test_remove_project_refused_while_run_is_non_terminal(
    api, project_registry, registry, store, run_monitor, tmp_path, blocking_status
):
    """AC-004: every non-terminal status blocks, and the refusal names the run."""
    workspace = tmp_path / f"ws-busy-{blocking_status}"
    workspace.mkdir()
    project = project_registry.register(
        name=f"busy-{blocking_status}",
        workspace_path=str(workspace),
        owner_id="test-user",
    )
    record = registry.register(str(workspace), ".artalized/pipelines/dev.yaml")
    run_id = f"run-busy-{blocking_status}"
    _seed_run_with_status(run_monitor._db_path, record.id, run_id, blocking_status)

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "remove_project",
                "project_id": project.id,
            },
        )

    assert resp["type"] == "error"
    assert resp["code"] == "runs_in_flight"
    assert run_id in resp["message"]
    assert [run["id"] for run in resp["runs"]] == [run_id]
    # Nothing was removed.
    assert store.get_project(project.id) is not None
    assert {p.id for p in store.list_pipelines_by_workspace(str(workspace))} == {record.id}


async def test_remove_project_allowed_once_runs_are_terminal(
    api, project_registry, registry, store, run_monitor, tmp_path
):
    """AC-004 complement: a terminal run never blocks the removal."""
    workspace = tmp_path / "ws-terminal"
    workspace.mkdir()
    project = project_registry.register(
        name="terminal",
        workspace_path=str(workspace),
        owner_id="test-user",
    )
    record = registry.register(str(workspace), ".artalized/pipelines/dev.yaml")
    for index, status in enumerate(("completed", "failed", "cancelled")):
        _seed_run_with_status(run_monitor._db_path, record.id, f"run-terminal-{index}", status)

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "remove_project",
                "project_id": project.id,
            },
        )

    assert resp["type"] == "project_removed", resp
    assert store.get_project(project.id) is None


async def test_remove_project_missing_project_id_returns_error(api):
    async with await _connect(api) as ws:
        resp = await _send_recv(ws, {"type": "remove_project"})

    assert resp["type"] == "error"
    assert resp["field"] == "project_id"


async def test_remove_project_unknown_project_returns_not_found(api):
    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "remove_project",
                "project_id": "nonexistent",
            },
        )

    assert resp["type"] == "error"
    assert resp["code"] == "not_found"
    assert resp["field"] == "project_id"


async def test_remove_project_non_owner_refused(api, project_registry, tmp_path):
    """AC-005: owner-only, enforced by the same gate `rename_project` uses."""
    treat_as_remote_accounts(api, "test@example.com")
    workspace = tmp_path / "ws-remove-non-owner"
    workspace.mkdir()
    project = project_registry.register(name="guarded", workspace_path=str(workspace))

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "remove_project",
                "project_id": project.id,
            },
        )

    assert resp["type"] == "error"
    assert resp["code"] == "not_authorized"
    assert project_registry.get(project.id).name == "guarded"


async def test_remove_project_unregisters_schedules_for_removed_pipelines(
    registry,
    store,
    runner,
    project_registry,
    run_monitor,
    deployer,
    verifier,
    session_store,
    tmp_path,
):
    """A deleted registration must stop firing on its cron schedule."""
    unregistered: list[str] = []
    server = WebSocketAPI(
        registry,
        store,
        runner,
        project_registry,
        deployer,
        run_monitor,
        artalized_root=tmp_path,
        verifier=verifier,
        session_store=session_store,
        on_unregister_schedule=unregistered.append,
    )
    await server.start(host="127.0.0.1", port=0)
    try:
        workspace = tmp_path / "ws-scheduled"
        workspace.mkdir()
        project = project_registry.register(
            name="scheduled",
            workspace_path=str(workspace),
            owner_id="test-user",
        )
        record = registry.register(str(workspace), ".artalized/pipelines/dev.yaml")

        async with await _connect(server) as ws:
            resp = await _send_recv(
                ws,
                {
                    "type": "remove_project",
                    "project_id": project.id,
                },
            )
    finally:
        await server.stop()

    assert resp["type"] == "project_removed", resp
    assert unregistered == [record.id]


# ---------------------------------------------------------------------------
# REQ-SERVER-005 AC-005 — repair_project_config endpoint
# ---------------------------------------------------------------------------


async def test_repair_project_config_invokes_base_deploy(api, deployer, tmp_path):
    workspace = tmp_path / "ws"
    workspace.mkdir()

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "repair_project_config",
                "workspace_path": str(workspace),
            },
        )

    assert resp == {
        "type": "project_config_repaired",
        "workspace_path": str(workspace),
    }
    assert deployer.calls == [("base_deploy", workspace)]


async def test_repair_project_config_preserves_pack_and_user_namespaces(api, deployer, tmp_path):
    workspace = tmp_path / "ws"
    workspace.mkdir()
    deployer.base_deploy(workspace)
    deployer.install_packs(workspace, ["alpha"])
    # Seed user-owned content that repair must not touch
    (workspace / ".artalized" / "nodes").mkdir()
    (workspace / ".artalized" / "nodes" / "node.json").write_text('{"user": true}')
    (workspace / ".artalized" / "pipelines").mkdir()
    (workspace / ".artalized" / "pipelines" / "pipe.yaml").write_text("user: true\n")
    # Corrupt the VERSION file so we know repair wrote over it
    (workspace / ".artalized" / "VERSION").write_text("stale")

    pack_snapshot = _snapshot_tree(workspace / ".artalized" / "packs")
    nodes_snapshot = _snapshot_tree(workspace / ".artalized" / "nodes")
    pipelines_snapshot = _snapshot_tree(workspace / ".artalized" / "pipelines")

    deployer.calls.clear()

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "repair_project_config",
                "workspace_path": str(workspace),
            },
        )

    assert resp["type"] == "project_config_repaired"
    assert deployer.calls == [("base_deploy", workspace)]

    # Pack and user namespaces must be byte-identical after repair.
    assert _snapshot_tree(workspace / ".artalized" / "packs") == pack_snapshot
    assert _snapshot_tree(workspace / ".artalized" / "nodes") == nodes_snapshot
    assert _snapshot_tree(workspace / ".artalized" / "pipelines") == pipelines_snapshot


# --- Auth handshake and gating tests (TC-008, TC-009) -----------------------


async def test_auth_handshake_returns_session_token_on_valid_id_token(api):
    async with await _connect_unauthed(api) as ws:
        resp = await _send_recv(ws, {"type": "auth", "id_token": "good"})
    assert resp["type"] == "auth_ok"
    assert isinstance(resp["session_token"], str) and resp["session_token"]
    assert resp["user_id"] == "test-user"


async def test_auth_handshake_rejects_bad_id_token(api):
    """REQ-SERVER-026 DEV-001: a caller that presents an id_token -- even a
    loopback caller in the default oauth-personal mode -- still goes through
    normal verification. The offline bypass only takes over the "no token
    offered" case; it never overrides a credential the caller chose to
    present."""
    async with await _connect_unauthed(api) as ws:
        resp = await _send_recv(ws, {"type": "auth", "id_token": "bad"})
    assert resp["type"] == "auth_error"
    assert "Invalid token" in resp["error"]


# --- REQ-SERVER-026: offline loopback-trust sign-in in oauth-personal mode --


async def test_auth_handshake_missing_id_token_succeeds_on_loopback_in_oauth_personal_mode(api):
    """AC-001: a loopback connection with no id_token to offer -- the offline
    signal, since obtaining one from Google is itself a network round-trip --
    obtains a workspace-owner session with no id_token verification. The
    default `api` fixture configures no owner_subject/owner_email, so the
    session carries the synthetic local-owner identity (OQ-002 fallback)."""
    async with await _connect_unauthed(api) as ws:
        resp = await _send_recv(ws, {"type": "auth"})
    assert resp["type"] == "auth_ok"
    assert isinstance(resp["session_token"], str) and resp["session_token"]
    assert resp["user_id"] == "local-owner"
    assert resp["principal"] == "user"


async def test_auth_handshake_missing_id_token_rejected_for_non_loopback_caller(api):
    """AC-002: the loopback bypass never applies to a non-loopback caller --
    behavior is unchanged from before REQ-SERVER-026."""
    api._is_localhost_connection = lambda ws: False
    async with await _connect_unauthed(api) as ws:
        resp = await _send_recv(ws, {"type": "auth"})
    assert resp["type"] == "auth_error"
    assert "Missing required field: id_token" in resp["error"]


async def test_auth_handshake_missing_id_token_rejected_in_api_key_mode(
    registry,
    store,
    runner,
    project_registry,
    run_monitor,
    deployer,
    verifier,
    session_store,
    tmp_path,
):
    """AC-002: api-key mode is never affected by the oauth-personal-only bypass,
    even for a loopback caller."""
    from artalized_server.auth_mode import AuthMode

    server = WebSocketAPI(
        registry,
        store,
        runner,
        project_registry,
        deployer,
        run_monitor,
        artalized_root=tmp_path,
        verifier=verifier,
        session_store=session_store,
        auth_mode=AuthMode.API_KEY,
    )
    await server.start(host="127.0.0.1", port=0)
    try:
        async with await _connect_unauthed(server) as ws:
            resp = await _send_recv(ws, {"type": "auth"})
        assert resp["type"] == "auth_error"
        assert "Missing required field: id_token" in resp["error"]
    finally:
        await server.stop()


async def test_auth_handshake_missing_id_token_prefers_configured_owner_identity(
    registry,
    store,
    runner,
    project_registry,
    run_monitor,
    deployer,
    verifier,
    session_store,
    tmp_path,
):
    """OQ-002: when owner_subject/owner_email are configured, the offline
    loopback session carries that identity rather than the synthetic
    fallback, preserving audit-trail continuity with the real owner."""
    server = WebSocketAPI(
        registry,
        store,
        runner,
        project_registry,
        deployer,
        run_monitor,
        artalized_root=tmp_path,
        verifier=verifier,
        session_store=session_store,
        owner_subject="owner-sub-123",
        owner_email="owner@example.com",
    )
    await server.start(host="127.0.0.1", port=0)
    try:
        async with await _connect_unauthed(server) as ws:
            resp = await _send_recv(ws, {"type": "auth"})
        assert resp["type"] == "auth_ok"
        assert resp["user_id"] == "owner-sub-123"
    finally:
        await server.stop()


# --- REQ-PLATFORM-045: remote-access trust gate (`trust_loopback`) ---------
#
# Every documented remote-access mechanism (Cloudflare Tunnel, Tailscale, plain
# WireGuard) forwards the remote connection to loopback on the server side, so
# `_is_localhost_connection` genuinely returns True for a tunnelled caller --
# this is a different scenario from `api._is_localhost_connection = lambda ws:
# False`, which simulates a caller that is not loopback at all. These tests
# connect over the real loopback test transport (so the raw fact stays True)
# and assert that `trust_loopback=False` still refuses to honour it as owner
# trust.


async def _build_trust_gate_server(
    registry,
    store,
    runner,
    project_registry,
    run_monitor,
    deployer,
    verifier,
    session_store,
    tmp_path,
    **kwargs,
) -> WebSocketAPI:
    server = WebSocketAPI(
        registry,
        store,
        runner,
        project_registry,
        deployer,
        run_monitor,
        artalized_root=tmp_path,
        verifier=verifier,
        session_store=session_store,
        trust_loopback=False,
        allowed_accounts=frozenset({"test@example.com"}),
        **kwargs,
    )
    await server.start(host="127.0.0.1", port=0)
    return server


async def test_remote_access_mode_refuses_offline_loopback_bypass(
    registry,
    store,
    runner,
    project_registry,
    run_monitor,
    deployer,
    verifier,
    session_store,
    tmp_path,
):
    """AC-002: a connection that IS loopback by address, but arrives while the
    server runs in remote-access mode, is refused the offline sign-in bypass
    exactly as a genuinely non-loopback caller is -- the raw loopback fact
    alone must never confer owner trust once remote access is declared."""
    server = await _build_trust_gate_server(
        registry,
        store,
        runner,
        project_registry,
        run_monitor,
        deployer,
        verifier,
        session_store,
        tmp_path,
    )
    try:
        # The connection genuinely dials 127.0.0.1 (unlike the
        # `_is_localhost_connection = lambda ws: False` pattern used
        # elsewhere), so this exercises the trust gate, not the raw fact.
        async with await _connect_unauthed(server) as ws:
            resp = await _send_recv(ws, {"type": "auth"})
        assert resp["type"] == "auth_error"
        assert "Missing required field: id_token" in resp["error"]
    finally:
        await server.stop()


async def test_remote_access_mode_still_honours_explicit_owner_subject_match(
    registry,
    store,
    runner,
    project_registry,
    run_monitor,
    deployer,
    verifier,
    session_store,
    tmp_path,
):
    """AC-002: remote-access mode disables only the *implicit* loopback
    shortcut -- a caller who authenticates and whose subject matches the
    configured owner is still recognised as the owner, over the loopback test
    transport, exactly as a real remote caller would be."""
    server = await _build_trust_gate_server(
        registry,
        store,
        runner,
        project_registry,
        run_monitor,
        deployer,
        verifier,
        session_store,
        tmp_path,
        owner_subject="test-user",  # matches the default _FakeVerifier identity
    )
    try:
        async with await _connect(server) as ws:
            resp = await _send_recv(ws, {"type": "register_pipeline", "workspace": "/ws"})
        assert resp["type"] == "pipeline_registered"
    finally:
        await server.stop()


async def test_remote_access_mode_rejects_registration_from_unproven_loopback_caller(
    registry,
    store,
    runner,
    project_registry,
    run_monitor,
    deployer,
    verifier,
    session_store,
    tmp_path,
):
    """AC-002: with no owner_subject configured, a loopback-arriving,
    authenticated-but-unmatched caller cannot register a pipeline under the
    default owner-only registration policy -- loopback origin alone is no
    longer sufficient once remote access is declared."""
    server = await _build_trust_gate_server(
        registry,
        store,
        runner,
        project_registry,
        run_monitor,
        deployer,
        verifier,
        session_store,
        tmp_path,
    )
    try:
        async with await _connect(server) as ws:
            resp = await _send_recv(ws, {"type": "register_pipeline", "workspace": "/ws"})
        assert resp["type"] == "error"
        assert resp["code"] == "not_authorized"
    finally:
        await server.stop()


async def test_remote_access_mode_preserves_raw_loopback_fact_for_audit(
    registry,
    store,
    runner,
    project_registry,
    run_monitor,
    deployer,
    verifier,
    session_store,
    tmp_path,
):
    """The registration audit trail (`registrant_via_localhost`) still records
    the true socket-level fact even while remote-access mode refuses to honour
    it as owner trust -- the audit trail and the trust decision are deliberately
    independent."""
    from artalized_server.registration_policy import RegistrationPolicy

    server = await _build_trust_gate_server(
        registry,
        store,
        runner,
        project_registry,
        run_monitor,
        deployer,
        verifier,
        session_store,
        tmp_path,
        registration_policy=RegistrationPolicy.OPEN,
    )
    try:
        async with await _connect(server) as ws:
            resp = await _send_recv(ws, {"type": "register_pipeline", "workspace": "/ws"})
        assert resp["type"] == "pipeline_registered"
    finally:
        await server.stop()
    record = registry.list()[0]
    assert record.registrant_via_localhost is True


async def test_server_info_reports_remote_access_mode(
    registry,
    store,
    runner,
    project_registry,
    run_monitor,
    deployer,
    verifier,
    session_store,
    tmp_path,
):
    """`server.info` names the active remote-access mode, mirroring `no_auth`
    and `dev_identities`, so a client can surface the connection's real trust
    properties instead of assuming the default trusted-local contract."""
    server = await _build_trust_gate_server(
        registry,
        store,
        runner,
        project_registry,
        run_monitor,
        deployer,
        verifier,
        session_store,
        tmp_path,
    )
    try:
        async with await _connect(server) as ws:
            info = await _send_recv(ws, {"type": "server.info"})
        assert info["remote_access"] is True
    finally:
        await server.stop()


class _UnreachableVerifier:
    """Verifier double that always fails as if Google could not be reached."""

    def verify(self, id_token: str):
        from artalized_server.auth import TokenVerificationUnreachableError

        raise TokenVerificationUnreachableError(
            "could not reach the Google token-verification endpoint: simulated DNS failure"
        )


async def test_auth_handshake_reports_structured_error_when_google_unreachable(
    registry, store, runner, project_registry, run_monitor, deployer, session_store, tmp_path
):
    """AC-003: a transport error verifying against Google (offline, DNS
    failure) is reported as a distinct, structured auth_error -- never an
    unhandled exception or a dropped connection. Exercised for a *non-loopback*
    caller so the id_token is actually verified rather than bypassed."""
    server = WebSocketAPI(
        registry,
        store,
        runner,
        project_registry,
        deployer,
        run_monitor,
        artalized_root=tmp_path,
        verifier=_UnreachableVerifier(),
        session_store=session_store,
    )
    server._is_localhost_connection = lambda ws: False
    await server.start(host="127.0.0.1", port=0)
    try:
        async with await _connect_unauthed(server) as ws:
            resp = await _send_recv(ws, {"type": "auth", "id_token": "any-token"})
            # The connection must survive the transport error -- prove it is
            # still usable by round-tripping another message.
            follow_up = await _send_recv(ws, {"type": "ping"})
        assert resp["type"] == "auth_error"
        assert resp["code"] == "verification_unreachable"
        assert "could not reach" in resp["error"]
        # Still unauthenticated (the failed auth attempt did not bind a
        # session), but the connection itself survived the transport error.
        assert follow_up["type"] == "auth_error"
    finally:
        await server.stop()


async def test_unauthenticated_handler_messages_are_rejected(api):
    """Every non-auth handler is rejected on an unauthenticated connection."""
    payloads = [
        {"type": "register_pipeline", "workspace": "/x"},
        {"type": "trigger_pipeline", "pipeline_id": "any"},
        {"type": "list_pipelines"},
        {"type": "list_projects"},
        {"type": "list_installed_packs", "workspace": "/x"},
        {"type": "list_available_packs"},
        {"type": "list_contracts", "workspace": "/x"},
        {"type": "hitl.get", "run_id": "r", "node_run_id": "n"},
        {"type": "hitl.respond.message", "run_id": "r", "node_run_id": "n", "response": "y"},
        {"type": "hitl.respond.accept", "run_id": "r", "node_run_id": "n"},
        {"type": "add_project", "name": "n", "workspace_path": "/x"},
        {"type": "repair_project_config", "workspace_path": "/x"},
    ]
    async with await _connect_unauthed(api) as ws:
        for payload in payloads:
            resp = await _send_recv(ws, payload)
            assert resp["type"] == "auth_error", (
                f"{payload['type']!r} accepted without auth: {resp}"
            )


async def test_resume_with_known_session_token_authenticates(api, session_store):
    # Pre-create a session as if the client had authed earlier and persisted
    # the session_token client-side.
    session = session_store.create(
        VerifiedIdentity(user_sub="returning-user", email="r@example.com")
    )
    async with await _connect_unauthed(api) as ws:
        resp = await _send_recv(ws, {"type": "resume", "session_token": session.token})
        assert resp["type"] == "auth_ok"
        assert resp["user_id"] == "returning-user"
        # Subsequent handler call now succeeds
        resp = await _send_recv(ws, {"type": "list_pipelines"})
        assert resp["type"] == "pipelines_list"


async def test_resume_with_unknown_session_token_rejected(api):
    async with await _connect_unauthed(api) as ws:
        resp = await _send_recv(ws, {"type": "resume", "session_token": "nope"})
    assert resp["type"] == "auth_error"
    assert "Unknown" in resp["error"]


async def test_resume_with_missing_session_token_rejected(api):
    async with await _connect_unauthed(api) as ws:
        resp = await _send_recv(ws, {"type": "resume"})
    assert resp["type"] == "auth_error"
    assert "Missing required field: session_token" in resp["error"]


# ── REQ-PIPELINE-044 AC-009: no-auth mode (sign-in optional) ────────────────


@pytest.fixture
async def no_auth_api(
    registry,
    store,
    runner,
    project_registry,
    run_monitor,
    deployer,
    verifier,
    session_store,
    tmp_path,
):
    """A WebSocketAPI started with no_auth=True (authentication optional)."""
    server = WebSocketAPI(
        registry,
        store,
        runner,
        project_registry,
        deployer,
        run_monitor,
        artalized_root=tmp_path,
        verifier=verifier,
        session_store=session_store,
        no_auth=True,
    )
    await server.start(host="127.0.0.1", port=0)
    yield server
    await server.stop()


async def test_no_auth_allows_handler_without_any_handshake(no_auth_api):
    """Sign-in is optional in no-auth mode: a handler works with no auth/resume."""
    async with await _connect_unauthed(no_auth_api) as ws:
        resp = await _send_recv(ws, {"type": "list_pipelines"})
        assert resp["type"] == "pipelines_list"


async def test_no_auth_resume_with_unknown_token_authenticates(no_auth_api):
    """An expired/unknown token resumes successfully in no-auth mode."""
    async with await _connect_unauthed(no_auth_api) as ws:
        resp = await _send_recv(ws, {"type": "resume", "session_token": "expired-or-bogus"})
        assert resp["type"] == "auth_ok"
        assert resp["user_id"] == "anonymous"
        resp = await _send_recv(ws, {"type": "list_pipelines"})
        assert resp["type"] == "pipelines_list"


async def test_no_auth_resume_with_missing_token_authenticates(no_auth_api):
    """A missing token resumes successfully in no-auth mode."""
    async with await _connect_unauthed(no_auth_api) as ws:
        resp = await _send_recv(ws, {"type": "resume"})
        assert resp["type"] == "auth_ok"
        assert resp["user_id"] == "anonymous"


async def test_no_auth_resume_reports_principal_user(no_auth_api):
    """Every `auth_ok` on the wire carries `principal`, including this one.

    The no-auth fallback used to hand-build its envelope and omit the field,
    leaving one `auth_ok` shaped unlike all the others and giving a client no way
    to tell "classified as a first-party user" from "not classified at all".
    Both no-auth entries -- a missing token and an unknown one -- are
    pinned because they are separate branches into the same fallback.
    """
    async with await _connect_unauthed(no_auth_api) as ws:
        resp = await _send_recv(ws, {"type": "resume"})
        assert resp["type"] == "auth_ok"
        assert resp["principal"] == "user"
    async with await _connect_unauthed(no_auth_api) as ws:
        resp = await _send_recv(ws, {"type": "resume", "session_token": "expired-or-bogus"})
        assert resp["type"] == "auth_ok"
        assert resp["principal"] == "user"


async def test_no_auth_auth_ok_shape_matches_the_authenticated_one(no_auth_api, api):
    """The no-auth envelope has the same keys as an ordinary authenticated one."""
    async with await _connect_unauthed(no_auth_api) as anonymous:
        anonymous_reply = await _send_recv(anonymous, {"type": "resume"})
    async with await _connect_unauthed(api) as authenticated:
        authed_reply = await _send_recv(authenticated, {"type": "auth", "id_token": "good"})
    assert authed_reply["type"] == "auth_ok"
    assert set(anonymous_reply) == set(authed_reply)


async def test_server_info_reports_the_credential_path(no_auth_api, api):
    """`server.info` names how the server establishes identity.

    A client whose behaviour is identity-derived must be able to see that it is
    talking to a server on which no identity is presented, rather than infer it
    from replies that contradict what it expects.
    """
    async with await _connect_unauthed(no_auth_api) as ws:
        await _send_recv(ws, {"type": "resume"})
        info = await _send_recv(ws, {"type": "server.info"})
    assert info["no_auth"] is True
    assert info["dev_identities"] is False
    async with await _connect(api) as ws:
        info = await _send_recv(ws, {"type": "server.info"})
    assert info["no_auth"] is False
    assert info["dev_identities"] is False


async def test_no_auth_reuses_single_anonymous_session(no_auth_api, session_store):
    """All anonymous connections share one synthetic session (no table growth)."""
    async with (
        await _connect_unauthed(no_auth_api) as ws1,
        await _connect_unauthed(no_auth_api) as ws2,
    ):
        r1 = await _send_recv(ws1, {"type": "resume"})
        r2 = await _send_recv(ws2, {"type": "resume"})
        assert r1["session_token"] == r2["session_token"]
        assert len(session_store) == 1


async def test_no_auth_anonymous_session_cannot_restart_server(no_auth_api):
    """Review finding #1: an anonymous (unauthenticated) caller must not reach
    admin lifecycle endpoints, even though owner_email is unset on this fixture."""
    async with await _connect_unauthed(no_auth_api) as ws:
        await _send_recv(ws, {"type": "resume"})
        resp = await _send_recv(ws, {"type": "admin_restart"})
        assert resp["type"] == "error"
        assert resp["code"] == "not_authorized"


async def test_broadcast_targets_only_authenticated_connections(api):
    authed = await _connect(api)
    unauthed = await _connect_unauthed(api)
    try:
        # Give the server a beat to register both ws.
        await asyncio.sleep(0.05)
        await api.broadcast({"type": "ping", "value": 42})
        # The authed client receives the broadcast.
        msg = json.loads(await asyncio.wait_for(authed.recv(), timeout=1.0))
        assert msg == {"type": "ping", "value": 42}
        # The unauth'd client must NOT receive it. Verify by racing recv with
        # a short timeout.
        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(unauthed.recv(), timeout=0.2)
    finally:
        await authed.close()
        await unauthed.close()


async def test_repair_project_config_rejects_relative_path(api):
    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "repair_project_config",
                "workspace_path": "relative/ws",
            },
        )

    assert resp["type"] == "error"
    assert resp["field"] == "workspace_path"
    assert "absolute" in resp["message"]


async def test_repair_project_config_rejects_missing_path(api, tmp_path):
    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "repair_project_config",
                "workspace_path": str(tmp_path / "nope"),
            },
        )

    assert resp["type"] == "error"
    assert resp["field"] == "workspace_path"


# ---------------------------------------------------------------------------
# REQ-SERVER-002: runs.* endpoint tests (AC-001 through AC-007)
# ---------------------------------------------------------------------------


def _seed_run_data(db_path: Path, pipeline_id: str, project_id: str) -> dict:
    """Seed the DB with one branch, one run, and one node run; return IDs."""
    import sqlite3 as _sqlite3

    branch_id = "branch-seed-1"
    run_id = "run-seed-1"
    snap_id = "snap-seed-1"

    conn = _sqlite3.connect(db_path)
    conn.execute("PRAGMA foreign_keys = OFF")

    conn.execute(
        "INSERT OR IGNORE INTO dag_snapshots (id, pipeline_id, nodes, edges, created_at) "
        "VALUES (?, ?, ?, ?, '2026-01-01Z')",
        (snap_id, pipeline_id, '[{"id":"build","type":"workflow"}]', "[]"),
    )
    conn.execute(
        "INSERT OR IGNORE INTO branches (id, pipeline_id, branch_name, "
        "max_concurrent_runs, on_cap_reached, created_at) "
        "VALUES (?, ?, 'main', 1, 'queue', '2026-01-01Z')",
        (branch_id, pipeline_id),
    )
    conn.execute(
        "INSERT OR IGNORE INTO runs "
        "(id, pipeline_id, branch_id, run_number, trigger_source, dag_snapshot_id, "
        "status, start_timestamp) "
        "VALUES (?, ?, ?, 1, 'api', ?, 'running', '2026-04-01T00:00:00Z')",
        (run_id, pipeline_id, branch_id, snap_id),
    )
    conn.execute(
        "INSERT OR IGNORE INTO node_runs "
        "(id, run_id, node_id, status, start_timestamp, output, output_detail) "
        "VALUES ('nr-1', ?, 'build', 'completed', '2026-04-01T00:00:01Z', ?, ?)",
        (run_id, "build output line\n", '{"kind": "script"}'),
    )
    conn.commit()
    conn.close()
    return {"branch_id": branch_id, "run_id": run_id, "snap_id": snap_id}


# -- register_pipeline now snapshots the DAG -----------------------------------


async def test_register_pipeline_saves_dag_snapshot(api, run_monitor, tmp_path):
    workspace = tmp_path / "ws-snap"
    workspace.mkdir()
    pipeline_dir = workspace / ".artalized" / "pipelines"
    pipeline_dir.mkdir(parents=True)
    (pipeline_dir / "dev.yaml").write_text(
        "pipeline:\n  id: t\n  nodes:\n"
        "    build:\n      type: workflow\n      contract: x\n"
        "    test:\n      type: workflow\n      contract: y\n"
        '      input:\n        built: "${nodes.build.output}"\n'
    )

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "register_pipeline",
                "workspace": str(workspace),
                "pipeline_config": ".artalized/pipelines/dev.yaml",
            },
        )

    assert resp["type"] == "pipeline_registered"
    pipeline_id = resp["pipeline_id"]
    snap = run_monitor.latest_snapshot_for_pipeline(pipeline_id)
    assert snap is not None
    node_ids = {n["id"] for n in snap["nodes"]}
    assert node_ids == {"build", "test"}
    edge_tuples = {(e["source"], e["target"]) for e in snap["edges"]}
    assert ("build", "test") in edge_tuples


async def test_register_pipeline_saves_empty_snapshot_when_yaml_missing(api, run_monitor, tmp_path):
    workspace = tmp_path / "ws-nosnap"
    workspace.mkdir()

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "register_pipeline",
                "workspace": str(workspace),
                "pipeline_config": ".artalized/pipelines/missing.yaml",
            },
        )

    assert resp["type"] == "pipeline_registered"
    pipeline_id = resp["pipeline_id"]
    snap = run_monitor.latest_snapshot_for_pipeline(pipeline_id)
    assert snap is not None
    assert snap["nodes"] == []
    assert snap["edges"] == []


# -- REQ-PIPELINE-015: auto_start --------------------------------------------


async def _wait_until(predicate, *, timeout: float = 1.0, interval: float = 0.01) -> None:
    """Poll `predicate()` until truthy or `timeout` elapses.

    A fixed `asyncio.sleep()` before asserting a `create_task`'d effect happened is a
    flaky-test pattern under load: the scheduled task has only been *given a chance* to
    run, not guaranteed to have completed, and a busy or throttled CI runner can miss a
    window that a quiet local machine never does. Polling asserts on the actual
    condition instead of a fixed clock duration.
    """
    deadline = asyncio.get_event_loop().time() + timeout
    while not predicate():
        if asyncio.get_event_loop().time() >= deadline:
            return
        await asyncio.sleep(interval)


def _record_runner_calls(api: WebSocketAPI) -> list[str]:
    """Replace `api._runner.run` with a recorder. Returns the call log."""
    triggered: list[str] = []

    async def _record(
        pid: str,
        run_id: str | None = None,
        binding_profile: str | None = None,
    ) -> None:
        triggered.append(pid)

    api._runner.run = _record  # type: ignore[method-assign]
    return triggered


def _write_pipeline_yaml(workspace: Path, *, auto_start: bool | None) -> None:
    pipeline_dir = workspace / ".artalized" / "pipelines"
    pipeline_dir.mkdir(parents=True)
    auto_line = (
        f"  auto_start: {'true' if auto_start else 'false'}\n" if auto_start is not None else ""
    )
    (pipeline_dir / "dev.yaml").write_text(
        "pipeline:\n"
        "  id: t\n"
        ""
        f"{auto_line}"
        "  nodes:\n"
        "    build:\n"
        "      type: workflow\n"
        "      contract: x\n"
    )


async def test_register_pipeline_with_auto_start_true_triggers_run(api, tmp_path):
    """AC-002: register with auto_start: true dispatches a run for the new pipeline."""
    workspace = tmp_path / "ws-auto-on"
    _write_pipeline_yaml(workspace, auto_start=True)
    triggered = _record_runner_calls(api)

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "register_pipeline",
                "workspace": str(workspace),
                "pipeline_config": ".artalized/pipelines/dev.yaml",
            },
        )

    assert resp["type"] == "pipeline_registered"
    # Poll rather than sleep-then-assert: the create_task'd auto-trigger only needs to
    # have been *scheduled*, and a fixed sleep is a flake under a busy/throttled runner.
    await _wait_until(lambda: triggered != [])
    assert triggered == [resp["pipeline_id"]]


async def test_register_pipeline_with_auto_start_false_does_not_trigger_run(api, tmp_path):
    """AC-002, AC-004: register with auto_start: false leaves the pipeline idle."""
    workspace = tmp_path / "ws-auto-off"
    _write_pipeline_yaml(workspace, auto_start=False)
    triggered = _record_runner_calls(api)

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "register_pipeline",
                "workspace": str(workspace),
                "pipeline_config": ".artalized/pipelines/dev.yaml",
            },
        )

    assert resp["type"] == "pipeline_registered"
    await asyncio.sleep(0.05)
    assert triggered == []


async def test_register_pipeline_without_auto_start_field_does_not_trigger_run(api, tmp_path):
    """AC-004: a YAML predating the feature (no auto_start) defaults to manual-start."""
    workspace = tmp_path / "ws-auto-absent"
    _write_pipeline_yaml(workspace, auto_start=None)
    triggered = _record_runner_calls(api)

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "register_pipeline",
                "workspace": str(workspace),
                "pipeline_config": ".artalized/pipelines/dev.yaml",
            },
        )

    assert resp["type"] == "pipeline_registered"
    await asyncio.sleep(0.05)
    assert triggered == []


async def test_register_pipeline_with_missing_yaml_does_not_trigger_run(api, tmp_path):
    """A missing YAML file must not crash the register handler nor trigger a run."""
    workspace = tmp_path / "ws-auto-missing"
    workspace.mkdir()
    triggered = _record_runner_calls(api)

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "register_pipeline",
                "workspace": str(workspace),
                "pipeline_config": ".artalized/pipelines/missing.yaml",
            },
        )

    assert resp["type"] == "pipeline_registered"
    await asyncio.sleep(0.05)
    assert triggered == []


async def test_pipeline_read_with_auto_start_does_not_trigger_run(api, tmp_path):
    """AC-003: pipeline.read is read-only — auto_start: true in the YAML must not activate the pipeline."""
    workspace = tmp_path / "ws-read-only"
    _write_pipeline_yaml(workspace, auto_start=True)
    triggered = _record_runner_calls(api)

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "pipeline.read",
                "workspace": str(workspace),
                "pipeline_config": ".artalized/pipelines/dev.yaml",
            },
        )

    assert resp["type"] == "pipeline.read_ok"
    assert "auto_start: true" in resp["yaml"]
    await asyncio.sleep(0.05)
    assert triggered == []


# -- runs.list (AC-001, AC-006) ------------------------------------------------


async def test_runs_list_returns_empty_list(
    api, run_monitor, store, project_registry, registry, tmp_path
):
    ws_dir = tmp_path / "ws-list"
    ws_dir.mkdir()
    project = project_registry.register("list-proj", str(ws_dir))
    pipeline = registry.register(str(ws_dir), "pipeline.yaml")

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "runs.list",
                "pipeline_id": pipeline.id,
                "project_id": project.id,
            },
        )

    assert resp["type"] == "runs_list"
    assert resp["runs"] == []
    assert resp["has_more"] is False


async def test_runs_list_echoes_request_id(
    api, run_monitor, store, project_registry, registry, tmp_path
):
    ws_dir = tmp_path / "ws-list-echo"
    ws_dir.mkdir()
    project = project_registry.register("list-proj-echo", str(ws_dir))
    pipeline = registry.register(str(ws_dir), "pipeline.yaml")
    request = {
        "type": "runs.list",
        "pipeline_id": pipeline.id,
        "project_id": project.id,
    }

    async with await _connect(api) as ws:
        with_id = await _send_recv(ws, {**request, "request_id": "req-42"})
        without_id = await _send_recv(ws, request)

    assert with_id["type"] == "runs_list"
    assert with_id.get("request_id") == "req-42"
    assert without_id["type"] == "runs_list"
    assert "request_id" not in without_id


async def test_runs_list_returns_seeded_runs(
    api, run_monitor, store, project_registry, registry, tmp_path
):
    ws_dir = tmp_path / "ws-list2"
    ws_dir.mkdir()
    project = project_registry.register("list-proj2", str(ws_dir))
    pipeline = registry.register(str(ws_dir), "pipeline.yaml")
    _seed_run_data(store._db_path, pipeline.id, project.id)

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "runs.list",
                "pipeline_id": pipeline.id,
                "project_id": project.id,
            },
        )

    assert resp["type"] == "runs_list"
    assert len(resp["runs"]) == 1
    assert resp["runs"][0]["id"] == "run-seed-1"


async def test_runs_list_survives_a_deleted_branch(
    api, run_monitor, store, project_registry, registry, tmp_path
):
    """bug-010 candidate 2: a run whose branch row no longer resolves must
    still be listed (with a null branch_name) rather than silently dropped
    by an INNER JOIN. Regression: `list_runs` used to inner-join `branches`."""
    ws_dir = tmp_path / "ws-orphan-branch"
    ws_dir.mkdir()
    project = project_registry.register("orphan-branch-proj", str(ws_dir))
    pipeline = registry.register(str(ws_dir), "pipeline.yaml")
    ids = _seed_run_data(store._db_path, pipeline.id, project.id)

    import sqlite3 as _sqlite3

    conn = _sqlite3.connect(store._db_path)
    conn.execute("PRAGMA foreign_keys = OFF")
    conn.execute("DELETE FROM branches WHERE id = ?", (ids["branch_id"],))
    conn.commit()
    conn.close()

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "runs.list",
                "pipeline_id": pipeline.id,
                "project_id": project.id,
            },
        )

    assert resp["type"] == "runs_list"
    assert len(resp["runs"]) == 1
    assert resp["runs"][0]["id"] == "run-seed-1"
    assert resp["runs"][0]["branch_name"] is None


async def test_runs_list_tolerates_trailing_slash_workspace_path(
    api, run_monitor, store, project_registry, registry, tmp_path
):
    """bug-010 candidate 3: the project-scope join compares `workspace_path`
    by string equality. A project and a pipeline registered with the same
    real path but differing surface spelling (here, a trailing slash --
    the same mismatch a git worktree checkout can produce) must still
    resolve to the same project scope, because both registries canonicalize
    the path with `os.path.realpath` at write time."""
    ws_dir = tmp_path / "ws-trailing-slash"
    ws_dir.mkdir()
    project = project_registry.register("trailing-slash-proj", str(ws_dir) + "/")
    pipeline = registry.register(str(ws_dir), "pipeline.yaml")
    _seed_run_data(store._db_path, pipeline.id, project.id)

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "runs.list",
                "pipeline_id": pipeline.id,
                "project_id": project.id,
            },
        )

    assert resp["type"] == "runs_list"
    assert len(resp["runs"]) == 1
    assert resp["runs"][0]["id"] == "run-seed-1"


async def test_runs_list_missing_project_id_returns_error(api):
    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "runs.list",
                "pipeline_id": "some-pipeline",
            },
        )

    assert resp["type"] == "error"
    assert resp["field"] == "project_id"


async def test_runs_list_invalid_page_returns_error(api):
    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "runs.list",
                "pipeline_id": "p",
                "project_id": "q",
                "page": -1,
            },
        )

    assert resp["type"] == "error"
    assert resp["field"] == "page"


async def test_runs_list_malformed_since_returns_error(api):
    """AC-005: a malformed `since` timestamp returns a structured error instead
    of silently degrading to a lexicographic string comparison in SQL."""
    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "runs.list",
                "pipeline_id": "p",
                "project_id": "q",
                "since": "banana",
            },
        )

    assert resp["type"] == "error"
    assert resp["field"] == "since"


async def test_runs_list_malformed_until_returns_error(api):
    """AC-005: a malformed `until` timestamp returns a structured error."""
    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "runs.list",
                "pipeline_id": "p",
                "project_id": "q",
                "until": "not-a-date",
            },
        )

    assert resp["type"] == "error"
    assert resp["field"] == "until"


async def test_runs_list_invalid_status_returns_error(api):
    """AC-005: an unknown `status` filter returns a structured error rather than
    matching zero rows and looking like an empty result set."""
    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "runs.list",
                "pipeline_id": "p",
                "project_id": "q",
                "status": "sleeping",
            },
        )

    assert resp["type"] == "error"
    assert resp["field"] == "status"


async def test_runs_list_valid_since_until_status_accepted(
    api, run_monitor, store, project_registry, registry, tmp_path
):
    """A well-formed ISO-8601 `since`/`until` and a known `status` pass
    validation and return a normal runs_list response (no false rejection)."""
    ws_dir = tmp_path / "ws-valid-filters"
    ws_dir.mkdir()
    project = project_registry.register("valid-filters-proj", str(ws_dir))
    pipeline = registry.register(str(ws_dir), "pipeline.yaml")

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "runs.list",
                "pipeline_id": pipeline.id,
                "project_id": project.id,
                "since": "2026-01-01T00:00:00Z",
                "until": "2026-12-31T23:59:59Z",
                "status": "running",
            },
        )

    assert resp["type"] == "runs_list"


def _seed_run_at(
    db_path: Path,
    pipeline_id: str,
    project_id: str,
    run_id: str,
    start_timestamp: str,
    run_number: int,
) -> None:
    """Seed one run at an exact `start_timestamp` (shared branch/snapshot)."""
    import sqlite3 as _sqlite3

    branch_id = "branch-boundary"
    snap_id = "snap-boundary"
    conn = _sqlite3.connect(db_path)
    conn.execute("PRAGMA foreign_keys = OFF")
    conn.execute(
        "INSERT OR IGNORE INTO dag_snapshots (id, pipeline_id, nodes, edges, created_at) "
        "VALUES (?, ?, '[]', '[]', '2026-01-01Z')",
        (snap_id, pipeline_id),
    )
    conn.execute(
        "INSERT OR IGNORE INTO branches (id, pipeline_id, branch_name, "
        "max_concurrent_runs, on_cap_reached, created_at) "
        "VALUES (?, ?, 'main', 1, 'queue', '2026-01-01Z')",
        (branch_id, pipeline_id),
    )
    conn.execute(
        "INSERT INTO runs "
        "(id, pipeline_id, branch_id, run_number, trigger_source, dag_snapshot_id, "
        "status, start_timestamp) "
        "VALUES (?, ?, ?, ?, 'api', ?, 'running', ?)",
        (run_id, pipeline_id, branch_id, run_number, snap_id, start_timestamp),
    )
    conn.commit()
    conn.close()


async def test_runs_list_until_noncanonical_offset_includes_boundary_run(
    api, run_monitor, store, project_registry, registry, tmp_path
):
    """bug-002: an `until` written with a numeric `+00:00` offset (a valid
    ISO-8601 form a date picker may emit) must include a run stored at the same
    instant in canonical `...Z` microsecond form, not exclude it via a raw
    lexicographic string comparison."""
    ws_dir = tmp_path / "ws-boundary-offset"
    ws_dir.mkdir()
    project = project_registry.register("boundary-offset-proj", str(ws_dir))
    pipeline = registry.register(str(ws_dir), "pipeline.yaml")
    # Stored form matches run_monitor._now_iso8601: Z suffix, 6-digit microseconds.
    _seed_run_at(
        store._db_path, pipeline.id, project.id, "run-boundary", "2026-06-01T05:00:00.000000Z", 1
    )

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "runs.list",
                "pipeline_id": pipeline.id,
                "project_id": project.id,
                "until": "2026-06-01T05:00:00+00:00",
            },
        )

    assert resp["type"] == "runs_list"
    assert [r["id"] for r in resp["runs"]] == ["run-boundary"]


async def test_runs_list_since_until_no_microseconds_filters_by_instant(
    api, run_monitor, store, project_registry, registry, tmp_path
):
    """bug-002: `since`/`until` without microseconds must filter temporally --
    the boundary-second run is included and a run half a second later is
    excluded by the inclusive upper bound."""
    ws_dir = tmp_path / "ws-boundary-nomicro"
    ws_dir.mkdir()
    project = project_registry.register("boundary-nomicro-proj", str(ws_dir))
    pipeline = registry.register(str(ws_dir), "pipeline.yaml")
    _seed_run_at(
        store._db_path, pipeline.id, project.id, "run-at-boundary", "2026-06-01T05:00:00.000000Z", 1
    )
    _seed_run_at(
        store._db_path,
        pipeline.id,
        project.id,
        "run-after-boundary",
        "2026-06-01T05:00:00.500000Z",
        2,
    )

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "runs.list",
                "pipeline_id": pipeline.id,
                "project_id": project.id,
                "since": "2026-06-01T05:00:00Z",
                "until": "2026-06-01T05:00:00Z",
            },
        )

    assert resp["type"] == "runs_list"
    assert [r["id"] for r in resp["runs"]] == ["run-at-boundary"]


async def test_runs_list_since_offset_converted_to_utc(
    api, run_monitor, store, project_registry, registry, tmp_path
):
    """bug-002: a non-UTC offset `since` is converted to the equivalent UTC
    instant before comparison (07:00+02:00 == 05:00Z includes the boundary
    run)."""
    ws_dir = tmp_path / "ws-boundary-offset-tz"
    ws_dir.mkdir()
    project = project_registry.register("boundary-offset-tz-proj", str(ws_dir))
    pipeline = registry.register(str(ws_dir), "pipeline.yaml")
    _seed_run_at(
        store._db_path, pipeline.id, project.id, "run-boundary-tz", "2026-06-01T05:00:00.000000Z", 1
    )

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "runs.list",
                "pipeline_id": pipeline.id,
                "project_id": project.id,
                "since": "2026-06-01T07:00:00+02:00",
            },
        )

    assert resp["type"] == "runs_list"
    assert [r["id"] for r in resp["runs"]] == ["run-boundary-tz"]


async def test_runs_list_pagination_bounded(
    api, run_monitor, store, project_registry, registry, tmp_path
):
    from artalized_server.run_monitor import _MAX_PAGE_SIZE

    ws_dir = tmp_path / "ws-page"
    ws_dir.mkdir()
    project = project_registry.register("page-proj", str(ws_dir))
    pipeline = registry.register(str(ws_dir), "pipeline.yaml")

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "runs.list",
                "pipeline_id": pipeline.id,
                "project_id": project.id,
                "page_size": _MAX_PAGE_SIZE + 1000,
            },
        )

    assert resp["type"] == "runs_list"
    assert "has_more" in resp


# -- runs.get (AC-002) ---------------------------------------------------------


async def test_runs_get_found(api, run_monitor, store, project_registry, registry, tmp_path):
    ws_dir = tmp_path / "ws-get"
    ws_dir.mkdir()
    project = project_registry.register("get-proj", str(ws_dir))
    pipeline = registry.register(str(ws_dir), "pipeline.yaml")
    _seed_run_data(store._db_path, pipeline.id, project.id)

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "runs.get",
                "run_id": "run-seed-1",
                "project_id": project.id,
            },
        )

    assert resp["type"] == "run"
    assert resp["run"]["id"] == "run-seed-1"
    assert len(resp["run"]["node_runs"]) == 1
    node_run = resp["run"]["node_runs"][0]
    assert node_run["node_id"] == "build"
    # REQ-PIPELINE-057: per-node output + detail surfaced via runs.get.
    assert node_run["output"] == "build output line\n"
    assert node_run["output_detail"] == '{"kind": "script"}'


def _name_seeded_dag_node(db_path: Path, node_id: str, node_name: str) -> None:
    """Give the seeded DAG snapshot's node a display ``name:``."""
    import sqlite3 as _sqlite3

    conn = _sqlite3.connect(db_path)
    conn.execute(
        "UPDATE dag_snapshots SET nodes = ? WHERE id = 'snap-seed-1'",
        (json.dumps([{"id": node_id, "type": "workflow", "name": node_name}]),),
    )
    conn.commit()
    conn.close()


async def test_runs_get_node_runs_carry_the_display_name(
    api, run_monitor, store, project_registry, registry, tmp_path
):
    # REQ-CLI-017 AC-003: `runs status` and `runs attach` are two halves of one
    # verb and must describe a run identically. `node_run_state_changed` already
    # resolves a display `node_name`; the runs.get row shape has no such column,
    # so the server resolves it here rather than letting each consumer guess.
    ws_dir = tmp_path / "ws-get-names"
    ws_dir.mkdir()
    project = project_registry.register("get-names-proj", str(ws_dir))
    pipeline = registry.register(str(ws_dir), "pipeline.yaml")
    _seed_run_data(store._db_path, pipeline.id, project.id)
    _name_seeded_dag_node(store._db_path, "build", "Building the artifacts")

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "runs.get",
                "run_id": "run-seed-1",
                "project_id": project.id,
            },
        )

    assert resp["run"]["node_runs"][0]["node_name"] == "Building the artifacts"


async def test_runs_get_node_name_falls_back_to_the_id_when_unnamed(
    api, run_monitor, store, project_registry, registry, tmp_path
):
    # The seeded DAG node declares no `name:`, so the field is present and
    # carries the id — the same fallback the event emitters apply.
    ws_dir = tmp_path / "ws-get-unnamed"
    ws_dir.mkdir()
    project = project_registry.register("get-unnamed-proj", str(ws_dir))
    pipeline = registry.register(str(ws_dir), "pipeline.yaml")
    _seed_run_data(store._db_path, pipeline.id, project.id)

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "runs.get",
                "run_id": "run-seed-1",
                "project_id": project.id,
            },
        )

    assert resp["run"]["node_runs"][0]["node_name"] == "build"


async def test_runs_get_unknown_run_returns_error(api, project_registry, tmp_path):
    ws_dir = tmp_path / "ws-get2"
    ws_dir.mkdir()
    project = project_registry.register("get-proj2", str(ws_dir))

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "runs.get",
                "run_id": "nonexistent",
                "project_id": project.id,
            },
        )

    assert resp["type"] == "error"
    assert resp["code"] == "not_found"


async def test_runs_get_wrong_project_returns_error(
    api, run_monitor, store, project_registry, registry, tmp_path
):
    ws_dir = tmp_path / "ws-get3"
    ws_dir.mkdir()
    project = project_registry.register("get-proj3", str(ws_dir))
    pipeline = registry.register(str(ws_dir), "pipeline.yaml")
    _seed_run_data(store._db_path, pipeline.id, project.id)

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "runs.get",
                "run_id": "run-seed-1",
                "project_id": "wrong-project-id",
            },
        )

    assert resp["type"] == "error"
    assert resp["code"] == "not_found"


async def test_runs_get_missing_run_id_returns_error(api):
    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "runs.get",
                "project_id": "some-project",
            },
        )

    assert resp["type"] == "error"
    assert resp["field"] == "run_id"


# -- runs.dag (AC-003) ---------------------------------------------------------


async def test_runs_dag_returns_annotated_dag(
    api, run_monitor, store, project_registry, registry, tmp_path
):
    ws_dir = tmp_path / "ws-dag"
    ws_dir.mkdir()
    project = project_registry.register("dag-proj", str(ws_dir))
    pipeline = registry.register(str(ws_dir), "pipeline.yaml")
    _seed_run_data(store._db_path, pipeline.id, project.id)

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "runs.dag",
                "run_id": "run-seed-1",
                "project_id": project.id,
            },
        )

    assert resp["type"] == "run_dag"
    dag = resp["dag"]
    assert dag["run_id"] == "run-seed-1"
    node_map = {n["id"]: n for n in dag["nodes"]}
    assert "build" in node_map
    assert node_map["build"]["run_state"] == "completed"


async def test_runs_dag_scoped_reply_echoes_scope_and_unknown_scope_errors(
    api, run_monitor, store, project_registry, registry, tmp_path
):
    ws_dir = tmp_path / "ws-dag-scope"
    ws_dir.mkdir()
    project = project_registry.register("dag-scope-proj", str(ws_dir))
    pipeline = registry.register(str(ws_dir), "pipeline.yaml")
    _seed_run_data(store._db_path, pipeline.id, project.id)

    async with await _connect(api) as ws:
        bare = await _send_recv(
            ws, {"type": "runs.dag", "run_id": "run-seed-1", "project_id": project.id}
        )
        unknown = await _send_recv(
            ws,
            {
                "type": "runs.dag",
                "run_id": "run-seed-1",
                "project_id": project.id,
                "variable_scope": "run-seed-1/missing",
            },
        )

    assert bare["dag"]["variable_scope"] == "run-seed-1"
    assert unknown["type"] == "error"
    assert unknown["code"] == "scope_not_found"
    assert unknown["variable_scope"] == "run-seed-1/missing"


async def test_runs_dag_depth_two_scope_returns_callee_nodes_scopes_and_urgency(
    api, run_monitor, store, project_registry, registry, tmp_path
):
    """bug-007: a valid nested scope returns that callee's DAG with its own roll-ups."""
    ws_dir = tmp_path / "ws-dag-depth2"
    ws_dir.mkdir()
    project = project_registry.register("dag-depth2-proj", str(ws_dir))
    pipeline = registry.register(str(ws_dir), "pipeline.yaml")
    leaf = {"nodes": [{"id": "leaf", "type": "script", "config": {}}], "edges": []}
    middle = {
        "nodes": [{"id": "inner", "type": "pipeline", "config": {"pipeline": "leaf"}}],
        "edges": [],
        "sub_dags": {"inner": leaf},
    }
    snapshot_id = run_monitor.save_dag_snapshot(
        pipeline.id,
        [{"id": "outer", "type": "pipeline", "config": {"pipeline": "middle"}}],
        [],
        {"outer": middle},
    )
    conn = sqlite3.connect(store._db_path)
    conn.execute("PRAGMA foreign_keys = OFF")
    conn.execute(
        "INSERT INTO branches (id, pipeline_id, branch_name, max_concurrent_runs, "
        "on_cap_reached, created_at) VALUES ('b-d2', ?, 'main', 1, 'queue', '2026-01-01Z')",
        (pipeline.id,),
    )
    conn.execute(
        "INSERT INTO runs (id, pipeline_id, branch_id, run_number, trigger_source, "
        "dag_snapshot_id, status, start_timestamp) "
        "VALUES ('run-d2', ?, 'b-d2', 1, 'api', ?, 'running', '2026-04-01T00:00:00Z')",
        (pipeline.id, snapshot_id),
    )
    for row_id, node_id, status, scope in (
        ("nr-d2-0", "outer", "running", "run-d2"),
        ("nr-d2-1", "inner", "running", "run-d2/outer"),
        ("nr-d2-2", "leaf", "hitl_needed", "run-d2/outer/inner"),
    ):
        conn.execute(
            "INSERT INTO node_runs (id, run_id, node_id, status, start_timestamp, "
            "variable_scope) VALUES (?, 'run-d2', ?, ?, '2026-04-01T00:00:01Z', ?)",
            (row_id, node_id, status, scope),
        )
    conn.commit()
    conn.close()

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "runs.dag",
                "run_id": "run-d2",
                "project_id": project.id,
                "variable_scope": "run-d2/outer",
            },
        )

    dag = resp["dag"]
    assert dag["variable_scope"] == "run-d2/outer"
    assert [n["id"] for n in dag["nodes"]] == ["inner"]
    inner = dag["nodes"][0]
    assert inner["sub_run_scopes"] == ["run-d2/outer/inner"]
    assert inner["sub_run_urgency"] == "waiting_for_input"
    assert inner["config"] == {"pipeline": "leaf"}


async def test_runs_dag_unknown_run_returns_error(api, project_registry, tmp_path):
    ws_dir = tmp_path / "ws-dag2"
    ws_dir.mkdir()
    project = project_registry.register("dag-proj2", str(ws_dir))

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "runs.dag",
                "run_id": "nonexistent",
                "project_id": project.id,
            },
        )

    assert resp["type"] == "error"
    assert resp["code"] == "not_found"


# -- runs.cancel (AC-006) ------------------------------------------------------


def _seed_open_hitl_turn(store, pipeline_id, run_id, node_run_id, node_id, variable_scope=None):
    """Add a paused (hitl_needed) node run plus an open HITL turn to a run.

    ``variable_scope`` seeds the boundary discriminator; pass
    ``f"{run_id}/<key>"`` for a HITL node that lives inside a subpipeline.
    """
    item = HitLItem.new(
        pipeline_id,
        "Approve this step?",
        run_id=run_id,
        node_run_id=node_run_id,
        node_label="gate",
    )
    store.save_hitl_item(item)
    conn = store._require_open()
    conn.execute("PRAGMA foreign_keys = OFF")
    conn.execute(
        "INSERT INTO node_runs "
        "(id, run_id, node_id, status, start_timestamp, variable_scope) "
        "VALUES (?, ?, ?, 'hitl_needed', '2026-04-01T00:00:02Z', ?)",
        (node_run_id, run_id, node_id, variable_scope),
    )
    conn.commit()


async def test_runs_cancel_transitions_run_and_closes_hitl_turn(
    api, run_monitor, store, project_registry, registry, tmp_path
):
    ws_dir = tmp_path / "ws-cancel"
    ws_dir.mkdir()
    project = project_registry.register("cancel-proj", str(ws_dir))
    pipeline = registry.register(str(ws_dir), "pipeline.yaml")
    seeded = _seed_run_data(store._db_path, pipeline.id, project.id)
    run_id = seeded["run_id"]
    _seed_open_hitl_turn(store, pipeline.id, run_id, "nr-hitl", "gate")

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "runs.cancel",
                "run_id": run_id,
                "project_id": project.id,
            },
        )

    assert resp["type"] == "runs.cancel_ok"
    assert resp["run_id"] == run_id
    assert resp["status"] == "cancelled"

    state = run_monitor.get_run_state(run_id)
    assert state["status"] == "cancelled"

    closed = store.get_hitl_item_by_node_run(run_id, "nr-hitl")
    assert closed.status == HitLStatus.RESOLVED


async def test_runs_cancel_announces_the_cancelled_run_so_it_is_audited(
    api, runner, run_monitor, store, project_registry, registry, tmp_path
):
    """REQ-PIPELINE-107: a cancelled run is audited like any other terminal run."""
    ws_dir = tmp_path / "ws-cancel-audit"
    ws_dir.mkdir()
    project = project_registry.register("cancel-audit-proj", str(ws_dir))
    pipeline = registry.register(str(ws_dir), "pipeline.yaml")
    run_id = _seed_run_data(store._db_path, pipeline.id, project.id)["run_id"]
    announced: list[str] = []
    runner.add_run_terminal_listener(announced.append)

    async with await _connect(api) as ws:
        await _send_recv(ws, {"type": "runs.cancel", "run_id": run_id, "project_id": project.id})

    assert announced == [run_id]
    assert run_monitor.get_run_state(run_id)["status"] == "cancelled"


class _ShutdownSlowEngine:
    """A stand-in engine process that finishes a node execution while it is shutting down.

    `terminate` is ignored and `wait` times out, so the runner's cancel escalates to
    `kill` and returns at once -- the real SIGKILL path, where nothing waits for the
    process to be gone. The pipeline_fn thread then records the late node execution
    and only afterwards reports the process dead.
    """

    def __init__(self) -> None:
        self.killed = threading.Event()

    def terminate(self) -> None:
        pass

    def wait(self, timeout: float | None = None) -> int:
        raise subprocess.TimeoutExpired("engine", timeout or 0)

    def kill(self) -> None:
        self.killed.set()


async def test_runs_cancel_announces_a_driven_run_only_after_its_engine_has_stopped(
    api, runner, run_monitor, store, project_registry, registry, tmp_path
):
    """REQ-PIPELINE-107 bug-001: a node execution that finishes while the cancelled
    run's engine shuts down is recorded before the run is announced for audit, and the
    run is announced once -- by the runner loop driving it, not by the cancel handler.
    """
    ws_dir = tmp_path / "ws-cancel-late-node"
    ws_dir.mkdir()
    project = project_registry.register("cancel-late-proj", str(ws_dir))
    pipeline = registry.register(str(ws_dir), "pipeline.yaml")
    run_id = _seed_run_data(store._db_path, pipeline.id, project.id)["run_id"]
    engine = _ShutdownSlowEngine()
    registered = threading.Event()

    def engine_fn(pipeline_id, workspace_path, pipeline_config, *, process_registry=None, **kw):
        process_registry.register(kw["run_id"], engine)
        registered.set()
        engine.killed.wait(timeout=10)
        time.sleep(0.2)  # the engine is still writing its last node execution
        conn = sqlite3.connect(store._db_path)
        conn.execute(
            "INSERT INTO node_runs (id, run_id, node_id, status, start_timestamp, output) "
            "VALUES ('nr-late', ?, 'late', 'completed', '2026-04-01T00:00:02Z', 'done')",
            (kw["run_id"],),
        )
        conn.commit()
        conn.close()
        process_registry.unregister(kw["run_id"])
        raise RuntimeError("subprocess died: rc=-9")

    runner._pipeline_fn = engine_fn
    runner._subprocess_mode = True
    runner._run_writer = run_monitor
    announced: list[tuple[str, set[str]]] = []

    def record_announcement(announced_run_id: str) -> None:
        node_runs = run_monitor.get_run_with_node_runs(announced_run_id, project.id)["node_runs"]
        announced.append((announced_run_id, {node_run["id"] for node_run in node_runs}))

    runner.add_run_terminal_listener(record_announcement)
    run_task = asyncio.ensure_future(runner.run(pipeline.id, run_id=run_id))
    assert await asyncio.to_thread(registered.wait, 10)

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws, {"type": "runs.cancel", "run_id": run_id, "project_id": project.id}
        )
    assert resp["type"] == "runs.cancel_ok"
    await asyncio.wait_for(run_task, timeout=10)

    assert announced == [(run_id, {"nr-1", "nr-late"})]
    assert run_monitor.get_run_state(run_id)["status"] == "cancelled"


@pytest.mark.usefixtures("manual_state_poll")
async def test_runs_cancel_pushes_node_run_state_changed_to_subscribers(
    api, run_monitor, store, project_registry, registry, tmp_path
):
    ws_dir = tmp_path / "ws-cancel-sub"
    ws_dir.mkdir()
    project = project_registry.register("cancel-sub-proj", str(ws_dir))
    pipeline = registry.register(str(ws_dir), "pipeline.yaml")
    seeded = _seed_run_data(store._db_path, pipeline.id, project.id)
    run_id = seeded["run_id"]
    _seed_open_hitl_turn(store, pipeline.id, run_id, "nr-hitl-sub", "gate")

    async with await _connect(api) as ws_caller, await _connect(api) as ws_sub:
        await _send_recv(
            ws_sub,
            {
                "type": "runs.subscribe",
                "scope": "run",
                "scope_id": run_id,
            },
        )
        await _recv_until(ws_sub, "hitl.pending")

        resp = await _send_recv(
            ws_caller,
            {
                "type": "runs.cancel",
                "run_id": run_id,
                "project_id": project.id,
            },
        )
        assert resp["type"] == "runs.cancel_ok"

        push = await _recv_until(ws_sub, "node_run_state_changed")

    assert push["run_id"] == run_id
    assert push["node_run_id"] == "nr-hitl-sub"
    assert push["status"] == "cancelled"
    assert push["node_id"] == "gate"


@pytest.mark.usefixtures("manual_state_poll")
async def test_single_node_state_pushes_carry_the_rows_variable_scope(
    api, run_monitor, store, project_registry, registry, tmp_path
):
    """bug-016: the two SINGLE-node-run `node_run_state_changed` emitters —
    `hitl.respond.accept` and `runs.cancel` — tag their frame too.

    These emitters resolve one node run by id and never consult
    `list_run_node_run_states`, so they are easy to leave behind when the
    boundary tag is added to the run-scope emitters. Leaving them untagged is
    not neutral: an absent `variable_scope` reads as NULL, which
    `belongsToRunScope` classifies as the invoking pipeline's own node, so the
    monitor's DAG overlay would repaint a colliding parent node from a
    subpipeline HITL node's accept/cancel.
    """
    ws_dir = tmp_path / "ws-single-push-scope"
    ws_dir.mkdir()
    project = project_registry.register("single-push-proj", str(ws_dir))
    pipeline = registry.register(str(ws_dir), "pipeline.yaml")
    seeded = _seed_run_data(store._db_path, pipeline.id, project.id)
    run_id = seeded["run_id"]
    sub_scope = f"{run_id}/sub"
    _seed_open_hitl_turn(
        store,
        pipeline.id,
        run_id,
        "nr-accept-sub",
        "gate",
        variable_scope=sub_scope,
    )

    async with await _connect(api) as ws_caller, await _connect(api) as ws_sub:
        await _send_recv(
            ws_sub,
            {
                "type": "runs.subscribe",
                "scope": "run",
                "scope_id": run_id,
            },
        )
        await _recv_until(ws_sub, "hitl.pending")
        resp = await _send_recv(
            ws_caller,
            {
                "type": "hitl.respond.accept",
                "run_id": run_id,
                "node_run_id": "nr-accept-sub",
                "turn_index": 0,
            },
        )
        assert resp["type"] == "hitl.respond.accept_ok"
        accept_push = await _recv_until_node_run(ws_sub, "nr-accept-sub", status="running")

    assert accept_push["node_run_id"] == "nr-accept-sub"
    assert accept_push["status"] == "running"
    assert accept_push["variable_scope"] == sub_scope

    _seed_open_hitl_turn(
        store,
        pipeline.id,
        run_id,
        "nr-cancel-sub",
        "gate2",
        variable_scope=sub_scope,
    )
    async with await _connect(api) as ws_caller, await _connect(api) as ws_sub:
        await _send_recv(
            ws_sub,
            {
                "type": "runs.subscribe",
                "scope": "run",
                "scope_id": run_id,
            },
        )
        await _recv_until(ws_sub, "hitl.pending")
        resp = await _send_recv(
            ws_caller,
            {
                "type": "runs.cancel",
                "run_id": run_id,
                "project_id": project.id,
            },
        )
        assert resp["type"] == "runs.cancel_ok"
        cancel_push = await _recv_until_node_run(ws_sub, "nr-cancel-sub", status="cancelled")

    assert cancel_push["node_run_id"] == "nr-cancel-sub"
    assert cancel_push["status"] == "cancelled"
    assert cancel_push["variable_scope"] == sub_scope


async def test_runs_cancel_terminates_pipeline_subprocess(
    api, run_monitor, store, project_registry, registry, tmp_path
):
    """bug-002 + bug-003: cancellation tears down the live pipeline subprocess
    so no orphaned engine keeps polling, and records the terminal `cancelled`
    status BEFORE killing the child. Writing `cancelled` first makes the runner
    worker thread's racing `failed`/`subprocess_died` write hit an
    already-terminal row, where the first-terminal-write-wins guard no-ops it
    (bug-003). The HITL turns are then closed after teardown so a freshly killed
    child cannot leave an open turn (bug-002).
    """
    ws_dir = tmp_path / "ws-cancel-proc"
    ws_dir.mkdir()
    project = project_registry.register("cancel-proc-proj", str(ws_dir))
    pipeline = registry.register(str(ws_dir), "pipeline.yaml")
    seeded = _seed_run_data(store._db_path, pipeline.id, project.id)
    run_id = seeded["run_id"]
    _seed_open_hitl_turn(store, pipeline.id, run_id, "nr-hitl-proc", "gate")

    terminated: list[str] = []
    # Capture the order so we can assert the terminal `cancelled` write lands
    # before the child is torn down (bug-003): killing the child triggers the
    # runner worker's competing `failed` write, which must lose to the
    # already-recorded `cancelled` status.
    order: list[str] = []

    def _record_cancel(rid: str) -> bool:
        terminated.append(rid)
        order.append("terminate")
        return True

    real_transition = run_monitor.transition_run

    def _record_transition(rid, status, *args, **kwargs):
        order.append(f"transition:{status}")
        return real_transition(rid, status, *args, **kwargs)

    api._runner.cancel_run = _record_cancel  # type: ignore[method-assign]
    run_monitor.transition_run = _record_transition  # type: ignore[method-assign]

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "runs.cancel",
                "run_id": run_id,
                "project_id": project.id,
            },
        )

    assert resp["type"] == "runs.cancel_ok"
    assert terminated == [run_id]
    # The run-terminal `cancelled` write precedes subprocess teardown (bug-003),
    # so the runner worker's racing death write hits an already-terminal row.
    assert order.index("transition:cancelled") < order.index("terminate")
    # No HITL turn left open after cancel.
    closed = store.get_hitl_item_by_node_run(run_id, "nr-hitl-proc")
    assert closed.status == HitLStatus.RESOLVED


async def test_runs_cancel_unknown_run_returns_not_found(api, project_registry, tmp_path):
    ws_dir = tmp_path / "ws-cancel2"
    ws_dir.mkdir()
    project = project_registry.register("cancel-proj2", str(ws_dir))

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "runs.cancel",
                "run_id": "nonexistent",
                "project_id": project.id,
            },
        )

    assert resp["type"] == "error"
    assert resp["code"] == "not_found"


async def test_runs_cancel_wrong_project_returns_not_found(
    api, run_monitor, store, project_registry, registry, tmp_path
):
    ws_dir = tmp_path / "ws-cancel3"
    ws_dir.mkdir()
    project = project_registry.register("cancel-proj3", str(ws_dir))
    pipeline = registry.register(str(ws_dir), "pipeline.yaml")
    seeded = _seed_run_data(store._db_path, pipeline.id, project.id)

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "runs.cancel",
                "run_id": seeded["run_id"],
                "project_id": "wrong-project-id",
            },
        )

    assert resp["type"] == "error"
    assert resp["code"] == "not_found"


async def test_runs_cancel_already_terminal_is_noop_success(
    api, run_monitor, store, project_registry, registry, tmp_path
):
    ws_dir = tmp_path / "ws-cancel4"
    ws_dir.mkdir()
    project = project_registry.register("cancel-proj4", str(ws_dir))
    pipeline = registry.register(str(ws_dir), "pipeline.yaml")
    seeded = _seed_run_data(store._db_path, pipeline.id, project.id)
    run_id = seeded["run_id"]
    run_monitor.transition_run(run_id, "completed")

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "runs.cancel",
                "run_id": run_id,
                "project_id": project.id,
            },
        )

    assert resp["type"] == "runs.cancel_ok"
    assert resp["status"] == "completed"
    # The terminal status is preserved — cancel did not overwrite completed.
    assert run_monitor.get_run_state(run_id)["status"] == "completed"


async def test_runs_cancel_missing_run_id_returns_error(api):
    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "runs.cancel",
                "project_id": "some-project",
            },
        )

    assert resp["type"] == "error"
    assert resp["code"] == "missing_field"
    assert resp["field"] == "run_id"


async def test_runs_cancel_missing_project_id_returns_error(api):
    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "runs.cancel",
                "run_id": "some-run",
            },
        )

    assert resp["type"] == "error"
    assert resp["code"] == "missing_field"
    assert resp["field"] == "project_id"


# -- REQ-SERVER-037: runs.pause / runs.resume ---------------------------------


def _seed_running_node_with_pid(
    db_path: Path,
    node_run_id: str,
    run_id: str,
    node_id: str,
    pid: int,
) -> None:
    conn = sqlite3.connect(db_path)
    conn.execute(
        "INSERT INTO node_runs "
        "(id, run_id, node_id, status, start_timestamp, pid, variable_scope) "
        "VALUES (?, ?, ?, 'running', '2026-04-01T00:00:03Z', ?, ?)",
        (node_run_id, run_id, node_id, pid, run_id),
    )
    conn.commit()
    conn.close()


async def test_runs_pause_suspends_running_node_and_transitions_run(
    api, run_monitor, store, project_registry, registry, tmp_path
):
    ws_dir = tmp_path / "ws-runpause-1"
    ws_dir.mkdir()
    project = project_registry.register("runpause-proj", str(ws_dir))
    pipeline = registry.register(str(ws_dir), "pipeline.yaml")
    seeded = _seed_run_data(store._db_path, pipeline.id, project.id)
    run_id = seeded["run_id"]

    proc = _spawn_sleeper()
    try:
        _seed_running_node_with_pid(store._db_path, "nr-runpause-1", run_id, "build", proc.pid)

        async with await _connect(api) as ws:
            resp = await _send_recv(
                ws,
                {
                    "type": "runs.pause",
                    "run_id": run_id,
                    "project_id": project.id,
                },
            )

        assert resp["type"] == "runs.pause_ok"
        assert resp["status"] == "paused"
        assert resp["suspended_node_run_ids"] == ["nr-runpause-1"]

        # The subprocess is genuinely suspended.
        _, status = os.waitpid(proc.pid, os.WUNTRACED)
        assert os.WIFSTOPPED(status)

        assert run_monitor.get_run_state(run_id)["status"] == "paused"
        assert run_monitor.get_node_run("nr-runpause-1")["status"] == "paused"
        # No paused_nodes row: a run-paused node is distinct from debug pause.
        assert run_monitor.get_paused_node_record("nr-runpause-1") is None
    finally:
        _reap_sleeper(proc)


async def test_runs_pause_is_idempotent(
    api, run_monitor, store, project_registry, registry, tmp_path
):
    ws_dir = tmp_path / "ws-runpause-2"
    ws_dir.mkdir()
    project = project_registry.register("runpause-proj2", str(ws_dir))
    pipeline = registry.register(str(ws_dir), "pipeline.yaml")
    seeded = _seed_run_data(store._db_path, pipeline.id, project.id)
    run_id = seeded["run_id"]
    run_monitor.transition_run(run_id, "paused")

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "runs.pause",
                "run_id": run_id,
                "project_id": project.id,
            },
        )

    assert resp["type"] == "runs.pause_ok"
    assert resp["status"] == "paused"
    assert resp["suspended_node_run_ids"] == []


async def test_runs_pause_rejects_terminal_run(
    api, run_monitor, store, project_registry, registry, tmp_path
):
    ws_dir = tmp_path / "ws-runpause-3"
    ws_dir.mkdir()
    project = project_registry.register("runpause-proj3", str(ws_dir))
    pipeline = registry.register(str(ws_dir), "pipeline.yaml")
    seeded = _seed_run_data(store._db_path, pipeline.id, project.id)
    run_id = seeded["run_id"]
    run_monitor.transition_run(run_id, "completed")

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "runs.pause",
                "run_id": run_id,
                "project_id": project.id,
            },
        )

    assert resp["type"] == "error"
    assert resp["code"] == "invalid_status"
    assert resp["status"] == "completed"


async def test_runs_pause_wrong_project_returns_not_found(
    api, store, project_registry, registry, tmp_path
):
    ws_dir = tmp_path / "ws-runpause-4"
    ws_dir.mkdir()
    project = project_registry.register("runpause-proj4", str(ws_dir))
    pipeline = registry.register(str(ws_dir), "pipeline.yaml")
    seeded = _seed_run_data(store._db_path, pipeline.id, project.id)

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "runs.pause",
                "run_id": seeded["run_id"],
                "project_id": "wrong-project-id",
            },
        )

    assert resp["type"] == "error"
    assert resp["code"] == "not_found"


async def test_runs_pause_missing_field_returns_error(api):
    async with await _connect(api) as ws:
        resp = await _send_recv(ws, {"type": "runs.pause", "project_id": "p"})

    assert resp["type"] == "error"
    assert resp["code"] == "missing_field"
    assert resp["field"] == "run_id"


async def test_runs_resume_continues_process_and_transitions_run(
    api, run_monitor, store, project_registry, registry, tmp_path
):
    ws_dir = tmp_path / "ws-runresume-1"
    ws_dir.mkdir()
    project = project_registry.register("runresume-proj", str(ws_dir))
    pipeline = registry.register(str(ws_dir), "pipeline.yaml")
    seeded = _seed_run_data(store._db_path, pipeline.id, project.id)
    run_id = seeded["run_id"]

    proc = _spawn_sleeper()
    try:
        _seed_running_node_with_pid(store._db_path, "nr-runresume-1", run_id, "build", proc.pid)
        os.killpg(proc.pid, signal.SIGSTOP)
        run_monitor.update_node_run_status("nr-runresume-1", "paused")
        run_monitor.transition_run(run_id, "paused")
        os.waitpid(proc.pid, os.WUNTRACED)
        # Simulate an in-lifetime pause (server never restarted): the engine
        # child is still registered live in this runner instance, so resume
        # takes the SIGCONT path rather than the restart-respawn path.
        api._runner._process_registry.register(run_id, proc)

        async with await _connect(api) as ws:
            resp = await _send_recv(
                ws,
                {
                    "type": "runs.resume",
                    "run_id": run_id,
                    "project_id": project.id,
                },
            )

        assert resp["type"] == "runs.resume_ok"
        assert resp["status"] == "running"
        assert resp["resumed_node_run_ids"] == ["nr-runresume-1"]
        assert resp["respawned"] is False

        assert run_monitor.get_run_state(run_id)["status"] == "running"
        assert run_monitor.get_node_run("nr-runresume-1")["status"] == "running"
    finally:
        api._runner._process_registry.unregister(run_id)
        _reap_sleeper(proc)


def _finish_node_when_signalled(api, monkeypatch, db_path, node_run_id, signal_number):
    """Let the engine record the end of the step at the moment its process gets the signal."""
    send_signal = api._signal_node_process_group

    async def _signal(pid, sent):
        delivered = await send_signal(pid, sent)
        if sent == signal_number:
            IdentityStore(db_path).transition_node_run(node_run_id, "completed")
        return delivered

    monkeypatch.setattr(api, "_signal_node_process_group", _signal)


async def test_runs_resume_keeps_a_step_that_ends_right_away(
    api, run_monitor, store, project_registry, registry, tmp_path, monkeypatch
):
    ws_dir = tmp_path / "ws-runresume-race"
    ws_dir.mkdir()
    project = project_registry.register("runresume-race-proj", str(ws_dir))
    pipeline = registry.register(str(ws_dir), "pipeline.yaml")
    run_id = _seed_run_data(store._db_path, pipeline.id, project.id)["run_id"]
    _finish_node_when_signalled(api, monkeypatch, store._db_path, "nr-race-1", signal.SIGCONT)

    proc = _spawn_sleeper()
    try:
        _seed_running_node_with_pid(store._db_path, "nr-race-1", run_id, "build", proc.pid)
        os.killpg(proc.pid, signal.SIGSTOP)
        run_monitor.update_node_run_status("nr-race-1", "paused")
        run_monitor.transition_run(run_id, "paused")
        api._runner._process_registry.register(run_id, proc)

        async with await _connect(api) as ws:
            resp = await _send_recv(
                ws, {"type": "runs.resume", "run_id": run_id, "project_id": project.id}
            )

        assert resp["type"] == "runs.resume_ok"
        assert run_monitor.get_run_state(run_id)["status"] == "running"
        assert run_monitor.get_node_run("nr-race-1")["status"] == "completed"
    finally:
        api._runner._process_registry.unregister(run_id)
        _reap_sleeper(proc)


async def test_runs_pause_keeps_a_step_that_just_ended(
    api, run_monitor, store, project_registry, registry, tmp_path, monkeypatch
):
    ws_dir = tmp_path / "ws-runpause-race"
    ws_dir.mkdir()
    project = project_registry.register("runpause-race-proj", str(ws_dir))
    pipeline = registry.register(str(ws_dir), "pipeline.yaml")
    run_id = _seed_run_data(store._db_path, pipeline.id, project.id)["run_id"]
    _finish_node_when_signalled(api, monkeypatch, store._db_path, "nr-race-2", signal.SIGSTOP)

    proc = _spawn_sleeper()
    try:
        _seed_running_node_with_pid(store._db_path, "nr-race-2", run_id, "build", proc.pid)
        run_monitor.transition_run(run_id, "running")
        async with await _connect(api) as ws:
            resp = await _send_recv(
                ws, {"type": "runs.pause", "run_id": run_id, "project_id": project.id}
            )

        assert resp["type"] == "runs.pause_ok"
        assert "nr-race-2" not in resp["suspended_node_run_ids"]
        assert run_monitor.get_node_run("nr-race-2")["status"] == "completed"
    finally:
        _reap_sleeper(proc)


async def test_patch_and_resume_keeps_a_step_that_ends_right_away(
    api, run_monitor, store, project_registry, registry, tmp_path, monkeypatch
):
    seeded = _seed_pause_workspace(store, registry, project_registry, tmp_path, "ws-patch-race")
    _finish_node_when_signalled(api, monkeypatch, store._db_path, "nr-race-3", signal.SIGCONT)
    proc = _spawn_sleeper()
    try:
        _insert_node_run_with_pid(store._db_path, "nr-race-3", seeded["run_id"], "build", proc.pid)
        async with await _connect(api) as ws:
            await _send_recv(ws, {"type": "debug.pause_node", "node_run_id": "nr-race-3"})
            resp = await _send_recv(
                ws,
                {"type": "debug.patch_and_resume", "node_run_id": "nr-race-3", "config_patch": {}},
            )

        assert resp["type"] == "debug.patch_and_resume_ok"
        assert run_monitor.get_node_run("nr-race-3")["status"] == "completed"
        assert run_monitor.get_paused_node_record("nr-race-3") is None
    finally:
        _reap_sleeper(proc)


async def test_runs_resume_leaves_debug_paused_node_suspended(
    api, run_monitor, store, project_registry, registry, tmp_path
):
    """A node paused via `debug.pause_node` (carries a `paused_nodes` row)
    stays under `debug.patch_and_resume`'s control -- `runs.resume` must not
    continue it."""
    ws_dir = tmp_path / "ws-runresume-2"
    ws_dir.mkdir()
    project = project_registry.register("runresume-proj2", str(ws_dir))
    pipeline = registry.register(str(ws_dir), "pipeline.yaml")
    seeded = _seed_run_data(store._db_path, pipeline.id, project.id)
    run_id = seeded["run_id"]

    proc = _spawn_sleeper()
    try:
        _seed_running_node_with_pid(store._db_path, "nr-debugpaused", run_id, "build", proc.pid)
        os.killpg(proc.pid, signal.SIGSTOP)
        run_monitor.update_node_run_status("nr-debugpaused", "paused")
        run_monitor.create_paused_node_record(
            node_run_id="nr-debugpaused",
            run_id=run_id,
            node_id="build",
            pid=proc.pid,
            inputs="{}",
            outputs=None,
            config="{}",
            run_state="{}",
            schema_version=1,
            paused_at="2026-04-01T00:00:04Z",
        )
        run_monitor.transition_run(run_id, "paused")
        os.waitpid(proc.pid, os.WUNTRACED)
        api._runner._process_registry.register(run_id, proc)

        async with await _connect(api) as ws:
            resp = await _send_recv(
                ws,
                {
                    "type": "runs.resume",
                    "run_id": run_id,
                    "project_id": project.id,
                },
            )

        assert resp["type"] == "runs.resume_ok"
        assert resp["resumed_node_run_ids"] == []
        assert run_monitor.get_node_run("nr-debugpaused")["status"] == "paused"
        # The subprocess itself must still be stopped, not continued.
        pid_status = Path(f"/proc/{proc.pid}/stat").read_text().split()
        assert pid_status[2] == "T"
    finally:
        api._runner._process_registry.unregister(run_id)
        os.killpg(proc.pid, signal.SIGCONT)
        _reap_sleeper(proc)


async def test_runs_resume_respawns_engine_after_server_restart(
    api, run_monitor, store, project_registry, registry, tmp_path
):
    """REQ-SERVER-037 task-03: resume with no live engine child respawns.

    This runner instance's `_process_registry` starts empty for `run_id`
    exactly the way a fresh server process would after a restart. Resume
    must reset every non-terminal node run of the paused run to `cancelled`,
    write the run back to `running`, and dispatch a fresh `runner.run` call
    for the SAME `run_id` -- rather than trying (and failing) to SIGCONT a
    process this server never registered.
    """
    ws_dir = tmp_path / "ws-runresume-restart"
    ws_dir.mkdir()
    project = project_registry.register("runresume-restart-proj", str(ws_dir))
    pipeline = registry.register(str(ws_dir), "pipeline.yaml")
    seeded = _seed_run_data(store._db_path, pipeline.id, project.id)
    run_id = seeded["run_id"]
    run_monitor.transition_run(run_id, "paused")

    # A node still `running` (frozen mid-flight when the server died) and a
    # debug-paused node (must be left alone -- stays under
    # debug.patch_and_resume's control) coexist on the same paused run.
    _seed_running_node_with_pid(store._db_path, "nr-restart-running", run_id, "build", 999999)
    _seed_running_node_with_pid(store._db_path, "nr-restart-debugpaused", run_id, "review", 999998)
    run_monitor.update_node_run_status("nr-restart-debugpaused", "paused")
    run_monitor.create_paused_node_record(
        node_run_id="nr-restart-debugpaused",
        run_id=run_id,
        node_id="review",
        pid=999998,
        inputs="{}",
        outputs=None,
        config="{}",
        run_state="{}",
        schema_version=1,
        paused_at="2026-04-01T00:00:04Z",
    )

    triggered = _record_runner_calls(api)

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "runs.resume",
                "run_id": run_id,
                "project_id": project.id,
            },
        )

    assert resp["type"] == "runs.resume_ok"
    assert resp["status"] == "running"
    assert resp["respawned"] is True

    assert run_monitor.get_run_state(run_id)["status"] == "running"
    reset = run_monitor.get_node_run("nr-restart-running")
    assert reset["status"] == "cancelled"
    assert reset["failure_reason"]

    # The debug-paused node is untouched -- still `paused`, still tracked by
    # its `paused_nodes` record.
    assert run_monitor.get_node_run("nr-restart-debugpaused")["status"] == "paused"
    assert run_monitor.get_paused_node_record("nr-restart-debugpaused") is not None

    # The engine was respawned for the SAME run_id.
    assert triggered == [pipeline.id]


async def test_runs_resume_respawn_keeps_the_runs_retry_limit_and_timeout(
    api, run_monitor, store, project_registry, registry, tmp_path
):
    """REQ-CLI-028 AC-002: a one-shot run resumed after a restart stays one-shot."""
    ws_dir = tmp_path / "ws-runresume-controls"
    ws_dir.mkdir()
    project = project_registry.register("runresume-controls-proj", str(ws_dir))
    pipeline = registry.register(str(ws_dir), "pipeline.yaml")
    run_id = _seed_run_data(store._db_path, pipeline.id, project.id)["run_id"]
    run_monitor.transition_run(run_id, "paused")
    with sqlite3.connect(store._db_path) as connection:
        connection.execute(
            "UPDATE runs SET max_retries = 0, timeout_seconds = 600 WHERE id = ?", (run_id,)
        )
    calls = _record_runner_kwargs(api)

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws, {"type": "runs.resume", "run_id": run_id, "project_id": project.id}
        )

    assert resp["respawned"] is True
    assert calls[0]["max_retries"] == 0
    assert calls[0]["timeout_seconds"] == 600


async def test_runs_resume_after_restart_closes_open_hitl_turn(
    api, run_monitor, store, project_registry, registry, tmp_path
):
    """A `hitl_needed` node on a restart-orphaned paused run is reset to
    `cancelled` and its open HITL item is resolved, mirroring `runs.cancel`."""
    ws_dir = tmp_path / "ws-runresume-restart-hitl"
    ws_dir.mkdir()
    project = project_registry.register("runresume-restart-hitl-proj", str(ws_dir))
    pipeline = registry.register(str(ws_dir), "pipeline.yaml")
    seeded = _seed_run_data(store._db_path, pipeline.id, project.id)
    run_id = seeded["run_id"]
    run_monitor.transition_run(run_id, "paused")

    _seed_running_node_with_pid(store._db_path, "nr-restart-hitl", run_id, "review", 999997)
    run_monitor.update_node_run_status("nr-restart-hitl", "hitl_needed")
    hitl_item = HitLItem.new(
        pipeline.id,
        "Approve?",
        run_id=run_id,
        node_run_id="nr-restart-hitl",
        node_label="review",
    )
    store.save_hitl_item(hitl_item)

    _record_runner_calls(api)

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "runs.resume",
                "run_id": run_id,
                "project_id": project.id,
            },
        )

    assert resp["type"] == "runs.resume_ok"
    assert resp["respawned"] is True
    assert run_monitor.get_node_run("nr-restart-hitl")["status"] == "cancelled"
    reloaded = store.list_open_hitl_items_for_run(run_id)
    assert not any(item.id == hitl_item.id for item in reloaded)


async def test_runs_resume_after_restart_that_fails_leaves_the_run_paused(
    api, run_monitor, store, project_registry, registry, tmp_path, monkeypatch
):
    """REQ-PLATFORM-081: a run marked `running` without an engine could not be resumed again."""
    ws_dir = tmp_path / "ws-runresume-restart-fails"
    ws_dir.mkdir()
    project = project_registry.register("runresume-restart-fails-proj", str(ws_dir))
    pipeline = registry.register(str(ws_dir), "pipeline.yaml")
    run_id = _seed_run_data(store._db_path, pipeline.id, project.id)["run_id"]
    run_monitor.transition_run(run_id, "paused")
    _seed_running_node_with_pid(store._db_path, "nr-restart-fails", run_id, "build", 999995)
    triggered = _record_runner_calls(api)
    request = {"type": "runs.resume", "run_id": run_id, "project_id": project.id}

    def fail_to_write(*_arguments: object, **_options: object) -> bool:
        raise sqlite3.OperationalError("database is locked")

    with monkeypatch.context() as broken_store:
        broken_store.setattr(run_monitor, "update_node_run_status", fail_to_write)
        async with await _connect(api) as ws:
            with contextlib.suppress(websockets.exceptions.ConnectionClosed):
                assert (await _send_recv(ws, request))["type"] == "error"

    assert run_monitor.get_run_state(run_id)["status"] == "paused"
    assert triggered == []

    async with await _connect(api) as ws:
        assert (await _send_recv(ws, request))["respawned"] is True
    assert run_monitor.get_node_run("nr-restart-fails")["status"] == "cancelled"
    assert triggered == [pipeline.id]


async def test_runs_cancel_after_restart_with_no_live_process_still_cancels(
    api, run_monitor, store, project_registry, registry, tmp_path
):
    """`runs.cancel` on a paused run with no registered engine child (a
    server restart) must still reach `cancelled` and close its HITL turns --
    it never depends on a live process being registered."""
    ws_dir = tmp_path / "ws-runcancel-restart"
    ws_dir.mkdir()
    project = project_registry.register("runcancel-restart-proj", str(ws_dir))
    pipeline = registry.register(str(ws_dir), "pipeline.yaml")
    seeded = _seed_run_data(store._db_path, pipeline.id, project.id)
    run_id = seeded["run_id"]
    run_monitor.transition_run(run_id, "paused")

    _seed_running_node_with_pid(store._db_path, "nr-cancelrestart", run_id, "build", 999996)
    run_monitor.update_node_run_status("nr-cancelrestart", "hitl_needed")
    hitl_item = HitLItem.new(
        pipeline.id,
        "Approve?",
        run_id=run_id,
        node_run_id="nr-cancelrestart",
        node_label="build",
    )
    store.save_hitl_item(hitl_item)

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "runs.cancel",
                "run_id": run_id,
                "project_id": project.id,
            },
        )

    assert resp["type"] == "runs.cancel_ok"
    assert resp["status"] == "cancelled"
    assert run_monitor.get_run_state(run_id)["status"] == "cancelled"
    reloaded = store.list_open_hitl_items_for_run(run_id)
    assert not any(item.id == hitl_item.id for item in reloaded)


async def test_runs_get_reports_paused_status(
    api, run_monitor, store, project_registry, registry, tmp_path
):
    ws_dir = tmp_path / "ws-runpause-get"
    ws_dir.mkdir()
    project = project_registry.register("runpause-get-proj", str(ws_dir))
    pipeline = registry.register(str(ws_dir), "pipeline.yaml")
    seeded = _seed_run_data(store._db_path, pipeline.id, project.id)
    run_id = seeded["run_id"]
    run_monitor.transition_run(run_id, "paused")

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "runs.get",
                "run_id": run_id,
                "project_id": project.id,
            },
        )

    assert resp["run"]["status"] == "paused"


async def test_runs_pause_pushes_run_state_changed_to_subscribers(
    api, run_monitor, store, project_registry, registry, tmp_path
):
    ws_dir = tmp_path / "ws-runpause-sub"
    ws_dir.mkdir()
    project = project_registry.register("runpause-sub-proj", str(ws_dir))
    pipeline = registry.register(str(ws_dir), "pipeline.yaml")
    seeded = _seed_run_data(store._db_path, pipeline.id, project.id)
    run_id = seeded["run_id"]

    async with await _connect(api) as ws_caller, await _connect(api) as ws_sub:
        await _send_recv(
            ws_sub,
            {
                "type": "runs.subscribe",
                "scope": "run",
                "scope_id": run_id,
            },
        )
        resp = await _send_recv(
            ws_caller,
            {
                "type": "runs.pause",
                "run_id": run_id,
                "project_id": project.id,
            },
        )
        assert resp["type"] == "runs.pause_ok"
        # Subscribing itself may replay the run's current state before the
        # pause push arrives; keep reading until the `paused` one shows up.
        push = await _recv_until(ws_sub, "run_state_changed")
        while push["status"] != "paused":
            push = await _recv_until(ws_sub, "run_state_changed")

    assert push["run_id"] == run_id
    assert push["status"] == "paused"


async def test_runs_cancel_suspended_run_terminates_node(
    api, run_monitor, store, project_registry, registry, tmp_path
):
    """A run-paused node's process group is stopped and does not act on a
    plain SIGTERM/SIGKILL until continued -- runs.cancel must SIGCONT it."""
    ws_dir = tmp_path / "ws-runpause-cancel"
    ws_dir.mkdir()
    project = project_registry.register("runpause-cancel-proj", str(ws_dir))
    pipeline = registry.register(str(ws_dir), "pipeline.yaml")
    seeded = _seed_run_data(store._db_path, pipeline.id, project.id)
    run_id = seeded["run_id"]

    proc = _spawn_sleeper()
    try:
        _seed_running_node_with_pid(store._db_path, "nr-runpause-cancel", run_id, "build", proc.pid)
        os.killpg(proc.pid, signal.SIGSTOP)
        run_monitor.update_node_run_status("nr-runpause-cancel", "paused")
        run_monitor.transition_run(run_id, "paused")
        os.waitpid(proc.pid, os.WUNTRACED)

        async with await _connect(api) as ws:
            resp = await _send_recv(
                ws,
                {
                    "type": "runs.cancel",
                    "run_id": run_id,
                    "project_id": project.id,
                },
            )

        assert resp["type"] == "runs.cancel_ok"
        # Continued (not stopped) -- delivering the subsequent SIGTERM/SIGKILL
        # the cancel path applies to the tracked engine process.
        pid_status = Path(f"/proc/{proc.pid}/stat").read_text().split()
        assert pid_status[2] != "T"
    finally:
        _reap_sleeper(proc)


# -- REQ-PIPELINE-073: debug.pause_node / debug.inspect_paused_node /
#    debug.patch_and_resume ---------------------------------------------------


def _seed_pause_workspace(store, registry, project_registry, tmp_path, name: str) -> dict:
    """Register a project/pipeline backed by a real pipeline.yaml on disk.

    Needed (unlike `_seed_run_data`) because `debug.pause_node` re-reads the
    node's own YAML mapping from disk as the authoritative "config" -- a
    registered pipeline whose YAML file was never written would resolve no
    config at all.
    """
    ws_dir = tmp_path / name
    ws_dir.mkdir()
    (ws_dir / "pipeline.yaml").write_text(
        "pipeline:\n  id: p\n  nodes:\n    build:\n      type: script\n      script: 'echo hi'\n"
    )
    project = project_registry.register(name, str(ws_dir))
    pipeline = registry.register(str(ws_dir), "pipeline.yaml")
    seeded = _seed_run_data(store._db_path, pipeline.id, project.id)
    return {"project": project, "pipeline": pipeline, "run_id": seeded["run_id"]}


def _spawn_sleeper() -> subprocess.Popen:
    """A real, own-process-group subprocess to pause/resume against.

    `start_new_session=True` mirrors `spawn_extension`'s own process-group
    isolation (REQ-PIPELINE-073's `killpg`-based signalling targets the
    group, not the bare pid) and is essential for test safety: without it
    the child inherits the *test runner's own* process group, and
    `os.killpg` would signal pytest itself.
    """
    return subprocess.Popen(
        ["sleep", "30"],
        start_new_session=True,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )


def _reap_sleeper(proc: subprocess.Popen) -> None:
    """Best-effort teardown: resume (if stopped) then kill, ignoring races."""
    try:
        os.killpg(proc.pid, signal.SIGCONT)
    except ProcessLookupError:
        pass
    proc.kill()
    proc.wait()


def _insert_node_run_with_pid(
    db_path: Path,
    node_run_id: str,
    run_id: str,
    node_id: str,
    pid: int,
    status: str = "running",
) -> None:
    conn = sqlite3.connect(db_path)
    conn.execute(
        "INSERT INTO node_runs "
        "(id, run_id, node_id, status, start_timestamp, pid, variable_scope) "
        "VALUES (?, ?, ?, ?, '2026-04-01T00:00:03Z', ?, ?)",
        (node_run_id, run_id, node_id, status, pid, run_id),
    )
    conn.commit()
    conn.close()


async def test_pause_node_suspends_process_and_persists_state(
    api, run_monitor, store, project_registry, registry, tmp_path
):
    seeded = _seed_pause_workspace(store, registry, project_registry, tmp_path, "ws-pause-1")
    run_id = seeded["run_id"]
    store.set_variable(run_id, run_id, "greeting", '"hello"', "string")

    proc = _spawn_sleeper()
    try:
        _insert_node_run_with_pid(store._db_path, "nr-p1", run_id, "build", proc.pid)

        async with await _connect(api) as ws:
            resp = await _send_recv(
                ws,
                {
                    "type": "debug.pause_node",
                    "node_run_id": "nr-p1",
                },
            )

        assert resp["type"] == "debug.pause_node_ok"
        assert resp["status"] == "paused"
        assert resp["run_id"] == run_id

        # The subprocess is genuinely suspended, not just recorded as such.
        _, status = os.waitpid(proc.pid, os.WUNTRACED)
        assert os.WIFSTOPPED(status)

        assert run_monitor.get_node_run("nr-p1")["status"] == "paused"

        record = run_monitor.get_paused_node_record("nr-p1")
        assert record is not None
        assert record["run_id"] == run_id
        assert record["node_id"] == "build"
        assert record["pid"] == proc.pid
        assert json.loads(record["inputs"]) == {"greeting": '"hello"'}
        assert json.loads(record["config"]) == {"type": "script", "script": "echo hi"}
        assert record["schema_version"] == 1
    finally:
        _reap_sleeper(proc)


async def test_pause_node_rejects_hitl_needed_target(
    api, run_monitor, store, project_registry, registry, tmp_path
):
    seeded = _seed_pause_workspace(store, registry, project_registry, tmp_path, "ws-pause-2")
    _insert_node_run_with_pid(
        store._db_path,
        "nr-hitl-p",
        seeded["run_id"],
        "build",
        999999,
        status="hitl_needed",
    )

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "debug.pause_node",
                "node_run_id": "nr-hitl-p",
            },
        )

    assert resp["type"] == "error"
    assert resp["code"] == "hitl_needed_conflict"
    # Not double-paused -- status is left exactly as it was.
    assert run_monitor.get_node_run("nr-hitl-p")["status"] == "hitl_needed"


async def test_pause_node_rejects_non_running_status(
    api, run_monitor, store, project_registry, registry, tmp_path
):
    seeded = _seed_pause_workspace(store, registry, project_registry, tmp_path, "ws-pause-3")
    _insert_node_run_with_pid(
        store._db_path,
        "nr-done-p",
        seeded["run_id"],
        "build",
        999999,
        status="completed",
    )

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "debug.pause_node",
                "node_run_id": "nr-done-p",
            },
        )

    assert resp["type"] == "error"
    assert resp["code"] == "invalid_status"
    assert resp["status"] == "completed"


async def test_pause_node_missing_pid_returns_pid_unavailable(
    api, store, project_registry, registry, tmp_path
):
    seeded = _seed_pause_workspace(store, registry, project_registry, tmp_path, "ws-pause-4")
    conn = sqlite3.connect(store._db_path)
    conn.execute(
        "INSERT INTO node_runs (id, run_id, node_id, status, start_timestamp) "
        "VALUES ('nr-nopid', ?, 'build', 'running', '2026-04-01T00:00:03Z')",
        (seeded["run_id"],),
    )
    conn.commit()
    conn.close()

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "debug.pause_node",
                "node_run_id": "nr-nopid",
            },
        )

    assert resp["type"] == "error"
    assert resp["code"] == "pid_unavailable"
    assert "agent_router/merge" in resp["message"]


async def test_pause_node_dead_pid_returns_process_not_found(
    api, store, project_registry, registry, tmp_path
):
    seeded = _seed_pause_workspace(store, registry, project_registry, tmp_path, "ws-pause-5")
    # A pid astronomically unlikely to be alive (PID_MAX_LIMIT on Linux is
    # 2^22); if this ever collides in CI, the test needs a real reservation
    # trick, but the odds are negligible for a one-shot check.
    _insert_node_run_with_pid(store._db_path, "nr-dead", seeded["run_id"], "build", 4194303)

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "debug.pause_node",
                "node_run_id": "nr-dead",
            },
        )

    assert resp["type"] == "error"
    assert resp["code"] == "process_not_found"


async def test_pause_node_unknown_node_run_returns_not_found(api):
    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "debug.pause_node",
                "node_run_id": "does-not-exist",
            },
        )

    assert resp["type"] == "error"
    assert resp["code"] == "not_found"


async def test_pause_node_missing_field_returns_error(api):
    async with await _connect(api) as ws:
        resp = await _send_recv(ws, {"type": "debug.pause_node"})

    assert resp["type"] == "error"
    assert resp["code"] == "missing_field"
    assert resp["field"] == "node_run_id"


async def test_inspect_paused_node_returns_full_state(
    api, run_monitor, store, project_registry, registry, tmp_path
):
    seeded = _seed_pause_workspace(store, registry, project_registry, tmp_path, "ws-inspect-1")
    run_id = seeded["run_id"]
    proc = _spawn_sleeper()
    try:
        _insert_node_run_with_pid(store._db_path, "nr-i1", run_id, "build", proc.pid)
        async with await _connect(api) as ws:
            await _send_recv(ws, {"type": "debug.pause_node", "node_run_id": "nr-i1"})

            resp = await _send_recv(
                ws,
                {
                    "type": "debug.inspect_paused_node",
                    "node_run_id": "nr-i1",
                },
            )

        assert resp["type"] == "debug.inspect_paused_node_ok"
        assert resp["run_id"] == run_id
        assert resp["node_id"] == "build"
        assert resp["config"] == {"type": "script", "script": "echo hi"}
        assert resp["schema_version"] == 1
        assert "paused_at" in resp
    finally:
        _reap_sleeper(proc)


async def test_inspect_paused_node_not_found(api):
    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "debug.inspect_paused_node",
                "node_run_id": "never-paused",
            },
        )

    assert resp["type"] == "error"
    assert resp["code"] == "not_found"


async def test_inspect_paused_node_missing_field_returns_error(api):
    async with await _connect(api) as ws:
        resp = await _send_recv(ws, {"type": "debug.inspect_paused_node"})

    assert resp["type"] == "error"
    assert resp["code"] == "missing_field"


async def test_patch_and_resume_applies_patch_and_resumes(
    api, run_monitor, store, project_registry, registry, tmp_path
):
    seeded = _seed_pause_workspace(store, registry, project_registry, tmp_path, "ws-patch-1")
    run_id = seeded["run_id"]
    proc = _spawn_sleeper()
    try:
        _insert_node_run_with_pid(store._db_path, "nr-r1", run_id, "build", proc.pid)
        async with await _connect(api) as ws:
            await _send_recv(ws, {"type": "debug.pause_node", "node_run_id": "nr-r1"})
            _, stopped_status = os.waitpid(proc.pid, os.WUNTRACED)
            assert os.WIFSTOPPED(stopped_status)

            resp = await _send_recv(
                ws,
                {
                    "type": "debug.patch_and_resume",
                    "node_run_id": "nr-r1",
                    "config_patch": {"script": "echo patched"},
                },
            )

        assert resp["type"] == "debug.patch_and_resume_ok"
        assert resp["status"] == "running"
        assert resp["config"]["script"] == "echo patched"
        # `type` was not in the patch, so it survives the merge unchanged.
        assert resp["config"]["type"] == "script"

        assert run_monitor.get_node_run("nr-r1")["status"] == "running"
        # The pause window is over -- inspect no longer finds a record.
        assert run_monitor.get_paused_node_record("nr-r1") is None

        # The process actually resumed: it is reapable on a normal (non-
        # WUNTRACED) wait once killed, rather than still parked stopped.
        proc.kill()
        _, exit_status = os.waitpid(proc.pid, 0)
        assert not os.WIFSTOPPED(exit_status)
    finally:
        _reap_sleeper(proc)


async def test_patch_and_resume_rejects_structural_field_change(
    api, run_monitor, store, project_registry, registry, tmp_path
):
    seeded = _seed_pause_workspace(store, registry, project_registry, tmp_path, "ws-patch-2")
    run_id = seeded["run_id"]
    proc = _spawn_sleeper()
    try:
        _insert_node_run_with_pid(store._db_path, "nr-r2", run_id, "build", proc.pid)
        async with await _connect(api) as ws:
            await _send_recv(ws, {"type": "debug.pause_node", "node_run_id": "nr-r2"})

            resp = await _send_recv(
                ws,
                {
                    "type": "debug.patch_and_resume",
                    "node_run_id": "nr-r2",
                    "config_patch": {"type": "agent"},
                },
            )

        assert resp["type"] == "error"
        assert resp["code"] == "structural_change_rejected"
        assert resp["fields"] == ["type"]

        # Rejected before touching anything: still paused, process still
        # stopped, config unchanged. `proc.poll()` alone is sufficient to
        # confirm the process did not exit -- no `waitpid` needed here.
        assert run_monitor.get_node_run("nr-r2")["status"] == "paused"
        record = run_monitor.get_paused_node_record("nr-r2")
        assert json.loads(record["config"]) == {"type": "script", "script": "echo hi"}
        assert proc.poll() is None
    finally:
        _reap_sleeper(proc)


async def test_patch_and_resume_rejects_edge_field_change(
    api, store, project_registry, registry, tmp_path
):
    seeded = _seed_pause_workspace(store, registry, project_registry, tmp_path, "ws-patch-3")
    proc = _spawn_sleeper()
    try:
        _insert_node_run_with_pid(store._db_path, "nr-r3", seeded["run_id"], "build", proc.pid)
        async with await _connect(api) as ws:
            await _send_recv(ws, {"type": "debug.pause_node", "node_run_id": "nr-r3"})

            resp = await _send_recv(
                ws,
                {
                    "type": "debug.patch_and_resume",
                    "node_run_id": "nr-r3",
                    "config_patch": {"input": "other_node.output"},
                },
            )

        assert resp["type"] == "error"
        assert resp["code"] == "structural_change_rejected"
        assert resp["fields"] == ["input"]
    finally:
        _reap_sleeper(proc)


async def test_patch_and_resume_not_found(api):
    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "debug.patch_and_resume",
                "node_run_id": "never-paused",
                "config_patch": {},
            },
        )

    assert resp["type"] == "error"
    assert resp["code"] == "not_found"


async def test_patch_and_resume_missing_config_patch_returns_error(api):
    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "debug.patch_and_resume",
                "node_run_id": "nr-x",
            },
        )

    assert resp["type"] == "error"
    assert resp["code"] == "missing_field"
    assert resp["field"] == "config_patch"


async def test_paused_node_state_survives_a_simulated_engine_restart(
    api, store, project_registry, registry, tmp_path
):
    """REQ-PIPELINE-073 AC-004: a paused node's state is in SQLite, not the
    engine's memory, so it outlives the engine process that paused it.

    Simulates a restart by discarding the `run_monitor` instance the `api`
    fixture holds and constructing a brand new `RunMonitorStore` against the
    same on-disk db file -- the same relationship a real engine restart has
    to its state.db: a new process, same file.
    """
    seeded = _seed_pause_workspace(store, registry, project_registry, tmp_path, "ws-restart-1")
    run_id = seeded["run_id"]
    proc = _spawn_sleeper()
    try:
        _insert_node_run_with_pid(store._db_path, "nr-restart", run_id, "build", proc.pid)
        async with await _connect(api) as ws:
            await _send_recv(ws, {"type": "debug.pause_node", "node_run_id": "nr-restart"})

        # A fresh store instance over the same file -- nothing shared with
        # the one `api`/`run_monitor` used above except the on-disk path.
        restarted_run_monitor = RunMonitorStore(db_path=store._db_path)

        # bug-001: exercise the actual startup recovery sweep (core.py's
        # start() calls this before the WebSocket API opens) -- it must not
        # fail the run out from under the still-resumable paused node.
        restarted_run_monitor.recover_orphaned_runs()
        run_after_recovery = restarted_run_monitor.get_run_raw(run_id)
        assert run_after_recovery["status"] == "running"
        assert run_after_recovery["failure_reason"] is None

        record = restarted_run_monitor.get_paused_node_record("nr-restart")
        assert record is not None
        assert record["run_id"] == run_id
        assert record["node_id"] == "build"
        assert record["pid"] == proc.pid
        assert json.loads(record["config"]) == {"type": "script", "script": "echo hi"}

        node_run = restarted_run_monitor.get_node_run("nr-restart")
        assert node_run["status"] == "paused"

        # And it can still be resumed through the "restarted" store.
        restarted_run_monitor.update_paused_node_config(
            "nr-restart",
            json.dumps({"type": "script", "script": "echo resumed"}),
        )
        restarted_run_monitor.update_node_run_status("nr-restart", "running")
        restarted_run_monitor.delete_paused_node_record("nr-restart")
        os.killpg(proc.pid, signal.SIGCONT)

        assert restarted_run_monitor.get_paused_node_record("nr-restart") is None
        assert restarted_run_monitor.get_node_run("nr-restart")["status"] == "running"
    finally:
        _reap_sleeper(proc)


# -- runs.subscribe / runs.unsubscribe (AC-007) --------------------------------


async def test_runs_subscribe_pipeline_scope_accepted(api):
    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "runs.subscribe",
                "scope": "pipeline",
                "scope_id": "some-pipeline",
            },
        )

    assert resp["type"] == "runs_subscribed"
    assert resp["scope"] == "pipeline"
    assert resp["scope_id"] == "some-pipeline"


async def test_runs_subscribe_project_scope_accepted(api):
    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "runs.subscribe",
                "scope": "project",
                "scope_id": "some-project",
            },
        )

    assert resp["type"] == "runs_subscribed"
    assert resp["scope"] == "project"
    assert resp["scope_id"] == "some-project"


async def test_runs_subscribe_run_scope_accepted(api):
    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "runs.subscribe",
                "scope": "run",
                "scope_id": "some-run",
            },
        )

    assert resp["type"] == "runs_subscribed"
    assert resp["scope"] == "run"


async def test_runs_subscribe_invalid_scope_returns_error(api):
    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "runs.subscribe",
                "scope": "invalid",
                "scope_id": "x",
            },
        )

    assert resp["type"] == "error"
    assert resp["field"] == "scope"


async def test_runs_subscribe_missing_scope_id_returns_error(api):
    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "runs.subscribe",
                "scope": "pipeline",
            },
        )

    assert resp["type"] == "error"
    assert resp["field"] == "scope_id"


@pytest.mark.usefixtures("manual_state_poll")
async def test_runs_unsubscribe_accepted(api):
    async with await _connect(api) as ws:
        await _send_recv(
            ws,
            {
                "type": "runs.subscribe",
                "scope": "pipeline",
                "scope_id": "pipe-x",
            },
        )
        resp = await _send_recv(
            ws,
            {
                "type": "runs.unsubscribe",
                "scope": "pipeline",
                "scope_id": "pipe-x",
            },
        )

    assert resp["type"] == "runs_unsubscribed"


async def test_runs_unsubscribe_invalid_scope_returns_error(api):
    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "runs.unsubscribe",
                "scope": "banana",
                "scope_id": "x",
            },
        )

    assert resp["type"] == "error"
    assert resp["field"] == "scope"


async def test_runs_unsubscribe_missing_scope_id_returns_error(api):
    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "runs.unsubscribe",
                "scope": "pipeline",
            },
        )

    assert resp["type"] == "error"
    assert resp["field"] == "scope_id"


@pytest.mark.usefixtures("manual_state_poll")
async def test_unsubscribe_cleans_empty_key_and_prunes_known_states(api):
    """Findings #1 and #4: empty sub keys are removed; known states pruned."""
    async with await _connect(api) as ws:
        await _send_recv(
            ws,
            {
                "type": "runs.subscribe",
                "scope": "pipeline",
                "scope_id": "pipe-cleanup",
            },
        )
        # Populate known state cache via a manual entry.
        api._known_run_states_pipeline["fake-run"] = "running"
        assert "pipe-cleanup" in api._pipeline_subs

        await _send_recv(
            ws,
            {
                "type": "runs.unsubscribe",
                "scope": "pipeline",
                "scope_id": "pipe-cleanup",
            },
        )

    # Empty key should be removed (Finding #4).
    assert "pipe-cleanup" not in api._pipeline_subs
    # The pipeline-tier known-state cache should be pruned since no pipeline
    # subs remain (#1).
    assert api._known_run_states_pipeline == {}


@pytest.mark.usefixtures("manual_state_poll")
async def test_run_state_push_on_change(
    api, run_monitor, store, project_registry, registry, tmp_path
):
    """AC-007: subscribing to a pipeline triggers a push when run state changes."""
    ws_dir = tmp_path / "ws-push"
    ws_dir.mkdir()
    project = project_registry.register("push-proj", str(ws_dir))
    pipeline = registry.register(str(ws_dir), "pipeline.yaml")
    _seed_run_data(store._db_path, pipeline.id, project.id)

    async with await _connect(api) as ws:
        await _send_recv(
            ws,
            {
                "type": "runs.subscribe",
                "scope": "pipeline",
                "scope_id": pipeline.id,
            },
        )
        # Manually trigger a poll cycle to avoid waiting for the 1-second timer.
        await api._check_run_state_changes()
        pushed = json.loads(await asyncio.wait_for(ws.recv(), timeout=2.0))

    assert pushed["type"] == "run_state_changed"
    assert pushed["pipeline_id"] == pipeline.id
    assert pushed["run_id"] == "run-seed-1"
    assert pushed["run_number"] == 1
    assert pushed["status"] == "running"
    # REQ-UI-023 FB-009: every broadcast carries failure_reason so the
    # monitor view can render a banner the instant a run flips to failed.
    assert pushed["failure_reason"] is None
    # REQ-PIPELINE-056 AC-004: and the classification alongside it, so the
    # monitor can distinguish a config refusal from a runtime node failure.
    assert pushed["failure_kind"] is None


@pytest.mark.usefixtures("manual_state_poll")
async def test_run_state_push_carries_failure_classification(
    api, run_monitor, store, project_registry, registry, tmp_path
):
    """REQ-PIPELINE-056 AC-004: a failed run's reason AND its machine-readable
    classification reach subscribers, so the run monitor shows the actual error
    instead of only a top-level generic literal."""
    ws_dir = tmp_path / "ws-push-fail"
    ws_dir.mkdir()
    project = project_registry.register("push-fail-proj", str(ws_dir))
    pipeline = registry.register(str(ws_dir), "pipeline.yaml")
    _seed_run_data(store._db_path, pipeline.id, project.id)

    run_monitor.transition_run(
        "run-seed-1",
        "failed",
        failure_reason="node 'check': PRECONDITION FAILED: Nothing to optimize.",
        failure_kind="node_failure",
    )

    async with await _connect(api) as ws:
        await _send_recv(
            ws,
            {
                "type": "runs.subscribe",
                "scope": "pipeline",
                "scope_id": pipeline.id,
            },
        )
        await api._check_run_state_changes()
        pushed = json.loads(await asyncio.wait_for(ws.recv(), timeout=2.0))

    assert pushed["type"] == "run_state_changed"
    assert pushed["status"] == "failed"
    assert "PRECONDITION FAILED" in pushed["failure_reason"]
    assert pushed["failure_kind"] == "node_failure"


@pytest.mark.usefixtures("manual_state_poll")
async def test_run_scope_subscribe_replays_current_state(
    api, run_monitor, store, project_registry, registry, tmp_path
):
    """REQ-CLI-012 bug-002: a run-scope subscribe replays the run's current
    run-level and node-level state once, so a run that already reached a
    terminal status before the subscription landed is still reported instead of
    the subscriber blocking for a state *change* that will never recur.
    """
    ws_dir = tmp_path / "ws-run-replay"
    ws_dir.mkdir()
    project = project_registry.register("run-replay-proj", str(ws_dir))
    pipeline = registry.register(str(ws_dir), "pipeline.yaml")
    seeded = _seed_run_data(store._db_path, pipeline.id, project.id)
    run_id = seeded["run_id"]
    # Drive the run to a terminal status before any subscription exists.
    import sqlite3 as _sqlite3

    conn = _sqlite3.connect(store._db_path)
    conn.execute("UPDATE runs SET status = 'completed' WHERE id = ?", (run_id,))
    conn.commit()
    conn.close()

    async with await _connect(api) as ws:
        await _send_recv(
            ws,
            {
                "type": "runs.subscribe",
                "scope": "run",
                "scope_id": run_id,
            },
        )
        # Replay events arrive on subscribe, without any poll cycle.
        first = json.loads(await asyncio.wait_for(ws.recv(), timeout=2.0))
        second = json.loads(await asyncio.wait_for(ws.recv(), timeout=2.0))

    by_type = {first["type"]: first, second["type"]: second}
    assert "run_state_changed" in by_type
    assert by_type["run_state_changed"]["run_id"] == run_id
    assert by_type["run_state_changed"]["status"] == "completed"
    assert by_type["run_state_changed"]["pipeline_id"] == pipeline.id
    assert "node_run_state_changed" in by_type
    assert by_type["node_run_state_changed"]["run_id"] == run_id
    assert by_type["node_run_state_changed"]["status"] == "completed"


def _recorded_run_times(db_path: Path, run_id: str) -> tuple[str, str | None]:
    """Read a run's recorded start and end time straight from the state database."""
    import sqlite3 as _sqlite3

    conn = _sqlite3.connect(db_path)
    try:
        row = conn.execute(
            "SELECT start_timestamp, end_timestamp FROM runs WHERE id = ?", (run_id,)
        ).fetchone()
    finally:
        conn.close()
    return row[0], row[1]


def _end_run_in_database(db_path: Path, run_id: str, end_timestamp: str) -> None:
    import sqlite3 as _sqlite3

    conn = _sqlite3.connect(db_path)
    conn.execute(
        "UPDATE runs SET status = 'completed', end_timestamp = ? WHERE id = ?",
        (end_timestamp, run_id),
    )
    conn.commit()
    conn.close()


@pytest.mark.parametrize("scope", ["project", "pipeline"])
@pytest.mark.usefixtures("manual_state_poll")
async def test_run_state_frames_carry_recorded_start_and_end_times(
    scope, api, store, project_registry, registry, tmp_path
):
    """REQ-BUG-037 AC-001/AC-004: the first-poll frame and the live transition
    frame of a project or pipeline subscription carry the run row's recorded
    `start_timestamp` / `end_timestamp` as `started_at` / `ended_at`, so a client
    never has to invent the times from the moment the frame arrived."""
    ws_dir = tmp_path / f"ws-times-{scope}"
    ws_dir.mkdir()
    project = project_registry.register(f"times-{scope}-proj", str(ws_dir))
    pipeline = registry.register(str(ws_dir), "pipeline.yaml")
    seeded = _seed_run_data(store._db_path, pipeline.id, project.id)
    run_id = seeded["run_id"]
    scope_id = project.id if scope == "project" else pipeline.id

    async with await _connect(api) as ws:
        await _send_recv(ws, {"type": "runs.subscribe", "scope": scope, "scope_id": scope_id})
        await api._check_run_state_changes()
        first_poll = await _recv_until(ws, "run_state_changed")

        _end_run_in_database(store._db_path, run_id, "2026-04-01T03:00:00Z")
        await api._check_run_state_changes()
        transition = await _recv_until(ws, "run_state_changed")

    start, end = _recorded_run_times(store._db_path, run_id)
    assert end == "2026-04-01T03:00:00Z"
    assert first_poll["status"] == "running"
    assert first_poll["started_at"] == "2026-04-01T00:00:00Z"
    assert first_poll["ended_at"] is None
    assert transition["status"] == "completed"
    assert transition["started_at"] == start
    assert transition["ended_at"] == end


@pytest.mark.usefixtures("manual_state_poll")
async def test_run_scope_frames_carry_recorded_start_and_end_times(
    api, store, project_registry, registry, tmp_path
):
    """REQ-BUG-037 AC-001/AC-004: the run-scope subscribe replay and the run-scope
    live transition frame carry the run row's recorded times."""
    ws_dir = tmp_path / "ws-times-run"
    ws_dir.mkdir()
    project = project_registry.register("times-run-proj", str(ws_dir))
    pipeline = registry.register(str(ws_dir), "pipeline.yaml")
    run_id = _seed_run_data(store._db_path, pipeline.id, project.id)["run_id"]

    async with await _connect(api) as ws:
        await _send_recv(ws, {"type": "runs.subscribe", "scope": "run", "scope_id": run_id})
        replay = await _recv_until(ws, "run_state_changed")

        _end_run_in_database(store._db_path, run_id, "2026-04-01T03:00:00Z")
        await api._check_run_state_changes()
        transition = await _recv_until(ws, "run_state_changed")

    start, end = _recorded_run_times(store._db_path, run_id)
    assert replay["status"] == "running"
    assert replay["started_at"] == start
    assert replay["ended_at"] is None
    assert transition["status"] == "completed"
    assert transition["started_at"] == start
    assert transition["ended_at"] == end


def _seed_colliding_scoped_node_runs(db_path: Path, run_id: str) -> None:
    """Add a parent `check` node run and a colliding sub-scoped `check` row.

    The shape bug-010/bug-014 describe: a subpipeline's node runs are recorded
    under the invoking run's id, and a node id may legitimately appear on both
    sides of the boundary. The sub-scoped row is the NEWER one, so any
    recency-only rule resolves it.
    """
    import sqlite3 as _sqlite3

    conn = _sqlite3.connect(db_path)
    conn.execute("PRAGMA foreign_keys = OFF")
    conn.execute(
        "INSERT OR IGNORE INTO node_runs "
        "(id, run_id, node_id, status, start_timestamp, variable_scope) "
        "VALUES ('nr-check-parent', ?, 'check', 'completed', "
        "'2026-04-01T00:00:02Z', ?)",
        (run_id, run_id),
    )
    conn.execute(
        "INSERT OR IGNORE INTO node_runs "
        "(id, run_id, node_id, status, start_timestamp, variable_scope) "
        "VALUES ('nr-check-sub', ?, 'check', 'failed', "
        "'2026-04-01T00:00:03Z', ?)",
        (run_id, f"{run_id}/sub"),
    )
    conn.commit()
    conn.close()


def _seed_sub_only_node_run(db_path: Path, run_id: str, *, status: str = "running") -> None:
    """Add a node run that exists ONLY inside a subpipeline (bug-016).

    No row of the invoking pipeline carries the node id `ask`, so every
    consumer that wants this node's state depends on the sub-scoped row.
    """
    import sqlite3 as _sqlite3

    conn = _sqlite3.connect(db_path)
    conn.execute("PRAGMA foreign_keys = OFF")
    conn.execute(
        "INSERT OR IGNORE INTO node_runs "
        "(id, run_id, node_id, status, start_timestamp, variable_scope) "
        "VALUES ('nr-sub-only', ?, 'ask', ?, '2026-04-01T00:00:04Z', ?)",
        (run_id, status, f"{run_id}/sub"),
    )
    conn.commit()
    conn.close()


async def _drain_frames(ws, timeout: float = 0.4) -> list[dict]:
    """Collect every frame currently queued for a websocket."""
    frames: list[dict] = []
    while True:
        try:
            frames.append(json.loads(await asyncio.wait_for(ws.recv(), timeout=timeout)))
        except asyncio.TimeoutError:
            return frames


@pytest.mark.usefixtures("manual_state_poll")
async def test_node_run_state_push_tags_every_row_with_its_variable_scope(
    api, run_monitor, store, project_registry, registry, tmp_path
):
    """bug-014/bug-016: the LIVE `node_run_state_changed` path carries the
    boundary discriminator as a TAG, it does not drop the frame.

    `node_run_state_changed` is a run-scope broadcast with more than one
    consumer. One of them (the monitor's DAG overlay) maps the frame's node id
    back onto a DAG node and must apply `belongs_to_run_scope`; the others (the
    thread view's status source, the running/overview "current node" rows, the
    `artalized run` progress printer) address the node run BY ID and legitimately need
    a subpipeline node's transitions. Dropping at the source served the first
    consumer by destroying information the rest cannot recover, so the frame is
    tagged and each consumer applies the documented predicate — exactly the
    treatment `node.output_chunk` already gets (AC-010).

    Both emitters are covered: the on-subscribe replay and the poll loop.
    """
    ws_dir = tmp_path / "ws-scope-push"
    ws_dir.mkdir()
    project = project_registry.register("scope-push-proj", str(ws_dir))
    pipeline = registry.register(str(ws_dir), "pipeline.yaml")
    seeded = _seed_run_data(store._db_path, pipeline.id, project.id)
    run_id = seeded["run_id"]
    _seed_colliding_scoped_node_runs(store._db_path, run_id)

    async with await _connect(api) as ws:
        await _send_recv(
            ws,
            {
                "type": "runs.subscribe",
                "scope": "run",
                "scope_id": run_id,
            },
        )
        replay_frames = await _drain_frames(ws)
        await api._check_run_state_changes()
        poll_frames = await _drain_frames(ws)

    def scopes_by_node_run(frames: list[dict]) -> dict[str, str | None]:
        return {
            f["node_run_id"]: f.get("variable_scope")
            for f in frames
            if f.get("type") == "node_run_state_changed"
        }

    replayed = scopes_by_node_run(replay_frames)
    polled = scopes_by_node_run(poll_frames)
    assert replayed.get("nr-check-parent") == run_id, (
        "the invoking pipeline's own node is replayed, tagged with the bare "
        "run id so the DAG consumer applies it"
    )
    assert "nr-check-sub" in replayed, (
        "the subpipeline-scoped row must still be replayed — the thread view "
        "and `artalized run` cannot recover a frame the server never sent (bug-016)"
    )
    assert replayed["nr-check-sub"] == f"{run_id}/sub", (
        "the sub-scoped row carries its qualified namespace so a node-id-keyed "
        "consumer can tell the two sides of the boundary apart"
    )
    assert polled.get("nr-check-sub") == f"{run_id}/sub", (
        "the poll loop tags the sub-scoped row identically (bug-016)"
    )


@pytest.mark.usefixtures("manual_state_poll")
async def test_node_run_state_push_reports_a_sub_only_nodes_transition(
    api, run_monitor, store, project_registry, registry, tmp_path
):
    """bug-016: a node that exists ONLY inside a subpipeline has its live
    transitions broadcast.

    This is the shape bug-013's fix made addressable through `hitl.history`: a
    HITL node declared only by the subpipeline. Without its state frames the
    thread can never reach `isTerminal`, which permanently disables the
    `_adoptPending` stranding guard, and `artalized run` prints no progress for any
    work executing inside a subpipeline.
    """
    ws_dir = tmp_path / "ws-sub-only-push"
    ws_dir.mkdir()
    project = project_registry.register("sub-only-push-proj", str(ws_dir))
    pipeline = registry.register(str(ws_dir), "pipeline.yaml")
    seeded = _seed_run_data(store._db_path, pipeline.id, project.id)
    run_id = seeded["run_id"]
    _seed_sub_only_node_run(store._db_path, run_id, status="running")

    async with await _connect(api) as ws:
        await _send_recv(
            ws,
            {
                "type": "runs.subscribe",
                "scope": "run",
                "scope_id": run_id,
            },
        )
        replay_frames = await _drain_frames(ws)
        # Prime the poll loop's dedup cache with the current statuses, then
        # drive the sub-only node's running -> completed transition.
        await api._check_run_state_changes()
        await _drain_frames(ws)
        run_monitor.update_node_run_status("nr-sub-only", "completed")
        await api._check_run_state_changes()
        transition_frames = await _drain_frames(ws)

    replayed = [
        f
        for f in replay_frames
        if f.get("type") == "node_run_state_changed" and f["node_run_id"] == "nr-sub-only"
    ]
    assert replayed, "the subscribe replay must carry the sub-only node's current state"
    assert replayed[-1]["status"] == "running"
    assert replayed[-1]["variable_scope"] == f"{run_id}/sub"

    transitions = [
        f
        for f in transition_frames
        if f.get("type") == "node_run_state_changed" and f["node_run_id"] == "nr-sub-only"
    ]
    assert transitions, (
        "the poll loop must broadcast the sub-only node's running -> completed transition (bug-016)"
    )
    assert transitions[-1]["status"] == "completed"
    assert transitions[-1]["variable_scope"] == f"{run_id}/sub"


@pytest.mark.usefixtures("manual_state_poll")
async def test_pending_hitl_replay_tags_every_item_with_its_variable_scope(
    api, run_monitor, store, project_registry, registry, tmp_path
):
    """bug-022: `hitl.pending` is the THIRD node-id-addressed push channel, so
    it carries the same boundary discriminator the other two already do.

    The subscribe-time replay of a pending item is keyed by DAG node id, and a
    node id may legitimately name a row on either side of the subpipeline
    boundary. Without the tag the client has nothing to reject the sub side
    with while its own node run is still unresolved: a colliding subpipeline's
    pending item binds the parent node's thread to the sub row, which then
    renders live Send/Accept controls on a finished node and writes
    `hitl.respond.*` across the boundary.
    """
    ws_dir = tmp_path / "ws-pending-scope"
    ws_dir.mkdir()
    project = project_registry.register("pending-scope-proj", str(ws_dir))
    pipeline = registry.register(str(ws_dir), "pipeline.yaml")
    seeded = _seed_run_data(store._db_path, pipeline.id, project.id)
    run_id = seeded["run_id"]
    _seed_colliding_scoped_node_runs(store._db_path, run_id)
    store.save_hitl_item(
        HitLItem.new(
            pipeline.id,
            "Approve the inner check?",
            run_id=run_id,
            node_run_id="nr-check-sub",
            node_label="check",
        )
    )
    store.save_hitl_item(
        HitLItem.new(
            pipeline.id,
            "Approve the outer check?",
            run_id=run_id,
            node_run_id="nr-check-parent",
            node_label="check",
        )
    )

    async with await _connect(api) as ws:
        await _send_recv(
            ws,
            {
                "type": "runs.subscribe",
                "scope": "run",
                "scope_id": run_id,
            },
        )
        replay_frames = await _drain_frames(ws)

    scopes = {
        f["node_run_id"]: f.get("variable_scope")
        for f in replay_frames
        if f.get("type") == "hitl.pending"
    }
    assert scopes.get("nr-check-parent") == run_id, (
        "the invoking pipeline's own pending item is tagged with the bare run id"
    )
    assert "nr-check-sub" in scopes, (
        "the sub-scoped item must still be replayed — a node existing only "
        "inside a subpipeline needs its own pending item to render input "
        "controls (bug-013/bug-016)"
    )
    assert scopes["nr-check-sub"] == f"{run_id}/sub", (
        "the sub-scoped item carries its qualified namespace so a "
        "node-id-keyed consumer can tell the two sides of the boundary apart "
        "(bug-022)"
    )


def _name_the_runs_dag_node(db_path: Path, snap_id: str, node_id: str, name: str) -> None:
    """Give the run's DAG snapshot a node with a display `name:`.

    `get_node_name_map_for_run` is built from this snapshot — the INVOKING
    pipeline's DAG — which is why a colliding sub-scoped node id must not be
    looked up in it (bug-019).
    """
    import sqlite3 as _sqlite3

    conn = _sqlite3.connect(db_path)
    conn.execute(
        "UPDATE dag_snapshots SET nodes = ? WHERE id = ?",
        (json.dumps([{"id": node_id, "type": "workflow", "name": name}]), snap_id),
    )
    conn.commit()
    conn.close()


def _names_by_node_run(frames: list[dict]) -> dict[str, str]:
    return {
        f["node_run_id"]: f["node_name"]
        for f in frames
        if f.get("type") == "node_run_state_changed"
    }


@pytest.mark.usefixtures("manual_state_poll")
async def test_node_run_state_push_does_not_label_a_sub_scoped_row_with_the_parent_name(
    api, run_monitor, store, project_registry, registry, tmp_path
):
    """bug-019: `node_name` is resolved against the INVOKING pipeline's DAG, so
    a colliding sub-scoped row must not wear the parent node's display label.

    Now that the run-scope emitters broadcast every row (bug-016) rather than
    dropping the sub-scoped ones, a sub-scoped short id reaches
    `name_map.get(...)` for the first time. The map comes from the run's
    `dag_snapshots` row — the invoking pipeline's DAG only — so a node id that
    exists on both sides of the boundary (the shape AC-010 says must be
    supported) resolves the PARENT node's name. The consumers this frame was
    un-blocked for are exactly the ones that render it: `artalized run`'s progress
    printer and the running/overview "current node" rows. The bare short id is
    the only honest label for a row whose name the invoking DAG cannot know.
    """
    ws_dir = tmp_path / "ws-name-scope"
    ws_dir.mkdir()
    project = project_registry.register("name-scope-proj", str(ws_dir))
    pipeline = registry.register(str(ws_dir), "pipeline.yaml")
    seeded = _seed_run_data(store._db_path, pipeline.id, project.id)
    run_id = seeded["run_id"]
    _name_the_runs_dag_node(store._db_path, seeded["snap_id"], "check", "Parent Validate Gate")
    _seed_colliding_scoped_node_runs(store._db_path, run_id)

    async with await _connect(api) as ws:
        await _send_recv(
            ws,
            {
                "type": "runs.subscribe",
                "scope": "run",
                "scope_id": run_id,
            },
        )
        replay_frames = await _drain_frames(ws)
        await api._check_run_state_changes()
        poll_frames = await _drain_frames(ws)

    replayed = _names_by_node_run(replay_frames)
    polled = _names_by_node_run(poll_frames)
    assert replayed["nr-check-parent"] == "Parent Validate Gate", (
        "the invoking pipeline's own node keeps its YAML display name"
    )
    assert replayed["nr-check-sub"] == "check", (
        "the subpipeline's colliding row must fall back to its bare short id — "
        "labelling it 'Parent Validate Gate' makes `artalized run` and the 'current "
        "node' rows report the wrong node (bug-019)"
    )
    assert polled.get("nr-check-sub", "check") == "check", (
        "the poll loop resolves the name identically (bug-019)"
    )


@pytest.mark.usefixtures("manual_state_poll")
async def test_single_node_state_pushes_do_not_borrow_a_colliding_parent_name(
    api, run_monitor, store, project_registry, registry, tmp_path
):
    """bug-019 for the two SINGLE-node-run emitters.

    `hitl.respond.accept` and `runs.cancel` build `node_name` from the same
    invoking-pipeline name map, so a HITL node inside a subpipeline whose id
    collides with a parent node ships the parent's label on accept and on
    cancel too.
    """
    ws_dir = tmp_path / "ws-name-single"
    ws_dir.mkdir()
    project = project_registry.register("name-single-proj", str(ws_dir))
    pipeline = registry.register(str(ws_dir), "pipeline.yaml")
    seeded = _seed_run_data(store._db_path, pipeline.id, project.id)
    run_id = seeded["run_id"]
    _name_the_runs_dag_node(store._db_path, seeded["snap_id"], "gate", "Parent Approval Gate")
    sub_scope = f"{run_id}/sub"
    _seed_open_hitl_turn(
        store,
        pipeline.id,
        run_id,
        "nr-accept-name",
        "gate",
        variable_scope=sub_scope,
    )

    async with await _connect(api) as ws_caller, await _connect(api) as ws_sub:
        await _send_recv(
            ws_sub,
            {
                "type": "runs.subscribe",
                "scope": "run",
                "scope_id": run_id,
            },
        )
        await _recv_until(ws_sub, "hitl.pending")
        resp = await _send_recv(
            ws_caller,
            {
                "type": "hitl.respond.accept",
                "run_id": run_id,
                "node_run_id": "nr-accept-name",
                "turn_index": 0,
            },
        )
        assert resp["type"] == "hitl.respond.accept_ok"
        accept_push = await _recv_until_node_run(ws_sub, "nr-accept-name", status="running")

    assert accept_push["node_run_id"] == "nr-accept-name"
    assert accept_push["node_name"] == "gate", (
        "the accept emitter must not label a sub-scoped node run with the "
        "colliding parent node's display name (bug-019)"
    )

    _seed_open_hitl_turn(
        store,
        pipeline.id,
        run_id,
        "nr-cancel-name",
        "gate",
        variable_scope=sub_scope,
    )
    async with await _connect(api) as ws_caller, await _connect(api) as ws_sub:
        await _send_recv(
            ws_sub,
            {
                "type": "runs.subscribe",
                "scope": "run",
                "scope_id": run_id,
            },
        )
        await _recv_until(ws_sub, "hitl.pending")
        resp = await _send_recv(
            ws_caller,
            {
                "type": "runs.cancel",
                "run_id": run_id,
                "project_id": project.id,
            },
        )
        assert resp["type"] == "runs.cancel_ok"
        cancel_push = await _recv_until_node_run(ws_sub, "nr-cancel-name", status="cancelled")

    assert cancel_push["node_run_id"] == "nr-cancel-name"
    assert cancel_push["node_name"] == "gate", (
        "the cancel sweep must not label a sub-scoped node run with the "
        "colliding parent node's display name (bug-019)"
    )


@pytest.mark.usefixtures("manual_state_poll")
async def test_output_chunk_frames_carry_the_emitting_node_runs_variable_scope(
    api, run_monitor, store, project_registry, registry, tmp_path
):
    """bug-015: `node.output_chunk` frames are tagged with the emitting node
    run's `variable_scope` so a client can key its live buffer without
    collapsing the two sides of the boundary.

    The frames are NOT dropped server-side: a subpipeline-aware view needs the
    sub-run's stream, so the discriminator travels with the frame instead.
    """
    ws_dir = tmp_path / "ws-scope-chunk"
    ws_dir.mkdir()
    project = project_registry.register("scope-chunk-proj", str(ws_dir))
    pipeline = registry.register(str(ws_dir), "pipeline.yaml")
    seeded = _seed_run_data(store._db_path, pipeline.id, project.id)
    run_id = seeded["run_id"]
    _seed_colliding_scoped_node_runs(store._db_path, run_id)
    _seed_output_chunks(store._db_path, run_id, "nr-check-parent", ["parent\n"])
    _seed_output_chunks(store._db_path, run_id, "nr-check-sub", ["sub\n"])

    async with await _connect(api) as ws:
        await _send_recv(
            ws,
            {
                "type": "runs.subscribe",
                "scope": "run",
                "scope_id": run_id,
            },
        )
        replay_frames = await _drain_frames(ws)

    scopes = {
        f["node_run_id"]: f.get("variable_scope")
        for f in replay_frames
        if f.get("type") == "node.output_chunk"
    }
    assert scopes["nr-check-parent"] == run_id
    assert scopes["nr-check-sub"] == f"{run_id}/sub"

    # The poll-loop emitter carries the same tag.
    async with await _connect(api) as ws2:
        await _send_recv(
            ws2,
            {
                "type": "runs.subscribe",
                "scope": "run",
                "scope_id": run_id,
            },
        )
        await _drain_frames(ws2)
        _seed_output_chunks(
            store._db_path,
            run_id,
            "nr-check-sub",
            ["sub\n", "sub more\n"],
        )
        await api._check_run_state_changes()
        poll_frames = await _drain_frames(ws2)

    polled = [
        f
        for f in poll_frames
        if f.get("type") == "node.output_chunk" and f["node_run_id"] == "nr-check-sub"
    ]
    assert polled, "the sub-run's new chunk is still broadcast"
    assert polled[0]["variable_scope"] == f"{run_id}/sub"


def _seed_output_chunks(
    db_path: Path, run_id: str, node_run_id: str, contents: list[str], stream: str = "stdout"
) -> None:
    """Append ordered output chunks for a node run directly into the DB."""
    import sqlite3 as _sqlite3

    conn = _sqlite3.connect(db_path)
    conn.execute("PRAGMA foreign_keys = OFF")
    for seq, content in enumerate(contents):
        conn.execute(
            "INSERT OR IGNORE INTO node_run_output_chunks "
            "(id, node_run_id, run_id, seq, stream, content, created_at) "
            "VALUES (?, ?, ?, ?, ?, ?, '2026-04-01T00:00:02Z')",
            (f"chunk-{node_run_id}-{seq}-{stream}", node_run_id, run_id, seq, stream, content),
        )
    conn.commit()
    conn.close()


class _RecordingConnection:
    """Minimal fake ServerConnection capturing pushed frames.

    `_send_to_recipients`/`_send` only call `ws.send(json_str)`, so a plain async recorder
    exercises the real broadcast path deterministically — no websocket, no
    background poll race, no replay drain — isolating the poll-loop dedup logic.
    """

    remote_address = ("127.0.0.1", 50000)

    def __init__(self) -> None:
        self.frames: list[dict] = []

    async def send(self, data: str) -> None:
        self.frames.append(json.loads(data))

    def chunk_contents(self) -> list[str]:
        return [f["content"] for f in self.frames if f.get("type") == "node.output_chunk"]


def _subscribe_recorder(api: WebSocketAPI, run_id: str) -> _RecordingConnection:
    """Register a recorder as an authenticated run-scope subscriber.

    A real subscriber always holds a bound session, because `runs.subscribe` is
    only reachable through the authenticated dispatch path, and the push filter
    delivers nothing to a connection with no principal to authorize. The
    recorder is therefore left in the state the dispatch path would leave it.
    """
    conn = _RecordingConnection()
    api._authenticated[conn] = api._session_store.create(
        VerifiedIdentity(user_sub="subscriber-sub", email="subscriber@example.com")
    )
    api._run_subs.setdefault(run_id, set()).add(conn)
    return conn


@pytest.mark.usefixtures("manual_state_poll")
async def test_run_scope_poll_broadcasts_new_output_chunks_once(
    api, run_monitor, store, project_registry, registry, tmp_path
):
    """REQ-PIPELINE-058 AC-003: the poll loop broadcasts each persisted agent
    output chunk over `node.output_chunk` exactly once, in order, across cycles.
    """
    ws_dir = tmp_path / "ws-chunk-poll"
    ws_dir.mkdir()
    project = project_registry.register("chunk-poll-proj", str(ws_dir))
    pipeline = registry.register(str(ws_dir), "pipeline.yaml")
    seeded = _seed_run_data(store._db_path, pipeline.id, project.id)
    run_id = seeded["run_id"]

    conn = _subscribe_recorder(api, run_id)

    # First cycle: one chunk persisted -> broadcast once.
    _seed_output_chunks(store._db_path, run_id, "nr-1", ["step one"])
    await api._check_run_state_changes()

    # Second cycle: append a chunk -> only the new one is broadcast (dedup).
    _seed_output_chunks(store._db_path, run_id, "nr-1", ["step one", "step two"])
    await api._check_run_state_changes()

    # Third cycle: no new chunks -> nothing further.
    await api._check_run_state_changes()

    contents = conn.chunk_contents()
    assert contents == ["step one", "step two"]
    # Shape matches the UI's node.output_chunk contract; AC-008 additionally
    # requires each chunk be tagged with the run id AND the node run id, and
    # carry the subprocess stream (stdout/stderr) it originated from.
    first_chunk = next(f for f in conn.frames if f["type"] == "node.output_chunk")
    assert first_chunk["run_id"] == run_id
    assert first_chunk["node_id"] == "build"
    assert first_chunk["node_run_id"] == "nr-1"
    assert first_chunk["stream"] == "stdout"
    # bug-010: the per-node-run seq is carried so the thread controller can
    # recognise a chunk it already seeded from the hitl.history replay.
    assert first_chunk["seq"] == 0


@pytest.mark.usefixtures("manual_state_poll")
async def test_run_scope_broadcast_preserves_stderr_stream(
    api, run_monitor, store, project_registry, registry, tmp_path
):
    """AC-008: a chunk captured from the node subprocess stderr is delivered
    tagged with its stream discriminator, not silently flattened to stdout.
    """
    ws_dir = tmp_path / "ws-chunk-stderr"
    ws_dir.mkdir()
    project = project_registry.register("chunk-stderr-proj", str(ws_dir))
    pipeline = registry.register(str(ws_dir), "pipeline.yaml")
    seeded = _seed_run_data(store._db_path, pipeline.id, project.id)
    run_id = seeded["run_id"]

    conn = _subscribe_recorder(api, run_id)

    _seed_output_chunks(store._db_path, run_id, "nr-1", ["boom"], stream="stderr")
    await api._check_run_state_changes()

    chunk = next(f for f in conn.frames if f["type"] == "node.output_chunk")
    assert chunk["run_id"] == run_id
    assert chunk["node_run_id"] == "nr-1"
    assert chunk["stream"] == "stderr"
    assert chunk["content"] == "boom"


@pytest.mark.usefixtures("manual_state_poll")
async def test_run_scope_subscribe_replays_persisted_output_chunks(
    api, run_monitor, store, project_registry, registry, tmp_path
):
    """REQ-PIPELINE-058 AC-005: a client subscribing after chunks are persisted
    receives the full stream on subscribe (replay), not only future chunks.
    """
    ws_dir = tmp_path / "ws-chunk-replay"
    ws_dir.mkdir()
    project = project_registry.register("chunk-replay-proj", str(ws_dir))
    pipeline = registry.register(str(ws_dir), "pipeline.yaml")
    seeded = _seed_run_data(store._db_path, pipeline.id, project.id)
    run_id = seeded["run_id"]
    _seed_output_chunks(store._db_path, run_id, "nr-1", ["alpha", "beta", "gamma"])

    async with await _connect(api) as ws:
        await _send_recv(
            ws,
            {
                "type": "runs.subscribe",
                "scope": "run",
                "scope_id": run_id,
            },
        )
        frames = []
        for _ in range(3):
            frames.append(await _recv_until(ws, "node.output_chunk"))

    assert [f["content"] for f in frames] == ["alpha", "beta", "gamma"]
    # AC-008: replayed chunks carry run id + node run id + stream tags.
    assert frames[0]["run_id"] == run_id
    assert frames[0]["node_run_id"] == "nr-1"
    assert frames[0]["stream"] == "stdout"
    # bug-010: replayed chunks carry their per-node-run seq for client dedup.
    assert [f["seq"] for f in frames] == [0, 1, 2]


@pytest.mark.usefixtures("manual_state_poll")
async def test_run_scope_push_run_state_on_change(
    api, run_monitor, store, project_registry, registry, tmp_path
):
    """REQ-CLI-012 bug-001/002: run-scope subscribers receive run_state_changed
    from the poll loop on a detected change, not only node events.
    """
    ws_dir = tmp_path / "ws-run-push"
    ws_dir.mkdir()
    project = project_registry.register("run-push-proj", str(ws_dir))
    pipeline = registry.register(str(ws_dir), "pipeline.yaml")
    seeded = _seed_run_data(store._db_path, pipeline.id, project.id)
    run_id = seeded["run_id"]

    async with await _connect(api) as ws:
        await _send_recv(
            ws,
            {
                "type": "runs.subscribe",
                "scope": "run",
                "scope_id": run_id,
            },
        )
        # Drain the subscribe-time replay (run + node state).
        await asyncio.wait_for(ws.recv(), timeout=2.0)
        await asyncio.wait_for(ws.recv(), timeout=2.0)
        # Now transition the run and poll; only a *change* must push.
        import sqlite3 as _sqlite3

        conn = _sqlite3.connect(store._db_path)
        conn.execute("UPDATE runs SET status = 'completed' WHERE id = ?", (run_id,))
        conn.commit()
        conn.close()
        await api._check_run_state_changes()
        pushed = json.loads(await asyncio.wait_for(ws.recv(), timeout=2.0))

    assert pushed["type"] == "run_state_changed"
    assert pushed["run_id"] == run_id
    assert pushed["status"] == "completed"
    assert pushed["pipeline_id"] == pipeline.id


@pytest.mark.usefixtures("manual_state_poll")
async def test_replay_does_not_suppress_node_completion_broadcast(
    api, run_monitor, store, project_registry, registry, tmp_path
):
    """bug-008: a per-subscriber replay must not stamp the poll loop's
    broadcast-dedup cache (`_known_node_run_states`).

    Reproduces the stale-running badge: subscriber A is watching while a node is
    `running`; the node completes; a *second* subscriber B then joins and gets a
    replay of the current `completed` state. If the replay writes
    `_known_node_run_states`, the next poll cycle sees no change and never
    broadcasts `completed` to A — so A's monitor shows the node stuck `running`
    forever even though it finished.
    """
    import sqlite3 as _sqlite3

    ws_dir = tmp_path / "ws-replay-dedup"
    ws_dir.mkdir()
    project = project_registry.register("replay-dedup-proj", str(ws_dir))
    pipeline = registry.register(str(ws_dir), "pipeline.yaml")
    seeded = _seed_run_data(store._db_path, pipeline.id, project.id)
    run_id = seeded["run_id"]

    # Start the node in `running` (the seed leaves it `completed`).
    conn = _sqlite3.connect(store._db_path)
    conn.execute("UPDATE node_runs SET status = 'running' WHERE id = 'nr-1'")
    conn.commit()
    conn.close()

    async with await _connect(api) as ws_a:
        # Subscriber A joins while the node is running; drain its replay and
        # poll so A has observed `running`.
        await _send_recv(
            ws_a,
            {
                "type": "runs.subscribe",
                "scope": "run",
                "scope_id": run_id,
            },
        )
        await api._check_run_state_changes()
        running_push = await _recv_until(ws_a, "node_run_state_changed")
        assert running_push["status"] == "running"
        # Drain any further frames already queued for A (e.g. the replay vs.
        # poll both emitting `running`) so the post-completion assertion targets
        # the new broadcast, not a buffered earlier one.
        while True:
            try:
                await asyncio.wait_for(ws_a.recv(), timeout=0.2)
            except asyncio.TimeoutError:
                break

        # The node completes.
        conn = _sqlite3.connect(store._db_path)
        conn.execute("UPDATE node_runs SET status = 'completed' WHERE id = 'nr-1'")
        conn.commit()
        conn.close()

        # A second subscriber joins — its replay sees the node already
        # `completed`. This must NOT poison the shared broadcast-dedup cache.
        async with await _connect(api) as ws_b:
            await _send_recv(
                ws_b,
                {
                    "type": "runs.subscribe",
                    "scope": "run",
                    "scope_id": run_id,
                },
            )
            await _recv_until(ws_b, "node_run_state_changed")  # B's replay

            # Poll: the completion MUST still broadcast to the already-watching A.
            await api._check_run_state_changes()
            completed_push = await _recv_until(ws_a, "node_run_state_changed")

    assert completed_push["status"] == "completed", (
        "subscriber A must receive the node's running->completed broadcast even "
        "after another subscriber replayed the completed state (bug-008)"
    )


@pytest.mark.usefixtures("manual_state_poll")
async def test_mixed_tier_subscribers_each_receive_terminal_transition(
    api, run_monitor, store, project_registry, registry, tmp_path
):
    """REQ-CLI-012 bug-004: a run-scope subscriber (e.g. `artalized run` blocking on
    a terminal state) must receive the terminal `run_state_changed` even when a
    UI is concurrently subscribed at pipeline (and project) scope for the same
    run. Run-level change detection is tracked per subscriber tier, so the
    earlier tier loop in a poll cycle cannot consume the transition and starve
    the run-scope push (which would re-introduce the AC-003 hang).
    """
    import sqlite3 as _sqlite3

    ws_dir = tmp_path / "ws-mixed-tier"
    ws_dir.mkdir()
    project = project_registry.register("mixed-tier-proj", str(ws_dir))
    pipeline = registry.register(str(ws_dir), "pipeline.yaml")
    seeded = _seed_run_data(store._db_path, pipeline.id, project.id)
    run_id = seeded["run_id"]

    async with (
        await _connect(api) as run_ws,
        await _connect(api) as pipeline_ws,
        await _connect(api) as project_ws,
    ):
        await _send_recv(
            run_ws,
            {
                "type": "runs.subscribe",
                "scope": "run",
                "scope_id": run_id,
            },
        )
        # Drain the run-scope subscribe-time replay (run + node state) so the
        # only run-scope frame left to read is the terminal transition.
        await asyncio.wait_for(run_ws.recv(), timeout=2.0)
        await asyncio.wait_for(run_ws.recv(), timeout=2.0)

        await _send_recv(
            pipeline_ws,
            {
                "type": "runs.subscribe",
                "scope": "pipeline",
                "scope_id": pipeline.id,
            },
        )
        await _send_recv(
            project_ws,
            {
                "type": "runs.subscribe",
                "scope": "project",
                "scope_id": project.id,
            },
        )

        # Drive the shared run to a terminal state, then run a single poll
        # cycle: project/pipeline tiers process before the run tier.
        conn = _sqlite3.connect(store._db_path)
        conn.execute("UPDATE runs SET status = 'completed' WHERE id = ?", (run_id,))
        conn.commit()
        conn.close()
        await api._check_run_state_changes()

        run_msg = json.loads(await asyncio.wait_for(run_ws.recv(), timeout=2.0))
        pipeline_msg = json.loads(await asyncio.wait_for(pipeline_ws.recv(), timeout=2.0))
        project_msg = json.loads(await asyncio.wait_for(project_ws.recv(), timeout=2.0))

    # Every tier must independently receive the terminal transition.
    for msg in (run_msg, pipeline_msg, project_msg):
        assert msg["type"] == "run_state_changed"
        assert msg["run_id"] == run_id
        assert msg["status"] == "completed"
        # REQ-UI-099 bug-003: every tier carries the run's per-pipeline
        # number, so a client that first learns of a run from this broadcast
        # can show "#N" instead of an id fragment.
        assert msg["run_number"] == 1
        assert msg["pipeline_id"] == pipeline.id
    assert project_msg["project_id"] == project.id


@pytest.mark.usefixtures("manual_state_poll")
async def test_project_scope_push_on_change(
    api, run_monitor, store, project_registry, registry, tmp_path
):
    """AC-007: subscribing to a project triggers a push for any pipeline run."""
    ws_dir = tmp_path / "ws-proj-push"
    ws_dir.mkdir()
    project = project_registry.register("proj-push", str(ws_dir))
    pipeline = registry.register(str(ws_dir), "pipeline.yaml")
    _seed_run_data(store._db_path, pipeline.id, project.id)

    async with await _connect(api) as ws:
        await _send_recv(
            ws,
            {
                "type": "runs.subscribe",
                "scope": "project",
                "scope_id": project.id,
            },
        )
        await api._check_run_state_changes()
        pushed = json.loads(await asyncio.wait_for(ws.recv(), timeout=2.0))

    assert pushed["type"] == "run_state_changed"
    assert pushed["project_id"] == project.id
    assert pushed["pipeline_id"] == pipeline.id
    assert pushed["run_id"] == "run-seed-1"
    # REQ-UI-023 FB-009: project-scope broadcasts also carry failure_reason.
    assert pushed["failure_reason"] is None


@pytest.mark.usefixtures("manual_state_poll")
async def test_pipeline_scope_push_includes_failure_reason_on_failed(
    api, run_monitor, store, project_registry, registry, tmp_path
):
    """REQ-UI-023 FB-009: a transition to `failed` includes the failure_reason
    on the `run_state_changed` broadcast so subscribers can surface a banner
    without re-fetching the run row.
    """
    import sqlite3 as _sqlite3

    ws_dir = tmp_path / "ws-fb009"
    ws_dir.mkdir()
    project = project_registry.register("fb009-proj", str(ws_dir))
    pipeline = registry.register(str(ws_dir), "pipeline.yaml")
    _seed_run_data(store._db_path, pipeline.id, project.id)
    # Transition the seeded run to `failed` with a populated failure_reason
    # before the first poll cycle so the first broadcast surfaces it.
    conn = _sqlite3.connect(store._db_path)
    conn.execute(
        "UPDATE runs SET status = 'failed', failure_reason = ? WHERE id = ?",
        ("config_error: schema validation rejected node key 'abc-uuid'", "run-seed-1"),
    )
    conn.commit()
    conn.close()

    async with await _connect(api) as ws:
        await _send_recv(
            ws,
            {
                "type": "runs.subscribe",
                "scope": "pipeline",
                "scope_id": pipeline.id,
            },
        )
        await api._check_run_state_changes()
        pushed = json.loads(await asyncio.wait_for(ws.recv(), timeout=2.0))

    assert pushed["type"] == "run_state_changed"
    assert pushed["run_id"] == "run-seed-1"
    assert pushed["status"] == "failed"
    assert pushed["failure_reason"] == (
        "config_error: schema validation rejected node key 'abc-uuid'"
    )


# ---------------------------------------------------------------------------
# HTTP health endpoint
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_health_endpoint_returns_200(api: WebSocketAPI) -> None:
    port = _port(api)
    response = await asyncio.to_thread(requests.get, f"http://127.0.0.1:{port}/health", timeout=5)
    assert response.status_code == 200
    assert response.text == "OK"


@pytest.mark.asyncio
async def test_health_endpoint_does_not_affect_ws_upgrade(api: WebSocketAPI) -> None:
    async with await _connect(api) as ws:
        resp = await _send_recv(ws, {"type": "ping"})
    assert resp.get("type") == "error"  # unknown type, but WS upgrade succeeded


# --- Allowed-accounts enforcement (REQ-SERVER-006) ---------------------------


@pytest.fixture
async def api_with_allowlist(
    registry, store, runner, project_registry, run_monitor, deployer, session_store, tmp_path
):
    """WebSocketAPI pre-configured with an allowlist containing only test@example.com."""
    verifier = _FakeVerifier(
        identity=VerifiedIdentity(user_sub="test-user", email="test@example.com")
    )
    server = WebSocketAPI(
        registry,
        store,
        runner,
        project_registry,
        deployer,
        run_monitor,
        artalized_root=tmp_path,
        verifier=verifier,
        session_store=session_store,
        allowed_accounts=frozenset({"test@example.com"}),
    )
    await server.start(host="127.0.0.1", port=0)
    yield server
    await server.stop()


@pytest.fixture
async def api_with_allowlist_excluding_test_user(
    registry, store, runner, project_registry, run_monitor, deployer, session_store, tmp_path
):
    """WebSocketAPI with an allowlist that does NOT include test@example.com."""
    verifier = _FakeVerifier(
        identity=VerifiedIdentity(user_sub="test-user", email="test@example.com")
    )
    server = WebSocketAPI(
        registry,
        store,
        runner,
        project_registry,
        deployer,
        run_monitor,
        artalized_root=tmp_path,
        verifier=verifier,
        session_store=session_store,
        allowed_accounts=frozenset({"other@example.com"}),
    )
    await server.start(host="127.0.0.1", port=0)
    yield server
    await server.stop()


async def test_auth_ok_when_email_in_allowlist(api_with_allowlist):
    async with await _connect_unauthed(api_with_allowlist) as ws:
        resp = await _send_recv(ws, {"type": "auth", "id_token": "good"})
    assert resp["type"] == "auth_ok"


def _refusal_of(email: str, *, is_requested: bool = False) -> dict:
    return {
        "type": "auth_error",
        "code": "account_not_authorised",
        "error": "account not authorised",
        "email": email,
        "is_requested": is_requested,
    }


async def test_auth_rejected_when_email_not_in_allowlist(api_with_allowlist_excluding_test_user):
    async with await _connect_unauthed(api_with_allowlist_excluding_test_user) as ws:
        resp = await _send_recv(ws, {"type": "auth", "id_token": "good"})
    assert resp == _refusal_of("test@example.com", is_requested=True)


async def test_resume_is_refused_after_an_account_left_the_allowlist(
    registry, store, runner, project_registry, run_monitor, deployer, tmp_path
):
    """Taking an account off the list ends the access of its saved sign-ins too."""
    # Build a session store that already holds a session for test@example.com.
    existing_session_store = SessionStore(tmp_path / "existing_sessions.db")
    existing_session_store.open()
    identity = VerifiedIdentity(user_sub="test-user", email="test@example.com")
    pre_created_session = existing_session_store.create(identity)

    verifier = _FakeVerifier(identity=identity)
    server = WebSocketAPI(
        registry,
        store,
        runner,
        project_registry,
        deployer,
        run_monitor,
        artalized_root=tmp_path,
        verifier=verifier,
        session_store=existing_session_store,
        allowed_accounts=frozenset({"other@example.com"}),
    )
    await server.start(host="127.0.0.1", port=0)
    try:
        async with await _connect_unauthed(server) as ws:
            resp = await _send_recv(
                ws,
                {
                    "type": "resume",
                    "session_token": pre_created_session.token,
                },
            )
        assert resp == _refusal_of("test@example.com")
    finally:
        await server.stop()


# ---------------------------------------------------------------------------
# REQ-WORKFLOWPACK-003 AC-006 — server can register both watch-construct pipelines
#
# The two pipelines that originally carried this coverage (commit-watchdog and
# pr-watchdog) were retired with the acme pack.
# The watch construct they exercised is shipped by the reference pack, so the
# coverage is retargeted there rather than dropped.
# ---------------------------------------------------------------------------

_ARTALIZED_PROJECT_ROOT = Path(__file__).parent.parent.parent


def _deploy_reference_pack(workspace: Path) -> None:
    """Deploy the reference pack into a workspace's .artalized/ folder.

    Imports deploy_pack from the pipeline source tree so the test exercises
    the real deployment path without requiring artalized_pipeline to be
    installed in the server venv. The *package* directory's parent goes on
    ``sys.path`` and the module is imported as ``artalized_pipeline.deploy``,
    rather than loaded as a standalone file: a standalone load leaves the module
    with no package, so any intra-package import inside the engine's deploy path
    fails with "attempted relative import with no known parent package". The
    engine's own package layout is not this test's business to bypass.
    """
    import importlib
    import sys

    pipeline_root = _ARTALIZED_PROJECT_ROOT / "pipeline"
    if str(pipeline_root) not in sys.path:
        sys.path.insert(0, str(pipeline_root))

    deploy = importlib.import_module("artalized_pipeline.deploy")

    workspace.mkdir(parents=True, exist_ok=True)
    deploy.deploy_pack(_ARTALIZED_PROJECT_ROOT, "reference", workspace)


async def test_register_example_watch_pipeline(api, tmp_path):
    workspace = tmp_path / "ws"
    _deploy_reference_pack(workspace)
    pipeline_config = "reference:pipelines/example-watch.yaml"

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "register_pipeline",
                "workspace": str(workspace),
                "pipeline_config": pipeline_config,
            },
        )

    assert resp["type"] == "pipeline_registered"
    assert "pipeline_id" in resp


async def test_register_conditional_watchdog_pipeline(api, tmp_path):
    workspace = tmp_path / "ws"
    _deploy_reference_pack(workspace)
    pipeline_config = "reference:pipelines/example-conditional-watchdog.yaml"

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "register_pipeline",
                "workspace": str(workspace),
                "pipeline_config": pipeline_config,
            },
        )

    assert resp["type"] == "pipeline_registered"
    assert "pipeline_id" in resp


async def test_register_both_watch_pipelines_yields_distinct_ids(api, tmp_path):
    workspace = tmp_path / "ws"
    _deploy_reference_pack(workspace)

    async with await _connect(api) as ws:
        watch_resp = await _send_recv(
            ws,
            {
                "type": "register_pipeline",
                "workspace": str(workspace),
                "pipeline_config": "reference:pipelines/example-watch.yaml",
            },
        )
        conditional_resp = await _send_recv(
            ws,
            {
                "type": "register_pipeline",
                "workspace": str(workspace),
                "pipeline_config": "reference:pipelines/example-conditional-watchdog.yaml",
            },
        )

    assert watch_resp["type"] == "pipeline_registered"
    assert conditional_resp["type"] == "pipeline_registered"
    assert watch_resp["pipeline_id"] != conditional_resp["pipeline_id"]


async def test_register_example_watch_dag_snapshot_contains_expected_nodes(
    api, run_monitor, tmp_path
):
    workspace = tmp_path / "ws"
    _deploy_reference_pack(workspace)

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "register_pipeline",
                "workspace": str(workspace),
                "pipeline_config": "reference:pipelines/example-watch.yaml",
            },
        )

    assert resp["type"] == "pipeline_registered"
    pipeline_id = resp["pipeline_id"]

    snapshot = run_monitor.latest_snapshot_for_pipeline(pipeline_id)
    assert snapshot is not None, "No DAG snapshot saved after registration"
    node_ids = {n["id"] for n in snapshot["nodes"]}
    assert node_ids == {"begin", "on_commit"}


async def test_register_conditional_watchdog_dag_snapshot_contains_expected_nodes(
    api, run_monitor, tmp_path
):
    workspace = tmp_path / "ws"
    _deploy_reference_pack(workspace)

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "register_pipeline",
                "workspace": str(workspace),
                "pipeline_config": "reference:pipelines/example-conditional-watchdog.yaml",
            },
        )

    assert resp["type"] == "pipeline_registered"
    pipeline_id = resp["pipeline_id"]

    snapshot = run_monitor.latest_snapshot_for_pipeline(pipeline_id)
    assert snapshot is not None, "No DAG snapshot saved after registration"
    node_ids = {n["id"] for n in snapshot["nodes"]}
    assert node_ids == {"run", "setup", "guard", "post_arm"}


async def test_trigger_example_watch_pipeline(api, registry, tmp_path):
    workspace = tmp_path / "ws"
    _deploy_reference_pack(workspace)
    record = registry.register(
        str(workspace),
        "reference:pipelines/example-watch.yaml",
    )
    for capability in PackSandboxCapability:
        api._store.grant_pack_capability("reference", capability)

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "trigger_pipeline",
                "pipeline_id": record.id,
            },
        )

    assert resp["type"] == "pipeline_triggered"
    assert resp["pipeline_id"] == record.id


async def test_trigger_conditional_watchdog_pipeline(api, registry, tmp_path):
    workspace = tmp_path / "ws"
    _deploy_reference_pack(workspace)
    record = registry.register(
        str(workspace),
        "reference:pipelines/example-conditional-watchdog.yaml",
    )
    for capability in PackSandboxCapability:
        api._store.grant_pack_capability("reference", capability)

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "trigger_pipeline",
                "pipeline_id": record.id,
            },
        )

    assert resp["type"] == "pipeline_triggered"
    assert resp["pipeline_id"] == record.id


# -- pipeline.read / pipeline.write -------------------------------------------


async def test_pipeline_read_returns_yaml_content(api, tmp_path):
    workspace = tmp_path / "ws-read"
    workspace.mkdir()
    pipeline_dir = workspace / ".artalized" / "pipelines"
    pipeline_dir.mkdir(parents=True)
    (pipeline_dir / "dev.yaml").write_text("pipeline:\n  id: test\n  nodes: {}\n")

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "pipeline.read",
                "workspace": str(workspace),
                "pipeline_config": ".artalized/pipelines/dev.yaml",
            },
        )

    assert resp["type"] == "pipeline.read_ok"
    assert "pipeline:" in resp["yaml"]
    assert resp["workspace"] == str(workspace)
    assert resp["pipeline_config"] == ".artalized/pipelines/dev.yaml"
    assert resp["read_only"] is False
    assert "read_only_reason" not in resp


async def test_pipeline_read_of_a_first_party_pack_pipeline_reports_read_only(
    api, tmp_path, monkeypatch
):
    """REQ-UI-102 AC-1: the client cannot itself tell a first-party pack
    address from an authored/fetched one, so the read reply states it.
    """
    workspace = tmp_path / "ws-read-first-party"
    workspace.mkdir()
    body = "pipeline:\n  id: example\n  nodes: {}\n"
    _ship_platform_pack(tmp_path, monkeypatch, "reference", {"pipelines/example.yaml": body})

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "pipeline.read",
                "workspace": str(workspace),
                "pipeline_config": "reference:pipelines/example.yaml",
            },
        )

    assert resp["type"] == "pipeline.read_ok"
    assert resp["read_only"] is True
    assert "reference" in resp["read_only_reason"]
    assert "not editable in this project" in resp["read_only_reason"]


async def test_pipeline_read_of_an_authored_pack_pipeline_is_not_read_only(api, tmp_path):
    """An authored pack (not shipped by the platform) is writable, so its
    read reply must not claim read-only even though it has a pack address.
    """
    workspace = tmp_path / "ws-read-authored"
    pack_dir = workspace / ".artalized" / "packs" / "mypack" / "pipelines"
    pack_dir.mkdir(parents=True)
    (pack_dir / "example.yaml").write_text("pipeline:\n  id: example\n  nodes: {}\n")

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "pipeline.read",
                "workspace": str(workspace),
                "pipeline_config": "mypack:pipelines/example.yaml",
            },
        )

    assert resp["type"] == "pipeline.read_ok"
    assert resp["read_only"] is False
    assert "read_only_reason" not in resp


async def test_pipeline_read_missing_file_returns_error(api, tmp_path):
    workspace = tmp_path / "ws-read-missing"
    workspace.mkdir()

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "pipeline.read",
                "workspace": str(workspace),
                "pipeline_config": "nonexistent.yaml",
            },
        )

    assert resp["type"] == "error"
    assert "not found" in resp["message"]


async def test_pipeline_read_missing_fields_returns_error(api):
    async with await _connect(api) as ws:
        resp = await _send_recv(ws, {"type": "pipeline.read"})

    assert resp["type"] == "error"
    assert "Missing required fields" in resp["message"]


async def test_pipeline_write_saves_valid_yaml(api, tmp_path):
    workspace = tmp_path / "ws-write"
    workspace.mkdir()
    pipeline_dir = workspace / ".artalized" / "pipelines"
    pipeline_dir.mkdir(parents=True)
    schema_dir = workspace / ".artalized" / "schemas"
    schema_dir.mkdir(parents=True)
    (schema_dir / "pipeline.schema.json").write_text("{}")

    yaml_content = "pipeline:\n  id: written\n  nodes: {}\n"

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "pipeline.write",
                "workspace": str(workspace),
                "pipeline_config": ".artalized/pipelines/dev.yaml",
                "yaml": yaml_content,
            },
        )

    assert resp["type"] == "pipeline.write_ok"
    assert (pipeline_dir / "dev.yaml").read_text() == yaml_content


# ---------------------------------------------------------------------------
# REQ-PIPELINE-071 AC-011/AC-012: implicit stub-run triggers on open/save
# ---------------------------------------------------------------------------


def _stub_runnable_pipeline_yaml() -> str:
    return (
        "pipeline:\n"
        "  id: stub-trigger-pipeline\n"
        "  nodes:\n"
        "    build:\n"
        "      type: script\n"
        "      script: run.sh\n"
    )


async def test_pipeline_read_carries_a_clean_stub_run_warning_field(api, tmp_path):
    workspace = tmp_path / "ws-read-stub-trigger"
    workspace.mkdir()
    artalized = workspace / ".artalized"
    artalized.mkdir()
    (artalized / "llm_model_mapping.json").write_text(
        json.dumps({"haiku": "claude-haiku-4-5-20251001"})
    )
    pipeline_dir = artalized / "pipelines"
    pipeline_dir.mkdir()
    (pipeline_dir / "dev.yaml").write_text(_stub_runnable_pipeline_yaml())

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "pipeline.read",
                "workspace": str(workspace),
                "pipeline_config": ".artalized/pipelines/dev.yaml",
            },
        )

        assert resp["type"] == "pipeline.read_ok"
        # bug-011: the reply no longer waits on the stub run at all -- see
        # test_pipeline_read_replies_before_the_stub_run_completes below --
        # so a clean run's warning is never a field on this response.
        assert "stub_run_warning" not in resp
        # And since the run is clean, no `pipeline.stub_run_warning`
        # follow-up is sent either (only a non-clean run gets one).
        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(ws.recv(), timeout=1.0)

    # AC-012: the open trigger is read-only -- no coverage artifact appears.
    assert not (pipeline_dir / "dev.stub-coverage.json").exists()


async def test_pipeline_read_replies_before_the_stub_run_completes(api, tmp_path, monkeypatch):
    """bug-011 candidate 1 regression: `pipeline.read` must reply with the
    file content well before a slow stub run finishes, and the stub run's
    warning must arrive later as its own `pipeline.stub_run_warning`
    message -- never inline on `pipeline.read_ok`, and never something the
    read itself waits on."""
    from artalized_server import api as api_module

    workspace = tmp_path / "ws-read-stub-async"
    workspace.mkdir()
    artalized = workspace / ".artalized"
    artalized.mkdir()
    (artalized / "llm_model_mapping.json").write_text(
        json.dumps({"haiku": "claude-haiku-4-5-20251001"})
    )
    pipeline_dir = artalized / "pipelines"
    pipeline_dir.mkdir()
    (pipeline_dir / "dev.yaml").write_text(_stub_runnable_pipeline_yaml())

    stub_run = HeldCall()

    def _held_stub_run_warning_text(workspace_root, pipeline_path):
        # Runs in a worker thread via asyncio.to_thread, so holding it does not
        # block the event loop.
        stub_run.hold()
        return "1 stub-run path(s) failed: p1 (node 'build')"

    monkeypatch.setattr(api_module, "_stub_run_warning_text", _held_stub_run_warning_text)

    async with await _connect(api) as ws:
        await ws.send(
            json.dumps(
                {
                    "type": "pipeline.read",
                    "workspace": str(workspace),
                    "pipeline_config": ".artalized/pipelines/dev.yaml",
                }
            )
        )
        resp = json.loads(await asyncio.wait_for(ws.recv(), timeout=2 * GIVE_UP_SECONDS))

        assert resp["type"] == "pipeline.read_ok"
        assert "pipeline:" in resp["yaml"]
        assert "stub_run_warning" not in resp
        assert not stub_run.gave_up, "pipeline.read_ok must not wait on the stub run"
        stub_run.release()

        follow_up = json.loads(await asyncio.wait_for(ws.recv(), timeout=5.0))
        assert follow_up["type"] == "pipeline.stub_run_warning"
        assert follow_up["workspace"] == str(workspace)
        assert follow_up["pipeline_config"] == ".artalized/pipelines/dev.yaml"
        assert "failed" in follow_up["stub_run_warning"]


async def test_pipeline_write_replies_before_the_stub_run_completes(api, tmp_path, monkeypatch):
    """bug-013 regression: `pipeline.write` must reply once the file is on
    disk, well before a slow stub run (and coverage generation) finishes --
    the same asynchronous-follow-up shape Task 11 gave `pipeline.read`."""
    from artalized_server import api as api_module

    workspace = tmp_path / "ws-write-stub-async"
    workspace.mkdir()
    artalized = workspace / ".artalized"
    artalized.mkdir()
    (artalized / "llm_model_mapping.json").write_text(
        json.dumps({"haiku": "claude-haiku-4-5-20251001"})
    )
    pipeline_dir = artalized / "pipelines"
    pipeline_dir.mkdir()

    stub_run = HeldCall()

    def _held_stub_run_warning_text(workspace_root, pipeline_path):
        # Runs in a worker thread via asyncio.to_thread, so holding it does not
        # block the event loop.
        stub_run.hold()
        return "1 stub-run path(s) failed: p1 (node 'build')"

    monkeypatch.setattr(api_module, "_stub_run_warning_text", _held_stub_run_warning_text)
    monkeypatch.setattr(api_module, "_invoke_stub_coverage_generate_cli", lambda *a, **k: None)

    async with await _connect(api) as ws:
        await ws.send(
            json.dumps(
                {
                    "type": "pipeline.write",
                    "workspace": str(workspace),
                    "pipeline_config": ".artalized/pipelines/dev.yaml",
                    "yaml": _stub_runnable_pipeline_yaml(),
                }
            )
        )
        resp = json.loads(await asyncio.wait_for(ws.recv(), timeout=2 * GIVE_UP_SECONDS))

        assert resp["type"] == "pipeline.write_ok"
        assert "stub_run_warning" not in resp
        assert not stub_run.gave_up, "pipeline.write_ok must not wait on the stub run"
        stub_run.release()

        follow_up = json.loads(await asyncio.wait_for(ws.recv(), timeout=5.0))
        assert follow_up["type"] == "pipeline.stub_run_warning"
        assert follow_up["workspace"] == str(workspace)
        assert follow_up["pipeline_config"] == ".artalized/pipelines/dev.yaml"
        assert "failed" in follow_up["stub_run_warning"]


async def test_pipeline_write_reconciles_the_coverage_artifact(api, tmp_path):
    workspace = tmp_path / "ws-write-stub-trigger"
    workspace.mkdir()
    artalized = workspace / ".artalized"
    artalized.mkdir()
    (artalized / "llm_model_mapping.json").write_text(
        json.dumps({"haiku": "claude-haiku-4-5-20251001"})
    )
    pipeline_dir = artalized / "pipelines"
    pipeline_dir.mkdir()
    schema_dir = artalized / "schemas"
    schema_dir.mkdir()
    (schema_dir / "pipeline.schema.json").write_text("{}")

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "pipeline.write",
                "workspace": str(workspace),
                "pipeline_config": ".artalized/pipelines/dev.yaml",
                "yaml": _stub_runnable_pipeline_yaml(),
            },
        )
        assert resp["type"] == "pipeline.write_ok"
        assert "stub_run_warning" not in resp

        # bug-013: coverage generation runs asynchronously after `write_ok`
        # now (Task 12), so the artifact is only guaranteed present once the
        # connection has stayed open long enough for the background follow-up
        # to finish -- a clean run sends no `pipeline.stub_run_warning`, so
        # poll for the artifact file instead of waiting on a message.
        artifact_path = pipeline_dir / "dev.stub-coverage.json"
        for _ in range(50):
            if artifact_path.is_file():
                break
            await asyncio.sleep(0.1)
    assert artifact_path.is_file()
    artifact = json.loads(artifact_path.read_text())
    assert artifact["pipeline"] == "stub-trigger-pipeline"


async def test_pipeline_write_rejects_invalid_yaml_syntax(api, tmp_path):
    workspace = tmp_path / "ws-write-bad"
    workspace.mkdir()

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "pipeline.write",
                "workspace": str(workspace),
                "pipeline_config": "dev.yaml",
                "yaml": ":\n  - [invalid yaml",
            },
        )

    assert resp["type"] == "pipeline.write_error"
    assert "Invalid YAML" in resp["message"]


async def test_pipeline_write_rejects_schema_violation(api, tmp_path):
    workspace = tmp_path / "ws-write-schema"
    workspace.mkdir()
    schema_dir = workspace / ".artalized" / "schemas"
    schema_dir.mkdir(parents=True)
    (schema_dir / "pipeline.schema.json").write_text(
        json.dumps(
            {
                "type": "object",
                "required": ["pipeline"],
                "properties": {"pipeline": {"type": "object"}},
                "additionalProperties": False,
            }
        )
    )
    pipeline_dir = workspace / ".artalized" / "pipelines"
    pipeline_dir.mkdir(parents=True)

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "pipeline.write",
                "workspace": str(workspace),
                "pipeline_config": ".artalized/pipelines/dev.yaml",
                "yaml": "invalid_key: true\n",
            },
        )

    assert resp["type"] == "pipeline.write_error"
    assert "Schema validation failed" in resp["message"]
    assert not (pipeline_dir / "dev.yaml").exists()


async def test_pipeline_write_missing_fields_returns_error(api):
    async with await _connect(api) as ws:
        resp = await _send_recv(ws, {"type": "pipeline.write", "workspace": "/tmp"})

    assert resp["type"] == "error"
    assert "Missing required fields" in resp["message"]


# -- TC-007: uuid mutation guard, duplicate uuid/name ----------------------------


async def test_pipeline_write_rejects_duplicate_uuid(api, tmp_path):
    """TC-007: pipeline.write rejects payloads with duplicate uuid values."""
    workspace = tmp_path / "ws-dup-uuid"
    workspace.mkdir()
    yaml_content = (
        "pipeline:\n"
        "  id: test\n"
        ""
        "  nodes:\n"
        "    node-a:\n"
        "      uuid: same-uuid\n"
        "      type: start\n"
        "    node-b:\n"
        "      uuid: same-uuid\n"
        "      type: workflow\n"
    )

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "pipeline.write",
                "workspace": str(workspace),
                "pipeline_config": "pipeline.yaml",
                "yaml": yaml_content,
            },
        )

    assert resp["type"] == "pipeline.write_error"
    assert "Duplicate uuid" in resp["message"]


async def test_pipeline_write_rejects_duplicate_name(api, tmp_path):
    """TC-007: pipeline.write rejects payloads with duplicate name values."""
    workspace = tmp_path / "ws-dup-name"
    workspace.mkdir()
    yaml_content = (
        "pipeline:\n"
        "  id: test\n"
        ""
        "  nodes:\n"
        "    uuid-a:\n"
        "      uuid: uuid-a\n"
        "      name: Shared Name\n"
        "      type: start\n"
        "    uuid-b:\n"
        "      uuid: uuid-b\n"
        "      name: Shared Name\n"
        "      type: workflow\n"
    )

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "pipeline.write",
                "workspace": str(workspace),
                "pipeline_config": "pipeline.yaml",
                "yaml": yaml_content,
            },
        )

    assert resp["type"] == "pipeline.write_error"
    assert "Duplicate name" in resp["message"]


async def test_pipeline_write_rejects_invalid_named_base_session(api, tmp_path):
    """REQ-PIPELINE-078 AC-007: a base_session naming a non-ancestor is
    refused through the public pipeline.write path, naming both nodes."""
    workspace = tmp_path / "ws-base-session-invalid"
    workspace.mkdir()
    yaml_content = (
        "pipeline:\n"
        "  id: test\n"
        "  nodes:\n"
        "    unrelated:\n"
        "      type: agent\n"
        "      contract: c.impl\n"
        "    root:\n"
        "      type: agent\n"
        "      contract: c.impl\n"
        "    consumer:\n"
        "      type: agent\n"
        "      contract: c.impl\n"
        "      context: shared\n"
        "      base_session: unrelated\n"
        "      input:\n"
        '        upstream_output: "${nodes.root.output}"\n'
    )

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "pipeline.write",
                "workspace": str(workspace),
                "pipeline_config": "pipeline.yaml",
                "yaml": yaml_content,
            },
        )

    assert resp["type"] == "pipeline.write_error"
    assert "consumer" in resp["message"]
    assert "unrelated" in resp["message"]


async def test_pipeline_write_accepts_valid_named_base_session(api, tmp_path):
    """A base_session naming a valid upstream ancestor agent node writes ok."""
    workspace = tmp_path / "ws-base-session-valid"
    workspace.mkdir()
    yaml_content = (
        "pipeline:\n"
        "  id: test\n"
        "  nodes:\n"
        "    base:\n"
        "      type: agent\n"
        "      contract: c.impl\n"
        "    sibling:\n"
        "      type: agent\n"
        "      contract: c.impl\n"
        "      context: shared\n"
        "      input:\n"
        '        upstream_output: "${nodes.base.output}"\n'
        "    consumer:\n"
        "      type: agent\n"
        "      contract: c.impl\n"
        "      context: shared\n"
        "      base_session: base\n"
        "      input:\n"
        '        upstream_output: "${nodes.sibling.output}"\n'
    )

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "pipeline.write",
                "workspace": str(workspace),
                "pipeline_config": "pipeline.yaml",
                "yaml": yaml_content,
            },
        )

    assert resp["type"] == "pipeline.write_ok"


async def test_pipeline_write_rejects_a_shared_node_with_no_session_to_continue(api, tmp_path):
    """A shared node whose only upstream is a script would always start cold, so
    the public API refuses it exactly as pipeline startup does."""
    workspace = tmp_path / "ws-shared-without-session"
    workspace.mkdir()
    yaml_content = (
        "pipeline:\n"
        "  id: test\n"
        "  nodes:\n"
        "    prepare:\n"
        "      type: script\n"
        "      script: run.sh\n"
        "      outputs:\n"
        "        output: stdout\n"
        "    consumer:\n"
        "      type: agent\n"
        "      contract: c.impl\n"
        "      context: shared\n"
        "      input:\n"
        '        upstream_output: "${nodes.prepare.output}"\n'
    )

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "pipeline.write",
                "workspace": str(workspace),
                "pipeline_config": "pipeline.yaml",
                "yaml": yaml_content,
            },
        )

    assert resp["type"] == "pipeline.write_error"
    assert "'consumer'" in resp["message"]
    assert "no session to continue" in resp["message"]


async def test_pipeline_write_rejects_invalid_pipeline_node_base_session(api, tmp_path):
    """REQ-PIPELINE-079 AC-003: a `pipeline` node's base_session naming a
    non-ancestor is refused through the public pipeline.write path, naming
    both nodes -- the same in-document ancestor check applies whether the
    declaring node is an `agent` or a `pipeline` node."""
    workspace = tmp_path / "ws-pipeline-node-base-session-invalid"
    workspace.mkdir()
    yaml_content = (
        "pipeline:\n"
        "  id: test\n"
        "  nodes:\n"
        "    unrelated:\n"
        "      type: agent\n"
        "      contract: c.impl\n"
        "    root:\n"
        "      type: agent\n"
        "      contract: c.impl\n"
        "    run:\n"
        "      type: pipeline\n"
        "      pipeline: callee\n"
        "      base_session: unrelated\n"
        "      input:\n"
        '        seed: "${nodes.root.output}"\n'
    )

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "pipeline.write",
                "workspace": str(workspace),
                "pipeline_config": "pipeline.yaml",
                "yaml": yaml_content,
            },
        )

    assert resp["type"] == "pipeline.write_error"
    assert "run" in resp["message"]
    assert "unrelated" in resp["message"]


async def test_pipeline_write_accepts_valid_pipeline_node_base_session(api, tmp_path):
    """A `pipeline` node's base_session naming a valid upstream ancestor agent
    node writes ok, even though the named callee ('callee') is never written
    to this workspace -- the cross-file caller/callee pairing is not checked
    at write time (only at the callee-inclusive engine startup check)."""
    workspace = tmp_path / "ws-pipeline-node-base-session-valid"
    workspace.mkdir()
    yaml_content = (
        "pipeline:\n"
        "  id: test\n"
        "  nodes:\n"
        "    base:\n"
        "      type: agent\n"
        "      contract: c.impl\n"
        "    run:\n"
        "      type: pipeline\n"
        "      pipeline: callee\n"
        "      base_session: base\n"
        "      input:\n"
        '        seed: "${nodes.base.output}"\n'
    )

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "pipeline.write",
                "workspace": str(workspace),
                "pipeline_config": "pipeline.yaml",
                "yaml": yaml_content,
            },
        )

    assert resp["type"] == "pipeline.write_ok"


async def test_pipeline_write_accepts_valid_session_input_declaration(api, tmp_path):
    """A callee-side `type: session` input consumed by exactly one node's
    `base_session: inputs.<name>` writes ok as its own standalone document."""
    workspace = tmp_path / "ws-session-input-valid"
    workspace.mkdir()
    yaml_content = (
        "pipeline:\n"
        "  id: callee\n"
        "  inputs:\n"
        "    parent_session:\n"
        "      type: session\n"
        "      source: caller\n"
        "      label: parent_session\n"
        "  nodes:\n"
        "    step:\n"
        "      type: agent\n"
        "      contract: c.impl\n"
        "      context: shared\n"
        "      base_session: inputs.parent_session\n"
    )

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "pipeline.write",
                "workspace": str(workspace),
                "pipeline_config": "pipeline.yaml",
                "yaml": yaml_content,
            },
        )

    assert resp["type"] == "pipeline.write_ok"


async def test_pipeline_write_rejects_malformed_session_input_reference(api, tmp_path):
    """REQ-PIPELINE-079 AC-003: `base_session: inputs.<name>` naming an input
    that is not declared `type: session` is refused, even in one document."""
    workspace = tmp_path / "ws-session-input-malformed"
    workspace.mkdir()
    yaml_content = (
        "pipeline:\n"
        "  id: callee\n"
        "  nodes:\n"
        "    step:\n"
        "      type: agent\n"
        "      contract: c.impl\n"
        "      context: shared\n"
        "      base_session: inputs.parent_session\n"
    )

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "pipeline.write",
                "workspace": str(workspace),
                "pipeline_config": "pipeline.yaml",
                "yaml": yaml_content,
            },
        )

    assert resp["type"] == "pipeline.write_error"
    assert "parent_session" in resp["message"]


async def test_pipeline_write_refreshes_dag_snapshot(api, registry, run_monitor, tmp_path):
    """pipeline.write must refresh the persisted DAG snapshot so the monitor
    renders the post-edit topology (regression: stale snapshot caused the
    monitor to render nodes added after registration as missing / idle)."""
    workspace = tmp_path / "ws-snap-refresh"
    workspace.mkdir()
    pipeline_dir = workspace / ".artalized" / "pipelines"
    pipeline_dir.mkdir(parents=True)
    original_yaml = (
        "pipeline:\n"
        "  id: test\n"
        ""
        "  nodes:\n"
        "    start_node:\n"
        "      uuid: start_node\n"
        "      type: start\n"
    )
    (pipeline_dir / "dev.yaml").write_text(original_yaml)
    pipeline = registry.register(str(workspace), ".artalized/pipelines/dev.yaml")
    run_monitor.save_dag_snapshot(pipeline.id, [{"id": "start_node", "type": "start"}], [])

    updated_yaml = (
        "pipeline:\n"
        "  id: test\n"
        ""
        "  nodes:\n"
        "    start_node:\n"
        "      uuid: start_node\n"
        "      type: start\n"
        "    hitl_gate:\n"
        "      uuid: hitl_gate\n"
        "      type: hitl\n"
        "      script: scripts/gate.py\n"
        "      input:\n"
        '        started: "${nodes.start_node.output}"\n'
    )

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "pipeline.write",
                "workspace": str(workspace),
                "pipeline_config": ".artalized/pipelines/dev.yaml",
                "yaml": updated_yaml,
            },
        )

    assert resp["type"] == "pipeline.write_ok"
    snap = run_monitor.latest_snapshot_for_pipeline(pipeline.id)
    assert snap is not None
    node_ids = {n["id"] for n in snap["nodes"]}
    assert node_ids == {"start_node", "hitl_gate"}
    edge_tuples = {(e["source"], e["target"]) for e in snap["edges"]}
    assert ("start_node", "hitl_gate") in edge_tuples


async def test_pipeline_write_registers_a_new_workspace_pipeline(
    api, registry, run_monitor, tmp_path
):
    """bug-006: pipeline.write to an unregistered plain workspace path now
    registers it -- the file is no longer left invisible until restart."""
    workspace = tmp_path / "ws-snap-no-reg"
    workspace.mkdir()
    pipeline_dir = workspace / ".artalized" / "pipelines"
    pipeline_dir.mkdir(parents=True)
    yaml_content = "pipeline:\n  id: test\n  nodes:\n    n:\n      uuid: n\n      type: start\n"

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "pipeline.write",
                "workspace": str(workspace),
                "pipeline_config": ".artalized/pipelines/copied.yaml",
                "yaml": yaml_content,
            },
        )

    assert resp["type"] == "pipeline.write_ok"
    assert resp["pipeline_id"]
    records = [
        r
        for r in registry.list_by_workspace(str(workspace))
        if r.pipeline_config == ".artalized/pipelines/copied.yaml"
    ]
    assert len(records) == 1
    assert records[0].id == resp["pipeline_id"]
    assert run_monitor.latest_snapshot_for_pipeline(resp["pipeline_id"]) is not None


async def test_pipeline_write_new_pipeline_is_listed_without_restart(
    api, registry, project_registry, tmp_path
):
    """The golden-rule test: the bug crossed the seam between pipeline.write
    and list_pipelines. This must fail with the original symptom (the
    written pipeline missing from the list) if the auto-registration call is
    reverted."""
    workspace = tmp_path / "ws-list-live"
    workspace.mkdir()
    pipeline_dir = workspace / ".artalized" / "pipelines"
    pipeline_dir.mkdir(parents=True)
    yaml_content = "pipeline:\n  id: test\n  nodes:\n    n:\n      uuid: n\n      type: start\n"
    project = project_registry.register("proj", str(workspace))

    async with await _connect(api) as ws:
        write_resp = await _send_recv(
            ws,
            {
                "type": "pipeline.write",
                "workspace": str(workspace),
                "pipeline_config": ".artalized/pipelines/copied.yaml",
                "yaml": yaml_content,
            },
        )
        assert write_resp["type"] == "pipeline.write_ok"
        list_resp = await _send_recv(
            ws,
            {
                "type": "list_pipelines",
                "project_id": project.id,
            },
        )

    configs = [p["pipeline_config"] for p in list_resp["pipelines"]]
    assert ".artalized/pipelines/copied.yaml" in configs


async def test_pipeline_write_does_not_duplicate_an_existing_registration(api, registry, tmp_path):
    """A pipeline_config that already names a live record must not mint a
    second one -- `registry.register` is not idempotent."""
    workspace = tmp_path / "ws-no-dup"
    workspace.mkdir()
    pipeline_dir = workspace / ".artalized" / "pipelines"
    pipeline_dir.mkdir(parents=True)
    yaml_content = "pipeline:\n  id: test\n  nodes:\n    n:\n      uuid: n\n      type: start\n"
    (pipeline_dir / "dev.yaml").write_text(yaml_content)
    pre_registered = registry.register(str(workspace), ".artalized/pipelines/dev.yaml")

    async with await _connect(api) as ws:
        first = await _send_recv(
            ws,
            {
                "type": "pipeline.write",
                "workspace": str(workspace),
                "pipeline_config": ".artalized/pipelines/dev.yaml",
                "yaml": yaml_content,
            },
        )
        second = await _send_recv(
            ws,
            {
                "type": "pipeline.write",
                "workspace": str(workspace),
                "pipeline_config": ".artalized/pipelines/dev.yaml",
                "yaml": yaml_content,
            },
        )

    assert first["pipeline_id"] == pre_registered.id
    assert second["pipeline_id"] == pre_registered.id
    records = [
        r
        for r in registry.list_by_workspace(str(workspace))
        if r.pipeline_config == ".artalized/pipelines/dev.yaml"
    ]
    assert len(records) == 1


async def test_pipeline_write_does_not_register_a_pack_address(
    api, registry, tmp_path, monkeypatch
):
    """Pack addresses are owned by install-packs reconciliation; pipeline.write
    must never register one on its own."""
    workspace = tmp_path / "ws"
    workspace.mkdir()
    _ship_platform_pack(
        tmp_path, monkeypatch, "reference", {"pipelines/example.yaml": "pipeline: {}\n"}
    )
    installed = workspace / ".artalized" / "packs" / "community" / "pipelines"
    installed.mkdir(parents=True)
    (installed / "theirs.yaml").write_text("pipeline:\n  id: theirs\n  nodes: {}\n")
    body = "pipeline:\n  id: theirs\n  nodes:\n    added:\n      type: script\n"

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "pipeline.write",
                "workspace": str(workspace),
                "pipeline_config": "community:pipelines/theirs.yaml",
                "yaml": body,
            },
        )

    assert resp["type"] == "pipeline.write_ok"
    assert resp["pipeline_id"] is None
    assert registry.list_by_workspace(str(workspace)) == []


async def test_pipeline_write_is_refused_for_a_person_who_is_not_the_owner(
    make_registration_api, registry, project_registry, tmp_path
):
    """A pipeline runs with the owner's rights, so only the owner writes one."""
    api = await make_registration_api()
    treat_as_remote_accounts(api, "test@example.com")
    workspace = tmp_path / "ws-denied"
    pipeline_dir = workspace / ".artalized" / "pipelines"
    pipeline_dir.mkdir(parents=True)
    project_registry.register("P", str(workspace), None)

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "pipeline.write",
                "workspace": str(workspace),
                "pipeline_config": ".artalized/pipelines/copied.yaml",
                "yaml": "pipeline:\n  id: test\n  nodes: {}\n",
            },
        )

    assert resp["type"] == "error"
    assert resp["code"] == "not_authorized"
    assert list(pipeline_dir.iterdir()) == []
    assert registry.list_by_workspace(str(workspace)) == []


async def test_pipeline_write_does_not_auto_start_a_copied_pipeline(
    api, registry, run_monitor, tmp_path
):
    """A save/copy must never launch a run as a side effect, even when the
    written YAML declares auto_start: true."""
    workspace = tmp_path / "ws-no-autostart"
    workspace.mkdir()
    pipeline_dir = workspace / ".artalized" / "pipelines"
    pipeline_dir.mkdir(parents=True)
    yaml_content = (
        "pipeline:\n"
        "  id: test\n"
        "  auto_start: true\n"
        ""
        "  nodes:\n"
        "    n:\n"
        "      uuid: n\n"
        "      type: start\n"
    )
    triggered = _record_runner_calls(api)

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "pipeline.write",
                "workspace": str(workspace),
                "pipeline_config": ".artalized/pipelines/copied.yaml",
                "yaml": yaml_content,
            },
        )

    assert resp["type"] == "pipeline.write_ok"
    assert resp["pipeline_id"]
    await asyncio.sleep(0.05)
    assert triggered == []


async def test_runs_dag_reads_only_sqlite_snapshot_no_yaml_read(
    api, registry, run_monitor, store, project_registry, tmp_path
):
    """AC-004: runs.dag is served entirely from the SQLite DAG snapshot; the
    request path performs no filesystem read of the pipeline YAML. The live YAML
    on disk deliberately declares a DIFFERENT topology than the persisted
    snapshot -- the response must follow the snapshot (name/interactive/config,
    edges, and per-node run_state), which proves the YAML is never read to build
    it. Resolved OQ-3: a historical run renders against the DAG it executed.
    """
    workspace = tmp_path / "ws-sqlite-only"
    workspace.mkdir()
    pipeline_dir = workspace / ".artalized" / "pipelines"
    pipeline_dir.mkdir(parents=True)
    # Live YAML declares a single unrelated node. If the request path read it,
    # the response would leak `yaml_only_node` and drop the snapshot topology.
    (pipeline_dir / "dev.yaml").write_text(
        "pipeline:\n  id: sqlite-only\n  nodes:\n    yaml_only_node:\n      type: start\n"
    )
    project = project_registry.register("sqlite-only-proj", str(workspace))
    pipeline = registry.register(str(workspace), ".artalized/pipelines/dev.yaml")

    # A COMPLETE snapshot -- the exact shape parse_pipeline_dag writes at
    # registration: name/interactive/config present on every node.
    import sqlite3 as _sqlite3

    branch_id = "branch-sqlite-only"
    run_id = "run-sqlite-only"
    snap_id = "snap-sqlite-only"
    nodes_json = (
        '[{"id":"start_node","type":"start","name":"Start",'
        '"interactive":false,"config":{}},'
        '{"id":"chat","type":"script","name":"Chat with user",'
        '"interactive":true,"config":{"script":"scripts/chat.py"}}]'
    )
    edges_json = '[{"source":"start_node","target":"chat"}]'
    conn = _sqlite3.connect(store._db_path)
    conn.execute("PRAGMA foreign_keys = OFF")
    conn.execute(
        "INSERT INTO dag_snapshots (id, pipeline_id, nodes, edges, created_at) "
        "VALUES (?, ?, ?, ?, '2026-05-01T00:00:00Z')",
        (snap_id, pipeline.id, nodes_json, edges_json),
    )
    conn.execute(
        "INSERT INTO branches (id, pipeline_id, branch_name, "
        "max_concurrent_runs, on_cap_reached, created_at) "
        "VALUES (?, ?, 'main', 1, 'queue', '2026-05-01T00:00:00Z')",
        (branch_id, pipeline.id),
    )
    conn.execute(
        "INSERT INTO runs (id, pipeline_id, branch_id, run_number, "
        "trigger_source, dag_snapshot_id, status, start_timestamp) "
        "VALUES (?, ?, ?, 1, 'api', ?, 'running', '2026-06-01T00:00:00Z')",
        (run_id, pipeline.id, branch_id, snap_id),
    )
    conn.execute(
        "INSERT INTO node_runs (id, run_id, node_id, status, start_timestamp) "
        "VALUES ('nr-start', ?, 'start_node', 'completed', '2026-06-01T00:00:01Z')",
        (run_id,),
    )
    conn.execute(
        "INSERT INTO node_runs (id, run_id, node_id, status, start_timestamp) "
        "VALUES ('nr-chat', ?, 'chat', 'running', '2026-06-01T00:00:02Z')",
        (run_id,),
    )
    conn.commit()
    conn.close()

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "runs.dag",
                "run_id": run_id,
                "project_id": project.id,
            },
        )

    assert resp["type"] == "run_dag"
    dag = resp["dag"]
    node_map = {n["id"]: n for n in dag["nodes"]}
    # Response follows the SQLite snapshot, not the live YAML.
    assert set(node_map) == {"start_node", "chat"}
    assert "yaml_only_node" not in node_map, (
        "runs.dag must not read the live YAML in the request path (AC-004)"
    )
    # Snapshot-carried presentation fields are served through unchanged.
    assert node_map["chat"]["name"] == "Chat with user"
    assert node_map["chat"]["interactive"] is True
    assert node_map["chat"]["config"] == {"script": "scripts/chat.py"}
    assert node_map["start_node"]["interactive"] is False
    # Per-node run state is overlaid from node_runs.
    assert node_map["start_node"]["run_state"] == "completed"
    assert node_map["chat"]["run_state"] == "running"
    # Edge comes from the snapshot.
    edge_keys = {(e["source"], e["target"]) for e in dag["edges"]}
    assert ("start_node", "chat") in edge_keys


async def test_pipeline_write_rejects_uuid_mutation(api, tmp_path):
    """TC-007: pipeline.write rejects a payload where an existing node's uuid changed."""
    workspace = tmp_path / "ws-uuid-mut"
    workspace.mkdir()
    pipeline_dir = workspace / ".artalized" / "pipelines"
    pipeline_dir.mkdir(parents=True)

    original_yaml = (
        "pipeline:\n"
        "  id: test\n"
        ""
        "  nodes:\n"
        "    node-a:\n"
        "      uuid: original-uuid\n"
        "      type: start\n"
    )
    (pipeline_dir / "dev.yaml").write_text(original_yaml)

    mutated_yaml = (
        "pipeline:\n"
        "  id: test\n"
        ""
        "  nodes:\n"
        "    node-a:\n"
        "      uuid: changed-uuid\n"
        "      type: start\n"
    )

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "pipeline.write",
                "workspace": str(workspace),
                "pipeline_config": ".artalized/pipelines/dev.yaml",
                "yaml": mutated_yaml,
            },
        )

    assert resp["type"] == "pipeline.write_error"
    assert "UUID mutation rejected" in resp["message"]


async def test_pipeline_write_allows_legacy_node_uuid_migration(api, tmp_path):
    """REQ-UI-077 AC-003: minting a uuid for a node that had none is migration.

    The guard above defaulted a missing `uuid:` to the node's map key, so the
    REQ-UI-025 migration write -- the editor's whole reason for auto-saving a
    legacy pipeline on open -- was rejected as a mutation. Only a real-path
    open ever reached this handler, so no fake-service test could observe it.
    """
    workspace = tmp_path / "ws-uuid-migration"
    workspace.mkdir()
    pipeline_dir = workspace / ".artalized" / "pipelines"
    pipeline_dir.mkdir(parents=True)

    legacy_yaml = "pipeline:\n  id: test\n  nodes:\n    start:\n      type: start\n"
    (pipeline_dir / "dev.yaml").write_text(legacy_yaml)

    migrated_yaml = (
        "pipeline:\n"
        "  id: test\n"
        "  nodes:\n"
        "    start:\n"
        "      uuid: 11111111-2222-4333-8444-555555555555\n"
        "      name: start\n"
        "      type: start\n"
    )

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "pipeline.write",
                "workspace": str(workspace),
                "pipeline_config": ".artalized/pipelines/dev.yaml",
                "yaml": migrated_yaml,
            },
        )

    assert resp["type"] == "pipeline.write_ok"
    assert (pipeline_dir / "dev.yaml").read_text() == migrated_yaml


async def test_pipeline_write_still_rejects_mutation_of_a_migrated_uuid(api, tmp_path):
    """REQ-UI-077 AC-003: the narrowing is scoped to the absent-uuid case only.

    Once a node carries a uuid -- including one a prior migration wrote -- the
    guard applies unchanged, so the migration allowance cannot be used to
    re-key an existing node.
    """
    workspace = tmp_path / "ws-uuid-migrated-then-mutated"
    workspace.mkdir()
    pipeline_dir = workspace / ".artalized" / "pipelines"
    pipeline_dir.mkdir(parents=True)

    migrated_yaml = (
        "pipeline:\n"
        "  id: test\n"
        "  nodes:\n"
        "    start:\n"
        "      uuid: 11111111-2222-4333-8444-555555555555\n"
        "      type: start\n"
    )
    (pipeline_dir / "dev.yaml").write_text(migrated_yaml)

    remutated_yaml = migrated_yaml.replace(
        "11111111-2222-4333-8444-555555555555",
        "99999999-8888-4777-8666-555555555555",
    )

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "pipeline.write",
                "workspace": str(workspace),
                "pipeline_config": ".artalized/pipelines/dev.yaml",
                "yaml": remutated_yaml,
            },
        )

    assert resp["type"] == "pipeline.write_error"
    assert "UUID mutation rejected" in resp["message"]
    assert (pipeline_dir / "dev.yaml").read_text() == migrated_yaml


async def test_pipeline_write_rejects_absent_uuid_node_claiming_a_sibling_uuid(api, tmp_path):
    """REQ-UI-077 AC-003: minting is allowed, taking a sibling's identity is not.

    A partially-migrated file can hold one node with no `uuid:` beside one that
    carries uuid X. Skipping the guard for the uuid-less node accepted a write
    that dropped the X-node and handed X to its sibling -- an identity transfer
    the in-pipeline duplicate check cannot see, because X still appears exactly
    once in the new content.
    """
    workspace = tmp_path / "ws-uuid-sibling-claim"
    workspace.mkdir()
    pipeline_dir = workspace / ".artalized" / "pipelines"
    pipeline_dir.mkdir(parents=True)

    partially_migrated_yaml = (
        "pipeline:\n"
        "  id: test\n"
        "  nodes:\n"
        "    start:\n"
        "      type: start\n"
        "    worker:\n"
        "      uuid: 11111111-2222-4333-8444-555555555555\n"
        "      type: script\n"
    )
    (pipeline_dir / "dev.yaml").write_text(partially_migrated_yaml)

    identity_theft_yaml = (
        "pipeline:\n"
        "  id: test\n"
        "  nodes:\n"
        "    start:\n"
        "      uuid: 11111111-2222-4333-8444-555555555555\n"
        "      type: start\n"
    )

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "pipeline.write",
                "workspace": str(workspace),
                "pipeline_config": ".artalized/pipelines/dev.yaml",
                "yaml": identity_theft_yaml,
            },
        )

    assert resp["type"] == "pipeline.write_error"
    # The message must state the sibling-collision reason, not the changed-uuid
    # reason: this node carries no stored uuid, so reporting one it "changed
    # from" asserts something false about the file on disk.
    assert "UUID mutation rejected" in resp["message"]
    assert "carries no stored uuid" in resp["message"]
    assert "already held by another node" in resp["message"]
    assert "cannot change from" not in resp["message"]
    assert (pipeline_dir / "dev.yaml").read_text() == partially_migrated_yaml


async def test_pipeline_write_allows_new_node_addition(api, tmp_path):
    """TC-007: adding a new node (new uuid) to an existing pipeline is allowed."""
    workspace = tmp_path / "ws-new-node"
    workspace.mkdir()
    pipeline_dir = workspace / ".artalized" / "pipelines"
    pipeline_dir.mkdir(parents=True)

    original_yaml = (
        "pipeline:\n  id: test\n  nodes:\n    node-a:\n      uuid: uuid-a\n      type: start\n"
    )
    (pipeline_dir / "dev.yaml").write_text(original_yaml)

    extended_yaml = (
        "pipeline:\n"
        "  id: test\n"
        ""
        "  nodes:\n"
        "    node-a:\n"
        "      uuid: uuid-a\n"
        "      type: start\n"
        "    node-b:\n"
        "      uuid: uuid-b\n"
        "      type: workflow\n"
        "      input:\n"
        '        started: "${nodes.node-a.output}"\n'
    )

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "pipeline.write",
                "workspace": str(workspace),
                "pipeline_config": ".artalized/pipelines/dev.yaml",
                "yaml": extended_yaml,
            },
        )

    assert resp["type"] == "pipeline.write_ok"


async def test_pipeline_write_allows_node_name_update(api, tmp_path):
    """Renaming a node (changing its name field, not uuid) is accepted."""
    workspace = tmp_path / "ws-rename"
    workspace.mkdir()
    pipeline_dir = workspace / ".artalized" / "pipelines"
    pipeline_dir.mkdir(parents=True)

    original_yaml = (
        "pipeline:\n"
        "  id: test\n"
        ""
        "  nodes:\n"
        "    node-a:\n"
        "      uuid: uuid-a\n"
        "      name: Old Name\n"
        "      type: start\n"
    )
    (pipeline_dir / "dev.yaml").write_text(original_yaml)

    renamed_yaml = (
        "pipeline:\n"
        "  id: test\n"
        ""
        "  nodes:\n"
        "    node-a:\n"
        "      uuid: uuid-a\n"
        "      name: New Name\n"
        "      type: start\n"
    )

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "pipeline.write",
                "workspace": str(workspace),
                "pipeline_config": ".artalized/pipelines/dev.yaml",
                "yaml": renamed_yaml,
            },
        )

    assert resp["type"] == "pipeline.write_ok"


# ---------------------------------------------------------------------------
# REQ-PIPELINE-013 AC-003': review_pipeline WebSocket handler
# ---------------------------------------------------------------------------


def _build_reviewable_workspace(workspace: Path) -> Path:
    """Build a minimal-valid workspace and return the root pipeline path.

    The root pipeline references a missing nested pipeline so the reviewer
    produces at least one fatal finding — exercising the full JSON envelope
    (root_pipeline, pipelines_visited, findings, summary).
    """
    artalized = workspace / ".artalized"
    artalized.mkdir(parents=True)
    (artalized / "llm_model_mapping.json").write_text(
        json.dumps({"haiku": "claude-haiku-4-5-20251001"})
    )
    pipelines_dir = artalized / "pipelines"
    pipelines_dir.mkdir()
    root = pipelines_dir / "root.yaml"
    root.write_text(
        "pipeline:\n"
        "  id: root\n"
        ""
        "  nodes:\n"
        "    call_missing:\n"
        "      type: pipeline\n"
        "      pipeline: ghost\n"
    )
    return root


async def test_review_pipeline_returns_canonical_report(api, tmp_path):
    workspace = tmp_path / "ws-review"
    workspace.mkdir()
    root = _build_reviewable_workspace(workspace)

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "review_pipeline",
                "workspace": str(workspace),
                "pipeline_config": str(root.relative_to(workspace)),
            },
        )

    assert resp["type"] == "review_pipeline"
    assert resp["workspace"] == str(workspace)
    assert resp["pipeline_config"] == str(root.relative_to(workspace))
    report = resp["report"]
    assert set(report.keys()) == {
        "root_pipeline",
        "pipelines_visited",
        "findings",
        "summary",
    }
    assert report["summary"]["fatal"] >= 1
    # At least one finding must reference the missing 'ghost' nested pipeline.
    assert any("ghost" in f["message"] for f in report["findings"])


async def test_review_pipeline_healthy_tree_emits_zero_fatal(api, tmp_path):
    workspace = tmp_path / "ws-review-clean"
    workspace.mkdir()
    artalized = workspace / ".artalized"
    artalized.mkdir(parents=True)
    (artalized / "llm_model_mapping.json").write_text(
        json.dumps({"haiku": "claude-haiku-4-5-20251001"})
    )
    pipelines_dir = artalized / "pipelines"
    pipelines_dir.mkdir()
    root = pipelines_dir / "root.yaml"
    root.write_text(
        "pipeline:\n  id: root\n  nodes:\n    only:\n      type: script\n      script: run.sh\n"
    )

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "review_pipeline",
                "workspace": str(workspace),
                "pipeline_config": str(root.relative_to(workspace)),
            },
        )

    assert resp["type"] == "review_pipeline"
    assert resp["report"]["summary"]["fatal"] == 0


async def test_review_pipeline_missing_file_returns_error(api, tmp_path):
    workspace = tmp_path / "ws-review-missing"
    workspace.mkdir()

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "review_pipeline",
                "workspace": str(workspace),
                "pipeline_config": "nonexistent.yaml",
            },
        )

    assert resp["type"] == "error"
    assert resp["code"] == "not_found"
    assert "not found" in resp["message"].lower()


async def test_review_pipeline_missing_fields_returns_error(api):
    async with await _connect(api) as ws:
        resp = await _send_recv(ws, {"type": "review_pipeline"})

    assert resp["type"] == "error"
    assert "Missing required fields" in resp["message"]


async def test_review_pipeline_falls_back_to_platform_resolved_pipeline(api, tmp_path, monkeypatch):
    """REQ-BUG-004: reviewing a first-party pack pipeline not materialized in
    the workspace must succeed via the same pack-address fallback the
    pipeline-read handler already uses, instead of failing "not found".
    """
    workspace = tmp_path / "ws-review-pack"
    workspace.mkdir()
    artalized = workspace / ".artalized"
    artalized.mkdir(parents=True)
    (artalized / "llm_model_mapping.json").write_text(
        json.dumps({"haiku": "claude-haiku-4-5-20251001"})
    )
    body = (
        "pipeline:\n  id: example\n  nodes:\n    only:\n      type: script\n      script: run.sh\n"
    )
    _ship_platform_pack(tmp_path, monkeypatch, "reference", {"pipelines/example.yaml": body})

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "review_pipeline",
                "workspace": str(workspace),
                "pipeline_config": "reference:pipelines/example.yaml",
            },
        )

    assert resp["type"] == "review_pipeline"
    report = resp["report"]
    assert set(report.keys()) == {
        "root_pipeline",
        "pipelines_visited",
        "findings",
        "summary",
    }
    assert report["summary"]["fatal"] == 0
    # No copy is ever written into the workspace — the fallback resolves
    # straight to the platform-shipped file.
    assert not (workspace / ".artalized" / "packs").exists()


# ---------------------------------------------------------------------------
# REQ-PIPELINE-071 AC-007: stub_run_pipeline WebSocket handler
# ---------------------------------------------------------------------------


def _build_stub_runnable_workspace(workspace: Path) -> Path:
    """Build a minimal workspace with a script-only pipeline (no binding
    file needed) and return its root pipeline path.
    """
    artalized = workspace / ".artalized"
    artalized.mkdir(parents=True)
    (artalized / "llm_model_mapping.json").write_text(
        json.dumps({"haiku": "claude-haiku-4-5-20251001"})
    )
    pipelines_dir = artalized / "pipelines"
    pipelines_dir.mkdir()
    root = pipelines_dir / "root.yaml"
    root.write_text(
        "pipeline:\n  id: root\n  nodes:\n    build:\n      type: script\n      script: run.sh\n"
    )
    return root


async def test_stub_run_pipeline_returns_canonical_report(api, tmp_path):
    workspace = tmp_path / "ws-stub-run"
    workspace.mkdir()
    root = _build_stub_runnable_workspace(workspace)

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "stub_run_pipeline",
                "workspace": str(workspace),
                "pipeline_config": str(root.relative_to(workspace)),
            },
        )

    assert resp["type"] == "stub_run_pipeline"
    assert resp["workspace"] == str(workspace)
    assert resp["pipeline_config"] == str(root.relative_to(workspace))
    report = resp["report"]
    assert set(report.keys()) == {
        "pipeline_id",
        "pipeline_path",
        "ok",
        "path_count",
        "covered_path_count",
        "paths",
        "unreachable_branches",
        "non_derivable_fanouts",
        "total_duration_seconds",
    }
    assert report["ok"] is True
    assert report["path_count"] == 1
    assert report["paths"][0]["actual_terminals"] == ["build"]


async def test_stub_run_pipeline_missing_file_returns_error(api, tmp_path):
    workspace = tmp_path / "ws-stub-run-missing"
    workspace.mkdir()

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "stub_run_pipeline",
                "workspace": str(workspace),
                "pipeline_config": "nonexistent.yaml",
            },
        )

    assert resp["type"] == "error"
    assert resp["code"] == "not_found"
    assert "not found" in resp["message"].lower()


async def test_stub_run_pipeline_missing_fields_returns_error(api):
    async with await _connect(api) as ws:
        resp = await _send_recv(ws, {"type": "stub_run_pipeline"})

    assert resp["type"] == "error"
    assert "Missing required fields" in resp["message"]


# bug-001: `subprocess.TimeoutExpired` is not a subclass of `OSError`, so a
# hang past the 60s subprocess timeout previously propagated uncaught out of
# `_invoke_stub_run_cli`/`_invoke_stub_coverage_generate_cli` instead of
# becoming the same `_StubRunInvocationError` sentinel an `OSError` produces.
# Both best-effort call sites (`_handle_pipeline_write`,
# `_reconcile_pack_pipelines`) rely on that sentinel-or-dict contract never
# raising (AC-010): an uncaught exception here would propagate through
# `WebSocketAPI._dispatch`, which has no enclosing try/except, and silently
# drop the save/install response.
def test_invoke_stub_run_cli_returns_error_sentinel_on_timeout(monkeypatch, tmp_path):
    pipeline_path = tmp_path / "pipeline.yaml"
    pipeline_path.write_text("pipeline:\n  id: p\n  nodes: {}\n")

    def _raise_timeout(*args, **kwargs):
        raise subprocess.TimeoutExpired(cmd="artalized-engine", timeout=60)

    monkeypatch.setattr("artalized_server.api.subprocess.run", _raise_timeout)

    result = _invoke_stub_run_cli(tmp_path, pipeline_path)

    assert isinstance(result, _StubRunInvocationError)
    assert result.code == "stub_run_failed"


def test_invoke_stub_coverage_generate_cli_returns_error_sentinel_on_timeout(monkeypatch, tmp_path):
    pipeline_path = tmp_path / "pipeline.yaml"
    pipeline_path.write_text("pipeline:\n  id: p\n  nodes: {}\n")

    def _raise_timeout(*args, **kwargs):
        raise subprocess.TimeoutExpired(cmd="artalized-engine", timeout=60)

    monkeypatch.setattr("artalized_server.api.subprocess.run", _raise_timeout)

    result = _invoke_stub_coverage_generate_cli(tmp_path, pipeline_path)

    assert isinstance(result, _StubRunInvocationError)
    assert result.code == "stub_run_failed"


# ---------------------------------------------------------------------------
# REQ-UI-022: workspace.browse — TC-002, TC-003, TC-006
# ---------------------------------------------------------------------------


async def test_workspace_browse_lists_root(api, project_registry, tmp_path):
    ws = tmp_path / "browse-ws"
    ws.mkdir()
    (ws / "scripts").mkdir()
    (ws / "validate.py").write_text("# validate")
    project = project_registry.register(name="browse-proj", workspace_path=str(ws))

    async with await _connect(api) as conn:
        resp = await _send_recv(
            conn,
            {
                "type": "workspace.browse",
                "project_id": project.id,
                "path": "",
            },
        )

    assert resp["type"] == "workspace.browse"
    assert resp["path"] == ""
    names = [e["name"] for e in resp["entries"]]
    assert "scripts" in names
    assert "validate.py" in names


async def test_workspace_browse_default_path_is_root(api, project_registry, tmp_path):
    ws = tmp_path / "browse-default-ws"
    ws.mkdir()
    (ws / "data.txt").write_text("data")
    project = project_registry.register(name="browse-default", workspace_path=str(ws))

    async with await _connect(api) as conn:
        resp = await _send_recv(
            conn,
            {
                "type": "workspace.browse",
                "project_id": project.id,
            },
        )

    assert resp["type"] == "workspace.browse"
    assert resp["path"] == ""
    assert any(e["name"] == "data.txt" for e in resp["entries"])


async def test_workspace_browse_sorts_dirs_first_then_files_alphabetically(
    api, project_registry, tmp_path
):
    ws = tmp_path / "browse-sort-ws"
    ws.mkdir()
    (ws / "zebra_dir").mkdir()
    (ws / "alpha_dir").mkdir()
    (ws / "z_file.py").write_text("")
    (ws / "a_file.py").write_text("")
    project = project_registry.register(name="browse-sort", workspace_path=str(ws))

    async with await _connect(api) as conn:
        resp = await _send_recv(
            conn,
            {
                "type": "workspace.browse",
                "project_id": project.id,
                "path": "",
            },
        )

    assert resp["type"] == "workspace.browse"
    entries = resp["entries"]
    kinds = [e["kind"] for e in entries]
    names = [e["name"] for e in entries]
    # All dirs must appear before all files.
    dir_indices = [i for i, k in enumerate(kinds) if k == "dir"]
    file_indices = [i for i, k in enumerate(kinds) if k == "file"]
    assert max(dir_indices) < min(file_indices)
    # Dirs alphabetical: alpha_dir before zebra_dir.
    dir_names = [names[i] for i in dir_indices]
    assert dir_names == sorted(dir_names)
    # Files alphabetical: a_file.py before z_file.py.
    file_names = [names[i] for i in file_indices]
    assert file_names == sorted(file_names)


async def test_workspace_browse_subdirectory(api, project_registry, tmp_path):
    ws = tmp_path / "browse-sub-ws"
    ws.mkdir()
    sub = ws / "scripts"
    sub.mkdir()
    (sub / "run.sh").write_text("#!/bin/sh")
    project = project_registry.register(name="browse-sub", workspace_path=str(ws))

    async with await _connect(api) as conn:
        resp = await _send_recv(
            conn,
            {
                "type": "workspace.browse",
                "project_id": project.id,
                "path": "scripts",
            },
        )

    assert resp["type"] == "workspace.browse"
    assert resp["path"] == "scripts"
    assert any(e["name"] == "run.sh" and e["kind"] == "file" for e in resp["entries"])


async def test_workspace_browse_missing_project_id(api):
    async with await _connect(api) as conn:
        resp = await _send_recv(conn, {"type": "workspace.browse"})

    assert resp["type"] == "error"
    assert resp.get("field") == "project_id"


async def test_workspace_browse_project_not_found(api):
    async with await _connect(api) as conn:
        resp = await _send_recv(
            conn,
            {
                "type": "workspace.browse",
                "project_id": "no-such-project",
            },
        )

    assert resp["type"] == "error"
    assert "not found" in resp["message"].lower()


async def test_workspace_browse_dotdot_traversal_rejected(api, project_registry, tmp_path):
    ws = tmp_path / "browse-sec-ws"
    ws.mkdir()
    outside = tmp_path / "secret"
    outside.mkdir()
    (outside / "secret.txt").write_text("secret")
    project = project_registry.register(name="browse-sec", workspace_path=str(ws))

    async with await _connect(api) as conn:
        resp = await _send_recv(
            conn,
            {
                "type": "workspace.browse",
                "project_id": project.id,
                "path": "../secret",
            },
        )

    assert resp["type"] == "error"
    assert resp.get("code") == "path_outside_workspace"


async def test_workspace_browse_absolute_path_rejected(api, project_registry, tmp_path):
    ws = tmp_path / "browse-abs-ws"
    ws.mkdir()
    project = project_registry.register(name="browse-abs", workspace_path=str(ws))

    async with await _connect(api) as conn:
        resp = await _send_recv(
            conn,
            {
                "type": "workspace.browse",
                "project_id": project.id,
                "path": "/etc",
            },
        )

    assert resp["type"] == "error"
    assert resp.get("code") == "path_outside_workspace"


async def test_workspace_browse_symlink_escape_rejected(api, project_registry, tmp_path):
    ws = tmp_path / "browse-sym-ws"
    ws.mkdir()
    outside = tmp_path / "outside"
    outside.mkdir()
    (outside / "private.txt").write_text("private")
    link = ws / "escape_link"
    link.symlink_to(outside)
    project = project_registry.register(name="browse-sym", workspace_path=str(ws))

    async with await _connect(api) as conn:
        resp = await _send_recv(
            conn,
            {
                "type": "workspace.browse",
                "project_id": project.id,
                "path": "escape_link",
            },
        )

    assert resp["type"] == "error"
    assert resp.get("code") == "path_outside_workspace"


# ---------------------------------------------------------------------------
# REQ-SERVER-020: chat.* namespace unit tests (AC-008)
# ---------------------------------------------------------------------------


def _seed_run(store: SQLiteStateStore, run_id: str) -> None:
    """Insert a bare runs row without FK enforcement for chat handler tests."""
    conn = store._require_open()
    conn.execute("PRAGMA foreign_keys = OFF")
    conn.execute(
        "INSERT OR IGNORE INTO runs (id, pipeline_id, branch_id, run_number, "
        "trigger_source, dag_snapshot_id, status, start_timestamp) "
        "VALUES (?, 'p1', 'b1', 1, 'api', 'snap1', 'running', '2026-01-01Z')",
        (run_id,),
    )
    conn.commit()


def _seed_hitl_item(
    store: SQLiteStateStore,
    run_id: str,
    node_run_id: str,
    node_label: str,
    content: str,
    created_at: str,
) -> None:
    conn = store._require_open()
    conn.execute("PRAGMA foreign_keys = OFF")
    item_id = f"{node_run_id}-item"
    conn.execute(
        "INSERT OR IGNORE INTO hitl_items "
        "(id, pipeline_id, content, status, run_id, node_run_id, node_label, created_at, updated_at) "
        "VALUES (?, 'p1', ?, 'pending', ?, ?, ?, ?, ?)",
        (item_id, content, run_id, node_run_id, node_label, created_at, created_at),
    )
    conn.commit()


# AC-001 / AC-008: list_threads returns global first, node threads sorted by recency
async def test_chat_list_threads_global_thread_always_first(api, store):
    _seed_run(store, "run-chat-lt")
    _seed_hitl_item(store, "run-chat-lt", "nr-a", "node-a", "content-a", "2026-01-02T00:00:00Z")
    _seed_hitl_item(store, "run-chat-lt", "nr-b", "node-b", "content-b", "2026-01-01T00:00:00Z")

    async with await _connect(api) as ws:
        resp = await _send_recv(ws, {"type": "chat.list_threads", "run_id": "run-chat-lt"})

    assert resp["type"] == "chat.threads"
    assert resp["run_id"] == "run-chat-lt"
    threads = resp["threads"]
    assert threads[0]["kind"] == "global"
    assert threads[0]["label"] == "Run Notes"
    assert threads[1]["kind"] == "node"
    assert threads[1]["node_run_id"] == "nr-a"
    assert threads[2]["kind"] == "node"
    assert threads[2]["node_run_id"] == "nr-b"


# bug-012 / bug-013: a multi-turn interactive-agent node run must yield exactly
# ONE thread that carries the DAG node id (short id) so the drawer can open it.
async def test_chat_list_threads_collapses_multi_turn_node_run_with_node_id(api, store):
    """Reproduce the real production wire shape the mock tests missed.

    The ``human_input`` dialog path writes one ``hitl_items`` row per agent turn,
    each with a DISTINCT per-turn ``node_label`` (the turn's prompt) but the SAME
    ``node_run_id``. This test seeds that real shape and asserts:

    * bug-013 — the turns collapse into a single node-run thread (not one per
      turn/message), and
    * bug-012 — the node thread carries a ``node_id`` DERIVED from ``node_runs``
      (never hand-populated on the request) plus a usable ``thread_key``, so the
      drawer opens it via ``hitl.history`` instead of failing "Missing required
      field: node_id".
    """
    _seed_run(store, "run-chat-multi")
    conn = store._require_open()
    conn.execute("PRAGMA foreign_keys = OFF")
    # One node run for the interactive agent, with a short-id alias (the id the
    # UI carries) distinct from the engine storage key.
    conn.execute(
        "INSERT INTO node_runs (id, run_id, node_id, short_id, status, start_timestamp) "
        "VALUES ('nr-chat', 'run-chat-multi', 'uuid-chat', 'chat', 'complete', '2026-01-01Z')"
    )
    # Four turns of ONE conversation, each stored with the turn's prompt as
    # node_label — exactly as the human_input dialog path (mcp._create_dialog_item)
    # writes them. Distinct primary keys so all four rows persist.
    turns = [
        ("Hey! I am here and ready.", "2026-01-01T00:00:00Z"),
        ("Here is a breakdown of the plan.", "2026-01-01T00:00:01Z"),
        ("Why did the Artalized pipeline cross the road?", "2026-01-01T00:00:02Z"),
        ("Ha! Convinced of what exactly?", "2026-01-01T00:00:03Z"),
    ]
    for turn_index, (prompt, created_at) in enumerate(turns):
        conn.execute(
            "INSERT INTO hitl_items "
            "(id, pipeline_id, content, status, run_id, node_run_id, node_label, "
            " turn_index, created_at, updated_at) "
            "VALUES (?, 'p1', ?, 'resolved', 'run-chat-multi', 'nr-chat', ?, ?, ?, ?)",
            (
                f"nr-chat-item-{turn_index}",
                prompt,
                prompt,
                turn_index,
                created_at,
                created_at,
            ),
        )
    conn.commit()

    async with await _connect(api) as ws:
        resp = await _send_recv(ws, {"type": "chat.list_threads", "run_id": "run-chat-multi"})

    threads = resp["threads"]
    node_threads = [t for t in threads if t["kind"] == "node"]
    # bug-013: four turns collapse into a single node-run thread.
    assert len(node_threads) == 1
    thread = node_threads[0]
    assert thread["node_run_id"] == "nr-chat"
    # bug-012: the thread carries the DAG short id + a usable thread_key.
    assert thread["node_id"] == "chat"
    assert thread["thread_key"] == "nr-chat"


async def test_chat_list_threads_unread_count_reflects_read_state(api, store):
    _seed_run(store, "run-chat-unread")

    async with await _connect(api) as ws:
        # Post two messages
        await _send_recv(
            ws, {"type": "chat.post_message", "run_id": "run-chat-unread", "body": "msg1"}
        )
        resp2 = await _send_recv(
            ws, {"type": "chat.post_message", "run_id": "run-chat-unread", "body": "msg2"}
        )
        msg1_id = resp2["id"] - 1
        # Mark read up to msg1
        await _send_recv(
            ws,
            {
                "type": "chat.mark_read",
                "run_id": "run-chat-unread",
                "thread_key": "global",
                "last_seen_message_id": msg1_id,
            },
        )
        resp = await _send_recv(ws, {"type": "chat.list_threads", "run_id": "run-chat-unread"})

    assert resp["threads"][0]["unread_count"] == 1


# AC-002 / AC-008: get_thread streams ordered messages
async def test_chat_get_thread_global_returns_messages_in_order(api, store):
    _seed_run(store, "run-chat-gt")

    async with await _connect(api) as ws:
        await _send_recv(
            ws, {"type": "chat.post_message", "run_id": "run-chat-gt", "body": "alpha"}
        )
        await _send_recv(ws, {"type": "chat.post_message", "run_id": "run-chat-gt", "body": "beta"})
        resp = await _send_recv(
            ws,
            {
                "type": "chat.get_thread",
                "run_id": "run-chat-gt",
                "thread_key": "global",
            },
        )

    assert resp["type"] == "chat.thread"
    assert resp["thread_key"] == "global"
    msgs = resp["messages"]
    assert len(msgs) == 2
    assert msgs[0]["body"] == "alpha"
    assert msgs[1]["body"] == "beta"
    assert msgs[0]["id"] < msgs[1]["id"]
    assert "author_user_id" in msgs[0]
    assert "created_at" in msgs[0]


async def test_chat_get_thread_names_the_author_until_no_sign_in_is_left(api, store):
    _seed_run(store, "run-chat-name")
    api._session_store.create(VerifiedIdentity(user_sub="colleague", email="colleague@example.com"))
    for author in ("colleague", "somebody-who-left"):
        store.post_chat_message("run-chat-name", author, "hello")

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws, {"type": "chat.get_thread", "run_id": "run-chat-name", "thread_key": "global"}
        )

    assert [message["display_name"] for message in resp["messages"]] == [
        "colleague@example.com",
        None,
    ]


async def test_chat_get_thread_node_returns_hitl_messages(api, store):
    _seed_run(store, "run-chat-node-gt")
    _seed_hitl_item(
        store, "run-chat-node-gt", "nr-node-gt", "label-x", "hello from node", "2026-01-01Z"
    )

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "chat.get_thread",
                "run_id": "run-chat-node-gt",
                "thread_key": "nr-node-gt",
            },
        )

    assert resp["type"] == "chat.thread"
    assert len(resp["messages"]) == 1
    assert resp["messages"][0]["body"] == "hello from node"
    assert resp["messages"][0]["author_user_id"] is None


async def test_chat_get_thread_cursor_pagination(api, store):
    _seed_run(store, "run-chat-cursor")

    async with await _connect(api) as ws:
        r1 = await _send_recv(
            ws, {"type": "chat.post_message", "run_id": "run-chat-cursor", "body": "first"}
        )
        await _send_recv(
            ws, {"type": "chat.post_message", "run_id": "run-chat-cursor", "body": "second"}
        )
        resp = await _send_recv(
            ws,
            {
                "type": "chat.get_thread",
                "run_id": "run-chat-cursor",
                "thread_key": "global",
                "cursor": r1["id"],
            },
        )

    msgs = resp["messages"]
    assert len(msgs) == 1
    assert msgs[0]["body"] == "second"


async def test_chat_get_thread_unknown_run_returns_not_found(api):
    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "chat.get_thread",
                "run_id": "no-such-run",
                "thread_key": "global",
            },
        )

    assert resp["type"] == "error"
    assert resp["code"] == "not_found"


async def test_chat_get_thread_unknown_node_thread_returns_not_found(api, store):
    _seed_run(store, "run-chat-unknown-node")

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "chat.get_thread",
                "run_id": "run-chat-unknown-node",
                "thread_key": "no-such-node-run-id",
            },
        )

    assert resp["type"] == "error"
    assert resp["code"] == "not_found"


# AC-003 / AC-008: post_message writes global thread, rejects unknown run
async def test_chat_post_message_returns_id_and_created_at(api, store):
    _seed_run(store, "run-chat-pm")

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "chat.post_message",
                "run_id": "run-chat-pm",
                "body": "hello world",
            },
        )

    assert resp["type"] == "chat.message_posted"
    assert resp["run_id"] == "run-chat-pm"
    assert isinstance(resp["id"], int)
    assert "created_at" in resp


async def test_chat_post_message_writes_global_thread_kind(api, store):
    _seed_run(store, "run-chat-pm-kind")

    async with await _connect(api) as ws:
        await _send_recv(
            ws, {"type": "chat.post_message", "run_id": "run-chat-pm-kind", "body": "msg"}
        )

    conn = store._require_open()
    row = conn.execute(
        "SELECT thread_kind FROM chat_messages WHERE run_id = 'run-chat-pm-kind'"
    ).fetchone()
    assert row["thread_kind"] == "global"


async def test_chat_post_message_unknown_run_returns_not_found(api):
    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "chat.post_message",
                "run_id": "no-such-run",
                "body": "text",
            },
        )

    assert resp["type"] == "error"
    assert resp["code"] == "not_found"


async def test_chat_post_message_missing_body_returns_error(api, store):
    _seed_run(store, "run-chat-no-body")

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "chat.post_message",
                "run_id": "run-chat-no-body",
            },
        )

    assert resp["type"] == "error"
    assert resp["code"] == "missing_field"
    assert "body" in resp["field"]


# AC-004 / AC-008: mark_read upserts per-user state
async def test_chat_mark_read_upserts_read_state(api, store):
    _seed_run(store, "run-chat-mr")

    async with await _connect(api) as ws:
        await _send_recv(ws, {"type": "chat.post_message", "run_id": "run-chat-mr", "body": "msg1"})
        r2 = await _send_recv(
            ws, {"type": "chat.post_message", "run_id": "run-chat-mr", "body": "msg2"}
        )
        resp = await _send_recv(
            ws,
            {
                "type": "chat.mark_read",
                "run_id": "run-chat-mr",
                "thread_key": "global",
                "last_seen_message_id": r2["id"],
            },
        )

    assert resp["type"] == "chat.read_marked"
    assert resp["run_id"] == "run-chat-mr"
    assert resp["thread_key"] == "global"
    assert resp["last_seen_message_id"] == r2["id"]

    # Verify row in chat_reads
    conn = store._require_open()
    row = conn.execute(
        "SELECT last_read_message_id FROM chat_reads "
        "WHERE run_id = 'run-chat-mr' AND thread_key = 'global'"
    ).fetchone()
    assert row["last_read_message_id"] == r2["id"]


async def test_chat_mark_read_does_not_regress_read_pointer(api, store):
    _seed_run(store, "run-chat-mr-reg")

    async with await _connect(api) as ws:
        r1 = await _send_recv(
            ws, {"type": "chat.post_message", "run_id": "run-chat-mr-reg", "body": "m1"}
        )
        r2 = await _send_recv(
            ws, {"type": "chat.post_message", "run_id": "run-chat-mr-reg", "body": "m2"}
        )
        # Mark read at r2 first
        await _send_recv(
            ws,
            {
                "type": "chat.mark_read",
                "run_id": "run-chat-mr-reg",
                "thread_key": "global",
                "last_seen_message_id": r2["id"],
            },
        )
        # Attempt to roll back to r1
        await _send_recv(
            ws,
            {
                "type": "chat.mark_read",
                "run_id": "run-chat-mr-reg",
                "thread_key": "global",
                "last_seen_message_id": r1["id"],
            },
        )

    conn = store._require_open()
    row = conn.execute(
        "SELECT last_read_message_id FROM chat_reads "
        "WHERE run_id = 'run-chat-mr-reg' AND thread_key = 'global'"
    ).fetchone()
    # Pointer must not have regressed
    assert row["last_read_message_id"] == r2["id"]


async def test_chat_mark_read_unknown_run_returns_not_found(api):
    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "chat.mark_read",
                "run_id": "no-such-run",
                "thread_key": "global",
                "last_seen_message_id": 1,
            },
        )

    assert resp["type"] == "error"
    assert resp["code"] == "not_found"


async def test_chat_mark_read_unknown_node_thread_returns_not_found(api, store):
    _seed_run(store, "run-chat-mr-node")

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "chat.mark_read",
                "run_id": "run-chat-mr-node",
                "thread_key": "no-such-node-run-id",
                "last_seen_message_id": 1,
            },
        )

    assert resp["type"] == "error"
    assert resp["code"] == "not_found"


# AC-005 / AC-008: broadcast fires exactly once per post_message
@pytest.mark.usefixtures("manual_state_poll")
async def test_chat_post_message_broadcasts_to_run_subscribers(api, store):
    _seed_run(store, "run-chat-bcast")

    async with await _connect(api) as ws_poster, await _connect(api) as ws_sub:
        await _send_recv(
            ws_sub,
            {
                "type": "runs.subscribe",
                "scope": "run",
                "scope_id": "run-chat-bcast",
            },
        )

        resp = await _send_recv(
            ws_poster,
            {
                "type": "chat.post_message",
                "run_id": "run-chat-bcast",
                "body": "broadcast test",
            },
        )
        assert resp["type"] == "chat.message_posted"

        broadcast = await _recv_until(ws_sub, "chat_message_posted")

    assert broadcast["type"] == "chat_message_posted"
    assert broadcast["run_id"] == "run-chat-bcast"
    assert broadcast["thread"]["kind"] == "global"
    assert broadcast["thread"]["label"] == "Run Notes"
    assert broadcast["thread"]["node_run_id"] is None
    assert "body" not in broadcast["message"]
    assert "id" in broadcast["message"]
    assert "author_user_id" in broadcast["message"]
    assert "created_at" in broadcast["message"]


@pytest.mark.usefixtures("manual_state_poll")
async def test_chat_post_message_no_broadcast_without_run_subscriber(api, store):
    _seed_run(store, "run-chat-no-bcast")

    async with await _connect(api) as ws_poster, await _connect(api) as ws_other:
        await _send_recv(
            ws_other,
            {
                "type": "runs.subscribe",
                "scope": "run",
                "scope_id": "run-chat-other",
            },
        )

        await _send_recv(
            ws_poster,
            {
                "type": "chat.post_message",
                "run_id": "run-chat-no-bcast",
                "body": "no broadcast",
            },
        )

        # ws_other is subscribed to a different run; must not receive the broadcast
        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(ws_other.recv(), timeout=0.2)


# AC-008 (authorization): unauthenticated access is rejected
async def test_chat_post_message_unauthenticated_returns_auth_error(api, store):
    _seed_run(store, "run-chat-auth")

    async with await _connect_unauthed(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "chat.post_message",
                "run_id": "run-chat-auth",
                "body": "unauthorized",
            },
        )

    assert resp["type"] == "auth_error"


async def test_chat_list_threads_unauthenticated_returns_auth_error(api, store):
    _seed_run(store, "run-chat-auth-lt")

    async with await _connect_unauthed(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "chat.list_threads",
                "run_id": "run-chat-auth-lt",
            },
        )

    assert resp["type"] == "auth_error"


# ---------------------------------------------------------------------------
# REQ-UI-026: workspace.artalized_config
# ---------------------------------------------------------------------------


async def test_artalized_config_returns_models_map(api, tmp_path):
    ws = tmp_path / "proj-ws"
    ws.mkdir()
    artalized = ws / ".artalized"
    artalized.mkdir()
    (artalized / "config.json").write_text(
        '{"models": {"haiku": "claude-haiku-4-5", "sonnet": "claude-sonnet-4-6"}}'
    )

    async with await _connect(api) as conn:
        resp = await _send_recv(
            conn,
            {
                "type": "workspace.artalized_config",
                "workspace": str(ws),
            },
        )

    assert resp["type"] == "workspace.artalized_config"
    assert resp["models"] == {"haiku": "claude-haiku-4-5", "sonnet": "claude-sonnet-4-6"}


async def test_artalized_config_missing_config_returns_empty_models(api, tmp_path):
    ws = tmp_path / "proj-no-config"
    ws.mkdir()

    async with await _connect(api) as conn:
        resp = await _send_recv(
            conn,
            {
                "type": "workspace.artalized_config",
                "workspace": str(ws),
            },
        )

    assert resp["type"] == "workspace.artalized_config"
    assert resp["models"] == {}


async def test_artalized_config_no_models_section_returns_empty_models(api, tmp_path):
    ws = tmp_path / "proj-no-models"
    ws.mkdir()
    artalized = ws / ".artalized"
    artalized.mkdir()
    (artalized / "config.json").write_text('{"other_key": "value"}')

    async with await _connect(api) as conn:
        resp = await _send_recv(
            conn,
            {
                "type": "workspace.artalized_config",
                "workspace": str(ws),
            },
        )

    assert resp["type"] == "workspace.artalized_config"
    assert resp["models"] == {}


async def test_artalized_config_corrupt_json_returns_error(api, tmp_path):
    ws = tmp_path / "proj-corrupt"
    ws.mkdir()
    artalized = ws / ".artalized"
    artalized.mkdir()
    (artalized / "config.json").write_text("{not valid json}")

    async with await _connect(api) as conn:
        resp = await _send_recv(
            conn,
            {
                "type": "workspace.artalized_config",
                "workspace": str(ws),
            },
        )

    assert resp["type"] == "error"
    assert "not valid JSON" in resp["message"]


# REQ-UI-042: workspace.artalized_config also enumerates gateable config keys
# ---------------------------------------------------------------------------


async def test_artalized_config_enumerates_scalar_keys_with_types(api, tmp_path):
    ws = tmp_path / "proj-keys"
    ws.mkdir()
    artalized = ws / ".artalized"
    artalized.mkdir()
    (artalized / "config.json").write_text(
        '{"models": {"haiku": "claude-haiku-4-5"}, '
        '"enabled": true, "threshold": 5, "ratio": 1.5, "mode": "fast", '
        '"nested": {"a": 1}, "list": [1, 2], "nothing": null}'
    )

    async with await _connect(api) as conn:
        resp = await _send_recv(
            conn,
            {
                "type": "workspace.artalized_config",
                "workspace": str(ws),
            },
        )

    assert resp["type"] == "workspace.artalized_config"
    # `models` is excluded; non-scalar keys (object/array/null) are omitted.
    assert resp["config_keys"] == {
        "enabled": "boolean",
        "threshold": "number",
        "ratio": "number",
        "mode": "string",
    }


async def test_artalized_config_missing_config_returns_empty_config_keys(api, tmp_path):
    ws = tmp_path / "proj-no-config-keys"
    ws.mkdir()

    async with await _connect(api) as conn:
        resp = await _send_recv(
            conn,
            {
                "type": "workspace.artalized_config",
                "workspace": str(ws),
            },
        )

    assert resp["config_keys"] == {}


async def test_artalized_config_only_models_yields_empty_config_keys(api, tmp_path):
    ws = tmp_path / "proj-only-models"
    ws.mkdir()
    artalized = ws / ".artalized"
    artalized.mkdir()
    (artalized / "config.json").write_text('{"models": {"haiku": "claude-haiku-4-5"}}')

    async with await _connect(api) as conn:
        resp = await _send_recv(
            conn,
            {
                "type": "workspace.artalized_config",
                "workspace": str(ws),
            },
        )

    assert resp["config_keys"] == {}


async def test_artalized_config_missing_workspace_field_returns_error(api):
    async with await _connect(api) as conn:
        resp = await _send_recv(conn, {"type": "workspace.artalized_config"})

    assert resp["type"] == "error"
    assert resp["field"] == "workspace"


async def test_artalized_config_models_not_a_dict_returns_empty_models(api, tmp_path):
    ws = tmp_path / "proj-bad-models"
    ws.mkdir()
    artalized = ws / ".artalized"
    artalized.mkdir()
    (artalized / "config.json").write_text('{"models": ["haiku", "sonnet"]}')

    async with await _connect(api) as conn:
        resp = await _send_recv(
            conn,
            {
                "type": "workspace.artalized_config",
                "workspace": str(ws),
            },
        )

    assert resp["type"] == "workspace.artalized_config"
    assert resp["models"] == {}


def test_list_local_branches_returns_sorted_branches(tmp_path):
    """_list_local_branches lists local git branches, sorted."""
    import subprocess

    repo = tmp_path / "repo"
    repo.mkdir()
    env = {
        **os.environ,
        "GIT_AUTHOR_NAME": "t",
        "GIT_AUTHOR_EMAIL": "t@t",
        "GIT_COMMITTER_NAME": "t",
        "GIT_COMMITTER_EMAIL": "t@t",
    }
    subprocess.run(["git", "init", "-b", "main"], cwd=repo, check=True, env=env)
    (repo / "f.txt").write_text("x")
    subprocess.run(["git", "add", "f.txt"], cwd=repo, check=True, env=env)
    subprocess.run(["git", "commit", "-m", "init"], cwd=repo, check=True, env=env)
    subprocess.run(["git", "branch", "feature/login"], cwd=repo, check=True, env=env)
    subprocess.run(["git", "branch", "develop"], cwd=repo, check=True, env=env)

    branches = _list_local_branches(str(repo))

    assert branches == ["develop", "feature/login", "main"]


def test_list_local_branches_non_git_workspace_returns_empty(tmp_path):
    """A non-git workspace yields an empty list (launcher degrades to free text)."""
    plain = tmp_path / "plain"
    plain.mkdir()

    assert _list_local_branches(str(plain)) == []


# ---------------------------------------------------------------------------
# REQ-SERVER-027: registration-policy gate + quarantine enforcement.
# ---------------------------------------------------------------------------


@pytest.fixture
async def make_registration_api(
    registry,
    store,
    runner,
    project_registry,
    run_monitor,
    deployer,
    verifier,
    session_store,
    tmp_path,
):
    """Factory that builds and starts a WebSocketAPI with a configurable policy."""
    from artalized_server.registration_policy import RegistrationPolicy

    started: list[WebSocketAPI] = []

    async def _make(
        *,
        registration_policy=RegistrationPolicy.OWNER_ONLY,
        registration_allowlist=None,
        owner_subject=None,
    ):
        server = WebSocketAPI(
            registry,
            store,
            runner,
            project_registry,
            deployer,
            run_monitor,
            artalized_root=tmp_path,
            verifier=verifier,
            session_store=session_store,
            registration_policy=registration_policy,
            registration_allowlist=registration_allowlist,
            owner_subject=owner_subject,
        )
        await server.start(host="127.0.0.1", port=0)
        started.append(server)
        return server

    yield _make
    for server in started:
        await server.stop()


def _allowlist_entry_count(store) -> int:
    return store._require_open().execute("SELECT COUNT(*) FROM allowlist_entries").fetchone()[0]


# AC-003 / AC-001: owner-only default admits the localhost owner, rejects a remote non-owner.


async def test_owner_only_admits_localhost_owner(make_registration_api, registry):
    api = await make_registration_api()
    async with await _connect(api) as ws:
        resp = await _send_recv(ws, {"type": "register_pipeline", "workspace": "/ws"})
    assert resp["type"] == "pipeline_registered"
    assert len(registry.list()) == 1


async def test_owner_only_rejects_remote_non_owner_and_creates_no_record(
    make_registration_api, registry
):
    api = await make_registration_api()
    # Force the connection to be treated as non-localhost with no owner_subject
    # configured → the caller is a non-owner.
    treat_as_remote_accounts(api, "test@example.com")
    async with await _connect(api) as ws:
        resp = await _send_recv(ws, {"type": "register_pipeline", "workspace": "/ws"})
    assert resp["type"] == "error"
    assert resp["code"] == "not_authorized"
    # AC-001: no pipeline record was created as a side effect of the rejection.
    assert registry.list() == []


async def test_owner_only_admits_remote_owner_by_subject(make_registration_api, registry):
    # The fake verifier authenticates user_sub="test-user"; configuring it as the
    # owner subject makes the remote caller the owner (AC-003 owner resolution).
    api = await make_registration_api(owner_subject="test-user")
    api._is_localhost_connection = lambda ws: False
    async with await _connect(api) as ws:
        resp = await _send_recv(ws, {"type": "register_pipeline", "workspace": "/ws"})
    assert resp["type"] == "pipeline_registered"
    assert len(registry.list()) == 1


# AC-002: open mode admits any authenticated caller.


async def test_open_admits_remote_non_owner(make_registration_api, registry):
    from artalized_server.registration_policy import RegistrationPolicy

    api = await make_registration_api(registration_policy=RegistrationPolicy.OPEN)
    treat_as_remote_accounts(api, "test@example.com")
    async with await _connect(api) as ws:
        resp = await _send_recv(ws, {"type": "register_pipeline", "workspace": "/ws"})
    assert resp["type"] == "pipeline_registered"
    assert len(registry.list()) == 1


# AC-002 / AC-006: allowlisted mode reads the server-level registration allowlist only.


async def test_allowlisted_admits_listed_non_owner(make_registration_api, registry, store):
    from artalized_server.registration_policy import RegistrationPolicy

    api = await make_registration_api(
        registration_policy=RegistrationPolicy.ALLOWLISTED,
        registration_allowlist=frozenset({"test@example.com"}),
    )
    treat_as_remote_accounts(api, "test@example.com")
    async with await _connect(api) as ws:
        resp = await _send_recv(ws, {"type": "register_pipeline", "workspace": "/ws"})
    assert resp["type"] == "pipeline_registered"
    assert len(registry.list()) == 1
    # AC-006: the per-project allowlist store is not written by the gate.
    assert _allowlist_entry_count(store) == 0


async def test_allowlisted_rejects_unlisted_non_owner(make_registration_api, registry, store):
    from artalized_server.registration_policy import RegistrationPolicy

    api = await make_registration_api(
        registration_policy=RegistrationPolicy.ALLOWLISTED,
        registration_allowlist=frozenset({"someone-else@example.com"}),
    )
    treat_as_remote_accounts(api, "test@example.com")
    async with await _connect(api) as ws:
        resp = await _send_recv(ws, {"type": "register_pipeline", "workspace": "/ws"})
    assert resp["type"] == "error"
    assert resp["code"] == "not_authorized"
    assert registry.list() == []
    # AC-006: the per-project allowlist store is neither read nor written.
    assert _allowlist_entry_count(store) == 0


# AC-005: per-run trigger of an already-registered pipeline is ungated by the policy.


async def test_trigger_of_registered_pipeline_ungated_for_non_owner(
    make_registration_api, registry, project_registry, tmp_path
):
    api = await make_registration_api()  # owner-only
    project_registry.register("P", str(tmp_path), None)
    (tmp_path / "pipeline.yaml").write_text("pipeline:\n  id: p\n  nodes: {}\n")
    record = registry.register(str(tmp_path), "pipeline.yaml")
    # A non-owner (remote) caller triggers the already-registered pipeline: the
    # registration policy must not block running it.
    treat_as_remote_accounts(api, "test@example.com")
    async with await _connect(api) as ws:
        resp = await _send_recv(ws, {"type": "trigger_pipeline", "pipeline_id": record.id})
    assert resp["type"] == "pipeline_triggered"


# AC-007: a quarantined pipeline is refused execution on trigger.


async def test_trigger_refused_for_quarantined_pipeline(make_registration_api, registry):
    api = await make_registration_api()
    record = registry.register("/ws", "pipeline.yaml")
    registry.set_quarantined(record.id, True)
    async with await _connect(api) as ws:
        resp = await _send_recv(ws, {"type": "trigger_pipeline", "pipeline_id": record.id})
    assert resp["type"] == "error"
    assert resp["code"] == "not_authorized"
    assert "quarantine" in resp["message"].lower()


async def test_register_captures_registrant_identity_on_record(make_registration_api, registry):
    api = await make_registration_api()
    async with await _connect(api) as ws:
        resp = await _send_recv(ws, {"type": "register_pipeline", "workspace": "/ws"})
    assert resp["type"] == "pipeline_registered"
    record = registry.get(resp["pipeline_id"])
    # Loopback connection → captured as owner-trust with the authenticated identity.
    assert record.registrant_via_localhost is True
    assert record.registrant_subject == "test-user"
    assert record.registrant_email == "test@example.com"


async def test_server_info_reports_registration_policy(make_registration_api):
    from artalized_server.registration_policy import RegistrationPolicy

    api = await make_registration_api(registration_policy=RegistrationPolicy.OPEN)
    async with await _connect(api) as ws:
        resp = await _send_recv(ws, {"type": "server.info"})
    assert resp["type"] == "server.info"
    assert resp["registration_policy"] == "open"


# ---------------------------------------------------------------------------
# REQ-UI-036 AC-003: runs.get folds resolved input values (persisted by
# REQ-PIPELINE-028 AC-005 under scope nodes.<storage_key>.input) into each
# node run so the detail panel's Resolved Inputs sub-section can render them.
# ---------------------------------------------------------------------------


async def test_attach_resolved_inputs_populates_from_variable_store(api, store):
    run_id = "run-ri-1"
    store.set_variable(run_id, "nodes.node-a.input", "goal", "ship it", "string")
    store.set_variable(run_id, "nodes.node-a.input", "count", "3", "string")

    run = {
        "id": run_id,
        "node_runs": [
            {"id": "nr-1", "node_id": "node-a", "status": "completed"},
            {"id": "nr-2", "node_id": "node-b", "status": "idle"},
        ],
    }
    api._attach_resolved_inputs(run)

    assert run["node_runs"][0]["resolved_inputs"] == {
        "goal": "ship it",
        "count": "3",
    }
    # A node whose inputs were never written yields an empty map so the client
    # omits the Resolved Inputs sub-section rather than showing a blank one.
    assert run["node_runs"][1]["resolved_inputs"] == {}


async def test_attach_resolved_inputs_scopes_by_node(api, store):
    run_id = "run-ri-2"
    store.set_variable(run_id, "nodes.alpha.input", "x", "1", "string")
    store.set_variable(run_id, "nodes.beta.input", "y", "2", "string")

    run = {
        "id": run_id,
        "node_runs": [
            {"id": "nr-a", "node_id": "alpha", "status": "completed"},
            {"id": "nr-b", "node_id": "beta", "status": "completed"},
        ],
    }
    api._attach_resolved_inputs(run)

    assert run["node_runs"][0]["resolved_inputs"] == {"x": "1"}
    assert run["node_runs"][1]["resolved_inputs"] == {"y": "2"}


# -- incidents.list / incidents.resolve / incident.created (REQ-SERVER-028) ----


@pytest.mark.usefixtures("manual_state_poll")
async def test_incidents_list_returns_engine_store_incidents(api, run_monitor):
    run_monitor.record_incident(
        run_id="run-inc-1",
        pipeline_id="pipe-inc",
        failure_reason="exit 2",
        node_id="build",
        node_type="script",
        output_detail='{"kind": "script", "stderr": "boom"}',
    )
    run_monitor.record_incident(
        run_id="run-inc-1", pipeline_id="pipe-inc", failure_reason="exit 2", node_id="build"
    )

    async with await _connect(api) as ws:
        resp = await _send_recv(ws, {"type": "incidents.list", "run_id": "run-inc-1"})

    assert resp["type"] == "incidents_list"
    assert len(resp["incidents"]) == 1
    incident = resp["incidents"][0]
    assert incident["run_id"] == "run-inc-1"
    assert incident["node_id"] == "build"
    assert incident["node_type"] == "script"
    assert incident["failure_reason"] == "exit 2"
    assert incident["occurrence_count"] == 2
    assert incident["resolved"] is False
    # The normalized signature and the stable content-derived identity are
    # now part of the escalation contract's wire object. REQ-SERVER-028
    # deliberately withheld the signature; closing that gap is in scope here.
    # The transient `created` flag stays off the wire.
    assert incident["failure_signature"] == normalize_failure_signature("exit 2")
    assert incident["incident_key"] == incident_key(
        "run-inc-1", "build", incident["failure_signature"]
    )
    assert "created" not in incident


@pytest.mark.usefixtures("manual_state_poll")
async def test_incidents_list_carries_budget_consumed_and_null_when_unrecorded(api, run_monitor):
    """REQ-CLI-035: `budget_consumed` is on every incident, `null` when none was recorded."""
    for node_id, consumed in (("spent", 1234), ("unspent", None)):
        run_monitor.record_incident(
            run_id="run-inc-bc",
            pipeline_id="pipe-inc",
            failure_reason=f"{node_id} failed",
            node_id=node_id,
        )
        with run_monitor._connect() as conn:
            conn.execute(
                "UPDATE engine_incidents SET budget_consumed = ? WHERE run_id = ? AND node_id = ?",
                (consumed, "run-inc-bc", node_id),
            )

    async with await _connect(api) as ws:
        resp = await _send_recv(ws, {"type": "incidents.list", "run_id": "run-inc-bc"})

    by_node = {incident["node_id"]: incident for incident in resp["incidents"]}
    assert by_node["spent"]["budget_consumed"] == 1234
    assert "budget_consumed" in by_node["unspent"]
    assert by_node["unspent"]["budget_consumed"] is None


@pytest.mark.usefixtures("manual_state_poll")
async def test_incidents_list_reports_why_an_enabled_watchdog_did_not_attempt_recovery(
    api, run_monitor
):
    """REQ-UI-115: the wire object carries `attempts` and the structured not-attempted reason."""
    environmental_note = (
        "configuration finding: failure class git_remote_unavailable: the remote refused "
        "the push; not attempted by Agent Watchdog recovery"
    )
    for node_id, attempts, note in (
        ("watched", 0, environmental_note),
        ("unwatched", None, environmental_note),
    ):
        run_monitor.record_incident(
            run_id="run-inc-na",
            pipeline_id="pipe-inc",
            failure_reason=f"{node_id} failed",
            node_id=node_id,
            suggested_fix=note,
        )
        with run_monitor._connect() as conn:
            conn.execute(
                "UPDATE engine_incidents SET attempts = ? WHERE run_id = ? AND node_id = ?",
                (attempts, "run-inc-na", node_id),
            )

    async with await _connect(api) as ws:
        resp = await _send_recv(ws, {"type": "incidents.list", "run_id": "run-inc-na"})

    by_node = {incident["node_id"]: incident for incident in resp["incidents"]}
    assert by_node["watched"]["attempts"] == 0
    assert by_node["watched"]["watchdog_not_attempted"]["reason"] == "environmental_class"
    assert by_node["watched"]["watchdog_not_attempted"]["failure_class"] == "git_remote_unavailable"
    assert by_node["unwatched"]["attempts"] is None
    assert by_node["unwatched"]["watchdog_not_attempted"] is None


@pytest.mark.usefixtures("manual_state_poll")
async def test_incidents_list_includes_sub_pipeline_incidents_only_when_asked(api, run_monitor):
    """A sub-pipeline run's incident lives under a scoped run id; the run-level listing can include it."""
    nested_run_id = "run-inc-sub/node-uuid#attempt2"
    for run_id, node_id in (
        ("run-inc-sub", "call"),
        (nested_run_id, "inner"),
        ("run-inc-sub-other/node-uuid", "elsewhere"),
    ):
        run_monitor.record_incident(
            run_id=run_id, pipeline_id="pipe-inc", failure_reason="exit 2", node_id=node_id
        )

    async with await _connect(api) as ws:
        exact = await _send_recv(ws, {"type": "incidents.list", "run_id": "run-inc-sub"})
        nested = await _send_recv(
            ws, {"type": "incidents.list", "run_id": "run-inc-sub", "include_sub_runs": True}
        )
        refused = await _send_recv(
            ws, {"type": "incidents.list", "run_id": "run-inc-sub", "include_sub_runs": "yes"}
        )

    assert [incident["node_id"] for incident in exact["incidents"]] == ["call"]
    assert exact["incidents"][0]["scope"] is None
    by_node = {incident["node_id"]: incident for incident in nested["incidents"]}
    assert set(by_node) == {"call", "inner"}
    assert by_node["call"]["scope"] is None
    assert by_node["inner"]["scope"] == "node-uuid#attempt2"
    assert by_node["inner"]["run_id"] == nested_run_id
    assert refused["type"] == "error" and refused["field"] == "include_sub_runs"


@pytest.mark.usefixtures("manual_state_poll")
async def test_incidents_list_resolved_filter(api, run_monitor):
    kept = run_monitor.record_incident(
        run_id="run-inc-2", pipeline_id="pipe-inc", failure_reason="one", node_id="a"
    )
    run_monitor.record_incident(
        run_id="run-inc-2", pipeline_id="pipe-inc", failure_reason="two", node_id="b"
    )
    run_monitor.resolve_incident(kept["id"])

    async with await _connect(api) as ws:
        resolved = await _send_recv(
            ws, {"type": "incidents.list", "run_id": "run-inc-2", "resolved": True}
        )
        unresolved = await _send_recv(
            ws, {"type": "incidents.list", "run_id": "run-inc-2", "resolved": False}
        )

    assert [i["id"] for i in resolved["incidents"]] == [kept["id"]]
    assert [i["node_id"] for i in unresolved["incidents"]] == ["b"]


async def test_incidents_list_rejects_non_boolean_resolved(api):
    async with await _connect(api) as ws:
        resp = await _send_recv(ws, {"type": "incidents.list", "resolved": "yes"})
    assert resp["type"] == "error"
    assert resp["field"] == "resolved"


@pytest.mark.usefixtures("manual_state_poll")
async def test_incidents_resolve_marks_engine_store_row(api, run_monitor):
    incident = run_monitor.record_incident(
        run_id="run-inc-3", pipeline_id="pipe-inc", failure_reason="exit 2", node_id="n"
    )

    async with await _connect(api) as ws:
        resp = await _send_recv(ws, {"type": "incidents.resolve", "incident_id": incident["id"]})

    assert resp["type"] == "incident_resolved"
    assert resp["incident"]["resolved"] is True
    assert run_monitor.get_incident(incident["id"])["resolved"] == 1


async def test_incidents_resolve_unknown_id_returns_not_found(api):
    async with await _connect(api) as ws:
        resp = await _send_recv(ws, {"type": "incidents.resolve", "incident_id": 424242})
    assert resp["type"] == "error"
    assert resp["code"] == "not_found"


async def test_incidents_resolve_missing_id_returns_error(api):
    async with await _connect(api) as ws:
        resp = await _send_recv(ws, {"type": "incidents.resolve"})
    assert resp["type"] == "error"
    assert resp["field"] == "incident_id"


@pytest.mark.usefixtures("manual_state_poll")
async def test_incident_created_broadcast_first_occurrence_only(api, run_monitor):
    """The poll loop announces a new incident row exactly once: the first
    occurrence of a failure signature within a run creates the row (and the
    event); repeats update the row in place and emit nothing."""
    conn = _RecordingConnection()
    api._authenticated[conn] = api._session_store.create(
        VerifiedIdentity(user_sub="incident-watcher-sub", email="incident-watcher@example.com")
    )

    # First cycle baselines the watermark without emitting.
    await api._check_incident_creations()
    assert conn.frames == []

    run_monitor.record_incident(
        run_id="run-bcast",
        pipeline_id="pipe-bcast",
        failure_reason="exit 2",
        node_id="build",
        node_type="script",
    )
    await api._check_incident_creations()

    created = [f for f in conn.frames if f["type"] == "incident_created"]
    assert len(created) == 1
    incident = created[0]["incident"]
    assert incident["run_id"] == "run-bcast"
    assert incident["node_id"] == "build"
    assert incident["failure_reason"] == "exit 2"

    # A repeat identical occurrence creates no row and re-emits nothing.
    run_monitor.record_incident(
        run_id="run-bcast",
        pipeline_id="pipe-bcast",
        failure_reason="exit 2",
        node_id="build",
    )
    await api._check_incident_creations()
    assert len([f for f in conn.frames if f["type"] == "incident_created"]) == 1

    # A different failure signature emits its own creation event.
    run_monitor.record_incident(
        run_id="run-bcast",
        pipeline_id="pipe-bcast",
        failure_reason="exit 3",
        node_id="build",
    )
    await api._check_incident_creations()
    created = [f for f in conn.frames if f["type"] == "incident_created"]
    assert len(created) == 2
    assert created[1]["incident"]["failure_reason"] == "exit 3"


@pytest.mark.usefixtures("manual_state_poll")
async def test_incident_created_baseline_skips_preexisting_backlog(api, run_monitor):
    run_monitor.record_incident(
        run_id="run-old", pipeline_id="pipe-old", failure_reason="stale failure"
    )
    conn = _RecordingConnection()
    api._authenticated[conn] = api._session_store.create(
        VerifiedIdentity(user_sub="incident-watcher-sub", email="incident-watcher@example.com")
    )

    await api._check_incident_creations()
    await api._check_incident_creations()

    assert [f for f in conn.frames if f["type"] == "incident_created"] == []


@pytest.mark.usefixtures("manual_state_poll")
async def test_incident_created_frame_carries_its_run_id_at_the_top_level(api, run_monitor):
    """bug-001: the event names the workspace handle the scope resolver reads.

    `_resolve_event_scope` inspects only top-level handles, so a run id
    reachable solely inside `incident` leaves the event globally scoped and
    every workspace-scoped add-on is filtered out of it. The nested copy stays
    -- first-party consumers read the incident object -- but the top-level one
    is what makes the event routable.
    """
    conn = _RecordingConnection()
    api._authenticated[conn] = api._session_store.create(
        VerifiedIdentity(user_sub="incident-watcher-sub", email="watcher@example.com")
    )
    await api._check_incident_creations()
    run_monitor.record_incident(
        run_id="run-scope-1",
        pipeline_id="pipe-scope",
        failure_reason="exit 2",
        node_id="build",
    )
    await api._check_incident_creations()

    created = [f for f in conn.frames if f["type"] == "incident_created"]
    assert len(created) == 1
    assert created[0]["run_id"] == "run-scope-1"
    assert created[0]["incident"]["run_id"] == "run-scope-1"


# ---------------------------------------------------------------------------
# The incident escalation contract, exercised end to end
# by a fake pack consumer. No real consumer and no issue tracker are involved —
# the "tracker" is a dict keyed on the contract's stable identity, which is
# exactly the shape a real consumer's idempotency check has.
# ---------------------------------------------------------------------------


# The detail fields the contract documents in doc/server-websocket-api.md.
# Asserted as an exact set, in both directions: a consumer that reads a field
# the contract never promised would break on a change it was never protected
# against, and a field the contract promises but the server stops sending is a
# silent contract break.
_CONTRACT_INCIDENT_FIELDS = {
    "id",
    "incident_key",
    "run_id",
    # The sub-pipeline scope of the stored run id; None for the run's own incident.
    "scope",
    "pipeline_id",
    # REQ-BUG-016: the owning run's registry pipeline id, null without a run row.
    "run_pipeline_id",
    "node_id",
    "node_type",
    "failure_signature",
    "failure_reason",
    "output_detail",
    "severity",
    "resolved",
    "suggested_fix",
    # REQ-UI-115: the Agent Watchdog's attempt count and not-attempted reason.
    "attempts",
    "watchdog_not_attempted",
    "occurrence_count",
    # REQ-CLI-035: tokens the Agent Watchdog's recovery spent (None when none recorded).
    "budget_consumed",
    "created_at",
    "last_occurred_at",
}


class _FakePackConsumer:
    """A workflow pack consuming the escalation contract, with a fake tracker.

    Stands in for the real consumer (REQ-EXTENSION-003, which escalates into
    JIRA) so the contract is testable with no tracker in the loop, per AC-004.
    The tracker is a dict keyed on `incident_key`: escalating the same incident
    twice — once live, once through the catch-up query — must land on the same
    entry rather than filing a second ticket.
    """

    def __init__(self) -> None:
        self.tickets: dict[str, dict] = {}
        self.escalation_calls = 0

    def escalate(self, incident: dict) -> str:
        """File (or update) one ticket for an incident, idempotently.

        Reads every field the contract documents, so a field silently dropped
        from the wire fails here rather than in a consumer's production run.
        """
        assert set(incident) == _CONTRACT_INCIDENT_FIELDS, (
            f"wire object diverged from the documented contract: {set(incident)}"
        )
        self.escalation_calls += 1
        key = incident["incident_key"]
        self.tickets[key] = {
            "title": f"{incident['pipeline_id']}/{incident['node_id']}: "
            f"{incident['failure_reason']}",
            "body": incident["output_detail"],
            "severity": incident["severity"],
            "run_id": incident["run_id"],
            "occurrences": incident["occurrence_count"],
            "first_seen": incident["created_at"],
            "last_seen": incident["last_occurred_at"],
            "suggested_fix": incident["suggested_fix"],
        }
        return key

    async def consume_live_signal(self, ws) -> str:
        """Step 1 of the contract: escalate an incident_created broadcast."""
        frame = await _recv_until(ws, "incident_created")
        return self.escalate(frame["incident"])

    async def catch_up(self, ws) -> list[str]:
        """Step 2 of the contract: escalate whatever the broadcast missed."""
        resp = await _send_recv(ws, {"type": "incidents.list", "resolved": False})
        assert resp["type"] == "incidents_list"
        return [self.escalate(incident) for incident in resp["incidents"]]


@pytest.mark.usefixtures("manual_state_poll")
async def test_fake_pack_consumer_escalates_from_the_live_signal(api, run_monitor):
    """AC-004: a consumer receives the signal and reads every documented field."""
    consumer = _FakePackConsumer()

    async with await _connect(api) as ws:
        await api._check_incident_creations()  # baseline the watermark
        run_monitor.record_incident(
            run_id="run-esc-1",
            pipeline_id="pipe-esc",
            failure_reason="exit 2",
            node_id="build",
            node_type="script",
            output_detail='{"kind": "script", "stderr": "boom"}',
            severity="error",
            suggested_fix="pin the compiler version",
        )
        await api._check_incident_creations()

        key = await consumer.consume_live_signal(ws)

    assert len(consumer.tickets) == 1
    ticket = consumer.tickets[key]
    assert ticket["title"] == "pipe-esc/build: exit 2"
    assert ticket["body"] == '{"kind": "script", "stderr": "boom"}'
    assert ticket["severity"] == "error"
    assert ticket["suggested_fix"] == "pin the compiler version"
    assert key == incident_key("run-esc-1", "build", normalize_failure_signature("exit 2"))


@pytest.mark.usefixtures("manual_state_poll")
async def test_repeated_failure_escalates_under_the_same_identity(api, run_monitor):
    """AC-002/AC-004: a repeated occurrence keeps the first occurrence's key.

    A repeat emits no new broadcast, so the consumer meets it on the catch-up
    query instead — and because the identity is content-derived, the second
    escalation updates the existing ticket rather than filing a duplicate.
    """
    consumer = _FakePackConsumer()

    async with await _connect(api) as ws:
        await api._check_incident_creations()
        run_monitor.record_incident(
            run_id="run-esc-2",
            pipeline_id="pipe-esc",
            failure_reason="exit 2",
            node_id="build",
            node_type="script",
        )
        await api._check_incident_creations()
        live_key = await consumer.consume_live_signal(ws)

        # The identical failure recurs: the row is updated in place, so nothing
        # new is broadcast.
        run_monitor.record_incident(
            run_id="run-esc-2",
            pipeline_id="pipe-esc",
            failure_reason="  exit   2\n",
            node_id="build",
            node_type="script",
        )
        await api._check_incident_creations()
        caught_up = await consumer.catch_up(ws)

    assert caught_up == [live_key]
    assert consumer.escalation_calls == 2
    assert len(consumer.tickets) == 1
    assert consumer.tickets[live_key]["occurrences"] == 2


@pytest.mark.usefixtures("manual_state_poll")
async def test_disconnected_consumer_recovers_the_missed_incident(api, run_monitor):
    """AC-005: an incident raised during a disconnect is not lost.

    The broadcast fires exactly once, at creation, and is never replayed, so a
    consumer that was away when it fired reaches the incident only through the
    documented catch-up query — under the identity the broadcast would have
    carried, so a later live sighting of the same incident does not double-file.
    """
    consumer = _FakePackConsumer()

    async with await _connect(api) as ws:
        await api._check_incident_creations()

    # Consumer is disconnected. The incident is created and announced to
    # whoever is listening; nothing reaches this consumer.
    run_monitor.record_incident(
        run_id="run-esc-3",
        pipeline_id="pipe-esc",
        failure_reason="exit 7",
        node_id="deploy",
        node_type="script",
    )
    await api._check_incident_creations()

    async with await _connect(api) as ws:
        recovered = await consumer.catch_up(ws)

    expected_key = incident_key("run-esc-3", "deploy", normalize_failure_signature("exit 7"))
    assert recovered == [expected_key]
    assert consumer.tickets[expected_key]["title"] == "pipe-esc/deploy: exit 7"


@pytest.mark.usefixtures("manual_state_poll")
async def test_catch_up_and_broadcast_agree_on_the_identity(api, run_monitor):
    """AC-005: the two delivery paths are interchangeable.

    This is the property that lets a consumer run both paths unconditionally —
    catch up on every reconnect *and* handle live signals — without a
    de-duplication window or any ordering guarantee between them.
    """
    consumer = _FakePackConsumer()

    async with await _connect(api) as ws:
        await api._check_incident_creations()
        run_monitor.record_incident(
            run_id="run-esc-4",
            pipeline_id="pipe-esc",
            failure_reason="exit 9",
            node_id="test",
            node_type="script",
        )
        await api._check_incident_creations()

        live_key = await consumer.consume_live_signal(ws)
        catch_up_keys = await consumer.catch_up(ws)

    assert catch_up_keys == [live_key]
    assert len(consumer.tickets) == 1


@pytest.mark.usefixtures("manual_state_poll")
async def test_run_level_incident_escalates_under_a_stable_identity(api, run_monitor):
    """A run-level incident carries no node id; the identity is still stable.

    The store writes '' for the absent node id and reads back None (bug-003).
    Both the broadcast and the catch-up query must hash that round trip
    identically, or a run-level failure would file two tickets.
    """
    consumer = _FakePackConsumer()

    async with await _connect(api) as ws:
        await api._check_incident_creations()
        run_monitor.record_incident(
            run_id="run-esc-5", pipeline_id="pipe-esc", failure_reason="run aborted"
        )
        await api._check_incident_creations()

        live_key = await consumer.consume_live_signal(ws)
        catch_up_keys = await consumer.catch_up(ws)

    assert catch_up_keys == [live_key]
    assert live_key == incident_key("run-esc-5", None, normalize_failure_signature("run aborted"))


@pytest.mark.usefixtures("manual_state_poll")
async def test_resolved_incident_drops_out_of_the_catch_up_set(api, run_monitor):
    """AC-005 step 5: resolving bounds the catch-up query's backlog.

    Without this the catch-up set grows without limit and a consumer re-reads
    every incident the workspace ever had on every reconnect.
    """
    consumer = _FakePackConsumer()
    incident = run_monitor.record_incident(
        run_id="run-esc-6", pipeline_id="pipe-esc", failure_reason="exit 4", node_id="build"
    )

    async with await _connect(api) as ws:
        assert await consumer.catch_up(ws) != []
        await _send_recv(ws, {"type": "incidents.resolve", "incident_id": incident["id"]})
        consumer.tickets.clear()
        assert await consumer.catch_up(ws) == []


@pytest.mark.usefixtures("manual_state_poll")
async def test_incident_contract_carries_no_tracker_specific_surface(api, run_monitor):
    """AC-003: the platform side of the contract stays vendor-neutral.

    Scans the incident code paths themselves — not the whole tree — so the
    assertion is about the contract's own surface rather than about unrelated
    modules that legitimately name a vendor.
    """
    import inspect

    from artalized_server import api as api_module
    from artalized_server import run_monitor as run_monitor_module

    incident_sources = [
        inspect.getsource(api_module._incident_to_wire),
        inspect.getsource(api_module.WebSocketAPI._handle_incidents_list),
        inspect.getsource(api_module.WebSocketAPI._handle_incidents_resolve),
        inspect.getsource(api_module.WebSocketAPI._check_incident_creations),
        inspect.getsource(run_monitor_module.incident_key),
        inspect.getsource(run_monitor_module._incident_row_to_dict),
        inspect.getsource(run_monitor_module.RunMonitorStore.record_incident),
        inspect.getsource(run_monitor_module.RunMonitorStore.list_incidents),
        inspect.getsource(run_monitor_module.RunMonitorStore.resolve_incident),
    ]
    tracker_tokens = (
        "jira",
        "github",
        "gitlab",
        "linear.app",
        "asana",
        "trello",
        "servicenow",
        "zendesk",
        "bugzilla",
        "shortcut",
    )
    for source in incident_sources:
        lowered = source.lower()
        for token in tracker_tokens:
            assert token not in lowered, f"tracker-specific token {token!r} in the contract"

    run_monitor.record_incident(
        run_id="run-esc-7", pipeline_id="pipe-esc", failure_reason="exit 2", node_id="build"
    )
    async with await _connect(api) as ws:
        resp = await _send_recv(ws, {"type": "incidents.list", "run_id": "run-esc-7"})

    # The wire object is exactly the documented, vendor-neutral field set: no
    # destination, no ticket shape, no consumer configuration.
    assert set(resp["incidents"][0]) == _CONTRACT_INCIDENT_FIELDS


# ---------------------------------------------------------------------------
# REQ-PIPELINE-030 arch-002: a node inside a subpipeline is recorded under the
# parent's bare run_id but writes its variables to the namespace the invoking
# node qualified. The node_run row carries that namespace, so the lookup is
# addressed by the row's `variable_scope` rather than by the run id.
# ---------------------------------------------------------------------------


async def test_attach_resolved_inputs_reads_the_node_runs_variable_scope(api, store):
    run_id = "run-ri-3"
    sub_scope = f"{run_id}/sub"
    store.set_variable(sub_scope, "nodes.inner.input", "artifact", "PARENT-VALUE", "string")

    run = {
        "id": run_id,
        "node_runs": [
            {
                "id": "nr-inner",
                "node_id": "inner",
                "status": "completed",
                "variable_scope": sub_scope,
            },
        ],
    }
    api._attach_resolved_inputs(run)

    assert run["node_runs"][0]["resolved_inputs"] == {"artifact": "PARENT-VALUE"}


async def test_attach_resolved_inputs_isolates_colliding_node_ids_across_the_boundary(api, store):
    run_id = "run-ri-4"
    sub_scope = f"{run_id}/sub"
    store.set_variable(run_id, "nodes.check.input", "side", "parent", "string")
    store.set_variable(sub_scope, "nodes.check.input", "side", "sub", "string")

    run = {
        "id": run_id,
        "node_runs": [
            {"id": "nr-p", "node_id": "check", "status": "completed", "variable_scope": run_id},
            {"id": "nr-s", "node_id": "check", "status": "completed", "variable_scope": sub_scope},
        ],
    }
    api._attach_resolved_inputs(run)

    assert run["node_runs"][0]["resolved_inputs"] == {"side": "parent"}
    assert run["node_runs"][1]["resolved_inputs"] == {"side": "sub"}


async def test_attach_resolved_inputs_falls_back_to_run_id_without_a_scope(api, store):
    run_id = "run-ri-5"
    store.set_variable(run_id, "nodes.legacy.input", "goal", "ship it", "string")

    # A row written before the column existed carries NULL; it means the bare
    # run id, so pre-existing runs keep rendering their resolved inputs.
    run = {
        "id": run_id,
        "node_runs": [
            {"id": "nr-l", "node_id": "legacy", "status": "completed", "variable_scope": None},
        ],
    }
    api._attach_resolved_inputs(run)

    assert run["node_runs"][0]["resolved_inputs"] == {"goal": "ship it"}


# ---------------------------------------------------------------------------
# Installing a pack registers the pipelines it ships
# ---------------------------------------------------------------------------


def _pack_pipeline_yaml(pipeline_id: str, pack: str) -> str:
    return (
        "pipeline:\n"
        f"  id: {pipeline_id}\n"
        "  ai_tool: noop\n"
        f"  pack: {pack}\n"
        f"  description: Test pipeline {pipeline_id}.\n"
        "  keywords:\n"
        f"    - {pipeline_id}\n"
        "  nodes:\n"
        "    s:\n"
        "      type: script\n"
        "      script: x.sh\n"
    )


def _pack_config(pack: str, file_name: str) -> str:
    return f"{pack}:pipelines/{file_name}"


async def _add_project(ws, name: str, workspace: Path, packs: list[str] | None = None) -> dict:
    payload = {"type": "add_project", "name": name, "workspace_path": str(workspace)}
    if packs is not None:
        payload["packs"] = packs
    return await _send_recv(ws, payload)


async def _list_configs(ws) -> set[str]:
    resp = await _send_recv(ws, {"type": "list_pipelines"})
    assert resp["type"] == "pipelines_list", resp
    return {p["pipeline_config"] for p in resp["pipelines"]}


async def test_install_reconciles_the_coverage_artifact_for_each_shipped_pipeline(
    api, deployer, tmp_path
):
    """REQ-PIPELINE-071 AC-011: installing a pack is a write trigger too."""
    workspace = tmp_path / "ws"
    workspace.mkdir()
    # A binding-free pipeline (no `ai_tool:`, which `validate_pipeline_startup`
    # -- unlike registration's lighter scan -- rejects at the pipeline level;
    # a plain script node needs no binding at all).
    deployer.pack_pipelines["reference"] = {
        "alpha.yaml": (
            "pipeline:\n"
            "  id: alpha\n"
            "  pack: artalized/reference\n"
            "  description: Alpha.\n"
            "  keywords: [alpha]\n"
            "  nodes:\n"
            "    s:\n"
            "      type: script\n"
            "      script: echo hi\n"
        ),
    }

    async with await _connect(api) as ws:
        added = await _add_project(ws, "P", workspace, packs=["reference"])
        assert added["type"] == "project_added", added

    artifact_path = (
        workspace / ".artalized" / "packs" / "reference" / "pipelines" / "alpha.stub-coverage.json"
    )
    assert artifact_path.is_file()
    artifact = json.loads(artifact_path.read_text())
    assert artifact["pipeline"] == "alpha"


async def test_install_registers_every_pipeline_the_pack_ships(api, deployer, tmp_path):
    """Explicitly named packs: all shipped pipelines appear, attributed to the pack."""
    workspace = tmp_path / "ws"
    workspace.mkdir()
    deployer.pack_pipelines["reference"] = {
        "alpha.yaml": _pack_pipeline_yaml("alpha", "artalized/reference"),
        "beta.yaml": _pack_pipeline_yaml("beta", "artalized/reference"),
    }

    async with await _connect(api) as ws:
        added = await _add_project(ws, "P", workspace, packs=["reference"])
        assert added["type"] == "project_added", added
        assert added["pipelines_registered"] == 2
        assert added["pipeline_errors"] == []
        resp = await _send_recv(ws, {"type": "list_pipelines"})

    by_config = {p["pipeline_config"]: p for p in resp["pipelines"]}
    assert set(by_config) == {
        _pack_config("reference", "alpha.yaml"),
        _pack_config("reference", "beta.yaml"),
    }
    assert {p["pack"] for p in by_config.values()} == {"artalized/reference"}


async def test_install_persists_pack_provenance_on_the_registration_row(api, deployer, tmp_path):
    """REQ-SERVER-033 AC-003: the installed-from pack is server-side provenance.

    Stored on the registration row itself (queryable, authorization-grade),
    keyed to the same bare pack identifier `pack.query` and `install_packs`
    already address by -- not the namespaced `pack:` field the YAML declares
    for the UI badge.
    """
    workspace = tmp_path / "ws"
    workspace.mkdir()
    deployer.pack_pipelines["reference"] = {
        "alpha.yaml": _pack_pipeline_yaml("alpha", "artalized/reference"),
    }

    async with await _connect(api) as ws:
        _ = await _add_project(ws, "P", workspace, packs=["reference"])
        resp = await _send_recv(ws, {"type": "list_pipelines"})

    pipeline_id = resp["pipelines"][0]["id"]
    assert api._registry.get(pipeline_id).pack == "reference"


async def test_manually_registered_pipeline_carries_no_pack_provenance(api, tmp_path):
    """A workspace-local `register_pipeline` call names no pack (REQ-SERVER-033)."""
    workspace = tmp_path / "ws"
    workspace.mkdir()
    async with await _connect(api) as ws:
        response = await _send_recv(
            ws,
            {
                "type": "register_pipeline",
                "workspace": str(workspace),
                "pipeline_config": "does-not-exist.yaml",
            },
        )
    assert response["type"] == "pipeline_registered"
    assert api._registry.get(response["pipeline_id"]).pack is None


async def test_install_registers_pipelines_of_dependency_resolved_packs(api, deployer, tmp_path):
    """The declared-dependency install path registers too, not only the explicit one."""
    workspace = tmp_path / "ws"
    workspace.mkdir()
    deployer.declared_packs = ["extra"]
    deployer.pack_pipelines["extra"] = {
        "gamma.yaml": _pack_pipeline_yaml("gamma", "artalized/extra"),
    }

    async with await _connect(api) as ws:
        added = await _add_project(ws, "P", workspace)
        assert added["type"] == "project_added", added
        assert added["packs_installed"] == ["extra"]
        configs = await _list_configs(ws)

    assert configs == {_pack_config("extra", "gamma.yaml")}


async def test_install_packs_reports_a_pack_named_and_declared_exactly_once(
    api, deployer, tmp_path
):
    """AC-004: a pack that is both explicitly named and already declared must
    not be double-reported in `packs_installed`.

    `install_packs` (explicit selection) and `install_declared_packs`
    (dependency resolution) both install "reference" here -- reverting the
    `_install_packs` dedupe reproduces the duplicate this test guards against.
    """
    workspace = tmp_path / "ws"
    workspace.mkdir()
    deployer.declared_packs = ["reference"]
    deployer.pack_pipelines["reference"] = {
        "alpha.yaml": _pack_pipeline_yaml("alpha", "artalized/reference"),
    }

    async with await _connect(api) as ws:
        added = await _add_project(ws, "P", workspace, packs=["reference"])
        assert added["type"] == "project_added", added
        assert added["packs_installed"] == ["reference"]
        assert added["pipelines_registered"] == 1
        configs = await _list_configs(ws)

    assert configs == {_pack_config("reference", "alpha.yaml")}


async def test_install_registers_nothing_when_pack_ships_no_pipelines(api, deployer, tmp_path):
    workspace = tmp_path / "ws"
    workspace.mkdir()

    async with await _connect(api) as ws:
        added = await _add_project(ws, "P", workspace, packs=["barren"])
        assert added["pipelines_registered"] == 0
        configs = await _list_configs(ws)

    assert configs == set()


async def test_invalid_pack_pipeline_is_reported_and_others_still_register(api, deployer, tmp_path):
    """One unusable pipeline is reported by pack, pipeline and reason -- and only it is skipped."""
    workspace = tmp_path / "ws"
    workspace.mkdir()
    deployer.pack_pipelines["reference"] = {
        "good.yaml": _pack_pipeline_yaml("good", "artalized/reference"),
        # A hitl node with no `hitl:` block fails the registration-time scan.
        "broken.yaml": (
            "pipeline:\n"
            "  id: broken\n"
            "  ai_tool: noop\n"
            "  pack: artalized/reference\n"
            "  nodes:\n"
            "    ask:\n"
            "      type: hitl\n"
        ),
    }

    async with await _connect(api) as ws:
        added = await _add_project(ws, "P", workspace, packs=["reference"])
        assert added["type"] == "project_added", added
        configs = await _list_configs(ws)

    assert added["pipelines_registered"] == 1
    assert len(added["pipeline_errors"]) == 1
    error = added["pipeline_errors"][0]
    assert error["pack"] == "reference"
    assert error["pipeline"] == "broken.yaml"
    assert error["reason"]
    assert configs == {_pack_config("reference", "good.yaml")}


async def test_a_pack_mapping_a_setting_no_pipeline_declares_is_refused_naming_the_setting(
    api, deployer, tmp_path
):
    """REQ-PIPELINE-141: a `config_sources` setting id that no pipeline declares refuses the pack."""
    workspace = tmp_path / "ws"
    workspace.mkdir()
    deployer.pack_pipelines["reference"] = {
        "good.yaml": _pack_pipeline_yaml("good", "artalized/reference"),
    }
    deployer.pack_manifests["reference"] = {
        "config_sources": {
            "files": [".tool/config.json"],
            "settings": {"ghost_setting": {"key": "tool.ghost"}},
        }
    }

    async with await _connect(api) as ws:
        added = await _add_project(ws, "P", workspace, packs=["reference"])
        configs = await _list_configs(ws)

    assert added["pipelines_registered"] == 0
    [error] = added["pipeline_errors"]
    assert error["pack"] == "reference"
    assert error["pipeline"] == "(config_sources)"
    assert "'ghost_setting'" in error["reason"]
    assert configs == set()


async def test_unparseable_pack_pipeline_is_reported_not_registered(api, deployer, tmp_path):
    """A pack shipped the file, so one that cannot be parsed is a pack defect."""
    workspace = tmp_path / "ws"
    workspace.mkdir()
    deployer.pack_pipelines["reference"] = {
        "good.yaml": _pack_pipeline_yaml("good", "artalized/reference"),
        "garbage.yaml": "pipeline: [unclosed\n",
    }

    async with await _connect(api) as ws:
        added = await _add_project(ws, "P", workspace, packs=["reference"])
        configs = await _list_configs(ws)

    assert [e["pipeline"] for e in added["pipeline_errors"]] == ["garbage.yaml"]
    assert "cannot be read or parsed" in added["pipeline_errors"][0]["reason"]
    assert configs == {_pack_config("reference", "good.yaml")}


async def _install_packs(ws, project_id: str, packs: list[str]) -> dict:
    return await _send_recv(ws, {"type": "install_packs", "project_id": project_id, "packs": packs})


async def test_reinstall_drops_removed_adds_new_and_preserves_identity(api, deployer, tmp_path):
    """Re-install reconciles: dropped goes, added appears, retained keeps its id."""
    workspace = tmp_path / "ws"
    workspace.mkdir()
    deployer.pack_pipelines["reference"] = {
        "kept.yaml": _pack_pipeline_yaml("kept", "artalized/reference"),
        "dropped.yaml": _pack_pipeline_yaml("dropped", "artalized/reference"),
    }

    async with await _connect(api) as ws:
        added = await _add_project(ws, "P", workspace, packs=["reference"])
        first = await _send_recv(ws, {"type": "list_pipelines"})
        ids_before = {p["pipeline_config"]: p["id"] for p in first["pipelines"]}

        # The pack's next version drops one pipeline and adds another.
        deployer.pack_pipelines["reference"] = {
            "kept.yaml": _pack_pipeline_yaml("kept", "artalized/reference"),
            "added.yaml": _pack_pipeline_yaml("added", "artalized/reference"),
        }
        result = await _install_packs(ws, added["id"], ["reference"])
        second = await _send_recv(ws, {"type": "list_pipelines"})

    assert result["type"] == "packs_installed", result
    assert result["pipeline_errors"] == []
    assert result["pipelines_registered"] == 2
    ids_after = {p["pipeline_config"]: p["id"] for p in second["pipelines"]}
    kept = _pack_config("reference", "kept.yaml")
    assert set(ids_after) == {kept, _pack_config("reference", "added.yaml")}
    assert ids_after[kept] == ids_before[kept]


async def test_reinstall_leaves_other_packs_and_operator_registrations_untouched(
    api, deployer, registry, tmp_path
):
    workspace = tmp_path / "ws"
    workspace.mkdir()
    deployer.pack_pipelines["reference"] = {
        "one.yaml": _pack_pipeline_yaml("one", "artalized/reference"),
    }
    deployer.pack_pipelines["other"] = {
        "two.yaml": _pack_pipeline_yaml("two", "artalized/other"),
    }
    operator_config = ".artalized/pipelines/mine.yaml"

    async with await _connect(api) as ws:
        added = await _add_project(ws, "P", workspace, packs=["reference", "other"])
        (workspace / ".artalized" / "pipelines").mkdir(parents=True, exist_ok=True)
        (workspace / operator_config).write_text(_pack_pipeline_yaml("mine", "none"))
        registry.register(str(workspace), operator_config)

        # The reference pack's next version ships nothing at all.
        deployer.pack_pipelines["reference"] = {}
        await _install_packs(ws, added["id"], ["reference"])
        configs = await _list_configs(ws)

    assert configs == {_pack_config("other", "two.yaml"), operator_config}


async def test_retired_pipeline_reclaims_its_identity_when_the_pack_ships_it_again(
    api, deployer, tmp_path
):
    workspace = tmp_path / "ws"
    workspace.mkdir()
    shipped = {"back.yaml": _pack_pipeline_yaml("back", "artalized/reference")}
    deployer.pack_pipelines["reference"] = dict(shipped)

    async with await _connect(api) as ws:
        added = await _add_project(ws, "P", workspace, packs=["reference"])
        first = await _send_recv(ws, {"type": "list_pipelines"})
        original_id = first["pipelines"][0]["id"]

        deployer.pack_pipelines["reference"] = {}
        await _install_packs(ws, added["id"], ["reference"])
        assert await _list_configs(ws) == set()

        deployer.pack_pipelines["reference"] = dict(shipped)
        await _install_packs(ws, added["id"], ["reference"])
        restored = await _send_recv(ws, {"type": "list_pipelines"})

    assert [p["id"] for p in restored["pipelines"]] == [original_id]


async def test_retired_pipeline_is_not_triggerable(api, deployer, tmp_path):
    workspace = tmp_path / "ws"
    workspace.mkdir()
    deployer.pack_pipelines["reference"] = {
        "gone.yaml": _pack_pipeline_yaml("gone", "artalized/reference"),
    }

    async with await _connect(api) as ws:
        added = await _add_project(ws, "P", workspace, packs=["reference"])
        listed = await _send_recv(ws, {"type": "list_pipelines"})
        pipeline_id = listed["pipelines"][0]["id"]

        deployer.pack_pipelines["reference"] = {}
        await _install_packs(ws, added["id"], ["reference"])
        resp = await _send_recv(ws, {"type": "trigger_pipeline", "pipeline_id": pipeline_id})

    assert resp["type"] == "error"
    assert "not found" in resp["message"]


# ---------------------------------------------------------------------------
# Two packs coexist in one workspace
#
# Two first-party packs installed into one workspace both register their
# pipelines, and neither pack's reconciliation touches the other's rows. The
# tests assert it against the real platform pack source rather than against
# synthesized fixtures.
# ---------------------------------------------------------------------------

_COEXISTENCE_PACKS = ("reference", "noop")


@pytest.fixture
def real_platform_pack_source(monkeypatch):
    """Resolve first-party packs from the repository's own `packs/` tree.

    Overrides the suite-wide "the platform ships nothing" default from
    `conftest.isolated_platform_pack_source`, which is what every other test
    wants and what these tests must not have: the point here is the packs the
    repository actually ships.
    """
    monkeypatch.setenv(PACK_SOURCE_ENV_VAR, str(_ARTALIZED_PROJECT_ROOT / PACK_SOURCE_DIRNAME))


def _shipped_pack_files() -> set[Path]:
    """Every file under the coexistence packs' shipped `pipelines/` directories."""
    return {
        path
        for pack in _COEXISTENCE_PACKS
        for path in (_ARTALIZED_PROJECT_ROOT / PACK_SOURCE_DIRNAME / pack / "pipelines").iterdir()
    }


def _shipped_pipelines(pack: str) -> set[str]:
    """Pack-address configs of every pipeline *pack* ships in the repository."""
    pipelines_dir = _ARTALIZED_PROJECT_ROOT / PACK_SOURCE_DIRNAME / pack / "pipelines"
    return {
        _pack_config(pack, path.name)
        for path in pipelines_dir.iterdir()
        if path.is_file() and path.suffix in (".yaml", ".yml")
    }


async def test_two_packs_coexist_in_one_workspace_with_distinct_identities(
    api, deployer, tmp_path, real_platform_pack_source
):
    """Both packs install into one workspace and both packs' pipelines register.

    `deployer.pack_pipelines` names neither pack, so the fake deployer writes no
    `pipelines/` directory for either and resolution falls through to the
    platform layer -- these are the pipelines `packs/reference/` and
    `packs/noop/` ship right now. Each registration is keyed by its pack
    address, so the same file name under two packs would still be two rows.
    """
    workspace = tmp_path / "ws"
    workspace.mkdir()
    expected = {config for pack in _COEXISTENCE_PACKS for config in _shipped_pipelines(pack)}
    shipped_before = _shipped_pack_files()

    async with await _connect(api) as ws:
        added = await _add_project(ws, "P", workspace, packs=list(_COEXISTENCE_PACKS))
        assert added["type"] == "project_added", added
        assert added["pipeline_errors"] == []
        resp = await _send_recv(ws, {"type": "list_pipelines"})

    by_config = {p["pipeline_config"]: p for p in resp["pipelines"]}
    assert set(by_config) == expected
    assert added["pipelines_registered"] == len(expected)
    # Every pack contributed, and every registration is separately addressable:
    # distinct ids, each attributed to the pack it came from.
    for pack in _COEXISTENCE_PACKS:
        shipped = _shipped_pipelines(pack)
        assert shipped, f"packs/{pack} ships no pipeline"
        # The listed `pack` is the namespaced badge the pipeline YAML declares,
        # which is what the UI distinguishes two packs' pipelines by.
        assert {by_config[config]["pack"] for config in shipped} == {f"artalized/{pack}"}
    assert len({p["id"] for p in by_config.values()}) == len(expected)
    # Registering a shipped pipeline reconciles no coverage artifact beside it:
    # the platform layer is read-only to the server.
    assert _shipped_pack_files() == shipped_before


async def test_reconciling_one_pack_leaves_the_other_packs_registrations_untouched(
    api, deployer, tmp_path, real_platform_pack_source
):
    """Re-installing one pack cannot retire or renumber the other's pipelines.

    Reconciliation is scoped by the pack's own config prefix, so a `git-ops`
    install is invisible to `reference`.
    """
    workspace = tmp_path / "ws"
    workspace.mkdir()
    frozen_pack, reinstalled_pack = _COEXISTENCE_PACKS

    async with await _connect(api) as ws:
        added = await _add_project(ws, "P", workspace, packs=list(_COEXISTENCE_PACKS))
        first = await _send_recv(ws, {"type": "list_pipelines"})
        ids_before = {p["pipeline_config"]: p["id"] for p in first["pipelines"]}

        result = await _install_packs(ws, added["id"], [reinstalled_pack])
        second = await _send_recv(ws, {"type": "list_pipelines"})

    assert result["type"] == "packs_installed", result
    assert result["pipeline_errors"] == []
    assert result["pipelines_registered"] == len(_shipped_pipelines(reinstalled_pack))
    ids_after = {p["pipeline_config"]: p["id"] for p in second["pipelines"]}
    assert set(ids_after) == set(ids_before)
    frozen = _shipped_pipelines(frozen_pack)
    assert {config: ids_after[config] for config in frozen} == {
        config: ids_before[config] for config in frozen
    }


async def test_reinstalling_a_pack_registers_no_pipeline_the_pack_no_longer_ships(
    api, deployer, tmp_path, monkeypatch
):
    """A reinstall retires the registration of a pipeline the pack has since deleted.

    Installs a copy of the pack that still carries a pipeline the repository
    does not ship, then reinstalls the real pack: the stale registration may
    not stay.
    """
    stale_stem = "retired-wrapper"
    real_packs = _ARTALIZED_PROJECT_ROOT / PACK_SOURCE_DIRNAME
    old_source = tmp_path / "old-source"
    shutil.copytree(real_packs / "noop", old_source / "noop")
    (old_source / "noop" / "pipelines" / f"{stale_stem}.yaml").write_text(
        _pack_pipeline_yaml(stale_stem, "artalized/noop")
    )
    workspace = tmp_path / "ws"
    workspace.mkdir()
    stale_config = _pack_config("noop", f"{stale_stem}.yaml")

    async with await _connect(api) as ws:
        monkeypatch.setenv(PACK_SOURCE_ENV_VAR, str(old_source))
        added = await _add_project(ws, "P", workspace, packs=["noop"])
        before = await _send_recv(ws, {"type": "list_pipelines"})
        monkeypatch.setenv(PACK_SOURCE_ENV_VAR, str(real_packs))
        result = await _install_packs(ws, added["id"], ["noop"])
        after = await _send_recv(ws, {"type": "list_pipelines"})

    assert stale_config in {p["pipeline_config"] for p in before["pipelines"]}
    assert result["type"] == "packs_installed", result
    assert stale_config not in {p["pipeline_config"] for p in after["pipelines"]}


async def test_install_packs_into_unknown_project_is_refused(api):
    async with await _connect(api) as ws:
        resp = await _install_packs(ws, "no-such-project", ["reference"])

    assert resp["type"] == "error"
    assert resp["field"] == "project_id"


async def test_install_packs_rejects_non_list_packs(api, deployer, tmp_path):
    workspace = tmp_path / "ws"
    workspace.mkdir()
    async with await _connect(api) as ws:
        added = await _add_project(ws, "P", workspace, packs=[])
        resp = await _send_recv(
            ws,
            {"type": "install_packs", "project_id": added["id"], "packs": "reference"},
        )

    assert resp["type"] == "error"
    assert resp["field"] == "packs"


async def test_reinstall_drops_a_pipeline_registered_more_than_once(api, deployer, tmp_path):
    """A duplicate registration of one pack config must not survive the drop.

    `register_pipeline` is not idempotent, so the same pack config can back two
    registration rows. Reconciliation must retire every one of them when the new
    pack version stops shipping that pipeline.
    """
    workspace = tmp_path / "ws"
    workspace.mkdir()
    deployer.pack_pipelines["reference"] = {
        "kept.yaml": _pack_pipeline_yaml("kept", "artalized/reference"),
        "dropped.yaml": _pack_pipeline_yaml("dropped", "artalized/reference"),
    }
    dropped_config = _pack_config("reference", "dropped.yaml")

    async with await _connect(api) as ws:
        added = await _add_project(ws, "P", workspace, packs=["reference"])
        assert added["type"] == "project_added", added
        duplicate = await _send_recv(
            ws,
            {
                "type": "register_pipeline",
                "workspace": str(workspace),
                "pipeline_config": dropped_config,
            },
        )
        assert duplicate["type"] == "pipeline_registered", duplicate

        deployer.pack_pipelines["reference"] = {
            "kept.yaml": _pack_pipeline_yaml("kept", "artalized/reference"),
        }
        await _install_packs(ws, added["id"], ["reference"])
        configs = await _list_configs(ws)
        triggered = await _send_recv(
            ws,
            {"type": "trigger_pipeline", "pipeline_id": duplicate["pipeline_id"]},
        )

    assert triggered["type"] == "error"
    assert configs == {_pack_config("reference", "kept.yaml")}


async def test_reinstall_collapses_duplicates_of_a_still_shipped_pipeline(api, deployer, tmp_path):
    """A duplicate of a pipeline the pack still ships yields to the original.

    Only the canonical registration is refreshed with the new version's DAG
    snapshot and inputs schema, so a surviving duplicate would publish a stale
    one. Reconciliation retires it and keeps the original identity.
    """
    workspace = tmp_path / "ws"
    workspace.mkdir()
    deployer.pack_pipelines["reference"] = {
        "kept.yaml": _pack_pipeline_yaml("kept", "artalized/reference"),
    }
    kept_config = _pack_config("reference", "kept.yaml")

    async with await _connect(api) as ws:
        added = await _add_project(ws, "P", workspace, packs=["reference"])
        first = await _send_recv(ws, {"type": "list_pipelines"})
        original_id = next(
            p["id"] for p in first["pipelines"] if p["pipeline_config"] == kept_config
        )
        duplicate = await _send_recv(
            ws,
            {
                "type": "register_pipeline",
                "workspace": str(workspace),
                "pipeline_config": kept_config,
            },
        )
        assert duplicate["type"] == "pipeline_registered", duplicate

        await _install_packs(ws, added["id"], ["reference"])
        listed = await _send_recv(ws, {"type": "list_pipelines"})
        triggered_duplicate = await _send_recv(
            ws,
            {"type": "trigger_pipeline", "pipeline_id": duplicate["pipeline_id"]},
        )

    live = [p for p in listed["pipelines"] if p["pipeline_config"] == kept_config]
    assert [p["id"] for p in live] == [original_id]
    assert triggered_duplicate["type"] == "error"


async def test_install_packs_refuses_a_caller_the_registration_policy_forbids(
    make_registration_api, deployer, registry, project_registry, tmp_path
):
    """Bulk registration is gated by the policy that gates `register_pipeline`.

    Installing a pack creates pipeline records, so a caller `owner-only` refuses
    for `register_pipeline` cannot reach the same outcome through this verb.
    """
    workspace = tmp_path / "ws"
    workspace.mkdir()
    deployer.pack_pipelines["reference"] = {
        "alpha.yaml": _pack_pipeline_yaml("alpha", "artalized/reference"),
    }
    project = project_registry.register("P", str(workspace), None)
    api = await make_registration_api()
    treat_as_remote_accounts(api, "test@example.com")

    async with await _connect(api) as ws:
        resp = await _install_packs(ws, project.id, ["reference"])

    assert resp["type"] == "error"
    assert resp["code"] == "not_authorized"
    assert registry.list() == []
    # Refused before any side effect: the pack never reached the workspace.
    assert not any(call[0] == "install_packs" for call in deployer.calls)


async def test_add_project_refuses_a_caller_the_registration_policy_forbids(
    make_registration_api, deployer, registry, project_registry, tmp_path
):
    """`add_project` installs packs too, so the same gate applies before setup."""
    workspace = tmp_path / "ws"
    workspace.mkdir()
    deployer.pack_pipelines["reference"] = {
        "alpha.yaml": _pack_pipeline_yaml("alpha", "artalized/reference"),
    }
    api = await make_registration_api()
    treat_as_remote_accounts(api, "test@example.com")

    async with await _connect(api) as ws:
        resp = await _add_project(ws, "P", workspace, packs=["reference"])

    assert resp["type"] == "error"
    assert resp["code"] == "not_authorized"
    assert registry.list() == []
    assert project_registry.list() == []


# ---------------------------------------------------------------------------
# REQ-FEATURE-001 AC-003/AC-004 -- install_third_party_pack endpoint
# ---------------------------------------------------------------------------


async def _install_third_party_pack(ws, project_id: str, **fields) -> dict:
    return await _send_recv(
        ws, {"type": "install_third_party_pack", "project_id": project_id, **fields}
    )


async def test_install_third_party_pack_artifact_persists_and_installs(api, deployer, tmp_path):
    """AC-003: an origin+sha256 entry is persisted and the pack is installed."""
    workspace = tmp_path / "ws"
    workspace.mkdir()
    # The fake deployer's install_declared_packs ignores the real file and
    # installs whatever `declared_packs` says -- mirroring how the real
    # `artalized-engine install-packs` (no --packs) would resolve the entry
    # this call is about to write.
    deployer.declared_packs = ["widgets"]

    async with await _connect(api) as ws:
        added = await _add_project(ws, "P", workspace)
        resp = await _install_third_party_pack(
            ws,
            added["id"],
            name="widgets",
            origin="https://packs.example.com/widgets-1.0.0.tar.gz",
            sha256="a" * 64,
        )

    assert resp["type"] == "packs_installed", resp
    assert resp["packs_installed"] == ["widgets"]
    deps = json.loads((workspace / ".artalized" / "dependencies.json").read_text())
    assert {
        "name": "widgets",
        "origin": "https://packs.example.com/widgets-1.0.0.tar.gz",
        "sha256": "a" * 64,
    } in deps["packs"]


async def test_install_third_party_pack_git_persists_and_installs(api, deployer, tmp_path):
    """AC-003: a git+ref entry is persisted and the pack is installed."""
    workspace = tmp_path / "ws"
    workspace.mkdir()
    deployer.declared_packs = ["widgets"]
    ref = "a" * 40

    async with await _connect(api) as ws:
        added = await _add_project(ws, "P", workspace)
        resp = await _install_third_party_pack(
            ws,
            added["id"],
            name="widgets",
            git="https://git.example.com/widgets.git",
            ref=ref,
        )

    assert resp["type"] == "packs_installed", resp
    deps = json.loads((workspace / ".artalized" / "dependencies.json").read_text())
    assert {"name": "widgets", "git": "https://git.example.com/widgets.git", "ref": ref} in deps[
        "packs"
    ]


async def test_install_third_party_pack_registers_shipped_pipelines(api, deployer, tmp_path):
    workspace = tmp_path / "ws"
    workspace.mkdir()
    deployer.declared_packs = ["widgets"]
    deployer.pack_pipelines["widgets"] = {
        "alpha.yaml": _pack_pipeline_yaml("alpha", "artalized/widgets"),
    }

    async with await _connect(api) as ws:
        added = await _add_project(ws, "P", workspace)
        resp = await _install_third_party_pack(
            ws,
            added["id"],
            name="widgets",
            origin="https://packs.example.com/widgets.tar.gz",
            sha256="a" * 64,
        )

    assert resp["pipelines_registered"] == 1
    assert resp["pipeline_errors"] == []


async def test_install_third_party_pack_requires_exactly_one_origin_kind(api, tmp_path):
    workspace = tmp_path / "ws"
    workspace.mkdir()

    async with await _connect(api) as ws:
        added = await _add_project(ws, "P", workspace)
        neither = await _install_third_party_pack(ws, added["id"], name="widgets")
        both = await _install_third_party_pack(
            ws,
            added["id"],
            name="widgets",
            origin="https://packs.example.com/w.tar.gz",
            sha256="a" * 64,
            git="https://git.example.com/w.git",
            ref="a" * 40,
        )

    assert neither["type"] == "error"
    assert both["type"] == "error"
    # Nothing was declared by either malformed request.
    assert not (workspace / ".artalized" / "dependencies.json").exists()


async def test_install_third_party_pack_rejects_incomplete_artifact_fields(api, tmp_path):
    workspace = tmp_path / "ws"
    workspace.mkdir()

    async with await _connect(api) as ws:
        added = await _add_project(ws, "P", workspace)
        resp = await _install_third_party_pack(
            ws, added["id"], name="widgets", origin="https://packs.example.com/w.tar.gz"
        )

    assert resp["type"] == "error"
    assert resp["field"] == "sha256"


async def test_install_third_party_pack_rejects_incomplete_git_fields(api, tmp_path):
    workspace = tmp_path / "ws"
    workspace.mkdir()

    async with await _connect(api) as ws:
        added = await _add_project(ws, "P", workspace)
        resp = await _install_third_party_pack(
            ws, added["id"], name="widgets", git="https://git.example.com/w.git"
        )

    assert resp["type"] == "error"
    assert resp["field"] == "ref"


async def test_install_third_party_pack_writes_publisher_and_signature(api, deployer, tmp_path):
    """REQ-SECURITY-005: a signed declaration writes both keys."""
    workspace = tmp_path / "ws"
    workspace.mkdir()
    deployer.declared_packs = ["widgets"]

    async with await _connect(api) as ws:
        added = await _add_project(ws, "P", workspace)
        resp = await _install_third_party_pack(
            ws,
            added["id"],
            name="widgets",
            origin="https://packs.example.com/widgets-1.0.0.tar.gz",
            sha256="a" * 64,
            publisher="acme",
            signature="c2ln",
        )

    assert resp["type"] == "packs_installed", resp
    deps = json.loads((workspace / ".artalized" / "dependencies.json").read_text())
    entry = next(p for p in deps["packs"] if p["name"] == "widgets")
    assert entry["publisher"] == "acme"
    assert entry["signature"] == "c2ln"


async def test_install_third_party_pack_rejects_half_declared_signature(api, tmp_path):
    workspace = tmp_path / "ws"
    workspace.mkdir()

    async with await _connect(api) as ws:
        added = await _add_project(ws, "P", workspace)
        resp = await _install_third_party_pack(
            ws,
            added["id"],
            name="widgets",
            origin="https://packs.example.com/w.tar.gz",
            sha256="a" * 64,
            publisher="acme",
        )

    assert resp["type"] == "error"
    assert resp["field"] == "signature"
    deps_path = workspace / ".artalized" / "dependencies.json"
    assert not deps_path.exists() or json.loads(deps_path.read_text()).get("packs") == []


async def test_install_third_party_pack_refuses_duplicate_declaration(api, tmp_path):
    workspace = tmp_path / "ws"
    workspace.mkdir()

    async with await _connect(api) as ws:
        added = await _add_project(ws, "P", workspace)
        # Seeded after the project is created so `base_deploy` has already
        # written the rest of the `.artalized/` scaffold -- writing it first
        # would make the workspace look CORRUPT to `inspect_artalized_config`.
        (workspace / ".artalized" / "dependencies.json").write_text(
            json.dumps({"packs": ["widgets"]})
        )
        resp = await _install_third_party_pack(
            ws,
            added["id"],
            name="widgets",
            origin="https://packs.example.com/w.tar.gz",
            sha256="a" * 64,
        )

    assert resp["type"] == "error"
    assert "already declared" in resp["message"]


async def test_install_third_party_pack_unknown_project(api):
    async with await _connect(api) as ws:
        resp = await _install_third_party_pack(
            ws, "no-such-project", name="widgets", origin="https://x/y.tar.gz", sha256="a" * 64
        )

    assert resp["type"] == "error"
    assert resp["field"] == "project_id"


async def test_install_third_party_pack_deployer_error_rolls_back_declaration(
    api, deployer, tmp_path
):
    """AC-004: a failed install reports the specific reason and undeclares the pack."""
    workspace = tmp_path / "ws"
    workspace.mkdir()

    def _fail(path: Path) -> None:
        deployer.calls.append(("install_declared_packs", path))
        raise DeployerError(
            "install_declared_packs",
            "Pack 'widgets' from https://packs.example.com/w.tar.gz failed digest "
            "verification: declared sha256 aaaa..., fetched sha256 bbbb....",
        )

    try:
        async with await _connect(api) as ws:
            added = await _add_project(ws, "P", workspace)
            # Patched only after `add_project` completes -- add_project's own
            # declared-pack install pass would otherwise fail too, since both
            # verbs route through the same `install_declared_packs` call.
            original = deployer.install_declared_packs
            deployer.install_declared_packs = _fail
            resp = await _install_third_party_pack(
                ws,
                added["id"],
                name="widgets",
                origin="https://packs.example.com/w.tar.gz",
                sha256="a" * 64,
            )
    finally:
        deployer.install_declared_packs = original

    assert resp["type"] == "error"
    assert "failed digest verification" in resp["message"]
    # The speculative declaration was rolled back -- the workspace is exactly
    # as it was before the request.
    deps = json.loads((workspace / ".artalized" / "dependencies.json").read_text())
    assert deps["packs"] == []


async def test_install_third_party_pack_bad_signature_refused_and_rolled_back(
    registry,
    store,
    runner,
    project_registry,
    run_monitor,
    verifier,
    session_store,
    tmp_path,
    monkeypatch,
):
    """REQ-SECURITY-005: a real engine subprocess refuses a bad signature.

    Unlike the `FakeWorkspaceDeployer`-backed tests above, this exercises the
    genuine `artalized-engine` CLI so the actual publisher-signature
    verification path runs, not a test double that never looks at
    `publisher`/`signature` at all.
    """
    # `artalized-engine` is HTTPS-only for a real fetch in production
    # (REQ-PLATFORM-025), and no test/CI environment can serve a real,
    # browser-trusted certificate for a loopback origin -- the same
    # constraint `demo/scripts/vendor_pack_demo.py` documents. This test
    # widens the fetch allowlist the identical way that script and the
    # pipeline suite's own `local_artifact_origins` fixture do
    # (`pack_sources._ARTIFACT_URL_SCHEMES`), but from *outside* this
    # process: a tiny wrapper placed first on PATH applies the same
    # widening inside the subprocess before delegating to the real
    # `artalized-engine` entry point, so the subprocess still runs the
    # genuine engine and its genuine signature verification -- only the
    # transport allowlist is loosened, and only for this test.
    # The interpreter running this test already has `artalized_pipeline`
    # installed; a hard-coded `pipeline/.venv` does not exist in a worktree
    # that shares one repo-root venv.
    pipeline_venv_python = Path(sys.executable)
    wrapper_bin = tmp_path / "wrapper-bin"
    wrapper_bin.mkdir()
    wrapper = wrapper_bin / "artalized-engine"
    wrapper.write_text(
        "#!/bin/sh\n"
        f'exec "{pipeline_venv_python}" -c '
        '"import sys; '
        "from artalized_pipeline import pack_sources; "
        'pack_sources._ARTIFACT_URL_SCHEMES = (\\"https\\", \\"file\\"); '
        "from artalized_pipeline.cli import main; "
        'main()" "$@"\n'
    )
    wrapper.chmod(0o755)
    monkeypatch.setenv("PATH", f"{wrapper_bin}:{os.environ['PATH']}")

    from artalized_pipeline.publisher_signing import (
        generate_keypair,
        pack_statement,
        sign_statement,
    )

    artalized_root = tmp_path / "repo"
    (artalized_root / "packs").mkdir(parents=True)
    deployer = SubprocessWorkspaceDeployer(artalized_root=artalized_root)
    server = WebSocketAPI(
        registry,
        store,
        runner,
        project_registry,
        deployer,
        run_monitor,
        artalized_root=artalized_root,
        verifier=verifier,
        session_store=session_store,
    )
    await server.start(host="127.0.0.1", port=0)
    try:
        workspace = tmp_path / "ws"
        workspace.mkdir()

        pack_dir = tmp_path / "authored" / "signed-pack"
        pack_dir.mkdir(parents=True)
        (pack_dir / "manifest.json").write_text(
            json.dumps({"name": "signed-pack", "supported_artalized_version": ">=0.1.0"})
        )
        archive = tmp_path / "published" / "signed-pack.tar.gz"
        archive.parent.mkdir()
        with tarfile.open(archive, "w:gz") as tar:
            tar.add(pack_dir, arcname="signed-pack")
        digest = hashlib.sha256(archive.read_bytes()).hexdigest()
        url = archive.as_uri()

        # The trust file names publisher "acme" with one keypair; the
        # declaration is signed with a *different* keypair, so verification
        # must fail closed rather than accept an unrecognized signature.
        _, trusted_public_key = generate_keypair()
        wrong_private_key, _ = generate_keypair()
        statement = pack_statement("acme", "signed-pack", url, f"sha256:{digest}")
        bad_signature = sign_statement(wrong_private_key, statement)

        async with await _connect(server) as ws:
            added = await _add_project(ws, "P", workspace, packs=[])
            # Seeded after the project is created, matching the duplicate-
            # declaration test above: `base_deploy` must write the rest of
            # `.artalized/` first.
            (workspace / ".artalized" / "trusted-publishers.json").write_text(
                json.dumps(
                    {
                        "version": 1,
                        "require_signatures": False,
                        "publishers": {"acme": {"name": "Acme", "public_key": trusted_public_key}},
                    }
                )
            )
            resp = await _install_third_party_pack(
                ws,
                added["id"],
                name="signed-pack",
                origin=url,
                sha256=digest,
                publisher="acme",
                signature=bad_signature,
            )

        assert resp["type"] == "error", resp
        assert "signed-pack" in resp["message"]
        assert "acme" in resp["message"]
        assert "refused" in resp["message"]

        deps = json.loads((workspace / ".artalized" / "dependencies.json").read_text())
        assert deps["packs"] == []
    finally:
        await server.stop()


async def test_install_third_party_pack_refused_by_registration_policy(
    make_registration_api, deployer, registry, project_registry, tmp_path
):
    workspace = tmp_path / "ws"
    workspace.mkdir()
    project = project_registry.register("P", str(workspace), None)
    api = await make_registration_api()
    treat_as_remote_accounts(api, "test@example.com")

    async with await _connect(api) as ws:
        resp = await _install_third_party_pack(
            ws,
            project.id,
            name="widgets",
            origin="https://packs.example.com/w.tar.gz",
            sha256="a" * 64,
        )

    assert resp["type"] == "error"
    assert resp["code"] == "not_authorized"
    # Refused before any side effect: nothing was declared.
    assert not (workspace / ".artalized" / "dependencies.json").exists()


# ---------------------------------------------------------------------------
# REQ-FEATURE-001 AC-005 -- remove_pack endpoint
# ---------------------------------------------------------------------------


async def _remove_pack(ws, project_id: str, pack: str) -> dict:
    return await _send_recv(ws, {"type": "remove_pack", "project_id": project_id, "pack": pack})


def _platform_pack_source_with_pipeline(tmp_path: Path, monkeypatch, pack: str) -> Path:
    """Point the platform pack source at a fixture shipping *pack* with one pipeline."""
    pack_source = tmp_path / "platform" / "packs"
    pack_root = pack_source / pack
    (pack_root / "pipelines").mkdir(parents=True)
    (pack_root / "manifest.json").write_text(
        json.dumps({"name": pack, "description": f"The {pack} pack."})
    )
    (pack_root / "pipelines" / "alpha.yaml").write_text(
        _pack_pipeline_yaml("alpha", f"artalized/{pack}")
    )
    monkeypatch.setenv(PACK_SOURCE_ENV_VAR, str(pack_source))
    return pack_root


async def test_remove_first_party_pack_retires_its_pipelines_and_deletes_nothing(
    api, registry, tmp_path, monkeypatch
):
    """REQ-UI-123 AC-006: removing a platform pack retires its registrations only.

    The pack resolves from the platform and has no project copy, so nothing on
    disk is deleted; its pipelines leave the list, keep their records, and
    return under the same ids when the pack is installed again.
    """
    workspace = tmp_path / "ws"
    workspace.mkdir()
    pack_root = _platform_pack_source_with_pipeline(tmp_path, monkeypatch, "platformpack")
    config = _pack_config("platformpack", "alpha.yaml")

    async with await _connect(api) as ws:
        added = await _add_project(ws, "P", workspace, packs=[])
        installed = await _install_packs(ws, added["id"], ["platformpack"])
        assert installed["type"] == "packs_installed", installed
        before = await _send_recv(ws, {"type": "list_pipelines"})
        id_before = next(p["id"] for p in before["pipelines"] if p["pipeline_config"] == config)

        resp = await _remove_pack(ws, added["id"], "platformpack")
        listed_after = await _list_configs(ws)
        entry = await _find_pack_entry(ws, workspace, "platformpack")
        retired_record = registry.get(id_before)

        reinstalled = await _install_packs(ws, added["id"], ["platformpack"])
        again = await _send_recv(ws, {"type": "list_pipelines"})

    assert resp == {"type": "pack_removed", "project_id": added["id"], "pack": "platformpack"}
    assert config not in listed_after
    assert retired_record.retired is True
    assert entry["pipelines_registered"] == 0
    assert entry["state"] == "unregistered"
    assert (pack_root / "manifest.json").is_file()
    assert (pack_root / "pipelines" / "alpha.yaml").is_file()
    assert reinstalled["type"] == "packs_installed", reinstalled
    id_after = next(p["id"] for p in again["pipelines"] if p["pipeline_config"] == config)
    assert id_after == id_before


async def test_remove_pack_never_answers_pack_is_first_party_or_pack_in_use(
    api, tmp_path, monkeypatch
):
    workspace = tmp_path / "ws"
    workspace.mkdir()
    _platform_pack_source_with_pipeline(tmp_path, monkeypatch, "platformpack")

    async with await _connect(api) as ws:
        added = await _add_project(ws, "P", workspace, packs=[])
        await _install_packs(ws, added["id"], ["platformpack"])
        resp = await _remove_pack(ws, added["id"], "platformpack")

    assert resp["type"] == "pack_removed"
    assert resp.get("code") not in ("pack_is_first_party", "pack_in_use")


async def test_remove_first_party_pack_stops_its_schedules(
    registry,
    store,
    runner,
    project_registry,
    run_monitor,
    deployer,
    verifier,
    session_store,
    tmp_path,
    monkeypatch,
):
    """Retiring a registration stops its cron, so a removed pack never keeps firing."""
    unregistered: list[str] = []
    server = WebSocketAPI(
        registry,
        store,
        runner,
        project_registry,
        deployer,
        run_monitor,
        artalized_root=tmp_path,
        verifier=verifier,
        session_store=session_store,
        on_unregister_schedule=unregistered.append,
    )
    await server.start(host="127.0.0.1", port=0)
    try:
        workspace = tmp_path / "ws"
        workspace.mkdir()
        _platform_pack_source_with_pipeline(tmp_path, monkeypatch, "platformpack")
        config = _pack_config("platformpack", "alpha.yaml")
        async with await _connect(server) as ws:
            added = await _add_project(ws, "P", workspace, packs=[])
            await _install_packs(ws, added["id"], ["platformpack"])
            record_id = next(
                record.id
                for record in registry.list_by_workspace(str(workspace))
                if record.pipeline_config == config
            )
            unregistered.clear()
            resp = await _remove_pack(ws, added["id"], "platformpack")
        assert resp["type"] == "pack_removed", resp
        assert unregistered == [record_id]
    finally:
        await server.stop()


async def test_remove_pack_deletes_directory_and_dependencies_entry(api, deployer, tmp_path):
    workspace = tmp_path / "ws"
    workspace.mkdir()

    async with await _connect(api) as ws:
        added = await _add_project(ws, "P", workspace, packs=["reference"])
        (workspace / ".artalized" / "dependencies.json").write_text(
            json.dumps({"packs": ["reference"]})
        )
        resp = await _remove_pack(ws, added["id"], "reference")

    assert resp == {"type": "pack_removed", "project_id": added["id"], "pack": "reference"}
    assert not (workspace / ".artalized" / "packs" / "reference").exists()
    deps = json.loads((workspace / ".artalized" / "dependencies.json").read_text())
    assert deps["packs"] == []


async def test_remove_pack_with_no_dependencies_file_is_still_removed(api, deployer, tmp_path):
    """A bundled pack installed by name alone need not be declared to be removable."""
    workspace = tmp_path / "ws"
    workspace.mkdir()

    async with await _connect(api) as ws:
        added = await _add_project(ws, "P", workspace, packs=["reference"])
        resp = await _remove_pack(ws, added["id"], "reference")

    assert resp["type"] == "pack_removed"
    assert not (workspace / ".artalized" / "packs" / "reference").exists()


async def test_remove_third_party_pack_retires_its_pipelines_then_deletes_it(
    api, deployer, registry, tmp_path
):
    """REQ-UI-123 AC-006: a registered pipeline no longer blocks removal.

    The pipelines are retired (records kept), the pack directory is deleted, and
    installing the pack again restores the same pipeline ids.
    """
    workspace = tmp_path / "ws"
    workspace.mkdir()
    deployer.pack_pipelines["reference"] = {
        "alpha.yaml": _pack_pipeline_yaml("alpha", "artalized/reference"),
        "beta.yaml": _pack_pipeline_yaml("beta", "artalized/reference"),
    }

    async with await _connect(api) as ws:
        added = await _add_project(ws, "P", workspace, packs=["reference"])
        before = await _send_recv(ws, {"type": "list_pipelines"})
        ids_before = {p["pipeline_config"]: p["id"] for p in before["pipelines"]}
        resp = await _remove_pack(ws, added["id"], "reference")
        configs_after_removal = await _list_configs(ws)
        retired = {
            config: registry.get(record_id).retired for config, record_id in ids_before.items()
        }

        await _install_packs(ws, added["id"], ["reference"])
        after = await _send_recv(ws, {"type": "list_pipelines"})
        ids_after = {p["pipeline_config"]: p["id"] for p in after["pipelines"]}

    assert resp == {"type": "pack_removed", "project_id": added["id"], "pack": "reference"}
    assert set(ids_before) == {
        _pack_config("reference", "alpha.yaml"),
        _pack_config("reference", "beta.yaml"),
    }
    assert configs_after_removal == set()
    assert retired == {config: True for config in ids_before}
    assert ids_after == ids_before


async def test_remove_pack_not_installed(api, tmp_path):
    workspace = tmp_path / "ws"
    workspace.mkdir()

    async with await _connect(api) as ws:
        added = await _add_project(ws, "P", workspace)
        resp = await _remove_pack(ws, added["id"], "no-such-pack")

    assert resp["type"] == "error"
    assert resp["code"] == "pack_not_installed"


async def test_remove_pack_unknown_project(api):
    async with await _connect(api) as ws:
        resp = await _remove_pack(ws, "no-such-project", "reference")

    assert resp["type"] == "error"
    assert resp["field"] == "project_id"


async def test_remove_pack_missing_pack_field(api, tmp_path):
    workspace = tmp_path / "ws"
    workspace.mkdir()

    async with await _connect(api) as ws:
        added = await _add_project(ws, "P", workspace)
        resp = await _send_recv(ws, {"type": "remove_pack", "project_id": added["id"]})

    assert resp["type"] == "error"
    assert resp["field"] == "pack"


async def test_remove_pack_absolute_path_rejected(api, tmp_path):
    """AC-005 security: an absolute 'pack' must not let rmtree escape the workspace.

    An absolute path contains a '/' separator, so the bare-name check now
    refuses it as an invalid pack name before the value is ever spliced into
    ``.artalized/packs/{pack}`` -- containment is enforced at the name, not
    just at the resolved path.
    """
    workspace = tmp_path / "ws"
    workspace.mkdir()
    outside = tmp_path / "etc"
    outside.mkdir()
    (outside / "passwd").write_text("root:x:0:0")

    async with await _connect(api) as ws:
        added = await _add_project(ws, "P", workspace)
        resp = await _remove_pack(ws, added["id"], str(outside))

    assert resp["type"] == "error"
    assert resp["code"] == "invalid_pack_name"
    assert resp["field"] == "pack"
    # Nothing outside the workspace was touched.
    assert outside.is_dir()
    assert (outside / "passwd").exists()


async def test_remove_pack_dotdot_traversal_rejected(api, tmp_path):
    """AC-005 security: a '../' traversal in 'pack' must not escape the workspace.

    ``../../../outside`` contains '/' separators, so it is refused by the
    bare-name check before ``_resolve_within_workspace`` is ever reached.
    """
    workspace = tmp_path / "ws"
    workspace.mkdir()
    outside = tmp_path / "outside"
    outside.mkdir()
    (outside / "marker.txt").write_text("do not delete")

    async with await _connect(api) as ws:
        added = await _add_project(ws, "P", workspace)
        resp = await _remove_pack(ws, added["id"], "../../../outside")

    assert resp["type"] == "error"
    assert resp["code"] == "invalid_pack_name"
    assert resp["field"] == "pack"
    # Nothing outside the workspace was touched.
    assert outside.is_dir()
    assert (outside / "marker.txt").exists()


async def test_remove_pack_dotdot_alone_rejected(api, deployer, tmp_path):
    """bug-002: 'pack=".."' resolves within the workspace to '.artalized' itself.

    ``_resolve_within_workspace`` only asserts the target is inside the
    workspace root -- ``.artalized/packs/..`` satisfies that while resolving
    to ``.artalized``, which `shutil.rmtree` would then delete wholesale
    (every installed pack plus ``dependencies.json``). The bare-name check
    must refuse this before any resolution happens.
    """
    workspace = tmp_path / "ws"
    workspace.mkdir()

    async with await _connect(api) as ws:
        added = await _add_project(ws, "P", workspace, packs=["reference"])
        resp = await _remove_pack(ws, added["id"], "..")

    assert resp["type"] == "error"
    assert resp["code"] == "invalid_pack_name"
    assert resp["field"] == "pack"
    # The whole `.artalized` config directory survived untouched.
    assert (workspace / ".artalized").is_dir()
    assert (workspace / ".artalized" / "packs" / "reference").is_dir()


async def test_remove_pack_dot_alone_rejected(api, deployer, tmp_path):
    """bug-002: 'pack="."' resolves within the workspace to 'packs' itself.

    ``.artalized/packs/.`` resolves to ``.artalized/packs``, which passes
    workspace containment and would let `shutil.rmtree` wipe every installed
    pack at once. The bare-name check must refuse this before any resolution
    happens.
    """
    workspace = tmp_path / "ws"
    workspace.mkdir()

    async with await _connect(api) as ws:
        added = await _add_project(ws, "P", workspace, packs=["reference"])
        resp = await _remove_pack(ws, added["id"], ".")

    assert resp["type"] == "error"
    assert resp["code"] == "invalid_pack_name"
    assert resp["field"] == "pack"
    # Every installed pack under `packs/` survived untouched.
    assert (workspace / ".artalized" / "packs" / "reference").is_dir()


async def test_remove_pack_empty_string_rejected(api, tmp_path):
    """'pack=""' is refused as a missing field, never reaching path resolution."""
    workspace = tmp_path / "ws"
    workspace.mkdir()

    async with await _connect(api) as ws:
        added = await _add_project(ws, "P", workspace)
        resp = await _remove_pack(ws, added["id"], "")

    assert resp["type"] == "error"
    assert resp["field"] == "pack"


async def test_remove_pack_after_retirement_no_longer_blocks(api, deployer, tmp_path):
    """A retired registration (pack no longer ships it) does not count as a reference."""
    workspace = tmp_path / "ws"
    workspace.mkdir()
    deployer.pack_pipelines["reference"] = {
        "alpha.yaml": _pack_pipeline_yaml("alpha", "artalized/reference"),
    }

    async with await _connect(api) as ws:
        added = await _add_project(ws, "P", workspace, packs=["reference"])
        # The next install of the same pack drops the only shipped pipeline,
        # retiring its registration.
        deployer.pack_pipelines["reference"] = {}
        await _install_packs(ws, added["id"], ["reference"])
        resp = await _remove_pack(ws, added["id"], "reference")

    assert resp["type"] == "pack_removed"


async def test_remove_pack_refused_by_registration_policy(
    make_registration_api, deployer, registry, project_registry, tmp_path
):
    workspace = tmp_path / "ws"
    workspace.mkdir()
    deployer.pack_pipelines["reference"] = {}
    deployer._deploy(workspace, ["reference"])
    project = project_registry.register("P", str(workspace), None)
    api = await make_registration_api()
    treat_as_remote_accounts(api, "test@example.com")

    async with await _connect(api) as ws:
        resp = await _remove_pack(ws, project.id, "reference")

    assert resp["type"] == "error"
    assert resp["code"] == "not_authorized"
    # Refused before any side effect: the pack is still on disk.
    assert (workspace / ".artalized" / "packs" / "reference").is_dir()
    assert deployer.calls == []


# ---------------------------------------------------------------------------
# REQ-PLATFORM-031: every read of a registration row resolves through the
# platform layer, not just the ones the install path happens to touch
# ---------------------------------------------------------------------------


def _ship_platform_pack(tmp_path: Path, monkeypatch, pack: str, files: dict[str, str]) -> Path:
    """Publish a fake first-party pack and point resolution at it.

    `files` maps a pack-relative path to its content, so one helper serves a
    pipeline, a contract and a binding profile without three fixtures.
    """
    pack_source = tmp_path / "platform" / "packs"
    for relative, content in files.items():
        target = pack_source / pack / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(content)
    monkeypatch.setenv(PACK_SOURCE_ENV_VAR, str(pack_source))
    return pack_source


async def test_list_pipelines_reports_pack_and_invocability_of_a_platform_pipeline(
    api, tmp_path, monkeypatch
):
    """The pack badge and the Run button both hang off the YAML, which is not local."""
    workspace = tmp_path / "ws"
    workspace.mkdir()
    _ship_platform_pack(
        tmp_path,
        monkeypatch,
        "reference",
        {
            "pipelines/example.yaml": (
                "pipeline:\n"
                "  id: example\n"
                "  pack: artalized/reference\n"
                "  user_invocable: false\n"
                "  nodes: {}\n"
            )
        },
    )
    config = "reference:pipelines/example.yaml"

    async with await _connect(api) as ws:
        await _send_recv(
            ws,
            {
                "type": "register_pipeline",
                "workspace": str(workspace),
                "pipeline_config": config,
            },
        )
        resp = await _send_recv(ws, {"type": "list_pipelines"})

    assert not (workspace / ".artalized" / "packs").exists()
    listed = resp["pipelines"][0]
    assert listed["pack"] == "artalized/reference"
    assert listed["user_invocable"] is False


async def test_register_pipeline_snapshots_the_dag_of_a_platform_pipeline(
    api, tmp_path, monkeypatch
):
    """A directly-registered pack address must not produce a degraded record."""
    workspace = tmp_path / "ws"
    workspace.mkdir()
    _ship_platform_pack(
        tmp_path,
        monkeypatch,
        "reference",
        {
            "pipelines/graph.yaml": (
                "pipeline:\n"
                "  id: graph\n"
                "  nodes:\n"
                "    first:\n"
                "      type: script\n"
                "      script: echo hi\n"
                "      next: [second]\n"
                "    second:\n"
                "      type: script\n"
                "      script: echo bye\n"
            )
        },
    )

    async with await _connect(api) as ws:
        reg = await _send_recv(
            ws,
            {
                "type": "register_pipeline",
                "workspace": str(workspace),
                "pipeline_config": "reference:pipelines/graph.yaml",
            },
        )

    snapshot = api._run_monitor.latest_snapshot_for_pipeline(reg["pipeline_id"])
    assert sorted(node["id"] for node in snapshot["nodes"]) == ["first", "second"]


async def test_pipeline_read_opens_a_platform_resolved_pipeline(api, tmp_path, monkeypatch):
    """Tapping a first-party pack pipeline opens the editor, not an error."""
    workspace = tmp_path / "ws"
    workspace.mkdir()
    body = "pipeline:\n  id: example\n  nodes: {}\n"
    _ship_platform_pack(tmp_path, monkeypatch, "reference", {"pipelines/example.yaml": body})

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "pipeline.read",
                "workspace": str(workspace),
                "pipeline_config": "reference:pipelines/example.yaml",
            },
        )

    assert resp["type"] == "pipeline.read_ok"
    assert resp["yaml"] == body


async def test_pipeline_write_refuses_a_platform_resolved_pipeline(api, tmp_path, monkeypatch):
    """Read-then-save must not re-create the pack copy the next install prunes."""
    workspace = tmp_path / "ws"
    workspace.mkdir()
    body = "pipeline:\n  id: example\n  nodes: {}\n"
    config = "reference:pipelines/example.yaml"
    pack_source = _ship_platform_pack(
        tmp_path, monkeypatch, "reference", {"pipelines/example.yaml": body}
    )

    async with await _connect(api) as ws:
        read = await _send_recv(
            ws,
            {
                "type": "pipeline.read",
                "workspace": str(workspace),
                "pipeline_config": config,
            },
        )
        write = await _send_recv(
            ws,
            {
                "type": "pipeline.write",
                "workspace": str(workspace),
                "pipeline_config": config,
                "yaml": "pipeline:\n  id: example\n  nodes:\n    added:\n      type: script\n",
            },
        )

    assert read["type"] == "pipeline.read_ok"
    assert write["type"] == "pipeline.write_error"
    assert write["code"] == "pack_is_first_party"
    assert "reference" in write["message"]
    # Nothing was written into the namespace the prune deletes, and the pack the
    # platform ships is untouched.
    assert not (workspace / ".artalized" / "packs").exists()
    assert (pack_source / "reference" / "pipelines" / "example.yaml").read_text() == body


async def test_pipeline_write_still_saves_a_workspace_owned_pipeline(api, tmp_path, monkeypatch):
    """The refusal is scoped to the pack namespace, not to every write."""
    workspace = tmp_path / "ws"
    workspace.mkdir()
    _ship_platform_pack(
        tmp_path, monkeypatch, "reference", {"pipelines/example.yaml": "pipeline: {}\n"}
    )
    body = "pipeline:\n  id: mine\n  nodes: {}\n"

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "pipeline.write",
                "workspace": str(workspace),
                "pipeline_config": ".artalized/pipelines/mine.yaml",
                "yaml": body,
            },
        )

    assert resp["type"] == "pipeline.write_ok"
    assert (workspace / ".artalized" / "pipelines" / "mine.yaml").read_text() == body


@pytest.mark.parametrize("spelling", ["traversal", "absolute"])
async def test_pipeline_write_by_path_lands_in_the_authored_namespace(
    api, tmp_path, monkeypatch, spelling
):
    """REQ-PLATFORM-036: a workspace-relative spelling is no longer a pack address.

    Before the authored/fetched split, `.artalized/packs/<pack>/...` was a
    single directory an install purged wholesale, so a path-shaped disguise of
    a first-party pack's location had to be refused the same as the canonical
    address -- writing there would have been silently destroyed by the next
    install. Now `.artalized/packs/` is the authored namespace the workspace
    owns outright, so writing to it by a plain path is a legitimate per-file
    override (module docstring, `pack_resolution.py`): only the *canonical*
    pack address (`reference:pipelines/...`) still resolves to the platform
    file and is refused for a first-party pack (see
    `test_pipeline_write_refuses_a_platform_resolved_pipeline`). Containment
    still holds for both spellings -- the resolved file sits inside the
    workspace -- `_resolve_within_workspace` is unrelated to this change.
    """
    workspace = tmp_path / "ws"
    workspace.mkdir()
    body = "pipeline:\n  id: example\n  nodes: {}\n"
    pack_source = _ship_platform_pack(
        tmp_path, monkeypatch, "reference", {"pipelines/example.yaml": body}
    )
    pack_relative = ".artalized/packs/reference/pipelines/example.yaml"
    config = {
        "traversal": ".artalized/pipelines/../packs/reference/pipelines/example.yaml",
        "absolute": str(workspace / pack_relative),
    }[spelling]
    override_body = "pipeline:\n  id: example\n  nodes:\n    added:\n      type: script\n"

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "pipeline.write",
                "workspace": str(workspace),
                "pipeline_config": config,
                "yaml": override_body,
            },
        )

    assert resp["type"] == "pipeline.write_ok"
    assert (workspace / pack_relative).read_text() == override_body
    # The platform's own first-party copy is untouched by the override.
    assert (pack_source / "reference" / "pipelines" / "example.yaml").read_text() == body


async def test_pipeline_write_refuses_a_first_party_address_through_a_symlink(
    api, tmp_path, monkeypatch
):
    """A symlinked pack namespace is still the pack namespace.

    `Path.resolve()` follows symlinks, so with `.artalized` pointing at another
    in-workspace directory the resolved address no longer starts with
    `.artalized/packs` -- yet the write lands in the pack namespace all the
    same, and the next install's `rmtree` walks the symlink and destroys the
    edit. Only checking the raw request string too keeps the refusal covering
    this spelling.
    """
    workspace = tmp_path / "ws"
    workspace.mkdir()
    real_config = workspace / "config"
    real_config.mkdir()
    (workspace / ".artalized").symlink_to(real_config)
    body = "pipeline:\n  id: example\n  nodes: {}\n"
    pack_source = _ship_platform_pack(
        tmp_path, monkeypatch, "reference", {"pipelines/example.yaml": body}
    )
    config = "reference:pipelines/example.yaml"

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "pipeline.write",
                "workspace": str(workspace),
                "pipeline_config": config,
                "yaml": "pipeline:\n  id: example\n  nodes:\n    added:\n      type: script\n",
            },
        )

    assert resp["type"] == "pipeline.write_error"
    assert resp["code"] == "pack_is_first_party"
    assert "reference" in resp["message"]
    # Nothing reached the symlink target, so the next prune has nothing of the
    # operator's to delete, and the platform's own copy is untouched.
    assert not (real_config / "packs").exists()
    assert (pack_source / "reference" / "pipelines" / "example.yaml").read_text() == body


async def test_pipeline_write_still_saves_a_third_party_packs_pipeline(api, tmp_path, monkeypatch):
    """The refusal is scoped to first-party packs, not to the pack namespace.

    A third-party pack is installed into `.artalized/packs/`, so its pipeline
    is the workspace's own file and stays editable -- the one address shape
    that tells the two halves of the guard apart.
    """
    workspace = tmp_path / "ws"
    workspace.mkdir()
    _ship_platform_pack(
        tmp_path, monkeypatch, "reference", {"pipelines/example.yaml": "pipeline: {}\n"}
    )
    installed = workspace / ".artalized" / "packs" / "community" / "pipelines"
    installed.mkdir(parents=True)
    (installed / "theirs.yaml").write_text("pipeline:\n  id: theirs\n  nodes: {}\n")
    body = "pipeline:\n  id: theirs\n  nodes:\n    added:\n      type: script\n"

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "pipeline.write",
                "workspace": str(workspace),
                "pipeline_config": ".artalized/packs/community/pipelines/theirs.yaml",
                "yaml": body,
            },
        )

    assert resp["type"] == "pipeline.write_ok"
    assert (installed / "theirs.yaml").read_text() == body


async def test_pipeline_read_still_refuses_an_escaping_path(api, tmp_path, monkeypatch):
    """The platform fallback must not become a way out of the workspace."""
    workspace = tmp_path / "ws"
    workspace.mkdir()
    _ship_platform_pack(
        tmp_path, monkeypatch, "reference", {"pipelines/example.yaml": "pipeline: {}\n"}
    )

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "pipeline.read",
                "workspace": str(workspace),
                "pipeline_config": "../escape.yaml",
            },
        )

    assert resp["type"] == "error"


async def test_bindings_list_offers_a_platform_packs_profiles(api, tmp_path, monkeypatch):
    """A profile the engine would accept must be one the picker offers."""
    workspace = tmp_path / "ws"
    workspace.mkdir()
    _ship_platform_pack(
        tmp_path,
        monkeypatch,
        "reference",
        {
            "pipelines/example.yaml": "pipeline:\n  id: example\n  nodes: {}\n",
            "bindings/example.default.binding.yaml": "binding: {}\n",
            "bindings/example.mock.binding.yaml": "binding: {}\n",
        },
    )

    async with await _connect(api) as ws:
        reg = await _send_recv(
            ws,
            {
                "type": "register_pipeline",
                "workspace": str(workspace),
                "pipeline_config": "reference:pipelines/example.yaml",
            },
        )
        resp = await _send_recv(
            ws,
            {
                "type": "pipeline.bindings.list",
                "pipeline_id": reg["pipeline_id"],
            },
        )

    assert resp["profiles"] == ["default", "mock"]


async def test_list_contracts_includes_a_platform_packs_contracts(api, tmp_path, monkeypatch):
    """The picker must offer every contract a `contract:` field can resolve.

    REQ-PLATFORM-046: a first-party pack's own contract is listed
    pack-qualified (`<pack>:<name>`), not by bare file stem -- a bare
    `contract:` field resolves against the *declaring pipeline's own pack*,
    not against every first-party pack, so the picker must offer the
    qualified address a node can actually use to reference it explicitly.
    """
    workspace = tmp_path / "ws"
    _deploy_fake_contract(workspace, "local", "Workspace only.")
    _ship_platform_pack(
        tmp_path,
        monkeypatch,
        "reference",
        {"contracts/example-greet.json": json.dumps({"description": "Greets."})},
    )

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "list_contracts",
                "workspace": str(workspace),
            },
        )

    assert resp["contracts"] == [
        {"name": "local", "description": "Workspace only."},
        {"name": "reference:example-greet", "description": "Greets."},
    ]


# ---------------------------------------------------------------------------
# REQ-PIPELINE-076: per-node usage broadcast over node_run_state_changed
# ---------------------------------------------------------------------------


async def _recv_until_node_run(
    ws, node_run_id: str, timeout: float = 2.0, status: str | None = None
) -> dict:
    """Like `_recv_until`, but also filters on `node_run_id` for a run with
    more than one node whose `node_run_state_changed` frames may interleave.

    With `status`, a frame for the same node run in another status -- a
    poll-loop push of the row's state before the emitter under test ran --
    is skipped too."""
    while True:
        frame = json.loads(await asyncio.wait_for(ws.recv(), timeout=timeout))
        if (
            frame.get("type") == "node_run_state_changed"
            and frame.get("node_run_id") == node_run_id
            and (status is None or frame.get("status") == status)
        ):
            return frame


@pytest.mark.usefixtures("manual_state_poll")
async def test_running_node_usage_growth_triggers_repeated_broadcast(
    api, run_monitor, store, project_registry, registry, tmp_path
):
    """AC-004: a usage-only change on a still-`running` node must still
    re-broadcast `node_run_state_changed` -- the poll loop's dedup cache must
    not key on `status` alone, or a live-accumulating node would never
    re-announce its growing usage to an already-subscribed client."""
    ws_dir = tmp_path / "ws-usage-growth"
    ws_dir.mkdir()
    project = project_registry.register("usage-growth-proj", str(ws_dir))
    pipeline = registry.register(str(ws_dir), "pipeline.yaml")
    seeded = _seed_run_data(store._db_path, pipeline.id, project.id)
    run_id = seeded["run_id"]

    conn = sqlite3.connect(store._db_path)
    conn.execute(
        "INSERT INTO node_runs (id, run_id, node_id, status, start_timestamp) "
        "VALUES ('nr-usage-1', ?, 'agent', 'running', '2026-04-01T00:00:02Z')",
        (run_id,),
    )
    conn.execute(
        "INSERT INTO node_run_usage (id, run_id, node_run_id, node_id, "
        "attempt_number, invocation_kind, outcome_status, usage_reported, "
        "usage_input_tokens, usage_output_tokens, created_at) "
        "VALUES ('nru-usage-1', ?, 'nr-usage-1', 'agent', 1, 'agent_node', "
        "'success', 1, 5, 3, '2026-04-01T00:00:02Z')",
        (run_id,),
    )
    conn.commit()
    conn.close()

    async with await _connect(api) as ws:
        await _send_recv(
            ws,
            {
                "type": "runs.subscribe",
                "scope": "run",
                "scope_id": run_id,
            },
        )
        # Drain the replay frames (run_state_changed + one node_run_state_changed
        # per existing node run).
        _ = json.loads(await asyncio.wait_for(ws.recv(), timeout=2.0))
        _ = json.loads(await asyncio.wait_for(ws.recv(), timeout=2.0))
        _ = json.loads(await asyncio.wait_for(ws.recv(), timeout=2.0))

        await api._check_run_state_changes()
        # First poll cycle: the node run's status/usage are new to the poll
        # loop's own dedup cache (the replay never writes it), so it
        # broadcasts once here regardless of usage. The pre-seeded `nr-1`
        # (completed at DB-insert time) may also re-broadcast on this same
        # cycle, so filter on `node_run_id` rather than assuming order.
        first_push = await _recv_until_node_run(ws, "nr-usage-1")
        assert first_push["usage"]["input_tokens"] == 5
        assert first_push["usage"]["output_tokens"] == 3

        # Usage grows while status stays "running" -- no status transition at
        # all. The ledger is append-only, so growth is a second invocation
        # attempt, not an UPDATE of the first row; its cumulative total (5+15,
        # 3+9) is what the poll loop must observe as the node's new usage.
        conn = sqlite3.connect(store._db_path)
        conn.execute(
            "INSERT INTO node_run_usage (id, run_id, node_run_id, node_id, "
            "attempt_number, invocation_kind, outcome_status, usage_reported, "
            "usage_input_tokens, usage_output_tokens, created_at) "
            "VALUES ('nru-usage-2', ?, 'nr-usage-1', 'agent', 2, 'agent_node', "
            "'success', 1, 15, 9, '2026-04-01T00:00:03Z')",
            (run_id,),
        )
        conn.commit()
        conn.close()

        await api._check_run_state_changes()
        second_push = await _recv_until_node_run(ws, "nr-usage-1")

    assert second_push["node_run_id"] == "nr-usage-1"
    assert second_push["status"] == "running"
    assert second_push["usage"]["input_tokens"] == 20
    assert second_push["usage"]["output_tokens"] == 12


# -- runs.usage / runs.interactions (REQ-PIPELINE-090) -------------------------


def _seed_token_ledger(db_path: Path, run_id: str) -> None:
    """Seed a three-invocation ledger over two models plus plan's turn timeline."""
    import sqlite3 as _sqlite3

    conn = _sqlite3.connect(db_path)
    conn.execute("PRAGMA foreign_keys = OFF")
    nodes = [
        {"id": "plan", "type": "agent"},
        {"id": "review", "type": "agent", "config": {"context": "shared"}},
        {"id": "polish", "type": "agent", "config": {"context": "fork"}},
    ]
    conn.execute(
        "UPDATE dag_snapshots SET nodes = ? WHERE id = 'snap-seed-1'", (json.dumps(nodes),)
    )
    for node_run_id, node_id, start in (
        ("nr-plan", "plan", "02"),
        ("nr-review", "review", "03"),
        ("nr-polish", "polish", "04"),
    ):
        conn.execute(
            "INSERT INTO node_runs (id, run_id, node_id, status, start_timestamp) "
            "VALUES (?, ?, ?, 'completed', ?)",
            (node_run_id, run_id, node_id, f"2026-04-01T00:00:{start}Z"),
        )
    ledger = (
        ("u1", "nr-plan", "plan", "claude-sonnet-5", 10, 200, 9000, 0, "02"),
        ("u2", "nr-review", "review", "claude-haiku-5", 4, 80, 100, 0, "03"),
        ("u3", "nr-polish", "polish", "claude-haiku-5", 3, 60, 0, 700, "04"),
    )
    for usage_id, node_run_id, node_id, model, inp, out, write, read, sec in ledger:
        conn.execute(
            "INSERT INTO node_run_usage (id, run_id, node_run_id, node_id, "
            "attempt_number, invocation_kind, outcome_status, usage_reported, "
            "usage_input_tokens, usage_output_tokens, usage_cache_creation_tokens, "
            "usage_cache_read_tokens, reported_cost, served_model, created_at) "
            "VALUES (?, ?, ?, ?, 1, 'agent_node', 'success', 1, ?, ?, ?, ?, 0.5, ?, ?)",
            (
                usage_id,
                run_id,
                node_run_id,
                node_id,
                inp,
                out,
                write,
                read,
                model,
                f"2026-04-01T00:00:{sec}Z",
            ),
        )
    turns = (
        (0, "human_prompt", "node_prompt", None, 0, 9000, 10, 50),
        (1, "tool_round_trip", None, "mcp__ws__read_file", 9000, 0, 2, 150),
    )
    for index, kind, source, tool, read, write, inp, out in turns:
        conn.execute(
            "INSERT INTO node_run_turns (id, run_id, node_run_id, node_id, "
            "attempt_number, turn_index, turn_kind, prompt_source, tool_name, "
            "cache_read_tokens, cache_write_tokens, input_tokens, output_tokens, "
            "created_at) VALUES (?, ?, 'nr-plan', 'plan', 1, ?, ?, ?, ?, ?, ?, ?, ?, "
            "'2026-04-01T00:00:02Z')",
            (f"t{index}", run_id, index, kind, source, tool, read, write, inp, out),
        )
    conn.commit()
    conn.close()


async def _seeded_usage_project(store, project_registry, registry, tmp_path, name):
    ws_dir = tmp_path / name
    ws_dir.mkdir()
    project = project_registry.register(name, str(ws_dir))
    pipeline = registry.register(str(ws_dir), "pipeline.yaml")
    seeded = _seed_run_data(store._db_path, pipeline.id, project.id)
    _seed_token_ledger(store._db_path, seeded["run_id"])
    return project, seeded["run_id"]


async def test_runs_usage_returns_ledger_in_order_with_cache_status(
    api, run_monitor, store, project_registry, registry, tmp_path
):
    project, run_id = await _seeded_usage_project(
        store, project_registry, registry, tmp_path, "ws-usage"
    )
    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws, {"type": "runs.usage", "run_id": run_id, "project_id": project.id}
        )

    assert resp["type"] == "run_usage"
    assert [(i["node_id"], i["served_model"], i["cache_status"]) for i in resp["invocations"]] == [
        ("plan", "claude-sonnet-5", "cold_start_expected"),
        ("review", "claude-haiku-5", "miss"),
        ("polish", "claude-haiku-5", "hit"),
    ]
    first = resp["invocations"][0]
    assert first == {
        "node_id": "plan",
        "item_key": None,
        "attempt": 1,
        "served_model": "claude-sonnet-5",
        "input_tokens": 10,
        "output_tokens": 200,
        "cache_write_tokens": 9000,
        "cache_read_tokens": 0,
        "cache_status": "cold_start_expected",
    }
    # Token-only: no cost field anywhere in the message.
    assert "reported_cost" not in json.dumps(resp)
    assert "cost" not in json.dumps(resp)


async def test_node_history_list_detail_and_storage_messages(
    api, run_monitor, store, project_registry, registry, tmp_path
):
    """REQ-SERVER-039 AC-002/AC-003/AC-006: the three node_history.* messages."""
    import sqlite3 as _sqlite3

    project, run_id = await _seeded_usage_project(
        store, project_registry, registry, tmp_path, "ws-node-history"
    )
    conn = _sqlite3.connect(store._db_path)
    conn.execute(
        "UPDATE node_runs SET node_identity = 'pack:pipe/plan', definition_hash = 'h1' "
        "WHERE id = 'nr-plan'"
    )
    conn.commit()
    conn.close()
    async with await _connect(api) as ws:
        listing = await _send_recv(
            ws,
            {
                "type": "node_history.list",
                "project_id": project.id,
                "identity": "pack:pipe/plan",
                "filters": {"definition_hash": "h1"},
            },
        )
        detail = await _send_recv(
            ws,
            {"type": "node_history.get", "project_id": project.id, "node_run_id": "nr-plan"},
        )
        storage = await _send_recv(ws, {"type": "node_history.storage", "project_id": project.id})
        bad = await _send_recv(
            ws,
            {
                "type": "node_history.list",
                "project_id": project.id,
                "identity": "pack:pipe/plan",
                "filters": {"nope": 1},
            },
        )

    assert listing["type"] == "node_history"
    assert [e["node_run_id"] for e in listing["executions"]] == ["nr-plan"]
    assert detail["type"] == "node_history_execution"
    assert [t["turn_index"] for t in detail["turns"]] == [0, 1]
    assert storage["type"] == "node_history_storage"
    assert storage["cap_bytes"] > 0 and storage["current_bytes"] > 0
    assert bad["code"] == "invalid_request"


async def test_node_analytics_messages(
    api, run_monitor, store, project_registry, registry, tmp_path
):
    """REQ-UI-112 AC-005: the three analytics messages round-trip over the WebSocket API."""
    import sqlite3 as _sqlite3

    project, run_id = await _seeded_usage_project(
        store, project_registry, registry, tmp_path, "ws-node-analytics"
    )
    conn = _sqlite3.connect(store._db_path)
    conn.execute(
        "UPDATE node_runs SET node_identity = 'pack:pipe/plan', definition_hash = 'h1' "
        "WHERE id = 'nr-plan'"
    )
    pipeline_id = conn.execute("SELECT pipeline_id FROM runs WHERE id = ?", (run_id,)).fetchone()[0]
    conn.row_factory = _sqlite3.Row
    second_execution = dict(conn.execute("SELECT * FROM node_runs WHERE id = 'nr-plan'").fetchone())
    second_execution.update(id="nr-plan-b", definition_hash="h2", status="failed")
    conn.execute(
        f"INSERT INTO node_runs ({', '.join(second_execution)}) "
        f"VALUES ({', '.join('?' for _ in second_execution)})",
        tuple(second_execution.values()),
    )
    conn.commit()
    conn.close()
    async with await _connect(api) as ws:
        analytics = await _send_recv(
            ws,
            {
                "type": "node_history.analytics",
                "project_id": project.id,
                "identity": "pack:pipe/plan",
            },
        )
        filtered = await _send_recv(
            ws,
            {
                "type": "node_history.analytics",
                "project_id": project.id,
                "identity": "pack:pipe/plan",
                "filters": {"definition_hash": "h2"},
            },
        )
        bad_filters = await _send_recv(
            ws,
            {
                "type": "node_history.analytics",
                "project_id": project.id,
                "identity": "pack:pipe/plan",
                "filters": ["not", "an", "object"],
            },
        )
        comparison_success = await _send_recv(
            ws,
            {
                "type": "node_history.compare",
                "project_id": project.id,
                "identity": "pack:pipe/plan",
                "hash_a": "h1",
                "hash_b": "h2",
                "min_sample": 1,
            },
        )
        comparison = await _send_recv(
            ws,
            {
                "type": "node_history.compare",
                "project_id": project.id,
                "identity": "pack:pipe/plan",
                "hash_a": "h1",
                "hash_b": "missing",
                "min_sample": 1,
            },
        )
        rollup = await _send_recv(
            ws,
            {
                "type": "pipeline_analytics.rollup",
                "project_id": project.id,
                "pipeline_id": pipeline_id,
            },
        )
        bad_sort = await _send_recv(
            ws,
            {
                "type": "pipeline_analytics.rollup",
                "project_id": project.id,
                "pipeline_id": pipeline_id,
                "sort_by": "nope",
            },
        )
        missing = await _send_recv(ws, {"type": "node_history.analytics", "project_id": project.id})

    assert analytics["type"] == "node_history_analytics"
    assert analytics["aggregates"]["execution_count"] == 2
    assert [point["node_run_id"] for point in analytics["series"]] == ["nr-plan", "nr-plan-b"]
    assert filtered["aggregates"]["execution_count"] == 1
    assert filtered["filters"] == {"definition_hash": "h2"}
    assert [point["node_run_id"] for point in filtered["series"]] == ["nr-plan-b"]
    assert bad_filters["field"] == "filters"
    assert comparison_success["type"] == "node_history_comparison"
    assert comparison_success["reason"] is None
    assert comparison_success["a"]["aggregates"]["execution_count"] == 1
    assert comparison_success["b"]["aggregates"]["execution_count"] == 1
    assert comparison_success["delta"] is not None
    assert comparison_success["delta"]["failure_rate"]["absolute"] == 1.0
    assert comparison["type"] == "node_history_comparison"
    assert comparison["delta"] is None and "side B has 0 executions" in comparison["reason"]
    assert rollup["type"] == "pipeline_analytics_rollup"
    assert [node["node_identity"] for node in rollup["nodes"]] == ["pack:pipe/plan"]
    assert bad_sort["code"] == "invalid_request"
    assert missing["field"] == "identity"


async def test_runs_usage_filters_by_node_and_model(
    api, run_monitor, store, project_registry, registry, tmp_path
):
    project, run_id = await _seeded_usage_project(
        store, project_registry, registry, tmp_path, "ws-usage-filter"
    )
    async with await _connect(api) as ws:
        by_model = await _send_recv(
            ws,
            {
                "type": "runs.usage",
                "run_id": run_id,
                "project_id": project.id,
                "models": ["claude-haiku-5"],
            },
        )
        by_node = await _send_recv(
            ws,
            {
                "type": "runs.usage",
                "run_id": run_id,
                "project_id": project.id,
                "node_ids": ["plan"],
            },
        )
        invalid = await _send_recv(
            ws,
            {
                "type": "runs.usage",
                "run_id": run_id,
                "project_id": project.id,
                "node_ids": "plan",
            },
        )

    assert [i["node_id"] for i in by_model["invocations"]] == ["review", "polish"]
    assert [i["node_id"] for i in by_node["invocations"]] == ["plan"]
    assert invalid["type"] == "error" and invalid["field"] == "node_ids"


async def test_runs_usage_errors(api, run_monitor, store, project_registry, registry, tmp_path):
    project, run_id = await _seeded_usage_project(
        store, project_registry, registry, tmp_path, "ws-usage-err"
    )
    async with await _connect(api) as ws:
        missing = await _send_recv(ws, {"type": "runs.usage", "project_id": project.id})
        unknown = await _send_recv(
            ws, {"type": "runs.usage", "run_id": "nope", "project_id": project.id}
        )
        wrong_project = await _send_recv(
            ws, {"type": "runs.usage", "run_id": run_id, "project_id": "other"}
        )

    assert missing["field"] == "run_id"
    assert unknown["code"] == "not_found"
    assert wrong_project["code"] == "not_found"


async def test_runs_interactions_returns_ordered_turns(
    api, run_monitor, store, project_registry, registry, tmp_path
):
    project, run_id = await _seeded_usage_project(
        store, project_registry, registry, tmp_path, "ws-interactions"
    )
    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "runs.interactions",
                "run_id": run_id,
                "project_id": project.id,
                "node_id": "plan",
            },
        )
        empty = await _send_recv(
            ws,
            {
                "type": "runs.interactions",
                "run_id": run_id,
                "project_id": project.id,
                "node_id": "review",
            },
        )
        bad_attempt = await _send_recv(
            ws,
            {
                "type": "runs.interactions",
                "run_id": run_id,
                "project_id": project.id,
                "node_id": "plan",
                "attempt": "x",
            },
        )

    assert resp["type"] == "run_interactions"
    assert resp["attempt"] == 1
    assert [t["turn_kind"] for t in resp["turns"]] == ["human_prompt", "tool_round_trip"]
    assert resp["turns"][1]["tool_name"] == "mcp__ws__read_file"
    assert resp["turns"][0]["prompt_source"] == "node_prompt"
    assert [t["sub_agent"] for t in resp["turns"]] == [None, None]
    assert empty["turns"] == []
    assert bad_attempt["field"] == "attempt"


# -- UI wire-shape fixtures (REQ-PIPELINE-090 AC-008) --------------------------

_TOKEN_WIRE_FIXTURE_DIR = (
    Path(__file__).resolve().parents[2] / "server" / "artalized_server" / "wire_fixtures"
)


async def test_ui_token_fixtures_match_real_wire_shape(
    api, run_monitor, store, project_registry, registry, tmp_path
):
    """The Flutter MockServer fixtures are the server's own replies, never invented.

    Set REGENERATE_UI_FIXTURES=1 to rewrite them from the live handlers; the
    default run fails when the checked-in fixture has drifted from the wire.
    """
    import os

    project, run_id = await _seeded_usage_project(
        store, project_registry, registry, tmp_path, "ws-ui-fixture"
    )
    async with await _connect(api) as ws:
        usage = await _send_recv(
            ws, {"type": "runs.usage", "run_id": run_id, "project_id": project.id}
        )
        interactions = await _send_recv(
            ws,
            {
                "type": "runs.interactions",
                "run_id": run_id,
                "project_id": project.id,
                "node_id": "plan",
            },
        )
    captured = {
        "run_usage_wire.json": usage,
        "run_interactions_wire.json": interactions,
    }
    for file_name, message in captured.items():
        message = {key: value for key, value in message.items() if key != "request_id"}
        fixture_path = _TOKEN_WIRE_FIXTURE_DIR / file_name
        rendered = json.dumps(message, indent=2, sort_keys=False) + "\n"
        if os.environ.get("REGENERATE_UI_FIXTURES"):
            fixture_path.write_text(rendered)
        assert json.loads(fixture_path.read_text()) == message, file_name


@pytest.mark.parametrize("status", ["completed", "cancelled"])
@pytest.mark.usefixtures("manual_state_poll")
async def test_fix_helper_run_state_fixtures_match_real_wire_keys(
    api, run_monitor, store, project_registry, registry, tmp_path, status
):
    """The REQ-UI-104 MockServer's `run_state_changed` frames carry the live key set.

    Ids in the fixture are the captured helper run's, so only the keys (and the
    frame type and status) are compared, never the values.
    """
    import sqlite3 as _sqlite3

    ws_dir = tmp_path / f"ws-fix-helper-{status}"
    ws_dir.mkdir()
    project = project_registry.register(f"fix-helper-{status}", str(ws_dir))
    pipeline = registry.register(str(ws_dir), "pipeline.yaml")
    run_id = _seed_run_data(store._db_path, pipeline.id, project.id)["run_id"]
    conn = _sqlite3.connect(store._db_path)
    conn.execute("UPDATE runs SET status = ? WHERE id = ?", (status, run_id))
    conn.commit()
    conn.close()

    async with await _connect(api) as ws:
        await _send_recv(ws, {"type": "runs.subscribe", "scope": "run", "scope_id": run_id})
        live = await _recv_until(ws, "run_state_changed")

    fixture = json.loads((_TOKEN_WIRE_FIXTURE_DIR / "fix_helper_run_wire.json").read_text())[
        f"run_state_changed_{status}"
    ]
    assert live["status"] == fixture["status"] == status
    assert sorted(fixture) == sorted(live)


async def test_demo_seed_script_produces_a_readable_token_ledger(
    api, run_monitor, store, project_registry, registry, tmp_path
):
    """The demo seeder's rows read back through runs.usage / runs.interactions."""
    import importlib.util
    import sqlite3 as _sqlite3

    spec = importlib.util.spec_from_file_location(
        "seed_token_economics",
        Path(__file__).resolve().parents[2] / "demo" / "scripts" / "seed_token_economics.py",
    )
    seeder = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(seeder)

    ws_dir = tmp_path / "ws-demo-seed"
    ws_dir.mkdir()
    project = project_registry.register("ws-demo-seed", str(ws_dir))
    pipeline = registry.register(str(ws_dir), "pipeline.yaml")
    run_id = _seed_run_data(store._db_path, pipeline.id, project.id)["run_id"]
    conn = _sqlite3.connect(store._db_path)
    conn.execute("PRAGMA foreign_keys = OFF")
    nodes = [
        {"id": "prepare", "type": "agent"},
        {"id": "review", "type": "agent", "config": {"context": "fork"}},
        {"id": "verdict", "type": "agent", "config": {"context": "fork"}},
    ]
    conn.execute(
        "UPDATE dag_snapshots SET nodes = ? WHERE id = 'snap-seed-1'", (json.dumps(nodes),)
    )
    for index, node_id in enumerate(["prepare", "review", "review", "verdict"]):
        conn.execute(
            "INSERT INTO node_runs (id, run_id, node_id, short_id, status, start_timestamp) "
            "VALUES (?, ?, ?, ?, 'completed', ?)",
            (
                f"nr-demo-{index}",
                run_id,
                f"uuid-{node_id}-{index}",
                node_id,
                f"2026-04-01T00:00:1{index}Z",
            ),
        )
    # Realistic post-mock-run state: the mock agent reports no usage, so the
    # engine leaves one usage_reported=0 placeholder row per invocation.
    for index, node_id in enumerate(["prepare", "review", "review", "verdict"]):
        conn.execute(
            "INSERT INTO node_run_usage (id, run_id, node_run_id, node_id, "
            "attempt_number, invocation_kind, outcome_status, usage_reported, created_at) "
            "VALUES (?, ?, ?, ?, 1, 'agent_node', 'success', 0, ?)",
            (
                f"nru-mock-{index}",
                run_id,
                f"nr-demo-{index}",
                node_id,
                f"2026-04-01T00:00:1{index}Z",
            ),
        )
    conn.commit()
    assert seeder.find_latest_run(conn) == run_id
    assert seeder.seed_run(conn, run_id) == 4
    assert seeder.seed_run(conn, run_id) == 0  # append-only ledger: never double-seed
    turn_node_ids = {
        row[0]
        for row in conn.execute(
            "SELECT DISTINCT node_id FROM node_run_turns WHERE run_id = ?", (run_id,)
        )
    }
    composition_rows = conn.execute(
        "SELECT node_id, prefix_mcp_tool_schema_tokens, prefix_unattributed_tokens, "
        "prefix_derivation FROM node_run_offered_context WHERE run_id = ?",
        (run_id,),
    ).fetchall()
    conn.close()
    assert turn_node_ids == {"prepare"}  # short id, as the runner writes it
    assert len(composition_rows) == 4  # one prefix composition per invocation, idempotent
    assert all(row[1] is None and row[2] > 0 for row in composition_rows)
    assert all("unknown:" in row[3] for row in composition_rows)

    async with await _connect(api) as ws:
        usage = await _send_recv(
            ws, {"type": "runs.usage", "run_id": run_id, "project_id": project.id}
        )
        turns = await _send_recv(
            ws,
            {
                "type": "runs.interactions",
                "run_id": run_id,
                "project_id": project.id,
                "node_id": "prepare",
            },
        )

    assert [(i["node_id"], i["served_model"], i["cache_status"]) for i in usage["invocations"]] == [
        ("prepare", "claude-sonnet-5", "cold_start_expected"),
        ("review", "claude-haiku-5", "miss"),
        ("review", "claude-haiku-5", "hit"),
        ("verdict", "claude-sonnet-5", "hit"),
    ]
    assert all(i["input_tokens"] is not None for i in usage["invocations"])
    assert [t["turn_kind"] for t in turns["turns"]] == [
        "human_prompt",
        "tool_round_trip",
        "tool_round_trip",
    ]


# REQ-CLI-024 -- anonymous project registration (ignore_mode)

_GIT_ENV = {"GIT_CONFIG_GLOBAL": "/dev/null", "GIT_CONFIG_NOSYSTEM": "1"}


def _git(path: Path, *args: str) -> subprocess.CompletedProcess:
    return subprocess.run(
        ["git", "-C", str(path), *args],
        check=False,
        capture_output=True,
        text=True,
        env={**os.environ, **_GIT_ENV},
    )


@pytest.fixture
def isolated_git_config(monkeypatch):
    for key, value in _GIT_ENV.items():
        monkeypatch.setenv(key, value)


class RealGitFakeDeployer(FakeWorkspaceDeployer):
    """Synthetic pack deploy, but real git for init and exclude handling."""

    def __init__(self) -> None:
        super().__init__()
        from artalized_server.workspace_deployer import SubprocessWorkspaceDeployer

        self._real = SubprocessWorkspaceDeployer(Path("/unused"))

    def is_git_repo(self, path: Path) -> bool:
        return self._real.is_git_repo(path)

    def git_init(self, path: Path) -> None:
        self._real.git_init(path)

    def ensure_local_exclude(self, path: Path) -> None:
        self._real.ensure_local_exclude(path)

    def tracked_artalized_files(self, path: Path) -> list[str]:
        return self._real.tracked_artalized_files(path)


@pytest.fixture
def real_git_deployer(isolated_git_config):
    return RealGitFakeDeployer()


@pytest.fixture
async def real_git_api(
    registry,
    store,
    runner,
    project_registry,
    run_monitor,
    real_git_deployer,
    verifier,
    session_store,
    tmp_path,
):
    server = WebSocketAPI(
        registry,
        store,
        runner,
        project_registry,
        real_git_deployer,
        run_monitor,
        artalized_root=tmp_path,
        verifier=verifier,
        session_store=session_store,
    )
    await server.start(host="127.0.0.1", port=0)
    yield server
    await server.stop()


def _exclude_lines(workspace: Path) -> list[str]:
    exclude = Path(_git(workspace, "rev-parse", "--git-path", "info/exclude").stdout.strip())
    exclude = exclude if exclude.is_absolute() else workspace / exclude
    return exclude.read_text().splitlines()


@pytest.mark.parametrize("extra", [{}, {"ignore_mode": "tracked"}])
async def test_add_project_default_mode_makes_no_exclude_calls(api, deployer, tmp_path, extra):
    workspace = tmp_path / "ws"
    workspace.mkdir()
    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "add_project",
                "name": "demo",
                "workspace_path": str(workspace),
                "packs": [],
                **extra,
            },
        )
    assert resp["type"] == "project_added"
    assert resp["ignore_mode"] == "tracked"
    assert resp["warnings"] == []
    assert not [
        c for c in deployer.calls if c[0] in ("ensure_local_exclude", "tracked_artalized_files")
    ]


@pytest.mark.parametrize("bad", ["bogus", 123])
async def test_add_project_invalid_ignore_mode_touches_nothing(
    api, deployer, project_registry, tmp_path, bad
):
    workspace = tmp_path / "ws"
    workspace.mkdir()
    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "add_project",
                "name": "demo",
                "workspace_path": str(workspace),
                "packs": [],
                "ignore_mode": bad,
            },
        )
    assert resp["type"] == "error"
    assert resp["code"] == "invalid_ignore_mode"
    assert resp["field"] == "ignore_mode"
    assert deployer.calls == []
    assert project_registry.list() == []


@pytest.mark.parametrize("preinit", [False, True])
async def test_add_project_local_exclude_records_mode(api, deployer, tmp_path, preinit):
    workspace = tmp_path / "ws"
    workspace.mkdir()
    if preinit:
        (workspace / ".git").mkdir()
    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "add_project",
                "name": "demo",
                "workspace_path": str(workspace),
                "packs": [],
                "ignore_mode": "local-exclude",
            },
        )
        listing = await _send_recv(ws, {"type": "list_projects"})
    assert resp["type"] == "project_added"
    assert resp["ignore_mode"] == "local-exclude"
    assert [c for c in deployer.calls if c[0] == "ensure_local_exclude"] == [
        ("ensure_local_exclude", workspace)
    ]
    assert listing["projects"][0]["ignore_mode"] == "local-exclude"


async def test_local_exclude_real_git_init_branch(real_git_api, tmp_path):
    workspace = tmp_path / "ws"
    workspace.mkdir()
    async with await _connect(real_git_api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "add_project",
                "name": "demo",
                "workspace_path": str(workspace),
                "packs": [],
                "ignore_mode": "local-exclude",
            },
        )
    assert resp["type"] == "project_added", resp
    assert _git(workspace, "check-ignore", "-q", ".artalized/").returncode == 0
    assert ".artalized" not in _git(workspace, "status", "--porcelain").stdout
    assert not (workspace / ".gitignore").exists()


async def test_local_exclude_real_git_register_branch_and_reregistration(
    real_git_api, real_git_deployer, tmp_path
):
    workspace = tmp_path / "ws"
    workspace.mkdir()
    assert _git(workspace, "init").returncode == 0
    real_git_deployer.base_deploy(workspace)
    exclude = Path(_git(workspace, "rev-parse", "--git-path", "info/exclude").stdout.strip())
    exclude = exclude if exclude.is_absolute() else workspace / exclude
    exclude.write_text("# keep me\n*.log\n")
    config_before = _git(workspace, "config", "--list", "--local").stdout

    request = {
        "type": "add_project",
        "name": "demo",
        "workspace_path": str(workspace),
        "packs": [],
        "ignore_mode": "local-exclude",
    }
    async with await _connect(real_git_api) as ws:
        first = await _send_recv(ws, request)
        assert first["branch"] == "register", first
        removed = await _send_recv(ws, {"type": "remove_project", "project_id": first["id"]})
        assert removed["type"] == "project_removed", removed
        second = await _send_recv(ws, request)
    assert second["type"] == "project_added", second
    lines = _exclude_lines(workspace)
    assert lines.count(".artalized/") == 1
    assert "# keep me" in lines and "*.log" in lines
    assert _git(workspace, "check-ignore", "-q", ".artalized/").returncode == 0
    assert ".artalized" not in _git(workspace, "status", "--porcelain").stdout
    assert not (workspace / ".gitignore").exists()
    assert _git(workspace, "config", "--list", "--local").stdout == config_before


async def test_local_exclude_warns_when_artalized_already_tracked(
    real_git_api, real_git_deployer, tmp_path
):
    workspace = tmp_path / "ws"
    workspace.mkdir()
    assert _git(workspace, "init").returncode == 0
    real_git_deployer.base_deploy(workspace)
    _git(workspace, "add", "-f", ".artalized/VERSION")
    commit = _git(
        workspace,
        "-c",
        "user.name=t",
        "-c",
        "user.email=t@example.com",
        "commit",
        "-m",
        "track",
    )
    assert commit.returncode == 0, commit.stderr
    async with await _connect(real_git_api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "add_project",
                "name": "demo",
                "workspace_path": str(workspace),
                "packs": [],
                "ignore_mode": "local-exclude",
            },
        )
    assert resp["type"] == "project_added", resp
    assert resp["ignore_mode"] == "local-exclude"
    assert len(resp["warnings"]) == 1
    assert "already tracked" in resp["warnings"][0]
    assert "no effect" in resp["warnings"][0]


async def test_rename_keeps_ignore_mode(api, project_registry, tmp_path):
    workspace = tmp_path / "ws"
    workspace.mkdir()
    project = project_registry.register(
        name="old", workspace_path=str(workspace), ignore_mode="local-exclude"
    )
    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "rename_project",
                "project_id": project.id,
                "name": "new",
            },
        )
    assert resp["type"] == "project_renamed"
    assert resp["ignore_mode"] == "local-exclude"


# --- REQ-UI-107: pipeline.bindings.copy_targets / pipeline.bindings.copy ---------------------

_INLINE_PROMPT_ADDRESS = "reference:pipelines/example-inline-prompt.yaml"


def _shipped_binding(name: str) -> Path:
    return _ARTALIZED_PROJECT_ROOT / PACK_SOURCE_DIRNAME / "reference" / "bindings" / name


async def _copy_targets(ws, workspace: Path, pipeline_config: str) -> dict:
    return await _send_recv(
        ws,
        {
            "type": "pipeline.bindings.copy_targets",
            "workspace": str(workspace),
            "pipeline_config": pipeline_config,
        },
    )


async def _copy_bindings(ws, workspace: Path, pipeline_config: str) -> dict:
    return await _send_recv(
        ws,
        {
            "type": "pipeline.bindings.copy",
            "workspace": str(workspace),
            "pipeline_config": pipeline_config,
        },
    )


async def test_bindings_copy_targets_lists_every_shipped_profile(
    api, tmp_path, real_platform_pack_source
):
    workspace = tmp_path / "ws"
    workspace.mkdir()
    async with await _connect(api) as ws:
        resp = await _copy_targets(ws, workspace, _INLINE_PROMPT_ADDRESS)
    assert resp["type"] == "pipeline.bindings.copy_targets"
    assert [t["profile"] for t in resp["targets"]] == ["default", "mock"]
    assert all(t["exists"] is False for t in resp["targets"])
    assert resp["targets"][1]["path"] == (
        ".artalized/bindings/example-inline-prompt.mock.binding.yaml"
    )


async def test_bindings_copy_is_byte_identical_and_flips_exists(
    api, tmp_path, real_platform_pack_source
):
    workspace = tmp_path / "ws"
    workspace.mkdir()
    async with await _connect(api) as ws:
        resp = await _copy_bindings(ws, workspace, _INLINE_PROMPT_ADDRESS)
        probe = await _copy_targets(ws, workspace, _INLINE_PROMPT_ADDRESS)
    assert resp["type"] == "pipeline.bindings.copy_ok"
    assert len(resp["written"]) == 2
    for relative in resp["written"]:
        name = Path(relative).name
        assert (workspace / relative).read_bytes() == _shipped_binding(name).read_bytes()
    assert all(t["exists"] for t in probe["targets"])


async def test_bindings_copy_without_shipped_bindings_creates_nothing(
    api, tmp_path, real_platform_pack_source
):
    workspace = tmp_path / "ws"
    (workspace / ".artalized" / "pipelines").mkdir(parents=True)
    (workspace / ".artalized" / "pipelines" / "plain.yaml").write_text("pipeline: {id: plain}\n")
    async with await _connect(api) as ws:
        plain_probe = await _copy_targets(ws, workspace, ".artalized/pipelines/plain.yaml")
        plain_copy = await _copy_bindings(ws, workspace, ".artalized/pipelines/plain.yaml")
        unknown_copy = await _copy_bindings(ws, workspace, "reference:pipelines/no-such.yaml")
    assert plain_probe["targets"] == []
    assert plain_copy["written"] == []
    assert unknown_copy["written"] == []
    assert not (workspace / ".artalized" / "bindings").exists()


async def test_bindings_copy_requires_workspace_and_pipeline_config(api, tmp_path):
    async with await _connect(api) as ws:
        probe = await _send_recv(ws, {"type": "pipeline.bindings.copy_targets"})
        copy = await _send_recv(ws, {"type": "pipeline.bindings.copy", "workspace": str(tmp_path)})
    assert probe["type"] == "error"
    assert copy["type"] == "error"


async def test_bindings_copy_refuses_a_target_outside_the_workspace(
    api, tmp_path, real_platform_pack_source
):
    workspace = tmp_path / "ws"
    workspace.mkdir()
    outside = tmp_path / "outside"
    outside.mkdir()
    (workspace / ".artalized").mkdir()
    (workspace / ".artalized" / "bindings").symlink_to(outside)
    async with await _connect(api) as ws:
        resp = await _copy_bindings(ws, workspace, _INLINE_PROMPT_ADDRESS)
    assert resp["type"] == "error"
    assert resp["code"] == "path_outside_workspace"
    assert list(outside.iterdir()) == []


# REQ-CLI-025 -- config_root on project registration


async def _add_project_with_listing(api, workspace, **extra):
    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "add_project",
                "name": "demo",
                "workspace_path": str(workspace),
                "packs": [],
                **extra,
            },
        )
        listing = await _send_recv(ws, {"type": "list_projects"})
    return resp, listing


async def test_add_project_external_config_root_defaults_mode_to_external(api, tmp_path):
    workspace = tmp_path / "ws"
    workspace.mkdir()
    root = tmp_path / "cfg" / "demo"
    resp, listing = await _add_project_with_listing(api, workspace, config_root=str(root))
    assert resp["type"] == "project_added"
    assert resp["config_root"] == str(root)
    assert resp["ignore_mode"] == "external"
    assert listing["projects"][0]["config_root"] == str(root)


async def test_add_project_without_config_root_reports_default(api, tmp_path):
    workspace = tmp_path / "ws"
    workspace.mkdir()
    resp, listing = await _add_project_with_listing(api, workspace)
    expected = os.path.join(os.path.realpath(workspace), ".artalized")
    assert resp["config_root"] == str(workspace / ".artalized")
    assert listing["projects"][0]["config_root"] == expected


@pytest.mark.parametrize(
    ("config_root", "ignore_mode", "code", "field"),
    [
        ("relative/root", None, "config_root_not_absolute", "config_root"),
        ("INSIDE", None, "config_root_inside_workspace", "config_root"),
        ("OUTSIDE", "tracked", "ignore_mode_external_required", "ignore_mode"),
        (None, "external", "ignore_mode_external_requires_external_root", "ignore_mode"),
    ],
)
async def test_add_project_config_root_rejections_touch_nothing(
    api, deployer, project_registry, tmp_path, config_root, ignore_mode, code, field
):
    workspace = tmp_path / "ws"
    workspace.mkdir()
    if config_root == "INSIDE":
        config_root = str(workspace / "elsewhere")
    elif config_root == "OUTSIDE":
        config_root = str(tmp_path / "cfg")
    extra = {}
    if config_root is not None:
        extra["config_root"] = config_root
    if ignore_mode is not None:
        extra["ignore_mode"] = ignore_mode
    resp, _ = await _add_project_with_listing(api, workspace, **extra)
    assert resp["type"] == "error"
    assert resp["code"] == code
    assert resp["field"] == field
    assert deployer.calls == []
    assert project_registry.list() == []
    assert not (workspace / ".artalized").exists()


async def test_add_project_rejects_root_in_use_by_another_registration(
    api, project_registry, tmp_path
):
    workspace = tmp_path / "ws"
    workspace.mkdir()
    other = tmp_path / "other"
    other.mkdir()
    shared = tmp_path / "cfg"
    project_registry.register("first", str(other), config_root=str(shared))
    resp, _ = await _add_project_with_listing(api, workspace, config_root=str(shared / "nested"))
    assert resp["code"] == "config_root_in_use"


# -- pipeline.validate (REQ-UI-104) ---------------------------------------------


def _write_strict_pipeline_schema(workspace) -> None:
    schema_dir = workspace / ".artalized" / "schemas"
    schema_dir.mkdir(parents=True)
    (schema_dir / "pipeline.schema.json").write_text(
        json.dumps(
            {
                "type": "object",
                "required": ["pipeline"],
                "properties": {"pipeline": {"type": "object"}},
                "additionalProperties": False,
            }
        )
    )


async def test_pipeline_validate_returns_the_same_message_as_pipeline_write(api, tmp_path):
    workspace = tmp_path / "ws-validate-parity"
    workspace.mkdir()
    _write_strict_pipeline_schema(workspace)
    request = {
        "workspace": str(workspace),
        "pipeline_config": ".artalized/pipelines/dev.yaml",
        "yaml": "invalid_key: true\n",
    }

    async with await _connect(api) as ws:
        validated = await _send_recv(ws, {"type": "pipeline.validate", **request})
        written = await _send_recv(ws, {"type": "pipeline.write", **request})

    assert validated["type"] == "pipeline.validate_error"
    assert written["type"] == "pipeline.write_error"
    assert validated["message"] == written["message"]
    assert "Schema validation failed" in validated["message"]


async def test_pipeline_validate_never_writes_on_success_or_failure(api, tmp_path):
    workspace = tmp_path / "ws-validate-no-write"
    workspace.mkdir()
    _write_strict_pipeline_schema(workspace)
    pipeline_dir = workspace / ".artalized" / "pipelines"
    pipeline_dir.mkdir(parents=True)
    target = pipeline_dir / "dev.yaml"
    original = "pipeline:\n  id: dev\n  nodes: {}\n"
    target.write_text(original)
    config = ".artalized/pipelines/dev.yaml"

    async with await _connect(api) as ws:
        accepted = await _send_recv(
            ws,
            {
                "type": "pipeline.validate",
                "workspace": str(workspace),
                "pipeline_config": config,
                "yaml": "pipeline:\n  id: other\n  nodes: {}\n",
            },
        )
        rejected = await _send_recv(
            ws,
            {
                "type": "pipeline.validate",
                "workspace": str(workspace),
                "pipeline_config": config,
                "yaml": "invalid_key: true\n",
            },
        )

    assert accepted == {
        "type": "pipeline.validate_ok",
        "workspace": str(workspace),
        "pipeline_config": config,
    }
    assert rejected["type"] == "pipeline.validate_error"
    assert target.read_text() == original


async def test_pipeline_validate_refuses_a_first_party_pack_address(api, tmp_path, monkeypatch):
    workspace = tmp_path / "ws-validate-first-party"
    workspace.mkdir()
    _ship_platform_pack(
        tmp_path,
        monkeypatch,
        "reference",
        {"pipelines/example.yaml": "pipeline:\n  id: example\n  nodes: {}\n"},
    )

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "pipeline.validate",
                "workspace": str(workspace),
                "pipeline_config": "reference:pipelines/example.yaml",
                "yaml": "pipeline:\n  id: example\n  nodes: {}\n",
            },
        )

    assert resp["type"] == "pipeline.validate_error"
    assert resp["code"] == "pack_is_first_party"


async def test_pipeline_validate_missing_fields_returns_error(api):
    async with await _connect(api) as ws:
        resp = await _send_recv(ws, {"type": "pipeline.validate", "workspace": "/x"})

    assert resp["type"] == "error"


# ---------------------------------------------------------------------------
# The schedule a pipeline declares in its own YAML is the only schedule
# ---------------------------------------------------------------------------


def _scheduled_pipeline_yaml(pipeline_id: str, pack: str, cron: str | None) -> str:
    """A pipeline whose YAML declares *cron* as its schedule (or none when `cron` is None)."""
    schedule = "" if cron is None else f'  schedule:\n    cron: "{cron}"\n'
    return (
        "pipeline:\n"
        f"  id: {pipeline_id}\n"
        "  ai_tool: noop\n"
        f"  pack: {pack}\n"
        f"  description: Scheduled test pipeline {pipeline_id}.\n"
        "  keywords:\n"
        f"    - {pipeline_id}\n"
        f"{schedule}"
        "  nodes:\n"
        "    s:\n"
        "      type: script\n"
        "      script: x.sh\n"
    )


@pytest.fixture
def scheduler():
    return Scheduler()


@pytest.fixture
async def scheduled_api(
    registry,
    store,
    runner,
    project_registry,
    run_monitor,
    deployer,
    verifier,
    session_store,
    scheduler,
    tmp_path,
):
    """A WebSocket API wired to a real `Scheduler`, the way `Server` wires it."""
    server = WebSocketAPI(
        registry,
        store,
        runner,
        project_registry,
        deployer,
        run_monitor,
        artalized_root=tmp_path,
        verifier=verifier,
        session_store=session_store,
        on_register_schedule=scheduler.register,
        on_unregister_schedule=scheduler.unregister,
    )
    await server.start(host="127.0.0.1", port=0)
    yield server
    await server.stop()


async def _pipeline_ids_by_config(ws) -> dict[str, str]:
    resp = await _send_recv(ws, {"type": "list_pipelines"})
    return {p["pipeline_config"]: p["id"] for p in resp["pipelines"]}


async def test_pack_install_registers_the_schedule_the_pipeline_declares(
    scheduled_api, deployer, scheduler, tmp_path
):
    workspace = tmp_path / "ws"
    workspace.mkdir()
    deployer.pack_pipelines["reference"] = {
        "timed.yaml": _scheduled_pipeline_yaml("timed", "artalized/reference", "0 * * * *"),
        "untimed.yaml": _scheduled_pipeline_yaml("untimed", "artalized/reference", None),
    }

    async with await _connect(scheduled_api) as ws:
        added = await _add_project(ws, "P", workspace, packs=["reference"])
        ids = await _pipeline_ids_by_config(ws)

    assert added["pipeline_errors"] == []
    assert scheduler.registered_crons() == {
        ids[_pack_config("reference", "timed.yaml")]: "0 * * * *"
    }


async def test_declared_pack_install_registers_the_schedule_too(
    scheduled_api, deployer, scheduler, tmp_path
):
    """A pack the workspace declares as a dependency registers its pipelines like any other."""
    workspace = tmp_path / "ws"
    workspace.mkdir()
    deployer.pack_pipelines["referenced"] = {
        "timed.yaml": _scheduled_pipeline_yaml("timed", "artalized/referenced", "*/30 * * * *"),
    }
    deployer.declared_packs = ["referenced"]

    async with await _connect(scheduled_api) as ws:
        added = await _add_project(ws, "P", workspace)
        ids = await _pipeline_ids_by_config(ws)

    assert added["type"] == "project_added", added
    assert scheduler.registered_crons() == {
        ids[_pack_config("referenced", "timed.yaml")]: "*/30 * * * *"
    }


async def test_referenced_pack_registers_the_schedule_its_pipeline_declares(
    scheduled_api, deployer, scheduler, tmp_path
):
    """A pack read in place from a checkout is registered, and scheduled, like an installed one."""
    checkout = tmp_path / "referenced-checkout"
    (checkout / "pipelines").mkdir(parents=True)
    (checkout / "manifest.json").write_text(
        json.dumps({"name": "refpack", "supported_artalized_version": ">=0.1.0, <0.2.0"})
    )
    (checkout / "pipelines" / "timed.yaml").write_text(
        _scheduled_pipeline_yaml("timed", "artalized/refpack", "0 * * * *")
    )
    workspace = tmp_path / "ws"
    workspace.mkdir()
    deployer.base_deploy(workspace)
    (workspace / ".artalized" / "dependencies.json").write_text(
        json.dumps(
            {
                "packs": [
                    {
                        "name": "refpack",
                        "git": "https://example.invalid/refpack.git",
                        "ref": "a" * 40,
                        "checkout": str(checkout),
                    }
                ]
            }
        )
    )
    deployer.declared_packs = ["refpack"]

    async with await _connect(scheduled_api) as ws:
        added = await _add_project(ws, "P", workspace)
        ids = await _pipeline_ids_by_config(ws)

    assert added["type"] == "project_added", added
    assert added["pipeline_errors"] == []
    assert scheduler.registered_crons() == {ids[_pack_config("refpack", "timed.yaml")]: "0 * * * *"}


async def test_reinstall_replaces_a_changed_schedule_and_drops_a_removed_one(
    scheduled_api, deployer, scheduler, tmp_path
):
    workspace = tmp_path / "ws"
    workspace.mkdir()
    deployer.pack_pipelines["reference"] = {
        "changed.yaml": _scheduled_pipeline_yaml("changed", "artalized/reference", "0 * * * *"),
        "removed.yaml": _scheduled_pipeline_yaml("removed", "artalized/reference", "0 * * * *"),
    }

    async with await _connect(scheduled_api) as ws:
        added = await _add_project(ws, "P", workspace, packs=["reference"])
        ids = await _pipeline_ids_by_config(ws)
        deployer.pack_pipelines["reference"] = {
            "changed.yaml": _scheduled_pipeline_yaml(
                "changed", "artalized/reference", "30 2 * * *"
            ),
            "removed.yaml": _scheduled_pipeline_yaml("removed", "artalized/reference", None),
        }
        await _install_packs(ws, added["id"], ["reference"])
        ids_after = await _pipeline_ids_by_config(ws)

    changed = _pack_config("reference", "changed.yaml")
    assert ids_after == ids
    assert scheduler.registered_crons() == {ids[changed]: "30 2 * * *"}


async def test_retiring_a_pipeline_drops_its_schedule(scheduled_api, deployer, scheduler, tmp_path):
    workspace = tmp_path / "ws"
    workspace.mkdir()
    deployer.pack_pipelines["reference"] = {
        "timed.yaml": _scheduled_pipeline_yaml("timed", "artalized/reference", "0 * * * *"),
    }

    async with await _connect(scheduled_api) as ws:
        added = await _add_project(ws, "P", workspace, packs=["reference"])
        assert len(scheduler.registered_crons()) == 1
        deployer.pack_pipelines["reference"] = {}
        await _install_packs(ws, added["id"], ["reference"])

    assert scheduler.registered_crons() == {}


async def test_register_pipeline_registers_the_schedule_from_the_yaml(
    scheduled_api, scheduler, tmp_path
):
    workspace = tmp_path / "ws"
    (workspace / ".artalized" / "pipelines").mkdir(parents=True)
    config = ".artalized/pipelines/timed.yaml"
    (workspace / config).write_text(_scheduled_pipeline_yaml("timed", "none", "15 3 * * 1"))

    async with await _connect(scheduled_api) as ws:
        resp = await _send_recv(
            ws,
            {"type": "register_pipeline", "workspace": str(workspace), "pipeline_config": config},
        )

    assert resp["type"] == "pipeline_registered", resp
    assert scheduler.registered_crons() == {resp["pipeline_id"]: "15 3 * * 1"}


async def test_register_pipeline_no_longer_accepts_a_schedule_on_the_message(
    scheduled_api, scheduler, tmp_path
):
    """The pipeline YAML is the single source of a schedule: the message field arms nothing."""
    workspace = tmp_path / "ws"
    (workspace / ".artalized" / "pipelines").mkdir(parents=True)
    config = ".artalized/pipelines/untimed.yaml"
    (workspace / config).write_text(_scheduled_pipeline_yaml("untimed", "none", None))

    async with await _connect(scheduled_api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "register_pipeline",
                "workspace": str(workspace),
                "pipeline_config": config,
                "schedule": {"cron": "* * * * *"},
            },
        )

    assert resp["type"] == "pipeline_registered", resp
    assert scheduler.registered_crons() == {}


async def test_register_pipeline_refuses_an_invalid_declared_cron(
    scheduled_api, scheduler, registry, tmp_path
):
    workspace = tmp_path / "ws"
    (workspace / ".artalized" / "pipelines").mkdir(parents=True)
    config = ".artalized/pipelines/broken.yaml"
    (workspace / config).write_text(_scheduled_pipeline_yaml("broken", "none", "every hour"))

    async with await _connect(scheduled_api) as ws:
        resp = await _send_recv(
            ws,
            {"type": "register_pipeline", "workspace": str(workspace), "pipeline_config": config},
        )

    assert resp["type"] == "error", resp
    assert resp["field"] == "schedule"
    assert registry.list_by_workspace(str(workspace)) == []
    assert scheduler.registered_crons() == {}


async def test_pack_install_reports_an_invalid_declared_cron_and_registers_the_rest(
    scheduled_api, deployer, scheduler, tmp_path
):
    workspace = tmp_path / "ws"
    workspace.mkdir()
    deployer.pack_pipelines["reference"] = {
        "good.yaml": _scheduled_pipeline_yaml("good", "artalized/reference", "0 * * * *"),
        "bad.yaml": _scheduled_pipeline_yaml("bad", "artalized/reference", "61 * * * *"),
    }

    async with await _connect(scheduled_api) as ws:
        added = await _add_project(ws, "P", workspace, packs=["reference"])
        ids = await _pipeline_ids_by_config(ws)

    assert [error["pipeline"] for error in added["pipeline_errors"]] == ["bad.yaml"]
    assert set(ids) == {_pack_config("reference", "good.yaml")}
    assert list(scheduler.registered_crons().values()) == ["0 * * * *"]


async def test_pipeline_write_of_a_callee_resnapshots_its_registered_parents(
    api, run_monitor, tmp_path
):
    """arch-001: editing a callee refreshes the callee DAG embedded in its parents."""
    workspace = tmp_path / "ws-callee-write"
    pipeline_dir = workspace / ".artalized" / "pipelines"
    pipeline_dir.mkdir(parents=True)
    schema_dir = workspace / ".artalized" / "schemas"
    schema_dir.mkdir(parents=True)
    (schema_dir / "pipeline.schema.json").write_text("{}")
    callee = pipeline_dir / "callee.yaml"
    callee.write_text(
        "pipeline:\n  id: callee\n  nodes:\n    one:\n      type: script\n      script: a.sh\n"
    )
    (pipeline_dir / "parent.yaml").write_text(
        "pipeline:\n  id: parent\n  nodes:\n    call:\n      type: pipeline\n"
        "      pipeline: callee\n"
    )

    async with await _connect(api) as ws:
        parent_id = None
        for name in ("callee", "parent"):
            resp = await _send_recv(
                ws,
                {
                    "type": "register_pipeline",
                    "workspace": str(workspace),
                    "pipeline_config": f".artalized/pipelines/{name}.yaml",
                },
            )
            if name == "parent":
                parent_id = resp["pipeline_id"]
        before = run_monitor.latest_snapshot_for_pipeline(parent_id)
        assert [n["id"] for n in before["sub_dags"]["call"]["nodes"]] == ["one"]

        written = await _send_recv(
            ws,
            {
                "type": "pipeline.write",
                "workspace": str(workspace),
                "pipeline_config": ".artalized/pipelines/callee.yaml",
                "yaml": "pipeline:\n  id: callee\n  nodes:\n    one:\n      type: script\n"
                "      script: a.sh\n    two:\n      type: script\n      script: b.sh\n",
            },
        )

    assert written["type"] == "pipeline.write_ok"
    after = run_monitor.latest_snapshot_for_pipeline(parent_id)
    assert [n["id"] for n in after["sub_dags"]["call"]["nodes"]] == ["one", "two"]


# -- run audit verdicts (REQ-PIPELINE-107 AC-005 / AC-006) --------------------------


def _seed_legacy_audit_option(run_monitor, run_id: str, scopes: Sequence[str], sample: int) -> None:
    """Record the audit option a run launched before REQ-PIPELINE-152 carried (no writer remains)."""
    option = json.dumps({"agent_sample": sample, "scopes": list(scopes)})
    with run_monitor._connect() as conn:
        conn.execute("UPDATE runs SET audit_option = ? WHERE id = ?", (option, run_id))


def _seed_audit_verdicts(run_monitor, run_id: str, audit_run_id: str | None = None) -> None:
    _seed_legacy_audit_option(run_monitor, run_id, ("intent", "fit"), 3)
    insert_audit_verdict(
        run_monitor,
        run_id,
        "nr-plan",
        "fit",
        1,
        "finding",
        severity="info",
        reason="mechanical work",
        origin="projection_or_topology",
        handbook_rule="node-type-selection",
        proposal="Use a script node.",
        evidence=[{"kind": "node_run", "id": "nr-plan"}],
        audit_node_run_id="auditor-nr",
    )
    insert_audit_verdict(
        run_monitor,
        run_id,
        "nr-plan",
        "intent",
        1,
        "pass",
        reason="meets purpose",
        audit_node_run_id="auditor-nr",
    )
    # One auditor session judged both scopes of nr-plan: its cost is the execution's.
    record_audit_cost(
        run_monitor, run_id, "nr-plan", "auditor-nr", {"input": 70, "output": 15, "cache_read": 2}
    )
    upsert_run_audit(
        run_monitor,
        run_id,
        "completed",
        audit_run_id=audit_run_id,
        scopes=["intent", "fit"],
        agent_sample=3,
        items_total=2,
        items_done=2,
    )


async def test_runs_get_audit_block_is_null_when_the_run_has_no_audit_option(
    api, run_monitor, store, project_registry, registry, tmp_path
):
    project, run_id = await _seeded_usage_project(
        store, project_registry, registry, tmp_path, "ws-audit-off"
    )
    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws, {"type": "runs.get", "run_id": run_id, "project_id": project.id}
        )

    assert resp["run"]["audit"] is None
    assert all(node_run["audit_verdicts"] == [] for node_run in resp["run"]["node_runs"])


async def test_runs_get_carries_the_audit_block_with_ordered_verdicts_and_token_cost(
    api, run_monitor, store, project_registry, registry, tmp_path
):
    project, run_id = await _seeded_usage_project(
        store, project_registry, registry, tmp_path, "ws-audit-on"
    )
    auditor = run_monitor.create_run(
        "auditor-pipeline",
        run_monitor.get_or_create_branch("auditor-pipeline", "main")["id"],
        "api",
        "snap-aud",
    )
    conn = sqlite3.connect(store._db_path)
    conn.execute(
        "INSERT INTO node_runs (id, run_id, node_id, short_id, status, start_timestamp) "
        "VALUES ('auditor-nr', ?, 'audit_item', 'audit_item', 'completed', '2026-01-01T00:00:00Z')",
        (auditor["id"],),
    )
    conn.execute(
        "INSERT INTO node_run_usage (id, run_id, node_run_id, node_id, attempt_number, "
        "invocation_kind, outcome_status, usage_reported, usage_input_tokens, "
        "usage_output_tokens, created_at) VALUES ('audit-u1', ?, 'auditor-nr', 'audit_item', 1, "
        "'agent_node', 'completed', 1, 70, 15, '2026-01-01T00:00:01Z')",
        (auditor["id"],),
    )
    conn.commit()
    conn.close()
    before = run_monitor.get_run_with_node_runs(run_id, project.id)["usage_total"]
    _seed_audit_verdicts(run_monitor, run_id, audit_run_id=auditor["id"])

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws, {"type": "runs.get", "run_id": run_id, "project_id": project.id}
        )

    audit = resp["run"]["audit"]
    assert set(audit) == {
        "scopes",
        "agent_sample",
        "status",
        "status_reason",
        "audit_run_id",
        "progress",
        "token_cost",
        "verdicts",
    }
    assert audit["scopes"] == ["intent", "fit"]
    assert audit["agent_sample"] == 3
    assert audit["status"] == "completed"
    assert audit["audit_run_id"] == auditor["id"]
    assert audit["progress"] == {"done": 2, "total": 2}
    assert audit["token_cost"] == {
        "input": 70,
        "output": 15,
        "cache_creation": None,
        "cache_read": None,
        "thinking": None,
        "total": 85,
    }
    assert [(v["scope"], v["verdict"]) for v in audit["verdicts"]] == [
        ("intent", "pass"),
        ("fit", "finding"),
    ]
    fit = audit["verdicts"][1]
    assert set(fit) == {
        "node_run_id",
        "node_id",
        "short_id",
        "sub_run_depth",
        "scope",
        "scope_version",
        "verdict",
        "severity",
        "reason",
        "origin",
        "handbook_rule",
        "proposal",
        "evidence",
        "cached_from_node_run_id",
        "cached_verdict",
        "inputs_digest",
    }
    assert fit["node_run_id"] == "nr-plan"
    assert fit["severity"] == "info"
    assert fit["proposal"] == "Use a script node."
    assert fit["evidence"] == [{"kind": "node_run", "id": "nr-plan"}]
    plan = next(n for n in resp["run"]["node_runs"] if n["id"] == "nr-plan")
    # The audit cost sits on the execution once, never split across its verdicts.
    assert plan["audit_tokens"] == {
        "input": 70,
        "output": 15,
        "cache_creation": None,
        "cache_read": 2,
        "thinking": None,
        "total": 87,
    }
    assert plan["audit_verdicts"] == [
        {"scope": "intent", "verdict": "pass", "severity": None, "cached_verdict": None},
        {"scope": "fit", "verdict": "finding", "severity": "info", "cached_verdict": None},
    ]
    # The audit's own tokens never enter the audited run's totals.
    assert resp["run"]["usage_total"] == before


async def test_runs_get_audit_block_of_an_audit_that_never_started_is_unavailable(
    api, run_monitor, store, project_registry, registry, tmp_path
):
    project, run_id = await _seeded_usage_project(
        store, project_registry, registry, tmp_path, "ws-audit-pending"
    )
    _seed_legacy_audit_option(run_monitor, run_id, ("robustness",), 2)
    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws, {"type": "runs.get", "run_id": run_id, "project_id": project.id}
        )

    audit = resp["run"]["audit"]
    assert audit["status"] == "unavailable"
    assert "deep-audit" in audit["status_reason"]
    assert audit["progress"] == {"done": 0, "total": 0}
    assert audit["verdicts"] == []
    assert audit["token_cost"]["total"] is None


async def test_node_history_get_carries_the_executions_verdicts_and_its_audit_cost(
    api, run_monitor, store, project_registry, registry, tmp_path
):
    project, run_id = await _seeded_usage_project(
        store, project_registry, registry, tmp_path, "ws-audit-history"
    )
    _seed_audit_verdicts(run_monitor, run_id)
    async with await _connect(api) as ws:
        audited = await _send_recv(
            ws, {"type": "node_history.get", "project_id": project.id, "node_run_id": "nr-plan"}
        )
        plain = await _send_recv(
            ws, {"type": "node_history.get", "project_id": project.id, "node_run_id": "nr-review"}
        )

    assert [(v["scope"], v["verdict"]) for v in audited["audit_verdicts"]] == [
        ("intent", "pass"),
        ("fit", "finding"),
    ]
    assert audited["audit_tokens"]["total"] == 87
    assert all("audit_tokens" not in verdict for verdict in audited["audit_verdicts"])
    assert plain["audit_verdicts"] == []
    assert plain["audit_tokens"] is None


async def test_an_execution_no_auditor_session_judged_carries_null_audit_tokens(
    api, run_monitor, store, project_registry, registry, tmp_path
):
    """bug-005 / arch-002: an execution whose verdicts are all cached or unauditable has no cost."""
    project, run_id = await _seeded_usage_project(
        store, project_registry, registry, tmp_path, "ws-audit-null-tokens"
    )
    _seed_audit_verdicts(run_monitor, run_id)
    insert_audit_verdict(
        run_monitor,
        run_id,
        "nr-review",
        "intent",
        1,
        "cached",
        reason="Reused the pass verdict of node run nr-old: meets purpose",
        cached_from_node_run_id="nr-old",
        cached_verdict="pass",
    )
    insert_audit_verdict(
        run_monitor, run_id, "nr-review", "fit", 1, "unauditable", reason="node type not recorded"
    )
    async with await _connect(api) as ws:
        run = await _send_recv(ws, {"type": "runs.get", "run_id": run_id, "project_id": project.id})
        history = await _send_recv(
            ws, {"type": "node_history.get", "project_id": project.id, "node_run_id": "nr-review"}
        )

    tokens_by_node_run = {
        node_run["id"]: node_run["audit_tokens"] for node_run in run["run"]["node_runs"]
    }
    assert tokens_by_node_run["nr-review"] is None
    assert tokens_by_node_run["nr-plan"]["total"] == 87
    assert history["audit_tokens"] is None


async def _drain_frames(ws) -> list[dict]:
    frames = []
    while True:
        try:
            frames.append(json.loads(await asyncio.wait_for(ws.recv(), timeout=0.3)))
        except asyncio.TimeoutError:
            return frames


@pytest.mark.parametrize("scope", ["run", "pipeline", "project"])
@pytest.mark.usefixtures("manual_state_poll")
async def test_run_audit_changed_is_pushed_once_per_change(
    scope, api, run_monitor, store, project_registry, registry, tmp_path
):
    project, run_id = await _seeded_usage_project(
        store, project_registry, registry, tmp_path, f"ws-audit-event-{scope}"
    )
    pipeline_id = run_monitor.get_run_raw(run_id)["pipeline_id"]
    scope_id = {"run": run_id, "pipeline": pipeline_id, "project": project.id}[scope]
    upsert_run_audit(run_monitor, run_id, "running", items_total=4, items_done=1)

    async with await _connect(api) as ws:
        await _send_recv(ws, {"type": "runs.subscribe", "scope": scope, "scope_id": scope_id})
        await _drain_frames(ws)
        await api._check_run_state_changes()
        first = [f for f in await _drain_frames(ws) if f["type"] == "run_audit_changed"]
        await api._check_run_state_changes()
        repeated = [f for f in await _drain_frames(ws) if f["type"] == "run_audit_changed"]
        upsert_run_audit(run_monitor, run_id, "completed", items_done=4)
        await api._check_run_state_changes()
        changed = [f for f in await _drain_frames(ws) if f["type"] == "run_audit_changed"]

    assert len(first) == 1
    assert first[0]["run_id"] == run_id
    assert first[0]["pipeline_id"] == pipeline_id
    assert first[0]["audit"] == {"status": "running", "progress": {"done": 1, "total": 4}}
    if scope == "project":
        assert first[0]["project_id"] == project.id
    assert repeated == []
    assert [f["audit"] for f in changed] == [
        {"status": "completed", "progress": {"done": 4, "total": 4}}
    ]


# -- UI wire-shape fixture for the run audit (REQ-PIPELINE-107 AC-006) ----------------


@pytest.mark.usefixtures("manual_state_poll")
async def test_run_audit_ui_fixture_matches_real_wire(
    api, run_monitor, store, project_registry, registry, tmp_path
):
    """The Flutter run-audit MockServer fixtures are the server's own replies.

    One audited run with a sub-run node: `runs.get` while the audit is running and
    once it completed, `runs.dag` for both scopes, `node_history.get` of the sub-run
    execution and the `run_audit_changed` push. Set REGENERATE_UI_FIXTURES=1 to
    rewrite `server/artalized_server/wire_fixtures/run_audit_wire.json`; the default run fails
    when the checked-in fixture has drifted from the wire.
    """
    import os

    ws_dir = tmp_path / "ws-audit-fixture"
    ws_dir.mkdir()
    project = project_registry.register("ws-audit-fixture", str(ws_dir))
    pipeline = registry.register(str(ws_dir), "pipeline.yaml")
    run_id = "run-audit-1"
    check_body = {"nodes": [{"id": "check", "type": "script", "config": {}}], "edges": []}
    snapshot_id = run_monitor.save_dag_snapshot(
        pipeline.id,
        [
            {"id": "plan", "type": "agent", "config": {}},
            {"id": "invoke", "type": "pipeline", "config": {"pipeline": "inner"}},
        ],
        [{"source": "plan", "target": "invoke"}],
        {"invoke": check_body},
    )
    conn = sqlite3.connect(store._db_path)
    conn.execute("PRAGMA foreign_keys = OFF")
    conn.execute(
        "INSERT INTO branches (id, pipeline_id, branch_name, max_concurrent_runs, "
        "on_cap_reached, created_at) VALUES ('b-audit', ?, 'main', 1, 'queue', '2026-01-01Z')",
        (pipeline.id,),
    )
    conn.execute(
        "INSERT INTO runs (id, pipeline_id, branch_id, run_number, trigger_source, "
        "dag_snapshot_id, status, start_timestamp, end_timestamp) "
        "VALUES (?, ?, 'b-audit', 1, 'api', ?, 'completed', '2026-04-01T00:00:00Z', "
        "'2026-04-01T00:00:09Z')",
        (run_id, pipeline.id, snapshot_id),
    )
    for row_id, node_id, scope, depth, identity, second in (
        ("nr-plan", "plan", run_id, 0, "artalized:audited/plan", "01"),
        ("nr-invoke", "invoke", run_id, 0, "artalized:audited/invoke", "02"),
        ("nr-check", "check", f"{run_id}/invoke", 1, "artalized:inner/check", "03"),
    ):
        conn.execute(
            "INSERT INTO node_runs (id, run_id, node_id, status, start_timestamp, "
            "end_timestamp, variable_scope, sub_run_depth, node_identity, definition_hash) "
            "VALUES (?, ?, ?, 'completed', ?, ?, ?, ?, ?, ?)",
            (
                row_id,
                run_id,
                node_id,
                f"2026-04-01T00:00:{second}Z",
                f"2026-04-01T00:00:{second}Z",
                scope,
                depth,
                identity,
                f"hash-{node_id}",
            ),
        )
    conn.commit()
    conn.close()

    auditor = run_monitor.create_run(
        "auditor-pipeline",
        run_monitor.get_or_create_branch("auditor-pipeline", "main")["id"],
        "api",
        "snap-aud",
    )
    conn = sqlite3.connect(store._db_path)
    conn.execute(
        "INSERT INTO node_runs (id, run_id, node_id, short_id, status, start_timestamp) "
        "VALUES ('auditor-nr', ?, 'audit_item', 'audit_item', 'completed', '2026-01-01T00:00:00Z')",
        (auditor["id"],),
    )
    conn.execute(
        "INSERT INTO node_run_usage (id, run_id, node_run_id, node_id, attempt_number, "
        "invocation_kind, outcome_status, usage_reported, usage_input_tokens, "
        "usage_output_tokens, created_at) VALUES ('audit-u1', ?, 'auditor-nr', 'audit_item', 1, "
        "'agent_node', 'completed', 1, 120, 30, '2026-01-01T00:00:01Z')",
        (auditor["id"],),
    )
    conn.commit()
    conn.close()

    _seed_legacy_audit_option(run_monitor, run_id, SCOPES, 3)
    insert_audit_verdict(
        run_monitor, run_id, "nr-plan", "intent", 1, "pass", reason="meets its contract",
        audit_node_run_id="auditor-nr",
    )  # fmt: skip
    insert_audit_verdict(
        run_monitor, run_id, "nr-plan", "fit", 1, "finding", severity="info",
        reason="mechanical work in an agent node", origin="projection_or_topology",
        handbook_rule="node-type-selection", proposal="Replace the plan node with a script node.",
        evidence=[{"kind": "node_run", "id": "nr-plan"}],
        audit_node_run_id="auditor-nr",
    )  # fmt: skip
    # One auditor session per execution: plan's cost is recorded once, on plan.
    record_audit_cost(run_monitor, run_id, "nr-plan", "auditor-nr", {"input": 70, "output": 18})
    upsert_run_audit(
        run_monitor, run_id, "running", audit_run_id=auditor["id"], scopes=list(SCOPES),
        agent_sample=3, items_total=5, items_done=2,
    )  # fmt: skip

    async def _capture(ws, message: dict) -> dict:
        reply = await _send_recv(ws, message)
        return {key: value for key, value in reply.items() if key != "request_id"}

    runs_get = {"type": "runs.get", "run_id": run_id, "project_id": project.id}
    async with await _connect(api) as ws:
        await _send_recv(ws, {"type": "runs.subscribe", "scope": "project", "scope_id": project.id})
        await _drain_frames(ws)
        await api._check_run_state_changes()
        pushed = [f for f in await _drain_frames(ws) if f["type"] == "run_audit_changed"]
        running = await _capture(ws, runs_get)

        insert_audit_verdict(
            run_monitor, run_id, "nr-plan", "efficiency", 1, "unauditable",
            reason="insufficient history: 2 executions of this definition",
        )  # fmt: skip
        insert_audit_verdict(
            run_monitor, run_id, "nr-check", "correctness", 1, "finding", severity="fail",
            reason="the exit status of the command is ignored",
            evidence=[{"kind": "node_run", "id": "nr-check"}],
            audit_node_run_id="auditor-check",
        )  # fmt: skip
        insert_audit_verdict(
            run_monitor, run_id, "nr-check", "robustness", 1, "finding", severity="warn",
            reason="finished within 5 percent of its timeout",
            audit_node_run_id="auditor-check",
        )  # fmt: skip
        record_audit_cost(
            run_monitor, run_id, "nr-check", "auditor-check", {"input": 50, "output": 12}
        )
        # A finding reused from an earlier execution is still a finding (arch-001).
        insert_audit_verdict(
            run_monitor, run_id, "nr-plan", "correctness", 1, "cached", severity="warn",
            reason="Reused the finding verdict of node run nr-plan-earlier: a field is dropped",
            evidence=[{"kind": "audit_cache", "definition_hash": "hash-plan",
                       "inputs_digest": None, "source_node_run_id": "nr-plan-earlier"}],
            cached_from_node_run_id="nr-plan-earlier", cached_verdict="finding",
        )  # fmt: skip
        upsert_run_audit(run_monitor, run_id, "completed", items_done=5)
        completed = await _capture(ws, runs_get)
        dag_top = await _capture(
            ws, {"type": "runs.dag", "run_id": run_id, "project_id": project.id}
        )
        dag_invoke = await _capture(
            ws,
            {
                "type": "runs.dag",
                "run_id": run_id,
                "project_id": project.id,
                "variable_scope": f"{run_id}/invoke",
            },
        )
        history_check = await _capture(
            ws, {"type": "node_history.get", "project_id": project.id, "node_run_id": "nr-check"}
        )

    assert len(pushed) == 1
    captured = {
        "run_audit_changed": pushed[0],
        "runs_get_running": running,
        "runs_get_completed": completed,
        "runs_dag_top": dag_top,
        "runs_dag_invoke": dag_invoke,
        "node_history_get_check": history_check,
    }
    # Registration mints random ids; the fixture pins stable stand-ins.
    stable_ids = {
        project.id: "project-audit-1",
        pipeline.id: "pipeline-audit-1",
        auditor["id"]: "audit-run-1",
        snapshot_id: "snapshot-audit-1",
    }
    text = json.dumps(captured)
    for random_id, stable_id in stable_ids.items():
        text = text.replace(random_id, stable_id)
    captured = json.loads(text)
    fixture_path = _TOKEN_WIRE_FIXTURE_DIR / "run_audit_wire.json"
    rendered = json.dumps(captured, indent=2, sort_keys=False) + "\n"
    if os.environ.get("REGENERATE_UI_FIXTURES"):
        fixture_path.write_text(rendered)
    assert json.loads(fixture_path.read_text()) == captured


# -- Wire-shape fixture for the supervision fields (REQ-CLI-035 AC-006) -------------


@pytest.mark.usefixtures("manual_state_poll")
async def test_supervision_wire_fixture_matches_real_wire(
    api, run_monitor, store, project_registry, registry, tmp_path
):
    """The fake-server and CLI supervision payloads are the server's own replies.

    One run paused at a choice dialog that the engine re-asked after a refused answer,
    one node run that streamed output, a recorded watchdog state and an incident that
    spent watchdog budget: `runs.get`, `hitl.get`, `hitl.history` and `incidents.list`.
    Set REGENERATE_UI_FIXTURES=1 to rewrite
    `server/artalized_server/wire_fixtures/supervision_wire.json`; the default run fails when the
    checked-in fixture has drifted from the wire.
    """
    import os

    ws_dir = tmp_path / "ws-supervision-fixture"
    ws_dir.mkdir()
    project = project_registry.register("ws-supervision-fixture", str(ws_dir))
    pipeline = registry.register(str(ws_dir), "pipeline.yaml")
    run_id = "run-supervision-1"
    snapshot_id = run_monitor.save_dag_snapshot(
        pipeline.id,
        [{"id": "narrate", "type": "agent", "config": {}}, {"id": "pick", "type": "script"}],
        [{"source": "narrate", "target": "pick"}],
        {},
    )
    conn = sqlite3.connect(store._db_path)
    conn.execute("PRAGMA foreign_keys = OFF")
    conn.execute(
        "INSERT INTO branches (id, pipeline_id, branch_name, max_concurrent_runs, "
        "on_cap_reached, created_at) VALUES ('b-sup', ?, 'main', 1, 'queue', '2026-01-01Z')",
        (pipeline.id,),
    )
    conn.execute(
        "INSERT INTO runs (id, pipeline_id, branch_id, run_number, trigger_source, "
        "dag_snapshot_id, status, start_timestamp, watchdog_state) "
        "VALUES (?, ?, 'b-sup', 1, 'api', ?, 'running', '2026-04-01T00:00:00Z', ?)",
        (
            run_id,
            pipeline.id,
            snapshot_id,
            '{"active": true, "enabled": true, "inactive_reason": null}',
        ),
    )
    for node_run_id, node_id, status, second in (
        ("nr-narrate", "narrate", "completed", "01"),
        ("nr-pick", "pick", "hitl_needed", "02"),
    ):
        conn.execute(
            "INSERT INTO node_runs (id, run_id, node_id, short_id, status, start_timestamp, "
            "variable_scope) VALUES (?, ?, ?, ?, ?, ?, ?)",
            (node_run_id, run_id, node_id, node_id, status, f"2026-04-01T00:00:{second}Z", run_id),
        )
    conn.execute(
        "INSERT INTO node_run_output_chunks (id, node_run_id, run_id, seq, stream, content, "
        "created_at) VALUES ('chunk-1', 'nr-narrate', ?, 0, 'stdout', 'Hello', "
        "'2026-04-01T00:00:03Z')",
        (run_id,),
    )
    conn.commit()
    conn.close()

    first = HitLItem.new(
        pipeline.id, "Confirm to continue?", run_id=run_id, node_run_id="nr-pick",
        node_label="pick", turn_index=0,
    )  # fmt: skip
    first.status = HitLStatus.RESOLVED
    first.response = "maybe"
    first.created_at = "2026-04-01T00:00:04+00:00"
    second = HitLItem.new(
        pipeline.id,
        "Confirm to continue?\n\n(Invalid answer. Please choose one of: yes, no.)",
        run_id=run_id, node_run_id="nr-pick", node_label="pick", turn_index=1,
    )  # fmt: skip
    second.reprompt = True
    second.created_at = "2026-04-01T00:00:06+00:00"
    store.save_hitl_item(first)
    store.save_hitl_item(second)

    run_monitor.record_incident(
        run_id=run_id,
        pipeline_id="pipeline-supervision",
        failure_reason="Script node 'deploy' exited with code 2",
        node_id="deploy",
        node_type="script",
    )
    with run_monitor._connect() as conn:
        conn.execute(
            "UPDATE engine_incidents SET budget_consumed = 1234, attempts = 2, "
            "created_at = '2026-04-01T00:00:07Z', last_occurred_at = '2026-04-01T00:00:07Z' "
            "WHERE run_id = ?",
            (run_id,),
        )

    async def _capture(ws, message: dict) -> dict:
        reply = await _send_recv(ws, message)
        return {key: value for key, value in reply.items() if key != "request_id"}

    async with await _connect(api) as ws:
        runs_get = await _capture(
            ws, {"type": "runs.get", "run_id": run_id, "project_id": project.id}
        )
        await ws.send(json.dumps({"type": "hitl.get", "run_id": run_id, "node_run_id": "nr-pick"}))
        chunks = await _recv_hitl_chunks(ws)
        history = await _capture(ws, {"type": "hitl.history", "run_id": run_id, "node_id": "pick"})
        incidents = await _capture(ws, {"type": "incidents.list", "run_id": run_id})

    assert len(chunks) == 1
    captured = {
        "runs_get": runs_get,
        "hitl_get_chunk": {k: v for k, v in chunks[0].items() if k != "request_id"},
        "hitl_history": history,
        "incidents_list": incidents,
    }
    stable_ids = {
        project.id: "project-supervision-1",
        pipeline.id: "pipeline-supervision-1",
        snapshot_id: "snapshot-supervision-1",
    }
    text = json.dumps(captured)
    for random_id, stable_id in stable_ids.items():
        text = text.replace(random_id, stable_id)
    captured = json.loads(text)
    fixture_path = _TOKEN_WIRE_FIXTURE_DIR / "supervision_wire.json"
    rendered = json.dumps(captured, indent=2, sort_keys=False) + "\n"
    if os.environ.get("REGENERATE_UI_FIXTURES"):
        fixture_path.write_text(rendered)
    assert json.loads(fixture_path.read_text()) == captured


# -- REQ-UI-114: a node under Agent Watchdog recovery reads `recovering` -------


def _seed_recovering_node_run(
    db_path: Path,
    run_id: str,
    *,
    node_run_id: str = "nr-recovering",
    node_id: str = "build",
    attempt: int = 1,
    max_attempts: int = 2,
    binding: str = "skill",
    pid: int | None = None,
) -> None:
    """Write the row shape `IdentityStore.record_node_run_recovery` leaves."""
    conn = sqlite3.connect(db_path)
    conn.execute("PRAGMA foreign_keys = OFF")
    conn.execute(
        "INSERT INTO node_runs "
        "(id, run_id, node_id, status, start_timestamp, failure_reason, pid, variable_scope, "
        "recovery_attempt, recovery_max_attempts, recovery_binding) "
        "VALUES (?, ?, ?, 'recovering', '2026-04-01T00:00:05Z', 'step failed', ?, ?, ?, ?, ?)",
        (node_run_id, run_id, node_id, pid, run_id, attempt, max_attempts, binding),
    )
    conn.commit()
    conn.close()


def _bump_recovery_attempt(db_path: Path, node_run_id: str, attempt: int) -> None:
    conn = sqlite3.connect(db_path)
    conn.execute("UPDATE node_runs SET recovery_attempt = ? WHERE id = ?", (attempt, node_run_id))
    conn.commit()
    conn.close()


@pytest.mark.parametrize("binding", ["skill", "pipeline"])
async def test_runs_get_and_runs_dag_report_a_recovering_node_with_its_counter(
    api, run_monitor, store, project_registry, registry, tmp_path, binding
):
    ws_dir = tmp_path / f"ws-recovering-{binding}"
    ws_dir.mkdir()
    project = project_registry.register(f"recovering-{binding}", str(ws_dir))
    pipeline = registry.register(str(ws_dir), "pipeline.yaml")
    run_id = _seed_run_data(store._db_path, pipeline.id, project.id)["run_id"]
    _seed_recovering_node_run(store._db_path, run_id, binding=binding)

    async with await _connect(api) as ws:
        run_resp = await _send_recv(
            ws, {"type": "runs.get", "run_id": run_id, "project_id": project.id}
        )
        dag_resp = await _send_recv(
            ws, {"type": "runs.dag", "run_id": run_id, "project_id": project.id}
        )

    expected = {"attempt": 1, "max_attempts": 2, "binding": binding}
    node_runs = {nr["id"]: nr for nr in run_resp["run"]["node_runs"]}
    assert node_runs["nr-recovering"]["status"] == "recovering"
    assert node_runs["nr-recovering"]["recovery"] == expected
    assert node_runs["nr-recovering"]["failure_reason"] == "step failed"
    assert node_runs["nr-1"]["recovery"] is None
    build = next(node for node in dag_resp["dag"]["nodes"] if node["id"] == "build")
    assert build["run_state"] == "recovering"
    assert build["recovery"] == expected
    assert build["failure_reason"] == "step failed"


@pytest.mark.usefixtures("manual_state_poll")
async def test_node_run_state_changed_broadcasts_each_recovery_attempt(
    api, run_monitor, store, project_registry, registry, tmp_path
):
    ws_dir = tmp_path / "ws-recovering-push"
    ws_dir.mkdir()
    project = project_registry.register("recovering-push", str(ws_dir))
    pipeline = registry.register(str(ws_dir), "pipeline.yaml")
    run_id = _seed_run_data(store._db_path, pipeline.id, project.id)["run_id"]
    _seed_recovering_node_run(store._db_path, run_id)

    async with await _connect(api) as ws:
        await _send_recv(ws, {"type": "runs.subscribe", "scope": "run", "scope_id": run_id})
        replay_frames = await _drain_frames(ws)
        await api._check_run_state_changes()
        first_poll = await _drain_frames(ws)
        _bump_recovery_attempt(store._db_path, "nr-recovering", 2)
        await api._check_run_state_changes()
        second_poll = await _drain_frames(ws)

    def recovering_frames(frames: list[dict]) -> list[dict]:
        return [
            f
            for f in frames
            if f.get("type") == "node_run_state_changed" and f["node_run_id"] == "nr-recovering"
        ]

    replayed = recovering_frames(replay_frames)
    assert replayed[0]["status"] == "recovering"
    assert replayed[0]["recovery"] == {"attempt": 1, "max_attempts": 2, "binding": "skill"}
    first = recovering_frames(first_poll)
    assert first[0]["status"] == "recovering"
    assert first[0]["recovery"]["attempt"] == 1
    completed_build = next(
        f
        for f in first_poll
        if f.get("type") == "node_run_state_changed" and f["node_run_id"] == "nr-1"
    )
    assert completed_build["recovery"] is None
    second = recovering_frames(second_poll)
    assert len(second) == 1, "the next attempt broadcasts though the status stays recovering"
    assert second[0]["status"] == "recovering"
    assert second[0]["recovery"]["attempt"] == 2


async def test_runs_pause_leaves_a_recovering_node_alone(
    api, run_monitor, store, project_registry, registry, tmp_path
):
    ws_dir = tmp_path / "ws-recovering-pause"
    ws_dir.mkdir()
    project = project_registry.register("recovering-pause", str(ws_dir))
    pipeline = registry.register(str(ws_dir), "pipeline.yaml")
    run_id = _seed_run_data(store._db_path, pipeline.id, project.id)["run_id"]
    proc = _spawn_sleeper()
    try:
        _seed_recovering_node_run(store._db_path, run_id, pid=proc.pid)
        async with await _connect(api) as ws:
            resp = await _send_recv(
                ws, {"type": "runs.pause", "run_id": run_id, "project_id": project.id}
            )
        assert resp["type"] == "runs.pause_ok"
        assert resp["suspended_node_run_ids"] == []
        assert run_monitor.get_node_run("nr-recovering")["status"] == "recovering"
    finally:
        _reap_sleeper(proc)


async def test_pause_node_rejects_a_recovering_node(
    api, run_monitor, store, project_registry, registry, tmp_path
):
    seeded = _seed_pause_workspace(store, registry, project_registry, tmp_path, "ws-recovering-pn")
    proc = _spawn_sleeper()
    try:
        _seed_recovering_node_run(store._db_path, seeded["run_id"], pid=proc.pid)
        async with await _connect(api) as ws:
            resp = await _send_recv(
                ws, {"type": "debug.pause_node", "node_run_id": "nr-recovering"}
            )
        assert resp["type"] == "error"
        assert resp["code"] == "invalid_status"
        assert resp["status"] == "recovering"
    finally:
        _reap_sleeper(proc)


def _seed_recovered_node_run(db_path: Path, run_id: str, *, end_timestamp: str) -> None:
    """A node run that recovered entirely between two polls: terminal, counter set."""
    conn = sqlite3.connect(db_path)
    conn.execute("PRAGMA foreign_keys = OFF")
    conn.execute(
        "INSERT INTO node_runs "
        "(id, run_id, node_id, status, start_timestamp, end_timestamp, variable_scope, "
        "recovery_attempt, recovery_max_attempts, recovery_binding) "
        "VALUES ('nr-recovered', ?, 'build', 'completed', ?, ?, ?, 1, 1, 'skill')",
        (run_id, end_timestamp, end_timestamp, run_id),
    )
    conn.commit()
    conn.close()


@pytest.mark.parametrize(
    ("seconds_ago", "expected_statuses"),
    [(0, ["recovering", "completed"]), (3600, ["completed"])],
)
@pytest.mark.usefixtures("manual_state_poll")
async def test_a_recovery_shorter_than_one_poll_is_still_announced(
    api, run_monitor, store, project_registry, registry, tmp_path, seconds_ago, expected_statuses
):
    """REQ-UI-114 AC-007: a recovery that starts and ends between two polls never
    shows `recovering` in `node_runs` at poll time; the persisted counter proves
    it happened, so the poll loop announces `recovering` before the terminal
    frame. A recovery that ended long ago (a late subscriber to an old run) is
    not replayed."""
    from datetime import UTC, datetime, timedelta

    ws_dir = tmp_path / f"ws-recovered-{seconds_ago}"
    ws_dir.mkdir()
    project = project_registry.register(f"recovered-{seconds_ago}", str(ws_dir))
    pipeline = registry.register(str(ws_dir), "pipeline.yaml")
    run_id = _seed_run_data(store._db_path, pipeline.id, project.id)["run_id"]
    ended = (datetime.now(UTC) - timedelta(seconds=seconds_ago)).isoformat().replace("+00:00", "Z")

    async with await _connect(api) as ws:
        await _send_recv(ws, {"type": "runs.subscribe", "scope": "run", "scope_id": run_id})
        await _drain_frames(ws)
        _seed_recovered_node_run(store._db_path, run_id, end_timestamp=ended)
        await api._check_run_state_changes()
        poll_frames = await _drain_frames(ws)

    frames = [
        f
        for f in poll_frames
        if f.get("type") == "node_run_state_changed" and f["node_run_id"] == "nr-recovered"
    ]
    assert [f["status"] for f in frames] == expected_statuses
    assert all(
        f["recovery"] == {"attempt": 1, "max_attempts": 1, "binding": "skill"} for f in frames
    )


# ---------------------------------------------------------------------------
# REQ-SERVER-043: a registration is resolved when it is triggered
# ---------------------------------------------------------------------------

_REQUIRED_INPUT_PIPELINE = (
    "pipeline:\n"
    "  id: needs-tag\n"
    "  inputs:\n"
    "    tag:\n"
    "      type: text\n"
    "      label: Tag\n"
    "      source: external\n"
    "  nodes:\n"
    "    s:\n"
    "      type: script\n"
    "      script: x.sh\n"
)


async def _registered_pack_pipeline_after_restart(
    shared: tuple, tmp_path: Path, monkeypatch, remove_before_restart: bool
):
    """Register a pack pipeline, optionally remove its file, restart and return the pieces."""
    workspace = tmp_path / "ws"
    workspace.mkdir()
    shared[3].register(name="demo", workspace_path=str(workspace))
    pack_source = _ship_platform_pack(
        tmp_path,
        monkeypatch,
        "reference",
        {"pipelines/with-inputs.yaml": _PACK_ADDRESS_INPUTS_PIPELINE},
    )
    first_server = _server_over(shared, tmp_path)
    await first_server.start(host="127.0.0.1", port=0)
    async with await _connect(first_server) as ws:
        reg = await _send_recv(
            ws,
            {
                "type": "register_pipeline",
                "workspace": str(workspace),
                "pipeline_config": "reference:pipelines/with-inputs.yaml",
            },
        )
    await first_server.stop()
    pipeline_file = pack_source / "reference" / "pipelines" / "with-inputs.yaml"
    if remove_before_restart:
        pipeline_file.unlink()
    second_server = _server_over(shared, tmp_path)
    await second_server.start(host="127.0.0.1", port=0)
    _record_runner_calls(second_server)
    return second_server, reg["pipeline_id"], pipeline_file


async def test_a_registration_unresolved_at_start_runs_once_its_file_returns(
    registry,
    store,
    runner,
    project_registry,
    run_monitor,
    deployer,
    verifier,
    session_store,
    tmp_path,
    monkeypatch,
):
    """REQ-SERVER-043 AC-001: the file returns after start; no restart or re-registration."""
    shared = (
        registry,
        store,
        runner,
        project_registry,
        run_monitor,
        deployer,
        verifier,
        session_store,
    )
    server, pipeline_id, pipeline_file = await _registered_pack_pipeline_after_restart(
        shared, tmp_path, monkeypatch, remove_before_restart=True
    )
    try:
        async with await _connect(server) as ws:
            refused = await _send_recv(
                ws,
                {"type": "trigger_pipeline", "pipeline_id": pipeline_id, "inputs": {"tag": "A"}},
            )
            pipeline_file.write_text(_PACK_ADDRESS_INPUTS_PIPELINE)
            missing_input = await _send_recv(
                ws, {"type": "trigger_pipeline", "pipeline_id": pipeline_id, "inputs": {}}
            )
            accepted = await _send_recv(
                ws,
                {"type": "trigger_pipeline", "pipeline_id": pipeline_id, "inputs": {"tag": "A"}},
            )
    finally:
        await server.stop()

    assert refused["code"] == "pipeline_unresolved"
    assert missing_input["code"] == "invalid_input"
    assert accepted["type"] == "pipeline_triggered", accepted


async def test_a_registration_resolved_at_start_is_refused_when_its_file_goes_and_runs_when_back(
    registry,
    store,
    runner,
    project_registry,
    run_monitor,
    deployer,
    verifier,
    session_store,
    tmp_path,
    monkeypatch,
):
    """REQ-SERVER-043 AC-002: refused with no runs row while absent, accepted once restored."""
    shared = (
        registry,
        store,
        runner,
        project_registry,
        run_monitor,
        deployer,
        verifier,
        session_store,
    )
    server, pipeline_id, pipeline_file = await _registered_pack_pipeline_after_restart(
        shared, tmp_path, monkeypatch, remove_before_restart=False
    )
    try:
        pipeline_file.unlink()
        async with await _connect(server) as ws:
            refused = await _send_recv(
                ws,
                {"type": "trigger_pipeline", "pipeline_id": pipeline_id, "inputs": {"tag": "A"}},
            )
            runs_after_refusal, _ = run_monitor.list_runs(
                pipeline_id, project_registry.list()[0].id
            )
            pipeline_file.write_text(_PACK_ADDRESS_INPUTS_PIPELINE)
            accepted = await _send_recv(
                ws,
                {"type": "trigger_pipeline", "pipeline_id": pipeline_id, "inputs": {"tag": "A"}},
            )
    finally:
        await server.stop()

    assert refused["code"] == "pipeline_unresolved"
    assert pipeline_id in refused["message"]
    assert "reference:pipelines/with-inputs.yaml" in refused["message"]
    assert "looked for" in refused["message"]
    assert not runs_after_refusal
    assert accepted["type"] == "pipeline_triggered", accepted


async def test_a_workspace_path_file_written_after_start_is_validated_on_trigger(
    api, tmp_path, monkeypatch
):
    """REQ-SERVER-043 AC-003: the schema is that of the file as triggered; unchanged is not re-scanned."""
    workspace = tmp_path / "ws-late"
    workspace.mkdir()
    _record_runner_calls(api)
    async with await _connect(api) as ws:
        reg = await _send_recv(
            ws,
            {
                "type": "register_pipeline",
                "workspace": str(workspace),
                "pipeline_config": "late.yaml",
            },
        )
        (workspace / "late.yaml").write_text(_REQUIRED_INPUT_PIPELINE)
        scans: list[Path] = []
        original_scan = api._scan_for_registration

        async def counting_scan(yaml_path, *, require_readable):
            scans.append(yaml_path)
            return await original_scan(yaml_path, require_readable=require_readable)

        monkeypatch.setattr(api, "_scan_for_registration", counting_scan)
        refused = await _send_recv(
            ws, {"type": "trigger_pipeline", "pipeline_id": reg["pipeline_id"], "inputs": {}}
        )
        await _send_recv(
            ws,
            {"type": "trigger_pipeline", "pipeline_id": reg["pipeline_id"], "inputs": {"tag": "A"}},
        )
        await _send_recv(
            ws,
            {"type": "trigger_pipeline", "pipeline_id": reg["pipeline_id"], "inputs": {"tag": "B"}},
        )

    assert refused["code"] == "invalid_input"
    assert len(scans) == 1


async def test_list_pipelines_reports_a_registration_state_apart_from_status(
    api, registry, tmp_path, monkeypatch
):
    """REQ-SERVER-043 AC-005/AC-006: one entry per state; `status` keeps the last run's value."""
    workspace = tmp_path / "ws-states"
    (workspace / ".artalized" / "reference").mkdir(parents=True)
    (workspace / "ready.yaml").write_text(_REQUIRED_INPUT_PIPELINE)
    (workspace / "quarantined.yaml").write_text(_REQUIRED_INPUT_PIPELINE)
    _ship_platform_pack(
        tmp_path,
        monkeypatch,
        "reference",
        {
            "pipelines/with-inputs.yaml": _PACK_ADDRESS_INPUTS_PIPELINE,
            "manifest.json": json.dumps(
                {
                    "name": "reference",
                    "config_sources": {
                        "files": [{"file": ".artalized/reference/config.json", "scope": "project"}]
                    },
                    "builds": {
                        "no-remote": {
                            "setting": "git.remote_provider",
                            "value": "none",
                            "pipelines": [],
                            "waiting": {"with-inputs": "waits on UP-1"},
                        }
                    },
                }
            ),
        },
    )
    ready = registry.register(str(workspace), "ready.yaml")
    failed = registry.register(str(workspace), "quarantined.yaml")
    registry.set_failed(failed.id, "boom")
    quarantined = registry.register(str(workspace), "quarantined-too.yaml")
    registry.set_quarantined(quarantined.id, True)
    unresolved = registry.register(str(workspace), "gone.yaml")
    waiting = registry.register(str(workspace), "reference:pipelines/with-inputs.yaml")
    (workspace / ".artalized" / "reference" / "config.json").write_text(
        json.dumps({"git": {"remote_provider": "none"}})
    )

    async with await _connect(api) as ws:
        resp = await _send_recv(ws, {"type": "list_pipelines"})

    by_id = {entry["id"]: entry for entry in resp["pipelines"]}
    assert by_id[ready.id]["registration"] == {"state": "ready", "message": None}
    assert by_id[ready.id]["status"] == "registered"
    assert by_id[failed.id]["status"] == "failed"
    assert by_id[failed.id]["registration"]["state"] == "ready"
    assert by_id[quarantined.id]["registration"]["state"] == "quarantined"
    assert by_id[quarantined.id]["registration"]["message"]
    assert by_id[unresolved.id]["registration"]["state"] == "unresolved"
    assert unresolved.id in by_id[unresolved.id]["registration"]["message"]
    assert by_id[waiting.id]["registration"]["state"] == "waiting_build"
    assert "waits on UP-1" in by_id[waiting.id]["registration"]["message"]
