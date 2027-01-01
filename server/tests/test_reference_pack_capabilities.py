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

"""The shipped reference pack's capabilities, end to end through the generic verbs.

Nothing is synthesised here: the `reference` pack in this repository is really
installed into a real git workspace, and its real handler is invoked through the
real engine CLI by the real server. That is what makes this the evidence for the
claim the primitive exists to support -- a pack serves its own logic to clients
with no engine or server code involved in serving it.

The last test states that claim directly, by adding a further capability to the
installed pack and asserting it is invocable with no source change at all.
"""

import asyncio
import importlib
import json
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path

import pytest
import websockets

from artalized_server.api import WebSocketAPI
from artalized_server.auth import SessionStore, TokenVerificationError, VerifiedIdentity
from artalized_server.pack_capabilities import CAPABILITIES_FILENAME
from artalized_server.projects import ProjectRegistry
from artalized_server.registry import PipelineRegistry
from artalized_server.run_monitor import RunMonitorStore
from artalized_server.runner import PipelineRunner
from artalized_server.store import SQLiteStateStore

REPO_ROOT = Path(__file__).resolve().parents[2]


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


@dataclass
class _Fixture:
    api: WebSocketAPI
    project_id: str
    workspace: Path


def _git(repo: Path, *args: str) -> None:
    subprocess.run(["git", *args], cwd=str(repo), check=True, capture_output=True, text=True)


def _install_reference_pack(workspace: Path) -> None:
    """Install this repository's real `reference` pack into *workspace*.

    Imported as part of its package rather than loaded as a standalone file, so
    the engine's own deploy path — including the capability-declaration gate —
    runs exactly as it does in production.
    """
    if str(REPO_ROOT / "pipeline") not in sys.path:
        sys.path.insert(0, str(REPO_ROOT / "pipeline"))
    deploy = importlib.import_module("artalized_pipeline.deploy")
    deploy.deploy_pack(REPO_ROOT, "reference", workspace)


@pytest.fixture
async def fixture(tmp_path):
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
    api._pack_watch_task.cancel()
    try:
        await api._pack_watch_task
    except asyncio.CancelledError:
        pass
    api._pack_watch_task = None

    workspace = tmp_path / "workspace"
    (workspace / ".artalized").mkdir(parents=True)
    _git(workspace, "init", "--initial-branch=main")
    _git(workspace, "config", "user.email", "test@example.com")
    _git(workspace, "config", "user.name", "Test")
    (workspace / "README.md").write_text("reference workspace\n")
    _git(workspace, "add", ".")
    _git(workspace, "commit", "-m", "initial commit")
    _install_reference_pack(workspace)

    project = ProjectRegistry(store).register("workspace", str(workspace))
    yield _Fixture(api=api, project_id=project.id, workspace=workspace)
    await api.stop()


async def _send_recv(ws, message: dict) -> dict:
    await ws.send(json.dumps(message))
    return json.loads(await ws.recv())


async def _connect(api: WebSocketAPI):
    port = api._server.sockets[0].getsockname()[1]
    ws = await websockets.connect(f"ws://127.0.0.1:{port}")
    await _send_recv(ws, {"type": "auth", "id_token": "good-token"})
    return ws


async def _drain(ws, timeout: float = 0.5) -> list[dict]:
    received: list[dict] = []
    try:
        while True:
            raw = await asyncio.wait_for(ws.recv(), timeout=timeout)
            received.append(json.loads(raw))
    except (asyncio.TimeoutError, websockets.ConnectionClosed):
        return received


# ---------------------------------------------------------------------------
# The pack as shipped
# ---------------------------------------------------------------------------


class TestTheShippedReferencePack:
    def test_it_declares_one_query_and_one_subscribe_capability(self) -> None:
        from artalized_server.pack_capabilities import (
            CapabilityKind,
            read_capabilities_file,
        )

        capabilities = read_capabilities_file(REPO_ROOT / "packs" / "reference", "reference")

        kinds = {capability.name: capability.kind for capability in capabilities}
        assert kinds["branch-graph"] is CapabilityKind.QUERY
        assert kinds["branch-graph-live"] is CapabilityKind.SUBSCRIBE

    def test_installing_it_deploys_its_declaration_and_handler(self, tmp_path) -> None:
        workspace = tmp_path / "ws"
        (workspace / ".artalized").mkdir(parents=True)

        _install_reference_pack(workspace)

        pack_root = workspace / ".artalized" / "packs-fetched" / "reference"
        assert (pack_root / CAPABILITIES_FILENAME).is_file()
        assert (pack_root / "scripts" / "branch-graph.py").is_file()


# ---------------------------------------------------------------------------
# Served end to end
# ---------------------------------------------------------------------------


class TestReferenceCapabilitiesEndToEnd:
    async def test_the_query_capability_returns_the_workspace_branches(self, fixture) -> None:
        ws = await _connect(fixture.api)

        response = await _send_recv(
            ws,
            {
                "type": "pack.query",
                "project_id": fixture.project_id,
                "pack": "reference",
                "capability": "branch-graph",
            },
        )

        assert response["type"] == "pack.query.result"
        names = [branch["name"] for branch in response["result"]["branches"]]
        assert names == ["main"]
        assert response["result"]["count"] == 1
        await ws.close()

    async def test_the_query_capability_honours_its_parameters(self, fixture) -> None:
        _git(fixture.workspace, "branch", "topic")
        ws = await _connect(fixture.api)

        response = await _send_recv(
            ws,
            {
                "type": "pack.query",
                "project_id": fixture.project_id,
                "pack": "reference",
                "capability": "branch-graph",
                "params": {"include_remote": True},
            },
        )

        names = {branch["name"] for branch in response["result"]["branches"]}
        assert names == {"main", "topic"}
        await ws.close()

    async def test_the_subscribe_capability_snapshots_then_tracks_refs(self, fixture) -> None:
        ws = await _connect(fixture.api)

        ack = await _send_recv(
            ws,
            {
                "type": "pack.subscribe",
                "project_id": fixture.project_id,
                "pack": "reference",
                "capability": "branch-graph-live",
            },
        )
        snapshot = json.loads(await ws.recv())

        assert ack["type"] == "pack.subscribed"
        assert [b["name"] for b in snapshot["result"]["branches"]] == ["main"]

        # A new branch moves the repository's refs, which is what this
        # capability declares it watches.
        _git(fixture.workspace, "branch", "topic")
        await fixture.api._check_pack_capability_watches()

        pushed = await _drain(ws)
        assert [frame["type"] for frame in pushed] == ["pack.update"]
        assert {b["name"] for b in pushed[0]["result"]["branches"]} == {"main", "topic"}
        await ws.close()

    async def test_a_working_tree_edit_does_not_wake_the_subscription(self, fixture) -> None:
        """The declared watch is refs, so unrelated file churn pushes nothing."""
        ws = await _connect(fixture.api)
        await _send_recv(
            ws,
            {
                "type": "pack.subscribe",
                "project_id": fixture.project_id,
                "pack": "reference",
                "capability": "branch-graph-live",
            },
        )
        await ws.recv()

        (fixture.workspace / "README.md").write_text("edited but not committed\n")
        await fixture.api._check_pack_capability_watches()

        assert await _drain(ws, timeout=0.25) == []
        await ws.close()


# ---------------------------------------------------------------------------
# The claim the primitive exists to support
# ---------------------------------------------------------------------------


class TestAddingACapabilityNeedsNoCoreChange:
    async def test_a_newly_declared_capability_is_immediately_invocable(self, fixture) -> None:
        """Declare a further capability in pack sources alone, then invoke it.

        No engine or server source is touched between the pack shipping this
        capability and a client reaching it — the declaration and a handler
        script are the whole of the change.
        """
        pack_root = fixture.workspace / ".artalized" / "packs-fetched" / "reference"
        handler = pack_root / "scripts" / "commit-count.py"
        handler.write_text(
            "#!/usr/bin/env python3\n"
            "import json, subprocess, sys\n"
            "json.load(sys.stdin)\n"
            "out = subprocess.run(['git', 'rev-list', '--count', 'HEAD'],\n"
            "                     capture_output=True, text=True, check=False)\n"
            "print(json.dumps({'commits': int(out.stdout.strip() or 0)}))\n"
        )
        handler.chmod(0o755)
        declaration = json.loads((pack_root / CAPABILITIES_FILENAME).read_text())
        declaration["capabilities"].append(
            {
                "name": "commit-count",
                "kind": "query",
                "handler": {"type": "script", "path": "scripts/commit-count.py"},
            }
        )
        (pack_root / CAPABILITIES_FILENAME).write_text(json.dumps(declaration))

        ws = await _connect(fixture.api)
        response = await _send_recv(
            ws,
            {
                "type": "pack.query",
                "project_id": fixture.project_id,
                "pack": "reference",
                "capability": "commit-count",
            },
        )

        assert response["type"] == "pack.query.result"
        assert response["result"] == {"commits": 1}
        await ws.close()

    def test_no_verb_is_registered_per_capability(self, fixture) -> None:
        """The dispatch table carries the family, never a capability's name."""
        pack_verbs = {verb for verb in fixture.api._handlers if verb.startswith("pack.")}

        assert pack_verbs == {"pack.query", "pack.subscribe", "pack.unsubscribe"}
        assert not any(
            "branch-graph" in verb or "commit-count" in verb for verb in fixture.api._handlers
        )
