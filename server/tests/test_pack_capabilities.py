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

"""The generic pack-capability verb family, end to end over a real workspace.

Capabilities here are declared by real pack files and served by real handler
scripts spawned through the real engine CLI. The whole point of the primitive is
that it crosses the server/engine process boundary, so a mocked invocation would
verify nothing about it.
"""

import asyncio
import json
import stat
import threading
from dataclasses import dataclass
from pathlib import Path

import pytest
import websockets

from artalized_server import api as api_module
from artalized_server.api import PACK_CAPABILITY_API_VERSION, WebSocketAPI
from artalized_server.auth import SessionStore, TokenVerificationError, VerifiedIdentity
from artalized_server.capability_client import CapabilityInvocationFailure
from artalized_server.pack_capabilities import CAPABILITIES_FILENAME
from artalized_server.projects import ProjectRegistry
from artalized_server.registry import PipelineRegistry
from artalized_server.run_monitor import RunMonitorStore
from artalized_server.runner import PipelineRunner
from artalized_server.store import SQLiteStateStore

USER_EMAIL = "user@example.com"

# Reflects its params so a test can prove the request reached the handler.
ECHO_HANDLER = """#!/usr/bin/env python3
import json, sys
params = json.load(sys.stdin)
print(json.dumps({"echoed": params, "branches": ["main", "topic"]}))
"""

FAILING_HANDLER = """#!/usr/bin/env python3
import sys
print("the handler could not read the repository", file=sys.stderr)
sys.exit(4)
"""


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


@dataclass
class _Fixture:
    api: WebSocketAPI
    project_id: str
    workspace: Path


def write_handler(path: Path, body: str) -> None:
    """Write an executable handler script, as a pack install would deploy one."""
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(body)
    path.chmod(path.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)


def install_pack(
    workspace: Path,
    pack: str,
    capabilities: list[dict],
    handlers: dict[str, str],
) -> None:
    """Materialise an installed pack directly in the workspace's deployed namespace."""
    pack_root = workspace / ".artalized" / "packs" / pack
    pack_root.mkdir(parents=True, exist_ok=True)
    (pack_root / "manifest.json").write_text(
        json.dumps({"name": pack, "supported_artalized_version": "0.1.0"})
    )
    (pack_root / CAPABILITIES_FILENAME).write_text(json.dumps({"capabilities": capabilities}))
    for name, body in handlers.items():
        write_handler(pack_root / "scripts" / name, body)


def query_decl(name: str = "branch-graph", script: str = "graph.py") -> dict:
    return {
        "name": name,
        "kind": "query",
        "handler": {"type": "script", "path": f"scripts/{script}"},
    }


def subscribe_decl(
    name: str = "branch-graph-live",
    script: str = "graph.py",
    watch: dict | None = None,
) -> dict:
    return {
        "name": name,
        "kind": "subscribe",
        "handler": {"type": "script", "path": f"scripts/{script}"},
        "watch": watch or {"type": "git.refs"},
    }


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
    workspace = tmp_path / "workspace"
    (workspace / ".artalized").mkdir(parents=True)
    project = ProjectRegistry(store).register("workspace", str(workspace))
    yield _Fixture(api=api, project_id=project.id, workspace=workspace)
    await api.stop()


def port(api: WebSocketAPI) -> int:
    return api._server.sockets[0].getsockname()[1]


async def send_recv(ws, message: dict) -> dict:
    await ws.send(json.dumps(message))
    return json.loads(await ws.recv())


async def connect(api: WebSocketAPI):
    ws = await websockets.connect(f"ws://127.0.0.1:{port(api)}")
    await send_recv(ws, {"type": "auth", "id_token": "good-token"})
    return ws


# How long to wait for a frame the server has already decided to send. Such a
# frame is late only because the machine is busy, never because it is not
# coming, so a generous bound costs nothing on a passing run and is what keeps
# the suite's verdict independent of load.
EXPECTED_FRAME_TIMEOUT = 5.0


async def drain(ws, timeout: float = 0.4, expect: int | None = None) -> list[dict]:
    """Collect frames from *ws*.

    A caller that knows how many frames a step produces MUST pass *expect*:
    reading until a silent interval turns the assertion into a race against the
    machine's load, and a frame that misses its window is not dropped but
    delivered into the next drain -- so the failure surfaces as a spurious extra
    frame in a later, unrelated assertion rather than as a missing one here.

    Without *expect* the wait ends once *timeout* passes with nothing arriving.
    That is the only honest reading of "nothing at all is coming", so it is
    reserved for asserting silence.
    """
    received: list[dict] = []
    per_frame = EXPECTED_FRAME_TIMEOUT if expect is not None else timeout
    try:
        while expect is None or len(received) < expect:
            raw = await asyncio.wait_for(ws.recv(), timeout=per_frame)
            received.append(json.loads(raw))
    except (asyncio.TimeoutError, websockets.ConnectionClosed):
        pass
    return received


# ---------------------------------------------------------------------------
# The declaration module is mirrored between the two packages
# ---------------------------------------------------------------------------


def test_the_declaration_module_matches_the_engine_copy_byte_for_byte() -> None:
    """The server and engine copies must not drift.

    The two packages cannot import each other, so the declaration model is
    duplicated. Asserting byte equality turns any drift into a build failure
    rather than a behavioural divergence discovered at runtime, when the engine
    would accept a declaration the server refuses (or the reverse).
    """
    repo_root = Path(__file__).resolve().parents[2]
    server_copy = repo_root / "server" / "artalized_server" / "pack_capabilities.py"
    engine_copy = repo_root / "pipeline" / "artalized_pipeline" / "pack_capabilities.py"

    assert server_copy.read_text() == engine_copy.read_text()


# ---------------------------------------------------------------------------
# pack.query
# ---------------------------------------------------------------------------


class TestPackQuery:
    async def test_a_declared_query_returns_its_handler_result(self, fixture) -> None:
        install_pack(fixture.workspace, "atlas", [query_decl()], {"graph.py": ECHO_HANDLER})
        ws = await connect(fixture.api)

        response = await send_recv(
            ws,
            {
                "type": "pack.query",
                "project_id": fixture.project_id,
                "pack": "atlas",
                "capability": "branch-graph",
                "params": {"depth": 3},
            },
        )

        assert response["type"] == "pack.query.result"
        assert response["pack"] == "atlas"
        assert response["capability"] == "branch-graph"
        assert response["project_id"] == fixture.project_id
        assert response["result"]["branches"] == ["main", "topic"]
        assert response["result"]["echoed"] == {"depth": 3}
        await ws.close()

    async def test_the_reply_carries_the_api_version(self, fixture) -> None:
        install_pack(fixture.workspace, "atlas", [query_decl()], {"graph.py": ECHO_HANDLER})
        ws = await connect(fixture.api)

        response = await send_recv(
            ws,
            {
                "type": "pack.query",
                "project_id": fixture.project_id,
                "pack": "atlas",
                "capability": "branch-graph",
            },
        )

        assert response["api_version"] == PACK_CAPABILITY_API_VERSION
        await ws.close()

    async def test_omitted_params_reach_the_handler_as_an_empty_object(self, fixture) -> None:
        install_pack(fixture.workspace, "atlas", [query_decl()], {"graph.py": ECHO_HANDLER})
        ws = await connect(fixture.api)

        response = await send_recv(
            ws,
            {
                "type": "pack.query",
                "project_id": fixture.project_id,
                "pack": "atlas",
                "capability": "branch-graph",
            },
        )

        assert response["result"]["echoed"] == {}
        await ws.close()

    async def test_server_info_advertises_the_api_version(self, fixture) -> None:
        ws = await connect(fixture.api)

        response = await send_recv(ws, {"type": "server.info"})

        assert response["pack_capability_api_version"] == PACK_CAPABILITY_API_VERSION
        await ws.close()


class TestPackQueryRejections:
    @pytest.mark.parametrize("field", ["project_id", "pack", "capability"])
    async def test_a_missing_addressing_field_is_refused(self, fixture, field) -> None:
        install_pack(fixture.workspace, "atlas", [query_decl()], {"graph.py": ECHO_HANDLER})
        ws = await connect(fixture.api)
        message = {
            "type": "pack.query",
            "project_id": fixture.project_id,
            "pack": "atlas",
            "capability": "branch-graph",
        }
        del message[field]

        response = await send_recv(ws, message)

        assert response["code"] == "missing_field"
        assert response["field"] == field
        await ws.close()

    async def test_an_unknown_project_is_refused(self, fixture) -> None:
        ws = await connect(fixture.api)

        response = await send_recv(
            ws,
            {
                "type": "pack.query",
                "project_id": "no-such-project",
                "pack": "atlas",
                "capability": "branch-graph",
            },
        )

        assert response["code"] == "not_found"
        assert response["field"] == "project_id"
        await ws.close()

    async def test_an_undeclared_capability_is_refused_before_invocation(self, fixture) -> None:
        install_pack(fixture.workspace, "atlas", [query_decl()], {"graph.py": ECHO_HANDLER})
        ws = await connect(fixture.api)

        response = await send_recv(
            ws,
            {
                "type": "pack.query",
                "project_id": fixture.project_id,
                "pack": "atlas",
                "capability": "not-declared",
            },
        )

        assert response["code"] == "capability_not_declared"
        await ws.close()

    async def test_an_uninstalled_pack_is_refused(self, fixture) -> None:
        ws = await connect(fixture.api)

        response = await send_recv(
            ws,
            {
                "type": "pack.query",
                "project_id": fixture.project_id,
                "pack": "never-installed",
                "capability": "branch-graph",
            },
        )

        assert response["code"] == "capability_not_declared"
        await ws.close()

    async def test_querying_a_subscribe_capability_is_refused(self, fixture) -> None:
        install_pack(fixture.workspace, "atlas", [subscribe_decl()], {"graph.py": ECHO_HANDLER})
        ws = await connect(fixture.api)

        response = await send_recv(
            ws,
            {
                "type": "pack.query",
                "project_id": fixture.project_id,
                "pack": "atlas",
                "capability": "branch-graph-live",
            },
        )

        assert response["code"] == "capability_kind_mismatch"
        assert "pack.subscribe" in response["message"]
        await ws.close()

    async def test_non_object_params_are_refused(self, fixture) -> None:
        install_pack(fixture.workspace, "atlas", [query_decl()], {"graph.py": ECHO_HANDLER})
        ws = await connect(fixture.api)

        response = await send_recv(
            ws,
            {
                "type": "pack.query",
                "project_id": fixture.project_id,
                "pack": "atlas",
                "capability": "branch-graph",
                "params": [1, 2],
            },
        )

        assert response["code"] == "invalid_params"
        await ws.close()

    async def test_a_malformed_declaration_is_refused(self, fixture) -> None:
        install_pack(fixture.workspace, "atlas", [query_decl()], {"graph.py": ECHO_HANDLER})
        (fixture.workspace / ".artalized" / "packs" / "atlas" / CAPABILITIES_FILENAME).write_text(
            json.dumps({"capabilities": [{"name": "x", "kind": "mutate"}]})
        )
        ws = await connect(fixture.api)

        response = await send_recv(
            ws,
            {
                "type": "pack.query",
                "project_id": fixture.project_id,
                "pack": "atlas",
                "capability": "x",
            },
        )

        assert response["code"] == "invalid_declaration"
        await ws.close()

    async def test_a_failing_handler_forwards_the_engine_classification(self, fixture) -> None:
        install_pack(fixture.workspace, "atlas", [query_decl()], {"graph.py": FAILING_HANDLER})
        ws = await connect(fixture.api)

        response = await send_recv(
            ws,
            {
                "type": "pack.query",
                "project_id": fixture.project_id,
                "pack": "atlas",
                "capability": "branch-graph",
            },
        )

        assert response["type"] == "error"
        assert response["code"] == "handler_failed"
        assert "could not read the repository" in response["message"]
        assert response["capability"] == "branch-graph"
        await ws.close()

    async def test_an_unsupported_api_version_is_refused(self, fixture) -> None:
        install_pack(fixture.workspace, "atlas", [query_decl()], {"graph.py": ECHO_HANDLER})
        ws = await connect(fixture.api)

        response = await send_recv(
            ws,
            {
                "type": "pack.query",
                "api_version": PACK_CAPABILITY_API_VERSION + 1,
                "project_id": fixture.project_id,
                "pack": "atlas",
                "capability": "branch-graph",
            },
        )

        assert response["code"] == "unsupported_api_version"
        assert response["api_version"] == PACK_CAPABILITY_API_VERSION
        await ws.close()

    async def test_the_current_api_version_is_accepted(self, fixture) -> None:
        install_pack(fixture.workspace, "atlas", [query_decl()], {"graph.py": ECHO_HANDLER})
        ws = await connect(fixture.api)

        response = await send_recv(
            ws,
            {
                "type": "pack.query",
                "api_version": PACK_CAPABILITY_API_VERSION,
                "project_id": fixture.project_id,
                "pack": "atlas",
                "capability": "branch-graph",
            },
        )

        assert response["type"] == "pack.query.result"
        await ws.close()


# ---------------------------------------------------------------------------
# pack.subscribe
# ---------------------------------------------------------------------------

# Counts its own invocations by appending to a file, so a test can assert that
# one detected change produced exactly one handler call however many clients
# were subscribed.
COUNTING_HANDLER = """#!/usr/bin/env python3
import json, os, sys
json.load(sys.stdin)
ledger = os.path.join(os.getcwd(), "invocations.log")
with open(ledger, "a") as f:
    f.write("x")
with open(ledger) as f:
    count = len(f.read())
print(json.dumps({"invocations": count}))
"""


async def subscribe(ws, fixture, capability: str = "branch-graph-live") -> dict:
    """Subscribe and return the acknowledgement frame."""
    return await send_recv(
        ws,
        {
            "type": "pack.subscribe",
            "project_id": fixture.project_id,
            "pack": "atlas",
            "capability": capability,
        },
    )


class TestPackSubscribe:
    async def test_subscribing_acknowledges_then_delivers_a_snapshot(self, fixture) -> None:
        install_pack(
            fixture.workspace,
            "atlas",
            [subscribe_decl(watch={"type": "fs.change", "path": "watched/*.txt"})],
            {"graph.py": ECHO_HANDLER},
        )
        ws = await connect(fixture.api)

        ack = await subscribe(ws, fixture)
        snapshot = json.loads(await ws.recv())

        assert ack["type"] == "pack.subscribed"
        assert ack["capability"] == "branch-graph-live"
        assert snapshot["type"] == "pack.update"
        assert snapshot["result"]["branches"] == ["main", "topic"]
        assert snapshot["project_id"] == fixture.project_id
        await ws.close()

    async def test_the_pushed_frame_carries_the_project_it_belongs_to(self, fixture) -> None:
        """The egress filter resolves an event's workspace from the frame itself."""
        install_pack(
            fixture.workspace,
            "atlas",
            [subscribe_decl(watch={"type": "fs.change", "path": "watched/*.txt"})],
            {"graph.py": ECHO_HANDLER},
        )
        ws = await connect(fixture.api)

        await subscribe(ws, fixture)
        snapshot = json.loads(await ws.recv())

        assert snapshot["project_id"] == fixture.project_id
        assert snapshot["api_version"] == PACK_CAPABILITY_API_VERSION
        await ws.close()

    async def test_subscribing_registers_the_subscription(self, fixture) -> None:
        install_pack(
            fixture.workspace,
            "atlas",
            [subscribe_decl(watch={"type": "fs.change", "path": "watched/*.txt"})],
            {"graph.py": ECHO_HANDLER},
        )
        ws = await connect(fixture.api)
        await subscribe(ws, fixture)
        await ws.recv()

        key = f"{fixture.project_id}|atlas|branch-graph-live"
        assert key in fixture.api._pack_subs
        await ws.close()

    async def test_subscribing_to_a_query_capability_is_refused(self, fixture) -> None:
        install_pack(fixture.workspace, "atlas", [query_decl()], {"graph.py": ECHO_HANDLER})
        ws = await connect(fixture.api)

        response = await subscribe(ws, fixture, capability="branch-graph")

        assert response["code"] == "capability_kind_mismatch"
        assert "pack.query" in response["message"]
        await ws.close()

    async def test_an_undeclared_capability_is_refused(self, fixture) -> None:
        install_pack(fixture.workspace, "atlas", [subscribe_decl()], {"graph.py": ECHO_HANDLER})
        ws = await connect(fixture.api)

        response = await subscribe(ws, fixture, capability="absent")

        assert response["code"] == "capability_not_declared"
        await ws.close()


class TestSubscribeIsParameterless:
    """A subscribe capability takes no parameters, and says so.

    One invocation serves every subscriber of a capability and scope, so a
    per-subscriber parameter could only ever shape that subscriber's own
    snapshot and would silently vanish from every update after it. Refusing the
    field is what keeps a snapshot and an update the same frame produced the
    same way.
    """

    def _install(self, fixture) -> None:
        install_pack(
            fixture.workspace,
            "atlas",
            [subscribe_decl(watch={"type": "fs.change", "path": "watched/*.txt"})],
            {"graph.py": ECHO_HANDLER},
        )

    async def _subscribe_with_params(self, ws, fixture, params) -> dict:
        return await send_recv(
            ws,
            {
                "type": "pack.subscribe",
                "project_id": fixture.project_id,
                "pack": "atlas",
                "capability": "branch-graph-live",
                "params": params,
            },
        )

    @pytest.mark.parametrize("params", [{"include_remote": True}, [1, 2], "text"])
    async def test_params_are_refused_with_the_documented_code(self, fixture, params) -> None:
        self._install(fixture)
        ws = await connect(fixture.api)

        response = await self._subscribe_with_params(ws, fixture, params)

        assert response["type"] == "error"
        assert response["code"] == "invalid_params"
        assert response["field"] == "params"
        await ws.close()

    @pytest.mark.parametrize("params", [{"include_remote": True}, [1, 2]])
    async def test_a_refused_request_leaves_no_registration_behind(self, fixture, params) -> None:
        """A rejected subscribe must not leave a live key for the poller to serve."""
        self._install(fixture)
        ws = await connect(fixture.api)

        await self._subscribe_with_params(ws, fixture, params)

        assert fixture.api._pack_subs == {}
        assert fixture.api._known_pack_watch_fingerprints == {}
        await ws.close()

    async def test_an_empty_params_object_is_accepted(self, fixture) -> None:
        """An empty object asks for nothing, so nothing is silently dropped."""
        self._install(fixture)
        ws = await connect(fixture.api)

        ack = await self._subscribe_with_params(ws, fixture, {})
        snapshot = json.loads(await ws.recv())

        assert ack["type"] == "pack.subscribed"
        assert snapshot["type"] == "pack.update"
        await ws.close()

    async def test_the_snapshot_is_invoked_exactly_as_an_update_is(self, fixture) -> None:
        """The handler sees the same (empty) parameters on the first frame and later ones."""
        self._install(fixture)
        ws = await connect(fixture.api)

        await subscribe(ws, fixture)
        snapshot = json.loads(await ws.recv())

        assert snapshot["result"]["echoed"] == {}
        await ws.close()


@pytest.fixture
async def driven(fixture):
    """A fixture whose watch checks run only when the test asks for one.

    These tests call ``_check_pack_capability_watches`` directly so a change is
    observed at a known instant. The background watch loop calls the same method
    every cycle, and the two racing would make an assertion about *how many*
    invocations a change cost depend on the scheduler. Suspending that loop
    leaves the code under test untouched and the timing the test's own.
    """
    fixture.api._pack_watch_task.cancel()
    try:
        await fixture.api._pack_watch_task
    except asyncio.CancelledError:
        pass
    fixture.api._pack_watch_task = None
    yield fixture


class TestWatchDrivenUpdates:
    def _install_watched(self, driven, handler: str = ECHO_HANDLER) -> None:
        install_pack(
            driven.workspace,
            "atlas",
            [subscribe_decl(watch={"type": "fs.change", "path": "watched/*.txt"})],
            {"graph.py": handler},
        )
        (driven.workspace / "watched").mkdir(exist_ok=True)

    async def test_a_watch_that_has_not_fired_pushes_nothing(self, driven) -> None:
        self._install_watched(driven)
        ws = await connect(driven.api)
        await subscribe(ws, driven)
        await ws.recv()

        await driven.api._check_pack_capability_watches()

        assert await drain(ws, timeout=0.2) == []
        await ws.close()

    async def test_a_fired_watch_pushes_a_fresh_result(self, driven) -> None:
        self._install_watched(driven)
        ws = await connect(driven.api)
        await subscribe(ws, driven)
        await ws.recv()

        (driven.workspace / "watched" / "a.txt").write_text("changed")
        await driven.api._check_pack_capability_watches()

        pushed = await drain(ws, expect=1)
        assert [frame["type"] for frame in pushed] == ["pack.update"]
        assert pushed[0]["capability"] == "branch-graph-live"
        await ws.close()

    async def test_one_detected_change_costs_one_handler_invocation(self, driven) -> None:
        """Shared fan-out: the result is computed once and delivered to everyone."""
        self._install_watched(driven, handler=COUNTING_HANDLER)
        first = await connect(driven.api)
        second = await connect(driven.api)
        await subscribe(first, driven)
        await subscribe(second, driven)
        # Each subscriber's snapshot is its own invocation. Their absolute
        # ordering is not the claim under test -- the two snapshot handlers run
        # concurrently -- so only the highest count reached so far is recorded.
        snapshots = [
            json.loads(await first.recv())["result"]["invocations"],
            json.loads(await second.recv())["result"]["invocations"],
        ]
        before_the_change = max(snapshots)

        (driven.workspace / "watched" / "a.txt").write_text("changed")
        await driven.api._check_pack_capability_watches()

        first_update = await drain(first, expect=1)
        second_update = await drain(second, expect=1)
        assert len(first_update) == 1
        assert len(second_update) == 1
        # Both subscribers received the result of the *same* invocation, and it
        # is the very next one — two subscribers cost one call, not two.
        assert first_update[0]["result"] == second_update[0]["result"]
        assert first_update[0]["result"]["invocations"] == before_the_change + 1
        await first.close()
        await second.close()

    async def test_a_joining_subscriber_does_not_swallow_a_pending_update(self, driven) -> None:
        """The watch baseline belongs to the shared key, not to the newest subscriber.

        Re-baselining on every join would adopt the current state as
        already-seen, so a change made between an earlier subscriber's snapshot
        and the next poll would never be pushed to it -- not late, never.
        """
        self._install_watched(driven)
        first = await connect(driven.api)
        await subscribe(first, driven)
        await first.recv()

        (driven.workspace / "watched" / "a.txt").write_text("changed")
        second = await connect(driven.api)
        await subscribe(second, driven)
        await second.recv()
        await driven.api._check_pack_capability_watches()

        assert len(await drain(first, expect=1)) == 1
        await first.close()
        await second.close()

    async def test_an_update_is_parameterised_exactly_as_its_snapshot_was(self, driven) -> None:
        self._install_watched(driven)
        ws = await connect(driven.api)
        await subscribe(ws, driven)
        snapshot = json.loads(await ws.recv())

        (driven.workspace / "watched" / "a.txt").write_text("changed")
        await driven.api._check_pack_capability_watches()

        update = (await drain(ws, expect=1))[0]
        assert update["result"]["echoed"] == snapshot["result"]["echoed"] == {}
        await ws.close()

    async def test_a_second_poll_without_further_change_pushes_nothing(self, driven) -> None:
        self._install_watched(driven)
        ws = await connect(driven.api)
        await subscribe(ws, driven)
        await ws.recv()
        (driven.workspace / "watched" / "a.txt").write_text("changed")
        await driven.api._check_pack_capability_watches()
        await drain(ws, expect=1)

        await driven.api._check_pack_capability_watches()

        assert await drain(ws, timeout=0.2) == []
        await ws.close()

    async def test_a_capability_dropped_by_a_pack_upgrade_drops_the_subscription(
        self, driven
    ) -> None:
        self._install_watched(driven)
        ws = await connect(driven.api)
        await subscribe(ws, driven)
        await ws.recv()
        # The pack is upgraded and no longer declares the capability.
        install_pack(driven.workspace, "atlas", [query_decl()], {"graph.py": ECHO_HANDLER})

        await driven.api._check_pack_capability_watches()

        assert driven.api._pack_subs == {}
        assert driven.api._known_pack_watch_fingerprints == {}
        await ws.close()

    async def test_a_failing_handler_does_not_break_the_poll_cycle(self, driven) -> None:
        self._install_watched(driven)
        ws = await connect(driven.api)
        await subscribe(ws, driven)
        await ws.recv()
        # Replace the handler with one that fails, then fire the watch.
        write_handler(
            driven.workspace / ".artalized" / "packs" / "atlas" / "scripts" / "graph.py",
            FAILING_HANDLER,
        )
        (driven.workspace / "watched" / "a.txt").write_text("changed")

        await driven.api._check_pack_capability_watches()

        assert await drain(ws, timeout=0.2) == []
        # The subscription survives, so a later successful invocation resumes.
        assert f"{driven.project_id}|atlas|branch-graph-live" in driven.api._pack_subs
        await ws.close()


class TestSubscriptionCleanup:
    def _install_watched(self, driven) -> None:
        install_pack(
            driven.workspace,
            "atlas",
            [subscribe_decl(watch={"type": "fs.change", "path": "watched/*.txt"})],
            {"graph.py": ECHO_HANDLER},
        )
        (driven.workspace / "watched").mkdir(exist_ok=True)

    async def test_unsubscribing_stops_the_updates(self, driven) -> None:
        self._install_watched(driven)
        ws = await connect(driven.api)
        await subscribe(ws, driven)
        await ws.recv()

        response = await send_recv(
            ws,
            {
                "type": "pack.unsubscribe",
                "project_id": driven.project_id,
                "pack": "atlas",
                "capability": "branch-graph-live",
            },
        )
        (driven.workspace / "watched" / "a.txt").write_text("changed")
        await driven.api._check_pack_capability_watches()

        assert response["type"] == "pack.unsubscribed"
        assert await drain(ws, timeout=0.2) == []
        await ws.close()

    async def test_unsubscribing_drops_the_registration_and_its_baseline(self, driven) -> None:
        self._install_watched(driven)
        ws = await connect(driven.api)
        await subscribe(ws, driven)
        await ws.recv()

        await send_recv(
            ws,
            {
                "type": "pack.unsubscribe",
                "project_id": driven.project_id,
                "pack": "atlas",
                "capability": "branch-graph-live",
            },
        )

        assert driven.api._pack_subs == {}
        assert driven.api._known_pack_watch_fingerprints == {}
        await ws.close()

    async def test_unsubscribing_leaves_another_subscriber_running(self, driven) -> None:
        self._install_watched(driven)
        first = await connect(driven.api)
        second = await connect(driven.api)
        await subscribe(first, driven)
        await subscribe(second, driven)
        await first.recv()
        await second.recv()

        await send_recv(
            first,
            {
                "type": "pack.unsubscribe",
                "project_id": driven.project_id,
                "pack": "atlas",
                "capability": "branch-graph-live",
            },
        )
        (driven.workspace / "watched" / "a.txt").write_text("changed")
        await driven.api._check_pack_capability_watches()

        assert await drain(first, timeout=0.2) == []
        assert len(await drain(second, expect=1)) == 1
        await first.close()
        await second.close()

    async def test_a_disconnect_cleans_up_the_subscription(self, driven) -> None:
        self._install_watched(driven)
        ws = await connect(driven.api)
        await subscribe(ws, driven)
        await ws.recv()
        assert driven.api._pack_subs != {}

        await ws.close()
        await asyncio.sleep(0.15)

        assert driven.api._pack_subs == {}
        assert driven.api._known_pack_watch_fingerprints == {}

    async def test_logout_cleans_up_the_subscription(self, driven) -> None:
        self._install_watched(driven)
        ws = await connect(driven.api)
        await subscribe(ws, driven)
        await ws.recv()

        await send_recv(ws, {"type": "logout"})

        assert driven.api._pack_subs == {}
        await ws.close()

    async def test_unsubscribing_a_capability_the_pack_dropped_still_works(self, driven) -> None:
        """A pack upgraded underneath a subscriber must still be releasable."""
        self._install_watched(driven)
        ws = await connect(driven.api)
        await subscribe(ws, driven)
        await ws.recv()
        install_pack(driven.workspace, "atlas", [query_decl()], {"graph.py": ECHO_HANDLER})

        response = await send_recv(
            ws,
            {
                "type": "pack.unsubscribe",
                "project_id": driven.project_id,
                "pack": "atlas",
                "capability": "branch-graph-live",
            },
        )

        assert response["type"] == "pack.unsubscribed"
        assert driven.api._pack_subs == {}
        await ws.close()

    @pytest.mark.parametrize("field", ["project_id", "pack", "capability"])
    async def test_unsubscribe_requires_its_addressing_fields(self, driven, field) -> None:
        ws = await connect(driven.api)
        message = {
            "type": "pack.unsubscribe",
            "project_id": driven.project_id,
            "pack": "atlas",
            "capability": "branch-graph-live",
        }
        del message[field]

        response = await send_recv(ws, message)

        assert response["code"] == "missing_field"
        assert response["field"] == field
        await ws.close()


class TestPackWorkIsOffThePlatformThreadPool:
    """Pack-provided blocking work runs on capacity of its own (AM-003).

    `TestPollingIsolation` substitutes the invocation with a coroutine, which
    occupies no executor worker: it proves event-loop isolation and says nothing
    about the thread pool. These tests block real workers instead, because the
    starvation AM-003 addresses is a thread-pool one -- the run-state loop and
    every store read reach their threads through the default executor that an
    unbounded `pack.query` used to dispatch its handler subprocess into.
    """

    def _install(self, fixture) -> None:
        install_pack(
            fixture.workspace,
            "atlas",
            [
                query_decl(name="branch-graph"),
                subscribe_decl(
                    name="branch-graph-live",
                    watch={"type": "fs.change", "path": "watched/*.txt"},
                ),
            ],
            {"graph.py": ECHO_HANDLER},
        )
        (fixture.workspace / "watched").mkdir(exist_ok=True)

    async def test_a_real_query_handler_runs_on_the_pack_executor(self, fixture) -> None:
        """The query path must not reach the default executor at all."""
        self._install(fixture)
        threads: list[str] = []
        real_invoke = api_module.invoke_pack_capability

        def recording(*args: object, **kwargs: object) -> object:
            threads.append(threading.current_thread().name)
            return real_invoke(*args, **kwargs)

        api_module.invoke_pack_capability = recording
        try:
            ws = await connect(fixture.api)
            reply = await send_recv(
                ws,
                {
                    "type": "pack.query",
                    "project_id": fixture.project_id,
                    "pack": "atlas",
                    "capability": "branch-graph",
                },
            )
        finally:
            api_module.invoke_pack_capability = real_invoke

        assert reply["type"] == "pack.query.result"
        assert threads and all(name.startswith("pack-capability") for name in threads)
        await ws.close()

    async def test_a_watch_fingerprint_walk_runs_on_the_pack_executor(self, fixture) -> None:
        """A pack-declared glob can walk an arbitrary tree, so it is confined too."""
        self._install(fixture)
        threads: list[str] = []
        real_fingerprint = api_module.watch_fingerprint

        def recording(*args: object, **kwargs: object) -> object:
            threads.append(threading.current_thread().name)
            return real_fingerprint(*args, **kwargs)

        api_module.watch_fingerprint = recording
        try:
            ws = await connect(fixture.api)
            await subscribe(ws, fixture)
            await drain(ws, expect=1)
        finally:
            api_module.watch_fingerprint = real_fingerprint

        assert threads and all(name.startswith("pack-capability") for name in threads)
        await ws.close()

    async def test_saturated_pack_work_leaves_the_platform_pool_free(self, fixture) -> None:
        """Every pack worker blocked, and the platform's own blocking work still runs.

        Enough concurrent slow handlers to fill the pack executor twice over.
        Before AM-003 these occupied the default pool, which is exactly where
        `_check_run_state_changes`, the store reads behind it and every
        `node.output_chunk` replay obtain their threads.
        """
        self._install(fixture)
        release = threading.Event()
        saturating = [
            asyncio.create_task(fixture.api._run_pack_blocking(lambda: release.wait(30)))
            for _ in range(api_module._MAX_CONCURRENT_PACK_BLOCKING_CALLS * 2)
        ]
        await asyncio.sleep(0.3)

        try:
            served = await asyncio.wait_for(
                asyncio.to_thread(lambda: "platform work ran"), timeout=5
            )
            await asyncio.wait_for(fixture.api._check_run_state_changes(), timeout=5)
        finally:
            release.set()
            await asyncio.gather(*saturating, return_exceptions=True)

        assert served == "platform work ran"

    async def test_a_saturated_watch_path_still_leaves_room_for_a_query(self, driven) -> None:
        """The query-versus-watch reserve, not merely isolation from the platform pool.

        The other tests here prove pack work stays off the default executor. The
        second half of AM-003 is a reserve *inside* the pack executor: watch work
        must not claim every pack worker, so an interactive `pack.query` still
        finds capacity. A serve makes three pack-blocking calls -- declaration
        load, fingerprint walk, handler invocation -- so a ceiling applied to the
        invocation alone leaves the walks unbounded and, with more subscriptions
        than the executor is wide, every worker held by a walk.
        """
        watched = [
            f"live-{index}" for index in range(api_module._MAX_CONCURRENT_PACK_BLOCKING_CALLS)
        ]
        install_pack(
            driven.workspace,
            "atlas",
            [query_decl(name="branch-graph")]
            + [
                subscribe_decl(name=name, watch={"type": "fs.change", "path": f"{name}/*.txt"})
                for name in watched
            ],
            {"graph.py": ECHO_HANDLER},
        )
        for name in watched:
            (driven.workspace / name).mkdir(exist_ok=True)
        ws = await connect(driven.api)
        for name in watched:
            await subscribe(ws, driven, capability=name)
        await drain(ws, expect=len(watched))

        # Only now are the walks made slow: the subscribe path baselines each
        # watch with a real walk, which must not be blocked.
        release = threading.Event()
        real_fingerprint = api_module.watch_fingerprint

        def blocking(*args: object, **kwargs: object) -> object:
            release.wait(30)
            return real_fingerprint(*args, **kwargs)

        api_module.watch_fingerprint = blocking
        query_ws = await connect(driven.api)
        try:
            for name in watched:
                (driven.workspace / name / "a.txt").write_text("changed")
            sweep = asyncio.create_task(driven.api._check_pack_capability_watches())
            # Long enough for the sweep to claim every worker it is allowed.
            await asyncio.sleep(0.5)

            reply = await asyncio.wait_for(
                send_recv(
                    query_ws,
                    {
                        "type": "pack.query",
                        "project_id": driven.project_id,
                        "pack": "atlas",
                        "capability": "branch-graph",
                    },
                ),
                timeout=10,
            )
        finally:
            release.set()
            api_module.watch_fingerprint = real_fingerprint
            await asyncio.gather(sweep, return_exceptions=True)

        assert reply["type"] == "pack.query.result"
        await ws.close()
        await query_ws.close()


class TestPollingIsolation:
    """Serving a pack's code must not delay anything but itself.

    A capability handler is third-party code the platform does not trust to
    return promptly, so these tests hold an invocation open deliberately and
    assert what keeps running while it does. Invocation is substituted here --
    the point is the scheduling around it, and only a controlled hang makes the
    assertions deterministic; every other test in this module runs the real
    subprocess.
    """

    def _install_two_watched(self, fixture) -> None:
        install_pack(
            fixture.workspace,
            "atlas",
            [
                subscribe_decl(name="slow-live", watch={"type": "fs.change", "path": "slow/*.txt"}),
                subscribe_decl(name="fast-live", watch={"type": "fs.change", "path": "fast/*.txt"}),
            ],
            {"graph.py": ECHO_HANDLER},
        )
        (fixture.workspace / "slow").mkdir(exist_ok=True)
        (fixture.workspace / "fast").mkdir(exist_ok=True)

    def _hang_capability(self, api, blocked: str, gate: asyncio.Event) -> list[str]:
        """Make *blocked*'s invocations wait on *gate*; return a log of all calls."""
        calls: list[str] = []

        async def invoke(workspace_root, pack, capability, params, *, handler_timeout=None):
            calls.append(capability)
            if capability == blocked:
                await gate.wait()
            return {"result": {"served": capability}}

        api._invoke_capability = invoke
        return calls

    async def test_a_hanging_handler_does_not_stall_run_state_polling(self, fixture) -> None:
        """Platform streaming keeps its cadence while a pack handler hangs.

        Run-state, node-state, output-chunk and incident pushes all ride the
        run-state poll loop. A capability invocation on that loop would suspend
        them for every connected client, first-party UI included, for as long as
        the handler cared to run.
        """
        self._install_two_watched(fixture)
        gate = asyncio.Event()
        self._hang_capability(fixture.api, "slow-live", gate)
        ticks: list[int] = []
        poll_run_states = fixture.api._check_run_state_changes

        async def counting_poll() -> None:
            ticks.append(1)
            await poll_run_states()

        fixture.api._check_run_state_changes = counting_poll
        ws = await connect(fixture.api)
        await subscribe(ws, fixture, capability="slow-live")
        (fixture.workspace / "slow" / "a.txt").write_text("changed")

        # Long enough for several run-state cycles, while the capability
        # invocation started by the watch loop is still parked on the gate.
        await asyncio.sleep(2.4)

        assert len(ticks) >= 2
        gate.set()
        await ws.close()

    async def test_a_blocked_subscription_does_not_delay_another(self, driven) -> None:
        self._install_two_watched(driven)
        gate = asyncio.Event()
        self._hang_capability(driven.api, "slow-live", gate)
        slow_ws = await connect(driven.api)
        fast_ws = await connect(driven.api)
        await subscribe(slow_ws, driven, capability="slow-live")
        await subscribe(fast_ws, driven, capability="fast-live")
        await fast_ws.recv()
        (driven.workspace / "slow" / "a.txt").write_text("changed")
        (driven.workspace / "fast" / "a.txt").write_text("changed")

        sweep = asyncio.create_task(driven.api._check_pack_capability_watches())
        pushed = await drain(fast_ws, expect=1)

        assert [frame["capability"] for frame in pushed] == ["fast-live"]
        assert not sweep.done()
        gate.set()
        await sweep
        await slow_ws.close()
        await fast_ws.close()

    async def test_a_subscription_still_being_served_is_not_re_entered(self, driven) -> None:
        """A handler that outlives the interval is skipped, not stacked up."""
        self._install_two_watched(driven)
        gate = asyncio.Event()
        calls = self._hang_capability(driven.api, "slow-live", gate)
        ws = await connect(driven.api)
        await subscribe(ws, driven, capability="slow-live")
        (driven.workspace / "slow" / "a.txt").write_text("changed")
        first_sweep = asyncio.create_task(driven.api._check_pack_capability_watches())
        await asyncio.sleep(0.2)
        served_once = calls.count("slow-live")

        await driven.api._check_pack_capability_watches()

        assert calls.count("slow-live") == served_once
        assert driven.api._pack_watches_in_flight == {f"{driven.project_id}|atlas|slow-live"}
        gate.set()
        await first_sweep
        assert driven.api._pack_watches_in_flight == set()
        await ws.close()

    async def test_a_hanging_subscription_does_not_block_a_later_cycle_of_another(
        self, driven
    ) -> None:
        """The in-flight guard is released per subscription, not per sweep.

        Releasing the whole batch only once the slowest handler returned would
        leave every other key of that sweep marked in-flight for the hung
        handler's entire budget, so a later cycle would skip a fast capability
        whose watch had fired in the meantime -- the very cross-subscription
        delay the guard exists to prevent, one level down from the run-state
        loop AM-001 fixed.
        """
        self._install_two_watched(driven)
        gate = asyncio.Event()
        calls = self._hang_capability(driven.api, "slow-live", gate)
        slow_ws = await connect(driven.api)
        fast_ws = await connect(driven.api)
        await subscribe(slow_ws, driven, capability="slow-live")
        await subscribe(fast_ws, driven, capability="fast-live")
        await drain(fast_ws, expect=1)
        (driven.workspace / "slow" / "a.txt").write_text("changed")
        # Both capabilities have been invoked once already, for their snapshots.
        served_before = calls.count("fast-live")

        first_sweep = asyncio.create_task(driven.api._check_pack_capability_watches())
        await asyncio.sleep(0.2)
        # The slow handler is still parked. Only its own key may still be
        # claimed; the fast key must have been released with its own coroutine.
        assert driven.api._pack_watches_in_flight == {f"{driven.project_id}|atlas|slow-live"}

        (driven.workspace / "fast" / "a.txt").write_text("changed")
        await driven.api._check_pack_capability_watches()

        assert [frame["capability"] for frame in await drain(fast_ws, expect=1)] == ["fast-live"]
        assert calls.count("fast-live") == served_before + 1
        gate.set()
        await first_sweep
        await slow_ws.close()
        await fast_ws.close()

    async def test_a_failed_invocation_leaves_the_change_to_be_retried(self, driven) -> None:
        """A failure must not advance the baseline over the change it never served.

        The watch budget is short precisely because the next cycle retries. If
        the baseline were committed before the handler ran and left advanced on
        failure, the next cycle would compare equal and the detected change
        would be dropped for good: subscribers stay stale, with no update and no
        error frame, until some later unrelated change happens to fire the watch.
        """
        self._install_two_watched(driven)
        attempts: list[str] = []

        async def invoke(workspace_root, pack, capability, params, *, handler_timeout=None):
            attempts.append(capability)
            if len(attempts) == 1:
                return CapabilityInvocationFailure(
                    code="handler_timeout", message="the handler overran its budget"
                )
            return {"result": {"served": capability}}

        ws = await connect(driven.api)
        await subscribe(ws, driven, capability="slow-live")
        await drain(ws, expect=1)
        driven.api._invoke_capability = invoke
        (driven.workspace / "slow" / "a.txt").write_text("changed")

        await driven.api._check_pack_capability_watches()
        assert await drain(ws) == []

        # No further filesystem change: the retry must come from the baseline
        # having been rolled back, not from a fresh fingerprint difference.
        await driven.api._check_pack_capability_watches()

        assert [frame["capability"] for frame in await drain(ws, expect=1)] == ["slow-live"]
        assert attempts == ["slow-live", "slow-live"]
        await ws.close()

    async def test_a_failed_invocation_for_a_dropped_key_leaves_no_stale_baseline(
        self, driven
    ) -> None:
        """The rollback must not resurrect a key that was unsubscribed meanwhile.

        Unsubscribe, disconnect, logout and revocation teardown all drop the
        baseline with the registration. Restoring one for a key nobody is
        subscribed to would outlive its subscribers and mis-baseline the next.
        """
        self._install_two_watched(driven)
        key = f"{driven.project_id}|atlas|slow-live"
        # The state a teardown leaves behind: no registration, no baseline.
        assert key not in driven.api._pack_subs
        assert key not in driven.api._known_pack_watch_fingerprints

        driven.api._restore_watch_fingerprint(key, "the-baseline-before-the-advance")

        assert key not in driven.api._known_pack_watch_fingerprints

    async def test_a_rollback_does_not_overwrite_a_resubscribers_fresh_baseline(
        self, driven
    ) -> None:
        """Presence of the key is not proof it is the same registration.

        Across the invocation the only subscriber may drop -- taking the key and
        its baseline with it -- and a new client may subscribe to the same
        capability and scope, re-creating the key with a baseline taken from the
        state its own snapshot was produced from. Rolling back on presence alone
        would replace that fresh baseline with a stale value belonging to a
        subscription that no longer exists, and push the new subscriber a
        duplicate of the snapshot it was just sent.
        """
        self._install_two_watched(driven)
        key = f"{driven.project_id}|atlas|slow-live"
        original_registration: set = set()
        driven.api._pack_subs[key] = original_registration
        driven.api._known_pack_watch_fingerprints[key] = "advanced-by-this-serve"
        # The teardown-plus-resubscribe that races the in-flight invocation.
        del driven.api._pack_subs[key]
        driven.api._known_pack_watch_fingerprints.pop(key)
        driven.api._pack_subs[key] = set()
        driven.api._known_pack_watch_fingerprints[key] = "the-resubscribers-baseline"

        driven.api._restore_watch_fingerprint(
            key, "the-baseline-before-the-advance", original_registration
        )

        assert driven.api._known_pack_watch_fingerprints[key] == "the-resubscribers-baseline"

    async def test_an_always_failing_handler_stops_retrying_and_tells_subscribers(
        self, driven
    ) -> None:
        """A deterministic failure must settle, not retry at 1 Hz forever.

        Rolling the baseline back is what makes a transient failure recoverable,
        but unbounded it turns a permanently broken handler into a perpetual
        every-cycle re-invocation that holds a watch slot and a pack worker for
        the handler's whole budget, indefinitely -- and the subscriber is never
        told, so a broken capability looks exactly like a quiet one.
        """
        self._install_two_watched(driven)
        attempts: list[str] = []

        async def invoke(workspace_root, pack, capability, params, *, handler_timeout=None):
            attempts.append(capability)
            return CapabilityInvocationFailure(
                code="handler_failed", message="the handler is broken"
            )

        ws = await connect(driven.api)
        await subscribe(ws, driven, capability="slow-live")
        await drain(ws, expect=1)
        driven.api._invoke_capability = invoke
        (driven.workspace / "slow" / "a.txt").write_text("changed")

        # Comfortably more cycles than the retry bound allows.
        for _ in range(api_module._MAX_CONSECUTIVE_WATCH_FAILURES + 3):
            await driven.api._check_pack_capability_watches()

        assert len(attempts) == api_module._MAX_CONSECUTIVE_WATCH_FAILURES
        pushed = await drain(ws, expect=1)
        assert [frame["type"] for frame in pushed] == ["error"]
        assert pushed[0]["code"] == "handler_failed"
        assert pushed[0]["capability"] == "slow-live"
        assert pushed[0]["project_id"] == driven.project_id
        await ws.close()

    async def test_a_recovered_handler_starts_the_next_change_with_a_full_budget(
        self, driven
    ) -> None:
        """The bound counts *consecutive* failures, so a success clears it."""
        self._install_two_watched(driven)
        outcomes: list[bool] = []

        async def invoke(workspace_root, pack, capability, params, *, handler_timeout=None):
            failing = len(outcomes) < 2
            outcomes.append(failing)
            if failing:
                return CapabilityInvocationFailure(
                    code="handler_timeout", message="the handler overran its budget"
                )
            return {"result": {"served": capability}}

        ws = await connect(driven.api)
        await subscribe(ws, driven, capability="slow-live")
        await drain(ws, expect=1)
        driven.api._invoke_capability = invoke
        key = f"{driven.project_id}|atlas|slow-live"
        (driven.workspace / "slow" / "a.txt").write_text("changed")

        for _ in range(3):
            await driven.api._check_pack_capability_watches()

        assert [frame["capability"] for frame in await drain(ws, expect=1)] == ["slow-live"]
        assert key not in driven.api._pack_watch_failures
        await ws.close()

    async def test_a_failed_serve_for_a_dropped_key_leaves_no_stale_failure_count(
        self, driven
    ) -> None:
        """The failure count must not outlive the registration that earned it.

        Every teardown path pops the count together with the subscriber set, so
        a count written back after the key is gone is unreachable by any
        per-key pop: it lingers for as long as any pack subscription exists
        anywhere, one stale entry per key that happened to fail at teardown.
        """
        self._install_two_watched(driven)
        key = f"{driven.project_id}|atlas|slow-live"

        async def invoke(workspace_root, pack, capability, params, *, handler_timeout=None):
            # The teardown that races the in-flight invocation: unsubscribe,
            # disconnect, logout and revocation all drop these together.
            driven.api._pack_subs.pop(key, None)
            driven.api._known_pack_watch_fingerprints.pop(key, None)
            driven.api._pack_watch_failures.pop(key, None)
            return CapabilityInvocationFailure(
                code="handler_failed", message="the handler is broken"
            )

        ws = await connect(driven.api)
        await subscribe(ws, driven, capability="slow-live")
        await drain(ws, expect=1)
        driven.api._invoke_capability = invoke
        (driven.workspace / "slow" / "a.txt").write_text("changed")

        await driven.api._check_pack_capability_watches()

        assert key not in driven.api._pack_watch_failures
        assert key not in driven.api._known_pack_watch_fingerprints
        await ws.close()

    async def test_a_resubscriber_inherits_no_failure_count_from_a_torn_down_key(
        self, driven
    ) -> None:
        """A fresh subscription gets the whole budget, not what was left of it.

        A count left behind by a subscription that was torn down mid-invocation
        would be inherited by the next subscriber of the same key, cutting its
        retries short and abandoning a change a transient failure should have
        recovered on the next cycle.
        """
        self._install_two_watched(driven)
        key = f"{driven.project_id}|atlas|slow-live"
        real_invoke = driven.api._invoke_capability
        attempts: list[str] = []
        torn_down = False

        async def invoke(workspace_root, pack, capability, params, *, handler_timeout=None):
            nonlocal torn_down
            attempts.append(capability)
            if not torn_down:
                torn_down = True
                driven.api._pack_subs.pop(key, None)
                driven.api._known_pack_watch_fingerprints.pop(key, None)
                driven.api._pack_watch_failures.pop(key, None)
            return CapabilityInvocationFailure(
                code="handler_failed", message="the handler is broken"
            )

        first_ws = await connect(driven.api)
        await subscribe(first_ws, driven, capability="slow-live")
        await drain(first_ws, expect=1)
        driven.api._invoke_capability = invoke
        (driven.workspace / "slow" / "a.txt").write_text("changed")

        await driven.api._check_pack_capability_watches()
        assert attempts == ["slow-live"]
        assert key not in driven.api._pack_watch_failures

        # The re-subscribe snapshot must succeed, so the fresh subscription
        # starts registered with a baseline of its own.
        driven.api._invoke_capability = real_invoke
        fresh_ws = await connect(driven.api)
        await subscribe(fresh_ws, driven, capability="slow-live")
        await drain(fresh_ws, expect=1)
        driven.api._invoke_capability = invoke
        (driven.workspace / "slow" / "a.txt").write_text("changed again")

        for _ in range(api_module._MAX_CONSECUTIVE_WATCH_FAILURES + 3):
            await driven.api._check_pack_capability_watches()

        assert len(attempts) == 1 + api_module._MAX_CONSECUTIVE_WATCH_FAILURES
        assert [frame["type"] for frame in await drain(fresh_ws, expect=1)] == ["error"]
        await first_ws.close()
        await fresh_ws.close()

    async def test_a_capability_that_raises_does_not_abandon_the_sweep(self, driven) -> None:
        self._install_two_watched(driven)

        async def invoke(workspace_root, pack, capability, params, *, handler_timeout=None):
            if capability == "slow-live":
                raise RuntimeError("the handler bridge broke")
            return {"result": {"served": capability}}

        slow_ws = await connect(driven.api)
        fast_ws = await connect(driven.api)
        await subscribe(slow_ws, driven, capability="slow-live")
        await slow_ws.recv()
        await subscribe(fast_ws, driven, capability="fast-live")
        await fast_ws.recv()
        driven.api._invoke_capability = invoke
        (driven.workspace / "slow" / "a.txt").write_text("changed")
        (driven.workspace / "fast" / "a.txt").write_text("changed")

        await driven.api._check_pack_capability_watches()

        assert [frame["capability"] for frame in await drain(fast_ws, expect=1)] == ["fast-live"]
        await slow_ws.close()
        await fast_ws.close()
