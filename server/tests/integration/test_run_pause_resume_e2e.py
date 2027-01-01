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

"""End-to-end integration test: `runs.pause` / `runs.resume` (REQ-SERVER-037).

Runs a real `artalized_server` process and a real engine subprocess
(`subprocess_pipeline_fn`, wired the same way `__main__.py` wires it in
production) against a temporary workspace and state DB. The pipeline fixture
is a script chain `a -> b -> c`; each node appends a marker line to a shared
file, and `a` sleeps a few seconds so a pause lands on it deterministically.

Case 4 additionally exercises a single interactive (dialog-protocol) script
node, modelled on `demo/pipelines/hitl-dialogue.yaml`, to cover AC-004 (a HITL
turn stays answerable while the run is paused).

Golden-rule check (recorded in tasks/task-07.md's Rationale): with task-01's
dispatch gate or task-03's sweep exclusion temporarily reverted, case 1 and
case 2 respectively fail the way this module's docstring says they must —
verified manually once, not asserted here (reverting production code from a
test would defeat the purpose of the check).
"""

from __future__ import annotations

import json
import sqlite3
import subprocess
import time
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path

import pytest
import websockets

from artalized_pipeline.drained_process import DrainedProcess

_SERVER_DIR = Path(__file__).resolve().parents[2]
_REPO_ROOT = _SERVER_DIR.parent
_PYTHON = str(_SERVER_DIR / ".venv" / "bin" / "python")

_SKIP_REASON: str | None = None
if not Path(_PYTHON).exists():
    _SKIP_REASON = f"server venv interpreter not found: {_PYTHON} (run 'cd server && uv sync')"

pytestmark = pytest.mark.skipif(_SKIP_REASON is not None, reason=_SKIP_REASON or "")

_CONNECT_TIMEOUT = 15
_POLL_INTERVAL = 0.1

# Events the server pushes to a connection on its own, not as the reply to a request.
# `hitl.pending` goes to every authenticated connection each time the poller sees a
# pending item, and in `--no-auth` mode a connection is authenticated by its first
# command -- so it can arrive between a request and its reply.
_PUSHED_EVENT_TYPES = frozenset(
    {"hitl.pending", "incident_created", "node_run_state_changed", "node.output_chunk"}
)


def _pgid_state(pid: int) -> str | None:
    """Return the `/proc/<pid>/stat` process-state letter, or None if it is gone.

    `T` is stopped (SIGSTOP), `S`/`R` running/sleeping. Reading `/proc`
    directly avoids a `ps` subprocess per poll.
    """
    try:
        raw = Path(f"/proc/{pid}/stat").read_text(encoding="utf-8")
    except FileNotFoundError:
        return None
    # Field 3 is the state, but field 2 (comm) is parenthesized and may itself
    # contain spaces/parens, so split from the last ')'.
    after_comm = raw.rsplit(")", 1)[-1]
    return after_comm.split()[0]


def _marker_lines(marker_file: Path, node: str) -> int:
    if not marker_file.exists():
        return 0
    return sum(1 for line in marker_file.read_text(encoding="utf-8").splitlines() if line == node)


@dataclass
class _ServerHandle:
    proc: DrainedProcess
    port: int
    db_path: Path
    workspace: Path

    @property
    def uri(self) -> str:
        return f"ws://127.0.0.1:{self.port}"


def _start_server(workspace: Path, db_path: Path) -> _ServerHandle:
    # No `--port`: the port is chosen (and persisted to `.artalized/dev.json`)
    # by `resolve_dev_config` on first start and reused on every subsequent
    # start against the same `--config-dir` -- read it back from the
    # "Artalized server running on ws://<host>:<port>" startup line rather
    # than guessing a free port ourselves and hoping it is honoured.
    proc = DrainedProcess(
        [
            _PYTHON,
            "-u",
            "-m",
            "artalized_server",
            "--host",
            "127.0.0.1",
            "--no-auth",
            "--db",
            str(db_path),
            "--config-dir",
            str(workspace),
        ],
        cwd=_REPO_ROOT,
    )
    running_line = proc.wait_for_line("Artalized server running on", timeout=15)
    port = int(running_line.strip().rsplit(":", 1)[-1])
    return _ServerHandle(proc=proc, port=port, db_path=db_path, workspace=workspace)


def _stop_server(handle: _ServerHandle, *, for_restart: bool = False) -> None:
    # A real restart leaves a surviving engine alone; the final stop kills it.
    handle.proc.stop(kill_descendants=not for_restart)


@pytest.fixture
def workspace(tmp_path: Path) -> Path:
    ws = tmp_path / "workspace"
    (ws / ".artalized" / "pipelines").mkdir(parents=True)
    subprocess.run(["git", "init"], cwd=ws, capture_output=True, check=True)
    subprocess.run(
        ["git", "config", "user.email", "test@test.com"], cwd=ws, capture_output=True, check=True
    )
    subprocess.run(["git", "config", "user.name", "Test"], cwd=ws, capture_output=True, check=True)
    return ws


_PIPELINE_ID = "pause-resume-chain"
_HITL_PIPELINE_ID = "pause-resume-hitl"


def _write_chain_pipeline(workspace: Path, marker_file: Path) -> None:
    """`a` (sleeps ~3s then marks) -> `b` (marks) -> `c` (marks)."""
    yaml_text = f"""
pipeline:
  id: {_PIPELINE_ID}
  user_invocable: true
  nodes:
    begin:
      uuid: 8f1a2b3c-0000-0000-0000-000000000001
      type: start
      run_lane: main
    a:
      uuid: 8f1a2b3c-0000-0000-0000-000000000002
      type: script
      script: |
        sleep 3
        echo a >> "{marker_file}"
      outputs:
        output: "stdout"
      input:
        upstream_output: "${{nodes.begin.output}}"
    b:
      uuid: 8f1a2b3c-0000-0000-0000-000000000003
      type: script
      script: |
        sleep 2
        echo b >> "{marker_file}"
      outputs:
        output: "stdout"
      input:
        upstream_output: "${{nodes.a.output}}"
    c:
      uuid: 8f1a2b3c-0000-0000-0000-000000000004
      type: script
      script: |
        echo c >> "{marker_file}"
      input:
        upstream_output: "${{nodes.b.output}}"
"""
    (workspace / ".artalized" / "pipelines" / "pause-resume-chain.yaml").write_text(
        yaml_text, encoding="utf-8"
    )


def _write_hitl_pipeline(workspace: Path, marker_file: Path) -> None:
    """Single interactive dialog node, modelled on `demo/pipelines/hitl-dialogue.yaml`."""
    yaml_text = f"""
pipeline:
  id: {_HITL_PIPELINE_ID}
  user_invocable: true
  nodes:
    begin:
      uuid: 9f1a2b3c-0000-0000-0000-000000000001
      type: start
      run_lane: main
    ask:
      uuid: 9f1a2b3c-0000-0000-0000-000000000002
      type: script
      interactive: true
      script: |
        printf '{{"prompt": "pick one", "type": "text"}}' > "$ARTALIZED_DIALOG_DIR/request.json"
        until [ -f "$ARTALIZED_DIALOG_DIR/response.json" ]; do sleep 0.1; done
        echo ask >> "{marker_file}"
        python3 -c "import os; os.unlink(os.environ['ARTALIZED_DIALOG_DIR'] + '/response.json')"
      input:
        upstream_output: "${{nodes.begin.output}}"
"""
    (workspace / ".artalized" / "pipelines" / "pause-resume-hitl.yaml").write_text(
        yaml_text, encoding="utf-8"
    )


def _seed_registrations(workspace: Path, db_path: Path) -> None:
    """Seed a project + the two pipeline registrations directly, via the same
    domain classes `register_pipeline`/`add_project` use — bypassing their WS
    request/pack-install machinery, which this test does not need."""
    from artalized_server.projects import ProjectRegistry
    from artalized_server.registry import PipelineRegistry
    from artalized_server.run_monitor import RunMonitorStore
    from artalized_server.store import SQLiteStateStore

    RunMonitorStore(db_path=db_path)  # creates runs/node_runs/branches/dag_snapshots/projects
    store = SQLiteStateStore(db_path=db_path)
    store.open()
    try:
        ProjectRegistry(store).register("Pause Resume Test", str(workspace))
        registry = PipelineRegistry(store)
        registry.register(str(workspace), ".artalized/pipelines/pause-resume-chain.yaml")
        registry.register(str(workspace), ".artalized/pipelines/pause-resume-hitl.yaml")
    finally:
        store.close()


def _resolve_pipeline_id(db_path: Path, pipeline_config: str) -> str:
    conn = sqlite3.connect(str(db_path))
    try:
        row = conn.execute(
            "SELECT id FROM pipelines WHERE pipeline_config = ?", (pipeline_config,)
        ).fetchone()
        assert row is not None, f"pipeline not registered: {pipeline_config}"
        return row[0]
    finally:
        conn.close()


def _project_id(db_path: Path) -> str:
    conn = sqlite3.connect(str(db_path))
    try:
        row = conn.execute(
            "SELECT id FROM projects WHERE name != 'home' ORDER BY name LIMIT 1"
        ).fetchone()
        assert row is not None, "no project registered"
        return row[0]
    finally:
        conn.close()


class _Client:
    """Thin synchronous-feeling wrapper: a background asyncio loop is not
    worth it here since every websockets call this test needs is a single
    round trip, driven from `asyncio.run` per call (short-lived event loops
    are cheap and this test never needs a persistent connection to push its
    own messages while also blocking on external subprocess state)."""

    def __init__(self, uri: str) -> None:
        self._uri = uri

    async def _call(self, message: dict) -> dict:
        async with websockets.connect(self._uri) as ws:
            await ws.send(json.dumps(message))
            while True:
                reply = json.loads(await ws.recv())
                if reply.get("type") not in _PUSHED_EVENT_TYPES:
                    return reply

    def call(self, message: dict) -> dict:
        import asyncio

        return asyncio.run(self._call(message))


@pytest.fixture
def server(workspace: Path, tmp_path: Path) -> Iterator[_ServerHandle]:
    marker_file = workspace / "markers.txt"
    _write_chain_pipeline(workspace, marker_file)
    _write_hitl_pipeline(workspace, marker_file)
    db_path = workspace / ".artalized" / "state.db"
    _seed_registrations(workspace, db_path)
    handle = _start_server(workspace, db_path)
    try:
        yield handle
    finally:
        _stop_server(handle)


def _poll_until(predicate, timeout: float, description: str, interval: float = _POLL_INTERVAL):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = predicate()
        if result:
            return result
        time.sleep(interval)
    raise AssertionError(f"timed out waiting for: {description}")


def _node_run(run: dict, short_id: str) -> dict | None:
    for nr in run.get("node_runs", []):
        if nr.get("short_id") == short_id:
            return nr
    return None


def _node_run_pid(db_path: Path, node_run_id: str) -> int | None:
    """`runs.get`'s public node-run shape deliberately omits `pid`

    (`_node_run_row_to_dict`); read it straight from the DB, the same way
    `runs.pause`/`runs.resume` themselves refetch it via `get_node_run`.
    """
    conn = sqlite3.connect(str(db_path))
    try:
        row = conn.execute("SELECT pid FROM node_runs WHERE id = ?", (node_run_id,)).fetchone()
        return row[0] if row else None
    finally:
        conn.close()


def test_pause_and_resume_in_one_lifetime(server: _ServerHandle, tmp_path: Path) -> None:
    """Case 1 (AC 2): pause while `a` runs, resume, run completes exactly once."""
    marker_file = server.workspace / "markers.txt"
    client = _Client(server.uri)
    project_id = _project_id(server.db_path)
    pipeline_id = _resolve_pipeline_id(
        server.db_path, ".artalized/pipelines/pause-resume-chain.yaml"
    )

    trigger = client.call({"type": "trigger_pipeline", "pipeline_id": pipeline_id})
    assert trigger["type"] == "pipeline_triggered", trigger
    run_id = trigger["run_id"]

    def _a_running_with_pid() -> dict | None:
        run = client.call({"type": "runs.get", "run_id": run_id, "project_id": project_id})["run"]
        node = _node_run(run, "a")
        if node is None or node.get("status") != "running":
            return None
        pid = _node_run_pid(server.db_path, node["id"])
        return {**node, "pid": pid} if pid else None

    node_a = _poll_until(_a_running_with_pid, _CONNECT_TIMEOUT, "node 'a' running with a pid")

    pause = client.call({"type": "runs.pause", "run_id": run_id, "project_id": project_id})
    assert pause["type"] == "runs.pause_ok", pause
    assert node_a["id"] in pause["suspended_node_run_ids"]

    def _a_stopped() -> bool:
        return _pgid_state(node_a["pid"]) == "T"

    _poll_until(_a_stopped, 5, "node 'a' process state T (SIGSTOPped)")

    run_after_pause = client.call({"type": "runs.get", "run_id": run_id, "project_id": project_id})[
        "run"
    ]
    assert run_after_pause["status"] == "paused"

    # Held longer than a's 3s sleep: b must not have started while paused.
    time.sleep(4)
    run_still_paused = client.call(
        {"type": "runs.get", "run_id": run_id, "project_id": project_id}
    )["run"]
    assert _node_run(run_still_paused, "b") is None, "b started while the run was paused"

    resume = client.call({"type": "runs.resume", "run_id": run_id, "project_id": project_id})
    assert resume["type"] == "runs.resume_ok", resume
    assert resume["respawned"] is False

    def _run_completed() -> dict | None:
        run = client.call({"type": "runs.get", "run_id": run_id, "project_id": project_id})["run"]
        return run if run["status"] == "completed" else None

    _poll_until(_run_completed, 20, "run completed")

    for node in ("a", "b", "c"):
        assert _marker_lines(marker_file, node) == 1, f"node {node} did not run exactly once"


def test_pause_restart_and_resume(server: _ServerHandle, tmp_path: Path) -> None:
    """Case 2 (AC 3, AC 6): pause while `b` runs, restart the server, resume."""
    marker_file = server.workspace / "markers.txt"
    client = _Client(server.uri)
    project_id = _project_id(server.db_path)
    pipeline_id = _resolve_pipeline_id(
        server.db_path, ".artalized/pipelines/pause-resume-chain.yaml"
    )

    trigger = client.call({"type": "trigger_pipeline", "pipeline_id": pipeline_id})
    run_id = trigger["run_id"]

    def _b_running() -> dict | None:
        run = client.call({"type": "runs.get", "run_id": run_id, "project_id": project_id})["run"]
        node = _node_run(run, "b")
        return node if node is not None and node.get("status") == "running" else None

    _poll_until(_b_running, _CONNECT_TIMEOUT, "node 'b' running")

    pause = client.call({"type": "runs.pause", "run_id": run_id, "project_id": project_id})
    assert pause["type"] == "runs.pause_ok", pause

    _stop_server(server, for_restart=True)

    new_server = _start_server(server.workspace, server.db_path)
    try:
        new_client = _Client(new_server.uri)

        run_after_restart = new_client.call(
            {"type": "runs.get", "run_id": run_id, "project_id": project_id}
        )["run"]
        assert run_after_restart["status"] == "paused", "restart swept a paused run to failed"

        resume = new_client.call(
            {"type": "runs.resume", "run_id": run_id, "project_id": project_id}
        )
        assert resume["type"] == "runs.resume_ok", resume
        assert resume["respawned"] is True

        def _run_completed() -> dict | None:
            run = new_client.call({"type": "runs.get", "run_id": run_id, "project_id": project_id})[
                "run"
            ]
            return run if run["status"] == "completed" else None

        _poll_until(_run_completed, 20, "run completed after respawn")

        # `a` had already completed at the moment of pause, so respawn must
        # not re-execute it. `b` was the node in-flight when the server was
        # killed -- it has no persisted completion, so the respawned engine
        # legitimately re-executes it from scratch, and `c` runs after it.
        assert _marker_lines(marker_file, "a") == 1, "a re-executed after respawn"
        assert _marker_lines(marker_file, "b") >= 1
        assert _marker_lines(marker_file, "c") == 1
    finally:
        _stop_server(new_server)


def test_cancel_after_restart(server: _ServerHandle) -> None:
    """Case 3: same restart setup, but cancel instead of resuming."""
    client = _Client(server.uri)
    project_id = _project_id(server.db_path)
    pipeline_id = _resolve_pipeline_id(
        server.db_path, ".artalized/pipelines/pause-resume-chain.yaml"
    )

    trigger = client.call({"type": "trigger_pipeline", "pipeline_id": pipeline_id})
    run_id = trigger["run_id"]

    def _b_running() -> dict | None:
        run = client.call({"type": "runs.get", "run_id": run_id, "project_id": project_id})["run"]
        node = _node_run(run, "b")
        return node if node is not None and node.get("status") == "running" else None

    _poll_until(_b_running, _CONNECT_TIMEOUT, "node 'b' running")
    client.call({"type": "runs.pause", "run_id": run_id, "project_id": project_id})
    _stop_server(server, for_restart=True)

    new_server = _start_server(server.workspace, server.db_path)
    try:
        new_client = _Client(new_server.uri)
        cancel = new_client.call(
            {"type": "runs.cancel", "run_id": run_id, "project_id": project_id}
        )
        assert cancel["type"] == "runs.cancel_ok", cancel
        assert cancel["status"] == "cancelled"

        run = new_client.call({"type": "runs.get", "run_id": run_id, "project_id": project_id})[
            "run"
        ]
        assert run["status"] == "cancelled"
    finally:
        _stop_server(new_server)


def test_hitl_stays_answerable_while_paused(server: _ServerHandle, tmp_path: Path) -> None:
    """Case 4 (AC 4): a HITL reply is accepted while paused but not consumed
    until `runs.resume`."""
    marker_file = server.workspace / "markers.txt"
    client = _Client(server.uri)
    project_id = _project_id(server.db_path)
    pipeline_id = _resolve_pipeline_id(
        server.db_path, ".artalized/pipelines/pause-resume-hitl.yaml"
    )

    trigger = client.call({"type": "trigger_pipeline", "pipeline_id": pipeline_id})
    run_id = trigger["run_id"]

    def _hitl_needed() -> dict | None:
        run = client.call({"type": "runs.get", "run_id": run_id, "project_id": project_id})["run"]
        node = _node_run(run, "ask")
        return node if node is not None and node.get("status") == "hitl_needed" else None

    node_ask = _poll_until(_hitl_needed, _CONNECT_TIMEOUT, "node 'ask' hitl_needed")
    node_run_id = node_ask["id"]

    pause = client.call({"type": "runs.pause", "run_id": run_id, "project_id": project_id})
    assert pause["type"] == "runs.pause_ok", pause

    accept = client.call(
        {
            "type": "hitl.respond.accept",
            "run_id": run_id,
            "node_run_id": node_run_id,
            "turn_index": 0,
        }
    )
    assert accept["type"] == "hitl.respond.accept_ok", accept

    # The reply was acknowledged but the node must not have consumed it yet:
    # its downstream marker is absent and its process is frozen, not exited.
    time.sleep(1)
    assert _marker_lines(marker_file, "ask") == 0, "node consumed the reply while paused"
    run_paused = client.call({"type": "runs.get", "run_id": run_id, "project_id": project_id})[
        "run"
    ]
    node = _node_run(run_paused, "ask")
    assert node["status"] == "paused"
    pid = _node_run_pid(server.db_path, node["id"])
    if pid:
        assert _pgid_state(pid) == "T"

    resume = client.call({"type": "runs.resume", "run_id": run_id, "project_id": project_id})
    assert resume["type"] == "runs.resume_ok", resume

    def _run_completed() -> dict | None:
        run = client.call({"type": "runs.get", "run_id": run_id, "project_id": project_id})["run"]
        return run if run["status"] == "completed" else None

    _poll_until(_run_completed, 20, "run completed after resume")
    assert _marker_lines(marker_file, "ask") == 1
