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
"""End-to-end external config root lifecycle (REQ-CLI-025 AC-002, AC-005).

A real server process and real `artalized-engine` subprocesses register a project whose
configuration lives outside its repository, run a pipeline, and then keep the external root
under its own git repository. A missed routing site reads as "no config" and fails silently, so
the absence of an in-repo `.artalized/` is asserted after every phase to localise a leak.
"""

from __future__ import annotations

import asyncio
import json
import subprocess
import time
from collections.abc import Iterator
from pathlib import Path

import pytest
import websockets

from artalized_pipeline.drained_process import DrainedProcess

_SERVER_DIR = Path(__file__).resolve().parents[2]
_REPO_ROOT = _SERVER_DIR.parent
_PYTHON = str(_SERVER_DIR / ".venv" / "bin" / "python")
_ENGINE = _SERVER_DIR / ".venv" / "bin" / "artalized-engine"

_SKIP_REASON: str | None = None
if not Path(_PYTHON).exists() or not _ENGINE.exists():
    _SKIP_REASON = "server venv with artalized-engine not found (run 'cd server && uv sync')"

pytestmark = pytest.mark.skipif(_SKIP_REASON is not None, reason=_SKIP_REASON or "")


def _git(cwd: Path, *args: str) -> str:
    result = subprocess.run(
        ["git", "-c", "user.name=Test", "-c", "user.email=test@test.com", *args],
        cwd=cwd,
        capture_output=True,
        text=True,
        check=True,
    )
    return result.stdout


def _call(uri: str, message: dict) -> dict:
    async def _round_trip() -> dict:
        async with websockets.connect(uri) as ws:
            await ws.send(json.dumps(message))
            return json.loads(await asyncio.wait_for(ws.recv(), timeout=120))

    return asyncio.run(_round_trip())


def _poll(predicate, timeout: float, description: str):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = predicate()
        if result:
            return result
        time.sleep(0.2)
    raise AssertionError(f"timed out waiting for: {description}")


@pytest.fixture
def layout(tmp_path: Path) -> dict[str, Path]:
    repo = tmp_path / "repo"
    repo.mkdir()
    _git(repo, "init")
    root = tmp_path / "home" / ".artalized" / "projects" / "p1"
    server_dir = tmp_path / "server-state"
    # An `.artalized/` here anchors the server's session config to this directory. Without it
    # the server searches the ancestors of `--config-dir`, then falls back to the operator's
    # registered service config (port 8765, held by the registered service on a developer
    # machine) or reads a `.artalized/` above the pytest base directory.
    (server_dir / ".artalized").mkdir(parents=True)
    return {"repo": repo, "root": root, "server_dir": server_dir, "base": tmp_path}


@pytest.fixture
def server_uri(layout: dict[str, Path]) -> Iterator[str]:
    proc = DrainedProcess(
        [
            _PYTHON,
            "-u",
            "-m",
            "artalized_server",
            "--host",
            "127.0.0.1",
            "--no-auth",
            "--artalized-root",
            str(_REPO_ROOT),
            "--db",
            str(layout["server_dir"] / "state.db"),
            "--config-dir",
            str(layout["server_dir"]),
        ],
        cwd=_REPO_ROOT,
    )
    try:
        line = proc.wait_for_line("Artalized server running on", timeout=30)
        port = int(line.strip().rsplit(":", 1)[-1])
        yield f"ws://127.0.0.1:{port}"
    finally:
        proc.stop()


def _run_to_completion(uri: str, project_id: str, pipeline_id: str) -> None:
    trigger = _call(uri, {"type": "trigger_pipeline", "pipeline_id": pipeline_id})
    assert trigger["type"] == "pipeline_triggered", trigger
    run_id = trigger["run_id"]

    def _status() -> str | None:
        run = _call(uri, {"type": "runs.get", "run_id": run_id, "project_id": project_id})["run"]
        return run["status"] if run["status"] in ("completed", "failed") else None

    assert _poll(_status, 120, "run to finish") == "completed"


def test_external_config_root_lifecycle_and_shadow_repository(
    layout: dict[str, Path], server_uri: str
) -> None:
    repo, root, base = layout["repo"], layout["root"], layout["base"]

    def assert_no_in_repo_config(phase: str) -> None:
        assert not (repo / ".artalized").exists(), f"in-repo .artalized/ created during {phase}"

    reply = _call(
        server_uri,
        {
            "type": "add_project",
            "name": "p1",
            "workspace_path": str(repo),
            "packs": ["noop"],
            "config_root": str(root),
        },
    )
    assert reply["type"] == "project_added", reply
    assert reply["config_root"] == str(root)
    assert reply["ignore_mode"] == "external"
    assert_no_in_repo_config("add_project")

    # First-party packs resolve from the platform and are never installed, so no pack dirs.
    for name in ("VERSION", "schemas", "scripts"):
        assert (root / name).exists(), f"{name} missing under the external root"
    assert_no_in_repo_config("deploy")

    pipelines = _call(server_uri, {"type": "list_pipelines", "project_id": reply["id"]})
    noop = [p for p in pipelines["pipelines"] if p.get("pack") == "artalized/noop"]
    assert noop, pipelines
    assert_no_in_repo_config("list_pipelines")

    _run_to_completion(server_uri, reply["id"], noop[0]["id"])
    assert_no_in_repo_config("first run")

    # AC-005: the external root is its own shadow repository.
    _git(root, "init")
    _git(root, "add", "-A")
    _git(root, "commit", "-m", "x")
    nested = [p for p in root.rglob(".git") if p != root / ".git"]
    assert nested == []
    assert list(root.rglob("*.lock")) == []
    committed = _git(root, "ls-files").splitlines()
    leaking = [name for name in committed if str(base).encode() in (root / name).read_bytes()]
    assert leaking == [], f"committed files embed absolute paths: {leaking}"
    assert_no_in_repo_config("shadow repository")

    _run_to_completion(server_uri, reply["id"], noop[0]["id"])
    assert_no_in_repo_config("second run")
