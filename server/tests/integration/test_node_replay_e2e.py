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
"""End-to-end test: node replay through a real server (REQ-PIPELINE-108).

Starts a real ``artalized_server`` process on a temporary workspace and state database,
installs the first-party ``reference`` pack, runs its ``example-replay`` pipeline, and
drives the public replay verbs over a real WebSocket. The server creates the replay run,
spawns the real replay worker, and the worker records its comparison, so nothing here is
a mocked fixture.

Run it from the server package so the artalized packages resolve from this checkout::

    cd server && timeout 1800 uv run --frozen pytest tests/integration/test_node_replay_e2e.py -q

* AC-001: a patched replay of ``draft`` runs as an isolated replay run carrying
  ``replay_of``, and the source run's rows and the installed pack are untouched.
* AC-002: ``draft`` is sampled (three samples per side) and ``tally`` is deterministic
  (one sample per side and an empty diff).
* AC-002: a sample count above the maximum, zero or not a number is rejected with no run or
  comparison created, and the count defaults to three.
* AC-004: the comparison is stored with both definition hashes, ``node_history.compare``
  lists it for the pair, and the default ``node_history.list`` excludes the samples.
* AC-005: the reference pack's ``example-replay`` pipeline is replayable end to end.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import time
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from artalized_pipeline.drained_process import DrainedProcess

_REPO_ROOT = Path(__file__).resolve().parents[3]
_REFERENCE_PACK_ROOT = _REPO_ROOT / "packs" / "reference"
_STARTUP_TIMEOUT = 30
_REPLY_TIMEOUT = 60
_RUN_TIMEOUT = 120
_SAMPLES = 3
_TALLY_SCRIPT_PATH = _REFERENCE_PACK_ROOT / "scripts" / "example_replay_tally.py"
_PATCHED_PROMPT = "Draft a one-sentence summary of the request, in plain words."

_SKIP_REASON: str | None = None
try:
    import websockets

    import artalized_server  # noqa: F401
    from artalized_pipeline.history_blobs import blob_root_for, load
    from artalized_server.pack_resolution import PACK_SOURCE_ENV_VAR
except ImportError:  # pragma: no cover - environment without the server installed
    _SKIP_REASON = "artalized_server and websockets are not importable in this environment"
else:
    if shutil.which("artalized-mock-agent") is None:
        _SKIP_REASON = (
            "artalized-mock-agent is not on PATH, so the mock-bound draft node cannot run"
        )

pytestmark = pytest.mark.skipif(_SKIP_REASON is not None, reason=_SKIP_REASON or "")


def _tree_digest(root: Path) -> str:
    """A digest over every file path, modification time and content under *root*; empty string when absent."""
    if not root.exists():
        return ""
    digest = hashlib.sha256()
    for path in sorted(root.rglob("*")):
        if path.is_file() and "__pycache__" not in path.parts:
            digest.update(str(path.relative_to(root)).encode())
            digest.update(str(path.stat().st_mtime_ns).encode())
            digest.update(path.read_bytes())
    return digest.hexdigest()


def _server_environment() -> dict[str, str]:
    """The server's environment, with the extension sandbox disabled.

    The mock agent the draft node runs lives in a developer virtual environment under the
    owner's home, which the sandbox hides, so confinement would fail the node on a host
    configuration problem unrelated to replay. Disabling it is the operator opt-out the other
    real-server end-to-end tests use for the same reason.
    """
    environment = dict(os.environ)
    environment["ARTALIZED_SANDBOX"] = "disabled"
    # The server suite's conftest points the pack source at an empty directory so a test never
    # sees the packs this checkout ships; this test is about one of them, the reference pack.
    environment[PACK_SOURCE_ENV_VAR] = str(_REPO_ROOT / "packs")
    return environment


def _wait_for_port(process: DrainedProcess) -> int:
    line = process.wait_for_line("Artalized server running on", timeout=_STARTUP_TIMEOUT)
    return int(line.strip().rsplit(":", 1)[-1])


class _Server:
    """A running server plus synchronous helpers over its WebSocket and its state database."""

    def __init__(self, workspace: Path, port: int) -> None:
        self.workspace = workspace
        self.port = port
        self.db_path = workspace / ".artalized" / "state.db"

    def call(self, message: dict, *reply_types: str) -> dict:
        """Send *message* on a fresh connection and return the first reply of a wanted type or an error."""

        async def _round_trip() -> dict:
            async with websockets.connect(f"ws://127.0.0.1:{self.port}") as connection:
                await connection.send(json.dumps(message))
                deadline = time.monotonic() + _REPLY_TIMEOUT
                while True:
                    remaining = deadline - time.monotonic()
                    reply = json.loads(await asyncio.wait_for(connection.recv(), remaining))
                    if reply.get("type") in (*reply_types, "error"):
                        return reply

        return asyncio.run(_round_trip())

    def query(self, sql: str, parameters: tuple = ()) -> list[tuple]:
        connection = sqlite3.connect(str(self.db_path))
        try:
            return connection.execute(sql, parameters).fetchall()
        finally:
            connection.close()

    def wait_for_run(self, run_id: str) -> str:
        """Block until the run is terminal and return its status."""
        deadline = time.monotonic() + _RUN_TIMEOUT
        while time.monotonic() < deadline:
            rows = self.query("SELECT status FROM runs WHERE id = ?", (run_id,))
            if rows and rows[0][0] in ("completed", "failed", "cancelled"):
                return rows[0][0]
            time.sleep(0.3)
        raise AssertionError(f"run {run_id} did not finish within {_RUN_TIMEOUT}s")

    def source_rows(self, run_id: str) -> dict[str, list[tuple]]:
        """Every row the run owns that a replay must leave alone."""
        return {
            "runs": self.query("SELECT * FROM runs WHERE id = ?", (run_id,)),
            "node_runs": self.query(
                "SELECT * FROM node_runs WHERE run_id = ? ORDER BY id", (run_id,)
            ),
            "run_variables": self.query(
                "SELECT * FROM run_variables WHERE run_id = ? ORDER BY 1, 2, 3", (run_id,)
            ),
        }


@pytest.fixture
def server(tmp_path: Path) -> Iterator[_Server]:
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    subprocess.run(["git", "init"], cwd=workspace, capture_output=True, check=True)
    engine = Path(sys.executable).parent / "artalized-engine"
    subprocess.run(
        [str(engine), "deploy", str(workspace)], capture_output=True, check=True, timeout=120
    )
    shutil.copy(
        _REPO_ROOT / "demo" / "llm_model_mapping.json",
        workspace / ".artalized" / "llm_model_mapping.json",
    )
    process = DrainedProcess(
        [
            sys.executable,
            "-u",
            "-m",
            "artalized_server",
            "--host",
            "127.0.0.1",
            "--no-auth",
            "--db",
            str(workspace / ".artalized" / "state.db"),
            "--config-dir",
            str(workspace),
        ],
        cwd=_REPO_ROOT,
        env=_server_environment(),
    )
    try:
        yield _Server(workspace, _wait_for_port(process))
    finally:
        process.stop()


def _install_reference_pack(server: _Server) -> str:
    """Register the workspace as a project, install the reference pack and return the project id."""
    added = server.call(
        {"type": "add_project", "name": "Replay E2E", "workspace_path": str(server.workspace)},
        "project_added",
    )
    assert added["type"] == "project_added", added
    installed = server.call(
        {"type": "install_packs", "project_id": added["id"], "packs": ["reference"]},
        "packs_installed",
    )
    assert installed["type"] == "packs_installed", installed
    assert not installed.get("pipeline_errors"), installed
    return added["id"]


def _pipeline_id(server: _Server, name: str) -> str:
    listing = server.call({"type": "list_pipelines", "name": name}, "pipelines_list")
    matches = [p["id"] for p in listing["pipelines"] if Path(p["pipeline_config"]).stem == name]
    assert len(matches) == 1, listing
    return matches[0]


def _run_example_replay(server: _Server) -> str:
    triggered = server.call(
        {
            "type": "trigger_pipeline",
            "pipeline_id": _pipeline_id(server, "example-replay"),
            "inputs": {},
        },
        "pipeline_triggered",
    )
    assert triggered["type"] == "pipeline_triggered", triggered
    run_id = triggered["run_id"]
    status = server.wait_for_run(run_id)
    reason = server.query("SELECT failure_reason FROM runs WHERE id = ?", (run_id,))[0][0]
    assert status == "completed", reason
    return run_id


def _execution_of(server: _Server, project_id: str, run_id: str, node_name: str) -> dict[str, Any]:
    """The recorded execution of the node named *node_name* in *run_id*, as `node_history.list` reports it."""
    run = server.call({"type": "runs.get", "run_id": run_id, "project_id": project_id}, "run")
    identity = next(
        (
            node_run["node_identity"]
            for node_run in run["run"]["node_runs"]
            if (node_run.get("node_identity") or "").endswith(f"/{node_name}")
        ),
        None,
    )
    assert identity, run
    listing = server.call(
        {
            "type": "node_history.list",
            "project_id": project_id,
            "identity": identity,
            "filters": {"run_id": run_id},
        },
        "node_history",
    )
    assert listing["type"] == "node_history", listing
    assert len(listing["executions"]) == 1, listing
    return {**listing["executions"][0], "identity": identity}


def _launch_replay(
    server: _Server, project_id: str, node_run_id: str, samples: int | None, patch: dict | None
) -> dict:
    message: dict[str, Any] = {
        "type": "node_history.replay",
        "project_id": project_id,
        "node_run_id": node_run_id,
    }
    if samples is not None:
        message["samples"] = samples
    if patch is not None:
        message["patch"] = patch
    launched = server.call(message, "node_history_replay")
    assert launched["type"] == "node_history_replay", launched
    return launched


def _stored_comparison(server: _Server, project_id: str, launched: dict) -> dict:
    status = server.wait_for_run(launched["replay_run_id"])
    reason = server.query(
        "SELECT failure_reason FROM runs WHERE id = ?", (launched["replay_run_id"],)
    )[0][0]
    assert status == "completed", reason
    comparison = server.call(
        {
            "type": "node_history.replay_comparison.get",
            "project_id": project_id,
            "comparison_id": launched["comparison_id"],
        },
        "node_history_replay_comparison",
    )
    assert comparison["type"] == "node_history_replay_comparison", comparison
    return comparison


def _samples_of(comparison: dict, side: str) -> list[dict]:
    return [sample for sample in comparison["samples"] if sample["side"] == side]


def test_a_patched_replay_of_a_sampled_node_and_an_unpatched_replay_of_a_script_node(
    server: _Server,
) -> None:
    project_id = _install_reference_pack(server)
    pack_digest_before = _tree_digest(_REFERENCE_PACK_ROOT)
    workspace_packs_before = _tree_digest(server.workspace / ".artalized" / "packs")
    source_run_id = _run_example_replay(server)
    source_rows_before = server.source_rows(source_run_id)
    draft = _execution_of(server, project_id, source_run_id, "draft")

    launched = _launch_replay(
        server, project_id, draft["node_run_id"], _SAMPLES, {"prompt": _PATCHED_PROMPT}
    )
    comparison = _stored_comparison(server, project_id, launched)

    replay_run = server.call(
        {"type": "runs.get", "run_id": launched["replay_run_id"], "project_id": project_id}, "run"
    )["run"]
    assert replay_run["replay_of"]["node_run_id"] == draft["node_run_id"]
    assert comparison["status"] == "completed"
    assert comparison["dispatch_class"] == "sampled"
    assert comparison["samples_per_side"] == _SAMPLES
    assert len(_samples_of(comparison, "a")) == _SAMPLES
    assert len(_samples_of(comparison, "b")) == _SAMPLES
    assert comparison["definition_hash_a"] == draft["definition_hash"]
    assert comparison["definition_hash_a"] != comparison["definition_hash_b"]

    compared = server.call(
        {
            "type": "node_history.compare",
            "project_id": project_id,
            "identity": draft["identity"],
            "hash_a": comparison["definition_hash_a"],
            "hash_b": comparison["definition_hash_b"],
        },
        "node_history_comparison",
    )
    assert compared["type"] == "node_history_comparison", compared
    assert [stored["id"] for stored in compared["replay_comparisons"]] == [comparison["id"]]

    default_listing = server.call(
        {"type": "node_history.list", "project_id": project_id, "identity": draft["identity"]},
        "node_history",
    )
    assert [row["node_run_id"] for row in default_listing["executions"]] == [draft["node_run_id"]]
    sample_node_run_ids = {s["node_run_id"] for s in comparison["samples"] if s["node_run_id"]}
    assert sample_node_run_ids
    with_replays = server.call(
        {
            "type": "node_history.list",
            "project_id": project_id,
            "identity": draft["identity"],
            "filters": {"include_replays": True},
        },
        "node_history",
    )
    assert sample_node_run_ids <= {row["node_run_id"] for row in with_replays["executions"]}

    assert server.source_rows(source_run_id) == source_rows_before

    tally = _execution_of(server, project_id, source_run_id, "tally")
    tally_launch = _launch_replay(server, project_id, tally["node_run_id"], None, None)
    tally_comparison = _stored_comparison(server, project_id, tally_launch)

    assert tally_comparison["status"] == "completed"
    assert tally_comparison["dispatch_class"] == "single"
    assert tally_comparison["samples_per_side"] == 1
    assert len(_samples_of(tally_comparison, "a")) == 1
    assert len(_samples_of(tally_comparison, "b")) == 1
    assert tally_comparison["definition_hash_a"] == tally_comparison["definition_hash_b"]
    assert not tally_comparison["output_diff"]

    patched_script = _TALLY_SCRIPT_PATH.read_text(encoding="utf-8").replace(
        "words in the draft", "patched words in the draft"
    )
    assets_patch = {"assets": {"scripts/example_replay_tally.py": patched_script}}
    assets_launch = _launch_replay(server, project_id, tally["node_run_id"], None, assets_patch)
    assets_comparison = _stored_comparison(server, project_id, assets_launch)

    assert assets_comparison["definition_hash_a"] != assets_comparison["definition_hash_b"]
    assert "patched words" in assets_comparison["output_diff"]
    stored_patch = server.query(
        "SELECT patch_blob FROM node_replay_comparisons WHERE id = ?",
        (assets_launch["comparison_id"],),
    )[0][0]
    assert json.loads(load(blob_root_for(server.db_path), stored_patch)) == assets_patch

    assert server.source_rows(source_run_id) == source_rows_before
    assert _tree_digest(_REFERENCE_PACK_ROOT) == pack_digest_before
    assert _tree_digest(server.workspace / ".artalized" / "packs") == workspace_packs_before


@pytest.mark.parametrize("rejected_samples", [21, 0, "3"])
def test_a_sample_count_outside_the_limits_is_rejected_and_creates_no_run(
    server: _Server, rejected_samples: object
) -> None:
    project_id = _install_reference_pack(server)
    source_run_id = _run_example_replay(server)
    draft = _execution_of(server, project_id, source_run_id, "draft")
    run_count = server.query("SELECT COUNT(*) FROM runs")[0][0]

    refused = server.call(
        {
            "type": "node_history.replay",
            "project_id": project_id,
            "node_run_id": draft["node_run_id"],
            "samples": rejected_samples,
        },
        "node_history_replay",
    )

    assert refused["type"] == "error", refused
    assert refused["code"] == "invalid_input"
    assert refused["field"] == "samples"
    assert server.query("SELECT COUNT(*) FROM runs")[0][0] == run_count
    assert server.query("SELECT COUNT(*) FROM node_replay_comparisons")[0][0] == 0


def test_the_sample_count_defaults_to_three_for_a_sampled_node(server: _Server) -> None:
    project_id = _install_reference_pack(server)
    source_run_id = _run_example_replay(server)
    draft = _execution_of(server, project_id, source_run_id, "draft")

    launched = _launch_replay(server, project_id, draft["node_run_id"], None, None)
    comparison = _stored_comparison(server, project_id, launched)

    assert launched["samples_per_side"] == 3
    assert len(_samples_of(comparison, "a")) == 3
    assert len(_samples_of(comparison, "b")) == 3
