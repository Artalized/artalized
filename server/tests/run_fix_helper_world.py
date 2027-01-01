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

"""Drives the real `run-fix-helper` pipeline on the mock profile for the pack tests (REQ-PLATFORM-083).

Deploys the `artalized` pack into a scratch workspace, writes a failure-context file as the
server's `runs.fix` would, and runs the pipeline as a real `artalized-engine` worker with the
review gate resolved through the isolated run's state database.
"""

from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import time
from collections.abc import Callable
from pathlib import Path

from artalized_pipeline.deploy import deploy_pack
from artalized_pipeline.drained_process import DrainedProcess
from artalized_pipeline.run_launcher import build_worker_command, create_test_run, finish_test_run

REPO_ROOT = Path(__file__).resolve().parents[2]
PIPELINE_YAML = (
    Path(".artalized") / "packs-fetched" / "artalized" / "pipelines" / "run-fix-helper.yaml"
)
FAILED_RUN_ID = "failed-run-1"
NODE_ID = "build"
RUN_TIMEOUT_SECONDS = 180
POLL_INTERVAL_SECONDS = 0.2
ENGINE_OWNED_SUFFIXES = (".db", ".db-journal", ".db-wal", ".db-shm")

_HITL_ITEMS_SCHEMA = """
CREATE TABLE IF NOT EXISTS hitl_items (
    id TEXT PRIMARY KEY, pipeline_id TEXT NOT NULL, content TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'pending', response TEXT,
    created_at TEXT NOT NULL, updated_at TEXT NOT NULL, run_id TEXT, node_run_id TEXT,
    node_label TEXT, turn_index INTEGER NOT NULL DEFAULT 0, content_blocks TEXT,
    reprompt INTEGER NOT NULL DEFAULT 0
);
"""

Decider = Callable[[int, dict], "tuple[str, str | None] | None"]


def sha256_of(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def seed_workspace(tmp_path: Path) -> Path:
    workspace = tmp_path / "caller"
    workspace.mkdir()
    deploy_pack(REPO_ROOT, "artalized", workspace)
    return workspace


def write_file(workspace: Path, relative: str, text: str) -> Path:
    path = workspace / relative
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")
    return path


def write_failure_context(
    workspace: Path,
    *,
    failure_reason: str = "exit code 1",
    script_path: str | None = "scripts/build.py",
    script_text: str = "print('DEMO-BROKEN')\n",
    script_first_party: bool = False,
    pipeline_path: str = "pipelines/build.yaml",
    pipeline_text: str = "pipeline:\n  id: build\n  marker: DEMO-BROKEN\n",
    pipeline_first_party: bool = False,
    pipeline_config: str = "pipelines/build.yaml",
    run_inputs: dict | None = None,
) -> str:
    """Write the context file `runs.fix` would, return its absolute path."""
    context = {
        "failed_run_id": FAILED_RUN_ID,
        "node_id": NODE_ID,
        "node_type": "script",
        "failure_reason": failure_reason,
        "incidents": [],
        "output": "",
        "exit_code": 1,
        "run_inputs": run_inputs if run_inputs is not None else {"count": "0"},
        "pipeline": {
            "config": pipeline_config,
            "path": str(workspace / pipeline_path),
            "first_party_pack": pipeline_first_party,
            "yaml": pipeline_text,
        },
        "script": {
            "path": str(workspace / script_path) if script_path else None,
            "first_party_pack": script_first_party,
            "text": script_text if script_path else None,
        },
        "definition_hash_differs": False,
    }
    path = workspace / ".artalized" / "run-fix" / f"{FAILED_RUN_ID}.context.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(context), encoding="utf-8")
    return str(path)


def snapshot(workspace: Path) -> dict[str, str]:
    """sha256 of every file under the workspace except the engine's own state files and caches."""
    result = {}
    for path in sorted(workspace.rglob("*")):
        if (
            path.is_file()
            and not path.name.endswith(ENGINE_OWNED_SUFFIXES)
            and "__pycache__" not in path.parts
        ):
            result[path.relative_to(workspace).as_posix()] = hashlib.sha256(
                path.read_bytes()
            ).hexdigest()
    return result


def _pending_review_item_ids(db_path: Path) -> list[str]:
    ids: list[str] = []
    if db_path.exists():
        connection = sqlite3.connect(str(db_path))
        connection.row_factory = sqlite3.Row
        try:
            rows = connection.execute(
                "SELECT id, content_blocks FROM hitl_items WHERE status = 'pending'"
            ).fetchall()
        finally:
            connection.close()
        for row in rows:
            try:
                blocks = json.loads(row["content_blocks"] or "[]")
            except ValueError:
                continue
            if isinstance(blocks, list) and any(
                isinstance(b, dict) and b.get("type") == "review" for b in blocks
            ):
                ids.append(row["id"])
    return ids


def _resolve(db_path: Path, item_id: str, decision: str, feedback: str | None) -> None:
    connection = sqlite3.connect(str(db_path))
    try:
        connection.execute(
            "UPDATE hitl_items SET status = 'resolved', response = ?, updated_at = ? WHERE id = ?",
            (
                json.dumps({"decision": decision, "feedback": feedback}),
                time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                item_id,
            ),
        )
        connection.commit()
    finally:
        connection.close()


def _latest_output(db_path: Path, short_id_prefix: str) -> dict:
    connection = sqlite3.connect(str(db_path))
    connection.row_factory = sqlite3.Row
    try:
        row = connection.execute(
            "SELECT output FROM node_runs WHERE short_id LIKE ? AND output IS NOT NULL ORDER BY rowid DESC LIMIT 1",
            (f"{short_id_prefix}%",),
        ).fetchone()
    finally:
        connection.close()
    assert row is not None, f"{short_id_prefix} recorded no output"
    return json.loads(row["output"])


def latest_apply_result(db_path: Path) -> dict:
    return json.loads(_latest_output(db_path, "apply")["result"])


def _run_status(db_path: Path) -> str | None:
    connection = sqlite3.connect(str(db_path))
    try:
        row = connection.execute("SELECT status FROM runs ORDER BY rowid DESC LIMIT 1").fetchone()
    finally:
        connection.close()
    return row[0] if row else None


def drive(
    workspace: Path, context_file: str, decide: Decider
) -> tuple[int, list[dict], str | None, Path]:
    """Run the helper to completion. `decide(gate_index, proposal)` returns a decision or None to kill the run.

    Returns the worker's exit code, the proposals the gate showed, the run status or stderr, and
    the state database path.
    """
    db_path = workspace.parent / "run-fix-helper-state.db"
    connection = sqlite3.connect(str(db_path))
    connection.executescript(_HITL_ITEMS_SCHEMA)
    connection.commit()
    connection.close()
    inputs = {
        "failure_context_file": context_file,
        "failed_run_id": FAILED_RUN_ID,
        "node_id": NODE_ID,
    }
    env = dict(os.environ, ARTALIZED_SANDBOX="disabled")
    pipeline_path = workspace / PIPELINE_YAML
    run_id = create_test_run(
        pipeline_path, workspace, db_path, inputs=inputs, binding_profile="mock"
    )
    worker_arguments = ["--binding-profile", "mock"]
    for key, value in inputs.items():
        worker_arguments += ["--input", f"{key}={value}"]
    command = build_worker_command(run_id, pipeline_path, workspace, db_path, worker_arguments)
    process = DrainedProcess(command, cwd=workspace, env=env, merge_stderr=False)
    proposals: list[dict] = []
    resolved: set[str] = set()
    deadline = time.monotonic() + RUN_TIMEOUT_SECONDS
    try:
        while process.poll() is None:
            for item_id in _pending_review_item_ids(db_path):
                if item_id in resolved:
                    continue
                proposals.append(json.loads(_latest_output(db_path, "render")["proposal"]))
                decision = decide(len(proposals) - 1, proposals[-1])
                if decision is None:
                    process.kill()
                    process.wait()
                    return -9, proposals, _run_status(db_path), db_path
                _resolve(db_path, item_id, *decision)
                resolved.add(item_id)
            if time.monotonic() > deadline:
                process.kill()
                process.wait()
                raise AssertionError(f"run fix helper exceeded {RUN_TIMEOUT_SECONDS}s")
            time.sleep(POLL_INTERVAL_SECONDS)
        process.wait()
        stderr = process.stderr_text
        finish_test_run(
            db_path,
            run_id,
            None if process.returncode == 0 else RuntimeError(stderr or "run fix helper failed"),
        )
        status = _run_status(db_path)
        if process.returncode != 0:
            status = f"{status}\n{stderr}"
        return process.returncode, proposals, status, db_path
    finally:
        process.stop()


def run_driver_step(
    workspace: Path, scratch: Path, monkeypatch, step: str, inputs: dict
) -> tuple[int, dict]:
    """Run one step of the helper's driver in-process, as the engine would, and return its outputs."""
    scripts = REPO_ROOT / "packs" / "artalized" / "nodes" / "run-fix-helper" / "scripts"
    monkeypatch.syspath_prepend(str(scripts))
    import run_fix_helper_pipeline

    input_file, output_file = scratch / f"{step}-in.json", scratch / f"{step}-out.json"
    input_file.write_text(json.dumps(inputs), encoding="utf-8")
    output_file.unlink(missing_ok=True)
    monkeypatch.setenv("ARTALIZED_WORKSPACE_ROOT", str(workspace))
    monkeypatch.setenv("ARTALIZED_INPUT_FILE", str(input_file))
    monkeypatch.setenv("ARTALIZED_OUTPUT_FILE", str(output_file))
    monkeypatch.delenv("ARTALIZED_ADDITIONAL_CONTEXT", raising=False)
    code = run_fix_helper_pipeline.main([step])
    return code, json.loads(output_file.read_text()) if output_file.exists() else {}
