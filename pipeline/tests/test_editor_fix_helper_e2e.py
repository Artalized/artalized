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

"""End-to-end test for the editor fix helper (REQ-UI-104 task 03).

Drives the real `editor-fix-helper.yaml`, deployed into a seeded broken
workspace, as a real `artalized-engine run --binding-profile mock` subprocess
with the review gate resolved through the isolated run's state DB. Every
subprocess is bounded by a wall-clock timeout.

The enforced-sandbox proofs (REQ-SECURITY-010) run the `apply` node under
`ARTALIZED_SANDBOX=enforced` with the throwaway non-editable `artalized-engine`
venv first on `PATH`, once as a directly spawned worker and once launched by a
real server through its WebSocket API.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import os
import sqlite3
import subprocess
import sys
import time
from collections.abc import Iterator
from pathlib import Path
from typing import Callable

import pytest
import websockets
import yaml

_REPO_ROOT = Path(__file__).resolve().parents[2]

from artalized_pipeline.deploy import deploy_pack  # noqa: E402
from artalized_pipeline.drained_process import DrainedProcess  # noqa: E402
from artalized_pipeline.run_launcher import (  # noqa: E402
    build_worker_command,
    create_test_run,
    finish_test_run,
)
from artalized_pipeline.sandbox import sandbox_available  # noqa: E402

_RUN_TIMEOUT_SECONDS = 180
_POLL_INTERVAL_SECONDS = 0.2
_PIPELINE_YAML = (
    Path(".artalized") / "packs-fetched" / "artalized" / "pipelines" / "editor-fix-helper.yaml"
)

# Files the engine itself writes per run (state DB and its journal/wal files).
# Everything else under the workspace (bytecode caches aside) must be byte-identical after a cancel.
_ENGINE_OWNED_SUFFIXES = (".db", ".db-journal", ".db-wal", ".db-shm")

_HITL_ITEMS_SCHEMA = """
CREATE TABLE IF NOT EXISTS hitl_items (
    id TEXT PRIMARY KEY, pipeline_id TEXT NOT NULL, content TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'pending', response TEXT,
    created_at TEXT NOT NULL, updated_at TEXT NOT NULL, run_id TEXT, node_run_id TEXT,
    node_label TEXT, turn_index INTEGER NOT NULL DEFAULT 0, content_blocks TEXT,
    reprompt INTEGER NOT NULL DEFAULT 0, recommended TEXT, recommended_reason TEXT
);
"""

_SCHEMA_BROKEN = "pipeline:\n  id: broken-schema\n  tags: null\n"
_MAPPING_BROKEN = '{\n  "opus": "model-a",\n  "haiku": "model-b",\n}\n'
_EDGE_BROKEN = (
    "pipeline:\n  id: broken-edge\n  pack: artalized/reference\n  user_invocable: true\n  nodes:\n"
    "    begin:\n      type: start\n      run_lane: main\n"
    "    finish:\n      type: script\n      script: 'echo hi'\n"
    '      input:\n        upstream_output: "${nodes.ghost.output}"\n'
)
_READ_ONLY_COPY = "pipeline:\n  id: copied-pack-pipeline\n  note: belongs to pack\n"
_NONCLEARING_BROKEN = "pipeline:\n  id: stubborn\n  marker: DEMO-NONCLEARING-OLD\n  tags: null\n"

# The engine itself refuses to start any run while `.artalized/llm_model_mapping.json` is
# malformed, so the helper cannot repair that one file; the JSON class is exercised on another
# mapping file (recorded as a deviation on REQ-UI-104).
_MAPPING_PATH = ".artalized/pipelines/demo.mapping.json"

# class -> (target file, content, error message)
_CASES = {
    "schema_validation": (
        ".artalized/pipelines/broken-schema.yaml",
        _SCHEMA_BROKEN,
        "Schema validation failed: None is not of type 'array'",
    ),
    "malformed_mapping_json": (
        _MAPPING_PATH,
        _MAPPING_BROKEN,
        "Malformed demo.mapping.json: Expecting property name",
    ),
    "invalid_edge_target": (
        ".artalized/pipelines/broken-edge.yaml",
        _EDGE_BROKEN,
        "node 'finish' references unknown node 'ghost'",
    ),
    "read_only_pack": (
        ".artalized/pipelines/copied-pack-pipeline.yaml",
        _READ_ONLY_COPY,
        "This pipeline belongs to pack artalized/reference and is read-only",
    ),
}


def _seed_workspace(
    tmp_path: Path,
    error_class: str | None = None,
    *,
    target: str | None = None,
    content: str | None = None,
) -> Path:
    workspace = tmp_path / "caller"
    workspace.mkdir()
    deploy_pack(_REPO_ROOT, "artalized", workspace)
    if error_class is not None:
        path, text, _ = _CASES[error_class]
        path, text = target or path, content if content is not None else text
        file = workspace / path
        file.parent.mkdir(parents=True, exist_ok=True)
        file.write_text(text, encoding="utf-8")
    return workspace


def _snapshot(workspace: Path) -> dict[str, str]:
    """sha256 of every file under the workspace except the engine's own state files and bytecode caches."""
    result = {}
    for path in sorted(workspace.rglob("*")):
        if (
            path.is_file()
            and not path.name.endswith(_ENGINE_OWNED_SUFFIXES)
            and "__pycache__" not in path.parts
        ):
            result[path.relative_to(workspace).as_posix()] = hashlib.sha256(
                path.read_bytes()
            ).hexdigest()
    return result


def _pending_review_item_ids(db_path: Path) -> list[str]:
    if not db_path.exists():
        return []
    conn = sqlite3.connect(str(db_path))
    conn.row_factory = sqlite3.Row
    try:
        rows = conn.execute(
            "SELECT id, content_blocks FROM hitl_items WHERE status = 'pending'"
        ).fetchall()
    finally:
        conn.close()
    ids = []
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
    conn = sqlite3.connect(str(db_path))
    try:
        conn.execute(
            "UPDATE hitl_items SET status = 'resolved', response = ?, updated_at = ? WHERE id = ?",
            (
                json.dumps({"decision": decision, "feedback": feedback}),
                time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                item_id,
            ),
        )
        conn.commit()
    finally:
        conn.close()


def _latest_render_proposal(db_path: Path) -> dict:
    conn = sqlite3.connect(str(db_path))
    conn.row_factory = sqlite3.Row
    try:
        row = conn.execute(
            "SELECT output FROM node_runs WHERE short_id LIKE 'render%' AND output IS NOT NULL "
            "ORDER BY rowid DESC LIMIT 1"
        ).fetchone()
    finally:
        conn.close()
    assert row is not None, "render recorded no output"
    return json.loads(json.loads(row["output"])["proposal"])


def _latest_apply_output(db_path: Path) -> dict:
    conn = sqlite3.connect(str(db_path))
    conn.row_factory = sqlite3.Row
    try:
        row = conn.execute(
            "SELECT output FROM node_runs WHERE short_id LIKE 'apply%' AND output IS NOT NULL "
            "ORDER BY rowid DESC LIMIT 1"
        ).fetchone()
    finally:
        conn.close()
    assert row is not None, "apply recorded no output"
    return json.loads(row["output"])


def _run_status(db_path: Path) -> str | None:
    conn = sqlite3.connect(str(db_path))
    try:
        row = conn.execute("SELECT status FROM runs ORDER BY rowid DESC LIMIT 1").fetchone()
    finally:
        conn.close()
    return row[0] if row else None


Decider = Callable[[int, dict], "tuple[str, str | None] | None"]


def _drive(
    workspace: Path,
    inputs: dict[str, str],
    decide: Decider,
    *,
    sandbox: str = "disabled",
    extra_path: Path | None = None,
) -> tuple[int, list[dict], str | None]:
    """Run the helper to completion. `decide(gate_index, proposal)` returns a decision, or None to kill the run.

    `extra_path` is prepended to the worker's `PATH`, so a granted executable such as
    `artalized-engine` resolves there first. The worker command itself is unchanged. A failed
    run's status carries the worker's stderr.
    """
    db_path = workspace.parent / "fix-helper-state.db"
    conn = sqlite3.connect(str(db_path))
    conn.executescript(_HITL_ITEMS_SCHEMA)
    conn.commit()
    conn.close()
    env = dict(os.environ)
    env["ARTALIZED_SANDBOX"] = sandbox
    if extra_path is not None:
        env["PATH"] = f"{extra_path}{os.pathsep}{env.get('PATH', '')}"
    pipeline_path = workspace / _PIPELINE_YAML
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
    deadline = time.monotonic() + _RUN_TIMEOUT_SECONDS
    try:
        while process.poll() is None:
            for item_id in _pending_review_item_ids(db_path):
                if item_id in resolved:
                    continue
                proposal = _latest_render_proposal(db_path)
                proposals.append(proposal)
                decision = decide(len(proposals) - 1, proposal)
                if decision is None:
                    process.kill()
                    process.wait()
                    return -9, proposals, _run_status(db_path)
                _resolve(db_path, item_id, *decision)
                resolved.add(item_id)
            if time.monotonic() > deadline:
                process.kill()
                process.wait()
                raise AssertionError(f"fix helper run exceeded {_RUN_TIMEOUT_SECONDS}s")
            time.sleep(_POLL_INTERVAL_SECONDS)
        process.wait()
        stderr = process.stderr_text
        finish_test_run(
            db_path,
            run_id,
            None if process.returncode == 0 else RuntimeError(stderr or "fix helper failed"),
        )
        status = _run_status(db_path) if db_path.exists() else stderr
        if process.returncode != 0:
            status = f"{status}\n{stderr}"
        return process.returncode, proposals, status
    finally:
        process.stop()


def _inputs(error_class: str, *, document: str = "") -> dict[str, str]:
    path, _, message = _CASES[error_class]
    return {
        "error_class": error_class,
        "error_message": message,
        "target_path": path,
        "document": document,
    }


def _approve(_index: int, _proposal: dict):
    return ("approved", None)


class TestGateProposal:
    """(a) each class reaches the gate with the expected proposal; (b) approve writes and clears the error."""

    @pytest.mark.parametrize("error_class", sorted(_CASES))
    def test_gate_proposal_then_approve_writes_the_fix(self, tmp_path, error_class: str) -> None:
        workspace = _seed_workspace(tmp_path, error_class)
        path, original, message = _CASES[error_class]
        before = (workspace / path).read_text(encoding="utf-8")

        code, proposals, status = _drive(workspace, _inputs(error_class), _approve)

        assert code == 0 and status == "completed"
        proposal = proposals[0]
        assert proposal["error_class"] == error_class
        assert proposal["error_message"] == message
        assert proposal["file"] == path
        assert proposal["base_sha256"] == hashlib.sha256(before.encode()).hexdigest()
        assert proposal["edited"] is False
        after = (workspace / path).read_text(encoding="utf-8")
        assert after == proposal["proposed_content"]
        if error_class == "read_only_pack":
            assert after == before and proposal["diff"] == ""
        else:
            assert after != before and proposal["diff"].startswith(f"--- a/{path}")

    def test_schema_error_is_gone_after_approve(self, tmp_path) -> None:
        workspace = _seed_workspace(tmp_path, "schema_validation")
        _drive(workspace, _inputs("schema_validation"), _approve)
        assert "tags: null" not in (workspace / _CASES["schema_validation"][0]).read_text(
            encoding="utf-8"
        )

    def test_mapping_json_parses_after_approve(self, tmp_path) -> None:
        workspace = _seed_workspace(tmp_path, "malformed_mapping_json")
        _drive(workspace, _inputs("malformed_mapping_json"), _approve)
        json.loads((workspace / _CASES["malformed_mapping_json"][0]).read_text(encoding="utf-8"))

    def test_edge_target_review_is_clean_after_approve(self, tmp_path) -> None:
        workspace = _seed_workspace(tmp_path, "invalid_edge_target")
        path = workspace / _CASES["invalid_edge_target"][0]
        review = [
            "artalized-engine",
            "review",
            str(path),
            "--workspace",
            str(workspace),
            "--format",
            "json",
        ]
        env = dict(os.environ, ARTALIZED_SANDBOX="disabled")
        assert (
            subprocess.run(review, capture_output=True, text=True, timeout=120, env=env).returncode
            != 0
        )
        _drive(workspace, _inputs("invalid_edge_target"), _approve)
        assert (
            subprocess.run(review, capture_output=True, text=True, timeout=120, env=env).returncode
            == 0
        )

    def test_unsaved_document_is_fixed_and_write_diff_reflects_disk(self, tmp_path) -> None:
        workspace = _seed_workspace(tmp_path, "schema_validation")
        unsaved = _SCHEMA_BROKEN.replace("broken-schema", "renamed-in-editor")
        code, proposals, _ = _drive(
            workspace, _inputs("schema_validation", document=unsaved), _approve
        )
        assert code == 0
        assert "renamed-in-editor" in proposals[0]["proposed_content"]
        assert "renamed-in-editor" in proposals[0]["write_diff"]


class TestCancelAtGate:
    """(c) abandoning at the gate leaves the workspace byte-identical."""

    @pytest.mark.parametrize("error_class", sorted(_CASES))
    def test_cancel_leaves_workspace_byte_identical(self, tmp_path, error_class: str) -> None:
        workspace = _seed_workspace(tmp_path, error_class)
        before = _snapshot(workspace)

        _, proposals, _ = _drive(workspace, _inputs(error_class), lambda *_: None)

        assert len(proposals) == 1
        assert _snapshot(workspace) == before


class TestEditedLoopBack:
    """(d) reject with edited content, then approve writes the edited text exactly."""

    def test_edited_content_is_written_exactly(self, tmp_path) -> None:
        workspace = _seed_workspace(tmp_path, "schema_validation")
        path = workspace / _CASES["schema_validation"][0]
        edited = "pipeline:\n  id: broken-schema\n  tags:\n    - hand-edited\n"

        def decide(index: int, proposal: dict):
            if index == 0:
                return ("rejected", json.dumps({"edited_content": edited}))
            return ("approved", None)

        code, proposals, _ = _drive(workspace, _inputs("schema_validation"), decide)

        assert code == 0 and len(proposals) == 2
        assert proposals[1]["edited"] is True
        assert proposals[1]["proposed_content"] == edited
        assert path.read_text(encoding="utf-8") == edited


class TestNonClearingFix:
    """(e) a fix that does not clear the error applies, and the error is still reported."""

    def test_applies_and_error_remains(self, tmp_path) -> None:
        workspace = _seed_workspace(
            tmp_path,
            "schema_validation",
            target=".artalized/pipelines/stubborn.yaml",
            content=_NONCLEARING_BROKEN,
        )
        inputs = {
            "error_class": "schema_validation",
            "target_path": ".artalized/pipelines/stubborn.yaml",
            "error_message": "Schema validation failed: None is not of type 'array' DEMO-NONCLEARING",
        }

        code, _, _ = _drive(workspace, inputs, _approve)

        after = (workspace / ".artalized/pipelines/stubborn.yaml").read_text(encoding="utf-8")
        assert code == 0
        assert "DEMO-NONCLEARING-NEW" in after
        assert "tags: null" in after


class TestRefusal:
    def test_empty_target_path_fails_the_run_and_writes_nothing(self, tmp_path) -> None:
        workspace = _seed_workspace(tmp_path)
        before = _snapshot(workspace)
        code, proposals, _ = _drive(
            workspace,
            {"error_class": "schema_validation", "target_path": "", "error_message": "m"},
            _approve,
        )
        assert code != 0 and proposals == []
        assert _snapshot(workspace) == before


class TestPostureAndSandbox:
    def test_pipeline_grants_nothing_beyond_apply_executable(self) -> None:
        document = yaml.safe_load(
            (_REPO_ROOT / "packs/artalized/pipelines/editor-fix-helper.yaml").read_text()
        )
        grants = {
            nid: node["capabilities"]
            for nid, node in document["pipeline"]["nodes"].items()
            if "capabilities" in node
        }
        assert grants == {"apply": {"executables": ["artalized-engine"]}}
        assert document["pipeline"].get("user_invocable") is False

    @pytest.mark.skipif(not sandbox_available(), reason="host lacks a usable bubblewrap sandbox")
    def test_helper_completes_under_enforced_sandbox(
        self, tmp_path, non_editable_engine_bin: Path
    ) -> None:
        workspace = _seed_workspace(tmp_path, "schema_validation")
        sentinel = tmp_path / "sentinel.txt"
        sentinel.write_bytes(b"outside the workspace\n")
        sentinel_before = sentinel.read_bytes()
        before = _snapshot(workspace)

        code, proposals, status = _drive(
            workspace,
            _inputs("schema_validation"),
            _approve,
            sandbox="enforced",
            extra_path=non_editable_engine_bin,
        )

        target = _CASES["schema_validation"][0]
        assert (code, status) == (0, "completed"), status
        assert len(proposals) == 1
        assert "tags: null" not in (workspace / target).read_text(encoding="utf-8")
        apply_output = _latest_apply_output(workspace.parent / "fix-helper-state.db")
        assert apply_output["applied"] == "true"
        assert apply_output["file"] == target
        revalidation = json.loads(apply_output["revalidation"])
        assert "ok" in revalidation and "report" in revalidation
        after = _snapshot(workspace)
        assert [path for path in after if after[path] != before.get(path)] == [target]
        assert sentinel.read_bytes() == sentinel_before


_SERVER_START_SECONDS = 30
_SERVER_RUNNING_LINE = "Artalized server running on"


def _start_server(workspace: Path, db_path: Path, engine_bin: Path) -> tuple[DrainedProcess, str]:
    """Start `artalized_server` enforcing the sandbox, the non-editable engine first on `PATH`."""
    env = dict(os.environ)
    env["ARTALIZED_SANDBOX"] = "enforced"
    env["PATH"] = f"{engine_bin}{os.pathsep}{env.get('PATH', '')}"
    process = DrainedProcess(
        [
            sys.executable, "-u", "-m", "artalized_server",
            "--host", "127.0.0.1", "--no-auth",
            "--db", str(db_path), "--config-dir", str(workspace),
        ],
        cwd=workspace, env=env,
    )  # fmt: skip
    try:
        line = process.wait_for_line(_SERVER_RUNNING_LINE, _SERVER_START_SECONDS)
    except AssertionError:
        process.stop()
        raise
    return process, f"ws://127.0.0.1:{line.strip().rsplit(':', 1)[-1]}"


def _stop_server(process: DrainedProcess) -> None:
    process.stop()


def _seed_server_registrations(workspace: Path, db_path: Path) -> None:
    """Register the workspace project and the helper pipeline, as the server's own registries do."""
    from artalized_server.projects import ProjectRegistry
    from artalized_server.registry import PipelineRegistry
    from artalized_server.run_monitor import RunMonitorStore
    from artalized_server.store import SQLiteStateStore

    RunMonitorStore(db_path=db_path)
    store = SQLiteStateStore(db_path=db_path)
    store.open()
    try:
        ProjectRegistry(store).register("fix-helper-enforced", str(workspace))
        PipelineRegistry(store).register(str(workspace), _PIPELINE_YAML.as_posix())
    finally:
        store.close()


def _query_one(db_path: Path, statement: str, parameters: tuple = ()) -> sqlite3.Row | None:
    conn = sqlite3.connect(str(db_path))
    conn.row_factory = sqlite3.Row
    try:
        return conn.execute(statement, parameters).fetchone()
    finally:
        conn.close()


def _poll(read: Callable[[], object], description: str) -> object:
    deadline = time.monotonic() + _RUN_TIMEOUT_SECONDS
    while time.monotonic() < deadline:
        value = read()
        if value:
            return value
        time.sleep(_POLL_INTERVAL_SECONDS)
    raise AssertionError(f"timed out after {_RUN_TIMEOUT_SECONDS}s waiting for {description}")


def _finished_run_status(db_path: Path, run_id: str) -> str | None:
    """The run's status once it is terminal, else None."""
    row = _query_one(db_path, "SELECT status FROM runs WHERE id = ?", (run_id,))
    status = row["status"] if row else None
    return status if status in ("completed", "failed", "cancelled") else None


def _call(uri: str, message: dict) -> dict:
    async def exchange() -> dict:
        async with websockets.connect(uri) as connection:
            await connection.send(json.dumps(message))
            return json.loads(await asyncio.wait_for(connection.recv(), timeout=60))

    return asyncio.run(exchange())


@pytest.fixture
def enforced_server(tmp_path, non_editable_engine_bin: Path) -> Iterator[tuple[str, Path, Path]]:
    """Yield `(uri, workspace, server DB)` of a server enforcing the sandbox, stopped afterwards."""
    workspace = _seed_workspace(tmp_path, "schema_validation")
    db_path = workspace / ".artalized" / "state.db"
    _seed_server_registrations(workspace, db_path)
    process, uri = _start_server(workspace, db_path, non_editable_engine_bin)
    try:
        yield uri, workspace, db_path
    finally:
        _stop_server(process)


class TestServerLaunchedEnforcedRun:
    """REQ-SECURITY-010 AC-004: a server-launched run completes its apply node under the enforced sandbox."""

    @pytest.mark.skipif(not sandbox_available(), reason="host lacks a usable bubblewrap sandbox")
    def test_server_launched_run_completes_its_apply_node(self, enforced_server) -> None:
        uri, workspace, db_path = enforced_server
        target = _CASES["schema_validation"][0]
        pipeline_id = _query_one(
            db_path,
            "SELECT id FROM pipelines WHERE pipeline_config = ?",
            (_PIPELINE_YAML.as_posix(),),
        )["id"]

        triggered = _call(
            uri,
            {
                "type": "trigger_pipeline",
                "pipeline_id": pipeline_id,
                "binding_profile": "mock",
                "inputs": _inputs("schema_validation"),
            },
        )
        assert triggered["type"] == "pipeline_triggered", triggered
        run_id = triggered["run_id"]

        gate = _poll(
            lambda: _query_one(
                db_path,
                "SELECT node_run_id FROM hitl_items WHERE run_id = ? AND status = 'pending'",
                (run_id,),
            ),
            "the review gate to open",
        )
        decided = _call(
            uri,
            {
                "type": "hitl.review.decide",
                "run_id": run_id,
                "node_run_id": gate["node_run_id"],
                "decision": "approved",
            },
        )
        assert decided["type"] == "hitl.review.decide_ok", decided

        final_status = _poll(lambda: _finished_run_status(db_path, run_id), "the run to finish")
        assert final_status == "completed", final_status
        assert "tags: null" not in (workspace / target).read_text(encoding="utf-8")
        apply_output = _latest_apply_output(db_path)
        assert apply_output["applied"] == "true"
        assert apply_output["file"] == target
        revalidation = json.loads(apply_output["revalidation"])
        assert "ok" in revalidation and "report" in revalidation


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(pytest.main([__file__, "-q"]))


class TestDemoSchemaTarget:
    """The demo's schema target is fixed by the mock propose step and validates afterwards."""

    def test_demo_file_is_fixed_to_a_schema_valid_pipeline(self, tmp_path) -> None:
        import jsonschema

        target = ".artalized/pipelines/fix-helper-schema-example.yaml"
        demo_text = (_REPO_ROOT / "demo/pipelines/fix-helper-schema-example.yaml").read_text(
            encoding="utf-8"
        )
        workspace = _seed_workspace(tmp_path, "schema_validation", target=target, content=demo_text)
        schema = json.loads(
            (_REPO_ROOT / ".artalized/schemas/pipeline.schema.json").read_text(encoding="utf-8")
        )
        with pytest.raises(jsonschema.ValidationError, match="None is not of type 'array'"):
            jsonschema.validate(yaml.safe_load(demo_text), schema)

        inputs = {
            "error_class": "schema_validation",
            "target_path": target,
            "error_message": "Schema validation failed: None is not of type 'array'",
        }
        code, _, _ = _drive(workspace, inputs, _approve)

        assert code == 0
        fixed = (workspace / target).read_text(encoding="utf-8")
        assert "tools: []" in fixed and "tools: null" not in fixed
        jsonschema.validate(yaml.safe_load(fixed), schema)
