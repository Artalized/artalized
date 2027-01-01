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


"""End-to-end test of skill-to-pipeline under the mock binding (REQ-PLATFORM-053 AC-005).

Drives the real `skill-to-pipeline.yaml` deployed into a real workspace as an `artalized-engine`
worker subprocess: the generator is the pack's scripted mock, the improver is the real nested
pipeline, and the closing review gate is resolved directly in the run's state database. The skill is
a non-acme fixture. Every subprocess wait is bounded so a hang is a clear assertion failure.
"""

from __future__ import annotations

import json
import os
import shutil
import sqlite3
import subprocess
import sys
import time
from pathlib import Path

import pytest
import yaml

_REPO_ROOT = Path(__file__).resolve().parents[2]
_PACK_ROOT = _REPO_ROOT / "packs" / "artalized"
_SKILL_SCRIPTS = _PACK_ROOT / "nodes" / "skill-to-pipeline" / "scripts"
_FIXTURES = Path(__file__).parent / "fixtures" / "skill_to_pipeline"
sys.path.insert(0, str(_SKILL_SCRIPTS))

import improver_findings as findings_mod  # noqa: E402
import skill_report as report_mod  # noqa: E402

from artalized_pipeline.deploy import deploy_pack  # noqa: E402
from artalized_pipeline.drained_process import DrainedProcess  # noqa: E402
from artalized_pipeline.run_launcher import (  # noqa: E402
    build_worker_command,
    create_test_run,
    finish_test_run,
)

_RUN_TIMEOUT_SECONDS = 420
_GENERATED_ID = "skill-to-pipeline-generated"

_HITL_ITEMS_SCHEMA = """
CREATE TABLE IF NOT EXISTS hitl_items (
    id TEXT PRIMARY KEY, pipeline_id TEXT NOT NULL, content TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'pending', response TEXT, created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL, run_id TEXT, node_run_id TEXT, node_label TEXT,
    turn_index INTEGER NOT NULL DEFAULT 0, content_blocks TEXT,
    reprompt INTEGER NOT NULL DEFAULT 0, recommended TEXT, recommended_reason TEXT
);
"""


def _pending_review_ids(db_path: Path) -> list[str]:
    if not db_path.exists():
        return []
    connection = sqlite3.connect(str(db_path))
    try:
        rows = connection.execute(
            "SELECT id, content_blocks FROM hitl_items WHERE status = 'pending'"
        ).fetchall()
    finally:
        connection.close()
    ids = []
    for item_id, blocks in rows:
        try:
            parsed = json.loads(blocks) if blocks else []
        except ValueError:
            continue
        if isinstance(parsed, list) and any(
            isinstance(block, dict) and block.get("type") == "review" for block in parsed
        ):
            ids.append(item_id)
    return ids


def _approve(db_path: Path, item_id: str) -> None:
    connection = sqlite3.connect(str(db_path))
    try:
        connection.execute(
            "UPDATE hitl_items SET status = 'resolved', response = ?, updated_at = ? WHERE id = ?",
            (
                json.dumps({"decision": "approved", "feedback": None}),
                time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                item_id,
            ),
        )
        connection.commit()
    finally:
        connection.close()


def _run_skill_to_pipeline(workspace: Path, db_path: Path) -> int:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    connection = sqlite3.connect(str(db_path))
    connection.executescript(_HITL_ITEMS_SCHEMA)
    connection.commit()
    connection.close()
    environment = dict(os.environ, ARTALIZED_SANDBOX="disabled")
    pipeline_yaml = (
        workspace
        / ".artalized"
        / "packs-fetched"
        / "artalized"
        / "pipelines"
        / "skill-to-pipeline.yaml"
    )
    inputs = {
        "skill_path": str(workspace / "fixture-skill"),
        "exercises_path": str(workspace / "exercises.json"),
        "iteration_cap": "1",
        "runs_per_variant": "1",
        "token_budget": "200000",
    }
    run_id = create_test_run(
        pipeline_yaml, workspace, db_path, inputs=inputs, binding_profile="mock"
    )
    arguments = ["--binding-profile", "mock"] + [
        part for key, value in inputs.items() for part in ("--input", f"{key}={value}")
    ]
    process = DrainedProcess(
        build_worker_command(run_id, pipeline_yaml, workspace, db_path, arguments),
        cwd=workspace,
        env=environment,
    )
    resolved: set[str] = set()
    deadline = time.monotonic() + _RUN_TIMEOUT_SECONDS
    try:
        while process.poll() is None:
            for item_id in _pending_review_ids(db_path):
                if item_id not in resolved:
                    _approve(db_path, item_id)
                    resolved.add(item_id)
            if time.monotonic() > deadline:
                process.kill()
                process.wait()
                raise AssertionError(f"skill-to-pipeline exceeded {_RUN_TIMEOUT_SECONDS}s")
            time.sleep(0.2)
        finish_test_run(
            db_path, run_id, None if process.returncode == 0 else RuntimeError("run failed")
        )
        return process.returncode
    finally:
        process.stop()


@pytest.fixture()
def vetted_workspace(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    monkeypatch.setenv("ARTALIZED_SANDBOX", "disabled")
    workspace = tmp_path / "caller"
    workspace.mkdir()
    deploy_pack(_REPO_ROOT, "artalized", workspace)
    shutil.copytree(_FIXTURES / "fixture-skill", workspace / "fixture-skill")
    shutil.copy(_FIXTURES / "exercises.json", workspace / "exercises.json")
    returncode = _run_skill_to_pipeline(workspace, workspace / ".artalized" / "skill-state.db")
    assert returncode == 0
    return workspace


def test_vets_a_pipeline_generated_from_a_non_acme_skill(vetted_workspace: Path) -> None:
    pipelines = vetted_workspace / ".artalized" / "pipelines"
    generated = pipelines / "fixture-skill.yaml"
    assert yaml.safe_load(generated.read_text())["pipeline"]["id"] == _GENERATED_ID

    findings = findings_mod.load(findings_mod.findings_path(generated))
    baselines = [b for section in findings["targets"].values() for b in section["baselines"]]
    assert baselines and baselines[0]["runs"]

    report = (pipelines / "fixture-skill.skill-vetting-report.md").read_text()
    assert "Vetted pipeline" in report and "Skill baseline" in report
    assert "| Median wall-clock seconds |" in report
    assert "not measured" not in report


def test_costlier_pipeline_without_a_backing_node_does_not_earn_its_cost(
    vetted_workspace: Path,
) -> None:
    generated = vetted_workspace / ".artalized" / "pipelines" / "fixture-skill.yaml"
    document = yaml.safe_load(generated.read_text())
    document["pipeline"]["nodes"] = {
        "begin": {"type": "start"},
        "only_agent": {"type": "agent", "prompt": "x"},
    }
    comparison = findings_mod.DeliveredComparison(
        baseline_runs=[{"passed": True, "metrics": {"total_tokens": 100, "wall_clock_seconds": 1}}],
        delivered_runs=[
            {"passed": True, "metrics": {"total_tokens": 900, "wall_clock_seconds": 2}}
        ],
        delivered_source="the pipeline as generated",
        stop_reason="iteration cap reached",
        review="approved",
    )
    assert "does not earn its cost" in report_mod.render_report(document, comparison)


def test_no_skill_to_pipeline_file_references_acme() -> None:
    files = [
        _PACK_ROOT / "pipelines" / "skill-to-pipeline.yaml",
        *_SKILL_SCRIPTS.glob("*.py"),
        *(_PACK_ROOT / "bindings").glob("skill-to-pipeline.*"),
        _PACK_ROOT / "mock-workflows" / "skill-to-pipeline-generate.yaml",
        *_FIXTURES.rglob("*"),
    ]
    offenders = [str(f) for f in files if f.is_file() and "acme" in f.read_text().lower()]
    assert offenders == []


def test_skill_to_pipeline_and_its_demo_wrapper_pass_engine_review(tmp_path: Path) -> None:
    workspace = tmp_path / "caller"
    workspace.mkdir()
    deploy_pack(_REPO_ROOT, "artalized", workspace)
    pipelines = workspace / ".artalized" / "pipelines"
    pipelines.mkdir(parents=True, exist_ok=True)
    shutil.copy(_REPO_ROOT / "demo" / "pipelines" / "skill-to-pipeline-example.yaml", pipelines)
    for target in (
        workspace
        / ".artalized"
        / "packs-fetched"
        / "artalized"
        / "pipelines"
        / "skill-to-pipeline.yaml",
        pipelines / "skill-to-pipeline-example.yaml",
    ):
        completed = subprocess.run(
            ["artalized-engine", "review", str(target), "--workspace", str(workspace)],
            capture_output=True,
            text=True,
            timeout=120,
            check=False,
        )
        assert completed.returncode == 0, completed.stdout + completed.stderr
