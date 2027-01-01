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

"""REQ-PIPELINE-107 and REQ-PIPELINE-152: the first-party run-auditor pack pipeline.

Static checks on the versioned scope prompts, and one real `artalized-engine`
run under the mock binding profile proving the dynamic fan-out yields one
verdict per audit item (a finding for each demo-marked item, a pass otherwise).
"""

from __future__ import annotations

import json
import os
import re
import sqlite3
import subprocess
import sys
from pathlib import Path

import pytest

from artalized_pipeline.audit_model import ORIGINS, SCOPES
from artalized_pipeline.deploy import deploy_pack
from artalized_pipeline.run_launcher import build_worker_command, create_test_run, finish_test_run

_REPO_ROOT = Path(__file__).resolve().parents[2]
_NODE_DIR = _REPO_ROOT / "packs" / "artalized" / "nodes" / "run-auditor"
_HANDBOOK = _REPO_ROOT / "doc" / "pipeline-authoring.md"
_PIPELINE_YAML = (
    Path(".artalized") / "packs-fetched" / "artalized" / "pipelines" / "run-auditor.yaml"
)
_RUN_TIMEOUT_SECONDS = 180


def _handbook_slugs() -> set[str]:
    """GitHub-style heading slugs of the pipeline authoring handbook."""
    slugs = set()
    for line in _HANDBOOK.read_text(encoding="utf-8").splitlines():
        match = re.match(r"^#{1,6}\s+(.*?)\s*$", line)
        if match:
            slug = re.sub(r"[^\w\s-]", "", match.group(1).lower()).strip().replace(" ", "-")
            slugs.add(slug)
    return slugs


def _scopes() -> dict:
    return json.loads((_NODE_DIR / "scopes.json").read_text(encoding="utf-8"))


def test_every_scope_has_a_positive_integer_version_and_a_prompt_section() -> None:
    scopes = _scopes()
    context = (_NODE_DIR / "context.md").read_text(encoding="utf-8")

    assert set(scopes) == set(SCOPES)
    for scope in SCOPES:
        version = scopes[scope]["version"]
        assert isinstance(version, int) and not isinstance(version, bool) and version >= 1
        assert f"## Scope: {scope}\n" in context


def test_every_handbook_rule_anchor_is_a_heading_of_the_handbook() -> None:
    slugs = _handbook_slugs()

    for scope, entry in _scopes().items():
        for anchor in entry["handbook_rules"]:
            assert anchor in slugs, f"{scope}: '{anchor}' is not a heading of {_HANDBOOK.name}"


def test_only_efficiency_and_fit_may_cite_handbook_rules() -> None:
    cited = {scope for scope, entry in _scopes().items() if entry["handbook_rules"]}

    assert cited == {"efficiency", "fit"}


def test_contract_returns_one_verdict_object_per_scope_and_the_prompt_names_every_origin() -> None:
    """One session per node answers a list of per-scope verdicts."""
    contract = json.loads(
        (_REPO_ROOT / "packs" / "artalized" / "contracts" / "run-auditor-verdict.json").read_text(
            encoding="utf-8"
        )
    )
    context = (_NODE_DIR / "context.md").read_text(encoding="utf-8")

    assert contract["output"]["verdicts"] == {"type": "list", "items": {"type": "object"}}
    assert contract["output"]["item_id"]["required"] is False
    assert contract == json.loads((_NODE_DIR / "contract.json").read_text(encoding="utf-8"))
    for origin in ORIGINS:
        assert f"`{origin}`" in context
    for key in ("definition", "sources", "executions", "node_identity"):
        assert f"`{key}`" in context


def _audit_item(item_id: str, node_id: str, scopes: list[str]) -> dict:
    """One deep-audit item: a node, its sources and chosen executions, and the scopes to judge."""
    return {
        "item_id": item_id,
        "deep_audit_id": "deep-audit-test",
        "node_identity": node_id,
        "node_type": "agent",
        "definition_hash": "0" * 64,
        "definition": {"id": node_id, "type": "agent"},
        "sources": [],
        "executions": [
            {"node_run_id": f"{item_id}-{index}", "evidence": {}, "citations": []}
            for index in (1, 2)
        ],
        "scopes": [{"scope": scope, "scope_version": 1} for scope in scopes],
        "baseline": None,
        "estimate_tokens": 1000,
    }


def _final_json_block(final_message: str) -> dict:
    """The last fenced json block of an agent's final message, as the engine reads it."""
    blocks = re.findall(r"```json\n(.*?)\n```", final_message, flags=re.DOTALL)
    return json.loads(blocks[-1])


def _run_auditor(tmp_path: Path, items: list[dict]) -> list[dict]:
    workspace = tmp_path / "caller"
    workspace.mkdir()
    deploy_pack(_REPO_ROOT, "artalized", workspace)
    # The pipeline pins `model: sonnet`; startup requires the workspace mapping to define it.
    (workspace / ".artalized" / "llm_model_mapping.json").write_text(
        json.dumps({"sonnet": "mock-sonnet"}), encoding="utf-8"
    )
    db_path = tmp_path / "state.db"
    inputs = {"audit_items": json.dumps(items)}
    pipeline_path = workspace / _PIPELINE_YAML
    run_id = create_test_run(
        pipeline_path, workspace, db_path, inputs=inputs, binding_profile="mock"
    )
    arguments = ["--binding-profile", "mock", "--input", f"audit_items={inputs['audit_items']}"]
    command = build_worker_command(run_id, pipeline_path, workspace, db_path, arguments)
    environment = dict(os.environ, ARTALIZED_SANDBOX="disabled")
    completed = subprocess.run(
        command,
        cwd=workspace,
        env=environment,
        capture_output=True,
        text=True,
        timeout=_RUN_TIMEOUT_SECONDS,
        check=False,
    )
    finish_test_run(
        db_path,
        run_id,
        None if completed.returncode == 0 else RuntimeError(completed.stderr or "run failed"),
    )
    assert completed.returncode == 0, completed.stderr
    connection = sqlite3.connect(str(db_path))
    connection.row_factory = sqlite3.Row
    try:
        rows = connection.execute(
            "SELECT status, output, item_key FROM node_runs WHERE short_id = 'audit_item'"
        ).fetchall()
    finally:
        connection.close()
    # The branches run concurrently, so the rows are created in whatever order they start: key
    # them by the fan-out item ("audit_fan_out/<index>") to line them up with the items.
    return sorted(
        (dict(row) for row in rows), key=lambda row: int(row["item_key"].rsplit("/", 1)[1])
    )


@pytest.mark.skipif(not (_REPO_ROOT / "mock").is_dir(), reason="mock agent unavailable")
def test_mock_run_answers_every_scope_of_a_node_in_one_session_across_its_executions(
    tmp_path: Path,
) -> None:
    items = [_audit_item(f"demo-{scope}", f"audit-demo-{scope}", list(SCOPES)) for scope in SCOPES]
    items.append(_audit_item("plain", "ordinary-node", list(SCOPES)))
    # Several markers on one node place one finding per marked scope.
    items.append(
        _audit_item("draft", "audit-demo-intent audit-demo-efficiency audit-demo-fit", ["intent"])
    )

    rows = _run_auditor(tmp_path, items)

    assert len(rows) == len(items)  # one session per node, not per scope or execution
    assert all(row["status"] == "completed" for row in rows)
    answers = [_final_json_block(row["output"])["verdicts"] for row in rows]
    for answer in answers:
        assert sorted(entry["scope"] for entry in answer) == sorted(SCOPES)
    for scope, answer in zip(SCOPES, answers[: len(SCOPES)], strict=True):
        by_scope = {entry["scope"]: entry for entry in answer}
        assert by_scope[scope]["verdict"] == "finding"
        assert {entry["verdict"] for name, entry in by_scope.items() if name != scope} == {"pass"}
        finding = by_scope[scope]
        if "origin" in finding:
            assert finding["origin"] in ORIGINS
            assert finding["handbook_rule"] in _handbook_slugs()
    assert {entry["verdict"] for entry in answers[len(SCOPES)]} == {"pass"}
    draft = {entry["scope"]: entry["verdict"] for entry in answers[-1]}
    assert [scope for scope, verdict in draft.items() if verdict == "finding"] == [
        "intent",
        "efficiency",
        "fit",
    ]


def _emit_items(tmp_path: Path, inputs: dict) -> subprocess.CompletedProcess:
    input_file = tmp_path / "input.json"
    input_file.write_text(json.dumps(inputs), encoding="utf-8")
    return subprocess.run(
        [sys.executable, str(_NODE_DIR / "scripts" / "emit_items.py")],
        env=dict(os.environ, ARTALIZED_INPUT_FILE=str(input_file)),
        capture_output=True,
        text=True,
        check=False,
    )


def test_emit_items_reads_a_work_list_far_over_the_script_input_ceiling_from_its_file(
    tmp_path: Path,
) -> None:
    items = [_audit_item(f"item-{index}", "node", ["intent"]) for index in range(400)]
    work_list = tmp_path / "items.json"
    work_list.write_text(json.dumps(items), encoding="utf-8")
    assert work_list.stat().st_size > 16_384

    completed = _emit_items(tmp_path, {"audit_items_file": str(work_list), "audit_items": ""})

    assert completed.returncode == 0, completed.stderr
    assert json.loads(completed.stdout) == items


def test_emit_items_falls_back_to_the_inline_list_and_refuses_an_empty_one(tmp_path: Path) -> None:
    inline = _emit_items(tmp_path, {"audit_items_file": "", "audit_items": '[{"item_id": "a"}]'})
    empty = _emit_items(tmp_path, {"audit_items_file": "", "audit_items": " "})

    assert json.loads(inline.stdout) == [{"item_id": "a"}]
    assert empty.returncode == 1
    assert "nothing to audit" in empty.stderr
