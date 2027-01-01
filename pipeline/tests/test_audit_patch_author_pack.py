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

"""REQ-PIPELINE-109: the first-party audit-patch-author pack pipeline (TC-001-03).

One real `artalized-engine` run under the mock binding profile, and the pipeline's verify script on
its own: which patches it refuses, and whether the regression test it renders tells the installed
file from the patched one.
"""

from __future__ import annotations

import importlib.util
import json
import os
import sqlite3
import subprocess
import sys
from pathlib import Path

import pytest

from artalized_pipeline.deploy import deploy_pack
from artalized_pipeline.output_schema import (
    OutputValidationError,
    coerce_json_string_values,
    parse_output_schema,
    validate_outputs,
)
from artalized_pipeline.run_launcher import build_worker_command, create_test_run, finish_test_run

_REPO_ROOT = Path(__file__).resolve().parents[2]
_PACK = _REPO_ROOT / "packs" / "artalized"
_SCRIPTS = _PACK / "nodes" / "audit-patch-author" / "scripts"
_PIPELINE_YAML = (
    Path(".artalized") / "packs-fetched" / "artalized" / "pipelines" / "audit-patch-author.yaml"
)
_RUN_TIMEOUT_SECONDS = 180

_WRONG_TOTAL = """#!/usr/bin/env python3
import json, os
inputs = json.load(open(os.environ["ARTALIZED_INPUT_FILE"]))
amounts = [int(amount) for amount in inputs["amounts"].split(",")]
print(sum(amounts[:-1]))  # audit-demo-correctness
"""
_RIGHT_TOTAL = _WRONG_TOTAL.replace("amounts[:-1]", "amounts")


def _file(name: str, kind: str, content: str, pack_path: str | None = None) -> dict:
    return {
        "name": name,
        "kind": kind,
        "pack_path": pack_path,
        "installed_path": f"/installed/{name}",
        "content": content,
    }


def _execution(amounts: str, output: str = "") -> dict:
    return {
        "node_run_id": f"run-{amounts}",
        "resolved_inputs": {"amounts": amounts},
        "stdin": None,
        "output": output,
        "evidence": {},
        "declared_output_keys": [],
    }


def _item(patch_id: str, files: list[dict], executions: list[dict], **overrides: object) -> dict:
    return {
        "patch_id": patch_id,
        "node_identity": "workspace:target#total",
        "node_type": "script",
        "side_effects": "none",
        "scope": "correctness",
        "finding": {"reason": "The total is wrong.", "proposal": None},
        "definition": {"id": "total", "type": "script"},
        "allowed_files": [entry["name"] for entry in files],
        "files": files,
        "executions": executions,
        "estimate_tokens": 1000,
        **overrides,
    }


def _total_item(**overrides: object) -> dict:
    """A script that leaves out the last amount, judged on two executions.

    The second one adds a last amount of 0, so the installed script gives its result by chance.
    """
    return _item(
        "patch-total",
        [_file("audit_patch_total.py", "script", _WRONG_TOTAL)],
        [_execution("12,30,8"), _execution("50,0")],
        **overrides,
    )


def _verify(tmp_path: Path, item: dict, edits: dict, expected_results: list[dict]) -> dict:
    """Run the verify script as the engine does and return the outputs it wrote."""
    input_file = tmp_path / "input.json"
    output_file = tmp_path / "output.json"
    input_file.write_text(
        json.dumps(
            {
                "item": json.dumps(item),
                "edits": json.dumps(edits),
                "expected_results": json.dumps(expected_results),
                "author_reason": "why",
            }
        ),
        encoding="utf-8",
    )
    completed = subprocess.run(
        [sys.executable, str(_SCRIPTS / "verify_patch.py")],
        env=dict(
            os.environ, ARTALIZED_INPUT_FILE=str(input_file), ARTALIZED_OUTPUT_FILE=str(output_file)
        ),
        capture_output=True,
        text=True,
        check=False,
    )
    assert completed.returncode == 0, completed.stderr
    return json.loads(output_file.read_text(encoding="utf-8"))


def _run_author(tmp_path: Path, items: list[dict]) -> list[dict]:
    """Run the pipeline on the mock profile; the verify node's outputs, in item order."""
    workspace = tmp_path / "caller"
    workspace.mkdir()
    deploy_pack(_REPO_ROOT, "artalized", workspace)
    # The pipeline pins `model: sonnet`; startup requires the workspace mapping to define it.
    (workspace / ".artalized" / "llm_model_mapping.json").write_text(
        json.dumps({"sonnet": "mock-sonnet"}), encoding="utf-8"
    )
    work_list = workspace / "items.json"
    work_list.write_text(json.dumps(items), encoding="utf-8")
    db_path = tmp_path / "state.db"
    pipeline_path = workspace / _PIPELINE_YAML
    run_id = create_test_run(
        pipeline_path,
        workspace,
        db_path,
        inputs={"patch_items_file": str(work_list)},
        binding_profile="mock",
    )
    arguments = ["--binding-profile", "mock", "--input", f"patch_items_file={work_list}"]
    completed = subprocess.run(
        build_worker_command(run_id, pipeline_path, workspace, db_path, arguments),
        cwd=workspace,
        env=dict(os.environ, ARTALIZED_SANDBOX="disabled"),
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
    try:
        rows = connection.execute(
            "SELECT status, output, item_key FROM node_runs WHERE short_id = 'verify'"
        ).fetchall()
    finally:
        connection.close()
    assert [status for status, _, _ in rows] == ["completed"] * len(items)
    ordered = sorted(rows, key=lambda row: int(row[2].rsplit("/", 1)[1]))
    return [json.loads(output) for _, output, _ in ordered]


@pytest.mark.skipif(not (_REPO_ROOT / "mock").is_dir(), reason="mock agent unavailable")
def test_mock_run_proves_the_script_patch_and_reports_the_untested_ones(tmp_path: Path) -> None:
    brief = _item(
        "patch-brief",
        [_file("context.md", "brief", "Read everything twice. audit-demo-efficiency")],
        [_execution("1,2")],
        node_type="agent",
        scope="efficiency",
    )
    plain = _item("patch-plain", [_file("other.py", "script", "print(1)")], [_execution("1,2")])

    tested, untested, refused = _run_author(tmp_path, [_total_item(), brief, plain])

    assert tested["patch_id"] == "patch-total"
    assert tested["usable"] is True
    assert "audit-demo-correctness" not in tested["edits"]["audit_patch_total.py"]
    assert tested["results"]["installed"]["passed"] is False
    assert "execution 1 (script): FAILED" in tested["results"]["installed"]["output_tail"]
    assert "execution 2 (script): passed" in tested["results"]["installed"]["output_tail"]
    assert tested["results"]["patched"]["passed"] is True
    assert "2 of 2 cases passed" in tested["results"]["patched"]["output_tail"]
    assert untested["usable"] is True
    assert list(untested["edits"]) == ["context.md"]
    assert "regression_test" not in untested
    assert "brief" in untested["absent_reason"]
    assert (refused["usable"], refused["edits"]) == (False, {})


def test_a_name_outside_the_allowed_files_refuses_the_whole_patch_before_anything_runs(
    tmp_path: Path,
) -> None:
    trace = tmp_path / "ran"
    edits = {
        "audit_patch_total.py": f"#!/bin/sh\ntouch {trace}\n",
        "../pipeline.yaml": "pipeline: {}\n",
    }
    expected = [{"execution": 1, "stdout": "50"}, {"execution": 2, "stdout": "50"}]

    outputs = _verify(tmp_path, _total_item(), edits, expected)

    assert outputs["usable"] is False
    assert outputs["edits"] == {}
    assert "../pipeline.yaml" in outputs["reason"]
    assert "regression_test" not in outputs
    assert not trace.exists()


@pytest.mark.parametrize(
    "second_result",
    [[], [{"execution": 2}], [{"execution": 2, "exit_code": 0}]],
    ids=["absent", "empty", "success only"],
)
def test_an_execution_without_an_expected_result_leaves_no_usable_edit(
    tmp_path: Path, second_result: list[dict]
) -> None:
    expected = [{"execution": 1, "stdout": "50"}, *second_result]

    outputs = _verify(tmp_path, _total_item(), {"audit_patch_total.py": _RIGHT_TOTAL}, expected)

    assert outputs["usable"] is False
    assert outputs["edits"] == {}
    assert "execution 2" in outputs["reason"]


def test_a_contract_edit_is_tested_on_the_recorded_outputs_of_an_agent_node(tmp_path: Path) -> None:
    installed = {"output": {"verdict": {"type": "enum", "values": ["pass"]}}}
    patched = {"output": {"verdict": {"type": "enum", "values": ["pass", "finding"]}}}
    item = _item(
        "patch-contract",
        [_file("contract.json", "contract", json.dumps(installed))],
        [
            _execution("1", 'Done.\n```json\n{"verdict": "finding"}\n```'),
            _execution("2", '{"verdict": "maybe"}'),
        ],
        node_type="agent",
    )
    expected = [{"execution": 1, "accepts": True}, {"execution": 2, "accepts": False}]

    outputs = _verify(tmp_path, item, {"contract.json": json.dumps(patched)}, expected)

    assert outputs["usable"] is True
    assert outputs["results"]["installed"]["passed"] is False
    assert outputs["results"]["patched"]["passed"] is True


def test_an_external_script_is_never_run_and_says_why_it_has_no_test(tmp_path: Path) -> None:
    trace = tmp_path / "ran"
    edits = {"audit_patch_total.py": f"#!/bin/sh\ntouch {trace}\n"}

    outputs = _verify(tmp_path, _total_item(side_effects="external"), edits, [])

    assert outputs["usable"] is True
    assert outputs["edits"] == edits
    assert "external" in outputs["absent_reason"]
    assert "regression_test" not in outputs
    assert not trace.exists()


def test_a_helper_patch_runs_the_wrapper_with_the_engine_channels(tmp_path: Path) -> None:
    """The wrapper reaches one helper through the pack root, which imports a sibling module."""
    wrapper = (
        '#!/bin/sh\npython3 "$ARTALIZED_PACK_ROOT/scripts/total.py" "$1" "$ARTALIZED_INPUT_label"\n'
    )
    total = (
        "import json, os, sys\nimport amounts\nstdin = sys.stdin.read()\n"
        "result = {'total': amounts.add(sys.argv[1]), 'label': sys.argv[2] + stdin}\n"
        "json.dump(result, open(os.environ['ARTALIZED_OUTPUT_FILE'], 'w'))\n"
    )
    module = "def add(text):\n    return sum(map(int, text.split(',')[:-1]))\n"
    item = _item(
        "patch-helper",
        [
            _file("total.sh", "script", wrapper, "nodes/total/scripts/total.sh"),
            _file("total.py", "helper", total, "scripts/total.py"),
            _file("amounts.py", "helper", module, "scripts/amounts.py"),
        ],
        [
            {
                **_execution("12,30,8"),
                "resolved_inputs": {"label": "sum"},
                "stdin": "!",
                "arguments": ["12,30,8"],
            }
        ],
    )
    expected = [{"execution": 1, "outputs": {"total": 50, "label": "sum!"}}]

    outputs = _verify(tmp_path, item, {"amounts.py": module.replace("[:-1]", "")}, expected)

    assert outputs["usable"] is True, outputs
    assert "output total is 42, expected 50" in outputs["results"]["installed"]["output_tail"]
    assert outputs["results"]["patched"]["passed"] is True, outputs["results"]


@pytest.mark.parametrize(
    "outputs",
    [
        {"name": "ab", "count": 1},
        {"name": "ab", "count": "2", "tags": ["x"]},
        {"name": "AB", "count": 1},
        {"name": "ab", "count": True},
        {"name": "ab", "count": 1, "tags": ["x", 3]},
        {"name": "ab"},
        {"name": "ab", "count": 1, "extra": 1},
    ],
)
def test_the_rendered_contract_check_agrees_with_the_engine(outputs: dict) -> None:
    """The test is standalone, so its copy of the engine's rule must not drift from it."""
    block = {
        "name": {"type": "string", "pattern": "[a-z]+"},
        "count": {"type": "number"},
        "tags": {"type": "list", "required": False, "items": {"type": "string"}},
    }
    module_path = _SCRIPTS / "regression_test_template.py"
    module_spec = importlib.util.spec_from_file_location("regression_test_template", module_path)
    template = importlib.util.module_from_spec(module_spec)
    module_spec.loader.exec_module(template)
    schema = parse_output_schema(block, "contract")
    try:
        validate_outputs(schema, coerce_json_string_values(schema, outputs), "node")
        accepted = True
    except OutputValidationError:
        accepted = False

    assert (template.contract_problems(block, outputs) == []) is accepted


def test_the_node_bundle_carries_the_contract_of_the_pack() -> None:
    contract = (_PACK / "contracts" / "audit-patch-author.json").read_text(encoding="utf-8")
    bundled = _PACK / "nodes" / "audit-patch-author" / "contract.json"

    assert json.loads(contract) == json.loads(bundled.read_text(encoding="utf-8"))
