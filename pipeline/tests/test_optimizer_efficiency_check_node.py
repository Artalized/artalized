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

"""The pipeline-optimizer runs the efficiency check ahead of its agent (REQ-PIPELINE-114 AC-003)."""

import json
import os
import re
import subprocess
import sys
from pathlib import Path

import yaml

from artalized_pipeline.engine import load_pipeline_config
from artalized_pipeline.models import NodeType
from artalized_pipeline.runner import _finalize_script_output_text

_REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
_PIPELINE = (
    _REPOSITORY_ROOT / "packs" / "artalized" / "pipelines" / "artalized-pipeline-optimizer.yaml"
)
_CONTEXT = (
    _REPOSITORY_ROOT
    / "packs"
    / "artalized"
    / "nodes"
    / "artalized-pipeline-optimizer"
    / "context.md"
)
_WORKFLOW = _REPOSITORY_ROOT / "packs" / "artalized" / "sources" / "pipeline.optimizer.workflow.md"


def _nodes() -> dict:
    return yaml.safe_load(_PIPELINE.read_text(encoding="utf-8"))["pipeline"]["nodes"]


def test_the_check_is_a_script_node_ahead_of_the_optimize_agent():
    config = load_pipeline_config(_PIPELINE)
    by_id = {node.id: node for node in config.nodes}

    assert by_id["check_efficiency"].type == NodeType.SCRIPT
    assert by_id["optimize"].type == NodeType.AGENT


def test_the_check_node_runs_the_engine_command_and_tolerates_only_error_findings():
    check = _nodes()["check_efficiency"]

    assert check["command"].startswith("artalized-engine check-efficiency")
    assert "--format json-line" in check["command"]
    assert "[ $? -eq 1 ]" in check["command"]
    assert check["capabilities"]["executables"] == ["artalized-engine"]


def test_the_findings_reach_the_optimize_node_through_its_additional_context():
    assert "${nodes.check_efficiency.output}" in _nodes()["optimize"]["additional_context"]


def test_the_workflow_and_the_regenerated_context_take_the_findings_as_given():
    for text in (_WORKFLOW.read_text(encoding="utf-8"), _CONTEXT.read_text(encoding="utf-8")):
        assert "artalized-engine check-efficiency" in text
        assert "as given" in text
        assert "#deterministic-cli-step" in text
        assert "NEVER re-derive a rule the deterministic check computes" in text


def _pipeline_section() -> dict:
    return yaml.safe_load(_PIPELINE.read_text(encoding="utf-8"))["pipeline"]


def test_the_pipeline_path_is_a_declared_external_input():
    declared = _pipeline_section()["inputs"]["pipeline_path"]

    assert declared["type"] == "text"
    assert declared["source"] == "external"


def test_both_nodes_read_the_path_from_the_declared_input_not_from_the_start_node():
    nodes = _nodes()

    assert nodes["check_efficiency"]["input"]["pipeline_path"] == "${pipeline.pipeline_path}"
    assert nodes["optimize"]["input"]["text"] == "${pipeline.pipeline_path}"


def test_no_node_reads_the_output_of_a_start_node():
    # A `start` node produces no output, so a `${nodes.<start>.output}` reference resolves to
    # nothing: a script node reading it fails with its variable unset, which is the failure the
    # first live run of this pipeline hit.
    section = _pipeline_section()
    start_ids = [node_id for node_id, node in section["nodes"].items() if node["type"] == "start"]
    pipeline_text = _PIPELINE.read_text(encoding="utf-8")

    for start_id in start_ids:
        assert re.search(rf"\$\{{nodes\.{start_id}\.output\}}", pipeline_text) is None


def test_the_check_command_runs_for_the_path_the_input_carries(tmp_path):
    # Runs the node's own command line as the script node does: the declared input reaches the
    # shell as `$PIPELINE_PATH`. The pipeline is copied beside a pack layout so the check can
    # resolve its contract.
    pack = tmp_path / "pack"
    (pack / "pipelines").mkdir(parents=True)
    (pack / "contracts").mkdir()
    pipeline_copy = pack / "pipelines" / _PIPELINE.name
    pipeline_copy.write_bytes(_PIPELINE.read_bytes())
    contract = (
        _REPOSITORY_ROOT / "packs" / "artalized" / "contracts" / "artalized-pipeline-optimizer.json"
    )
    (pack / "contracts" / contract.name).write_bytes(contract.read_bytes())
    command = _nodes()["check_efficiency"]["command"]
    environment = {
        **os.environ,
        "PATH": f"{Path(sys.executable).parent}{os.pathsep}{os.environ['PATH']}",
        "PIPELINE_PATH": str(pipeline_copy),
    }

    completed = subprocess.run(
        ["/bin/sh", "-c", command], env=environment, capture_output=True, text=True, check=False
    )

    assert completed.returncode == 0, completed.stderr
    findings = json.loads(completed.stdout)
    assert isinstance(findings, list)


def test_the_check_command_fails_the_node_when_no_path_reaches_it():
    command = _nodes()["check_efficiency"]["command"]
    environment = {
        **{key: value for key, value in os.environ.items() if key != "PIPELINE_PATH"},
        "PATH": f"{Path(sys.executable).parent}{os.pathsep}{os.environ['PATH']}",
    }

    completed = subprocess.run(
        ["/bin/sh", "-c", command], env=environment, capture_output=True, text=True, check=False
    )

    assert completed.returncode != 0


def _run_check_command(tmp_path) -> subprocess.CompletedProcess:
    pack = tmp_path / "pack"
    (pack / "pipelines").mkdir(parents=True)
    (pack / "contracts").mkdir()
    pipeline_copy = pack / "pipelines" / _PIPELINE.name
    pipeline_copy.write_bytes(_PIPELINE.read_bytes())
    contract = (
        _REPOSITORY_ROOT / "packs" / "artalized" / "contracts" / "artalized-pipeline-optimizer.json"
    )
    (pack / "contracts" / contract.name).write_bytes(contract.read_bytes())
    environment = {
        **os.environ,
        "PATH": f"{Path(sys.executable).parent}{os.pathsep}{os.environ['PATH']}",
        "PIPELINE_PATH": str(pipeline_copy),
    }
    return subprocess.run(
        ["/bin/sh", "-c", _nodes()["check_efficiency"]["command"]],
        env=environment,
        capture_output=True,
        text=True,
        check=False,
    )


def _node_output_through_the_stdout_channel(stdout: str, tmp_path) -> str:
    """The value ``${nodes.check_efficiency.output}`` resolves to for this captured stdout.

    Runs the script node's own extraction (the ``outputs.output: stdout`` channel) rather than
    re-implementing it, so a change to how the channel reads stdout is seen here.
    """
    node = {node.id: node for node in load_pipeline_config(_PIPELINE).nodes}["check_efficiency"]
    recorded = _finalize_script_output_text(node, tmp_path / "no-output-file.json", stdout)
    return json.loads(recorded)["output"]


def test_the_findings_reach_the_optimizer_as_the_whole_list_through_the_stdout_channel(tmp_path):
    completed = _run_check_command(tmp_path)

    value = _node_output_through_the_stdout_channel(completed.stdout, tmp_path)

    findings = json.loads(value)
    assert isinstance(findings, list)
    assert findings, "the optimizer pipeline's own optimize node must produce a finding"
    assert {"node", "rule", "anchor", "severity", "message"} <= set(findings[0])
    assert any(finding["node"] == "optimize" for finding in findings)


def test_the_check_command_prints_its_findings_on_one_physical_line(tmp_path):
    completed = _run_check_command(tmp_path)

    assert len(completed.stdout.strip().splitlines()) == 1


def test_the_indented_json_form_would_reach_the_optimizer_as_a_closing_bracket(tmp_path):
    # The defect the third live run hit: the last non-empty stdout line of the indented form is `]`.
    indented = subprocess.run(
        [
            sys.executable,
            "-c",
            "import json; print(json.dumps([{'node': 'optimize'}], indent=2))",
        ],
        capture_output=True,
        text=True,
        check=True,
    ).stdout

    assert _node_output_through_the_stdout_channel(indented, tmp_path) == "]"


def test_the_optimizer_declares_the_tools_it_needs_to_write_its_two_files():
    """A non-interactive agent node can write nothing it has not been pre-allowed.

    The fifth live run (2026-10-30) read the handbook through the pack grant and then could not
    write the rationale or the optimized YAML: the node declared no `tools`, so `Write` needed an
    approval that a headless run cannot give.
    """
    tools = _nodes()["optimize"].get("tools")

    assert tools is not None
    assert {"Read", "Write"} <= set(tools)
