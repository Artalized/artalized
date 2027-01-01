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

"""The surfaces of a script node's ``reference:`` field exist and work (REQ-PIPELINE-125 AC-005).

The reference pack isolates the field in ``example-script-reference``, which runs on the mock
profile through the real engine: the failing ``deploy`` node's reference text reaches the bound
repair pipeline (its ``patch`` node prints the text it received) and the run completes. The demo pipeline, its script, the Flutter fake services,
``doc/demo.md`` and ``doc/nodes/script.md`` all carry the field.
"""

import json
import sys
from pathlib import Path

import yaml

from artalized_pipeline.engine import validate_pipeline_startup
from artalized_pipeline.exercise_run import run_exercise
from tests.test_demo_pack_pipelines import REPO_ROOT

_REFERENCE_PACK = REPO_ROOT / "packs" / "reference"
_PIPELINE = _REFERENCE_PACK / "pipelines" / "example-script-reference.yaml"
_REFERENCE_FILE = _REFERENCE_PACK / "nodes" / "example-script-reference" / "deploy" / "reference.md"
_DEMO_PIPELINE = REPO_ROOT / "demo" / "pipelines" / "script-reference.yaml"
_EXERCISE = "failed-script-hands-its-reference-to-the-repair"


def _nodes(path: Path) -> dict:
    return yaml.safe_load(path.read_text(encoding="utf-8"))["pipeline"]["nodes"]


def test_the_reference_pipeline_declares_a_reference_on_the_failing_script_node() -> None:
    nodes = _nodes(_PIPELINE)

    assert nodes["deploy"]["type"] == "script"
    assert nodes["deploy"]["reference"] == (
        "reference:nodes/example-script-reference/deploy/reference.md"
    )
    assert "reference" not in nodes["announce"]
    assert _REFERENCE_FILE.is_file()


def test_the_exercise_runs_the_repair_with_the_reference_text(tmp_path: Path) -> None:
    report = run_exercise(tmp_path, _PIPELINE, _EXERCISE, binding_profile="mock")

    assert report.passed, report.to_dict()
    received = report.to_dict()["node_outputs"]["patch"]
    # The repair receives the reference resolved for the run's `target` (REQ-PIPELINE-143): the
    # production arm, with no marker and no dropped arm.
    assert "Retry guidance: retry once when the target is busy" in received
    assert "<!--" not in received
    assert "non-production" not in received
    assert report.to_dict()["node_outputs"]["announce"].startswith("announce reached")


def test_the_demo_pipeline_declares_the_reference_and_ships_its_file() -> None:
    nodes = _nodes(_DEMO_PIPELINE)

    assert nodes["deploy"]["reference"] == ".artalized/references/script-reference/deploy.md"
    assert (REPO_ROOT / "demo" / "references" / "script-reference" / "deploy.md").is_file()


def test_the_demo_pipeline_starts_in_the_demo_workspace(full_demo_workspace: Path) -> None:
    config = validate_pipeline_startup(
        full_demo_workspace,
        full_demo_workspace / ".artalized" / "pipelines" / "script-reference.yaml",
        binding_profile="mock",
    )

    assert next(node for node in config.nodes if node.id == "deploy").reference


def test_the_demo_script_formats_what_the_repair_received(tmp_path: Path) -> None:
    sys.path.insert(0, str(REPO_ROOT / "demo" / "scripts"))
    import script_reference_demo as demo

    evidence = demo.evidence_path(tmp_path, "run-1")
    evidence.parent.mkdir(parents=True)
    evidence.write_text(json.dumps({"reference_text": "line one\nline two\n"}), encoding="utf-8")

    assert demo.read_reference_text(tmp_path, "run-1") == "line one\nline two\n"
    assert demo.format_reference_lines("line one\nline two\n") == [
        "the repair received this reference text:",
        "line one",
        "line two",
    ]
    assert demo.read_reference_text(tmp_path, "run-2") is None
    assert "no repair evidence" in demo.format_reference_lines(None)[0]
    assert demo.format_reference_lines("  \n") == ["the repair received no reference text"]


def test_every_documentation_and_fake_service_surface_names_the_field() -> None:
    surfaces = {
        "doc/demo.md": ["`example-script-reference.yaml`", "## script-reference"],
        "doc/nodes/script.md": [
            "| `reference` |",
            "### Reference document",
            "`reference:` is not delivered",
        ],
        "doc/pipeline-authoring.md": ["## Script reference"],
        "demo/register.sh": ["script-reference.yaml"],
        "demo/setup.sh": ["script-reference.yaml", "demo/references"],
    }

    for relative, needles in surfaces.items():
        text = (REPO_ROOT / relative).read_text(encoding="utf-8")
        for needle in needles:
            assert needle in text, (relative, needle)
