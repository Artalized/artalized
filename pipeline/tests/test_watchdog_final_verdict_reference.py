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

"""REQ-PIPELINE-133 AC-004: the reference pack isolates the final repair verdict.

``example-watchdog-final-verdict`` runs on the mock profile through the real engine: its failing
``deploy`` node is bound to a repair pipeline that returns the final verdict, so with a cap of two
attempts exactly one is made and the run fails terminally. ``doc/demo.md`` carries a section for it.
"""

from pathlib import Path

import yaml

from artalized_pipeline.exercise_run import run_exercise
from artalized_pipeline.watchdog_repair import REPAIR_VERDICT_FINAL, REPAIR_VERDICT_OUTPUT
from tests.test_demo_pack_pipelines import REPO_ROOT

_PIPELINES = REPO_ROOT / "packs" / "reference" / "pipelines"
_PIPELINE = _PIPELINES / "example-watchdog-final-verdict.yaml"
_REPAIR_PIPELINE = _PIPELINES / "example-watchdog-final-verdict-repair.yaml"
_EXERCISE = "final-verdict-ends-the-recovery-after-one-attempt"


def _pipeline_block(path: Path) -> dict:
    return yaml.safe_load(path.read_text(encoding="utf-8"))["pipeline"]


def test_the_pipeline_caps_attempts_at_two_and_binds_the_verdict_returning_repair() -> None:
    block = _pipeline_block(_PIPELINE)

    assert block["watchdog"] == {
        "pipeline": "reference:example-watchdog-final-verdict-repair",
        "max_attempts": 2,
    }


def test_the_repair_pipeline_declares_the_verdict_output_and_the_exit_code_input() -> None:
    block = _pipeline_block(_REPAIR_PIPELINE)

    assert REPAIR_VERDICT_OUTPUT in block["outputs"]
    assert "exit_code" in block["inputs"]


def test_the_exercise_asserts_one_repair_attempt_and_a_terminal_failure(tmp_path: Path) -> None:
    report = run_exercise(tmp_path, _PIPELINE, _EXERCISE, binding_profile="mock")

    assert report.passed, report.to_dict()
    assert report.run_status == "failed"
    assert "decide" in report.nodes_ran
    assert "announce" in report.nodes_skipped
    assert report.to_dict()["node_outputs"]["decide"].count(REPAIR_VERDICT_FINAL) == 1


def test_the_demo_document_has_a_section_for_the_pipeline() -> None:
    demo = (REPO_ROOT / "doc" / "demo.md").read_text(encoding="utf-8")

    assert "`example-watchdog-final-verdict.yaml`" in demo
    assert "`example-watchdog-final-verdict-repair.yaml`" in demo
