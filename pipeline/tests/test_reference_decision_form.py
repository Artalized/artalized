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

"""REQ-PIPELINE-129 AC-005: the shipped reference decision-form pipeline runs end to end."""

import copy
import json
from pathlib import Path

import yaml

REFERENCE_PIPELINE = (
    Path(__file__).resolve().parents[2]
    / "packs"
    / "reference"
    / "pipelines"
    / "example-decision-form.yaml"
)

PIPELINE_ID = "example-decision-form"


def _reference_config() -> dict:
    return yaml.safe_load(REFERENCE_PIPELINE.read_text())


def _approval(edited_rows: list | None, original_rows: list) -> str:
    return json.dumps(
        {
            "decision": "approved",
            "feedback": None,
            "edited": edited_rows is not None,
            "edited_output": None if edited_rows is None else {"rows": edited_rows},
            "original_output": json.dumps({"rows": original_rows}),
            "deciding_identity": {"kind": "user", "id": "reviewer-1"},
        }
    )


def _applied_rows(result) -> list:
    """Decode the rows the `apply` node echoed after its fixed prefix."""
    return json.loads(result.node_output("apply").removeprefix("applied: "))["rows"]


def _original_rows(e2e_harness) -> list:
    """Run the producer once with an approving answer and return the rows it emitted."""
    pipeline_path = e2e_harness.write_pipeline(_reference_config())
    result = e2e_harness.run(PIPELINE_ID, pipeline_path, hitl_answers=[_approval(None, [])])
    result.assert_complete()
    return json.loads(result.node_output("check"))["rows"]


def test_a_plain_approval_passes_the_three_rows_to_apply(e2e_harness):
    rows = _original_rows(e2e_harness)
    assert [row["item"] for row in rows] == ["flour", "butter", "eggs"]
    assert {row["decision"] for row in rows} <= {"keep", "swap", "drop"}


def test_a_plain_approval_delivers_the_unedited_rows_downstream(e2e_harness):
    rows = _original_rows(e2e_harness)
    pipeline_path = e2e_harness.write_pipeline(_reference_config())

    result = e2e_harness.run(PIPELINE_ID, pipeline_path, hitl_answers=[_approval(None, rows)])

    result.assert_complete()
    assert json.loads(result.node_output("gate")) == {"rows": rows}
    assert _applied_rows(result) == rows


def test_an_edited_approval_reaches_apply(e2e_harness):
    rows = _original_rows(e2e_harness)
    edited_rows = copy.deepcopy(rows)
    edited_rows[0]["decision"] = "drop"
    edited_rows[2]["comment"] = "allergy"
    pipeline_path = e2e_harness.write_pipeline(_reference_config())

    result = e2e_harness.run(
        PIPELINE_ID, pipeline_path, hitl_answers=[_approval(edited_rows, rows)]
    )

    result.assert_complete()
    assert json.loads(result.node_output("gate")) == {"rows": edited_rows}
    assert _applied_rows(result) == edited_rows
