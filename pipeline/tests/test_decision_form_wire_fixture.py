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

"""REQ-PIPELINE-129 AC-003: the Flutter wire fixture is a real engine row.

``server/artalized_server/wire_fixtures/decision_form_review_wire.json`` carries the
``content_blocks`` the server serves in ``hitl.get_chunk`` for a review gate
whose producer declares a decision form. This test re-derives that block from a
real engine run and fails when the fixture drifts from it, so the Flutter
integration test never renders a hand-written shape.
"""

import json
import sqlite3
from pathlib import Path

_FIXTURE = (
    Path(__file__).resolve().parents[2]
    / "server"
    / "artalized_server"
    / "wire_fixtures"
    / "decision_form_review_wire.json"
)

_ROWS = [
    {"item": "flour", "note": "500 g", "decision": "keep", "comment": ""},
    {"item": "butter", "note": "250 g", "decision": "keep", "comment": ""},
    {"item": "sugar", "note": "100 g", "decision": "drop", "comment": "too sweet"},
]

_FORM = {
    "rows": "rows",
    "label": "item",
    "context": "note",
    "choice": {"key": "decision", "choices": ["keep", "swap", "drop"]},
    "text_fields": ["comment"],
}


def _pipeline(counter: Path) -> dict:
    payload = json.dumps({"rows": _ROWS})
    return {
        "pipeline": {
            "id": "decision-form-wire",
            "nodes": {
                "producer": {
                    "type": "script",
                    "script": (
                        f'echo run >> "{counter}"; '
                        f"printf '%s' '{payload}' > \"$ARTALIZED_OUTPUT_FILE\""
                    ),
                    "outputs": {"rows": {"type": "list"}},
                    "produces": {"decision_form": _FORM},
                },
                "gate": {
                    "type": "review",
                    "input": {"subject": "${nodes.producer.rows}"},
                },
            },
        },
    }


def _live_review_block(e2e_harness, result) -> dict:
    conn = sqlite3.connect(str(e2e_harness.db_path))
    try:
        row = conn.execute(
            "SELECT content_blocks FROM hitl_items WHERE run_id = ? LIMIT 1",
            (result.run_id,),
        ).fetchone()
    finally:
        conn.close()
    assert row is not None, "no hitl_items row was created"
    return json.loads(row[0])


def test_fixture_content_blocks_match_a_real_engine_review_row(e2e_harness):
    counter = e2e_harness.workspace_root / "producer-runs.txt"
    pipeline_path = e2e_harness.write_pipeline(_pipeline(counter))

    result = e2e_harness.run(
        "decision-form-wire",
        pipeline_path,
        hitl_answers=[json.dumps({"decision": "approved"})],
    )

    result.assert_complete()
    fixture = json.loads(_FIXTURE.read_text())
    chunk = fixture["hitl_get_chunk"]
    assert chunk["type"] == "hitl.get_chunk"
    assert chunk["content_blocks"] == _live_review_block(e2e_harness, result)
