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

"""Tests for REQ-PIPELINE-051: explicit node output contracts and the
``review`` HITL gate node.

Covers AC-001/AC-002 (declarative output contract + startup validation),
AC-003/AC-004/AC-005 (the review node's pause/approve/reject/re-run lifecycle,
driven headlessly through the real ``hitl_items`` table), and AC-008's
required coverage list.
"""

import json
import sqlite3
from pathlib import Path

import pytest

from artalized_pipeline.engine import (
    PipelineStartupError,
    _apply_review_edit,
    validate_pipeline_startup,
)
from artalized_pipeline.models import NodeType, OutputContract
from artalized_pipeline.output_schema import OutputField, output_schema_to_raw, parse_output_schema
from tests._helpers import minimal_pipeline, write_pipeline


def _validate(tmp_path: Path, config: dict):
    pipeline_path = write_pipeline(tmp_path, config)
    return validate_pipeline_startup(tmp_path, pipeline_path)


class TestOutputContractParsing:
    """AC-001: a node's ``produces:`` block declares its output contract."""

    def test_absent_produces_defaults_to_in_band_only(self, tmp_path):
        config = validate_pipeline_startup(
            tmp_path,
            write_pipeline(
                tmp_path,
                minimal_pipeline({"a": {"type": "script", "script": "echo hi"}}),
            ),
        )
        node = next(n for n in config.nodes if n.id == "a")
        assert node.output_contract == OutputContract(in_band=True, out_of_band_paths=())

    def test_produces_out_of_band_only(self, tmp_path):
        config = validate_pipeline_startup(
            tmp_path,
            write_pipeline(
                tmp_path,
                minimal_pipeline(
                    {
                        "a": {
                            "type": "script",
                            "script": "echo hi",
                            "produces": {"in_band": False, "out_of_band": ["src/foo.py"]},
                        },
                    }
                ),
            ),
        )
        node = next(n for n in config.nodes if n.id == "a")
        assert node.output_contract.in_band is False
        assert node.output_contract.out_of_band_paths == ("src/foo.py",)

    def test_produces_declaring_neither_channel_rejected(self, tmp_path):
        with pytest.raises(PipelineStartupError, match="declares neither"):
            _validate(
                tmp_path,
                minimal_pipeline(
                    {
                        "a": {
                            "type": "script",
                            "script": "echo hi",
                            "produces": {"in_band": False, "out_of_band": []},
                        },
                    }
                ),
            )

    def test_produces_not_a_mapping_rejected(self, tmp_path):
        with pytest.raises(PipelineStartupError, match="must be a mapping"):
            _validate(
                tmp_path,
                minimal_pipeline(
                    {
                        "a": {"type": "script", "script": "echo hi", "produces": "yes"},
                    }
                ),
            )


class TestOutputContractValidation:
    """AC-002: startup fails fast when a plain ``.output`` reference targets
    a node whose contract declares no in-band payload."""

    def test_reference_to_in_band_producer_passes(self, tmp_path):
        config = _validate(
            tmp_path,
            minimal_pipeline(
                {
                    "a": {"type": "script", "script": "echo hi", "outputs": {"output": "stdout"}},
                    "b": {
                        "type": "script",
                        "script": "cat",
                        "input": {"x": "${nodes.a.output}"},
                    },
                }
            ),
        )
        assert config.id == "test-pipeline"

    def test_reference_to_out_of_band_only_producer_fails_fast(self, tmp_path):
        with pytest.raises(PipelineStartupError, match="declares no in-band output"):
            _validate(
                tmp_path,
                minimal_pipeline(
                    {
                        "a": {
                            "type": "script",
                            "script": "echo hi",
                            "produces": {"in_band": False, "out_of_band": ["f.txt"]},
                        },
                        "b": {
                            "type": "script",
                            "script": "cat",
                            "input": {"x": "${nodes.a.output}"},
                        },
                    }
                ),
            )

    def test_review_node_may_reference_out_of_band_only_producer(self, tmp_path):
        """AC-003: a review node is explicitly exempt from the in-band check —
        it may gate a node that produces only declared side-effects."""
        config = _validate(
            tmp_path,
            minimal_pipeline(
                {
                    "a": {
                        "type": "script",
                        "script": "echo hi",
                        "produces": {"in_band": False, "out_of_band": ["f.txt"]},
                    },
                    "gate": {
                        "type": "review",
                        "input": {"subject": "${nodes.a.output}"},
                    },
                }
            ),
        )
        assert any(n.id == "gate" and n.type == NodeType.REVIEW for n in config.nodes)


class TestReviewNodeStartupValidation:
    """AC-004: the review node's declared outcomes and loop-back edge are
    validated at startup like any other edge."""

    def test_review_node_requires_exactly_one_input(self, tmp_path):
        with pytest.raises(PipelineStartupError, match="exactly one 'input' entry"):
            _validate(
                tmp_path,
                minimal_pipeline(
                    {
                        "a": {"type": "script", "script": "echo hi"},
                        "gate": {"type": "review"},
                    }
                ),
            )

    def test_review_node_requires_a_node_reference_not_just_one_input_key(self, tmp_path):
        """A single 'input' key is not proof of a producer reference: a
        literal (or ${pipeline.*}/${item.*}) value with zero ${nodes.*}
        tokens must be rejected at startup rather than crashing at runtime
        with StopIteration when run_pipeline picks the (nonexistent)
        producer."""
        with pytest.raises(PipelineStartupError, match="exactly one.*reference"):
            _validate(
                tmp_path,
                minimal_pipeline(
                    {
                        "a": {"type": "script", "script": "echo hi"},
                        "gate": {
                            "type": "review",
                            "input": {"subject": "literal, no node ref"},
                        },
                    }
                ),
            )

    def test_review_node_rejects_multiple_node_references_in_one_input(self, tmp_path):
        """A single 'input' key whose value contains two ${nodes.*} tokens
        must also be rejected at startup — otherwise run_pipeline's
        `next(iter(...))` arbitrarily picks one producer as 'the' review
        subject and silently ignores the other."""
        with pytest.raises(PipelineStartupError, match="exactly one.*reference"):
            _validate(
                tmp_path,
                minimal_pipeline(
                    {
                        "a": {
                            "type": "script",
                            "script": "echo hi",
                            "outputs": {"output": "stdout"},
                        },
                        "b": {
                            "type": "script",
                            "script": "echo bye",
                            "outputs": {"output": "stdout"},
                        },
                        "gate": {
                            "type": "review",
                            "input": {
                                "subject": "${nodes.a.output} and ${nodes.b.output}",
                            },
                        },
                    }
                ),
            )

    def test_review_node_requires_rerunnable_producer(self, tmp_path):
        """A review node whose producer is a structural type (here: a
        fan-out's sync-barrier merge) cannot be re-run on reject, so startup
        must refuse rather than fail mid-run on the first rejection."""
        with pytest.raises(PipelineStartupError, match="does not support re-execution"):
            _validate(
                tmp_path,
                minimal_pipeline(
                    {
                        "spread": {
                            "type": "fan-out",
                            "items": ["1", "2"],
                        },
                        "join": {
                            "type": "merge",
                            "input": {"x": "${nodes.spread.output}"},
                        },
                        "gate": {
                            "type": "review",
                            "input": {"subject": "${nodes.join.output}"},
                        },
                    }
                ),
            )

    def test_review_node_with_script_producer_is_valid(self, tmp_path):
        config = _validate(
            tmp_path,
            minimal_pipeline(
                {
                    "a": {"type": "script", "script": "echo hi", "outputs": {"output": "stdout"}},
                    "gate": {
                        "type": "review",
                        "input": {"subject": "${nodes.a.output}"},
                    },
                    "b": {
                        "type": "script",
                        "script": "cat",
                        "input": {"x": "${nodes.gate.output}"},
                    },
                }
            ),
        )
        assert config.parallel_levels  # startup succeeded and levels computed


class TestReviewNodeExecution:
    """AC-003/AC-004/AC-005/AC-008: the review node's live pause/approve/
    reject/re-run lifecycle, driven headlessly through the real hitl_items
    table (no UI attached) via the shared e2e harness."""

    def _pipeline(self) -> dict:
        return {
            "pipeline": {
                "id": "review-e2e",
                "nodes": {
                    "producer": {
                        "type": "script",
                        "script": (
                            'if [ -n "$ARTALIZED_ADDITIONAL_CONTEXT" ]; then '
                            'printf "revised:%s" '
                            '"$(printf "%s" "$ARTALIZED_ADDITIONAL_CONTEXT" | tr "\\n" " ")"; '
                            'else printf "draft-v1"; fi'
                        ),
                        "outputs": {"output": "stdout"},
                    },
                    "gate": {
                        "type": "review",
                        "input": {"subject": "${nodes.producer.output}"},
                    },
                    "consumer": {
                        "type": "script",
                        "script": "cat",
                        "input": {"x": "${nodes.gate.output}"},
                    },
                },
            },
        }

    def test_approve_routes_producer_output_downstream(self, e2e_harness):
        pipeline_path = e2e_harness.write_pipeline(self._pipeline())
        result = e2e_harness.run(
            "review-e2e",
            pipeline_path,
            hitl_answers=[json.dumps({"decision": "approved"})],
        )
        result.assert_complete()
        # The producer declares its 'output' channel (REQ-PIPELINE-034
        # AC-010), so its captured payload is the declared-output envelope.
        envelope = json.dumps({"output": "draft-v1"})
        result.assert_node_output("gate", envelope)
        result.assert_node_output("consumer", envelope)

    def test_review_pause_recorded_as_hitl_item(self, e2e_harness):
        """AC-003: while the decision is pending the review node's pause is
        recorded as a hitl_items row tagged with the review content block."""
        pipeline_path = e2e_harness.write_pipeline(self._pipeline())
        # A single scripted answer resolves the review's only turn, but we
        # inspect the row the engine created for it via a second connection
        # opened concurrently by the resolver thread — instead, assert on the
        # DB *after* the run: the resolved row must still carry the review
        # content block tag it was created with (resolution only flips
        # status/response, never content_blocks).
        result = e2e_harness.run(
            "review-e2e",
            pipeline_path,
            hitl_answers=[json.dumps({"decision": "approved"})],
        )
        result.assert_complete()
        conn = sqlite3.connect(str(e2e_harness.db_path))
        try:
            row = conn.execute(
                "SELECT status, content_blocks FROM hitl_items "
                "WHERE run_id = ? ORDER BY created_at LIMIT 1",
                (result.run_id,),
            ).fetchone()
        finally:
            conn.close()
        assert row is not None, "review node never opened a hitl_items row"
        assert row[0] == "resolved"
        blocks = json.loads(row[1])
        assert blocks[0]["type"] == "review"
        assert blocks[0]["producer_node_id"] == "producer"
        # The producer declares its 'output' channel (REQ-PIPELINE-034
        # AC-010), so the review block carries the declared-output envelope.
        assert blocks[0]["in_band_output"] == json.dumps({"output": "draft-v1"})

    def test_reject_reruns_producer_with_feedback_then_approve(self, e2e_harness):
        """AC-004: rejecting re-runs the producer with the human's feedback
        injected, and the review node re-opens a fresh turn on the revised
        output rather than completing."""
        pipeline_path = e2e_harness.write_pipeline(self._pipeline())
        result = e2e_harness.run(
            "review-e2e",
            pipeline_path,
            hitl_answers=[
                json.dumps(
                    {
                        "decision": "rejected",
                        "feedback": "please shorten the summary",
                    }
                ),
                json.dumps({"decision": "approved"}),
            ],
        )
        result.assert_complete()
        final = result.node_output("consumer")
        assert final is not None
        assert "revised:" in final
        assert "please shorten the summary" in final
        # The producer's re-run output was propagated all the way through the
        # review node's own completed output too, not just the raw producer row.
        result.assert_node_output("gate", final)

    def test_a_named_output_reads_the_revision_and_not_the_rejected_value(self, e2e_harness):
        pipeline = self._pipeline()
        nodes = pipeline["pipeline"]["nodes"]
        nodes["producer"]["script"] = (
            'if [ -n "$ARTALIZED_ADDITIONAL_CONTEXT" ]; then entry=revised; else entry=draft; fi; '
            """printf '{"entry": "%s"}' "$entry" > "$ARTALIZED_OUTPUT_FILE\""""
        )
        nodes["producer"]["outputs"] = {"entry": {"type": "string"}}
        nodes["gate"]["input"] = {"subject": "${nodes.producer.entry}"}
        nodes["consumer"]["script"] = "cat"
        nodes["consumer"]["input"] = {
            "approved": "${nodes.gate.output}",
            "entry": "${nodes.producer.entry}",
        }
        result = e2e_harness.run(
            "review-e2e",
            e2e_harness.write_pipeline(pipeline),
            hitl_answers=[
                json.dumps({"decision": "rejected", "feedback": "say it better"}),
                json.dumps({"decision": "approved"}),
            ],
        )
        result.assert_complete()
        assert json.loads(result.node_output("consumer"))["entry"] == "revised"


class TestReviewEditedApproval:
    """REQ-SERVER-041: an approval carrying the reviewer's own edited output
    passes it downstream at once, never re-runs the producer, and records the
    edit on the review node's node-run row."""

    _IDENTITY = {"kind": "user", "id": "reviewer-1"}

    def _pipeline(self, counter: Path, typed: bool) -> dict:
        producer: dict = {
            "type": "script",
            "script": f'echo run >> "{counter}"; printf "draft-v1"',
        }
        if typed:
            producer["outputs"] = {"output": "stdout"}
        return {
            "pipeline": {
                "id": "review-edit-e2e",
                "nodes": {
                    "producer": producer,
                    "gate": {
                        "type": "review",
                        "input": {"subject": "${nodes.producer.output}"},
                    },
                    "consumer": {
                        "type": "script",
                        "script": "cat",
                        "input": {"x": "${nodes.gate.output}"},
                    },
                },
            },
        }

    def _edited_answer(self, edited_output: object, original_output: str) -> str:
        return json.dumps(
            {
                "decision": "approved",
                "feedback": None,
                "edited": True,
                "edited_output": edited_output,
                "original_output": original_output,
                "deciding_identity": self._IDENTITY,
            }
        )

    def _gate_row(self, result) -> dict:
        rows = [row for row in result.node_runs() if row["node_id"] == "gate"]
        assert len(rows) == 1
        return rows[0]

    def test_typed_edit_reaches_downstream_and_producer_runs_once(self, e2e_harness, tmp_path):
        counter = e2e_harness.workspace_root / "producer-runs.txt"
        pipeline_path = e2e_harness.write_pipeline(self._pipeline(counter, typed=True))
        original = json.dumps({"output": "draft-v1"})
        edited = {"output": "reviewer-edit"}
        result = e2e_harness.run(
            "review-edit-e2e",
            pipeline_path,
            hitl_answers=[self._edited_answer(edited, original)],
        )
        result.assert_complete()

        edited_envelope = json.dumps(edited)
        result.assert_node_output("gate", edited_envelope)
        result.assert_node_output("consumer", edited_envelope)
        assert counter.read_text().splitlines() == ["run"]

        gate_row = self._gate_row(result)
        assert gate_row["output"] == edited_envelope
        assert json.loads(gate_row["output_detail"]) == {
            "kind": "review_edited_approval",
            "original_output": original,
            "edited_output": edited,
            "deciding_identity": self._IDENTITY,
        }

    def test_untyped_edit_is_the_string_itself(self):
        """A producer with no typed schema has a string in-band output; the
        edit replaces it verbatim and writes no typed variables."""
        assert _apply_review_edit("reviewer text", {}, None, "run", "producer") == "reviewer text"

    def test_plain_approval_records_no_detail(self, e2e_harness, tmp_path):
        counter = e2e_harness.workspace_root / "producer-runs.txt"
        pipeline_path = e2e_harness.write_pipeline(self._pipeline(counter, typed=True))
        result = e2e_harness.run(
            "review-edit-e2e",
            pipeline_path,
            hitl_answers=[json.dumps({"decision": "approved"})],
        )
        result.assert_complete()
        result.assert_node_output("gate", json.dumps({"output": "draft-v1"}))
        assert self._gate_row(result)["output_detail"] is None

    def test_review_block_carries_the_producer_schema(self, e2e_harness):
        counter = e2e_harness.workspace_root / "producer-runs.txt"
        pipeline_path = e2e_harness.write_pipeline(self._pipeline(counter, typed=True))
        result = e2e_harness.run(
            "review-edit-e2e",
            pipeline_path,
            hitl_answers=[json.dumps({"decision": "approved"})],
        )
        result.assert_complete()
        conn = sqlite3.connect(str(e2e_harness.db_path))
        try:
            row = conn.execute(
                "SELECT content_blocks FROM hitl_items WHERE run_id = ? LIMIT 1",
                (result.run_id,),
            ).fetchone()
        finally:
            conn.close()
        block = json.loads(row[0])[0]
        assert block["in_band"] is True
        assert parse_output_schema(block["output_schema"], "review block") == {
            "output": OutputField(type="string", required=True)
        }


def test_output_schema_round_trips_through_its_raw_form():
    raw = {
        "score": {"type": "number"},
        "verdict": {"type": "enum", "values": ["ok", "no"], "required": False},
        "slug": {"type": "string", "pattern": "[a-z]+"},
        "tags": {"type": "list", "items": {"type": "string"}},
    }
    schema = parse_output_schema(raw, "test")
    assert parse_output_schema(output_schema_to_raw(schema), "test") == schema
