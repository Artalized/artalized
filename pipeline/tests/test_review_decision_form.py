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

"""Tests for REQ-PIPELINE-129: a producer's ``produces.decision_form``.

Covers parsing, the startup cross-check against the typed output schema, the
pure row validators, node-exit validation, the review content block, and an
edited approval driven through the real engine.
"""

import copy
import json
import sqlite3
from pathlib import Path

import pytest

from artalized_pipeline.engine import PipelineStartupError, validate_pipeline_startup
from artalized_pipeline.output_schema import (
    DecisionForm,
    OutputSchemaError,
    OutputValidationError,
    decision_form_to_raw,
    parse_decision_form,
    validate_decision_form,
    validate_form_edit,
)
from tests._helpers import minimal_pipeline, write_pipeline

_RAW_FORM = {
    "rows": "rows",
    "label": "name",
    "context": "note",
    "choice": {"key": "action", "choices": ["keep", "swap", "drop"]},
    "text_fields": ["reason"],
}

_FORM = DecisionForm(
    rows="rows",
    label="name",
    context="note",
    choice_key="action",
    choices=("keep", "swap", "drop"),
    text_fields=("reason",),
)

_ROWS = [
    {"name": "flour", "note": "500 g", "action": "keep", "reason": ""},
    {"name": "butter", "note": "250 g", "action": "swap", "reason": "vegan"},
    {"name": "eggs", "note": "3", "action": "drop", "reason": ""},
]


_PICTURE_FORM = {**_RAW_FORM, "pictures": "photos"}

_PICTURES = [
    {"url": "https://media.example.test/a.jpg", "caption": "Step 1", "description": "Dough"},
    {"url": "", "caption": "Step 2"},
]


def _producer(form: object = _RAW_FORM, **overrides) -> dict:
    node: dict = {
        "type": "script",
        "script": "true",
        "outputs": {"rows": {"type": "list"}},
        "produces": {"decision_form": form},
    }
    node.update(overrides)
    return node


def _pipeline(producer: dict) -> dict:
    return minimal_pipeline(
        {
            "producer": producer,
            "gate": {"type": "review", "input": {"subject": "${nodes.producer.rows}"}},
        }
    )


def _validate(tmp_path: Path, producer: dict):
    pipeline_path = write_pipeline(tmp_path, _pipeline(producer))
    return validate_pipeline_startup(tmp_path, pipeline_path)


def _form_with(**changes) -> dict:
    raw = copy.deepcopy(_RAW_FORM)
    raw.update(changes)
    return raw


class TestDecisionFormParsing:
    def test_valid_form_parses(self):
        assert parse_decision_form(_RAW_FORM, "node 'p'") == _FORM

    def test_text_fields_are_optional(self):
        raw = {key: value for key, value in _RAW_FORM.items() if key != "text_fields"}
        assert parse_decision_form(raw, "node 'p'").text_fields == ()

    def test_round_trips_through_its_raw_form(self):
        assert parse_decision_form(decision_form_to_raw(_FORM), "node 'p'") == _FORM

    def test_raw_form_has_the_yaml_shape(self):
        assert decision_form_to_raw(_FORM) == _RAW_FORM

    @pytest.mark.parametrize(
        "raw",
        [
            "not a mapping",
            {key: value for key, value in _RAW_FORM.items() if key != "rows"},
            _form_with(rows=""),
            _form_with(label=3),
            _form_with(context=None),
            {key: value for key, value in _RAW_FORM.items() if key != "choice"},
            _form_with(choice="action"),
            _form_with(choice={"key": "", "choices": ["a"]}),
            _form_with(choice={"key": "action", "choices": []}),
            _form_with(choice={"key": "action", "choices": ["a", "a"]}),
            _form_with(choice={"key": "action", "choices": ["a", ""]}),
            _form_with(choice={"key": "action", "choices": ["a"], "extra": 1}),
            _form_with(text_fields="reason"),
            _form_with(text_fields=["reason", "reason"]),
            _form_with(text_fields=["name"]),
            _form_with(text_fields=["action"]),
            _form_with(label="note"),
            _form_with(unexpected=True),
        ],
    )
    def test_malformed_shape_is_refused(self, raw):
        with pytest.raises(OutputSchemaError):
            parse_decision_form(raw, "node 'p'")

    def test_node_with_a_valid_form_loads(self, tmp_path):
        config = _validate(tmp_path, _producer())
        producer = next(node for node in config.nodes if node.id == "producer")
        assert producer.output_contract.decision_form == _FORM

    def test_malformed_form_is_refused_naming_the_node(self, tmp_path):
        with pytest.raises(PipelineStartupError, match="producer.*decision_form"):
            _validate(tmp_path, _producer(_form_with(choice={"key": "action", "choices": []})))

    def test_form_with_out_of_band_only_producer_is_refused(self, tmp_path):
        producer = _producer()
        producer["produces"] = {
            "in_band": False,
            "out_of_band": ["a.txt"],
            "decision_form": _RAW_FORM,
        }
        with pytest.raises(PipelineStartupError, match="producer.*in_band"):
            _validate(tmp_path, producer)


class TestDecisionFormStartup:
    def test_matching_typed_schema_passes(self, tmp_path):
        assert _validate(tmp_path, _producer()).parallel_levels

    def test_rows_key_missing_from_schema_is_refused(self, tmp_path):
        producer = _producer(outputs={"other": {"type": "list"}})
        with pytest.raises(PipelineStartupError, match=r"producer.*decision_form\.rows.*'rows'"):
            _validate(tmp_path, producer)

    def test_rows_declared_as_string_is_refused(self, tmp_path):
        producer = _producer(outputs={"rows": {"type": "string"}})
        with pytest.raises(PipelineStartupError, match=r"producer.*decision_form.*'string'"):
            _validate(tmp_path, producer)

    def test_producer_with_only_an_untyped_output_is_refused(self, tmp_path):
        producer = _producer(outputs={"output": "stdout"})
        with pytest.raises(PipelineStartupError, match=r"producer.*decision_form"):
            _validate(tmp_path, producer)

    def test_producer_with_no_outputs_is_refused(self, tmp_path):
        producer = _producer()
        del producer["outputs"]
        with pytest.raises(PipelineStartupError, match=r"producer.*decision_form"):
            _validate(tmp_path, producer)

    def test_inline_agent_producer_is_checked_too(self, tmp_path):
        producer = {
            "type": "agent",
            "prompt": "list the rows",
            "outputs": {"rows": {"type": "string"}},
            "produces": {"decision_form": _RAW_FORM},
        }
        with pytest.raises(PipelineStartupError, match=r"producer.*decision_form.*'string'"):
            _validate(tmp_path, producer)


class TestValidateDecisionForm:
    def _fails(self, outputs: dict) -> OutputValidationError:
        with pytest.raises(OutputValidationError) as caught:
            validate_decision_form(_FORM, outputs, "producer")
        return caught.value

    def test_matching_rows_pass(self):
        validate_decision_form(_FORM, {"rows": copy.deepcopy(_ROWS)}, "producer")

    def test_rows_not_a_list(self):
        error = self._fails({"rows": "nope"})
        assert error.key == "rows"
        assert error.code == "output_validation_failed"

    def test_row_not_an_object(self):
        assert self._fails({"rows": [_ROWS[0], "x"]}).key == "rows[1]"

    def test_label_not_a_string(self):
        rows = copy.deepcopy(_ROWS)
        rows[2]["name"] = 7
        assert self._fails({"rows": rows}).key == "rows[2].name"

    def test_context_missing(self):
        rows = copy.deepcopy(_ROWS)
        del rows[0]["note"]
        assert self._fails({"rows": rows}).key == "rows[0].note"

    def test_choice_outside_the_set(self):
        rows = copy.deepcopy(_ROWS)
        rows[1]["action"] = "burn"
        error = self._fails({"rows": rows})
        assert error.key == "rows[1].action"
        assert error.expected_type == "one of [keep, swap, drop]"
        assert error.observed_value == "burn"
        assert "row 1" in str(error)

    def test_text_field_not_a_string(self):
        rows = copy.deepcopy(_ROWS)
        rows[0]["reason"] = 5
        assert self._fails({"rows": rows}).key == "rows[0].reason"

    def test_text_field_missing(self):
        rows = copy.deepcopy(_ROWS)
        del rows[1]["reason"]
        assert self._fails({"rows": rows}).key == "rows[1].reason"


class TestRowPictures:
    """``pictures`` names the row key of the pictures a gate shows and never edits."""

    _FORM = parse_decision_form(_PICTURE_FORM, "node 'p'")

    def _fails(self, photos: object) -> OutputValidationError:
        with pytest.raises(OutputValidationError) as excinfo:
            validate_decision_form(self._FORM, {"rows": [{**_ROWS[0], "photos": photos}]}, "p")
        return excinfo.value

    def test_is_optional_and_round_trips(self):
        assert _FORM.pictures is None
        assert self._FORM.pictures == "photos"
        assert decision_form_to_raw(self._FORM) == _PICTURE_FORM

    @pytest.mark.parametrize("value", ["", 3, None, "name", "note", "action", "reason"])
    def test_a_malformed_or_repeated_key_is_refused(self, value):
        with pytest.raises(OutputSchemaError, match="pictures"):
            parse_decision_form(_form_with(pictures=value), "node 'p'")

    def test_a_row_may_hold_pictures_none_or_no_key(self):
        rows = [{**_ROWS[0], "photos": _PICTURES}, {**_ROWS[1], "photos": []}, _ROWS[2]]
        validate_decision_form(self._FORM, {"rows": rows}, "p")

    @pytest.mark.parametrize(
        ("photos", "key"),
        [
            ("a.jpg", "rows[0].photos"),
            (["a.jpg"], "rows[0].photos[0]"),
            ([{"caption": "Step 1"}], "rows[0].photos[0].url"),
            ([_PICTURES[0], {"url": ""}], "rows[0].photos[1].caption"),
            ([{**_PICTURES[0], "description": 1}], "rows[0].photos[0].description"),
            ([{**_PICTURES[0], "url": "javascript:alert(1)"}], "rows[0].photos[0].url"),
            ([{**_PICTURES[0], "url": "file:///etc/hostname"}], "rows[0].photos[0].url"),
            ([{**_PICTURES[0], "url": "/seed/a.jpg"}], "rows[0].photos[0].url"),
        ],
    )
    def test_a_malformed_picture_is_refused_by_its_path(self, photos, key):
        assert self._fails(photos).key == key

    def test_an_edit_cannot_change_a_picture(self):
        original = [{**_ROWS[0], "photos": _PICTURES}]
        edited = [{**_ROWS[0], "action": "drop", "photos": _PICTURES[:1]}]
        with pytest.raises(OutputValidationError) as excinfo:
            validate_form_edit(self._FORM, original, edited, "p")
        assert excinfo.value.key == "rows[0].photos"


class TestValidateFormEdit:
    def _edit(self, edited: list) -> OutputValidationError | None:
        try:
            validate_form_edit(_FORM, copy.deepcopy(_ROWS), edited, "producer")
        except OutputValidationError as error:
            return error
        return None

    def test_changed_choice_and_text_field_are_accepted(self):
        edited = copy.deepcopy(_ROWS)
        edited[0]["action"] = "drop"
        edited[2]["reason"] = "allergy"
        assert self._edit(edited) is None

    def test_row_added(self):
        edited = copy.deepcopy(_ROWS) + [dict(_ROWS[0])]
        assert self._edit(edited).key == "rows"

    def test_row_removed(self):
        assert self._edit(copy.deepcopy(_ROWS)[:2]).key == "rows"

    def test_rows_reordered(self):
        edited = copy.deepcopy(_ROWS)
        edited[0], edited[1] = edited[1], edited[0]
        assert self._edit(edited).key == "rows[0].name"

    def test_label_changed(self):
        edited = copy.deepcopy(_ROWS)
        edited[1]["name"] = "ghee"
        assert self._edit(edited).key == "rows[1].name"

    def test_context_changed(self):
        edited = copy.deepcopy(_ROWS)
        edited[2]["note"] = "12"
        assert self._edit(edited).key == "rows[2].note"

    def test_extra_key_added(self):
        edited = copy.deepcopy(_ROWS)
        edited[0]["extra"] = True
        assert self._edit(edited).key == "rows[0].extra"

    def test_key_removed(self):
        original = [{**_ROWS[0], "extra": 1}]
        edited = [dict(_ROWS[0])]
        with pytest.raises(OutputValidationError) as caught:
            validate_form_edit(_FORM, original, edited, "producer")
        assert caught.value.key == "rows[0].extra"


def _script_producer(counter: Path, rows: list) -> dict:
    payload = json.dumps({"rows": rows})
    return {
        "type": "script",
        "script": f"echo run >> \"{counter}\"; printf '%s' '{payload}' > \"$ARTALIZED_OUTPUT_FILE\"",
        "outputs": {"rows": {"type": "list"}},
        "produces": {"decision_form": _RAW_FORM},
    }


def _e2e_pipeline(producer: dict, subject: str = "rows") -> dict:
    return {
        "pipeline": {
            "id": "decision-form-e2e",
            "nodes": {
                "producer": producer,
                "gate": {"type": "review", "input": {"subject": f"${{nodes.producer.{subject}}}"}},
                "consumer": {
                    "type": "script",
                    "script": "cat",
                    "input": {"x": "${nodes.gate.output}"},
                },
            },
        },
    }


def _review_block(e2e_harness, result) -> dict:
    conn = sqlite3.connect(str(e2e_harness.db_path))
    try:
        row = conn.execute(
            "SELECT content_blocks FROM hitl_items WHERE run_id = ? LIMIT 1",
            (result.run_id,),
        ).fetchone()
    finally:
        conn.close()
    assert row is not None, "no hitl_items row was created"
    return json.loads(row[0])[0]


class TestDecisionFormEngine:
    def test_choice_outside_the_set_fails_node_exit_and_opens_no_gate(self, e2e_harness):
        rows = copy.deepcopy(_ROWS)
        rows[1]["action"] = "burn"
        counter = e2e_harness.workspace_root / "producer-runs.txt"
        pipeline_path = e2e_harness.write_pipeline(_e2e_pipeline(_script_producer(counter, rows)))

        with pytest.raises(OutputValidationError) as caught:
            e2e_harness.run("decision-form-e2e", pipeline_path, hitl_answers=[])

        assert caught.value.code == "output_validation_failed"
        assert caught.value.node_id == "producer"
        assert caught.value.key == "rows[1].action"
        conn = sqlite3.connect(str(e2e_harness.db_path))
        try:
            count = conn.execute("SELECT COUNT(*) FROM hitl_items").fetchone()[0]
        finally:
            conn.close()
        assert count == 0

    def test_review_block_carries_the_raw_form(self, e2e_harness):
        counter = e2e_harness.workspace_root / "producer-runs.txt"
        pipeline_path = e2e_harness.write_pipeline(_e2e_pipeline(_script_producer(counter, _ROWS)))

        result = e2e_harness.run(
            "decision-form-e2e",
            pipeline_path,
            hitl_answers=[json.dumps({"decision": "approved"})],
        )

        result.assert_complete()
        block = _review_block(e2e_harness, result)
        assert block["decision_form"] == _RAW_FORM
        assert json.loads(block["in_band_output"]) == {"rows": _ROWS}
        assert block["output_schema"]["rows"]["type"] == "list"

    def test_review_block_carries_the_pictures(self, e2e_harness):
        counter = e2e_harness.workspace_root / "producer-runs.txt"
        rows = [{**_ROWS[0], "photos": _PICTURES}]
        producer = _script_producer(counter, rows)
        producer["produces"] = {"decision_form": _PICTURE_FORM}
        pipeline_path = e2e_harness.write_pipeline(_e2e_pipeline(producer))

        result = e2e_harness.run(
            "decision-form",
            pipeline_path,
            hitl_answers=[json.dumps({"decision": "approved"})],
        )

        result.assert_complete()
        block = _review_block(e2e_harness, result)
        assert block["decision_form"] == _PICTURE_FORM
        assert json.loads(block["in_band_output"])["rows"] == rows

    def test_producer_without_a_form_leaves_the_block_unchanged(self, e2e_harness):
        producer = {
            "type": "script",
            "script": "printf draft",
            "outputs": {"output": "stdout"},
        }
        pipeline_path = e2e_harness.write_pipeline(_e2e_pipeline(producer, subject="output"))

        result = e2e_harness.run(
            "decision-form-e2e",
            pipeline_path,
            hitl_answers=[json.dumps({"decision": "approved"})],
        )

        result.assert_complete()
        assert "decision_form" not in _review_block(e2e_harness, result)

    def test_edited_rows_reach_downstream_and_the_producer_runs_once(self, e2e_harness):
        counter = e2e_harness.workspace_root / "producer-runs.txt"
        pipeline_path = e2e_harness.write_pipeline(_e2e_pipeline(_script_producer(counter, _ROWS)))
        edited_rows = copy.deepcopy(_ROWS)
        edited_rows[0]["action"] = "drop"
        edited_rows[2]["reason"] = "allergy"
        edited = {"rows": edited_rows}
        answer = json.dumps(
            {
                "decision": "approved",
                "feedback": None,
                "edited": True,
                "edited_output": edited,
                "original_output": json.dumps({"rows": _ROWS}),
                "deciding_identity": {"kind": "user", "id": "reviewer-1"},
            }
        )

        result = e2e_harness.run("decision-form-e2e", pipeline_path, hitl_answers=[answer])

        result.assert_complete()
        envelope = json.dumps(edited)
        result.assert_node_output("gate", envelope)
        result.assert_node_output("consumer", envelope)
        assert counter.read_text().splitlines() == ["run"]
