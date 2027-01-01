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

import pytest

from artalized_pipeline.output_schema import (
    OUTPUT_VALIDATION_FAILED,
    VALID_OUTPUT_TYPES,
    OutputField,
    OutputSchemaError,
    OutputValidationError,
    coerce_json_string_values,
    parse_output_schema,
    types_compatible,
    validate_outputs,
)


class TestParseOutputSchema:
    def test_empty_and_none_parse_to_empty(self):
        assert parse_output_schema(None, "contract 'x'") == {}
        assert parse_output_schema({}, "contract 'x'") == {}

    def test_parses_all_scalar_types(self):
        raw = {
            "s": {"type": "string"},
            "n": {"type": "number"},
            "b": {"type": "boolean"},
            "o": {"type": "object"},
            "l": {"type": "list"},
        }
        schema = parse_output_schema(raw, "node 'a'")
        assert schema["s"] == OutputField(type="string", required=True, values=())
        assert schema["n"].type == "number"
        assert schema["b"].type == "boolean"
        assert schema["o"].type == "object"
        assert schema["l"].type == "list"

    def test_required_defaults_true_and_respects_explicit_false(self):
        schema = parse_output_schema(
            {"a": {"type": "string"}, "b": {"type": "string", "required": False}},
            "node 'a'",
        )
        assert schema["a"].required is True
        assert schema["b"].required is False

    def test_enum_requires_non_empty_values(self):
        schema = parse_output_schema(
            {"d": {"type": "enum", "values": ["approve", "reject"]}}, "node 'a'"
        )
        assert schema["d"].values == ("approve", "reject")

    def test_enum_without_values_rejected(self):
        with pytest.raises(OutputSchemaError, match="non-empty 'values'"):
            parse_output_schema({"d": {"type": "enum"}}, "node 'a'")

    def test_enum_with_empty_values_rejected(self):
        with pytest.raises(OutputSchemaError, match="non-empty 'values'"):
            parse_output_schema({"d": {"type": "enum", "values": []}}, "node 'a'")

    def test_values_on_non_enum_rejected(self):
        with pytest.raises(OutputSchemaError, match="enum-only"):
            parse_output_schema({"s": {"type": "string", "values": ["a"]}}, "node 'a'")

    def test_unknown_type_rejected(self):
        with pytest.raises(OutputSchemaError, match="expected one of"):
            parse_output_schema({"s": {"type": "int"}}, "node 'a'")

    def test_legacy_scalar_output_rejected(self):
        # AC-001: an undifferentiated scalar output value is no longer accepted.
        with pytest.raises(OutputSchemaError, match="no longer accepted"):
            parse_output_schema({"output": "analysis_report"}, "contract 'x'")

    def test_non_mapping_rejected(self):
        with pytest.raises(OutputSchemaError, match="must be a mapping"):
            parse_output_schema(["a", "b"], "node 'a'")

    def test_empty_key_rejected(self):
        with pytest.raises(OutputSchemaError, match="non-empty string"):
            parse_output_schema({"": {"type": "string"}}, "node 'a'")

    def test_non_bool_required_rejected(self):
        with pytest.raises(OutputSchemaError, match="'required' must be a boolean"):
            parse_output_schema({"s": {"type": "string", "required": "yes"}}, "node 'a'")


class TestValidateOutputs:
    def test_valid_scalar_outputs_accepted(self):
        schema = parse_output_schema(
            {
                "s": {"type": "string"},
                "n": {"type": "number"},
                "b": {"type": "boolean"},
            },
            "node 'a'",
        )
        validate_outputs(schema, {"s": "hi", "n": 3, "b": True}, "a")

    def test_number_accepts_int_and_float(self):
        schema = parse_output_schema({"n": {"type": "number"}}, "node 'a'")
        validate_outputs(schema, {"n": 3}, "a")
        validate_outputs(schema, {"n": 2.5}, "a")

    def test_object_and_list_accepted_unconstrained(self):
        schema = parse_output_schema({"o": {"type": "object"}, "l": {"type": "list"}}, "node 'a'")
        validate_outputs(schema, {"o": {"k": 1}, "l": [1, "two", {}]}, "a")

    def test_enum_value_accepted(self):
        schema = parse_output_schema(
            {"d": {"type": "enum", "values": ["approve", "reject"]}}, "node 'a'"
        )
        validate_outputs(schema, {"d": "approve"}, "a")

    def test_missing_required_rejected(self):
        schema = parse_output_schema({"s": {"type": "string"}}, "node 'a'")
        with pytest.raises(OutputValidationError) as exc:
            validate_outputs(schema, {}, "a")
        assert exc.value.code == OUTPUT_VALIDATION_FAILED
        assert exc.value.key == "s"
        assert exc.value.node_id == "a"
        assert exc.value.expected_type == "string"
        assert exc.value.observed_value is None

    def test_missing_optional_accepted(self):
        schema = parse_output_schema({"s": {"type": "string", "required": False}}, "node 'a'")
        validate_outputs(schema, {}, "a")

    def test_wrong_type_rejected(self):
        schema = parse_output_schema({"n": {"type": "number"}}, "node 'a'")
        with pytest.raises(OutputValidationError) as exc:
            validate_outputs(schema, {"n": "not-a-number"}, "a")
        assert exc.value.key == "n"
        assert exc.value.expected_type == "number"
        assert exc.value.observed_value == "not-a-number"

    def test_boolean_does_not_satisfy_number(self):
        schema = parse_output_schema({"n": {"type": "number"}}, "node 'a'")
        with pytest.raises(OutputValidationError):
            validate_outputs(schema, {"n": True}, "a")

    def test_unknown_key_rejected(self):
        # AC-004: a captured key not in the schema fails validation.
        schema = parse_output_schema({"s": {"type": "string"}}, "node 'a'")
        with pytest.raises(OutputValidationError) as exc:
            validate_outputs(schema, {"s": "ok", "extra": 1}, "a")
        assert exc.value.key == "extra"
        assert exc.value.observed_value == 1

    def test_enum_out_of_range_rejected(self):
        schema = parse_output_schema(
            {"d": {"type": "enum", "values": ["approve", "reject"]}}, "node 'a'"
        )
        with pytest.raises(OutputValidationError) as exc:
            validate_outputs(schema, {"d": "maybe"}, "a")
        assert exc.value.key == "d"
        assert exc.value.observed_value == "maybe"

    def test_envelope_shape(self):
        schema = parse_output_schema({"s": {"type": "string"}}, "node 'a'")
        with pytest.raises(OutputValidationError) as exc:
            validate_outputs(schema, {}, "nodeX")
        env = exc.value.envelope()
        assert env == {
            "code": OUTPUT_VALIDATION_FAILED,
            "node_id": "nodeX",
            "key": "s",
            "expected_type": "string",
            "observed_value": None,
        }

    def test_empty_schema_accepts_no_outputs(self):
        validate_outputs({}, {}, "a")


class TestTypesCompatible:
    """REQ-PIPELINE-053 AC-003: the scalar/enum compatibility rule."""

    def test_identical_types_are_compatible(self):
        for t in VALID_OUTPUT_TYPES:
            assert types_compatible(t, t) is True

    def test_enum_output_feeds_string_input(self):
        assert types_compatible("enum", "string") is True

    def test_string_output_does_not_feed_enum_input(self):
        # The subtyping is one-directional: a generic string carries no
        # guarantee of membership in a particular enum's value set.
        assert types_compatible("string", "enum") is False

    def test_list_output_does_not_feed_scalar_input(self):
        for scalar in ("string", "number", "boolean", "enum"):
            assert types_compatible("list", scalar) is False

    def test_scalar_output_does_not_feed_list_input(self):
        for scalar in ("string", "number", "boolean", "enum"):
            assert types_compatible(scalar, "list") is False

    def test_object_and_list_are_shape_unconstrained(self):
        # AC-003: object/list remain shape-unconstrained -- same-type object
        # or list pairings are always accepted regardless of internal shape,
        # since this module carries no nested shape to compare.
        assert types_compatible("object", "object") is True
        assert types_compatible("list", "list") is True

    def test_object_and_list_are_mutually_incompatible(self):
        assert types_compatible("object", "list") is False
        assert types_compatible("list", "object") is False

    def test_unrelated_scalar_pairings_are_incompatible(self):
        assert types_compatible("number", "string") is False
        assert types_compatible("boolean", "string") is False
        assert types_compatible("string", "number") is False


# REQ-EXTENSION-036: content constraints on an otherwise shape-only schema.
_PROSE_IDENTIFIER = (
    "Given the constraints, the best identifier to use here would be "
    "REQ-ARCH-005 for this particular case."
)
_IDENTIFIERS_SCHEMA_RAW = {
    "IDENTIFIERS": {
        "type": "list",
        "items": {"type": "string", "pattern": r"^\S+$"},
    }
}


class TestParseItemsAndPattern:
    def test_items_parses_on_a_list(self):
        schema = parse_output_schema(_IDENTIFIERS_SCHEMA_RAW, "contract 'x'")
        items = schema["IDENTIFIERS"].items
        assert items is not None
        assert items.type == "string"
        assert items.pattern == r"^\S+$"
        assert items.compiled_pattern is not None

    def test_items_is_rejected_on_a_non_list(self):
        for declared_type in ("string", "number", "boolean", "object"):
            with pytest.raises(OutputSchemaError, match="'items' is list-only"):
                parse_output_schema(
                    {"k": {"type": declared_type, "items": {"type": "string"}}},
                    "contract 'x'",
                )

    def test_items_must_be_a_mapping(self):
        with pytest.raises(OutputSchemaError, match="typed element"):
            parse_output_schema({"k": {"type": "list", "items": "string"}}, "contract 'x'")

    def test_nested_items_inside_items_is_rejected(self):
        with pytest.raises(OutputSchemaError, match="lists of lists"):
            parse_output_schema(
                {
                    "k": {
                        "type": "list",
                        "items": {"type": "list", "items": {"type": "string"}},
                    }
                },
                "contract 'x'",
            )

    def test_pattern_parses_on_a_string(self):
        schema = parse_output_schema({"k": {"type": "string", "pattern": r"^\S+$"}}, "contract 'x'")
        assert schema["k"].pattern == r"^\S+$"
        assert schema["k"].compiled_pattern is not None

    def test_pattern_is_rejected_on_a_non_string(self):
        for declared_type in ("number", "boolean", "object", "list"):
            with pytest.raises(OutputSchemaError, match="'pattern' is string-only"):
                parse_output_schema(
                    {"k": {"type": declared_type, "pattern": "^x$"}},
                    "contract 'x'",
                )

    def test_pattern_must_be_a_string(self):
        with pytest.raises(OutputSchemaError, match="must be a string regex"):
            parse_output_schema({"k": {"type": "string", "pattern": 7}}, "contract 'x'")

    def test_uncompilable_regex_fails_at_parse_time(self):
        # The regex is compiled eagerly so a malformed pattern is a startup
        # error, never a silently skipped runtime check.
        with pytest.raises(OutputSchemaError, match="not a valid regular expression"):
            parse_output_schema(
                {"k": {"type": "string", "pattern": "(unclosed"}},
                "contract 'x'",
            )

    def test_a_spec_omitting_both_keys_is_unchanged(self):
        schema = parse_output_schema(
            {"k": {"type": "list"}, "s": {"type": "string"}}, "contract 'x'"
        )
        assert schema["k"] == OutputField(type="list")
        assert schema["s"] == OutputField(type="string")
        assert schema["k"].items is None
        assert schema["s"].pattern is None


class TestValidateItemsAndPattern:
    def _schema(self):
        return parse_output_schema(_IDENTIFIERS_SCHEMA_RAW, "contract 'x'")

    def test_conforming_identifier_list_passes(self):
        validate_outputs(
            self._schema(),
            {
                "IDENTIFIERS": [
                    "REQ-ARCH-005",
                    "PROJ-123",
                    "DEMO-user-onboarding",
                    "some-slug",
                ]
            },
            "select",
        )

    def test_prose_element_names_the_failing_index(self):
        with pytest.raises(OutputValidationError) as exc_info:
            validate_outputs(
                self._schema(),
                {"IDENTIFIERS": ["REQ-ARCH-005", _PROSE_IDENTIFIER]},
                "select",
            )
        assert "list item 1" in exc_info.value.expected_type

    def test_wrong_typed_element_is_rejected(self):
        with pytest.raises(OutputValidationError) as exc_info:
            validate_outputs(self._schema(), {"IDENTIFIERS": [7]}, "select")
        assert "list item 0" in exc_info.value.expected_type

    def test_empty_list_passes_despite_items(self):
        # AC-005: presence and content stay orthogonal -- the element checks
        # never fire against zero elements.
        raw = {
            "IDENTIFIERS": {
                "type": "list",
                "required": False,
                "items": {"type": "string", "pattern": r"^\S+$"},
            }
        }
        validate_outputs(
            parse_output_schema(raw, "contract 'x'"),
            {"IDENTIFIERS": []},
            "select",
        )

    def test_enum_items_are_checked_per_element(self):
        raw = {
            "k": {
                "type": "list",
                "items": {"type": "enum", "values": ["a", "b"]},
            }
        }
        schema = parse_output_schema(raw, "contract 'x'")
        validate_outputs(schema, {"k": ["a", "b"]}, "n")
        with pytest.raises(OutputValidationError):
            validate_outputs(schema, {"k": ["a", "c"]}, "n")

    def test_string_pattern_rejects_whitespace_and_accepts_a_token(self):
        schema = parse_output_schema({"k": {"type": "string", "pattern": r"^\S+$"}}, "contract 'x'")
        validate_outputs(schema, {"k": "REQ-ARCH-005"}, "n")
        with pytest.raises(OutputValidationError):
            validate_outputs(schema, {"k": _PROSE_IDENTIFIER}, "n")

    def test_object_remains_unconstrained(self):
        schema = parse_output_schema({"k": {"type": "object"}}, "contract 'x'")
        validate_outputs(schema, {"k": {"anything": [1, 2, {"deep": True}]}}, "n")


class TestProseAsIdentifierRegression:
    """Permanent regression guard for the REQ-EXTENSION-032/-033 failure.

    Both measurement runs failed identically: ``subphase_auto_select``
    declared ``IDENTIFIERS: {type: "list"}`` and wrote a single-element list
    whose one element was a multi-sentence prose paragraph. ``isinstance(...,
    list)`` was ``True``, so the shape-only check passed the node and the
    prose reached a downstream ``git worktree add -b`` as a branch name. With
    the element constraint declared, the producing node must reject it.
    """

    def test_single_element_prose_list_is_rejected(self):
        schema = parse_output_schema(_IDENTIFIERS_SCHEMA_RAW, "contract 'x'")
        with pytest.raises(OutputValidationError) as exc_info:
            validate_outputs(schema, {"IDENTIFIERS": [_PROSE_IDENTIFIER]}, "subphase_auto_select")
        assert exc_info.value.code == OUTPUT_VALIDATION_FAILED


class TestEnvelopeIsDiagnosableWithoutATranscript:
    """AC-002: the failure record alone must name what went wrong."""

    def test_items_mismatch_envelope(self):
        schema = parse_output_schema(_IDENTIFIERS_SCHEMA_RAW, "contract 'x'")
        with pytest.raises(OutputValidationError) as exc_info:
            validate_outputs(schema, {"IDENTIFIERS": [_PROSE_IDENTIFIER]}, "select")
        envelope = exc_info.value.envelope()
        assert envelope["code"] == OUTPUT_VALIDATION_FAILED
        assert envelope["node_id"] == "select"
        assert envelope["key"] == "IDENTIFIERS"
        assert "list item 0" in envelope["expected_type"]
        assert repr(r"^\S+$") in envelope["expected_type"]
        assert envelope["observed_value"] == _PROSE_IDENTIFIER

    def test_pattern_mismatch_envelope(self):
        schema = parse_output_schema(
            {"tag": {"type": "string", "pattern": r"^\S+$"}}, "contract 'x'"
        )
        with pytest.raises(OutputValidationError) as exc_info:
            validate_outputs(schema, {"tag": _PROSE_IDENTIFIER}, "select")
        envelope = exc_info.value.envelope()
        assert envelope["node_id"] == "select"
        assert envelope["key"] == "tag"
        assert envelope["expected_type"] == "string matching " + repr(r"^\S+$")
        assert envelope["observed_value"] == _PROSE_IDENTIFIER


class TestNoNewOutputTypeIsIntroduced:
    def test_valid_output_types_is_unchanged(self):
        # AC-006: `items`/`pattern` compose with the existing `list`/`string`
        # types. A future edit smuggling in a `type: "identifier"` instead
        # fails here.
        assert VALID_OUTPUT_TYPES == frozenset(
            {"string", "number", "boolean", "enum", "object", "list"}
        )


class TestCoerceJsonStringValues:
    SCHEMA = {
        "items": OutputField(type="list"),
        "obj": OutputField(type="object"),
        "num": OutputField(type="number"),
        "flag": OutputField(type="boolean"),
        "text": OutputField(type="string"),
        "choice": OutputField(type="enum", values=("a", "b")),
    }

    def test_decodes_each_coercible_type(self):
        captured = {
            "items": '["a", "b"]',
            "obj": '{"k": 1}',
            "num": "3.5",
            "flag": "true",
        }
        assert coerce_json_string_values(self.SCHEMA, captured) == {
            "items": ["a", "b"],
            "obj": {"k": 1},
            "num": 3.5,
            "flag": True,
        }

    @pytest.mark.parametrize(
        "key,value",
        [
            ("items", "not json"),
            ("items", "{}"),
            ("obj", "[]"),
            ("num", '"x"'),
            ("num", "true"),
            ("flag", "1"),
        ],
    )
    def test_non_matching_decode_keeps_original_string(self, key, value):
        assert coerce_json_string_values(self.SCHEMA, {key: value}) == {key: value}

    def test_string_enum_and_undeclared_keys_stay_literal(self):
        captured = {"text": "[1, 2]", "choice": "a", "rogue": "[1]"}
        assert coerce_json_string_values(self.SCHEMA, captured) == captured

    def test_native_values_unchanged_and_input_not_mutated(self):
        captured = {"items": ["a"], "num": "7"}
        snapshot = dict(captured)
        result = coerce_json_string_values(self.SCHEMA, captured)
        assert result == {"items": ["a"], "num": 7}
        assert captured == snapshot
