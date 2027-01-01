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

"""Typed node output schemas and engine-side validation on node exit.

A node's output schema declares the keys a node produces and the type of each
value. The schema is a map of ``key -> field spec``:

.. code-block:: json

    {
      "decision": { "type": "enum", "values": ["approve", "reject"] },
      "score":    { "type": "number" },
      "summary":  { "type": "string", "required": false }
    }

Each field spec carries:

- ``type`` (required): one of ``string``, ``number``, ``boolean``, ``enum``,
  ``object``, ``list``.
- ``values`` (enum only, required): the non-empty list of permitted values.
- ``required`` (optional, default ``True``): whether the key must be present in
  the captured outputs.
- ``pattern`` (``string`` only, optional): a Python regular expression the
  captured string must fully match (``re.fullmatch``).
- ``items`` (``list`` only, optional): a nested field spec every element of the
  captured list must satisfy. Bounded to one level -- an ``items`` spec may not
  itself declare ``items``.

The same shape backs both agent contracts (the ``output`` block in
``contract.json``) and script-node ``outputs:`` blocks declared inline in the
pipeline YAML. A ``list`` may optionally constrain its elements via ``items``
and a ``string`` may optionally constrain its content via ``pattern``; both
default to absent, in which case the type is accepted unconstrained as in v1.
``object`` remains unconstrained (free-form object) -- nested JSON-Schema
validation of object values is an explicit non-goal.

This module is a pure unit: it knows nothing about the engine, the state store,
or the filesystem. The engine resolves the effective schema (from the
binding-resolved contract for agents, or the parsed node config for scripts)
and calls :func:`validate_outputs` with the captured ``{key: value}`` map after
a node terminates. A mismatch raises :class:`OutputValidationError`, which the
engine serializes into the node's ``failed`` state.
"""

import json
import re
from dataclasses import dataclass, field

# Canonical envelope code surfaced when validation fails.
OUTPUT_VALIDATION_FAILED = "output_validation_failed"

# The boolean output an interactive agent node writes to declare that the
# interaction it is declared to hold had nothing to decide on this run
# (REQ-EXTENSION-081). The engine accepts it in place of the dialogue it
# would otherwise require; its absence keeps the never-opened-a-dialogue
# failure for a node that silently skipped a required question.
INTERACTION_NOT_NEEDED_OUTPUT = "INTERACTION_NOT_NEEDED"

# The output value types the schema accepts.
VALID_OUTPUT_TYPES: frozenset[str] = frozenset(
    {"string", "number", "boolean", "enum", "object", "list"}
)


class OutputSchemaError(Exception):
    """Raised when an output schema declaration is malformed.

    This is a registration/startup error (the schema itself is invalid),
    distinct from :class:`OutputValidationError` (a runtime mismatch between a
    valid schema and the captured outputs).
    """


@dataclass(frozen=True)
class OutputField:
    """A single declared output key's type specification.

    Attributes:
        type: One of :data:`VALID_OUTPUT_TYPES`.
        required: Whether the key must be present in captured outputs.
        values: Permitted values for an ``enum`` field; empty for other types.
        pattern: Source regex a ``string`` value must fully match; ``None`` when
            the string is unconstrained.
        compiled_pattern: The eagerly compiled form of ``pattern``, so a
            malformed regex fails at parse time and no value pays a recompile.
        items: Nested element spec every element of a ``list`` value must
            satisfy; ``None`` when the list is unconstrained.
    """

    type: str
    required: bool = True
    values: tuple[object, ...] = field(default_factory=tuple)
    pattern: str | None = None
    compiled_pattern: "re.Pattern[str] | None" = field(default=None, compare=False)
    items: "OutputField | None" = None


class OutputValidationError(Exception):
    """Raised when captured outputs do not satisfy the declared schema.

    Carries the structured envelope fields the engine records on node failure:
    ``code`` is always :data:`OUTPUT_VALIDATION_FAILED`; ``node_id`` names the
    failing node; ``key`` names the offending output key; ``expected_type``
    describes what the schema required; ``observed_value`` is the captured value
    (or ``None`` when the key is missing).
    """

    def __init__(
        self,
        node_id: str,
        key: str,
        expected_type: str,
        observed_value: object,
        message: str,
    ) -> None:
        self.code = OUTPUT_VALIDATION_FAILED
        self.node_id = node_id
        self.key = key
        self.expected_type = expected_type
        self.observed_value = observed_value
        super().__init__(message)

    def envelope(self) -> dict[str, object]:
        """Return the structured error envelope as a plain dict."""
        return {
            "code": self.code,
            "node_id": self.node_id,
            "key": self.key,
            "expected_type": self.expected_type,
            "observed_value": self.observed_value,
        }


def parse_output_schema(raw: object, context: str) -> dict[str, OutputField]:
    """Parse a typed output schema map into a dict of :class:`OutputField`.

    Args:
        raw: The raw ``output`` / ``outputs`` block value. Must be a mapping of
            ``key -> {type, values?, required?}``. ``None`` and an empty mapping
            both parse to an empty schema (a node may declare no outputs).
        context: Human-readable origin (e.g. ``contract 'review'`` or
            ``node 'analyse'``) used in error messages.

    Returns:
        Mapping of output key to its parsed :class:`OutputField`.

    Raises:
        OutputSchemaError: When the block is not a mapping, a key is not a
            non-empty string, a field spec is malformed, the declared ``type``
            is unknown, ``values`` is misused, or a legacy undifferentiated
            scalar output value is encountered.
    """
    if raw is None:
        return {}
    if not isinstance(raw, dict):
        raise OutputSchemaError(
            f"{context}: output schema must be a mapping of "
            f"key -> {{type, values?, required?}}; got {type(raw).__name__}"
        )

    schema: dict[str, OutputField] = {}
    for key, spec in raw.items():
        if not isinstance(key, str) or not key.strip():
            raise OutputSchemaError(
                f"{context}: output key must be a non-empty string; got {key!r}"
            )
        normalized_key = key.strip()
        if not isinstance(spec, dict):
            # Reject the legacy undifferentiated scalar output value
            # (e.g. "output": "analysis_report") explicitly. AC-001: such
            # untyped blobs are no longer accepted.
            raise OutputSchemaError(
                f"{context}: output key '{normalized_key}' must declare a typed "
                f"spec {{type, values?, required?}}; an undifferentiated value "
                f"({spec!r}) is no longer accepted"
            )
        schema[normalized_key] = _parse_output_field(spec, normalized_key, context)
    return schema


def _parse_output_field(spec: dict, key: str, context: str, nested: bool = False) -> OutputField:
    """Parse and validate a single field spec from an output schema.

    Args:
        spec: The raw field spec mapping.
        key: The output key (or an ``items``-qualified key) for error messages.
        context: Human-readable origin used in error messages.
        nested: True when parsing a ``list`` element spec, which may not itself
            declare ``items`` (recursion is bounded to one level).
    """
    declared_type = spec.get("type")
    if not isinstance(declared_type, str) or declared_type not in VALID_OUTPUT_TYPES:
        raise OutputSchemaError(
            f"{context}: output key '{key}' has type {declared_type!r}; "
            f"expected one of {sorted(VALID_OUTPUT_TYPES)}"
        )

    required = spec.get("required", True)
    if not isinstance(required, bool):
        raise OutputSchemaError(
            f"{context}: output key '{key}' 'required' must be a boolean; got {required!r}"
        )

    raw_values = spec.get("values")
    if declared_type == "enum":
        if not isinstance(raw_values, list) or not raw_values:
            raise OutputSchemaError(
                f"{context}: output key '{key}' is an enum and must declare a "
                f"non-empty 'values' list; got {raw_values!r}"
            )
        values = tuple(raw_values)
    else:
        if raw_values is not None:
            raise OutputSchemaError(
                f"{context}: output key '{key}' declares 'values' but is not an "
                f"enum (type '{declared_type}'); 'values' is enum-only"
            )
        values = ()

    pattern, compiled_pattern = _parse_pattern(spec, key, context, declared_type)
    items = _parse_items(spec, key, context, declared_type, nested)

    return OutputField(
        type=declared_type,
        required=required,
        values=values,
        pattern=pattern,
        compiled_pattern=compiled_pattern,
        items=items,
    )


def _parse_pattern(
    spec: dict, key: str, context: str, declared_type: str
) -> tuple[str | None, "re.Pattern[str] | None"]:
    """Parse the optional ``pattern`` key of a field spec.

    The regex is compiled eagerly so a malformed pattern is a parse/startup
    error rather than a silently skipped runtime check.
    """
    raw_pattern = spec.get("pattern")
    if raw_pattern is None:
        return None, None
    if declared_type != "string":
        raise OutputSchemaError(
            f"{context}: output key '{key}' declares 'pattern' but is not a "
            f"string (type '{declared_type}'); 'pattern' is string-only"
        )
    if not isinstance(raw_pattern, str):
        raise OutputSchemaError(
            f"{context}: output key '{key}' 'pattern' must be a string regex; got {raw_pattern!r}"
        )
    try:
        compiled = re.compile(raw_pattern)
    except re.error as exc:
        raise OutputSchemaError(
            f"{context}: output key '{key}' 'pattern' {raw_pattern!r} is not a "
            f"valid regular expression: {exc}"
        ) from exc
    return raw_pattern, compiled


def _parse_items(
    spec: dict, key: str, context: str, declared_type: str, nested: bool
) -> "OutputField | None":
    """Parse the optional ``items`` element spec of a ``list`` field spec."""
    raw_items = spec.get("items")
    if raw_items is None:
        return None
    if nested:
        raise OutputSchemaError(
            f"{context}: output key '{key}' declares a nested 'items' inside an "
            f"'items' spec; element specs may not themselves declare 'items' "
            f"(lists of lists are not supported)"
        )
    if declared_type != "list":
        raise OutputSchemaError(
            f"{context}: output key '{key}' declares 'items' but is not a list "
            f"(type '{declared_type}'); 'items' is list-only"
        )
    if not isinstance(raw_items, dict):
        raise OutputSchemaError(
            f"{context}: output key '{key}' 'items' must be a typed element "
            f"spec mapping; got {raw_items!r}"
        )
    return _parse_output_field(raw_items, f"{key}.items", context, nested=True)


def validate_outputs(
    schema: dict[str, OutputField],
    captured: dict[str, object],
    node_id: str,
) -> None:
    """Validate captured outputs against a declared schema.

    Checks, in order: every required key is present; no captured key is
    undeclared (executor/contract drift); every captured value matches its
    declared type and (for enums) is a permitted value.

    Args:
        schema: The declared output schema, as produced by
            :func:`parse_output_schema`.
        captured: The ``{key: value}`` map the node produced.
        node_id: Node identifier recorded in the failure envelope.

    Raises:
        OutputValidationError: On the first detected mismatch, carrying the
            structured envelope fields.
    """
    for key, spec_field in schema.items():
        if spec_field.required and key not in captured:
            raise OutputValidationError(
                node_id=node_id,
                key=key,
                expected_type=spec_field.type,
                observed_value=None,
                message=(
                    f"node '{node_id}': required output '{key}' "
                    f"(type '{spec_field.type}') is missing"
                ),
            )

    for key in captured:
        if key not in schema:
            raise OutputValidationError(
                node_id=node_id,
                key=key,
                expected_type="<undeclared>",
                observed_value=captured[key],
                message=(
                    f"node '{node_id}': output '{key}' is not declared in the "
                    f"output schema (executor/contract drift)"
                ),
            )

    for key, spec_field in schema.items():
        if key not in captured:
            continue
        _validate_value(spec_field, key, captured[key], node_id)


def _validate_value(spec_field: OutputField, key: str, value: object, node_id: str) -> None:
    """Validate a single captured value against its field spec."""
    if not type_accepts_value(spec_field.type, value):
        raise OutputValidationError(
            node_id=node_id,
            key=key,
            expected_type=spec_field.type,
            observed_value=value,
            message=(
                f"node '{node_id}': output '{key}' expected type "
                f"'{spec_field.type}' but observed {type(value).__name__}"
            ),
        )
    if spec_field.type == "enum" and value not in spec_field.values:
        raise OutputValidationError(
            node_id=node_id,
            key=key,
            expected_type=f"enum{list(spec_field.values)}",
            observed_value=value,
            message=(
                f"node '{node_id}': output '{key}' value {value!r} is not one of "
                f"the permitted enum values {list(spec_field.values)}"
            ),
        )
    if spec_field.type == "string" and spec_field.compiled_pattern is not None:
        _validate_pattern(spec_field, key, value, node_id)
    if spec_field.type == "list" and spec_field.items is not None:
        _validate_list_items(spec_field.items, key, value, node_id)


def _describe_field(spec_field: OutputField) -> str:
    """Return the human-readable expectation a field spec imposes."""
    if spec_field.type == "string" and spec_field.pattern is not None:
        return f"string matching {spec_field.pattern!r}"
    if spec_field.type == "enum":
        return f"enum{list(spec_field.values)}"
    return spec_field.type


def _validate_pattern(spec_field: OutputField, key: str, value: object, node_id: str) -> None:
    """Validate a captured string fully matches its declared pattern."""
    if spec_field.compiled_pattern.fullmatch(str(value)) is not None:
        return
    raise OutputValidationError(
        node_id=node_id,
        key=key,
        expected_type=_describe_field(spec_field),
        observed_value=value,
        message=(
            f"node '{node_id}': output '{key}' value {value!r} does not match "
            f"the declared pattern {spec_field.pattern!r}"
        ),
    )


def _validate_list_items(items_field: OutputField, key: str, value: object, node_id: str) -> None:
    """Validate every element of a captured list against the element spec.

    Raises on the first non-conforming element, naming its index so the failure
    record states which element failed rather than only that the list failed.
    An empty list passes: presence and content stay orthogonal concerns.
    """
    for index, element in enumerate(value):
        expectation = f"list item {index} ({_describe_field(items_field)})"
        if not type_accepts_value(items_field.type, element):
            raise OutputValidationError(
                node_id=node_id,
                key=key,
                expected_type=expectation,
                observed_value=element,
                message=(
                    f"node '{node_id}': output '{key}' element {index} expected "
                    f"type '{items_field.type}' but observed "
                    f"{type(element).__name__}"
                ),
            )
        if items_field.type == "enum" and element not in items_field.values:
            raise OutputValidationError(
                node_id=node_id,
                key=key,
                expected_type=expectation,
                observed_value=element,
                message=(
                    f"node '{node_id}': output '{key}' element {index} value "
                    f"{element!r} is not one of the permitted enum values "
                    f"{list(items_field.values)}"
                ),
            )
        if (
            items_field.type == "string"
            and items_field.compiled_pattern is not None
            and items_field.compiled_pattern.fullmatch(element) is None
        ):
            raise OutputValidationError(
                node_id=node_id,
                key=key,
                expected_type=expectation,
                observed_value=element,
                message=(
                    f"node '{node_id}': output '{key}' element {index} value "
                    f"{element!r} does not match the declared pattern "
                    f"{items_field.pattern!r}"
                ),
            )


def output_schema_to_raw(schema: dict[str, OutputField]) -> dict[str, dict[str, object]]:
    """Return the JSON-serialisable raw form of a parsed output schema.

    The inverse of :func:`parse_output_schema`: feeding the result back through
    it yields an equal schema. A review HITL item carries this form so a
    consumer that never loaded the pipeline (the server validating an edited
    approval) can rebuild the producer's schema and validate against it with
    :func:`validate_outputs`, the same rules the engine applies on node exit.
    """
    return {key: _output_field_to_raw(spec_field) for key, spec_field in schema.items()}


def _output_field_to_raw(spec_field: OutputField) -> dict[str, object]:
    """Return the raw spec mapping of one parsed :class:`OutputField`."""
    raw: dict[str, object] = {"type": spec_field.type, "required": spec_field.required}
    if spec_field.type == "enum":
        raw["values"] = list(spec_field.values)
    if spec_field.pattern is not None:
        raw["pattern"] = spec_field.pattern
    if spec_field.items is not None:
        raw["items"] = _output_field_to_raw(spec_field.items)
    return raw


@dataclass(frozen=True)
class DecisionForm:
    """A producer's declared decision form (REQ-PIPELINE-129).

    Maps keys of the producer's typed output onto a form a review gate shows:
    ``rows`` is the output key holding the row list, ``label`` and ``context``
    are the row keys holding each row's display text, ``choice_key`` is the row
    key holding the selected choice (drawn from the closed set ``choices``) and
    ``text_fields`` are the row keys the reviewer may edit as text. ``pictures``,
    when declared, is the row key holding the pictures shown under the row, which
    the reviewer cannot edit.
    """

    rows: str
    label: str
    context: str
    choice_key: str
    choices: tuple[str, ...]
    text_fields: tuple[str, ...] = ()
    pictures: str | None = None


_DECISION_FORM_KEYS: frozenset[str] = frozenset(
    {"rows", "label", "context", "choice", "text_fields", "pictures"}
)

# Only a web address may be opened by a client that shows the picture.
_PICTURE_URL = re.compile(r"https?://[^\s/]\S*", re.IGNORECASE)


def _require_non_empty_string(raw: dict, key: str, context: str) -> str:
    """Return the stripped string at ``raw[key]`` or raise OutputSchemaError."""
    value = raw.get(key)
    if not isinstance(value, str) or not value.strip():
        raise OutputSchemaError(
            f"{context}: 'decision_form.{key}' must be a non-empty string; got {value!r}"
        )
    return value.strip()


def _parse_unique_strings(value: object, name: str, context: str) -> tuple[str, ...]:
    """Return ``value`` as a tuple of unique non-empty strings or raise."""
    if not isinstance(value, list):
        raise OutputSchemaError(
            f"{context}: 'decision_form.{name}' must be a list of strings; "
            f"got {type(value).__name__}"
        )
    items: list[str] = []
    for element in value:
        if not isinstance(element, str) or not element.strip():
            raise OutputSchemaError(
                f"{context}: 'decision_form.{name}' entries must be non-empty strings; "
                f"got {element!r}"
            )
        items.append(element.strip())
    if len(set(items)) != len(items):
        raise OutputSchemaError(f"{context}: 'decision_form.{name}' entries must be unique")
    return tuple(items)


def parse_decision_form(raw: object, context: str) -> DecisionForm:
    """Parse a raw ``produces.decision_form`` block into a :class:`DecisionForm`.

    Args:
        raw: The raw block: ``{rows, label, context, choice: {key, choices},
            text_fields?, pictures?}``.
        context: Human-readable origin (e.g. ``node 'recipe'``) for errors.

    Raises:
        OutputSchemaError: On a non-mapping block, an unknown key, a missing or
            non-string ``rows``/``label``/``context``, a malformed ``choice``
            or ``text_fields``, a non-string ``pictures``, or a row key declared
            twice (label, context, choice key, text fields and pictures must be
            distinct).
    """
    if not isinstance(raw, dict):
        raise OutputSchemaError(
            f"{context}: 'decision_form' must be a mapping; got {type(raw).__name__}"
        )
    unknown = sorted(str(key) for key in raw if key not in _DECISION_FORM_KEYS)
    if unknown:
        raise OutputSchemaError(
            f"{context}: 'decision_form' has unknown key(s) {unknown}; "
            f"allowed: {sorted(_DECISION_FORM_KEYS)}"
        )
    rows = _require_non_empty_string(raw, "rows", context)
    label = _require_non_empty_string(raw, "label", context)
    row_context = _require_non_empty_string(raw, "context", context)

    choice = raw.get("choice")
    if not isinstance(choice, dict):
        raise OutputSchemaError(
            f"{context}: 'decision_form.choice' must be a mapping with 'key' and 'choices'"
        )
    unknown_choice = sorted(str(key) for key in choice if key not in {"key", "choices"})
    if unknown_choice:
        raise OutputSchemaError(
            f"{context}: 'decision_form.choice' has unknown key(s) {unknown_choice}"
        )
    choice_key = _require_non_empty_string(choice, "key", context)
    choices = _parse_unique_strings(choice.get("choices"), "choice.choices", context)
    if not choices:
        raise OutputSchemaError(
            f"{context}: 'decision_form.choice.choices' must be a non-empty list"
        )
    text_fields = (
        _parse_unique_strings(raw["text_fields"], "text_fields", context)
        if "text_fields" in raw
        else ()
    )

    pictures = _require_non_empty_string(raw, "pictures", context) if "pictures" in raw else None

    row_keys = [label, row_context, choice_key, *text_fields]
    if pictures is not None:
        row_keys.append(pictures)
    if len(set(row_keys)) != len(row_keys):
        raise OutputSchemaError(
            f"{context}: 'decision_form' label, context, choice key, text_fields "
            f"and pictures must name distinct row keys; got {row_keys}"
        )
    return DecisionForm(
        rows=rows,
        label=label,
        context=row_context,
        choice_key=choice_key,
        choices=choices,
        text_fields=text_fields,
        pictures=pictures,
    )


def decision_form_to_raw(form: DecisionForm) -> dict[str, object]:
    """Return the JSON-serialisable raw form of a parsed :class:`DecisionForm`.

    The inverse of :func:`parse_decision_form`; the review content block carries
    this shape so an add-on or the server rebuilds the same form.
    """
    raw: dict[str, object] = {
        "rows": form.rows,
        "label": form.label,
        "context": form.context,
        "choice": {"key": form.choice_key, "choices": list(form.choices)},
        "text_fields": list(form.text_fields),
    }
    if form.pictures is not None:
        raw["pictures"] = form.pictures
    return raw


def _form_failure(
    node_id: str, key: str, expected_type: str, observed_value: object, message: str
) -> OutputValidationError:
    return OutputValidationError(
        node_id=node_id,
        key=key,
        expected_type=expected_type,
        observed_value=observed_value,
        message=f"node '{node_id}': {message}",
    )


def validate_decision_form(form: DecisionForm, outputs: dict, node_id: str) -> None:
    """Validate the captured ``outputs`` against a declared decision form.

    The ``rows`` value must be a list of objects; each row needs a string label
    and context, a choice from the closed set and every declared text field as a
    string (possibly empty).

    Raises:
        OutputValidationError: On the first mismatch, with ``key`` set to the row
            path ``<rows>[<i>].<row key>`` (just ``<rows>`` when the value is not
            a list).
    """
    rows = outputs.get(form.rows)
    if not isinstance(rows, list):
        raise _form_failure(
            node_id,
            form.rows,
            "list",
            rows,
            f"output '{form.rows}' must be a list of decision rows; got {type(rows).__name__}",
        )
    for index, row in enumerate(rows):
        _validate_form_row(form, index, row, node_id)


def _validate_form_row(form: DecisionForm, index: int, row: object, node_id: str) -> None:
    """Validate one decision row; see :func:`validate_decision_form`."""
    path = f"{form.rows}[{index}]"
    if not isinstance(row, dict):
        raise _form_failure(
            node_id, path, "object", row, f"row {index} of '{form.rows}' must be an object"
        )
    for row_key in (form.label, form.context):
        if not isinstance(row.get(row_key), str):
            raise _form_failure(
                node_id,
                f"{path}.{row_key}",
                "string",
                row.get(row_key),
                f"row {index} key '{row_key}' must be a string",
            )
    choice_value = row.get(form.choice_key)
    if choice_value not in form.choices:
        raise _form_failure(
            node_id,
            f"{path}.{form.choice_key}",
            f"one of [{', '.join(form.choices)}]",
            choice_value,
            f"row {index} key '{form.choice_key}' must be one of "
            f"[{', '.join(form.choices)}]; got {choice_value!r}",
        )
    for text_field in form.text_fields:
        if not isinstance(row.get(text_field), str):
            raise _form_failure(
                node_id,
                f"{path}.{text_field}",
                "string",
                row.get(text_field),
                f"row {index} text field '{text_field}' must be a string",
            )
    if form.pictures is not None and form.pictures in row:
        _validate_row_pictures(form.pictures, index, row[form.pictures], path, node_id)


def _validate_row_pictures(
    pictures_key: str, index: int, pictures: object, path: str, node_id: str
) -> None:
    """Validate the pictures of one row: ``[{url, caption, description?}, ...]``.

    Every value is a string. ``url`` is an http(s) address, or empty for a picture
    that has none, which a client shows as one that cannot be shown.
    """
    pictures_path = f"{path}.{pictures_key}"
    if not isinstance(pictures, list):
        raise _form_failure(
            node_id,
            pictures_path,
            "list",
            pictures,
            f"row {index} key '{pictures_key}' must be a list of pictures",
        )
    for number, picture in enumerate(pictures):
        picture_path = f"{pictures_path}[{number}]"
        if not isinstance(picture, dict):
            raise _form_failure(
                node_id,
                picture_path,
                "object",
                picture,
                f"row {index} picture {number} of '{pictures_key}' must be an object",
            )
        values = {"description": "", **picture}
        for key in ("url", "caption", "description"):
            if not isinstance(values.get(key), str):
                raise _form_failure(
                    node_id,
                    f"{picture_path}.{key}",
                    "string",
                    values.get(key),
                    f"row {index} picture {number} key '{key}' must be a string",
                )
        if values["url"] and not _PICTURE_URL.fullmatch(values["url"]):
            raise _form_failure(
                node_id,
                f"{picture_path}.url",
                "http(s) address or empty",
                values["url"],
                f"row {index} picture {number} 'url' must be an http or https address, or empty",
            )


def validate_form_edit(
    form: DecisionForm, original_rows: list, edited_rows: list, node_id: str
) -> None:
    """Check an edit changes only the choice and text fields of the same rows.

    The row count must be unchanged and, per row, every key other than the
    choice key and the declared text fields must be identical (a key added or
    removed counts as a change), which also refuses reordering.

    Raises:
        OutputValidationError: With ``key`` ``<rows>`` for a count change and
            ``<rows>[<i>].<row key>`` for a disallowed changed key.
    """
    if len(original_rows) != len(edited_rows):
        raise _form_failure(
            node_id,
            form.rows,
            f"{len(original_rows)} rows",
            len(edited_rows),
            f"edit of '{form.rows}' must keep {len(original_rows)} rows; got {len(edited_rows)}",
        )
    editable = {form.choice_key, *form.text_fields}
    for index, (original, edited) in enumerate(zip(original_rows, edited_rows, strict=True)):
        original_row = original if isinstance(original, dict) else {}
        edited_row = edited if isinstance(edited, dict) else {}
        for row_key in [*original_row, *(key for key in edited_row if key not in original_row)]:
            if row_key in editable:
                continue
            if original_row.get(row_key, _MISSING) != edited_row.get(row_key, _MISSING):
                raise _form_failure(
                    node_id,
                    f"{form.rows}[{index}].{row_key}",
                    "unchanged",
                    edited_row.get(row_key),
                    f"edit must not change row {index} key '{row_key}'",
                )


_MISSING = object()


def types_compatible(producer_type: str, consumer_type: str) -> bool:
    """Return True when a value of ``producer_type`` may feed a ``consumer_type`` input.

    Used by startup cross-node type-compatibility validation (typed input
    contracts): for an edge whose producer output channel and consumer input
    key are both typed, this decides whether the wiring is accepted.

    The rule is a minimal subtyping relation, not a full variance lattice:

    - Identical types are always compatible (``string`` -> ``string``,
      ``object`` -> ``object``, ``list`` -> ``list``, ...). ``object`` and
      ``list`` are unconstrained beyond the type name itself -- any producer
      object/list is compatible with any consumer object/list input,
      regardless of internal shape (documented scope limit; nested shape
      validation is deferred).
    - ``enum`` is treated as a subtype of ``string``: an ``enum`` output is
      compatible with a ``string`` input (its captured value is always one of
      the declared string-comparable member values), but not vice versa -- a
      generic ``string`` input carries no guarantee of membership in any
      particular enum's value set.
    - Every other cross-type pairing is incompatible, including a container
      (``object``/``list``) feeding a scalar (``string``/``number``/
      ``boolean``/``enum``) or a scalar feeding a container.

    Args:
        producer_type: The upstream output channel's declared type.
        consumer_type: The downstream input key's declared type.

    Returns:
        True when the pairing is accepted; False when it should be rejected.
    """
    if producer_type == consumer_type:
        return True
    return producer_type == "enum" and consumer_type == "string"


def type_accepts_value(declared_type: str, value: object) -> bool:
    """Return True when ``value`` is consistent with ``declared_type``.

    ``boolean`` is checked before ``number`` because ``bool`` is a subclass of
    ``int`` in Python; a boolean must not satisfy a ``number`` declaration.
    ``enum`` accepts any scalar (string/number/boolean); enum membership is
    checked separately by the caller.

    Public because the type-acceptance rule is the same question a contract
    diff asks of a *declaration* rather than of a captured value: whether a
    retyped output key still admits the values the previous type permitted.
    Duplicating the rule there would let the two drift.
    """
    if declared_type == "string":
        return isinstance(value, str)
    if declared_type == "boolean":
        return isinstance(value, bool)
    if declared_type == "number":
        return isinstance(value, (int, float)) and not isinstance(value, bool)
    if declared_type == "object":
        return isinstance(value, dict)
    if declared_type == "list":
        return isinstance(value, list)
    if declared_type == "enum":
        return isinstance(value, (str, int, float, bool))
    return False


_JSON_COERCIBLE_TYPES = frozenset({"list", "object", "number", "boolean"})


def coerce_json_string_values(
    schema: dict[str, OutputField], captured: dict[str, object]
) -> dict[str, object]:
    """Return a copy of ``captured`` with JSON-string values decoded to native.

    An agent writes outputs through the MCP ``write_output`` tool, which cannot
    know the declared type and so may store a ``list``/``object``/``number``/
    ``boolean`` value as its JSON-string encoding. A ``str`` value for such a
    declared key is replaced by ``json.loads(value)`` only when the decoded
    result satisfies the declared type; otherwise the original string is kept
    so validation reports the value as originally written. ``string``/``enum``
    keys, undeclared keys and non-``str`` values pass through untouched. The
    input mapping is never mutated.
    """
    coerced: dict[str, object] = dict(captured)
    for key, value in captured.items():
        field_spec = schema.get(key)
        if (
            not isinstance(value, str)
            or field_spec is None
            or field_spec.type not in _JSON_COERCIBLE_TYPES
        ):
            continue
        try:
            decoded = json.loads(value)
        except (ValueError, RecursionError):
            continue
        if type_accepts_value(field_spec.type, decoded):
            coerced[key] = decoded
    return coerced


# REQ-PIPELINE-116: a final-message node ends its reply with one fenced
# ``json`` block mapping each declared key to its value. The closing fence must
# sit on its own line, so a value that merely contains three backticks inside a
# string does not end the block early.
_FINAL_MESSAGE_BLOCK = re.compile(
    r"^[ \t]*```json[ \t]*\r?\n(?P<body>.*?)\r?\n[ \t]*```[ \t]*$",
    re.DOTALL | re.MULTILINE,
)


def extract_final_message_outputs(message: str | None, node_id: str) -> dict[str, object]:
    """Return a final-message node's declared outputs from its final message.

    Takes the LAST fenced ``json`` block in ``message`` so leading reasoning
    text (or earlier illustrative blocks) never breaks extraction. The block
    must hold a JSON object. An explicit ``null`` value is dropped, identically
    to ``write_output``'s null rejection, so a required key carrying ``null``
    surfaces as missing and an optional one as absent. The returned map is the
    raw decoded object: the caller applies
    :func:`coerce_json_string_values` and :func:`validate_outputs`, so the node
    is validated exactly as a ``write_output`` node is.

    Raises:
        OutputValidationError: With key ``<payload>`` when the message carries
            no fenced ``json`` block, or the block is not a valid JSON object.
    """
    matches = list(_FINAL_MESSAGE_BLOCK.finditer(message or ""))
    if not matches:
        raise OutputValidationError(
            node_id=node_id,
            key="<payload>",
            expected_type="fenced json block",
            observed_value=message,
            message=(
                f"node '{node_id}': output_delivery is 'final_message' but its final "
                "message carries no fenced ```json block holding the declared outputs"
            ),
        )
    body = matches[-1].group("body")
    try:
        parsed = json.loads(body)
    except (ValueError, RecursionError) as exc:
        raise OutputValidationError(
            node_id=node_id,
            key="<payload>",
            expected_type="object",
            observed_value=body,
            message=(
                f"node '{node_id}': the final message's ```json block is not valid JSON: {exc}"
            ),
        ) from exc
    if not isinstance(parsed, dict):
        raise OutputValidationError(
            node_id=node_id,
            key="<payload>",
            expected_type="object",
            observed_value=parsed,
            message=(
                f"node '{node_id}': the final message's ```json block is a "
                f"{type(parsed).__name__}, not a JSON object"
            ),
        )
    return {key: value for key, value in parsed.items() if value is not None}


def render_final_message_block(outputs: dict[str, object]) -> str:
    """Render ``outputs`` as the fenced ``json`` block a final-message node emits."""
    return "```json\n" + json.dumps(outputs, indent=2) + "\n```"
