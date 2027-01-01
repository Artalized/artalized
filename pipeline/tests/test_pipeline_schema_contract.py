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

"""The pipeline JSON schema is a public contract: it must not drift from the engine.

The schema is one of Artalized's stable public surfaces -- add-on clients and
third-party pack authors validate against it without running the engine. That
makes a schema narrower than the engine a real defect and not a cosmetic one:
the engine happily starts a pipeline that every external consumer rejects.

This module is the backstop for three drift modes that all shipped at once:

* a node field implemented in ``models.py``/``engine.py`` but never added to the
  schema, whose node object is ``additionalProperties: false`` (``command:``);
* an allowlist duplicated as a schema ``enum`` and as an engine constant, which
  then disagree (``capabilities.executables`` vs ``NODE_EXECUTABLE_ALLOWLIST``);
* an expression namespace the resolver accepts but the schema's pattern omits
  (``${config.*}``, against ``engine._VALID_SCOPES``).

The load-bearing test is :func:`test_every_shipped_pipeline_validates`. The
narrower ones name the specific contracts so a failure points at the cause
rather than at a pipeline that happens to exercise it.
"""

import json
from pathlib import Path

import jsonschema
import pytest
import yaml

from artalized_pipeline.engine import _VALID_SCOPES
from artalized_pipeline.models import NodeType
from artalized_pipeline.node_capabilities import (
    NODE_CREDENTIAL_ALLOWLIST,
    NODE_EXECUTABLE_ALLOWLIST,
)

_REPO_ROOT = Path(__file__).resolve().parents[2]

#: Every authored copy of the schema. The engine ships one inside its package
#: templates, the repository root and the pipeline package each carry a
#: deployed copy, and the Flutter client bundles its own asset. They are
#: hand-maintained duplicates, so they are asserted byte-identical rather
#: than trusted.
_SCHEMA_COPIES = (
    _REPO_ROOT / ".artalized" / "schemas" / "pipeline.schema.json",
    _REPO_ROOT
    / "pipeline"
    / "artalized_pipeline"
    / "templates"
    / "artalized"
    / "schemas"
    / "pipeline.schema.json",
    _REPO_ROOT / "pipeline" / ".artalized" / "schemas" / "pipeline.schema.json",
)

_CANONICAL_SCHEMA = _SCHEMA_COPIES[1]


def _schema() -> dict:
    return json.loads(_CANONICAL_SCHEMA.read_text(encoding="utf-8"))


def _node_properties() -> dict:
    return _schema()["definitions"]["node"]["properties"]


#: Demo targets for the editor fix helper (REQ-UI-104) that are schema-invalid on
#: purpose: they are the editor error the helper is handed. They are never
#: registered with the server, and `test_deliberately_invalid_demo_pipelines_stay_invalid`
#: keeps the exemption honest.
_DELIBERATELY_INVALID_DEMO_PIPELINES = frozenset(
    {"fix-helper-schema-example.yaml", "fix-helper-nonclearing-example.yaml"}
)


def _shipped_pipelines() -> list[Path]:
    """Every pipeline YAML this repository ships, excluding non-pipeline YAML.

    ``tests/`` and ``mock-workflows/`` hold scripted mock-workflow scenarios
    (``name``/``steps``/``agent``), ``nodes/`` holds node bundles, and
    ``*.binding.yaml`` holds binding profiles -- none is a pipeline document
    and none is governed by this schema.
    """
    found: list[Path] = []
    for root in (_REPO_ROOT / "packs", _REPO_ROOT / "demo" / "pipelines"):
        for path in sorted(root.rglob("*.yaml")):
            parts = path.parts
            if "tests" in parts or "nodes" in parts or "mock-workflows" in parts:
                continue
            if path.name.endswith(".binding.yaml"):
                continue
            if path.name in _DELIBERATELY_INVALID_DEMO_PIPELINES:
                continue
            try:
                doc = yaml.safe_load(path.read_text(encoding="utf-8"))
            except yaml.YAMLError as exc:
                # Dropping it would silently shrink the sweep by exactly the
                # pipeline most in need of checking: one no external consumer
                # can parse at all.
                raise AssertionError(
                    f"{path.relative_to(_REPO_ROOT)} is not parseable YAML and so "
                    f"cannot be checked against the public schema: {exc}"
                ) from exc
            if isinstance(doc, dict) and "pipeline" in doc:
                found.append(path)
    return found


def test_every_authored_schema_copy_is_byte_identical() -> None:
    """The four copies are hand-maintained; a partial edit is the usual drift."""
    missing = [p for p in _SCHEMA_COPIES if not p.is_file()]
    assert not missing, f"schema copy missing: {missing}"
    payloads = {path: path.read_bytes() for path in _SCHEMA_COPIES}
    distinct = set(payloads.values())
    assert len(distinct) == 1, (
        "authored pipeline.schema.json copies have drifted; every copy must be "
        "updated in the same change:\n"
        + "\n".join(f"  {p.relative_to(_REPO_ROOT)}: {len(b)} bytes" for p, b in payloads.items())
    )


def test_executables_enum_matches_the_engine_allowlist() -> None:
    """One concern, one source of truth: the enum branch mirrors NODE_EXECUTABLE_ALLOWLIST.

    The schema also admits any well-formed name through a second branch; membership of such a
    name is checked at load against the generating extension that declares it.
    """
    branches = _node_properties()["capabilities"]["properties"]["executables"]["items"]["anyOf"]
    enum = next(branch["enum"] for branch in branches if "enum" in branch)
    assert sorted(enum) == sorted(NODE_EXECUTABLE_ALLOWLIST), (
        "capabilities.executables enum and NODE_EXECUTABLE_ALLOWLIST disagree; a node "
        "declaring a name in one and not the other passes one validator and fails the "
        f"other (schema={sorted(enum)}, engine={sorted(NODE_EXECUTABLE_ALLOWLIST)})"
    )


def test_credentials_enum_matches_the_engine_allowlist() -> None:
    """The sibling allowlist, asserted for the same reason before it drifts too."""
    enum = _node_properties()["capabilities"]["properties"]["credentials"]["items"]["enum"]
    assert sorted(enum) == sorted(NODE_CREDENTIAL_ALLOWLIST), (
        "capabilities.credentials enum and NODE_CREDENTIAL_ALLOWLIST disagree "
        f"(schema={sorted(enum)}, engine={sorted(NODE_CREDENTIAL_ALLOWLIST)})"
    )


def test_node_type_enum_matches_the_engine_node_types() -> None:
    """The schema lists every engine node type, and a removed type is in neither."""
    schema_types = set(_node_properties()["type"]["enum"])
    assert schema_types == {node_type.value for node_type in NodeType}
    assert "agent_router" in schema_types
    assert "logic" not in schema_types


def test_command_is_a_declarable_node_field() -> None:
    """`command:` is implemented in models/engine; the node object is closed."""
    properties = _node_properties()
    assert "command" in properties, (
        "'command' is accepted by models.ScriptNode/engine._parse_node but absent from "
        "the node schema, whose node object sets additionalProperties: false -- every "
        "pipeline using it fails public-contract validation while the engine runs it"
    )


#: One representative input-map expression per engine scope. ``nodes`` is the
#: only two-segment form (``<id>.<channel>``); the rest take a single key.
_SCOPE_PROBES = {
    "nodes": "${nodes.begin.output}",
    "pipeline": "${pipeline.probe}",
    "item": "${item.probe}",
    "config": "${config.probe}",
}


def test_every_engine_scope_has_a_probe() -> None:
    """A scope added to the engine without a probe here would go unchecked."""
    assert set(_SCOPE_PROBES) == set(_VALID_SCOPES), (
        "engine._VALID_SCOPES and _SCOPE_PROBES disagree; add a representative "
        f"expression for every scope (engine={sorted(_VALID_SCOPES)}, "
        f"probes={sorted(_SCOPE_PROBES)})"
    )


@pytest.mark.parametrize("scope", sorted(_SCOPE_PROBES))
def test_every_engine_expression_scope_is_accepted_in_an_input_map(scope: str) -> None:
    """The schema's input-value pattern must admit every scope the resolver does.

    ``${config.*}`` was implemented in the resolver and used by twelve shipped
    pipelines while the schema pattern still listed only three namespaces.
    """
    schema = _schema()
    validator = jsonschema.Draft7Validator(schema)
    expression = _SCOPE_PROBES[scope]
    doc = {
        "pipeline": {
            "id": "scope-probe",
            "nodes": {
                "begin": {"type": "start"},
                "act": {
                    "type": "script",
                    "script": "true",
                    "input": {"probe": expression},
                },
            },
        }
    }
    errors = [e for e in validator.iter_errors(doc) if "input" in list(e.path)]
    assert not errors, (
        f"schema rejects '{expression}' in an input_map although engine._VALID_SCOPES "
        f"accepts the '{scope}' scope: {errors[0].message if errors else ''}"
    )


def _input_map_errors(value: object) -> list[str]:
    doc = {
        "pipeline": {
            "id": "literal-probe",
            "nodes": {
                "begin": {"type": "start"},
                "act": {"type": "script", "script": "true", "input": {"probe": value}},
            },
        }
    }
    validator = jsonschema.Draft7Validator(_schema())
    return [e.message for e in validator.iter_errors(doc) if "input" in list(e.path)]


@pytest.mark.parametrize(
    "value",
    [
        "callee turn, resuming the caller's handed-down session",
        "prefix ${nodes.begin.output} suffix",
        "$5 is not a template",
        7,
        True,
    ],
    ids=["literal-string", "embedded-expression", "bare-dollar", "number", "boolean"],
)
def test_a_literal_input_value_is_accepted(value: object) -> None:
    """The engine resolves an input value that is not a bare expression as a literal
    (REQ-PIPELINE-028 AC-007), embedding any ``${...}`` it contains; the schema
    rejected every such value, so a pipeline the engine ran failed its public contract
    (REQ-PIPELINE-079's callee pipelines were the first shipped ones to do so).
    """
    assert not _input_map_errors(value), _input_map_errors(value)


@pytest.mark.parametrize(
    "value",
    ["${bogus.probe}", "${nodes.begin}", "text ${what.ever} more"],
    ids=["unknown-scope", "node-without-channel", "embedded-unknown-scope"],
)
def test_an_unknown_expression_scope_is_still_rejected(value: str) -> None:
    """Admitting literals must not admit malformed expressions: every ``${...}`` in a
    value, bare or embedded, still has to name one of the engine's scopes."""
    assert _input_map_errors(value)


def test_shipped_pipelines_were_discovered() -> None:
    """Guard the guard: a shrunken sweep would make the next test vacuous.

    The floor sits just under the real count (110 at the time of writing)
    rather than at a token value: a floor of 50 would still pass after losing
    the whole `demo/pipelines` root plus 38 pack pipelines.
    """
    discovered = _shipped_pipelines()
    assert len(discovered) > 100, f"only {len(discovered)} pipelines discovered"
    roots = {"packs", "demo"}
    covered = {p.relative_to(_REPO_ROOT).parts[0] for p in discovered}
    assert roots <= covered, f"a whole pipeline root vanished from the sweep: {covered}"


@pytest.mark.parametrize(
    "pipeline_path", _shipped_pipelines(), ids=lambda p: str(p.relative_to(_REPO_ROOT))
)
def test_every_shipped_pipeline_validates(pipeline_path: Path) -> None:
    """No pipeline this repository ships may fail its own public schema.

    This is the backstop the three narrower tests above feed into: any future
    field, enum value or namespace the engine gains and the schema does not
    fails here the moment a shipped pipeline uses it.
    """
    validator = jsonschema.Draft7Validator(_schema())
    doc = yaml.safe_load(pipeline_path.read_text(encoding="utf-8"))
    errors = sorted(validator.iter_errors(doc), key=lambda e: list(e.path))
    assert not errors, (
        f"{pipeline_path.relative_to(_REPO_ROOT)} fails the public pipeline schema at "
        f"{list(errors[0].path)}: {errors[0].message}"
    )


@pytest.mark.parametrize("file_name", sorted(_DELIBERATELY_INVALID_DEMO_PIPELINES))
def test_deliberately_invalid_demo_pipelines_stay_invalid(file_name: str) -> None:
    """The exemption above is only valid while the file really is schema-invalid."""
    document = yaml.safe_load(
        (_REPO_ROOT / "demo" / "pipelines" / file_name).read_text(encoding="utf-8")
    )
    validator = jsonschema.Draft7Validator(_schema())
    assert list(validator.iter_errors(document)), (
        f"{file_name} no longer fails the schema; drop the exemption"
    )
