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

"""Tests for the pack `line_of_work` declaration validator."""

import json
from pathlib import Path

import pytest

from artalized_pipeline.deploy import PackLineOfWorkError, deploy_pack_from_source
from artalized_pipeline.pack_line_of_work import (
    LineOfWorkDeclarationError,
    parse_line_of_work,
    validate_pack_line_of_work,
)

SHIPPED = {"breakdown", "implement", "review"}


def _declaration(**overrides) -> dict:
    base = {
        "key": {"from": "input", "name": "requirement", "pattern": r"^(REQ-[A-Z]+-\d+)"},
        "stages": [
            {"name": "plan", "pipelines": ["breakdown"]},
            {"name": "build", "pipelines": ["implement"]},
            {"name": "test-and-review", "pipelines": ["review"]},
        ],
    }
    base.update(overrides)
    return base


def _parse(declaration: dict):
    return parse_line_of_work({"line_of_work": declaration}, SHIPPED)


def test_absent_declaration_is_none():
    assert parse_line_of_work({"name": "x"}, SHIPPED) is None


def test_valid_declaration_with_overrides_and_input_edges():
    parsed = _parse(
        _declaration(
            key_overrides={"review": {"from": "context", "name": "branch"}},
            edges={"from": "input", "name": "depends_on"},
        )
    )
    assert [stage.name for stage in parsed.stages] == ["plan", "build", "test-and-review"]
    assert parsed.key_for_pipeline("review").name == "branch"
    assert parsed.key_for_pipeline("implement").name == "requirement"
    assert parsed.stage_for_pipeline("review") == "test-and-review"
    assert parsed.edges.name == "depends_on"


def test_valid_workspace_file_edges():
    parsed = _parse(
        _declaration(
            edges={"from": "workspace_file", "path": "reqs/{key}.md", "field": "depends_on"}
        )
    )
    assert parsed.edges.path == "reqs/{key}.md"


def _with(**changes):
    return _declaration(**changes)


MALFORMED = [
    ("line_of_work.key.from", _with(key={"from": "env", "name": "x"})),
    ("line_of_work.key.name", _with(key={"from": "context", "name": "home"})),
    ("line_of_work.key.name", _with(key={"from": "input", "name": ""})),
    ("line_of_work.key.pattern", _with(key={"from": "input", "name": "x", "pattern": "("})),
    ("line_of_work.key.pattern", _with(key={"from": "input", "name": "x", "pattern": "abc"})),
    ("line_of_work.stages", _with(stages=[])),
    (
        "line_of_work.stages[1].name",
        _with(
            stages=[
                {"name": "a", "pipelines": ["breakdown"]},
                {"name": "a", "pipelines": ["review"]},
            ]
        ),
    ),
    (
        "line_of_work.stages[1].pipelines[0]",
        _with(
            stages=[{"name": "a", "pipelines": ["review"]}, {"name": "b", "pipelines": ["review"]}]
        ),
    ),
    (
        "line_of_work.stages[0].pipelines[0]",
        _with(stages=[{"name": "a", "pipelines": ["ghost"]}]),
    ),
    (
        "line_of_work.key_overrides.ghost",
        _with(key_overrides={"ghost": {"from": "input", "name": "x"}}),
    ),
    ("line_of_work.edges.from", _with(edges={"from": "magic"})),
    (
        "line_of_work.edges.path",
        _with(edges={"from": "workspace_file", "path": "reqs/x.md", "field": "f"}),
    ),
    (
        "line_of_work.edges.path",
        _with(edges={"from": "workspace_file", "path": "/etc/{key}", "field": "f"}),
    ),
    (
        "line_of_work.edges.path",
        _with(edges={"from": "workspace_file", "path": "../{key}", "field": "f"}),
    ),
]


@pytest.mark.parametrize("field_path, declaration", MALFORMED)
def test_malformed_declaration_names_field_path(field_path, declaration):
    with pytest.raises(LineOfWorkDeclarationError) as raised:
        _parse(declaration)
    assert field_path in str(raised.value)


def test_missing_key_is_refused():
    declaration = _declaration()
    del declaration["key"]
    with pytest.raises(LineOfWorkDeclarationError, match="line_of_work.key"):
        _parse(declaration)


def _write_pack(pack_dir: Path, declaration: dict | None) -> None:
    (pack_dir / "pipelines").mkdir(parents=True)
    for pipeline_id in SHIPPED:
        (pack_dir / "pipelines" / f"{pipeline_id}.yaml").write_text("name: x\n")
    (pack_dir / "pipelines" / "breakdown.config.json").write_text("{}")
    manifest = {"name": "lowpack", "version": "1.0.0", "supported_artalized_version": ">=0.0.0"}
    if declaration is not None:
        manifest["line_of_work"] = declaration
    (pack_dir / "manifest.json").write_text(json.dumps(manifest))


def test_validate_pack_reads_manifest_and_pipeline_stems(tmp_path):
    _write_pack(tmp_path / "pack", _declaration())
    assert validate_pack_line_of_work(tmp_path / "pack", "lowpack").key.name == "requirement"


def test_validate_pack_without_declaration_is_none(tmp_path):
    _write_pack(tmp_path / "pack", None)
    assert validate_pack_line_of_work(tmp_path / "pack", "lowpack") is None


def test_deploy_refuses_malformed_declaration_and_writes_nothing(tmp_path):
    source = tmp_path / "pack"
    _write_pack(source, _declaration(stages=[{"name": "a", "pipelines": ["ghost"]}]))
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    with pytest.raises(PackLineOfWorkError, match="line_of_work.stages"):
        deploy_pack_from_source(source, "lowpack", workspace)
    assert not (workspace / ".artalized" / "packs-fetched" / "lowpack").exists()
