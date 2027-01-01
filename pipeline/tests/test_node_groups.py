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

"""Parsing, startup validation and schema of a node's ``group:`` and the ``groups:`` block."""

import dataclasses
import json
from pathlib import Path

import jsonschema
import pytest
import yaml

import tests._helpers as h
from artalized_pipeline.engine import (
    PipelineStartupError,
    load_pipeline_config,
    validate_pipeline_startup,
)
from artalized_pipeline.models import PipelineConfig
from artalized_pipeline.node_definition_hash import compute_definition_hash
from artalized_pipeline.platform_features import PIPELINE_SCHEMA_PATH, platform_features

_SCRIPT_NODE = {"type": "script", "command": "true"}


def _write(tmp_path: Path, nodes: dict, **pipeline_fields: object) -> Path:
    h.write_model_mapping(tmp_path)
    return h.write_pipeline(tmp_path, h.minimal_pipeline(nodes, **pipeline_fields))


def _startup(tmp_path: Path, nodes: dict, **pipeline_fields: object) -> PipelineConfig:
    return validate_pipeline_startup(tmp_path, _write(tmp_path, nodes, **pipeline_fields))


def _startup_error(tmp_path: Path, nodes: dict, **pipeline_fields: object) -> str:
    with pytest.raises(PipelineStartupError) as raised:
        _startup(tmp_path, nodes, **pipeline_fields)
    return str(raised.value)


def _write_prefab(tmp_path: Path, fields: dict) -> None:
    bundle = tmp_path / ".artalized" / "packs" / "mypack" / "nodes" / "build"
    bundle.mkdir(parents=True)
    (bundle / "node.yaml").write_text(yaml.dump(fields), encoding="utf-8")


class TestValidDeclarations:
    def test_names_are_trimmed_and_an_undeclared_parent_is_valid(self, tmp_path):
        config = _startup(
            tmp_path,
            {"compile": {**_SCRIPT_NODE, "group": " Build "}, "plain": _SCRIPT_NODE},
            groups={" Build ": {"parent": " Delivery "}},
        )

        assert {node.id: node.group for node in config.nodes} == {
            "compile": "Build",
            "plain": None,
        }
        assert config.groups == {"Build": "Delivery"}

    @pytest.mark.parametrize("entry", [None, {}])
    def test_an_entry_without_a_parent_declares_a_top_level_group(self, tmp_path, entry):
        config = _startup(tmp_path, {"step": _SCRIPT_NODE}, groups={"Build": entry})

        assert config.groups == {"Build": None}

    def test_a_structural_node_can_name_a_group(self, tmp_path):
        config = _startup(
            tmp_path, {"entry": {"type": "start", "run_lane": "main", "group": "Build"}}
        )

        assert config.nodes[0].group == "Build"

    def test_a_prefab_instance_keeps_or_overrides_the_prefab_group(self, tmp_path):
        _write_prefab(tmp_path, {**_SCRIPT_NODE, "group": "Prefab"})

        config = _startup(
            tmp_path,
            {
                "kept": {"prefab": "mypack:build"},
                "overridden": {"prefab": "mypack:build", "group": "Instance"},
            },
        )

        assert {node.id: node.group for node in config.nodes} == {
            "kept": "Prefab",
            "overridden": "Instance",
        }

    def test_groups_sharing_a_parent_form_no_cycle(self, tmp_path):
        groups = {"A": {"parent": "Top"}, "B": {"parent": "Top"}, "C": {"parent": "A"}}

        config = _startup(tmp_path, {"step": _SCRIPT_NODE}, groups=groups)

        assert config.groups == {"A": "Top", "B": "Top", "C": "A"}


class TestRefusedNames:
    @pytest.mark.parametrize("value", ["", "  ", None, 7, True, ["Build"]])
    def test_a_blank_or_non_string_node_group_names_the_node(self, tmp_path, value):
        message = _startup_error(tmp_path, {"compile": {**_SCRIPT_NODE, "group": value}})

        assert "node 'compile'" in message
        assert "'group' must be a non-empty string" in message

    @pytest.mark.parametrize("name", ["", "  ", 7])
    def test_a_blank_or_non_string_group_name_is_refused(self, tmp_path, name):
        message = _startup_error(tmp_path, {"step": _SCRIPT_NODE}, groups={name: {}})

        assert f"'groups' names must be non-empty strings; got {name!r}" in message

    @pytest.mark.parametrize("parent", ["", "  ", None, 7, ["Delivery"]])
    def test_a_blank_or_non_string_parent_names_the_group(self, tmp_path, parent):
        message = _startup_error(
            tmp_path, {"step": _SCRIPT_NODE}, groups={"Build": {"parent": parent}}
        )

        assert "group 'Build'" in message
        assert "'parent' must be a non-empty string" in message

    def test_an_unknown_key_names_the_group_and_the_key(self, tmp_path):
        message = _startup_error(
            tmp_path, {"step": _SCRIPT_NODE}, groups={"Build": {"parnet": "Delivery"}}
        )

        assert "group 'Build'" in message and "parnet" in message

    def test_two_names_equal_after_trimming_are_refused(self, tmp_path):
        message = _startup_error(
            tmp_path, {"step": _SCRIPT_NODE}, groups={"Build": {}, " Build ": {}}
        )

        assert "group 'Build'" in message and "more than once" in message

    @pytest.mark.parametrize("entry", ["Delivery", ["Delivery"]])
    def test_an_entry_that_is_no_mapping_names_the_group(self, tmp_path, entry):
        message = _startup_error(tmp_path, {"step": _SCRIPT_NODE}, groups={"Build": entry})

        assert "group 'Build'" in message and "must be a mapping" in message

    def test_a_block_that_is_no_mapping_is_refused(self, tmp_path):
        message = _startup_error(tmp_path, {"step": _SCRIPT_NODE}, groups=["Build"])

        assert "'groups' must be a mapping" in message


class TestParentCycles:
    def test_a_cycle_is_reported_once_with_its_groups_only(self, tmp_path):
        groups = {
            "Outside": {"parent": "A"},
            "A": {"parent": "B"},
            "B": {"parent": "A"},
        }

        message = _startup_error(tmp_path, {"step": _SCRIPT_NODE}, groups=groups)

        assert message.count("parent cycle") == 1
        assert "'A' -> 'B' -> 'A'" in message
        assert "Outside" not in message

    def test_a_self_parent_is_a_cycle(self, tmp_path):
        message = _startup_error(tmp_path, {"step": _SCRIPT_NODE}, groups={"A": {"parent": "A"}})

        assert "parent cycle" in message and "'A' -> 'A'" in message

    def test_separate_cycles_are_each_reported(self, tmp_path):
        groups = {
            "A": {"parent": "A"},
            "B": {"parent": "C"},
            "C": {"parent": "B"},
        }

        message = _startup_error(tmp_path, {"step": _SCRIPT_NODE}, groups=groups)

        assert message.count("parent cycle") == 2


def test_the_group_does_not_change_the_definition_hash(tmp_path):
    path = _write(tmp_path, {"step": _SCRIPT_NODE})
    node = load_pipeline_config(path).nodes[0]
    grouped = dataclasses.replace(node, group="Build")

    assert compute_definition_hash(grouped, None, {}, None) == compute_definition_hash(
        node, None, {}, None
    )


class TestSchema:
    def test_node_group_is_a_platform_feature(self):
        assert "node.group" in platform_features()

    @pytest.mark.parametrize(
        ("group", "groups", "is_valid"),
        [
            ("Build", {"Build": {"parent": "Delivery"}, "Delivery": None, "Other": {}}, True),
            ("", {}, False),
            ("Build", {"": {}}, False),
            ("Build", {"Build": {"parent": ""}}, False),
            ("Build", {"Build": {"parent": None}}, False),
            ("Build", {"Build": {"parnet": "Delivery"}}, False),
        ],
    )
    def test_the_schema_accepts_what_the_engine_accepts(self, group, groups, is_valid):
        schema = json.loads(PIPELINE_SCHEMA_PATH.read_text(encoding="utf-8"))
        document = h.minimal_pipeline({"step": {**_SCRIPT_NODE, "group": group}}, groups=groups)

        assert jsonschema.Draft7Validator(schema).is_valid(document) is is_valid
