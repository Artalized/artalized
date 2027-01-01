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

"""One start derivation reads each pipeline file once and still refuses what it refused.

Deriving the entry plan of a start validated every called pipeline's subtree again for each
caller. The memo of a derivation (`startup_memo_scope`) reads and validates each callee once;
it never outlives the derivation, and a configuration error still refuses the start.
"""

import json
import os
from collections import Counter
from pathlib import Path

import pytest
import yaml

import tests._helpers as h
from artalized_pipeline import engine, entry_plan_validator
from artalized_pipeline.engine import PipelineStartupError, validate_pipeline_startup
from artalized_pipeline.entry_plan import EntryPlan
from artalized_pipeline.entry_plan_adapter import PROBE_ALWAYS, build_entry_plan
from artalized_pipeline.entry_plan_validator import load_callee_config, validate_entry_plan
from artalized_pipeline.startup_memo import startup_memo_scope

_CALLS = 3


def _undecided_probe() -> str:
    document = {"schema_version": 1, "nodes": {}, "contradictions": []}
    return f"cat <<'JSON'\n{json.dumps(document)}\nJSON\n"


@pytest.fixture
def workspace(tmp_path, monkeypatch) -> Path:
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    (tmp_path / "home").mkdir()
    root = tmp_path / "workspace"
    root.mkdir()
    h.write_model_mapping(root)
    return root


def _write_callee(workspace: Path, script: str = "echo child", **node_fields: object) -> Path:
    pipelines = workspace / ".artalized" / "pipelines"
    pipelines.mkdir(parents=True, exist_ok=True)
    path = pipelines / "child.yaml"
    document = {
        "pipeline": {
            "id": "child",
            "nodes": {"only": {"type": "script", "script": script, **node_fields}},
            "state_probe": {"script": _undecided_probe()},
        }
    }
    path.write_text(yaml.dump(document))
    return path


def _write_parent(workspace: Path) -> Path:
    calls = {f"call_{index}": {"type": "pipeline", "pipeline": "child"} for index in range(_CALLS)}
    config = h.minimal_pipeline(calls)
    config["pipeline"]["state_probe"] = {"script": _undecided_probe()}
    return h.write_pipeline(workspace, config)


@pytest.fixture
def parses(monkeypatch) -> Counter:
    """How many times each pipeline file is parsed."""
    counts: Counter = Counter()
    original = engine._parse_pipeline_config

    def counting(pipeline_path, workspace_root, *, defer_overlay):
        counts[pipeline_path.name] += 1
        return original(pipeline_path, workspace_root, defer_overlay=defer_overlay)

    monkeypatch.setattr(engine, "_parse_pipeline_config", counting)
    return counts


@pytest.fixture
def callee_validations(monkeypatch) -> list[Path]:
    """The pipeline files `load_callee_config` validated, in order."""
    validated: list[Path] = []
    original = entry_plan_validator.validate_pipeline_startup

    def recording(workspace_root, pipeline_path, *args, **kwargs):
        validated.append(pipeline_path)
        return original(workspace_root, pipeline_path, *args, **kwargs)

    monkeypatch.setattr(entry_plan_validator, "validate_pipeline_startup", recording)
    return validated


def _entering_every_call() -> EntryPlan:
    """A caller's plan that starts inside each of the called pipelines."""
    return EntryPlan(entry_nodes=tuple(f"call_{index}/only" for index in range(_CALLS)))


def _derive(workspace: Path, parent: Path):
    return build_entry_plan(
        caller_plan=_entering_every_call(),
        workspace_root=workspace,
        pipeline_path=parent,
        exec_root=workspace,
        inputs={},
        invocation_context=None,
        probe_mode=PROBE_ALWAYS,
        probe_timeout_seconds=20,
    )


class TestACalleeReferencedSeveralTimes:
    def test_a_derivation_parses_it_once(self, workspace, parses):
        _write_callee(workspace)
        parent = _write_parent(workspace)

        _derive(workspace, parent)

        assert parses["child.yaml"] == 1
        assert parses["pipeline.yaml"] == 1

    def test_a_derivation_validates_it_once_for_all_its_call_nodes(
        self, workspace, callee_validations
    ):
        _write_callee(workspace)
        parent = _write_parent(workspace)

        _derive(workspace, parent)

        assert len(callee_validations) == 1

    def test_without_a_derivation_every_validation_parses_it_again(self, workspace, parses):
        _write_callee(workspace)
        parent = _write_parent(workspace)

        validate_pipeline_startup(workspace, parent)

        assert parses["child.yaml"] >= _CALLS

    def test_each_call_node_validates_it_once_per_derivation(
        self, workspace, parses, callee_validations
    ):
        _write_callee(workspace)
        parent = _write_parent(workspace)
        config = validate_pipeline_startup(workspace, parent)
        call_nodes = [node for node in config.nodes if node.id.startswith("call_")]

        with startup_memo_scope():
            callees = [load_callee_config(workspace, config, node) for node in call_nodes]

        assert len(callees) == _CALLS
        assert len(callee_validations) == 1

    def test_a_config_handed_out_is_private_to_its_caller(self, workspace):
        _write_callee(workspace)
        parent = _write_parent(workspace)
        config = validate_pipeline_startup(workspace, parent)
        first_node, second_node = config.nodes[0], config.nodes[1]

        with startup_memo_scope():
            first = load_callee_config(workspace, config, first_node)
            first.binding_profile = "mutated"
            first.parallel_levels.clear()
            first.nodes.clear()
            second = load_callee_config(workspace, config, second_node)

        assert second is not first
        assert second.binding_profile == config.binding_profile
        assert second.nodes and second.parallel_levels


class TestAConfigurationErrorInACallee:
    def _break_callee(self, workspace: Path) -> None:
        _write_callee(workspace, input={"value": "${nodes.missing.output}"})

    def test_still_refuses_the_start(self, workspace):
        self._break_callee(workspace)
        parent = _write_parent(workspace)
        config = validate_pipeline_startup(workspace, parent)

        with pytest.raises(PipelineStartupError) as outside:
            validate_entry_plan(config, _entering_every_call(), workspace_root=workspace)
        with pytest.raises(PipelineStartupError) as inside:
            _derive(workspace, parent)

        assert str(inside.value) == str(outside.value)
        assert "missing" in str(inside.value)

    def test_is_raised_again_by_every_caller_of_the_callee(self, workspace):
        self._break_callee(workspace)
        parent = _write_parent(workspace)
        parent_config = validate_pipeline_startup(workspace, parent)
        nodes = [node for node in parent_config.nodes if node.id.startswith("call_")]

        with startup_memo_scope():
            for node in nodes:
                with pytest.raises(PipelineStartupError):
                    load_callee_config(workspace, parent_config, node)


class TestAFileThatChanges:
    def test_is_read_again_by_the_next_derivation(self, workspace, parses):
        callee = _write_callee(workspace)
        parent = _write_parent(workspace)
        _derive(workspace, parent)

        callee.write_text(callee.read_text().replace("echo child", "echo changed"))
        _derive(workspace, parent)

        assert parses["child.yaml"] == 2

    def test_is_read_again_inside_a_derivation_when_its_version_changes(self, workspace, parses):
        callee = _write_callee(workspace)
        parent = _write_parent(workspace)
        config = validate_pipeline_startup(workspace, parent)
        node = config.nodes[0]
        parses.clear()

        with startup_memo_scope():
            first = load_callee_config(workspace, config, node)
            stat = callee.stat()
            callee.write_text(callee.read_text().replace("echo child", "echo changed"))
            os.utime(callee, ns=(stat.st_atime_ns, stat.st_mtime_ns + 1_000_000))
            second = load_callee_config(workspace, config, node)

        assert parses["child.yaml"] == 2
        assert first.nodes[0].script == "echo child"
        assert second.nodes[0].script == "echo changed"
