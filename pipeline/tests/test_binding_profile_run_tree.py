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

"""REQ-BUG-030: one run has one binding profile, applied to every pipeline it reaches.

The profile is resolved once for the top-level pipeline (explicit option, else the
pipeline's declared profile, else ``default``). Every ``pipeline`` node at any depth
and the nested watchdog repair pipeline resolve their contracts on that profile; a
pipeline's own declared ``binding_profile`` applies only when it is the top-level
pipeline of the run. A called pipeline that ships profiles and lacks the resolved
one is refused at startup, naming the pipeline, the profile and what it offers.
"""

import json
from pathlib import Path

import pytest
import yaml

import tests._helpers as h
from artalized_pipeline import engine
from artalized_pipeline.engine import (
    PipelineStartupError,
    run_pipeline,
    validate_pipeline_startup,
)
from artalized_pipeline.identity import RunStatus
from artalized_pipeline.runner import (
    NodeExecutionError,
    ScriptedFixture,
    clear_scripted_fixture,
    register_scripted_fixture,
)
from artalized_pipeline.watchdog_repair import REPAIR_INPUT_NAMES

PIPELINE_ID = "test-pipeline"
PACK = "example-pack"


def _external(label: str = "param") -> dict:
    return {"type": "text", "label": label, "source": "external"}


def _write_callee(workspace: Path, name: str, body: dict) -> Path:
    pipelines = workspace / ".artalized" / "pipelines"
    pipelines.mkdir(parents=True, exist_ok=True)
    path = pipelines / f"{name}.yaml"
    path.write_text(yaml.dump({"pipeline": {"id": name, **body}}))
    return path


def _agent_callee_body(**extra) -> dict:
    return {
        "inputs": {"artifact": _external("Artifact")},
        "outputs": {"summary": "${nodes.brain.summary}"},
        "nodes": {
            "brain": {
                "type": "agent",
                "prompt": "Summarise the artifact.",
                "input": {"artifact": "${pipeline.artifact}"},
                "outputs": {"summary": {"type": "string"}},
            }
        },
        **extra,
    }


def _caller_of(workspace: Path, callee: str, **pipeline_extra) -> Path:
    return h.write_pipeline(
        workspace,
        h.minimal_pipeline(
            {
                "begin": {"type": "start", "run_lane": "main"},
                "sub": {
                    "type": "pipeline",
                    "pipeline": callee,
                    "input": {"upstream_output": "${nodes.begin.output}"},
                    "inputs": {"artifact": "release-notes"},
                },
            },
            **pipeline_extra,
        ),
    )


class _StartupSpy:
    """Record the binding profile every (nested) startup validation resolved."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch):
        self.resolved: dict[str, str] = {}
        original = engine.validate_pipeline_startup

        def spy(*args, **kwargs):
            config = original(*args, **kwargs)
            self.resolved[config.id] = config.binding_profile
            return config

        monkeypatch.setattr(engine, "validate_pipeline_startup", spy)


def _start_run(workspace: Path):
    store = h.make_store(workspace)
    h.register(store, PIPELINE_ID)
    identity_store = h.make_identity_store(workspace)
    branch = identity_store.get_or_create_branch(PIPELINE_ID, "main")
    run = identity_store.create_run(
        pipeline_id=PIPELINE_ID,
        branch_id=branch["id"],
        trigger_source="api",
        dag_snapshot_id="snap-test",
    )
    identity_store.transition_run(run["id"], RunStatus.RUNNING)
    return store, identity_store, run["id"]


def _run_scripted(workspace: Path, pipeline_path: Path, fixtures: dict, binding_profile=None):
    store, identity_store, run_id = _start_run(workspace)
    for fixture_pipeline_id, fixture in fixtures.items():
        register_scripted_fixture(fixture_pipeline_id, fixture)
    try:
        run_pipeline(
            PIPELINE_ID,
            pipeline_path,
            workspace,
            store,
            run_id=run_id,
            identity_store=identity_store,
            hitl_db_path=workspace / "state.db",
            binding_profile=binding_profile,
        )
    finally:
        for fixture_pipeline_id in fixtures:
            clear_scripted_fixture(fixture_pipeline_id)
    return store, identity_store, run_id


class TestCalleeRunsOnTheRunsProfile:
    """AC-001: a callee never falls back to the profile it declares for itself."""

    def test_caller_on_default_runs_a_mock_declaring_callee_on_default(self, tmp_path):
        h.write_model_mapping(tmp_path)
        h.write_binding(tmp_path, "target", "default", {}, ai_tool="scripted")
        _write_callee(tmp_path, "target", _agent_callee_body(binding_profile="mock"))
        pipeline_path = _caller_of(tmp_path, "target")

        store, identity_store, run_id = _run_scripted(
            tmp_path,
            pipeline_path,
            {
                f"{PIPELINE_ID}/sub": ScriptedFixture(
                    agent_outputs={"brain": json.dumps({"summary": "ON-DEFAULT"})}
                )
            },
        )

        statuses = {nr["node_id"]: nr["status"] for nr in identity_store.list_node_runs(run_id)}
        assert statuses["brain"] == "completed"
        assert store.get_variable(run_id, "nodes.sub.output", "summary") == "ON-DEFAULT"

    def test_the_nested_run_resolves_the_callers_profile_not_its_declared_one(
        self, tmp_path, monkeypatch
    ):
        h.write_model_mapping(tmp_path)
        h.write_binding(tmp_path, "target", "default", {}, ai_tool="scripted")
        _write_callee(tmp_path, "target", _agent_callee_body(binding_profile="mock"))
        pipeline_path = _caller_of(tmp_path, "target")
        spy = _StartupSpy(monkeypatch)

        _run_scripted(
            tmp_path,
            pipeline_path,
            {
                f"{PIPELINE_ID}/sub": ScriptedFixture(
                    agent_outputs={"brain": json.dumps({"summary": "x"})}
                )
            },
        )

        assert spy.resolved["target"] == "default"
        assert spy.resolved[PIPELINE_ID] == "default"

    def test_the_profile_holds_at_two_nesting_depths(self, tmp_path, monkeypatch):
        h.write_model_mapping(tmp_path)
        h.write_binding(tmp_path, "deep", "default", {}, ai_tool="scripted")
        _write_callee(tmp_path, "deep", _agent_callee_body(binding_profile="mock"))
        _write_callee(
            tmp_path,
            "middle",
            {
                "binding_profile": "mock",
                "inputs": {"artifact": _external("Artifact")},
                "outputs": {"summary": "${nodes.deeper.summary}"},
                "nodes": {
                    "deeper": {
                        "type": "pipeline",
                        "pipeline": "deep",
                        "inputs": {"artifact": "${pipeline.artifact}"},
                    }
                },
            },
        )
        pipeline_path = _caller_of(tmp_path, "middle")
        spy = _StartupSpy(monkeypatch)

        _run_scripted(
            tmp_path,
            pipeline_path,
            {
                f"{PIPELINE_ID}/sub/deeper": ScriptedFixture(
                    agent_outputs={"brain": json.dumps({"summary": "x"})}
                )
            },
        )

        assert spy.resolved["middle"] == "default"
        assert spy.resolved["deep"] == "default"

    def test_a_caller_launched_with_mock_runs_its_callees_on_mock(self, tmp_path, monkeypatch):
        h.write_model_mapping(tmp_path)
        h.write_binding(tmp_path, "target", "default", {}, ai_tool="scripted")
        h.write_binding(tmp_path, "target", "mock", {}, ai_tool="scripted")
        _write_callee(tmp_path, "target", _agent_callee_body())
        pipeline_path = _caller_of(tmp_path, "target")
        spy = _StartupSpy(monkeypatch)

        _run_scripted(
            tmp_path,
            pipeline_path,
            {
                f"{PIPELINE_ID}/sub": ScriptedFixture(
                    agent_outputs={"brain": json.dumps({"summary": "x"})}
                )
            },
            binding_profile="mock",
        )

        assert spy.resolved["target"] == "mock"

    def test_a_declared_profile_applies_when_the_pipeline_is_the_top_level_one(self, tmp_path):
        h.write_model_mapping(tmp_path)
        h.write_binding(tmp_path, "target", "mock", {}, ai_tool="scripted")
        path = _write_callee(tmp_path, "target", _agent_callee_body(binding_profile="mock"))

        config = validate_pipeline_startup(tmp_path, path)

        assert config.binding_profile == "mock"

    def test_the_fallback_expression_is_gone_from_the_engine(self):
        source = Path(engine.__file__).read_text()

        assert "override or nested.binding_profile" not in source


def _repair_pipeline_body(with_agent: bool = False, **extra) -> dict:
    nodes: dict = {
        "begin": {"type": "start", "run_lane": "main"},
        "publish": {
            "type": "script",
            "script": "echo repaired",
            "input": {name: f"${{pipeline.{name}}}" for name in REPAIR_INPUT_NAMES},
            "outputs": {"output": "stdout"},
        },
    }
    if with_agent:
        # An agent node makes the repair pipeline resolve a binding at startup.
        nodes["judge"] = {"type": "agent", "prompt": "Judge the repair.", "input": {}}
    return {
        "inputs": {
            name: {"type": "text", "label": name, "source": "external"}
            for name in REPAIR_INPUT_NAMES
        },
        "nodes": nodes,
        **extra,
    }


def _watchdog_workspace(workspace: Path, repair_body: dict) -> Path:
    """Write a pipeline whose failing script node starts the repair pipeline `repair_body`."""
    h.write_model_mapping(workspace)
    h.write_binding(workspace, PIPELINE_ID, "default", {}, ai_tool="scripted")
    _write_callee(workspace, "repair-fixture", repair_body)
    scripts = workspace / "scripts"
    scripts.mkdir(parents=True, exist_ok=True)
    broken = scripts / "flaky.sh"
    broken.write_text("echo broken >&2\nexit 1\n")
    broken.chmod(0o755)
    return h.write_pipeline(
        workspace,
        h.minimal_pipeline(
            {
                "flaky": {
                    "type": "script",
                    "script": "scripts/flaky.sh",
                    "outputs": {"output": "stdout"},
                },
            },
            watchdog={"pipeline": "repair-fixture", "max_attempts": 1},
        ),
    )


class TestWatchdogRepairPipelineRunsOnTheRunsProfile:
    """AC-001: the nested repair run resolves on the run's profile too."""

    def test_startup_accepts_a_mock_declaring_repair_pipeline_on_the_default_profile(
        self, tmp_path
    ):
        # The repair pipeline ships a default binding only; it declares mock for itself.
        h.write_binding(tmp_path, "repair-fixture", "default", {}, ai_tool="scripted")
        pipeline_path = _watchdog_workspace(
            tmp_path, _repair_pipeline_body(with_agent=True, binding_profile="mock")
        )

        config = validate_pipeline_startup(tmp_path, pipeline_path)

        assert config.watchdog is not None

    def test_the_nested_repair_run_resolves_the_runs_profile(self, tmp_path, monkeypatch):
        pipeline_path = _watchdog_workspace(tmp_path, _repair_pipeline_body(binding_profile="mock"))
        spy = _StartupSpy(monkeypatch)
        store, identity_store, run_id = _start_run(tmp_path)

        with pytest.raises(NodeExecutionError):  # the failing node still fails after the repair
            run_pipeline(
                PIPELINE_ID,
                pipeline_path,
                tmp_path,
                store,
                run_id=run_id,
                identity_store=identity_store,
            )

        assert spy.resolved["repair-fixture"] == "default"

    def test_a_repair_pipeline_lacking_the_resolved_profile_is_refused_naming_what_it_offers(
        self, tmp_path
    ):
        h.write_binding(tmp_path, "repair-fixture", "staging", {}, ai_tool="scripted")
        pipeline_path = _watchdog_workspace(tmp_path, _repair_pipeline_body(with_agent=True))

        with pytest.raises(PipelineStartupError) as excinfo:
            validate_pipeline_startup(tmp_path, pipeline_path)

        message = str(excinfo.value)
        assert "'repair-fixture'" in message
        assert "'default'" in message
        assert "it offers: staging" in message


class TestStartupRefusalNamesTheCalledPipeline:
    """AC-002: a callee that ships profiles and lacks the resolved one is refused."""

    def test_message_names_the_callee_the_profile_and_the_offered_profiles(self, tmp_path):
        h.write_model_mapping(tmp_path)
        h.write_binding(tmp_path, "target", "staging", {}, ai_tool="scripted")
        _write_callee(tmp_path, "target", _agent_callee_body())
        pipeline_path = _caller_of(tmp_path, "target")

        with pytest.raises(PipelineStartupError) as excinfo:
            validate_pipeline_startup(tmp_path, pipeline_path)

        message = str(excinfo.value)
        assert "node 'sub'" in message
        assert "subpipeline 'target' does not provide binding profile 'default'" in message
        assert "it offers: staging" in message

    def test_a_callee_declaring_its_own_profile_is_still_refused_on_the_runs_profile(
        self, tmp_path
    ):
        h.write_model_mapping(tmp_path)
        h.write_binding(tmp_path, "target", "mock", {}, ai_tool="scripted")
        _write_callee(tmp_path, "target", _agent_callee_body(binding_profile="mock"))
        pipeline_path = _caller_of(tmp_path, "target")

        with pytest.raises(PipelineStartupError) as excinfo:
            validate_pipeline_startup(tmp_path, pipeline_path)

        assert "does not provide binding profile 'default'" in str(excinfo.value)
        assert "it offers: mock" in str(excinfo.value)

    def test_the_refusal_names_every_offered_profile(self, tmp_path):
        h.write_model_mapping(tmp_path)
        h.write_binding(tmp_path, "target", "staging", {}, ai_tool="scripted")
        h.write_binding(tmp_path, "target", "mock", {}, ai_tool="scripted")
        _write_callee(tmp_path, "target", _agent_callee_body())
        pipeline_path = _caller_of(tmp_path, "target")

        with pytest.raises(PipelineStartupError) as excinfo:
            validate_pipeline_startup(tmp_path, pipeline_path)

        assert "it offers: mock, staging" in str(excinfo.value)

    def test_a_callee_two_levels_deep_is_refused_naming_the_invocation_path(self, tmp_path):
        h.write_model_mapping(tmp_path)
        h.write_binding(tmp_path, "deep", "staging", {}, ai_tool="scripted")
        _write_callee(tmp_path, "deep", _agent_callee_body())
        _write_callee(
            tmp_path,
            "middle",
            {
                "inputs": {"artifact": _external("Artifact")},
                "outputs": {"summary": "${nodes.deeper.summary}"},
                "nodes": {
                    "deeper": {
                        "type": "pipeline",
                        "pipeline": "deep",
                        "inputs": {"artifact": "${pipeline.artifact}"},
                    }
                },
            },
        )
        pipeline_path = _caller_of(tmp_path, "middle")

        with pytest.raises(PipelineStartupError) as excinfo:
            validate_pipeline_startup(tmp_path, pipeline_path)

        message = str(excinfo.value)
        assert "node 'sub/deeper'" in message
        assert "subpipeline 'deep' does not provide binding profile 'default'" in message

    def test_the_run_is_refused_before_any_node_runs(self, tmp_path):
        h.write_model_mapping(tmp_path)
        h.write_binding(tmp_path, "target", "staging", {}, ai_tool="scripted")
        _write_callee(tmp_path, "target", _agent_callee_body())
        pipeline_path = _caller_of(tmp_path, "target")
        store, identity_store, run_id = _start_run(tmp_path)

        with pytest.raises(PipelineStartupError):
            run_pipeline(
                PIPELINE_ID,
                pipeline_path,
                tmp_path,
                store,
                run_id=run_id,
                identity_store=identity_store,
            )

        assert identity_store.list_node_runs(run_id) == []


class TestCalleeWithoutAnyBindingProfileStaysAccepted:
    """AC-002: a pack-owned callee that needs no binding and ships none stays accepted.

    The reference-pack and demo callees (`example-pipeline-capture-ending-callee`,
    `sub-validate`) are script-only: they ship no binding profile and have no
    contract to resolve, so the profile the run resolved is no concern of theirs.
    """

    def _write_pack_callee(self, workspace: Path) -> None:
        pack_root = workspace / ".artalized" / "packs" / PACK
        (pack_root / "pipelines").mkdir(parents=True, exist_ok=True)
        (pack_root / "manifest.json").write_text(
            json.dumps(
                {"name": PACK, "supported_artalized_version": ">=0.1.0", "ai_tool": "claude"}
            )
        )
        (pack_root / "pipelines" / "script-callee.yaml").write_text(
            yaml.dump(
                {
                    "pipeline": {
                        "id": "script-callee",
                        "nodes": {
                            "begin": {"type": "start", "run_lane": "main"},
                            "run": {"type": "script", "script": "echo ok"},
                        },
                    }
                }
            )
        )

    @pytest.mark.parametrize("profile", [None, "default", "mock"])
    def test_the_callee_passes_startup_under_any_resolved_profile(self, tmp_path, profile):
        h.write_model_mapping(tmp_path)
        self._write_pack_callee(tmp_path)
        pipeline_path = h.write_pipeline(
            tmp_path,
            h.minimal_pipeline(
                {
                    "begin": {"type": "start", "run_lane": "main"},
                    "sub": {"type": "pipeline", "pipeline": f"{PACK}:script-callee"},
                }
            ),
        )

        config = validate_pipeline_startup(tmp_path, pipeline_path, binding_profile=profile)

        assert config.id == PIPELINE_ID
