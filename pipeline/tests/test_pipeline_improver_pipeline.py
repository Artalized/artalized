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

"""Task 07 tests: the pipeline-improver pipeline YAML and its `validate` step.

Two concerns:

1. The YAML itself loads and passes full engine startup validation under
   both the default and mock binding profiles (`load_pipeline_config` /
   `validate_pipeline_startup`), against a workspace with the `artalized`
   pack actually deployed -- the same shape `test_demo_pack_pipelines.py`
   builds.
2. `improver_pipeline.py validate` refuses (non-zero exit, reason printed)
   on every startup precondition the task names, and applies documented
   defaults (3/3/default rulebook) when the caller omits them.
"""

from __future__ import annotations

import json
import shlex
import sys
import uuid
from pathlib import Path

import pytest
import yaml

_REPO_ROOT = Path(__file__).resolve().parents[2]
_SCRIPTS_DIR = _REPO_ROOT / "packs" / "artalized" / "nodes" / "pipeline-improver" / "scripts"
sys.path.insert(0, str(_SCRIPTS_DIR))

import improver_exercises  # noqa: E402
import improver_findings  # noqa: E402
import improver_pipeline  # noqa: E402

from artalized_pipeline.deploy import deploy_pack  # noqa: E402
from artalized_pipeline.engine import validate_pipeline_startup  # noqa: E402
from tests._improver_exercise_helpers import exercise_body, write_exercises  # noqa: E402

_PIPELINE_PATH = _REPO_ROOT / "packs" / "artalized" / "pipelines" / "pipeline-improver.yaml"


@pytest.fixture(scope="module")
def deployed_workspace(tmp_path_factory) -> Path:
    workspace = tmp_path_factory.mktemp("pipeline-improver-workspace")
    deploy_pack(_REPO_ROOT, "artalized", workspace)
    return workspace


class TestPipelineLoadsAndValidates:
    """AC 1/9: the pipeline YAML itself passes engine startup validation."""

    @pytest.mark.parametrize("profile", [None, "mock"])
    def test_validates_under_profile(self, deployed_workspace: Path, profile: str | None) -> None:
        pipeline_path = (
            deployed_workspace
            / ".artalized"
            / "packs-fetched"
            / "artalized"
            / "pipelines"
            / "pipeline-improver.yaml"
        )
        config = validate_pipeline_startup(
            deployed_workspace, pipeline_path, binding_profile=profile
        )
        node_ids = {n.id for n in config.nodes}
        assert {
            "begin",
            "validate",
            "baseline",
            "propose",
            "measure",
            "decide",
            "report",
            "gate",
            "apply",
        } <= node_ids


class _DriverHarness:
    """Sets up the env vars `improver_pipeline.py` reads, then runs one step."""

    def __init__(self, workspace: Path) -> None:
        self.workspace = workspace
        (workspace / ".artalized" / "pipelines").mkdir(parents=True, exist_ok=True)

    def register_target(
        self, pipeline_id: str = "target-pipeline", exercises: dict | None | bool = True
    ) -> Path:
        """Register a start-only target; ``exercises=False`` leaves it with no exercises file."""
        doc = {
            "pipeline": {
                "id": pipeline_id,
                "pack": "artalized/reference",
                "user_invocable": True,
                "nodes": {"begin": {"type": "start", "run_lane": "main"}},
            }
        }
        path = self.workspace / ".artalized" / "pipelines" / f"{pipeline_id}.yaml"
        path.write_text(yaml.safe_dump(doc, sort_keys=False), encoding="utf-8")
        if exercises is not False:
            write_exercises(path, exercises if isinstance(exercises, dict) else None)
        return path

    def run(self, inputs: dict[str, str], monkeypatch, tmp_path: Path) -> tuple[int, str]:
        """Run `validate`; a test that is not about the budget gets the explicit `200000` the
        template back-port also passes, and one that is passes `token_budget` itself (even blank)."""
        inputs = {"token_budget": "200000", **inputs}
        input_file = tmp_path / f"input-{uuid.uuid4().hex}.json"
        output_file = tmp_path / f"output-{uuid.uuid4().hex}.json"
        input_file.write_text(json.dumps(inputs), encoding="utf-8")

        monkeypatch.setenv("ARTALIZED_WORKSPACE_ROOT", str(self.workspace))
        monkeypatch.setenv("ARTALIZED_RUN_ID", uuid.uuid4().hex)
        monkeypatch.setenv("ARTALIZED_INPUT_FILE", str(input_file))
        monkeypatch.setenv("ARTALIZED_OUTPUT_FILE", str(output_file))
        monkeypatch.setenv("ARTALIZED_PACK_ROOT", str(_REPO_ROOT / "packs" / "artalized"))

        code = improver_pipeline.main(["validate"])
        output = json.loads(output_file.read_text(encoding="utf-8")) if output_file.exists() else {}
        return code, output


class TestValidateRefuses:
    """AC 1: 'refuses to start' -- non-zero exit, reason printed, before any measurement."""

    def test_refuses_invalid_target(self, tmp_path, monkeypatch, capsys) -> None:
        harness = _DriverHarness(tmp_path)
        # No pipeline registered under this id at all.
        code, _ = harness.run({"target_pipeline": "does-not-exist"}, monkeypatch, tmp_path)
        assert code != 0
        assert "does-not-exist" in capsys.readouterr().err

    def test_refuses_target_without_exercises(self, tmp_path, monkeypatch, capsys) -> None:
        harness = _DriverHarness(tmp_path)
        harness.register_target(exercises=False)
        code, _ = harness.run({"target_pipeline": "target-pipeline"}, monkeypatch, tmp_path)
        assert code != 0
        error = capsys.readouterr().err
        assert "declares no usable exercises" in error or "declares no exercises" in error

    def test_refuses_target_with_empty_exercise_set(self, tmp_path, monkeypatch, capsys) -> None:
        harness = _DriverHarness(tmp_path)
        path = harness.register_target(exercises=False)
        (path.parent / "target-pipeline.exercises.json").write_text(
            json.dumps({"schema_version": 1, "exercises": {}}), encoding="utf-8"
        )
        code, _ = harness.run({"target_pipeline": "target-pipeline"}, monkeypatch, tmp_path)
        assert code != 0
        assert "no exercises" in capsys.readouterr().err

    def test_refuses_malformed_exercises_file(self, tmp_path, monkeypatch, capsys) -> None:
        harness = _DriverHarness(tmp_path)
        path = harness.register_target(exercises=False)
        (path.parent / "target-pipeline.exercises.json").write_text("{}", encoding="utf-8")
        code, _ = harness.run({"target_pipeline": "target-pipeline"}, monkeypatch, tmp_path)
        assert code != 0
        assert "schema_version" in capsys.readouterr().err

    def test_refuses_interactive_target_when_an_exercise_lacks_intent(
        self, tmp_path, monkeypatch, capsys
    ) -> None:
        harness = _DriverHarness(tmp_path)
        path = harness.register_target(
            exercises={
                "with-intent": exercise_body(intent="approve everything"),
                "without-intent": exercise_body(),
            }
        )
        doc = yaml.safe_load(path.read_text(encoding="utf-8"))
        doc["pipeline"]["nodes"]["ask"] = {"type": "script", "interactive": True, "script": "true"}
        path.write_text(yaml.safe_dump(doc, sort_keys=False), encoding="utf-8")
        code, _ = harness.run({"target_pipeline": "target-pipeline"}, monkeypatch, tmp_path)
        assert code != 0
        error = capsys.readouterr().err
        assert "intent" in error and "without-intent" in error and "with-intent'" not in error

    def test_non_interactive_exercise_needs_no_intent_on_an_interactive_target(
        self, tmp_path, monkeypatch
    ) -> None:
        harness = _DriverHarness(tmp_path)
        path = harness.register_target(
            exercises={
                "silent": exercise_body(trigger_inputs={"non_interactive": True}),
                "asking": exercise_body(intent="approve everything"),
            }
        )
        doc = yaml.safe_load(path.read_text(encoding="utf-8"))
        doc["pipeline"]["inputs"] = {
            "non_interactive": {
                "type": "boolean",
                "label": "NON_INTERACTIVE",
                "source": "external",
                "default": False,
            }
        }
        doc["pipeline"]["nodes"]["ask"] = {"type": "script", "interactive": True, "script": "true"}
        path.write_text(yaml.safe_dump(doc, sort_keys=False), encoding="utf-8")
        code, _ = harness.run({"target_pipeline": "target-pipeline"}, monkeypatch, tmp_path)
        assert code == 0

    def test_refuses_iteration_cap_zero(self, tmp_path, monkeypatch, capsys) -> None:
        harness = _DriverHarness(tmp_path)
        harness.register_target()

        code, _ = harness.run(
            {
                "target_pipeline": "target-pipeline",
                "iteration_cap": "0",
            },
            monkeypatch,
            tmp_path,
        )
        assert code != 0
        assert "iteration_cap" in capsys.readouterr().err

    @pytest.mark.parametrize("tolerance", ["-0.1", "lots"])
    def test_refuses_invalid_regression_tolerance(
        self, tmp_path, monkeypatch, capsys, tolerance
    ) -> None:
        harness = _DriverHarness(tmp_path)
        harness.register_target()

        code, _ = harness.run(
            {
                "target_pipeline": "target-pipeline",
                "regression_tolerance": tolerance,
            },
            monkeypatch,
            tmp_path,
        )
        assert code != 0
        assert "regression_tolerance" in capsys.readouterr().err

    def test_defaults_applied_when_omitted(self, tmp_path, monkeypatch) -> None:
        harness = _DriverHarness(tmp_path)
        path = harness.register_target()
        doc = yaml.safe_load(path.read_text(encoding="utf-8"))
        doc["pipeline"]["binding_profile"] = "mock"
        path.write_text(yaml.safe_dump(doc, sort_keys=False), encoding="utf-8")

        code, outputs = harness.run(
            {"target_pipeline": "target-pipeline", "token_budget": ""},
            monkeypatch,
            tmp_path,
        )
        assert code == 0, outputs

        session = json.loads(
            (Path(outputs["session_dir"]) / "session.json").read_text(encoding="utf-8")
        )
        assert session["iteration_cap"] == 3
        assert session["token_budget"] == 200000
        assert session["budget_source"] == "mock default"
        assert session["runs_per_variant"] == 3
        assert session["regression_tolerance"] == pytest.approx(0.10)
        assert session["rulebook_path"].endswith("pipeline-improver/rulebook.md")


class TestMockBindingExerciseSelection:
    """D-6: on a mock-binding target only unset or mock-profile exercises are measured."""

    @staticmethod
    def _register_mock_target(harness: _DriverHarness, profiles: dict[str, str | None]) -> Path:
        exercises = {
            name: exercise_body(**({"binding_profile": profile} if profile else {}))
            for name, profile in profiles.items()
        }
        path = harness.register_target(exercises=exercises)
        doc = yaml.safe_load(path.read_text(encoding="utf-8"))
        doc["pipeline"]["binding_profile"] = "mock"
        path.write_text(yaml.safe_dump(doc, sort_keys=False), encoding="utf-8")
        return path

    @staticmethod
    def _session(outputs: dict) -> dict:
        return json.loads(
            (Path(outputs["session_dir"]) / "session.json").read_text(encoding="utf-8")
        )

    def test_mock_target_selects_unset_and_mock_and_names_the_skipped(
        self, tmp_path, monkeypatch
    ) -> None:
        harness = _DriverHarness(tmp_path)
        self._register_mock_target(harness, {"a": None, "b": "mock", "c": "default"})

        code, outputs = harness.run({"target_pipeline": "target-pipeline"}, monkeypatch, tmp_path)

        assert code == 0, outputs
        session = self._session(outputs)
        assert session["exercise_names"] == ["a", "b"]
        assert json.loads(outputs["exercise_names"]) == ["a", "b"]
        assert [entry["name"] for entry in session["skipped_exercises"]] == ["c"]
        assert session["skipped_exercises"][0]["binding_profile"] == "default"
        selection = improver_pipeline._exercise_selection(session)
        assert selection.names == ["a", "b"]

    def test_baseline_never_dispatches_a_skipped_exercise(self, tmp_path, monkeypatch) -> None:
        harness = _DriverHarness(tmp_path)
        self._register_mock_target(harness, {"a": None, "b": "mock", "c": "default"})
        _, outputs = harness.run({"target_pipeline": "target-pipeline"}, monkeypatch, tmp_path)
        captured: list[list[str]] = []

        def fake_measure_variant(_pipeline_path, exercises, *_args, **_kwargs):
            captured.append(list(exercises.names))
            return []

        monkeypatch.setattr(improver_pipeline.measure_mod, "measure_variant", fake_measure_variant)
        monkeypatch.setattr(
            improver_pipeline.inventory_mod, "build_inventory", lambda *_a, **_k: {}
        )
        input_file = tmp_path / "baseline-input.json"
        input_file.write_text(json.dumps({"session_dir": outputs["session_dir"]}), encoding="utf-8")
        monkeypatch.setenv("ARTALIZED_INPUT_FILE", str(input_file))
        monkeypatch.setenv("ARTALIZED_OUTPUT_FILE", str(tmp_path / "baseline-output.json"))

        improver_pipeline.main(["baseline"])

        assert captured == [["a", "b"]]

    def test_non_mock_target_keeps_every_exercise(self, tmp_path, monkeypatch) -> None:
        harness = _DriverHarness(tmp_path)
        harness.register_target(
            exercises={
                "a": exercise_body(),
                "b": exercise_body(binding_profile="mock"),
                "c": exercise_body(binding_profile="default"),
            }
        )

        code, outputs = harness.run({"target_pipeline": "target-pipeline"}, monkeypatch, tmp_path)

        assert code == 0, outputs
        session = self._session(outputs)
        assert session["exercise_names"] == ["a", "b", "c"]
        assert session["skipped_exercises"] == []

    def test_mock_target_with_only_non_mock_exercises_is_refused(
        self, tmp_path, monkeypatch, capsys
    ) -> None:
        harness = _DriverHarness(tmp_path)
        self._register_mock_target(harness, {"real-one": "default", "real-two": "default"})

        code, _ = harness.run({"target_pipeline": "target-pipeline"}, monkeypatch, tmp_path)

        assert code != 0
        error = capsys.readouterr().err
        assert "real-one" in error and "real-two" in error

    def test_selection_changes_the_cached_baseline_key(self) -> None:
        skipped = [{"name": "c"}]
        assert improver_pipeline._selection_hash("sha256:x", ["a"], []) == "sha256:x"
        narrowed = improver_pipeline._selection_hash("sha256:x", ["a", "b"], skipped)
        assert narrowed != "sha256:x"
        assert narrowed != improver_pipeline._selection_hash("sha256:x", ["a"], skipped)


class TestMeasureNonMockExercisesOptIn:
    """AC-001: the operator opt-in measures non-mock exercises on a mock-declared target."""

    PROFILES = {"a": None, "b": "default", "c": "default"}

    def _run(self, tmp_path, monkeypatch, extra: dict[str, str]):
        harness = _DriverHarness(tmp_path)
        TestMockBindingExerciseSelection._register_mock_target(harness, self.PROFILES)
        return harness.run({"target_pipeline": "target-pipeline", **extra}, monkeypatch, tmp_path)

    def test_default_off_skips_the_non_mock_exercises(self, tmp_path, monkeypatch) -> None:
        code, outputs = self._run(tmp_path, monkeypatch, {})

        assert code == 0, outputs
        session = TestMockBindingExerciseSelection._session(outputs)
        assert session["exercise_names"] == ["a"]
        assert [entry["name"] for entry in session["skipped_exercises"]] == ["b", "c"]
        assert session["measure_non_mock_exercises"] is False
        assert session["opted_in_exercises"] == []

    @pytest.mark.parametrize("value", ["true", "TRUE", " True "])
    def test_opt_in_selects_every_exercise_and_skips_none(
        self, tmp_path, monkeypatch, value
    ) -> None:
        code, outputs = self._run(tmp_path, monkeypatch, {"measure_non_mock_exercises": value})

        assert code == 0, outputs
        session = TestMockBindingExerciseSelection._session(outputs)
        assert session["exercise_names"] == ["a", "b", "c"]
        assert session["skipped_exercises"] == []
        assert session["measure_non_mock_exercises"] is True
        assert session["opted_in_exercises"] == ["b", "c"]

    def test_opt_in_makes_a_target_with_only_non_mock_exercises_measurable(
        self, tmp_path, monkeypatch
    ) -> None:
        harness = _DriverHarness(tmp_path)
        TestMockBindingExerciseSelection._register_mock_target(
            harness, {"real-one": "default", "real-two": "default"}
        )

        code, outputs = harness.run(
            {"target_pipeline": "target-pipeline", "measure_non_mock_exercises": "true"},
            monkeypatch,
            tmp_path,
        )

        assert code == 0, outputs
        session = TestMockBindingExerciseSelection._session(outputs)
        assert session["exercise_names"] == ["real-one", "real-two"]

    @pytest.mark.parametrize("value", ["yes", "1", "maybe"])
    def test_invalid_value_refuses_naming_the_input(
        self, tmp_path, monkeypatch, capsys, value
    ) -> None:
        code, _ = self._run(tmp_path, monkeypatch, {"measure_non_mock_exercises": value})

        assert code != 0
        assert "measure_non_mock_exercises" in capsys.readouterr().err

    def test_baseline_key_differs_between_opted_in_and_default_sessions(
        self, tmp_path, monkeypatch
    ) -> None:
        default_code, default_outputs = self._run(tmp_path / "default", monkeypatch, {})
        opted_code, opted_outputs = self._run(
            tmp_path / "opted", monkeypatch, {"measure_non_mock_exercises": "true"}
        )

        assert default_code == 0 and opted_code == 0
        default_hash = TestMockBindingExerciseSelection._session(default_outputs)["exercises_hash"]
        opted_hash = TestMockBindingExerciseSelection._session(opted_outputs)["exercises_hash"]
        assert default_hash != opted_hash


class TestFixturePreparationInput:
    """AC-006: an operator-supplied preparation reaches every measured run."""

    PROFILES = {"a": None}

    def _run(self, tmp_path, monkeypatch, value: str):
        harness = _DriverHarness(tmp_path)
        TestMockBindingExerciseSelection._register_mock_target(harness, self.PROFILES)
        return harness.run(
            {"target_pipeline": "target-pipeline", "fixture_preparation": value},
            monkeypatch,
            tmp_path,
        )

    def test_prepare_blank_input_records_no_operator_preparation(
        self, tmp_path, monkeypatch
    ) -> None:
        code, outputs = self._run(tmp_path, monkeypatch, "")

        assert code == 0, outputs
        assert TestMockBindingExerciseSelection._session(outputs)["fixture_preparation"] == ""

    def test_prepare_program_and_arguments_are_kept_with_the_program_made_absolute(
        self, tmp_path, monkeypatch
    ) -> None:
        program = tmp_path / "prepare.sh"
        program.write_text("#!/bin/sh\n")
        program.chmod(0o755)

        code, outputs = self._run(tmp_path, monkeypatch, f"{program} --wheel 'some wheel.whl'")

        assert code == 0, outputs
        recorded = TestMockBindingExerciseSelection._session(outputs)["fixture_preparation"]
        assert shlex.split(recorded) == [str(program), "--wheel", "some wheel.whl"]

    @pytest.mark.parametrize("value", ["./missing-prepare.sh", "no-such-program-on-path-xyz"])
    def test_prepare_unusable_program_is_refused_before_any_run(
        self, tmp_path, monkeypatch, capsys, value
    ) -> None:
        code, _ = self._run(tmp_path, monkeypatch, value)

        assert code != 0
        assert "fixture_preparation" in capsys.readouterr().err

    def test_prepare_session_value_is_passed_to_every_measurement(self, monkeypatch) -> None:
        captured: list[dict] = []

        def _fake_measure_variant(*arguments, **keywords):
            captured.append(keywords)
            return []

        monkeypatch.setattr(improver_pipeline.measure_mod, "measure_variant", _fake_measure_variant)
        session = {"fixture_preparation": "/bin/true --flag"}
        improver_pipeline._measure_and_record(
            session,
            None,
            kind="baseline",
            iteration=0,
            pipeline_path="p.yaml",
            exercises=None,
            runs=1,
            binding_profile="",
            caller_workspace=".",
        )
        improver_pipeline._measure_and_record(
            {},
            None,
            kind="baseline",
            iteration=0,
            pipeline_path="p.yaml",
            exercises=None,
            runs=1,
            binding_profile="",
            caller_workspace=".",
        )

        assert captured[0]["preparations"] == ["/bin/true --flag"]
        assert captured[1]["preparations"] == []


class TestWorkspaceRootIsolation:
    """REQ-EXTENSION-048 AC 2: a run can be redirected to a disposable workspace copy."""

    def _validate_against_copy(self, tmp_path, monkeypatch):
        caller = tmp_path / "caller"
        copy = tmp_path / "copy"
        caller_harness = _DriverHarness(caller)
        copy_harness = _DriverHarness(copy)
        caller_target = caller_harness.register_target()
        copy_target = copy_harness.register_target()
        code, outputs = caller_harness.run(
            {
                "target_pipeline": "target-pipeline",
                "workspace_root": str(copy),
            },
            monkeypatch,
            tmp_path,
        )
        return code, outputs, caller_target, copy_target, caller

    def test_validate_resolves_target_in_copy_and_persists_root(
        self, tmp_path, monkeypatch
    ) -> None:
        code, outputs, caller_target, copy_target, _ = self._validate_against_copy(
            tmp_path, monkeypatch
        )
        assert code == 0, outputs
        assert outputs["target_path"] == str(copy_target.resolve())
        session = json.loads(
            (Path(outputs["session_dir"]) / "session.json").read_text(encoding="utf-8")
        )
        assert session["workspace_root"] == str((tmp_path / "copy").resolve())
        assert str(tmp_path / "copy") in outputs["session_dir"]

    def test_apply_writes_copy_and_leaves_caller_target_untouched(
        self, tmp_path, monkeypatch
    ) -> None:
        code, outputs, caller_target, copy_target, caller = self._validate_against_copy(
            tmp_path, monkeypatch
        )
        assert code == 0, outputs
        caller_before = caller_target.read_bytes()
        session_dir = Path(outputs["session_dir"])
        session = json.loads((session_dir / "session.json").read_text(encoding="utf-8"))
        scratch = Path(session["scratch_path"])
        scratch.write_text(scratch.read_text(encoding="utf-8") + "# improved\n", encoding="utf-8")

        input_file = tmp_path / "apply-input.json"
        output_file = tmp_path / "apply-output.json"
        input_file.write_text(json.dumps({"session_dir": str(session_dir)}), encoding="utf-8")
        monkeypatch.setenv("ARTALIZED_INPUT_FILE", str(input_file))
        monkeypatch.setenv("ARTALIZED_OUTPUT_FILE", str(output_file))
        monkeypatch.setenv(
            "PATH", str(Path(sys.executable).parent) + ":" + __import__("os").environ["PATH"]
        )
        assert improver_pipeline.main(["apply"]) == 0

        assert copy_target.read_text(encoding="utf-8").endswith("# improved\n")
        assert caller_target.read_bytes() == caller_before

    def test_blank_workspace_root_keeps_caller_workspace(self, tmp_path, monkeypatch) -> None:
        harness = _DriverHarness(tmp_path)
        target = harness.register_target()
        code, outputs = harness.run(
            {
                "target_pipeline": "target-pipeline",
                "workspace_root": "",
            },
            monkeypatch,
            tmp_path,
        )
        assert code == 0, outputs
        assert outputs["target_path"] == str(target.resolve())
        session = json.loads(
            (Path(outputs["session_dir"]) / "session.json").read_text(encoding="utf-8")
        )
        assert session["workspace_root"] == ""

    def test_invalid_workspace_root_rejected(self, tmp_path, monkeypatch, capsys) -> None:
        harness = _DriverHarness(tmp_path)
        harness.register_target()
        code, _ = harness.run(
            {
                "target_pipeline": "target-pipeline",
                "workspace_root": str(tmp_path / "missing"),
            },
            monkeypatch,
            tmp_path,
        )
        assert code != 0
        assert "workspace_root" in capsys.readouterr().err


class TestUsageAnalysisWiring:
    """AC-004: usage lists reach propose via context and the report."""

    _USAGE = {
        "target": {
            "remove_list": ["WebFetch"],
            "administration": {
                "counts": {"orientation": 2},
                "evidence": {"orientation": [{"tool": "Read", "category": "orientation"}]},
            },
            "offered_totals": {
                "builtin_tools": 3,
                "mcp_servers": 0,
                "mcp_tools": 0,
                "instruction_files": 1,
                "prefix_tokens_median": 100,
            },
        },
        "unreported": {
            "remove_list": None,
            "administration": {"counts": {}, "evidence": {}},
            "offered_totals": {
                "builtin_tools": None,
                "mcp_servers": None,
                "mcp_tools": None,
                "instruction_files": None,
                "prefix_tokens_median": None,
            },
        },
    }

    def _session(self, tmp_path: Path, target_doc: dict) -> dict:
        target = tmp_path / "target.yaml"
        target.write_text(yaml.safe_dump(target_doc, sort_keys=False), encoding="utf-8")
        scratch = tmp_path / "scratch.yaml"
        scratch.write_text(target.read_text(encoding="utf-8"), encoding="utf-8")
        session = {
            "target_path": str(target),
            "scratch_path": str(scratch),
            "target_hash": "h",
            "run_id": "r",
            "loop_state": {},
            "hypotheses": [],
            "usage_analysis": self._USAGE,
        }
        improver_pipeline._save_session(tmp_path, session)
        return session

    def _run_step(self, monkeypatch, tmp_path: Path, inputs: dict, step) -> dict:
        input_file, output_file = tmp_path / "in.json", tmp_path / "out.json"
        input_file.write_text(json.dumps(inputs), encoding="utf-8")
        monkeypatch.setenv("ARTALIZED_INPUT_FILE", str(input_file))
        monkeypatch.setenv("ARTALIZED_OUTPUT_FILE", str(output_file))
        monkeypatch.delenv("ARTALIZED_DB_PATH", raising=False)
        assert step() == 0
        return json.loads(output_file.read_text(encoding="utf-8"))

    def test_context_emits_usage_analysis(self, monkeypatch, tmp_path):
        self._session(tmp_path, {"pipeline": {"id": "t", "nodes": {"target": {"type": "agent"}}}})
        outputs = self._run_step(
            monkeypatch, tmp_path, {"session_dir": str(tmp_path)}, improver_pipeline.cmd_context
        )
        assert json.loads(outputs["usage_analysis"]) == self._USAGE

    def test_apply_proposal_narrows_tools(self, monkeypatch, tmp_path):
        session = self._session(
            tmp_path,
            {
                "pipeline": {
                    "id": "t",
                    "nodes": {"target": {"type": "agent", "tools": ["Read", "WebFetch"]}},
                }
            },
        )
        edit = json.dumps({"node": "target", "field": "tools", "value": ["Read"]})
        self._run_step(
            monkeypatch,
            tmp_path,
            {
                "session_dir": str(tmp_path),
                "edit": edit,
                "category": "cost",
                "change_summary": "drop WebFetch",
                "target_nodes": '["target"]',
            },
            improver_pipeline.cmd_apply_proposal,
        )
        doc = yaml.safe_load(Path(session["scratch_path"]).read_text(encoding="utf-8"))
        assert doc["pipeline"]["nodes"]["target"]["tools"] == ["Read"]

    def test_apply_proposal_rejects_non_list_tools(self, monkeypatch, tmp_path):
        self._session(tmp_path, {"pipeline": {"id": "t", "nodes": {"target": {"type": "agent"}}}})
        edit = json.dumps({"node": "target", "field": "tools", "value": "Read"})
        with pytest.raises(improver_pipeline.DriverError):
            self._run_step(
                monkeypatch,
                tmp_path,
                {"session_dir": str(tmp_path), "edit": edit},
                improver_pipeline.cmd_apply_proposal,
            )

    def test_report_contains_both_lists(self):
        import improver_decide

        text = improver_decide.render_report({}, "h", {"usage_analysis": self._USAGE}, "done", "")
        assert "## Offered vs used context" in text
        assert "remove list: WebFetch" in text
        assert "unknown (backend reported nothing)" in text
        assert "administration orientation: 2 call(s)" in text
        assert "builtin_tools=3" in text


class TestTokenBudgetResolution:
    """AC-5: a blank budget is 200000 only on an all-mock measurement, else derived or refused."""

    @staticmethod
    def _set_profile(path: Path, profile: str) -> None:
        doc = yaml.safe_load(path.read_text(encoding="utf-8"))
        doc["pipeline"]["binding_profile"] = profile
        path.write_text(yaml.safe_dump(doc, sort_keys=False), encoding="utf-8")

    @staticmethod
    def _session(outputs: dict) -> dict:
        return json.loads(
            (Path(outputs["session_dir"]) / "session.json").read_text(encoding="utf-8")
        )

    @staticmethod
    def _improver_dir(tmp_path: Path) -> Path:
        return tmp_path / ".artalized" / "improver"

    def _seed_findings(self, target_path: Path, *, cached_baseline: bool) -> None:
        content_hash = improver_findings.content_hash(target_path)
        selection_hash = improver_exercises.exercises_content_hash(target_path)
        findings_path = improver_findings.findings_path(target_path)
        doc = improver_findings.load(findings_path)
        improver_findings.record_baseline(
            doc,
            content_hash,
            baseline_hash=content_hash if cached_baseline else "sha256:another-baseline",
            exercises_hash=selection_hash,
            runs_per_variant=3,
            runs=[{"run_id": "b1", "trace": {}, "metrics": {"total_tokens": 1000}}],
        )
        improver_findings.record_session(
            doc,
            content_hash,
            session="earlier",
            stop_reason="iteration_cap",
            review="approved",
            attempt_ledger=[
                {"kind": "hypothesis", "iteration": 1, "tokens": 400},
                {"kind": "propose", "iteration": 1, "tokens": 100},
            ],
            exercises_hash=selection_hash,
            runs_per_variant=3,
            budget={
                "token_budget": 2500,
                "source": "operator",
                "derivation": "stated by the operator",
            },
            unbounded_steps=[],
            budget_refusal=None,
        )
        improver_findings.save(findings_path, doc)

    def test_mock_target_with_a_blank_budget_gets_the_mock_default(
        self, tmp_path, monkeypatch
    ) -> None:
        harness = _DriverHarness(tmp_path)
        self._set_profile(harness.register_target(), "mock")

        code, outputs = harness.run(
            {"target_pipeline": "target-pipeline", "token_budget": ""}, monkeypatch, tmp_path
        )

        assert code == 0, outputs
        session = self._session(outputs)
        assert (session["token_budget"], session["budget_source"]) == (200000, "mock default")
        assert session["loop_state"]["budget"] == 200000

    def test_opt_in_non_mock_exercise_with_a_blank_budget_is_refused(
        self, tmp_path, monkeypatch, capsys
    ) -> None:
        harness = _DriverHarness(tmp_path)
        TestMockBindingExerciseSelection._register_mock_target(harness, {"a": None, "b": "default"})

        code, _ = harness.run(
            {
                "target_pipeline": "target-pipeline",
                "token_budget": "",
                "measure_non_mock_exercises": "true",
            },
            monkeypatch,
            tmp_path,
        )

        assert code != 0
        assert "token_budget" in capsys.readouterr().err
        assert not self._improver_dir(tmp_path).exists()

    def test_non_mock_baseline_pipeline_with_a_blank_budget_is_refused(
        self, tmp_path, monkeypatch, capsys
    ) -> None:
        harness = _DriverHarness(tmp_path)
        self._set_profile(harness.register_target(), "mock")
        harness.register_target(pipeline_id="real-baseline")

        code, _ = harness.run(
            {
                "target_pipeline": "target-pipeline",
                "token_budget": "",
                "baseline_pipeline": "real-baseline",
            },
            monkeypatch,
            tmp_path,
        )

        assert code != 0
        assert "token_budget" in capsys.readouterr().err

    def test_real_target_with_a_blank_budget_and_no_findings_is_refused(
        self, tmp_path, monkeypatch, capsys
    ) -> None:
        harness = _DriverHarness(tmp_path)
        harness.register_target()

        code, _ = harness.run(
            {"target_pipeline": "target-pipeline", "token_budget": ""}, monkeypatch, tmp_path
        )

        assert code != 0
        error = capsys.readouterr().err
        assert "token_budget is required on a real binding" in error
        assert not self._improver_dir(tmp_path).exists()

    def test_real_target_budget_is_derived_from_the_findings_file(
        self, tmp_path, monkeypatch
    ) -> None:
        harness = _DriverHarness(tmp_path)
        self._seed_findings(harness.register_target(), cached_baseline=False)

        code, outputs = harness.run(
            {"target_pipeline": "target-pipeline", "token_budget": "", "runs_per_variant": "3"},
            monkeypatch,
            tmp_path,
        )

        assert code == 0, outputs
        session = self._session(outputs)
        assert (session["token_budget"], session["budget_source"]) == (2500, "derived")
        assert (
            "1000 baseline" in session["budget_derivation"]
            and "500 per iteration" in session["budget_derivation"]
        )

    def test_cached_baseline_contributes_nothing_to_the_derived_budget(
        self, tmp_path, monkeypatch
    ) -> None:
        harness = _DriverHarness(tmp_path)
        self._seed_findings(harness.register_target(), cached_baseline=True)

        code, outputs = harness.run(
            {"target_pipeline": "target-pipeline", "token_budget": "", "runs_per_variant": "3"},
            monkeypatch,
            tmp_path,
        )

        assert code == 0, outputs
        session = self._session(outputs)
        assert (session["token_budget"], session["budget_source"]) == (1500, "derived")
        assert "0 baseline" in session["budget_derivation"]

    def test_explicit_budget_on_a_real_target_is_honoured_as_the_operator_figure(
        self, tmp_path, monkeypatch
    ) -> None:
        harness = _DriverHarness(tmp_path)
        harness.register_target()

        code, outputs = harness.run(
            {"target_pipeline": "target-pipeline", "token_budget": "200000"}, monkeypatch, tmp_path
        )

        assert code == 0, outputs
        session = self._session(outputs)
        assert (session["token_budget"], session["budget_source"]) == (200000, "operator")
