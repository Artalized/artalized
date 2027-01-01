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

"""Tests for the improver's exercise adapter and its per-exercise measurement (REQ-PLATFORM-060)."""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

import pytest

import tests._helpers as h
from tests._improver_exercise_helpers import exercise_body, write_exercises

_SCRIPTS_DIR = (
    Path(__file__).resolve().parents[2]
    / "packs"
    / "artalized"
    / "nodes"
    / "pipeline-improver"
    / "scripts"
)
sys.path.insert(0, str(_SCRIPTS_DIR))

import improver_exercises as exercises_mod  # noqa: E402
import improver_measure as measure_mod  # noqa: E402


@pytest.fixture
def target(tmp_path, monkeypatch) -> Path:
    monkeypatch.setenv("ARTALIZED_SANDBOX", "disabled")
    h.write_model_mapping(tmp_path)
    pipeline_path = h.write_pipeline(
        tmp_path,
        h.minimal_pipeline(
            {
                "begin": {"type": "start", "run_lane": "main"},
                "work": {
                    "type": "script",
                    "script": "echo worked",
                    "input": {"upstream_output": "${nodes.begin.output}"},
                },
            },
            binding_profile="mock",
        ),
    )
    write_exercises(
        pipeline_path,
        {
            "passes": exercise_body(
                checks=[{"type": "node_output_contains", "node": "work", "text": "worked"}],
                intent="ship it",
            ),
            "fails": exercise_body(
                checks=[{"type": "node_output_contains", "node": "work", "text": "never-printed"}]
            ),
        },
    )
    return pipeline_path


class TestAdapter:
    def test_lists_declared_exercises_with_intent(self, tmp_path, target):
        listed = {info.name: info for info in exercises_mod.list_exercises(target, tmp_path)}
        assert set(listed) == {"passes", "fails"}
        assert listed["passes"].intent == "ship it"
        assert listed["fails"].intent is None

    def test_content_hash_changes_with_the_exercises_file(self, target):
        before = exercises_mod.exercises_content_hash(target)
        write_exercises(target, {"only": exercise_body()})
        assert exercises_mod.exercises_content_hash(target) != before

    def test_missing_exercises_file_is_an_error(self, tmp_path):
        with pytest.raises(exercises_mod.ExerciseError, match="not found"):
            exercises_mod.exercises_content_hash(tmp_path / "nothing.yaml")

    def test_place_sibling_makes_relative_snapshot_paths_absolute(self, tmp_path):
        source_dir = tmp_path / "source"
        destination_dir = tmp_path / "destination"
        source_dir.mkdir()
        destination_dir.mkdir()
        source = source_dir / "p.yaml"
        (source_dir / "p.exercises.json").write_text(
            json.dumps(
                {
                    "schema_version": 1,
                    "exercises": {"a": {"workspace_snapshot": {"path": "./snap"}}},
                }
            )
        )
        exercises_mod.place_exercises_sibling(source, destination_dir / "copy.yaml")
        placed = json.loads((destination_dir / "copy.exercises.json").read_text())
        assert placed["exercises"]["a"]["workspace_snapshot"]["path"] == str(
            (source_dir / "snap").resolve()
        )

    def test_place_sibling_can_drop_declared_branches(self, tmp_path):
        source = tmp_path / "p.yaml"
        write_exercises(source, {"a": exercise_body(branch="gate=yes")})
        exercises_mod.place_exercises_sibling(source, tmp_path / "harness.yaml", keep_branch=False)
        placed = json.loads((tmp_path / "harness.exercises.json").read_text())
        assert "branch" not in placed["exercises"]["a"]
        original = json.loads((tmp_path / "p.exercises.json").read_text())
        assert original["exercises"]["a"]["branch"] == "gate=yes"


class TestMeasureEveryExercise:
    def test_runs_each_exercise_runs_times_and_attributes_failures(self, tmp_path, target):
        selection = exercises_mod.ExerciseSelection(target, ["passes", "fails"])
        measurements = measure_mod.measure_variant(
            target,
            selection,
            runs=2,
            binding_profile="mock",
            caller_workspace=tmp_path,
            timeout_seconds=120,
        )
        assert len(measurements) == 4
        assert sorted(m.exercise for m in measurements) == ["fails", "fails", "passes", "passes"]
        assert all(m.passed for m in measurements if m.exercise == "passes")
        failing = [m for m in measurements if m.exercise == "fails"]
        assert not any(m.passed for m in failing)
        assert all("never-printed" in detail for m in failing for detail in m.failed_checks)

    def test_skipping_exercise_checks_passes_a_completed_run(self, tmp_path, target):
        selection = exercises_mod.ExerciseSelection(target, ["fails"])
        [measurement] = measure_mod.measure_variant(
            target,
            selection,
            runs=1,
            binding_profile="mock",
            caller_workspace=tmp_path,
            skip_exercise_checks=True,
            timeout_seconds=120,
        )
        assert measurement.passed and measurement.failed_checks == []


class TestSpendOfAnAbortedMeasurement:
    """The runs that finished before a measurement was aborted stay on the raised error."""

    @staticmethod
    def _abort(monkeypatch, tmp_path, target, last_run) -> measure_mod.MeasurementError:
        real_run_exercise = exercises_mod.run_exercise
        started: list[int] = []

        def _run_exercise(*arguments, **keywords):
            started.append(1)
            if len(started) == 3:
                last_run()
            return real_run_exercise(*arguments, **keywords)

        monkeypatch.setattr(exercises_mod, "run_exercise", _run_exercise)
        # A scripted run reports no provider tokens, so each finished run is given a figure.
        monkeypatch.setattr(measure_mod, "_used_no_ai", lambda *_arguments: False)
        monkeypatch.setattr(measure_mod.run_measurement, "total_tokens", lambda _record: 1000)
        with pytest.raises(measure_mod.MeasurementError) as raised:
            measure_mod.measure_variant(
                target,
                exercises_mod.ExerciseSelection(target, ["passes"]),
                runs=3,
                binding_profile="mock",
                caller_workspace=tmp_path,
                timeout_seconds=120,
                live_target_yaml=target,
            )
        return raised.value

    @pytest.mark.parametrize(
        "cause, status",
        [(exercises_mod.ExerciseError, "timeout"), (exercises_mod.ExerciseRejected, "rejected")],
    )
    def test_completed_runs_precede_the_failing_one(
        self, tmp_path, target, monkeypatch, cause, status
    ):
        def last_run() -> None:
            raise cause("third run failed")

        attempts = self._abort(monkeypatch, tmp_path, target, last_run).attempts
        assert [(entry["status"], entry["tokens"]) for entry in attempts] == [
            ("completed", 1000),
            ("completed", 1000),
            (status, None),
        ]
        assert all(entry["run_id"] for entry in attempts[:2])

    def test_an_isolation_breach_carries_every_run(self, tmp_path, target, monkeypatch):
        def last_run() -> None:
            target.write_text(target.read_text() + "# changed during the measurement\n")

        error = self._abort(monkeypatch, tmp_path, target, last_run)
        assert isinstance(error, measure_mod.IsolationBreached)
        assert [entry["tokens"] for entry in error.attempts] == [1000, 1000, 1000]


class TestFixturePreparation:
    """AC-006: the improver prepares each run's fixture through the engine's --prepare route."""

    def test_prepare_options_pass_built_in_step_first_then_operator_commands(
        self, tmp_path, monkeypatch
    ):
        captured: list[list[str]] = []

        class _Completed:
            returncode = 0
            stdout = "[{}]"
            stderr = ""

        def _fake_run(command, **keywords):
            captured.append(command)
            return _Completed()

        monkeypatch.setattr(exercises_mod.subprocess, "run", _fake_run)
        exercises_mod.run_exercise(
            tmp_path / "p.yaml",
            "a",
            tmp_path,
            "mock",
            tmp_path / "scratch",
            True,
            [],
            60,
            preparations=["/opt/tool prepare --flag"],
        )

        command = captured[0]
        prepare_values = [command[i + 1] for i, word in enumerate(command) if word == "--prepare"]
        assert prepare_values == ["/opt/tool prepare --flag"]
        assert "--unsigned-commits" in command

    def test_prepare_built_in_step_sets_commit_signing_off_in_the_fixture_repo(
        self, tmp_path, target, monkeypatch
    ):
        global_config = tmp_path / "global-gitconfig"
        global_config.write_text("[commit]\n\tgpgsign = true\n", encoding="utf-8")
        monkeypatch.setenv("GIT_CONFIG_GLOBAL", str(global_config))

        report = exercises_mod.run_exercise(
            target, "passes", tmp_path, "mock", tmp_path / "scratch", True, [], 120
        )

        local_setting = subprocess.run(
            ["git", "-C", str(Path(report["workspace"])), "config", "--local", "commit.gpgsign"],
            capture_output=True,
            text=True,
            check=False,
        )
        assert local_setting.stdout.strip() == "false"

    def test_prepare_operator_command_runs_after_the_built_in_step_on_each_fixture(
        self, tmp_path, target
    ):
        record = tmp_path / "operator-prepare.log"
        program = tmp_path / "operator-prepare.sh"
        program.write_text(
            "#!/bin/sh\n"
            f'echo "$1|$2|$ARTALIZED_EXERCISE|$(git -C "$2" config --local commit.gpgsign)" '
            f'>> "{record}"\n'
        )
        program.chmod(0o755)

        exercises_mod.run_exercise(
            target,
            "passes",
            tmp_path,
            "mock",
            tmp_path / "scratch",
            True,
            [],
            120,
            preparations=[f"{program} operator-flag"],
        )

        flag, repo_path, exercise_name, signing = record.read_text().strip().split("|")
        assert flag == "operator-flag"
        assert repo_path.endswith("/repo")
        assert exercise_name == "passes"
        assert signing == "false"

    def test_prepare_failing_operator_command_is_reported_by_name(self, tmp_path, target):
        program = tmp_path / "failing-prepare.sh"
        program.write_text("#!/bin/sh\necho 'deploy refused' >&2\nexit 3\n")
        program.chmod(0o755)

        with pytest.raises(exercises_mod.ExerciseError, match="failing-prepare.sh"):
            exercises_mod.run_exercise(
                target,
                "passes",
                tmp_path,
                "mock",
                tmp_path / "scratch",
                True,
                [],
                120,
                preparations=[str(program)],
            )

    def test_prepare_measure_variant_hands_preparations_to_every_run(
        self, tmp_path, target, monkeypatch
    ):
        seen: list[tuple[str, ...]] = []
        real_run_exercise = exercises_mod.run_exercise

        def _recording(*arguments, **keywords):
            seen.append(tuple(keywords.get("preparations", ())))
            return real_run_exercise(*arguments, **keywords)

        monkeypatch.setattr(exercises_mod, "run_exercise", _recording)
        measure_mod.measure_variant(
            target,
            exercises_mod.ExerciseSelection(target, ["passes"]),
            runs=2,
            binding_profile="mock",
            caller_workspace=tmp_path,
            timeout_seconds=120,
            preparations=["/bin/true"],
        )

        assert seen == [("/bin/true",), ("/bin/true",)]
