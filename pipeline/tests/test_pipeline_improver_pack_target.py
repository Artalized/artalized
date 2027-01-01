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

"""REQ-PLATFORM-068: the improver resolves ``<pack>:<id>`` targets and measures them under the pack."""

from __future__ import annotations

import hashlib
import json
import sys
import uuid
from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml

_REPO_ROOT = Path(__file__).resolve().parents[2]
_SCRIPTS_DIR = _REPO_ROOT / "packs" / "artalized" / "nodes" / "pipeline-improver" / "scripts"
sys.path.insert(0, str(_SCRIPTS_DIR))

import improver_exercises as exercises_mod  # noqa: E402
import improver_measure as measure_mod  # noqa: E402
import improver_pipeline  # noqa: E402

import tests._helpers as h  # noqa: E402
from tests._improver_exercise_helpers import exercise_body, write_exercises  # noqa: E402

_PACK = "targetpack"
_PIPELINE_ID = "pack-target"
_MARKER = "pack-script-ran"


def _authored_pack(workspace: Path) -> Path:
    """An authored pack whose pipeline runs a pack-relative script through ``$ARTALIZED_PACK_ROOT``."""
    pack_root = workspace / ".artalized" / "packs" / _PACK
    (pack_root / "pipelines").mkdir(parents=True)
    (pack_root / "scripts").mkdir()
    (pack_root / "manifest.json").write_text(json.dumps({"name": _PACK}))
    (pack_root / "scripts" / "emit.sh").write_text(f"#!/bin/sh\necho {_MARKER}\n")
    document = h.minimal_pipeline(
        {
            "begin": {"type": "start", "run_lane": "main"},
            "emit": {
                "type": "script",
                "command": 'sh "$ARTALIZED_PACK_ROOT/scripts/emit.sh"',
                "input": {"upstream_output": "${nodes.begin.output}"},
            },
        },
        id=_PIPELINE_ID,
    )
    pipeline_path = pack_root / "pipelines" / f"{_PIPELINE_ID}.yaml"
    pipeline_path.write_text(yaml.dump(document))
    write_exercises(
        pipeline_path,
        {
            "emits": exercise_body(
                checks=[
                    {"type": "run_status", "equals": "completed"},
                    {"type": "node_output_contains", "node": "emit", "text": _MARKER},
                ]
            )
        },
    )
    (pack_root / "pipelines" / f"{_PIPELINE_ID}.context.md").write_text("context\n")
    return pack_root


def _digest_tree(root: Path) -> dict[str, str]:
    """Digest of every file under the pack, findings sidecars included."""
    return {
        str(path.relative_to(root)): hashlib.sha256(path.read_bytes()).hexdigest()
        for path in sorted(root.rglob("*"))
        if path.is_file()
    }


@pytest.fixture
def workspace(tmp_path):
    h.write_model_mapping(tmp_path)
    return tmp_path


@pytest.fixture
def pack_root(workspace):
    return _authored_pack(workspace)


class TestResolveTarget:
    def test_pack_qualified_reference_resolves_to_the_installed_file_and_pack(
        self, workspace, pack_root
    ):
        resolved = improver_pipeline._resolve_target(workspace, f"{_PACK}:{_PIPELINE_ID}")
        assert resolved.pack == _PACK
        assert resolved.pipeline_id == _PIPELINE_ID
        assert resolved.source_path == pack_root / "pipelines" / f"{_PIPELINE_ID}.yaml"

    def test_unknown_pack_is_refused_naming_the_reference(self, workspace, pack_root):
        with pytest.raises(improver_pipeline.DriverError, match="nopack:pack-target"):
            improver_pipeline._resolve_target(workspace, f"nopack:{_PIPELINE_ID}")

    def test_unknown_id_is_refused_naming_the_reference(self, workspace, pack_root):
        with pytest.raises(improver_pipeline.DriverError, match=f"{_PACK}:ghost"):
            improver_pipeline._resolve_target(workspace, f"{_PACK}:ghost")

    def test_declared_id_mismatch_is_refused(self, workspace, pack_root):
        path = pack_root / "pipelines" / "renamed.yaml"
        document = yaml.safe_load((pack_root / "pipelines" / f"{_PIPELINE_ID}.yaml").read_text())
        document["pipeline"]["id"] = "something-else"
        path.write_text(yaml.dump(document))
        with pytest.raises(improver_pipeline.DriverError, match="something-else"):
            improver_pipeline._resolve_target(workspace, f"{_PACK}:renamed")

    def test_bare_id_still_resolves_under_the_workspace_pipelines(self, workspace):
        directory = workspace / ".artalized" / "pipelines"
        directory.mkdir(parents=True)
        path = directory / "bare-target.yaml"
        path.write_text(
            yaml.dump({"pipeline": {"id": "bare-target", "nodes": {"b": {"type": "start"}}}})
        )
        resolved = improver_pipeline._resolve_target(workspace, "bare-target")
        assert resolved.pack is None
        assert resolved.pipeline_id == "bare-target"
        assert resolved.source_path == path

    def test_bare_id_found_nowhere_is_refused(self, workspace):
        with pytest.raises(improver_pipeline.DriverError, match="nothing-here"):
            improver_pipeline._resolve_target(workspace, "nothing-here")


class TestPackIdentityOnEveryCommandLine:
    @staticmethod
    def _capture(monkeypatch, stdout: str) -> list[list[str]]:
        commands: list[list[str]] = []

        def fake_run(command, **_kwargs):
            commands.append(command)
            return SimpleNamespace(returncode=0, stdout=stdout, stderr="")

        monkeypatch.setattr(exercises_mod.subprocess, "run", fake_run)
        return commands

    def test_run_exercise_appends_pack_options(self, monkeypatch, tmp_path):
        commands = self._capture(monkeypatch, "[{}]")
        exercises_mod.run_exercise(
            tmp_path / "p.yaml",
            "ex",
            tmp_path,
            "",
            tmp_path,
            True,
            [],
            5,
            pack=_PACK,
            pack_pipeline_id=_PIPELINE_ID,
        )
        command = commands[0]
        assert command[command.index("--pack") + 1] == _PACK
        assert command[command.index("--pack-pipeline-id") + 1] == _PIPELINE_ID

    def test_run_exercise_without_pack_adds_no_option(self, monkeypatch, tmp_path):
        commands = self._capture(monkeypatch, "[{}]")
        exercises_mod.run_exercise(tmp_path / "p.yaml", "ex", tmp_path, "", tmp_path, True, [], 5)
        assert "--pack" not in commands[0]
        assert "--pack-pipeline-id" not in commands[0]

    def test_list_exercises_appends_pack(self, monkeypatch, tmp_path):
        commands = self._capture(monkeypatch, "[]")
        exercises_mod.list_exercises(tmp_path / "p.yaml", tmp_path, pack=_PACK)
        command = commands[0]
        assert command[command.index("--pack") + 1] == _PACK

    def test_measure_variant_forwards_pack_to_run_exercise(self, monkeypatch, tmp_path):
        captured: dict = {}

        def fake_run_exercise(*args, **kwargs):
            captured.update(kwargs)
            raise exercises_mod.ExerciseError("stop here")

        monkeypatch.setattr(measure_mod.exercises_mod, "run_exercise", fake_run_exercise)
        variant = tmp_path / "variant.yaml"
        variant.write_text(
            yaml.dump({"pipeline": {"id": _PIPELINE_ID, "nodes": {"b": {"type": "start"}}}})
        )
        write_exercises(variant)
        selection = exercises_mod.ExerciseSelection(variant, ["default"])
        with pytest.raises(measure_mod.MeasurementError):
            measure_mod.measure_variant(
                variant, selection, 1, "", tmp_path, pack=_PACK, pack_pipeline_id=_PIPELINE_ID
            )
        assert captured == {"pack": _PACK, "pack_pipeline_id": _PIPELINE_ID, "preparations": ()}

    def test_confirmation_run_carries_the_target_pack(self, monkeypatch, tmp_path):
        captured: dict = {}

        def fake_measure_variant(*_args, **kwargs):
            captured.update(kwargs)
            return []

        monkeypatch.setattr(improver_pipeline.measure_mod, "measure_variant", fake_measure_variant)
        session = {
            "target_pack": _PACK,
            "target_pipeline_id": _PIPELINE_ID,
            "target_path": str(tmp_path / "t.yaml"),
            "scratch_path": str(tmp_path / "s.yaml"),
            "exercise_names": ["default"],
            "runs_per_variant": 1,
            "rulebook_path": "",
            "workspace_root": str(tmp_path),
            "attempt_ledger": [],
        }
        improver_pipeline._confirm_harnessed_keep(session)
        assert captured["pack"] == _PACK
        assert captured["pack_pipeline_id"] == _PIPELINE_ID

    def test_pack_arguments_come_from_the_target_or_the_baseline(self):
        session = {
            "target_pack": "a",
            "target_pipeline_id": "t",
            "baseline_pack": "b",
            "baseline_pipeline_id": "base",
        }
        assert improver_pipeline._pack_arguments(session) == {"pack": "a", "pack_pipeline_id": "t"}
        assert improver_pipeline._pack_arguments(session, baseline=True) == {
            "pack": "b",
            "pack_pipeline_id": "base",
        }
        assert improver_pipeline._pack_arguments({"target_pipeline_id": "t"}) == {
            "pack": None,
            "pack_pipeline_id": None,
        }


class TestValidateAndBaselineOnAPackTarget:
    def _run(self, step: str, inputs: dict, workspace: Path, monkeypatch, tmp_path: Path) -> dict:
        input_file = tmp_path / f"input-{uuid.uuid4().hex}.json"
        output_file = tmp_path / f"output-{uuid.uuid4().hex}.json"
        input_file.write_text(json.dumps(inputs), encoding="utf-8")
        monkeypatch.setenv("ARTALIZED_WORKSPACE_ROOT", str(workspace))
        monkeypatch.setenv("ARTALIZED_INPUT_FILE", str(input_file))
        monkeypatch.setenv("ARTALIZED_OUTPUT_FILE", str(output_file))
        monkeypatch.setenv("ARTALIZED_PACK_ROOT", str(_REPO_ROOT / "packs" / "artalized"))
        monkeypatch.setenv("ARTALIZED_SANDBOX", "disabled")
        assert improver_pipeline.main([step]) == 0
        return json.loads(output_file.read_text(encoding="utf-8"))

    def test_validate_and_baseline_pass_and_leave_the_pack_untouched(
        self, workspace, pack_root, monkeypatch, tmp_path
    ):
        monkeypatch.setenv("ARTALIZED_RUN_ID", uuid.uuid4().hex)
        before = _digest_tree(pack_root)

        validated = self._run(
            "validate",
            {
                "target_pipeline": f"{_PACK}:{_PIPELINE_ID}",
                "runs_per_variant": "1",
                "token_budget": "200000",
            },
            workspace,
            monkeypatch,
            tmp_path,
        )
        assert validated["target_path"] == str(pack_root / "pipelines" / f"{_PIPELINE_ID}.yaml")
        scratch = Path(validated["scratch_pipeline_path"])
        assert (scratch.parent / f"{_PIPELINE_ID}.context.md").is_file()
        assert (scratch.parent / f"{_PIPELINE_ID}.exercises.json").is_file()

        session_dir = validated["session_dir"]
        baseline = self._run(
            "baseline", {"session_dir": session_dir}, workspace, monkeypatch, tmp_path
        )
        runs = json.loads(Path(baseline["baseline_path"]).read_text(encoding="utf-8"))
        assert runs and all(run["passed"] for run in runs), runs

        session = json.loads((Path(session_dir) / "session.json").read_text(encoding="utf-8"))
        assert session["target_pack"] == _PACK
        assert _digest_tree(pack_root) == before
