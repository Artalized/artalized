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

"""REQ-PLATFORM-068: a pipeline file outside its pack runs under an explicit ``--pack`` identity."""

import hashlib
import json
import shutil
from pathlib import Path

import pytest
import yaml

import tests._helpers as h
from artalized_pipeline.cli import main
from artalized_pipeline.engine import PipelineStartupError
from artalized_pipeline.engine_config import EXERCISE_GENERATED_EXECUTABLES_ENV_VAR
from artalized_pipeline.exercise_run import build_engine_command, run_exercise
from artalized_pipeline.pack_resolution import (
    PackIdentityError,
    declared_pipeline_pack,
    pack_of_pipeline_path,
)

_PACK = "identitypack"
_PIPELINE_ID = "identity-pipeline"
_SCRIPT_MARKER = "pack-script-ran"
_REPO_ROOT = Path(__file__).resolve().parents[2]
_REFERENCE_PIPELINE = _REPO_ROOT / "packs" / "reference" / "pipelines" / "example-exercises.yaml"

_EXERCISE = {
    "trigger_inputs": {},
    "workspace_snapshot": {"recipe": {"commits": [{"message": "init", "files": {"a.txt": "one"}}]}},
    "checks": [
        {"type": "run_status", "equals": "completed"},
        {"type": "node_output_contains", "node": "emit", "text": _SCRIPT_MARKER},
    ],
}


def _authored_pack(workspace: Path, pack: str = _PACK) -> Path:
    """An authored pack whose pipeline runs a pack-relative script through ``$ARTALIZED_PACK_ROOT``."""
    pack_root = workspace / ".artalized" / "packs" / pack
    (pack_root / "pipelines").mkdir(parents=True)
    (pack_root / "scripts").mkdir()
    (pack_root / "manifest.json").write_text(json.dumps({"name": pack}))
    (pack_root / "scripts" / "emit.sh").write_text(f"#!/bin/sh\necho {_SCRIPT_MARKER}\n")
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
    (pack_root / "pipelines" / f"{_PIPELINE_ID}.yaml").write_text(yaml.dump(document))
    return pack_root


def _scratch_variant(workspace: Path, pack_root: Path) -> Path:
    """Copy the pack's pipeline to an improver scratch directory, outside any pack."""
    scratch = workspace / ".artalized" / "improver" / "run-1" / "scratch"
    scratch.mkdir(parents=True)
    variant = scratch / f"{_PIPELINE_ID}.yaml"
    shutil.copy2(pack_root / "pipelines" / f"{_PIPELINE_ID}.yaml", variant)
    (scratch / f"{_PIPELINE_ID}.exercises.json").write_text(
        json.dumps({"schema_version": 1, "exercises": {"emits": _EXERCISE}})
    )
    return variant


def _digest_tree(root: Path) -> dict[str, str]:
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


@pytest.fixture
def variant(workspace, pack_root):
    return _scratch_variant(workspace, pack_root)


class TestDeclaredPipelinePack:
    def test_location_derives_no_pack_for_a_scratch_variant(self, workspace, variant):
        assert pack_of_pipeline_path(workspace, variant) is None

    def test_declaration_makes_the_pack_visible_and_is_scoped(self, workspace, variant):
        with declared_pipeline_pack(workspace, variant, _PACK):
            assert pack_of_pipeline_path(workspace, variant) == _PACK
        assert pack_of_pipeline_path(workspace, variant) is None

    def test_no_pack_declares_nothing(self, workspace, variant):
        with declared_pipeline_pack(workspace, variant, None):
            assert pack_of_pipeline_path(workspace, variant) is None

    def test_same_pack_as_derived_is_a_no_op(self, workspace, pack_root):
        installed = pack_root / "pipelines" / f"{_PIPELINE_ID}.yaml"
        with declared_pipeline_pack(workspace, installed, _PACK):
            assert pack_of_pipeline_path(workspace, installed) == _PACK

    def test_unknown_pack_is_refused_naming_the_pack(self, workspace, variant):
        with pytest.raises(PackIdentityError, match="'nosuchpack'"):
            with declared_pipeline_pack(workspace, variant, "nosuchpack"):
                pass

    def test_pack_shipping_no_such_pipeline_is_refused(self, workspace, variant):
        _authored_pack(workspace, "otherpack")
        (
            workspace / ".artalized" / "packs" / "otherpack" / "pipelines" / f"{_PIPELINE_ID}.yaml"
        ).unlink()
        with pytest.raises(PackIdentityError, match=f"ships no pipelines/{_PIPELINE_ID}.yaml"):
            with declared_pipeline_pack(workspace, variant, "otherpack"):
                pass

    def test_file_already_in_another_pack_is_refused(self, workspace, pack_root):
        other_root = _authored_pack(workspace, "otherpack")
        installed = pack_root / "pipelines" / f"{_PIPELINE_ID}.yaml"
        with pytest.raises(PackIdentityError, match="already sits in pack 'identitypack'"):
            with declared_pipeline_pack(workspace, installed, "otherpack"):
                pass
        assert other_root.is_dir()


def _harness_variant(workspace: Path, variant: Path) -> Path:
    """A variant whose own pipeline.id differs from the pack's shipped id, like an improver harness."""
    document = yaml.safe_load(variant.read_text())
    document["pipeline"]["id"] = f"{_PIPELINE_ID}--harness"
    harness = variant.parent / f"{_PIPELINE_ID}--harness.yaml"
    harness.write_text(yaml.dump(document))
    shutil.copy2(
        variant.parent / f"{_PIPELINE_ID}.exercises.json",
        variant.parent / f"{_PIPELINE_ID}--harness.exercises.json",
    )
    return harness


class TestPackPipelineId:
    def test_own_id_not_shipped_is_refused_without_the_explicit_id(self, workspace, variant):
        harness = _harness_variant(workspace, variant)
        with pytest.raises(PackIdentityError, match="--harness.yaml"):
            with declared_pipeline_pack(workspace, harness, _PACK):
                pass

    def test_explicit_id_validates_against_the_shipped_pipeline(self, workspace, variant):
        harness = _harness_variant(workspace, variant)
        with declared_pipeline_pack(workspace, harness, _PACK, _PIPELINE_ID):
            assert pack_of_pipeline_path(workspace, harness) == _PACK

    def test_explicit_id_the_pack_does_not_ship_is_refused(self, workspace, variant):
        with pytest.raises(PackIdentityError, match="ships no pipelines/ghost.yaml"):
            with declared_pipeline_pack(workspace, variant, _PACK, "ghost"):
                pass

    def test_exercise_run_accepts_the_explicit_id(self, workspace, variant):
        harness = _harness_variant(workspace, variant)
        report = run_exercise(
            workspace, harness, "emits", pack=_PACK, pack_pipeline_id=_PIPELINE_ID
        )
        assert report.passed, report.to_dict()

    def test_worker_command_forwards_the_explicit_id(self, tmp_path):
        command = build_engine_command(
            tmp_path / "p.yaml",
            tmp_path,
            tmp_path / "s.db",
            "run-1",
            None,
            {},
            pack="x",
            pack_pipeline_id="base",
        )
        assert command[command.index("--pack-pipeline-id") + 1] == "base"


class TestExerciseRunWithPack:
    def test_variant_passes_with_pack_and_fails_without(self, workspace, variant):
        with_pack = run_exercise(workspace, variant, "emits", pack=_PACK)
        assert with_pack.passed, with_pack.to_dict()
        assert _SCRIPT_MARKER in with_pack.node_outputs["emit"]

        without_pack = run_exercise(workspace, variant, "emits")
        assert not without_pack.passed

    def test_reference_variant_needs_the_pack_to_start(self, workspace, tmp_path):
        scratch = workspace / ".artalized" / "improver" / "run-2" / "scratch"
        scratch.mkdir(parents=True)
        for suffix in (".yaml", ".exercises.json"):
            shutil.copy2(
                _REFERENCE_PIPELINE.parent / f"example-exercises{suffix}",
                scratch / f"example-exercises{suffix}",
            )
        variant = scratch / "example-exercises.yaml"

        with pytest.raises(PipelineStartupError):
            run_exercise(workspace, variant, "routine-request")

        report = run_exercise(workspace, variant, "routine-request", pack="reference")
        assert report.passed, report.to_dict()

    def test_a_copied_pipeline_keeps_the_identity_that_admits_the_packs_executables(
        self, workspace, pack_root, monkeypatch
    ):
        generator = {
            "pack": "identity-generated",
            "command": ["true", "{output}"],
            "executables": ["identity-tool"],
        }
        (pack_root / "manifest.json").write_text(
            json.dumps({"name": _PACK, "generator": generator})
        )
        (workspace / ".artalized" / "dependencies.json").write_text(json.dumps({"packs": [_PACK]}))
        document = yaml.safe_load((pack_root / "pipelines" / f"{_PIPELINE_ID}.yaml").read_text())
        document["pipeline"]["nodes"]["emit"]["capabilities"] = {"executables": ["identity-tool"]}
        pipelines = workspace / ".artalized" / "pipelines"
        pipelines.mkdir()
        copied = pipelines / f"{_PIPELINE_ID}.yaml"
        copied.write_text(yaml.dump(document))
        (pipelines / f"{_PIPELINE_ID}.exercises.json").write_text(
            json.dumps({"schema_version": 1, "exercises": {"emits": _EXERCISE}})
        )
        monkeypatch.setenv(EXERCISE_GENERATED_EXECUTABLES_ENV_VAR, "granted")

        report = run_exercise(workspace, copied, "emits", pack=_PACK)

        assert report.passed, report.to_dict()

    def test_the_installed_pack_is_left_byte_identical(self, workspace, pack_root, variant):
        before = _digest_tree(pack_root)
        assert run_exercise(workspace, variant, "emits", pack=_PACK).passed
        assert _digest_tree(pack_root) == before

    def test_unknown_pack_fails_fast_naming_it(self, workspace, variant):
        with pytest.raises(PackIdentityError, match="'unknown'"):
            run_exercise(workspace, variant, "emits", pack="unknown")

    def test_pack_lacking_the_pipeline_fails_fast(self, workspace, variant):
        _authored_pack(workspace, "otherpack")
        (
            workspace / ".artalized" / "packs" / "otherpack" / "pipelines" / f"{_PIPELINE_ID}.yaml"
        ).unlink()
        with pytest.raises(PackIdentityError, match="otherpack"):
            run_exercise(workspace, variant, "emits", pack="otherpack")

    def test_file_inside_another_pack_is_refused(self, workspace, pack_root):
        _authored_pack(workspace, "otherpack")
        installed = pack_root / "pipelines" / f"{_PIPELINE_ID}.yaml"
        with pytest.raises(PackIdentityError, match="already sits in pack"):
            run_exercise(workspace, installed, "emits", pack="otherpack")


class TestBuildEngineCommand:
    def test_pack_is_forwarded_to_the_worker(self, tmp_path):
        command = build_engine_command(
            tmp_path / "p.yaml", tmp_path, tmp_path / "s.db", "run-1", None, {}, pack="x"
        )
        assert command[command.index("--pack") + 1] == "x"

    def test_no_pack_adds_no_option(self, tmp_path):
        command = build_engine_command(
            tmp_path / "p.yaml", tmp_path, tmp_path / "s.db", "run-1", None, {}
        )
        assert "--pack" not in command


class TestExerciseCli:
    def _argv(self, monkeypatch, *args):
        monkeypatch.setattr("sys.argv", ["artalized-engine", "exercise", *args])

    def test_run_with_pack_passes(self, workspace, variant, monkeypatch, capsys):
        self._argv(
            monkeypatch,
            "run",
            str(variant),
            "emits",
            "--pack",
            _PACK,
            "--workspace",
            str(workspace),
        )
        with pytest.raises(SystemExit) as exc_info:
            main()
        assert exc_info.value.code == 0, capsys.readouterr()

    def test_run_with_unknown_pack_exits_non_zero_naming_it(
        self, workspace, variant, monkeypatch, capsys
    ):
        self._argv(
            monkeypatch,
            "run",
            str(variant),
            "emits",
            "--pack",
            "unknown",
            "--workspace",
            str(workspace),
        )
        with pytest.raises(SystemExit) as exc_info:
            main()
        assert exc_info.value.code == 1
        assert "'unknown'" in capsys.readouterr().err

    def test_list_accepts_pack_and_rows_carry_binding_profile(
        self, workspace, variant, monkeypatch, capsys
    ):
        self._argv(
            monkeypatch,
            "list",
            str(variant),
            "--pack",
            _PACK,
            "--workspace",
            str(workspace),
            "--format",
            "json",
        )
        main()
        rows = json.loads(capsys.readouterr().out)
        assert rows[0]["name"] == "emits"
        assert "binding_profile" in rows[0]
