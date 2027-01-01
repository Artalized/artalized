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

"""A run pins the generated packs it starts with: generated before validation, recorded, re-entered."""

import json
import os
import shutil
import sqlite3
import time
from pathlib import Path

import pytest
import yaml

import tests._helpers as h
from artalized_pipeline import engine, generated_pack_runs, generated_packs, pack_resolution
from artalized_pipeline.config_root import config_root
from artalized_pipeline.engine import PipelineStartupError, run_pipeline
from artalized_pipeline.generated_pack_runs import (
    GeneratedPackRunError,
    recorded_generated_pack_keys,
    recorded_generated_pack_scope,
)
from artalized_pipeline.generated_packs import (
    GenerationError,
    compute_generation_key,
    generated_pack_directory,
    generated_pack_store,
    remembered_generation_key,
    runtime_path_digests,
    write_run_marker,
)
from artalized_pipeline.pack_generator import generating_extensions
from artalized_pipeline.pack_resolution import (
    current_generated_pack_keys,
    generated_pack_scope,
    resolve_pack_file,
)

REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
PLATFORM_PACKS = REPOSITORY_ROOT / "packs"
GENERATOR_FIXTURES = PLATFORM_PACKS / "reference" / "generator" / "fixtures"
GENERATED_NAME = "reference-generated"
DECLARED_INPUT = ".artalized/reference-generator/input.json"
DECLARED_RUNTIME = ".artalized/reference-generator/runtime/greet.sh"
RUN_ID = "run-generated-1"


@pytest.fixture(autouse=True)
def platform_pack_source(tmp_path, monkeypatch):
    monkeypatch.setenv(pack_resolution.PACK_SOURCE_ENV_VAR, str(PLATFORM_PACKS))
    monkeypatch.setenv("HOME", str(tmp_path / "home"))


@pytest.fixture
def workspace(tmp_path) -> Path:
    root = tmp_path / "workspace"
    (root / ".artalized/reference-generator/runtime").mkdir(parents=True)
    (root / DECLARED_INPUT).write_text((GENERATOR_FIXTURES / "input.json").read_text())
    shutil.copy(GENERATOR_FIXTURES / "greet.sh", root / DECLARED_RUNTIME)
    config_root(root).joinpath("dependencies.json").write_text(json.dumps({"packs": ["reference"]}))
    h.write_model_mapping(root)
    return root


def _publish_simple_pack(workspace: Path, key: str) -> Path:
    """Publish a minimal generated pack whose one pipeline records the key it ran under."""
    directory = generated_pack_directory(workspace, GENERATED_NAME, key)
    (directory / "pipelines").mkdir(parents=True)
    (directory / "manifest.json").write_text(
        json.dumps(
            {
                "name": GENERATED_NAME,
                "version": "0.1.0",
                "supported_artalized_version": ">=0.1.0, <0.2.0",
            }
        )
    )
    body = {
        "id": "hello",
        "nodes": {"record": {"type": "script", "command": f"echo {key} > ran.txt; true"}},
    }
    (directory / "pipelines" / "hello.yaml").write_text(yaml.dump({"pipeline": body}))
    return directory


class _GenerationSpy:
    """Stands in for the sandboxed generator: publishes a simple pack and records each call."""

    def __init__(self, workspace: Path, events: list[str]) -> None:
        self.workspace = workspace
        self.events = events
        self.keys: list[str] = []

    def __call__(self, workspace_root, owner, key=None):
        resolved = key or compute_generation_key(workspace_root, owner)
        self.events.append("generate")
        self.keys.append(resolved)
        directory = generated_pack_directory(workspace_root, owner.declaration.pack, resolved)
        if not directory.is_dir():
            _publish_simple_pack(workspace_root, resolved)
        return directory


@pytest.fixture
def events() -> list[str]:
    return []


@pytest.fixture
def generation(workspace, events, monkeypatch) -> _GenerationSpy:
    spy = _GenerationSpy(workspace, events)
    monkeypatch.setattr(generated_packs, "ensure_generated_pack", spy)
    monkeypatch.setattr(generated_pack_runs, "ensure_generated_pack", spy)
    return spy


@pytest.fixture
def validation_log(events, monkeypatch) -> list[dict[str, str]]:
    """Record the generated-pack keys in force each time the engine validates a pipeline."""
    seen: list[dict[str, str]] = []
    original = engine.validate_pipeline_startup

    def spy(*arguments, **keywords):
        events.append("validate")
        seen.append(current_generated_pack_keys())
        return original(*arguments, **keywords)

    monkeypatch.setattr(engine, "validate_pipeline_startup", spy)
    return seen


def _parent_pipeline(workspace: Path, nodes: dict | None = None) -> Path:
    body = nodes or {"call": {"type": "pipeline", "pipeline": f"{GENERATED_NAME}:hello"}}
    return h.write_pipeline(workspace, h.minimal_pipeline(body, id="parent"))


def _run(workspace: Path, pipeline_path: Path, run_id: str = RUN_ID):
    store = h.make_store(workspace.parent)
    h.register(store, "parent")
    run_pipeline("parent", pipeline_path, workspace, store, run_id=run_id)
    return store


def _current_key(workspace: Path) -> str:
    return compute_generation_key(workspace, generating_extensions(workspace)[GENERATED_NAME])


class TestGenerationBeforeValidation:
    def test_a_nested_generated_pack_is_generated_before_validation_and_recorded(
        self, workspace, generation, validation_log, events
    ):
        key = _current_key(workspace)

        store = _run(workspace, _parent_pipeline(workspace))

        assert events[0] == "generate"
        assert events.index("generate") < events.index("validate")
        records = store.generated_packs_for_run(RUN_ID)
        assert list(records) == [GENERATED_NAME]
        assert records[GENERATED_NAME].generation_key == key
        assert records[GENERATED_NAME].extension == "reference"
        assert (workspace / "ran.txt").read_text().strip() == key

    def test_the_run_executes_inside_the_scope_of_the_recorded_key(
        self, workspace, generation, validation_log
    ):
        key = _current_key(workspace)

        _run(workspace, _parent_pipeline(workspace))

        assert validation_log[0] == {GENERATED_NAME: key}

    def test_the_run_marker_exists_after_start(self, workspace, generation):
        key = _current_key(workspace)

        _run(workspace, _parent_pipeline(workspace))

        marker = generated_pack_directory(workspace, GENERATED_NAME, key) / ".refs" / RUN_ID
        assert marker.is_file()

    def test_the_runtime_digests_are_recorded_with_the_run(self, workspace, generation):
        store = _run(workspace, _parent_pipeline(workspace))

        recorded = store.generated_packs_for_run(RUN_ID)[GENERATED_NAME].runtime_digests

        owner = generating_extensions(workspace)[GENERATED_NAME]
        assert recorded == runtime_path_digests(workspace, owner)
        assert set(recorded) == {DECLARED_RUNTIME}
        assert recorded[DECLARED_RUNTIME] != "missing"


class TestBrokenGenerator:
    def test_a_run_reaching_the_pack_is_refused_with_the_generators_reason(
        self, workspace, monkeypatch
    ):
        def fail(workspace_root, owner, key=None):
            raise GenerationError(owner.declaration.pack, owner.extension, "input is malformed")

        monkeypatch.setattr(generated_pack_runs, "ensure_generated_pack", fail)
        pipeline_path = _parent_pipeline(workspace)

        with pytest.raises(GeneratedPackRunError) as refusal:
            _run(workspace, pipeline_path)

        assert isinstance(refusal.value, PipelineStartupError)
        assert "reference" in str(refusal.value)
        assert "input is malformed" in str(refusal.value)
        assert not (workspace / "ran.txt").exists()

    def test_a_malformed_input_file_refuses_the_run_through_the_real_generator(self, workspace):
        (workspace / DECLARED_INPUT).write_text("{ not json")

        with pytest.raises(GeneratedPackRunError, match="reference"):
            _run(workspace, _parent_pipeline(workspace))

    def test_a_run_that_never_reaches_the_pack_is_unaffected(self, workspace):
        (workspace / DECLARED_INPUT).write_text("{ not json")
        pipeline_path = _parent_pipeline(
            workspace, {"plain": {"type": "script", "command": "printf done > plain.txt; true"}}
        )

        store = _run(workspace, pipeline_path)

        assert (workspace / "plain.txt").read_text() == "done"
        assert store.generated_packs_for_run(RUN_ID) == {}
        assert not generated_pack_store(workspace).exists()


class TestReEntry:
    def test_resume_after_an_input_change_keeps_the_recorded_key(
        self, workspace, generation, validation_log
    ):
        old_key = _current_key(workspace)
        pipeline_path = _parent_pipeline(workspace)
        _run(workspace, pipeline_path)
        (workspace / DECLARED_INPUT).write_text(json.dumps({"pipelines": ["hello", "farewell"]}))
        new_key = _current_key(workspace)
        assert new_key != old_key
        generated_before = list(generation.keys)

        _run(workspace, pipeline_path)

        assert generation.keys == generated_before
        assert new_key not in generation.keys
        assert validation_log[-1] == {GENERATED_NAME: old_key}
        assert not generated_pack_directory(workspace, GENERATED_NAME, new_key).exists()

    def test_a_nested_run_inherits_the_parents_key_without_a_second_row(
        self, workspace, generation
    ):
        store = _run(workspace, _parent_pipeline(workspace))

        assert len(generation.keys) == 1
        assert len(store.generated_packs_for_run(RUN_ID)) == 1

    def test_replay_resolves_through_the_recorded_key_with_the_inputs_deleted(
        self, workspace, generation, tmp_path
    ):
        key = _current_key(workspace)
        _run(workspace, _parent_pipeline(workspace))
        (workspace / DECLARED_INPUT).unlink()
        (workspace / DECLARED_RUNTIME).unlink()

        connection = sqlite3.connect(str(tmp_path / "state.db"))
        try:
            assert recorded_generated_pack_keys(connection, RUN_ID) == {GENERATED_NAME: key}
            with recorded_generated_pack_scope(connection, RUN_ID):
                resolved = resolve_pack_file(workspace, GENERATED_NAME, "pipelines", "hello.yaml")
        finally:
            connection.close()

        assert resolved == generated_pack_directory(workspace, GENERATED_NAME, key) / (
            "pipelines/hello.yaml"
        )

    def test_a_database_that_never_recorded_a_run_yields_no_keys(self, tmp_path):
        connection = sqlite3.connect(str(tmp_path / "empty.db"))
        try:
            assert recorded_generated_pack_keys(connection, RUN_ID) == {}
        finally:
            connection.close()


class TestInputChangeMidRun:
    def test_changing_a_generation_input_never_stops_the_run(self, workspace, generation):
        old_key = _current_key(workspace)
        pipeline_path = _parent_pipeline(
            workspace,
            {
                "mutate": {
                    "type": "script",
                    "command": f'printf \'{{"pipelines": ["other"]}}\' > {DECLARED_INPUT}; echo mutated; true',
                    "outputs": {"output": "stdout"},
                },
                "call": {
                    "type": "pipeline",
                    "pipeline": f"{GENERATED_NAME}:hello",
                    "input": {"upstream_output": "${nodes.mutate.output}"},
                },
            },
        )

        store = _run(workspace, pipeline_path)

        assert (workspace / "ran.txt").read_text().strip() == old_key
        assert _current_key(workspace) != old_key
        assert store.generated_packs_for_run(RUN_ID)[GENERATED_NAME].generation_key == old_key


class TestNothingGeneratedWithoutAGeneratingExtension:
    def test_a_workspace_without_a_generator_never_computes_a_key(self, tmp_path, monkeypatch):
        workspace = tmp_path / "plain"
        workspace.mkdir()
        h.write_model_mapping(workspace)

        def refuse(*arguments, **keywords):
            raise AssertionError("a key was computed")

        monkeypatch.setattr(generated_pack_runs, "compute_generation_key", refuse)
        pipeline_path = _parent_pipeline(
            workspace, {"plain": {"type": "script", "command": "printf done > plain.txt; true"}}
        )

        store = _run(workspace, pipeline_path)

        assert (workspace / "plain.txt").read_text() == "done"
        assert store.generated_packs_for_run(RUN_ID) == {}
        assert not generated_pack_store(workspace).exists()


class TestRunStartsOnTheContentKey:
    def test_a_run_reaching_the_pack_records_the_key_of_the_new_content_not_the_remembered_one(
        self, workspace, generation
    ):
        owner = generating_extensions(workspace)[GENERATED_NAME]
        target = workspace / DECLARED_INPUT
        settled = time.time() - 3600
        os.utime(target, (settled, settled))
        remembered = remembered_generation_key(workspace, owner)
        original = target.read_text()
        replacement = original.replace("hello", "jello")
        assert replacement != original and len(replacement) == len(original)
        target.write_text(replacement)
        os.utime(target, (settled, settled))
        assert remembered_generation_key(workspace, owner) == remembered

        store = _run(workspace, _parent_pipeline(workspace))

        recorded = store.generated_packs_for_run(RUN_ID)[GENERATED_NAME].generation_key
        assert recorded == compute_generation_key(workspace, owner)
        assert recorded != remembered


class TestStateStore:
    def test_records_round_trip_and_the_first_record_wins(self, tmp_path):
        store = h.make_store(tmp_path)

        store.record_generated_pack("run-a", "pack-x", "ext", "k1", {"a.sh": "abc"})
        store.record_generated_pack("run-a", "pack-x", "ext", "k2", {"a.sh": "def"})
        store.record_generated_pack("run-b", "pack-x", "ext", "k3", {})

        first = store.generated_packs_for_run("run-a")["pack-x"]
        assert (first.generation_key, first.runtime_digests) == ("k1", {"a.sh": "abc"})
        assert store.generated_packs_for_run("run-b")["pack-x"].generation_key == "k3"

    def test_deleting_a_run_drops_only_its_records(self, tmp_path):
        store = h.make_store(tmp_path)
        store.record_generated_pack("run-a", "pack-x", "ext", "k1", {})
        store.record_generated_pack("run-b", "pack-x", "ext", "k1", {})

        store.delete_generated_packs_for_run("run-a")

        assert store.generated_packs_for_run("run-a") == {}
        assert list(store.generated_packs_for_run("run-b")) == ["pack-x"]


class TestRuntimePathDigestsAndMarkers:
    def test_a_missing_runtime_file_is_recorded_as_missing(self, workspace):
        owner = generating_extensions(workspace)[GENERATED_NAME]
        (workspace / DECLARED_RUNTIME).unlink()

        assert runtime_path_digests(workspace, owner) == {DECLARED_RUNTIME: "missing"}

    def test_the_marker_directory_is_not_part_of_the_resolved_pack(self, workspace):
        key = "c" * 32
        directory = _publish_simple_pack(workspace, key)

        marker = write_run_marker(workspace, GENERATED_NAME, key, "run-z")

        assert marker == directory / ".refs" / "run-z"
        assert marker.read_bytes() == b""
        with generated_pack_scope({GENERATED_NAME: key}):
            assert resolve_pack_file(workspace, GENERATED_NAME, ".refs", "run-z") is None
