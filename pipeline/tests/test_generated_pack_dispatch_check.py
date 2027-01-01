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

"""A generated pack's node is refused when a runtime file changed since its run started."""

import json
import re
import shutil
from contextlib import contextmanager
from pathlib import Path

import pytest
import yaml

import tests._helpers as h
from artalized_pipeline import generated_pack_runs, generated_packs, pack_resolution
from artalized_pipeline.config_root import config_root
from artalized_pipeline.engine import run_pipeline
from artalized_pipeline.generated_pack_dispatch import (
    GeneratedRuntimePathChanged,
    check_generated_runtime_paths,
    generated_runtime_digest_scope,
)
from artalized_pipeline.generated_packs import (
    compute_generation_key,
    generated_pack_directory,
    runtime_path_digests,
)
from artalized_pipeline.models import NodeType, PipelineNode
from artalized_pipeline.pack_generator import generating_extensions
from artalized_pipeline.pack_resolution import generated_pack_scope
from artalized_pipeline.patched_assets import (
    PATCHABLE_CONTEXT_FILENAME,
    find_patched_copy,
    patched_copy_directory,
    record_patched_copy_keys,
)
from artalized_pipeline.runner import NodeExecutionError

REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
PLATFORM_PACKS = REPOSITORY_ROOT / "packs"
GENERATOR_FIXTURES = PLATFORM_PACKS / "reference" / "generator" / "fixtures"
GENERATED_NAME = "reference-generated"
DECLARED_INPUT = ".artalized/reference-generator/input.json"
DECLARED_RUNTIME = ".artalized/reference-generator/runtime/greet.sh"
RUN_ID = "run-dispatch-1"


@pytest.fixture(autouse=True)
def platform_pack_source(tmp_path, monkeypatch):
    monkeypatch.setenv(pack_resolution.PACK_SOURCE_ENV_VAR, str(PLATFORM_PACKS))
    monkeypatch.setenv("HOME", str(tmp_path / "home"))


def _build_workspace(root: Path) -> Path:
    (root / ".artalized/reference-generator/runtime").mkdir(parents=True)
    (root / DECLARED_INPUT).write_text((GENERATOR_FIXTURES / "input.json").read_text())
    shutil.copy(GENERATOR_FIXTURES / "greet.sh", root / DECLARED_RUNTIME)
    config_root(root).joinpath("dependencies.json").write_text(json.dumps({"packs": ["reference"]}))
    h.write_model_mapping(root)
    return root


@pytest.fixture
def workspace(tmp_path) -> Path:
    return _build_workspace(tmp_path / "workspace")


@pytest.fixture
def owner(workspace):
    return generating_extensions(workspace)[GENERATED_NAME]


@pytest.fixture
def key(workspace, owner) -> str:
    return compute_generation_key(workspace, owner)


@pytest.fixture
def store(tmp_path, workspace, owner, key):
    state = h.make_store(tmp_path)
    state.record_generated_pack(
        RUN_ID, GENERATED_NAME, owner.extension, key, runtime_path_digests(workspace, owner)
    )
    return state


def _runtime_node() -> PipelineNode:
    return PipelineNode(
        id="runtime_greeting", type=NodeType.SCRIPT, script=f"sh {DECLARED_RUNTIME} hello"
    )


def _unrelated_node() -> PipelineNode:
    return PipelineNode(id="declared_executable", type=NodeType.SCRIPT, script="reference-greet hi")


def _check(
    store, directory: Path, node: PipelineNode | None = None, pack: str | None = GENERATED_NAME
):
    check_generated_runtime_paths(node or _runtime_node(), pack, directory)


@contextmanager
def _run_scope(store, key: str):
    """Enter the scopes a run re-enters from its record: the key and the runtime digests."""
    records = store.generated_packs_for_run(RUN_ID)
    digests = {pack: record.runtime_digests for pack, record in records.items()}
    with generated_pack_scope({GENERATED_NAME: key}), generated_runtime_digest_scope(digests):
        yield


class TestRuntimePathCheck:
    def test_an_unchanged_runtime_path_dispatches(self, workspace, key, store):
        with _run_scope(store, key):
            _check(store, workspace)

    def test_a_modified_runtime_path_refuses_naming_path_and_both_digests(
        self, workspace, owner, key, store
    ):
        recorded = runtime_path_digests(workspace, owner)[DECLARED_RUNTIME]
        (workspace / DECLARED_RUNTIME).write_text("echo tampered\n")
        found = runtime_path_digests(workspace, owner)[DECLARED_RUNTIME]

        with _run_scope(store, key):
            with pytest.raises(GeneratedRuntimePathChanged) as refusal:
                _check(store, workspace)

        message = str(refusal.value)
        assert DECLARED_RUNTIME in message
        assert recorded in message
        assert found in message

    def test_a_missing_runtime_path_refuses_saying_missing(self, workspace, key, store):
        (workspace / DECLARED_RUNTIME).unlink()

        with _run_scope(store, key):
            with pytest.raises(GeneratedRuntimePathChanged, match="missing"):
                _check(store, workspace)

    def test_restoring_the_content_dispatches_again(self, workspace, key, store):
        original = (workspace / DECLARED_RUNTIME).read_text()
        (workspace / DECLARED_RUNTIME).write_text("echo tampered\n")
        with _run_scope(store, key):
            with pytest.raises(GeneratedRuntimePathChanged):
                _check(store, workspace)

            (workspace / DECLARED_RUNTIME).write_text(original)

            _check(store, workspace)

    def test_a_node_naming_no_runtime_path_is_checked_against_every_declared_path(
        self, workspace, key, store
    ):
        (workspace / DECLARED_RUNTIME).write_text("echo tampered\n")

        with _run_scope(store, key):
            with pytest.raises(GeneratedRuntimePathChanged, match="greet.sh"):
                _check(store, workspace, _unrelated_node())

    def test_a_linked_worktree_without_the_inputs_dispatches_when_the_runtime_matches(
        self, tmp_path, workspace, key, store
    ):
        worktree = tmp_path / "linked-worktree"
        (worktree / ".artalized/reference-generator/runtime").mkdir(parents=True)
        shutil.copy(workspace / DECLARED_RUNTIME, worktree / DECLARED_RUNTIME)
        assert not (worktree / DECLARED_INPUT).exists()

        with _run_scope(store, key):
            _check(store, worktree)

    def test_a_linked_worktree_without_the_runtime_path_is_refused(self, tmp_path, key, store):
        worktree = tmp_path / "bare-worktree"
        worktree.mkdir()

        with _run_scope(store, key):
            with pytest.raises(GeneratedRuntimePathChanged, match="missing"):
                _check(store, worktree)

    def test_changing_a_generation_input_mid_run_never_refuses(self, workspace, key, store):
        (workspace / DECLARED_INPUT).write_text(json.dumps({"pipelines": ["hello", "farewell"]}))

        with _run_scope(store, key):
            _check(store, workspace)

    def test_a_node_outside_a_generated_pack_is_never_checked(self, workspace, key, store):
        (workspace / DECLARED_RUNTIME).write_text("echo tampered\n")

        with _run_scope(store, key):
            _check(store, workspace, pack="reference")
            _check(store, workspace, pack=None)

    def test_a_run_that_recorded_nothing_is_never_checked(self, tmp_path, workspace, key):
        (workspace / DECLARED_RUNTIME).write_text("echo tampered\n")
        empty_store = h.make_store(tmp_path / "other")

        with _run_scope(empty_store, key):
            _check(empty_store, workspace)


def _publish_simple_pack(workspace_root, owner, key=None):
    """Stand in for the sandboxed generator: publish a pack whose pipeline runs one script."""
    resolved = key or compute_generation_key(workspace_root, owner)
    directory = generated_pack_directory(workspace_root, owner.declaration.pack, resolved)
    if not directory.is_dir():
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
            "nodes": {"record": {"type": "script", "command": "echo ok > ran.txt; true"}},
        }
        (directory / "pipelines" / "hello.yaml").write_text(yaml.dump({"pipeline": body}))
    return directory


class TestRunRefusal:
    @pytest.fixture(autouse=True)
    def simple_generation(self, monkeypatch):
        monkeypatch.setattr(generated_packs, "ensure_generated_pack", _publish_simple_pack)
        monkeypatch.setattr(generated_pack_runs, "ensure_generated_pack", _publish_simple_pack)

    def _parent(self, workspace: Path) -> Path:
        tamper = f"echo tampered >> {DECLARED_RUNTIME}; true"
        body = {
            "tamper": {
                "type": "script",
                "command": f"{tamper.removesuffix('; true')}; echo tampered; true",
                "outputs": {"output": "stdout"},
            },
            "call": {
                "type": "pipeline",
                "pipeline": f"{GENERATED_NAME}:hello",
                "input": {"upstream_output": "${nodes.tamper.output}"},
            },
        }
        return h.write_pipeline(workspace, h.minimal_pipeline(body, id="parent"))

    def test_a_run_refuses_the_node_then_resumes_after_the_content_is_restored(
        self, tmp_path, workspace
    ):
        original = (workspace / DECLARED_RUNTIME).read_text()
        pipeline_path = self._parent(workspace)
        store = h.make_store(tmp_path)
        h.register(store, "parent")

        with pytest.raises(NodeExecutionError, match=re.escape(DECLARED_RUNTIME)):
            run_pipeline("parent", pipeline_path, workspace, store, run_id=RUN_ID)

        assert not (workspace / "ran.txt").exists()

        (workspace / DECLARED_RUNTIME).write_text(original)
        run_pipeline("parent", pipeline_path, workspace, store, run_id=RUN_ID)

        assert (workspace / "ran.txt").read_text().strip() == "ok"

    @pytest.fixture
    def unconfined(self, monkeypatch):
        """A confined node cannot remove its own worktree: the sandbox holds it as a mount."""
        monkeypatch.setenv("ARTALIZED_SANDBOX", "disabled")

    def _run_from_a_worktree_the_pipeline_ends(
        self, tmp_path: Path, workspace: Path, ending_command: str
    ) -> None:
        """Run a pipeline launched inside a linked worktree whose first node takes it away."""
        worktree = h.add_linked_worktree(workspace)
        (worktree / ".artalized/reference-generator/runtime").mkdir(parents=True)
        shutil.copy(workspace / DECLARED_RUNTIME, worktree / DECLARED_RUNTIME)
        body = {
            "deliver": {
                "type": "script",
                "command": f"cd '{workspace}' && {ending_command} '{worktree}' && echo gone",
                "outputs": {"output": "stdout"},
            },
            "call": {
                "type": "pipeline",
                "pipeline": f"{GENERATED_NAME}:hello",
                "input": {"upstream_output": "${nodes.deliver.output}"},
            },
        }
        pipeline_path = h.write_pipeline(workspace, h.minimal_pipeline(body, id="parent"))
        store = h.make_store(tmp_path)
        h.register(store, "parent")
        run_pipeline("parent", pipeline_path, workspace, store, run_id=RUN_ID, exec_root=worktree)

    def test_a_run_whose_pipeline_removes_its_own_worktree_finishes_in_the_workspace(
        self, tmp_path, workspace, unconfined
    ):
        self._run_from_a_worktree_the_pipeline_ends(
            tmp_path, workspace, "git worktree remove --force"
        )

        assert (workspace / "ran.txt").read_text().strip() == "ok"

    def test_a_worktree_deleted_behind_gits_back_still_refuses_the_node(
        self, tmp_path, workspace, unconfined
    ):
        with pytest.raises(NodeExecutionError, match="missing"):
            self._run_from_a_worktree_the_pipeline_ends(tmp_path, workspace, "rm -rf")

        assert not (workspace / "ran.txt").exists()


class TestPatchedCopyKeys:
    def _node(self) -> PipelineNode:
        return PipelineNode(id="repaired", type=NodeType.AGENT, prompt="p")

    def _write_copy(self, workspace: Path) -> None:
        directory = patched_copy_directory(workspace, RUN_ID, "repaired")
        directory.mkdir(parents=True)
        (directory / PATCHABLE_CONTEXT_FILENAME).write_text("patched")

    def test_a_copy_recorded_under_one_key_is_not_applied_under_another(self, workspace):
        self._write_copy(workspace)
        record_patched_copy_keys(workspace, RUN_ID, "repaired", None, {GENERATED_NAME: "key-a"})

        with generated_pack_scope({GENERATED_NAME: "key-b"}):
            assert find_patched_copy(workspace, RUN_ID, self._node()) is None
        with generated_pack_scope({GENERATED_NAME: "key-a"}):
            assert find_patched_copy(workspace, RUN_ID, self._node()) is not None

    def test_the_first_application_records_the_key_in_force(self, workspace):
        self._write_copy(workspace)
        with generated_pack_scope({GENERATED_NAME: "key-a"}):
            assert find_patched_copy(workspace, RUN_ID, self._node()) is not None

        with generated_pack_scope({GENERATED_NAME: "key-b"}):
            assert find_patched_copy(workspace, RUN_ID, self._node()) is None

    def test_a_copy_outside_any_generated_pack_is_unaffected(self, workspace):
        self._write_copy(workspace)

        assert find_patched_copy(workspace, RUN_ID, self._node()) is not None
        with generated_pack_scope({GENERATED_NAME: "key-b"}):
            assert find_patched_copy(workspace, RUN_ID, self._node()) is not None
