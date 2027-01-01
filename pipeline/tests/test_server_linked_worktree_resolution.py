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

"""The server's pack resolver reads a linked worktree through the workspace's config root (REQ-BUG-029).

Mirrors the engine's resolution tests against `artalized_server.pack_resolution`. They live
beside the engine tests because the server and engine test suites each hold a `tests`
package and cannot be collected by one pytest call; the server is a dev dependency here.
"""

import json
from pathlib import Path

import pytest

from artalized_pipeline.config_root import (
    bind_config_root,
    config_root,
    register_workspace,
    unbind_config_root,
)
from artalized_pipeline.generated_packs import compute_generation_key, generated_pack_directory
from artalized_pipeline.pack_generator import generating_extensions
from artalized_server import pack_resolution
from artalized_server.pack_resolution import (
    GeneratedPackKeyError,
    authored_pack_source,
    fetched_pack_source,
    generated_pack_scope,
    pack_roots,
    resolve_pack_file,
)
from tests._helpers import add_linked_worktree

REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
PLATFORM_PACKS = REPOSITORY_ROOT / "packs"
GENERATED_NAME = "reference-generated"


@pytest.fixture(autouse=True)
def platform_pack_source(tmp_path, monkeypatch):
    monkeypatch.setenv(pack_resolution.PACK_SOURCE_ENV_VAR, str(PLATFORM_PACKS))
    monkeypatch.setenv("HOME", str(tmp_path / "home"))


@pytest.fixture
def workspace(tmp_path) -> Path:
    root = tmp_path / "workspace"
    (root / ".artalized" / "reference-generator").mkdir(parents=True)
    (root / ".artalized" / "reference-generator" / "input.json").write_text("{}")
    (root / ".artalized" / "dependencies.json").write_text(json.dumps({"packs": ["reference"]}))
    return root


def _publish(workspace: Path) -> tuple[str, Path]:
    owner = generating_extensions(workspace)[GENERATED_NAME]
    key = compute_generation_key(workspace, owner)
    key_directory = generated_pack_directory(workspace, GENERATED_NAME, key)
    (key_directory / "pipelines").mkdir(parents=True)
    (key_directory / "manifest.json").write_text(json.dumps({"name": GENERATED_NAME}))
    (key_directory / "pipelines" / "hello.yaml").write_text("pipeline: {}\n")
    return key, key_directory


def test_the_refusal_names_the_directory_looked_in_and_the_config_root_it_came_from(workspace):
    _publish(workspace)
    missing_key = "0" * 32
    missing_directory = generated_pack_directory(workspace, GENERATED_NAME, missing_key)

    with generated_pack_scope({GENERATED_NAME: missing_key}):
        with pytest.raises(GeneratedPackKeyError) as refusal:
            pack_roots(workspace, GENERATED_NAME)

    assert str(missing_directory) in str(refusal.value)
    assert f"config root {config_root(workspace)}" in str(refusal.value)
    assert "removed after the run started" not in str(refusal.value)


def test_a_linked_worktree_reads_the_generated_pack_of_an_external_config_root(workspace, tmp_path):
    configuration = tmp_path / "external"
    configuration.mkdir()
    (configuration / "dependencies.json").write_text(json.dumps({"packs": ["reference"]}))
    (workspace / ".artalized" / "dependencies.json").unlink()
    bind_config_root(workspace, configuration)
    try:
        key, key_directory = _publish(workspace)
        worktree = add_linked_worktree(workspace)

        with generated_pack_scope({GENERATED_NAME: key}):
            resolved = resolve_pack_file(worktree, GENERATED_NAME, "pipelines", "hello.yaml")
            roots = pack_roots(worktree, GENERATED_NAME)
        assert config_root(worktree) == configuration.resolve()
        assert authored_pack_source(worktree) == authored_pack_source(workspace)
        assert fetched_pack_source(worktree) == fetched_pack_source(workspace)
    finally:
        unbind_config_root(workspace)

    assert resolved == key_directory / "pipelines" / "hello.yaml"
    assert roots == [key_directory]
    assert not (worktree / ".artalized" / "packs-generated").exists()


def test_a_linked_worktree_reads_the_generated_pack_of_an_in_repository_config_root(workspace):
    register_workspace(workspace)
    try:
        key, key_directory = _publish(workspace)
        worktree = add_linked_worktree(workspace)
        (worktree / ".artalized").mkdir()
        (worktree / ".artalized" / "dependencies.json").write_text(
            json.dumps({"packs": ["reference"]})
        )

        with generated_pack_scope({GENERATED_NAME: key}):
            resolved = resolve_pack_file(worktree, GENERATED_NAME, "pipelines", "hello.yaml")
    finally:
        unbind_config_root(workspace)

    assert resolved == key_directory / "pipelines" / "hello.yaml"
    assert not (worktree / ".artalized" / "packs-generated").exists()


def test_a_linked_worktree_of_a_registered_default_root_project_resolves_to_its_root(workspace):
    bind_config_root(workspace, workspace / ".artalized")
    try:
        worktree = add_linked_worktree(workspace)

        assert config_root(worktree) == (workspace / ".artalized").resolve()
    finally:
        unbind_config_root(workspace)
