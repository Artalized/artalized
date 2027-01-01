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

"""Run-scoped home directories are removed with their run or their execution.

A real run's driver calls :func:`cleanup_run_home_dirs` when the run ends. An
execution that has no real run id synthesizes one, so it owns its scratch
``HOME`` and removes it when it ends, success or failure (REQ-BUG-020).
"""

import uuid
from pathlib import Path

import pytest

from artalized_pipeline.models import NodeType, PipelineNode
from artalized_pipeline.runner import (
    _NODE_TMP_ROOT,
    NodeExecutionError,
    _claude_run_home_dir,
    _oauth_session_run_dir,
    _run_home_dir,
    cleanup_run_home_dirs,
    execute_script_node,
)


@pytest.fixture
def run_id():
    generated = f"test-cleanup-home-{uuid.uuid4()}"
    yield generated
    cleanup_run_home_dirs(generated)


@pytest.fixture
def workspace(tmp_path: Path) -> Path:
    root = tmp_path / "workspace"
    root.mkdir()
    return root


def _script_node(script: str) -> PipelineNode:
    return PipelineNode(id="probe", type=NodeType.SCRIPT, script=script)


def test_cleanup_removes_every_home_directory_and_the_empty_run_directory(run_id):
    home = _run_home_dir(run_id)
    claude_home = _claude_run_home_dir(run_id)
    oauth_session = _oauth_session_run_dir(run_id)
    (home / "marker").write_text("x", encoding="utf-8")

    cleanup_run_home_dirs(run_id)

    assert not home.exists()
    assert not claude_home.exists()
    assert not oauth_session.exists()
    assert not (_NODE_TMP_ROOT / run_id).exists()


def test_cleanup_keeps_the_run_directory_while_another_entry_remains(run_id):
    home = _run_home_dir(run_id)
    other_entry = _NODE_TMP_ROOT / run_id / "node-scratch"
    other_entry.mkdir()

    cleanup_run_home_dirs(run_id)

    assert not home.exists()
    assert other_entry.is_dir()


def test_cleanup_is_a_no_op_when_nothing_was_created(run_id):
    cleanup_run_home_dirs(run_id)

    assert not (_NODE_TMP_ROOT / run_id).exists()


def test_script_node_without_a_run_id_gets_a_scratch_home_removed_when_it_ends(workspace):
    node = _script_node('echo "$HOME" && mkdir -p "$HOME/.cache" && echo x > "$HOME/.cache/x"')

    output = execute_script_node(node, workspace)

    home = Path(output.strip().splitlines()[0])
    assert not home.is_relative_to(workspace)
    assert not home.exists()
    assert list(workspace.iterdir()) == []


def test_script_node_without_a_run_id_removes_its_scratch_home_when_it_fails(workspace):
    node = _script_node('echo "$HOME" >&2; mkdir -p "$HOME/.cache"; exit 1')

    with pytest.raises(NodeExecutionError) as raised:
        execute_script_node(node, workspace)

    home = Path(str(raised.value).strip().splitlines()[-1].split()[-1])
    assert not home.is_relative_to(workspace)
    assert not home.exists()


def test_script_node_with_a_run_id_leaves_the_home_for_the_run_driver(workspace, run_id):
    node = _script_node('echo "$HOME"')

    output = execute_script_node(node, workspace, run_id=run_id)

    home = Path(output.strip().splitlines()[0])
    assert home == _run_home_dir(run_id)
    assert home.is_dir()
