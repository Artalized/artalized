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

"""REQ-SERVER-040 AC-005: a node in a home-project run is confined to the home workspace.

The home workspace sits inside the operator's home directory
(`~/.artalized/home/workspace`), which is the case that matters: a policy that
bound the workspace's parent, or `~/.artalized`, would expose the operator's home
and every other registered project. The engine does not know about the home
project; from its side a home-project run is a run whose workspace root is the
home workspace path.
"""

from dataclasses import dataclass
from pathlib import Path

import pytest

from artalized_pipeline.models import NodeType, PipelineNode
from artalized_pipeline.runner import execute_script_node
from artalized_pipeline.sandbox import SandboxPolicy, build_sandbox_argv, sandbox_available

requires_sandbox = pytest.mark.skipif(
    not sandbox_available(),
    reason="host lacks a usable bubblewrap sandbox",
)

_BIND_FLAGS = frozenset({"--bind", "--bind-try", "--ro-bind", "--ro-bind-try", "--dev-bind"})

OPERATOR_SECRET = "operator home secret"
OTHER_PROJECT_SECRET = "other project secret"
INSIDE_CONTENT = "home workspace content"


@dataclass(frozen=True)
class _HomeLayout:
    operator_home: Path
    home_workspace: Path
    other_project: Path


@pytest.fixture
def layout(tmp_path: Path, monkeypatch) -> _HomeLayout:
    operator_home = tmp_path / "home-op"
    home_workspace = operator_home / ".artalized" / "home" / "workspace"
    other_project = tmp_path / "other-project"
    home_workspace.mkdir(parents=True)
    other_project.mkdir()
    (operator_home / "secret.txt").write_text(OPERATOR_SECRET, encoding="utf-8")
    (other_project / "secret.txt").write_text(OTHER_PROJECT_SECRET, encoding="utf-8")
    (home_workspace / "inside.txt").write_text(INSIDE_CONTENT, encoding="utf-8")
    monkeypatch.setenv("HOME", str(operator_home))
    return _HomeLayout(operator_home, home_workspace, other_project)


def _bind_sources(argv: list[str]) -> list[Path]:
    return [Path(argv[index + 1]) for index, token in enumerate(argv) if token in _BIND_FLAGS]


def _exposes(bound_source: Path, target: Path) -> bool:
    return bound_source == target or bound_source in target.parents


@requires_sandbox
def test_home_project_node_cannot_read_the_operator_home_or_other_workspaces(layout):
    script = (
        f"cat {layout.operator_home / 'secret.txt'} 2>/dev/null || echo OPERATOR_DENIED\n"
        f"cat {layout.other_project / 'secret.txt'} 2>/dev/null || echo OTHER_DENIED\n"
        f"ls {layout.operator_home} 2>/dev/null\n"
        "cat inside.txt"
    )
    node = PipelineNode(id="probe", type=NodeType.SCRIPT, script=script)

    output = execute_script_node(node, layout.home_workspace)

    assert INSIDE_CONTENT in output
    assert OPERATOR_SECRET not in output
    assert OTHER_PROJECT_SECRET not in output
    assert "OPERATOR_DENIED" in output
    assert "OTHER_DENIED" in output
    assert "secret.txt" not in output


def test_home_project_policy_binds_neither_the_operator_home_nor_other_workspaces(layout):
    policy = SandboxPolicy.for_execution(
        layout.home_workspace,
        layout.home_workspace,
        home_dir=layout.operator_home.parent / "scratch-home",
    )

    sources = _bind_sources(build_sandbox_argv(policy, ["true"]))

    assert layout.home_workspace.resolve() in sources
    for protected in (
        layout.operator_home,
        layout.operator_home / ".artalized",
        layout.operator_home / "secret.txt",
        layout.other_project,
        layout.other_project / "secret.txt",
    ):
        assert not any(_exposes(source, protected.resolve()) for source in sources), protected
