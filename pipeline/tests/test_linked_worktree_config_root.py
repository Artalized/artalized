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

"""A node whose working directory is a linked worktree keeps the workspace's config root (REQ-BUG-029).

Acme breakdown provisions `.worktrees/<TAG>-<slug>` mid-run and moves the next
node into it. The run pinned its generated packs under the workspace's config root, so
the node must read them there rather than under the worktree's own `.artalized`.
"""

import json
import shutil
import subprocess
from pathlib import Path

import pytest
import yaml

import tests._helpers as h
from artalized_pipeline import generated_pack_runs, generated_packs, pack_resolution, runner
from artalized_pipeline.config_root import (
    bind_config_root,
    config_root,
    unbind_config_root,
)
from artalized_pipeline.engine import run_pipeline
from artalized_pipeline.generated_packs import compute_generation_key, generated_pack_directory
from artalized_pipeline.pack_generator import generating_extensions

REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
PLATFORM_PACKS = REPOSITORY_ROOT / "packs"
GENERATOR_FIXTURES = PLATFORM_PACKS / "reference" / "generator" / "fixtures"
GENERATED_NAME = "reference-generated"
DECLARED_INPUT = ".artalized/reference-generator/input.json"
DECLARED_RUNTIME = ".artalized/reference-generator/runtime/greet.sh"
RUN_ID = "run-worktree-1"
WORKTREE_NAME = "feature"


@pytest.fixture(autouse=True)
def platform_pack_source(tmp_path, monkeypatch):
    monkeypatch.setenv(pack_resolution.PACK_SOURCE_ENV_VAR, str(PLATFORM_PACKS))
    monkeypatch.setenv("HOME", str(tmp_path / "home"))


@pytest.fixture(params=["external", "in_repository"])
def workspace(request, tmp_path) -> Path:
    """A git workspace with a generator declaration, its config root external or in the repository."""
    root = tmp_path / "workspace"
    (root / ".artalized/reference-generator/runtime").mkdir(parents=True)
    (root / DECLARED_INPUT).write_text((GENERATOR_FIXTURES / "input.json").read_text())
    shutil.copy(GENERATOR_FIXTURES / "greet.sh", root / DECLARED_RUNTIME)
    if request.param == "external":
        bind_config_root(root, tmp_path / "external-config")
    declaration = json.dumps({"packs": ["reference"]})
    config_root(root).mkdir(parents=True, exist_ok=True)
    config_root(root).joinpath("dependencies.json").write_text(declaration)
    # The repository tracks its declaration, so every worktree carries a copy of it even
    # when the live config root is external.
    (root / ".artalized" / "dependencies.json").write_text(declaration)
    h.write_model_mapping(root)
    yield root
    unbind_config_root(root)


def _publish_hello_pack(workspace: Path, key: str) -> Path:
    """Publish a generated pack whose `hello` pipeline runs a script node and a mock agent node."""
    directory = generated_pack_directory(workspace, GENERATED_NAME, key)
    for subdirectory in ("pipelines", "contracts", "bindings", "mock-workflows"):
        (directory / subdirectory).mkdir(parents=True)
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
        "binding_profile": "mock",
        "nodes": {
            "record": {"type": "script", "command": f"echo {key} > ran.txt; true"},
            "speak": {"type": "agent", "contract": "greeter", "input": {"text": "hello"}},
        },
    }
    (directory / "pipelines" / "hello.yaml").write_text(yaml.dump({"pipeline": body}))
    (directory / "contracts" / "greeter.json").write_text(
        json.dumps({"name": "greeter", "input": "text"})
    )
    (directory / "mock-workflows" / "greeter.yaml").write_text(
        yaml.dump({"name": "greeter", "stdout": []})
    )
    (directory / "bindings" / "hello.mock.binding.yaml").write_text(
        yaml.dump(
            {
                "binding": {
                    "pipeline": "hello",
                    "profile": "mock",
                    "ai_tool": "artalized-mock-agent",
                    "resolve": {"greeter": "mock:greeter"},
                }
            }
        )
    )
    return directory


_FAKE_MOCK_AGENT = (
    "#!/usr/bin/env python3\n"
    "import json, sys\n"
    "open('mock-agent-arguments.json', 'w').write(json.dumps(sys.argv[1:]))\n"
    "print('greeted')\n"
)


@pytest.fixture(autouse=True)
def fake_mock_agent(workspace, monkeypatch):
    """Stand in for the mock agent executable, which would need a live MCP peer.

    It is committed with the workspace so the worktree checks it out: the node's sandbox
    reaches its own working directory and little else.
    """
    executable = workspace / "fake_mock_agent.py"
    executable.write_text(_FAKE_MOCK_AGENT, encoding="utf-8")
    executable.chmod(0o755)
    in_worktree = workspace / ".worktrees" / WORKTREE_NAME / executable.name
    monkeypatch.setattr(runner, "_resolve_mock_agent_exe", lambda: str(in_worktree))


@pytest.fixture
def generation(workspace, monkeypatch):
    def generate(workspace_root, owner, key=None):
        resolved = key or compute_generation_key(workspace_root, owner)
        directory = generated_pack_directory(workspace_root, owner.declaration.pack, resolved)
        if not directory.is_dir():
            _publish_hello_pack(workspace_root, resolved)
        return directory

    monkeypatch.setattr(generated_packs, "ensure_generated_pack", generate)
    monkeypatch.setattr(generated_pack_runs, "ensure_generated_pack", generate)


def _initialize_repository(workspace: Path) -> None:
    """Commit the workspace's files to a git repository; the run adds the worktree itself.

    The generator's declared inputs and runtime are tracked, so the worktree checks them out
    the way a worktree of this repository does.
    """
    environment = {
        "GIT_AUTHOR_NAME": "test",
        "GIT_AUTHOR_EMAIL": "test@example.invalid",
        "GIT_COMMITTER_NAME": "test",
        "GIT_COMMITTER_EMAIL": "test@example.invalid",
        "HOME": str(workspace.parent),
        "PATH": "/usr/bin:/bin",
    }
    for arguments in (
        ("init", "-q"),
        ("add", "-A"),
        ("commit", "-q", "-m", "initial"),
    ):
        subprocess.run(
            ["git", "-c", "commit.gpgsign=false", "-C", str(workspace), *arguments],
            check=True,
            capture_output=True,
            env=environment,
        )


def _worktree_creating_pipeline(workspace: Path) -> Path:
    """An earlier node adds the worktree; a later `pipeline` node works inside it.

    The called pack pipeline ships a `mock` binding only, so the run resolves `mock` for itself
    (REQ-BUG-030: a called pipeline runs on the profile its run resolved).
    """
    nodes = {
        "provision": {
            "type": "script",
            "command": f"git worktree add -q .worktrees/{WORKTREE_NAME} -b {WORKTREE_NAME} "
            f"&& printf '%s' \"$PWD/.worktrees/{WORKTREE_NAME}\"",
            "outputs": {"output": "stdout"},
        },
        "call": {
            "type": "pipeline",
            "pipeline": f"{GENERATED_NAME}:hello",
            "input": {"worktree": "${nodes.provision.output}"},
            "working_directory": "${nodes.provision.output}",
        },
    }
    return h.write_pipeline(
        workspace, h.minimal_pipeline(nodes, id="parent", binding_profile="mock")
    )


def _run(workspace: Path, pipeline_path: Path):
    store = h.make_store(workspace.parent)
    h.register(store, "parent")
    run_pipeline("parent", pipeline_path, workspace, store, run_id=RUN_ID)
    return store


def _current_key(workspace: Path) -> str:
    return compute_generation_key(workspace, generating_extensions(workspace)[GENERATED_NAME])


def test_a_node_entering_a_worktree_created_mid_run_reads_the_workspaces_generated_pack(
    workspace, generation
):
    _initialize_repository(workspace)
    key = _current_key(workspace)

    _run(workspace, _worktree_creating_pipeline(workspace))

    worktree = workspace / ".worktrees" / WORKTREE_NAME
    assert (worktree / "ran.txt").read_text().strip() == key
    arguments = json.loads((worktree / "mock-agent-arguments.json").read_text())
    workflow_file = arguments[arguments.index("--workflow-file") + 1]
    assert Path(workflow_file) == (
        generated_pack_directory(workspace, GENERATED_NAME, key) / "mock-workflows" / "greeter.yaml"
    )
    assert generated_pack_directory(workspace, GENERATED_NAME, key).is_dir()
    assert not (worktree / ".artalized" / "packs-generated").exists()


def test_a_worktree_of_an_unregistered_repository_keeps_its_own_default(tmp_path):
    repository = tmp_path / "elsewhere"
    repository.mkdir()
    worktree = h.add_linked_worktree(repository)

    assert config_root(worktree) == worktree / ".artalized"
