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


"""Sandbox HOME is never the workspace.

A project registered with a config root outside its repository must not have
tool caches (``~/.cache/pre-commit``) written into the repository, so its
sandbox ``HOME`` is ``<config_root>/home/`` (REQ-CLI-029 AC-006). A project
whose config root is the default in-repository ``.artalized`` gets the
run-scoped ``/tmp/artalized/<run_id>/home/`` instead, so a tool that writes
under ``$HOME`` (corepack's ``~/.cache``) still cannot dirty the repository
(REQ-BUG-020).
"""

import subprocess
import uuid
from pathlib import Path

import pytest

from artalized_pipeline.config_root import bind_config_root, unbind_config_root
from artalized_pipeline.runner import _extension_policy, _run_home_dir, cleanup_run_home_dirs
from artalized_pipeline.sandbox import run_extension, sandbox_available

requires_sandbox = pytest.mark.skipif(
    not sandbox_available(),
    reason="host lacks a usable bubblewrap sandbox",
)

MARKER_SCRIPT = (
    'mkdir -p "$HOME/.cache/pre-commit" && '
    'echo run >> "$HOME/.cache/pre-commit/marker" && '
    'wc -l < "$HOME/.cache/pre-commit/marker"'
)


@pytest.fixture
def run_id():
    """A unique run id whose scratch home is removed when the test ends."""
    generated = f"test-sandbox-home-{uuid.uuid4()}"
    yield generated
    cleanup_run_home_dirs(generated)


@pytest.fixture
def workspace(tmp_path: Path) -> Path:
    repository = tmp_path / "repo"
    repository.mkdir()
    subprocess.run(["git", "init", "-q", str(repository)], check=True)
    return repository.resolve()


@pytest.fixture
def external_root(tmp_path: Path, workspace: Path):
    root = (tmp_path / "config-root").resolve()
    root.mkdir()
    bind_config_root(workspace, root)
    yield root
    unbind_config_root(workspace)


def _git_status(workspace: Path) -> str:
    result = subprocess.run(
        ["git", "-C", str(workspace), "status", "--porcelain"],
        capture_output=True,
        text=True,
        check=True,
    )
    return result.stdout


def test_external_config_root_moves_home_under_the_config_root(workspace, external_root, run_id):
    policy = _extension_policy(workspace_root=workspace, exec_cwd=workspace, run_id=run_id)

    expected_home = external_root / "home"
    assert policy.sandbox_env()["HOME"] == str(expected_home)
    assert policy.unconfined_env()["HOME"] == str(expected_home)
    assert expected_home.is_dir()
    assert expected_home in policy.writable_paths


def test_default_config_root_homes_at_the_run_scoped_directory_outside_the_workspace(
    workspace, tmp_path, run_id
):
    policy = _extension_policy(workspace_root=workspace, exec_cwd=workspace, run_id=run_id)

    expected_home = _run_home_dir(run_id)
    assert policy.sandbox_env()["HOME"] == str(expected_home)
    assert policy.unconfined_env()["HOME"] == str(expected_home)
    assert policy.home_dir == expected_home
    assert not expected_home.is_relative_to(workspace)
    assert expected_home.is_dir()
    assert expected_home in policy.writable_paths
    assert not (workspace / ".artalized" / "home").exists()
    assert not (tmp_path / "config-root").exists()


def test_unconfined_run_persists_the_tool_cache_outside_the_repository(
    workspace, external_root, run_id
):
    policy = _extension_policy(workspace_root=workspace, exec_cwd=workspace, run_id=run_id)

    first = run_extension(["sh", "-c", MARKER_SCRIPT], policy, enforced=False)
    second = run_extension(["sh", "-c", MARKER_SCRIPT], policy, enforced=False)

    assert first.stdout.strip() == "1"
    assert second.stdout.strip() == "2"
    assert (external_root / "home" / ".cache" / "pre-commit" / "marker").is_file()
    assert _git_status(workspace) == ""


@requires_sandbox
def test_enforced_sandbox_persists_the_tool_cache_outside_the_repository(
    workspace, external_root, run_id
):
    policy = _extension_policy(workspace_root=workspace, exec_cwd=workspace, run_id=run_id)

    first = run_extension(["sh", "-c", MARKER_SCRIPT], policy, enforced=True)
    second = run_extension(["sh", "-c", MARKER_SCRIPT], policy, enforced=True)

    assert first.stdout.strip() == "1", first.stderr
    assert second.stdout.strip() == "2", second.stderr
    assert (external_root / "home" / ".cache" / "pre-commit" / "marker").is_file()
    assert _git_status(workspace) == ""


def _workspace_listing(workspace: Path) -> list[str]:
    """Every path in the workspace, dot files included, ``.git/`` excluded."""
    return sorted(
        str(path.relative_to(workspace))
        for path in workspace.rglob("*")
        if ".git" not in path.relative_to(workspace).parts
    )


@requires_sandbox
def test_enforced_script_cache_stays_out_of_the_repository_with_the_default_root(workspace, run_id):
    listing_before = _workspace_listing(workspace)
    policy = _extension_policy(workspace_root=workspace, exec_cwd=workspace, run_id=run_id)

    result = run_extension(["sh", "-c", MARKER_SCRIPT], policy, enforced=True)

    assert result.stdout.strip() == "1", result.stderr
    assert _git_status(workspace) == ""
    assert _workspace_listing(workspace) == listing_before
    assert (_run_home_dir(run_id) / ".cache" / "pre-commit" / "marker").is_file()
