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

"""Client-side invocation-context gathering + the ``ai`` entrypoint sugar."""

import os
import shutil
import subprocess

import pytest

import artalized_cli.app as app
from artalized_cli.invocation_context import gather_invocation_context

_HAS_GIT = shutil.which("git") is not None


def _git(cwd, *args):
    subprocess.run(["git", *args], cwd=cwd, check=True, capture_output=True, text=True)


def test_gather_outside_repo_reports_cwd_only(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    facts = gather_invocation_context()
    assert facts["cwd"] == os.path.realpath(str(tmp_path))
    assert facts["branch"] is None
    assert facts["worktree"] is None
    assert facts["repo_root"] is None


@pytest.mark.skipif(not _HAS_GIT, reason="git not available")
def test_gather_in_repo_reports_branch_and_worktree(tmp_path, monkeypatch):
    repo = tmp_path / "repo"
    repo.mkdir()
    _git(repo, "init", "-b", "main")
    _git(repo, "config", "user.email", "t@example.com")
    _git(repo, "config", "user.name", "Tester")
    (repo / "f.txt").write_text("x")
    _git(repo, "add", ".")
    _git(repo, "commit", "-m", "init")

    monkeypatch.chdir(repo)
    facts = gather_invocation_context()
    assert facts["cwd"] == os.path.realpath(str(repo))
    assert facts["branch"] == "main"
    assert facts["worktree"] == os.path.realpath(str(repo))
    assert facts["repo_root"] == os.path.realpath(str(repo))


@pytest.mark.skipif(not _HAS_GIT, reason="git not available")
def test_gather_in_linked_worktree_maps_repo_root_to_main(tmp_path, monkeypatch):
    repo = tmp_path / "repo"
    repo.mkdir()
    _git(repo, "init", "-b", "main")
    _git(repo, "config", "user.email", "t@example.com")
    _git(repo, "config", "user.name", "Tester")
    (repo / "f.txt").write_text("x")
    _git(repo, "add", ".")
    _git(repo, "commit", "-m", "init")
    worktree = repo / ".worktrees" / "feat"
    _git(repo, "worktree", "add", "-b", "feat", str(worktree))

    monkeypatch.chdir(worktree)
    facts = gather_invocation_context()
    assert facts["branch"] == "feat"
    assert facts["worktree"] == os.path.realpath(str(worktree))
    # A linked worktree's repo_root maps back to the main checkout, not itself.
    assert facts["repo_root"] == os.path.realpath(str(repo))
    assert facts["worktree"] != facts["repo_root"]


@pytest.mark.skipif(not _HAS_GIT, reason="git not available")
def test_gather_with_separate_git_dir_reports_no_repo_root(tmp_path, monkeypatch):
    repo = tmp_path / "repo"
    repo.mkdir()
    (tmp_path / "store").mkdir()
    _git(repo, "init", "--separate-git-dir", str(tmp_path / "store" / "repo.git"))

    monkeypatch.chdir(repo)
    # The git dir's parent is not a checkout, so there is no main checkout to report.
    assert gather_invocation_context()["repo_root"] is None


def test_ai_main_prepends_run_subcommand(monkeypatch):
    captured: list[list[str]] = []
    monkeypatch.setattr(app, "main", lambda argv: captured.append(argv) or 0)

    rc = app.ai_main(["commit", "extra wording"])

    assert rc == 0
    assert captured == [["run", "commit", "extra wording"]]
