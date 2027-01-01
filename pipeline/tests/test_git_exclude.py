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

import subprocess
from pathlib import Path

import pytest

from artalized_pipeline.git_exclude import (
    ARTALIZED_EXCLUDE_ENTRY,
    IgnoreMode,
    ensure_artalized_excluded,
    exclude_file_path,
    is_artalized_ignored,
    parse_ignore_mode,
    tracked_artalized_files,
)


def _run(root: Path, *args: str) -> str:
    return subprocess.run(
        ["git", "-C", str(root), *args], check=True, capture_output=True, text=True
    ).stdout


@pytest.fixture(autouse=True)
def isolated_git(monkeypatch, tmp_path):
    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", "/dev/null")
    monkeypatch.setenv("GIT_CONFIG_NOSYSTEM", "1")
    monkeypatch.setenv("GIT_AUTHOR_NAME", "t")
    monkeypatch.setenv("GIT_AUTHOR_EMAIL", "t@t")
    monkeypatch.setenv("GIT_COMMITTER_NAME", "t")
    monkeypatch.setenv("GIT_COMMITTER_EMAIL", "t@t")


@pytest.fixture
def repo(tmp_path):
    root = tmp_path / "repo"
    root.mkdir()
    _run(root, "init", "-q")
    return root


def _seed_artalized(root: Path) -> None:
    (root / ".artalized").mkdir()
    (root / ".artalized" / "VERSION").write_text("1")


def test_plain_repo_is_excluded_and_hidden_from_status(repo):
    _seed_artalized(repo)
    assert ensure_artalized_excluded(repo) is True
    assert ARTALIZED_EXCLUDE_ENTRY in exclude_file_path(repo).read_text().splitlines()
    assert is_artalized_ignored(repo) is True
    assert ".artalized" not in _run(repo, "status", "--porcelain")


def test_no_gitignore_or_config_changes(repo, tmp_path):
    before = _run(repo, "config", "--list", "--local")
    ensure_artalized_excluded(repo)
    assert _run(repo, "config", "--list", "--local") == before
    assert not (repo / ".gitignore").exists()
    assert not (tmp_path / "home" / ".gitconfig").exists()


def test_idempotent_and_preserves_existing_lines(repo):
    exclude_file = exclude_file_path(repo)
    exclude_file.parent.mkdir(parents=True, exist_ok=True)
    exclude_file.write_text("# comment\n*.log\nbuild")
    assert ensure_artalized_excluded(repo) is True
    assert ensure_artalized_excluded(repo) is False
    assert exclude_file.read_text() == "# comment\n*.log\nbuild\n.artalized/\n"


def test_worktree_resolves_git_file(repo, tmp_path):
    (repo / "a.txt").write_text("a")
    _run(repo, "add", "a.txt")
    _run(repo, "commit", "-q", "-m", "init")
    worktree = tmp_path / "wt"
    _run(repo, "worktree", "add", "-q", str(worktree), "-b", "wt-branch")
    assert (worktree / ".git").is_file()
    ensure_artalized_excluded(worktree)
    assert exclude_file_path(worktree).read_text().count(ARTALIZED_EXCLUDE_ENTRY) == 1
    assert is_artalized_ignored(worktree) is True


def test_tracked_artalized_files(repo):
    assert tracked_artalized_files(repo) == []
    _seed_artalized(repo)
    _run(repo, "add", "-f", ".artalized/VERSION")
    _run(repo, "commit", "-q", "-m", "x")
    assert tracked_artalized_files(repo) == [".artalized/VERSION"]


def test_not_ignored_by_default(repo):
    assert is_artalized_ignored(repo) is False


@pytest.mark.parametrize(
    "value,expected",
    [
        (None, IgnoreMode.TRACKED),
        ("tracked", IgnoreMode.TRACKED),
        ("local-exclude", IgnoreMode.LOCAL_EXCLUDE),
        ("bogus", None),
        (1, None),
        ("", None),
    ],
)
def test_parse_ignore_mode(value, expected):
    assert parse_ignore_mode(value) is expected
