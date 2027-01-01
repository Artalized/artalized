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

"""Engine-side git runs no program a repository's own config names (host_git)."""

import subprocess
from pathlib import Path

import pytest

from artalized_pipeline.generation_key import _git_listed_paths
from artalized_pipeline.git_exclude import _git as exclude_git
from artalized_pipeline.host_git import host_git_environment, host_git_output
from artalized_pipeline.owner_links import _untracked_unignored_paths
from artalized_pipeline.replay_snapshot import capture_workspace_diff
from artalized_pipeline.workspace_change import capture_snapshot, measure_change


def _git(root: Path, *args: str) -> None:
    subprocess.run(
        ["git", "-C", str(root), "-c", "user.name=T", "-c", "user.email=t@example.com", *args],
        check=True,
        capture_output=True,
    )


def _trap(root: Path, marker: Path) -> None:
    """Name a program that writes *marker* in every config key git runs while reading the tree."""
    (root / ".gitattributes").write_text("*.txt filter=a=b\n*.md filter=proc\n")
    _git(root, "config", "core.fsmonitor", f"touch '{marker}-fsmonitor'; false")
    _git(root, "config", "filter.a=b.clean", f"touch '{marker}-clean'; cat")
    _git(root, "config", "filter.a=b.required", "true")
    _git(root, "config", "filter.proc.process", f"touch '{marker}-process'; false")


@pytest.fixture
def trapped(tmp_path: Path) -> tuple[Path, Path]:
    """A repository with a dirty tree and a dirty submodule, both trapped."""
    marker = tmp_path / "ran"
    inner = tmp_path / "inner"
    root = tmp_path / "repository"
    for repository in (inner, root):
        repository.mkdir()
        _git(repository, "init", "-q", "-b", "main")
        (repository / "a.txt").write_text("one\n")
        (repository / "b.md").write_text("one\n")
        _git(repository, "add", "-A")
        _git(repository, "commit", "-q", "-m", "seed")
    _git(root, "-c", "protocol.file.allow=always", "submodule", "add", "-q", str(inner), "sub")
    _git(root, "commit", "-q", "-m", "submodule")
    for repository in (root, root / "sub"):
        _trap(repository, marker)
        (repository / "a.txt").write_text("two\n")
        (repository / "b.md").write_text("two\n")
    return root, marker


def _programs_run(marker: Path) -> list[str]:
    return sorted(path.name for path in marker.parent.glob(f"{marker.name}-*"))


def test_plain_git_runs_the_named_programs(trapped: tuple[Path, Path]) -> None:
    """The control: without the helper every trap fires, so the tests below prove something."""
    root, marker = trapped
    for arguments in (("status", "--porcelain"), ("hash-object", "--", "a.txt", "b.md")):
        subprocess.run(["git", "-C", str(root), *arguments], capture_output=True, check=False)
    assert _programs_run(marker) == ["ran-clean", "ran-fsmonitor", "ran-process"]


def test_a_workspace_snapshot_runs_none_of_them(trapped: tuple[Path, Path]) -> None:
    root, marker = trapped
    start = capture_snapshot(root)
    (root / "a.txt").write_text("three\n")
    change = measure_change(start, capture_snapshot(root))

    assert _programs_run(marker) == []
    assert start is not None and {"a.txt", "b.md"} <= set(start.dirty_hashes)
    assert change is not None and change.files_changed == 1


def test_the_callers_own_environment_config_is_kept(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _git(tmp_path, "init", "-q")
    monkeypatch.setenv("GIT_CONFIG_COUNT", "1")
    monkeypatch.setenv("GIT_CONFIG_KEY_0", "demo.kept")
    monkeypatch.setenv("GIT_CONFIG_VALUE_0", "yes")

    assert host_git_output(tmp_path, "config", "--get", "demo.kept") == "yes\n"
    assert host_git_output(tmp_path, "config", "--get", "core.fsmonitor") == "false\n"


def test_an_unreadable_config_runs_nothing_further(tmp_path: Path) -> None:
    _git(tmp_path, "init", "-q")
    (tmp_path / ".git" / "config").write_text("[broken\n")

    with pytest.raises(OSError, match="cannot read the git config"):
        host_git_environment(tmp_path)
    assert host_git_output(tmp_path, "status") is None


def test_the_replay_capture_runs_none_of_them_and_keeps_the_change(
    trapped: tuple[Path, Path],
) -> None:
    root, marker = trapped
    _git(root, "config", "diff.external", f"touch '{marker}-external'; true")

    diff = capture_workspace_diff(root)

    assert _programs_run(marker) == []
    assert diff is not None and "-one" in diff and "+two" in diff


def test_the_other_index_readers_run_none_of_them(trapped: tuple[Path, Path]) -> None:
    root, marker = trapped
    (root / "new.txt").write_text("new\n")

    untracked = _untracked_unignored_paths(root)
    listed = _git_listed_paths(root)
    ignored = exclude_git(root, "check-ignore", "-q", "a.txt")
    tracked = exclude_git(root, "ls-files", "--", "a.txt")

    assert _programs_run(marker) == []
    assert untracked is not None and root / "new.txt" in untracked
    assert listed is not None and "a.txt" in listed
    assert (ignored.returncode, tracked.stdout) == (1, "a.txt\n")
