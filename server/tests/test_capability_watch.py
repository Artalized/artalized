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

"""Change detection behind a subscribed pack capability's watch condition.

A fingerprint is only ever compared for equality, so every test here asserts a
relation between two fingerprints -- equal when nothing the condition watches
moved, unequal when it did -- never a particular digest value.
"""

import itertools
import logging
import os
import subprocess
from pathlib import Path

import pytest

from artalized_server import capability_watch
from artalized_server.capability_watch import watch_fingerprint
from artalized_server.pack_capabilities import CapabilityWatch, WatchType


def fs_watch(pattern: str) -> CapabilityWatch:
    return CapabilityWatch(type=WatchType.FS_CHANGE, path=pattern)


GIT_REFS_WATCH = CapabilityWatch(type=WatchType.GIT_REFS)


def touch(path: Path, content: str = "x") -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content)
    # Fingerprints fold in mtime at nanosecond resolution, but a test that
    # rewrites a file within one filesystem timestamp tick would otherwise
    # depend on the clock. Stamping a distinct mtime keeps the assertions about
    # change detection rather than about timer granularity.
    stamp = touch.counter = getattr(touch, "counter", 0) + 1
    os.utime(path, ns=(1_700_000_000_000_000_000 + stamp, 1_700_000_000_000_000_000 + stamp))


class TestFilesystemChangeDetection:
    def test_an_unchanged_tree_fingerprints_identically(self, tmp_path: Path) -> None:
        touch(tmp_path / "watched" / "a.txt")

        first = watch_fingerprint(tmp_path, fs_watch("watched/*.txt"))
        second = watch_fingerprint(tmp_path, fs_watch("watched/*.txt"))

        assert first == second

    def test_editing_a_watched_file_changes_the_fingerprint(self, tmp_path: Path) -> None:
        touch(tmp_path / "watched" / "a.txt", "before")
        before = watch_fingerprint(tmp_path, fs_watch("watched/*.txt"))

        touch(tmp_path / "watched" / "a.txt", "after")

        assert watch_fingerprint(tmp_path, fs_watch("watched/*.txt")) != before

    def test_adding_a_watched_file_changes_the_fingerprint(self, tmp_path: Path) -> None:
        touch(tmp_path / "watched" / "a.txt")
        before = watch_fingerprint(tmp_path, fs_watch("watched/*.txt"))

        touch(tmp_path / "watched" / "b.txt")

        assert watch_fingerprint(tmp_path, fs_watch("watched/*.txt")) != before

    def test_removing_a_watched_file_changes_the_fingerprint(self, tmp_path: Path) -> None:
        touch(tmp_path / "watched" / "a.txt")
        touch(tmp_path / "watched" / "b.txt")
        before = watch_fingerprint(tmp_path, fs_watch("watched/*.txt"))

        (tmp_path / "watched" / "b.txt").unlink()

        assert watch_fingerprint(tmp_path, fs_watch("watched/*.txt")) != before

    def test_a_file_outside_the_glob_does_not_change_the_fingerprint(self, tmp_path: Path) -> None:
        touch(tmp_path / "watched" / "a.txt")
        before = watch_fingerprint(tmp_path, fs_watch("watched/*.txt"))

        touch(tmp_path / "elsewhere" / "b.txt")
        touch(tmp_path / "watched" / "ignored.md")

        assert watch_fingerprint(tmp_path, fs_watch("watched/*.txt")) == before

    def test_a_recursive_glob_reaches_nested_files(self, tmp_path: Path) -> None:
        touch(tmp_path / "watched" / "deep" / "a.txt")
        before = watch_fingerprint(tmp_path, fs_watch("watched/**/*.txt"))

        touch(tmp_path / "watched" / "deep" / "nested" / "b.txt")

        assert watch_fingerprint(tmp_path, fs_watch("watched/**/*.txt")) != before

    def test_a_glob_matching_nothing_is_stable(self, tmp_path: Path) -> None:
        first = watch_fingerprint(tmp_path, fs_watch("absent/*.txt"))
        second = watch_fingerprint(tmp_path, fs_watch("absent/*.txt"))

        assert first == second

    def test_an_empty_pattern_does_not_raise(self, tmp_path: Path) -> None:
        assert watch_fingerprint(tmp_path, CapabilityWatch(type=WatchType.FS_CHANGE)) is not None


class TestGitRefChangeDetection:
    """`git.refs` must mean "the repository's refs changed".

    Refs live loose under `.git/refs/` *or* packed into `.git/packed-refs`, and
    git moves them between the two on its own schedule. A watch over the loose
    directory alone would miss a packed update and report a spurious change on
    repack, so both are covered.
    """

    def _git(self, repo: Path, *args: str) -> None:
        subprocess.run(["git", *args], cwd=str(repo), check=True, capture_output=True, text=True)

    @pytest.fixture
    def repo(self, tmp_path: Path) -> Path:
        repo = tmp_path / "repo"
        repo.mkdir()
        self._git(repo, "init", "--initial-branch=main")
        self._git(repo, "config", "user.email", "test@example.com")
        self._git(repo, "config", "user.name", "Test")
        (repo / "file.txt").write_text("one")
        self._git(repo, "add", ".")
        self._git(repo, "commit", "-m", "first")
        return repo

    def test_an_untouched_repository_fingerprints_identically(self, repo: Path) -> None:
        assert watch_fingerprint(repo, GIT_REFS_WATCH) == watch_fingerprint(repo, GIT_REFS_WATCH)

    def test_a_new_commit_changes_the_fingerprint(self, repo: Path) -> None:
        before = watch_fingerprint(repo, GIT_REFS_WATCH)

        (repo / "file.txt").write_text("two")
        self._git(repo, "commit", "-am", "second")

        assert watch_fingerprint(repo, GIT_REFS_WATCH) != before

    def test_a_new_branch_changes_the_fingerprint(self, repo: Path) -> None:
        before = watch_fingerprint(repo, GIT_REFS_WATCH)

        self._git(repo, "branch", "topic")

        assert watch_fingerprint(repo, GIT_REFS_WATCH) != before

    def test_a_deleted_branch_changes_the_fingerprint(self, repo: Path) -> None:
        self._git(repo, "branch", "topic")
        before = watch_fingerprint(repo, GIT_REFS_WATCH)

        self._git(repo, "branch", "-D", "topic")

        assert watch_fingerprint(repo, GIT_REFS_WATCH) != before

    def test_a_branch_created_while_refs_are_packed_is_still_detected(self, repo: Path) -> None:
        self._git(repo, "branch", "topic")
        self._git(repo, "pack-refs", "--all")
        before = watch_fingerprint(repo, GIT_REFS_WATCH)

        self._git(repo, "branch", "another")

        assert watch_fingerprint(repo, GIT_REFS_WATCH) != before

    def test_a_working_tree_edit_alone_does_not_change_the_fingerprint(self, repo: Path) -> None:
        before = watch_fingerprint(repo, GIT_REFS_WATCH)

        (repo / "file.txt").write_text("uncommitted")
        (repo / "untracked.txt").write_text("new")

        assert watch_fingerprint(repo, GIT_REFS_WATCH) == before

    def test_a_directory_that_is_not_a_repository_is_stable(self, tmp_path: Path) -> None:
        assert watch_fingerprint(tmp_path, GIT_REFS_WATCH) == watch_fingerprint(
            tmp_path, GIT_REFS_WATCH
        )


class TestPathCap:
    """A pack declares its own glob, so the walk behind it must be bounded.

    The cap exists to keep an over-broad watch (`**`) off the poll loop. Bounding
    only the hashing would leave the walk itself unbounded, which is the
    expensive half, so these tests assert against the iterator rather than
    against the digest.
    """

    @pytest.fixture(autouse=True)
    def small_cap(self, monkeypatch):
        monkeypatch.setattr(capability_watch, "_MAX_FINGERPRINTED_PATHS", 5)
        monkeypatch.setattr(capability_watch, "_warned_truncated_subjects", set())

    def test_the_walk_stops_at_the_cap(self) -> None:
        """The path source is abandoned at the cap, not drained and then sliced."""
        drawn: list[int] = []

        def counted_paths():
            for index in itertools.islice(itertools.count(), 500):
                drawn.append(index)
                yield Path(f"/nonexistent/{index:06d}")

        capability_watch._digest_paths(counted_paths(), "a test watch")

        # The cap, plus the single lookahead that detects there was more.
        assert len(drawn) == 6

    def test_a_truncated_watch_still_fingerprints_comparably(self, tmp_path: Path) -> None:
        for index in range(12):
            touch(tmp_path / "watched" / f"{index:03d}.txt")

        first = watch_fingerprint(tmp_path, fs_watch("watched/*.txt"))
        second = watch_fingerprint(tmp_path, fs_watch("watched/*.txt"))

        assert first == second

    def test_exceeding_the_cap_warns_about_the_watch(self, tmp_path: Path, caplog) -> None:
        """Truncation is reported to the pack author rather than silently served."""
        for index in range(12):
            touch(tmp_path / "watched" / f"{index:03d}.txt")

        with caplog.at_level(logging.WARNING):
            watch_fingerprint(tmp_path, fs_watch("watched/*.txt"), "capability 'x' of pack 'atlas'")

        assert "capability 'x' of pack 'atlas'" in caplog.text

    def test_a_watch_within_the_cap_warns_about_nothing(self, tmp_path: Path, caplog) -> None:
        touch(tmp_path / "watched" / "a.txt")

        with caplog.at_level(logging.WARNING):
            watch_fingerprint(tmp_path, fs_watch("watched/*.txt"), "a test watch")

        assert caplog.text == ""

    def test_the_same_watch_is_reported_once_not_every_cycle(self, tmp_path: Path, caplog) -> None:
        for index in range(12):
            touch(tmp_path / "watched" / f"{index:03d}.txt")

        with caplog.at_level(logging.WARNING):
            for _ in range(3):
                watch_fingerprint(tmp_path, fs_watch("watched/*.txt"), "a test watch")

        assert len(caplog.records) == 1
