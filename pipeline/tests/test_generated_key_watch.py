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

"""The remembered key under a host's watcher: served without a fingerprint check until told of a change."""

import json
import os
from pathlib import Path

import pytest

from artalized_pipeline import generation_key
from artalized_pipeline.generated_packs import (
    compute_generation_key,
    generation_key_scope,
    remembered_generation_key,
)
from artalized_pipeline.generation_key_watch import (
    KEY_INVALIDATION,
    WatchRoot,
    install_key_watch_driver,
    report_key_input_change,
    report_key_watch_lost,
    uninstall_key_watch_driver,
)
from tests.test_generated_packs_store import (
    INPUT_PATH,
    SETTINGS_PATH,
    _make_extension,
    _make_owner,
    _make_workspace,
    _write_input,
)


class RecordingDriver:
    """A driver that watches nothing and reports nothing unless a test tells it to."""

    def __init__(self, accepts: bool = True) -> None:
        self.accepts = accepts
        self.healthy = True
        self.requested: list[tuple[WatchRoot, ...]] = []

    def watch(self, cache_key, roots) -> bool:
        self.requested.append(roots)
        return self.accepts

    def is_healthy(self, cache_key) -> bool:
        return self.healthy


@pytest.fixture(autouse=True)
def forget_remembered_keys():
    generation_key._KEY_MEMO.clear()
    yield
    generation_key._KEY_MEMO.clear()


@pytest.fixture
def driver():
    installed = RecordingDriver()
    install_key_watch_driver(installed)
    yield installed
    uninstall_key_watch_driver(installed)


@pytest.fixture
def owner(tmp_path: Path):
    return _make_owner(_make_extension(tmp_path))


@pytest.fixture
def workspace(tmp_path: Path) -> Path:
    return _make_workspace(tmp_path)


@pytest.fixture
def statuses(monkeypatch) -> list[Path]:
    """Every path whose status the fingerprint reads."""
    calls: list[Path] = []
    original = generation_key._file_status

    def counting(path: Path):
        calls.append(path)
        return original(path)

    monkeypatch.setattr(generation_key, "_file_status", counting)
    return calls


@pytest.fixture
def digested(monkeypatch) -> list[Path]:
    reads: list[Path] = []
    original = generation_key._file_digest

    def counting(path: Path) -> str:
        reads.append(path)
        return original(path)

    monkeypatch.setattr(generation_key, "_file_digest", counting)
    return reads


def test_a_watched_entry_is_served_without_checking_any_file(driver, owner, workspace, statuses):
    first = remembered_generation_key(workspace, owner)
    statuses.clear()

    assert remembered_generation_key(workspace, owner) == first
    assert statuses == []


def test_a_reported_change_in_the_generator_invalidates_the_entry(driver, owner, workspace):
    before = remembered_generation_key(workspace, owner)
    extra = owner.pack_root / "generator" / "extra.py"
    extra.write_text("x = 1\n")
    report_key_input_change(str(extra.resolve()))

    assert remembered_generation_key(workspace, owner) != before


def test_a_reported_change_in_a_declared_input_invalidates_the_entry(driver, owner, workspace):
    before = remembered_generation_key(workspace, owner)
    _write_input(workspace, {"mode": "ok", "greeting": "changed"})
    report_key_input_change(str((workspace / INPUT_PATH).resolve()))

    assert remembered_generation_key(workspace, owner) != before


def test_a_change_the_key_does_not_read_leaves_the_entry_valid(
    driver, owner, workspace, statuses, tmp_path
):
    first = remembered_generation_key(workspace, owner)
    pack_root = owner.pack_root.resolve()
    nested = pack_root / ".worktrees" / "wt"
    nested.mkdir(parents=True)
    (nested / ".git").write_text("gitdir: elsewhere\n")
    unrelated = [
        pack_root / ".git" / "objects" / "ab" / "cd",
        pack_root / "generator" / "__pycache__" / "generate.cpython-312.pyc",
        pack_root / "generator" / "generate.pyc",
        nested / "generator" / "generate.py",
        workspace.resolve() / "undeclared.txt",
        tmp_path.resolve() / "elsewhere.txt",
    ]
    for path in unrelated:
        report_key_input_change(str(path))
    statuses.clear()

    assert remembered_generation_key(workspace, owner) == first
    assert statuses == []


def test_a_missing_input_is_watched_through_its_nearest_existing_directory(
    driver, owner, workspace
):
    (workspace / INPUT_PATH).unlink()
    (workspace / INPUT_PATH).parent.rmdir()
    before = remembered_generation_key(workspace, owner)
    watched_directories = {root.path for root in driver.requested[-1]}

    assert (workspace / ".artalized").resolve() in watched_directories
    assert (workspace / INPUT_PATH).parent.resolve() not in watched_directories

    _write_input(workspace, {"mode": "ok", "greeting": "created"})
    report_key_input_change(str((workspace / INPUT_PATH).parent.resolve()))

    assert remembered_generation_key(workspace, owner) != before


def test_a_changed_setting_is_noticed_without_a_report(driver, owner, workspace):
    before = remembered_generation_key(workspace, owner)
    (workspace / SETTINGS_PATH).write_text(json.dumps({"synthetic": {"greeting": "someone else"}}))

    assert remembered_generation_key(workspace, owner) != before


def test_lost_events_send_every_entry_back_to_the_fingerprint_check(
    driver, owner, workspace, statuses
):
    first = remembered_generation_key(workspace, owner)
    report_key_watch_lost()
    statuses.clear()

    assert remembered_generation_key(workspace, owner) == first
    assert statuses


def test_an_unhealthy_watch_is_not_trusted(driver, owner, workspace, statuses):
    first = remembered_generation_key(workspace, owner)
    driver.healthy = False
    statuses.clear()

    assert remembered_generation_key(workspace, owner) == first
    assert statuses


def test_a_driver_that_refuses_the_watch_leaves_the_per_request_check(
    owner, workspace, statuses, digested
):
    refusing = RecordingDriver(accepts=False)
    install_key_watch_driver(refusing)
    try:
        first = remembered_generation_key(workspace, owner)
        reads = len(digested)
        statuses.clear()

        assert remembered_generation_key(workspace, owner) == first
        assert statuses
        assert len(digested) == reads
        assert len(refusing.requested) == 1
    finally:
        uninstall_key_watch_driver(refusing)


def test_without_a_driver_the_per_request_check_runs(owner, workspace, statuses):
    first = remembered_generation_key(workspace, owner)
    statuses.clear()

    assert remembered_generation_key(workspace, owner) == first
    assert statuses


def test_an_entry_remembered_before_the_driver_stopped_is_checked_again(owner, workspace, statuses):
    installed = RecordingDriver()
    install_key_watch_driver(installed)
    first = remembered_generation_key(workspace, owner)
    uninstall_key_watch_driver(installed)
    statuses.clear()

    assert remembered_generation_key(workspace, owner) == first
    assert statuses


def test_an_entry_for_another_generator_checkout_is_not_served(driver, owner, workspace, tmp_path):
    first = remembered_generation_key(workspace, owner)
    other_root = _make_extension(tmp_path / "second")
    (other_root / "generator" / "generate.py").write_text("print('another generator')\n")
    other_owner = _make_owner(other_root)

    assert remembered_generation_key(workspace, other_owner) != first


def test_a_run_start_scope_reads_contents_however_the_watch_stands(
    driver, owner, workspace, digested
):
    remembered = remembered_generation_key(workspace, owner)
    target = workspace / INPUT_PATH
    old_status = target.stat()
    reads = len(digested)
    changed = target.read_text().replace("hello", "jello")
    target.write_text(changed)
    # Same size and time, and no change reported: only a read of the contents sees it.
    os.utime(target, ns=(old_status.st_atime_ns, old_status.st_mtime_ns))

    with generation_key_scope(trust_memo=False):
        content_key = remembered_generation_key(workspace, owner)

    assert len(digested) > reads
    assert content_key == compute_generation_key(workspace, owner)
    assert content_key != remembered


def test_a_watched_entry_is_checked_against_the_files_after_the_revalidation_period(
    driver, owner, workspace, statuses, monkeypatch
):
    first = remembered_generation_key(workspace, owner)
    monkeypatch.setattr(generation_key, "_WATCHED_REVALIDATION_SECONDS", 0.0)
    statuses.clear()

    assert remembered_generation_key(workspace, owner) == first
    assert statuses


def test_a_driver_is_offered_a_refused_entry_again_only_after_the_retry_period(
    owner, workspace, monkeypatch
):
    refusing = RecordingDriver(accepts=False)
    install_key_watch_driver(refusing)
    now = [1000.0]
    monkeypatch.setattr(KEY_INVALIDATION, "_clock", lambda: now[0])
    try:
        remembered_generation_key(workspace, owner)
        generation_key._KEY_MEMO.clear()
        remembered_generation_key(workspace, owner)
        assert len(refusing.requested) == 1

        now[0] += 31.0
        generation_key._KEY_MEMO.clear()
        remembered_generation_key(workspace, owner)
        assert len(refusing.requested) == 2
    finally:
        uninstall_key_watch_driver(refusing)
