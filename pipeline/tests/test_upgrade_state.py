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

"""The marker of a running server upgrade: created once, taken back, expired (REQ-PLATFORM-081)."""

import json
import os
import stat
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest

from artalized_pipeline.upgrade_state import (
    IN_PROGRESS_FILE,
    TAKE_OVER_SECONDS,
    create_upgrade_marker,
    read_upgrade_in_progress,
    upgrade_plan_path,
    withdraw_upgrade_marker,
    write_private_json,
)

_NOW = 1_000_000.0


@pytest.fixture
def directory(tmp_path: Path) -> Path:
    return tmp_path / "home" / "upgrade"


def _create(directory: Path, attempt_id: str, now: float = _NOW) -> bool:
    return create_upgrade_marker(directory, attempt_id, "0.2.0", "0.1.0", now)


def _claim(directory: Path) -> None:
    path = directory / IN_PROGRESS_FILE
    write_private_json(path, json.loads(path.read_text()) | {"claimed": True})


def test_a_new_marker_waits_for_its_supervisor_and_then_expires(directory):
    assert _create(directory, "a1")
    marker = read_upgrade_in_progress(directory, _NOW)
    assert (marker.attempt_id, marker.target_version, marker.previous_version) == (
        "a1",
        "0.2.0",
        "0.1.0",
    )
    assert marker.claimed is False
    assert marker.deadline == _NOW + TAKE_OVER_SECONDS
    assert read_upgrade_in_progress(directory, marker.deadline) is None


def test_a_second_attempt_is_refused_until_the_first_is_dead(directory):
    assert _create(directory, "a1")
    leftover = upgrade_plan_path(directory, "a1")
    leftover.write_text("{}")
    assert not _create(directory, "a2")
    assert leftover.exists()
    assert read_upgrade_in_progress(directory, _NOW).attempt_id == "a1"

    after = _NOW + TAKE_OVER_SECONDS
    assert _create(directory, "a2", after)
    assert read_upgrade_in_progress(directory, after).attempt_id == "a2"
    assert not leftover.exists()


@pytest.mark.parametrize("round_number", range(5))
def test_attempts_at_the_same_moment_give_one_marker(directory, round_number):
    _create(directory, "dead", _NOW - 10 * TAKE_OVER_SECONDS)
    with ThreadPoolExecutor(8) as pool:
        created = list(pool.map(lambda number: _create(directory, f"a{number}"), range(8)))
    assert created.count(True) == 1
    winner = f"a{created.index(True)}"
    assert read_upgrade_in_progress(directory, _NOW).attempt_id == winner


def test_only_an_own_marker_that_nobody_took_over_is_withdrawn(directory):
    assert not withdraw_upgrade_marker(directory, "a1")
    _create(directory, "a1")
    upgrade_plan_path(directory, "a1").write_text("{}")
    assert not withdraw_upgrade_marker(directory, "other")
    assert read_upgrade_in_progress(directory, _NOW) is not None
    assert withdraw_upgrade_marker(directory, "a1")
    assert read_upgrade_in_progress(directory, _NOW) is None
    assert not upgrade_plan_path(directory, "a1").exists()

    _create(directory, "a2")
    _claim(directory)
    assert not withdraw_upgrade_marker(directory, "a2")
    assert read_upgrade_in_progress(directory, _NOW).attempt_id == "a2"


@pytest.mark.skipif(os.name == "nt", reason="POSIX permissions")
def test_the_files_are_readable_by_their_owner_only(directory):
    _create(directory, "a1")
    assert stat.S_IMODE((directory / IN_PROGRESS_FILE).stat().st_mode) == 0o600
    assert stat.S_IMODE(directory.stat().st_mode) == 0o700
