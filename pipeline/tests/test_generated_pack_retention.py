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

"""Retention of generated packs: markers hold a key, an unused window releases it (AC 4, AC 14)."""

import json
import os
import sqlite3
import time
from pathlib import Path

import pytest

from artalized_pipeline import pack_resolution
from artalized_pipeline.config_root import bind_config_root, unbind_config_root
from artalized_pipeline.generated_packs import (
    collect_unused_generated_packs,
    compute_generation_key,
    forget_generated_packs_for_runs,
    generated_pack_directory,
    generated_pack_store,
    write_run_marker,
)
from artalized_pipeline.history_config import (
    HistoryConfigError,
    load_history_settings,
)
from artalized_pipeline.pack_generator import generating_extensions
from artalized_pipeline.pack_resolution import generated_pack_root
from artalized_pipeline.state import SQLiteStateStore

REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
PLATFORM_PACKS = REPOSITORY_ROOT / "packs"
PACK = "reference-generated"
UNUSED_DAYS = 30
SECONDS_PER_DAY = 86400


@pytest.fixture
def workspace(tmp_path) -> Path:
    root = tmp_path / "workspace"
    root.mkdir()
    return root


def _publish_key(workspace: Path, key: str, age_days: float = 0.0) -> Path:
    directory = generated_pack_directory(workspace, PACK, key)
    (directory / "pipelines").mkdir(parents=True)
    (directory / "manifest.json").write_text("{}")
    _age(directory, age_days)
    return directory


def _age(path: Path, age_days: float) -> None:
    moment = time.time() - age_days * SECONDS_PER_DAY
    os.utime(path, (moment, moment))


def _collect(workspace: Path, now: float | None = None) -> list[Path]:
    return collect_unused_generated_packs(generated_pack_store(workspace), UNUSED_DAYS, now)


def _record_run(state: SQLiteStateStore, workspace: Path, run_id: str, key: str) -> None:
    state.record_generated_pack(run_id, PACK, "extension", key, {})
    write_run_marker(workspace, PACK, key, run_id)


def test_a_key_with_a_marker_survives_collection_regardless_of_age(workspace):
    directory = _publish_key(workspace, "held")
    write_run_marker(workspace, PACK, "held", "run-1")
    _age(directory, 400)

    assert _collect(workspace) == []
    assert directory.is_dir()


def test_an_unmarked_key_is_collected_past_the_window_and_kept_within_it(workspace):
    old = _publish_key(workspace, "old", age_days=UNUSED_DAYS + 1)
    young = _publish_key(workspace, "young", age_days=UNUSED_DAYS - 1)

    removed = _collect(workspace)

    assert removed == [old]
    assert not old.exists()
    assert young.is_dir()


def test_resolving_a_key_touches_it_so_it_is_not_collected(tmp_path, monkeypatch):
    monkeypatch.setenv(pack_resolution.PACK_SOURCE_ENV_VAR, str(PLATFORM_PACKS))
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    generating_workspace = tmp_path / "generating"
    (generating_workspace / ".artalized/reference-generator/runtime").mkdir(parents=True)
    (generating_workspace / ".artalized/dependencies.json").write_text(
        json.dumps({"packs": ["reference"]})
    )
    owner = generating_extensions(generating_workspace)[PACK]
    key = compute_generation_key(generating_workspace, owner)
    directory = _publish_key(generating_workspace, key, age_days=UNUSED_DAYS + 5)
    unresolved = _publish_key(generating_workspace, "unresolved", age_days=UNUSED_DAYS + 5)

    generated_pack_root(generating_workspace, PACK)
    removed = _collect(generating_workspace)

    assert removed == [unresolved]
    assert directory.is_dir()


def test_a_workspace_without_generated_packs_collects_nothing_and_creates_nothing(workspace):
    assert _collect(workspace) == []
    assert not generated_pack_store(workspace).exists()


def test_stale_staging_and_lock_entries_are_removed_and_young_ones_kept(workspace):
    pack_directory = _publish_key(workspace, "live").parent
    old_staging = pack_directory / ".staging-dead-1"
    (old_staging / "output").mkdir(parents=True)
    young_staging = pack_directory / ".staging-live-2"
    young_staging.mkdir()
    old_lock = pack_directory / ".lock-gone"
    old_lock.write_text("")
    young_lock = pack_directory / ".lock-new"
    young_lock.write_text("")
    for stale in (old_staging, old_lock):
        _age(stale, UNUSED_DAYS + 1)

    _collect(workspace)

    assert not old_staging.exists()
    assert not old_lock.exists()
    assert young_staging.is_dir()
    assert young_lock.is_file()
    assert generated_pack_directory(workspace, PACK, "live").is_dir()


def test_forgetting_the_last_run_releases_the_key_once_unused_past_the_window(tmp_path, workspace):
    state = SQLiteStateStore(tmp_path / "state.db")
    directory = _publish_key(workspace, "shared")
    _record_run(state, workspace, "run-1", "shared")
    _record_run(state, workspace, "run-2", "shared")
    _age(directory, UNUSED_DAYS + 1)
    connection = sqlite3.connect(tmp_path / "state.db")

    forget_generated_packs_for_runs(workspace, connection, ["run-1"], UNUSED_DAYS)
    assert directory.is_dir()
    assert not (directory / ".refs" / "run-1").exists()
    assert state.generated_packs_for_run("run-1") == {}

    forget_generated_packs_for_runs(workspace, connection, ["run-2"], UNUSED_DAYS)
    assert not directory.exists()
    assert state.generated_packs_for_run("run-2") == {}


def test_forgetting_a_run_keeps_a_key_resolved_within_the_window(tmp_path, workspace):
    state = SQLiteStateStore(tmp_path / "state.db")
    directory = _publish_key(workspace, "recent")
    _record_run(state, workspace, "run-1", "recent")
    connection = sqlite3.connect(tmp_path / "state.db")

    forget_generated_packs_for_runs(workspace, connection, ["run-1"], UNUSED_DAYS)

    assert directory.is_dir()
    assert list((directory / ".refs").iterdir()) == []


def test_forgetting_runs_with_no_record_is_a_no_op(tmp_path, workspace):
    SQLiteStateStore(tmp_path / "state.db")
    connection = sqlite3.connect(tmp_path / "state.db")

    assert forget_generated_packs_for_runs(workspace, connection, ["missing"], UNUSED_DAYS) == []
    assert not generated_pack_store(workspace).exists()


def test_a_prune_in_one_worktree_never_removes_a_key_another_worktrees_run_holds(tmp_path):
    shared_root = tmp_path / "cfg"
    shared_root.mkdir()
    worktree_a = tmp_path / "worktree-a"
    worktree_b = tmp_path / "worktree-b"
    for worktree in (worktree_a, worktree_b):
        worktree.mkdir()
        bind_config_root(worktree, shared_root)
    try:
        state_a = SQLiteStateStore(tmp_path / "state-a.db")
        SQLiteStateStore(tmp_path / "state-b.db")
        held = _publish_key(worktree_a, "held-by-a")
        _record_run(state_a, worktree_a, "run-a", "held-by-a")
        _age(held, UNUSED_DAYS + 10)
        unused = _publish_key(worktree_b, "unused", age_days=UNUSED_DAYS + 10)

        removed = _collect(worktree_b)
        connection_b = sqlite3.connect(tmp_path / "state-b.db")
        forget_generated_packs_for_runs(worktree_b, connection_b, ["run-a"], UNUSED_DAYS)
    finally:
        for worktree in (worktree_a, worktree_b):
            unbind_config_root(worktree)

    assert removed == [unused]
    assert held.is_dir()
    assert (held / ".refs" / "run-a").is_file()


def test_the_unused_window_defaults_to_thirty_days(tmp_path):
    assert load_history_settings(tmp_path / "missing.toml").generated_pack_unused_days == 30


def test_the_unused_window_override_is_read(tmp_path):
    config = tmp_path / "config.toml"
    config.write_text("[server]\ngenerated_pack_unused_days = 7\n")
    assert load_history_settings(config).generated_pack_unused_days == 7


@pytest.mark.parametrize("bad_value", ["0", "-3", "true", '"5"', "2.5"])
def test_an_invalid_unused_window_is_rejected(tmp_path, bad_value):
    config = tmp_path / "config.toml"
    config.write_text(f"[server]\ngenerated_pack_unused_days = {bad_value}\n")
    with pytest.raises(HistoryConfigError, match="generated_pack_unused_days"):
        load_history_settings(config)
