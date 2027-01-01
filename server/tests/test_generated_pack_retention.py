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

"""Server retention of generated packs: project removal releases keys, prunes never cross worktrees."""

import os
import sqlite3
import time
from pathlib import Path

import pytest

from artalized_pipeline.config_root import bind_config_root, unbind_config_root
from artalized_pipeline.generated_packs import (
    generated_pack_directory,
    generated_pack_store,
    write_run_marker,
)
from artalized_pipeline.state import SQLiteStateStore as EngineStateStore
from artalized_server.projects import ProjectRegistry
from artalized_server.run_monitor import RunMonitorStore
from artalized_server.state import PipelineRecord, PipelineStatus, utcnow
from artalized_server.store import SQLiteStateStore

PACK = "reference-generated"
SECONDS_PER_DAY = 86400
UNUSED_DAYS = 30


class World:
    """One server database, one workspace, and an engine view of the same database."""

    def __init__(self, root: Path, name: str, config_root: Path) -> None:
        self.workspace = root / name
        self.workspace.mkdir()
        bind_config_root(self.workspace, config_root)
        self.database = root / f"{name}.db"
        self.store = SQLiteStateStore(db_path=self.database)
        self.store.open()
        self.monitor = RunMonitorStore(self.database)
        self.engine = EngineStateStore(self.database)
        self.project = ProjectRegistry(self.store).register(
            name, str(self.workspace), config_root=str(config_root)
        )

    def close(self) -> None:
        self.store.close()
        unbind_config_root(self.workspace)

    def hold_key(self, run_id: str, key: str, age_days: float = 0.0) -> Path:
        """Publish *key* and record a run of this project that pins it."""
        directory = publish_key(self.workspace, key, age_days)
        pipeline_id = f"pipeline-{run_id}"
        now = utcnow()
        self.store.save_pipeline(
            PipelineRecord(
                id=pipeline_id,
                workspace_path=self.project.workspace_path,
                pipeline_config="{}",
                status=PipelineStatus.RUNNING,
                retry_count=0,
                max_retries=0,
                last_error=None,
                pid=None,
                scheduled_at=None,
                created_at=now,
                updated_at=now,
            )
        )
        connection = sqlite3.connect(self.database)
        connection.execute("PRAGMA foreign_keys = OFF")
        connection.execute(
            "INSERT INTO runs (id, pipeline_id, branch_id, run_number, trigger_source, "
            "dag_snapshot_id, status, start_timestamp) "
            "VALUES (?, ?, 'branch', 1, 'manual', 'snapshot', 'completed', '2026-01-01T00:00:00Z')",
            (run_id, pipeline_id),
        )
        connection.commit()
        connection.close()
        self.engine.record_generated_pack(run_id, PACK, "extension", key, {})
        write_run_marker(self.workspace, PACK, key, run_id)
        age(directory, age_days)
        return directory


def age(path: Path, age_days: float) -> None:
    moment = time.time() - age_days * SECONDS_PER_DAY
    os.utime(path, (moment, moment))


def publish_key(workspace: Path, key: str, age_days: float = 0.0) -> Path:
    directory = generated_pack_directory(workspace, PACK, key)
    (directory / "pipelines").mkdir(parents=True)
    (directory / "manifest.json").write_text("{}")
    age(directory, age_days)
    return directory


@pytest.fixture
def shared_root(tmp_path) -> Path:
    root = tmp_path / "cfg"
    root.mkdir()
    return root


@pytest.fixture
def world(tmp_path, shared_root):
    instance = World(tmp_path, "worktree-a", shared_root)
    yield instance
    instance.close()


def test_removing_a_project_releases_the_keys_its_runs_pinned_once_unused(world):
    directory = world.hold_key("run-1", "pinned", age_days=UNUSED_DAYS + 1)

    world.store.delete_project(world.project.id)

    assert not directory.exists()
    assert world.engine.generated_packs_for_run("run-1") == {}


def test_removing_a_project_keeps_a_key_resolved_within_the_window(world):
    directory = world.hold_key("run-1", "recent", age_days=1)

    world.store.delete_project(world.project.id)

    assert directory.is_dir()
    assert list((directory / ".refs").iterdir()) == []
    assert world.engine.generated_packs_for_run("run-1") == {}


def test_removing_a_project_keeps_a_key_another_runs_marker_holds(world):
    directory = world.hold_key("run-1", "shared", age_days=UNUSED_DAYS + 1)
    write_run_marker(world.workspace, PACK, "shared", "run-elsewhere")
    age(directory, UNUSED_DAYS + 1)

    world.store.delete_project(world.project.id)

    assert directory.is_dir()
    assert [marker.name for marker in (directory / ".refs").iterdir()] == ["run-elsewhere"]


def test_a_removal_records_run_history_as_kept(world):
    world.hold_key("run-1", "pinned", age_days=UNUSED_DAYS + 1)

    world.store.delete_project(world.project.id)

    assert world.monitor.run_exists("run-1")


def test_the_history_prune_collects_a_key_generated_at_registration_past_the_window(world):
    old = publish_key(world.workspace, "old", age_days=UNUSED_DAYS + 1)
    young = publish_key(world.workspace, "young", age_days=UNUSED_DAYS - 1)

    world.monitor.prune_history_to_cap()

    assert not old.exists()
    assert young.is_dir()


def test_the_history_prune_keeps_a_key_a_marker_holds_regardless_of_age(world):
    directory = world.hold_key("run-1", "held", age_days=400)

    world.monitor.prune_history_to_cap()

    assert directory.is_dir()


def test_a_prune_from_another_worktree_never_removes_a_key_a_run_here_holds(
    tmp_path, shared_root, world
):
    held = world.hold_key("run-a", "held-by-a", age_days=UNUSED_DAYS + 10)
    other = World(tmp_path, "worktree-b", shared_root)
    try:
        unused = publish_key(other.workspace, "unused", age_days=UNUSED_DAYS + 10)

        other.monitor.prune_history_to_cap()
    finally:
        other.close()

    assert held.is_dir()
    assert (held / ".refs" / "run-a").is_file()
    assert not unused.exists()


def test_a_workspace_without_generated_packs_collects_nothing_and_creates_nothing(world):
    world.monitor.prune_history_to_cap()

    assert not generated_pack_store(world.workspace).exists()


def test_a_collection_failure_is_logged_and_never_raised(world, monkeypatch, caplog):
    def fail(*_arguments):
        raise OSError("disk gone")

    monkeypatch.setattr("artalized_server.run_monitor.collect_unused_generated_packs", fail)
    publish_key(world.workspace, "old", age_days=UNUSED_DAYS + 1)

    world.monitor.prune_history_to_cap()

    assert "generated-pack collection failed" in caplog.text
