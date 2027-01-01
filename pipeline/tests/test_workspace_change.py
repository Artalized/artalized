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

import sqlite3
import subprocess
from pathlib import Path

import pytest

import tests._helpers as h
from artalized_pipeline.engine import run_pipeline
from artalized_pipeline.identity import IdentityStore, NodeRunStatus, RunStatus
from artalized_pipeline.workspace_change import (
    WorkspaceChangeTracker,
    capture_snapshot,
    measure_change,
    tracker_for,
)
from artalized_pipeline.worktree_lock import WorktreeLockStore


def _git(root: Path, *args: str) -> None:
    subprocess.run(["git", "-C", str(root), *args], check=True, capture_output=True)


@pytest.fixture
def repository(tmp_path: Path) -> Path:
    root = tmp_path / "repo"
    root.mkdir()
    _git(root, "init", "-q")
    _git(root, "config", "user.email", "t@example.invalid")
    _git(root, "config", "user.name", "t")
    (root / "tracked.txt").write_text("one\n")
    _git(root, "add", ".")
    _git(root, "commit", "-q", "-m", "init")
    return root


@pytest.fixture
def store(tmp_path: Path) -> IdentityStore:
    return IdentityStore(tmp_path / "state.db")


def test_measure_counts_commit_edit_and_untracked(repository: Path) -> None:
    start = capture_snapshot(repository)
    (repository / "tracked.txt").write_text("two\n")
    (repository / "new.txt").write_text("x\n")
    _git(repository, "commit", "-q", "-am", "edit")
    end = capture_snapshot(repository)

    change = measure_change(start, end)

    assert change is not None
    assert change.files_changed == 2
    assert change.commits_made == 1


def test_measure_uncommitted_edit_counts_without_commit(repository: Path) -> None:
    start = capture_snapshot(repository)
    (repository / "tracked.txt").write_text("dirty\n")
    change = measure_change(start, capture_snapshot(repository))
    assert change is not None
    assert (change.files_changed, change.commits_made) == (1, 0)


def test_measure_no_change_is_zero(repository: Path) -> None:
    change = measure_change(capture_snapshot(repository), capture_snapshot(repository))
    assert change is not None
    assert (change.files_changed, change.commits_made) == (0, 0)


def test_non_git_directory_is_unknown(tmp_path: Path) -> None:
    plain = tmp_path / "plain"
    plain.mkdir()
    assert capture_snapshot(plain) is None
    assert measure_change(None, None) is None


def test_workspace_columns_migrate_and_pre_change_row_reads_null(tmp_path: Path) -> None:
    database = tmp_path / "state.db"
    IdentityStore(database)
    with sqlite3.connect(database) as conn:
        conn.row_factory = sqlite3.Row
        for column in (
            "workspace_root",
            "workspace_files_changed",
            "workspace_commits_made",
            "workspace_change_attribution",
        ):
            conn.execute(f"ALTER TABLE node_runs DROP COLUMN {column}")
        conn.commit()
    store = IdentityStore(database)
    node_run = store.get_node_run(_node_run(store)["id"])
    assert node_run["workspace_change_attribution"] is None
    assert node_run["workspace_files_changed"] is None
    with sqlite3.connect(database) as conn:
        columns = {row[1] for row in conn.execute("PRAGMA table_info(node_runs)")}
    assert {
        "workspace_root",
        "workspace_files_changed",
        "workspace_commits_made",
        "workspace_change_attribution",
    } <= columns


def _node_run(store: IdentityStore, node_type: str = "script") -> dict:
    branch = store.create_branch("pipe", "main")
    run = store.create_run("pipe", branch["id"], "api", dag_snapshot_id="snap-1")
    store.transition_run(run["id"], RunStatus.RUNNING)
    return store.create_node_run(run["id"], "scan", node_type=node_type)


def test_record_rejects_unknown_attribution_and_nulls_unattributed_counts(
    store: IdentityStore,
) -> None:
    node_run = _node_run(store)
    with pytest.raises(ValueError):
        store.record_node_run_workspace_change(node_run["id"], "/w", 1, 1, "bogus")

    store.record_node_run_workspace_change(node_run["id"], "/w", 3, 1, "not_attributable")
    row = store.get_node_run(node_run["id"])
    assert row["workspace_change_attribution"] == "not_attributable"
    assert row["workspace_files_changed"] is None
    assert row["workspace_commits_made"] is None

    store.record_node_run_workspace_change(node_run["id"], "/w", 3, 1, "attributed")
    row = store.get_node_run(node_run["id"])
    assert (row["workspace_files_changed"], row["workspace_commits_made"]) == (3, 1)


def test_concurrent_query_finds_overlap_and_skips_containers(store: IdentityStore) -> None:
    first = _node_run(store)
    run_id = first["run_id"]
    store.record_node_run_workspace_change(first["id"], "/w", 1, 0, "attributed")
    other = store.create_node_run(run_id, "other", node_type="script")
    store.record_node_run_workspace_change(other["id"], "/w", 1, 0, "attributed")
    container = store.create_node_run(run_id, "wrap", node_type="pipeline")
    store.record_node_run_workspace_change(container["id"], "/w", 1, 0, "attributed")

    found = store.concurrent_workspace_node_runs(first["id"], "/w", first["start_timestamp"], None)

    assert [row["id"] for row in found] == [other["id"]]
    elsewhere = store.concurrent_workspace_node_runs(
        first["id"], "/elsewhere", first["start_timestamp"], None
    )
    assert elsewhere == []


def _run_script_pipeline(
    workspace: Path, identity_store: IdentityStore, script_body: str
) -> tuple[str, dict]:
    scripts = workspace / "scripts"
    scripts.mkdir(exist_ok=True)
    (scripts / "work.sh").write_text("#!/usr/bin/env bash\nset -e\n" + script_body)
    (scripts / "work.sh").chmod(0o755)
    pipeline_path = h.write_pipeline(
        workspace,
        h.minimal_pipeline({"work": {"type": "script", "script": "scripts/work.sh"}}),
    )
    state = h.make_store(workspace)
    h.register(state, "test-pipeline")
    branch = identity_store.get_or_create_branch("test-pipeline", "main")
    run = identity_store.create_run(
        pipeline_id="test-pipeline",
        branch_id=branch["id"],
        trigger_source="api",
        dag_snapshot_id="snap-test",
    )
    identity_store.transition_run(run["id"], RunStatus.RUNNING)
    run_pipeline(
        "test-pipeline",
        pipeline_path,
        workspace,
        state,
        run_id=run["id"],
        identity_store=identity_store,
    )
    node_run = next(
        row for row in identity_store.list_node_runs(run["id"]) if row["node_id"] == "work"
    )
    return run["id"], node_run


def test_engine_records_attributed_change_of_a_committing_script(
    repository: Path, tmp_path: Path
) -> None:
    identity_store = IdentityStore(tmp_path / "identity.db")

    _, node_run = _run_script_pipeline(
        repository,
        identity_store,
        "echo made > made.txt\ngit add made.txt\ngit -c user.email=a@b.c -c user.name=n commit -qm made\n",
    )

    assert node_run["workspace_change_attribution"] == "attributed"
    assert node_run["workspace_commits_made"] == 1
    assert node_run["workspace_files_changed"] >= 1
    assert node_run["workspace_root"] == str(repository.resolve())


def test_engine_records_unknown_outside_a_git_workspace(tmp_path: Path) -> None:
    workspace = tmp_path / "plain"
    workspace.mkdir()
    identity_store = IdentityStore(tmp_path / "identity.db")

    _, node_run = _run_script_pipeline(workspace, identity_store, "echo hi > out.txt\n")

    assert node_run["workspace_change_attribution"] == "unknown"
    assert node_run["workspace_files_changed"] is None
    assert node_run["workspace_commits_made"] is None


def _tracked_execution(
    store: IdentityStore, repository: Path, short_id: str, run_id: str | None = None
) -> tuple[dict, WorkspaceChangeTracker]:
    tracker = tracker_for(store)
    if run_id is None:
        branch = store.get_or_create_branch("pipe", "main")
        run_id = store.create_run("pipe", branch["id"], "api", dag_snapshot_id="snap")["id"]
        store.transition_run(run_id, RunStatus.RUNNING)
    node_run = store.create_node_run(run_id, short_id, node_type="script")
    tracker.begin(node_run["id"], repository)
    return node_run, tracker


def test_overlapping_executions_on_one_workspace_are_not_attributable(
    repository: Path, store: IdentityStore
) -> None:
    first, _ = _tracked_execution(store, repository, "first")
    second, _ = _tracked_execution(store, repository, "second", first["run_id"])
    (repository / "x.txt").write_text("x\n")

    store.transition_node_run(first["id"], NodeRunStatus.COMPLETED)
    store.transition_node_run(second["id"], NodeRunStatus.COMPLETED)

    for node_run in (first, second):
        row = store.get_node_run(node_run["id"])
        assert row["workspace_change_attribution"] == "not_attributable"
        assert row["workspace_files_changed"] is None
        assert row["workspace_commits_made"] is None


def test_workspace_locked_by_another_active_run_is_not_attributable(
    repository: Path, store: IdentityStore
) -> None:
    other_branch = store.get_or_create_branch("other-pipe", "main")
    other_run = store.create_run("other-pipe", other_branch["id"], "api", dag_snapshot_id="s")
    store.transition_run(other_run["id"], RunStatus.RUNNING)
    WorktreeLockStore(store.db_path, store).acquire(repository.resolve(), other_run["id"])
    node_run, _ = _tracked_execution(store, repository, "locked")
    (repository / "y.txt").write_text("y\n")

    store.transition_node_run(node_run["id"], NodeRunStatus.COMPLETED)

    row = store.get_node_run(node_run["id"])
    assert row["workspace_change_attribution"] == "not_attributable"
    assert row["workspace_files_changed"] is None


def test_node_run_never_begun_stays_unrecorded(repository: Path, store: IdentityStore) -> None:
    tracker_for(store)
    node_run = _node_run(store)

    store.transition_node_run(node_run["id"], NodeRunStatus.COMPLETED)

    row = store.get_node_run(node_run["id"])
    assert row["workspace_change_attribution"] is None
    assert row["workspace_root"] is None
