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

"""Tests for the versioned invocation-context contract (server model)."""

import os
import sqlite3
import subprocess

import pytest

from artalized_server.invocation_context import (
    SCHEMA_VERSION,
    InvocationContext,
    InvocationContextError,
    list_git_worktrees,
    lock_key_for,
    longest_prefix_workspace,
    resolve_invocation_context,
)
from artalized_server.run_monitor import RunMonitorStore


def test_roundtrip_preserves_all_fields() -> None:
    ctx = InvocationContext(
        cwd="/w/.worktrees/feat",
        branch="feature/x",
        worktree="/w/.worktrees/feat",
        repo_root="/w",
        exec_cwd="/w/.worktrees/feat",
    )
    assert InvocationContext.from_json(ctx.to_json()) == ctx


def test_schema_version_defaults_to_current() -> None:
    assert InvocationContext(cwd="/w").schema_version == SCHEMA_VERSION


def test_from_json_none_and_invalid_read_as_no_context() -> None:
    assert InvocationContext.from_json(None) is None
    assert InvocationContext.from_json("") is None
    assert InvocationContext.from_json("not json") is None
    # A JSON scalar (not an object) is not a valid contract.
    assert InvocationContext.from_json("42") is None


def test_from_dict_ignores_unknown_and_tolerates_missing() -> None:
    # Forward-compat: an added future field is ignored, version unchanged.
    ctx = InvocationContext.from_dict({"schema_version": 1, "cwd": "/w", "future_field": "ignored"})
    assert ctx.cwd == "/w"
    assert ctx.branch is None
    assert ctx.exec_cwd is None
    # Backward-compat: an empty blob degrades to an empty cwd, not a crash.
    assert InvocationContext.from_dict({}).cwd == ""


def test_with_exec_cwd_sets_only_exec_cwd() -> None:
    base = InvocationContext(cwd="/w", branch="main", worktree="/w", repo_root="/w")
    resolved = base.with_exec_cwd("/w/.worktrees/feat")
    assert resolved.exec_cwd == "/w/.worktrees/feat"
    assert resolved.cwd == base.cwd
    assert resolved.branch == base.branch


def test_run_monitor_persists_and_reads_invocation_context(tmp_path) -> None:
    store = RunMonitorStore(tmp_path / "state.db")
    branch = store.get_or_create_branch("pipe-1", "main", 4, "queue")
    ctx = InvocationContext(
        cwd="/w/.worktrees/feat",
        branch="feat",
        worktree="/w/.worktrees/feat",
        repo_root="/w",
        exec_cwd="/w/.worktrees/feat",
    )
    run = store.create_run(
        pipeline_id="pipe-1",
        branch_id=branch["id"],
        trigger_source="api",
        dag_snapshot_id="snap-1",
        invocation_context=ctx.to_json(),
    )
    assert run["invocation_context"] == ctx.to_json()
    fetched = store.get_run_raw(run["id"])
    assert fetched is not None
    assert InvocationContext.from_json(fetched["invocation_context"]) == ctx


def test_run_monitor_migration_adds_column_to_legacy_db(tmp_path) -> None:
    db_path = tmp_path / "legacy.db"
    # Materialise a pre-feature runs table lacking invocation_context.
    conn = sqlite3.connect(db_path)
    conn.executescript(
        """
        CREATE TABLE branches (
            id TEXT PRIMARY KEY, pipeline_id TEXT NOT NULL, branch_name TEXT NOT NULL,
            max_concurrent_runs INTEGER NOT NULL, on_cap_reached TEXT NOT NULL,
            created_at TEXT NOT NULL, UNIQUE (pipeline_id, branch_name)
        );
        CREATE TABLE runs (
            id TEXT PRIMARY KEY, pipeline_id TEXT NOT NULL, branch_id TEXT NOT NULL,
            run_number INTEGER NOT NULL, trigger_source TEXT NOT NULL,
            trigger_metadata TEXT, dag_snapshot_id TEXT NOT NULL, parent_run_id TEXT,
            status TEXT NOT NULL, start_timestamp TEXT NOT NULL, end_timestamp TEXT,
            UNIQUE (pipeline_id, run_number)
        );
        """
    )
    conn.commit()
    conn.close()

    # Opening the store runs the idempotent migration.
    RunMonitorStore(db_path)
    conn = sqlite3.connect(db_path)
    columns = {row[1] for row in conn.execute("PRAGMA table_info(runs)")}
    conn.close()
    assert "invocation_context" in columns


# ---------------------------------------------------------------------------
# Server-side trigger-time resolution
# ---------------------------------------------------------------------------


def test_longest_prefix_picks_most_specific_root(tmp_path) -> None:
    outer = tmp_path / "w"
    inner = tmp_path / "w" / "nested"
    inner.mkdir(parents=True)
    cwd = inner / "sub"
    cwd.mkdir()
    match = longest_prefix_workspace(str(cwd), [str(outer), str(inner)])
    assert match == str(inner.resolve())


def test_longest_prefix_requires_path_boundary(tmp_path) -> None:
    root = tmp_path / "app"
    sibling = tmp_path / "app-two"
    root.mkdir()
    sibling.mkdir()
    # A string-prefix sibling (app-two) must not match the registered "app".
    assert longest_prefix_workspace(str(sibling), [str(root)]) is None


def test_longest_prefix_none_when_outside_all_roots(tmp_path) -> None:
    root = tmp_path / "w"
    root.mkdir()
    other = tmp_path / "elsewhere"
    other.mkdir()
    assert longest_prefix_workspace(str(other), [str(root)]) is None


def test_resolve_sets_exec_cwd_to_worktree(tmp_path) -> None:
    workspace = tmp_path / "w"
    worktree = workspace / ".worktrees" / "feat"
    worktree.mkdir(parents=True)
    facts = {
        "cwd": str(worktree / "server"),
        "branch": "feat",
        "worktree": str(worktree),
        "repo_root": str(workspace),
    }
    (worktree / "server").mkdir()
    ctx = resolve_invocation_context(facts, [str(workspace)])
    assert ctx.exec_cwd == str(worktree.resolve())
    assert ctx.branch == "feat"
    assert ctx.repo_root == str(workspace.resolve())
    assert ctx.cwd == str((worktree / "server").resolve())


def test_resolve_falls_back_to_cwd_when_no_worktree(tmp_path) -> None:
    workspace = tmp_path / "w"
    workspace.mkdir()
    facts = {"cwd": str(workspace)}
    ctx = resolve_invocation_context(facts, [str(workspace)])
    assert ctx.exec_cwd == str(workspace.resolve())
    assert ctx.worktree is None


def test_resolve_rejects_cwd_outside_registered_roots(tmp_path) -> None:
    workspace = tmp_path / "w"
    workspace.mkdir()
    outside = tmp_path / "outside"
    outside.mkdir()
    with pytest.raises(InvocationContextError):
        resolve_invocation_context({"cwd": str(outside)}, [str(workspace)])


def test_resolve_clamps_worktree_above_registered_root(tmp_path) -> None:
    # Nested-git / monorepo-subpackage topology: the git toplevel (worktree)
    # sits ABOVE the registered workspace root. exec_cwd must stay within the
    # matched root rather than escaping to the git toplevel.
    repo = tmp_path / "repo"
    workspace = repo / "packages" / "app"
    workspace.mkdir(parents=True)
    facts = {
        "cwd": str(workspace),
        "branch": "main",
        "worktree": str(repo),
        "repo_root": str(repo),
    }
    ctx = resolve_invocation_context(facts, [str(workspace)])
    # exec_cwd clamps to the gated cwd, never the escaping git toplevel.
    assert ctx.exec_cwd == str(workspace.resolve())
    assert ctx.exec_cwd != str(repo.resolve())
    # The raw worktree fact is still recorded verbatim for the consumer.
    assert ctx.worktree == str(repo.resolve())


def test_resolve_clamps_worktree_outside_all_roots(tmp_path) -> None:
    # A hand-crafted worktree pointing outside every registered root must not
    # steer exec_cwd out of the registered workspace boundary.
    workspace = tmp_path / "w"
    cwd = workspace / "sub"
    cwd.mkdir(parents=True)
    outside = tmp_path / "elsewhere"
    outside.mkdir()
    facts = {"cwd": str(cwd), "worktree": str(outside)}
    ctx = resolve_invocation_context(facts, [str(workspace)])
    exec_cwd = ctx.exec_cwd
    assert exec_cwd == str(cwd.resolve())
    workspace_root = str(workspace.resolve())
    assert exec_cwd == workspace_root or exec_cwd.startswith(workspace_root + "/")


def test_resolve_rejects_missing_cwd(tmp_path) -> None:
    with pytest.raises(InvocationContextError):
        resolve_invocation_context({"branch": "main"}, [str(tmp_path)])


# ---------------------------------------------------------------------------
# Server-verified linked worktree outside the registered workspace
# ---------------------------------------------------------------------------


def _git(repo, *args: str) -> None:
    subprocess.run(
        ["git", "-C", str(repo), "-c", "user.name=T", "-c", "user.email=t@example.com", *args],
        check=True,
        capture_output=True,
    )


def _init_repo(path) -> None:
    path.mkdir(parents=True)
    subprocess.run(["git", "init", "-q", "-b", "main", str(path)], check=True)
    _git(path, "commit", "-q", "--allow-empty", "-m", "init")


def _outside_worktree(tmp_path):
    """Return (registered repo, linked worktree located outside it)."""
    repo = tmp_path / "repo"
    _init_repo(repo)
    worktree = tmp_path / "outside" / "wt"
    worktree.parent.mkdir()
    _git(repo, "worktree", "add", "-q", str(worktree), "-b", "feature")
    return repo, worktree


def test_list_git_worktrees_lists_main_and_linked(tmp_path) -> None:
    repo, worktree = _outside_worktree(tmp_path)
    listed = list_git_worktrees(str(repo))
    assert listed is not None
    assert set(listed) == {os.path.realpath(repo), os.path.realpath(worktree)}


def test_list_git_worktrees_none_when_not_a_repository(tmp_path) -> None:
    plain = tmp_path / "plain"
    plain.mkdir()
    assert list_git_worktrees(str(plain)) is None


def test_resolve_accepts_verified_worktree_outside_workspace(tmp_path) -> None:
    repo, worktree = _outside_worktree(tmp_path)
    cwd = worktree / "sub"
    cwd.mkdir()
    facts = {
        "cwd": str(cwd),
        "branch": "feature",
        "worktree": str(worktree),
        "repo_root": str(repo),
    }
    ctx = resolve_invocation_context(facts, [str(repo)])
    assert ctx.exec_cwd == os.path.realpath(worktree)
    assert ctx.worktree == os.path.realpath(worktree)
    assert ctx.repo_root == os.path.realpath(repo)
    assert ctx.cwd == os.path.realpath(cwd)
    assert lock_key_for(ctx) == os.path.realpath(worktree)


def test_resolve_accepts_verified_worktree_without_client_repo_root(tmp_path) -> None:
    repo, worktree = _outside_worktree(tmp_path)
    ctx = resolve_invocation_context({"cwd": str(worktree)}, [str(repo)])
    assert ctx.exec_cwd == os.path.realpath(worktree)
    assert ctx.repo_root == os.path.realpath(repo)


def test_resolve_stores_server_verified_facts_not_client_claims(tmp_path) -> None:
    repo, worktree = _outside_worktree(tmp_path)
    facts = {
        "cwd": str(worktree),
        "worktree": str(tmp_path / "claimed-elsewhere"),
        "repo_root": str(tmp_path / "claimed-root"),
    }
    ctx = resolve_invocation_context(facts, [str(repo)])
    assert ctx.worktree == os.path.realpath(worktree)
    assert ctx.repo_root == os.path.realpath(repo)
    assert ctx.exec_cwd == os.path.realpath(worktree)


def test_resolve_refuses_unrelated_repo_claiming_registered_repo_root(tmp_path) -> None:
    repo, _worktree = _outside_worktree(tmp_path)
    unrelated = tmp_path / "unrelated"
    _init_repo(unrelated)
    facts = {"cwd": str(unrelated), "worktree": str(unrelated), "repo_root": str(repo)}
    with pytest.raises(InvocationContextError):
        resolve_invocation_context(facts, [str(repo)])


def test_resolve_refuses_path_boundary_sibling_of_verified_worktree(tmp_path) -> None:
    repo, worktree = _outside_worktree(tmp_path)
    sibling = worktree.parent / "wt-two"
    sibling.mkdir()
    with pytest.raises(InvocationContextError):
        resolve_invocation_context({"cwd": str(sibling), "repo_root": str(repo)}, [str(repo)])


def test_resolve_refuses_plain_directory_outside_every_root(tmp_path) -> None:
    repo, _worktree = _outside_worktree(tmp_path)
    plain = tmp_path / "plain"
    plain.mkdir()
    with pytest.raises(InvocationContextError):
        resolve_invocation_context({"cwd": str(plain)}, [str(repo)])


def test_resolve_refuses_when_worktree_listing_fails(tmp_path) -> None:
    repo, worktree = _outside_worktree(tmp_path)
    facts = {"cwd": str(worktree), "worktree": str(worktree), "repo_root": str(repo)}
    with pytest.raises(InvocationContextError):
        resolve_invocation_context(facts, [str(repo)], worktree_lister=lambda _root: None)


def test_resolve_skips_non_repository_roots_when_verifying(tmp_path) -> None:
    repo, worktree = _outside_worktree(tmp_path)
    home = tmp_path / "home-project"
    home.mkdir()
    ctx = resolve_invocation_context({"cwd": str(worktree)}, [str(home), str(repo)])
    assert ctx.exec_cwd == os.path.realpath(worktree)


def test_resolve_in_root_cwd_never_consults_the_worktree_lister(tmp_path) -> None:
    workspace = tmp_path / "w"
    workspace.mkdir()

    def forbidden(_root: str):
        raise AssertionError("worktree lister must not run for an in-root cwd")

    ctx = resolve_invocation_context(
        {"cwd": str(workspace)}, [str(workspace)], worktree_lister=forbidden
    )
    assert ctx.exec_cwd == str(workspace.resolve())
