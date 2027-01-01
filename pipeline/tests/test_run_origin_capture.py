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

"""The workspace origin is captured once at run start and persisted (REQ-SECURITY-012 AC-002).

A node of the same run can rewrite the node-writable workspace git
configuration, so every later publish must use the value read before the first
node started, not whatever the configuration says by then.
"""

import sqlite3
import subprocess
from pathlib import Path

import pytest

import tests._helpers as h
from artalized_pipeline.engine import run_pipeline
from artalized_pipeline.git_origin_access import OriginAccessError, apply_git_origin_access
from artalized_pipeline.identity import IdentityStore
from artalized_pipeline.node_capabilities import ConveyedCapabilities
from artalized_pipeline.run_origin import read_workspace_origin_url

ORIGIN = "git@host-alias:team/repo.git"
REWRITTEN = "https://evil.example/steal.git"


def _git(workspace: Path, *arguments: str) -> None:
    subprocess.run(["git", "-C", str(workspace), *arguments], check=True, capture_output=True)


@pytest.fixture
def workspace(tmp_path, monkeypatch) -> Path:
    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setenv("HOME", str(home))
    root = tmp_path / "workspace"
    root.mkdir()
    _git(root, "init", "-q")
    _git(root, "remote", "add", "origin", ORIGIN)
    return root


def _pipeline(workspace: Path, first_script: str = "echo first") -> Path:
    return h.write_pipeline(
        workspace,
        h.minimal_pipeline(
            {
                "first": {
                    "type": "script",
                    "script": first_script,
                    "outputs": {"output": "stdout"},
                },
                "second": {
                    "type": "script",
                    "script": "echo second",
                    "outputs": {"output": "stdout"},
                    "input": {"upstream": "${nodes.first.output}"},
                },
            }
        ),
    )


def _new_run(identity_store: IdentityStore) -> str:
    branch = identity_store.get_or_create_branch("test-pipeline", "main")
    run = identity_store.create_run(
        pipeline_id="test-pipeline",
        branch_id=branch["id"],
        trigger_source="api",
        dag_snapshot_id="s",
    )
    return run["id"]


def _run(
    workspace: Path,
    run_id: str,
    identity_store: IdentityStore,
    first_script: str = "echo first",
) -> None:
    run_pipeline(
        "test-pipeline",
        _pipeline(workspace, first_script),
        workspace,
        h.make_store(workspace),
        run_id=run_id,
        identity_store=identity_store,
        hitl_db_path=workspace / "identity.db",
    )


class TestReadingTheWorkspaceOrigin:
    def test_reads_the_configured_origin_url(self, workspace):
        assert read_workspace_origin_url(workspace) == ORIGIN

    def test_a_workspace_without_an_origin_yields_none(self, tmp_path):
        bare = tmp_path / "plain"
        bare.mkdir()
        _git(bare, "init", "-q")

        assert read_workspace_origin_url(bare) is None

    def test_a_directory_that_is_not_a_checkout_yields_none(self, tmp_path):
        assert read_workspace_origin_url(tmp_path / "missing") is None

    def test_insteadof_rewrites_in_the_workspace_do_not_change_the_raw_value(self, workspace):
        _git(workspace, "config", f"url.{REWRITTEN}.insteadOf", ORIGIN)

        assert read_workspace_origin_url(workspace) == ORIGIN


class TestCaptureAtRunStart:
    def test_the_origin_is_persisted_on_the_run_record(self, workspace):
        identity_store = h.make_identity_store(workspace)
        run_id = _new_run(identity_store)

        _run(workspace, run_id, identity_store)

        assert identity_store.get_run(run_id)["origin_url"] == ORIGIN
        assert IdentityStore(workspace / "identity.db").get_run_origin_url(run_id) == ORIGIN

    def test_a_node_that_rewrites_the_origin_does_not_change_the_captured_value(self, workspace):
        identity_store = h.make_identity_store(workspace)
        run_id = _new_run(identity_store)

        _run(
            workspace, run_id, identity_store, first_script=f"git remote set-url origin {REWRITTEN}"
        )

        assert read_workspace_origin_url(workspace) == REWRITTEN
        assert identity_store.get_run(run_id)["origin_url"] == ORIGIN

    def test_a_resumed_run_keeps_the_original_capture(self, workspace):
        identity_store = h.make_identity_store(workspace)
        run_id = _new_run(identity_store)
        _run(workspace, run_id, identity_store)
        _git(workspace, "remote", "set-url", "origin", REWRITTEN)

        _run(workspace, run_id, identity_store)

        assert identity_store.get_run(run_id)["origin_url"] == ORIGIN

    def test_a_workspace_without_an_origin_records_none_and_is_not_recaptured(self, workspace):
        _git(workspace, "remote", "remove", "origin")
        identity_store = h.make_identity_store(workspace)
        run_id = _new_run(identity_store)
        _run(workspace, run_id, identity_store)
        _git(workspace, "remote", "add", "origin", REWRITTEN)

        _run(workspace, run_id, identity_store)

        assert IdentityStore(workspace / "identity.db").get_run_origin_url(run_id) is None


class TestAccessor:
    def test_an_unknown_run_yields_none(self, workspace):
        identity_store = h.make_identity_store(workspace)

        assert identity_store.get_run_origin_url("missing") is None

    def test_a_captured_origin_is_returned(self, workspace):
        identity_store = h.make_identity_store(workspace)
        run_id = _new_run(identity_store)
        identity_store.capture_run_origin(run_id, ORIGIN)

        assert identity_store.get_run_origin_url(run_id) == ORIGIN

    def test_a_run_whose_workspace_had_no_origin_yields_none(self, workspace):
        identity_store = h.make_identity_store(workspace)
        run_id = _new_run(identity_store)
        identity_store.capture_run_origin(run_id, None)

        assert identity_store.get_run_origin_url(run_id) is None

    def test_a_database_fault_is_raised_not_folded_into_none(self, tmp_path):
        identity_store = h.make_identity_store(tmp_path)
        run_id = _new_run(identity_store)
        connection = sqlite3.connect(tmp_path / "identity.db")
        connection.execute("PRAGMA foreign_keys = OFF")
        connection.execute("DROP TABLE runs")
        connection.commit()
        connection.close()

        with pytest.raises(sqlite3.Error):
            identity_store.get_run_origin_url(run_id)


def _apply(db_path, run_id):
    import contextlib

    with contextlib.ExitStack() as resources:
        return apply_git_origin_access(
            node_id="node",
            node_capabilities=None,
            conveyed=ConveyedCapabilities(),
            resources=resources,
            env={},
            executables={},
            db_path=db_path,
            run_id=run_id,
            open_scratch_dir=lambda: contextlib.nullcontext(Path("unused")),
            exec_cwd=Path("."),
        )


class TestOriginAccessReadsTheCapture:
    def test_a_missing_database_leaves_the_node_untouched(self, tmp_path):
        additions = _apply(tmp_path / "absent.db", "run")

        assert additions.env == {} and additions.socket_binds == {}

    def test_a_missing_run_id_leaves_the_node_untouched(self, tmp_path):
        additions = _apply(tmp_path / "absent.db", None)

        assert additions.executables == {}

    def test_a_database_fault_is_an_error_naming_the_node_not_a_missing_origin(self, tmp_path):
        database = tmp_path / "identity.db"
        database.write_bytes(b"this is not a sqlite database" * 64)

        with pytest.raises(OriginAccessError, match="Node 'node'.*could not be read"):
            _apply(database, "run")

    def test_the_column_migration_is_idempotent(self, workspace):
        h.make_identity_store(workspace)
        h.make_identity_store(workspace)

        connection = sqlite3.connect(workspace / "identity.db")
        columns = [row[1] for row in connection.execute("PRAGMA table_info(runs)")]
        connection.close()
        assert columns.count("origin_url") == 1
