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

"""Tests for the in-process test-run launcher (REQ-CLI-027)."""

from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest
import yaml

from artalized_pipeline.identity import IdentityStore, RunStatus
from artalized_pipeline.run_launcher import (
    RunLaunchError,
    build_worker_command,
    create_test_run,
    finish_test_run,
    grant_unqualified_capability,
    seed_server_registry,
)


def _write_pipeline(path: Path, nodes: dict, inputs: dict | None = None) -> None:
    pipeline = {"id": "launch-pipeline", "nodes": nodes}
    if inputs:
        pipeline["inputs"] = inputs
    path.write_text(yaml.dump({"pipeline": pipeline}))


def _start(run_lane: str = "main", max_runs: int = 1, policy: str = "queue") -> dict:
    return {
        "type": "start",
        "run_lane": run_lane,
        "max_concurrent_runs": max_runs,
        "on_cap_reached": policy,
    }


class TestCreateTestRun:
    def test_single_start_node_creates_running_row(self, tmp_path):
        pipeline_path = tmp_path / "pipeline.yaml"
        _write_pipeline(pipeline_path, {"trigger": _start()})
        db_path = tmp_path / "identity.db"

        run_id = create_test_run(pipeline_path, tmp_path, db_path)

        run = IdentityStore(db_path).get_run(run_id)
        assert run["status"] == RunStatus.RUNNING.value
        assert run["pipeline_id"] == "launch-pipeline"
        assert run["trigger_metadata"] == "source:test-launcher"

    def test_multiple_start_nodes_use_first_run_lane(self, tmp_path):
        pipeline_path = tmp_path / "pipeline.yaml"
        _write_pipeline(
            pipeline_path,
            {"first": _start("lane-a"), "second": _start("lane-b")},
        )
        db_path = tmp_path / "identity.db"

        run_id = create_test_run(pipeline_path, tmp_path, db_path)

        store = IdentityStore(db_path)
        branch = store.get_branch("launch-pipeline", "lane-a")
        assert store.get_run(run_id)["branch_id"] == branch["id"]
        assert store.get_branch("launch-pipeline", "lane-b") is None

    def test_no_start_node_creates_running_row_on_default_lane(self, tmp_path):
        pipeline_path = tmp_path / "pipeline.yaml"
        _write_pipeline(pipeline_path, {"work": {"type": "script", "script": "echo hi"}})
        db_path = tmp_path / "identity.db"

        run_id = create_test_run(pipeline_path, tmp_path, db_path)

        run = IdentityStore(db_path).get_run(run_id)
        assert run["status"] == RunStatus.RUNNING.value

    def test_cap_drop_raises(self, tmp_path):
        pipeline_path = tmp_path / "pipeline.yaml"
        _write_pipeline(pipeline_path, {"trigger": _start(policy="drop")})
        db_path = tmp_path / "identity.db"
        create_test_run(pipeline_path, tmp_path, db_path)

        with pytest.raises(RunLaunchError, match="cap reached"):
            create_test_run(pipeline_path, tmp_path, db_path)

    def test_cap_queue_returns_pending_row(self, tmp_path):
        pipeline_path = tmp_path / "pipeline.yaml"
        _write_pipeline(pipeline_path, {"trigger": _start(policy="queue")})
        db_path = tmp_path / "identity.db"
        create_test_run(pipeline_path, tmp_path, db_path)

        queued_id = create_test_run(pipeline_path, tmp_path, db_path)

        assert IdentityStore(db_path).get_run(queued_id)["status"] == RunStatus.PENDING.value

    def test_inputs_are_serialised_into_trigger_metadata(self, tmp_path):
        pipeline_path = tmp_path / "pipeline.yaml"
        _write_pipeline(
            pipeline_path,
            {"trigger": _start()},
            inputs={"name": {"type": "text", "label": "Name", "source": "external"}},
        )
        db_path = tmp_path / "identity.db"

        run_id = create_test_run(pipeline_path, tmp_path, db_path, inputs={"name": "value"})

        stored = IdentityStore(db_path).get_run(run_id)["trigger_metadata"]
        assert json.loads(stored) == {"name": "value"}

    def test_unknown_config_override_raises_before_a_row_exists(self, tmp_path):
        pipeline_path = tmp_path / "pipeline.yaml"
        _write_pipeline(pipeline_path, {"trigger": _start()})
        db_path = tmp_path / "identity.db"

        with pytest.raises(RunLaunchError, match="config overrides"):
            create_test_run(pipeline_path, tmp_path, db_path, config_overrides={"unknown": "1"})

        assert IdentityStore(db_path).get_branch("launch-pipeline", "main") is None


class TestCreateTestRunBindingProfile:
    def test_effective_profile_is_used_for_startup_validation(self, tmp_path, monkeypatch):
        from artalized_pipeline import run_launcher

        pipeline_path = tmp_path / "pipeline.yaml"
        _write_pipeline(pipeline_path, {"trigger": _start()})
        seen: dict = {}
        real_validate = run_launcher.validate_pipeline_startup

        def _spy(workspace_root, path, **kwargs):
            seen.update(kwargs)
            return real_validate(workspace_root, path, **kwargs)

        monkeypatch.setattr(run_launcher, "validate_pipeline_startup", _spy)

        create_test_run(pipeline_path, tmp_path, tmp_path / "identity.db", binding_profile="mock")

        assert seen["binding_profile"] == "mock"


class TestCreateTestRunInputValidation:
    def test_undeclared_input_raises_before_a_row_exists(self, tmp_path):
        pipeline_path = tmp_path / "pipeline.yaml"
        _write_pipeline(pipeline_path, {"trigger": _start()})
        db_path = tmp_path / "identity.db"

        with pytest.raises(RunLaunchError, match="unrecognised input key 'typo'"):
            create_test_run(pipeline_path, tmp_path, db_path, inputs={"typo": "1"})

        assert IdentityStore(db_path).get_branch("launch-pipeline", "main") is None


class TestSeedServerRegistry:
    def test_registers_pipelines_and_grants_capabilities_idempotently(self, tmp_path):
        import sqlite3

        db_path = tmp_path / "state.db"
        pipelines = [("review", "packs/p/pipelines/review.yaml", "artalized/p")]

        seed_server_registry(db_path, tmp_path / "ws", pipelines, ("oauth_session",))
        seed_server_registry(db_path, tmp_path / "ws", pipelines, ("oauth_session",))

        connection = sqlite3.connect(str(db_path))
        try:
            assert connection.execute(
                "SELECT id, workspace_path, pipeline_config, pack FROM pipelines"
            ).fetchall() == [
                ("review", str(tmp_path / "ws"), "packs/p/pipelines/review.yaml", "artalized/p")
            ]
            assert connection.execute(
                "SELECT pack, capability FROM pack_capability_grants"
            ).fetchall() == [("artalized/p", "oauth_session")]
        finally:
            connection.close()

    def test_no_pipelines_leaves_the_database_untouched(self, tmp_path):
        db_path = tmp_path / "state.db"

        with pytest.raises(RunLaunchError, match="no pipelines"):
            seed_server_registry(db_path, tmp_path, [], ("oauth_session",))


class TestGrantUnqualifiedCapability:
    def test_the_grant_covers_any_pack_and_is_idempotent(self, tmp_path):
        from artalized_pipeline.pack_capability_grants import pack_holds_capability

        db_path = tmp_path / "state.db"

        grant_unqualified_capability(db_path, "oauth_session")
        grant_unqualified_capability(db_path, "oauth_session")

        assert pack_holds_capability(db_path, "artalized/acme", "oauth_session")
        assert not pack_holds_capability(db_path, "artalized/acme", "git_signing")


class TestBuildWorkerCommand:
    def test_command_targets_the_run_id_worker_path(self, tmp_path):
        command = build_worker_command(
            "run-1", tmp_path / "p.yaml", tmp_path, tmp_path / "db", ["--binding-profile", "mock"]
        )

        assert command[:4] == [sys.executable, "-m", "artalized_pipeline.cli", "run"]
        assert command[command.index("--run-id") + 1] == "run-1"
        assert command[-2:] == ["--binding-profile", "mock"]


class TestFinishTestRun:
    def test_success_marks_run_completed(self, tmp_path):
        pipeline_path = tmp_path / "pipeline.yaml"
        _write_pipeline(pipeline_path, {"trigger": _start()})
        db_path = tmp_path / "identity.db"
        run_id = create_test_run(pipeline_path, tmp_path, db_path)

        finish_test_run(db_path, run_id)

        assert IdentityStore(db_path).get_run(run_id)["status"] == RunStatus.COMPLETED.value

    def test_failure_marks_run_failed_with_reason(self, tmp_path):
        pipeline_path = tmp_path / "pipeline.yaml"
        _write_pipeline(pipeline_path, {"trigger": _start()})
        db_path = tmp_path / "identity.db"
        run_id = create_test_run(pipeline_path, tmp_path, db_path)

        finish_test_run(db_path, run_id, RuntimeError("boom"))

        run = IdentityStore(db_path).get_run(run_id)
        assert run["status"] == RunStatus.FAILED.value
        assert "boom" in run["failure_reason"]


class TestCreateTestRunCommand:
    def _invoke(self, monkeypatch, *argv: str) -> None:
        from artalized_pipeline.cli import main

        monkeypatch.setattr(sys, "argv", ["artalized-engine", "create-test-run", *argv])
        main()

    def test_prints_only_the_run_id_of_a_created_row(self, tmp_path, monkeypatch, capsys):
        pipeline_path = tmp_path / "pipeline.yaml"
        _write_pipeline(pipeline_path, {"trigger": _start()})
        db_path = tmp_path / "identity.db"

        self._invoke(
            monkeypatch, str(pipeline_path), "--workspace", str(tmp_path), "--db", str(db_path)
        )

        run_id = capsys.readouterr().out.strip()
        assert IdentityStore(db_path).get_run(run_id)["status"] == RunStatus.RUNNING.value

    def test_undeclared_input_is_refused_before_a_row_exists(self, tmp_path, monkeypatch, capsys):
        pipeline_path = tmp_path / "pipeline.yaml"
        _write_pipeline(pipeline_path, {"trigger": _start()})
        db_path = tmp_path / "identity.db"

        with pytest.raises(SystemExit) as exit_info:
            self._invoke(
                monkeypatch,
                str(pipeline_path),
                "--workspace",
                str(tmp_path),
                "--db",
                str(db_path),
                "--input",
                "typo=1",
            )

        assert exit_info.value.code == 1
        assert "unrecognised input key 'typo'" in capsys.readouterr().err
        assert IdentityStore(db_path).get_branch("launch-pipeline", "main") is None

    def test_binding_profile_flag_reaches_startup_validation(self, tmp_path, monkeypatch, capsys):
        from artalized_pipeline import run_launcher

        pipeline_path = tmp_path / "pipeline.yaml"
        _write_pipeline(pipeline_path, {"trigger": _start()})
        seen: dict = {}
        real_validate = run_launcher.validate_pipeline_startup

        def _spy(workspace_root, path, **kwargs):
            seen.update(kwargs)
            return real_validate(workspace_root, path, **kwargs)

        monkeypatch.setattr(run_launcher, "validate_pipeline_startup", _spy)

        self._invoke(
            monkeypatch,
            str(pipeline_path),
            "--workspace",
            str(tmp_path),
            "--db",
            str(tmp_path / "identity.db"),
            "--binding-profile",
            "mock",
        )

        assert seen["binding_profile"] == "mock"
