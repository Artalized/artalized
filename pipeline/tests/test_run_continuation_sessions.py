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

"""The session store of a failed or cancelled run is kept for its continuation (REQ-PIPELINE-134 AC-005).

The agent tool is a CLI double: no model is called.
"""

import json
import sys
from pathlib import Path
from unittest.mock import patch

import pytest
import yaml

import tests._helpers as h
from artalized_pipeline import cli, runner
from artalized_pipeline.engine import run_pipeline
from artalized_pipeline.identity import IdentityStore, RunStatus
from artalized_pipeline.run_continuation import preserve_unfinished_run
from artalized_pipeline.run_continuation_plan import build_continuation_plan
from artalized_pipeline.run_session_store import (
    keep_session_store,
    kept_session_store_exists,
    kept_session_store_root,
    remove_kept_session_store,
    restore_session_store,
)

PIPELINE_ID = "session-continuation"
CONTRACT = "svc.report"

# Reports session `sess-<n>`; the resuming node fails until the flag file exists.
_DOUBLE_SCRIPT = """#!/usr/bin/env python3
import json
import os
import sys

argv = sys.argv[1:]
with open({log!r}, "a") as log:
    log.write(json.dumps(argv) + "\\n")
if "--resume" in argv and not os.path.exists({flag!r}):
    sys.exit(1)
print(json.dumps({{"type": "result", "result": "answer", "session_id": "sess-base"}}))
"""


@pytest.fixture
def scratch(tmp_path, monkeypatch) -> Path:
    root = tmp_path / "scratch"
    monkeypatch.setattr(runner, "_NODE_TMP_ROOT", root)
    return root


def _populate_scratch(scratch_root: Path, run_id: str) -> None:
    home = scratch_root / run_id / "claude-home" / "projects"
    home.mkdir(parents=True)
    (home / "sess-base.jsonl").write_text("{}")
    oauth = scratch_root / run_id / "claude-oauth-session"
    oauth.mkdir(parents=True)
    (oauth / ".credentials.json").write_text('{"token": "secret"}')
    (oauth / "settings.json").write_text("{}")
    package_cache = oauth / ".cache" / "uv"
    package_cache.mkdir(parents=True)
    (package_cache / "wheel").write_text("")


class TestKeptSessionStore:
    def test_the_stores_are_kept_without_the_credential_copy(self, tmp_path, scratch):
        workspace = tmp_path / "workspace"
        workspace.mkdir()
        _populate_scratch(scratch, "run-1")

        kept = keep_session_store(workspace, "run-1", scratch)

        root = kept_session_store_root(workspace, "run-1")
        assert kept is True
        assert root == workspace / ".artalized" / "runs" / "run-1"
        assert (root / "claude-home" / "projects" / "sess-base.jsonl").is_file()
        assert (root / "claude-oauth-session" / "settings.json").is_file()
        assert not (root / "claude-oauth-session" / ".credentials.json").exists()
        assert not (root / "claude-oauth-session" / ".cache").exists()

    def test_a_run_ended_by_a_signal_keeps_its_stores_and_leaves_no_scratch_homes(
        self, tmp_path, scratch
    ):
        workspace = tmp_path / "workspace"
        workspace.mkdir()
        _populate_scratch(scratch, "run-1")
        unfinished_run = {
            "identity_store": IdentityStore(tmp_path / "state.db"),
            "run_id": "run-1",
            "workspace_root": workspace,
            "execution_root": workspace,
        }

        cli.engine_exit_hook(unfinished_run)()

        assert kept_session_store_exists(workspace, "run-1")
        assert not (scratch / "run-1").exists()

    def test_nothing_is_kept_when_the_run_made_no_session_store(self, tmp_path, scratch):
        workspace = tmp_path / "workspace"
        workspace.mkdir()

        assert keep_session_store(workspace, "run-1", scratch) is False
        assert kept_session_store_exists(workspace, "run-1") is False

    def test_a_continuation_restores_the_kept_store_into_its_own_scratch(self, tmp_path, scratch):
        workspace = tmp_path / "workspace"
        workspace.mkdir()
        _populate_scratch(scratch, "run-1")
        keep_session_store(workspace, "run-1", scratch)

        restored = restore_session_store(workspace, "run-1", "run-2", scratch)

        assert restored is True
        assert (scratch / "run-2" / "claude-home" / "projects" / "sess-base.jsonl").is_file()

    def test_removing_the_store_reports_whether_one_was_there(self, tmp_path, scratch):
        workspace = tmp_path / "workspace"
        workspace.mkdir()
        _populate_scratch(scratch, "run-1")
        keep_session_store(workspace, "run-1", scratch)

        assert remove_kept_session_store(workspace, "run-1") is True
        assert kept_session_store_exists(workspace, "run-1") is False
        assert remove_kept_session_store(workspace, "run-1") is False

    def test_removing_the_store_leaves_the_other_artifacts_of_the_run(self, tmp_path, scratch):
        workspace = tmp_path / "workspace"
        workspace.mkdir()
        _populate_scratch(scratch, "run-1")
        keep_session_store(workspace, "run-1", scratch)
        finding = kept_session_store_root(workspace, "run-1") / "repair-findings" / "node.json"
        finding.parent.mkdir(parents=True)
        finding.write_text("{}")

        assert remove_kept_session_store(workspace, "run-1") is True
        assert finding.is_file()
        assert kept_session_store_exists(workspace, "run-1") is False


class TestEngineExitKeepsTheStore:
    def _args(self, tmp_path: Path, pipeline_path: Path, db_path: Path, run_id: str) -> list[str]:
        return [
            "artalized",
            "run",
            str(pipeline_path),
            "--workspace",
            str(tmp_path),
            "--db",
            str(db_path),
            "--run-id",
            run_id,
        ]

    def _seed(self, db_path: Path) -> str:
        store = IdentityStore(db_path)
        branch = store.get_or_create_branch("test-pipeline", "main")
        run = store.create_run("test-pipeline", branch["id"], "api", dag_snapshot_id="x")
        store.transition_run(run["id"], RunStatus.RUNNING)
        return run["id"]

    def _run_engine(self, tmp_path, monkeypatch, scratch, *, fails: bool) -> tuple[str, Path]:
        pipeline_path = tmp_path / "pipeline.yaml"
        pipeline_path.write_text(
            yaml.dump(
                {
                    "pipeline": {
                        "id": "test-pipeline",
                        "nodes": {"only": {"type": "script", "script": "true"}},
                    }
                }
            )
        )
        db_path = tmp_path / "identity.db"
        run_id = self._seed(db_path)
        _populate_scratch(scratch, run_id)
        monkeypatch.setattr(sys, "argv", self._args(tmp_path, pipeline_path, db_path, run_id))
        outcome = RuntimeError("node failed") if fails else None
        with (
            patch("artalized_pipeline.cli.run_pipeline", side_effect=outcome),
            patch("artalized_pipeline.cli.validate_pipeline_startup") as validate,
        ):
            validate.return_value.id = "test-pipeline"
            if fails:
                with pytest.raises(SystemExit):
                    cli.main()
            else:
                cli.main()
        return run_id, db_path

    def test_a_failed_run_keeps_its_store_and_records_its_workspace(
        self, tmp_path, monkeypatch, scratch
    ):
        run_id, db_path = self._run_engine(tmp_path, monkeypatch, scratch, fails=True)

        assert kept_session_store_exists(tmp_path, run_id)
        assert not (scratch / run_id).exists()
        assert not (
            kept_session_store_root(tmp_path, run_id) / "claude-oauth-session" / ".credentials.json"
        ).exists()
        recorded = json.loads(IdentityStore(db_path).get_run(run_id)["workspace_state"])
        assert str(tmp_path.resolve()) in recorded["directories"]

    def test_a_completed_run_keeps_nothing(self, tmp_path, monkeypatch, scratch):
        run_id, db_path = self._run_engine(tmp_path, monkeypatch, scratch, fails=False)

        assert not kept_session_store_exists(tmp_path, run_id)
        assert IdentityStore(db_path).get_run(run_id)["workspace_state"] is None


# ---------------------------------------------------------------------------
# A continuation resumes the recorded session, or reruns the owner (engine)
# ---------------------------------------------------------------------------


def _install_double(workspace: Path, log: Path, flag: Path) -> None:
    bin_dir = workspace / "bin"
    bin_dir.mkdir(parents=True, exist_ok=True)
    tool = bin_dir / "session-double"
    tool.write_text(_DOUBLE_SCRIPT.format(log=str(log), flag=str(flag)))
    tool.chmod(0o755)
    contracts = workspace / ".artalized" / "contracts"
    contracts.mkdir(parents=True, exist_ok=True)
    (contracts / f"{CONTRACT}.json").write_text(json.dumps({"name": CONTRACT, "output": {}}))
    (workspace / ".artalized" / "nodes" / CONTRACT).mkdir(parents=True, exist_ok=True)
    bindings = workspace / ".artalized" / "bindings"
    bindings.mkdir(parents=True, exist_ok=True)
    (bindings / f"{PIPELINE_ID}.default.binding.yaml").write_text(
        yaml.dump(
            {
                "binding": {
                    "pipeline": PIPELINE_ID,
                    "profile": "default",
                    "ai_tool": "session-double",
                    "resolve": {CONTRACT: CONTRACT},
                }
            }
        )
    )


def _session_pipeline(workspace: Path) -> Path:
    config = {
        "pipeline": {
            "id": PIPELINE_ID,
            "binding_profile": "default",
            "agent_environment": "ambient",
            "agent_environment_reason": "The CLI double cannot isolate.",
            "nodes": {
                "base": {"type": "agent", "contract": CONTRACT, "additional_context": "base"},
                "resumer": {
                    "type": "agent",
                    "contract": CONTRACT,
                    "context": "shared",
                    "additional_context": "resume",
                    "input": {"upstream": "${nodes.base.output}"},
                },
            },
        }
    }
    path = workspace / f"{PIPELINE_ID}.yaml"
    path.write_text(yaml.dump(config))
    return path


@pytest.fixture
def agent_workspace(tmp_path, monkeypatch, scratch):
    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setenv("HOME", str(home))
    root = tmp_path / "workspace"
    root.mkdir()
    monkeypatch.setenv("PATH", f"{root / 'bin'}:/usr/bin:/bin")
    monkeypatch.setenv("ARTALIZED_SANDBOX", "disabled")
    with h.register_cli_double("session-double"):
        yield root


def _execute(workspace: Path, pipeline_path: Path, store: IdentityStore, run_id: str) -> None:
    run_pipeline(
        PIPELINE_ID,
        pipeline_path,
        workspace,
        h.make_store(workspace),
        run_id=run_id,
        identity_store=store,
        hitl_db_path=workspace / "identity.db",
        binding_profile="default",
    )


def _new_running_run(store: IdentityStore, **overrides) -> str:
    branch = store.get_or_create_branch(PIPELINE_ID, "main")
    run = store.create_run(PIPELINE_ID, branch["id"], "api", "snapshot", **overrides)
    store.transition_run(run["id"], "running")
    return run["id"]


def _failed_source(workspace: Path, store: IdentityStore, scratch_root: Path) -> tuple[str, Path]:
    pipeline_path = _session_pipeline(workspace)
    source_id = _new_running_run(store)
    with pytest.raises(Exception):
        _execute(workspace, pipeline_path, store, source_id)
    store.transition_run(source_id, "failed", failure_reason="resumer failed")
    _populate_scratch(scratch_root, source_id)
    preserve_unfinished_run(
        store,
        source_id,
        workspace_root=workspace,
        execution_root=workspace,
        scratch_root=scratch_root,
    )
    return source_id, pipeline_path


def _invocations(log: Path) -> list[list[str]]:
    return [json.loads(line) for line in log.read_text().splitlines()]


class TestContinuationResumesTheRecordedSession:
    def test_with_the_store_present_the_base_is_reused_and_its_session_resumed(
        self, agent_workspace, scratch
    ):
        log = agent_workspace / "invocations.log"
        flag = agent_workspace / "flag"
        _install_double(agent_workspace, log, flag)
        store = h.make_identity_store(agent_workspace)
        source_id, pipeline_path = _failed_source(agent_workspace, store, scratch)
        flag.write_text("fixed")
        before = len(_invocations(log))
        continuation_id = _new_running_run(store, parent_run_id=source_id, is_continuation=True)

        _execute(agent_workspace, pipeline_path, store, continuation_id)

        new_invocations = _invocations(log)[before:]
        assert len(new_invocations) == 1
        assert "--resume" in new_invocations[0]
        assert "sess-base" in new_invocations[0]
        assert (
            scratch / continuation_id / "claude-home" / "projects" / "sess-base.jsonl"
        ).is_file()

    def test_with_the_store_removed_the_owner_reruns_as_session_unavailable(
        self, agent_workspace, scratch
    ):
        log = agent_workspace / "invocations.log"
        flag = agent_workspace / "flag"
        _install_double(agent_workspace, log, flag)
        store = h.make_identity_store(agent_workspace)
        source_id, pipeline_path = _failed_source(agent_workspace, store, scratch)
        remove_kept_session_store(agent_workspace, source_id)

        plan = build_continuation_plan(
            workspace_root=agent_workspace,
            pipeline_path=pipeline_path,
            state=h.make_store(agent_workspace),
            identity_store=store,
            source_run_id=source_id,
            binding_profile="default",
        )

        by_node = {entry["node_id"]: (entry["decision"], entry["reason"]) for entry in plan}
        assert by_node["base"] == ("rerun", "session_unavailable")
        assert by_node["resumer"] == ("rerun", "failed")

    def test_with_the_store_present_the_plan_reuses_the_owner(self, agent_workspace, scratch):
        log = agent_workspace / "invocations.log"
        flag = agent_workspace / "flag"
        _install_double(agent_workspace, log, flag)
        store = h.make_identity_store(agent_workspace)
        source_id, pipeline_path = _failed_source(agent_workspace, store, scratch)

        plan = build_continuation_plan(
            workspace_root=agent_workspace,
            pipeline_path=pipeline_path,
            state=h.make_store(agent_workspace),
            identity_store=store,
            source_run_id=source_id,
            binding_profile="default",
        )

        by_node = {entry["node_id"]: entry["decision"] for entry in plan}
        assert by_node["base"] == "reuse"
