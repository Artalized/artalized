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
# ruff: noqa: F811
# The `env` fixture is imported by name and taken as a parameter.

"""`runs.continue` names the settings it carries that differ from the current ones (REQ-PIPELINE-155).

The source run is a real one of a pack pipeline that calls a second pipeline and then
fails. The project's settings change only after it ended.
"""

import asyncio
import json
from pathlib import Path

import pytest
import yaml

from artalized_pipeline.engine import PipelineStartupError, run_pipeline
from artalized_pipeline.identity import IdentityStore
from artalized_pipeline.run_continuation import capture_workspace_state, encode_workspace_state
from artalized_pipeline.state import SQLiteStateStore as EngineStateStore
from artalized_server import api as server_api
from artalized_server import run_continue
from artalized_server.invocation_context import InvocationContext
from tests.test_runs_continue import (  # noqa: F401  (the fixture is consumed by name)
    _continue,
    _fail,
    _git,
    _make_workspace,
    _register,
    _row,
    env,
)

SETTINGS_FILE = ".tool/config.json"
BROKEN_COMMAND_MARKER = ".tool/broken"
RESOLVE_COMMAND = (
    f"test ! -e {BROKEN_COMMAND_MARKER} || {{ echo resolver broke API_TOKEN=hunter2 >&2; exit 3; }}; "
    """echo '{"mode": "slow"}'"""
)


def _write_setting(workspace: Path, value: str) -> None:
    (workspace / SETTINGS_FILE).write_text(json.dumps({"tool": {"mode": value}}))


def _make_pack_workspace(env, resolve: str | None = None) -> Path:
    """Write a committed workspace whose settings are ignored by git, with `mode` at `slow`."""
    workspace = (env.tmp_path / "ws").resolve()
    pipelines = workspace / ".artalized" / "packs" / "demo" / "pipelines"
    pipelines.mkdir(parents=True)
    sources: dict = {"settings": {"mode": {"key": "tool.mode", "values": ["fast", "slow"]}}}
    sources |= {"resolve": resolve} if resolve else {"files": [SETTINGS_FILE]}
    (pipelines.parent / "manifest.json").write_text(
        json.dumps({"name": "demo", "config_sources": sources})
    )
    nodes_by_pipeline = {
        "p": {
            "first": {"type": "script", "script": "echo ok"},
            "call_child": {"type": "pipeline", "pipeline": "child"},
            "last": {"type": "script", "script": "exit 1", "depends_on": ["call_child"]},
        },
        "child": {"leaf": {"type": "script", "script": "echo ok"}},
    }
    for pipeline_id, nodes in nodes_by_pipeline.items():
        (pipelines / f"{pipeline_id}.config.json").write_text(json.dumps({"mode": "fast"}))
        (pipelines / f"{pipeline_id}.yaml").write_text(
            yaml.dump({"pipeline": {"id": pipeline_id, "nodes": nodes}})
        )
    (workspace / ".tool").mkdir()
    _write_setting(workspace, "slow")
    (workspace / ".gitignore").write_text(".tool/\n.artalized/\n*.db*\nblobs/\n")
    _git(workspace, "init", "-q", "-b", "main")
    _git(workspace, "add", "-A")
    _git(workspace, "commit", "-q", "-m", "initial")
    return workspace


def _fail_a_pack_run(env, workspace: Path, record) -> str:
    """Execute the pack pipeline until its last node fails and settle the run `failed`."""
    branch = env.writer.get_or_create_branch(record.id, "main")
    run = env.writer.create_run(
        pipeline_id=record.id,
        branch_id=branch["id"],
        trigger_source="api",
        dag_snapshot_id=env.writer.save_dag_snapshot(record.id, [], []),
        max_retries=0,
    )
    env.writer.transition_run(run["id"], "running")
    identity = IdentityStore(env.db_path)
    with pytest.raises(Exception):
        run_pipeline(
            record.id,
            workspace / ".artalized" / "packs" / "demo" / "pipelines" / "p.yaml",
            workspace,
            EngineStateStore(env.db_path),
            run_id=run["id"],
            identity_store=identity,
            hitl_db_path=env.db_path,
        )
    identity.record_workspace_state(
        run["id"], encode_workspace_state(capture_workspace_state([workspace]))
    )
    env.writer.transition_run(run["id"], "failed", failure_reason="boom")
    return run["id"]


async def _failed_source(env, resolve: str | None = None):
    workspace = _make_pack_workspace(env, resolve)
    project = env.projects.register("settings-project", str(workspace))
    record = env.registry.register(str(workspace), "demo:pipelines/p.yaml", max_retries=0)
    source_id = await asyncio.to_thread(_fail_a_pack_run, env, workspace, record)
    return workspace, project, source_id


async def test_settings_that_differ_are_listed_and_equal_ones_are_not(env):
    workspace, project, source_id = await _failed_source(env)

    unchanged = await _continue(env, project, source_id, dry_run=True)
    _write_setting(workspace, "fast")
    dry_run = await _continue(env, project, source_id, dry_run=True)
    continued = await _continue(env, project, source_id)
    repeated = await _continue(env, project, source_id)

    assert unchanged["type"] == "runs.continue_ok"
    assert not {"setting_differences", "settings_not_compared"} & unchanged.keys()
    assert repeated["reused_existing"] is True
    for reply in (dry_run, continued, repeated):
        assert reply["type"] == "runs.continue_ok"
        assert reply.get("setting_differences") == [
            {"setting": "mode", "carried": "slow", "current": "fast", "pipelines": ["p", "child"]}
        ]
        assert "settings_not_compared" not in reply


@pytest.mark.parametrize(
    ("resolve", "broken_file", "content", "named"),
    [
        pytest.param(None, SETTINGS_FILE, "{not json", SETTINGS_FILE, id="unparsable-file"),
        pytest.param(
            None, SETTINGS_FILE, '{"tool": {"mode": "warp"}}', "warp", id="value-not-allowed"
        ),
        pytest.param(
            RESOLVE_COMMAND, BROKEN_COMMAND_MARKER, "", "resolver broke", id="failing-command"
        ),
    ],
)
async def test_settings_not_compared_do_not_stop_the_continuation(
    env, resolve, broken_file, content, named
):
    workspace, project, source_id = await _failed_source(env, resolve)
    (workspace / broken_file).write_text(content)

    dry_run = await _continue(env, project, source_id, dry_run=True)
    continued = await _continue(env, project, source_id)

    for reply in (dry_run, continued):
        assert reply["type"] == "runs.continue_ok"
        reason = reply.get("settings_not_compared", "")
        assert named in reason
        assert "\n" not in reason
        assert "cannot start" not in reason
        assert "hunter2" not in reason
        assert "setting_differences" not in reply
    assert _row(env, continued["continuation_run_id"])["continuation_of"] == source_id


async def test_the_reason_names_a_called_pipeline_once_without_the_start_refusal(env):
    """The engine words this error itself, so a changed wording fails here."""
    workspace, project, source_id = await _failed_source(env)
    config_directory = workspace / ".artalized"
    child = config_directory / "packs" / "demo" / "pipelines" / "child.yaml"
    document = yaml.safe_load(child.read_text())
    document["pipeline"]["nodes"]["leaf"]["capabilities"] = {"repositories": ["companion"]}
    child.write_text(yaml.dump(document))
    declaration = config_directory / "repositories.json"
    declaration.write_text("[]")

    reply = await _continue(env, project, source_id, dry_run=True)

    assert reply["type"] == "runs.continue_ok"
    assert reply.get("settings_not_compared") == (
        f"pipeline 'child': {declaration} must be an object with a 'repositories' list"
    )


@pytest.mark.parametrize(
    ("message", "expected"),
    [
        ("Pipeline cannot start — bad declaration", "bad declaration"),
        ("Pipeline 'p' cannot start — bad value", "pipeline 'p': bad value"),
        (
            "pipeline 'child': Pipeline 'child' cannot start — bad value; "
            "pipeline 'child': Pipeline cannot start — bad grant",
            "pipeline 'child': bad value; pipeline 'child': bad grant",
        ),
    ],
)
def test_the_reason_names_the_cause_without_the_start_refusal(
    monkeypatch, tmp_path, message, expected
):
    def _refuse(**_arguments):
        raise PipelineStartupError(message)

    monkeypatch.setattr(run_continue, "continuation_setting_differences", _refuse)

    compared = run_continue.compare_settings(
        tmp_path / "state.db", str(tmp_path), "p.yaml", {"id": "source"}
    )

    assert compared == ([], expected)


async def test_a_worktree_taken_during_the_comparison_refuses_the_continuation(env, monkeypatch):
    workspace = _make_workspace(env)
    worktree = workspace / ".worktrees" / "feature"
    worktree.mkdir(parents=True)
    project, record = _register(env, workspace)
    context = InvocationContext(cwd=str(worktree), worktree=str(worktree), exec_cwd=str(worktree))
    source_id = await _fail(
        env, workspace, record, record_workspace=False, invocation_context=context.to_json()
    )
    holder = env.writer.create_run(
        pipeline_id=record.id,
        branch_id=env.writer.get_or_create_branch(record.id, "other-lane")["id"],
        trigger_source="api",
        dag_snapshot_id="",
    )
    env.writer.transition_run(holder["id"], "running")

    def _compare_while_another_run_takes_the_worktree(*_arguments):
        env.locks.acquire(str(worktree), holder["id"])
        return [], None

    monkeypatch.setattr(
        server_api, "compare_settings", _compare_while_another_run_takes_the_worktree
    )

    reply = await _continue(env, project, source_id, accept_workspace_changes=True)

    assert reply.get("code") == "worktree_locked"
    assert reply["holding_run_id"] == holder["id"]
    assert env.started == []
    assert env.writer.continuation_state(source_id)["outcome"] == "continuable"
