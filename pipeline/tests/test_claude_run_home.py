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

"""A Claude Code execution always runs with a run-scoped HOME outside the workspace (REQ-BUG-020 AC-001, AC-006)."""

import sqlite3
import uuid
from pathlib import Path

import pytest

from artalized_pipeline import runner
from artalized_pipeline.assistant_backends.claude_code import _claude_config_dir
from artalized_pipeline.config_root import bind_config_root, unbind_config_root
from artalized_pipeline.engine_config import SANDBOX_OAUTH_SESSION_ENV_VAR
from artalized_pipeline.models import (
    ContextMode,
    NodeType,
    PipelineConfig,
    PipelineNode,
)
from artalized_pipeline.runner import (
    _NODE_TMP_ROOT,
    _agent_extension_policy,
    _extension_policy,
    cleanup_run_home_dirs,
    execute_agent_node,
)
from artalized_pipeline.sandbox import SandboxPolicy
from tests._helpers import patched_agent_spawn


@pytest.fixture
def workspace(tmp_path: Path) -> Path:
    root = tmp_path / "workspace"
    root.mkdir()
    return root


@pytest.fixture
def run_id():
    identifier = f"test-claude-home-{uuid.uuid4()}"
    yield identifier
    cleanup_run_home_dirs(identifier)


@pytest.fixture
def host_login(tmp_path, monkeypatch) -> Path:
    """A fake host Claude config directory holding a login the grant can copy."""
    config_dir = tmp_path / "host-claude-config"
    config_dir.mkdir()
    (config_dir / ".credentials.json").write_text(
        '{"claudeAiOauth": {"accessToken": "fake-oauth-token"}}', encoding="utf-8"
    )
    monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(config_dir))
    return config_dir


@pytest.fixture
def oauth_pack_granted(tmp_path, monkeypatch) -> Path:
    """A state db with an unqualified oauth_session pack grant, plus the engine switch on."""
    db_path = tmp_path / "grant-state.db"
    conn = sqlite3.connect(str(db_path))
    try:
        conn.execute("CREATE TABLE pipelines (id TEXT PRIMARY KEY, pack TEXT)")
        conn.execute(
            "CREATE TABLE pack_capability_grants ("
            "pack TEXT NOT NULL DEFAULT '', capability TEXT NOT NULL, "
            "granted_at TEXT NOT NULL, PRIMARY KEY (pack, capability))"
        )
        conn.execute(
            "INSERT INTO pack_capability_grants (pack, capability, granted_at) "
            "VALUES ('', 'oauth_session', '2026-01-01T00:00:00Z')"
        )
        conn.commit()
    finally:
        conn.close()
    monkeypatch.setenv(SANDBOX_OAUTH_SESSION_ENV_VAR, "granted")
    return db_path


def _claude_policy(
    workspace: Path, run_id: str, *, db_path: "Path | None" = None, exec_cwd: "Path | None" = None
) -> SandboxPolicy:
    return _agent_extension_policy(
        workspace_root=workspace,
        exec_cwd=exec_cwd or workspace,
        ai_tool="claude",
        pipeline_id="test-pipeline",
        db_path=db_path,
        run_id=run_id,
    )


def _environment_builders(policy: SandboxPolicy) -> "dict[str, dict[str, str]]":
    return {"sandbox_env": policy.sandbox_env(), "unconfined_env": policy.unconfined_env()}


@pytest.mark.parametrize("granted", [True, False], ids=["grant-on", "grant-off"])
@pytest.mark.parametrize("builder", ["sandbox_env", "unconfined_env"])
def test_home_and_config_dir_are_one_run_directory_outside_the_workspace(
    workspace, run_id, host_login, oauth_pack_granted, monkeypatch, granted, builder
):
    if not granted:
        monkeypatch.delenv(SANDBOX_OAUTH_SESSION_ENV_VAR)

    policy = _claude_policy(workspace, run_id, db_path=oauth_pack_granted)
    env = _environment_builders(policy)[builder]

    assert env["HOME"] == env["CLAUDE_CONFIG_DIR"]
    assert not Path(env["HOME"]).is_relative_to(workspace)
    assert Path(env["HOME"]) == policy.home_dir
    assert Path(env["HOME"]).is_relative_to(_NODE_TMP_ROOT / run_id)


def test_nodes_of_one_run_share_the_directory_and_runs_do_not(workspace, run_id, tmp_path):
    other_cwd = tmp_path / "other-worktree"
    other_cwd.mkdir()

    first = _claude_policy(workspace, run_id)
    second = _claude_policy(workspace, run_id, exec_cwd=other_cwd)
    other_run = _claude_policy(workspace, run_id + "-other")
    try:
        assert first.home_dir == second.home_dir
        assert first.home_dir != other_run.home_dir
    finally:
        cleanup_run_home_dirs(run_id + "-other")


def test_granted_and_ungranted_directories_differ_and_only_the_granted_holds_a_login(
    workspace, run_id, host_login, oauth_pack_granted, monkeypatch
):
    granted_policy = _claude_policy(workspace, run_id, db_path=oauth_pack_granted)
    monkeypatch.setenv(SANDBOX_OAUTH_SESSION_ENV_VAR, "denied")
    ungranted_policy = _claude_policy(workspace, run_id, db_path=oauth_pack_granted)

    assert granted_policy.home_dir.name == "claude-oauth-session"
    assert ungranted_policy.home_dir.name == "claude-home"
    assert (granted_policy.home_dir / ".credentials.json").exists()
    assert not (ungranted_policy.home_dir / ".credentials.json").exists()


def test_an_external_config_root_home_does_not_replace_the_claude_directory(
    workspace, run_id, tmp_path
):
    bind_config_root(workspace, tmp_path / "external-config-root")
    try:
        claude_policy = _claude_policy(workspace, run_id)
        script_policy = _extension_policy(
            workspace_root=workspace, exec_cwd=workspace, run_id=run_id
        )
    finally:
        unbind_config_root(workspace)

    assert claude_policy.home_dir.name == "claude-home"
    assert claude_policy.env["HOME"] == str(claude_policy.home_dir)
    assert script_policy.home_dir == (tmp_path / "external-config-root" / "home").resolve()


def test_the_config_dir_is_the_run_directory_and_never_the_workspace(workspace, run_id):
    policy = _claude_policy(workspace, run_id)
    bare_policy = SandboxPolicy.for_execution(
        workspace, workspace, home_dir=policy.home_dir.parent / "bare-home"
    )

    assert _claude_config_dir(policy) == Path(policy.env["CLAUDE_CONFIG_DIR"])
    assert _claude_config_dir(bare_policy) == bare_policy.home_dir / ".claude"
    assert not _claude_config_dir(bare_policy).is_relative_to(workspace)


def test_a_shared_context_resume_sees_the_same_config_dir(workspace, run_id):
    node = PipelineNode(id="work", type=NodeType.AGENT, prompt="go", context=ContextMode.SHARED)
    config = PipelineConfig(id="p", nodes=[node], ai_tool="claude", streaming=False)
    seen: list[str] = []
    for predecessor in (None, "session-1"):
        with patched_agent_spawn(
            stdout='{"type":"result","result":"ok","session_id":"s"}\n'
        ) as spawn:
            execute_agent_node(
                node, config, workspace, {}, "p", predecessor_session_id=predecessor, run_id=run_id
            )
        seen.append(spawn.call_args[0][1].env["CLAUDE_CONFIG_DIR"])

    assert seen[0] == seen[1]
    assert "--resume" in spawn.call_args[0][0]


class TestNoRealRunId:
    """An execution with no real run owns its scratch Claude home and removes it (AC-006)."""

    def _drive(self, workspace: Path, **spawn_arguments) -> Path:
        node = PipelineNode(id="work", type=NodeType.AGENT, prompt="go")
        config = PipelineConfig(id="no-run-pipe", nodes=[node], ai_tool="claude", streaming=False)
        with patched_agent_spawn(**spawn_arguments) as spawn:
            try:
                execute_agent_node(node, config, workspace, {}, "no-run-pipe", run_id=None)
            finally:
                self.config_dir = Path(spawn.call_args[0][1].env["CLAUDE_CONFIG_DIR"])
        return self.config_dir

    def test_the_directory_is_removed_after_the_node_returns(self, workspace):
        config_dir = self._drive(
            workspace, stdout='{"type":"result","result":"ok","session_id":"s"}\n'
        )

        assert not config_dir.exists()
        assert not config_dir.is_relative_to(workspace)

    def test_the_directory_is_removed_after_the_node_raises(self, workspace):
        with pytest.raises(runner.NodeExecutionError):
            self._drive(workspace, stdout="", returncode=1, stderr="boom")

        assert not self.config_dir.exists()
