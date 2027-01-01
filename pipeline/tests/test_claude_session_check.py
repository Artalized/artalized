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

"""A Claude Code node with no way to authenticate is refused before it spawns (REQ-BUG-020 AC-003)."""

import json
import sqlite3
import time
import uuid
from pathlib import Path
from unittest.mock import MagicMock

import pytest

from artalized_pipeline import host_claude_session
from artalized_pipeline.assistant_backends.claude_code import (
    _AUTHENTICATING_ENV_VARS,
    _claude_oauth_session_env,
)
from artalized_pipeline.engine_config import SANDBOX_OAUTH_SESSION_ENV_VAR
from artalized_pipeline.failure_diagnostic import (
    ASSISTANT_LOGIN_MISSING_MARKER,
    ENVIRONMENTAL_FAILURE_CLASSES,
    FAILURE_CLASS_ASSISTANT_LOGIN_MISSING,
    compose_failure_diagnostic,
)
from artalized_pipeline.models import NodeType, PipelineConfig, PipelineNode
from artalized_pipeline.runner import (
    AssistantLoginMissingError,
    NodeExecutionError,
    _agent_extension_policy,
    cleanup_run_home_dirs,
    execute_agent_node,
    execute_agent_router_node,
)

pytestmark = pytest.mark.no_claude_session


@pytest.fixture
def workspace(tmp_path: Path) -> Path:
    root = tmp_path / "workspace"
    root.mkdir()
    return root


@pytest.fixture
def run_id():
    identifier = f"test-claude-session-{uuid.uuid4()}"
    yield identifier
    cleanup_run_home_dirs(identifier)


@pytest.fixture
def host_login(tmp_path, monkeypatch) -> Path:
    config_dir = tmp_path / "host-claude-config"
    config_dir.mkdir()
    (config_dir / ".credentials.json").write_text(
        '{"claudeAiOauth": {"accessToken": "fake-oauth-token"}}', encoding="utf-8"
    )
    monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(config_dir))
    return config_dir


@pytest.fixture
def pack_grant_db(tmp_path) -> Path:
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
    return db_path


def _policy(workspace: Path, run_id: str, *, ai_tool: str = "claude", db_path=None):
    return _agent_extension_policy(
        workspace_root=workspace,
        exec_cwd=workspace,
        ai_tool=ai_tool,
        pipeline_id="test-pipeline",
        db_path=db_path,
        run_id=run_id,
    )


def _decline(path: Path) -> None:
    """A renewer that, like the CLI one, does nothing outside its own refresh buffer."""


_declining_cli_renewer = host_claude_session.HostSessionRenewer(
    _decline, host_claude_session.CLI_REFRESH_BUFFER_SECONDS
)


class TestRefusal:
    def test_no_grant_and_no_variable_is_refused_with_the_grant_named(self, workspace, run_id):
        with pytest.raises(AssistantLoginMissingError) as refusal:
            _policy(workspace, run_id)

        message = str(refusal.value)
        assert message.startswith(ASSISTANT_LOGIN_MISSING_MARKER)
        assert "`artalized pack grant --capability oauth_session`" in message
        assert "<pack>" not in message
        assert "sandbox.grant_oauth_session" not in message

    def test_a_denied_switch_is_named_in_the_refusal(
        self, workspace, run_id, pack_grant_db, monkeypatch
    ):
        monkeypatch.setenv(SANDBOX_OAUTH_SESSION_ENV_VAR, "denied")

        with pytest.raises(AssistantLoginMissingError) as refusal:
            _policy(workspace, run_id, db_path=pack_grant_db)

        assert "sandbox.grant_oauth_session is denied" in str(refusal.value)

    def test_a_grant_without_a_host_login_is_refused(
        self, workspace, run_id, pack_grant_db, tmp_path, monkeypatch
    ):
        monkeypatch.setenv(SANDBOX_OAUTH_SESSION_ENV_VAR, "granted")
        monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(tmp_path / "empty-host-config"))

        with pytest.raises(AssistantLoginMissingError):
            _policy(workspace, run_id, db_path=pack_grant_db)

    @pytest.mark.parametrize("variable", _AUTHENTICATING_ENV_VARS)
    def test_each_authenticating_variable_alone_is_not_refused(
        self, workspace, run_id, monkeypatch, variable
    ):
        monkeypatch.setenv(variable, "1")

        policy = _policy(workspace, run_id)

        assert policy.env[variable] == "1"

    @pytest.mark.parametrize("variable", ["ANTHROPIC_BASE_URL", "ANTHROPIC_MODEL", "HTTPS_PROXY"])
    def test_a_base_url_model_or_proxy_variable_alone_is_refused(
        self, workspace, run_id, monkeypatch, variable
    ):
        monkeypatch.setenv(variable, "https://example.invalid")

        with pytest.raises(AssistantLoginMissingError):
            _policy(workspace, run_id)

    def test_an_unregistered_executable_is_not_refused(self, workspace, run_id):
        policy = _policy(workspace, run_id, ai_tool="claude-compatible-clone")

        assert policy.env["HOME"] == policy.env["CLAUDE_CONFIG_DIR"]


class TestNothingIsSpawned:
    """The refusal happens before any process is started, for each node type that spawns the CLI."""

    @pytest.fixture
    def seams(self, monkeypatch) -> "list[MagicMock]":
        def fail_if_called(*args, **kwargs):
            raise AssertionError("the AI tool was spawned despite the refusal")

        spawn = MagicMock(side_effect=fail_if_called)
        run = MagicMock(side_effect=fail_if_called)
        monkeypatch.setattr("artalized_pipeline.runner.spawn_extension", spawn)
        monkeypatch.setattr("artalized_pipeline.runner.run_extension", run)
        return [spawn, run]

    def test_an_agent_node_is_refused(self, workspace, run_id, seams):
        node = PipelineNode(id="work", type=NodeType.AGENT, prompt="go")
        config = PipelineConfig(id="p", nodes=[node], ai_tool="claude", streaming=False)

        with pytest.raises(AssistantLoginMissingError):
            execute_agent_node(node, config, workspace, {}, "p", run_id=run_id)

        assert not any(seam.called for seam in seams)

    def test_a_logic_node_is_refused(self, workspace, run_id, seams):
        node = PipelineNode(
            id="decide", type=NodeType.AGENT_ROUTER, additional_context="is it good"
        )
        config = PipelineConfig(id="p", nodes=[node], ai_tool="claude")

        with pytest.raises(AssistantLoginMissingError):
            execute_agent_router_node(
                node=node,
                pipeline_config=config,
                workspace_root=workspace,
                model_mapping={},
                pipeline_id="p",
                branch_keys=["yes", "no"],
                run_id=run_id,
            )

        assert not any(seam.called for seam in seams)

    def test_a_file_sourced_agent_node_is_refused(self, workspace, run_id, seams):
        (workspace / "task.md").write_text("echo hi", encoding="utf-8")
        node = PipelineNode(id="ctx", type=NodeType.AGENT, prompt_file="task.md")
        config = PipelineConfig(id="p", nodes=[node], ai_tool="claude")

        with pytest.raises(AssistantLoginMissingError):
            execute_agent_node(node, config, workspace, {}, "p", run_id=run_id)

        assert not any(seam.called for seam in seams)


class TestClassification:
    def test_the_refusal_is_a_node_execution_error_classified_as_a_missing_login(
        self, workspace, run_id
    ):
        with pytest.raises(NodeExecutionError) as refusal:
            _policy(workspace, run_id)

        diagnostic = compose_failure_diagnostic(
            node_id="work",
            node_type="agent",
            input_schema={},
            received_inputs={},
            output_schema={},
            observed_outputs={},
            granted_capabilities=(),
            failure_text=str(refusal.value),
        )

        assert diagnostic.failure_class == FAILURE_CLASS_ASSISTANT_LOGIN_MISSING
        assert diagnostic.configuration_finding is True
        assert FAILURE_CLASS_ASSISTANT_LOGIN_MISSING in ENVIRONMENTAL_FAILURE_CLASSES
        assert "grant" in (diagnostic.configuration_finding_detail or "")


def _write_host_credentials(config_dir: Path, remaining_seconds: int) -> bytes:
    payload = {
        "claudeAiOauth": {
            "accessToken": "fake-access",
            "refreshToken": "fake-refresh",
            "expiresAt": int((time.time() + remaining_seconds) * 1000),
        }
    }
    path = config_dir / ".credentials.json"
    path.write_text(json.dumps(payload), encoding="utf-8")
    return path.read_bytes()


class TestHostLoginRenewal:
    """REQ-BUG-024: renew the host login before the copy, and copy it without the refresh token."""

    def test_near_expiry_login_is_renewed_once_before_the_copy(
        self, workspace, run_id, pack_grant_db, host_login, monkeypatch
    ):
        monkeypatch.setenv(SANDBOX_OAUTH_SESSION_ENV_VAR, "granted")
        _write_host_credentials(host_login, remaining_seconds=300)
        calls: list[Path] = []

        def renewer(path: Path) -> None:
            calls.append(path)
            _write_host_credentials(host_login, remaining_seconds=28800)

        monkeypatch.setattr(host_claude_session, "renew_host_session", renewer)

        policy = _policy(workspace, run_id, db_path=pack_grant_db)

        assert len(calls) == 1
        assert (policy.home_dir / ".credentials.json").exists()
        assert policy.env["CLAUDE_CONFIG_DIR"] == str(policy.home_dir)
        assert policy.env["HOME"] == str(policy.home_dir)

    def test_copy_carries_no_refresh_token_and_host_file_is_unchanged(
        self, workspace, run_id, pack_grant_db, host_login, monkeypatch
    ):
        monkeypatch.setenv(SANDBOX_OAUTH_SESSION_ENV_VAR, "granted")
        host_bytes = _write_host_credentials(host_login, remaining_seconds=28800)

        policy = _policy(workspace, run_id, db_path=pack_grant_db)

        copied = json.loads((policy.home_dir / ".credentials.json").read_text(encoding="utf-8"))
        host = json.loads(host_bytes)
        assert "refreshToken" not in copied["claudeAiOauth"]
        assert copied["claudeAiOauth"]["accessToken"] == host["claudeAiOauth"]["accessToken"]
        assert copied["claudeAiOauth"]["expiresAt"] == host["claudeAiOauth"]["expiresAt"]
        assert (host_login / ".credentials.json").read_bytes() == host_bytes

    def test_a_login_that_cannot_be_renewed_is_a_missing_login(
        self, workspace, run_id, pack_grant_db, host_login, monkeypatch
    ):
        monkeypatch.setenv(SANDBOX_OAUTH_SESSION_ENV_VAR, "granted")
        _write_host_credentials(host_login, remaining_seconds=300)

        def failing_renewer(path: Path) -> None:
            raise host_claude_session.HostSessionNotRenewableError("exited 1")

        monkeypatch.setattr(host_claude_session, "renew_host_session", failing_renewer)

        with pytest.raises(NodeExecutionError) as refusal:
            _policy(workspace, run_id, db_path=pack_grant_db)

        message = str(refusal.value)
        assert message.startswith(ASSISTANT_LOGIN_MISSING_MARKER)
        assert "`claude`" in message
        assert "claude setup-token" in message
        diagnostic = compose_failure_diagnostic(
            node_id="work",
            node_type="agent",
            input_schema={},
            received_inputs={},
            output_schema={},
            observed_outputs={},
            granted_capabilities=("oauth_session",),
            failure_text=message,
        )
        assert diagnostic.failure_class == FAILURE_CLASS_ASSISTANT_LOGIN_MISSING
        assert FAILURE_CLASS_ASSISTANT_LOGIN_MISSING in ENVIRONMENTAL_FAILURE_CLASSES

    def test_band_5_to_30_minutes_login_the_cli_declines_to_refresh_still_gets_its_grant(
        self, workspace, run_id, pack_grant_db, host_login, monkeypatch
    ):
        monkeypatch.setenv(SANDBOX_OAUTH_SESSION_ENV_VAR, "granted")
        host_bytes = _write_host_credentials(host_login, remaining_seconds=1080)
        monkeypatch.setattr(host_claude_session, "renew_host_session", _declining_cli_renewer)

        policy = _policy(workspace, run_id, db_path=pack_grant_db)

        assert (policy.home_dir / ".credentials.json").exists()
        assert (host_login / ".credentials.json").read_bytes() == host_bytes

    def test_login_within_the_cli_buffer_that_the_cli_did_not_refresh_is_a_missing_login(
        self, workspace, run_id, pack_grant_db, host_login, monkeypatch
    ):
        monkeypatch.setenv(SANDBOX_OAUTH_SESSION_ENV_VAR, "granted")
        _write_host_credentials(host_login, remaining_seconds=200)
        monkeypatch.setattr(host_claude_session, "renew_host_session", _declining_cli_renewer)

        with pytest.raises(NodeExecutionError) as refusal:
            _policy(workspace, run_id, db_path=pack_grant_db)

        assert str(refusal.value).startswith(ASSISTANT_LOGIN_MISSING_MARKER)

    def test_unavailable_renewal_lock_is_a_lock_failure_not_a_missing_login(
        self, workspace, run_id, pack_grant_db, host_login, monkeypatch
    ):
        monkeypatch.setenv(SANDBOX_OAUTH_SESSION_ENV_VAR, "granted")
        _write_host_credentials(host_login, remaining_seconds=300)

        def unavailable(_: Path) -> Path:
            raise PermissionError("read-only")

        monkeypatch.setattr(host_claude_session, "host_renewal_lock_path", unavailable)

        with pytest.raises(NodeExecutionError) as refusal:
            _policy(workspace, run_id, db_path=pack_grant_db)

        message = str(refusal.value)
        assert not message.startswith(ASSISTANT_LOGIN_MISSING_MARKER)
        assert "renewal lock" in message and "read-only" in message

    @pytest.mark.parametrize("body", ["{not json", "[]"])
    def test_corrupt_host_credentials_fall_back_to_no_grant(
        self, workspace, run_id, pack_grant_db, host_login, monkeypatch, capsys, body
    ):
        monkeypatch.setenv(SANDBOX_OAUTH_SESSION_ENV_VAR, "granted")
        credentials = host_login / ".credentials.json"
        credentials.write_text(body, encoding="utf-8")
        host_bytes = credentials.read_bytes()

        grant = _claude_oauth_session_env(
            run_id, "test-pipeline", pack_grant_db, workspace, workspace
        )

        assert grant == {}
        assert "could not materialise a scoped Claude OAuth session" in capsys.readouterr().err
        assert credentials.read_bytes() == host_bytes
