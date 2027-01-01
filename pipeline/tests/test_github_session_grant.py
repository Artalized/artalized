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

"""The ``github_session`` pack grant conveys the owner's login per step (REQ-SECURITY-015).

A throwaway state database holds the grant and a stub credential provider
answers a sentinel login, so no real ``gh`` session and no real token is
involved. ``GH_TOKEN`` is unset in the engine environment throughout, which is
the only case the host provider is consulted for.
"""

import os
import sqlite3
import stat
from collections.abc import Iterator
from pathlib import Path
from unittest.mock import MagicMock

import pytest

from artalized_pipeline import runner
from artalized_pipeline.credential_sources import (
    GitHubCliSource,
    Resolution,
    lookup_credential_source,
    register_credential_source,
    unregister_credential_source,
)
from artalized_pipeline.engine import _compose_terminal_failure_diagnostic
from artalized_pipeline.models import NodeCapabilities, NodeType, PipelineNode
from artalized_pipeline.node_capabilities import NODE_CAPABILITY_CREDENTIALS_ENV_VAR
from artalized_pipeline.runner import execute_script_node
from artalized_pipeline.sandbox import sandbox_available
from tests import test_runner_sandbox as sandbox_tests

pytestmark = pytest.mark.skipif(
    not sandbox_available(),
    reason="host lacks a usable bubblewrap sandbox",
)

SENTINEL = "ghp_sentinel_owner_login_value"
GRANTED_PACK = "acme/gh"
GRANTED_PIPELINE = "acme/gh/probe"
UNGRANTED_PACK = "acme/other"
UNGRANTED_PIPELINE = "acme/other/probe"
PRINT_LOGIN = 'printf "%s" "${GH_TOKEN-absent}"'
ABSENT = "absent"
DECLARES_GH_TOKEN = NodeCapabilities(credentials=("GH_TOKEN",))


class _StubSource:
    """A credential provider answering one login per call, counting its calls."""

    credential_name = "GH_TOKEN"
    pack_capability = "github_session"
    host_command = "gh"

    def __init__(self, logins: tuple[str, ...] = (SENTINEL,)) -> None:
        self.logins = logins
        self.calls = 0

    def resolve(self, environ) -> Resolution:
        login = self.logins[min(self.calls, len(self.logins) - 1)]
        self.calls += 1
        return Resolution.resolved(login)


class _StubGhSource:
    """The real ``gh`` classification run against a stub ``gh`` on a throwaway PATH."""

    credential_name = "GH_TOKEN"
    pack_capability = "github_session"
    host_command = "gh"

    def __init__(self, environ: dict[str, str]) -> None:
        self.environ = environ

    def resolve(self, environ) -> Resolution:
        return GitHubCliSource().resolve(self.environ)


@pytest.fixture(autouse=True)
def engine_without_a_token(monkeypatch) -> None:
    monkeypatch.delenv("GH_TOKEN", raising=False)
    monkeypatch.delenv(NODE_CAPABILITY_CREDENTIALS_ENV_VAR, raising=False)
    monkeypatch.delenv("ARTALIZED_SANDBOX", raising=False)


@pytest.fixture
def stub_source() -> Iterator[_StubSource]:
    original = lookup_credential_source("GH_TOKEN")
    source = _StubSource()
    register_credential_source(source)
    yield source
    unregister_credential_source("GH_TOKEN")
    if original is not None:
        register_credential_source(original)


@pytest.fixture
def workspace(tmp_path) -> Path:
    root = tmp_path / "workspace"
    root.mkdir()
    return root


@pytest.fixture
def grant_database(tmp_path) -> Path:
    helpers = sandbox_tests.TestPerPackOAuthSessionGate()
    db_path = helpers._pack_grant_db(tmp_path)
    helpers._register_pipeline_pack(db_path, GRANTED_PIPELINE, GRANTED_PACK)
    helpers._register_pipeline_pack(db_path, UNGRANTED_PIPELINE, UNGRANTED_PACK)
    helpers._grant_pack_capability(db_path, GRANTED_PACK, "github_session")
    return db_path


def _write_gh_without_a_token(directory: Path) -> None:
    """Write a stub ``gh`` giving the real one's answer for signed out and for a locked keyring."""
    stub = directory / "gh"
    stub.write_text("#!/bin/sh\necho 'no oauth token found for github.com' >&2\nexit 1\n")
    stub.chmod(stub.stat().st_mode | stat.S_IXUSR)


def _step(capabilities: NodeCapabilities | None = DECLARES_GH_TOKEN) -> PipelineNode:
    return PipelineNode(
        id="probe", type=NodeType.SCRIPT, script=PRINT_LOGIN, capabilities=capabilities
    )


def _run(workspace: Path, database: Path | None, pipeline_id: str | None, node=None, **kwargs):
    return execute_script_node(
        node or _step(), workspace, db_path=database, pipeline_id=pipeline_id, **kwargs
    ).strip()


def test_only_a_declaring_step_of_a_granted_pack_receives_the_login(
    workspace, grant_database, stub_source
):
    assert _run(workspace, grant_database, GRANTED_PIPELINE) == SENTINEL
    assert _run(workspace, grant_database, UNGRANTED_PIPELINE) == ABSENT
    assert _run(workspace, grant_database, GRANTED_PIPELINE, _step(None)) == ABSENT


def test_the_login_is_resolved_again_for_every_step_execution(
    workspace, grant_database, stub_source
):
    stub_source.logins = ("login-of-step-one", "login-of-step-two")

    first = _run(workspace, grant_database, GRANTED_PIPELINE)
    second = _run(workspace, grant_database, GRANTED_PIPELINE)

    assert (first, second) == ("login-of-step-one", "login-of-step-two")


def test_the_login_leaves_no_trace_outside_the_step(
    workspace, grant_database, stub_source, tmp_path, capsys
):
    quiet_node = PipelineNode(
        id="probe",
        type=NodeType.SCRIPT,
        script='test -n "$GH_TOKEN"',
        capabilities=DECLARES_GH_TOKEN,
    )

    output = _run(workspace, grant_database, GRANTED_PIPELINE, quiet_node)

    captured = capsys.readouterr()
    assert stub_source.calls == 1
    assert SENTINEL not in output + captured.out + captured.err
    assert "GH_TOKEN" not in os.environ
    leaked = [
        path
        for path in tmp_path.rglob("*")
        if path.is_file() and SENTINEL.encode() in path.read_bytes()
    ]
    assert leaked == []


def test_the_engine_environment_token_wins_and_the_provider_is_not_consulted(
    workspace, grant_database, stub_source, monkeypatch
):
    monkeypatch.setenv("GH_TOKEN", "exported-by-the-operator")

    result = _run(workspace, grant_database, UNGRANTED_PIPELINE)

    assert result == "exported-by-the-operator"
    assert stub_source.calls == 0


def test_a_credential_withheld_by_operator_policy_is_never_resolved(
    workspace, grant_database, stub_source, monkeypatch
):
    monkeypatch.setenv(NODE_CAPABILITY_CREDENTIALS_ENV_VAR, "NO_PROXY")

    result = _run(workspace, grant_database, GRANTED_PIPELINE)

    assert result == ABSENT
    assert stub_source.calls == 0


def test_a_nested_run_follows_the_top_level_runs_pack(workspace, tmp_path, stub_source):
    helpers = sandbox_tests.TestPerPackOAuthSessionGate()
    database = helpers._registered_run_db(tmp_path, workspace, "top-run", GRANTED_PACK)
    helpers._grant_pack_capability(database, GRANTED_PACK, "github_session")
    connection = sqlite3.connect(str(database))
    connection.execute(
        "INSERT INTO runs VALUES (?, ?, ?)", ("child-run", "acme/other/sub-pipeline", "top-run")
    )
    connection.commit()
    connection.close()

    policy = runner._agent_extension_policy(
        workspace_root=workspace,
        exec_cwd=workspace,
        ai_tool="claude",
        pipeline_id="acme/other/sub-pipeline",
        db_path=database,
        run_id="child-run",
        node_capabilities=DECLARES_GH_TOKEN,
        node_id="probe",
    )

    assert policy.env["GH_TOKEN"] == SENTINEL


def test_an_agent_step_of_a_granted_pack_receives_the_login_and_other_nodes_do_not(
    workspace, grant_database, stub_source
):
    def agent_env(pipeline_id: str, capabilities: NodeCapabilities | None) -> dict[str, str]:
        return runner._agent_extension_policy(
            workspace_root=workspace,
            exec_cwd=workspace,
            ai_tool="claude",
            pipeline_id=pipeline_id,
            db_path=grant_database,
            run_id="agent-run",
            node_capabilities=capabilities,
            node_id="probe",
        ).env

    assert agent_env(GRANTED_PIPELINE, DECLARES_GH_TOKEN)["GH_TOKEN"] == SENTINEL
    assert "GH_TOKEN" not in agent_env(UNGRANTED_PIPELINE, DECLARES_GH_TOKEN)
    # The logic call site passes no declaration at all.
    assert "GH_TOKEN" not in agent_env(GRANTED_PIPELINE, None)


@pytest.mark.parametrize(
    ("pipeline_id", "expected_pack", "expected_command"),
    [
        (
            UNGRANTED_PIPELINE,
            "pack acme/other",
            "artalized pack grant --capability github_session --pack acme/other",
        ),
        ("unregistered", "pack none", "artalized pack grant --capability github_session"),
    ],
)
def test_an_ungranted_step_is_told_the_pack_and_the_exact_grant_command(
    workspace, grant_database, stub_source, capsys, pipeline_id, expected_pack, expected_command
):
    _run(workspace, grant_database, pipeline_id)

    warning = capsys.readouterr().err
    assert "node 'probe'" in warning
    assert expected_pack in warning
    assert expected_command in warning
    assert ("--pack" in warning) == ("--pack" in expected_command)
    assert SENTINEL not in warning
    assert stub_source.calls == 0


@pytest.mark.parametrize(
    ("host_state", "expected_cause"),
    [
        (None, "gh is not installed"),
        ("signed out", "gh is not signed in"),
        ("keyring locked", "keyring"),
    ],
)
def test_a_granted_step_that_got_no_login_reports_a_distinct_cause(
    workspace, grant_database, tmp_path, capsys, host_state, expected_cause
):
    stub_directory = tmp_path / "stub-bin"
    stub_directory.mkdir()
    if host_state is not None:
        _write_gh_without_a_token(stub_directory)
    if host_state == "keyring locked":
        (stub_directory / "hosts.yml").write_text("github.com:\n    user: someone\n")
    original = lookup_credential_source("GH_TOKEN")
    register_credential_source(
        _StubGhSource({"PATH": str(stub_directory), "GH_CONFIG_DIR": str(stub_directory)})
    )
    try:
        result = _run(workspace, grant_database, GRANTED_PIPELINE)
    finally:
        register_credential_source(original)

    warning = capsys.readouterr().err
    assert result == ABSENT
    assert "node 'probe'" in warning
    assert "pack acme/gh" in warning
    assert expected_cause in warning
    assert "artalized pack grant" not in warning


def test_a_refusal_under_an_unqualified_grant_names_no_pack_as_none(
    workspace, grant_database, stub_source, monkeypatch, capsys
):
    sandbox_tests.TestPerPackOAuthSessionGate()._grant_pack_capability(
        grant_database, "", "github_session"
    )
    monkeypatch.setattr(
        stub_source,
        "resolve",
        lambda environ: Resolution.refused("signed_out", "gh is not signed in to github.com"),
    )

    _run(workspace, grant_database, "unregistered")

    assert "(pack none: gh is not signed in to github.com)" in capsys.readouterr().err


def test_a_failed_agent_step_lists_the_login_it_received_without_resolving_it_again(
    workspace, grant_database, stub_source
):
    def granted_capabilities_after_a_failure(pipeline_id: str) -> tuple[str, ...]:
        node = PipelineNode(id="probe", type=NodeType.AGENT, capabilities=DECLARES_GH_TOKEN)
        runner._agent_extension_policy(
            workspace_root=workspace,
            exec_cwd=workspace,
            ai_tool="claude",
            pipeline_id=pipeline_id,
            db_path=grant_database,
            run_id="agent-run",
            node_capabilities=node.capabilities,
            node_id=node.id,
            node_run_id="node-run",
        )
        diagnostic = _compose_terminal_failure_diagnostic(
            state=MagicMock(list_variables=lambda *_: {}),
            node=node,
            node_type="agent",
            storage_key=node.id,
            workspace_root=workspace,
            db_path=grant_database,
            pipeline_id=pipeline_id,
            run_scope_id="agent-run",
            failure_reason="failed",
            output_detail=None,
            conveyed_credentials=runner.take_conveyed_credentials("node-run"),
        )
        return tuple(diagnostic.granted_capabilities)

    assert "credential:GH_TOKEN" in granted_capabilities_after_a_failure(GRANTED_PIPELINE)
    assert stub_source.calls == 1
    assert "credential:GH_TOKEN" not in granted_capabilities_after_a_failure(UNGRANTED_PIPELINE)
