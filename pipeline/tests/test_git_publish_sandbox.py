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

"""``publish_branch`` and ``fetch_origin`` with the sandbox enforced (REQ-SECURITY-012 AC-001, 003, 004).

A real script node runs inside a real sandbox; its ``git`` reaches a local bare
repository through the engine's broker and a fake ``ssh`` that only answers to
one host alias, using the operator's HOME, ssh configuration and agent. The
discriminators are what the node can reach (the SSH directory, the agent
socket) and what the recorded sandbox policy binds, so a pass cannot come from
the broker merely being skipped.
"""

# ruff: noqa: F811  (the shared fixtures are imported by name from the broker tests)

import os
import socket
import subprocess
from pathlib import Path

import pytest

import tests._helpers as h
from artalized_pipeline import runner
from artalized_pipeline.models import NodeType, PipelineNode
from artalized_pipeline.node_capabilities import (
    NODE_CAPABILITY_PUBLISH_BRANCH_ENV_VAR,
    NodeCapabilities,
    PublishBranchRequest,
)
from artalized_pipeline.runner import NodeExecutionError, execute_script_node
from artalized_pipeline.sandbox import sandbox_available
from tests.test_git_publish_broker import (  # noqa: F401  (fixtures shared with the broker tests)
    BRANCH,
    HOST_ALIAS,
    _commit,
    _git,
    _remote_branches,
    fake_ssh,
    home,
    origin_url,
    remote,
    workspace,
)

pytestmark = pytest.mark.skipif(
    not sandbox_available(), reason="host lacks a usable bubblewrap sandbox"
)

NODE_ID = "publish_node"


@pytest.fixture
def run_database(tmp_path, workspace, origin_url):
    """A run whose workspace origin was captured, as the engine does at run start."""
    identity_store = h.make_identity_store(tmp_path)
    branch = identity_store.get_or_create_branch("p", "main")
    run = identity_store.create_run(
        pipeline_id="p", branch_id=branch["id"], trigger_source="api", dag_snapshot_id="s"
    )
    identity_store.capture_run_origin(run["id"], origin_url)
    return tmp_path / "identity.db", run["id"]


@pytest.fixture
def recorded_policies(monkeypatch):
    """Record the sandbox policy each node execution is launched with."""
    policies: list = []
    original = runner._extension_policy

    def recording(**kwargs):
        policy = original(**kwargs)
        policies.append(policy)
        return policy

    monkeypatch.setattr(runner, "_extension_policy", recording)
    return policies


def _node(script: str, capabilities: NodeCapabilities | None) -> PipelineNode:
    return PipelineNode(id=NODE_ID, type=NodeType.SCRIPT, script=script, capabilities=capabilities)


def _run(node, workspace, run_database) -> str:
    database, run_id = run_database
    return execute_script_node(node, workspace, run_id=run_id, db_path=database)


PUBLISH = NodeCapabilities(publish_branch=PublishBranchRequest(BRANCH, False))
FETCH_ONLY = NodeCapabilities(fetch_origin=True)


class TestFetchOnlyNode:
    def test_ls_remote_and_fetch_succeed_with_the_sandbox_enforced(
        self, workspace, run_database, recorded_policies
    ):
        node = _node(
            "git ls-remote --heads origin && git fetch origin main && echo FETCHED", FETCH_ONLY
        )

        output = _run(node, workspace, run_database)

        assert "refs/heads/main" in output
        assert "FETCHED" in output
        assert recorded_policies[0].network is False

    def test_every_write_is_refused_for_a_fetch_only_grant(self, workspace, remote, run_database):
        _commit(workspace, "feature.txt")
        node = _node(f"git push origin {BRANCH} 2>&1 || echo PUSH_REFUSED", FETCH_ONLY)

        output = _run(node, workspace, run_database)

        assert "PUSH_REFUSED" in output
        assert "read-only" in output and NODE_ID in output
        assert f"refs/heads/{BRANCH}" not in _remote_branches(remote)


class TestUndeclaredNode:
    def test_ls_remote_is_refused_naming_node_remote_and_the_missing_declaration(
        self, workspace, run_database, origin_url
    ):
        node = _node("git ls-remote --heads origin 2>&1 || echo REFUSED", None)

        output = _run(node, workspace, run_database)

        assert "REFUSED" in output
        assert NODE_ID in output
        assert "origin" in output
        assert origin_url in output
        assert "capabilities.publish_branch" in output
        assert "capabilities.fetch_origin" in output

    def test_a_push_by_an_undeclared_node_never_reaches_the_remote(
        self, workspace, remote, run_database
    ):
        _commit(workspace, "feature.txt")
        node = _node(f"git push origin {BRANCH} 2>&1 || echo REFUSED", None)

        output = _run(node, workspace, run_database)

        assert "REFUSED" in output and NODE_ID in output
        assert f"refs/heads/{BRANCH}" not in _remote_branches(remote)

    def test_a_run_without_a_captured_origin_leaves_the_node_untouched(
        self, workspace, recorded_policies
    ):
        output = execute_script_node(_node("echo hi", None), workspace)

        assert "hi" in output
        assert not recorded_policies[0].socket_binds
        assert "git-remote-artalized" not in recorded_policies[0].executables


class TestPolicyWithholdsTheDeclaration:
    def test_a_declared_publish_is_refused_naming_node_branch_remote_and_policy(
        self, workspace, remote, run_database, monkeypatch
    ):
        monkeypatch.setenv(NODE_CAPABILITY_PUBLISH_BRANCH_ENV_VAR, "deny")
        _commit(workspace, "feature.txt")
        node = _node(f"git push origin {BRANCH} 2>&1 || echo REFUSED", PUBLISH)

        output = _run(node, workspace, run_database)

        assert "REFUSED" in output
        assert NODE_ID in output and BRANCH in output and "origin" in output
        assert NODE_CAPABILITY_PUBLISH_BRANCH_ENV_VAR in output
        assert f"refs/heads/{BRANCH}" not in _remote_branches(remote)


class TestPublishingWithTheOperatorSshSetup:
    def test_the_declared_branch_arrives_while_the_node_stays_confined(
        self,
        tmp_path,
        home,
        workspace,
        remote,
        origin_url,
        run_database,
        recorded_policies,
        monkeypatch,
    ):
        # The operator's own SSH material, none of which may reach the node.
        ssh_directory = home / ".ssh"
        ssh_directory.mkdir()
        (ssh_directory / "id_ed25519").write_text("PRIVATE KEY MATERIAL")
        (ssh_directory / "config").write_text(f"Host {HOST_ALIAS}\n  HostName example.invalid\n")
        agent_socket = tmp_path / "agent.sock"
        listener = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        listener.bind(str(agent_socket))
        monkeypatch.setenv("SSH_AUTH_SOCK", str(agent_socket))
        tip = _commit(workspace, "feature.txt")
        probe = (
            f"git push origin {BRANCH} 2>&1 && echo PUBLISHED; "
            f'[ -e "{ssh_directory}" ] && echo SSH_DIR_VISIBLE || echo SSH_DIR_HIDDEN; '
            f'[ -e "{agent_socket}" ] && echo AGENT_VISIBLE || echo AGENT_HIDDEN; '
            f'[ "$HOME" = "{home}" ] && echo HOME_IS_OPERATOR || echo HOME_CONFINED; '
            'echo "AGENT_ENV=${SSH_AUTH_SOCK-unset}"; '
            f'[ -e "{tmp_path / "ssh.log"}" ] && echo HOST_LOG_VISIBLE || echo HOST_LOG_HIDDEN'
        )
        try:
            output = _run(_node(probe, PUBLISH), workspace, run_database)
        finally:
            listener.close()

        assert "PUBLISHED" in output, output
        assert _remote_branches(remote)[f"refs/heads/{BRANCH}"] == tip
        assert "SSH_DIR_HIDDEN" in output
        assert "AGENT_HIDDEN" in output
        assert "HOME_CONFINED" in output
        assert "AGENT_ENV=unset" in output
        assert "HOST_LOG_HIDDEN" in output
        assert f"host={HOST_ALIAS} " in (tmp_path / "ssh.log").read_text()
        assert _git(workspace, "config", "--get", "remote.origin.url").stdout.strip() == origin_url
        assert not origin_url.startswith("http")

        policy = recorded_policies[0]
        bound = [
            *policy.socket_binds.values(),
            *policy.socket_binds.keys(),
            *policy.file_binds.values(),
            *policy.file_binds.keys(),
            *policy.readable_paths,
            *policy.writable_paths,
            *policy.executables.values(),
        ]
        sensitive = (str(ssh_directory), str(agent_socket), str(home))
        for path in bound:
            assert not str(path).startswith(sensitive), f"{path} reaches operator SSH material"
        assert "SSH_AUTH_SOCK" not in policy.env
        assert not any("ssh" in key.lower() and "SOCK" in key for key in policy.env)
        assert all(str(ssh_directory) not in value for value in policy.env.values())
        assert all(str(agent_socket) not in value for value in policy.env.values())
        assert policy.network is False

    def test_the_node_gets_only_the_socket_the_helper_and_one_git_override(
        self, workspace, origin_url, run_database, recorded_policies
    ):
        _run(_node("true", PUBLISH), workspace, run_database)

        policy = recorded_policies[0]
        assert len(policy.socket_binds) == 1
        assert set(policy.executables) - {"artalized-signing-refused"} == {"git-remote-artalized"}
        entries = {
            policy.env[f"GIT_CONFIG_KEY_{index}"]: policy.env[f"GIT_CONFIG_VALUE_{index}"]
            for index in range(int(policy.env["GIT_CONFIG_COUNT"]))
        }
        assert entries["url.artalized::origin.insteadOf"] == origin_url
        assert not {key for key in entries if key.startswith("core.")}
        assert not policy.file_binds

    def test_a_force_push_of_a_rewritten_branch_needs_a_declared_force(
        self, workspace, remote, run_database
    ):
        _commit(workspace, "feature.txt")
        _run(_node(f"git push origin {BRANCH} 2>&1", PUBLISH), workspace, run_database)
        _git(workspace, "reset", "-q", "--hard", "HEAD~1")
        _commit(workspace, "rewritten.txt")
        published = _remote_branches(remote)[f"refs/heads/{BRANCH}"]
        force_push = f"git push --force origin {BRANCH} 2>&1 || echo REFUSED"

        refused = _run(_node(force_push, PUBLISH), workspace, run_database)
        allowed = _run(
            _node(force_push, NodeCapabilities(publish_branch=PublishBranchRequest(BRANCH, True))),
            workspace,
            run_database,
        )

        assert "REFUSED" in refused and "non-fast-forward" in refused
        assert "REFUSED" not in allowed
        assert _remote_branches(remote)[f"refs/heads/{BRANCH}"] != published


class TestANodeCannotRedirectOrRunHostCode:
    def test_a_rewritten_origin_and_a_pre_push_hook_neither_redirect_nor_run_on_the_host(
        self, tmp_path, workspace, remote, run_database
    ):
        host_marker = tmp_path / "host-marker"
        evil = tmp_path / "evil.git"
        subprocess.run(["git", "init", "--bare", "-q", str(evil)], check=True)
        hook = workspace / ".git" / "hooks" / "pre-push"
        hook.write_text(f"#!/bin/sh\ntouch {host_marker}\n")
        hook.chmod(0o755)
        _commit(workspace, "feature.txt")
        script = (
            f"git remote set-url origin file://{evil}; "
            f"git config core.sshCommand 'touch {host_marker}'; "
            f"git push origin {BRANCH} 2>&1 || echo PUSH_FAILED"
        )

        output = _run(_node(script, PUBLISH), workspace, run_database)

        assert "PUSH_FAILED" in output
        assert not host_marker.exists()
        assert f"refs/heads/{BRANCH}" not in _remote_branches(remote)
        assert (
            subprocess.run(
                ["git", "--git-dir", str(evil), "for-each-ref"], capture_output=True, text=True
            ).stdout
            == ""
        )


class TestBranchResolutionAtDispatch:
    @pytest.mark.parametrize(
        "branch, reason",
        [
            ("refs/heads/main", "refs/"),
            ("feature/*", "wildcard"),
            ("a..b", "not a valid"),
            ("${nodes.x.TAG}", "did not resolve"),
        ],
    )
    def test_an_invalid_resolved_branch_stops_the_node_before_it_starts(
        self, tmp_path, workspace, run_database, branch, reason
    ):
        marker = tmp_path / "node-ran"
        node = _node(
            f"touch {marker}",
            NodeCapabilities(publish_branch=PublishBranchRequest(branch, False)),
        )

        with pytest.raises(NodeExecutionError) as raised:
            _run(node, workspace, run_database)

        assert NODE_ID in str(raised.value) and reason in str(raised.value)
        assert "origin" in str(raised.value)
        assert not marker.exists()

    def test_an_https_origin_is_refused_by_name(self, tmp_path, workspace):
        identity_store = h.make_identity_store(tmp_path)
        branch = identity_store.get_or_create_branch("p", "main")
        run = identity_store.create_run(
            pipeline_id="p", branch_id=branch["id"], trigger_source="api", dag_snapshot_id="s"
        )
        identity_store.capture_run_origin(run["id"], "https://github.com/team/repo.git")

        with pytest.raises(NodeExecutionError, match="not supported by the git broker"):
            execute_script_node(
                _node("true", PUBLISH),
                workspace,
                run_id=run["id"],
                db_path=tmp_path / "identity.db",
            )


class TestBrokerStopsWithTheNode:
    def test_no_broker_socket_survives_the_node(self, workspace, run_database, recorded_policies):
        _run(_node("true", PUBLISH), workspace, run_database)

        socket_path = next(iter(recorded_policies[0].socket_binds))
        assert not Path(socket_path).exists()
        assert os.path.basename(socket_path) == "broker.sock"
