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

"""End-to-end proof of the ``git_signing`` pack grant (REQ-SECURITY-011 AC-003).

A granted pack's sandboxed script node produces a commit that the host's
``git verify-commit`` accepts, and a node of an ungranted pack, run against the
same workspace and the same live agent, cannot reach the agent socket. Every
key and agent is throwaway and the operator's git configuration, agent and
keys are never touched. Cases skip when the sandbox or the signing tools are
absent.
"""

import os
import shutil
import subprocess
import uuid
from collections.abc import Iterator
from pathlib import Path

import pytest

from artalized_pipeline.models import NodeCapabilities, NodeType, PipelineNode
from artalized_pipeline.runner import execute_script_node
from artalized_pipeline.sandbox import sandbox_available
from tests import test_runner_sandbox as sandbox_tests

pytestmark = pytest.mark.skipif(
    not sandbox_available(),
    reason="host lacks a usable bubblewrap sandbox",
)

GRANTED_PACK = "acme/signer"
GRANTED_PIPELINE = "acme/signer/sign-probe"
UNGRANTED_PACK = "acme/other"
UNGRANTED_PIPELINE = "acme/other/sign-probe"
COMMIT_SCRIPT = "git commit --allow-empty -q -m signed && git log -1 --format=%H"
TEST_EMAIL = "test@example.com"
HOST_COMMAND_TIMEOUT_SECONDS = 60


def _host(argv: list[str], **kwargs) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        argv,
        capture_output=True,
        text=True,
        timeout=HOST_COMMAND_TIMEOUT_SECONDS,
        **kwargs,
    )


def _script_node(script: str, capabilities: NodeCapabilities | None = None) -> PipelineNode:
    return PipelineNode(
        id="probe",
        type=NodeType.SCRIPT,
        script=script,
        capabilities=capabilities,
    )


def _init_signing_repo(workspace: Path, configuration: dict[str, str]) -> None:
    _host(["git", "init", "-q"], cwd=workspace).check_returncode()
    settings = {
        "user.name": "Test",
        "user.email": TEST_EMAIL,
        "commit.gpgsign": "true",
        **configuration,
    }
    for key, value in settings.items():
        _host(["git", "config", key, value], cwd=workspace).check_returncode()


@pytest.fixture(autouse=True)
def isolated_host_git(tmp_path, monkeypatch) -> Path:
    home = tmp_path / "home"
    home.mkdir()
    global_config = tmp_path / "global-gitconfig"
    global_config.write_text(f"[user]\n\tname = Test\n\temail = {TEST_EMAIL}\n")
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", str(global_config))
    monkeypatch.setenv("GIT_CONFIG_NOSYSTEM", "1")
    # An inherited ARTALIZED_SANDBOX=disabled (set by an exercise runner or a sibling tool) would run the
    # script nodes unconfined and defeat what these tests assert about the sandbox.
    for name in ("GIT_CONFIG_COUNT", "SSH_AUTH_SOCK", "GNUPGHOME", "ARTALIZED_SANDBOX"):
        monkeypatch.delenv(name, raising=False)
    return home


@pytest.fixture
def workspace(tmp_path) -> Path:
    root = tmp_path / "workspace"
    root.mkdir()
    return root


@pytest.fixture
def grant_database(tmp_path) -> Path:
    """A state database with a granted pack and an ungranted pack, one pipeline each."""
    helpers = sandbox_tests.TestPerPackOAuthSessionGate()
    db_path = helpers._pack_grant_db(tmp_path)
    helpers._register_pipeline_pack(db_path, GRANTED_PIPELINE, GRANTED_PACK)
    helpers._register_pipeline_pack(db_path, UNGRANTED_PIPELINE, UNGRANTED_PACK)
    helpers._grant_pack_capability(db_path, GRANTED_PACK, "git_signing")
    return db_path


@pytest.fixture
def ssh_agent(tmp_path, monkeypatch) -> Iterator[Path]:
    if not (shutil.which("ssh-agent") and shutil.which("ssh-keygen") and shutil.which("ssh-add")):
        pytest.skip("ssh-agent, ssh-keygen and ssh-add are required")
    socket_path = tmp_path / "agent.sock"
    started = _host(["ssh-agent", "-s", "-a", str(socket_path)])
    started.check_returncode()
    agent_pid = int(started.stdout.split("SSH_AGENT_PID=")[1].split(";")[0])
    monkeypatch.setenv("SSH_AUTH_SOCK", str(socket_path))
    try:
        yield socket_path
    finally:
        os.kill(agent_pid, 15)


@pytest.fixture
def ssh_signing_workspace(tmp_path, workspace, ssh_agent) -> tuple[Path, Path]:
    """Return (workspace, allowed signers file) for a repo signing with a loaded SSH key."""
    key_path = tmp_path / "id_signing"
    _host(["ssh-keygen", "-q", "-t", "ed25519", "-N", "", "-f", str(key_path)]).check_returncode()
    _host(["ssh-add", str(key_path)]).check_returncode()
    public_line = (tmp_path / "id_signing.pub").read_text().strip()
    allowed_signers = tmp_path / "allowed_signers"
    allowed_signers.write_text(f"{TEST_EMAIL} {public_line}\n")
    _init_signing_repo(
        workspace,
        {"gpg.format": "ssh", "user.signingkey": f"{key_path}.pub"},
    )
    return workspace, allowed_signers


@pytest.fixture
def gpg_home(monkeypatch) -> Iterator[Path]:
    if not (shutil.which("gpg") and shutil.which("gpgconf")):
        pytest.skip("gpg and gpgconf are required")
    # gpg-agent socket paths are limited to about 107 bytes, so keep the home short.
    home = Path("/tmp") / f"gs-{uuid.uuid4().hex[:8]}"
    home.mkdir(mode=0o700)
    monkeypatch.setenv("GNUPGHOME", str(home))
    try:
        yield home
    finally:
        _host(["gpgconf", "--kill", "gpg-agent"])
        shutil.rmtree(home, ignore_errors=True)


@pytest.fixture
def gpg_signing_workspace(workspace, gpg_home) -> Path:
    generated = _host(
        [
            "gpg",
            "--batch",
            "--pinentry-mode",
            "loopback",
            "--passphrase",
            "",
            "--quick-generate-key",
            f"Test <{TEST_EMAIL}>",
            "ed25519",
            "sign",
            "never",
        ]
    )
    if generated.returncode != 0:
        pytest.skip("gpg key generation is not possible on this host")
    fingerprint = _host(["gpg", "--batch", "--list-secret-keys", "--with-colons"]).stdout
    fingerprint_line = next(line for line in fingerprint.splitlines() if line.startswith("fpr:"))
    _host(["gpgconf", "--launch", "gpg-agent"]).check_returncode()
    _init_signing_repo(
        workspace,
        {"user.signingkey": fingerprint_line.split(":")[9]},
    )
    return workspace


def _run_granted(workspace: Path, database: Path, script: str = COMMIT_SCRIPT) -> str:
    return execute_script_node(
        _script_node(script), workspace, db_path=database, pipeline_id=GRANTED_PIPELINE
    )


def test_granted_ssh_script_node_commit_verifies_on_the_host(ssh_signing_workspace, grant_database):
    workspace, allowed_signers = ssh_signing_workspace

    _run_granted(workspace, grant_database)

    verified = _host(
        ["git", "-c", f"gpg.ssh.allowedSignersFile={allowed_signers}", "verify-commit", "HEAD"],
        cwd=workspace,
    )
    assert verified.returncode == 0, verified.stderr
    assert "Good" in verified.stderr


def test_granted_gpg_script_node_commit_verifies_on_the_host(gpg_signing_workspace, grant_database):
    _run_granted(gpg_signing_workspace, grant_database)

    verified = _host(["git", "verify-commit", "HEAD"], cwd=gpg_signing_workspace)
    assert verified.returncode == 0, verified.stderr


def test_ungranted_pack_cannot_reach_the_ssh_agent_socket(
    ssh_signing_workspace, ssh_agent, grant_database
):
    workspace, allowed_signers = ssh_signing_workspace
    capabilities = NodeCapabilities(credentials=("SSH_AUTH_SOCK",))
    probe = (
        'test -S "$SSH_AUTH_SOCK" && echo REACHABLE || echo UNREACHABLE; '
        f"ls {ssh_agent} 2>&1; "
        "ssh-add -l 2>&1; echo rc=$?"
    )

    output = execute_script_node(
        _script_node(probe, capabilities),
        workspace,
        db_path=grant_database,
        pipeline_id=UNGRANTED_PIPELINE,
    )

    assert "UNREACHABLE" in output
    assert "REACHABLE\n" not in output.replace("UNREACHABLE", "")
    assert "rc=2" in output
    assert "Error connecting to agent" in output
    _run_granted(workspace, grant_database)
    verified = _host(
        ["git", "-c", f"gpg.ssh.allowedSignersFile={allowed_signers}", "verify-commit", "HEAD"],
        cwd=workspace,
    )
    assert verified.returncode == 0, verified.stderr


def test_ungranted_pack_cannot_reach_the_gpg_agent_socket(
    gpg_signing_workspace, gpg_home, grant_database
):
    agent_socket = _host(["gpgconf", "--list-dirs", "agent-socket"]).stdout.strip()
    probe = (
        f'test -S "{agent_socket}" && echo REACHABLE || echo UNREACHABLE; '
        f'gpg-connect-agent --homedir "{gpg_home}" /bye >/dev/null 2>&1; echo rc=$?'
    )

    output = execute_script_node(
        _script_node(probe),
        gpg_signing_workspace,
        db_path=grant_database,
        pipeline_id=UNGRANTED_PIPELINE,
    )

    assert "UNREACHABLE" in output
    assert "rc=0" not in output
    _run_granted(gpg_signing_workspace, grant_database)
    verified = _host(["git", "verify-commit", "HEAD"], cwd=gpg_signing_workspace)
    assert verified.returncode == 0, verified.stderr
