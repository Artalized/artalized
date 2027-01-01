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

"""Confinement of node execution, asserted through the runner's public surface.

These tests execute real nodes against a real sandbox rather than inspecting a
constructed policy: the guarantees under test describe what an extension can
actually reach at runtime, and only a real execution can demonstrate that. They
are skipped when the host lacks a usable bubblewrap sandbox.
"""

import ast
import contextlib
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import time
import uuid
from dataclasses import replace
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

from artalized_pipeline import host_claude_session, runner, sandbox
from artalized_pipeline.engine_config import (
    SANDBOX_MODE_DISABLED,
    SANDBOX_MODE_ENV_VAR,
    SANDBOX_OAUTH_SESSION_ENV_VAR,
    SANDBOX_WALL_CLOCK_SECONDS_ENV_VAR,
)
from artalized_pipeline.identity import IdentityStore
from artalized_pipeline.models import ContextMode, NodeType, PipelineConfig, PipelineNode
from artalized_pipeline.pack_resolution import (
    PACK_SOURCE_ENV_VAR,
    PERSONAL_PACK_SOURCE_ENV_VAR,
    pack_address,
)
from artalized_pipeline.runner import (
    _AGENT_CREDENTIAL_ENV_GRANTS,
    _CLAUDE_TRUST_ACCEPTED_KEY,
    _CLAUDE_TRUST_CONFIG_FILENAME,
    _CLAUDE_TRUST_PROJECTS_KEY,
    _NODE_TMP_ROOT,
    NodeExecutionError,
    _agent_extension_policy,
    _ai_tool_runtime_paths,
    _claude_trust_record,
    _extension_policy,
    cleanup_run_home_dirs,
    execute_node,
    execute_script_node,
    granted_capability_summary,
)
from artalized_pipeline.sandbox import (
    SandboxError,
    SandboxLimitExceeded,
    SandboxLimits,
    SandboxPolicy,
    _external_toolchain_roots,
    _is_bindable_toolchain_root,
    sandbox_available,
)

requires_sandbox = pytest.mark.skipif(
    not sandbox_available(),
    reason="host lacks a usable bubblewrap sandbox",
)


def _assert_no_oauth_session(env: "dict[str, str]") -> None:
    """Assert the env holds no OAuth-session grant: its config directory is the credential-free home."""
    assert Path(env["CLAUDE_CONFIG_DIR"]).name == "claude-home"
    assert env["HOME"] == env["CLAUDE_CONFIG_DIR"]


# Modules permitted to spawn a process. `sandbox.py` is the boundary itself;
# everything else in the package must route through it, except the host-side
# harness modules below. Those run trusted `git` and `artalized-engine`
# commands the operator asked for (materializing an exercise snapshot,
# launching the engine that then sandboxes every node, repairing a gitignore,
# resolving the operator's git signing setup on the host, probing the installed
# `acme --version`, capturing a replay snapshot's workspace state and
# building a replay's throwaway worktree, and the git publish broker and the
# run-origin capture, which run the operator's own `ssh` and `git` outside the
# sandbox on a node's behalf, REQ-SECURITY-012, the credential sources, which run
# the operator's own `gh` on the host to resolve the owner's login,
# REQ-SECURITY-015, the generation key that lists a directory through
# `git ls-files`, the host session renewal that runs the operator's
# `claude auth status`, the drained child the e2e harnesses start, and the
# `git check-ignore` that refuses a tracked project credentials file, and host_git,
# which reads a node's work tree with every program the repository's config names
# switched off, github_origin, which asks the owner's own `ssh -G` for the host behind an
# alias, and memory_control_group, which asks `systemctl` whether the server's unit
# is delegated); none of
# them dispatches pack or node code.
_SPAWN_BOUNDARY_MODULES = frozenset(
    {
        "sandbox.py",
        "exercises.py",
        "exercise_run.py",
        # Starts `artalized-engine exercise run`, whose steps are confined like any run's.
        "exercise_broker.py",
        "credential_sources.py",
        "git_exclude.py",
        # Reads the owner's name and email with `git config`, which runs nothing.
        "git_identity.py",
        "host_git.py",
        "github_origin.py",
        "owner_links.py",
        "git_publish_broker.py",
        "generation_key.py",
        "git_signing.py",
        "host_claude_session.py",
        "drained_process.py",
        # Starts the engine's own MCP server; a step reaches it through a socket.
        "engine_tools_host.py",
        "memory_control_group.py",
        "project_credentials.py",
        "replay_environment.py",
        "replay_snapshot.py",
        "run_origin.py",
        "watchdog_repair.py",
    }
)

# Attribute spawns, keyed by the module the attribute is reached through.
_SPAWN_ATTRIBUTES: dict[str, frozenset[str]] = {
    "subprocess": frozenset({"run", "Popen", "call", "check_call", "check_output"}),
    "asyncio": frozenset({"create_subprocess_exec", "create_subprocess_shell"}),
    "os": frozenset(
        {
            "system",
            "popen",
            "posix_spawn",
            "posix_spawnp",
            "execv",
            "execve",
            "execvp",
            "execvpe",
            "execl",
            "execle",
            "execlp",
            "execlpe",
            "spawnv",
            "spawnve",
            "spawnvp",
            "spawnvpe",
        }
    ),
}

# Bare names that spawn a process when imported directly
# (`from subprocess import run`), which an attribute check alone would miss.
_SPAWN_BARE_NAMES = frozenset(
    {
        "Popen",
        "check_call",
        "check_output",
        "create_subprocess_exec",
        "create_subprocess_shell",
        "posix_spawn",
        "posix_spawnp",
    }
)


def _spawn_call_name(node: ast.Call) -> str | None:
    """Return the spelling of a process spawn in ``node``, or ``None``.

    Resolves the two shapes separately: ``module.attr(...)`` is matched
    against the attribute table, and a bare ``name(...)`` against the
    directly-importable spawn names.
    """
    func = node.func
    if isinstance(func, ast.Attribute):
        value = func.value
        if isinstance(value, ast.Name) and func.attr in _SPAWN_ATTRIBUTES.get(
            value.id, frozenset()
        ):
            return f"{value.id}.{func.attr}"
        return None
    if isinstance(func, ast.Name) and func.id in _SPAWN_BARE_NAMES:
        return func.id
    return None


def _find_spawn_calls_outside_sandbox() -> list[str]:
    """Return ``file:line: call`` for every process spawn outside the boundary."""
    package_root = Path(runner.__file__).parent
    offenders: list[str] = []
    for module_path in sorted(package_root.rglob("*.py")):
        if module_path.name in _SPAWN_BOUNDARY_MODULES:
            continue
        tree = ast.parse(module_path.read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            if not isinstance(node, ast.Call):
                continue
            spelling = _spawn_call_name(node)
            if spelling is not None:
                offenders.append(f"{module_path.name}:{node.lineno}: {spelling}")
    return offenders


def _script_node(script: str, node_id: str = "probe") -> PipelineNode:
    return PipelineNode(id=node_id, type=NodeType.SCRIPT, script=script)


@pytest.fixture
def workspace(tmp_path: Path) -> Path:
    root = tmp_path / "workspace"
    root.mkdir()
    return root


@pytest.fixture
def host_secret(tmp_path: Path) -> Path:
    """A host file outside every workspace, standing in for private host data."""
    secret = tmp_path / "host-private.txt"
    secret.write_text("host private data", encoding="utf-8")
    return secret


@requires_sandbox
class TestScriptNodeConfinement:
    """A script node's body is untrusted and runs confined to its workspace."""

    def test_script_reads_and_writes_its_own_workspace(self, workspace):
        (workspace / "input.txt").write_text("payload", encoding="utf-8")

        output = execute_script_node(
            _script_node("cat input.txt && echo done > output.txt"), workspace
        )

        assert "payload" in output
        assert (workspace / "output.txt").read_text() == "done\n"

    def test_script_cannot_read_host_files_outside_the_workspace(self, workspace, host_secret):
        node = _script_node(f"cat {host_secret} || echo DENIED")

        output = execute_script_node(node, workspace)

        assert "host private data" not in output
        assert "DENIED" in output

    def test_script_cannot_modify_host_files_outside_the_workspace(self, workspace, host_secret):
        node = _script_node(f"echo tampered > {host_secret} || true")

        execute_script_node(node, workspace)

        assert host_secret.read_text() == "host private data"

    def test_script_cannot_reach_another_workspace(self, workspace, tmp_path):
        other = tmp_path / "other-workspace"
        other.mkdir()
        (other / "other-run.txt").write_text("other run data", encoding="utf-8")
        node = _script_node(f"cat {other / 'other-run.txt'} || echo DENIED")

        output = execute_script_node(node, workspace)

        assert "other run data" not in output
        assert "DENIED" in output

    def test_script_does_not_inherit_the_engine_environment(self, workspace, monkeypatch):
        monkeypatch.setenv("ARTALIZED_TEST_ENGINE_SECRET", "engine-secret-value")
        node = _script_node('echo "[${ARTALIZED_TEST_ENGINE_SECRET-absent}]"')

        output = execute_script_node(node, workspace)

        assert "engine-secret-value" not in output
        assert "[absent]" in output

    def test_script_has_no_network_egress(self, workspace):
        node = _script_node("getent hosts example.com && echo UP || echo DOWN")

        assert "DOWN" in execute_script_node(node, workspace)

    def test_declared_additional_context_still_reaches_the_script(self, workspace):
        node = PipelineNode(
            id="ctx",
            type=NodeType.SCRIPT,
            script='printf "%s" "$ARTALIZED_ADDITIONAL_CONTEXT"',
            additional_context="resolved-context",
        )

        assert execute_script_node(node, workspace) == "resolved-context"

    def test_upstream_input_still_reaches_the_script_over_stdin(self, workspace):
        output = execute_script_node(_script_node("cat"), workspace, upstream_input="piped payload")

        assert "piped payload" in output


@requires_sandbox
class TestResourceLimitFailures:
    """A limit breach fails the node with a reason naming the limit."""

    def test_wall_clock_breach_names_the_limit(self, workspace, monkeypatch):
        monkeypatch.setenv("ARTALIZED_SANDBOX_WALL_CLOCK_SECONDS", "1")
        node = _script_node("sleep 30", node_id="hung")
        config = PipelineConfig(id="p", nodes=[node])

        with pytest.raises(NodeExecutionError) as excinfo:
            execute_node(node, config, workspace, model_mapping={}, pipeline_id="p")

        message = str(excinfo.value)
        assert "hung" in message
        assert "wall_clock" in message

    def test_cpu_breach_names_the_limit(self, workspace, monkeypatch):
        monkeypatch.setenv("ARTALIZED_SANDBOX_CPU_SECONDS", "1")
        node = _script_node("while :; do :; done", node_id="spinner")
        config = PipelineConfig(id="p", nodes=[node])

        with pytest.raises(NodeExecutionError) as excinfo:
            execute_node(node, config, workspace, model_mapping={}, pipeline_id="p")

        message = str(excinfo.value)
        assert "spinner" in message
        assert "cpu" in message

    def test_memory_breach_names_the_limit(self, workspace, monkeypatch):
        monkeypatch.setenv("ARTALIZED_SANDBOX_MEMORY_MB", "64")
        node = _script_node(
            "python3 -c 'b = bytearray()\nwhile True:\n    b.extend(bytearray(10_000_000))'",
            node_id="balloon",
        )
        config = PipelineConfig(id="p", nodes=[node])

        with pytest.raises(NodeExecutionError) as excinfo:
            execute_node(node, config, workspace, model_mapping={}, pipeline_id="p")

        message = str(excinfo.value)
        assert "balloon" in message
        assert "memory" in message

    def test_a_terminated_node_leaves_a_concurrent_workspace_intact(
        self, workspace, tmp_path, monkeypatch
    ):
        neighbour = tmp_path / "neighbour-workspace"
        neighbour.mkdir()
        (neighbour / "state.txt").write_text("neighbour state", encoding="utf-8")
        monkeypatch.setenv("ARTALIZED_SANDBOX_WALL_CLOCK_SECONDS", "1")
        runaway = _script_node("sleep 30", node_id="hung")
        config = PipelineConfig(id="p", nodes=[runaway])

        with pytest.raises(NodeExecutionError):
            execute_node(runaway, config, workspace, model_mapping={}, pipeline_id="p")

        monkeypatch.delenv("ARTALIZED_SANDBOX_WALL_CLOCK_SECONDS")
        survivor_output = execute_script_node(_script_node("cat state.txt"), neighbour)
        assert "neighbour state" in survivor_output

    def test_an_ordinary_failure_is_not_reported_as_a_limit_breach(self, workspace):
        node = _script_node("echo boom >&2; exit 3", node_id="failing")
        config = PipelineConfig(id="p", nodes=[node])

        with pytest.raises(NodeExecutionError) as excinfo:
            execute_node(node, config, workspace, model_mapping={}, pipeline_id="p")

        message = str(excinfo.value)
        assert "exceeding its" not in message
        assert "exited with code 3" in message


class TestUniformEnforcement:
    """No policy decision anywhere depends on which pack an execution came from."""

    def test_script_policy_grants_nothing_beyond_its_workspace(self, workspace):
        policy = _extension_policy(workspace_root=workspace, exec_cwd=workspace, run_id="test-run")

        assert policy.network is False
        assert policy.env == {}
        assert policy.readable_paths == ()

    def test_agent_policy_grants_are_enumerated_not_inherited(self, workspace, monkeypatch):
        monkeypatch.setenv("ANTHROPIC_API_KEY", "granted-key")
        monkeypatch.setenv("UNRELATED_HOST_SECRET", "must-not-leak")

        policy = _agent_extension_policy(
            workspace_root=workspace,
            exec_cwd=workspace,
            ai_tool="claude",
            pipeline_id="test-pipeline",
            run_id="test-run",
        )

        assert policy.network is True
        assert policy.env["ANTHROPIC_API_KEY"] == "granted-key"
        assert "UNRELATED_HOST_SECRET" not in policy.env

    def test_agent_policy_omits_an_ungranted_credential(self, workspace, monkeypatch):
        monkeypatch.delenv("ANTHROPIC_API_KEY", raising=False)
        monkeypatch.setenv("CLAUDE_CODE_OAUTH_TOKEN", "other-credential")

        policy = _agent_extension_policy(
            workspace_root=workspace,
            exec_cwd=workspace,
            ai_tool="claude",
            pipeline_id="test-pipeline",
            run_id="test-run",
        )

        assert "ANTHROPIC_API_KEY" not in policy.env

    def test_every_granted_credential_name_is_explicitly_enumerated(self):
        """The grant list is the whole contract, so it must not be open-ended."""
        assert all(name.isupper() for name in _AGENT_CREDENTIAL_ENV_GRANTS)
        assert len(set(_AGENT_CREDENTIAL_ENV_GRANTS)) == len(_AGENT_CREDENTIAL_ENV_GRANTS)

    def test_policy_construction_takes_no_pack_identity(self, workspace):
        """A pack-origin argument cannot influence confinement if none exists."""
        import inspect

        parameters = set(inspect.signature(_extension_policy).parameters)
        assert not parameters & {"pack", "pack_name", "origin", "first_party"}


@pytest.fixture
def natively_installed_tool(tmp_path: Path, monkeypatch) -> Path:
    """Put a launcher-symlinked, versioned CLI on the engine's PATH.

    Reproduces the Claude Code native install layout that broke agent nodes:
    ``~/.local/bin/claude`` is a symlink to
    ``~/.local/share/claude/versions/<version>``, so the file the engine
    resolves is not named ``claude`` and lives nowhere the sandbox PATH names.
    """
    versions = tmp_path / "share" / "claude" / "versions"
    versions.mkdir(parents=True)
    binary = versions / "2.1.226"
    binary.write_text("#!/bin/sh\necho ran\n", encoding="utf-8")
    binary.chmod(0o755)

    launcher_dir = tmp_path / "bin"
    launcher_dir.mkdir()
    (launcher_dir / "claude").symlink_to(binary)
    monkeypatch.setenv("PATH", f"{launcher_dir}:{os.environ['PATH']}")
    return binary


class TestAiToolIsInvocableInsideTheSandbox:
    """The AI tool CLI must resolve by name under the synthesized sandbox PATH."""

    def test_agent_policy_grants_the_tool_under_its_command_name(
        self, workspace, natively_installed_tool
    ):
        policy = _agent_extension_policy(
            workspace_root=workspace,
            exec_cwd=workspace,
            ai_tool="claude",
            pipeline_id="test-pipeline",
            run_id="test-run",
        )

        assert policy.executables == {"claude": natively_installed_tool}

    def test_the_built_command_names_a_granted_executable(
        self, workspace, natively_installed_tool, tmp_path
    ):
        """The invariant tying the two modules: argv[0] must be findable inside."""
        policy = _agent_extension_policy(
            workspace_root=workspace,
            exec_cwd=workspace,
            ai_tool="claude",
            pipeline_id="test-pipeline",
            run_id="test-run",
        )
        command = runner._build_llm_command(
            "claude",
            skill=None,
            model_id=None,
            context=ContextMode.FRESH,
            additional_context=None,
            predecessor_session_id=None,
            mcp_config_path=tmp_path / "mcp.json",
        )

        assert command[0] in policy.executables

    def test_a_tool_absent_from_the_host_yields_no_grant(self, workspace, monkeypatch):
        """A missing tool is a host problem; the exec must report it, not bwrap."""
        monkeypatch.setenv("PATH", "")

        policy = _agent_extension_policy(
            workspace_root=workspace,
            exec_cwd=workspace,
            ai_tool="claude",
            pipeline_id="test-pipeline",
            run_id="test-run",
        )

        assert policy.executables == {}

    def test_a_tool_configured_as_a_path_needs_no_grant(self, workspace, tmp_path):
        """It is invoked by that path, which the readable grant already binds."""
        tool = tmp_path / "fake-ai-tool"
        tool.write_text("#!/bin/sh\necho ran\n", encoding="utf-8")
        tool.chmod(0o755)

        policy = _agent_extension_policy(
            workspace_root=workspace,
            exec_cwd=workspace,
            ai_tool=str(tool),
            pipeline_id="test-pipeline",
            run_id="test-run",
        )

        assert policy.executables == {}
        assert tool in policy.readable_paths

    def test_script_nodes_receive_no_executable_grant(self, workspace):
        policy = _extension_policy(workspace_root=workspace, exec_cwd=workspace, run_id="test-run")

        assert policy.executables == {}

    @requires_sandbox
    def test_the_granted_tool_actually_execs_by_name(self, workspace, natively_installed_tool):
        """End-to-end proof against the bwrap `execvp claude: ENOENT` failure."""
        policy = _agent_extension_policy(
            workspace_root=workspace,
            exec_cwd=workspace,
            ai_tool="claude",
            pipeline_id="test-pipeline",
            run_id="test-run",
        )

        result = sandbox.run_sandboxed(["claude"], policy)

        assert result.returncode == 0
        assert "ran" in result.stdout


def _build_synthetic_venv(tmp_path: Path, *, aliased_hop: bool, real_interpreter: Path) -> Path:
    """Build a self-contained venv whose interpreter symlinks outside itself.

    Reproduces a development checkout's two-part failure (REQ-PIPELINE-068)
    without depending on any particular tool being installed on the host:
    ``bin/python`` never lives inside the venv, and the venv's own
    ``site-packages`` carries an editable-install ``.pth`` naming a source
    root elsewhere in ``tmp_path``, exactly like this repository's own
    packages. ``real_interpreter`` -- the actual interpreter running the test
    -- is what every symlink chain ultimately targets, so the built venv's
    ``bin/python`` is genuinely executable inside a sandbox, not a fixture.

    ``aliased_hop`` selects between the two virtualenv layouts AC-004 must
    not depend on: ``False`` is a single direct symlink (a plain ``venv
    --symlinks``); ``True`` inserts one extra unversioned-alias hop the way
    ``uv``'s managed interpreters do, where the alias directory is itself a
    symlink to the versioned install it stands in for.
    """
    venv_root = tmp_path / ("aliased_venv" if aliased_hop else "direct_venv")
    venv_bin = venv_root / "bin"
    venv_bin.mkdir(parents=True)
    version_tag = f"python{sys.version_info.major}.{sys.version_info.minor}"
    site_packages = venv_root / "lib" / version_tag / "site-packages"
    site_packages.mkdir(parents=True)
    (venv_root / "pyvenv.cfg").write_text(
        f"home = {real_interpreter.parent}\ninclude-system-site-packages = false\n",
        encoding="utf-8",
    )

    if aliased_hop:
        real_store_dir = tmp_path / "pystore" / "cpython-versioned"
        (real_store_dir / "bin").mkdir(parents=True)
        (real_store_dir / "bin" / "python").symlink_to(real_interpreter)
        alias_dir = tmp_path / "pystore" / "cpython-alias"
        alias_dir.symlink_to(real_store_dir)
        (venv_bin / "python").symlink_to(alias_dir / "bin" / "python")
    else:
        (venv_bin / "python").symlink_to(real_interpreter)

    module_source = tmp_path / f"{venv_root.name}_editable_src"
    module_source.mkdir()
    (module_source / "devcheckout_probe.py").write_text(
        "MARKER = 'devcheckout-probe-ok'\n", encoding="utf-8"
    )
    (site_packages / "_editable_impl_devcheckout_probe.pth").write_text(
        str(module_source), encoding="utf-8"
    )
    return venv_root


class TestDevelopmentCheckoutRuntimePaths:
    """REQ-PIPELINE-068: an agent node launches from a development checkout.

    A dev checkout's venv commonly symlinks its interpreter outside itself
    and installs this repository's own packages editable, so their sources
    live in the repository tree rather than in ``site-packages``. Both are
    exercised with a real ``bwrap`` sandbox rather than an argv assertion,
    per this file's module docstring.
    """

    @pytest.fixture
    def real_interpreter(self) -> Path:
        return Path(sys.executable).resolve()

    @pytest.mark.parametrize("aliased_hop", [False, True], ids=["direct", "aliased"])
    @requires_sandbox
    def test_the_venvs_own_interpreter_launches_and_imports_its_editable_package(
        self, tmp_path, workspace, real_interpreter, monkeypatch, aliased_hop
    ):
        """AC-001/AC-004: launch succeeds regardless of the venv's own symlink style."""
        venv_root = _build_synthetic_venv(
            tmp_path, aliased_hop=aliased_hop, real_interpreter=real_interpreter
        )
        monkeypatch.setattr(sys, "executable", str(venv_root / "bin" / "python"))
        monkeypatch.setattr(sys, "prefix", str(venv_root))

        readable_paths = _ai_tool_runtime_paths("no-such-ai-tool-on-this-host")
        policy = SandboxPolicy.for_execution(
            workspace, workspace, home_dir=tmp_path / "home", readable_paths=readable_paths
        )

        result = sandbox.run_sandboxed(
            [
                str(venv_root / "bin" / "python"),
                "-c",
                "import devcheckout_probe; print(devcheckout_probe.MARKER)",
            ],
            policy,
        )

        assert result.returncode == 0
        assert "devcheckout-probe-ok" in result.stdout

    @pytest.mark.parametrize("aliased_hop", [False, True], ids=["direct", "aliased"])
    @requires_sandbox
    def test_the_launch_fails_without_the_new_binds(
        self, tmp_path, workspace, real_interpreter, monkeypatch, aliased_hop
    ):
        """Regression pin: the new binds are load-bearing, not incidental.

        Rebuilds the policy from only the pre-fix grant (the venv's own bin
        directory and prefix) to prove the launch this requirement fixes
        actually depended on the new binds, rather than passing regardless.
        """
        venv_root = _build_synthetic_venv(
            tmp_path, aliased_hop=aliased_hop, real_interpreter=real_interpreter
        )
        monkeypatch.setattr(sys, "executable", str(venv_root / "bin" / "python"))
        monkeypatch.setattr(sys, "prefix", str(venv_root))

        pre_fix_paths = tuple(path for path in (venv_root / "bin", venv_root) if path.exists())
        policy = SandboxPolicy.for_execution(
            workspace, workspace, home_dir=tmp_path / "home", readable_paths=pre_fix_paths
        )

        result = sandbox.run_sandboxed(
            [
                str(venv_root / "bin" / "python"),
                "-c",
                "import devcheckout_probe; print(devcheckout_probe.MARKER)",
            ],
            policy,
        )

        assert result.returncode != 0

    @requires_sandbox
    def test_a_dangling_interpreter_symlink_names_the_interpreter(self, tmp_path, monkeypatch):
        """AC-003: an unresolvable interpreter is named, not an exec ENOENT."""
        venv_bin = tmp_path / "broken_venv" / "bin"
        venv_bin.mkdir(parents=True)
        dangling = venv_bin / "python"
        dangling.symlink_to(tmp_path / "nowhere" / "python")
        monkeypatch.setattr(sys, "executable", str(dangling))

        with pytest.raises(SandboxError) as excinfo:
            _ai_tool_runtime_paths("some-ai-tool")

        assert "interpreter" in str(excinfo.value)
        assert str(dangling) in str(excinfo.value)

    def test_a_missing_editable_root_names_the_package(
        self, tmp_path, real_interpreter, monkeypatch
    ):
        """AC-003: an editable install's vanished source root is named."""
        venv_root = _build_synthetic_venv(
            tmp_path, aliased_hop=False, real_interpreter=real_interpreter
        )
        version_tag = f"python{sys.version_info.major}.{sys.version_info.minor}"
        pth_file = (
            venv_root
            / "lib"
            / version_tag
            / "site-packages"
            / "_editable_impl_devcheckout_probe.pth"
        )
        missing_root = tmp_path / "no_longer_here"
        pth_file.write_text(str(missing_root), encoding="utf-8")
        monkeypatch.setattr(sys, "executable", str(venv_root / "bin" / "python"))
        monkeypatch.setattr(sys, "prefix", str(venv_root))

        with pytest.raises(SandboxError) as excinfo:
            _ai_tool_runtime_paths("some-ai-tool")

        assert str(missing_root) in str(excinfo.value)

    def test_the_new_grants_stay_read_only_and_dont_widen_a_bare_script_policy(
        self, workspace, real_interpreter, monkeypatch, tmp_path
    ):
        """AC-002: the new paths are read-only, and a script node sees none of them."""
        venv_root = _build_synthetic_venv(
            tmp_path, aliased_hop=True, real_interpreter=real_interpreter
        )
        monkeypatch.setattr(sys, "executable", str(venv_root / "bin" / "python"))
        monkeypatch.setattr(sys, "prefix", str(venv_root))

        agent_policy = _agent_extension_policy(
            workspace_root=workspace,
            exec_cwd=workspace,
            ai_tool="no-such-ai-tool-on-this-host",
            pipeline_id="test-pipeline",
            run_id="test-run",
        )
        script_policy = _extension_policy(
            workspace_root=workspace, exec_cwd=workspace, run_id="test-run"
        )

        assert venv_root.resolve() not in agent_policy.writable_paths
        assert venv_root.resolve() in agent_policy.readable_paths
        assert script_policy.readable_paths == ()


class TestOAuthSessionCredentialGrant:
    """REQ-SECURITY-003: workspace-scoped Claude Code OAuth-session grant.

    An operator authenticated to the host's `claude` CLI via a claude.ai
    OAuth session (rather than an API key) can opt an agent node into a
    scoped, per-execution copy of that session -- additive to, and
    independent of, the existing env-var credential grants.
    """

    @pytest.fixture
    def host_oauth_session(self, tmp_path, monkeypatch) -> Path:
        """A fake host Claude config directory, standing in for `~/.claude`.

        Holds `.credentials.json` -- the artifact the grant must convey --
        plus sibling host state (`settings.json`, `history.jsonl`, a
        `projects/` directory) the grant must never expose (AC-002).
        """
        config_dir = tmp_path / "host-claude-config"
        config_dir.mkdir()
        (config_dir / ".credentials.json").write_text(
            '{"claudeAiOauth": {"accessToken": "fake-oauth-token"}}',
            encoding="utf-8",
        )
        (config_dir / "settings.json").write_text("{}", encoding="utf-8")
        (config_dir / "history.jsonl").write_text("", encoding="utf-8")
        (config_dir / "projects").mkdir()
        # Mirrors the CLI's own resolution: pointing CLAUDE_CONFIG_DIR here
        # stands in for "this is where the host's real session lives",
        # without touching this test-runner's actual ~/.claude.
        monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(config_dir))
        return config_dir

    @pytest.fixture
    def oauth_grant_enabled(self, monkeypatch) -> None:
        monkeypatch.setenv(SANDBOX_OAUTH_SESSION_ENV_VAR, "granted")

    @pytest.fixture
    def run_id(self):
        """A unique run id, keying the run-scoped OAuth-session directory.

        The grant now shares one directory across every node in a run (see
        runner._oauth_session_run_dir), materialised under the real, fixed
        `_NODE_TMP_ROOT` rather than the test's own `tmp_path` -- the same
        convention `_node_tmp_dir` already uses for its per-node scratch
        directories. A unique id per test keeps tests from colliding with
        each other, and the fixture cleans its own directory up afterward
        so no test leaves credential copies behind.
        """
        generated = f"test-oauth-session-{uuid.uuid4()}"
        try:
            yield generated
        finally:
            cleanup_run_home_dirs(generated)

    @pytest.mark.parametrize("damage", ["deleted", "emptied"])
    def test_a_running_node_gets_its_login_copy_back(
        self, workspace, host_oauth_session, oauth_grant_enabled, run_id, monkeypatch, damage
    ):
        """The host login does not change here, so only the copy itself shows the damage."""
        monkeypatch.setattr(host_claude_session, "SESSION_COPY_POLL_SECONDS", 0.02)
        monkeypatch.setattr(runner, "_pack_may_use_claude_login", lambda *args, **kwargs: True)
        granted: list[dict] = []
        restored: list[dict] = []

        def agent_losing_its_login(cmd, *, policy, **kwargs):
            login_copy = Path(policy.env["CLAUDE_CONFIG_DIR"]) / ".credentials.json"
            granted.append(json.loads(login_copy.read_text()))
            time.sleep(0.2)  # let the follower see the undamaged copy first
            if damage == "deleted":
                login_copy.unlink()
            else:
                login_copy.write_text("{}")
            deadline = time.monotonic() + 5
            while time.monotonic() < deadline and not restored:
                time.sleep(0.02)
                if login_copy.exists() and login_copy.read_text() != "{}":
                    restored.append(json.loads(login_copy.read_text()))
            return 0, "", "", None, "done", None

        node = PipelineNode(id="work", type=NodeType.AGENT, prompt="work")
        with patch(
            "artalized_pipeline.assistant_backends.claude_code._run_streaming_agent",
            agent_losing_its_login,
        ):
            runner.execute_agent_node(
                node,
                PipelineConfig(id="p", ai_tool="claude", nodes=[node]),
                workspace,
                {},
                "p",
                run_id=run_id,
            )

        assert restored == granted

    def test_a_running_node_receives_a_rotated_host_login(
        self, workspace, host_oauth_session, oauth_grant_enabled, run_id, monkeypatch
    ):
        """A rotation revokes the copied token, which a node waiting on a human outlives."""
        monkeypatch.setattr(host_claude_session, "SESSION_COPY_POLL_SECONDS", 0.02)
        monkeypatch.setattr(runner, "_pack_may_use_claude_login", lambda *args, **kwargs: True)
        rotated = {"claudeAiOauth": {"accessToken": "rotated", "refreshToken": "kept-on-host"}}
        seen: list[dict] = []

        def agent_outliving_a_rotation(cmd, *, policy, **kwargs):
            (host_oauth_session / ".credentials.json").write_text(json.dumps(rotated))
            login_copy = Path(policy.env["CLAUDE_CONFIG_DIR"]) / ".credentials.json"
            deadline = time.monotonic() + 5
            while "rotated" not in login_copy.read_text() and time.monotonic() < deadline:
                time.sleep(0.02)
            seen.append(json.loads(login_copy.read_text()))
            return 0, "", "", None, "done", None

        node = PipelineNode(id="ask", type=NodeType.AGENT, prompt="ask the operator")
        with patch(
            "artalized_pipeline.assistant_backends.claude_code._run_streaming_agent",
            agent_outliving_a_rotation,
        ):
            runner.execute_agent_node(
                node,
                PipelineConfig(id="p", ai_tool="claude", nodes=[node]),
                workspace,
                {},
                "p",
                run_id=run_id,
            )

        assert seen == [{"claudeAiOauth": {"accessToken": "rotated"}}]

    @pytest.fixture
    def pack_grant_db(self, tmp_path) -> Path:
        """A state db holding the two tables the per-pack gate reads
        (REQ-SECURITY-004): `pipelines.pack` and `pack_capability_grants`.

        Mirrors the server's own DDL shape without importing `artalized_server`
        -- the pipeline engine reads this table with a raw `sqlite3` connection,
        the same "two-writer convention" precedent as `node_runs`/`hitl_items`.
        """
        db_path = tmp_path / "pack-grant-state.db"
        conn = sqlite3.connect(str(db_path))
        try:
            conn.execute("CREATE TABLE pipelines (id TEXT PRIMARY KEY, pack TEXT)")
            conn.execute(
                "CREATE TABLE pack_capability_grants ("
                "pack TEXT NOT NULL DEFAULT '', capability TEXT NOT NULL, "
                "granted_at TEXT NOT NULL, PRIMARY KEY (pack, capability))"
            )
            conn.commit()
        finally:
            conn.close()
        return db_path

    @pytest.fixture
    def oauth_pack_granted(self, pack_grant_db) -> Path:
        """Grant `oauth_session` unqualified -- covers any pipeline/pack.

        The tests in this class exercise the OAuth-session grant's other
        dimensions (scratch dir, tool name, host file presence); an unqualified
        grant keeps the per-pack gate satisfied without any test here having to
        care which pack a given `pipeline_id` resolves to. The dedicated
        per-pack behavior (AC-001/AC-002/AC-003) is covered by
        `TestPerPackOAuthSessionGate` below.
        """
        conn = sqlite3.connect(str(pack_grant_db))
        try:
            conn.execute(
                "INSERT INTO pack_capability_grants (pack, capability, granted_at) "
                "VALUES ('', 'oauth_session', '2026-01-01T00:00:00Z')"
            )
            conn.commit()
        finally:
            conn.close()
        return pack_grant_db

    def test_grant_injects_a_scoped_config_dir_when_enabled(
        self,
        workspace,
        host_oauth_session,
        oauth_grant_enabled,
        run_id,
        oauth_pack_granted,
    ):
        policy = _agent_extension_policy(
            workspace_root=workspace,
            exec_cwd=workspace,
            ai_tool="claude",
            pipeline_id="test-pipeline",
            db_path=oauth_pack_granted,
            run_id=run_id,
        )

        assert "CLAUDE_CONFIG_DIR" in policy.env
        scoped_dir = Path(policy.env["CLAUDE_CONFIG_DIR"])
        assert scoped_dir != host_oauth_session.resolve()
        assert scoped_dir.is_relative_to(_NODE_TMP_ROOT / run_id)
        scoped_credentials = (scoped_dir / ".credentials.json").read_text(encoding="utf-8")
        host_credentials = (host_oauth_session / ".credentials.json").read_text(encoding="utf-8")
        assert scoped_credentials == host_credentials

    def test_grant_is_denied_by_default_even_with_a_host_session_present(
        self, workspace, host_oauth_session, run_id
    ):
        """The setting defaults to denied; a present host file alone is not enough."""
        policy = _agent_extension_policy(
            workspace_root=workspace,
            exec_cwd=workspace,
            ai_tool="claude",
            pipeline_id="test-pipeline",
            run_id=run_id,
        )

        _assert_no_oauth_session(policy.env)

    def test_grant_is_skipped_when_the_host_has_no_session_file(
        self,
        workspace,
        oauth_grant_enabled,
        run_id,
        tmp_path,
        monkeypatch,
        oauth_pack_granted,
    ):
        empty_config_dir = tmp_path / "empty-claude-config"
        empty_config_dir.mkdir()
        monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(empty_config_dir))

        policy = _agent_extension_policy(
            workspace_root=workspace,
            exec_cwd=workspace,
            ai_tool="claude",
            pipeline_id="test-pipeline",
            db_path=oauth_pack_granted,
            run_id=run_id,
        )

        _assert_no_oauth_session(policy.env)

    def test_grant_is_skipped_for_a_non_claude_ai_tool(
        self,
        workspace,
        host_oauth_session,
        oauth_grant_enabled,
        run_id,
        oauth_pack_granted,
    ):
        """CLAUDE_CONFIG_DIR means nothing to an unrelated CLI."""
        policy = _agent_extension_policy(
            workspace_root=workspace,
            exec_cwd=workspace,
            ai_tool="some-other-ai-tool",
            pipeline_id="test-pipeline",
            db_path=oauth_pack_granted,
            run_id=run_id,
        )

        _assert_no_oauth_session(policy.env)

    def test_grant_is_skipped_when_no_run_id_is_offered(
        self, workspace, host_oauth_session, oauth_grant_enabled
    ):
        policy = _agent_extension_policy(
            workspace_root=workspace,
            exec_cwd=workspace,
            ai_tool="claude",
            pipeline_id="test-pipeline",
            run_id="test-run",
        )

        _assert_no_oauth_session(policy.env)

    def test_a_dedicated_token_is_passed_and_the_session_file_never_copied(
        self,
        workspace,
        host_oauth_session,
        oauth_grant_enabled,
        run_id,
        oauth_pack_granted,
        monkeypatch,
    ):
        """With `claude setup-token`'s token exported, the sandbox never holds
        the interactive session's refresh token, so a node cannot rotate the
        operator's own login."""
        monkeypatch.setenv("CLAUDE_CODE_OAUTH_TOKEN", "dedicated-token")

        policy = _agent_extension_policy(
            workspace_root=workspace,
            exec_cwd=workspace,
            ai_tool="claude",
            pipeline_id="test-pipeline",
            db_path=oauth_pack_granted,
            run_id=run_id,
        )

        scoped_dir = Path(policy.env["CLAUDE_CONFIG_DIR"])
        assert policy.env["CLAUDE_CODE_OAUTH_TOKEN"] == "dedicated-token"
        assert not (scoped_dir / ".credentials.json").exists()
        assert (scoped_dir / _CLAUDE_TRUST_CONFIG_FILENAME).exists()

    def test_a_session_with_ample_life_left_is_copied(
        self,
        workspace,
        host_oauth_session,
        oauth_grant_enabled,
        run_id,
        oauth_pack_granted,
    ):
        expires_in_two_hours_ms = (time.time() + 7200) * 1000
        (host_oauth_session / ".credentials.json").write_text(
            json.dumps(
                {"claudeAiOauth": {"accessToken": "t", "expiresAt": expires_in_two_hours_ms}}
            ),
            encoding="utf-8",
        )

        policy = _agent_extension_policy(
            workspace_root=workspace,
            exec_cwd=workspace,
            ai_tool="claude",
            pipeline_id="test-pipeline",
            db_path=oauth_pack_granted,
            run_id=run_id,
        )

        assert (Path(policy.env["CLAUDE_CONFIG_DIR"]) / ".credentials.json").exists()

    def test_two_nodes_in_the_same_run_share_the_same_scoped_directory(
        self,
        workspace,
        host_oauth_session,
        oauth_grant_enabled,
        run_id,
        oauth_pack_granted,
    ):
        """Regression: a `context: shared` node resuming a predecessor's
        session (`--resume <session_id>`) needs the `claude` CLI's own
        session store -- which lives under `HOME` -- to still be present
        from the predecessor's execution. Two separate
        `_agent_extension_policy` calls for the same `run_id` (mirroring two
        node executions within one pipeline run) must therefore resolve to
        the identical `CLAUDE_CONFIG_DIR`/`HOME`, not two different
        directories one of which no longer exists by the time the second
        node runs."""
        first_policy = _agent_extension_policy(
            workspace_root=workspace,
            exec_cwd=workspace,
            ai_tool="claude",
            pipeline_id="test-pipeline",
            db_path=oauth_pack_granted,
            run_id=run_id,
        )
        second_policy = _agent_extension_policy(
            workspace_root=workspace,
            exec_cwd=workspace,
            ai_tool="claude",
            pipeline_id="test-pipeline",
            db_path=oauth_pack_granted,
            run_id=run_id,
        )

        assert first_policy.env["CLAUDE_CONFIG_DIR"] == second_policy.env["CLAUDE_CONFIG_DIR"]
        assert first_policy.env["HOME"] == second_policy.env["HOME"]
        # And the directory the first node's grant materialised is still
        # there for the second to find -- unlike the per-node scratch dir
        # this grant used to be nested under, which `_node_tmp_dir` removes
        # the instant the first node's own execution finishes.
        assert Path(first_policy.env["CLAUDE_CONFIG_DIR"]).exists()

    def test_two_different_runs_get_different_scoped_directories(
        self,
        workspace,
        host_oauth_session,
        oauth_grant_enabled,
        oauth_pack_granted,
    ):
        """The per-run isolation half of the same guarantee: two concurrent
        runs must never share, observe, or race one another's scoped copy."""
        first_run_id = f"test-oauth-session-{uuid.uuid4()}"
        second_run_id = f"test-oauth-session-{uuid.uuid4()}"
        try:
            first_policy = _agent_extension_policy(
                workspace_root=workspace,
                exec_cwd=workspace,
                ai_tool="claude",
                pipeline_id="test-pipeline",
                db_path=oauth_pack_granted,
                run_id=first_run_id,
            )
            second_policy = _agent_extension_policy(
                workspace_root=workspace,
                exec_cwd=workspace,
                ai_tool="claude",
                pipeline_id="test-pipeline",
                db_path=oauth_pack_granted,
                run_id=second_run_id,
            )

            assert first_policy.env["CLAUDE_CONFIG_DIR"] != second_policy.env["CLAUDE_CONFIG_DIR"]
        finally:
            cleanup_run_home_dirs(first_run_id)
            cleanup_run_home_dirs(second_run_id)

    def test_cleanup_removes_the_run_scoped_directory(
        self,
        workspace,
        host_oauth_session,
        oauth_grant_enabled,
        oauth_pack_granted,
    ):
        """`cleanup_run_home_dirs` is the run driver's own teardown
        (`cli.py`'s `_run_pipeline`), called once the whole DAG finishes."""
        run_id_value = f"test-oauth-session-{uuid.uuid4()}"
        policy = _agent_extension_policy(
            workspace_root=workspace,
            exec_cwd=workspace,
            ai_tool="claude",
            pipeline_id="test-pipeline",
            db_path=oauth_pack_granted,
            run_id=run_id_value,
        )
        scoped_dir = Path(policy.env["CLAUDE_CONFIG_DIR"])
        assert scoped_dir.exists()

        cleanup_run_home_dirs(run_id_value)

        assert not scoped_dir.exists()
        # Idempotent: a second cleanup of an already-removed directory must
        # not raise.
        cleanup_run_home_dirs(run_id_value)

    def test_scoped_copy_directory_contains_only_credentials_and_trust_record(
        self,
        workspace,
        host_oauth_session,
        oauth_grant_enabled,
        run_id,
        oauth_pack_granted,
    ):
        """AC-002: the minimum needed to authenticate and to skip the
        interactive trust dialog for the one bound workspace -- nothing else."""
        for private_file in ("settings.json", "history.jsonl", ".claude.json"):
            (host_oauth_session / private_file).write_text('{"hostOnly": true}', encoding="utf-8")

        policy = _agent_extension_policy(
            workspace_root=workspace,
            exec_cwd=workspace,
            ai_tool="claude",
            pipeline_id="test-pipeline",
            db_path=oauth_pack_granted,
            run_id=run_id,
        )

        scoped_dir = Path(policy.env["CLAUDE_CONFIG_DIR"])
        assert sorted(p.name for p in scoped_dir.iterdir()) == [
            ".claude.json",
            ".credentials.json",
        ]
        assert "hostOnly" not in (scoped_dir / ".claude.json").read_text(encoding="utf-8")

    def test_the_host_config_directory_never_appears_in_the_policy(
        self,
        workspace,
        host_oauth_session,
        oauth_grant_enabled,
        run_id,
        oauth_pack_granted,
    ):
        policy = _agent_extension_policy(
            workspace_root=workspace,
            exec_cwd=workspace,
            ai_tool="claude",
            pipeline_id="test-pipeline",
            db_path=oauth_pack_granted,
            run_id=run_id,
        )

        rendered = (
            {str(p) for p in policy.writable_paths}
            | {str(p) for p in policy.readable_paths}
            | set(policy.env.values())
        )
        assert str(host_oauth_session) not in rendered
        assert str(host_oauth_session.resolve()) not in rendered

    def test_grant_coexists_with_the_env_var_credential_grant(
        self,
        workspace,
        host_oauth_session,
        oauth_grant_enabled,
        run_id,
        monkeypatch,
        oauth_pack_granted,
    ):
        """AC-003: additive, not a replacement."""
        monkeypatch.setenv("ANTHROPIC_API_KEY", "granted-key")

        policy = _agent_extension_policy(
            workspace_root=workspace,
            exec_cwd=workspace,
            ai_tool="claude",
            pipeline_id="test-pipeline",
            db_path=oauth_pack_granted,
            run_id=run_id,
        )

        assert policy.env["ANTHROPIC_API_KEY"] == "granted-key"
        assert "CLAUDE_CONFIG_DIR" in policy.env

    def test_env_var_grant_is_unaffected_when_the_oauth_grant_cannot_apply(
        self, workspace, oauth_grant_enabled, monkeypatch
    ):
        """AC-003: the new grant type degrades gracefully, never breaking the old one."""
        monkeypatch.setenv("ANTHROPIC_API_KEY", "granted-key")

        # No run_id offered -- the OAuth grant must be silently skipped.
        policy = _agent_extension_policy(
            workspace_root=workspace,
            exec_cwd=workspace,
            ai_tool="claude",
            pipeline_id="test-pipeline",
            run_id="test-run",
        )

        assert policy.env["ANTHROPIC_API_KEY"] == "granted-key"
        _assert_no_oauth_session(policy.env)

    def test_grant_is_skipped_gracefully_when_the_host_file_cannot_be_read(
        self,
        workspace,
        host_oauth_session,
        oauth_grant_enabled,
        run_id,
        oauth_pack_granted,
    ):
        if os.geteuid() == 0:
            pytest.skip("root bypasses file permission checks")

        (host_oauth_session / ".credentials.json").chmod(0o000)
        try:
            policy = _agent_extension_policy(
                workspace_root=workspace,
                exec_cwd=workspace,
                ai_tool="claude",
                pipeline_id="test-pipeline",
                db_path=oauth_pack_granted,
                run_id=run_id,
            )
            _assert_no_oauth_session(policy.env)
        finally:
            (host_oauth_session / ".credentials.json").chmod(0o600)

    @pytest.fixture
    def claude_config_dir_probe(self, tmp_path, monkeypatch) -> None:
        """Put a fake `claude` on PATH that echoes `$CLAUDE_CONFIG_DIR/.credentials.json`.

        Mirrors ``natively_installed_tool``'s PATH-prepending trick so
        ``ai_tool="claude"`` resolves to this probe rather than any real
        install, while still exercising the real grant-gating logic (which
        keys on the literal tool name ``"claude"``).
        """
        launcher_dir = tmp_path / "claude-probe-bin"
        launcher_dir.mkdir()
        probe = launcher_dir / "claude"
        probe.write_text(
            '#!/bin/sh\ncat "$CLAUDE_CONFIG_DIR/.credentials.json"\n',
            encoding="utf-8",
        )
        probe.chmod(0o755)
        monkeypatch.setenv("PATH", f"{launcher_dir}:{os.environ['PATH']}")

    @requires_sandbox
    def test_a_process_inside_the_sandbox_can_read_the_scoped_credential(
        self,
        workspace,
        host_oauth_session,
        oauth_grant_enabled,
        run_id,
        claude_config_dir_probe,
        oauth_pack_granted,
    ):
        """End-to-end proof that the granted CLAUDE_CONFIG_DIR actually
        resolves from inside the namespace, not merely on the policy object."""
        # `_agent_extension_policy` grants the OAuth-session directory's own
        # reachability automatically (see its `_CLAUDE_CONFIG_DIR_ENV_VAR`
        # channel-path splice) once the grant fires, so no caller-supplied
        # `writable_paths` is needed here for that purpose.
        policy = _agent_extension_policy(
            workspace_root=workspace,
            exec_cwd=workspace,
            ai_tool="claude",
            pipeline_id="test-pipeline",
            db_path=oauth_pack_granted,
            run_id=run_id,
        )

        result = sandbox.run_sandboxed(["claude"], policy)

        assert result.returncode == 0
        assert (
            result.stdout.strip()
            == (host_oauth_session / ".credentials.json").read_text(encoding="utf-8").strip()
        )

    @requires_sandbox
    def test_the_hosts_real_config_directory_is_unreachable_inside_the_sandbox(
        self,
        workspace,
        host_oauth_session,
        oauth_grant_enabled,
        run_id,
        oauth_pack_granted,
    ):
        """AC-002: only the scoped copy is reachable -- not the host directory
        it was copied from, even though that directory still exists on disk."""
        policy = _agent_extension_policy(
            workspace_root=workspace,
            exec_cwd=workspace,
            ai_tool="claude",
            pipeline_id="test-pipeline",
            db_path=oauth_pack_granted,
            run_id=run_id,
        )

        result = sandbox.run_sandboxed(
            ["/bin/sh", "-c", f"cat {host_oauth_session / '.credentials.json'}"],
            policy,
        )

        assert result.returncode != 0


class TestTrustRecordSeeding:
    """REQ-SECURITY-007: trust-dialog propagation for the OAuth-session grant.

    A granted execution's scoped Claude Code config copy (:class:`TestOAuthSessionCredentialGrant`)
    carries a trust record for exactly the one workspace it is bound to, so the
    granted `claude` CLI process never treats that workspace as untrusted --
    without this, the CLI silently drops the workspace's own
    `.claude/settings.json` `permissions.allow` entries and cannot resolve
    project slash commands (skills), which is what actually produced the
    "Unknown command" failures this requirement closes.
    """

    @pytest.fixture
    def host_oauth_session(self, tmp_path, monkeypatch) -> Path:
        config_dir = tmp_path / "host-claude-config"
        config_dir.mkdir()
        (config_dir / ".credentials.json").write_text(
            '{"claudeAiOauth": {"accessToken": "fake-oauth-token"}}',
            encoding="utf-8",
        )
        monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(config_dir))
        return config_dir

    @pytest.fixture
    def oauth_grant_enabled(self, monkeypatch) -> None:
        monkeypatch.setenv(SANDBOX_OAUTH_SESSION_ENV_VAR, "granted")

    @pytest.fixture
    def run_id(self):
        """A unique run id, keying the run-scoped OAuth-session directory.

        The grant now shares one directory across every node in a run (see
        runner._oauth_session_run_dir), materialised under the real, fixed
        `_NODE_TMP_ROOT` rather than the test's own `tmp_path` -- the same
        convention `_node_tmp_dir` already uses for its per-node scratch
        directories. A unique id per test keeps tests from colliding with
        each other, and the fixture cleans its own directory up afterward
        so no test leaves credential copies behind.
        """
        generated = f"test-oauth-session-{uuid.uuid4()}"
        try:
            yield generated
        finally:
            cleanup_run_home_dirs(generated)

    @pytest.fixture
    def pack_grant_db(self, tmp_path) -> Path:
        db_path = tmp_path / "pack-grant-state.db"
        conn = sqlite3.connect(str(db_path))
        try:
            conn.execute("CREATE TABLE pipelines (id TEXT PRIMARY KEY, pack TEXT)")
            conn.execute(
                "CREATE TABLE pack_capability_grants ("
                "pack TEXT NOT NULL DEFAULT '', capability TEXT NOT NULL, "
                "granted_at TEXT NOT NULL, PRIMARY KEY (pack, capability))"
            )
            conn.commit()
        finally:
            conn.close()
        return db_path

    @pytest.fixture
    def oauth_pack_granted(self, pack_grant_db) -> Path:
        conn = sqlite3.connect(str(pack_grant_db))
        try:
            conn.execute(
                "INSERT INTO pack_capability_grants (pack, capability, granted_at) "
                "VALUES ('', 'oauth_session', '2026-01-01T00:00:00Z')"
            )
            conn.commit()
        finally:
            conn.close()
        return pack_grant_db

    def _read_trust_record(self, policy) -> dict:
        scoped_dir = Path(policy.env["CLAUDE_CONFIG_DIR"])
        return json.loads((scoped_dir / _CLAUDE_TRUST_CONFIG_FILENAME).read_text(encoding="utf-8"))

    def test_claude_trust_record_shape(self, workspace):
        """Unit-level: the record's own construction, independent of the grant
        plumbing around it -- exactly one project key, exactly one flag."""
        record = _claude_trust_record(workspace)

        assert record == {
            _CLAUDE_TRUST_PROJECTS_KEY: {
                str(workspace.resolve()): {_CLAUDE_TRUST_ACCEPTED_KEY: True}
            }
        }

    def test_grant_seeds_a_trust_record_for_the_bound_workspace(
        self,
        workspace,
        host_oauth_session,
        oauth_grant_enabled,
        run_id,
        oauth_pack_granted,
    ):
        """AC-001: the scoped config copy already carries a trust record for
        the bound workspace, with no interactive trust-dialog step involved."""
        policy = _agent_extension_policy(
            workspace_root=workspace,
            exec_cwd=workspace,
            ai_tool="claude",
            pipeline_id="test-pipeline",
            db_path=oauth_pack_granted,
            run_id=run_id,
        )

        record = self._read_trust_record(policy)
        assert (
            record[_CLAUDE_TRUST_PROJECTS_KEY][str(workspace.resolve())][_CLAUDE_TRUST_ACCEPTED_KEY]
            is True
        )

    def test_trust_record_is_keyed_on_exec_cwd_not_workspace_root(
        self,
        workspace,
        host_oauth_session,
        oauth_grant_enabled,
        run_id,
        oauth_pack_granted,
        tmp_path,
    ):
        """bug-001 regression: a caller that supplies its own invocation
        worktree via ``exec_root`` (``execute_agent_node``'s own parameter)
        makes ``exec_cwd`` diverge from ``workspace_root`` -- the sandboxed
        CLI's real cwd is bound to ``exec_cwd`` via ``--chdir``
        (`SandboxPolicy.for_execution`), never to ``workspace_root``. The
        trust record must be keyed on ``exec_cwd``, or the CLI's own
        trust-record lookup against its real cwd misses the seeded entry and
        falls back to untrusted -- reproducing the exact "Unknown command"
        failure this requirement exists to close."""
        exec_root = tmp_path / "invocation-worktree"
        exec_root.mkdir()

        policy = _agent_extension_policy(
            workspace_root=workspace,
            exec_cwd=exec_root,
            ai_tool="claude",
            pipeline_id="test-pipeline",
            db_path=oauth_pack_granted,
            run_id=run_id,
        )

        record = self._read_trust_record(policy)
        assert list(record[_CLAUDE_TRUST_PROJECTS_KEY].keys()) == [str(exec_root.resolve())]
        assert str(workspace.resolve()) not in record[_CLAUDE_TRUST_PROJECTS_KEY]

    def test_trust_record_is_scoped_to_exactly_the_bound_workspace(
        self,
        workspace,
        host_oauth_session,
        oauth_grant_enabled,
        run_id,
        oauth_pack_granted,
    ):
        """AC-002: exactly one project entry -- never the host's full trust
        state for any other workspace, even though the host config directory
        this test's own machine reads from may hold many."""
        policy = _agent_extension_policy(
            workspace_root=workspace,
            exec_cwd=workspace,
            ai_tool="claude",
            pipeline_id="test-pipeline",
            db_path=oauth_pack_granted,
            run_id=run_id,
        )

        record = self._read_trust_record(policy)
        assert list(record[_CLAUDE_TRUST_PROJECTS_KEY].keys()) == [str(workspace.resolve())]
        # Nothing beyond the one accepted-trust flag rides along with it.
        assert record[_CLAUDE_TRUST_PROJECTS_KEY][str(workspace.resolve())] == {
            _CLAUDE_TRUST_ACCEPTED_KEY: True
        }

    def test_no_trust_record_when_the_oauth_grant_does_not_apply(
        self, workspace, oauth_grant_enabled, run_id
    ):
        """AC-003: a claude agent node without the OAuth-session grant is
        unaffected -- no scoped config directory, and therefore no trust
        record, is ever materialised."""
        # No host_oauth_session fixture and no pack grant: the OAuth-session
        # grant itself cannot apply, so nothing under the run's OAuth-session
        # directory is written.
        policy = _agent_extension_policy(
            workspace_root=workspace,
            exec_cwd=workspace,
            ai_tool="claude",
            pipeline_id="test-pipeline",
            run_id=run_id,
        )

        _assert_no_oauth_session(policy.env)
        assert not (_NODE_TMP_ROOT / run_id / "claude-oauth-session").exists()

    def test_grant_overrides_home_away_from_the_workspace_root(
        self,
        workspace,
        host_oauth_session,
        oauth_grant_enabled,
        run_id,
        oauth_pack_granted,
    ):
        """Confirmed empirically against the real CLI (not derivable from the
        trust-record schema alone): it never honours a seeded trust record
        when its cwd is identical to HOME -- `cwd == HOME` is treated as a
        standing "this is somebody's home directory" guard that overrides
        `projects[...].hasTrustDialogAccepted` outright. The sandbox's own
        baseline HOME is `workspace_root` (`SandboxPolicy.sandbox_env`),
        which is exactly this execution's cwd, so the grant must override
        HOME to something else or the trust record above is silently
        defeated. See `test_a_process_inside_the_sandbox_reads_itself_as_trusted`
        for the end-to-end proof of the guard itself."""
        policy = _agent_extension_policy(
            workspace_root=workspace,
            exec_cwd=workspace,
            ai_tool="claude",
            pipeline_id="test-pipeline",
            db_path=oauth_pack_granted,
            run_id=run_id,
        )

        assert "HOME" in policy.env
        assert policy.env["HOME"] == policy.env["CLAUDE_CONFIG_DIR"]
        assert policy.env["HOME"] != str(workspace.resolve())

    @pytest.fixture
    def trust_probe(self, tmp_path, monkeypatch) -> None:
        """A fake `claude` on PATH that reads back the trust flag for its own
        cwd from `$CLAUDE_CONFIG_DIR/.claude.json`, mirroring the exact check
        the real CLI performs before it will honour a project's
        `.claude/settings.json` `permissions.allow` entries or resolve its
        slash commands (skills) -- the mechanism behind the "Unknown command"
        failure this requirement closes. Echoes `TRUSTED` or `UNTRUSTED`.

        Reproduces the real CLI's behaviour as confirmed by direct,
        interactive probing of the actual `claude` binary (not merely
        inferred from the trust-record schema): a seeded
        `hasTrustDialogAccepted: true` entry for the exact cwd is honoured
        UNLESS `HOME` is also equal to that same cwd, in which case the CLI
        falls back to untrusted regardless of the record's content. Both
        branches matter here -- a probe that only checked the JSON record
        would stay green even if the engine regressed the HOME override this
        requirement adds, silently reintroducing the "Unknown command" bug.
        """
        launcher_dir = tmp_path / "claude-probe-bin"
        launcher_dir.mkdir()
        probe = launcher_dir / "claude"
        probe.write_text(
            "#!/usr/bin/env python3\n"
            "import json, os\n"
            "cwd = os.getcwd()\n"
            "cfg = json.load(open(os.path.join(os.environ['CLAUDE_CONFIG_DIR'], '.claude.json')))\n"
            "accepted = cfg.get('projects', {}).get(cwd, {}).get('hasTrustDialogAccepted') is True\n"
            "home_guard_trips = os.environ.get('HOME') == cwd\n"
            "trusted = accepted and not home_guard_trips\n"
            "print('TRUSTED' if trusted else 'UNTRUSTED')\n",
            encoding="utf-8",
        )
        probe.chmod(0o755)
        monkeypatch.setenv("PATH", f"{launcher_dir}:{os.environ['PATH']}")

    @requires_sandbox
    def test_a_process_inside_the_sandbox_reads_itself_as_trusted(
        self,
        workspace,
        host_oauth_session,
        oauth_grant_enabled,
        run_id,
        trust_probe,
        oauth_pack_granted,
    ):
        """AC-004 (end-to-end): exercises the real code path a granted
        execution runs -- the scoped `CLAUDE_CONFIG_DIR` is materialised,
        bound into the sandbox, `HOME` is overridden away from the
        workspace, and a process running with that env reads its own
        project entry as trusted, the same check the real `claude` CLI
        performs before honouring `.claude/settings.json`
        `permissions.allow` entries or resolving project slash commands."""
        policy = _agent_extension_policy(
            workspace_root=workspace,
            exec_cwd=workspace,
            ai_tool="claude",
            pipeline_id="test-pipeline",
            db_path=oauth_pack_granted,
            run_id=run_id,
        )

        result = sandbox.run_sandboxed(["claude"], policy)

        assert result.returncode == 0
        assert result.stdout.strip() == "TRUSTED"

    @requires_sandbox
    def test_a_process_inside_the_sandbox_reads_itself_as_trusted_with_a_distinct_exec_root(
        self,
        workspace,
        host_oauth_session,
        oauth_grant_enabled,
        run_id,
        trust_probe,
        oauth_pack_granted,
        tmp_path,
    ):
        """bug-001 regression, end-to-end: with ``exec_cwd`` distinct from
        ``workspace_root`` (mirroring a caller-supplied ``exec_root``), the
        real sandboxed process still lands on the trust record's key --
        proving the fix threads ``exec_cwd`` all the way through to the
        record actually written to disk, not merely to a unit-level
        assertion on the dict shape."""
        exec_root = tmp_path / "invocation-worktree"
        exec_root.mkdir()
        policy = _agent_extension_policy(
            workspace_root=workspace,
            exec_cwd=exec_root,
            ai_tool="claude",
            pipeline_id="test-pipeline",
            db_path=oauth_pack_granted,
            run_id=run_id,
        )

        result = sandbox.run_sandboxed(["claude"], policy)

        assert result.returncode == 0
        assert result.stdout.strip() == "TRUSTED"


class TestPerPackOAuthSessionGate:
    """REQ-SECURITY-004: the OAuth-session grant is narrowed per pack.

    A second, deny-by-default gate ANDed with the pre-existing
    ``ARTALIZED_SANDBOX_OAUTH_SESSION`` engine-process kill switch
    (:class:`TestOAuthSessionCredentialGrant`): a claude agent node's
    executing pack must *also* hold its own ``oauth_session`` sandbox-capability
    grant, read straight off the shared state db with a raw ``sqlite3``
    connection (the pipeline engine never imports ``artalized_server``).
    """

    @pytest.fixture
    def host_oauth_session(self, tmp_path, monkeypatch) -> Path:
        config_dir = tmp_path / "host-claude-config"
        config_dir.mkdir()
        (config_dir / ".credentials.json").write_text(
            '{"claudeAiOauth": {"accessToken": "fake-oauth-token"}}',
            encoding="utf-8",
        )
        monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(config_dir))
        return config_dir

    @pytest.fixture
    def oauth_grant_enabled(self, monkeypatch) -> None:
        monkeypatch.setenv(SANDBOX_OAUTH_SESSION_ENV_VAR, "granted")

    @pytest.fixture
    def run_id(self):
        """A unique run id, keying the run-scoped OAuth-session directory.

        The grant now shares one directory across every node in a run (see
        runner._oauth_session_run_dir), materialised under the real, fixed
        `_NODE_TMP_ROOT` rather than the test's own `tmp_path` -- the same
        convention `_node_tmp_dir` already uses for its per-node scratch
        directories. A unique id per test keeps tests from colliding with
        each other, and the fixture cleans its own directory up afterward
        so no test leaves credential copies behind.
        """
        generated = f"test-oauth-session-{uuid.uuid4()}"
        try:
            yield generated
        finally:
            cleanup_run_home_dirs(generated)

    def _pack_grant_db(self, tmp_path) -> Path:
        db_path = tmp_path / "pack-grant-state.db"
        conn = sqlite3.connect(str(db_path))
        try:
            conn.execute("CREATE TABLE pipelines (id TEXT PRIMARY KEY, pack TEXT)")
            conn.execute(
                "CREATE TABLE pack_capability_grants ("
                "pack TEXT NOT NULL DEFAULT '', capability TEXT NOT NULL, "
                "granted_at TEXT NOT NULL, PRIMARY KEY (pack, capability))"
            )
            conn.commit()
        finally:
            conn.close()
        return db_path

    def _register_pipeline_pack(self, db_path: Path, pipeline_id: str, pack: str) -> None:
        conn = sqlite3.connect(str(db_path))
        try:
            conn.execute("INSERT INTO pipelines (id, pack) VALUES (?, ?)", (pipeline_id, pack))
            conn.commit()
        finally:
            conn.close()

    def _grant_pack_capability(self, db_path: Path, pack: str, capability: str) -> None:
        conn = sqlite3.connect(str(db_path))
        try:
            conn.execute(
                "INSERT INTO pack_capability_grants (pack, capability, granted_at) "
                "VALUES (?, ?, '2026-01-01T00:00:00Z')",
                (pack, capability),
            )
            conn.commit()
        finally:
            conn.close()

    def _registered_run_db(
        self, tmp_path, workspace, run_id, pack, parent_run_id=None, child_run_id=None
    ) -> Path:
        """Real-shaped db: registered row id differs from the YAML id."""
        db_path = tmp_path / "registered-run-state.db"
        conn = sqlite3.connect(str(db_path))
        try:
            conn.execute(
                "CREATE TABLE pipelines (id TEXT PRIMARY KEY, pack TEXT, workspace_path TEXT)"
            )
            conn.execute(
                "CREATE TABLE runs (id TEXT PRIMARY KEY, pipeline_id TEXT, parent_run_id TEXT)"
            )
            conn.execute(
                "CREATE TABLE pack_capability_grants ("
                "pack TEXT NOT NULL DEFAULT '', capability TEXT NOT NULL, "
                "granted_at TEXT NOT NULL, PRIMARY KEY (pack, capability))"
            )
            conn.execute(
                "INSERT INTO pipelines VALUES (?, ?, ?)",
                ("acme/tools/registered-row", pack, str(workspace.resolve())),
            )
            if run_id is not None:
                conn.execute(
                    "INSERT INTO runs VALUES (?, ?, ?)",
                    (run_id, "acme/tools/registered-row", None),
                )
            conn.commit()
        finally:
            conn.close()
        return db_path

    def _env_after_policy(self, workspace, db_path, run_id):
        return _agent_extension_policy(
            workspace_root=workspace,
            exec_cwd=workspace,
            ai_tool="claude",
            pipeline_id="yaml-literal-id",
            db_path=db_path,
            run_id=run_id,
        ).env

    def test_registered_row_pack_grant_is_honored_despite_yaml_id_mismatch(
        self, workspace, host_oauth_session, oauth_grant_enabled, run_id, tmp_path
    ):
        """REQ-SECURITY-008 AC-001."""
        db_path = self._registered_run_db(tmp_path, workspace, run_id, "acme/tools")
        self._grant_pack_capability(db_path, "acme/tools", "oauth_session")
        assert "CLAUDE_CONFIG_DIR" in self._env_after_policy(workspace, db_path, run_id)

    def test_registered_row_different_pack_or_no_grant_is_denied(
        self, workspace, host_oauth_session, oauth_grant_enabled, run_id, tmp_path
    ):
        """REQ-SECURITY-008 AC-002."""
        db_path = self._registered_run_db(tmp_path, workspace, run_id, "acme/tools")
        _assert_no_oauth_session(self._env_after_policy(workspace, db_path, run_id))
        self._grant_pack_capability(db_path, "acme/other", "oauth_session")
        _assert_no_oauth_session(self._env_after_policy(workspace, db_path, run_id))

    def test_registered_row_unqualified_grant_is_honored(
        self, workspace, host_oauth_session, oauth_grant_enabled, run_id, tmp_path
    ):
        db_path = self._registered_run_db(tmp_path, workspace, run_id, "acme/tools")
        self._grant_pack_capability(db_path, "", "oauth_session")
        assert "CLAUDE_CONFIG_DIR" in self._env_after_policy(workspace, db_path, run_id)

    def test_detached_run_honors_only_an_unqualified_grant(
        self, workspace, host_oauth_session, oauth_grant_enabled, run_id, tmp_path
    ):
        """No runs row for the run id: no pack provenance."""
        db_path = self._registered_run_db(tmp_path, workspace, None, "acme/tools")
        self._grant_pack_capability(db_path, "acme/tools", "oauth_session")
        _assert_no_oauth_session(self._env_after_policy(workspace, db_path, run_id))
        self._grant_pack_capability(db_path, "", "oauth_session")
        assert "CLAUDE_CONFIG_DIR" in self._env_after_policy(workspace, db_path, run_id)

    def test_nested_run_uses_top_level_runs_registered_pack(
        self, workspace, host_oauth_session, oauth_grant_enabled, run_id, tmp_path
    ):
        top_run_id = f"{run_id}-top"
        db_path = self._registered_run_db(tmp_path, workspace, top_run_id, "acme/tools")
        conn = sqlite3.connect(str(db_path))
        try:
            conn.execute(
                "INSERT INTO runs VALUES (?, ?, ?)",
                (run_id, "acme/tools/sub-pipeline", top_run_id),
            )
            conn.commit()
        finally:
            conn.close()
        self._grant_pack_capability(db_path, "acme/tools", "oauth_session")
        assert "CLAUDE_CONFIG_DIR" in self._env_after_policy(workspace, db_path, run_id)

    def test_kill_switch_off_denies_despite_matching_registered_grant(
        self, workspace, host_oauth_session, run_id, tmp_path, monkeypatch
    ):
        monkeypatch.setenv(SANDBOX_OAUTH_SESSION_ENV_VAR, "denied")
        db_path = self._registered_run_db(tmp_path, workspace, run_id, "acme/tools")
        self._grant_pack_capability(db_path, "acme/tools", "oauth_session")
        _assert_no_oauth_session(self._env_after_policy(workspace, db_path, run_id))

    def test_a_pipeline_from_an_ungranted_pack_is_denied(
        self, workspace, host_oauth_session, oauth_grant_enabled, run_id, tmp_path
    ):
        """AC-001/AC-002: deny-by-default -- a pack granted nothing gets nothing."""
        db_path = self._pack_grant_db(tmp_path)
        self._register_pipeline_pack(db_path, "p-1", "acme/tools")
        # No grant at all -- neither for "acme/tools" nor unqualified.

        policy = _agent_extension_policy(
            workspace_root=workspace,
            exec_cwd=workspace,
            ai_tool="claude",
            pipeline_id="p-1",
            db_path=db_path,
            run_id=run_id,
        )

        _assert_no_oauth_session(policy.env)

    def test_a_pipeline_from_the_granted_pack_is_admitted(
        self, workspace, host_oauth_session, oauth_grant_enabled, run_id, tmp_path
    ):
        """AC-001: a node contributed by a granted pack receives the grant."""
        db_path = self._pack_grant_db(tmp_path)
        self._register_pipeline_pack(db_path, "p-1", "acme/tools")
        self._grant_pack_capability(db_path, "acme/tools", "oauth_session")

        policy = _agent_extension_policy(
            workspace_root=workspace,
            exec_cwd=workspace,
            ai_tool="claude",
            pipeline_id="p-1",
            db_path=db_path,
            run_id=run_id,
        )

        assert "CLAUDE_CONFIG_DIR" in policy.env

    def test_granting_one_pack_never_extends_to_another(
        self, workspace, host_oauth_session, oauth_grant_enabled, run_id, tmp_path
    ):
        """AC-002: granting pack A never implicitly extends to pack B."""
        db_path = self._pack_grant_db(tmp_path)
        self._register_pipeline_pack(db_path, "p-granted", "acme/tools")
        self._register_pipeline_pack(db_path, "p-other", "acme/other")
        self._grant_pack_capability(db_path, "acme/tools", "oauth_session")

        granted_policy = _agent_extension_policy(
            workspace_root=workspace,
            exec_cwd=workspace,
            ai_tool="claude",
            pipeline_id="p-granted",
            db_path=db_path,
            run_id=run_id,
        )
        other_policy = _agent_extension_policy(
            workspace_root=workspace,
            exec_cwd=workspace,
            ai_tool="claude",
            pipeline_id="p-other",
            db_path=db_path,
            run_id=run_id,
        )

        assert "CLAUDE_CONFIG_DIR" in granted_policy.env
        _assert_no_oauth_session(other_policy.env)

    def test_a_pack_grant_alone_is_enough(self, workspace, host_oauth_session, run_id, tmp_path):
        """One approval: with the engine-process setting left out, the grant decides."""
        db_path = self._registered_run_db(tmp_path, workspace, run_id, "acme/tools")
        _assert_no_oauth_session(self._env_after_policy(workspace, db_path, run_id))

        self._grant_pack_capability(db_path, "acme/tools", "oauth_session")
        env = self._env_after_policy(workspace, db_path, run_id)
        assert (Path(env["CLAUDE_CONFIG_DIR"]) / ".credentials.json").exists()

    def test_engine_process_kill_switch_overrides_a_granted_pack(
        self, workspace, host_oauth_session, run_id, tmp_path, monkeypatch
    ):
        """AC-003: the kill switch stays authoritative above any per-pack grant."""
        monkeypatch.setenv(SANDBOX_OAUTH_SESSION_ENV_VAR, "denied")
        db_path = self._pack_grant_db(tmp_path)
        self._register_pipeline_pack(db_path, "p-1", "acme/tools")
        self._grant_pack_capability(db_path, "acme/tools", "oauth_session")

        policy = _agent_extension_policy(
            workspace_root=workspace,
            exec_cwd=workspace,
            ai_tool="claude",
            pipeline_id="p-1",
            db_path=db_path,
            run_id=run_id,
        )

        _assert_no_oauth_session(policy.env)

    def test_unqualified_grant_covers_a_no_pack_pipeline(
        self, workspace, host_oauth_session, oauth_grant_enabled, run_id, tmp_path
    ):
        """A workspace-local pipeline (no pack row at all) is covered only by
        an unqualified grant -- never implicitly exempted, never implicitly
        denied either."""
        db_path = self._pack_grant_db(tmp_path)
        # "p-local" is never inserted into `pipelines` at all, mirroring an
        # unregistered/workspace-local pipeline the raw lookup cannot resolve.
        self._grant_pack_capability(db_path, "", "oauth_session")

        policy = _agent_extension_policy(
            workspace_root=workspace,
            exec_cwd=workspace,
            ai_tool="claude",
            pipeline_id="p-local",
            db_path=db_path,
            run_id=run_id,
        )

        assert "CLAUDE_CONFIG_DIR" in policy.env

    def test_a_named_pack_grant_does_not_cover_a_no_pack_pipeline(
        self, workspace, host_oauth_session, oauth_grant_enabled, run_id, tmp_path
    ):
        db_path = self._pack_grant_db(tmp_path)
        self._grant_pack_capability(db_path, "acme/tools", "oauth_session")

        policy = _agent_extension_policy(
            workspace_root=workspace,
            exec_cwd=workspace,
            ai_tool="claude",
            pipeline_id="p-local",
            db_path=db_path,
            run_id=run_id,
        )

        _assert_no_oauth_session(policy.env)

    def test_db_path_none_is_denied_even_with_the_kill_switch_granted(
        self, workspace, host_oauth_session, oauth_grant_enabled, run_id
    ):
        """Resolved gap default: no persisted state db reads as no pack grant."""
        policy = _agent_extension_policy(
            workspace_root=workspace,
            exec_cwd=workspace,
            ai_tool="claude",
            pipeline_id="p-1",
            db_path=None,
            run_id=run_id,
        )

        _assert_no_oauth_session(policy.env)

    def test_a_malformed_state_db_denies_rather_than_raising(
        self, workspace, host_oauth_session, oauth_grant_enabled, run_id, tmp_path
    ):
        """A transient/corrupt read must never be read as 'granted' (fail-closed)."""
        bogus_db = tmp_path / "not-a-real-db.db"
        bogus_db.write_text("not sqlite", encoding="utf-8")

        policy = _agent_extension_policy(
            workspace_root=workspace,
            exec_cwd=workspace,
            ai_tool="claude",
            pipeline_id="p-1",
            db_path=bogus_db,
            run_id=run_id,
        )

        _assert_no_oauth_session(policy.env)


class TestGitSigningGrant:
    """REQ-SECURITY-011: the ``git_signing`` pack grant on script and agent nodes.

    Every key and agent here is throwaway, and the operator's git configuration
    is isolated so the host's real signing setup is never read.
    """

    _PACK = "acme/tools"
    _PIPELINE_ID = "acme/tools/signing-probe"
    _GRANT_COMMAND = "artalized pack grant --capability git_signing --pack"
    # Never used to sign: the refusal shim fails before any key is read.
    _PUBLIC_KEY_LITERAL = (
        "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIOMqqnkVzrm0SdG6UOoqKLsabgH5C9okWi0dh2l9GKJl"
    )

    @pytest.fixture(autouse=True)
    def isolated_host_git(self, tmp_path, monkeypatch):
        home = tmp_path / "home"
        home.mkdir()
        global_config = tmp_path / "global-gitconfig"
        global_config.write_text("[user]\n\tname = Test\n\temail = test@example.com\n")
        monkeypatch.setenv("HOME", str(home))
        monkeypatch.setenv("GIT_CONFIG_GLOBAL", str(global_config))
        monkeypatch.setenv("GIT_CONFIG_NOSYSTEM", "1")
        for name in ("GIT_CONFIG_COUNT", "SSH_AUTH_SOCK", "GNUPGHOME"):
            monkeypatch.delenv(name, raising=False)
        return home

    @pytest.fixture
    def ssh_agent(self, tmp_path, monkeypatch) -> Path:
        if not (shutil.which("ssh-agent") and shutil.which("ssh-keygen")):
            pytest.skip("ssh-agent is not available")
        socket_path = tmp_path / "agent.sock"
        started = subprocess.run(
            ["ssh-agent", "-s", "-a", str(socket_path)],
            capture_output=True,
            text=True,
            check=True,
        )
        agent_pid = started.stdout.split("SSH_AGENT_PID=")[1].split(";")[0]
        monkeypatch.setenv("SSH_AUTH_SOCK", str(socket_path))
        try:
            yield socket_path
        finally:
            os.kill(int(agent_pid), 15)

    @pytest.fixture
    def ssh_signing_setup(self, tmp_path, isolated_host_git, ssh_agent) -> tuple[Path, str, str]:
        """Return (agent socket, public key line, private key text) for an SSH-signing host."""
        key_path = tmp_path / "id_signing"
        subprocess.run(
            ["ssh-keygen", "-q", "-t", "ed25519", "-N", "", "-f", str(key_path)], check=True
        )
        public_line = (tmp_path / "id_signing.pub").read_text().strip()
        subprocess.run(["ssh-add", str(key_path)], check=True, capture_output=True)
        global_config = tmp_path / "global-gitconfig"
        global_config.write_text(
            global_config.read_text()
            + f"[gpg]\n\tformat = ssh\n[user]\n\tsigningkey = {key_path}\n"
        )
        return ssh_agent, public_line, key_path.read_text()

    @pytest.fixture
    def gpg_signing_setup(self, tmp_path, isolated_host_git, monkeypatch) -> Path:
        if not shutil.which("gpg") or not shutil.which("gpgconf"):
            pytest.skip("gpg is not available")
        gnupg_home = Path("/tmp") / f"gt-{uuid.uuid4().hex[:8]}"
        gnupg_home.mkdir(mode=0o700)
        monkeypatch.setenv("GNUPGHOME", str(gnupg_home))
        generated = subprocess.run(
            [
                "gpg",
                "--batch",
                "--pinentry-mode",
                "loopback",
                "--passphrase",
                "",
                "--quick-generate-key",
                "Test <test@example.com>",
                "default",
                "default",
                "never",
            ],
            capture_output=True,
        )
        if generated.returncode != 0:
            shutil.rmtree(gnupg_home, ignore_errors=True)
            pytest.skip("gpg key generation is not possible on this host")
        try:
            yield gnupg_home
        finally:
            subprocess.run(["gpgconf", "--kill", "gpg-agent"], capture_output=True)
            shutil.rmtree(gnupg_home, ignore_errors=True)

    def _database(self, tmp_path, *, pack: str = _PACK, grant_pack: str | None = _PACK) -> Path:
        helpers = TestPerPackOAuthSessionGate()
        db_path = helpers._pack_grant_db(tmp_path)
        helpers._register_pipeline_pack(db_path, self._PIPELINE_ID, pack)
        if grant_pack is not None:
            helpers._grant_pack_capability(db_path, grant_pack, "git_signing")
        return db_path

    def _script_policy(self, workspace, db_path, pipeline_id: str | None = None) -> SandboxPolicy:
        """Run a script node with `_stream_script` captured and return its policy."""
        captured: list[SandboxPolicy] = []

        async def capture(script, policy, *args, **kwargs):
            captured.append(policy)
            return 0, "", ""

        with patch.object(runner, "_stream_script", capture):
            execute_script_node(
                _script_node("true"),
                workspace,
                db_path=db_path,
                pipeline_id=pipeline_id or self._PIPELINE_ID,
            )
        return captured[0]

    def _agent_policy(self, workspace, db_path, request) -> SandboxPolicy:
        resources = contextlib.ExitStack()
        request.addfinalizer(resources.close)
        return _agent_extension_policy(
            workspace_root=workspace,
            exec_cwd=workspace,
            ai_tool="claude",
            pipeline_id=self._PIPELINE_ID,
            db_path=db_path,
            run_id=f"test-signing-agent-{uuid.uuid4()}",
            git_signing_resources=resources,
        )

    def _argv(self, policy: SandboxPolicy) -> list[str]:
        return sandbox.build_sandbox_argv(policy, ["/bin/true"], executable="/usr/bin/bwrap")

    def _socket_binds(self, argv: list[str]) -> list[tuple[str, str]]:
        return [
            (argv[position + 1], argv[position + 2])
            for position, token in enumerate(argv)
            if token == "--ro-bind" and Path(argv[position + 1]).is_socket()
        ]

    def _assert_no_key_directory_or_secret(self, argv: list[str], home: Path, secret: str = ""):
        for token in argv:
            assert token not in (str(home / ".ssh"), str(home / ".gnupg"))
            assert not token.startswith((str(home / ".ssh") + "/", str(home / ".gnupg") + "/"))
            if secret:
                assert "BEGIN OPENSSH PRIVATE KEY" not in token
                assert secret.strip().splitlines()[1] not in token

    def test_granted_ssh_script_node_binds_one_socket_and_conveys_only_the_public_key(
        self, workspace, tmp_path, ssh_signing_setup, isolated_host_git
    ):
        socket_path, public_line, private_text = ssh_signing_setup
        db_path = self._database(tmp_path)

        policy = self._script_policy(workspace, db_path)
        argv = self._argv(policy)

        assert self._socket_binds(argv) == [(str(socket_path), str(socket_path))]
        assert policy.env["SSH_AUTH_SOCK"] == str(socket_path)
        assert policy.env["GIT_CONFIG_COUNT"] == "2"
        conveyed_config = {
            policy.env[f"GIT_CONFIG_KEY_{index}"]: policy.env[f"GIT_CONFIG_VALUE_{index}"]
            for index in range(2)
        }
        assert conveyed_config == {
            "gpg.format": "ssh",
            "user.signingkey": f"key::{public_line}",
        }
        assert "artalized-signing-refused" not in policy.executables
        self._assert_no_key_directory_or_secret(argv, isolated_host_git, private_text)
        assert all(private_text.splitlines()[1] not in value for value in policy.env.values())

    def test_granted_ssh_agent_node_gets_the_same_conveyance(
        self, workspace, tmp_path, ssh_signing_setup, isolated_host_git, request
    ):
        socket_path, public_line, private_text = ssh_signing_setup
        db_path = self._database(tmp_path)

        policy = self._agent_policy(workspace, db_path, request)
        argv = self._argv(policy)

        assert self._socket_binds(argv) == [(str(socket_path), str(socket_path))]
        assert f"key::{public_line}" in policy.env.values()
        assert "artalized-signing-refused" not in policy.executables
        self._assert_no_key_directory_or_secret(argv, isolated_host_git, private_text)

    def test_granted_gpg_script_node_binds_one_socket_and_a_public_only_gnupg_home(
        self, workspace, tmp_path, gpg_signing_setup, isolated_host_git
    ):
        db_path = self._database(tmp_path)

        policy = self._script_policy(workspace, db_path)
        argv = self._argv(policy)

        sockets = self._socket_binds(argv)
        assert len(sockets) == 1
        assert sockets[0][1] == str(Path(policy.env["GNUPGHOME"]) / "S.gpg-agent")
        assert policy.env["GNUPGHOME"].startswith(f"{runner.run_scratch_root()}/")
        self._assert_no_key_directory_or_secret(argv, isolated_host_git)
        assert str(gpg_signing_setup) not in " ".join(argv)

    def test_granted_gpg_agent_node_binds_one_socket(
        self, workspace, tmp_path, gpg_signing_setup, isolated_host_git, request
    ):
        db_path = self._database(tmp_path)

        policy = self._agent_policy(workspace, db_path, request)
        argv = self._argv(policy)

        assert len(self._socket_binds(argv)) == 1
        assert "GNUPGHOME" in policy.env
        self._assert_no_key_directory_or_secret(argv, isolated_host_git)

    @pytest.mark.parametrize(
        ("pack", "grant_pack"),
        [(_PACK, None), (_PACK, "acme/other")],
        ids=["no-grant", "granted-to-another-pack"],
    )
    def test_ungranted_script_and_agent_nodes_get_the_shim_and_no_socket(
        self, workspace, tmp_path, ssh_signing_setup, pack, grant_pack, request
    ):
        db_path = self._database(tmp_path, pack=pack, grant_pack=grant_pack)

        for policy in (
            self._script_policy(workspace, db_path),
            self._agent_policy(workspace, db_path, request),
        ):
            assert self._socket_binds(self._argv(policy)) == []
            assert "SSH_AUTH_SOCK" not in policy.env
            assert "artalized-signing-refused" in policy.executables
            assert policy.env["GIT_CONFIG_COUNT"] == "3"

    def _init_signed_repository(self, workspace: Path) -> None:
        for arguments in (
            ["init", "-q"],
            ["config", "commit.gpgsign", "true"],
            ["config", "gpg.format", "ssh"],
            ["config", "user.signingkey", f"key::{self._PUBLIC_KEY_LITERAL}"],
            ["commit", "-q", "--allow-empty", "--no-gpg-sign", "-m", "base"],
        ):
            subprocess.run(["git", "-C", str(workspace), *arguments], check=True)

    def _commit_count(self, workspace: Path) -> int:
        counted = subprocess.run(
            ["git", "-C", str(workspace), "rev-list", "--count", "HEAD"],
            check=True,
            capture_output=True,
            text=True,
        )
        return int(counted.stdout.strip())

    def _unsandboxed_commit(self, workspace: Path, db_path: Path) -> str:
        """Run a real signed ``git commit`` in a script node and return its output."""
        script = "git commit --allow-empty -m probe 2>&1; echo exit=$?"
        return execute_script_node(
            _script_node(script),
            workspace,
            db_path=db_path,
            pipeline_id=self._PIPELINE_ID,
            run_id=f"test-unsandboxed-signing-{uuid.uuid4()}",
        )

    def test_unsandboxed_ungranted_commit_names_the_pack_and_the_grant_command(
        self, workspace, tmp_path, monkeypatch
    ):
        monkeypatch.setenv(SANDBOX_MODE_ENV_VAR, SANDBOX_MODE_DISABLED)
        db_path = self._database(tmp_path, grant_pack=None)
        self._init_signed_repository(workspace)

        output = self._unsandboxed_commit(workspace, db_path)

        assert f"{self._GRANT_COMMAND} {self._PACK}" in output
        assert self._PACK in output
        assert "No such file or directory" not in output

    def test_unsandboxed_ungranted_commit_still_fails_and_creates_no_commit(
        self, workspace, tmp_path, monkeypatch
    ):
        monkeypatch.setenv(SANDBOX_MODE_ENV_VAR, SANDBOX_MODE_DISABLED)
        db_path = self._database(tmp_path, grant_pack=None)
        self._init_signed_repository(workspace)
        commits_before = self._commit_count(workspace)

        output = self._unsandboxed_commit(workspace, db_path)

        assert "exit=0" not in output
        assert "exit=128" in output
        assert self._commit_count(workspace) == commits_before

    def test_sandboxed_ungranted_node_names_the_shim_by_its_bare_name(
        self, workspace, tmp_path, monkeypatch
    ):
        monkeypatch.delenv(SANDBOX_MODE_ENV_VAR, raising=False)
        db_path = self._database(tmp_path, grant_pack=None)

        policy = self._script_policy(workspace, db_path)

        configured = {
            policy.env[f"GIT_CONFIG_KEY_{index}"]: policy.env[f"GIT_CONFIG_VALUE_{index}"]
            for index in range(int(policy.env["GIT_CONFIG_COUNT"]))
        }
        assert configured["gpg.program"] == "artalized-signing-refused"
        assert configured["gpg.ssh.program"] == "artalized-signing-refused"
        assert configured["gpg.x509.program"] == "artalized-signing-refused"
        assert "artalized-signing-refused" in policy.executables

    def test_script_node_without_a_pipeline_identity_is_ungranted(
        self, workspace, tmp_path, ssh_signing_setup
    ):
        db_path = self._database(tmp_path, pack="", grant_pack="")
        captured: list[SandboxPolicy] = []

        async def capture(script, policy, *args, **kwargs):
            captured.append(policy)
            return 0, "", ""

        with patch.object(runner, "_stream_script", capture):
            execute_script_node(_script_node("true"), workspace, db_path=db_path)

        assert self._socket_binds(self._argv(captured[0])) == []
        assert "artalized-signing-refused" in captured[0].executables

    def test_logic_call_sites_never_receive_signing(self, workspace, tmp_path, ssh_signing_setup):
        db_path = self._database(tmp_path)

        policy = _agent_extension_policy(
            workspace_root=workspace,
            exec_cwd=workspace,
            ai_tool="claude",
            pipeline_id=self._PIPELINE_ID,
            db_path=db_path,
            run_id="test-run",
        )

        assert self._socket_binds(self._argv(policy)) == []
        assert "artalized-signing-refused" not in policy.executables
        assert "GIT_CONFIG_COUNT" not in policy.env

    def test_signing_scratch_is_removed_after_the_node(self, workspace, tmp_path):
        db_path = self._database(tmp_path, grant_pack=None)
        run_id = f"test-signing-scratch-{uuid.uuid4()}"
        seen: list[Path] = []

        async def capture(script, policy, *args, **kwargs):
            seen.extend((_NODE_TMP_ROOT / run_id).glob("gs-*"))
            return 0, "", ""

        with patch.object(runner, "_stream_script", capture):
            execute_script_node(
                _script_node("true"),
                workspace,
                db_path=db_path,
                pipeline_id=self._PIPELINE_ID,
                run_id=run_id,
            )

        assert len(seen) == 1
        assert not seen[0].exists()

    def test_signing_scratch_is_removed_when_setup_raises_before_the_node_runs(
        self, workspace, tmp_path
    ):
        db_path = self._database(tmp_path)
        run_id = f"test-signing-setup-failure-{uuid.uuid4()}"

        def failing_conveyance(**kwargs):
            raise RuntimeError("conveyance setup failed")

        with patch.object(runner, "_git_signing_conveyance", failing_conveyance):
            # `excinfo` keeps the failed frame alive, so a resource only the
            # garbage collector would release still shows as leaked below.
            with pytest.raises(RuntimeError, match="conveyance setup failed") as excinfo:
                execute_script_node(
                    _script_node("true"),
                    workspace,
                    db_path=db_path,
                    pipeline_id=self._PIPELINE_ID,
                    run_id=run_id,
                )

        run_directory = _NODE_TMP_ROOT / run_id
        assert excinfo.value is not None
        assert not run_directory.exists() or not any(run_directory.iterdir())

    def test_summary_omits_git_signing_when_the_grant_conveyed_nothing(
        self, workspace, tmp_path, isolated_host_git, request
    ):
        db_path = self._database(tmp_path)
        global_config = tmp_path / "global-gitconfig"
        global_config.write_text(global_config.read_text() + "[gpg]\n\tformat = ssh\n")

        self._script_policy(workspace, db_path)
        self._agent_policy(workspace, db_path, request)

        assert (
            granted_capability_summary(NodeType.SCRIPT, workspace, db_path, self._PIPELINE_ID) == ()
        )
        assert granted_capability_summary(
            NodeType.AGENT, workspace, db_path, self._PIPELINE_ID
        ) == ("network",)

    def test_summary_lists_git_signing_when_the_grant_conveyed_the_agent(
        self, workspace, tmp_path, ssh_signing_setup
    ):
        db_path = self._database(tmp_path)

        self._script_policy(workspace, db_path)

        assert granted_capability_summary(
            NodeType.SCRIPT, workspace, db_path, self._PIPELINE_ID
        ) == ("git_signing",)

    @requires_sandbox
    @pytest.mark.parametrize("requested_by", ["config", "flag"])
    def test_ungranted_signing_is_refused_with_the_grant_command(
        self, workspace, tmp_path, requested_by
    ):
        db_path = self._database(tmp_path, grant_pack=None)
        repo = workspace / "repo"
        repo.mkdir()
        subprocess.run(["git", "-C", str(repo), "init", "-q"], check=True)
        subprocess.run(
            ["git", "-C", str(repo), "commit", "-q", "--allow-empty", "-m", "base"],
            check=True,
        )
        before = subprocess.run(
            ["git", "-C", str(repo), "rev-list", "--count", "HEAD"],
            capture_output=True,
            text=True,
            check=True,
        ).stdout
        identity = "-c user.name=t -c user.email=t@e.com"
        if requested_by == "config":
            body = f"git config commit.gpgsign true && git {identity} commit --allow-empty -m x"
        else:
            body = f"git {identity} commit -S --allow-empty -m x"
        node = _script_node(f"cd {repo} && {body}")

        with pytest.raises(NodeExecutionError) as refused:
            execute_script_node(node, workspace, db_path=db_path, pipeline_id=self._PIPELINE_ID)

        message = str(refused.value)
        assert f"{self._GRANT_COMMAND} {self._PACK}" in message
        assert ("commit.gpgsign=true" if requested_by == "config" else "-S") in message
        after = subprocess.run(
            ["git", "-C", str(repo), "rev-list", "--count", "HEAD"],
            capture_output=True,
            text=True,
            check=True,
        ).stdout
        assert after == before

    @requires_sandbox
    def test_granted_signing_keeps_the_network_denied(self, workspace, tmp_path, ssh_signing_setup):
        db_path = self._database(tmp_path)
        policy = self._script_policy(workspace, db_path)
        assert "--unshare-net" in self._argv(policy)

        output = execute_script_node(
            _script_node("getent hosts example.com && echo UP || echo DOWN"),
            workspace,
            db_path=db_path,
            pipeline_id=self._PIPELINE_ID,
        )

        assert "DOWN" in output


class TestNoDirectSpawnPathRemains:
    """The runner retains no means of spawning extension code unconfined.

    Every other test here shows that what the engine *does* dispatch is
    confined. These two show there is no second path left to dispatch it by,
    which is the part a behavioural test cannot reach.
    """

    def test_runner_module_holds_no_process_spawner(self):
        assert not hasattr(runner, "subprocess")

    def test_no_engine_module_spawns_a_process_outside_the_sandbox(self):
        """No module in the package spawns a process except the boundary itself.

        Parsed rather than grepped. A substring scan over one file proves far
        less than it appears to: it is satisfied by ``os.system``, by
        ``os.posix_spawn``, by ``from subprocess import run`` followed by a
        bare ``run(...)``, by any aliased import, and it says nothing at all
        about the other modules in the package. Walking the AST of every
        module catches the call however it is spelled and wherever it is
        added, which is the breadth AC-001 actually claims.
        """
        offenders = _find_spawn_calls_outside_sandbox()

        assert not offenders, (
            "extension code must only ever be spawned through the sandbox "
            "boundary (sandbox.py), but a direct process spawn was found at: "
            + "; ".join(offenders)
        )


class TestNonScriptExecutorsHandOverAConfinedPolicy:
    """Every non-script executor dispatches through the boundary with a real policy.

    ``TestScriptNodeConfinement`` proves confinement behaviourally, but only
    for ``script`` nodes. The agent and executed-logic paths reach the sandbox through the same launcher and are covered here by
    asserting the policy those launchers actually receive -- a fake that
    discards the policy would satisfy the executor while proving nothing about
    what it asked for.
    """

    def _capturing_launcher(self):
        """Return (captured_policies, side_effect) for a successful launch."""
        captured: list[object] = []

        def side_effect(cmd, policy=None, **kwargs):
            captured.append(policy)
            result = MagicMock()
            result.returncode = 0
            result.stdout = "{}"
            result.stderr = ""
            return result

        return captured, side_effect

    def _assert_confined_to(self, policy, workspace: Path) -> None:
        """Assert the launched policy confines the execution to ``workspace``."""
        assert policy is not None, (
            "the executor dispatched without a sandbox policy; the launcher "
            "must never be called with policy=None"
        )
        assert policy.workspace_root == workspace.resolve()
        assert policy.exec_cwd == workspace.resolve()
        # Nothing outside the workspace and the enumerated channels is writable.
        for writable in policy.writable_paths:
            assert not str(writable).startswith(
                str(Path.home() / ".artalized") + "/"
            ) or writable.name.startswith("state.db"), (
                f"{writable} widens the state-database grant beyond the database files"
            )

    def test_logic_node_dispatches_a_workspace_confined_policy(self, workspace, monkeypatch):
        captured, fake_run = self._capturing_launcher()
        node = PipelineNode(
            id="decide",
            type=NodeType.AGENT_ROUTER,
            prompt="pick one",
            additional_context="context for the branch decision",
        )
        config = PipelineConfig(id="p", nodes=[node])

        monkeypatch.setattr(runner, "run_extension", fake_run)
        with contextlib.suppress(NodeExecutionError):
            runner.execute_agent_router_node(
                node=node,
                pipeline_config=config,
                workspace_root=workspace,
                model_mapping={},
                pipeline_id="p",
                branch_keys=["a", "b"],
            )

        assert captured, "logic node never reached the sandbox launcher"
        self._assert_confined_to(captured[0], workspace)

    def test_agent_credential_grant_is_enumerated_not_inherited(self, workspace, monkeypatch):
        """An agent policy injects only the enumerated credentials, nothing else."""
        monkeypatch.setenv("ANTHROPIC_API_KEY", "granted-secret")
        monkeypatch.setenv("UNRELATED_HOST_SECRET", "must-not-leak")

        policy = _agent_extension_policy(
            workspace_root=workspace,
            exec_cwd=workspace,
            ai_tool="claude",
            pipeline_id="test-pipeline",
            db_path=None,
            run_id="test-run",
        )

        assert "UNRELATED_HOST_SECRET" not in policy.env
        assert set(policy.env) <= set(_AGENT_CREDENTIAL_ENV_GRANTS) | {"CLAUDE_CONFIG_DIR", "HOME"}

    def test_an_agent_is_granted_no_part_of_the_state_database(self, workspace, tmp_path):
        """The database holds every project's runs and grants; its tools run on the host."""
        state_dir = tmp_path / "engine-state"
        state_dir.mkdir()
        db_path = state_dir / "state.db"
        db_path.write_text("", encoding="utf-8")

        policy = _agent_extension_policy(
            workspace_root=workspace,
            exec_cwd=workspace,
            ai_tool="claude",
            pipeline_id="test-pipeline",
            db_path=db_path,
            run_id="test-run",
        )

        granted = {*policy.writable_paths, *policy.readable_paths}
        assert not [path for path in granted if path.is_relative_to(state_dir.resolve())]

    def test_absent_state_db_is_not_pre_created_as_orphan_sidecars(self, workspace, tmp_path):
        """bug-014: policy construction must not litter the shared state dir.

        ``~/.artalized`` is a global host directory the execution is not
        scoped to. Building a policy against a database that does not exist
        must leave it exactly as it was -- ``--bind-try`` already tolerates an
        absent source, so there is nothing to pre-create.
        """
        state_dir = tmp_path / "engine-state"
        state_dir.mkdir()

        _agent_extension_policy(
            workspace_root=workspace,
            exec_cwd=workspace,
            ai_tool="claude",
            pipeline_id="test-pipeline",
            db_path=state_dir / "state.db",
            run_id="test-run",
        )

        assert list(state_dir.iterdir()) == [], (
            "constructing a policy against a non-existent state database left "
            "files behind in the shared engine state directory"
        )


class TestAgentPathExcludesHumanWaitTime:
    """bug-013: AC-004's human-wait exclusion must hold without streaming.

    ``streaming`` defaults to off and a headless run has no stream registry;
    every agent invocation still runs through the one stream parser. These tests drive that path
    with a real bounded execution and a real ``hitl_needed`` status, so a
    regression that reinstates a raw elapsed-time deadline fails here.
    """

    def _state_db(self, tmp_path: Path, status: str) -> Path:
        """Return a state DB holding one node run in ``status``."""
        db_path = tmp_path / "state.db"
        IdentityStore(db_path)
        conn = sqlite3.connect(str(db_path))
        try:
            conn.execute(
                "INSERT INTO node_runs "
                "(id, run_id, node_id, status, start_timestamp) "
                "VALUES ('nr-1', 'run-1', 'ask', ?, '2026-01-01T00:00:00Z')",
                (status,),
            )
            conn.execute(
                "CREATE TABLE IF NOT EXISTS hitl_items "
                "(id TEXT PRIMARY KEY, node_run_id TEXT, status TEXT, updated_at TEXT)"
            )
            conn.execute("INSERT INTO hitl_items (id, node_run_id) VALUES ('h-1', 'nr-1')")
            conn.commit()
        finally:
            conn.close()
        return db_path

    @pytest.fixture(autouse=True)
    def _fast_status_poll(self, monkeypatch):
        # The watcher must observe the status well inside the 1s ceiling.
        monkeypatch.setattr(runner, "_HITL_STATUS_POLL_INTERVAL", 0.05)

    def _execute_with_bounded_sleep(self, db_path: Path, workspace: Path):
        """Run an interactive agent node whose CLI sleeps past a 1s ceiling.

        A waiting human answers before the CLI exits, as ``human_input`` only
        returns once answered. The AI tool CLI is replaced by a sleep, but
        everything the fix is about -- the executor's probe, the budget, and the
        kill -- is the real code path: the executor drives the real spawned process through the same
        wall-clock guard that takes the probe it built.
        """
        node = PipelineNode(
            id="ask",
            type=NodeType.AGENT,
            prompt="ask the operator",
            interactive=True,
        )
        config = PipelineConfig(id="p", nodes=[node])

        answer = (
            "import sqlite3, sys; c = sqlite3.connect(sys.argv[1]); "
            "c.execute(\"UPDATE node_runs SET status='running' WHERE status='hitl_needed'\"); "
            "c.commit()"
        )

        async def launch(cmd, policy, *, enforced, stdout=None, stderr=None):
            return await sandbox.spawn_extension(
                ["/bin/sh", "-c", 'sleep 3; "$0" -c "$1" "$2"; echo answered']
                + [sys.executable, answer, str(db_path)],
                policy,
                enforced=False,
                stdout=stdout,
                stderr=stderr,
            )

        real_policy = runner._agent_extension_policy

        def bounded_policy(**kwargs):
            return replace(real_policy(**kwargs), limits=SandboxLimits(wall_clock_seconds=1))

        with (
            patch("artalized_pipeline.runner.spawn_extension", launch),
            patch("artalized_pipeline.runner._agent_extension_policy", bounded_policy),
        ):
            return runner.execute_agent_node(
                node,
                config,
                workspace,
                {},
                "p",
                node_run_id="nr-1",
                run_id="run-1",
                db_path=db_path,
            )

    def test_a_node_parked_on_a_human_is_not_killed_by_the_ceiling(self, workspace, tmp_path):
        db_path = self._state_db(tmp_path, "hitl_needed")

        output, _ = self._execute_with_bounded_sleep(db_path, workspace)

        assert "answered" in output, (
            "an agent execution parked on a human was terminated for time the human owned"
        )

    def test_a_running_node_still_hits_the_ceiling(self, workspace, tmp_path):
        """The exclusion must not become a way to opt out of the ceiling."""
        db_path = self._state_db(tmp_path, "running")

        with pytest.raises(SandboxLimitExceeded) as excinfo:
            self._execute_with_bounded_sleep(db_path, workspace)

        assert excinfo.value.limit == "wall_clock"

    def test_a_debug_paused_node_is_not_killed_by_the_ceiling(self, workspace, tmp_path):
        """REQ-PIPELINE-073 arch-001: a debug pause is exempt like a HITL wait.

        `debug.pause_node` freezes the subprocess with SIGSTOP and leaves the
        node run in `paused` status entirely server-side, with no engine
        cooperation -- unlike `hitl_needed`, nothing here ever posts a
        response back. Without the same wall-clock exemption HITL waits get,
        an operator who takes longer than the node's configured budget to
        call `patch_and_resume` would find the engine's own ceiling has
        SIGKILLed the paused process group out from under the debug session.
        """
        db_path = self._state_db(tmp_path, "paused")

        output, _ = self._execute_with_bounded_sleep(db_path, workspace)

        assert "answered" in output, (
            "an agent execution parked on a debug pause was terminated for time the operator owned"
        )


class TestScriptNodeWallClockExcludesDebugPause:
    """bug-002: the debug-pause wall-clock exemption must also cover scripts.

    ``execute_script_node`` dispatches through ``_stream_script`` (and, for an
    interactive node, ``_run_interactive_script``) -- a different code path
    from the agent executors ``TestAgentPathExcludesHumanWaitTime``
    covers. ``debug.pause_node`` has no node-type restriction, so a
    debug-paused script node must be exempt from the wall-clock ceiling
    exactly like a paused agent node, on both the plain and the interactive
    script path.
    """

    def _state_db(self, tmp_path: Path, status: str) -> Path:
        """Return a state DB holding one node run in ``status``."""
        db_path = tmp_path / "state.db"
        IdentityStore(db_path)
        conn = sqlite3.connect(str(db_path))
        try:
            conn.execute(
                "INSERT INTO node_runs "
                "(id, run_id, node_id, status, start_timestamp) "
                "VALUES ('nr-1', 'run-1', 'probe', ?, '2026-01-01T00:00:00Z')",
                (status,),
            )
            conn.commit()
        finally:
            conn.close()
        return db_path

    def _execute_with_bounded_sleep(
        self,
        db_path: Path,
        workspace: Path,
        monkeypatch,
        *,
        interactive: bool,
    ) -> str:
        """Run a script node whose body sleeps past a 1s wall-clock ceiling.

        The sandbox mode is forced to ``disabled`` (rather than mocking the
        spawn) so the real ``execute_script_node`` -> ``_stream_script`` /
        ``_run_interactive_script`` -> ``guard_wall_clock`` path runs
        end-to-end without requiring a bubblewrap-capable host.
        """
        monkeypatch.setenv(SANDBOX_MODE_ENV_VAR, SANDBOX_MODE_DISABLED)
        monkeypatch.setenv(SANDBOX_WALL_CLOCK_SECONDS_ENV_VAR, "1")
        # The debug-pause watcher polls every `_HITL_STATUS_POLL_INTERVAL`
        # (1s by default) -- the same interval as the wall-clock ceiling set
        # above, which races the watcher's first status check against the
        # guard's own initial deadline. Shortening the poll interval gives
        # the watcher several chances to observe the `paused` status well
        # before the ceiling's first check, removing that race deterministically.
        monkeypatch.setattr(runner, "_HITL_STATUS_POLL_INTERVAL", 0.05)
        node = PipelineNode(
            id="probe",
            type=NodeType.SCRIPT,
            script="sleep 3; echo answered",
            interactive=interactive,
        )
        return execute_script_node(
            node,
            workspace,
            run_id="run-1",
            node_run_id="nr-1",
            db_path=db_path,
        )

    @pytest.mark.parametrize("interactive", [False, True], ids=["plain", "interactive"])
    def test_a_debug_paused_script_node_is_not_killed_by_the_ceiling(
        self, workspace, tmp_path, monkeypatch, interactive
    ):
        db_path = self._state_db(tmp_path, "paused")

        output = self._execute_with_bounded_sleep(
            db_path, workspace, monkeypatch, interactive=interactive
        )

        assert "answered" in output, (
            "a script node parked on a debug pause was terminated for time the operator owned"
        )

    @pytest.mark.parametrize("interactive", [False, True], ids=["plain", "interactive"])
    def test_a_running_script_node_still_hits_the_ceiling(
        self, workspace, tmp_path, monkeypatch, interactive
    ):
        """The exclusion must not become a way to opt out of the ceiling."""
        db_path = self._state_db(tmp_path, "running")

        with pytest.raises(SandboxLimitExceeded) as excinfo:
            self._execute_with_bounded_sleep(
                db_path, workspace, monkeypatch, interactive=interactive
            )

        assert excinfo.value.limit == "wall_clock"


class TestPlatformResolvedPackScripts:
    """REQ-PLATFORM-031 AC-004: a platform pack's script gets a pack-scoped bind.

    The script's own pack directory becomes readable and nothing else outside
    the workspace does -- not a sibling pack, and not the tree holding them.
    """

    @pytest.fixture
    def platform_pack(self, tmp_path: Path, monkeypatch) -> Path:
        pack_source = tmp_path / "platform" / "packs"
        script = pack_source / "git-ops" / "scripts" / "read-own.sh"
        script.parent.mkdir(parents=True)
        (pack_source / "git-ops" / "scripts" / "data.txt").write_text(
            "pack payload", encoding="utf-8"
        )
        sibling_secret = pack_source / "reference" / "secret.txt"
        sibling_secret.parent.mkdir(parents=True)
        sibling_secret.write_text("sibling pack data", encoding="utf-8")
        script.write_text(
            "#!/bin/sh\n"
            'cat "$(dirname "$0")/data.txt" || echo OWN-DENIED\n'
            f"cat {sibling_secret} 2>/dev/null || echo SIBLING-DENIED\n",
            encoding="utf-8",
        )
        script.chmod(0o755)
        # A second script inside the same pack, so the write attempt runs *with*
        # the pack grant in place -- an inline body would be refused merely for
        # being outside the workspace and would prove nothing about the bind.
        writer = pack_source / "git-ops" / "scripts" / "write-own.sh"
        writer.write_text(
            "#!/bin/sh\n"
            'echo tampered > "$(dirname "$0")/data.txt" 2>/dev/null '
            "|| echo WRITE-DENIED\n",
            encoding="utf-8",
        )
        writer.chmod(0o755)
        monkeypatch.setenv(PACK_SOURCE_ENV_VAR, str(pack_source))
        return pack_source

    def test_policy_binds_only_the_scripts_own_pack(self, workspace, platform_pack):
        resolved_command, resolved_path = runner._resolve_script_command(
            pack_address("git-ops", "scripts", "read-own.sh"), workspace
        )

        assert resolved_path == platform_pack / "git-ops" / "scripts" / "read-own.sh"
        assert str(platform_pack / "git-ops") in resolved_command
        assert runner.pack_read_grants(workspace, resolved_path) == (platform_pack / "git-ops",)

    @requires_sandbox
    def test_script_reads_its_own_pack_and_nothing_beside_it(self, workspace, platform_pack):
        node = _script_node(pack_address("git-ops", "scripts", "read-own.sh"))

        output = execute_script_node(node, workspace)

        assert "pack payload" in output
        assert "OWN-DENIED" not in output
        assert "sibling pack data" not in output
        assert "SIBLING-DENIED" in output

    @requires_sandbox
    def test_the_pack_bind_is_read_only(self, workspace, platform_pack):
        target = platform_pack / "git-ops" / "scripts" / "data.txt"
        node = _script_node(pack_address("git-ops", "scripts", "write-own.sh"))

        output = execute_script_node(node, workspace)

        assert "WRITE-DENIED" in output
        assert target.read_text() == "pack payload"


class TestPersonalPackScripts:
    """REQ-PACK-022 AC-002: a personal pack's script is confined like a third-party pack.

    The script's own personal pack directory is readable and nothing else outside
    the workspace is -- not a sibling personal pack -- and the bind is read-only,
    so a node can never write to the personal pack source.
    """

    @pytest.fixture
    def personal_source(self, tmp_path: Path, monkeypatch) -> Path:
        source = tmp_path / "personal-packs"
        pack = source / "commit-style"
        scripts = pack / "scripts"
        scripts.mkdir(parents=True)
        (scripts / "data.txt").write_text("personal payload", encoding="utf-8")
        sibling_secret = source / "sibling" / "secret.txt"
        sibling_secret.parent.mkdir(parents=True)
        sibling_secret.write_text("sibling personal data", encoding="utf-8")
        reader = scripts / "read-own.sh"
        reader.write_text(
            "#!/bin/sh\n"
            'cat "$(dirname "$0")/data.txt" || echo OWN-DENIED\n'
            f"cat {sibling_secret} 2>/dev/null || echo SIBLING-DENIED\n",
            encoding="utf-8",
        )
        reader.chmod(0o755)
        # Writes to the pack's own data file and creates a new file beside it in
        # the personal source, so both an in-place edit and an addition are tried
        # with the pack grant in place.
        writer = scripts / "write-source.sh"
        writer.write_text(
            "#!/bin/sh\n"
            'echo tampered > "$(dirname "$0")/data.txt" 2>/dev/null || echo WRITE-DENIED\n'
            f"echo planted > {source / 'planted.txt'} 2>/dev/null || echo PLANT-DENIED\n"
            'echo planted > "$(dirname "$0")/planted.txt" 2>/dev/null || echo PACK-PLANT-DENIED\n',
            encoding="utf-8",
        )
        writer.chmod(0o755)
        platform_source = tmp_path / "platform" / "packs"
        platform_source.mkdir(parents=True)
        monkeypatch.setenv(PACK_SOURCE_ENV_VAR, str(platform_source))
        monkeypatch.setenv(PERSONAL_PACK_SOURCE_ENV_VAR, str(source))
        return source

    def test_policy_binds_only_the_scripts_own_personal_pack(self, workspace, personal_source):
        resolved_command, resolved_path = runner._resolve_script_command(
            pack_address("commit-style", "scripts", "read-own.sh"), workspace
        )

        assert resolved_path == personal_source / "commit-style" / "scripts" / "read-own.sh"
        assert str(personal_source / "commit-style") in resolved_command
        assert runner.pack_read_grants(workspace, resolved_path) == (
            personal_source / "commit-style",
        )

    @requires_sandbox
    def test_script_reads_its_own_pack_and_nothing_beside_it(self, workspace, personal_source):
        node = _script_node(pack_address("commit-style", "scripts", "read-own.sh"))

        output = execute_script_node(node, workspace)

        assert "personal payload" in output
        assert "OWN-DENIED" not in output
        assert "sibling personal data" not in output
        assert "SIBLING-DENIED" in output

    @requires_sandbox
    def test_a_personal_script_holds_no_capability_it_was_not_granted(
        self, workspace, personal_source
    ):
        """Deny-by-default: no network reaches a personal pack's script node.

        The listener is a real loopback socket on the host, so a script that could
        reach the network would connect to it.
        """
        import socket

        listener = socket.socket()
        listener.bind(("127.0.0.1", 0))
        listener.listen()
        port = listener.getsockname()[1]
        probe = personal_source / "commit-style" / "scripts" / "probe-network.sh"
        probe.write_text(
            "#!/bin/bash\n"
            f"(exec 3<>/dev/tcp/127.0.0.1/{port}) 2>/dev/null "
            "&& echo NETWORK-OPEN || echo NETWORK-DENIED\n",
            encoding="utf-8",
        )
        probe.chmod(0o755)
        node = _script_node(pack_address("commit-style", "scripts", "probe-network.sh"))
        try:
            output = execute_script_node(node, workspace)
        finally:
            listener.close()

        assert "NETWORK-DENIED" in output
        assert "NETWORK-OPEN" not in output

    @requires_sandbox
    def test_a_node_cannot_write_to_the_personal_pack_source(self, workspace, personal_source):
        node = _script_node(pack_address("commit-style", "scripts", "write-source.sh"))

        output = execute_script_node(node, workspace)

        assert "WRITE-DENIED" in output
        assert "PLANT-DENIED" in output
        assert "PACK-PLANT-DENIED" in output
        assert (personal_source / "commit-style" / "scripts" / "data.txt").read_text() == (
            "personal payload"
        )
        assert not (personal_source / "planted.txt").exists()
        assert not (personal_source / "commit-style" / "scripts" / "planted.txt").exists()


class TestExternalConfigRootPackGrant:
    """REQ-CLI-025: an authored pack under an external config root gets a pack-scoped bind."""

    @pytest.fixture
    def external_pack(self, workspace: Path, tmp_path: Path):
        from artalized_pipeline.config_root import bind_config_root, unbind_config_root

        root = tmp_path / "external-config"
        pack = root / "packs" / "mine"
        script = pack / "scripts" / "read-own.sh"
        script.parent.mkdir(parents=True)
        (script.parent / "data.txt").write_text("external payload", encoding="utf-8")
        (root / "config.json").write_text("root secret", encoding="utf-8")
        script.write_text(
            "#!/bin/sh\n"
            'cat "$(dirname "$0")/data.txt" || echo OWN-DENIED\n'
            f"cat {root / 'config.json'} 2>/dev/null || echo ROOT-DENIED\n",
            encoding="utf-8",
        )
        script.chmod(0o755)
        bind_config_root(workspace, root)
        yield pack
        unbind_config_root(workspace)

    @requires_sandbox
    def test_script_reads_its_pack_but_not_the_config_root(self, workspace, external_pack):
        node = _script_node(pack_address("mine", "scripts", "read-own.sh"))

        output = execute_script_node(node, workspace)

        assert "external payload" in output
        assert "OWN-DENIED" not in output
        assert "root secret" not in output
        assert "ROOT-DENIED" in output


class TestToolchainRootContainment:
    """A computed toolchain-root bind must never widen host exposure.

    `_external_toolchain_roots` derives its bind source by taking a symlink
    hop's grandparent, which is correct only for a relocatable
    `python-build-standalone` distribution. Applied blindly it is a sandbox
    escape: a venv whose `bin/python` points at `/usr/bin/python3` yields
    `/usr`, and `/bin/python3` yields `/`, so one executable grant would
    read-only bind the whole host filesystem into the namespace.
    """

    @pytest.mark.parametrize(
        "system_prefix",
        ["/", "/usr", "/usr/local", "/bin", "/lib", "/etc", "/opt", "/home", "/var"],
    )
    def test_a_system_prefix_is_never_a_toolchain_root(self, system_prefix: str) -> None:
        assert not _is_bindable_toolchain_root(
            Path(system_prefix), Path("/home/user/project/.venv")
        )

    def test_a_standalone_distribution_shape_is_accepted(self, tmp_path: Path) -> None:
        """The bug-026 case this function exists for must still work."""
        dist = tmp_path / "uv" / "python" / "cpython-3.12.12-linux-x86_64-gnu"
        (dist / "bin").mkdir(parents=True)
        (dist / "lib").mkdir()
        assert _is_bindable_toolchain_root(dist, tmp_path / "project" / ".venv")

    def test_a_directory_without_the_distribution_shape_is_refused(self, tmp_path: Path) -> None:
        """Two levels up from some interpreter is not a distribution root."""
        candidate = tmp_path / "somewhere"
        (candidate / "bin").mkdir(parents=True)
        # No lib/ sibling.
        assert not _is_bindable_toolchain_root(candidate, tmp_path / ".venv")

    def test_an_ancestor_of_the_venv_is_refused(self, tmp_path: Path) -> None:
        """Binding it would pull the whole surrounding project tree in."""
        project = tmp_path / "project"
        (project / "bin").mkdir(parents=True)
        (project / "lib").mkdir()
        assert not _is_bindable_toolchain_root(project, project / ".venv")

    def test_a_system_interpreter_yields_no_toolchain_root(self, tmp_path: Path) -> None:
        """End to end: the escape path returns nothing rather than '/usr'.

        A venv `bin/python` symlinked to the host's `/usr/bin/python3` needs
        no toolchain bind at all -- `/usr` is already in the read-only
        baseline -- so the computed grandparent must be dropped.
        """
        venv_root = tmp_path / ".venv"
        (venv_root / "bin").mkdir(parents=True)
        interpreter = venv_root / "bin" / "python"
        interpreter.symlink_to("/usr/bin/python3")
        assert _external_toolchain_roots(interpreter, venv_root) == []


class TestOutsideWorktreePolicy:
    """A server-verified worktree outside the workspace is the only extra grant."""

    def test_policy_writable_binds_are_the_workspace_and_the_worktree_only(self, tmp_path):
        workspace = tmp_path / "workspace"
        outside_worktree = tmp_path / "outside" / "wt"
        bystander = tmp_path / "bystander"
        for directory in (workspace, outside_worktree, bystander):
            directory.mkdir(parents=True)

        policy = _extension_policy(
            workspace_root=workspace, exec_cwd=outside_worktree, run_id="test-run"
        )

        assert policy.workspace_root == workspace.resolve()
        assert policy.exec_cwd == outside_worktree.resolve()
        assert policy.writable_paths == (outside_worktree.resolve(), policy.home_dir)
        assert policy.readable_paths == ()
        assert policy.network is False

    def test_argv_binds_exactly_the_workspace_and_the_worktree_writable(self, tmp_path):
        workspace = tmp_path / "workspace"
        outside_worktree = tmp_path / "outside" / "wt"
        bystander = tmp_path / "bystander"
        for directory in (workspace, outside_worktree, bystander):
            directory.mkdir(parents=True)
        policy = _extension_policy(
            workspace_root=workspace, exec_cwd=outside_worktree, run_id="test-run"
        )

        argv = sandbox.build_sandbox_argv(policy, ["/bin/true"], executable="/usr/bin/bwrap")

        writable = {
            Path(argv[index + 1])
            for index, token in enumerate(argv)
            if token in ("--bind", "--bind-try")
        }
        assert writable == {workspace.resolve(), outside_worktree.resolve(), policy.home_dir}
        assert bystander.resolve() not in {Path(token) for token in argv}
