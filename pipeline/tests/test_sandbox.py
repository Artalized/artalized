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

"""Sandbox policy construction and real bubblewrap enforcement.

The enforcement tests deliberately run a real ``bwrap`` rather than asserting
on a constructed argument vector: an argv assertion proves only that the engine
intended confinement, while the guarantees under test are about what the kernel
actually permits. Tests needing a live sandbox are skipped when the host lacks
bubblewrap or unprivileged user namespaces.
"""

import asyncio
import atexit
import os
import resource
import shutil
import signal
import subprocess
import sys
import tempfile
from dataclasses import replace
from pathlib import Path

import pytest

from artalized_pipeline import memory_control_group
from artalized_pipeline import sandbox as sandbox_module
from artalized_pipeline.sandbox import (
    SandboxLimitExceeded,
    SandboxLimits,
    SandboxPolicy,
    SandboxUnavailableError,
    SandboxUnsupportedExecutableError,
    WallClockBudget,
    build_sandbox_argv,
    classify_limit_failure,
    describe_setup_failure,
    guard_wall_clock,
    indicates_memory_exhaustion,
    merge_git_config_env,
    require_sandbox_available,
    run_extension,
    run_sandboxed,
    sandbox_available,
    shows_address_space_breach,
    spawn_extension,
    spawn_sandboxed,
)
from tests._helpers import is_running

# Set ARTALIZED_SANDBOX_TESTS=required wherever this suite is meant to be
# authoritative (CI, release verification). Without it a host lacking
# bubblewrap skips every behavioural security proof and still reports green,
# which is exactly the false-green this switch exists to deny.
SANDBOX_TESTS_MODE_ENV_VAR = "ARTALIZED_SANDBOX_TESTS"
SANDBOX_TESTS_REQUIRED = os.environ.get(SANDBOX_TESTS_MODE_ENV_VAR) == "required"

_SANDBOX_AVAILABLE = sandbox_available()

# The home directory every policy built here is given. It lives outside any
# test workspace, so a policy's ``HOME`` is never the workspace.
_TEST_HOME = Path(tempfile.mkdtemp(prefix="artalized-sandbox-test-home-"))
atexit.register(shutil.rmtree, _TEST_HOME, ignore_errors=True)

# The skip stays a skip here; `pytest_sessionstart` in conftest.py refuses to
# start the session at all under required mode, so no behavioural proof can be
# skipped silently.
requires_sandbox = pytest.mark.skipif(
    not _SANDBOX_AVAILABLE,
    reason=(
        f"host lacks a usable bubblewrap sandbox "
        f"(set {SANDBOX_TESTS_MODE_ENV_VAR}=required to fail instead)"
    ),
)

# A path standing in for the bwrap binary in argv-construction tests. Those
# tests assert the engine's *intent* to confine, which is pure string assembly
# and must stay verifiable on a host with no bubblewrap -- otherwise the whole
# file skips together and nothing proves the skip guard is not universal.
STUB_BWRAP = "/usr/bin/bwrap-stub-for-argv-tests"

# A minimal environment for tests whose script must resolve ordinary utilities.
_PATH_ENV = {"PATH": "/usr/bin:/bin"}


@pytest.fixture
def workspace(tmp_path: Path) -> Path:
    """Return a workspace directory holding one file."""
    root = tmp_path / "workspace"
    root.mkdir()
    (root / "inside.txt").write_text("workspace data", encoding="utf-8")
    return root


@pytest.fixture
def outside_file(tmp_path: Path) -> Path:
    """Return a host file that lives outside any workspace."""
    outside = tmp_path / "elsewhere"
    outside.mkdir()
    target = outside / "host-secret.txt"
    target.write_text("host secret", encoding="utf-8")
    return target


class TestPolicyConstruction:
    """Deny-by-default policy semantics."""

    def test_baseline_policy_grants_nothing_beyond_the_workspace(self, workspace):
        policy = SandboxPolicy.for_execution(workspace, home_dir=_TEST_HOME)

        assert policy.network is False
        assert policy.env == {}
        assert policy.writable_paths == (_TEST_HOME.resolve(),)
        assert policy.readable_paths == ()
        assert policy.executables == {}
        assert policy.exec_cwd == workspace.resolve()

    def test_grants_are_additive_and_leave_the_original_untouched(self, workspace):
        baseline = SandboxPolicy.for_execution(workspace, home_dir=_TEST_HOME)

        granted = baseline.granting_network().with_env({"TOKEN": "abc"})

        assert granted.network is True
        assert granted.env == {"TOKEN": "abc"}
        assert baseline.network is False
        assert baseline.env == {}

    def test_paths_are_resolved_and_deduplicated(self, workspace, tmp_path):
        extra = tmp_path / "channel"
        extra.mkdir()

        policy = SandboxPolicy.for_execution(
            workspace,
            home_dir=_TEST_HOME,
            writable_paths=[extra, extra, tmp_path / "channel" / "."],
        )

        assert policy.writable_paths == (extra.resolve(), _TEST_HOME.resolve())

    def test_nonpositive_limits_are_rejected(self):
        with pytest.raises(ValueError, match="cpu_seconds"):
            SandboxLimits(cpu_seconds=0)
        with pytest.raises(ValueError, match="wall_clock_seconds"):
            SandboxLimits(wall_clock_seconds=-1)


class TestSandboxArgv:
    """Structural properties of the constructed bubblewrap invocation."""

    def test_environment_is_cleared_before_anything_is_set(self, workspace):
        policy = SandboxPolicy.for_execution(workspace, home_dir=_TEST_HOME, env={"TOKEN": "abc"})

        argv = build_sandbox_argv(policy, ["/bin/true"], executable=STUB_BWRAP)

        assert argv.index("--clearenv") < argv.index("--setenv")

    def test_injected_variables_reach_the_sandbox_environment(self, workspace):
        policy = SandboxPolicy.for_execution(workspace, home_dir=_TEST_HOME, env={"TOKEN": "abc"})

        assert policy.sandbox_env()["TOKEN"] == "abc"

    def test_baseline_environment_synthesizes_rather_than_inherits(self, workspace, monkeypatch):
        """The baseline must be constants and granted paths, never host values."""
        monkeypatch.setenv("HOME", "/host/home")
        monkeypatch.setenv("PATH", "/host/only/bin")
        policy = SandboxPolicy.for_execution(workspace, home_dir=_TEST_HOME)

        sandbox_env = policy.sandbox_env()

        assert sandbox_env["HOME"] == str(_TEST_HOME.resolve())
        assert "/host/only/bin" not in sandbox_env["PATH"]

    def test_injection_overrides_the_baseline(self, workspace):
        policy = SandboxPolicy.for_execution(
            workspace, home_dir=_TEST_HOME, env={"HOME": "/workspace/home"}
        )

        assert policy.sandbox_env()["HOME"] == "/workspace/home"

    def test_unconfined_environment_forwards_only_the_allowlisted_host_values(
        self, workspace, monkeypatch
    ):
        monkeypatch.setenv("HOST_MARKER", "present")
        monkeypatch.setenv("PATH", "/host/bin:/usr/bin")
        monkeypatch.setenv("LANG", "en_US.UTF-8")
        monkeypatch.setenv("LC_ALL", "en_US.UTF-8")
        policy = SandboxPolicy.for_execution(workspace, home_dir=_TEST_HOME, env={"TOKEN": "abc"})

        unconfined = policy.unconfined_env()

        assert "HOST_MARKER" not in unconfined
        assert unconfined["PATH"] == "/host/bin:/usr/bin"
        assert unconfined["LANG"] == "en_US.UTF-8"
        assert unconfined["LC_ALL"] == "en_US.UTF-8"
        assert unconfined["TOKEN"] == "abc"

    @pytest.mark.parametrize(
        "variable",
        ["ARTALIZED_SANDBOX", "ARTALIZED_PACK_SOURCE", "PYTHONPATH", "VIRTUAL_ENV"],
    )
    def test_unconfined_environment_never_forwards_the_harness_variables(
        self, workspace, monkeypatch, variable
    ):
        monkeypatch.setenv(variable, "/harness/value")
        policy = SandboxPolicy.for_execution(workspace, home_dir=_TEST_HOME)

        assert variable not in policy.unconfined_env()

    def test_unconfined_environment_homes_at_the_supplied_home_not_the_owner_home(
        self, workspace, monkeypatch
    ):
        monkeypatch.setenv("HOME", "/owner/home")
        policy = SandboxPolicy.for_execution(workspace, home_dir=_TEST_HOME)

        assert policy.unconfined_env()["HOME"] == str(_TEST_HOME.resolve())

    def test_unconfined_environment_forwards_git_variables_a_caller_exported(
        self, workspace, monkeypatch
    ):
        monkeypatch.setenv("GIT_AUTHOR_EMAIL", "runner@example.com")
        monkeypatch.setenv("GIT_CONFIG_GLOBAL", "/runner/gitconfig")
        policy = SandboxPolicy.for_execution(workspace, home_dir=_TEST_HOME)

        unconfined = policy.unconfined_env()

        assert unconfined["GIT_AUTHOR_EMAIL"] == "runner@example.com"
        assert unconfined["GIT_CONFIG_GLOBAL"] == "/runner/gitconfig"

    @pytest.mark.parametrize(
        "variable",
        [
            "GIT_DIR",
            "GIT_WORK_TREE",
            "GIT_INDEX_FILE",
            "GIT_OBJECT_DIRECTORY",
            "GIT_ASKPASS",
            "GIT_SSH_COMMAND",
        ],
    )
    def test_unconfined_environment_never_forwards_git_repo_locating_or_credential_names(
        self, workspace, monkeypatch, variable
    ):
        monkeypatch.setenv(variable, "/server/ambient/value")
        policy = SandboxPolicy.for_execution(workspace, home_dir=_TEST_HOME)

        assert variable not in policy.unconfined_env()

    @pytest.mark.parametrize(
        "variable",
        [
            "GIT_AUTHOR_NAME",
            "GIT_COMMITTER_EMAIL",
            "GIT_CONFIG_COUNT",
            "GIT_CONFIG_KEY_0",
            "GIT_CONFIG_VALUE_0",
            "GIT_TERMINAL_PROMPT",
        ],
    )
    def test_unconfined_environment_forwards_git_identity_config_and_transport_policy(
        self, workspace, monkeypatch, variable
    ):
        monkeypatch.setenv(variable, "caller-value")
        policy = SandboxPolicy.for_execution(workspace, home_dir=_TEST_HOME)

        assert policy.unconfined_env()[variable] == "caller-value"

    def test_unconfined_environment_keeps_the_owner_git_identity_without_the_owner_home(
        self, workspace, tmp_path, monkeypatch
    ):
        owner_home = tmp_path / "owner-home"
        owner_home.mkdir()
        (owner_home / ".gitconfig").write_text("[user]\n\temail = owner@example.com\n")
        monkeypatch.setenv("HOME", str(owner_home))
        monkeypatch.delenv("XDG_CONFIG_HOME", raising=False)
        monkeypatch.delenv("GIT_CONFIG_GLOBAL", raising=False)
        policy = SandboxPolicy.for_execution(workspace, home_dir=_TEST_HOME)

        unconfined = policy.unconfined_env()

        assert unconfined["GIT_CONFIG_GLOBAL"] == str(owner_home / ".gitconfig")
        assert unconfined["HOME"] == str(_TEST_HOME.resolve())

    def test_unconfined_environment_finds_the_owner_git_config_under_xdg_config_home(
        self, workspace, tmp_path, monkeypatch
    ):
        owner_home = tmp_path / "owner-home"
        owner_home.mkdir()
        xdg_config_home = tmp_path / "xdg-config"
        (xdg_config_home / "git").mkdir(parents=True)
        xdg_git_config = xdg_config_home / "git" / "config"
        xdg_git_config.write_text("[user]\n\temail = xdg@example.com\n")
        monkeypatch.setenv("HOME", str(owner_home))
        monkeypatch.setenv("XDG_CONFIG_HOME", str(xdg_config_home))
        monkeypatch.delenv("GIT_CONFIG_GLOBAL", raising=False)
        policy = SandboxPolicy.for_execution(workspace, home_dir=_TEST_HOME)

        unconfined = policy.unconfined_env()

        assert unconfined["GIT_CONFIG_GLOBAL"] == str(xdg_git_config)
        assert "XDG_CONFIG_HOME" not in unconfined

    def test_unconfined_environment_finds_the_owner_git_config_under_the_default_xdg_location(
        self, workspace, tmp_path, monkeypatch
    ):
        owner_home = tmp_path / "owner-home"
        (owner_home / ".config" / "git").mkdir(parents=True)
        default_git_config = owner_home / ".config" / "git" / "config"
        default_git_config.write_text("[user]\n\temail = default@example.com\n")
        monkeypatch.setenv("HOME", str(owner_home))
        monkeypatch.delenv("XDG_CONFIG_HOME", raising=False)
        monkeypatch.delenv("GIT_CONFIG_GLOBAL", raising=False)
        policy = SandboxPolicy.for_execution(workspace, home_dir=_TEST_HOME)

        assert policy.unconfined_env()["GIT_CONFIG_GLOBAL"] == str(default_git_config)

    def test_unconfined_environment_names_no_git_config_when_the_owner_has_none(
        self, workspace, tmp_path, monkeypatch
    ):
        monkeypatch.setenv("HOME", str(tmp_path / "empty-home"))
        monkeypatch.delenv("XDG_CONFIG_HOME", raising=False)
        monkeypatch.delenv("GIT_CONFIG_GLOBAL", raising=False)
        policy = SandboxPolicy.for_execution(workspace, home_dir=_TEST_HOME)

        assert "GIT_CONFIG_GLOBAL" not in policy.unconfined_env()

    def test_unconfined_environment_keeps_an_explicit_injection_of_a_harness_name(
        self, workspace, monkeypatch
    ):
        monkeypatch.setenv("PYTHONPATH", "/harness/value")
        policy = SandboxPolicy.for_execution(
            workspace, home_dir=_TEST_HOME, env={"PYTHONPATH": "/explicit"}
        )

        assert policy.unconfined_env()["PYTHONPATH"] == "/explicit"

    def test_unconfined_environment_keeps_agent_credential_grants_injected_explicitly(
        self, workspace, monkeypatch
    ):
        monkeypatch.setenv("ANTHROPIC_API_KEY", "ambient-key")
        policy = SandboxPolicy.for_execution(
            workspace, home_dir=_TEST_HOME, env={"ANTHROPIC_API_KEY": "granted-key"}
        )

        assert policy.unconfined_env()["ANTHROPIC_API_KEY"] == "granted-key"

    def test_network_namespace_is_unshared_without_a_grant(self, workspace):
        policy = SandboxPolicy.for_execution(workspace, home_dir=_TEST_HOME)

        assert "--unshare-net" in build_sandbox_argv(policy, ["/bin/true"], executable=STUB_BWRAP)

    def test_network_namespace_is_shared_under_an_explicit_grant(self, workspace):
        policy = SandboxPolicy.for_execution(workspace, home_dir=_TEST_HOME).granting_network()

        assert "--unshare-net" not in build_sandbox_argv(
            policy, ["/bin/true"], executable=STUB_BWRAP
        )

    def test_resolver_and_trust_store_appear_only_with_a_network_grant(self, workspace):
        denied = build_sandbox_argv(
            SandboxPolicy.for_execution(workspace, home_dir=_TEST_HOME),
            ["/bin/true"],
            executable=STUB_BWRAP,
        )
        granted = build_sandbox_argv(
            SandboxPolicy.for_execution(workspace, home_dir=_TEST_HOME).granting_network(),
            ["/bin/true"],
            executable=STUB_BWRAP,
        )

        assert "/etc/resolv.conf" not in denied
        assert "/etc/resolv.conf" in granted

    def test_workspace_is_the_only_writable_bind_by_default(self, workspace):
        policy = SandboxPolicy.for_execution(workspace, home_dir=_TEST_HOME)

        argv = build_sandbox_argv(policy, ["/bin/true"], executable=STUB_BWRAP)

        writable_binds = [argv[index + 1] for index, arg in enumerate(argv) if arg == "--bind"]
        assert writable_binds == [str(workspace.resolve())]

    def test_baseline_policy_binds_no_socket(self, workspace):
        policy = SandboxPolicy.for_execution(workspace, home_dir=_TEST_HOME)

        argv = build_sandbox_argv(policy, ["/bin/true"], executable=STUB_BWRAP)

        assert policy.socket_binds == {}
        assert "--ro-bind" not in argv

    def test_socket_bind_is_a_strict_read_only_bind_after_the_writable_binds(
        self, workspace, tmp_path
    ):
        scratch = tmp_path / "scratch"
        scratch.mkdir()
        host_socket = tmp_path / "agent.sock"
        policy = SandboxPolicy.for_execution(
            workspace,
            home_dir=_TEST_HOME,
            writable_paths=[scratch],
            socket_binds={scratch / "S.gpg-agent": host_socket},
        )

        argv = build_sandbox_argv(policy, ["/bin/true"], executable=STUB_BWRAP)

        socket_index = argv.index("--ro-bind")
        assert argv[socket_index + 1 : socket_index + 3] == [
            str(host_socket.resolve()),
            str((scratch / "S.gpg-agent").resolve()),
        ]
        writable_index = argv.index("--bind-try")
        assert writable_index < socket_index

    def test_with_socket_binds_extends_a_copy(self, workspace, tmp_path):
        baseline = SandboxPolicy.for_execution(workspace, home_dir=_TEST_HOME)

        granted = baseline.with_socket_binds({tmp_path / "dest.sock": tmp_path / "src.sock"})

        assert baseline.socket_binds == {}
        assert granted.socket_binds == {
            (tmp_path / "dest.sock").resolve(): (tmp_path / "src.sock").resolve()
        }

    def test_file_bind_is_a_strict_read_only_bind_distinct_from_socket_binds(
        self, workspace, tmp_path
    ):
        host_file = tmp_path / "passwd-source"
        host_file.write_text("user:x:1000:1000::/:/bin/sh\n")
        policy = SandboxPolicy.for_execution(
            workspace, home_dir=_TEST_HOME, file_binds={Path("/etc/passwd"): host_file}
        )

        argv = build_sandbox_argv(policy, ["/bin/true"], executable=STUB_BWRAP)

        file_index = argv.index("--ro-bind")
        assert argv[file_index + 1 : file_index + 3] == [
            str(host_file.resolve()),
            str(Path("/etc/passwd").resolve()),
        ]
        assert policy.socket_binds == {}

    def test_with_file_binds_extends_a_copy(self, workspace, tmp_path):
        baseline = SandboxPolicy.for_execution(workspace, home_dir=_TEST_HOME)

        granted = baseline.with_file_binds({tmp_path / "dest": tmp_path / "src"})

        assert baseline.file_binds == {}
        assert granted.file_binds == {(tmp_path / "dest").resolve(): (tmp_path / "src").resolve()}

    def test_command_is_separated_from_sandbox_flags(self, workspace):
        policy = SandboxPolicy.for_execution(workspace, home_dir=_TEST_HOME)

        argv = build_sandbox_argv(policy, ["/bin/sh", "-c", "--unshare-net"], executable=STUB_BWRAP)

        separator = argv.index("--")
        assert argv[separator + 1 :] == ["/bin/sh", "-c", "--unshare-net"]


@requires_sandbox
class TestFilesystemConfinement:
    """Enforced filesystem boundaries, verified against a live sandbox."""

    def test_workspace_is_readable_and_writable(self, workspace):
        policy = SandboxPolicy.for_execution(workspace, home_dir=_TEST_HOME, env=_PATH_ENV)

        result = run_sandboxed(
            ["/bin/sh", "-c", "cat inside.txt && echo written > new.txt"], policy
        )

        assert result.returncode == 0
        assert "workspace data" in result.stdout
        assert (workspace / "new.txt").read_text() == "written\n"

    def test_reading_outside_the_workspace_is_denied(self, workspace, outside_file):
        policy = SandboxPolicy.for_execution(workspace, home_dir=_TEST_HOME, env=_PATH_ENV)

        result = run_sandboxed(["/bin/sh", "-c", f"cat {outside_file}"], policy)

        assert result.returncode != 0
        assert "host secret" not in result.stdout

    def test_writing_outside_the_workspace_leaves_the_host_untouched(self, workspace, outside_file):
        policy = SandboxPolicy.for_execution(workspace, home_dir=_TEST_HOME, env=_PATH_ENV)

        run_sandboxed(["/bin/sh", "-c", f"echo tampered > {outside_file}"], policy)

        assert outside_file.read_text() == "host secret"

    def test_a_second_workspace_is_invisible(self, workspace, tmp_path):
        other = tmp_path / "other-workspace"
        other.mkdir()
        (other / "other.txt").write_text("other run data", encoding="utf-8")
        policy = SandboxPolicy.for_execution(workspace, home_dir=_TEST_HOME, env=_PATH_ENV)

        result = run_sandboxed(["/bin/sh", "-c", f"cat {other / 'other.txt'}"], policy)

        assert result.returncode != 0
        assert "other run data" not in result.stdout

    def test_granted_channel_paths_are_writable(self, workspace, tmp_path):
        channel = tmp_path / "channel"
        channel.mkdir()
        policy = SandboxPolicy.for_execution(
            workspace, home_dir=_TEST_HOME, writable_paths=[channel], env=_PATH_ENV
        )

        result = run_sandboxed(
            ["/bin/sh", "-c", f"echo delivered > {channel / 'out.json'}"], policy
        )

        assert result.returncode == 0
        assert (channel / "out.json").read_text() == "delivered\n"

    def test_readable_grant_does_not_confer_write_access(self, workspace, tmp_path):
        tool_dir = tmp_path / "tooling"
        tool_dir.mkdir()
        (tool_dir / "tool.sh").write_text("echo tool", encoding="utf-8")
        policy = SandboxPolicy.for_execution(
            workspace, home_dir=_TEST_HOME, readable_paths=[tool_dir], env=_PATH_ENV
        )

        result = run_sandboxed(
            ["/bin/sh", "-c", f"cat {tool_dir / 'tool.sh'} && echo x > {tool_dir / 'w'}"],
            policy,
        )

        assert "echo tool" in result.stdout
        assert not (tool_dir / "w").exists()


@pytest.fixture
def versioned_tool(tmp_path: Path) -> Path:
    """Return a launcher symlink standing in for a natively-installed CLI.

    Mirrors how the Claude Code native installer lays a tool out: a stable
    launcher name symlinked to a *versioned* filename in a sibling directory,
    both under the user's home rather than anywhere in the sandbox base
    runtime. Binding either at its original path leaves nothing named
    ``mytool`` on the sandbox PATH, which is precisely the failure the
    executable grant exists to fix.
    """
    versions = tmp_path / "share" / "mytool" / "versions"
    versions.mkdir(parents=True)
    for version in ("1.2.2", "1.2.3"):
        binary = versions / version
        binary.write_text(f"#!/bin/sh\necho ran {version}\n", encoding="utf-8")
        binary.chmod(0o755)

    launcher_dir = tmp_path / "bin"
    launcher_dir.mkdir()
    launcher = launcher_dir / "mytool"
    launcher.symlink_to(versions / "1.2.3")
    return launcher


def _build_venv_console_script(venv_root: Path, command_name: str, *, editable: bool) -> Path:
    """Lay out a minimal venv exposing one console script, real or editable.

    Mirrors the layout the sandbox's venv/editable-install detection actually
    reads: ``pyvenv.cfg`` at the venv root (the canonical venv marker), an
    interpreter under ``bin/``, a console-script whose shebang names that
    interpreter, and a ``.dist-info`` under ``site-packages`` whose
    ``entry_points.txt`` claims ``command_name`` -- with a PEP 610
    ``direct_url.json`` marking the install editable only when ``editable`` is
    set, matching how a real ``pip``/``uv`` editable install records it
    (confirmed against a real ``uv pip install -e`` venv on this machine).
    """
    bin_dir = venv_root / "bin"
    bin_dir.mkdir(parents=True)
    (venv_root / "pyvenv.cfg").write_text("home = /usr/bin\n", encoding="utf-8")

    interpreter = bin_dir / "python3"
    interpreter.write_text("#!/bin/sh\necho python\n", encoding="utf-8")
    interpreter.chmod(0o755)

    site_packages = venv_root / "lib" / "python3.12" / "site-packages"
    site_packages.mkdir(parents=True)
    dist_info = site_packages / f"{command_name}-1.0.dist-info"
    dist_info.mkdir()
    (dist_info / "entry_points.txt").write_text(
        f"[console_scripts]\n{command_name} = {command_name}.cli:main\n",
        encoding="utf-8",
    )
    if editable:
        (dist_info / "direct_url.json").write_text(
            '{"url": "file:///host/src", "dir_info": {"editable": true}}',
            encoding="utf-8",
        )

    script = bin_dir / command_name
    script.write_text(f"#!{interpreter}\n", encoding="utf-8")
    script.chmod(0o755)
    return script


def _build_venv_with_symlinked_interpreter(
    tmp_path: Path, *, venv_name: str = "venv", command_name: str = "mytool"
) -> tuple[Path, Path, Path]:
    """Lay out a venv whose own interpreter symlinks out to an external toolchain.

    Mirrors a real ``uv venv``'s layout (bug-026), which is *not* a real
    interpreter file inside the venv but a two-hop symlink chain: an
    unversioned alias directory that is itself a symlink to a version-pinned,
    self-contained ``python-build-standalone`` distribution living entirely
    outside the venv (confirmed against a real ``uv``-managed CPython install
    on this machine, e.g. ``~/.local/share/uv/python/cpython-3.12.../``).
    ``venv_root/bin/python`` symlinks (one hop, absolute) to
    ``<alias>/bin/python3.12``; ``<alias>`` itself symlinks to
    ``<toolchain_root>``, which holds ``bin/`` and ``lib/`` as siblings the
    way a real toolchain root does.

    Reuses an already-built toolchain and alias under ``tmp_path`` when one
    exists, so two calls sharing the same ``tmp_path`` -- as a test proving
    two grants that share one aliased toolchain bind it only once -- lay out
    one shared toolchain rather than colliding on it.

    Returns ``(script, venv_root, toolchain_root)``. ``script``'s shebang
    names the venv's own symlinked interpreter, exactly like a real
    console-script; the interpreter itself, once reached, reads a marker file
    that only exists under the toolchain root's own ``lib/`` -- proving the
    whole chain, not just the final file, is reachable.
    """
    toolchain_root = tmp_path / "toolchain" / "cpython-3.12.13-real"
    alias = tmp_path / "toolchain" / "cpython-3.12-alias"
    if not toolchain_root.exists():
        toolchain_bin = toolchain_root / "bin"
        toolchain_bin.mkdir(parents=True)
        toolchain_lib = toolchain_root / "lib"
        toolchain_lib.mkdir()
        (toolchain_lib / "marker.txt").write_text("reached-toolchain-lib\n", encoding="utf-8")
        # A stand-in for a real interpreter binary's own-location lookup
        # (which a compiled ELF resolves through `/proc/self/exe` -- the
        # post-symlink path within the sandbox's own mount namespace, i.e.
        # the alias, confirmed against a real python3.12 in the live
        # bug-026 reproduction). A `#!/bin/sh` re-exec cannot reproduce that:
        # the kernel hands a shebang interpreter the *literal* pathname used
        # for that exec call (here, the venv's own symlink path), not the
        # resolved target, so `$0`-based lookup would read the wrong
        # location. The marker path is hardcoded instead, at the location
        # this fixture's alias bind is expected to make reachable.
        real_interpreter = toolchain_bin / "python3.12"
        real_interpreter.write_text(f'#!/bin/sh\ncat "{alias}/lib/marker.txt"\n', encoding="utf-8")
        real_interpreter.chmod(0o755)
        alias.symlink_to(toolchain_root)

    venv_root = tmp_path / venv_name
    bin_dir = venv_root / "bin"
    bin_dir.mkdir(parents=True)
    (venv_root / "pyvenv.cfg").write_text("home = /usr/bin\n", encoding="utf-8")
    interpreter = bin_dir / "python"
    interpreter.symlink_to(alias / "bin" / "python3.12")

    script = bin_dir / command_name
    script.write_text(f"#!{interpreter}\n", encoding="utf-8")
    script.chmod(0o755)
    return script, venv_root, toolchain_root


class TestExecutableGrants:
    """Host binaries the engine grants an execution the right to invoke by name."""

    def test_baseline_path_names_the_sandbox_private_executable_directory(self, workspace):
        policy = SandboxPolicy.for_execution(workspace, home_dir=_TEST_HOME)

        path_entries = policy.sandbox_env()["PATH"].split(":")

        assert sandbox_module._SANDBOX_EXECUTABLE_DIR in path_entries

    def test_grant_is_bound_under_the_command_name_not_the_host_path(
        self, workspace, versioned_tool
    ):
        policy = SandboxPolicy.for_execution(
            workspace, home_dir=_TEST_HOME, executables={"mytool": versioned_tool}
        )

        argv = build_sandbox_argv(policy, ["/bin/true"], executable=STUB_BWRAP)
        destination = f"{sandbox_module._SANDBOX_EXECUTABLE_DIR}/mytool"

        assert destination in argv
        # The source is the resolved versioned file; the host's own layout is
        # never a destination, so nothing about it shows through inside.
        assert argv[argv.index(destination) - 1] == str(versioned_tool.resolve())
        assert str(versioned_tool) not in argv

    def test_grants_are_additive_and_leave_the_original_untouched(self, workspace, versioned_tool):
        baseline = SandboxPolicy.for_execution(workspace, home_dir=_TEST_HOME)

        granted = baseline.with_executables({"mytool": versioned_tool})

        assert granted.executables == {"mytool": versioned_tool.resolve()}
        assert baseline.executables == {}

    @pytest.mark.parametrize("name", ["", ".", "..", "../../bin/sh", "sub/tool"])
    def test_path_like_command_names_are_rejected(self, workspace, name):
        """A key becomes a mount destination, so it must not be steerable."""
        with pytest.raises(ValueError, match="bare command name"):
            SandboxPolicy.for_execution(
                workspace, home_dir=_TEST_HOME, executables={name: Path("/bin/sh")}
            )


class TestExecutableGrantVenvBinding:
    """bug-023: a granted venv console-script's own venv is bound too.

    Structural (argv-shape) coverage; :class:`TestExecutableGrantVenvConfinement`
    below proves the same fix against a live sandbox.
    """

    def test_venv_root_is_bound_read_only_at_its_own_real_path(self, workspace, tmp_path):
        venv_root = tmp_path / "venv"
        script = _build_venv_console_script(venv_root, "mytool", editable=False)
        policy = SandboxPolicy.for_execution(
            workspace, home_dir=_TEST_HOME, executables={"mytool": script}
        )

        argv = build_sandbox_argv(policy, ["/bin/true"], executable=STUB_BWRAP)

        ro_bind_pairs = [
            (argv[index + 1], argv[index + 2])
            for index, arg in enumerate(argv)
            if arg == "--ro-bind-try"
        ]
        resolved_venv_root = str(venv_root.resolve())
        assert (resolved_venv_root, resolved_venv_root) in ro_bind_pairs
        # Bound at its own real path, not the synthesized executable-grant name.
        assert sandbox_module._SANDBOX_EXECUTABLE_DIR not in resolved_venv_root

    def test_two_executables_sharing_one_venv_bind_its_root_only_once(self, workspace, tmp_path):
        venv_root = tmp_path / "venv"
        script_a = _build_venv_console_script(venv_root, "mytool-a", editable=False)
        bin_dir = venv_root / "bin"
        interpreter = bin_dir / "python3"
        site_packages = next((venv_root / "lib").glob("python*/site-packages"))
        dist_info = site_packages / "mytool-b-1.0.dist-info"
        dist_info.mkdir()
        (dist_info / "entry_points.txt").write_text(
            "[console_scripts]\nmytool-b = mytool_b.cli:main\n", encoding="utf-8"
        )
        script_b = bin_dir / "mytool-b"
        script_b.write_text(f"#!{interpreter}\n", encoding="utf-8")
        script_b.chmod(0o755)
        policy = SandboxPolicy.for_execution(
            workspace, home_dir=_TEST_HOME, executables={"mytool-a": script_a, "mytool-b": script_b}
        )

        argv = build_sandbox_argv(policy, ["/bin/true"], executable=STUB_BWRAP)

        # One --ro-bind-try pair (src, dst) means the resolved path appears
        # exactly twice in argv; a duplicate bind would appear four times.
        assert argv.count(str(venv_root.resolve())) == 2

    def test_venv_interpreter_that_is_a_real_file_gets_no_extra_toolchain_bind(
        self, workspace, tmp_path
    ):
        """Transition coverage for bug-026: the ordinary (non-symlinked) venv
        shape bug-023 already fixed must keep working exactly as before --
        only the venv root and the granted script itself are bound, nothing
        else under the fixture's own tree."""
        venv_root = tmp_path / "venv"
        script = _build_venv_console_script(venv_root, "mytool", editable=False)
        policy = SandboxPolicy.for_execution(
            workspace, home_dir=_TEST_HOME, executables={"mytool": script}
        )

        argv = build_sandbox_argv(policy, ["/bin/true"], executable=STUB_BWRAP)

        ro_bind_pairs = [
            (argv[index + 1], argv[index + 2])
            for index, arg in enumerate(argv)
            if arg == "--ro-bind-try"
        ]
        sources_under_fixture_tree = {
            source for source, _ in ro_bind_pairs if source.startswith(str(tmp_path))
        }
        assert sources_under_fixture_tree == {
            str(venv_root.resolve()),
            str(script.resolve()),
        }

    def test_venv_interpreter_symlinked_to_an_external_toolchain_binds_the_toolchain(
        self, workspace, tmp_path
    ):
        """bug-026: the venv-root bind alone is not enough when the venv's own
        interpreter is a symlink resolving outside the venv -- the shape a
        real ``uv venv`` produces. The bind must target the interpreter's
        *literal* one-hop alias target, not the fully-resolved real path --
        see :func:`artalized_pipeline.sandbox._external_toolchain_roots`."""
        script, venv_root, _toolchain_root = _build_venv_with_symlinked_interpreter(tmp_path)
        policy = SandboxPolicy.for_execution(
            workspace, home_dir=_TEST_HOME, executables={"mytool": script}
        )

        argv = build_sandbox_argv(policy, ["/bin/true"], executable=STUB_BWRAP)

        ro_bind_pairs = [
            (argv[index + 1], argv[index + 2])
            for index, arg in enumerate(argv)
            if arg == "--ro-bind-try"
        ]
        resolved_venv_root = str(venv_root.resolve())
        alias = str(tmp_path / "toolchain" / "cpython-3.12-alias")
        assert (resolved_venv_root, resolved_venv_root) in ro_bind_pairs
        assert (alias, alias) in ro_bind_pairs

    def test_two_executables_sharing_one_aliased_toolchain_bind_it_once(self, workspace, tmp_path):
        script_a, _venv_a, _toolchain = _build_venv_with_symlinked_interpreter(
            tmp_path, venv_name="venv-a", command_name="mytool-a"
        )
        script_b, _venv_b, _toolchain = _build_venv_with_symlinked_interpreter(
            tmp_path, venv_name="venv-b", command_name="mytool-b"
        )
        policy = SandboxPolicy.for_execution(
            workspace, home_dir=_TEST_HOME, executables={"mytool-a": script_a, "mytool-b": script_b}
        )

        argv = build_sandbox_argv(policy, ["/bin/true"], executable=STUB_BWRAP)

        alias = str(tmp_path / "toolchain" / "cpython-3.12-alias")
        # One --ro-bind-try pair (src, dst) means the resolved path appears
        # exactly twice in argv; a duplicate bind would appear four times.
        assert argv.count(alias) == 2

    def test_executable_with_no_shebang_is_unaffected(self, workspace, tmp_path):
        script = tmp_path / "plain"
        script.write_bytes(b"not a shebang, just data\n")
        script.chmod(0o755)
        policy = SandboxPolicy.for_execution(
            workspace, home_dir=_TEST_HOME, executables={"plain": script}
        )

        argv = build_sandbox_argv(policy, ["/bin/true"], executable=STUB_BWRAP)

        assert str(script.parent.resolve()) not in argv

    def test_executable_whose_interpreter_is_not_inside_a_venv_is_unaffected(
        self, workspace, tmp_path
    ):
        interpreter_dir = tmp_path / "no-venv-here" / "bin"
        interpreter_dir.mkdir(parents=True)
        interpreter = interpreter_dir / "python3"
        script = interpreter_dir / "plain"
        script.write_text(f"#!{interpreter}\n", encoding="utf-8")
        script.chmod(0o755)
        policy = SandboxPolicy.for_execution(
            workspace, home_dir=_TEST_HOME, executables={"plain": script}
        )

        argv = build_sandbox_argv(policy, ["/bin/true"], executable=STUB_BWRAP)

        assert str(interpreter_dir.parent.resolve()) not in argv

    def test_relative_or_env_relayed_shebangs_are_unaffected(self, workspace, tmp_path):
        """Only an absolute-path shebang identifies a specific interpreter."""
        script = tmp_path / "plain"
        script.write_text("#!/usr/bin/env python3\nprint('hi')\n", encoding="utf-8")
        script.chmod(0o755)
        policy = SandboxPolicy.for_execution(
            workspace, home_dir=_TEST_HOME, executables={"plain": script}
        )

        # Must not raise and must not add any bind beyond the per-name one.
        argv = build_sandbox_argv(policy, ["/bin/true"], executable=STUB_BWRAP)

        assert str(script.parent.resolve()) not in argv

    def test_editable_install_raises_a_clear_configuration_error(self, workspace, tmp_path):
        venv_root = tmp_path / "venv"
        script = _build_venv_console_script(venv_root, "mytool", editable=True)
        policy = SandboxPolicy.for_execution(
            workspace, home_dir=_TEST_HOME, executables={"mytool": script}
        )

        with pytest.raises(SandboxUnsupportedExecutableError, match="editable"):
            build_sandbox_argv(policy, ["/bin/true"], executable=STUB_BWRAP)

    def test_editable_install_is_refused_before_bwrap_is_ever_spawned(
        self, workspace, tmp_path, monkeypatch
    ):
        """The configuration error must surface at build time, not as a
        confusing runtime failure inside an already-spawned sandbox."""
        venv_root = tmp_path / "venv"
        script = _build_venv_console_script(venv_root, "mytool", editable=True)
        policy = SandboxPolicy.for_execution(
            workspace, home_dir=_TEST_HOME, executables={"mytool": script}
        )
        monkeypatch.setattr(sandbox_module, "resolve_sandbox_executable", lambda: STUB_BWRAP)

        def _fail_if_called(*args, **kwargs):
            raise AssertionError("bwrap must not be spawned when the grant is refused")

        monkeypatch.setattr(sandbox_module.subprocess, "Popen", _fail_if_called)

        with pytest.raises(SandboxUnsupportedExecutableError):
            run_sandboxed(["/bin/true"], policy)

    def test_editable_dependency_sharing_a_venv_does_not_block_an_unrelated_command(
        self, workspace, tmp_path
    ):
        """An editable *sibling* package in the same venv must not disqualify
        a regularly-installed command that happens to share the venv."""
        venv_root = tmp_path / "venv"
        script = _build_venv_console_script(venv_root, "mytool", editable=False)
        site_packages = next((venv_root / "lib").glob("python*/site-packages"))
        unrelated_dist_info = site_packages / "some-other-lib-2.0.dist-info"
        unrelated_dist_info.mkdir()
        (unrelated_dist_info / "entry_points.txt").write_text(
            "[console_scripts]\nother-cli = some_other_lib.cli:main\n",
            encoding="utf-8",
        )
        (unrelated_dist_info / "direct_url.json").write_text(
            '{"url": "file:///host/other-src", "dir_info": {"editable": true}}',
            encoding="utf-8",
        )
        policy = SandboxPolicy.for_execution(
            workspace, home_dir=_TEST_HOME, executables={"mytool": script}
        )

        argv = build_sandbox_argv(policy, ["/bin/true"], executable=STUB_BWRAP)

        assert str(venv_root.resolve()) in argv


@requires_sandbox
class TestExecutableGrantsConfinement:
    """The grant makes a tool invocable by name -- and nothing more."""

    def test_granted_tool_is_invocable_by_its_command_name(self, workspace, versioned_tool):
        policy = SandboxPolicy.for_execution(
            workspace, home_dir=_TEST_HOME, executables={"mytool": versioned_tool}
        )

        result = run_sandboxed(["/bin/sh", "-c", "mytool"], policy)

        assert result.returncode == 0
        assert "ran 1.2.3" in result.stdout

    def test_without_the_grant_the_same_tool_is_absent(self, workspace, versioned_tool):
        """Proves the grant is what confers reach, not some ambient host leak."""
        policy = SandboxPolicy.for_execution(
            workspace, home_dir=_TEST_HOME, readable_paths=[versioned_tool.resolve()]
        )

        result = run_sandboxed(["/bin/sh", "-c", "mytool"], policy)

        assert result.returncode != 0
        assert "ran 1.2.3" not in result.stdout

    def test_grant_exposes_only_the_named_binary_not_its_host_directory(
        self, workspace, versioned_tool
    ):
        """Sibling versions live beside the binary and must stay out of reach."""
        policy = SandboxPolicy.for_execution(
            workspace, home_dir=_TEST_HOME, executables={"mytool": versioned_tool}
        )
        executable_dir = sandbox_module._SANDBOX_EXECUTABLE_DIR

        result = run_sandboxed(["/bin/sh", "-c", f"ls {executable_dir}"], policy)

        assert result.stdout.split() == ["mytool"]

    def test_granted_tool_is_not_writable(self, workspace, versioned_tool):
        policy = SandboxPolicy.for_execution(
            workspace, home_dir=_TEST_HOME, executables={"mytool": versioned_tool}
        )
        destination = f"{sandbox_module._SANDBOX_EXECUTABLE_DIR}/mytool"

        result = run_sandboxed(["/bin/sh", "-c", f"echo tampered > {destination}"], policy)

        assert result.returncode != 0
        assert "tampered" not in versioned_tool.read_text()


@requires_sandbox
class TestExecutableGrantVenvConfinement:
    """bug-023, proven against a live sandbox rather than only the argv shape."""

    def test_the_venv_is_reachable_so_the_scripts_interpreter_and_its_dependents_run(
        self, workspace, tmp_path
    ):
        venv_root = tmp_path / "venv"
        bin_dir = venv_root / "bin"
        lib_dir = venv_root / "lib" / "site-packages"
        bin_dir.mkdir(parents=True)
        lib_dir.mkdir(parents=True)
        (venv_root / "pyvenv.cfg").write_text("home = /usr/bin\n", encoding="utf-8")
        (lib_dir / "marker.txt").write_text("reached-site-packages\n", encoding="utf-8")

        # A stand-in for a venv's own interpreter: what matters for this proof
        # is only that it lives inside the venv (so `_venv_root` finds it) and
        # that it needs a sibling file elsewhere under the venv root to run
        # successfully, exactly like a real interpreter needs its
        # site-packages.
        interpreter = bin_dir / "pyshim"
        interpreter.write_text(
            '#!/bin/sh\ncat "$(dirname "$0")/../lib/site-packages/marker.txt"\n',
            encoding="utf-8",
        )
        interpreter.chmod(0o755)

        script = bin_dir / "mytool"
        script.write_text(f"#!{interpreter}\n", encoding="utf-8")
        script.chmod(0o755)

        policy = SandboxPolicy.for_execution(
            workspace, home_dir=_TEST_HOME, executables={"mytool": script}
        )

        result = run_sandboxed(["/bin/sh", "-c", "mytool"], policy)

        assert result.returncode == 0, result.stderr
        assert "reached-site-packages" in result.stdout

    def test_the_venv_bind_is_read_only(self, workspace, tmp_path):
        venv_root = tmp_path / "venv"
        bin_dir = venv_root / "bin"
        bin_dir.mkdir(parents=True)
        (venv_root / "pyvenv.cfg").write_text("home = /usr/bin\n", encoding="utf-8")

        interpreter = bin_dir / "pyshim"
        interpreter.write_text("#!/bin/sh\necho ran\n", encoding="utf-8")
        interpreter.chmod(0o755)

        script = bin_dir / "mytool"
        script.write_text(f"#!{interpreter}\n", encoding="utf-8")
        script.chmod(0o755)

        policy = SandboxPolicy.for_execution(
            workspace, home_dir=_TEST_HOME, executables={"mytool": script}
        )
        target = venv_root / "bin" / "new.txt"

        result = run_sandboxed(["/bin/sh", "-c", f"echo tampered > {target}"], policy)

        assert result.returncode != 0
        assert not target.exists()

    def test_a_symlinked_interpreter_resolving_outside_the_venv_is_reachable(
        self, workspace, tmp_path
    ):
        """bug-026, proven against a live sandbox rather than only the argv
        shape: a `uv venv`-shaped venv whose own interpreter symlinks out to
        an external toolchain must be runnable too, not just the ordinary
        in-venv-file shape :class:`TestExecutableGrantVenvConfinement` above
        already covers for bug-023."""
        script, _venv_root, _toolchain_root = _build_venv_with_symlinked_interpreter(tmp_path)
        policy = SandboxPolicy.for_execution(
            workspace, home_dir=_TEST_HOME, executables={"mytool": script}
        )

        result = run_sandboxed(["/bin/sh", "-c", "mytool"], policy)

        assert result.returncode == 0, result.stderr
        assert "reached-toolchain-lib" in result.stdout


@requires_sandbox
class TestEnvironmentAndNetworkConfinement:
    """No ambient environment, secrets, or egress."""

    def test_host_environment_is_not_inherited(self, workspace, monkeypatch):
        monkeypatch.setenv("ARTALIZED_TEST_HOST_SECRET", "leaked-value")
        policy = SandboxPolicy.for_execution(workspace, home_dir=_TEST_HOME, env=_PATH_ENV)

        result = run_sandboxed(["/usr/bin/env"], policy)

        assert "leaked-value" not in result.stdout
        assert "ARTALIZED_TEST_HOST_SECRET" not in result.stdout

    def test_only_explicitly_injected_variables_are_visible(self, workspace, monkeypatch):
        monkeypatch.setenv("HOST_ONLY", "host")
        policy = SandboxPolicy.for_execution(
            workspace, home_dir=_TEST_HOME, env={**_PATH_ENV, "INJECTED_SECRET": "granted"}
        )

        result = run_sandboxed(["/usr/bin/env"], policy)

        assert "INJECTED_SECRET=granted" in result.stdout
        assert "HOST_ONLY" not in result.stdout

    def test_network_egress_is_denied_without_a_grant(self, workspace):
        policy = SandboxPolicy.for_execution(workspace, home_dir=_TEST_HOME, env=_PATH_ENV)

        result = run_sandboxed(["/usr/bin/getent", "hosts", "example.com"], policy)

        assert result.returncode != 0

    def test_loopback_only_interface_under_denial(self, workspace):
        policy = SandboxPolicy.for_execution(workspace, home_dir=_TEST_HOME, env=_PATH_ENV)

        result = run_sandboxed(["/bin/sh", "-c", "cat /proc/net/dev | grep -c ':'"], policy)

        assert result.stdout.strip() == "1"


_NESTED_LAUNCH_SCRIPT = """
import resource, sys
sys.path[:0] = {import_path!r}
from pathlib import Path
from artalized_pipeline.sandbox import SandboxLimits, SandboxPolicy, run_extension

workspace = Path({workspace!r})
policy = SandboxPolicy.for_execution(
    workspace, home_dir=workspace, limits=SandboxLimits(memory_bytes={requested_bytes})
)
completed = run_extension(
    [sys.executable, "-c", "import resource; print(resource.getrlimit(resource.RLIMIT_AS)[1])"],
    policy,
    enforced=False,
)
print(completed.returncode, completed.stdout.strip())
"""


class TestNestedLaunch:
    """A launch from inside a process that already carries a lower hard limit."""

    def test_a_request_above_the_inherited_hard_limit_is_clamped_not_refused(self, tmp_path):
        inherited_bytes = 4 * 1024**3
        requested_bytes = 8 * 1024**3
        script = _NESTED_LAUNCH_SCRIPT.format(
            import_path=sys.path, workspace=str(tmp_path), requested_bytes=requested_bytes
        )

        def lower_hard_limit() -> None:
            resource.setrlimit(resource.RLIMIT_AS, (inherited_bytes, inherited_bytes))

        outer = subprocess.run(
            [sys.executable, "-c", script],
            capture_output=True,
            text=True,
            timeout=120,
            preexec_fn=lower_hard_limit,
        )

        assert outer.returncode == 0, outer.stderr
        assert outer.stdout.strip().endswith(f"0 {inherited_bytes}")


_READ_LIMITS = """
import resource, subprocess, sys
print(resource.getrlimit(resource.RLIMIT_CPU) == resource.getrlimit(resource.RLIMIT_AS) == (-1, -1))
read_score = "print(open('/proc/self/oom_score_adj').read().strip())"
print(open('/proc/self/oom_score_adj').read().strip())
sys.stdout.flush()
subprocess.run([sys.executable, "-c", read_score], start_new_session=True)
"""


class TestAnExecutionWithoutLimits:
    """REQ-PLATFORM-087, on a host where no control group can be created."""

    @pytest.fixture(autouse=True)
    def _no_control_group(self, monkeypatch):
        monkeypatch.setattr(memory_control_group, "step_group_parent", lambda pid="self": None)

    def _read(self, workspace, mode: str) -> list[str]:
        policy = SandboxPolicy.for_execution(workspace, home_dir=_TEST_HOME, env=_PATH_ENV)
        command = ["/usr/bin/python3", "-c", _READ_LIMITS]
        completed = run_extension(command, policy, enforced=mode == "enforced")
        assert completed.returncode == 0, completed.stderr
        return completed.stdout.split()

    @pytest.mark.parametrize("mode", [pytest.param("enforced", marks=requires_sandbox), "disabled"])
    def test_no_rlimit_is_set_and_every_process_is_ended_before_the_engine(self, workspace, mode):
        inherited = [
            resource.getrlimit(limit) for limit in (resource.RLIMIT_CPU, resource.RLIMIT_AS)
        ]
        if inherited != [(resource.RLIM_INFINITY, resource.RLIM_INFINITY)] * 2:
            pytest.skip("this test process runs under an rlimit itself")
        own_score = int(Path("/proc/self/oom_score_adj").read_text())
        expected = str(min(own_score + 500, 1000))

        assert self._read(workspace, mode) == ["True", expected, expected]

    def test_output_about_memory_is_not_blamed_on_a_limit(self, workspace):
        policy = SandboxPolicy.for_execution(workspace, home_dir=_TEST_HOME, env=_PATH_ENV)
        command = ["/bin/sh", "-c", "echo out of memory >&2; exit 1"]

        completed = run_extension(command, policy, enforced=False)

        assert not shows_address_space_breach(completed.returncode, completed.stderr)

    def test_a_budget_without_a_limit_never_expires(self):
        budget = WallClockBudget(None, clock=iter([0.0, 1e9, 2e9, 3e9]).__next__)

        assert budget.remaining_seconds() is None
        assert not budget.expired()

    def test_an_error_of_the_awaited_work_ends_the_guard(self, workspace):
        """Without a deadline, a timeout raised by the work itself must not be retried forever."""

        async def run() -> None:
            policy = SandboxPolicy.for_execution(workspace, home_dir=_TEST_HOME, env=_PATH_ENV)
            process = await spawn_extension(["/bin/true"], policy, enforced=False)

            async def fail() -> None:
                raise TimeoutError("the work's own timeout")

            await asyncio.wait_for(guard_wall_clock(fail(), process, policy.limits), timeout=20)

        with pytest.raises(TimeoutError, match="the work's own timeout"):
            asyncio.run(run())

    def test_the_caller_can_still_end_it(self, workspace):
        policy = SandboxPolicy.for_execution(workspace, home_dir=_TEST_HOME, env=_PATH_ENV)

        with pytest.raises(SandboxLimitExceeded, match="disk is full"):
            run_extension(
                ["/bin/sleep", "30"], policy, enforced=False, abort_probe=lambda: "disk is full"
            )

    def test_work_with_a_time_limit_of_its_own_keeps_it(self):
        assert SandboxLimits().within_wall_clock(300).wall_clock_seconds == 300
        assert SandboxLimits(wall_clock_seconds=5).within_wall_clock(300).wall_clock_seconds == 5
        assert (
            SandboxLimits(wall_clock_seconds=900).within_wall_clock(300).wall_clock_seconds == 300
        )


@requires_sandbox
class TestResourceLimits:
    """Configured CPU, memory, and wall-clock limits."""

    def test_cpu_limit_terminates_a_spinning_extension(self, workspace):
        policy = SandboxPolicy.for_execution(
            workspace,
            home_dir=_TEST_HOME,
            env=_PATH_ENV,
            limits=SandboxLimits(cpu_seconds=1, wall_clock_seconds=60),
        )

        result = run_sandboxed(["/bin/sh", "-c", "while :; do :; done"], policy)

        assert result.returncode != 0
        assert classify_limit_failure(result.returncode) == "cpu"

    def test_wall_clock_limit_terminates_a_sleeping_extension(self, workspace):
        policy = SandboxPolicy.for_execution(
            workspace,
            home_dir=_TEST_HOME,
            env=_PATH_ENV,
            limits=SandboxLimits(wall_clock_seconds=1),
        )

        with pytest.raises(SandboxLimitExceeded) as excinfo:
            run_sandboxed(["/bin/sh", "-c", "sleep 30"], policy)

        assert excinfo.value.limit == "wall_clock"
        assert "wall-clock" in str(excinfo.value)

    def test_memory_limit_denies_a_ballooning_allocation(self, workspace):
        policy = SandboxPolicy.for_execution(
            workspace,
            home_dir=_TEST_HOME,
            env=_PATH_ENV,
            limits=SandboxLimits(memory_bytes=64 * 1024 * 1024, wall_clock_seconds=60),
        )

        result = run_sandboxed(
            [
                "/usr/bin/python3",
                "-c",
                "b = bytearray()\nwhile True:\n    b.extend(bytearray(10_000_000))",
            ],
            policy,
        )

        assert result.returncode != 0
        assert indicates_memory_exhaustion(result.stdout + result.stderr)

    def test_a_terminated_extension_does_not_disturb_a_concurrent_run(self, workspace, tmp_path):
        neighbour_workspace = tmp_path / "neighbour"
        neighbour_workspace.mkdir()
        runaway = SandboxPolicy.for_execution(
            workspace,
            home_dir=_TEST_HOME,
            env=_PATH_ENV,
            limits=SandboxLimits(wall_clock_seconds=1),
        )
        neighbour = SandboxPolicy.for_execution(
            neighbour_workspace, home_dir=_TEST_HOME, env=_PATH_ENV
        )

        with pytest.raises(SandboxLimitExceeded):
            run_sandboxed(["/bin/sh", "-c", "sleep 30"], runaway)
        survivor = run_sandboxed(
            ["/bin/sh", "-c", "echo neighbour-ok > done.txt && echo alive"], neighbour
        )

        assert survivor.returncode == 0
        assert survivor.stdout.strip() == "alive"
        assert (neighbour_workspace / "done.txt").exists()

    def test_wall_clock_kill_reaps_grandchildren(self, workspace):
        marker = workspace / "grandchild-alive.txt"
        policy = SandboxPolicy.for_execution(
            workspace,
            home_dir=_TEST_HOME,
            env=_PATH_ENV,
            limits=SandboxLimits(wall_clock_seconds=1),
        )

        with pytest.raises(SandboxLimitExceeded):
            run_sandboxed(
                [
                    "/bin/sh",
                    "-c",
                    f"(sleep 10; echo escaped > {marker}) & sleep 30",
                ],
                policy,
            )

        assert not marker.exists()


@requires_sandbox
class TestStreamingSandbox:
    """The asyncio spawn path used by streaming node execution."""

    def test_streamed_output_is_confined_to_the_workspace(self, workspace):
        policy = SandboxPolicy.for_execution(workspace, home_dir=_TEST_HOME, env=_PATH_ENV)

        async def _run():
            process = await spawn_sandboxed(["/bin/sh", "-c", "pwd"], policy)
            stdout, _ = await process.communicate()
            return stdout.decode()

        assert asyncio.run(_run()).strip() == str(workspace.resolve())

    def test_wall_clock_guard_terminates_a_hung_stream(self, workspace):
        policy = SandboxPolicy.for_execution(
            workspace,
            home_dir=_TEST_HOME,
            env=_PATH_ENV,
            limits=SandboxLimits(wall_clock_seconds=1),
        )

        async def _run():
            process = await spawn_sandboxed(["/bin/sh", "-c", "sleep 30"], policy)
            return await guard_wall_clock(process.communicate(), process, policy.limits)

        with pytest.raises(SandboxLimitExceeded) as excinfo:
            asyncio.run(_run())

        assert excinfo.value.limit == "wall_clock"


class TestWallClockBudgetExcludesHumanWaits:
    """The wall clock bounds running time, never a human's deliberation.

    A node parked on the engine's HITL channel consumes nothing, and the
    platform's "Human-in-the-Loop by Design" principle makes that wait
    unbounded. These tests pin the boundary between the two so a future change
    cannot quietly put a deadline back on a person.
    """

    def _budget_at(self, limit: float, clock_values: list[float]) -> WallClockBudget:
        """Return a budget driven by a scripted clock, so no test sleeps."""
        ticks = iter(clock_values)
        last = [clock_values[0]]

        def fake_clock() -> float:
            try:
                last[0] = next(ticks)
            except StopIteration:
                pass
            return last[0]

        return WallClockBudget(limit, clock=fake_clock)

    def test_running_time_counts_against_the_ceiling(self):
        budget = self._budget_at(10.0, [0.0, 4.0, 12.0])

        assert budget.elapsed_seconds() == 4.0
        assert budget.expired() is True

    def test_time_inside_a_pause_is_credited_back(self):
        # start=0, pause opens at 1, closes at 100, then read at 101.
        budget = self._budget_at(10.0, [0.0, 1.0, 100.0, 101.0])
        budget.begin_pause()
        budget.end_pause()

        # 101s elapsed, 99s of it a human wait, so only 2s were consumed.
        assert budget.elapsed_seconds() == pytest.approx(2.0)
        assert budget.expired() is False

    def test_a_budget_never_expires_while_still_paused(self):
        budget = self._budget_at(1.0, [0.0, 1.0, 9999.0])
        budget.begin_pause()

        assert budget.paused is True
        assert budget.expired() is False, (
            "a node waiting on a human must never be declared over its "
            "wall-clock ceiling while the wait is still in progress"
        )

    def test_nested_pauses_credit_the_window_once(self):
        budget = self._budget_at(10.0, [0.0, 1.0, 50.0, 51.0, 52.0])
        budget.begin_pause()
        budget.begin_pause()
        budget.end_pause()
        assert budget.paused is True, "the outer pause must still hold"
        budget.end_pause()

        assert budget.paused is False

    def test_an_unmatched_resume_does_not_corrupt_the_budget(self):
        budget = self._budget_at(10.0, [0.0, 1.0, 2.0])
        budget.end_pause()

        assert budget.paused is False
        assert budget.remaining_seconds() > 0

    def test_a_blocking_run_credits_a_human_wait_back(self):
        """bug-013: the synchronous path honours the same exclusion.

        The blocking executors cannot run the async watcher, so they hand the
        ceiling a probe instead. This pins that the probe is consulted between
        collection slices rather than the raw elapsed time being enforced.
        """
        policy = SandboxPolicy.for_execution(Path("/tmp"), home_dir=_TEST_HOME, env=_PATH_ENV)
        limits = SandboxLimits(wall_clock_seconds=1)

        result = run_extension(
            ["/bin/sh", "-c", "sleep 3; echo survived"],
            replace(policy, limits=limits),
            enforced=False,
            human_wait_probe=lambda: True,
        )

        assert "survived" in result.stdout

    def test_a_background_command_ends_with_an_unconfined_run_that_finished(self):
        """No pid namespace ends it here, and its own session keeps it out of a group kill."""
        result = run_extension(
            ["/bin/sh", "-c", "setsid sleep 300 >/dev/null 2>&1 & echo $!"],
            SandboxPolicy.for_execution(Path("/tmp"), home_dir=_TEST_HOME, env=_PATH_ENV),
            enforced=False,
        )

        background_pid = int(result.stdout)
        survived = is_running(background_pid)
        if survived:
            os.kill(background_pid, signal.SIGKILL)
        assert result.returncode == 0
        assert not survived

    def test_an_unreadable_probe_never_re_arms_the_deadline(self):
        """A probe that cannot tell must leave the pause state untouched.

        A transient database error read as "the human answered" would re-arm
        the deadline against a wait still in progress.
        """
        answers = iter([True, None, None, None, None])

        result = run_extension(
            ["/bin/sh", "-c", "sleep 3; echo survived"],
            replace(
                SandboxPolicy.for_execution(Path("/tmp"), home_dir=_TEST_HOME, env=_PATH_ENV),
                limits=SandboxLimits(wall_clock_seconds=1),
            ),
            enforced=False,
            human_wait_probe=lambda: next(answers, None),
        )

        assert "survived" in result.stdout

    def test_stdin_is_delivered_once_across_sliced_collection(self):
        """bug-015: stdin plus a probe must not crash the sliced collection.

        Collection is re-entered once per slice, and CPython refuses a second
        ``communicate`` that carries input. The input must therefore be handed
        over on the first slice only -- and still arrive intact.
        """
        policy = replace(
            SandboxPolicy.for_execution(Path("/tmp"), home_dir=_TEST_HOME, env=_PATH_ENV),
            limits=SandboxLimits(wall_clock_seconds=1),
        )

        result = run_extension(
            ["/bin/sh", "-c", "cat; sleep 3; echo survived"],
            policy,
            enforced=False,
            input_text="hello\n",
            human_wait_probe=lambda: True,
        )

        assert result.stdout.count("hello") == 1, (
            "the child must receive the supplied stdin exactly once"
        )
        assert "survived" in result.stdout

    def test_stdin_larger_than_the_pipe_buffer_survives_slicing(self):
        """bug-016: a write that spans slice boundaries must still complete.

        Anything past the ~64KB pipe buffer cannot be written in one go, so the
        slice boundary lands mid-write. Handing stdin to ``communicate`` would
        drop the remainder and never close the pipe on CPython below 3.14,
        starving the child forever; the dedicated writer must deliver every
        byte and let the run finish.
        """
        payload_size = 256 * 1024
        policy = replace(
            SandboxPolicy.for_execution(Path("/tmp"), home_dir=_TEST_HOME, env=_PATH_ENV),
            limits=SandboxLimits(wall_clock_seconds=1),
        )

        result = run_extension(
            ["/bin/sh", "-c", "sleep 2; wc -c"],
            policy,
            enforced=False,
            input_text="x" * payload_size,
            human_wait_probe=lambda: True,
        )

        assert int(result.stdout.strip()) == payload_size, (
            "the child must receive every byte of a buffer-spanning stdin"
        )

    def test_stdin_with_an_idle_probe_still_hits_the_ceiling(self):
        """The expiry path must raise SandboxLimitExceeded, not ValueError."""
        policy = replace(
            SandboxPolicy.for_execution(Path("/tmp"), home_dir=_TEST_HOME, env=_PATH_ENV),
            limits=SandboxLimits(wall_clock_seconds=1),
        )

        with pytest.raises(SandboxLimitExceeded) as excinfo:
            run_extension(
                ["/bin/sh", "-c", "cat; sleep 30; echo survived"],
                policy,
                enforced=False,
                input_text="hello\n",
                human_wait_probe=lambda: False,
            )

        assert excinfo.value.limit == "wall_clock"

    @requires_sandbox
    def test_a_paused_execution_outlives_its_wall_clock_ceiling(self):
        """The regression bug-001 names: a HITL wait must not be terminated."""
        policy = SandboxPolicy.for_execution(Path("/tmp"), home_dir=_TEST_HOME, env=_PATH_ENV)
        limits = SandboxLimits(wall_clock_seconds=1)

        async def scenario() -> str:
            proc = await spawn_sandboxed(
                ["/bin/sh", "-c", "sleep 3; echo survived"],
                replace(policy, limits=limits),
                stdout=asyncio.subprocess.PIPE,
            )
            budget = WallClockBudget(limits.wall_clock_seconds)
            budget.begin_pause()

            async def _drain() -> str:
                out = await proc.stdout.read()
                await proc.wait()
                return out.decode()

            async def _resume_after_the_ceiling() -> None:
                # Ends the human wait well past the 1s ceiling; without the
                # credit the guard would already have killed the process.
                await asyncio.sleep(2.5)
                budget.end_pause()

            drained, _ = await asyncio.gather(
                guard_wall_clock(_drain(), proc, limits, budget=budget),
                _resume_after_the_ceiling(),
            )
            return drained

        assert "survived" in asyncio.run(scenario())


class TestDisabledModeStillBoundsAnExecution:
    """`disabled` drops isolation, not the ceilings (bug-009).

    An operator turning confinement off on a host that cannot provide user
    namespaces would otherwise silently lose every protection against a
    runaway node -- on exactly the hosts least able to absorb one.
    """

    def test_unconfined_run_still_enforces_the_wall_clock(self):
        policy = SandboxPolicy.for_execution(Path("/tmp"), home_dir=_TEST_HOME, env=_PATH_ENV)
        limits = SandboxLimits(wall_clock_seconds=1)

        with pytest.raises(SandboxLimitExceeded) as excinfo:
            run_extension(
                ["/bin/sh", "-c", "sleep 30"],
                replace(policy, limits=limits),
                enforced=False,
            )

        assert excinfo.value.limit == "wall_clock"

    def test_unconfined_spawn_applies_the_resource_preexec(self):
        """An unconfined spawn still starts its own process group.

        That is what lets the caller's wall-clock kill reach the whole tree
        rather than only the immediate child.
        """
        policy = SandboxPolicy.for_execution(Path("/tmp"), home_dir=_TEST_HOME, env=_PATH_ENV)

        async def scenario() -> str:
            proc = await spawn_extension(
                ["/bin/sh", "-c", "echo $$; ps -o pgid= -p $$"],
                policy,
                enforced=False,
                stdout=asyncio.subprocess.PIPE,
            )
            out = await proc.stdout.read()
            await proc.wait()
            return out.decode()

        output = asyncio.run(scenario()).split()
        assert output[0] == output[1], (
            "an unconfined extension must lead its own process group so a "
            "wall-clock kill reaps its children too"
        )

    def test_unconfined_spawn_streams_a_line_longer_than_64_kib(self):
        """A single stdout line over asyncio's 64 KiB default is read whole.

        Regression: a script node printing one 70 000-character line failed with
        "Separator is not found, and chunk exceed the limit".
        """
        policy = SandboxPolicy.for_execution(Path("/tmp"), home_dir=_TEST_HOME, env=_PATH_ENV)
        line_length = 200_000

        async def scenario() -> bytes:
            proc = await spawn_extension(
                ["/bin/sh", "-c", f"head -c {line_length} /dev/zero | tr '\\0' B; echo"],
                policy,
                enforced=False,
                stdout=asyncio.subprocess.PIPE,
            )
            line = await proc.stdout.readline()
            await proc.wait()
            return line

        assert asyncio.run(scenario()).rstrip(b"\n") == b"B" * line_length


_HARNESS_VARIABLES = ("ARTALIZED_SANDBOX", "ARTALIZED_PACK_SOURCE", "PYTHONPATH")

_HARNESS_ABSENCE_SUITE = """
import os


def test_the_harness_variables_are_absent_from_the_environment():
    present = [name for name in {names!r} if name in os.environ]
    assert present == []
"""


@pytest.fixture
def polluted_ambient_environment(monkeypatch):
    """Export the harness variables a sandbox-disabled server hands its children."""
    for name in _HARNESS_VARIABLES:
        monkeypatch.setenv(name, f"/harness/{name.lower()}")


class TestDisabledModeShellEnvironment:
    """A disabled sandbox hands a shell the allowlist, never the server's environment.

    Agent nodes reach a shell through :func:`run_extension` (non-streaming) and
    :func:`spawn_extension` (streaming); both unconfined branches build their
    environment from ``unconfined_env``, and each is exercised here.
    """

    @staticmethod
    def _shell_environment(output: str) -> dict[str, str]:
        return dict(line.split("=", 1) for line in output.splitlines() if "=" in line)

    def test_run_extension_shell_sees_no_harness_variable(
        self, workspace, polluted_ambient_environment
    ):
        policy = SandboxPolicy.for_execution(workspace, home_dir=_TEST_HOME)

        result = run_extension(["/bin/sh", "-c", "env"], policy, enforced=False)

        shell_environment = self._shell_environment(result.stdout)
        assert not set(_HARNESS_VARIABLES) & set(shell_environment)
        assert "/harness/" not in result.stdout
        assert shell_environment["HOME"] == str(_TEST_HOME.resolve())

    def test_spawn_extension_shell_sees_no_harness_variable(
        self, workspace, polluted_ambient_environment
    ):
        policy = SandboxPolicy.for_execution(workspace, home_dir=_TEST_HOME)

        async def scenario() -> str:
            proc = await spawn_extension(
                ["/bin/sh", "-c", "env"],
                policy,
                enforced=False,
                stdout=asyncio.subprocess.PIPE,
            )
            output = await proc.stdout.read()
            await proc.wait()
            return output.decode()

        output = asyncio.run(scenario())

        shell_environment = self._shell_environment(output)
        assert not set(_HARNESS_VARIABLES) & set(shell_environment)
        assert "/harness/" not in output
        assert shell_environment["HOME"] == str(_TEST_HOME.resolve())

    def test_a_suite_asserting_the_harness_is_absent_passes_under_a_polluted_server(
        self, workspace, polluted_ambient_environment
    ):
        """AC-006 guard: a suite run in a node shell sees the clean environment."""
        suite = workspace / "test_harness_absence.py"
        suite.write_text(_HARNESS_ABSENCE_SUITE.format(names=_HARNESS_VARIABLES), encoding="utf-8")
        policy = SandboxPolicy.for_execution(workspace, home_dir=_TEST_HOME)

        result = run_extension(
            [sys.executable, "-m", "pytest", "-p", "no:cacheprovider", "-q", str(suite)],
            policy,
            enforced=False,
        )

        assert result.returncode == 0, result.stdout + result.stderr


class TestCallerSuppliedAbortProbe:
    """A ceiling only the caller can measure still ends the run (arch-004).

    The sandbox can express a wall clock and per-process rlimits. Bytes written
    to a staging directory it cannot see, so a caller that measures them hands
    the verdict back through an abort probe and the sandbox kills the process
    group exactly as it does on a wall-clock breach.
    """

    def test_a_probe_that_reports_a_breach_terminates_the_execution(self):
        policy = SandboxPolicy.for_execution(Path("/tmp"), home_dir=_TEST_HOME, env=_PATH_ENV)

        with pytest.raises(SandboxLimitExceeded) as excinfo:
            run_extension(
                ["/bin/sh", "-c", "sleep 30"],
                replace(policy, limits=SandboxLimits(wall_clock_seconds=60)),
                enforced=False,
                abort_probe=lambda: "the staged clone passed its ceiling",
            )

        assert excinfo.value.limit == "abort"
        assert "staged clone" in str(excinfo.value)

    def test_a_probe_that_reports_nothing_leaves_the_execution_alone(self):
        policy = SandboxPolicy.for_execution(Path("/tmp"), home_dir=_TEST_HOME, env=_PATH_ENV)

        completed = run_extension(
            ["/bin/sh", "-c", "sleep 2; echo done"],
            replace(policy, limits=SandboxLimits(wall_clock_seconds=60)),
            enforced=False,
            abort_probe=lambda: None,
        )

        assert completed.returncode == 0
        assert completed.stdout.strip() == "done"


class TestSandboxSetupFailureIsDistinguished:
    """A bwrap that never started is not an extension that failed (bug-005)."""

    def test_a_bwrap_diagnostic_is_recognised(self):
        assert (
            describe_setup_failure(
                1, "bwrap: Creating new namespace failed: Operation not permitted"
            )
            is not None
        )

    def test_an_ordinary_non_zero_exit_is_not_a_setup_failure(self):
        assert describe_setup_failure(1, "ValueError: bad input") is None

    def test_a_successful_exit_is_never_a_setup_failure(self):
        assert describe_setup_failure(0, "bwrap: something") is None


class TestStartupAvailabilityGate:
    """Enforced mode refuses to start on a host that cannot confine (bug-004)."""

    def test_require_sandbox_available_passes_on_a_capable_host(self):
        if not _SANDBOX_AVAILABLE:
            pytest.skip("host lacks a usable bubblewrap sandbox")
        require_sandbox_available()

    def test_require_sandbox_available_raises_when_bwrap_is_absent(self, monkeypatch):
        monkeypatch.setattr(shutil, "which", lambda _name: None)

        with pytest.raises(SandboxUnavailableError):
            require_sandbox_available()

    def test_a_missing_bwrap_message_carries_the_distribution_command_and_the_recheck(
        self, monkeypatch
    ):
        monkeypatch.setattr(
            "artalized_pipeline.sandbox_prerequisite.detect_distribution_family",
            lambda: "debian",
        )
        monkeypatch.setattr(shutil, "which", lambda _name: None)

        with pytest.raises(SandboxUnavailableError) as raised:
            require_sandbox_available()

        assert "sudo apt install bubblewrap" in str(raised.value)
        assert "artalized doctor" in str(raised.value)

    def test_an_unusable_namespace_message_carries_the_hint_and_the_recheck(self, monkeypatch):
        monkeypatch.setattr(
            "artalized_pipeline.sandbox_prerequisite.detect_distribution_family",
            lambda: "fedora",
        )
        monkeypatch.setattr(shutil, "which", lambda _name: "/usr/bin/bwrap")
        monkeypatch.setattr(sandbox_module, "sandbox_available", lambda *, refresh=False: False)

        with pytest.raises(SandboxUnavailableError) as raised:
            require_sandbox_available()

        assert "sudo dnf install bubblewrap" in str(raised.value)
        assert "user.max_user_namespaces" in str(raised.value)
        assert "artalized doctor" in str(raised.value)

    def test_the_engine_startup_refusal_names_the_step_and_keeps_the_full_remedy(self, monkeypatch):
        from artalized_pipeline.engine import PipelineStartupError, _validate_sandbox_startup
        from artalized_pipeline.engine_config import SandboxSettings

        monkeypatch.setattr(
            "artalized_pipeline.sandbox_prerequisite.detect_distribution_family",
            lambda: "arch",
        )
        monkeypatch.setattr(shutil, "which", lambda _name: None)

        with pytest.raises(PipelineStartupError) as raised:
            _validate_sandbox_startup(SandboxSettings())

        message = str(raised.value)
        assert "extension sandbox is unavailable" in message
        assert "sudo pacman -S bubblewrap" in message
        assert "artalized doctor" in message
        assert "ARTALIZED_SANDBOX=disabled" in message

    def test_the_probe_verdict_is_cached_across_calls(self, monkeypatch):
        calls: list[int] = []
        monkeypatch.setattr(sandbox_module, "_availability_cache", None, raising=False)
        monkeypatch.setattr(
            sandbox_module,
            "_probe_sandbox",
            lambda: (calls.append(1), True)[1],
        )

        assert sandbox_available() is True
        assert sandbox_available() is True
        assert len(calls) == 1, (
            "the probe builds a real namespace, so it must be paid once per "
            "process rather than per spawn"
        )


class TestMergeGitConfigEnv:
    def test_appends_after_existing_entries_and_rewrites_count(self):
        existing = {
            "GIT_CONFIG_COUNT": "1",
            "GIT_CONFIG_KEY_0": "a.b",
            "GIT_CONFIG_VALUE_0": "one",
            "OTHER": "kept",
        }

        merged = merge_git_config_env(existing, (("c.d", "two"), ("e.f", "three")))

        assert merged["GIT_CONFIG_COUNT"] == "3"
        assert (merged["GIT_CONFIG_KEY_0"], merged["GIT_CONFIG_VALUE_0"]) == ("a.b", "one")
        assert (merged["GIT_CONFIG_KEY_1"], merged["GIT_CONFIG_VALUE_1"]) == ("c.d", "two")
        assert (merged["GIT_CONFIG_KEY_2"], merged["GIT_CONFIG_VALUE_2"]) == ("e.f", "three")
        assert merged["OTHER"] == "kept"

    def test_starts_at_zero_without_an_existing_channel(self):
        merged = merge_git_config_env({}, (("c.d", "two"),))

        assert merged == {
            "GIT_CONFIG_COUNT": "1",
            "GIT_CONFIG_KEY_0": "c.d",
            "GIT_CONFIG_VALUE_0": "two",
        }

    def test_does_not_mutate_the_input(self):
        existing = {"GIT_CONFIG_COUNT": "0"}
        merge_git_config_env(existing, (("c.d", "two"),))
        assert existing == {"GIT_CONFIG_COUNT": "0"}


class TestSpelledWritableBindDestinations:
    """A spelled writable bind keeps the caller's spelling, and only an absolute spelling is accepted (REQ-PIPELINE-153)."""

    def test_a_relative_destination_is_refused(self, tmp_path):
        with pytest.raises(ValueError, match="must be absolute"):
            SandboxPolicy.for_execution(
                tmp_path,
                home_dir=_TEST_HOME,
                writable_binds={Path("relative/alias"): tmp_path},
            )

    def test_an_absolute_spelling_is_lexically_normalised_not_resolved(self, tmp_path):
        source = tmp_path / "checkout"
        source.mkdir()

        policy = SandboxPolicy.for_execution(
            tmp_path,
            home_dir=_TEST_HOME,
            writable_binds={Path("/tmp/spelled/../alias"): source},
        )

        assert policy.writable_binds == {Path("/tmp/alias"): source.resolve()}
