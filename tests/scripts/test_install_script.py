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
"""Tests for scripts/install.sh (REQ-PLATFORM-071 AC-004).

The installer is run for real under bash, with a recording stand-in for `uv` on PATH, so no
network is touched and nothing is installed. The live proof -- installing uv and artalized from
a package index in a throwaway HOME, twice -- is `scripts/verify-published-install.py --phase
installer`, which test_verify_published_install.py covers at the unit level.
"""

import os
import shutil
import stat
import subprocess
from pathlib import Path

import pytest

_REPO_ROOT = Path(__file__).resolve().parents[2]
_INSTALLER = _REPO_ROOT / "scripts" / "install.sh"

_FAKE_UV = """#!/bin/sh
printf '%s\\n' "$*" >> "$FAKE_UV_LOG"
if [ "$1 $2 $3" = "tool dir --bin" ]; then
    printf '%s\\n' "$FAKE_TOOL_BIN"
fi
"""

# Records its arguments and whether the tool bin directory was on PATH when it ran: the
# registration it performs (`artalized server install`) looks artalized-server up on PATH.
_FAKE_ARTALIZED = """#!/bin/sh
case ":$PATH:" in
    *":$FAKE_TOOL_BIN:"*) on_path=yes ;;
    *) on_path=no ;;
esac
printf 'artalized %s (tool bin on PATH: %s)\\n' "$*" "$on_path" >> "$FAKE_UV_LOG"
if [ "$1 $2" = "server status" ]; then
    printf '%s\\n' "${FAKE_SERVICE_STATUS:-Not installed.}"
fi
if [ "$1 $2" = "server restart" ] && [ -n "${FAKE_RESTART_FAILS:-}" ]; then
    exit 1
fi
"""

_FAKE_ENGINE = """#!/bin/sh
printf 'artalized-engine %s\\n' "$*" >> "$FAKE_UV_LOG"
if [ "${FAKE_SANDBOX:-ok}" = "unusable" ]; then
    printf 'WARNING: FAKE-HINT pipelines cannot run yet; run artalized doctor\\n' >&2
else
    printf 'ok: extension sandbox is usable (fake)\\n'
fi
"""


def _write_executable(path: Path, content: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content, encoding="utf-8")
    path.chmod(path.stat().st_mode | stat.S_IXUSR)


@pytest.fixture
def sandbox(tmp_path: Path) -> dict:
    tool_bin = tmp_path / "tool-bin"
    fake_bin = tmp_path / "fake-bin"
    _write_executable(fake_bin / "uv", _FAKE_UV)
    _write_executable(tool_bin / "artalized", _FAKE_ARTALIZED)
    _write_executable(tool_bin / "artalized-engine", _FAKE_ENGINE)
    log = tmp_path / "uv.log"
    log.write_text("", encoding="utf-8")
    env = {
        "HOME": str(tmp_path / "home"),
        "PATH": f"{fake_bin}{os.pathsep}/usr/bin{os.pathsep}/bin",
        "FAKE_UV_LOG": str(log),
        "FAKE_TOOL_BIN": str(tool_bin),
    }
    return {"env": env, "log": log, "tmp": tmp_path}


def _run(sandbox: dict, *arguments: str, extra_env: dict | None = None) -> subprocess.CompletedProcess:
    env = {**sandbox["env"], **(extra_env or {})}
    return subprocess.run(
        ["bash", str(_INSTALLER), *arguments], env=env, capture_output=True, text=True, check=False, cwd=str(sandbox["tmp"])
    )


def _uv_calls(sandbox: dict) -> list[str]:
    return [line for line in sandbox["log"].read_text(encoding="utf-8").splitlines() if line]


class TestInstallCommand:
    def test_installs_the_artalized_distribution_as_one_uv_tool(self, sandbox):
        result = _run(sandbox)
        assert result.returncode == 0, result.stderr
        assert "tool install --upgrade --python ~=3.12.7 artalized" in _uv_calls(sandbox)

    def test_the_python_floor_matches_the_artalized_distribution(self):
        requires_python = next(
            line.split('"')[1]
            for line in (_REPO_ROOT / "platform-dist" / "pyproject.toml").read_text(encoding="utf-8").splitlines()
            if line.startswith("requires-python")
        )
        python_request = requires_python.replace(">=", "~=")
        assert f'PYTHON_REQUEST="{python_request}"' in _INSTALLER.read_text(encoding="utf-8")
        manual = (_REPO_ROOT / "doc" / "installation.md").read_text(encoding="utf-8")
        assert f'uv tool install --python "{python_request}" artalized' in manual

    def test_a_second_run_succeeds_and_repeats_the_same_upgrade_install(self, sandbox):
        assert _run(sandbox).returncode == 0
        assert _run(sandbox).returncode == 0
        installs = [call for call in _uv_calls(sandbox) if call.startswith("tool install")]
        assert len(installs) == 2 and installs[0] == installs[1]

    def test_index_and_version_come_from_the_environment(self, sandbox):
        result = _run(
            sandbox,
            extra_env={"ARTALIZED_VERSION": "1.2.3", "ARTALIZED_INDEX_URL": "http://127.0.0.1:8123/simple/"},
        )
        assert result.returncode == 0, result.stderr
        (install,) = [call for call in _uv_calls(sandbox) if call.startswith("tool install")]
        assert "artalized==1.2.3" in install
        # A named --index takes priority over the default index, so artalized resolves from it
        # and only third-party dependencies fall through to the default index.
        assert "--index artalized=http://127.0.0.1:8123/simple/" in install
        assert "--default-index" not in install
        assert "--prerelease" not in install

    def test_without_an_index_variable_the_default_index_is_used(self, sandbox):
        assert _run(sandbox).returncode == 0
        (install,) = [call for call in _uv_calls(sandbox) if call.startswith("tool install")]
        assert "--index" not in install

    def test_a_pre_release_version_allows_pre_releases(self, sandbox):
        assert _run(sandbox, "--version", "0.2.0rc1").returncode == 0
        (install,) = [call for call in _uv_calls(sandbox) if call.startswith("tool install")]
        assert "artalized==0.2.0rc1" in install and "--prerelease allow" in install

    def test_help_works_when_the_script_is_piped_to_sh(self, sandbox):
        result = subprocess.run(
            ["sh", "-s", "--", "--help"],
            input=_INSTALLER.read_text(encoding="utf-8"),
            env=sandbox["env"],
            capture_output=True,
            text=True,
            check=False,
        )
        assert result.returncode == 0, result.stderr
        assert "--register-service" in result.stdout
        assert result.stderr == ""
        assert _uv_calls(sandbox) == []

    def test_an_unknown_argument_fails_without_installing_anything(self, sandbox):
        result = _run(sandbox, "--bogus")
        assert result.returncode != 0
        assert "unknown argument" in result.stderr
        assert _uv_calls(sandbox) == []


class TestServiceRegistration:
    def test_the_server_is_not_registered_by_default(self, sandbox):
        result = _run(sandbox)
        assert result.returncode == 0
        assert not any(
            call.startswith(("artalized server install", "artalized server restart")) for call in _uv_calls(sandbox)
        )
        assert "not registered" in result.stdout

    def test_the_server_is_registered_only_with_the_explicit_flag(self, sandbox):
        result = _run(sandbox, "--register-service")
        assert result.returncode == 0, result.stderr
        assert "artalized server install (tool bin on PATH: yes)" in _uv_calls(sandbox)


class TestSandboxCheck:
    def test_the_engine_check_runs_after_the_install_and_never_fails_the_install(self, sandbox):
        result = _run(sandbox, extra_env={"FAKE_SANDBOX": "unusable"})
        assert result.returncode == 0, result.stderr
        calls = _uv_calls(sandbox)
        install_index = next(i for i, call in enumerate(calls) if call.startswith("tool install"))
        assert calls.index("artalized-engine check-sandbox --warn-only") > install_index

    def test_the_hint_reaches_the_installer_output_when_the_sandbox_is_unusable(self, sandbox):
        result = _run(sandbox, extra_env={"FAKE_SANDBOX": "unusable"})
        assert result.returncode == 0
        assert "FAKE-HINT" in result.stdout + result.stderr

    def test_a_usable_sandbox_is_reported_ok(self, sandbox):
        result = _run(sandbox)
        assert result.returncode == 0
        assert "extension sandbox is usable" in result.stdout + result.stderr

    def test_a_failing_engine_check_still_exits_zero_with_a_warning(self, sandbox):
        _write_executable(
            Path(sandbox["env"]["FAKE_TOOL_BIN"]) / "artalized-engine", "#!/bin/sh\nexit 3\n"
        )
        result = _run(sandbox)
        assert result.returncode == 0
        assert "artalized doctor" in result.stdout + result.stderr

    def test_a_missing_engine_binary_still_exits_zero_with_a_warning(self, sandbox):
        (Path(sandbox["env"]["FAKE_TOOL_BIN"]) / "artalized-engine").unlink()
        result = _run(sandbox)
        assert result.returncode == 0
        assert "could not check the extension sandbox" in result.stdout + result.stderr


class TestRegisteredServiceRestart:
    """REQ-PLATFORM-078 AC-004: a repeat install.sh run moves a registered service onto the new version."""

    def test_a_registered_service_is_restarted_after_the_upgrade(self, sandbox):
        result = _run(sandbox, extra_env={"FAKE_SERVICE_STATUS": "Installed, running (enabled)."})
        assert result.returncode == 0, result.stderr
        calls = _uv_calls(sandbox)
        restart = "artalized server restart (tool bin on PATH: yes)"
        assert restart in calls
        assert calls.index(restart) > next(i for i, call in enumerate(calls) if call.startswith("tool install"))

    def test_nothing_is_restarted_when_no_service_is_registered(self, sandbox):
        result = _run(sandbox)
        assert result.returncode == 0, result.stderr
        assert not any(call.startswith("artalized server restart") for call in _uv_calls(sandbox))

    def test_a_service_the_user_stopped_stays_stopped(self, sandbox):
        result = _run(sandbox, extra_env={"FAKE_SERVICE_STATUS": "Installed, stopped (enabled)."})
        assert result.returncode == 0, result.stderr
        assert not any(call.startswith("artalized server restart") for call in _uv_calls(sandbox))
        assert "artalized server restart" in result.stdout

    def test_a_failed_service_is_started_on_the_new_version(self, sandbox):
        status = "Installed, stopped (enabled). Failed: result start-limit-hit. Last error: boom"
        result = _run(sandbox, extra_env={"FAKE_SERVICE_STATUS": status})
        assert result.returncode == 0, result.stderr
        assert any(call.startswith("artalized server restart") for call in _uv_calls(sandbox))

    def test_a_restart_that_cannot_complete_does_not_fail_the_upgrade(self, sandbox):
        result = _run(
            sandbox, extra_env={"FAKE_SERVICE_STATUS": "Installed, running (enabled).", "FAKE_RESTART_FAILS": "1"}
        )
        assert result.returncode == 0, result.stderr
        assert "was not restarted" in result.stdout
        assert "Done." in result.stdout

    def test_registering_and_restarting_both_happen_on_a_repeat_run(self, sandbox):
        result = _run(
            sandbox, "--register-service", extra_env={"FAKE_SERVICE_STATUS": "Installed, running (enabled)."}
        )
        assert result.returncode == 0, result.stderr
        calls = _uv_calls(sandbox)
        assert calls.index("artalized server install (tool bin on PATH: yes)") < calls.index(
            "artalized server restart (tool bin on PATH: yes)"
        )


class TestMissingUv:
    @pytest.fixture
    def without_uv(self, sandbox):
        """A PATH holding only the tools install.sh needs, so the result never depends on
        whether the host has a system-wide uv."""
        tool_path = sandbox["tmp"] / "minimal-path"
        tool_path.mkdir()
        for tool in ("bash", "sh", "curl", "mkdir", "cp", "chmod", "cat"):
            found = shutil.which(tool)
            if found is None:
                pytest.fail(f"the host has no '{tool}', which this test needs")
            (tool_path / tool).symlink_to(found)
        install_dir = sandbox["tmp"] / "uv-install-dir"
        recording_uv = sandbox["tmp"] / "recording-uv"
        (sandbox["tmp"] / "fake-bin" / "uv").rename(recording_uv)
        sandbox["env"]["PATH"] = str(tool_path)
        # Stands in for the real uv installer, which drops uv into UV_INSTALL_DIR.
        fake_uv_installer = sandbox["tmp"] / "uv-installer.sh"
        _write_executable(
            fake_uv_installer,
            f'#!/bin/sh\nmkdir -p "{install_dir}"\ncp "{recording_uv}" "{install_dir}/uv"\nchmod +x "{install_dir}/uv"\n',
        )
        return {"installer": fake_uv_installer, "install_dir": install_dir}

    def test_uv_is_installed_first_when_it_is_missing(self, sandbox, without_uv):
        result = _run(
            sandbox,
            extra_env={
                "ARTALIZED_UV_INSTALLER_URL": f"file://{without_uv['installer']}",
                "UV_INSTALL_DIR": str(without_uv["install_dir"]),
            },
        )
        assert result.returncode == 0, result.stdout + result.stderr
        assert "uv not found" in result.stdout
        assert (without_uv["install_dir"] / "uv").is_file()
        assert "tool install --upgrade --python ~=3.12.7 artalized" in _uv_calls(sandbox)

    def test_uv_is_not_fetched_when_already_present(self, sandbox):
        result = _run(sandbox, extra_env={"ARTALIZED_UV_INSTALLER_URL": "file:///nonexistent-installer"})
        assert result.returncode == 0, result.stderr
        assert "uv not found" not in result.stdout
