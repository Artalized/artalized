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

"""Unit tests for scripts/verify-published-install.py (REQ-PLATFORM-071 AC-002 to AC-005).

Nothing here installs anything: subprocess calls are mocked or replaced by recorders. The live
phases run inside `scripts/release-platform.py --dry-run` against its loopback package index
(test plan TC-005-01), which test_release_platform.py covers at the sequencing level.
"""

import importlib.util
import sys
from pathlib import Path
from unittest.mock import patch

import pytest

_REPO_ROOT = Path(__file__).resolve().parents[2]
_VERIFY_SCRIPT = _REPO_ROOT / "scripts" / "verify-published-install.py"

_spec = importlib.util.spec_from_file_location("verify_published_install", _VERIFY_SCRIPT)
verify_published_install = importlib.util.module_from_spec(_spec)
sys.modules["verify_published_install"] = verify_published_install
_spec.loader.exec_module(verify_published_install)

_INDEX = "http://127.0.0.1:8123/simple/"
_DEPENDENCIES = "https://pypi.org/simple/"


def _completed(returncode: int, stdout: str = "", stderr: str = ""):
    class _Result:
        pass

    result = _Result()
    result.returncode = returncode
    result.stdout = stdout
    result.stderr = stderr
    return result


def _no_local_path(command: list[str]) -> None:
    """Every argument is a flag, a bare name, a version specifier or an HTTP(S) URL."""
    for argument in command:
        assert "/" not in argument or "http://" in argument or "https://" in argument, argument


class TestInstallCommands:
    def test_uv_installs_artalized_with_the_index_under_test_first(self):
        command = verify_published_install.uv_install_command(_INDEX, _DEPENDENCIES, "0.1.0")
        assert command[:4] == ["uv", "tool", "install", "artalized"]
        position = command.index("--index")
        assert command[position:position + 4] == ["--index", f"artalized={_INDEX}", "--default-index", _DEPENDENCIES]
        _no_local_path(command)

    def test_uv_never_resolves_artalized_from_a_cached_index_page(self):
        """`uv publish --check-url` caches the page from before the upload in the same uv cache."""
        install = verify_published_install.uv_install_command(_INDEX, _DEPENDENCIES, "0.1.0")
        assert install[-2:] == ["--refresh-package", "artalized"]

    def test_uv_upgrade_names_the_same_indexes(self):
        command = verify_published_install.uv_upgrade_command(_INDEX, _DEPENDENCIES, "0.1.1")
        assert command[:4] == ["uv", "tool", "upgrade", "artalized"]
        assert command[4:] == ["--index", f"artalized={_INDEX}", "--default-index", _DEPENDENCIES]

    def test_pipx_runs_through_uv_when_the_host_has_none(self):
        with patch.object(verify_published_install.shutil, "which", return_value=None):
            command = verify_published_install.pipx_install_command(_INDEX, _DEPENDENCIES, "0.1.0")
        assert command == [
            "uvx", "--python", ">=3.12.7", "pipx", "install", "artalized",
            "--index-url", _INDEX, "--pip-args", f"--extra-index-url {_DEPENDENCIES}",
        ]
        _no_local_path([argument for argument in command if argument != ">=3.12.7"])

    def test_pipx_uses_the_host_pipx_when_present(self):
        with patch.object(verify_published_install.shutil, "which", return_value="/usr/bin/pipx"):
            command = verify_published_install.pipx_install_command(_INDEX, _DEPENDENCIES, "0.1.0")
        assert command[:3] == ["pipx", "install", "artalized"]

    def test_a_pre_release_version_allows_pre_releases(self):
        assert "--prerelease" in verify_published_install.uv_install_command(_INDEX, _DEPENDENCIES, "0.2.0rc1")
        with patch.object(verify_published_install.shutil, "which", return_value=None):
            assert verify_published_install.pipx_install_command(_INDEX, _DEPENDENCIES, "0.2.0rc1")[-1].endswith("--pre")

    def test_the_pipx_python_floor_matches_the_artalized_distribution(self):
        pyproject = (_REPO_ROOT / "platform-dist" / "pyproject.toml").read_text(encoding="utf-8")
        assert f'requires-python = "{verify_published_install.MINIMUM_PYTHON}"' in pyproject


class TestLocalPathGuard:
    @pytest.mark.parametrize("option", ["--index-url", "--installer-url", "--source-base-url"])
    def test_rejects_an_existing_local_path(self, tmp_path, option):
        with pytest.raises(verify_published_install.VerificationError, match="HTTP"):
            verify_published_install.reject_local_source(str(tmp_path), option)

    @pytest.mark.parametrize("url", ["file:///tmp/simple/", "dist/0.1.0", "", None])
    def test_rejects_anything_but_http(self, url):
        with pytest.raises(verify_published_install.VerificationError, match="HTTP"):
            verify_published_install.reject_local_source(url, "--index-url")

    def test_every_phase_refuses_a_local_index_before_installing(self, tmp_path):
        with patch.object(verify_published_install, "_run_checked", side_effect=AssertionError("installed")):
            for argv in (
                ["--phase", "install", "--index-url", str(tmp_path), "--version", "0.1.0"],
                ["--phase", "upgrade", "--index-url", str(tmp_path), "--version", "0.1.0", "--state-dir", str(tmp_path)],
                ["--phase", "installer", "--index-url", _INDEX, "--installer-url", str(tmp_path), "--version", "0.1.0"],
                ["--phase", "wheel-url", "--source-base-url", "file:///x/", "--version", "0.1.0"],
            ):
                assert verify_published_install.main(argv) == 1


class TestReportsVersion:
    def test_the_exact_version_matches(self):
        assert verify_published_install.reports_version("artalized 0.1.1 beta (abc1234)", "0.1.1")

    @pytest.mark.parametrize("output", ["artalized 0.1.12 beta", "artalized 10.1.1", "artalized 0.1.1+local", "0.0.0+unknown"])
    def test_a_different_version_does_not(self, output):
        assert not verify_published_install.reports_version(output, "0.1.1")

    def test_assert_reports_version_raises_naming_the_expected_version(self, tmp_path):
        with patch.object(
            verify_published_install.subprocess, "run", return_value=_completed(0, stdout="artalized-engine 0.1.0\n")
        ):
            with pytest.raises(verify_published_install.VerificationError, match="0.2.0"):
                verify_published_install._assert_reports_version(tmp_path / "artalized-engine", {}, tmp_path, "0.2.0")


class TestSingleEnvironment:
    def test_one_artalized_environment_passes(self, tmp_path):
        (tmp_path / "tools" / "artalized").mkdir(parents=True)
        verify_published_install.assert_single_environment("uv", tmp_path)

    def test_one_environment_per_component_fails(self, tmp_path):
        for name in ("artalized-server", "artalized-cli"):
            (tmp_path / "tools" / name).mkdir(parents=True)
        with pytest.raises(verify_published_install.VerificationError, match="exactly one"):
            verify_published_install.assert_single_environment("uv", tmp_path)

    def test_pipx_environments_are_read_from_pipx_home(self, tmp_path):
        (tmp_path / "pipx-home" / "venvs" / "artalized").mkdir(parents=True)
        verify_published_install.assert_single_environment("pipx", tmp_path)


class TestIsolatedEnvironment:
    def test_home_tools_and_pipx_live_in_the_workspace_and_redirects_are_dropped(self, tmp_path):
        env = verify_published_install.isolated_env(
            tmp_path, {"PATH": "/usr/bin", "UV_INDEX_URL": "https://elsewhere/", "UV_CACHE_DIR": "/cache"}
        )
        assert env["HOME"] == str(tmp_path / "home")
        assert env["UV_TOOL_DIR"] == str(tmp_path / "tools")
        assert env["PIPX_HOME"] == str(tmp_path / "pipx-home")
        assert env["PATH"].startswith(str(tmp_path / "bin"))
        assert env["UV_CACHE_DIR"] == "/cache"
        assert "UV_INDEX_URL" not in env

    def test_the_installer_runs_with_no_uv_on_path_and_the_index_under_test(self, tmp_path):
        uv_dir = tmp_path / "has-uv"
        uv_dir.mkdir()
        (uv_dir / "uv").write_text("")
        env = verify_published_install.installer_env(
            tmp_path / "ws", _INDEX, _DEPENDENCIES, {"PATH": f"{uv_dir}:/usr/bin"}
        )
        assert str(uv_dir) not in env["PATH"].split(":")
        assert env["ARTALIZED_INDEX_URL"] == _INDEX
        assert env["UV_DEFAULT_INDEX"] == _DEPENDENCIES
        assert env["UV_INSTALL_DIR"] == str(tmp_path / "ws" / "home" / ".local" / "bin")


class TestPhases:
    def test_install_runs_from_a_directory_outside_any_checkout(self, tmp_path):
        recorded = []
        with patch.object(
            verify_published_install, "_run_checked", side_effect=lambda command, env, cwd: recorded.append((command, cwd))
        ), patch.object(verify_published_install, "assert_single_environment"), patch.object(
            verify_published_install, "assert_platform_commands"
        ):
            verify_published_install.verify_index_install(_INDEX, "0.1.0", state_dir=tmp_path / "state")
        ((command, cwd),) = recorded
        assert command[:4] == ["uv", "tool", "install", "artalized"]
        # The throwaway workspace's own empty directory -- never the caller's checkout.
        assert cwd == tmp_path / "state" / "fresh-cwd"
        assert cwd.is_dir() and list(cwd.iterdir()) == []

    def test_an_install_not_kept_for_an_upgrade_pins_the_version_under_test(self):
        """An index that does not serve the version then fails to resolve instead of installing
        another one. A kept install stays unpinned: `uv tool upgrade` honours the pin."""
        with patch.object(verify_published_install, "_run_checked") as run, patch.object(
            verify_published_install, "assert_single_environment"
        ), patch.object(verify_published_install, "assert_platform_commands"):
            verify_published_install.verify_index_install(_INDEX, "0.1.0")
        assert run.call_args.args[0][3] == "artalized==0.1.0"

    def test_upgrade_refuses_an_installation_already_at_the_new_version(self, tmp_path):
        (tmp_path / "tools" / "artalized").mkdir(parents=True)
        with patch.object(verify_published_install, "_installed_version_output", return_value="artalized 0.1.1 beta"):
            with pytest.raises(verify_published_install.VerificationError, match="nothing to upgrade"):
                verify_published_install.verify_index_upgrade(_INDEX, "0.1.1", state_dir=tmp_path)

    def test_upgrade_needs_an_earlier_install(self, tmp_path):
        with pytest.raises(verify_published_install.VerificationError, match="--phase install"):
            verify_published_install.verify_index_upgrade(_INDEX, "0.1.1", state_dir=tmp_path)

    def test_upgrade_runs_uv_tool_upgrade_and_checks_the_new_version(self, tmp_path):
        (tmp_path / "tools" / "artalized").mkdir(parents=True)
        recorded = []
        with patch.object(verify_published_install, "_installed_version_output", return_value="artalized 0.1.0 beta"), patch.object(
            verify_published_install, "_run_checked", side_effect=lambda command, env, cwd: recorded.append(command)
        ), patch.object(verify_published_install, "assert_platform_commands") as commands:
            verify_published_install.verify_index_upgrade(_INDEX, "0.1.1", state_dir=tmp_path)
        assert recorded == [verify_published_install.uv_upgrade_command(_INDEX, _DEPENDENCIES, "0.1.1")]
        assert commands.call_args.args[-1] == "0.1.1"

    def test_no_service_is_found_in_a_fresh_home(self, tmp_path):
        assert verify_published_install.registered_services(tmp_path) == []

    def test_a_systemd_user_unit_counts_as_a_registered_service(self, tmp_path):
        unit = tmp_path / ".config" / "systemd" / "user" / "artalized-server.service"
        unit.parent.mkdir(parents=True)
        unit.write_text("[Unit]\n")
        assert verify_published_install.registered_services(tmp_path) == [unit]

    def test_wheel_url_names_the_single_published_wheel(self):
        assert (
            verify_published_install.wheel_url("https://github.com/o/r/releases/download/v0.1.0/", "0.1.0")
            == "https://github.com/o/r/releases/download/v0.1.0/artalized-0.1.0-py3-none-any.whl"
        )
