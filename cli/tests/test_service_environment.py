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

"""Unit coverage for the registered service's environment (REQ-PLATFORM-078 AC-001, AC-002, AC-005).

The systemd and launchd backends are driven against a fake process runner and throwaway
directories; the environment file is round-tripped through a real POSIX shell, which is how the
launchd wrapper reads it.
"""

import plistlib
import shlex
import stat
import subprocess
from pathlib import Path

import pytest

from artalized_cli.service.environment import (
    CredentialError,
    ServiceEnvironment,
    credential_names,
    recorded_path,
    validate_credential,
    write_credentials,
)
from artalized_cli.service.executable_location import temporary_location_reason
from artalized_cli.service.launchd import LaunchdServiceManager
from artalized_cli.service.systemd import UNIT_NAME, SystemdUserServiceManager
from artalized_cli.service.windows_task import WindowsTaskServiceManager

_EXEC = "/opt/venv/bin/artalized-server"
_SHELL_PATH = "/home/user/.local/bin:/usr/local/bin:/usr/bin"


class _Runner:
    def __init__(self) -> None:
        self.calls: list[list[str]] = []

    def __call__(self, argv: list[str], **_kwargs: object) -> subprocess.CompletedProcess:
        self.calls.append(argv)
        return subprocess.CompletedProcess(argv, 0, stdout="", stderr="")

    def systemctl_verbs(self) -> list[str]:
        return [call[2] for call in self.calls if call[:2] == ["systemctl", "--user"]]


@pytest.fixture
def runner() -> _Runner:
    return _Runner()


def _systemd(runner: _Runner, tmp_path: Path) -> SystemdUserServiceManager:
    return SystemdUserServiceManager(runner=runner, unit_dir=tmp_path / "units")


def _launchd(runner: _Runner, tmp_path: Path) -> LaunchdServiceManager:
    return LaunchdServiceManager(
        runner=runner, agents_dir=tmp_path / "agents", log_dir=tmp_path / "logs"
    )


class TestSystemdRecordsTheEnvironment:
    def test_unit_records_the_install_shell_path_and_the_environment_file(
        self, runner: _Runner, tmp_path: Path
    ) -> None:
        env_file = tmp_path / "service.env"

        _systemd(runner, tmp_path).install(
            _EXEC, environment=ServiceEnvironment(path=_SHELL_PATH, env_file=env_file)
        )

        unit = (tmp_path / "units" / UNIT_NAME).read_text()
        assert f'Environment="PATH={_SHELL_PATH}"\n' in unit
        assert f"EnvironmentFile=-{env_file}\n" in unit

    def test_unit_without_an_environment_records_neither(
        self, runner: _Runner, tmp_path: Path
    ) -> None:
        _systemd(runner, tmp_path).install(_EXEC)

        unit = (tmp_path / "units" / UNIT_NAME).read_text()
        assert "Environment" not in unit

    def test_a_changed_path_replaces_the_unit_and_restarts_the_running_service(
        self, runner: _Runner, tmp_path: Path
    ) -> None:
        manager = _systemd(runner, tmp_path)
        manager.install(_EXEC, environment=ServiceEnvironment(path="/old/bin"))
        runner.calls.clear()

        manager.install(_EXEC, environment=ServiceEnvironment(path="/new/bin"))

        unit = (tmp_path / "units" / UNIT_NAME).read_text()
        assert 'Environment="PATH=/new/bin"' in unit
        assert "restart" in runner.systemctl_verbs()

    def test_new_credentials_restart_a_service_whose_definition_is_unchanged(
        self, runner: _Runner, tmp_path: Path
    ) -> None:
        manager = _systemd(runner, tmp_path)
        environment = ServiceEnvironment(path="/bin", env_file=tmp_path / "service.env")
        manager.install(_EXEC, environment=environment)
        runner.calls.clear()

        changed = ServiceEnvironment(
            path="/bin", env_file=tmp_path / "service.env", credentials_changed=True
        )
        message = manager.install(_EXEC, environment=changed)

        assert "restart" in runner.systemctl_verbs()
        assert "nothing changed" in message

    def test_the_installed_unit_reports_its_recorded_environment(
        self, runner: _Runner, tmp_path: Path
    ) -> None:
        manager = _systemd(runner, tmp_path)
        env_file = tmp_path / "with space" / "service.env"
        manager.install(_EXEC, environment=ServiceEnvironment(path=_SHELL_PATH, env_file=env_file))

        recorded = manager.definition_environment()

        assert recorded == ServiceEnvironment(path=_SHELL_PATH, env_file=env_file)

    def test_no_installed_unit_reports_no_environment(
        self, runner: _Runner, tmp_path: Path
    ) -> None:
        assert _systemd(runner, tmp_path).definition_environment() is None


class TestLaunchdRecordsTheEnvironment:
    def test_plist_sets_the_install_shell_path_and_the_wrapper_sources_the_file(
        self, runner: _Runner, tmp_path: Path
    ) -> None:
        env_file = tmp_path / "my dir" / "service.env"

        _launchd(runner, tmp_path).install(
            _EXEC, environment=ServiceEnvironment(path=_SHELL_PATH, env_file=env_file)
        )

        plist = plistlib.loads(next((tmp_path / "agents").glob("*.plist")).read_bytes())
        wrapper = (tmp_path / "logs" / "launch-server.sh").read_text()
        assert plist["EnvironmentVariables"] == {"PATH": _SHELL_PATH}
        assert f"env_file={shlex.quote(str(env_file))}" in wrapper
        assert '. "$env_file"' in wrapper

    def test_a_changed_path_replaces_the_definition(self, runner: _Runner, tmp_path: Path) -> None:
        manager = _launchd(runner, tmp_path)
        manager.install(_EXEC, environment=ServiceEnvironment(path="/old/bin"))
        runner.calls.clear()

        manager.install(_EXEC, environment=ServiceEnvironment(path="/new/bin"))

        plist = plistlib.loads(next((tmp_path / "agents").glob("*.plist")).read_bytes())
        assert plist["EnvironmentVariables"]["PATH"] == "/new/bin"
        assert any(call[:2] == ["launchctl", "bootstrap"] for call in runner.calls)

    def test_new_credentials_restart_an_agent_whose_definition_is_unchanged(
        self, runner: _Runner, tmp_path: Path
    ) -> None:
        manager = _launchd(runner, tmp_path)
        manager.install(_EXEC, environment=ServiceEnvironment(path="/bin"))
        runner.calls.clear()

        manager.install(
            _EXEC, environment=ServiceEnvironment(path="/bin", credentials_changed=True)
        )

        assert runner.calls == manager.restart_commands()

    def test_the_installed_agent_reports_its_recorded_environment(
        self, runner: _Runner, tmp_path: Path
    ) -> None:
        manager = _launchd(runner, tmp_path)
        env_file = tmp_path / "my dir" / "service.env"
        manager.install(_EXEC, environment=ServiceEnvironment(path=_SHELL_PATH, env_file=env_file))

        assert manager.definition_environment() == ServiceEnvironment(
            path=_SHELL_PATH, env_file=env_file
        )


def test_windows_task_records_no_environment(runner: _Runner, tmp_path: Path) -> None:
    manager = WindowsTaskServiceManager(runner=runner, service_dir=tmp_path / "svc")

    manager.install(_EXEC, environment=ServiceEnvironment(path=_SHELL_PATH))

    recorded = "".join(path.read_text() for path in (tmp_path / "svc").iterdir())
    assert _SHELL_PATH not in recorded
    assert manager.definition_environment() is None


class TestRecordedPath:
    def test_keeps_absolute_entries_in_order(self) -> None:
        assert recorded_path("/a/bin:/b/bin") == "/a/bin:/b/bin"

    def test_drops_empty_and_relative_entries(self) -> None:
        assert recorded_path(":bin:/a/bin:.:") == "/a/bin"

    def test_nothing_usable_leaves_the_service_manager_path(self) -> None:
        assert (recorded_path(None), recorded_path("bin")) == (None, None)


class TestCredentialValidation:
    def test_returns_the_value_of_a_set_credential(self) -> None:
        assert validate_credential("GH_TOKEN", {"GH_TOKEN": "abc"}) == "abc"

    def test_an_unset_credential_is_refused_by_name(self) -> None:
        with pytest.raises(CredentialError, match="GH_TOKEN is not set"):
            validate_credential("GH_TOKEN", {})

    def test_an_invalid_variable_name_is_refused(self) -> None:
        with pytest.raises(CredentialError, match="not a valid environment variable name"):
            validate_credential("BAD-NAME", {"BAD-NAME": "x"})

    def test_a_multi_line_value_is_refused_by_name(self) -> None:
        with pytest.raises(CredentialError, match="GH_TOKEN contains a newline"):
            validate_credential("GH_TOKEN", {"GH_TOKEN": "a\nb"})


class TestEnvironmentFile:
    def test_is_private_to_its_owner(self, tmp_path: Path) -> None:
        env_file = tmp_path / ".artalized" / "service.env"

        write_credentials(env_file, {"GH_TOKEN": "secret"})

        assert stat.S_IMODE(env_file.stat().st_mode) == 0o600

    def test_a_file_found_wider_is_rewritten_to_owner_only(self, tmp_path: Path) -> None:
        env_file = tmp_path / "service.env"
        write_credentials(env_file, {"GH_TOKEN": "secret"})
        env_file.chmod(0o644)

        changed = write_credentials(env_file, {"GH_TOKEN": "secret"})

        assert (changed, stat.S_IMODE(env_file.stat().st_mode)) == (False, 0o600)

    def test_reinstalling_keeps_credentials_named_earlier(self, tmp_path: Path) -> None:
        env_file = tmp_path / "service.env"
        write_credentials(env_file, {"GH_TOKEN": "one"})

        changed = write_credentials(env_file, {"OTHER_KEY": "two"})

        assert (changed, credential_names(env_file)) == (True, ("GH_TOKEN", "OTHER_KEY"))

    def test_an_unchanged_credential_reports_no_change(self, tmp_path: Path) -> None:
        env_file = tmp_path / "service.env"
        write_credentials(env_file, {"GH_TOKEN": "one"})

        assert write_credentials(env_file, {"GH_TOKEN": "one"}) is False

    def test_a_posix_shell_reads_back_awkward_values_exactly(self, tmp_path: Path) -> None:
        env_file = tmp_path / "service.env"
        value = 'a "quoted" $HOME `date` back\\slash and spaces'
        write_credentials(env_file, {"AWKWARD": value})

        result = subprocess.run(
            ["sh", "-c", f'set -a; . {shlex.quote(str(env_file))}; printf %s "$AWKWARD"'],
            capture_output=True,
            text=True,
            check=True,
        )

        assert result.stdout == value


class TestTemporaryLocation:
    def test_a_uvx_environment_in_the_uv_cache_is_refused(self, tmp_path: Path) -> None:
        cache = tmp_path / "uvcache"
        executable = cache / "archive-v0" / "abc" / "bin" / "artalized-server"
        executable.parent.mkdir(parents=True)
        executable.write_text("")

        reason = temporary_location_reason(
            str(executable), environ={"UV_CACHE_DIR": str(cache)}, home=tmp_path / "home"
        )

        assert reason is not None and "the uv cache" in reason

    def test_a_symlink_into_the_cache_is_refused_by_its_real_path(self, tmp_path: Path) -> None:
        cache = tmp_path / "uvcache"
        target = cache / "bin" / "artalized-server"
        target.parent.mkdir(parents=True)
        target.write_text("")
        link = tmp_path / "home" / ".local" / "bin" / "artalized-server"
        link.parent.mkdir(parents=True)
        link.symlink_to(target)

        reason = temporary_location_reason(
            str(link), environ={"UV_CACHE_DIR": str(cache)}, home=tmp_path / "home"
        )

        assert reason is not None

    def test_a_pipx_run_cache_is_refused(self, tmp_path: Path) -> None:
        home = tmp_path / "home"
        executable = home / ".local" / "pipx" / ".cache" / "hash" / "bin" / "artalized-server"
        executable.parent.mkdir(parents=True)
        executable.write_text("")

        reason = temporary_location_reason(str(executable), environ={}, home=home)

        assert reason is not None and "pipx run cache" in reason

    def test_the_system_temporary_directory_is_refused(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        # pytest keeps tmp_path off the real system temporary directory (conftest), so name
        # tmp_path as that directory rather than assuming where it lives.
        monkeypatch.setattr("tempfile.gettempdir", lambda: str(tmp_path))
        executable = tmp_path / "venv" / "bin" / "artalized-server"
        executable.parent.mkdir(parents=True)
        executable.write_text("")

        reason = temporary_location_reason(str(executable), environ={}, home=Path("/nonexistent"))

        assert reason is not None and "system temporary directory" in reason

    def test_a_uv_tool_install_is_accepted(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr("tempfile.gettempdir", lambda: str(tmp_path / "tmp"))
        home = tmp_path / "home"
        executable = (
            home / ".local" / "share" / "uv" / "tools" / "artalized" / "bin" / "artalized-server"
        )
        executable.parent.mkdir(parents=True)
        executable.write_text("")

        assert temporary_location_reason(str(executable), environ={}, home=home) is None
