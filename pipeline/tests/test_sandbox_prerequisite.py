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

"""Tests for the shared sandbox prerequisite probe, hint, memory-limit verdict and `check-sandbox` subcommand."""

import json
from pathlib import Path

import pytest

from artalized_pipeline import cli, memory_control_group, sandbox_prerequisite
from artalized_pipeline.memory_limit_verdict import MemoryLimit, check_memory_limit
from artalized_pipeline.python_prerequisite import PythonPrerequisite
from artalized_pipeline.sandbox_prerequisite import (
    check_sandbox_prerequisite,
    detect_distribution_family,
    install_command,
    prerequisite_hint,
)

_APT = "sudo apt install bubblewrap"
_DNF = "sudo dnf install bubblewrap"
_PACMAN = "sudo pacman -S bubblewrap"


def _os_release(tmp_path: Path, content: str) -> Path:
    path = tmp_path / "os-release"
    path.write_text(content)
    return path


@pytest.fixture(autouse=True)
def _system_python_present(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        cli, "check_python_prerequisite", lambda: PythonPrerequisite("/usr/bin/python3", "")
    )


@pytest.mark.parametrize(
    ("content", "family"),
    [
        ('NAME="Ubuntu"\nID=ubuntu\nID_LIKE=debian\n', "debian"),
        ("ID=debian\n", "debian"),
        ('ID="fedora"\n', "fedora"),
        ('ID="rocky"\nID_LIKE="rhel centos fedora"\n', "fedora"),
        ("ID=arch\n", "arch"),
        ("ID=manjaro\nID_LIKE=arch\n", "arch"),
        ('ID=linuxmint\nID_LIKE="ubuntu debian"\n', "debian"),
        ("ID=alpine\n", None),
        ("", None),
    ],
)
def test_detect_distribution_family(tmp_path: Path, content: str, family: str | None) -> None:
    assert detect_distribution_family(_os_release(tmp_path, content)) == family


def test_a_missing_os_release_file_is_an_unknown_family(tmp_path: Path) -> None:
    assert detect_distribution_family(tmp_path / "absent") is None


def test_install_command_per_family() -> None:
    assert install_command("debian") == _APT
    assert install_command("fedora") == _DNF
    assert install_command("arch") == _PACMAN
    assert install_command(None) is None
    assert install_command("plan9") is None


@pytest.mark.parametrize(
    ("family", "command"), [("debian", _APT), ("fedora", _DNF), ("arch", _PACMAN)]
)
def test_hint_for_a_known_family_names_only_its_command(family: str, command: str) -> None:
    hint = prerequisite_hint(family)

    assert hint.count("bubblewrap\n") + hint.count("bubblewrap ") >= 1
    assert command in hint
    for other in {_APT, _DNF, _PACMAN} - {command}:
        assert other not in hint


def test_hint_for_an_unknown_family_lists_all_commands() -> None:
    hint = prerequisite_hint(None)

    assert _APT in hint
    assert _DNF in hint
    assert _PACMAN in hint


@pytest.mark.parametrize("family", ["debian", None])
def test_hint_content(family: str | None) -> None:
    hint = prerequisite_hint(family)

    assert "pipelines cannot run yet" in hint
    assert "artalized doctor" in hint
    assert "sysctl kernel.unprivileged_userns_clone" in hint
    assert "ARTALIZED_SANDBOX=disabled" in hint
    assert "doc/configuration.md#extension-sandbox" in hint
    assert "scripts/" not in hint


@pytest.mark.parametrize("usable", [True, False])
def test_check_delegates_to_the_engine_probe(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, usable: bool
) -> None:
    calls: list[bool] = []

    def fake_probe(*, refresh: bool = False) -> bool:
        calls.append(refresh)
        return usable

    monkeypatch.setattr(sandbox_prerequisite, "sandbox_available", fake_probe)

    verdict = check_sandbox_prerequisite(
        os_release=_os_release(tmp_path, "ID=fedora\n"), refresh=True
    )

    assert calls == [True]
    assert verdict.usable is usable
    assert verdict.family == "fedora"
    assert _DNF in verdict.hint


def _run_check_sandbox(monkeypatch: pytest.MonkeyPatch, usable: bool, *flags: str) -> int:
    monkeypatch.setattr(sandbox_prerequisite, "sandbox_available", lambda *, refresh=False: usable)
    monkeypatch.setattr("sys.argv", ["artalized-engine", "check-sandbox", *flags])
    with pytest.raises(SystemExit) as exit_info:
        cli.main()
    return exit_info.value.code


def test_check_sandbox_usable(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture
) -> None:
    code = _run_check_sandbox(monkeypatch, True)

    captured = capsys.readouterr()
    assert code == 0
    assert "ok: extension sandbox is usable" in captured.out
    assert captured.err == ""


def test_check_sandbox_unusable_is_an_error(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture
) -> None:
    code = _run_check_sandbox(monkeypatch, False)

    captured = capsys.readouterr()
    assert code == 1
    assert captured.out == ""
    assert captured.err.startswith("ERROR: The extension sandbox is unusable")
    assert "artalized doctor" in captured.err


def test_check_sandbox_unusable_with_warn_only_exits_zero(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture
) -> None:
    code = _run_check_sandbox(monkeypatch, False, "--warn-only")

    captured = capsys.readouterr()
    assert code == 0
    assert captured.err.startswith("WARNING: The extension sandbox is unusable")


@pytest.mark.parametrize("usable", [True, False])
def test_check_sandbox_warns_about_a_missing_system_python_without_failing(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture, usable: bool
) -> None:
    missing = PythonPrerequisite(None, "This system has no python3.")
    monkeypatch.setattr(cli, "check_python_prerequisite", lambda: missing)

    code = _run_check_sandbox(monkeypatch, usable)

    assert code == (0 if usable else 1)
    assert "WARNING: This system has no python3." in capsys.readouterr().err


_UNIT = Path(".config/systemd/user/artalized-server.service")
_SERVICE_GROUP = "/user.slice/app.slice/artalized-server.service"


@pytest.fixture
def host(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """A stand-in host with cgroup v2 whose own process runs in a terminal."""
    monkeypatch.setattr(memory_control_group, "CGROUP_ROOT", tmp_path / "cgroup")
    monkeypatch.setattr(memory_control_group, "PROC_ROOT", tmp_path / "proc")
    (tmp_path / "cgroup").mkdir()
    (tmp_path / "cgroup" / "cgroup.controllers").write_text("memory\n")
    (tmp_path / "home").mkdir()
    (tmp_path / "checkout" / ".git").mkdir(parents=True)
    (tmp_path / "checkout" / ".git" / "HEAD").write_text("ref: refs/heads/main\n")
    _process(tmp_path, "self", "/user.slice/terminal.scope", "python")
    return tmp_path


def _process(host: Path, pid: int | str, group: str, command: str, environment: str = "") -> None:
    directory = host / "proc" / str(pid)
    directory.mkdir(parents=True)
    (directory / "cgroup").write_text(f"0::{group}\n")
    (directory / "cmdline").write_text(f"{command}\0")
    (directory / "environ").write_text(f"PATH=/bin\0{environment}\0")
    parent = (host / "cgroup" / group.lstrip("/")).parent
    parent.mkdir(parents=True, exist_ok=True)
    delegated = group.endswith(memory_control_group.SERVER_GROUP_NAME)
    (parent / "cgroup.subtree_control").write_text("memory\n" if delegated else "")


def _record(path: Path, pid: int) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps({"server_pid": pid}))


def _install_unit(host: Path, text: str) -> None:
    unit = host / "home" / _UNIT
    unit.parent.mkdir(parents=True)
    unit.write_text(f"[Service]\n{text}\n")


def _verdict(host: Path) -> MemoryLimit:
    return check_memory_limit(host / "checkout", host / "home")


@pytest.mark.parametrize(
    ("group", "unit", "control_group", "remedy"),
    [
        (f"{_SERVICE_GROUP}/artalized-server", "Delegate=yes", True, ""),
        (_SERVICE_GROUP, "Restart=on-failure", False, "artalized server install"),
        (_SERVICE_GROUP, "Delegate=yes", False, "artalized server restart"),
        ("/user.slice/terminal.scope", "Delegate=yes", False, "systemd-run --user --scope"),
        (f"{_SERVICE_GROUP}/step-12-ab", "Delegate=yes", False, "inside a pipeline step"),
    ],
)
def test_the_running_server_decides_the_memory_limit(
    host: Path, group: str, unit: str, control_group: bool, remedy: str
) -> None:
    _process(host, 41, group, "/opt/bin/artalized-server")
    _record(host / "home" / ".artalized" / "registered-service.json", 41)
    _install_unit(host, unit)

    verdict = _verdict(host)

    assert verdict.control_group is control_group
    assert "pid 41" in verdict.subject
    assert remedy in verdict.describe()


_LIMIT = "ARTALIZED_SANDBOX_MEMORY_MB"


@pytest.mark.parametrize(
    ("environment", "expected"),
    [
        ("", "none"),
        (f"{_LIMIT}=0", "none"),
        (f"{_LIMIT}=4096", "the real memory it uses"),
    ],
)
def test_the_environment_of_the_running_server_decides_whether_there_is_a_limit(
    host: Path, monkeypatch: pytest.MonkeyPatch, environment: str, expected: str
) -> None:
    monkeypatch.setenv(_LIMIT, "1")
    group = f"{_SERVICE_GROUP}/artalized-server"
    _process(host, 41, group, "/opt/bin/artalized-server", environment)
    _record(host / "home" / ".artalized" / "registered-service.json", 41)

    assert f"Memory limit of a step: {expected}" in _verdict(host).describe()


@pytest.mark.parametrize(
    ("setting", "configured"), [("4096", True), ('"4096"', True), ("0", False), (None, False)]
)
def test_a_stopped_service_is_judged_by_its_environment_file(
    host: Path, setting: str | None, configured: bool
) -> None:
    variables = host / "service 100%.env"
    variables.write_text("OTHER=1\n" + (f"{_LIMIT}={setting}\n" if setting else ""))
    escaped = str(variables).replace("%", "%%")
    _install_unit(host, f"Delegate=yes\nEnvironmentFile=-{escaped}")

    assert _verdict(host).configured is configured


def test_without_a_limit_the_missing_control_group_is_named_with_its_remedy(host: Path) -> None:
    text = _verdict(host).describe()

    assert "Memory limit of a step: none" in text
    assert "address space" not in text
    assert "no control group" in text
    assert "systemd-run --user --scope" in text


def test_the_server_of_the_checkout_comes_before_the_registered_one(host: Path) -> None:
    _process(host, 41, f"{_SERVICE_GROUP}/artalized-server", "artalized-server")
    _process(host, 42, "/user.slice/other.scope", "python -m artalized_server")
    _record(host / "home" / ".artalized" / "registered-service.json", 41)
    _record(host / "checkout" / ".artalized" / "dev.json", 42)

    assert "pid 42" in _verdict(host).subject


def test_a_bare_git_folder_below_the_checkout_does_not_hide_its_server(host: Path) -> None:
    _process(host, 41, f"{_SERVICE_GROUP}/artalized-server", "artalized-server")
    _process(host, 42, "/user.slice/other.scope", "artalized-server")
    _record(host / "home" / ".artalized" / "registered-service.json", 41)
    _record(host / "checkout" / ".artalized" / "dev.json", 42)
    nested = host / "checkout" / "nested"
    (nested / ".git").mkdir(parents=True)

    assert "pid 42" in check_memory_limit(nested, host / "home").subject


def test_a_service_pinned_to_another_workspace_is_found_from_anywhere(host: Path) -> None:
    _process(host, 43, _SERVICE_GROUP, "artalized-server")
    pinned = host / "pinned 100%"
    _record(pinned / ".artalized" / "dev.json", 43)
    escaped = str(pinned).replace("%", "%%")
    _install_unit(host, f'ExecStart=/bin/artalized-server --config-dir "{escaped}"')

    assert "pid 43" in _verdict(host).subject


@pytest.mark.parametrize(
    ("unit", "control_group"), [("Delegate=yes", True), ("Type=simple", False)]
)
def test_the_installed_service_decides_when_its_recorded_pid_is_another_program(
    host: Path, unit: str, control_group: bool
) -> None:
    _process(host, 41, "/user.slice/editor.scope", "editor")
    _record(host / "home" / ".artalized" / "registered-service.json", 41)
    _install_unit(host, unit)

    verdict = _verdict(host)

    assert verdict.control_group is control_group
    assert "installed service" in verdict.subject


def test_without_server_and_service_this_process_decides(host: Path) -> None:
    verdict = _verdict(host)

    assert verdict.control_group is False
    assert "this process" in verdict.subject


def test_a_host_without_cgroup_v2_is_named_as_the_cause(host: Path) -> None:
    (host / "cgroup" / "cgroup.controllers").unlink()

    assert "cgroup v2" in _verdict(host).remedy


def test_check_sandbox_names_the_active_memory_limit(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture
) -> None:
    verdict = MemoryLimit(False, "running server, pid 41", "Do this.", configured=True)
    monkeypatch.setattr(cli, "check_memory_limit", lambda: verdict)

    code = _run_check_sandbox(monkeypatch, True)

    assert code == 0
    assert verdict.describe() in capsys.readouterr().out
