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

"""How the server was installed decides whether it can upgrade itself and what the user is shown."""

import json
import logging
import shlex
import sys
from pathlib import Path

import pytest

from artalized_pipeline.update_advice import UpgradeBlocker, find_blocker, manual_upgrade_steps
from artalized_pipeline.update_check import check_for_updates
from artalized_pipeline.update_install import (
    InstallCommand,
    InstallMethod,
    build_install_commands,
    detect_installation,
)
from tests._update_site import key_pair, update_site, wheel

RESTART = "artalized server restart"
SECRETS = ("hunter2", "tok3n")


def _environ(home: Path, **variables: str) -> dict[str, str]:
    """An environment with uv and pipx on its PATH and every configuration file below `home`."""
    programs = home / "programs"
    programs.mkdir(parents=True, exist_ok=True)
    for name in ("uv", "pipx"):
        (programs / name).write_text("#!/bin/sh\n")
        (programs / name).chmod(0o755)
    directories = {"XDG_CONFIG_HOME": str(home / "config"), "XDG_CONFIG_DIRS": str(home / "system")}
    return {"HOME": str(home), "PATH": str(programs), **directories, **variables}


def _uv_tool(home: Path, requirements: str = '{ name = "artalized" }', more: str = "") -> Path:
    prefix = home / ".local/share/uv/tools/artalized"
    prefix.mkdir(parents=True)
    command = home / ".local/bin/artalized"
    (prefix / "uv-receipt.toml").write_text(
        f"[tool]\nrequirements = [{requirements}]\n"
        f'entrypoints = [{{ name = "artalized", install-path = "{command}", from = "artalized" }}]\n'
        f"{more}\n"
    )
    return prefix


def _pipx(home: Path, *pip_args: str, package: str = "artalized", suffix: str = "") -> Path:
    prefix = home / ".local/share/pipx/venvs" / f"artalized{suffix}"
    prefix.mkdir(parents=True)
    main = {"package": package, "pip_args": list(pip_args), "suffix": suffix}
    (prefix / "pipx_metadata.json").write_text(json.dumps({"main_package": main}))
    return prefix


def _installed_from(home: Path, record: dict, name: str = "artalized") -> Path:
    """An environment whose package records that it came from a path or URL."""
    prefix = home / "venv"
    metadata = prefix / "lib/python3.12/site-packages" / f"{name.replace('-', '_')}-0.1.0.dist-info"
    metadata.mkdir(parents=True)
    (metadata / "METADATA").write_text(f"Metadata-Version: 2.1\nName: {name}\nVersion: 0.1.0\n")
    (metadata / "direct_url.json").write_text(json.dumps(record))
    return prefix


def _commands(prefix: Path, environ: dict[str, str], target: str | None = "0.2.0", **options):
    installation = detect_installation(prefix)
    return build_install_commands(installation, "0.1.0", target, environ=environ, **options)


def _assert_shown_is_run(command: InstallCommand) -> None:
    assert shlex.split(command.shown)[1:] == list(command.arguments[1:])


# --- detection ------------------------------------------------------------------------------


@pytest.mark.parametrize("name", ["artalized", "artalized-pipeline"])
def test_an_editable_install_is_a_checkout_at_its_recorded_path(tmp_path, name):
    record = {"url": "file:///home/me/my%20code/server", "dir_info": {"editable": True}}
    installation = detect_installation(_installed_from(tmp_path, record, name))
    assert installation.method is InstallMethod.CHECKOUT
    assert installation.source_path == "/home/me/my code/server"


def test_a_local_path_wins_over_the_receipt_of_the_tool_that_installed_it(tmp_path):
    prefix = _installed_from(tmp_path, {"url": "file:///srv/a.whl", "archive_info": {}})
    (prefix / "uv-receipt.toml").write_text('[tool]\nrequirements = [{ name = "artalized" }]\n')
    installation = detect_installation(prefix)
    assert installation.method is InstallMethod.LOCAL_PATH
    assert installation.source_path == "/srv/a.whl"


@pytest.mark.parametrize(
    ("receipt", "words"),
    [
        ("not toml", "cannot be read"),
        ("[tool]\nrequirements = []\n", "cannot be read"),
        ('[tool]\nrequirements = [{ name = "other" }, { name = "artalized" }]\n', "other"),
        (
            '[tool]\nrequirements = [{ name = "artalized" }, '
            '{ name = "extra", git = "https://me:hunter2@host/extra" }]\n',
            "extra package extra",
        ),
    ],
)
def test_a_receipt_that_an_upgrade_cannot_repeat_is_an_unknown_install(tmp_path, receipt, words):
    (tmp_path / "uv-receipt.toml").write_text(receipt)
    installation = detect_installation(tmp_path)
    assert installation.method is InstallMethod.UNKNOWN
    assert words in installation.problem
    assert "hunter2" not in repr(installation)


def test_a_url_install_and_a_bare_environment_are_unknown(tmp_path):
    assert detect_installation(tmp_path).method is InstallMethod.UNKNOWN
    prefix = _installed_from(tmp_path, {"url": "https://me:hunter2@host/a.whl"})
    installation = detect_installation(prefix)
    assert installation.method is InstallMethod.UNKNOWN
    assert "https://host/a.whl" in installation.problem
    assert "hunter2" not in repr(installation)


def test_artalized_injected_into_another_pipx_package_is_unknown(tmp_path):
    installation = detect_installation(_pipx(tmp_path, package="other"))
    assert installation.method is InstallMethod.UNKNOWN
    assert "pipx package other" in installation.problem


# --- commands -------------------------------------------------------------------------------


def test_a_pinned_uv_tool_is_upgraded_without_its_pin_and_keeps_the_rest(tmp_path):
    requirements = (
        '{ name = "artalized", specifier = "==0.1.0" }, '
        '{ name = "one", extras = ["x"], specifier = ">=1,<2", marker = "python_version > \'3\'" }, '
        '{ name = "two", editable = "/src/two" }, { name = "three", directory = "/src/three" }'
    )
    options = (
        'python = ">=3.12.7"\n[tool.options]\nprerelease = "allow"\n'
        'index = [{ name = "artalized", url = "https://own/simple/" }]'
    )
    prefix = _uv_tool(tmp_path, requirements, options)
    environ = _environ(tmp_path)
    commands = _commands(prefix, environ)
    kept = [
        *("--python", ">=3.12.7", "--with", "one[x]>=1,<2 ; python_version > '3'"),
        *("--with-editable", "/src/two", "--with", "/src/three"),
        *("--index", "artalized=https://own/simple/"),
    ]
    uv = str(tmp_path / "programs/uv")
    assert list(commands.upgrade.arguments) == [
        *(uv, "tool", "install", "--upgrade", "artalized"),
        *kept,
    ]
    assert list(commands.rollback.arguments) == [
        *(uv, "tool", "install", "--force", "artalized==0.1.0"),
        *kept,
    ]
    assert commands.upgrade.environment == {
        "UV_TOOL_DIR": str(prefix.parent),
        "UV_TOOL_BIN_DIR": str(tmp_path / ".local/bin"),
    }
    _assert_shown_is_run(commands.upgrade)


def test_only_a_pre_release_target_sets_a_lower_bound(tmp_path):
    environ = _environ(tmp_path)
    for prefix in (_uv_tool(tmp_path), _pipx(tmp_path, "--pre", "--force-reinstall")):
        assert "artalized" in _commands(prefix, environ).upgrade.arguments
        upgrade = _commands(prefix, environ, "0.2.0rc1").upgrade
        assert "artalized>=0.2.0rc1" in upgrade.arguments
        assert not any("--pre" in argument for argument in upgrade.arguments)
        _assert_shown_is_run(upgrade)
        windows = _commands(prefix, environ, "0.2.0rc1", windows=True).upgrade
        assert '"artalized>=0.2.0rc1"' in windows.shown, "a shell would redirect to a file"


def test_pipx_repeats_its_recorded_arguments_and_suffix(tmp_path):
    prefix = _pipx(tmp_path, "--force-reinstall", "-i", "https://own/simple", suffix="@next")
    commands = _commands(prefix, _environ(tmp_path))
    pipx = str(tmp_path / "programs/pipx")
    kept = ("--suffix=@next", "--pip-args=-i https://own/simple")
    assert commands.upgrade.arguments == (pipx, "install", "--force", "artalized", *kept)
    assert commands.rollback.arguments == (pipx, "install", "--force", "artalized==0.1.0", *kept)
    assert commands.upgrade.environment == {"PIPX_HOME": str(prefix.parent.parent)}
    _assert_shown_is_run(commands.upgrade)


def test_a_tool_directory_of_its_own_is_part_of_the_shown_command(tmp_path):
    prefix = _uv_tool(tmp_path / "elsewhere")
    shown = _commands(prefix, _environ(tmp_path)).upgrade.shown
    assert shown.startswith(f"UV_TOOL_DIR={prefix.parent} UV_TOOL_BIN_DIR=")
    shown = _commands(prefix, _environ(tmp_path), windows=True).upgrade.shown
    assert shown.startswith(f'$env:UV_TOOL_DIR = "{prefix.parent}"; ')


# --- credentials ----------------------------------------------------------------------------


def test_uv_index_credentials_travel_only_in_the_environment(tmp_path, caplog):
    caplog.set_level(logging.DEBUG)
    options = (
        '[tool.options]\nindex = [{ name = "own", url = "https://own/simple/" }, '
        '{ url = "https://all/simple/?key=tok3n", default = true }]'
    )
    prefix = _uv_tool(tmp_path, more=options)
    environ = _environ(tmp_path, UV_INDEX_OWN_USERNAME="me", UV_INDEX_OWN_PASSWORD="hunter2")
    commands = _commands(prefix, environ)
    for command in (commands.upgrade, commands.rollback):
        assert command.environment.get("UV_INDEX") == "own=https://me:hunter2@own/simple/"
        assert command.environment.get("UV_DEFAULT_INDEX") == "https://all/simple/?key=tok3n"
        # An option would make uv ignore the variable that holds the credentials.
        assert not {"--index", "--default-index"} & set(command.arguments)
        assert "--index own=https://own/simple/" in command.shown
        assert "--default-index https://all/simple/" in command.shown
    steps = manual_upgrade_steps(
        detect_installation(prefix), "0.1.0", registered_service=True, environ=environ
    )
    assert "credentials" in steps[0]
    everything = f"{commands!r}{commands.upgrade.arguments}{steps}{caplog.text}"
    assert not any(secret in everything for secret in SECRETS)


def test_pipx_names_the_recorded_interpreter_while_it_exists(tmp_path):
    prefix, environ = _pipx(tmp_path), _environ(tmp_path)
    record = json.loads((prefix / "pipx_metadata.json").read_text())
    for path, options in ((sys.executable, ("--python", sys.executable)), ("/gone/python", ())):
        record["source_interpreter"] = {"__type__": "Path", "__Path__": path}
        (prefix / "pipx_metadata.json").write_text(json.dumps(record))
        commands = _commands(prefix, environ)
        assert commands.upgrade.arguments[1:] == ("install", "--force", *options, "artalized")
        assert commands.rollback.arguments[3:] == (*options, "artalized==0.1.0")
        _assert_shown_is_run(commands.upgrade)


def test_pipx_index_credentials_travel_only_in_the_environment(tmp_path):
    prefix = _pipx(
        tmp_path,
        *("--index-url", "https://me:hunter2@own/simple"),
        "--extra-index-url=https://more/simple?key=tok3n",
    )
    command = _commands(prefix, _environ(tmp_path)).upgrade
    searched = "https://me:hunter2@own/simple https://more/simple?key=tok3n"
    assert command.environment.get("PIP_EXTRA_INDEX_URL") == searched
    assert command.environment.get("UV_EXTRA_INDEX_URL") == searched, "newer pipx installs with uv"
    assert command.arguments[-1] == (
        "--pip-args=--index-url https://own/simple --extra-index-url=https://more/simple"
    )
    assert not any(secret in f"{command!r}{command.shown}" for secret in SECRETS)


# --- who can upgrade ------------------------------------------------------------------------


def _blocker(prefix: Path, environ: dict[str, str], **facts):
    given = {"newer_version": "0.2.0", "registered_service": True, "public_api_major": 1, **facts}
    return find_blocker(detect_installation(prefix), "0.1.0", environ=environ, **given)


def test_a_registered_uv_tool_or_pipx_installation_can_be_upgraded(tmp_path):
    environ = _environ(tmp_path)
    assert _blocker(_uv_tool(tmp_path), environ) is None
    assert _blocker(_pipx(tmp_path), environ) is None


@pytest.mark.parametrize(
    ("facts", "reason"),
    [
        ({"upgrade_in_progress": True}, UpgradeBlocker.UPGRADE_IN_PROGRESS),
        ({"update_check_on": False}, UpgradeBlocker.UPDATE_CHECK_OFF),
        ({"registered_service": False}, UpgradeBlocker.NOT_REGISTERED),
        ({"unavailable_reason": "index down"}, UpgradeBlocker.CHECK_UNAVAILABLE),
        ({"newer_version": None}, UpgradeBlocker.NO_NEWER_VERSION),
        ({"public_api_major": None}, UpgradeBlocker.UNKNOWN_API_MAJOR),
    ],
)
def test_each_missing_condition_has_its_own_reason(tmp_path, facts, reason):
    blocker = _blocker(_uv_tool(tmp_path), _environ(tmp_path), **facts)
    assert blocker.reason is reason
    assert blocker.message


def test_other_install_methods_and_a_missing_installer_block_the_upgrade(tmp_path):
    environ = _environ(tmp_path)
    editable = {"url": "file:///src", "dir_info": {"editable": True}}
    cases = {
        _installed_from(tmp_path / "a", editable): UpgradeBlocker.CHECKOUT_INSTALL,
        _installed_from(tmp_path / "b", {"url": "file:///src"}): UpgradeBlocker.LOCAL_PATH_INSTALL,
        tmp_path / "c": UpgradeBlocker.UNKNOWN_INSTALL,
    }
    for prefix, reason in cases.items():
        assert _blocker(prefix, environ).reason is reason
    without_uv = {**environ, "PATH": str(tmp_path / "empty")}
    assert _blocker(_uv_tool(tmp_path), without_uv).reason is UpgradeBlocker.INSTALLER_MISSING


# --- manual steps ---------------------------------------------------------------------------


def _steps(prefix: Path, environ: dict[str, str], *, registered: bool = True, windows=False):
    return manual_upgrade_steps(
        detect_installation(prefix),
        "0.1.0",
        "0.2.0",
        registered_service=registered,
        environ=environ,
        windows=windows,
    )


def test_every_method_ends_with_the_restart(tmp_path):
    environ = _environ(tmp_path)
    editable = {"url": "file:///src/code", "dir_info": {"editable": True}}
    assert _steps(_uv_tool(tmp_path), environ) == (
        "uv tool install --upgrade artalized",
        RESTART,
    )
    assert _steps(_pipx(tmp_path), environ) == ("pipx install --force artalized", RESTART)
    for prefix in (
        _installed_from(tmp_path / "a", editable),
        _installed_from(tmp_path / "b", {"url": "file:///src/code"}),
    ):
        first, last = _steps(prefix, environ, registered=False)
        assert "/src/code" in first
        assert last == RESTART
    assert _steps(tmp_path / "unknown", environ)[-1] == RESTART


def test_windows_stops_the_server_first(tmp_path):
    prefix, environ = _pipx(tmp_path), _environ(tmp_path)
    registered = _steps(prefix, environ, windows=True)
    assert registered[0] == "schtasks /end /tn ArtalizedServer"
    assert registered[-1] == RESTART
    by_hand = _steps(prefix, environ, registered=False, windows=True)
    assert by_hand[0] == "Stop the server."
    assert by_hand[-1] == "Start the server again.", (
        "the restart command needs a registered service"
    )


def test_an_unreadable_index_configuration_shows_no_command_that_would_use_pypi(tmp_path):
    environ = _environ(tmp_path)
    (tmp_path / "config/uv").mkdir(parents=True)
    (tmp_path / "config/uv/uv.toml").write_text("index-url = https://me:hunter2@broken")
    steps = _steps(_uv_tool(tmp_path), environ)
    assert "uv.toml" in steps[0]
    assert not any("uv tool install" in step or "hunter2" in step for step in steps)


# --- the check combines them ----------------------------------------------------------------


@pytest.mark.parametrize("registered", [True, False])
def test_the_check_reports_the_method_the_decision_and_the_steps(tmp_path, registered):
    private_key, public_key = key_pair()
    with update_site() as site:
        site.serve_manifest(private_key)
        index = site.serve_json_index("/simple", [wheel("0.1.0"), wheel("0.2.0")])
        prefix = _uv_tool(tmp_path, more=f'[tool.options]\nindex-url = "{index}"')
        result = check_for_updates(
            "0.1.0",
            settings_files=(),
            registered_service=registered,
            prefix=prefix,
            environ=_environ(tmp_path),
            manifest_url=site.manifest_url,
            public_key=public_key,
        )
    assert result.install_method is InstallMethod.UV_TOOL
    assert result.can_upgrade is registered
    assert result.cannot_upgrade_reason == (None if registered else UpgradeBlocker.NOT_REGISTERED)
    command = f"uv tool install --upgrade artalized --default-index {index}"
    assert result.manual_steps == (command, RESTART)
