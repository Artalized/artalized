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

"""``artalized doctor`` checks what the registered service resolves (REQ-PLATFORM-078 AC-003)."""

import contextlib
import os
import sqlite3
import stat
from pathlib import Path

import pytest

from artalized_cli.commands.doctor import CheckResult, _check_service_environment
from artalized_cli.pack_declarations import read_pack_declarations
from artalized_cli.service import ServiceEnvironment, ServiceStatus
from artalized_cli.service.environment import write_credentials

_PIPELINE = """\
pipeline:
  id: review
  pack: demo
  {binding}
  nodes:
    begin:
      type: start
    publish:
      type: script
      capabilities:
        executables:
          - gh
        credentials:
          - GH_TOKEN
    think:
      type: agent
      contract: think
"""


class _Manager:
    def __init__(self, environment: ServiceEnvironment | None, installed: bool = True) -> None:
        self._environment = environment
        self._installed = installed

    def status(self) -> ServiceStatus:
        return ServiceStatus(installed=self._installed, running=True, detail="Installed.")

    def definition_environment(self) -> ServiceEnvironment | None:
        return self._environment


def _workspace_with_pack(tmp_path: Path, *, binding: str = "") -> Path:
    pipelines = tmp_path / "workspace" / ".artalized" / "packs" / "demo" / "pipelines"
    pipelines.mkdir(parents=True)
    (pipelines / "review.yaml").write_text(_PIPELINE.format(binding=binding))
    return tmp_path / "workspace"


def _executable(directory: Path, name: str) -> None:
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / name
    path.write_text("#!/bin/sh\n")
    path.chmod(path.stat().st_mode | stat.S_IXUSR)


def _by_name(results: list[CheckResult]) -> dict[str, CheckResult]:
    return {result.name: result for result in results}


def test_declarations_include_node_capabilities_and_the_agent_tool(tmp_path: Path) -> None:
    declarations = read_pack_declarations(_workspace_with_pack(tmp_path))

    assert sorted(declarations.executables) == ["claude", "gh"]
    [location] = declarations.credentials["GH_TOKEN"]
    assert (location.pack, location.pipeline, str(location)) == ("demo", "review", "demo/review")


def test_a_mock_binding_does_not_need_the_agent_tool(tmp_path: Path) -> None:
    declarations = read_pack_declarations(
        _workspace_with_pack(tmp_path, binding="binding_profile: mock")
    )

    assert sorted(declarations.executables) == ["gh"]


def test_each_declaration_reports_whether_the_service_resolves_it(tmp_path: Path) -> None:
    workspace = _workspace_with_pack(tmp_path)
    service_bin = tmp_path / "service-bin"
    _executable(service_bin, "claude")
    env_file = tmp_path / "service.env"
    write_credentials(env_file, {"GH_TOKEN": "x"})
    manager = _Manager(ServiceEnvironment(path=str(service_bin), env_file=env_file))

    results = _by_name(_check_service_environment(workspace, lambda: manager))

    assert results["service-executable-claude"].passed
    assert str(service_bin / "claude") in results["service-executable-claude"].detail
    assert not results["service-executable-gh"].passed
    assert "artalized server install" in results["service-executable-gh"].detail
    assert results["service-credential-GH_TOKEN"].passed


def test_a_credential_missing_from_the_environment_file_fails_with_the_remedy(
    tmp_path: Path,
) -> None:
    workspace = _workspace_with_pack(tmp_path, binding="binding_profile: mock")
    manager = _Manager(ServiceEnvironment(path=str(tmp_path), env_file=tmp_path / "absent.env"))

    results = _by_name(_check_service_environment(workspace, lambda: manager))

    credential = results["service-credential-GH_TOKEN"]
    assert not credential.passed
    assert "--credential GH_TOKEN" in credential.detail


def test_an_executable_resolved_from_this_shell_but_not_the_service_path_fails(
    tmp_path: Path, monkeypatch
) -> None:
    workspace = _workspace_with_pack(tmp_path, binding="binding_profile: mock")
    shell_bin = tmp_path / "shell-bin"
    _executable(shell_bin, "gh")
    monkeypatch.setenv("PATH", f"{shell_bin}{os.pathsep}{os.environ['PATH']}")
    manager = _Manager(ServiceEnvironment(path=str(tmp_path / "empty"), env_file=None))

    results = _by_name(_check_service_environment(workspace, lambda: manager))

    assert not results["service-executable-gh"].passed


def test_no_registered_service_passes_without_checking(tmp_path: Path) -> None:
    results = _check_service_environment(
        _workspace_with_pack(tmp_path), lambda: _Manager(None, installed=False)
    )

    assert [(result.name, result.passed) for result in results] == [("service-environment", True)]


def test_packs_declaring_nothing_pass(tmp_path: Path) -> None:
    manager = _Manager(ServiceEnvironment(path="/usr/bin"))

    results = _check_service_environment(tmp_path, lambda: manager)

    assert [(result.name, result.passed) for result in results] == [("service-environment", True)]


def _grant_database(tmp_path: Path, granted_pack: str) -> Path:
    state_db_path = tmp_path / "state.db"
    with contextlib.closing(sqlite3.connect(state_db_path)) as connection:
        connection.execute("CREATE TABLE pack_capability_grants (pack TEXT, capability TEXT)")
        connection.execute(
            "INSERT INTO pack_capability_grants VALUES (?, 'github_session')", (granted_pack,)
        )
        connection.commit()
    return state_db_path


@pytest.mark.parametrize(
    ("granted_pack", "expected_to_pass"), [("demo", True), ("", True), ("other", False)]
)
def test_a_credential_the_host_login_supplies_follows_the_pack_grant(
    tmp_path: Path, granted_pack: str, expected_to_pass: bool
) -> None:
    workspace = _workspace_with_pack(tmp_path, binding="binding_profile: mock")
    service_bin = tmp_path / "service-bin"
    _executable(service_bin, "gh")
    manager = _Manager(ServiceEnvironment(path=str(service_bin), env_file=tmp_path / "absent.env"))
    state_db_path = _grant_database(tmp_path, granted_pack)

    results = _by_name(_check_service_environment(workspace, lambda: manager, state_db_path))

    credential = results["service-credential-GH_TOKEN"]
    grant_command = "artalized pack grant --capability github_session --pack demo"
    assert credential.passed == expected_to_pass
    assert (grant_command in credential.detail) != expected_to_pass
    assert ("--credential GH_TOKEN" in credential.detail) != expected_to_pass


def test_a_granted_host_login_fails_when_the_service_path_lacks_its_command(
    tmp_path: Path, monkeypatch
) -> None:
    workspace = _workspace_with_pack(tmp_path, binding="binding_profile: mock")
    shell_bin = tmp_path / "shell-bin"
    _executable(shell_bin, "gh")
    monkeypatch.setenv("PATH", f"{shell_bin}{os.pathsep}{os.environ['PATH']}")
    manager = _Manager(ServiceEnvironment(path=str(tmp_path / "empty"), env_file=None))
    state_db_path = _grant_database(tmp_path, "demo")

    results = _by_name(_check_service_environment(workspace, lambda: manager, state_db_path))

    credential = results["service-credential-GH_TOKEN"]
    assert not credential.passed
    assert "'gh'" in credential.detail
    assert "run `artalized server install` from a shell where it resolves" in credential.detail
    assert "pack grant" not in credential.detail
