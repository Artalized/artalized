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

"""``artalized server status`` reports a server older than the installed package (REQ-PLATFORM-078 AC-004)."""

import io
import json
import os
from pathlib import Path

from artalized_cli.app import build_arg_parser
from artalized_cli.commands import EXIT_OK
from artalized_cli.commands import server as server_command
from artalized_cli.config import Config
from artalized_cli.service import ServiceStatus


class _StatusManager:
    def __init__(self, status: ServiceStatus) -> None:
        self._status = status

    def status(self) -> ServiceStatus:
        return self._status


def _installed_package(site_packages: Path, version: str) -> None:
    dist_info = site_packages / f"artalized-{version}.dist-info"
    dist_info.mkdir(parents=True)
    (dist_info / "METADATA").write_text(
        f"Metadata-Version: 2.1\nName: artalized\nVersion: {version}\n"
    )


def _record(tmp_path: Path, *, running_version: str, installed_version: str, pid: int) -> Path:
    site_packages = tmp_path / "site-packages"
    _installed_package(site_packages, installed_version)
    record = tmp_path / "registered-service.json"
    record.write_text(
        json.dumps(
            {
                "port": 8765,
                "server_version": running_version,
                "server_pid": pid,
                "server_install_path": str(site_packages),
            }
        )
    )
    return record


def _status(record: Path, status: ServiceStatus) -> str:
    stdout = io.StringIO()
    code = server_command.run(
        build_arg_parser().parse_args(["server", "status"]),
        Config(server_url="ws://127.0.0.1:65535"),
        stdout=stdout,
        stderr=io.StringIO(),
        service_manager_factory=lambda: _StatusManager(status),
        registered_service_record_path=record,
    )
    assert code == EXIT_OK
    return stdout.getvalue()


_RUNNING = ServiceStatus(installed=True, running=True, detail="Installed, running (enabled).")


def test_a_running_server_older_than_the_installed_package_is_reported(tmp_path: Path) -> None:
    record = _record(tmp_path, running_version="0.1.0", installed_version="0.2.0", pid=os.getpid())

    output = _status(record, _RUNNING)

    assert "The running server is version 0.1.0, older than the installed package 0.2.0" in output
    assert "artalized server restart" in output


def test_a_current_server_is_not_reported(tmp_path: Path) -> None:
    record = _record(tmp_path, running_version="0.2.0", installed_version="0.2.0", pid=os.getpid())

    assert "older than the installed package" not in _status(record, _RUNNING)


def test_a_record_of_a_dead_server_is_not_reported(tmp_path: Path) -> None:
    record = _record(
        tmp_path, running_version="0.1.0", installed_version="0.2.0", pid=2**22 + 12345
    )

    assert "older than the installed package" not in _status(record, _RUNNING)


def test_a_stopped_service_is_not_compared(tmp_path: Path) -> None:
    record = _record(tmp_path, running_version="0.1.0", installed_version="0.2.0", pid=os.getpid())
    stopped = ServiceStatus(installed=True, running=False, detail="Installed, stopped (enabled).")

    assert "older than the installed package" not in _status(record, stopped)
