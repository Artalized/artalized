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

"""A registered server restarts itself onto an upgraded package once idle (REQ-PLATFORM-078).

`uv tool upgrade artalized` replaces the installed files and runs no artalized code, so the
server running on the old files has to notice the change itself. It never interrupts a run.
"""

import asyncio

import pytest

from artalized_server.upgrade_restart import UpgradeRestartWatcher


class _Scenario:
    def __init__(self, *, running: str, installed: str, active_runs: bool = False) -> None:
        self.installed = installed
        self.active_runs = active_runs
        self.upgrade_in_progress = False
        self.restart_requests = 0
        self.watcher = UpgradeRestartWatcher(
            running_version=running,
            read_installed_version=lambda: self.installed,
            has_active_run=self._has_active_run,
            on_upgrade=self._request_restart,
            upgrade_in_progress=lambda: self.upgrade_in_progress,
            interval_seconds=0.01,
        )

    def _has_active_run(self) -> bool:
        return self.active_runs

    def _request_restart(self) -> None:
        self.restart_requests += 1


def test_an_installed_version_that_differs_requests_a_restart_when_no_run_is_active() -> None:
    scenario = _Scenario(running="0.1.0", installed="0.2.0")

    assert scenario.watcher.check_once() is True
    assert scenario.restart_requests == 1


def test_a_current_server_never_restarts() -> None:
    scenario = _Scenario(running="0.2.0", installed="0.2.0")

    assert scenario.watcher.check_once() is False
    assert scenario.restart_requests == 0


def test_an_active_run_defers_the_restart_until_it_ends() -> None:
    scenario = _Scenario(running="0.1.0", installed="0.2.0", active_runs=True)

    assert scenario.watcher.check_once() is False
    assert scenario.restart_requests == 0

    scenario.active_runs = False

    assert scenario.watcher.check_once() is True
    assert scenario.restart_requests == 1


def test_a_supervised_upgrade_defers_the_restart_until_it_ends() -> None:
    scenario = _Scenario(running="0.1.0", installed="0.2.0")
    scenario.upgrade_in_progress = True

    assert scenario.watcher.check_once() is False
    assert scenario.restart_requests == 0

    scenario.upgrade_in_progress = False

    assert scenario.watcher.check_once() is True
    assert scenario.restart_requests == 1


def test_an_unreadable_installed_version_never_restarts() -> None:
    def unreadable() -> str:
        raise OSError("site-packages is being replaced")

    watcher = UpgradeRestartWatcher(
        running_version="0.1.0",
        read_installed_version=unreadable,
        has_active_run=lambda: False,
        on_upgrade=lambda: pytest.fail("restarted on an unreadable installed version"),
        upgrade_in_progress=lambda: False,
        interval_seconds=0.01,
    )

    assert watcher.check_once() is False


def test_an_unknown_installed_version_never_restarts() -> None:
    scenario = _Scenario(running="0.1.0", installed="0.0.0+unknown")

    assert scenario.watcher.check_once() is False


def test_the_polling_loop_restarts_once_the_run_ends_and_then_stops() -> None:
    scenario = _Scenario(running="0.1.0", installed="0.2.0", active_runs=True)

    async def scenario_steps() -> None:
        task = asyncio.create_task(scenario.watcher.run())
        await asyncio.sleep(0.05)
        assert scenario.restart_requests == 0
        scenario.active_runs = False
        await asyncio.wait_for(task, timeout=2)

    asyncio.run(scenario_steps())

    assert scenario.restart_requests == 1


def test_the_server_accepts_the_restart_on_upgrade_flag_and_defaults_it_off() -> None:
    from artalized_server.__main__ import _build_parser

    parser = _build_parser()

    assert parser.parse_args(["--restart-on-upgrade"]).restart_on_upgrade is True
    assert parser.parse_args([]).restart_on_upgrade is False
