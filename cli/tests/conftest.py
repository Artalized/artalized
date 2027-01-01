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

"""Suite-wide fixtures for the CLI tests.

`ARTALIZED_SERVER_URL` is a process-global input that `load_config()` consults on
every call, so a developer or CI runner that exports it would otherwise silently
change the resolved URL under every test that asserts a concrete `server_url` --
including modules unrelated to the override feature. Neutralising it once here
keeps the whole suite hermetic; tests that exercise the override set it explicitly
with `monkeypatch.setenv`.
"""

import os
from pathlib import Path

import pytest

from artalized_cli.config import ENV_SERVER_URL

PYTEST_TEMPROOT_ENV_VAR = "PYTEST_DEBUG_TEMPROOT"
DISK_TEMPROOT = "/var/tmp"


def _route_pytest_temp_to_disk() -> None:
    """Keep pytest's per-run temp directories off the inode-capped tmpfs ``/tmp``.

    ``/tmp`` is a RAM-backed tmpfs with a hard inode cap, and a full run of a
    suite creates tens of thousands of files under its base temp directory.
    Repeated runs (a verify pass, a merge-base comparison) each leave a copy
    behind and exhaust the cap, after which nothing on the machine can create a
    file in ``/tmp``. pytest's own ``PYTEST_DEBUG_TEMPROOT`` moves its numbered
    ``pytest-N`` directories while keeping their locking and last-3-runs
    retention, so concurrent runs from different worktrees never collide the way
    a fixed ``--basetemp`` path would. An explicit value in the environment, or
    an explicit ``--basetemp``, still wins. The root is ``/var/tmp`` rather than
    a deeper cache directory because tests bind unix sockets under their temp
    directory and the kernel caps a socket path at 108 characters. Where
    ``/var/tmp`` is absent or unwritable the default ``/tmp`` stays. The same
    helper sits in the sibling packages' ``tests/conftest.py`` because each suite
    runs from its own package root and cannot import a shared module.
    """
    if PYTEST_TEMPROOT_ENV_VAR in os.environ:
        return
    if os.path.isdir(DISK_TEMPROOT) and os.access(DISK_TEMPROOT, os.W_OK):
        os.environ[PYTEST_TEMPROOT_ENV_VAR] = DISK_TEMPROOT


def pytest_configure(config: pytest.Config) -> None:
    """Route this suite's temp directories off ``/tmp`` before any fixture asks for one."""
    _route_pytest_temp_to_disk()


@pytest.fixture(autouse=True)
def _clear_server_url_override(monkeypatch: pytest.MonkeyPatch) -> None:
    """Keep server-URL resolution independent of the ambient environment."""
    monkeypatch.delenv(ENV_SERVER_URL, raising=False)


@pytest.fixture(autouse=True)
def _isolate_registered_service_discovery(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """Keep registered-service discovery independent of the real home directory.

    REQ-PLATFORM-049: `load_config()`/`_resolve_server_url()` fall back to
    `~/.artalized/registered-service.json` by default. A real registered service
    running on the machine running these tests would otherwise resolve a real
    endpoint under tests that expect discovery to come up empty. Every test gets
    its own never-created path by default; tests that exercise the registered-
    service layer create a file at this same path explicitly.
    """
    import artalized_cli.dev_server_discovery as discovery_module

    monkeypatch.setattr(
        discovery_module,
        "REGISTERED_SERVICE_CONFIG_PATH",
        tmp_path / "isolated-home" / ".artalized" / "registered-service.json",
    )


@pytest.fixture(autouse=True)
def _isolate_service_manager(monkeypatch: pytest.MonkeyPatch) -> None:
    """Keep `server restart`'s failed-service recovery off the real service manager.

    An unreachable server makes `artalized server restart` consult the platform's service
    manager. Without this, a test against an unreachable server would query (and could reset)
    the real systemd/launchd/Task Scheduler service of the machine running the suite. Tests of
    the recovery inject their own factory.
    """
    import artalized_cli.commands.server as server_module
    from artalized_cli.service import ServiceManagerError

    def _no_service_manager() -> None:
        raise ServiceManagerError("service manager disabled in tests")

    monkeypatch.setattr(server_module, "build_service_manager", _no_service_manager)


@pytest.fixture(autouse=True)
def _no_update_check(monkeypatch: pytest.MonkeyPatch) -> None:
    """Keep `server status` from asking the package index and artalized.com for a newer version.

    The tests of the update lines put the real function back, against a loopback site.
    """
    import artalized_cli.commands.server as server_module

    monkeypatch.setattr(server_module, "update_status_lines", lambda *_args, **_options: [])
