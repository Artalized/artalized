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

"""Unit coverage for the platform-selecting `ServiceManager` factory (REQ-PLATFORM-044 AC-003:
the CLI command layer never needs to know which service manager is in play -- this factory is
the one place that does)."""

import pytest

from artalized_cli.service.base import ServiceManagerError
from artalized_cli.service.detect import build_service_manager
from artalized_cli.service.launchd import LaunchdServiceManager
from artalized_cli.service.systemd import SystemdUserServiceManager
from artalized_cli.service.windows_task import WindowsTaskServiceManager


class TestBuildServiceManager:
    def test_linux_selects_systemd(self) -> None:
        assert isinstance(build_service_manager("linux"), SystemdUserServiceManager)

    def test_darwin_selects_launchd(self) -> None:
        assert isinstance(build_service_manager("darwin"), LaunchdServiceManager)

    def test_windows_selects_task_scheduler(self) -> None:
        assert isinstance(build_service_manager("windows"), WindowsTaskServiceManager)

    def test_unsupported_platform_raises(self) -> None:
        with pytest.raises(ServiceManagerError, match="No managed-service backend"):
            build_service_manager("plan9")
