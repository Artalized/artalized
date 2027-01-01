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

import importlib

import pytest


class TestRemovedSurfacesAreAbsent:
    """Removed surfaces must be absent from the binary entirely (not hidden, not
    stubbed), so importing any of them must fail.

    REQ-CLI-008 AC-002 removed the session, project and pipeline surfaces.
    REQ-CLI-040 AC-001 removed the full-screen interface: ``artalized_cli.tui`` and
    the whole ``artalized_cli.screens`` and ``artalized_cli.widgets`` packages.
    """

    @pytest.mark.parametrize(
        "module_name",
        [
            "artalized_cli.session",
            "artalized_cli.tui",
            "artalized_cli.screens",
            "artalized_cli.widgets",
            "artalized_cli.screens.projects",
            "artalized_cli.screens.pipelines",
            "artalized_cli.widgets.add_project_form",
            "artalized_cli.widgets.repair_config_modal",
        ],
    )
    def test_module_is_not_importable(self, module_name: str) -> None:
        with pytest.raises(ModuleNotFoundError):
            importlib.import_module(module_name)
