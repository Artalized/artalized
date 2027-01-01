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

"""The server suite never reads or writes the owner's real ``~/.artalized``."""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

from artalized_server import dev_config, store

from .conftest import SESSION_HOME_KEY


def test_import_time_home_constants_point_into_the_session_home(request) -> None:
    session_home = request.config.stash[SESSION_HOME_KEY]

    assert dev_config._REGISTERED_SERVICE_CONFIG_PATH.is_relative_to(session_home)
    assert dev_config._FALLBACK_STATE_DB.is_relative_to(session_home)
    assert store.DEFAULT_DB_PATH.is_relative_to(session_home)


def test_each_test_has_its_own_home_that_a_subprocess_inherits(
    request, isolated_home: Path
) -> None:
    session_home = request.config.stash[SESSION_HOME_KEY]

    child_home = subprocess.run(
        [sys.executable, "-c", "from pathlib import Path; print(Path.home())"],
        capture_output=True,
        text=True,
        check=True,
    ).stdout.strip()

    assert Path.home() == isolated_home
    assert isolated_home != session_home
    assert child_home == str(isolated_home)
    assert "XDG_DATA_HOME" not in os.environ
