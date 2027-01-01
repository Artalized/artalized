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

"""The operator's `update_check` setting, which switches the update check off.

The server and the CLI both need it, and the CLI also while no server runs, so it is read here
from the files themselves: the workspace's `.artalized/server.json` and the per-user
`~/.artalized/registered-service.json`.
"""

import json
import logging
from collections.abc import Iterable
from pathlib import Path

__all__ = ["UPDATE_CHECK_KEY", "update_check_is_on"]

UPDATE_CHECK_KEY = "update_check"

_logger = logging.getLogger(__name__)


def update_check_is_on(settings_files: Iterable[Path]) -> bool:
    """Whether no file switches the update check off. A file that does not exist says nothing.

    A file that cannot be read, or holds anything but true or false for the key, counts as off:
    it may be the one that was meant to stop every request.
    """
    return all([_is_on_in(path) for path in settings_files])


def _is_on_in(path: Path) -> bool:
    try:
        is_on = json.loads(path.read_text(encoding="utf-8")).get(UPDATE_CHECK_KEY, True)
    except FileNotFoundError:
        is_on = True
    except (OSError, ValueError, AttributeError, RecursionError):
        is_on = None
    if not isinstance(is_on, bool):
        _logger.warning("update check: switched off because %s cannot be read", path)
        is_on = False
    return is_on
