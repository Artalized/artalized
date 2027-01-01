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

"""The files in a project's configuration folder that belong to the owner and not to a step.

A step can write its whole workspace, and the workspace holds the configuration folder. These files
decide what a step may do, or hold what it may not know, so every sandbox covers them.
"""

from pathlib import Path

from .config_root import config_root, default_config_root
from .publisher_signing import TRUST_FILENAME

_STATE_DATABASE = "state.db"
_CREDENTIALS = "credentials.env"
# Written by the server: what the owner's own programs sign in with.
_LOCAL_ACCESS_DIRECTORY = "local-access"

# Shown to a step as they are, and never writable: a step could let itself in with them at the
# next start of the server.
_READ_ONLY_NAMES = ("server.json", "server.local.json", "dev.json", TRUST_FILENAME)

# What a step finds in the place of a hidden file.
_HIDDEN_FILE_NOTICE = Path(__file__).with_name("templates") / "hidden-from-steps.txt"


def owner_file_binds(workspace_root: Path) -> dict[Path, Path]:
    """Return what a sandbox shows in the place of each such file, by its path.

    A step gets the credentials it declared as variables, and reads the state database through the
    engine's tools, so it finds a notice in the place of both. Only files that exist are named.
    """
    folders = {default_config_root(workspace_root).resolve(), config_root(workspace_root).resolve()}
    binds: dict[Path, Path] = {}
    for folder in sorted(folders):
        hidden = [folder / _CREDENTIALS, *(folder / _LOCAL_ACCESS_DIRECTORY).glob("*")]
        if (folder / _STATE_DATABASE).exists():
            # SQLite makes and removes its two companion files as it goes. They are covered while
            # they are absent too, because one that a step creates is read as part of the database.
            hidden += [folder / f"{_STATE_DATABASE}{suffix}" for suffix in ("", "-wal", "-shm")]
        for path in hidden:
            if path.exists() or path.name.startswith(_STATE_DATABASE):
                binds[path.resolve()] = _HIDDEN_FILE_NOTICE
        for name in _READ_ONLY_NAMES:
            if (folder / name).is_file():
                path = (folder / name).resolve()
                binds[path] = path
    return binds
