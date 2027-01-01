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

"""Refusal to register an executable that lives in a temporary or cache environment.

``uvx artalized server install`` runs ``artalized-server`` out of an ephemeral environment under
uv's cache; registering it would point the service at a path uv later prunes. The same holds for
a ``pipx run`` cache and the system temporary directory (REQ-PLATFORM-078).
"""

import os
import sys
import tempfile
from collections.abc import Mapping
from pathlib import Path


def _uv_cache_dir(environ: Mapping[str, str], home: Path) -> Path:
    explicit = environ.get("UV_CACHE_DIR")
    if explicit:
        return Path(explicit).expanduser()
    if sys.platform == "darwin":
        return home / "Library" / "Caches" / "uv"
    if sys.platform.startswith("win"):
        local_app_data = environ.get("LOCALAPPDATA")
        return (
            (Path(local_app_data) if local_app_data else home / "AppData" / "Local")
            / "uv"
            / "cache"
        )
    xdg_cache = environ.get("XDG_CACHE_HOME")
    return (Path(xdg_cache) if xdg_cache else home / ".cache") / "uv"


def _pipx_run_caches(environ: Mapping[str, str], home: Path) -> list[Path]:
    caches = [
        home / ".local" / "pipx" / ".cache",
        home / ".local" / "share" / "pipx" / ".cache",
        home / ".cache" / "pipx",
        home / "Library" / "Caches" / "pipx",
        home / "Library" / "Application Support" / "pipx" / ".cache",
    ]
    pipx_home = environ.get("PIPX_HOME")
    if pipx_home:
        caches.append(Path(pipx_home).expanduser() / ".cache")
    return caches


def temporary_location_reason(
    exec_path: str, *, environ: Mapping[str, str] | None = None, home: Path | None = None
) -> str | None:
    """Why ``exec_path`` lives in a temporary or cache environment, or None when it does not.

    The check is on the resolved real path, so a symlink from a permanent location into a cache
    is still refused.
    """
    resolved_environ = os.environ if environ is None else environ
    resolved_home = Path.home() if home is None else home
    real_path = Path(exec_path).resolve()
    candidates = [
        ("the uv cache", _uv_cache_dir(resolved_environ, resolved_home)),
        *(
            ("the pipx run cache", cache)
            for cache in _pipx_run_caches(resolved_environ, resolved_home)
        ),
        ("the system temporary directory", Path(tempfile.gettempdir())),
    ]
    for description, location in candidates:
        if real_path.is_relative_to(location.resolve()):
            return f"{real_path} is inside {description} ({location})"
    return None
