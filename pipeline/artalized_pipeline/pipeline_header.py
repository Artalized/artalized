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

"""The `pipeline:` section of a pipeline file, parsed once per version of the file.

A pipelines listing reads a few top-level fields (`pack`, `user_invocable`,
`binding_profile`, `auto_start`) from every registered pipeline on every request, and the
catalog also follows each pipeline into the ones it calls. Parsing a file again for each
field and each caller made a listing take tens of seconds on projects with a large
generated pack, so the section is kept per (path, modification time, size)
and parsed with libyaml when it is available.
"""

from __future__ import annotations

from collections.abc import Mapping
from functools import lru_cache
from pathlib import Path
from types import MappingProxyType
from typing import Any

import yaml

_SAFE_LOADER = getattr(yaml, "CSafeLoader", yaml.SafeLoader)


@lru_cache(maxsize=4096)
def _pipeline_section_of(yaml_path: Path, modified_ns: int, size: int) -> Mapping[str, Any] | None:
    """Parse the file once per version of it; *modified_ns* and *size* key the cache."""
    section: Mapping[str, Any] | None = None
    try:
        parsed = yaml.load(yaml_path.read_text(encoding="utf-8"), Loader=_SAFE_LOADER)
    except (OSError, UnicodeDecodeError, yaml.YAMLError):
        parsed = None
    if isinstance(parsed, dict) and isinstance(parsed.get("pipeline"), dict):
        section = MappingProxyType(parsed["pipeline"])
    return section


def pipeline_section(yaml_path: Path) -> Mapping[str, Any] | None:
    """Return the file's `pipeline:` mapping, read-only, or None.

    None when the file is missing, unreadable or malformed, or has no `pipeline:`
    mapping. Callers apply their own field defaults; schema validation stays the
    engine's job at config load time.
    """
    try:
        stat = yaml_path.stat()
    except OSError:
        return None
    return _pipeline_section_of(yaml_path, stat.st_mtime_ns, stat.st_size)
