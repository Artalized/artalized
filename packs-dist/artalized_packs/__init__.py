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

"""The first-party pack content the platform ships, as an installable distribution.

The engine and the server both need the platform pack source, and neither imports
the other (REQ-SERVER-016), so the content cannot live inside either package. It
ships here instead: one distribution both depend on, one copy on disk, one version.

In a built distribution the pack tree is vendored into this package directory at
build time (see `packs-dist/hatch_build.py`), so `pack_source()` answers without a
repository checkout. In a checkout the directory is absent and `pack_source()`
returns None -- the engine and server then fall back to walking up to the
repository's own `packs/`, which keeps an edit under `packs/` live with no rebuild.
"""

from pathlib import Path

__all__ = ["PACK_SOURCE_DIRNAME", "pack_source"]

PACK_SOURCE_DIRNAME = "packs"


def pack_source() -> Path | None:
    """Return the vendored pack source directory, or None when running from a checkout.

    Returns:
        The directory holding the first-party packs, or None when this package
        carries no vendored copy (the editable-install / checkout case).
    """
    candidate = Path(__file__).resolve().parent / PACK_SOURCE_DIRNAME
    return candidate if candidate.is_dir() else None
