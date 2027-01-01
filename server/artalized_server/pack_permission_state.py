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

"""What a client shows about the permissions of an installed pack."""

from pathlib import Path

from artalized_pipeline.claude_login_trust import pack_needs_no_login_grant
from artalized_pipeline.pack_permissions import pack_permissions
from artalized_pipeline.pack_resolution import PackResolutionError, pack_provenance


def pack_permission_state(workspace_root: Path, pack: str, db_path: Path | None) -> dict:
    """The `permissions` a pack asks for, and whether it is `usable` with the ones it holds.

    Packs of the platform and of the project itself are always usable and are not scanned. A
    release that Artalized signed is usable too, but still reports what it asks for.
    """
    trusted = pack_needs_no_login_grant(workspace_root, pack)
    if trusted and not _is_fetched(workspace_root, pack):
        return {"permissions": [], "usable": True}
    permissions = pack_permissions(workspace_root, pack, db_path)
    return {
        "permissions": [
            {"capability": permission.capability, "granted": permission.granted}
            for permission in permissions
        ],
        "usable": trusted or all(permission.granted for permission in permissions),
    }


def _is_fetched(workspace_root: Path, pack: str) -> bool:
    try:
        return pack_provenance(workspace_root, pack) == "fetched"
    except PackResolutionError:
        return False
