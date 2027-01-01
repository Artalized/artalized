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

"""Which packs may use the host's Claude login without a grant of the owner.

The login pays for what an AI step does, so code by others needs the owner's yes, once per pack.
Code the owner already trusts needs none: the packs Artalized ships or signs, the owner's personal
packs, and the pipelines and packs a project holds itself.
"""

import base64
from pathlib import Path

from . import publisher_signing
from .pack_capability_grants import NO_PACK, OAUTH_SESSION_CAPABILITY, pack_holds_capability
from .pack_dependencies import PackDependencyError, read_declared_packs
from .pack_installs import PackInstallIndexError, read_pack_installs
from .pack_resolution import (
    PackResolutionError,
    authored_pack_root,
    generated_pack_owner,
    pack_provenance,
    pack_roots,
    platform_pack_source,
)
from .pack_sources import declared_pack_statement
from .update_manifest import PLATFORM_MANIFEST_PUBLIC_KEY

_ARTALIZED_PUBLISHER = publisher_signing.TrustPolicy(
    require_signatures=True,
    publishers={
        "artalized": publisher_signing.TrustedPublisher(
            publisher_id="artalized",
            name="Artalized",
            public_key=base64.b64decode(PLATFORM_MANIFEST_PUBLIC_KEY),
        )
    },
)


def pack_needs_no_login_grant(workspace_root: Path, pack: str) -> bool:
    """Whether *pack* may use the Claude login in *workspace_root* although nobody granted it.

    `NO_PACK` stands for a pipeline the project holds itself. A pack that cannot be read, or
    whose origin is unclear, needs a grant.
    """
    if pack == NO_PACK:
        return True
    try:
        owner = generated_pack_owner(workspace_root, pack)
        if owner is not None:
            return owner != pack and pack_needs_no_login_grant(workspace_root, owner)
        provenance = pack_provenance(workspace_root, pack)
        if provenance == "authored":
            # A step can write in the workspace, so a pack from elsewhere could place a copy of
            # itself among the project's own packs. A name that a source of others holds as
            # well is therefore not the project's own.
            own = {authored_pack_root(workspace_root, pack)}
            if (platform := platform_pack_source()) is not None:
                own.add(platform / pack)
            return all(root in own for root in pack_roots(workspace_root, pack))
        if provenance == "fetched":
            return _is_signed_by_artalized(workspace_root, pack)
    except (PackResolutionError, PackDependencyError, PackInstallIndexError, OSError):
        return False
    return provenance in ("first_party", "personal")


def pack_needs_login_grant(workspace_root: Path, pack: str, db_path: Path | None) -> bool:
    """Whether the owner still has to let *pack* use the Claude login."""
    return not pack_holds_capability(
        db_path, pack, OAUTH_SESSION_CAPABILITY
    ) and not pack_needs_no_login_grant(workspace_root, pack)


def _is_signed_by_artalized(workspace_root: Path, pack: str) -> bool:
    """Whether the installed *pack* is the release its declaration names, signed by Artalized."""
    declared = next(
        (entry for entry in read_declared_packs(workspace_root) or () if entry.name == pack), None
    )
    installed = read_pack_installs(workspace_root).get(pack)
    if declared is None or declared.origin is None or installed is None:
        return False
    if installed.source != declared.origin.identity():
        return False
    try:
        publisher_signing.verify(
            "pack",
            pack,
            declared.signature,
            lambda: declared_pack_statement(declared),
            _ARTALIZED_PUBLISHER,
        )
    except publisher_signing.PublisherVerificationError:
        return False
    return True
