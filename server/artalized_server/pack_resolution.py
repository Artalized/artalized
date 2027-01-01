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

"""Where a pack's files live: authored, referenced, fetched, or the platform that ships it.

Mirror of `pipeline/artalized_pipeline/pack_resolution.py`, kept structurally
identical for the reason `packs.py` is: the server and the pipeline engine are
independent packages integrating only through the CLI/subprocess contract
(REQ-SERVER-016), never by importing each other. `artalized-pipeline` is a
*dev-only* dependency of `artalized-server` (see `server/pyproject.toml`),
declared so the parity tests can parse and import the engine copy; a published
server install carries no engine package at all, which is why this resolver is
duplicated rather than imported.

**Changing this module -- read this first.**

The duplication is a real, measured cost: this is roughly 1,300 lines of
hand-mirrored code (the referenced layer added about 370 of them), and every line added here is a line that must be added
there. It is accepted only because it is *mechanically enforced* rather than
conventional. `server/tests/test_pack_resolution.py` diffs the two modules'
public function names, signatures and bodies, their public class bodies, their
module-level assignments (names and values alike) and their `__all__`, so a
one-sided edit fails CI instead of becoming a behavioural divergence discovered
at run time -- which is exactly how the mirror last drifted, leaving the server
reporting no first-party contracts or binding profiles while the engine
resolved both.

So, when changing either copy:

1. Make the identical edit in the other copy, in the **same commit**. A
   pipeline-side change without the server-side twin, or the reverse, is an
   incomplete change.
2. Run `server/tests/test_pack_resolution.py`. It is the only thing standing
   between this module and silent drift; never make a parity failure pass by
   adding to `SERVER_ONLY_NAMES`, `ENGINE_ONLY_NAMES` or `DIVERGENT_BODIES`
   unless the asymmetry is genuinely deliberate and stated in this docstring.
3. Whatever you add here, add to `__all__`; the parity test checks the exported
   surface, not just the definitions.

Extracting a third shared installable module would retire all of the above and
is the right eventual fix; it is a cross-package refactor, not something to do
incidentally while changing behaviour.

Five divergences are deliberate and are the only ones the parity test allows:

- `platform_pack_source` walks up from this module's own installation rather
  than importing the engine's `platform_root`, which lives in the other package.
  The two bodies differ; the answers must not, which is why the parity test
  additionally asserts they resolve to the same path at run time.
- `pipeline_yaml_path` is server-only: it resolves a *registration row*, a
  concept the engine does not have.
- `waiting_build_message` is server-only for the same reason: it names the waiting
  build behind a registration row that resolves to no file.
- `resolve_prompt_file` is engine-only: it bounds the file the engine reads and sends
  to a model for an agent's `prompt_file:`. The server never runs a node; what it
  serves is bounded by `script_read.py`.
- `PACK_SOURCE_DIRNAME` is assigned here but re-exported from `platform_root`
  in the engine copy -- a consequence of the first divergence. The value is
  identical; only the assignment is one-sided.

A workspace holds packs in up to four places:

    .artalized/packs/<pack>/           the authored layer -- a pack this
                                        workspace owns and hand-maintains.
                                        No install, deploy or prune ever
                                        writes to or deletes this directory.
    <checkout>/                        the referenced layer -- a pack developed
                                        in its own repository, declared in
                                        `.artalized/dependencies.json` by a
                                        `packs` entry carrying a `checkout`
                                        path and read straight from that local
                                        checkout. Nothing copies, writes into
                                        or deletes it, and it is never fetched.
    .artalized/packs-fetched/<pack>/   the fetched layer -- a third-party pack
                                        installed from a declared origin. Wiped
                                        and re-copied on every install, exactly
                                        as `.artalized/packs/` used to be
                                        before this module split the two apart.
    <platform>/packs/<pack>/           the platform layer -- a first-party
                                        pack, never installed, read straight
                                        out of the running platform's own
                                        source tree.

Resolution is **layered per file**, authored first, then referenced, then
fetched, then platform:

    .artalized/packs/<pack>/<file>          the authored layer
    <checkout>/<file>                       the referenced layer
    .artalized/packs-fetched/<pack>/<file>  the fetched layer
    <platform>/packs/<pack>/<file>          the platform layer

so a file a workspace authors wins over the same-named file of a referenced,
fetched or platform pack, a referenced pack's file wins over a fetched or
platform pack's, and a fetched pack's file wins over a platform pack's, while
every other file of the same pack keeps resolving from whichever layer
provides it. A pack name is expected to occupy exactly one layer in practice
-- the install and deploy paths refuse a fetched or platform name that
collides with an authored one -- so the ordering mostly matters for the
per-file override case: a workspace may drop a single file into its authored
directory under a referenced, fetched or first-party pack's own name to
override just that file. A referenced pack's name, by contrast, is refused at
startup (`validate_referenced_packs`) when another referenced entry, a fetched
pack or a platform pack already holds it.

Design notes on the referenced layer (REQ-PLATFORM-070):

- The resolver reads the referenced entries of `.artalized/dependencies.json`
  itself, leniently, instead of importing `pack_dependencies`: that module imports
  this one (a cycle), and this module is hand-mirrored into the server, which must
  resolve a referenced pack without the engine's declaration reader. The strict
  reader in `pack_dependencies` and `pack_sources.parse_referenced_pack` refuse a
  malformed entry at load; this reader only skips what it cannot use, so
  resolution keeps answering for the rest of the workspace. Both share one key
  set (`name`, `git`, `ref`, `checkout`), and `ReferencedPack` lives here because
  the mirrored server copy needs the type and `pack_sources` only parses into it.
- `validate_referenced_packs` is the single owner of the *startup* collision rule
  over live sources (two referenced entries, a fetched pack, a platform pack). The
  declaration reader additionally refuses an entry that shares a name with another
  entry, because it can name both entries by position before anything is on disk;
  `install-packs` classification refuses a platform name for the same reason.
- A checkout's `HEAD` is read from the repository's own files, because the
  engine spawns no process outside the sandbox boundary; that reader is private
  to the validator and stays beside it for the same mirroring reason.
- `platform_read_root` answers "which pack directory does a sandboxed script need
  read access to when its file resolved outside the workspace": the referenced
  checkout joins the platform and config-root cases through the separate
  `_referenced_pack_directory` helper.

The authored location is configurable per workspace (`AUTHORED_PACK_SOURCE_ENV_VAR`)
and defaults to `.artalized/packs/`, the workspace pack namespace. The fetched
location is fixed and carries no override: `.artalized/packs-fetched/` is not
a per-workspace decision, it is where the deploy mechanism always writes.

The personal layer (REQ-PACK-022) is a fifth source, owned by the operator rather
than by any one workspace: `<personal source>/<pack>/`, `~/.artalized/packs/` by
default and `ARTALIZED_PERSONAL_PACK_SOURCE` when overridden. It is read straight
from where it lives, never copied into a workspace, and sits after the three
workspace layers and before the platform layer. It shadows **whole-pack**: a pack
name any workspace layer holds hides the personal pack of that name for that
workspace, so the files of the two are never mixed. The default is derived from the
home directory at call time, never at import, so a process started under another
HOME resolves that HOME's source. A personal pack named like a first-party pack is
refused at startup (`validate_personal_packs`), as is a personal source located
inside a project workspace, which a sandboxed node could otherwise write to.

A pack file's address no longer encodes which of these four layers, or which
physical path, answers it: `pack_address` builds a `<pack>:<relative>` string,
and `resolve_pack_address` resolves it by walking the layers above. That is
what lets the address survive a change to the authored location's
configuration, or a platform upgrade that moves nothing on disk that the
address was ever allowed to name.

Contracts, mock workflows and binding profiles (REQ-PIPELINE-039) resolve
through this exact same per-pack mechanism -- `resolve_pack_file(workspace_root,
pack_name, "contracts", "<name>.json")` and its `mock-workflows`/`bindings`
siblings -- rather than through a separate workspace-global namespace
(REQ-PLATFORM-046). A pack's own `contracts/`, `mock-workflows/` and
`bindings/` directories are copied into its installed namespace exactly like
its `nodes/`, `pipelines/` and `scripts/` directories are, so two packs that
ship the same filename in one of these directories install and resolve
side by side -- each through its own pack address -- with nothing to collide.

`.artalized/contracts/`, `.artalized/mock-workflows/` and `.artalized/bindings/`
remain as a flat, pack-agnostic **operator override** layer only:
`resolve_workspace_artifact` checks that one location and nothing else. A file
an operator places there by bare filename overrides the pack-shipped artifact
of that name for every pack that ships one -- the one deliberate way a
workspace-level file shadows a pack artifact. It carries no ownership record:
an install neither writes to it nor reads from it, and two packs shipping the
same filename in their own namespaces are never refused.
"""

import json
import logging
import os
import re
import shlex
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from functools import lru_cache
from itertools import product
from pathlib import Path
from types import ModuleType

import yaml

from artalized_pipeline.config_root import config_root, default_config_root
from artalized_pipeline.config_sources import (
    ConfigSources,
    ConfigSourcesError,
    lenient_setting_text,
    load_config_sources,
)
from artalized_pipeline.git_worktree import linked_worktree_owner
from artalized_pipeline.pack_resolution import PackResolutionError as _EnginePackResolutionError
from artalized_pipeline.pack_resolution import generated_pack_scope as _engine_generated_pack_scope

from .config_root import resolve_logical_config_path

try:
    import artalized_packs as _artalized_packs
except ImportError:  # Checkout without the pack distribution wired into the venv.
    _artalized_packs: ModuleType | None = None

__all__ = [
    "PERSONAL_PACK_SOURCE_DEFAULT_SEGMENTS",
    "PERSONAL_PACK_SOURCE_ENV_VAR",
    "list_personal_pack_names",
    "pack_provenance",
    "personal_pack_root",
    "personal_pack_source",
    "shadowed_personal_packs",
    "validate_personal_packs",
    "AUTHORED_PACK_NAMESPACE_SEGMENTS",
    "AUTHORED_PACK_SOURCE_ENV_VAR",
    "FETCHED_PACK_NAMESPACE_SEGMENTS",
    "GENERATED_PACK_NAMESPACE_SEGMENTS",
    "GENERATED_RUN_MARKER_DIRECTORY",
    "LEGACY_PACK_NAMESPACE_SEGMENTS",
    "PACK_SOURCE_DIRNAME",
    "PACK_SOURCE_ENV_VAR",
    "BUILDS_DIRECTORY",
    "PackBuild",
    "PackBuildWaitingError",
    "PackIdentityError",
    "GeneratedPackKeyError",
    "PackResolutionError",
    "PipelineReferenceResolution",
    "RECORDED_PACK_ERRORS",
    "REFERENCED_PACK_CHECKOUT_KEY",
    "ReferencedPack",
    "StaleFetchedPackLayoutError",
    "StalePackNamespaceError",
    "authored_pack_root",
    "authored_pack_source",
    "declared_pipeline_pack",
    "describe_pipeline_reference_search",
    "fetched_pack_root",
    "fetched_pack_source",
    "current_generated_pack_keys",
    "first_party_pack_names",
    "generated_pack_owner",
    "generated_pack_root",
    "generated_pack_scope",
    "recorded_generated_pack_scope",
    "is_first_party_pack",
    "is_referenced_pack",
    "list_authored_pack_names",
    "list_fetched_pack_names",
    "list_pack_names",
    "list_pack_source_names",
    "list_referenced_pack_names",
    "list_workspace_artifacts",
    "locate_pack_directory",
    "pack_address",
    "pack_of_pipeline_path",
    "pack_read_grants",
    "pack_roots",
    "pipeline_reference_layers",
    "pipeline_yaml_path",
    "platform_pack_root",
    "platform_pack_source",
    "platform_read_root",
    "referenced_pack_checkout",
    "referenced_pack_root",
    "referenced_packs",
    "remembered_pack_roots_scope",
    "resolve_pack_address",
    "resolve_pack_directory",
    "resolve_pack_file",
    "resolve_pack_root",
    "resolve_pipeline_reference",
    "refuse_stale_pack_namespace",
    "resolve_workspace_artifact",
    "selected_pack_build",
    "split_pack_address",
    "staged_pack_scope",
    "validate_referenced_packs",
    "waiting_build_message",
]

# The authored-pack namespace inside a workspace, as path segments. This is
# the directory a workspace owns: nothing an install, a deploy or a prune runs
# ever writes to or deletes it. It carries the name and the path the single
# `.artalized/packs/` namespace held before the authored/fetched split, so a
# workspace that already used it to hold a hand-placed or per-file-overriding
# pack keeps resolving unchanged.
AUTHORED_PACK_NAMESPACE_SEGMENTS = ("packs",)

# The fetched-pack namespace inside a workspace, as path segments. Wiped and
# re-copied on every install -- the behaviour `.artalized/packs/` used to carry
# before the split. Fixed: unlike the authored location, there is no override
# for this path, because the deploy mechanism -- not the operator -- owns it.
FETCHED_PACK_NAMESPACE_SEGMENTS = ("packs-fetched",)


# The key that marks a `packs` entry in `.artalized/dependencies.json` as a
# referenced pack: one read straight from a local checkout of the repository
# that holds it, never copied. An entry carrying it is never fetched.
REFERENCED_PACK_CHECKOUT_KEY = "checkout"

_DEPENDENCIES_FILENAME = "dependencies.json"
_PACKS_KEY = "packs"
_MANIFEST_FILENAME = "manifest.json"
_COMMIT_SHA_RE = re.compile(r"^[0-9a-f]{40}$")

_logger = logging.getLogger(__name__)

# Names the authored-pack source explicitly, overriding the workspace default
# of `.artalized/packs/`. This is what lets the Artalized repository -- which
# is simultaneously the platform and a workspace -- point its own authored
# location at its own `packs/` source, so a pack it authors for its own use
# (its generator pack, say) resolves as an authored pack without a copy ever being
# made.
AUTHORED_PACK_SOURCE_ENV_VAR = "ARTALIZED_AUTHORED_PACK_SOURCE"

# Directory name the platform's own pack source is found under, walking up
# from this module's own installation.
PACK_SOURCE_DIRNAME = "packs"

# Names the platform pack source explicitly, overriding the walk up from the
# server's own installation. The derivation is correct for a server running out
# of an Artalized tree; this is for the deployments where it is not -- and for
# the tests that need a fixture pack source rather than the repository's own.
PACK_SOURCE_ENV_VAR = "ARTALIZED_PACK_SOURCE"

# Names the personal pack source explicitly (REQ-PACK-022). The server resolves the
# operator's choice once at start -- this variable, then `personal_pack_source` in
# `.artalized/server.json`, then the default below -- and exports the answer through
# this variable to every engine subprocess it spawns.
PERSONAL_PACK_SOURCE_ENV_VAR = "ARTALIZED_PERSONAL_PACK_SOURCE"

# The default personal pack source, as segments below the operator's home directory.
# Joined to the home directory at call time (`personal_pack_source`), never at import:
# a server started under an isolated HOME must resolve that HOME's source.
PERSONAL_PACK_SOURCE_DEFAULT_SEGMENTS = (".artalized", "packs")

# The name the pack namespace carried before packs stopped being called prefabs.
# Kept only so a workspace still holding it can be refused by name; nothing ever
# resolves through it.
LEGACY_PACK_NAMESPACE_SEGMENTS = ("prefabs",)

# A pack address is `<pack-name>:<relative/path>`. The pack-name character
# class matches exactly what a real pack name is allowed to be (letters,
# digits, dash, underscore, dot -- never a separator, and never empty), which
# is deliberately narrower than "anything but a colon": an inline shell body
# routinely contains a colon of its own (a URL scheme, a `docker run -p
# 8080:8080`, an option argument), and a wide pack-name class would misread
# one as a pack address. The character class is what keeps `script:` startup
# validation (`_validate_pack_script_reference` in `engine.py`) from treating
# an inline command as an unresolved pack reference.
_PACK_ADDRESS_RE = re.compile(r"^(?P<pack>[A-Za-z0-9_.-]+):(?P<relative>.+)$")


@dataclass(frozen=True)
class ReferencedPack:
    """One `packs` entry that references a pack in a local checkout.

    `checkout` is the path exactly as declared (absolute, or relative to the
    workspace root); `referenced_pack_checkout` resolves it. `ref` is the full
    commit SHA the workspace is tested against, compared with the checkout's
    `HEAD` at startup.
    """

    name: str
    git: str
    ref: str
    checkout: str


class PackResolutionError(Exception):
    """Raised when a pack artifact cannot be resolved from any layer."""


class PackIdentityError(PackResolutionError):
    """Raised when an explicitly declared pack identity cannot hold for a pipeline file."""


class StalePackNamespaceError(PackResolutionError):
    """Raised when a workspace still carries the pre-rename `.artalized/prefabs/`."""


class StaleFetchedPackLayoutError(PackResolutionError):
    """Raised when a workspace still carries fetched packs under the pre-split layout.

    Before the authored/fetched split, every fetched pack was deployed into
    the same `.artalized/packs/` directory that is now reserved for authored
    packs. The install and artifact ownership indices are written only by the
    deploy path that used to target that directory, so either one existing
    without the new `.artalized/packs-fetched/` directory existing is the
    signature of a workspace that has not re-installed since the split: its
    fetched packs are still sitting where authored packs now live.
    """


def refuse_stale_pack_namespace(workspace_root: Path) -> None:
    """Refuse a workspace still holding a retired pack layout.

    Two retired layouts are refused, both before anything is read or written:

    * `.artalized/prefabs/` -- the pre-rename pack namespace (REQ-PLATFORM-034).
    * `.artalized/packs/` holding fetched packs from before the authored/fetched
      split (REQ-PLATFORM-036) -- detected by the presence of the fetched-pack
      install or artifact ownership index without the new fetched-pack
      directory that index now implies.

    There is deliberately no fallback and no dual-path read for either: a
    workspace resolves from exactly one layout.

    Args:
        workspace_root: Root of the target workspace.

    Raises:
        StalePackNamespaceError: The workspace holds `.artalized/prefabs/`.
        StaleFetchedPackLayoutError: The workspace holds fetched-pack records
            from before the split, with no `.artalized/packs-fetched/` yet.
    """
    stale = config_root(workspace_root).joinpath(*LEGACY_PACK_NAMESPACE_SEGMENTS)
    if stale.is_dir():
        current = config_root(workspace_root).joinpath(*AUTHORED_PACK_NAMESPACE_SEGMENTS)
        raise StalePackNamespaceError(
            f"workspace holds the retired pack namespace {stale}: packs moved from "
            f"'.artalized/{'/'.join(LEGACY_PACK_NAMESPACE_SEGMENTS)}/' to "
            f"'.artalized/{'/'.join(AUTHORED_PACK_NAMESPACE_SEGMENTS)}/' and nothing resolves "
            f"from the old path. Remove {stale} and re-run `artalized-engine "
            f"install-packs {workspace_root}` to repopulate {current}."
        )

    fetched_dir = fetched_pack_source(workspace_root)
    if fetched_dir.is_dir():
        return
    artalized_dir = config_root(workspace_root)
    split_markers = (
        artalized_dir / "pack-installs.json",
        artalized_dir / "pack-artifacts.json",
    )
    marker = next((path for path in split_markers if path.is_file()), None)
    if marker is None:
        return
    authored_dir = config_root(workspace_root).joinpath(*AUTHORED_PACK_NAMESPACE_SEGMENTS)
    raise StaleFetchedPackLayoutError(
        f"workspace holds fetched-pack records ({marker}) from before authored "
        f"and fetched packs were split into separate directories, but has no "
        f"{fetched_dir}: fetched packs installed under the pre-split layout are "
        f"still sitting in {authored_dir}, which now resolves only authored "
        f"packs. Re-run `artalized-engine install-packs {workspace_root}` to "
        f"install fetched packs into {fetched_dir}, then remove any leftover "
        f"fetched pack directory from {authored_dir} that is not one you author."
    )


def authored_pack_source(workspace_root: Path) -> Path:
    """Return the workspace's authored-pack source directory.

    Configurable per workspace via `AUTHORED_PACK_SOURCE_ENV_VAR`; defaults to
    the workspace pack namespace, `.artalized/packs/`. The override is an
    absolute path so it can name a directory outside the workspace entirely --
    the Artalized repository, run as its own workspace, points it at its own
    `packs/` platform pack source, so its own packs resolve unchanged whether
    they are addressed as authored or as first-party.

    Args:
        workspace_root: Root of the target workspace.

    Returns:
        The authored-pack source directory (may not exist).
    """
    override = os.environ.get(AUTHORED_PACK_SOURCE_ENV_VAR, "").strip()
    if override:
        return Path(override)
    return config_root(workspace_root).joinpath(*AUTHORED_PACK_NAMESPACE_SEGMENTS)


def fetched_pack_source(workspace_root: Path) -> Path:
    """Return the workspace's fetched-pack directory.

    Fixed at `.artalized/packs-fetched/`: unlike the authored location, this
    is not configurable, because the deploy mechanism -- not the operator --
    owns what lives here and when it is wiped.

    Args:
        workspace_root: Root of the target workspace.

    Returns:
        The fetched-pack directory (may not exist).
    """
    return config_root(workspace_root).joinpath(*FETCHED_PACK_NAMESPACE_SEGMENTS)


def platform_pack_source() -> Path | None:
    """Return the running platform's pack source directory, or None.

    None means no `packs/` directory was found above this module's own
    installation and none was configured. That is not an error here: a
    workspace whose packs are all authored or fetched resolves everything from
    its own layers and never needs the platform layer. The failure surfaces
    where it matters -- at the first first-party artifact that cannot be found.
    """
    override = os.environ.get(PACK_SOURCE_ENV_VAR, "").strip()
    if override:
        candidate = Path(override)
        return candidate if candidate.is_dir() else None
    if _artalized_packs is not None:
        shipped = _artalized_packs.pack_source()
        if shipped is not None:
            return shipped
    origin = Path(__file__).resolve().parent
    for candidate in [origin, *origin.parents]:
        source = candidate / PACK_SOURCE_DIRNAME
        if source.is_dir():
            return source
    return None


def personal_pack_source() -> Path | None:
    """Return the operator's personal pack source directory, or None.

    The override (`PERSONAL_PACK_SOURCE_ENV_VAR`) wins; otherwise the default
    `~/.artalized/packs/`, derived from the home directory on every call. The
    directory may not exist: a missing or empty source holds no packs and is not
    an error. None means no home directory could be determined.
    """
    override = os.environ.get(PERSONAL_PACK_SOURCE_ENV_VAR, "").strip()
    if override:
        return Path(override)
    try:
        home_directory = Path.home()
    except RuntimeError:
        return None
    return home_directory.joinpath(*PERSONAL_PACK_SOURCE_DEFAULT_SEGMENTS)


def personal_pack_root(pack_name: str) -> Path | None:
    """Return the personal layer's directory for *pack_name*, or None when it holds none."""
    source = personal_pack_source()
    if source is None:
        return None
    candidate = source / pack_name
    return candidate if candidate.is_dir() else None


def is_first_party_pack(pack_name: str) -> bool:
    """Whether *pack_name* is shipped by the running platform.

    Presence under the platform pack source is the whole definition: a pack the
    platform ships resolves from the platform and is never installed, and every
    pack under `.artalized/packs/` or `.artalized/packs-fetched/` is therefore
    a workspace's own -- authored or fetched.
    """
    return platform_pack_root(pack_name) is not None


def list_pack_source_names(pack_source: Path) -> list[str]:
    """Return the pack names a pack source directory holds, sorted.

    Convention-based: every subdirectory is a pack, so adding one makes it
    resolvable immediately with nothing to register. One carve-out: a directory
    whose name starts with an underscore is authoring material rather than a
    pack -- it carries no `manifest.json` and is never a pack anything resolves.

    Shared by every pack source a workspace or the platform holds: the
    platform's own `packs/`, and a workspace's authored and fetched
    directories all use the same directory-is-a-pack convention.
    """
    if not pack_source.is_dir():
        return []
    return sorted(
        entry.name
        for entry in pack_source.iterdir()
        if entry.is_dir() and not entry.name.startswith("_")
    )


def first_party_pack_names() -> list[str]:
    """Return every pack the running platform ships, sorted."""
    source = platform_pack_source()
    return [] if source is None else list_pack_source_names(source)


def list_personal_pack_names() -> list[str]:
    """Return the pack names the personal source holds, sorted."""
    source = personal_pack_source()
    return [] if source is None else list_pack_source_names(source)


def list_authored_pack_names(workspace_root: Path) -> list[str]:
    """Return the pack names the workspace's authored source holds, sorted."""
    return list_pack_source_names(authored_pack_source(workspace_root))


def list_fetched_pack_names(workspace_root: Path) -> list[str]:
    """Return the pack names installed under the workspace's fetched directory, sorted."""
    return list_pack_source_names(fetched_pack_source(workspace_root))


def list_pack_names(workspace_root: Path) -> list[str]:
    """Return every pack name resolvable in the workspace, sorted and deduplicated.

    The union of all four layers a pack address can resolve through --
    authored, referenced, fetched and first-party -- so a caller that needs to
    enumerate "every pack that might ship an artifact" (a pack-qualified contract
    or binding-profile listing, say) has one call that matches exactly what
    :func:`resolve_pack_file` would accept as a pack name.
    """
    names = set(list_authored_pack_names(workspace_root))
    names.update(list_referenced_pack_names(workspace_root))
    names.update(list_fetched_pack_names(workspace_root))
    names.update(list_personal_pack_names())
    names.update(first_party_pack_names())
    names.update(_generator_owners(workspace_root))
    return sorted(names)


# Explicit pack identities declared for the current run, keyed by resolved
# pipeline path. Set only through :func:`declared_pipeline_pack`; consulted
# first by :func:`pack_of_pipeline_path`, the single choke point every pack
# consumer (binding, contracts, `$ARTALIZED_PACK_ROOT`, stub paths) derives from.
_DECLARED_PIPELINE_PACKS: ContextVar[dict[Path, str]] = ContextVar(
    "declared_pipeline_packs", default={}
)


def pack_of_pipeline_path(workspace_root: Path, pipeline_path: Path) -> str | None:
    """Return the pack a deployed pipeline YAML belongs to, or ``None``.

    A pack identity declared for the file through :func:`declared_pipeline_pack`
    wins over the location-derived answer below.

    A pack pipeline lives at ``<pack root>/pipelines/<id>.yaml``, so the pack
    directory name is the segment two levels above the file. All three pack
    sources count: the workspace's authored and fetched pack directories, and
    the platform pack source a first-party pack resolves from. A pipeline in
    the user-owned namespaces (``.artalized/pipelines/`` or
    ``.artalized/extended/pipelines/``) belongs to no pack and returns
    ``None`` -- it has no identity to resolve a contract into.

    The bare directory name is returned, not the namespaced ``pack:`` key a
    pipeline YAML carries for UI provenance: node references address the pack
    by that bare name.

    Args:
        workspace_root: Root of the target workspace.
        pipeline_path: Path to the pipeline YAML, in either pack root.

    Returns:
        The bare pack directory name, or ``None`` when the pipeline lives
        outside any pack namespace.
    """
    declared = _declared_pack_of(pipeline_path)
    if declared is not None:
        return declared
    return _pack_by_location(workspace_root, pipeline_path)


# Packs whose directory is a not-yet-published staging tree, keyed by pack name. Set only
# through :func:`staged_pack_scope` so a generated pack's output can be validated while it
# resolves as the pack it will become, before any run can reach it.
_STAGED_PACK_ROOTS: ContextVar[dict[str, Path]] = ContextVar("staged_pack_roots", default={})


@contextmanager
def staged_pack_scope(pack_name: str, staged_root: Path) -> Iterator[None]:
    """Run the body with *pack_name* resolving to the staging tree *staged_root* alone.

    Every pipeline the staged tree ships also takes the identity *pack_name*, so binding,
    contract and script resolution address the staged files rather than whatever layer
    would otherwise own the name. Nothing outside the body observes the staging tree.
    """
    staged_pipelines = {
        pipeline.resolve(): pack_name for pipeline in (staged_root / "pipelines").glob("*.yaml")
    }
    roots_token = _STAGED_PACK_ROOTS.set({**_STAGED_PACK_ROOTS.get(), pack_name: staged_root})
    declared_token = _DECLARED_PIPELINE_PACKS.set(
        {**_DECLARED_PIPELINE_PACKS.get(), **staged_pipelines}
    )
    try:
        yield
    finally:
        _DECLARED_PIPELINE_PACKS.reset(declared_token)
        _STAGED_PACK_ROOTS.reset(roots_token)


# The layers each (workspace, pack) resolved to, kept for one listing request. Set only
# through :func:`remembered_pack_roots_scope`; None outside it, where every lookup reads
# the file system again.
_REMEMBERED_PACK_ROOTS: ContextVar[dict[tuple[Path, str], tuple[Path, ...]] | None] = ContextVar(
    "remembered_pack_roots", default=None
)


@contextmanager
def remembered_pack_roots_scope() -> Iterator[None]:
    """Resolve each (workspace, pack) to its layers once inside the body.

    A pipelines listing resolves every registration of a pack through the same layers, and
    each resolution walked them again, twice. The body is one request: a layer appearing or
    disappearing while it runs is seen by the next request. Worker threads started with
    `asyncio.to_thread` inside the body copy the context and so share the one memo.
    """
    token = _REMEMBERED_PACK_ROOTS.set({})
    try:
        yield
    finally:
        _REMEMBERED_PACK_ROOTS.reset(token)


# Generated packs (REQ-PLATFORM-077): a pack an extension produces from the workspace's own
# inputs, published per content key under this namespace of the config root.
GENERATED_PACK_NAMESPACE_SEGMENTS = ("packs-generated",)

# The directory of a generated key directory holding one empty marker file per run that pins it.
GENERATED_RUN_MARKER_DIRECTORY = ".refs"

# The run-scoped generated-pack keys (pack name -> content key). Set only through
# :func:`generated_pack_scope`, so a run keeps resolving the key it recorded however the
# workspace's inputs change meanwhile; outside a scope the current key is generated on demand.
_GENERATED_PACK_KEYS: ContextVar[dict[str, str]] = ContextVar("generated_pack_keys", default={})

# Generated pack names whose on-demand generation is in progress in this context, so resolving
# the name while it is being produced never starts a second generation.
_GENERATING_PACKS: ContextVar[frozenset[str]] = ContextVar("generating_packs", default=frozenset())

# Set while generator discovery resolves the declared extensions, so resolving an extension's
# own pack never re-enters discovery.
_DISCOVERING_GENERATORS: ContextVar[bool] = ContextVar("discovering_generators", default=False)

# Discovered generating extensions per workspace, valid while `.artalized/dependencies.json`
# keeps its modification time and size: (signature, owners, discovery error message or None).
_GENERATOR_OWNERS_CACHE: dict[Path, tuple[tuple[int, int], dict, str | None]] = {}


class GeneratedPackKeyError(PackResolutionError):
    """Raised when a key a run recorded for a generated pack has no directory any more.

    Never answered by regenerating: a different key would be a different pack than the run
    started with.
    """


@contextmanager
def generated_pack_scope(keys: Mapping[str, str]) -> Iterator[None]:
    """Run the body with each generated pack in *keys* resolving to its recorded content key."""
    token = _GENERATED_PACK_KEYS.set({**_GENERATED_PACK_KEYS.get(), **keys})
    try:
        yield
    finally:
        _GENERATED_PACK_KEYS.reset(token)


# Both resolution layers raise their own error type for an unusable pack.
RECORDED_PACK_ERRORS = (PackResolutionError, _EnginePackResolutionError)


@contextmanager
def recorded_generated_pack_scope(keys: Mapping[str, str]) -> Iterator[None]:
    """Pin generated packs to *keys* in the engine's and the server's resolver alike.

    The skill lookup reads through both, so entering one scope alone would leave a
    generated pack resolving to the current key through the other.
    """
    with _engine_generated_pack_scope(keys), generated_pack_scope(keys):
        yield


def current_generated_pack_keys() -> dict[str, str]:
    """Return the generated-pack keys of the enclosing :func:`generated_pack_scope`, if any."""
    return dict(_GENERATED_PACK_KEYS.get())


def _discover_generator_owners(workspace_root: Path) -> tuple[dict, str | None]:
    """Return the generating extensions the workspace declares and any discovery error."""
    from artalized_pipeline.pack_dependencies import PackDependencyError
    from artalized_pipeline.pack_generator import GeneratorDeclarationError, generating_extensions

    token = _DISCOVERING_GENERATORS.set(True)
    try:
        return dict(generating_extensions(workspace_root)), None
    except GeneratorDeclarationError as error:
        return {}, str(error)
    except (PackDependencyError, OSError, ValueError):
        # A dependencies file the declaration reader refuses is that reader's to report; it
        # names no generator, so it neither adds a generated pack nor refuses anything here.
        return {}, None
    finally:
        _DISCOVERING_GENERATORS.reset(token)


def _generator_owner_state(workspace_root: Path) -> tuple[dict, str | None]:
    """Return `(owners by generated pack name, discovery error)` for the workspace.

    Reads nothing beyond `.artalized/dependencies.json` when the workspace has none, so a
    workspace that declares no generating extension never reaches generation code.
    """
    if _DISCOVERING_GENERATORS.get():
        return {}, None
    declaration = config_root(workspace_root) / _DEPENDENCIES_FILENAME
    try:
        status = declaration.stat()
    except OSError:
        return {}, None
    signature = (status.st_mtime_ns, status.st_size)
    cache_key = workspace_root.resolve()
    cached = _GENERATOR_OWNERS_CACHE.get(cache_key)
    if cached is not None and cached[0] == signature:
        return cached[1], cached[2]
    owners, error = _discover_generator_owners(workspace_root)
    _GENERATOR_OWNERS_CACHE[cache_key] = (signature, owners, error)
    return owners, error


def _generator_owners(workspace_root: Path) -> dict:
    return _generator_owner_state(workspace_root)[0]


def generated_pack_owner(workspace_root: Path, pack_name: str) -> str | None:
    """Return the name of the extension that generates *pack_name*, or None."""
    owner = _generator_owners(workspace_root).get(pack_name)
    return None if owner is None else owner.extension


def _generated_pack_store(workspace_root: Path) -> Path:
    return config_root(workspace_root).joinpath(*GENERATED_PACK_NAMESPACE_SEGMENTS)


def _is_generated_root(workspace_root: Path, root: Path) -> bool:
    """Whether *root* is a `<store>/<pack>/<key>` directory of the generated-pack store."""
    return root.parent.parent == _generated_pack_store(workspace_root)


def _is_run_marker_path(workspace_root: Path, root: Path, relative: tuple[str, ...]) -> bool:
    """Whether *relative* names the `.refs` run-marker directory of a generated key directory.

    Markers belong to retention; a pack never serves them.
    """
    return (
        bool(relative)
        and relative[0] == GENERATED_RUN_MARKER_DIRECTORY
        and _is_generated_root(workspace_root, root)
    )


def _mark_generated_root_used(root: Path) -> None:
    """Touch the key directory so retention can tell which keys were resolved last."""
    try:
        os.utime(root)
    except OSError:
        pass


def generated_pack_root(workspace_root: Path, pack_name: str) -> Path | None:
    """Return the directory *pack_name* resolves to as a generated pack, or None.

    None unless a declared extension generates *pack_name*. Inside a
    :func:`generated_pack_scope` naming the pack the recorded key's directory is returned,
    and a directory that no longer exists is an error; otherwise the current key is
    generated when absent.

    Raises:
        GeneratedPackKeyError: If the recorded key's directory is gone.
        GenerationError: If on-demand generation fails.
    """
    owner = _generator_owners(workspace_root).get(pack_name)
    if owner is None or pack_name in _GENERATING_PACKS.get():
        return None
    from artalized_pipeline.generated_packs import ensure_generated_pack, generated_pack_directory

    recorded_key = _GENERATED_PACK_KEYS.get().get(pack_name)
    if recorded_key is None:
        token = _GENERATING_PACKS.set(_GENERATING_PACKS.get() | {pack_name})
        try:
            root = ensure_generated_pack(workspace_root, owner)
        finally:
            _GENERATING_PACKS.reset(token)
    else:
        root = generated_pack_directory(workspace_root, pack_name, recorded_key)
        if not root.is_dir():
            raise GeneratedPackKeyError(
                f"Generated pack '{pack_name}': the key {recorded_key} recorded for this run "
                f"has no directory at {root}, looked up under the config root "
                f"{config_root(workspace_root)} of workspace {workspace_root}; it is never "
                "regenerated under a different key."
            )
    _mark_generated_root_used(root)
    return root


def _declared_pack_of(pipeline_path: Path) -> str | None:
    """The explicitly declared pack identity for *pipeline_path*, or ``None``."""
    try:
        return _DECLARED_PIPELINE_PACKS.get().get(pipeline_path.resolve())
    except OSError:
        return None


def _pack_by_location(workspace_root: Path, pipeline_path: Path) -> str | None:
    """Return the pack a pipeline YAML's location places it in, or ``None``."""
    roots = [
        authored_pack_source(workspace_root),
        fetched_pack_source(workspace_root),
    ]
    personal_source = personal_pack_source()
    if personal_source is not None:
        roots.append(personal_source)
    platform_source = platform_pack_source()
    if platform_source is not None:
        roots.append(platform_source)
    for root in roots:
        try:
            relative = pipeline_path.resolve().relative_to(root.resolve())
        except (OSError, ValueError):
            continue
        parts = relative.parts
        if len(parts) == 3 and parts[1] == "pipelines":
            return parts[0]
        if len(parts) == 5 and parts[1] == BUILDS_DIRECTORY and parts[3] == "pipelines":
            return parts[0]
    return _generated_pack_of_pipeline_path(workspace_root, pipeline_path) or (
        _referenced_pack_of_pipeline_path(workspace_root, pipeline_path)
    )


def _generated_pack_of_pipeline_path(workspace_root: Path, pipeline_path: Path) -> str | None:
    """Return the generated pack a `<store>/<pack>/<key>/pipelines/<id>.yaml` file sits in, or None."""
    try:
        relative = pipeline_path.resolve().relative_to(
            _generated_pack_store(workspace_root).resolve()
        )
    except (OSError, ValueError):
        return None
    if len(relative.parts) == 4 and relative.parts[2] == "pipelines":
        return relative.parts[0]
    return None


def _declared_pipeline_id(pipeline_path: Path) -> str:
    """The ``pipeline.id`` a pipeline file declares, falling back to its file stem."""
    try:
        document = yaml.safe_load(pipeline_path.read_text(encoding="utf-8")) or {}
    except (OSError, yaml.YAMLError):
        return pipeline_path.stem
    pipeline = document.get("pipeline") if isinstance(document, dict) else None
    declared = pipeline.get("id") if isinstance(pipeline, dict) else None
    return str(declared) if declared else pipeline_path.stem


def _validate_declared_pack(
    workspace_root: Path, pipeline_path: Path, pack: str, pack_pipeline_id: str | None
) -> None:
    """Refuse a pack identity that cannot hold for *pipeline_path*, naming the pack and path.

    The pack must ship ``pipelines/<id>.yaml`` for ``<id>`` = *pack_pipeline_id* when
    given, else the file's own declared ``pipeline.id``.
    """
    if pack not in list_pack_names(workspace_root):
        raise PackIdentityError(
            f"--pack '{pack}' for {pipeline_path}: no such pack "
            f"(known packs: {list_pack_names(workspace_root)})"
        )
    derived = _pack_by_location(workspace_root, pipeline_path)
    if derived is not None and derived != pack:
        raise PackIdentityError(
            f"--pack '{pack}' for {pipeline_path}: the file already sits in pack '{derived}'"
        )
    pipeline_id = pack_pipeline_id or _declared_pipeline_id(pipeline_path)
    if resolve_pack_file(workspace_root, pack, "pipelines", f"{pipeline_id}.yaml") is None:
        raise PackIdentityError(
            f"--pack '{pack}' for {pipeline_path}: pack '{pack}' ships no "
            f"pipelines/{pipeline_id}.yaml"
        )


@contextmanager
def declared_pipeline_pack(
    workspace_root: Path,
    pipeline_path: Path,
    pack: str | None,
    pack_pipeline_id: str | None = None,
) -> Iterator[None]:
    """Run the body with *pipeline_path* carrying the explicit identity *pack*.

    A pipeline file outside its pack (an improver variant under
    ``.artalized/improver/<run>/scratch/``) has no location-derived pack, so
    its binding profiles, contracts and ``$ARTALIZED_PACK_ROOT`` would not
    resolve. Declaring the pack makes :func:`pack_of_pipeline_path` answer it
    for that file, without copying the file into any pack layer. The
    declaration is validated before it takes effect: the pack must exist, ship
    ``pipelines/<pipeline.id>.yaml``, and not be contradicted by the file's own
    location. ``pack_pipeline_id`` names the shipped pipeline the file stands in
    for when its own ``pipeline.id`` differs (an improver harness of a pack
    pipeline). The bare pack that location already derives is a no-op, and
    ``pack=None`` declares nothing.

    Raises:
        PackIdentityError: when the declaration cannot hold.
    """
    if pack is None:
        yield
        return
    _validate_declared_pack(workspace_root, pipeline_path, pack, pack_pipeline_id)
    token = _DECLARED_PIPELINE_PACKS.set(
        {**_DECLARED_PIPELINE_PACKS.get(), pipeline_path.resolve(): pack}
    )
    try:
        yield
    finally:
        _DECLARED_PIPELINE_PACKS.reset(token)


def _referenced_pack_of_pipeline_path(workspace_root: Path, pipeline_path: Path) -> str | None:
    """Return the referenced pack a pipeline YAML sits in, or None."""
    containing = _referenced_pack_containing(workspace_root, pipeline_path)
    if containing is None:
        return None
    pack_name, pack_directory = containing
    try:
        relative = pipeline_path.resolve().relative_to(pack_directory)
    except (OSError, ValueError):
        return None
    if len(relative.parts) == 2 and relative.parts[0] == "pipelines":
        return pack_name
    if (
        len(relative.parts) == 4
        and relative.parts[0] == BUILDS_DIRECTORY
        and relative.parts[2] == "pipelines"
    ):
        return pack_name
    return None


def _referenced_pack_containing(workspace_root: Path, path: Path) -> tuple[str, Path] | None:
    """Return the referenced pack whose resolved directory contains *path*, or None."""
    try:
        resolved = path.resolve()
    except OSError:
        return None
    for referenced, pack_directory in _located_referenced_packs(workspace_root):
        try:
            resolved_directory = pack_directory.resolve()
        except OSError:
            continue
        if resolved.is_relative_to(resolved_directory):
            return referenced.name, resolved_directory
    return None


def referenced_packs(workspace_root: Path) -> tuple[ReferencedPack, ...]:
    """Return the referenced packs `.artalized/dependencies.json` declares, in order.

    A lenient reader: an absent or unreadable declaration, and any entry that is
    not a complete referenced entry, contribute nothing. Resolution must keep
    answering for the rest of the workspace; `validate_referenced_packs` and the
    declaration reader in `pack_dependencies` are the strict gates that refuse a
    malformed declaration at startup.

    Args:
        workspace_root: Root of the target workspace.

    Returns:
        The referenced packs, in declaration order.
    """
    declaration = config_root(workspace_root) / _DEPENDENCIES_FILENAME
    try:
        document = json.loads(declaration.read_text())
    except (OSError, ValueError):
        return ()
    entries = document.get(_PACKS_KEY) if isinstance(document, dict) else None
    if not isinstance(entries, list):
        return ()
    parsed = (_parse_referenced_entry(entry) for entry in entries)
    return tuple(entry for entry in parsed if entry is not None)


def _parse_referenced_entry(entry: object) -> ReferencedPack | None:
    """Return the referenced pack *entry* declares, or None when it declares none."""
    if not isinstance(entry, dict) or REFERENCED_PACK_CHECKOUT_KEY not in entry:
        return None
    values = [entry.get(key) for key in ("name", "git", "ref", REFERENCED_PACK_CHECKOUT_KEY)]
    stripped = [value.strip() for value in values if isinstance(value, str) and value.strip()]
    if len(stripped) != len(values):
        return None
    name, git, ref, checkout = stripped
    return ReferencedPack(name=name, git=git, ref=ref.lower(), checkout=checkout)


def referenced_pack_checkout(workspace_root: Path, referenced: ReferencedPack) -> Path:
    """Return the directory *referenced* names, resolved against the workspace root."""
    return (workspace_root / referenced.checkout).resolve()


def locate_pack_directory(tree: Path, ignore_hidden: bool = False) -> Path | None:
    """Return the directory inside *tree* that holds a pack's `manifest.json`, or None.

    The rule a fetched pack tree follows: the pack files sit at the root of the
    tree, or inside a single top-level directory (what `tar czf` over a pack
    directory produces). A fetched tree is judged strictly, so a hidden directory
    beside the pack directory makes it ambiguous. A repository checkout passes
    `ignore_hidden`, so the `.git` directory it always carries never does.
    """
    if (tree / _MANIFEST_FILENAME).is_file():
        return tree
    if not tree.is_dir():
        return None
    candidates = [
        entry
        for entry in sorted(tree.iterdir())
        if entry.is_dir() and not (ignore_hidden and entry.name.startswith("."))
    ]
    if len(candidates) == 1 and (candidates[0] / _MANIFEST_FILENAME).is_file():
        return candidates[0]
    return None


def referenced_pack_root(workspace_root: Path, pack_name: str) -> Path | None:
    """Return the referenced layer's directory for *pack_name*, or None.

    None when no referenced entry names the pack, and when the declared checkout
    is absent or holds no pack: the failure is reported at startup by
    `validate_referenced_packs`, and resolution simply finds nothing here.
    """
    for referenced, pack_directory in _located_referenced_packs(workspace_root):
        if referenced.name == pack_name:
            return pack_directory
    return None


def _located_referenced_packs(workspace_root: Path) -> list[tuple[ReferencedPack, Path]]:
    """Return each referenced pack whose checkout holds a pack, with its directory.

    The declaration is read once here, so every public lookup is one read however
    many referenced packs the workspace declares.
    """
    located: list[tuple[ReferencedPack, Path]] = []
    for referenced in referenced_packs(workspace_root):
        checkout = referenced_pack_checkout(workspace_root, referenced)
        pack_directory = locate_pack_directory(checkout, ignore_hidden=True)
        if pack_directory is not None:
            located.append((referenced, pack_directory))
    return located


def is_referenced_pack(workspace_root: Path, pack_name: str) -> bool:
    """Whether the workspace declares *pack_name* as a referenced pack.

    Declaration-based, not presence-based: a referenced pack whose checkout is
    missing is still referenced, and must never be fetched or installed in its
    place.
    """
    return any(referenced.name == pack_name for referenced in referenced_packs(workspace_root))


def list_referenced_pack_names(workspace_root: Path) -> list[str]:
    """Return the referenced packs that resolve to a checkout directory, sorted."""
    return sorted({referenced.name for referenced, _ in _located_referenced_packs(workspace_root)})


def validate_referenced_packs(workspace_root: Path) -> tuple[str, ...]:
    """Refuse an unusable set of referenced packs, and warn about a moved revision.

    Run at startup by the engine and the server, so a configuration error never
    surfaces mid-run. Refused with a message that names the offending sources:

    * two sources declaring one pack name -- two referenced entries, or a
      referenced entry and a fetched or platform pack;
    * a checkout that does not exist, naming the repository URL and the command
      that checks it out;
    * a checkout that holds no pack.

    A checkout whose `HEAD` commit differs from the declared `ref` is not an
    error: the workspace starts and each mismatch is logged and returned as a
    warning naming both revisions. Uncommitted edits in the checkout are the
    expected state while a pack is being developed and produce nothing.

    Args:
        workspace_root: Root of the target workspace.

    Returns:
        The warnings raised, in declaration order. Empty when every checkout is at
        its pinned revision.

    Raises:
        PackResolutionError: If any referenced pack is unusable as described above.
    """
    warnings: list[str] = []
    declared: dict[str, ReferencedPack] = {}
    for referenced in referenced_packs(workspace_root):
        source = _describe_referenced_source(workspace_root, referenced)
        earlier = declared.get(referenced.name)
        if earlier is not None:
            earlier_source = _describe_referenced_source(workspace_root, earlier)
            raise PackResolutionError(
                _name_collision_message(referenced.name, earlier_source, source)
            )
        declared[referenced.name] = referenced
        _refuse_colliding_layers(workspace_root, referenced, source)
        checkout = referenced_pack_checkout(workspace_root, referenced)
        _refuse_unusable_checkout(referenced, checkout)
        warning = _revision_warning(referenced, checkout)
        if warning is not None:
            _logger.warning("%s", warning)
            warnings.append(warning)
    _refuse_generated_name_collisions(workspace_root)
    return tuple(warnings)


def _refuse_generated_name_collisions(workspace_root: Path) -> None:
    """Refuse a generated pack name that an authored, referenced, fetched, personal or
    first-party layer also holds, and a name two extensions generate.
    """
    owners, discovery_error = _generator_owner_state(workspace_root)
    if discovery_error is not None:
        raise PackResolutionError(discovery_error)
    for pack_name, owner in owners.items():
        holder = _non_generated_holder(workspace_root, pack_name)
        if holder is not None:
            raise PackResolutionError(
                _name_collision_message(
                    pack_name, holder, f"generated by extension '{owner.extension}'"
                )
            )


def _non_generated_holder(workspace_root: Path, pack_name: str) -> str | None:
    """Describe the non-generated layer that holds *pack_name*, or None when none does."""
    authored = authored_pack_root(workspace_root, pack_name)
    if authored.is_dir():
        return f"the authored pack at {authored}"
    referenced = referenced_pack_root(workspace_root, pack_name)
    if referenced is not None:
        return f"the referenced pack at {referenced}"
    fetched = fetched_pack_root(workspace_root, pack_name)
    if fetched.is_dir():
        return f"the fetched pack at {fetched}"
    personal = personal_pack_root(pack_name)
    if personal is not None:
        return f"the personal pack at {personal}"
    platform = platform_pack_root(pack_name)
    if platform is not None:
        return f"the platform pack at {platform}"
    return None


def _describe_referenced_source(workspace_root: Path, referenced: ReferencedPack) -> str:
    """Name a referenced entry the way a collision message cites it."""
    checkout = referenced_pack_checkout(workspace_root, referenced)
    return f"the referenced pack '{referenced.name}' ({referenced.git}, checkout {checkout})"


def _name_collision_message(pack_name: str, first_source: str, second_source: str) -> str:
    return (
        f"Pack name '{pack_name}' is declared by two sources: {first_source} and "
        f"{second_source}. A pack name has exactly one source; rename or remove one "
        "of them."
    )


def _refuse_colliding_layers(workspace_root: Path, referenced: ReferencedPack, source: str) -> None:
    """Refuse a referenced name that a fetched or platform pack already holds."""
    fetched = fetched_pack_root(workspace_root, referenced.name)
    if fetched.is_dir():
        raise PackResolutionError(
            _name_collision_message(referenced.name, source, f"the fetched pack at {fetched}")
        )
    platform = platform_pack_root(referenced.name)
    if platform is not None:
        raise PackResolutionError(
            _name_collision_message(referenced.name, source, f"the platform pack at {platform}")
        )


def _refuse_unusable_checkout(referenced: ReferencedPack, checkout: Path) -> None:
    """Refuse a checkout that is absent or holds no pack, naming the fix."""
    if not checkout.is_dir():
        raise PackResolutionError(
            f"Referenced pack '{referenced.name}': its checkout {checkout} does not exist. "
            f"Check out {referenced.git} at the pinned revision with: "
            f"git clone {shlex.quote(referenced.git)} {shlex.quote(str(checkout))} && "
            f"git -C {shlex.quote(str(checkout))} checkout {referenced.ref}"
        )
    if locate_pack_directory(checkout, ignore_hidden=True) is None:
        raise PackResolutionError(
            f"Referenced pack '{referenced.name}': its checkout {checkout} contains no "
            f"{_MANIFEST_FILENAME}; expected it at the root of the checkout or inside a "
            "single top-level directory."
        )


def _revision_warning(referenced: ReferencedPack, checkout: Path) -> str | None:
    """Return the warning for a checkout not at its pinned revision, or None when it is."""
    head = _checkout_head(checkout)
    if head == referenced.ref:
        return None
    if head is None:
        return (
            f"Referenced pack '{referenced.name}': the revision of checkout {checkout} could "
            f"not be read (is it a git checkout?); the workspace is tested against "
            f"{referenced.ref}."
        )
    return (
        f"Referenced pack '{referenced.name}': checkout {checkout} is at revision {head}, "
        f"but the workspace is tested against {referenced.ref}."
    )


def _checkout_head(checkout: Path) -> str | None:
    """Return the `HEAD` commit of the git checkout at *checkout*, or None when unreadable.

    Read from the repository's own files rather than by running `git`: the engine
    spawns no process outside the sandbox boundary, and `HEAD` is a plain file
    (or a reference that resolves to a loose ref file or a `packed-refs` line).
    """
    git_directory = _git_directory(checkout)
    if git_directory is None:
        return None
    try:
        head = (git_directory / "HEAD").read_text().strip().lower()
    except OSError:
        return None
    if _COMMIT_SHA_RE.match(head):
        return head
    if head.startswith("ref:"):
        return _resolve_git_reference(git_directory, head[len("ref:") :].strip())
    return None


def _git_directory(checkout: Path) -> Path | None:
    """Return the git directory of *checkout*: its `.git` directory, or the one a `.git` file names."""
    dot_git = checkout / ".git"
    if dot_git.is_dir():
        return dot_git
    if not dot_git.is_file():
        return None
    try:
        pointer = dot_git.read_text().strip()
    except OSError:
        return None
    if not pointer.startswith("gitdir:"):
        return None
    target = Path(pointer[len("gitdir:") :].strip())
    return target if target.is_absolute() else (checkout / target).resolve()


def _resolve_git_reference(git_directory: Path, reference: str) -> str | None:
    """Resolve *reference* to a commit through the loose refs, then `packed-refs`.

    A linked worktree keeps its own `HEAD` but shares refs with the repository its
    `commondir` file names, so both directories are searched.
    """
    common_directory = git_directory
    try:
        common_pointer = (git_directory / "commondir").read_text().strip()
        common_directory = (git_directory / common_pointer).resolve()
    except OSError:
        pass
    for directory in (git_directory, common_directory):
        try:
            loose = (directory / reference).read_text().strip().lower()
        except OSError:
            continue
        if _COMMIT_SHA_RE.match(loose):
            return loose
    try:
        packed_lines = (common_directory / "packed-refs").read_text().splitlines()
    except OSError:
        return None
    for line in packed_lines:
        commit, _, name = line.partition(" ")
        if name.strip() == reference and _COMMIT_SHA_RE.match(commit.lower()):
            return commit.lower()
    return None


def validate_personal_packs(workspace_roots: tuple[Path, ...] = ()) -> None:
    """Refuse a personal pack source the server must not start with (REQ-PACK-022).

    Run at startup, after the registered projects are known, and when a project is
    registered. Refused with a message naming both sides:

    * a personal pack named like a first-party pack -- a pack name has one source,
      and the platform's must never be silently replaced or hidden;
    * a personal source located inside one of *workspace_roots* (a registered
      project's workspace, or the home project's) -- that project's sandbox may
      write to its whole workspace, so it would reach the personal packs.

    A missing or empty source is not an error.

    Args:
        workspace_roots: Every workspace root a project is registered at,
            including the home project's.

    Raises:
        PackResolutionError: If the personal source is unusable as described above.
    """
    source = personal_pack_source()
    if source is None:
        return
    for pack_name in list_personal_pack_names():
        platform = platform_pack_root(pack_name)
        if platform is not None:
            raise PackResolutionError(
                _name_collision_message(
                    pack_name,
                    f"the personal pack at {source / pack_name}",
                    f"the first-party pack at {platform}",
                )
            )
    try:
        resolved_source = source.resolve()
    except OSError:
        return
    for workspace_root in workspace_roots:
        try:
            inside = resolved_source.is_relative_to(workspace_root.resolve())
        except OSError:
            continue
        if inside:
            raise PackResolutionError(
                f"The personal pack source {source} lies inside the workspace "
                f"{workspace_root}: a project's sandbox may write to its whole "
                "workspace, so it could write to the personal packs. Move the personal "
                f"pack source outside every project workspace ({PERSONAL_PACK_SOURCE_ENV_VAR} "
                "or 'personal_pack_source' in .artalized/server.json)."
            )


def pack_provenance(workspace_root: Path, pack_name: str) -> str | None:
    """Return the layer *pack_name* resolves in, as the public API's `provenance` value.

    One of `authored`, `referenced`, `fetched`, `generated`, `personal` or `first_party`, computed
    from where the pack actually resolves in *workspace_root*; None when no layer
    holds it.
    """
    if pack_name in _generator_owners(workspace_root):
        return "generated"
    root = resolve_pack_root(workspace_root, pack_name)
    if root is None:
        return None
    if _is_generated_root(workspace_root, root):
        return "generated"
    layers = (
        ("authored", authored_pack_root(workspace_root, pack_name)),
        ("referenced", referenced_pack_root(workspace_root, pack_name)),
        ("fetched", fetched_pack_root(workspace_root, pack_name)),
        ("personal", personal_pack_root(pack_name)),
    )
    return next((layer for layer, layer_root in layers if layer_root == root), "first_party")


def shadowed_personal_packs(workspace_root: Path) -> list[tuple[str, Path, Path]]:
    """Return the personal packs the workspace's own layers hide, as `(name, own, personal)`.

    A project that authors, references or installs a pack named like a personal pack
    wins for that project, whole-pack; `own` is the project layer that wins and
    `personal` the personal pack it hides. `artalized doctor` reports each.
    """
    shadowed: list[tuple[str, Path, Path]] = []
    for pack_name in list_personal_pack_names():
        personal = personal_pack_root(pack_name)
        own_roots = _project_pack_roots(workspace_root, pack_name)
        if personal is not None and own_roots:
            shadowed.append((pack_name, own_roots[0], personal))
    return shadowed


def authored_pack_root(workspace_root: Path, pack_name: str) -> Path:
    """Return the authored layer's directory for *pack_name* (may not exist)."""
    return authored_pack_source(workspace_root) / pack_name


def fetched_pack_root(workspace_root: Path, pack_name: str) -> Path:
    """Return the fetched layer's directory for *pack_name* (may not exist)."""
    return fetched_pack_source(workspace_root) / pack_name


def platform_pack_root(pack_name: str) -> Path | None:
    """Return the platform layer's directory for *pack_name*, or None.

    None when the platform ships no such pack, or when the platform pack source
    itself could not be located.
    """
    source = platform_pack_source()
    if source is None:
        return None
    candidate = source / pack_name
    return candidate if candidate.is_dir() else None


def _project_pack_roots(workspace_root: Path, pack_name: str) -> list[Path]:
    """Return the workspace's own layers holding *pack_name*: authored, referenced, fetched."""
    roots: list[Path] = []
    authored = authored_pack_root(workspace_root, pack_name)
    if authored.is_dir():
        roots.append(authored)
    referenced = referenced_pack_root(workspace_root, pack_name)
    if referenced is not None:
        roots.append(referenced)
    fetched = fetched_pack_root(workspace_root, pack_name)
    if fetched.is_dir():
        roots.append(fetched)
    return roots


def pack_roots(workspace_root: Path, pack_name: str) -> list[Path]:
    """Return the layers *pack_name* resolves through, authored first.

    Order is the per-file precedence: the workspace's own authored location,
    then a referenced checkout, then the fetched layer, then the personal layer,
    then a generated pack, then the personal layer, then the platform. The generated
    layer joins only when no workspace layer holds the pack, and the personal layer
    only when neither does, so a project's own pack hides the generated and the
    personal one of that name whole, never file by file. Empty when the pack is authored, referenced, fetched,
    personal and shipped by no layer, which is what makes an unresolvable pack
    detectable in one place rather than at each artifact lookup.
    """
    staged = _STAGED_PACK_ROOTS.get().get(pack_name)
    if staged is not None:
        return [staged]
    remembered = _REMEMBERED_PACK_ROOTS.get()
    if remembered is None:
        return _layered_pack_roots(workspace_root, pack_name)
    memo_key = (Path(workspace_root), pack_name)
    if memo_key not in remembered:
        remembered[memo_key] = tuple(_layered_pack_roots(workspace_root, pack_name))
    return list(remembered[memo_key])


def _layered_pack_roots(workspace_root: Path, pack_name: str) -> list[Path]:
    """Walk the layers of :func:`pack_roots` from the file system."""
    roots = _project_pack_roots(workspace_root, pack_name)
    if not roots:
        generated = generated_pack_root(workspace_root, pack_name)
        personal = personal_pack_root(pack_name) if generated is None else None
        roots.extend(layer for layer in (generated, personal) if layer is not None)
    platform = platform_pack_root(pack_name)
    if platform is not None:
        roots.append(platform)
    return roots


def resolve_pack_root(workspace_root: Path, pack_name: str) -> Path | None:
    """Return the layer that owns *pack_name*, or None when nothing does."""
    roots = pack_roots(workspace_root, pack_name)
    return roots[0] if roots else None


#: Where a pack keeps its build overlays, below the pack root: `builds/<build>/` holds the files of
#: that build of the pack, laid out exactly like the pack itself (REQ-EXTENSION-133).
BUILDS_DIRECTORY = "builds"
_BUILDS_FIELD = "builds"


class PackBuildWaitingError(PackResolutionError):
    """Raised when a workspace selects a pack build that has no build of the referenced pipeline yet."""


@dataclass(frozen=True)
class PackBuild:
    """One build a pack declares for the workspaces whose setting holds a value.

    A pack ships the default build at its root and a build overlay under
    `builds/<name>/` for the pipelines whose generated units depend on a workspace setting
    (`git.remote_provider: none` selects `no-remote`). `waiting` names, per pipeline, why
    the build of that pipeline is not shipped yet.
    """

    name: str
    setting: str
    value: str
    pipelines: tuple[str, ...]
    waiting: tuple[tuple[str, str], ...]

    def waiting_reason(self, pipeline_id: str) -> str | None:
        """Why *pipeline_id* has no build of this name yet, or None when it has one or needs none."""
        return dict(self.waiting).get(pipeline_id)


@lru_cache(maxsize=256)
def _read_json_object(path: str, modified_ns: int) -> dict:
    """The JSON object at *path*, or `{}`; keyed by modification time so an edit is read again."""
    del modified_ns
    try:
        document = json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}
    return document if isinstance(document, dict) else {}


def _json_object_of(path: Path) -> dict:
    """The JSON object in *path*, or `{}` when the file is absent, unreadable or not an object."""
    try:
        modified_ns = path.stat().st_mtime_ns
    except OSError:
        return {}
    return _read_json_object(str(path), modified_ns)


def _declared_config_sources(pack_root: Path) -> ConfigSources | None:
    """The pack's `config_sources`, or None when it declares none (REQ-PIPELINE-141).

    A declaration whose files do not parse reads nothing rather than refusing: registration refuses
    it by name before a run reads it, and build selection never raises. Its `settings` are not read.
    """
    try:
        return load_config_sources(pack_root, pack_root.name, files_only=True)
    except ConfigSourcesError:
        return ConfigSources(pack=pack_root.name, files=(), settings=())


def _declared_pack_builds(pack_root: Path) -> tuple[PackBuild, ...]:
    """The builds the pack's `manifest.json` declares under `builds`, in declaration order."""
    declared = _json_object_of(pack_root / _MANIFEST_FILENAME).get(_BUILDS_FIELD)
    if not isinstance(declared, dict):
        return ()
    builds: list[PackBuild] = []
    for name, body in declared.items():
        if not isinstance(body, dict) or not body.get("setting"):
            continue
        raw_waiting = body.get("waiting")
        waiting = raw_waiting if isinstance(raw_waiting, dict) else {}
        builds.append(
            PackBuild(
                name=str(name),
                setting=str(body["setting"]),
                value=str(body.get("value", "")),
                pipelines=tuple(str(item) for item in body.get("pipelines") or ()),
                waiting=tuple((str(key), str(reason)) for key, reason in waiting.items()),
            )
        )
    return tuple(builds)


def selected_pack_build(workspace_root: Path, pack_root: Path) -> PackBuild | None:
    """Return the build of the pack at *pack_root* the workspace's config selects, or None for the default build.

    A build is selected when the workspace holds its setting at its value; a workspace that
    does not set it, or sets another value, gets the pack's default build. The setting is a
    dotted key in the workspace files the pack's `config_sources` declare (REQ-PIPELINE-141),
    so the platform names no tool-specific path; a pack that declares none always gets its
    default build.
    """
    sources = _declared_config_sources(pack_root)
    if sources is None:
        return None
    for build in _declared_pack_builds(pack_root):
        if lenient_setting_text(workspace_root, sources, build.setting) == build.value:
            return build
    return None


def _waiting_build_reason(
    workspace_root: Path, pack_name: str, relative: tuple[str, ...]
) -> tuple[PackBuild, str] | None:
    """The selected build and why it has no pipeline at *relative* (`pipelines/<id>.yaml`), or None."""
    result = None
    if len(relative) == 2 and relative[0] == "pipelines" and relative[1].endswith(".yaml"):
        for root in pack_roots(workspace_root, pack_name):
            build = selected_pack_build(workspace_root, root)
            reason = (
                None if build is None else build.waiting_reason(relative[1].removesuffix(".yaml"))
            )
            if build is not None and reason is not None:
                result = (build, reason)
                break
    return result


def _waiting_build_message(workspace_root: Path, pack_name: str, pipeline_file: str) -> str | None:
    """The refusal naming the waiting build the workspace selects for the pipeline, or None."""
    message = None
    waiting = _waiting_build_reason(workspace_root, pack_name, ("pipelines", pipeline_file))
    if waiting is not None:
        build, reason = waiting
        message = (
            f"pipeline '{pipeline_file.removesuffix('.yaml')}' of pack '{pack_name}' has no "
            f"'{build.name}' build yet, and this workspace selects it "
            f"({build.setting} is '{build.value}'); the default build is not run in its place: {reason}"
        )
    return message


def _refuse_waiting_build(workspace_root: Path, pack_name: str, pipeline_file: str) -> None:
    """Raise :class:`PackBuildWaitingError` when the workspace selects a build still waiting for the pipeline.

    A reference that resolves to nothing for that reason is refused by name rather than
    reported as not found, and never falls back to the default build.
    """
    message = _waiting_build_message(workspace_root, pack_name, pipeline_file)
    if message is not None:
        raise PackBuildWaitingError(message)


def waiting_build_message(workspace_root: Path, pipeline_config: str) -> str | None:
    """The refusal naming the waiting build a registration's pack address selects, or None.

    Server-only: a registration row that resolves to no file is refused by the caller, and
    this says whether the reason is a waiting build of the workspace's selected build, so the
    refusal names it instead of reporting an unresolvable registration. It never raises,
    because server startup and pack install resolve every registered pipeline.
    """
    message = None
    split = split_pack_address(pipeline_config)
    if split is not None and len(split[1]) == 2 and split[1][0] == "pipelines":
        message = _waiting_build_message(workspace_root, split[0], split[1][1])
    return message


def resolve_pack_file(workspace_root: Path, pack_name: str, *relative: str) -> Path | None:
    """Return the first existing file at *relative* across the pack's layers.

    A pack layer whose workspace selects one of its builds answers from `builds/<build>/`
    first, so a pipeline of a pack resolves to the build the workspace's config selects
    without the caller naming one. A pipeline whose selected build is waiting resolves to
    nothing: the default build is never returned for it (:func:`resolve_pipeline_reference`
    reports why).
    """
    if _waiting_build_reason(workspace_root, pack_name, relative) is not None:
        return None
    for root in pack_roots(workspace_root, pack_name):
        if _is_run_marker_path(workspace_root, root, relative):
            continue
        build = selected_pack_build(workspace_root, root)
        if build is not None:
            overlaid = root.joinpath(BUILDS_DIRECTORY, build.name, *relative)
            if overlaid.is_file():
                return overlaid
        candidate = root.joinpath(*relative)
        if candidate.is_file():
            return candidate
    return None


def resolve_pack_directory(workspace_root: Path, pack_name: str, *relative: str) -> Path | None:
    """Return the first existing directory at *relative* across the pack's layers."""
    for root in pack_roots(workspace_root, pack_name):
        if _is_run_marker_path(workspace_root, root, relative):
            continue
        candidate = root.joinpath(*relative)
        if candidate.is_dir():
            return candidate
    return None


# The user-owned pipeline namespaces a bare reference searches before any
# pack, as path segments. Order matters: a workspace's own pipelines always
# shadow a same-named pack pipeline, unchanged from the lookup this resolver
# replaces.
_USER_OWNED_PIPELINE_NAMESPACES: tuple[tuple[str, ...], ...] = (
    ("pipelines",),
    ("extended", "pipelines"),
)


@dataclass(frozen=True)
class PipelineReferenceResolution:
    """The result of resolving a nested-pipeline reference to a file.

    `pack` is the bare pack directory name owning the resolved pipeline, or
    `None` when it resolved from a user-owned namespace
    (`.artalized/pipelines/` or `.artalized/extended/pipelines/`).

    `layers_searched` names, in human-readable form and in search order, the
    locations this resolution actually walked to find `path` -- not the full
    location list :func:`pipeline_reference_layers` reports for a miss.

    `ambiguous` is True when a *bare* reference matched more than one pack's
    `pipelines/<id>.yaml`. The winning `path` and `pack` are still whichever
    matched first in search order; ambiguity is recorded as data for a
    diagnostic to mention, never a reason to refuse the resolution -- the
    explicit `<pack>:<id>` form is AC-002's answer to it, not a startup error.
    """

    path: Path
    pack: str | None
    layers_searched: tuple[str, ...]
    ambiguous: bool = False


def _pack_pipeline_layer_labels(workspace_root: Path, pack_name: str) -> tuple[str, ...]:
    """Return the human-readable `pipelines/` locations *pack_name* resolves through.

    One label per layer the pack actually occupies (authored, referenced,
    fetched, platform), in :func:`pack_roots`' own order, so a diagnostic never claims
    to have searched a layer the pack does not occupy. The authored and
    platform locations are named symbolically (`<authored packs>`, `<platform
    packs>`) rather than by absolute path: both are configurable per
    deployment, and a diagnostic should read the same on every machine.
    """
    labels: list[str] = []
    if authored_pack_root(workspace_root, pack_name).is_dir():
        labels.append(f"<authored packs>/{pack_name}/pipelines/")
    if referenced_pack_root(workspace_root, pack_name) is not None:
        labels.append(f"<referenced checkout of {pack_name}>/pipelines/")
    if fetched_pack_root(workspace_root, pack_name).is_dir():
        labels.append(f".artalized/packs-fetched/{pack_name}/pipelines/")
    if personal_pack_root(pack_name) is not None:
        labels.append(f"<personal packs>/{pack_name}/pipelines/")
    if platform_pack_root(pack_name) is not None:
        labels.append(f"<platform packs>/{pack_name}/pipelines/")
    return tuple(labels)


def _user_owned_pipeline_layer_labels() -> tuple[str, ...]:
    """Return the human-readable locations of the user-owned pipeline namespaces."""
    return tuple(
        ".artalized/" + "/".join(segments) + "/" for segments in _USER_OWNED_PIPELINE_NAMESPACES
    )


def pipeline_reference_layers(
    workspace_root: Path, reference: str, *, own_pack: str | None = None
) -> tuple[str, ...]:
    """Return every `pipelines/` location *reference* searches, in search order.

    Shares its layer computation with :func:`resolve_pipeline_reference` so
    the two can never drift: this is what a not-found diagnostic calls to
    report what was searched, without repeating the lookup order by hand.

    `own_pack` is accepted for symmetry with the rest of this module's pack
    address API; see :func:`resolve_pipeline_reference` for why it plays no
    role in bare-reference search order.

    Args:
        workspace_root: Root of the target workspace.
        reference: A pack-qualified (`<pack>:<id>`) or bare pipeline reference.
        own_pack: Unused; accepted for API symmetry only.

    Returns:
        The searched locations, in order, as human-readable strings.
    """
    del own_pack
    split = split_pack_address(reference)
    if split is not None:
        pack_name, _relative_parts = split
        return _pack_pipeline_layer_labels(workspace_root, pack_name)
    layers = list(_user_owned_pipeline_layer_labels())
    for pack_name in list_pack_names(workspace_root):
        layers.extend(_pack_pipeline_layer_labels(workspace_root, pack_name))
    return tuple(layers)


def describe_pipeline_reference_search(workspace_root: Path, reference: str) -> str:
    """Describe, for a not-found diagnostic, every layer *reference* was searched through.

    The single wording every consumer of a failed pipeline-reference lookup
    shares -- the engine's startup validator and runtime dispatcher, the static
    review surface, and the server's HITL pre-scan -- so the four can never
    drift into reporting different layer sets for the same miss.

    A pack-qualified reference (`<pack>:<id>`) distinguishes its two failure
    shapes: the named pack occupies no layer at all, versus the pack exists but
    ships no such pipeline. A bare reference reports the full ordered layer
    list a miss walks -- the two user-owned namespaces, then every pack's own
    `pipelines/`.

    Args:
        workspace_root: Root of the target workspace.
        reference: The unresolved pipeline reference, exactly as written.

    Returns:
        A human-readable clause naming the layers searched.
    """
    split = split_pack_address(reference)
    if split is not None:
        pack_name, _relative_parts = split
        if pack_name not in list_pack_names(workspace_root):
            return f"pack '{pack_name}' is not authored, referenced, fetched or first-party"
        layers = pipeline_reference_layers(workspace_root, reference)
        if not layers:
            return f"pack '{pack_name}' ships no pipelines/"
        return f"searched {', '.join(layers)}"
    layers = pipeline_reference_layers(workspace_root, reference)
    return f"checked {', '.join(layers)}"


def resolve_pipeline_reference(
    workspace_root: Path, reference: str, *, own_pack: str | None = None
) -> PipelineReferenceResolution | None:
    """Resolve a nested-pipeline reference to its YAML file, across every pack layer.

    A pack-qualified reference (`<pack>:<id>`) resolves `<id>.yaml` under that
    pack's `pipelines/` only -- it never falls back to a bare search, since an
    explicit reference that does not resolve is an error, not an invitation to
    guess at another pack's pipeline of the same id.

    A bare reference searches, first match wins: `.artalized/pipelines/`, then
    `.artalized/extended/pipelines/`, then each pack's own `pipelines/` --
    packs iterated in :func:`list_pack_names` order, with each pack's own
    authored -> fetched -> platform layering applying inside it. The two
    user-owned namespaces come first deliberately: a workspace's own pipeline
    always shadows a same-named pack pipeline, unchanged from the lookup this
    resolver replaces.

    A reference names a file stem, not a declared pipeline id: resolution is
    purely path-based (`<id>.yaml`), never a lookup of a pipeline's own
    `id:` field.

    Args:
        workspace_root: Root of the target workspace.
        reference: A pack-qualified (`<pack>:<id>`) or bare pipeline reference.
        own_pack: Unused; accepted for API symmetry only -- see the docstring
            note above on why a pack-local-first order is deliberately not
            implemented.

    Returns:
        A :class:`PipelineReferenceResolution`, or `None` when *reference*
        resolves through no layer at all.
    """
    del own_pack
    split = split_pack_address(reference)
    if split is not None:
        pack_name, relative_parts = split
        pipeline_id = "/".join(relative_parts)
        path = resolve_pack_file(workspace_root, pack_name, "pipelines", f"{pipeline_id}.yaml")
        if path is None:
            _refuse_waiting_build(workspace_root, pack_name, f"{pipeline_id}.yaml")
            return None
        return PipelineReferenceResolution(
            path=path,
            pack=pack_name,
            layers_searched=_pack_pipeline_layer_labels(workspace_root, pack_name),
        )

    for root, segments in product(
        _workspace_artifact_roots(workspace_root), _USER_OWNED_PIPELINE_NAMESPACES
    ):
        candidate = root.joinpath(*segments, f"{reference}.yaml")
        if candidate.is_file():
            return PipelineReferenceResolution(
                path=candidate,
                pack=None,
                layers_searched=(".artalized/" + "/".join(segments) + "/",),
            )

    matches: list[tuple[str, Path]] = []
    for pack_name in list_pack_names(workspace_root):
        path = resolve_pack_file(workspace_root, pack_name, "pipelines", f"{reference}.yaml")
        if path is not None:
            matches.append((pack_name, path))
        else:
            _refuse_waiting_build(workspace_root, pack_name, f"{reference}.yaml")
    if not matches:
        return None
    winning_pack, winning_path = matches[0]
    return PipelineReferenceResolution(
        path=winning_path,
        pack=winning_pack,
        layers_searched=_pack_pipeline_layer_labels(workspace_root, winning_pack),
        ambiguous=len(matches) > 1,
    )


def pack_address(pack_name: str, *relative: str) -> str:
    """Return the pack-name-and-file address of a pack file.

    The address names the pack and the file inside it, never a directory: it
    resolves the same way whichever layer -- authored, fetched or platform --
    answers the read, and whatever the authored location is currently
    configured to. This is what every stored address uses: registry
    `pipeline_config` rows, a pipeline's `script:` reference, and the
    pack-provenance prefix reconciliation scopes by.
    """
    return ":".join((pack_name, "/".join(relative)))


def split_pack_address(address: str) -> tuple[str, tuple[str, ...]] | None:
    """Split a pack address into `(pack_name, relative_parts)`, or None.

    None when *address* is not shaped like a pack address -- a workspace-owned
    pipeline path such as `.artalized/pipelines/foo.yaml`, say, which belongs
    to no pack and carries no colon in this position.

    Args:
        address: A candidate pack address, `<pack-name>:<relative/path>`.

    Returns:
        `(pack_name, relative_parts)`, or None if *address* is not pack-shaped.
    """
    match = _PACK_ADDRESS_RE.match(address)
    if match is None:
        return None
    relative = match.group("relative")
    if not relative or not relative.strip():
        return None
    return match.group("pack"), Path(relative).parts


def resolve_pack_address(workspace_root: Path, address: str) -> Path | None:
    """Resolve a pack address, or a plain workspace-relative path, to a file.

    A `<pack>:<relative>` address resolves through the pack's layers. Anything
    else is resolved as a workspace-relative path instead, which is how a
    workspace-owned pipeline or node under `.artalized/` (outside every pack
    namespace) keeps resolving through the very same call.

    Args:
        workspace_root: Root of the target workspace.
        address: A pack address or a workspace-relative path.

    Returns:
        The resolved file, or None if it resolves nowhere.
    """
    split = split_pack_address(address)
    if split is None:
        direct = workspace_root / address
        return direct if direct.exists() else None
    pack_name, relative = split
    return resolve_pack_file(workspace_root, pack_name, *relative)


def resolve_workspace_artifact(workspace_root: Path, directory: str, filename: str) -> Path | None:
    """Resolve a workspace-level operator override for a pack artifact, or None.

    `directory` is one of the flat `.artalized/` directories an operator may
    drop a file into (`contracts`, `mock-workflows`, `bindings`) to override
    the pack-shipped artifact of that name for every pack (REQ-PLATFORM-046).
    This is the only layer this function checks: it carries no fallback to any
    pack's own directory -- a bare artifact name resolves to a specific pack
    through :func:`resolve_pack_file` instead, with the pipeline's own pack as
    the implicit choice when the reference names none.
    """
    candidates = (root / directory / filename for root in _workspace_artifact_roots(workspace_root))
    return next((candidate for candidate in candidates if candidate.is_file()), None)


def _workspace_artifact_roots(workspace_root: Path) -> tuple[Path, ...]:
    """Return where a workspace-level artifact may lie: the config root, then the repository.

    A project registered from the command line keeps its config root outside the repository.
    A pipeline that its repository holds under `.artalized/pipelines/` brings its contracts
    and bindings along beside it, so the repository's own directory is the second place.
    A linked worktree's own directory never is: its repository is the main checkout.
    """
    configured = config_root(workspace_root)
    repository = linked_worktree_owner(workspace_root) or workspace_root
    in_repository = default_config_root(repository)
    is_in_repository = configured in (in_repository, default_config_root(workspace_root))
    return (configured,) if is_in_repository else (configured, in_repository)


def list_workspace_artifacts(workspace_root: Path, directory: str) -> list[str]:
    """Return every filename an operator has placed in a flat override *directory*, sorted.

    Lists only the workspace-level override layer :func:`resolve_workspace_artifact`
    checks -- not any pack's own directory. A caller enumerating every artifact a
    pack-qualified reference could resolve to needs to also list each pack's own
    directory (via :func:`resolve_pack_directory`) across :func:`list_pack_names`.
    """
    directories = (root / directory for root in _workspace_artifact_roots(workspace_root))
    return sorted(
        {
            entry.name
            for installed in directories
            if installed.is_dir()
            for entry in installed.iterdir()
            if entry.is_file()
        }
    )


def platform_read_root(workspace_root: Path, path: Path) -> Path | None:
    """Return the pack directory *path* was resolved from, when it is outside the workspace.

    A sandboxed extension is confined to its workspace, so a script that resolved
    from the platform layer, or from a referenced pack's checkout, needs an
    explicit read grant to be executable at all. The grant is the *pack's own
    directory* and nothing above it: the sandbox gains reach into exactly the pack
    whose script is running, never into a sibling pack or the platform tree that
    holds them, and never write access.

    Returns None when the path already lives inside the workspace, which needs no
    grant, and when it lies outside every first-party, personal and referenced pack,
    which gets none. A personal pack is granted exactly like a referenced one: its
    own directory, read-only, never the personal source that holds its siblings.
    """
    try:
        resolved = path.resolve()
        workspace = workspace_root.resolve()
        configuration = config_root(workspace_root).resolve()
    except OSError:
        return None
    if not configuration.is_relative_to(workspace) and resolved.is_relative_to(configuration):
        return _config_root_pack_directory(configuration, resolved)
    if resolved.is_relative_to(workspace):
        return None
    referenced = _referenced_pack_directory(workspace_root, resolved)
    if referenced is not None:
        return referenced
    for source in (personal_pack_source(), platform_pack_source()):
        pack_directory = _pack_directory_under(source, resolved)
        if pack_directory is not None:
            return pack_directory
    return None


def _pack_directory_under(source: Path | None, resolved: Path) -> Path | None:
    """Return the pack directory of *source* that *resolved* sits in, or None.

    Never the source itself nor a path beside it: only the one pack directory the
    path belongs to, so a grant reaches that pack and no sibling.
    """
    if source is None:
        return None
    try:
        pack_source = source.resolve()
    except OSError:
        return None
    if not resolved.is_relative_to(pack_source):
        return None
    relative = resolved.relative_to(pack_source)
    if not relative.parts:
        return None
    return pack_source / relative.parts[0]


def _referenced_pack_directory(workspace_root: Path, resolved: Path) -> Path | None:
    """Return the referenced pack directory *resolved* sits in, or None."""
    containing = _referenced_pack_containing(workspace_root, resolved)
    return None if containing is None else containing[1]


# Config-root namespaces whose children are whole packs a script may run from.
_CONFIG_ROOT_PACK_NAMESPACES = (
    AUTHORED_PACK_NAMESPACE_SEGMENTS,
    FETCHED_PACK_NAMESPACE_SEGMENTS,
    GENERATED_PACK_NAMESPACE_SEGMENTS,
    ("packs-vendored-pristine",),
)


def _config_root_pack_directory(configuration: Path, resolved: Path) -> Path | None:
    """Return the pack directory *resolved* sits in under an external config root.

    Never the config root itself nor any namespace directory: a path outside a
    pack directory (config.json, bindings/, a bare namespace) gets no grant. A generated
    pack sits one level deeper (`<store>/<pack>/<key>`), and its key directory is the grant.
    """
    for segments in _CONFIG_ROOT_PACK_NAMESPACES:
        namespace = configuration.joinpath(*segments)
        if resolved.is_relative_to(namespace):
            relative = resolved.relative_to(namespace)
            depth = 2 if segments == GENERATED_PACK_NAMESPACE_SEGMENTS else 1
            return (
                namespace.joinpath(*relative.parts[:depth])
                if len(relative.parts) >= depth
                else None
            )
    return None


def pack_read_grants(workspace_root: Path, *paths: "Path | None") -> tuple[Path, ...]:
    """Return the read-only pack directories a sandboxed extension needs.

    An extension is confined to its workspace, so a file that resolved from the
    platform pack source is unreadable inside the sandbox without an explicit
    grant. The grant is the owning pack's own directory and nothing above it, so
    the extension gains reach into exactly the pack whose file it is running --
    never a sibling pack, and never the tree that holds them. A path that
    already lives inside the workspace contributes no grant at all.

    Shared by every path that spawns pack-contributed code -- pipeline nodes and
    pack capability handlers alike -- so the grant rule cannot differ between
    them: one of them silently omitting it is a capability that fails with a
    file-not-found naming a file that plainly exists on the host.
    """
    grants: list[Path] = []
    for path in paths:
        if path is None:
            continue
        grant = platform_read_root(workspace_root, path)
        if grant is not None and grant not in grants:
            grants.append(grant)
    return tuple(grants)


def _generation_error_type() -> type[Exception]:
    """The generated-pack generation failure, imported late: that module imports the engine."""
    from artalized_pipeline.generated_packs import GenerationError

    return GenerationError


def pipeline_yaml_path(workspace_path: str | Path, pipeline_config: str) -> Path:
    """Return the pipeline YAML a registration's `(workspace, config)` pair names.

    Server-only: registration rows are a server concept. A row stores a
    `pipeline_config` that is either a pack address (`<pack>:<relative>`) for a
    pack pipeline, or a workspace-relative path for a user-owned one. Resolving
    it here is what lets a first-party pack's pipeline be read, validated and
    run from a workspace that never installed it, with no change to the row.

    A value that resolves in no layer comes back as the plain workspace-relative
    join, so a "config not found" message names the location the registration
    points at rather than an internal fallback.
    """
    workspace_root = Path(workspace_path)
    try:
        resolved = resolve_pack_address(workspace_root, pipeline_config)
    except _generation_error_type():
        # A generated pack whose generator fails resolves to nothing here; the packs listing
        # reports the failure, and one broken generator must not break every other lookup.
        resolved = None
    if resolved is not None:
        return resolved
    return resolve_logical_config_path(workspace_root, pipeline_config)
