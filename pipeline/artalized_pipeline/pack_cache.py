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

"""Shared, content-addressed cache of fetched pack bytes (REQ-PLATFORM-040).

`pack_sources.fetch_pack` verifies a declared origin and unpacks it into a
caller-owned staging directory once per call, even when another workspace on
the same machine already fetched and verified the exact same pinned digest or
commit SHA. REQ-PLATFORM-040 measured that repeat cost directly and this module
is what removes it: a machine-wide store
keyed by the identity a declaration already pins, so a second install of the
same bytes copies a local directory instead of fetching and re-verifying.

**Install-time only (AC-003).** This module is consulted from exactly one
place: `pack_sources.fetch_pack`, which every install-time caller (`install-
packs`, `pack-vendor-update`, the moved-declaration status check) already
funnels through. No pack file resolves from the cache at run time -- a
workspace's own installed copy under `.artalized/packs-fetched/` is what
pipeline execution reads (`pack_resolution.py`), and that module never imports
this one. Untrusted pack code therefore never gains a read of a path outside
the workspace it is scoped to; the cache only ever shortens a fetch.

**Content-addressed, not origin-addressed.** The cache key is the origin's
`identity()` -- `sha256:<64 hex>` for an artifact origin, `git:<40 hex>` for a
git origin -- the same identity `pack_installs.py` already uses to decide
whether a declaration changed. Two declarations naming different URLs for the
same digest, or a republished artifact at a new URL, hit the same entry; a new
digest at the same URL never does. This is exactly the "same bytes" question a
digest exists to answer, so the cache asks it the same way the rest of the
pack machinery does.

**Fails to a fetch, never fails an install (AC-004).** Every function here is
best-effort: a read that finds a missing, unreadable, or incomplete entry
returns `None` (a miss, exactly like never having cached anything); a write
that cannot create its directory, run out of disk, or lose a race with a
concurrent writer for the same identity is swallowed silently. The cache is an
optimization for a future install, never a dependency of the current one.

**Discoverable and safe to clear (AC-005).** `pack_cache_root()` is the one
place the location is computed, overridable with `ARTALIZED_PACK_CACHE`; the
`artalized-engine pack-cache-path` / `pack-cache-clear` commands expose it to
an operator. Deleting the whole directory -- by hand or via `pack-cache-
clear` -- never breaks a workspace: every workspace holds its own installed
copy of every pack it uses (`pack_resolution.py` / `pack_installs.py`), so a
cleared cache only means the next install pays the fetch it would have paid
anyway. This is why the cache lives under the *cache* half of the XDG split
(`XDG_CACHE_HOME`, not `XDG_DATA_HOME`): the platform's other XDG-anchored
directory (`dev_config.py::_xdg_workspace_path`) holds workspace state that is
not safe to casually delete, and conflating the two would make this
directory's "delete me any time" contract a lie for whichever concern
borrowed the wrong class.
"""

import os
import shutil
import tempfile
from pathlib import Path

# This module is deliberately independent of `pack_sources` at import time --
# `pack_sources.fetch_pack` is this module's one caller, and importing the
# `PackOrigin` type here for a type hint would import `pack_sources`, which
# imports this module back, for a cycle. Callers pass the already-computed
# `origin.identity()` string instead of a `PackOrigin`, and the manifest
# filename `pack_sources.MANIFEST_FILENAME` defines as the single source of
# truth, so this module never needs to know the origin types exist.

# Overrides the resolved cache root outright. Read fresh on every call rather
# than cached in a module-level constant, so a test (or an operator script)
# can point the cache at a scratch directory within one process.
PACK_CACHE_ENV_VAR = "ARTALIZED_PACK_CACHE"

_XDG_CACHE_HOME_ENV_VAR = "XDG_CACHE_HOME"


def pack_cache_root() -> Path:
    """Return the root directory of the shared pack cache.

    Resolution order:

    1. `ARTALIZED_PACK_CACHE` -- an explicit override, taken as-is.
    2. `$XDG_CACHE_HOME/artalized/packs` when `XDG_CACHE_HOME` is set.
    3. `~/.cache/artalized/packs`, the XDG Base Directory spec's own default
       for an unset `XDG_CACHE_HOME`.

    The directory is not created here: `pack_cache_root` only computes a path,
    so it stays cheap to call for a discoverability command (`pack-cache-
    path`) that must work even when nothing has ever been cached.
    """
    override = os.environ.get(PACK_CACHE_ENV_VAR)
    if override:
        return Path(override)
    xdg_cache_home = os.environ.get(_XDG_CACHE_HOME_ENV_VAR)
    base = Path(xdg_cache_home) if xdg_cache_home else Path.home() / ".cache"
    return base / "artalized" / "packs"


def _entry_dir(identity: str) -> Path:
    """Return the cache entry directory for a content identity.

    `identity` is `"sha256:<64 hex>"` or `"git:<40 hex>"` (`PackOrigin.
    identity()` in `pack_sources.py`); splitting on the first `:` gives a
    two-level directory (`sha256/<hex>` or `git/<hex>`) that groups entries by
    origin kind without a colon reaching the filesystem.
    """
    kind, _, value = identity.partition(":")
    return pack_cache_root() / kind / value


def read_cached_pack(identity: str, *, manifest_filename: str) -> Path | None:
    """Return the cached pack directory for a content identity, or `None`.

    A `None` return covers every way the cache can fail to answer -- no entry
    was ever written, the entry is missing its manifest (a corrupt or
    partially-written entry), or the cache location itself cannot be read
    (permissions, a missing mount). All three collapse to the same outcome
    intentionally: whatever the reason, the caller's correct response is
    identical -- fetch from the origin like the cache was never consulted
    (AC-004). Nothing here ever raises.

    Args:
        identity: The origin's content identity (`origin.identity()`).
        manifest_filename: The filename a valid pack root must contain
            (`pack_sources.MANIFEST_FILENAME`) -- passed in rather than
            imported, so this module never depends on `pack_sources`.

    Returns:
        The path to a directory containing the pack's manifest, or `None` on
        any miss.
    """
    entry = _entry_dir(identity)
    try:
        if (entry / manifest_filename).is_file():
            return entry
    except OSError:
        return None
    return None


def materialize_cached_pack(cached_dir: Path, pack_name: str, staging_root: Path) -> Path:
    """Copy a cache hit into the caller-owned staging root and return its path.

    `fetch_pack`'s contract is "stages into `staging_root`, which the caller
    owns and discards" -- true on a miss (a fresh fetch) and it must stay true
    on a hit too, since a cache entry is shared across every concurrent
    install on the machine and must never be handed out as a path a caller
    could mutate or a stale staging directory could delete. The copy is what
    keeps a hit byte-identical to a fetch (AC-002) while keeping the shared
    entry untouched for the next install.

    Args:
        cached_dir: The cache entry directory `read_cached_pack` returned.
        pack_name: Declared pack name, used to name the staged copy.
        staging_root: Caller-owned temporary directory to stage into.

    Returns:
        Path to the staged copy, containing the pack's `manifest.json`.
    """
    destination = staging_root / f"{pack_name}.cached"
    shutil.copytree(cached_dir, destination, symlinks=True)
    return destination


def write_cached_pack(identity: str, resolved_pack_dir: Path) -> None:
    """Best-effort: store a copy of a freshly fetched pack in the shared cache.

    Every failure mode is swallowed rather than raised: an unwritable cache
    location, a full disk, or losing a race with a concurrent process caching
    the same identity all leave the *current* install exactly as successful as
    it already was, because populating the cache is a courtesy to whichever
    install runs next (AC-004) -- never a precondition of this one.

    The copy is staged into a temporary sibling directory and then renamed
    into place, so a process that crashes mid-copy never leaves a half-written
    entry for `read_cached_pack` to hand out as a hit; a temporary directory
    abandoned by a crash is inert (outside the `kind/value` entry path
    `read_cached_pack` looks for) rather than corrupting.

    Args:
        identity: The origin's content identity (`origin.identity()`) the
            fetch resolved.
        resolved_pack_dir: The fetched, verified pack directory (what
            `fetch_pack` is about to return on a miss) to copy into the cache.
    """
    entry = _entry_dir(identity)
    try:
        if entry.is_dir():
            return
        entry.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(dir=entry.parent) as staging:
            staged_entry = Path(staging) / "entry"
            shutil.copytree(resolved_pack_dir, staged_entry, symlinks=True)
            try:
                staged_entry.rename(entry)
            except OSError:
                # Lost a race with a concurrent writer that finished caching
                # this identity first, or the destination appeared between
                # the is_dir() check above and the rename. Either way the
                # cache already holds this identity; nothing more to do.
                pass
    except OSError:
        # Unwritable cache root, a full disk, or any other filesystem failure.
        # Never surfaces to the caller: the install this fetch belongs to
        # already succeeded before this function was called.
        return


def clear_pack_cache() -> None:
    """Remove the entire shared pack cache.

    Safe to call at any time (AC-005): the cache holds nothing a workspace
    depends on to keep working, only a copy of bytes a future install would
    otherwise fetch again. A cache root that does not exist is a silent no-op.
    """
    shutil.rmtree(pack_cache_root(), ignore_errors=True)
