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

"""Locate the Artalized platform root that carries the pack source tree.

The engine executing `install-packs` runs from an Artalized installation, so it can
find its own pack source without the operator passing a path. Resolution walks up from
this module's own file location -- never from the current working directory, which
reintroduces the "started from the wrong directory" failure the flag was meant to avoid.

This is the single resolver the ad-hoc `Path(__file__).parent.parent` derivations
elsewhere in the codebase can converge on.
"""

import os
from dataclasses import dataclass
from enum import Enum
from pathlib import Path
from types import ModuleType

try:
    import artalized_packs as _artalized_packs
except ImportError:  # Checkout without the pack distribution wired into the venv.
    _artalized_packs: ModuleType | None = None

PACK_SOURCE_DIRNAME = "packs"


class PlatformRootError(Exception):
    """Base error for platform pack source resolution and validation failures."""


class PlatformRootLayer(str, Enum):
    """The resolution layer that answered, with a human label doctor prints verbatim."""

    VENDORED = "vendored"
    EXPLICIT = "explicit"
    CHECKOUT = "checkout"

    @property
    def label(self) -> str:
        return _LAYER_LABELS[self]


_LAYER_LABELS = {
    PlatformRootLayer.VENDORED: "installed distribution's vendored copy",
    PlatformRootLayer.EXPLICIT: "explicit --artalized-root",
    PlatformRootLayer.CHECKOUT: "checkout walk-up",
}


@dataclass(frozen=True)
class PlatformRootResolution:
    """A resolved platform root together with the layer that produced it."""

    root: Path
    layer: PlatformRootLayer
    pack_source: Path


class PlatformRootNotFound(PlatformRootError):
    """Raised when no ancestor of the engine module holds a pack source directory."""

    def __init__(self, searched: list[Path], vendored_note: str | None = None) -> None:
        self.searched = searched
        self.vendored_note = vendored_note
        locations = ", ".join(str(path) for path in searched) or "<none>"
        super().__init__(
            f"could not locate the Artalized pack source ({PACK_SOURCE_DIRNAME}/) "
            f"from the running engine installation; looked in: {locations}. "
            "Pass --artalized-root <path> to point the install at an Artalized "
            "checkout explicitly."
        )


class PackSourceUnusable(PlatformRootError):
    """Raised when a located root's pack source directory is absent or unreadable."""


def resolve_platform_root(start: Path | None = None) -> Path:
    """Return the nearest ancestor of the engine module that holds the pack source.

    Args:
        start: Directory to begin the upward walk from. Defaults to the directory
            holding this module, so resolution follows the running installation.

    Returns:
        The resolved platform root (the directory containing `packs/`).

    Raises:
        PlatformRootNotFound: No ancestor carries a pack source directory. The error
            names every directory inspected and the `--artalized-root` override.
    """
    return locate_platform_root(start=start).root


def locate_platform_root(
    explicit_root: Path | None = None, start: Path | None = None
) -> PlatformRootResolution:
    """Resolve the platform root and report which layer answered.

    Precedence: an explicit root (never falls through), then the vendored copy
    (only when `start` is None), then the upward walk.

    Raises:
        PackSourceUnusable: `explicit_root` has no usable pack source.
        PlatformRootNotFound: No layer resolved; `searched` names every location.
    """
    if explicit_root is not None:
        pack_source = validate_pack_source(explicit_root)
        return PlatformRootResolution(explicit_root, PlatformRootLayer.EXPLICIT, pack_source)

    searched: list[Path] = []
    vendored_note: str | None = None
    if start is None:
        shipped = _shipped_platform_root()
        if shipped is not None:
            return PlatformRootResolution(
                shipped, PlatformRootLayer.VENDORED, shipped / PACK_SOURCE_DIRNAME
            )
        vendored_note = _vendored_miss_note()
        if _artalized_packs is not None:
            searched.append(Path(_artalized_packs.__file__).resolve().parent / PACK_SOURCE_DIRNAME)
    origin = (start or Path(__file__).resolve().parent).resolve()
    for candidate in [origin, *origin.parents]:
        searched.append(candidate)
        if (candidate / PACK_SOURCE_DIRNAME).is_dir():
            return PlatformRootResolution(
                candidate, PlatformRootLayer.CHECKOUT, candidate / PACK_SOURCE_DIRNAME
            )
    raise PlatformRootNotFound(searched, vendored_note)


def _vendored_miss_note() -> str:
    if _artalized_packs is None:
        return "artalized-packs is not installed in this environment"
    return "artalized-packs carries no vendored packs/ directory"


def _shipped_platform_root() -> Path | None:
    """Return the root of the pack source vendored into `artalized-packs`, if any.

    An installed distribution carries the pack tree inside the `artalized_packs`
    package, where no upward walk would reach it: the engine and the server are
    installed beside that package, not above it. A checkout carries no vendored copy,
    so this returns None there and the walk finds the repository's own `packs/` --
    which keeps an edit under `packs/` live with no rebuild.

    Returns None rather than a derived path whenever the vendored source is
    absent, is not a directory, or is not named `PACK_SOURCE_DIRNAME`: the
    caller re-appends that name to the parent returned here, so any other
    shape would produce a path that does not exist.
    """
    if _artalized_packs is None:
        return None
    source = _artalized_packs.pack_source()
    if source is None or not source.is_dir():
        return None
    if source.name != PACK_SOURCE_DIRNAME:
        # The caller re-appends `PACK_SOURCE_DIRNAME` to this parent, so a
        # vendored source directory under any other name would yield a path
        # that does not exist while the real one went unused. Refusing here
        # keeps the derived answer and the vendored reality in step rather
        # than silently disagreeing with the server's own resolution of the
        # same question.
        return None
    return source.parent


def validate_pack_source(artalized_root: Path) -> Path:
    """Return the pack source directory under `artalized_root`, refusing unusable ones.

    Applied identically to a derived root and to an explicitly passed one, so a root
    without a readable pack directory is refused before anything is written into a
    target workspace.

    Args:
        artalized_root: Candidate Artalized root.

    Returns:
        The validated pack source directory.

    Raises:
        PackSourceUnusable: The directory is missing or cannot be read.
    """
    pack_source = artalized_root / PACK_SOURCE_DIRNAME
    if not pack_source.is_dir():
        raise PackSourceUnusable(
            f"artalized-root has no {PACK_SOURCE_DIRNAME}/ directory: {artalized_root}"
        )
    if not os.access(pack_source, os.R_OK | os.X_OK):
        raise PackSourceUnusable(
            f"artalized-root has an unreadable {PACK_SOURCE_DIRNAME}/ directory: {pack_source}"
        )
    return pack_source
