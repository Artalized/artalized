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

"""Change detection for the watch condition behind a subscribed pack capability.

The server owns change detection: a pack declares *what* to watch, and this
module answers *whether it changed*. That split is what keeps a capability's
handler a pure function of the workspace -- it is asked for a result, never for
a diff -- and what lets one detected change fan out to every current subscriber
from a single invocation.

Change is expressed as a *fingerprint*: a digest of the watched state rather
than an event stream. A fingerprint needs no inotify watch to install, survives
a server restart without replaying history, and cannot leak a watcher per
subscription. Comparing the current fingerprint against the last one pushed is
the whole of the detection.

Fingerprints are opaque and only ever compared for equality. Nothing here
interprets what a pack's capability computes.
"""

import hashlib
import itertools
import logging
from pathlib import Path

from .pack_capabilities import CapabilityWatch, WatchType

_logger = logging.getLogger(__name__)

# Git ref storage the `git.refs` watch digests. Refs live loose under `refs/`
# *or* packed into a single file, and `git gc` moves them between the two
# without changing a single branch tip. Watching only the loose directory would
# therefore report a change on repack and miss updates to already-packed refs;
# covering both plus `HEAD` makes the condition mean "the repository's refs
# changed", which is what a pack declaring it asks for.
_GIT_REF_SOURCES = ("refs", "packed-refs", "HEAD")

# Cap on the number of paths one fingerprint walks. A pack declares its own
# glob, so an over-broad one (`**`) would otherwise put an unbounded filesystem
# walk on the poll loop once per cycle. The cap bounds the *walk*, not just the
# hashing: the path iterator is consumed lazily and abandoned once the cap is
# reached, so an over-broad glob costs at most this many directory entries
# however large the tree behind it is.
_MAX_FINGERPRINTED_PATHS = 5000

# Subjects already warned about, so a truncated watch is reported to its author
# once rather than on every poll cycle for as long as the subscription lives.
_warned_truncated_subjects: set[str] = set()


def _warn_once_truncated(subject: str) -> None:
    """Report a watch whose path set exceeded the cap, at most once per subject."""
    if subject in _warned_truncated_subjects:
        return
    _warned_truncated_subjects.add(subject)
    _logger.warning(
        "Watch condition for %s matches more than %d paths; change detection "
        "covers only the first %d and is best-effort beyond them. Narrow the "
        "watch to the paths the capability actually depends on.",
        subject,
        _MAX_FINGERPRINTED_PATHS,
        _MAX_FINGERPRINTED_PATHS,
    )


def _digest_paths(paths, subject: str) -> str:
    """Digest an iterable of paths by identity, size and modification time.

    At most ``_MAX_FINGERPRINTED_PATHS`` paths are drawn from *paths*, and the
    iterator is not consumed past that point -- the bound is what keeps a
    pack-declared glob from walking an arbitrarily large tree on the poll loop.
    The drawn sample is sorted before hashing so the digest does not depend on
    directory iteration order. A path that vanishes between listing and stat is
    folded in as absent rather than skipped -- its disappearance is itself a
    change.

    A watch that exceeds the cap is fingerprinted from its sample, which makes
    detection best-effort rather than silent: the author is warned that the
    watch is truncated instead of discovering it as updates that never arrive.
    """
    # One past the cap, purely to learn whether more would have followed.
    sample = list(itertools.islice(paths, _MAX_FINGERPRINTED_PATHS + 1))
    if len(sample) > _MAX_FINGERPRINTED_PATHS:
        del sample[_MAX_FINGERPRINTED_PATHS:]
        _warn_once_truncated(subject)
    hasher = hashlib.sha256()
    for path in sorted(sample):
        hasher.update(str(path).encode())
        try:
            stat_result = path.stat()
        except OSError:
            hasher.update(b"\x00absent")
            continue
        hasher.update(f"\x00{stat_result.st_size}\x00{stat_result.st_mtime_ns}".encode())
    return hasher.hexdigest()


def _iter_fs_change_paths(workspace_root: Path, pattern: str):
    """Yield the files a `fs.change` glob matches inside the workspace."""
    try:
        for path in workspace_root.glob(pattern):
            if path.is_file():
                yield path
    except (OSError, ValueError):
        # A malformed or unwalkable glob yields nothing, which digests to the
        # empty fingerprint. A subscription on it simply never reports a
        # change, rather than taking down the poll loop for every other
        # subscriber in the cycle.
        return


def _iter_git_ref_paths(workspace_root: Path):
    """Yield the ref-storage files of the workspace's git repository."""
    git_dir = workspace_root / ".git"
    if not git_dir.is_dir():
        return
    for name in _GIT_REF_SOURCES:
        source = git_dir / name
        if source.is_dir():
            for path in source.rglob("*"):
                if path.is_file():
                    yield path
        elif source.is_file():
            yield source


def watch_fingerprint(
    workspace_root: Path, watch: CapabilityWatch, subject: str = "a pack capability"
) -> str:
    """Return an opaque fingerprint of the state *watch* observes.

    Two calls returning equal values mean no change was detected; unequal values
    mean the watched state moved. The value has no meaning beyond that
    comparison.

    Args:
        workspace_root: Root of the workspace the subscription is scoped to.
        watch: The capability's declared watch condition.
        subject: What the watch belongs to, named in the warning logged when the
            watch matches more paths than one fingerprint bounds.

    Returns:
        A hex digest. Blocking (it stats the filesystem); callers run it off the
        event loop.
    """
    if watch.type is WatchType.GIT_REFS:
        return _digest_paths(_iter_git_ref_paths(workspace_root), subject)
    return _digest_paths(_iter_fs_change_paths(workspace_root, watch.path or ""), subject)
