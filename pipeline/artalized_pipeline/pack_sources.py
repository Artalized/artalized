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

"""Third-party pack origins: where a pack comes from, and how it is fetched.

A workspace declares the packs it needs in `.artalized/dependencies.json`. An
entry that is a bare name resolves against the platform's own bundled packs; an
entry that carries an *origin* names a location the engine fetches from, so a
pack developed and released in its own repository can be installed without ever
being vendored into the core tree.

An origin is self-contained. Nothing is looked up in a central index — a pack is
reachable only because the declaration says where it lives. Two forms exist:

- **Artifact** — a `.tar.gz` fetched over HTTPS, pinned by a mandatory `sha256`
  over the fetched bytes. The digest is verified before anything is unpacked, so
  a swapped, truncated or tampered artifact fails closed.
- **Git** — a repository checked out at a ref that must be a full 40-character
  commit SHA. The commit is itself the content address, so no separate digest is
  declared.

Fetching stages into a caller-owned temporary directory and never writes into
the workspace. Installing the staged directory is the deploy path's job, which
applies the same manifest, version, identity and capability gates a bundled pack
receives.

Both origin kinds are bounded before they can hurt the host, in time and in
bytes. A git origin is fetched through the extension sandbox under the
operator's configured CPU and memory ceilings, with one pack fetch's wall-clock
budget covering the clone and the checkout together, and with the staged clone
measured against the same extracted-size ceiling an artifact's expansion gets;
an artifact origin is streamed by this module and is bounded here. Both sets of
ceilings come from `PackFetchLimits`, so one operator knob bounds a transport
rather than one origin kind. Both kinds speak HTTPS and nothing else, so no
declaration can turn an origin into a read of a host path.
"""

import hashlib
import os
import re
import shutil
import tarfile
import time
import urllib.error
import urllib.request
from dataclasses import dataclass
from pathlib import Path
from typing import Iterable
from urllib.parse import urlparse
from urllib.request import url2pathname

from . import pack_cache, publisher_signing
from .engine_config import (
    PackFetchLimits,
    SandboxSettings,
    load_pack_fetch_limits,
    load_sandbox_settings,
)
from .pack_resolution import (
    REFERENCED_PACK_CHECKOUT_KEY,
    ReferencedPack,
    locate_pack_directory,
)
from .sandbox import (
    AbortProbe,
    SandboxError,
    SandboxLimitExceeded,
    SandboxLimits,
    SandboxPolicy,
    run_extension,
)

MANIFEST_FILENAME = "manifest.json"

# The one transport the engine speaks when fetching an artifact. The digest
# protects integrity but not confidentiality, and it cannot tell an operator
# which host was read: `http://` would deliver a pack in cleartext and `file://`
# would turn an origin into a read of an arbitrary host path, both without a
# signal. Since a `dependencies.json` committed in a registered repository drives
# this fetch on the server host, the allowlist stays at what the published
# contract promises. Tests that must reach a local origin override this
# deliberately (see the `local_artifact_origins` fixture) rather than widening the
# production allowlist for a test's convenience.
_ARTIFACT_URL_SCHEMES = ("https",)

# The one transport the engine speaks when cloning a git origin. The reasoning
# is the artifact allowlist's, unchanged: the commit SHA content-addresses the
# tree but says nothing about which host was read, and the same
# `dependencies.json` committed in a registered repository drives this clone on
# the server host — so a `file://` URL or a bare filesystem path would let a
# declaration name a local repository the workspace was never meant to see, and
# would additionally widen the fetch sandbox to read it. `ssh` is deliberately
# absent: the fetch inherits none of the engine's environment and no key
# material, so it could not authenticate anyway. Tests that must clone a local
# repository override this deliberately (see the `local_git_origins` fixture).
# The empty scheme stands for a bare filesystem path.
_GIT_URL_SCHEMES = ("https",)

_SHA256_PATTERN = re.compile(r"^[0-9a-f]{64}$")
_COMMIT_SHA_PATTERN = re.compile(r"^[0-9a-f]{40}$")

# The scp-style git remote `user@host:path`: a `@` and then a `:`, with no `/`
# before either. It carries no scheme, so `urlparse` reports nothing and it
# would otherwise be mistaken for a bare filesystem path — a different refusal
# for a different reason, and the wrong one to show an operator.
_SCP_STYLE_PATTERN = re.compile(r"^[^/@:]+@[^/@:]+:")

# Why SSH is refused rather than merely unimplemented, in the words an operator
# needs: the fetch inherits none of the engine's environment, so there is no key
# material for it to authenticate with.
_SSH_REFUSAL_REASON = ", and the fetch inherits no key material, so SSH could not authenticate"

_ARTIFACT_KEYS = frozenset({"name", "origin", "sha256", "publisher", "signature"})
_GIT_KEYS = frozenset({"name", "git", "ref", "publisher", "signature"})
_REFERENCED_KEYS = frozenset({"name", "git", "ref", REFERENCED_PACK_CHECKOUT_KEY})

_FETCH_TIMEOUT_SECONDS = 60
_DOWNLOAD_CHUNK_BYTES = 64 * 1024

# The floor a dispatched command's wall clock is clamped to. A sandbox limit must
# be positive, and a command started with a hair of budget left would be killed
# mid-write rather than refused; the deadline check that runs before each
# dispatch is what actually stops a spent fetch.
_MINIMUM_DISPATCH_SECONDS = 1.0

# The `SandboxLimitExceeded.limit` value the sandbox reports when a
# caller-supplied abort probe — here, the staged-clone byte ceiling — ended the
# run, as opposed to a limit the sandbox owns itself (CPU, memory, wall clock).
_ABORT_LIMIT_NAME = "abort"


def _now() -> float:
    """Return the monotonic clock a fetch measures its deadline against.

    A named seam rather than a direct `time.monotonic()` call at each site, so a
    test can drive the whole-fetch budget deterministically instead of racing a
    real clock.
    """
    return time.monotonic()


class PackOriginError(ValueError):
    """Raised when a declared pack origin is malformed."""


class PackFetchError(Exception):
    """Raised when a declared origin cannot be reached, verified, or unpacked."""


@dataclass(frozen=True)
class ArtifactOrigin:
    """A `.tar.gz` artifact at a URL, pinned by a digest over its bytes."""

    url: str
    sha256: str

    def describe(self) -> str:
        """Return the origin as it should appear in an operator-facing message."""
        return self.url

    def identity(self) -> str:
        """Return the identity of the bytes this origin pins.

        The URL is deliberately excluded: the same artifact republished at a new
        URL is the same bytes and must not read as a changed declaration, while
        a new artifact at the same URL must. Only the digest answers that.
        """
        return f"sha256:{self.sha256}"


@dataclass(frozen=True)
class GitOrigin:
    """A git repository checked out at a full commit SHA."""

    repository: str
    ref: str

    def describe(self) -> str:
        """Return the origin as it should appear in an operator-facing message."""
        return f"{self.repository}@{self.ref}"

    def identity(self) -> str:
        """Return the identity of the bytes this origin pins.

        A full commit SHA is a digest over the tree it names, so it plays the
        same role the artifact digest does and the repository URL is excluded
        for the same reason: a mirror is not a different revision.
        """
        return f"git:{self.ref}"


PackOrigin = ArtifactOrigin | GitOrigin


def parse_origin(entry: dict, *, enforce_transport: bool = True) -> PackOrigin:
    """Parse the origin fields of an object-form `packs` entry.

    The entry has already been checked to carry a usable `name`; this function
    owns everything about *where the pack comes from*. It fails closed: an entry
    that names no origin kind, names both, carries a key the chosen kind does not
    define, or omits the pin the kind requires is refused rather than fetched
    under a rule its author never wrote.

    Args:
        entry: The object-form declaration, including its `name` key.
        enforce_transport: Whether the origin's URL/repository scheme must be
            one this engine speaks (HTTPS-only in production). Callers parsing
            a *vendored* pack's declaration pass `False`: that declaration no
            longer drives a fetch (`pack_dependencies.classify_declared_packs`
            skips a vendored pack before any fetch is attempted), so its
            transport is not re-validated here -- only the digest/ref pin is
            still required, since the value still has to parse as a usable
            origin. `fetch_pack`'s own scheme check (`_fetch_artifact`,
            `_fetch_git`) is the boundary that actually opens a URL, and it is
            never bypassed: a genuine fetch of a vendored pack's stale
            declaration, e.g. via `pack-vendor-update`, still enforces the
            transport there. Defaults to `True` for every ordinary declared
            pack.

    Returns:
        The parsed origin.

    Raises:
        PackOriginError: If the origin fields are missing, contradictory, or
            malformed.
    """
    declares_artifact = "origin" in entry
    declares_git = "git" in entry
    if declares_artifact and declares_git:
        raise PackOriginError(
            "declares both an artifact origin and a git origin; an entry names exactly one"
        )
    if not declares_artifact and not declares_git:
        raise PackOriginError(
            "names no origin: an object entry declares either 'origin' (an artifact URL) "
            "or 'git' (a repository URL); use a bare string to resolve against the "
            "platform's bundled packs"
        )

    if declares_artifact:
        _reject_unknown_keys(entry, _ARTIFACT_KEYS, "artifact")
        return _parse_artifact_origin(entry, enforce_transport=enforce_transport)

    _reject_unknown_keys(entry, _GIT_KEYS, "git")
    return _parse_git_origin(entry, enforce_transport=enforce_transport)


def parse_referenced_pack(entry: dict) -> ReferencedPack:
    """Parse the fields of a `packs` entry that references a pack in a local checkout.

    A referenced entry is a git-origin entry plus a `checkout` key: it reuses the
    git origin's repository and full-commit-SHA validation, and carries no
    `publisher` or `signature` because nothing is fetched or verified -- the
    checkout is read as it stands. The `checkout` key is what makes the entry
    referenced rather than fetched.

    Args:
        entry: The object-form declaration, including its `name` key.

    Returns:
        The parsed referenced pack.

    Raises:
        PackOriginError: If a key is missing, unknown or malformed.
    """
    _reject_unknown_keys(entry, _REFERENCED_KEYS, "referenced")
    if "git" not in entry:
        raise PackOriginError(
            "references a checkout but declares no 'git'; name the repository URL the "
            "checkout comes from"
        )
    origin = _parse_git_origin(entry)
    checkout = entry.get(REFERENCED_PACK_CHECKOUT_KEY)
    if not isinstance(checkout, str) or not checkout.strip():
        raise PackOriginError(
            f"'{REFERENCED_PACK_CHECKOUT_KEY}' must be a non-empty path, absolute or "
            "relative to the workspace"
        )
    return ReferencedPack(
        name=entry["name"].strip(),
        git=origin.repository,
        ref=origin.ref,
        checkout=checkout.strip(),
    )


def _reject_unknown_keys(entry: dict, allowed: frozenset[str], kind: str) -> None:
    """Raise when the entry carries a key the chosen origin kind does not define."""
    unknown = sorted(set(entry) - allowed)
    if unknown:
        raise PackOriginError(
            f"carries {', '.join(repr(key) for key in unknown)}, which a {kind} origin "
            f"does not define; a {kind} origin declares {', '.join(sorted(allowed))}"
        )


def _parse_artifact_origin(entry: dict, *, enforce_transport: bool = True) -> ArtifactOrigin:
    """Parse and validate an artifact-URL origin with its mandatory digest."""
    url = entry["origin"]
    if not isinstance(url, str) or not url.strip():
        raise PackOriginError("'origin' must be a non-empty artifact URL")
    scheme = urlparse(url.strip()).scheme.lower()
    if enforce_transport and scheme not in _ARTIFACT_URL_SCHEMES:
        expected = " or ".join(f"{candidate}://" for candidate in _ARTIFACT_URL_SCHEMES)
        raise PackOriginError(
            f"'origin' uses unsupported URL scheme '{scheme or url.strip()}'; "
            f"an artifact origin is fetched over {expected}"
        )

    digest = entry.get("sha256")
    if digest is None:
        raise PackOriginError(
            "declares an artifact origin but no 'sha256'; the digest is what makes a "
            "fetched artifact trustworthy and is therefore mandatory"
        )
    if not isinstance(digest, str) or not _SHA256_PATTERN.match(digest.strip().lower()):
        raise PackOriginError(f"'sha256' must be a 64-character hexadecimal digest, got {digest!r}")

    return ArtifactOrigin(url=url.strip(), sha256=digest.strip().lower())


def _parse_git_origin(entry: dict, *, enforce_transport: bool = True) -> GitOrigin:
    """Parse and validate a git origin pinned to a full commit SHA."""
    repository = entry["git"]
    if not isinstance(repository, str) or not repository.strip():
        raise PackOriginError("'git' must be a non-empty repository URL")
    if enforce_transport and not _git_scheme_allowed(repository.strip()):
        raise PackOriginError(
            f"'git' names an unsupported repository transport: "
            f"{_describe_git_transport(repository.strip())}. A git origin is cloned "
            f"over {_describe_allowed_git_schemes()}"
        )

    ref = entry.get("ref")
    if ref is None:
        raise PackOriginError(
            "declares a git origin but no 'ref'; pin the repository to a full commit SHA"
        )
    if not isinstance(ref, str) or not _COMMIT_SHA_PATTERN.match(ref.strip().lower()):
        raise PackOriginError(
            f"'ref' must be a full 40-character commit SHA, got {ref!r}; a branch or tag "
            "can move under the pack and is refused"
        )

    return GitOrigin(repository=repository.strip(), ref=ref.strip().lower())


def _git_scheme_allowed(repository: str) -> bool:
    """Whether the transport a git origin names is one the engine speaks."""
    return urlparse(repository).scheme.lower() in _GIT_URL_SCHEMES


def _describe_git_transport(repository: str) -> str:
    """Return the refused transport, and why it is refused, for one message.

    The three no-scheme forms are told apart rather than collapsed. `urlparse`
    reports no scheme for an scp-style remote just as it reports none for a bare
    path, but they are different transports refused for different reasons, and
    an operator sent to the wrong rule cannot act on the message.
    """
    scheme = urlparse(repository).scheme.lower()
    if scheme == "ssh":
        return f"scheme 'ssh' ({repository}){_SSH_REFUSAL_REASON}"
    if scheme:
        return f"scheme '{scheme}' ({repository})"
    if _SCP_STYLE_PATTERN.match(repository):
        return f"an scp-style SSH URL ({repository}){_SSH_REFUSAL_REASON}"
    return f"a local filesystem path ({repository}), and a local path is not an origin"


def _describe_allowed_git_schemes() -> str:
    """Return the allowed git transports as they should appear in a message."""
    named = [f"{scheme}://" for scheme in _GIT_URL_SCHEMES if scheme]
    return " or ".join(named)


def fetch_pack(origin: PackOrigin, pack_name: str, staging_root: Path) -> Path:
    """Fetch a pack from its origin into `staging_root` and return its source directory.

    Nothing is written outside `staging_root`, which the caller owns and discards.
    An artifact's digest is verified before it is unpacked, so a mismatch never
    reaches the filesystem as pack content.

    Before reaching the network or spawning `git`, the shared pack cache
    (`pack_cache.py`, REQ-PLATFORM-040) is consulted for `origin`'s content
    identity. A hit is copied into `staging_root` unverified by digest a
    second time -- the identity itself, sha256 or commit SHA, is what a cache
    hit already proves, the same guarantee re-fetching would re-establish. A
    miss falls through to the ordinary fetch below, and the result is cached
    for the next caller before being returned. This is the *only* place any
    caller reaches the cache: it is consulted at install time only, never at
    pipeline run time.

    `read_cached_pack`'s existence check and the materialize copy below are
    two separate filesystem operations, so a hit can still vanish or corrupt
    between them -- another workspace on the same machine clearing the cache,
    or a partial write racing this read. Per AC-004 that must fall back to an
    ordinary fetch rather than fail the install, so the materialize call is
    guarded the same way `write_cached_pack` already guards its own races.

    Args:
        origin: The declared origin to fetch from.
        pack_name: Declared pack name, used in every failure message.
        staging_root: Caller-owned temporary directory to stage into.

    Returns:
        Path to the fetched directory that contains the pack's `manifest.json`.

    Raises:
        PackFetchError: If the origin cannot be reached, the digest does not
            match, the archive cannot be unpacked, or no pack manifest is found.
    """
    staging_root.mkdir(parents=True, exist_ok=True)

    identity = origin.identity()
    cached = pack_cache.read_cached_pack(identity, manifest_filename=MANIFEST_FILENAME)
    if cached is not None:
        try:
            return pack_cache.materialize_cached_pack(cached, pack_name, staging_root)
        except OSError:
            # The entry vanished or corrupted after read_cached_pack checked
            # it (e.g. a concurrent cache clear). Fall through to an ordinary
            # fetch rather than fail an install that would otherwise succeed.
            pass

    if isinstance(origin, ArtifactOrigin):
        fetched = _fetch_artifact(origin, pack_name, staging_root)
    else:
        fetched = _fetch_git(origin, pack_name, staging_root)
    resolved = _resolve_pack_root(fetched, pack_name, origin)
    pack_cache.write_cached_pack(identity, resolved)
    return resolved


def _fetch_artifact(origin: ArtifactOrigin, pack_name: str, staging_root: Path) -> Path:
    """Download, digest-verify, then unpack an artifact origin under its ceilings."""
    # The transport is re-checked here, not only where the declaration was parsed:
    # this is the call that actually opens the URL, so the allowlist is enforced
    # at the boundary it protects rather than at a gate a future caller could
    # route around.
    scheme = urlparse(origin.url).scheme.lower()
    if scheme not in _ARTIFACT_URL_SCHEMES:
        raise PackFetchError(
            f"Pack '{pack_name}' could not be fetched from origin {origin.describe()}: "
            f"unsupported URL scheme '{scheme}'. Already-installed packs are unchanged."
        )

    limits = load_pack_fetch_limits()
    deadline = _now() + limits.deadline_seconds

    archive_path = staging_root / f"{pack_name}.tar.gz"
    fetched_digest = _download(origin, pack_name, archive_path, limits, deadline)

    if fetched_digest != origin.sha256:
        raise PackFetchError(
            f"Pack '{pack_name}' from {origin.describe()} failed digest verification: "
            f"declared sha256 {origin.sha256}, fetched sha256 {fetched_digest}. "
            "The artifact was not unpacked and the workspace is unchanged."
        )

    _check_archive_within_limits(archive_path, origin, pack_name, limits)
    _check_deadline(origin, pack_name, deadline)

    extracted_dir = staging_root / f"{pack_name}.extracted"
    try:
        with tarfile.open(archive_path, "r:gz") as archive:
            archive.extractall(extracted_dir, filter="data")
    except (tarfile.TarError, OSError) as exc:
        raise PackFetchError(
            f"Pack '{pack_name}' from {origin.describe()} could not be unpacked: {exc}"
        ) from exc

    return extracted_dir


def _check_archive_within_limits(
    archive_path: Path,
    origin: ArtifactOrigin,
    pack_name: str,
    limits: PackFetchLimits,
) -> None:
    """Refuse an archive that declares more entries or bytes than the ceiling allows.

    The members are walked in their own pass, before anything is written, so a
    compression bomb is refused rather than extracted and then discovered. The
    walk is itself bounded: it stops at the first member that carries a running
    total past a ceiling, so the decompression it costs is capped by the ceiling
    rather than by the archive.

    The downloaded archive is counted alongside the members it declares, because
    `max_extracted_bytes` bounds what one fetch materializes on disk and the
    archive is still on disk while extraction reads it. Counting only the members
    would let one artifact fetch peak at the artifact ceiling *plus* this one,
    against a stated single total — an operator who sized the staging filesystem
    from that number would under-provision it by a whole artifact.

    Raises:
        PackFetchError: If the archive cannot be read, or exceeds the entry-count
            or whole-fetch disk ceiling.
    """
    entries = 0
    staged_bytes = archive_path.stat().st_size
    try:
        with tarfile.open(archive_path, "r:gz") as archive:
            for member in archive:
                entries += 1
                staged_bytes += member.size
                if entries > limits.max_entries:
                    raise PackFetchError(
                        f"Pack '{pack_name}' from {origin.describe()} exceeds the archive "
                        f"entry ceiling of {limits.max_entries} entries. Nothing was "
                        "extracted and the workspace is unchanged."
                    )
                if staged_bytes > limits.max_extracted_bytes:
                    raise PackFetchError(
                        f"Pack '{pack_name}' from {origin.describe()} expands past the "
                        f"extracted-size ceiling of {limits.max_extracted_bytes} bytes, "
                        "which bounds the archive and what it expands to together. "
                        "Nothing was extracted and the workspace is unchanged."
                    )
    except (tarfile.TarError, OSError) as exc:
        raise PackFetchError(
            f"Pack '{pack_name}' from {origin.describe()} could not be unpacked: {exc}"
        ) from exc


def _check_deadline(origin: "PackOrigin", pack_name: str, deadline: float) -> None:
    """Raise once the wall-clock budget for one fetch is spent.

    Shared by both origin kinds: a pack fetch gets one budget whichever
    transport it uses, so it gets one deadline check too.

    Raises:
        PackFetchError: If the deadline has passed.
    """
    if _now() >= deadline:
        raise PackFetchError(
            f"Pack '{pack_name}' could not be fetched from origin {origin.describe()}: "
            "the fetch exceeded its wall-clock deadline. Already-installed packs are "
            "unchanged."
        )


def _download(
    origin: ArtifactOrigin,
    pack_name: str,
    archive_path: Path,
    limits: PackFetchLimits,
    deadline: float,
) -> str:
    """Stream the artifact to disk under its ceilings and return the sha256 that arrived.

    The size is counted as the body streams rather than trusted from a declared
    content length, and the deadline is checked per chunk: the socket timeout
    alone bounds one read, so an origin that drips a chunk inside every window
    would otherwise hold the fetch open indefinitely. Neither check can wait for
    the digest, which is only knowable once the whole body has arrived.

    The whole-fetch disk ceiling is applied here too, not only to the member
    table: the two ceilings are configured independently, so an artifact ceiling
    set above the disk ceiling would otherwise let the body alone fill the
    staging filesystem before anything read the archive.

    Raises:
        PackFetchError: If the origin cannot be reached, delivers more than the
            artifact-size or whole-fetch disk ceiling, or outlives the deadline.
    """
    digest = hashlib.sha256()
    received = 0
    try:
        with (
            urllib.request.urlopen(origin.url, timeout=_FETCH_TIMEOUT_SECONDS) as response,
            archive_path.open("wb") as sink,
        ):
            while True:
                chunk = response.read(_DOWNLOAD_CHUNK_BYTES)
                if not chunk:
                    break
                received += len(chunk)
                if received > limits.max_artifact_bytes:
                    raise PackFetchError(
                        f"Pack '{pack_name}' could not be fetched from origin "
                        f"{origin.describe()}: the artifact exceeds the size ceiling of "
                        f"{limits.max_artifact_bytes} bytes. Already-installed packs are "
                        "unchanged."
                    )
                if received > limits.max_extracted_bytes:
                    raise PackFetchError(
                        f"Pack '{pack_name}' could not be fetched from origin "
                        f"{origin.describe()}: the artifact alone passes the "
                        f"extracted-size ceiling of {limits.max_extracted_bytes} bytes, "
                        "which bounds every byte one fetch stages. Already-installed "
                        "packs are unchanged."
                    )
                _check_deadline(origin, pack_name, deadline)
                digest.update(chunk)
                sink.write(chunk)
    except (urllib.error.URLError, OSError, ValueError) as exc:
        raise PackFetchError(
            f"Pack '{pack_name}' could not be fetched from origin {origin.describe()}: "
            f"{exc}. Already-installed packs are unchanged."
        ) from exc
    return digest.hexdigest()


def _fetch_git(origin: GitOrigin, pack_name: str, staging_root: Path) -> Path:
    """Clone a git origin and check out the pinned commit, under one fetch's ceilings.

    The clone is deliberately not shallow: fetching a bare commit SHA requires
    the remote to allow reachable-SHA1-in-want, which many hosts leave off, so a
    full clone is the form that works everywhere. `--no-hardlinks` keeps a clone
    of a local repository working when the source and the destination sit on
    different mounts inside the sandbox. The `.git` directory is removed
    afterwards, since only the working tree is the pack.

    Both dispatched commands are measured against one absolute deadline and one
    byte ceiling, the way `_fetch_artifact` measures its download and its
    extraction against one of each. A per-command budget would hand a two-command
    fetch twice what a one-command fetch gets, which is not what "the budget of
    one pack fetch" means.
    """
    # The transport is re-checked here, not only where the declaration was
    # parsed: this is the call that actually opens the repository, so the
    # allowlist is enforced at the boundary it protects rather than at a gate a
    # future caller could route around.
    if not _git_scheme_allowed(origin.repository):
        raise PackFetchError(
            f"Pack '{pack_name}' could not be fetched from origin {origin.describe()}: "
            f"unsupported repository transport: "
            f"{_describe_git_transport(origin.repository)}. Already-installed packs "
            "are unchanged."
        )

    limits = load_pack_fetch_limits()
    deadline = _now() + limits.deadline_seconds
    # REQ-SECURITY-006: no workspace_root is in scope at this call site (pack
    # fetch runs before a workspace context is established), so the
    # server.local.json kill-switch persistence is unavailable here -- this
    # fetch's sandbox settings stay resolved from the environment variable and
    # built-in default only. Recorded as an explicit out-of-scope gap, not an
    # oversight.
    settings = load_sandbox_settings()
    clone_dir = staging_root / f"{pack_name}.git"
    within_ceiling = _staged_size_probe(staging_root, limits)

    try:
        _dispatch_git(
            [
                "git",
                "clone",
                "--quiet",
                "--no-hardlinks",
                origin.repository,
                str(clone_dir),
            ],
            origin,
            pack_name,
            staging_root,
            settings,
            deadline,
            within_ceiling,
        )
        _dispatch_git(
            ["git", "-C", str(clone_dir), "checkout", "--quiet", origin.ref],
            origin,
            pack_name,
            staging_root,
            settings,
            deadline,
            within_ceiling,
        )
    except PackFetchError:
        # A failed fetch releases the disk it took. Leaving a half-written clone
        # for the caller to discard would make the byte ceiling advisory: the
        # bytes are what the ceiling exists to reclaim.
        shutil.rmtree(staging_root, ignore_errors=True)
        raise
    shutil.rmtree(clone_dir / ".git", ignore_errors=True)
    outside = _link_leading_outside(clone_dir)
    if outside is not None:
        shutil.rmtree(staging_root, ignore_errors=True)
        raise PackFetchError(
            f"Pack '{pack_name}' fetched from origin {origin.describe()} is refused: its link "
            f"'{outside}' leads outside the pack. Already-installed packs are unchanged."
        )
    return clone_dir


def _link_leading_outside(pack_dir: Path) -> Path | None:
    """Return the first link of *pack_dir* that leads out of it, relative to it.

    Installing a pack copies what its links point at, so such a link would copy a file of this
    computer into the workspace. An artifact cannot carry one: its extraction refuses it.
    """
    root = pack_dir.resolve()
    links = (path for path in sorted(pack_dir.rglob("*")) if path.is_symlink())
    outside = (link for link in links if not link.resolve().is_relative_to(root))
    return next((link.relative_to(pack_dir) for link in outside), None)


def _dispatch_git(
    command: list[str],
    origin: GitOrigin,
    pack_name: str,
    staging_root: Path,
    settings: SandboxSettings,
    deadline: float,
    within_ceiling: AbortProbe,
) -> None:
    """Run one command of a git fetch against the fetch's remaining budget.

    The deadline and the byte ceiling are checked before the command starts as
    well as while it runs, so a fetch whose budget is already spent is refused in
    the shape an unreachable origin is refused rather than started and then
    killed.
    """
    _check_deadline(origin, pack_name, deadline)
    _check_staged_size(origin, pack_name, within_ceiling)
    policy = _fetch_policy(
        origin,
        staging_root,
        settings.limits,
        remaining_seconds=deadline - _now(),
    )
    _run_git(command, policy, settings.enforced, pack_name, origin, within_ceiling)
    _check_staged_size(origin, pack_name, within_ceiling)


def _staged_size_probe(staging_root: Path, limits: PackFetchLimits) -> AbortProbe:
    """Return a probe reporting whether the staged clone has passed its ceiling.

    The artifact path can read an archive's member table and refuse *before*
    writing anything; a clone has no such table, so the equivalent guarantee is
    measured instead — sampled while git runs, so a repository large enough to
    fill the host's temp filesystem is stopped in flight rather than discovered
    once it has landed.
    """

    def _probe() -> str | None:
        if _staged_bytes(staging_root) <= limits.max_extracted_bytes:
            return None
        return (
            f"the staged clone expands past the extracted-size ceiling of "
            f"{limits.max_extracted_bytes} bytes"
        )

    return _probe


def _staged_bytes(staging_root: Path) -> int:
    """Return how many bytes the fetch has written under `staging_root` so far.

    Entries that vanish mid-walk are skipped rather than raised on: git rewrites
    and unlinks temporary objects constantly, and a probe that failed on that
    race would abort healthy fetches.
    """
    total = 0
    for directory, _, filenames in os.walk(staging_root):
        for filename in filenames:
            try:
                total += os.lstat(os.path.join(directory, filename)).st_size
            except OSError:
                continue
    return total


def _check_staged_size(origin: GitOrigin, pack_name: str, within_ceiling: AbortProbe) -> None:
    """Refuse once the staged clone has passed the byte ceiling.

    The in-flight probe samples on an interval, so a fetch that races past the
    ceiling between two samples would otherwise be returned. This is the check
    that makes the ceiling a property of the result rather than of the sampling.

    Raises:
        PackFetchError: If the staged tree exceeds the extracted-size ceiling.
    """
    breach = within_ceiling()
    if breach is not None:
        raise _staged_ceiling_error(origin, pack_name, breach)


def _staged_ceiling_error(origin: GitOrigin, pack_name: str, breach: str) -> PackFetchError:
    """Return the one failure a staged-clone ceiling breach produces.

    The same breach can surface two ways — sampled by the sandbox while git runs,
    or observed by the check that brackets each command — and which one wins is a
    question of how long the clone happened to take. An operator reading the
    failure should not be able to tell, so both paths are funnelled through this
    single message rather than each writing its own.
    """
    return PackFetchError(
        f"Pack '{pack_name}' from {origin.describe()} exceeds its fetch ceiling: "
        f"{breach}. The staged clone was discarded and the workspace is unchanged."
    )


def _fetch_policy(
    origin: GitOrigin,
    staging_root: Path,
    sandbox_limits: SandboxLimits,
    remaining_seconds: float | None = None,
) -> SandboxPolicy:
    """Return the deny-by-default confinement a git fetch runs under.

    Pulling third-party content onto the host is exactly the untrusted case the
    platform confines by default. A git origin runs an external program, so it
    crosses the same boundary extension code crosses instead of spawning a
    second dispatch path. The operator's configured CPU and memory
    limits are threaded through, so a host that limits extensions limits a pack
    fetch with them.

    The wall clock is narrowed to what is left of the pack-fetch deadline where
    that is the tighter of the two. `remaining_seconds` is what the *whole
    fetch* has left, not what this command may have: a fetch dispatches more
    than one command, and the deadline is a property of one pack fetch — the
    same budget an artifact origin gets — so each command inherits the remainder
    rather than a fresh copy. Omitting it yields a policy budgeted for a fetch
    that has not started. (An artifact origin runs no program at all — it is
    streamed by this module, and its equivalent ceilings are the explicit ones
    in `PackFetchLimits`.)

    The fetch can write only into the staging directory, sees no workspace, and
    inherits none of the engine's environment. Network reach is granted because
    a remote origin is unreachable without it. No host path is readable: a local
    repository is not a shippable origin, so the read grant exists only for the
    test seam that deliberately widens `_GIT_URL_SCHEMES`.
    """
    if remaining_seconds is None:
        remaining_seconds = float(load_pack_fetch_limits().deadline_seconds)
    limits = sandbox_limits.within_wall_clock(max(_MINIMUM_DISPATCH_SECONDS, remaining_seconds))
    local_repository = _local_repository_path(origin.repository)
    home_dir = staging_root / "home"
    home_dir.mkdir(parents=True, exist_ok=True)
    return SandboxPolicy.for_execution(
        staging_root,
        home_dir=home_dir,
        readable_paths=(local_repository,) if local_repository is not None else (),
        network=True,
        limits=limits,
    )


def _local_repository_path(repository: str) -> Path | None:
    """Return the filesystem path a git origin names, or None if it names no allowed one.

    A local repository is only ever reachable through the test seam that widens
    `_GIT_URL_SCHEMES`; under the shipped allowlist neither a `file://` URL nor a
    bare path is an allowed transport, so this returns None and the fetch sandbox
    is granted no host path at all.
    """
    parsed = urlparse(repository)
    scheme = parsed.scheme.lower()
    if scheme not in _GIT_URL_SCHEMES:
        return None
    if scheme == "file":
        return Path(url2pathname(parsed.path))
    if scheme:
        return None
    candidate = Path(repository)
    return candidate if candidate.exists() else None


def _run_git(
    command: list[str],
    policy: SandboxPolicy,
    enforced: bool,
    pack_name: str,
    origin: GitOrigin,
    abort_probe: AbortProbe | None = None,
) -> None:
    """Run one git command through the sandbox boundary, failing closed.

    `abort_probe` is what turns the byte ceiling into an in-flight one: the
    sandbox samples it while git runs and kills the process group on a breach,
    the same way it does when the wall clock expires. A breach the sandbox
    reports is re-raised in the shape the post-command check uses, so one ceiling
    breach produces one operator-facing message whichever path observed it.
    """
    try:
        completed = run_extension(command, policy, enforced=enforced, abort_probe=abort_probe)
    except SandboxError as exc:
        if isinstance(exc, SandboxLimitExceeded) and exc.limit == _ABORT_LIMIT_NAME:
            raise _staged_ceiling_error(origin, pack_name, str(exc)) from exc
        raise PackFetchError(
            f"Pack '{pack_name}' could not be fetched from origin {origin.describe()}: "
            f"{exc}. Already-installed packs are unchanged."
        ) from exc

    if completed.returncode != 0:
        detail = (completed.stderr or completed.stdout).strip().splitlines()
        reason = detail[-1] if detail else f"git exited {completed.returncode}"
        raise PackFetchError(
            f"Pack '{pack_name}' could not be fetched from origin {origin.describe()}: "
            f"{reason}. Already-installed packs are unchanged."
        )


def _resolve_pack_root(fetched_dir: Path, pack_name: str, origin: PackOrigin) -> Path:
    """Return the directory inside a fetched tree that holds the pack manifest.

    An author may publish the pack files at the root of the archive or repository,
    or wrap them in a single top-level directory (which is what `tar czf` over a
    pack directory produces). Both are accepted; anything else is ambiguous and
    refused rather than guessed at.
    """
    located = locate_pack_directory(fetched_dir)
    if located is not None:
        return located

    raise PackFetchError(
        f"Pack '{pack_name}' fetched from {origin.describe()} contains no "
        f"{MANIFEST_FILENAME}: expected it at the root of the pack, or inside a single "
        "top-level directory."
    )


def declared_pack_statement(declared) -> bytes:
    """Build the statement a pack declaration's signature must verify against.

    Shared by every caller that verifies a single declaration (install,
    `pack-vendor-update`), so the origin-location convention -- the artifact
    URL or the git repository, never the artifact digest or commit ref -- is
    expressed once.
    """
    origin = declared.origin
    origin_location = origin.url if isinstance(origin, ArtifactOrigin) else origin.repository
    return publisher_signing.pack_statement(
        declared.signature.publisher, declared.name, origin_location, origin.identity()
    )


def verify_declared_packs(
    declared_packs: Iterable, policy: "publisher_signing.TrustPolicy"
) -> dict[str, "publisher_signing.VerificationOutcome"]:
    """Verify every origin-bearing declaration's publisher signature (or its absence).

    Runs before any network access: the signature covers the declaration, not
    the fetched bytes, so refusal never depends on reaching the origin.

    Args:
        declared_packs: Declared packs (`DeclaredPack`) to verify. Entries with
            no origin are bundled packs and are skipped.
        policy: The consuming workspace's trust policy.

    Returns:
        Mapping of pack name to its verification outcome, for origin-bearing
        packs only.

    Raises:
        publisher_signing.PublisherVerificationError: If a declaration is
            refused (untrusted publisher, invalid signature, or missing one
            under a workspace that requires signatures).
    """
    outcomes: dict[str, "publisher_signing.VerificationOutcome"] = {}
    for declared in declared_packs:
        if declared.origin is None:
            continue
        outcomes[declared.name] = publisher_signing.verify(
            "pack",
            declared.name,
            declared.signature,
            lambda declared=declared: declared_pack_statement(declared),
            policy,
        )
    return outcomes


def fetch_declared_packs(
    declared_packs: Iterable,
    staging_root: Path,
    *,
    trust_policy: "publisher_signing.TrustPolicy | None" = None,
) -> dict[str, Path]:
    """Fetch every origin-bearing pack in `declared_packs` before anything is installed.

    Fetching the whole set up front is what makes an unreachable origin harmless:
    the install path only starts writing once every declared origin has been
    reached and verified, so a failure here leaves the workspace exactly as it was.

    When `trust_policy` is given, every declaration's publisher signature (or
    its absence) is verified *before* any origin is fetched -- a refusal here
    never causes a download, a cache read, or an unpack.

    Args:
        declared_packs: Declared packs (`DeclaredPack`) to resolve. Entries with
            no origin are bundled packs and are skipped.
        staging_root: Caller-owned temporary directory to stage fetches into.
        trust_policy: The consuming workspace's trust policy. Omitted only by
            callers that have already verified the declarations themselves
            (there are none in production code today; every caller passes it).

    Returns:
        Mapping of pack name to the fetched source directory, for origin-bearing
        packs only.

    Raises:
        PackFetchError: If any declared origin cannot be reached or verified,
            or if its publisher signature was refused.
    """
    declared_packs = list(declared_packs)
    if trust_policy is not None:
        try:
            verify_declared_packs(declared_packs, trust_policy)
        except publisher_signing.PublisherVerificationError as exc:
            raise PackFetchError(exc.message) from exc

    fetched: dict[str, Path] = {}
    for declared in declared_packs:
        if declared.origin is None:
            continue
        fetched[declared.name] = fetch_pack(
            declared.origin, declared.name, staging_root / declared.name
        )
    return fetched
