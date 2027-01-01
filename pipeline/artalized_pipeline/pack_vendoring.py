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

"""Vendoring: turning a fetched pack into a workspace-authored one.

A fetched pack lives under `.artalized/packs-fetched/<pack>/` and is wiped and
re-copied on every `install-packs` run (`pack_resolution.py`). A local fix to
one of its files therefore does not survive the next install, and its edited
bytes stop matching the digest `pack_installs.py` pinned, so the fix can
neither persist nor be reviewed and sent to the pack's origin.

Vendoring is the single explicit action that ends that: it moves a fetched
pack's files into the workspace's authored namespace
(`.artalized/packs/<pack>/`, see `pack_resolution.py`), where no install,
deploy or prune ever writes or deletes, and drops the pack's entry from
`pack_installs.py` -- the origin pin that fetched-pack identity is built on.
From that point the pack is the workspace's own file, exactly like a
hand-authored one, and stays that way through every future install.

Naming note: "vendor" already names an unrelated concept in this codebase --
the platform's own pack source vendored into the `artalized-packs` build
(`platform_root.py`, `pack_sources.py` docstrings). This module's vendoring is
a distinct, workspace-level mechanism: a workspace taking ownership of a
fetched pack, not the platform bundling its own pack tree into a
distribution. The two are unrelated and never share a code path.

**The pristine base.** `pack_installs.py` records which bytes a fetched pack
was installed from (a `sha256:<digest>` or `git:<commit>` identity) but not
the bytes themselves, and the fetched-pack directory those bytes lived in is
gone the moment vendoring moves it. Recovering a vendored pack's divergence as
a diff (AC-002), and reconciling a later origin update against local edits
(AC-003), both need the *bytes* vendoring forked from, not only their
identity. This module keeps exactly that: one pristine snapshot per vendored
pack under `.artalized/packs-vendored-pristine/<pack>/`, taken at the moment
of vendoring and advanced only when a reconcile explicitly folds in a newer
origin fetch (`reconcile_vendored_pack`). This is not a second index for the
concern `pack_installs.py` already owns (which bytes were pinned) -- it is the
one copy of retained bytes nothing else in the workspace keeps once the
fetched directory is gone, which is what TRD "Single Source of Truth per
Concern" is about avoiding duplication of: an *authoritative record*, not a
byte-for-byte archive with no record duplicated by it.
"""

import difflib
import json
import shutil
import tempfile
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

from .config_root import config_root
from .engine_config import load_sandbox_settings
from .generated_pack_refusal import generated_pack_refusal
from .pack_installs import read_pack_installs, write_pack_installs
from .pack_resolution import (
    authored_pack_root,
    fetched_pack_root,
    refuse_stale_pack_namespace,
)
from .pack_sources import PackOrigin, fetch_pack
from .sandbox import SandboxError, SandboxPolicy, run_extension

__all__ = [
    "VENDORED_INDEX_FILENAME",
    "PackVendoringError",
    "ReconcileOutcome",
    "VendoredPackRecord",
    "diff_vendored_pack",
    "is_vendored_pack",
    "pristine_pack_root",
    "read_vendored_packs",
    "reconcile_vendored_pack",
    "vendor_pack",
    "vendored_index_path",
    "write_vendored_packs",
]

# The pristine-snapshot namespace inside a workspace, as path segments. Fixed,
# like the fetched namespace: nothing about where retained bytes live is a
# per-workspace decision.
PRISTINE_STORE_NAMESPACE_SEGMENTS = ("packs-vendored-pristine",)

# Name of the vendored-pack index inside the workspace's `.artalized/`
# directory, alongside `pack-installs.json`.
VENDORED_INDEX_FILENAME = "pack-vendored.json"

# Schema version stamped into the index, mirroring `pack_installs.py`'s own
# versioning: a reader that does not recognise the version refuses to
# interpret the document rather than guessing at its shape.
VENDORED_INDEX_VERSION = 1

# `git merge-file`'s exit code for "merged cleanly, no conflicts".
_MERGE_FILE_CLEAN = 0
_MERGE_FILE_TIMEOUT_SECONDS = 3600


class PackVendoringError(Exception):
    """Raised when a vendoring, diff, or reconcile precondition is not met."""


class VendoredPackIndexError(PackVendoringError):
    """Raised when the vendored-pack index exists but cannot be interpreted.

    Mirrors `PackInstallIndexError`: an absent index is the ordinary state of
    a workspace with no vendored packs, but a present, unreadable one is
    refused rather than silently treated as empty, since a degraded read would
    be persisted by the next vendor/reconcile and would erase every other
    pack's recorded pristine base.
    """


@dataclass(frozen=True)
class VendoredPackRecord:
    """What the index remembers about one vendored pack.

    Args:
        source: The identity (`sha256:<digest>` / `git:<commit>` / `"unknown"`)
            of the bytes the pristine snapshot holds. `"unknown"` only when the
            pack was vendored from a fetched copy `pack_installs.py` held no
            record for (a workspace installed before revisions were tracked).
        vendored_at: ISO 8601 timestamp of the original vendoring action.
        reconciled_at: ISO 8601 timestamp of the most recent successful
            reconcile that advanced the pristine base, or None if the pack has
            never been reconciled since it was vendored.
    """

    source: str
    vendored_at: str
    reconciled_at: str | None = None


@dataclass(frozen=True)
class ReconcileOutcome:
    """What one `reconcile_vendored_pack` call did to the authored pack tree.

    Every relative path in the pack that changed is filed into exactly one
    list. `conflicts` entries are also reflected inline in the authored file,
    marked with the same `<<<<<<<`/`=======`/`>>>>>>>` convention `git merge`
    uses, so `conflicts` is a report to act on, not the whole story of what is
    now on disk.
    """

    updated: tuple[str, ...] = ()
    added: tuple[str, ...] = ()
    deleted: tuple[str, ...] = ()
    conflicts: tuple[str, ...] = ()


def _now() -> str:
    return datetime.now(UTC).isoformat()


def vendored_index_path(workspace_root: Path) -> Path:
    """Return the path of the vendored-pack index inside a workspace."""
    return config_root(workspace_root) / VENDORED_INDEX_FILENAME


def pristine_store_root(workspace_root: Path) -> Path:
    """Return the workspace's pristine-snapshot store directory (may not exist)."""
    return config_root(workspace_root).joinpath(*PRISTINE_STORE_NAMESPACE_SEGMENTS)


def pristine_pack_root(workspace_root: Path, pack_name: str) -> Path:
    """Return the pristine snapshot directory for one pack (may not exist)."""
    return pristine_store_root(workspace_root) / pack_name


def read_vendored_packs(workspace_root: Path) -> dict[str, VendoredPackRecord]:
    """Return the recorded vendoring state of every vendored pack in a workspace.

    Returns:
        Mapping of pack name to its record. Empty when the index does not exist.

    Raises:
        VendoredPackIndexError: If the index exists but is unreadable, is not
            a JSON object, carries an unrecognised schema version, or holds an
            entry that is not a well-formed record.
    """
    index_path = vendored_index_path(workspace_root)
    if not index_path.exists():
        return {}
    try:
        with index_path.open() as f:
            document = json.load(f)
    except (OSError, json.JSONDecodeError) as exc:
        raise VendoredPackIndexError(
            f"The vendored-pack index at {index_path} cannot be read: {exc}. "
            "Repair the file to keep every pack's recorded pristine base."
        ) from exc
    if not isinstance(document, dict):
        raise VendoredPackIndexError(
            f"The vendored-pack index at {index_path} is not a JSON object."
        )
    if document.get("version") != VENDORED_INDEX_VERSION:
        raise VendoredPackIndexError(
            f"The vendored-pack index at {index_path} declares schema version "
            f"{document.get('version')!r}; this Artalized understands version "
            f"{VENDORED_INDEX_VERSION}."
        )
    packs = document.get("packs")
    if not isinstance(packs, dict):
        raise VendoredPackIndexError(
            f"The vendored-pack index at {index_path} has no 'packs' object."
        )
    records: dict[str, VendoredPackRecord] = {}
    for name, entry in packs.items():
        if not isinstance(entry, dict):
            raise VendoredPackIndexError(
                f"The vendored-pack index at {index_path} holds a malformed "
                f"entry ({name!r}: {entry!r})."
            )
        source = entry.get("source")
        vendored_at = entry.get("vendored_at")
        reconciled_at = entry.get("reconciled_at")
        if (
            not isinstance(name, str)
            or not isinstance(source, str)
            or not isinstance(vendored_at, str)
            or (reconciled_at is not None and not isinstance(reconciled_at, str))
        ):
            raise VendoredPackIndexError(
                f"The vendored-pack index at {index_path} holds a malformed "
                f"entry ({name!r}: {entry!r})."
            )
        records[name] = VendoredPackRecord(
            source=source, vendored_at=vendored_at, reconciled_at=reconciled_at
        )
    return records


def write_vendored_packs(workspace_root: Path, records: dict[str, VendoredPackRecord]) -> None:
    """Persist the recorded vendoring state of every vendored pack.

    A record whose authored pack namespace no longer exists is dropped rather
    than written, mirroring `pack_installs.write_pack_installs`'s self-healing
    behaviour: a pack the operator deleted by hand stops claiming a pristine
    base the workspace no longer holds.

    Names are written in sorted order so an unrelated write produces a
    byte-identical file when nothing actually changed, keeping the index
    reviewable as a diff.
    """
    index_path = vendored_index_path(workspace_root)
    index_path.parent.mkdir(parents=True, exist_ok=True)
    packs: dict[str, dict[str, str]] = {}
    for name in sorted(records):
        if not authored_pack_root(workspace_root, name).is_dir():
            continue
        record = records[name]
        entry: dict[str, str] = {
            "source": record.source,
            "vendored_at": record.vendored_at,
        }
        if record.reconciled_at is not None:
            entry["reconciled_at"] = record.reconciled_at
        packs[name] = entry
    document = {"version": VENDORED_INDEX_VERSION, "packs": packs}
    with index_path.open("w") as f:
        json.dump(document, f, indent=2)


def is_vendored_pack(workspace_root: Path, pack_name: str) -> bool:
    """Whether *pack_name* is a vendored pack: authored, with a pristine base."""
    try:
        return pack_name in read_vendored_packs(workspace_root)
    except VendoredPackIndexError:
        # A degraded index answers no vendored packs are known rather than
        # raising through every caller of this predicate; the mutating calls
        # (vendor/reconcile) surface the same error directly instead, since
        # they are the ones that would otherwise persist a guess.
        return False


def vendor_pack(workspace_root: Path, pack_name: str) -> VendoredPackRecord:
    """Convert a fetched pack into a workspace-authored one, in one action (AC-001).

    Snapshots the fetched pack's current bytes as the pristine fork point,
    moves the pack from `.artalized/packs-fetched/<pack_name>/` into
    `.artalized/packs/<pack_name>/`, and drops the pack's entry from
    `pack_installs.json` -- the origin pin fetched-pack identity is built on.
    From that point the pack resolves as an authored pack and no install,
    deploy or prune touches it again.

    Args:
        workspace_root: Root of the target workspace.
        pack_name: Name of the fetched pack to vendor.

    Returns:
        The vendored record just written.

    Raises:
        PackVendoringError: If the pack is generated by an extension, is not
            currently a fetched pack (not installed, or already
            authored/vendored), or the workspace holds a retired pack layout.
        VendoredPackIndexError: If the vendored-pack index exists but cannot
            be read.
    """
    generated_refusal = generated_pack_refusal(workspace_root, pack_name, f"vendor '{pack_name}'")
    if generated_refusal is not None:
        raise PackVendoringError(generated_refusal)
    refuse_stale_pack_namespace(workspace_root)

    fetched_root = fetched_pack_root(workspace_root, pack_name)
    authored_root = authored_pack_root(workspace_root, pack_name)

    if authored_root.is_dir():
        raise PackVendoringError(
            f"Cannot vendor pack '{pack_name}': {authored_root} already exists. "
            "A pack is either hand-authored or already vendored; vendoring a "
            "pack a second time is refused rather than overwriting whatever "
            "the authored copy currently holds."
        )
    if not fetched_root.is_dir():
        raise PackVendoringError(
            f"Cannot vendor pack '{pack_name}': no fetched pack at {fetched_root}. "
            "Vendoring converts an installed third-party pack into a "
            "workspace-authored one; install it first with "
            f"'artalized-engine install-packs {workspace_root} --packs {pack_name}'."
        )

    installs = read_pack_installs(workspace_root)
    record = installs.get(pack_name)
    source_identity = record.source if record is not None else "unknown"

    pristine_root = pristine_pack_root(workspace_root, pack_name)
    if pristine_root.exists():
        shutil.rmtree(pristine_root)
    pristine_root.parent.mkdir(parents=True, exist_ok=True)
    shutil.copytree(fetched_root, pristine_root)

    authored_root.parent.mkdir(parents=True, exist_ok=True)
    shutil.move(str(fetched_root), str(authored_root))

    if pack_name in installs:
        del installs[pack_name]
        write_pack_installs(workspace_root, installs)

    vendored = read_vendored_packs(workspace_root)
    vendored_record = VendoredPackRecord(source=source_identity, vendored_at=_now())
    vendored[pack_name] = vendored_record
    write_vendored_packs(workspace_root, vendored)

    return vendored_record


def _read_bytes(path: Path) -> bytes | None:
    try:
        return path.read_bytes()
    except OSError:
        return None


def _is_binary(data: bytes) -> bool:
    """Whether *data* is treated as binary for diff/merge purposes.

    Mirrors the common "contains a NUL byte" heuristic (the same one `git`
    itself uses by default): text pack sources -- scripts, YAML, JSON,
    markdown -- never contain one, and it is cheap to check without a full
    decode attempt.
    """
    return b"\0" in data


def _relative_files(root: Path) -> set[str]:
    if not root.is_dir():
        return set()
    return {str(path.relative_to(root)) for path in root.rglob("*") if path.is_file()}


def diff_vendored_pack(workspace_root: Path, pack_name: str) -> str:
    """Return a unified diff of a vendored pack's divergence from its pristine base (AC-002).

    Compares the pristine snapshot against the pack's current authored bytes,
    file by file, over the union of both trees so an added or removed file
    shows up as a whole-file diff and not just a modification. Generated on
    demand from what is on disk -- there is nothing else to keep in sync.

    Args:
        workspace_root: Root of the target workspace.
        pack_name: Name of the vendored pack to diff.

    Returns:
        A unified diff (git-style `---`/`+++` headers); empty string if the
        authored copy has not diverged from its pristine base at all.

    Raises:
        PackVendoringError: If *pack_name* is not a vendored pack.
    """
    if not is_vendored_pack(workspace_root, pack_name):
        raise PackVendoringError(
            f"Cannot diff pack '{pack_name}': it is not a vendored pack. "
            "Only a pack vendored via vendor_pack carries a pristine base to "
            "diff against."
        )

    pristine_root = pristine_pack_root(workspace_root, pack_name)
    authored_root = authored_pack_root(workspace_root, pack_name)

    chunks: list[str] = []
    for relative in sorted(_relative_files(pristine_root) | _relative_files(authored_root)):
        pristine_bytes = _read_bytes(pristine_root / relative)
        authored_bytes = _read_bytes(authored_root / relative)
        if pristine_bytes == authored_bytes:
            continue

        pristine_label = f"pristine/{pack_name}/{relative}"
        authored_label = f"workspace/{pack_name}/{relative}"
        if pristine_bytes is None:
            pristine_label = "/dev/null"
        if authored_bytes is None:
            authored_label = "/dev/null"

        if (pristine_bytes is not None and _is_binary(pristine_bytes)) or (
            authored_bytes is not None and _is_binary(authored_bytes)
        ):
            chunks.append(f"Binary files {pristine_label} and {authored_label} differ\n")
            continue

        pristine_lines = (
            pristine_bytes.decode("utf-8", errors="replace").splitlines(keepends=True)
            if pristine_bytes is not None
            else []
        )
        authored_lines = (
            authored_bytes.decode("utf-8", errors="replace").splitlines(keepends=True)
            if authored_bytes is not None
            else []
        )
        diff_lines = list(
            difflib.unified_diff(
                pristine_lines,
                authored_lines,
                fromfile=pristine_label,
                tofile=authored_label,
            )
        )
        chunks.append("".join(diff_lines))

    return "".join(chunks)


def _merge_file_three_way(ours: bytes, base: bytes, theirs: bytes) -> tuple[bytes, bool]:
    """Three-way merge one file's content via `git merge-file`.

    Dispatched through the sandbox boundary (`sandbox.py`) rather than a bare
    `subprocess.run`, the same way every other process this package spawns is
    -- `pack_sources.py`'s git-origin fetch included -- so `git` never runs
    outside the one confinement path the engine enforces
    (`tests/test_runner_sandbox.py::TestNoDirectSpawnPathRemains`). The
    CPU, memory and network settings are the operator's ordinary sandbox
    configuration, and the merge keeps a time limit of its own because it is
    not a pipeline step; this merge touches nothing but three files this call wrote
    into its own staging directory and needs no network reach at all.

    Returns the merged content (with conflict markers when a real conflict
    exists) and whether a conflict occurred.
    """
    with tempfile.TemporaryDirectory(prefix="artalized-pack-merge-") as staging:
        staging_dir = Path(staging)
        ours_path = staging_dir / "ours"
        base_path = staging_dir / "base"
        theirs_path = staging_dir / "theirs"
        ours_path.write_bytes(ours)
        base_path.write_bytes(base)
        theirs_path.write_bytes(theirs)

        settings = load_sandbox_settings()
        home_dir = staging_dir / "home"
        home_dir.mkdir()
        policy = SandboxPolicy.for_execution(
            staging_dir,
            home_dir=home_dir,
            network=False,
            limits=settings.limits.within_wall_clock(_MERGE_FILE_TIMEOUT_SECONDS),
        )
        try:
            completed = run_extension(
                [
                    "git",
                    "merge-file",
                    "--stdout",
                    "-L",
                    "workspace",
                    "-L",
                    "pristine",
                    "-L",
                    "origin",
                    str(ours_path),
                    str(base_path),
                    str(theirs_path),
                ],
                policy,
                enforced=settings.enforced,
            )
        except SandboxError as exc:
            raise PackVendoringError(f"Reconcile could not run 'git merge-file': {exc}") from exc
        conflicted = completed.returncode != _MERGE_FILE_CLEAN
        return completed.stdout.encode("utf-8"), conflicted


def reconcile_vendored_pack(
    workspace_root: Path,
    pack_name: str,
    origin: PackOrigin,
    staging_root: Path,
) -> ReconcileOutcome:
    """Update a vendored pack from a refreshed origin fetch (AC-003).

    Fetches *origin* fresh ("theirs"), then three-way merges every file across
    the pristine base ("base"), the current authored bytes ("ours"), and the
    fresh fetch ("theirs") using `git merge-file` -- the same algorithm and
    conflict-marker convention `git merge` itself uses. A clean merge is
    written into the authored pack in place; a real conflict is written in
    place too, with `<<<<<<<`/`=======`/`>>>>>>>` markers, for the operator to
    resolve textually -- this never silently discards either side.

    On completion the pristine base is advanced to the freshly fetched bytes
    and the vendored record's `source`/`reconciled_at` are updated, the same
    way `git merge` moves a branch's base forward once a merge is performed;
    a caller that wants to inspect the previous base first should diff before
    reconciling.

    Args:
        workspace_root: Root of the target workspace.
        pack_name: Name of the vendored pack to reconcile.
        origin: The origin to fetch the refreshed bytes from.
        staging_root: Caller-owned temporary directory to stage the fetch into.

    Returns:
        Which files were updated, added, deleted, or left with conflict
        markers.

    Raises:
        PackVendoringError: If *pack_name* is not a vendored pack.
        PackFetchError: If *origin* cannot be reached or verified.
    """
    if not is_vendored_pack(workspace_root, pack_name):
        raise PackVendoringError(f"Cannot reconcile pack '{pack_name}': it is not a vendored pack.")

    theirs_root = fetch_pack(origin, pack_name, staging_root)
    base_root = pristine_pack_root(workspace_root, pack_name)
    ours_root = authored_pack_root(workspace_root, pack_name)

    updated: list[str] = []
    added: list[str] = []
    deleted: list[str] = []
    conflicts: list[str] = []

    all_relative = (
        _relative_files(base_root) | _relative_files(ours_root) | _relative_files(theirs_root)
    )
    for relative in sorted(all_relative):
        base_bytes = _read_bytes(base_root / relative)
        ours_bytes = _read_bytes(ours_root / relative)
        theirs_bytes = _read_bytes(theirs_root / relative)
        dest = ours_root / relative

        if base_bytes is not None and ours_bytes is not None and theirs_bytes is not None:
            if ours_bytes == theirs_bytes:
                continue
            if _is_binary(base_bytes) or _is_binary(ours_bytes) or _is_binary(theirs_bytes):
                # `git merge-file` operates on text; a binary three-way change
                # is reported as a conflict rather than guessed at -- the
                # workspace copy is left exactly as the operator wrote it.
                conflicts.append(relative)
                continue
            merged, conflicted = _merge_file_three_way(ours_bytes, base_bytes, theirs_bytes)
            dest.parent.mkdir(parents=True, exist_ok=True)
            dest.write_bytes(merged)
            (conflicts if conflicted else updated).append(relative)
            continue

        if base_bytes is not None and ours_bytes is not None and theirs_bytes is None:
            # Upstream deleted the file.
            if ours_bytes == base_bytes:
                dest.unlink(missing_ok=True)
                deleted.append(relative)
            else:
                # Local edits survive; upstream's deletion is reported, not applied.
                conflicts.append(relative)
            continue

        if base_bytes is not None and ours_bytes is None and theirs_bytes is not None:
            # Local deletion; upstream still changed the file.
            if theirs_bytes != base_bytes:
                conflicts.append(relative)
            # else: both agree the file is gone. Nothing to do.
            continue

        if base_bytes is None and ours_bytes is not None and theirs_bytes is not None:
            # Both sides independently added a file of the same name.
            if ours_bytes == theirs_bytes:
                continue
            conflicts.append(relative)
            continue

        if base_bytes is None and ours_bytes is None and theirs_bytes is not None:
            # Upstream-only addition.
            dest.parent.mkdir(parents=True, exist_ok=True)
            dest.write_bytes(theirs_bytes)
            added.append(relative)
            continue

        # base_bytes is None and theirs_bytes is None: a workspace-only file
        # (added locally since vendoring, or already resolved from a prior
        # reconcile) with nothing upstream to reconcile against. Left as is.

    if base_root.exists():
        shutil.rmtree(base_root)
    base_root.parent.mkdir(parents=True, exist_ok=True)
    shutil.copytree(theirs_root, base_root)

    vendored = read_vendored_packs(workspace_root)
    previous = vendored[pack_name]
    vendored[pack_name] = VendoredPackRecord(
        source=origin.identity(),
        vendored_at=previous.vendored_at,
        reconciled_at=_now(),
    )
    write_vendored_packs(workspace_root, vendored)

    return ReconcileOutcome(
        updated=tuple(updated),
        added=tuple(added),
        deleted=tuple(deleted),
        conflicts=tuple(conflicts),
    )
