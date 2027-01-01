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

"""The content key of a generated pack: digest set, key, remembered key and request scope.

The key names the directory a generated pack is published under. It is a digest over the
declared inputs, the resolved settings, the generating extension's own files and the
authoring module version; absolute paths never enter it.

Computing it reads every file of the digest set, which a listing of many registrations
would repeat for each one. So this module also owns the two ways of not repeating that
work: :func:`generation_key_scope`, which resolves a pack's key once inside its body, and
a process-wide memo behind a size and modification-time fingerprint, served only by
:func:`remembered_generation_key`. Starting a run never trusts the memo.

A host that watches the files the key reads (see `generation_key_watch`) lets the memo skip
the fingerprint check too, for as long as its watch of that entry is healthy and nothing
relevant changed.
"""

from __future__ import annotations

import hashlib
import os
import subprocess
import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from pathlib import Path

from .authoring import AUTHORING_VERSION
from .generation_key_watch import KEY_INVALIDATION, KeyWatchPlan, WatchRoot
from .host_git import host_git_environment
from .pack_generator import GeneratorOwner, generator_setting
from .pack_resolution import GENERATED_RUN_MARKER_DIRECTORY

_KEY_HEX_LENGTH = 32
_GLOB_CHARACTERS = frozenset("*?[")
_UNSET_MARKER = "unset"
_MISSING_MARKER = "missing"
_EXCLUDED_DIRECTORY_NAMES = frozenset({"__pycache__", GENERATED_RUN_MARKER_DIRECTORY})
_EXCLUDED_SUFFIXES = (".pyc",)
_VERSION_CONTROL_ENTRY = ".git"
_GIT_LISTING_TIMEOUT_SECONDS = 60
_INPUT_KIND = "input"
_GENERATOR_KIND = "generator"
# A watched memo entry is checked against the files again after this long, so a change the
# watcher missed without noticing can outlive the watch for no longer than this.
_WATCHED_REVALIDATION_SECONDS = 300.0


def _file_digest(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _file_status(path: Path) -> tuple[int, int] | None:
    """Return `(size, modification time in ns)` of *path*, or None when it is gone."""
    try:
        status = os.stat(path)
    except OSError:
        return None
    return (status.st_size, status.st_mtime_ns)


def _holds_version_control_entry(directory: str) -> bool:
    return os.path.lexists(os.path.join(directory, _VERSION_CONTROL_ENTRY))


def _is_excluded_file_name(file_name: str) -> bool:
    return file_name == _VERSION_CONTROL_ENTRY or file_name.endswith(_EXCLUDED_SUFFIXES)


def _is_walked_directory(parent: str, name: str) -> bool:
    """Whether the walk descends into *name*: not a cache, version-control data or a nested checkout."""
    return (
        name not in _EXCLUDED_DIRECTORY_NAMES
        and name != _VERSION_CONTROL_ENTRY
        and not _holds_version_control_entry(os.path.join(parent, name))
    )


def _files_under(directory: Path) -> Iterator[Path]:
    """Yield every regular file under *directory* that belongs to its own content.

    Bytecode caches, `.git` entries at any depth and every directory below the root that
    holds a `.git` entry of its own (a worktree, a submodule, a nested clone) are skipped.
    """
    for current, directory_names, file_names in os.walk(directory):
        directory_names[:] = sorted(
            name for name in directory_names if _is_walked_directory(current, name)
        )
        for file_name in sorted(file_names):
            if not _is_excluded_file_name(file_name):
                yield Path(current) / file_name


def _git_listed_paths(directory: Path) -> list[str] | None:
    """Return what `git ls-files --cached --others --exclude-standard` lists under *directory*.

    None when *directory* is not in a git work tree, `git` is unavailable or fails, or the
    listing is empty (a directory the enclosing repository ignores lists nothing).
    """
    try:
        completed = subprocess.run(
            ["git", "ls-files", "--cached", "--others", "--exclude-standard", "-z"],
            cwd=directory,
            capture_output=True,
            check=False,
            timeout=_GIT_LISTING_TIMEOUT_SECONDS,
            env=host_git_environment(directory),
        )
    except (OSError, subprocess.SubprocessError):
        return None
    if completed.returncode != 0:
        return None
    entries = [
        entry for entry in completed.stdout.decode("utf-8", "surrogateescape").split("\0") if entry
    ]
    return entries or None


def _is_inside_nested_checkout(root: Path, entry: str, known: dict[str, bool]) -> bool:
    """Whether a directory between *root* and the listed *entry* holds a `.git` entry.

    git lists the files of a worktree it cannot open as a repository, so the listing
    alone does not name the nested checkouts; *known* remembers each directory's answer.
    """
    directory = entry.rpartition("/")[0]
    if not directory:
        return False
    if directory not in known:
        known[directory] = _holds_version_control_entry(str(root / directory)) or (
            _is_inside_nested_checkout(root, directory, known)
        )
    return known[directory]


def _is_generator_entry(root: Path, entry: str, known: dict[str, bool]) -> bool:
    """Whether a git-listed *entry* is a regular file of the generator's own content."""
    parts = entry.split("/")
    excluded = (
        entry.endswith("/")
        or _VERSION_CONTROL_ENTRY in parts
        or bool(_EXCLUDED_DIRECTORY_NAMES.intersection(parts[:-1]))
        or _is_excluded_file_name(parts[-1])
    )
    return (
        not excluded
        and not _is_inside_nested_checkout(root, entry, known)
        and os.path.isfile(os.path.join(root, entry))
    )


def _path_order(entry: str) -> list[str]:
    """Order listed entries as their `Path`s under one root sort, without building them."""
    return entry.split("/")


def _generator_files(pack_root: Path) -> list[Path]:
    """Return the generator files the key covers, sorted.

    Within a git work tree the files `git ls-files --cached --others --exclude-standard`
    lists, so an ignored file (`.pytest_cache/`, `.venv/`) leaves the key and an
    uncommitted new file still changes it; otherwise every file of the walk.
    """
    listed = _git_listed_paths(pack_root)
    if listed is None:
        return list(_files_under(pack_root))
    known: dict[str, bool] = {}
    selected = [entry for entry in listed if _is_generator_entry(pack_root, entry, known)]
    return [pack_root / entry for entry in sorted(selected, key=_path_order)]


def _expand_input(workspace_root: Path, declared: str) -> list[Path]:
    """Return the files a declared input path or glob names, directories expanded."""
    if _GLOB_CHARACTERS.intersection(declared):
        matches = sorted(workspace_root.glob(declared))
    else:
        matches = [workspace_root / declared] if (workspace_root / declared).exists() else []
    files: list[Path] = []
    for match in matches:
        files.extend(_files_under(match) if match.is_dir() else [match])
    return [path for path in files if path.is_file()]


def declared_input_files(workspace_root: Path, owner: GeneratorOwner) -> list[Path]:
    """Return the distinct existing files the generator declares as inputs, sorted."""
    found: set[Path] = set()
    for declared in owner.declaration.input_paths:
        found.update(_expand_input(workspace_root, declared))
    return sorted(found)


@dataclass(frozen=True)
class DigestEntry:
    """One member of the digest set: a file whose content the key covers, or a missing input."""

    kind: str
    label: str
    path: Path | None


def _relative_label(root: Path, path: Path) -> str:
    """Return *path* relative to *root* with `/` separators; a string slice, as a pack walks thousands."""
    return str(path)[len(str(root)) + 1 :].replace(os.sep, "/")


def collect_digest_set(workspace_root: Path, owner: GeneratorOwner) -> list[DigestEntry]:
    """Return every file the key digests: declared inputs, then the generator's own files.

    A declared path that matches no file is an entry without a path, so it starts and stops
    existing as a change of the key.
    """
    entries: list[DigestEntry] = []
    for declared in owner.declaration.input_paths:
        files = _expand_input(workspace_root, declared)
        if not files:
            entries.append(DigestEntry(_INPUT_KIND, declared, None))
        entries.extend(
            DigestEntry(_INPUT_KIND, _relative_label(workspace_root, path), path) for path in files
        )
    entries.extend(
        DigestEntry(_GENERATOR_KIND, _relative_label(owner.pack_root, path), path)
        for path in _generator_files(owner.pack_root)
    )
    return entries


def _digest_record(entry: DigestEntry) -> str:
    digest = _MISSING_MARKER if entry.path is None else _file_digest(entry.path)
    return f"{entry.kind}\0{entry.label}\0{digest}"


def _setting_records(workspace_root: Path, owner: GeneratorOwner) -> list[str]:
    records: list[str] = []
    for name in owner.declaration.input_settings:
        value = generator_setting(workspace_root, owner, name)
        rendered = _UNSET_MARKER if value is None else f"value:{value}"
        records.append(f"setting\0{name}\0{rendered}")
    return records


def compute_generation_key(
    workspace_root: Path, owner: GeneratorOwner, digest_set: list[DigestEntry] | None = None
) -> str:
    """Return the content key of the pack *owner* generates for the workspace.

    The digest covers, as sorted records: the content of every declared input file (a
    declared path that does not exist contributes a `missing` record, so creating it
    changes the key), each declared setting's resolved value, the content of every file in
    the generating extension's pack directory, and the authoring module version. Paths
    enter only relative to their root. Version-control data, nested checkouts and, within
    a git work tree, files the ignore rules exclude are not part of the pack directory's
    content (see :func:`_generator_files`).

    *digest_set* is what :func:`collect_digest_set` returned a moment ago, passed by a
    caller that already walked it; it is collected here when absent.
    """
    entries = digest_set if digest_set is not None else collect_digest_set(workspace_root, owner)
    records = [
        *(_digest_record(entry) for entry in entries),
        *_setting_records(workspace_root, owner),
        f"authoring\0version\0{AUTHORING_VERSION}",
    ]
    digest = hashlib.sha256("\n".join(sorted(records)).encode("utf-8")).hexdigest()
    return digest[:_KEY_HEX_LENGTH]


@dataclass
class _KeyScope:
    """The keys one request or one start-up loop already resolved, per workspace and pack."""

    trust_memo: bool
    keys: dict[tuple[Path, str], str] = field(default_factory=dict)


@dataclass(frozen=True)
class _MemoEntry:
    """A remembered key and what vouches for it.

    *watch_epoch* is the epoch the host's watcher reported before the files were read, or
    None when no healthy watch covered the entry; *identity*, *settings* and *verified_at*
    (monotonic seconds) qualify a watched entry for :func:`_watched_key`.
    """

    fingerprint: tuple
    key: str
    reusable: bool
    watch_epoch: int | None = None
    identity: tuple = ()
    settings: tuple = ()
    verified_at: float = 0.0


_KEY_SCOPE: ContextVar[_KeyScope | None] = ContextVar("generation_key_scope", default=None)
# The remembered key per resolved workspace root and pack name, in process memory.
_KEY_MEMO: dict[tuple[Path, str], _MemoEntry] = {}
_KEY_LOCKS: dict[tuple[Path, str], threading.Lock] = {}
_KEY_LOCKS_GUARD = threading.Lock()


@contextmanager
def generation_key_scope(*, trust_memo: bool = True) -> Iterator[None]:
    """Resolve the key of one generated pack of one workspace at most once inside the body.

    A listing resolves every registration of a workspace and each resolution reaches the
    key more than once; inside the scope the first resolution's key serves the rest, so the
    digest set is checked once however many files of the pack are resolved. With
    *trust_memo* False that one resolution reads file contents instead of trusting the
    remembered key, for a caller that starts a run.
    """
    token = _KEY_SCOPE.set(_KeyScope(trust_memo=trust_memo))
    try:
        yield
    finally:
        _KEY_SCOPE.reset(token)


def _key_lock(cache_key: tuple[Path, str]) -> threading.Lock:
    with _KEY_LOCKS_GUARD:
        return _KEY_LOCKS.setdefault(cache_key, threading.Lock())


def _fingerprint(
    workspace_root: Path, owner: GeneratorOwner, entries: list[DigestEntry]
) -> tuple[tuple, int]:
    """Return the fingerprint of the digest set and the newest modification time in it.

    The fingerprint is each entry's kind, label, size and modification time, the declared
    settings' values and the authoring version: everything the key reads, except contents.
    """
    statuses = []
    newest = 0
    for entry in entries:
        status = None if entry.path is None else _file_status(entry.path)
        statuses.append((entry.kind, entry.label, status))
        if status is not None:
            newest = max(newest, status[1])
    fingerprint = (
        tuple(statuses),
        tuple(_setting_records(workspace_root, owner)),
        AUTHORING_VERSION,
    )
    return fingerprint, newest


def _watch_identity(owner: GeneratorOwner) -> tuple:
    """What a watched entry was built for: the generator checkout and the declared inputs."""
    return (str(owner.pack_root), owner.declaration.input_paths)


def _is_content_path(root: str, path: str) -> bool:
    """Whether *path*, below *root*, can belong to the content the key reads there.

    Applies the exclusions of :func:`_files_under` to a path instead of a walk: `.git` at any
    depth, bytecode caches and every directory below *root* that holds a `.git` entry of its
    own. A path that is *root* itself counts, as does a nested checkout's own directory, so
    an error here only invalidates too often.
    """
    if path == root:
        return True
    parts = path[len(root) + 1 :].split(os.sep)
    excluded = (
        _VERSION_CONTROL_ENTRY in parts
        or bool(_EXCLUDED_DIRECTORY_NAMES.intersection(parts))
        or _is_excluded_file_name(parts[-1])
    )
    return not excluded and not any(
        _holds_version_control_entry(os.path.join(root, *parts[:depth]))
        for depth in range(1, len(parts))
    )


def _is_below(root: str, path: str) -> bool:
    return path == root or path.startswith(root + os.sep)


def _static_prefix(workspace_root: Path, declared: str) -> Path:
    """The leading components of a declared input that hold no glob character."""
    fixed: list[str] = []
    for component in declared.split("/"):
        if _GLOB_CHARACTERS.intersection(component):
            break
        fixed.append(component)
    return Path(os.path.normpath(workspace_root.joinpath(*fixed)))


def _input_watch_root(workspace_root: Path, prefix: Path) -> WatchRoot:
    """The directory to watch for an input: itself when it is one, else the nearest directory above."""
    if prefix.is_dir():
        return WatchRoot(prefix, recursive=True)
    parent = prefix.parent
    while parent != workspace_root and not parent.is_dir():
        parent = parent.parent
    return WatchRoot(parent, recursive=False)


def _covers(outer: WatchRoot, inner: WatchRoot) -> bool:
    if inner.path == outer.path:
        return outer.recursive or not inner.recursive
    return outer.recursive and outer.path in inner.path.parents


def _minimal_roots(roots: list[WatchRoot]) -> tuple[WatchRoot, ...]:
    """Drop every root another root already covers, so no directory is watched twice."""
    kept: list[WatchRoot] = []
    for root in sorted(
        set(roots), key=lambda candidate: (len(candidate.path.parts), not candidate.recursive)
    ):
        if not any(_covers(existing, root) for existing in kept):
            kept.append(root)
    return tuple(kept)


def _key_watch_plan(workspace_root: Path, owner: GeneratorOwner) -> KeyWatchPlan:
    """Describe what feeds the key of *owner*'s pack in *workspace_root* for a watcher.

    The generator's pack directory is watched whole; each declared input is watched through
    its static prefix, or through the nearest existing directory above it while it does not
    exist yet, so that creating it is seen.
    """
    pack_root = owner.pack_root.resolve()
    prefixes = [
        _static_prefix(workspace_root, declared) for declared in owner.declaration.input_paths
    ]
    roots = [
        WatchRoot(pack_root, recursive=True),
        *(_input_watch_root(workspace_root, prefix) for prefix in prefixes),
    ]
    pack_text = str(pack_root)
    prefix_texts = [str(prefix) for prefix in prefixes]

    def is_relevant(changed: str) -> bool:
        if _is_below(pack_text, changed) and _is_content_path(pack_text, changed):
            return True
        return any(
            prefix_text.startswith(changed + os.sep)
            or (_is_below(prefix_text, changed) and _is_content_path(prefix_text, changed))
            for prefix_text in prefix_texts
        )

    return KeyWatchPlan(_watch_identity(owner), _minimal_roots(roots), is_relevant)


def _watched_key(
    cache_key: tuple[Path, str], workspace_root: Path, owner: GeneratorOwner
) -> str | None:
    """Return the remembered key without reading the disk while a healthy watch vouches for it.

    None when the entry was not recorded under a watch, was recorded for another declaration
    or other setting values, is due its periodic check, or the watcher has seen a relevant
    change or is no longer healthy; the caller then checks the fingerprint.
    """
    remembered = _KEY_MEMO.get(cache_key)
    identity = _watch_identity(owner)
    if (
        remembered is None
        or remembered.watch_epoch is None
        or remembered.identity != identity
        or time.monotonic() - remembered.verified_at >= _WATCHED_REVALIDATION_SECONDS
        or remembered.settings != tuple(_setting_records(workspace_root, owner))
        or KEY_INVALIDATION.current_epoch(cache_key, identity) != remembered.watch_epoch
    ):
        return None
    return remembered.key


def _resolve_generation_key(
    cache_key: tuple[Path, str], workspace_root: Path, owner: GeneratorOwner, trust_memo: bool
) -> str:
    if trust_memo:
        watched = _watched_key(cache_key, workspace_root, owner)
        if watched is not None:
            return watched
    with _key_lock(cache_key):
        # The watch is live before any file is read, so a change made after this point is
        # reported and the entry recorded below stops being served.
        verified_at = time.monotonic()
        watch_epoch = KEY_INVALIDATION.begin(cache_key, _key_watch_plan(cache_key[0], owner))
        taken_at = time.time_ns()
        entries = collect_digest_set(workspace_root, owner)
        fingerprint, newest = _fingerprint(workspace_root, owner, entries)
        remembered = _KEY_MEMO.get(cache_key)
        if (
            trust_memo
            and remembered is not None
            and remembered.reusable
            and remembered.fingerprint == fingerprint
        ):
            key, reusable = remembered.key, True
        else:
            key = compute_generation_key(workspace_root, owner, entries)
            # A file modified no earlier than the fingerprint may change again without its
            # size or time changing, so a fingerprint that holds one is never trusted.
            reusable = newest < taken_at
        _KEY_MEMO[cache_key] = _MemoEntry(
            fingerprint,
            key,
            reusable,
            watch_epoch=watch_epoch,
            identity=_watch_identity(owner),
            settings=tuple(_setting_records(workspace_root, owner)),
            verified_at=verified_at,
        )
        return key


def remembered_generation_key(workspace_root: Path, owner: GeneratorOwner) -> str:
    """Return the content key of *owner*'s pack, reading no file while its fingerprint holds.

    Where the host's watcher covers the entry and reports no relevant change, the key is
    returned without even the fingerprint check.

    Used where the key only names a directory to list from. A run never starts on it:
    `generate_and_pin` and the resolution of a run's pipeline file compute the key from file
    contents (:func:`generation_key_scope` with `trust_memo=False`).
    """
    scope = _KEY_SCOPE.get()
    cache_key = (workspace_root.resolve(), owner.declaration.pack)
    if scope is not None and cache_key in scope.keys:
        return scope.keys[cache_key]
    key = _resolve_generation_key(
        cache_key, workspace_root, owner, scope is None or scope.trust_memo
    )
    if scope is not None:
        scope.keys[cache_key] = key
    return key


def runtime_path_digests(directory: Path, owner: GeneratorOwner) -> dict[str, str]:
    """Return the digest of every file the declared `runtime_paths` name under *directory*.

    A declared path that matches nothing contributes `missing`, so a run records which
    runtime files it started without as well as the ones it started with.
    """
    digests: dict[str, str] = {}
    for declared in owner.declaration.runtime_paths:
        files = _expand_input(directory, declared)
        if not files:
            digests[declared] = _MISSING_MARKER
        for path in files:
            digests[path.relative_to(directory).as_posix()] = _file_digest(path)
    return dict(sorted(digests.items()))


def runtime_path_digest(directory: Path, relative_path: str) -> str:
    """Return the digest of the file *relative_path* under *directory*, or `missing`."""
    path = directory / relative_path
    return _file_digest(path) if path.is_file() else _MISSING_MARKER
