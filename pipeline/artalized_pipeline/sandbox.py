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

"""Least-privilege sandbox for host-executed extension code.

Every extension the engine dispatches -- a ``script`` node's shell body, an
``agent`` node's AI tool CLI, an executed ``agent_router`` branch, any script a workflow pack
contributes, and a pack-declared capability handler invoked out of band -- is
untrusted. This module is the single boundary they cross, so
there is exactly one place where the isolation guarantees are established and
exactly one place to audit.

Mechanism
---------

Confinement uses `bubblewrap <https://github.com/containers/bubblewrap>`_
(``bwrap``), which builds an unprivileged user namespace with an explicitly
constructed mount table. Bubblewrap was selected over containers or microVMs
because it needs no daemon, no root, and no image management, and it starts in
single-digit milliseconds -- a per-node spawn cost that a container runtime
could not match.

Guarantees
----------

Filesystem
    The mount table is built additively from nothing. The sandbox sees a
    read-only base runtime (system directories such as ``/usr`` and ``/lib``,
    needed for any binary to load at all), read-write access to the single
    workspace the execution is scoped to, and nothing else. The host home
    directory, other workspaces, and unrelated host paths are simply absent
    from the namespace, so reaching them fails with ``ENOENT`` rather than
    ``EACCES``. Paths are bound at their original locations, so a path printed
    or resolved inside the sandbox is meaningful outside it. The sole exception
    is :attr:`SandboxPolicy.executables`, which is bound under a synthesized
    directory precisely so that the host's install layout does *not* show
    through -- see :data:`_SANDBOX_EXECUTABLE_DIR`.

Environment and secrets
    ``--clearenv`` drops the engine's entire process environment. What the
    sandbox sees instead is a synthesized baseline (``PATH``, ``HOME``,
    ``TMPDIR``, ``LANG`` -- constants and granted paths, never readings of
    the host environment) plus the variables in :attr:`SandboxPolicy.env`. A
    secret therefore reaches an extension only when the engine explicitly
    injects it for that execution; nothing is ambiently readable.

Network
    ``--unshare-net`` gives the sandbox an isolated network namespace holding
    only a loopback device, so egress fails outright. It is omitted only when
    the execution holds an explicit network grant. A grant conveys the host's
    own network namespace, so its scope is host network reach -- including
    loopback-bound services -- rather than model-API egress alone. See
    :func:`build_sandbox_argv` for the boundary this draws and what would be
    needed to narrow it.

Resources
    An execution has no CPU, memory or wall-clock limit unless the operator
    configures one (:class:`SandboxLimits`). A configured memory limit counts
    for the whole execution: it runs in a cgroup v2 group of its own, whose
    ``memory.max`` counts the real memory of everything it starts
    (:mod:`artalized_pipeline.memory_control_group`). Where the engine cannot
    create control groups, each process gets an address-space rlimit instead.
    CPU time is a POSIX rlimit applied before ``bwrap`` is exec'd; rlimits
    survive ``exec`` and are inherited by descendants, but count per process --
    see :func:`build_rlimit_preexec`. Wall-clock time is enforced by the
    caller, which kills the whole process group on expiry. Exceeding any limit
    raises :class:`SandboxLimitExceeded`, whose message names the limit that
    was hit. The limits are applied in ``disabled`` mode too: they need no
    namespace support. With or without limits, the kernel ends an execution
    before the engine and the server when the machine runs out of memory.

Deny-by-default
    :func:`SandboxPolicy.for_execution` starts from zero capabilities and adds
    only what a caller explicitly grants. The policy carries no notion of pack
    origin, so a first-party pack and a marketplace pack traverse an identical
    enforcement path.
"""

from __future__ import annotations

import asyncio
import configparser
import contextlib
import json
import os
import re
import resource
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time
import uuid
import weakref
from collections.abc import Awaitable, Callable, Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import BinaryIO, NamedTuple, TypeVar

from . import memory_control_group
from .owner_files import owner_file_binds

_T = TypeVar("_T")

_SHARED_MEMORY_DIR = Path("/dev/shm")

# Reports whether the execution is currently parked on the engine's
# human-in-the-loop channel: ``True`` while a human owns the time, ``False``
# while the extension is running, and ``None`` when the state cannot be read
# right now (which never changes the budget -- see
# :func:`_apply_human_wait_probe`).
HumanWaitProbe = Callable[[], "bool | None"]

# Reports whether a caller-owned ceiling has been breached while the execution
# runs: a reason string terminates the process group and fails the run, ``None``
# lets it continue. The wall clock is the only ceiling the sandbox can express
# on its own; a caller that can measure something the sandbox cannot -- the
# bytes an execution has written to a staging directory, say -- supplies that
# verdict through this probe rather than growing a second kill path.
AbortProbe = Callable[[], "str | None"]

# Read-only host directories that make up the sandbox's base runtime. Without
# these no binary can load its interpreter or shared libraries, so they are the
# irreducible floor of any usable sandbox rather than a capability grant. They
# hold no user data, no credentials, and no workspace state.
_BASE_RUNTIME_PATHS: tuple[str, ...] = (
    "/usr",
    "/bin",
    "/sbin",
    "/lib",
    "/lib64",
    "/lib32",
    "/opt",
)

# Individual ``/etc`` entries the base runtime needs. ``/etc`` is bound
# file-by-file rather than wholesale so host secrets that conventionally live
# there (``/etc/shadow``, private keys, service credentials) never enter the
# namespace.
_BASE_RUNTIME_ETC_ENTRIES: tuple[str, ...] = (
    "/etc/alternatives",
    "/etc/ld.so.cache",
    "/etc/ld.so.conf",
    "/etc/ld.so.conf.d",
    "/etc/localtime",
)

# Additional ``/etc`` entries bound only when the execution holds a network
# grant: name resolution and TLS trust are meaningless without egress, so an
# ungranted execution never sees them.
_NETWORK_ETC_ENTRIES: tuple[str, ...] = (
    "/etc/resolv.conf",
    "/etc/hosts",
    "/etc/nsswitch.conf",
    "/etc/ssl",
    "/etc/pki",
    "/etc/ca-certificates",
    "/etc/ca-certificates.conf",
)

# Where `SandboxPolicy.executables` grants are mounted. It is a synthesized
# location rather than the binary's host directory for two reasons. The host
# directory cannot be used as-is: an AI tool CLI installed under the user's home
# (`~/.local/bin/claude` -> `~/.local/share/claude/versions/<version>`) resolves
# to a *versioned* filename, so binding it at its original path would leave no
# `claude` on PATH for `execvp` to find, and putting that directory on PATH
# would expose every sibling version. Nor can the grant be bound into a
# base-runtime location such as `/usr/local/bin`: those are read-only host
# binds, and bubblewrap cannot create a mount point inside one. `/run` is
# absent from the base runtime, so bubblewrap materialises this directory
# privately and the grant is the only thing in it.
_SANDBOX_EXECUTABLE_DIR = "/run/artalized/bin"

# The environment a sandbox starts with. Every value is a synthesized constant
# rather than a reading of the engine's own environment, so nothing about the
# host leaks in: PATH names only the base runtime and the sandbox-private
# executable directory, and HOME points at the policy's own home directory
# because the host home directory is not in the namespace at all.
# `SandboxPolicy.env` is layered on
# top and wins on conflict.
# The folders of the host's own programs that every sandboxed command can use.
SANDBOX_SYSTEM_PATH = "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"
_SANDBOX_BASELINE_PATH = f"{_SANDBOX_EXECUTABLE_DIR}:{SANDBOX_SYSTEM_PATH}"
_SANDBOX_BASELINE_LANG = "C.UTF-8"
_SANDBOX_TMPDIR = "/tmp"

# Host environment variables an unconfined (sandbox-disabled) run still
# receives. Ordinary tooling needs a PATH and locale/terminal/identity basics.
# Git contributes only its identity (``GIT_AUTHOR_*``, ``GIT_COMMITTER_*``),
# its configuration channel (``GIT_CONFIG_*``, which carries the transport
# guard's ``GIT_CONFIG_COUNT``/``KEY_n``/``VALUE_n``) and ``GIT_TERMINAL_PROMPT``.
# Repo-locating and credential names (``GIT_DIR``, ``GIT_WORK_TREE``,
# ``GIT_INDEX_FILE``, ``GIT_OBJECT_DIRECTORY``, ``GIT_ASKPASS``,
# ``GIT_SSH_COMMAND``) are server ambient state and are never forwarded;
# nothing else about the engine's own environment is ambient. A name ending in
# ``*`` is a prefix match (``LC_*`` covers every locale category).
_UNCONFINED_ENV_ALLOWLIST: tuple[str, ...] = (
    "PATH",
    "LANG",
    "LC_*",
    "TERM",
    "TZ",
    "USER",
    "LOGNAME",
    "SHELL",
    "TMPDIR",
    "GIT_AUTHOR_*",
    "GIT_COMMITTER_*",
    "GIT_CONFIG_*",
    "GIT_TERMINAL_PROMPT",
)

_BWRAP_COMMAND = "bwrap"

# Cached verdict of the end-to-end availability probe. The probe builds a real
# namespace, so it is paid once per process rather than per spawn.
_availability_cache: bool | None = None

# Exit code bubblewrap itself returns when it cannot set up the namespace, as
# opposed to a non-zero exit produced by the sandboxed program.
_BWRAP_SETUP_FAILURE_EXIT_CODE = 1

# Exit code bubblewrap returns when the namespace was built but the program
# could not be executed inside it -- the shape a host path that was never bound
# into the sandbox takes.
_BWRAP_EXEC_FAILURE_EXIT_CODE = 127

# Canonical venv marker written by both the stdlib ``venv`` module and every
# third-party venv creator (``virtualenv``, ``uv venv``). Its presence is what
# distinguishes "this interpreter lives in a venv" from an arbitrary absolute
# interpreter path.
_VENV_MARKER_FILENAME = "pyvenv.cfg"

# How many directory levels to walk up from a shebang interpreter looking for
# a venv root. A conventional layout (``<venv>/bin/python``) finds it two
# levels up; the extra headroom tolerates an unconventional layout without
# walking arbitrarily far up the host filesystem.
_VENV_SEARCH_MAX_LEVELS = 6

# Cap on how much of a granted executable's first line is read while looking
# for a shebang. Generous for any real script, small enough that a binary
# with no newline near the start of the file is never read in full.
_SHEBANG_PROBE_BYTES = 4096


#: Matches the second line of the ``#!/bin/sh`` console-script wrapper pip
#: and ``uv`` emit when a script's real shebang line (``#!<venv>/bin/python``)
#: would exceed the kernel's shebang-length limit -- exactly the shape a
#: deeply-nested venv path (a long worktree path, e.g.) produces. The wrapper
#: looks like::
#:
#:     #!/bin/sh
#:     '''exec' '/very/long/path/to/venv/bin/python' "$0" "$@"
#:     ' '''
#:
#: and is a well-known, stable convention (the same trick ``distlib``/
#: ``setuptools`` launcher scripts use), not an implementation detail of one
#: packaging tool.
_SH_WRAPPER_EXEC_LINE_RE = re.compile(r"^'''exec'\s+'([^']+)'\s")


def _sh_wrapper_interpreter(executable_path: Path) -> Path | None:
    """Return the real interpreter a pip/uv ``#!/bin/sh`` wrapper shim execs into.

    ``None`` unless the file is exactly that wrapper shape (bug-030): its
    first line is the plain ``#!/bin/sh`` shebang and its second line is the
    ``'''exec' '<interpreter>' "$0" "$@"`` re-exec trick. A plain shebang
    naming an interpreter directly is handled by :func:`_shebang_interpreter`
    instead -- the two are mutually exclusive shapes of the same probe.
    """
    try:
        with executable_path.open("rb") as handle:
            lines = [handle.readline(_SHEBANG_PROBE_BYTES) for _ in range(2)]
    except OSError:
        return None
    if lines[0].strip() != b"#!/bin/sh":
        return None
    try:
        second_line = lines[1].decode("utf-8").strip()
    except UnicodeDecodeError:
        return None
    match = _SH_WRAPPER_EXEC_LINE_RE.match(second_line)
    if match is None:
        return None
    interpreter = match.group(1)
    if not interpreter.startswith("/"):
        return None
    return Path(interpreter)


def _shebang_interpreter(executable_path: Path) -> Path | None:
    """Return the absolute interpreter path named by ``executable_path``'s shebang.

    ``None`` when the file has no shebang, the shebang names a relative or
    ``env``-relayed interpreter (``#!/usr/bin/env python3``), or the file
    cannot be read as expected -- any of which means there is no specific
    interpreter binary to look for a venv around. Falls back to
    :func:`_sh_wrapper_interpreter` for the ``#!/bin/sh`` re-exec wrapper
    shape a long venv path forces pip/uv to emit instead of a direct shebang
    (bug-030) -- that shape's own first line is a plain, interpreter-less
    ``#!/bin/sh``, which this function's own shebang parsing alone would
    otherwise treat as "no specific interpreter to look for a venv around"
    and silently skip the venv/toolchain binding a granted executable of
    this shape still needs.
    """
    try:
        with executable_path.open("rb") as handle:
            first_line = handle.readline(_SHEBANG_PROBE_BYTES)
    except OSError:
        return None
    if not first_line.startswith(b"#!"):
        return None
    try:
        shebang_text = first_line[2:].decode("utf-8").strip()
    except UnicodeDecodeError:
        return None
    if not shebang_text:
        return None
    # A shebang may carry interpreter arguments after the path
    # (``#!/venv/bin/python -s``); only the first token identifies the
    # interpreter itself.
    interpreter = shebang_text.split()[0]
    if not interpreter.startswith("/"):
        return None
    if interpreter == "/bin/sh":
        wrapped = _sh_wrapper_interpreter(executable_path)
        if wrapped is not None:
            return wrapped
    return Path(interpreter)


def _shebang_program(source: str) -> str | None:
    """Return the program a shebang runs, looking through ``env``, or ``None`` without one."""
    first_line = source.split("\n", 1)[0]
    if not first_line.startswith("#!"):
        return None
    tokens = first_line[2:].split()
    if not tokens:
        return None
    if Path(tokens[0]).name != "env":
        return tokens[0]
    for token in tokens[1:]:
        if token.startswith("-S"):
            token = token[2:]
        if token and not token.startswith("-") and "=" not in token:
            return token
    return tokens[0]


def _venv_root(interpreter: Path) -> Path | None:
    """Walk up from ``interpreter`` looking for the venv it belongs to.

    Returns the first ancestor directory holding :data:`_VENV_MARKER_FILENAME`,
    or ``None`` when no such ancestor is found within
    :data:`_VENV_SEARCH_MAX_LEVELS` levels.
    """
    current = interpreter
    for _ in range(_VENV_SEARCH_MAX_LEVELS):
        parent = current.parent
        if parent == current:
            return None
        if (parent / _VENV_MARKER_FILENAME).is_file():
            return parent
        current = parent
    return None


def _venv_site_packages(venv_root: Path) -> Path | None:
    """Return ``venv_root``'s ``site-packages`` directory, or ``None`` if absent.

    Checks the POSIX layout (``lib/pythonX.Y/site-packages``) first since the
    sandbox's own host is POSIX, then the Windows layout (``Lib/site-packages``)
    for completeness -- a venv created on either platform is a valid source for
    an executable grant.
    """
    posix_candidates = sorted(venv_root.glob("lib/python*/site-packages"))
    if posix_candidates:
        return posix_candidates[0]
    windows_candidate = venv_root / "Lib" / "site-packages"
    if windows_candidate.is_dir():
        return windows_candidate
    return None


def _dist_info_declares_console_script(dist_info: Path, command_name: str) -> bool:
    """Whether ``dist_info``'s ``entry_points.txt`` registers ``command_name``.

    Matching against the owning dist-info -- rather than treating any editable
    package in the venv as disqualifying -- keeps the check precise: a venv
    holding one editable dependency alongside a regular install of the granted
    command must not be refused for the unrelated package's sake.
    """
    entry_points_path = dist_info / "entry_points.txt"
    if not entry_points_path.is_file():
        return False
    try:
        text = entry_points_path.read_text(encoding="utf-8")
    except OSError:
        return False
    parser = configparser.ConfigParser()
    try:
        parser.read_string(text)
    except configparser.Error:
        return False
    if not parser.has_section("console_scripts"):
        return False
    return command_name in parser.options("console_scripts")


def _dist_info_is_editable(dist_info: Path) -> bool:
    """Whether ``dist_info`` records a PEP 610 editable install.

    Reads ``direct_url.json``, the interoperable marker both ``pip`` and
    ``uv`` write for an editable install (``{"dir_info": {"editable": true}}``)
    regardless of the ``.pth`` redirect mechanism each tool happens to use
    internally -- which is why this is checked instead of pattern-matching
    ``.pth`` filenames such as ``__editable__.<pkg>*.pth``, a setuptools
    convention that other installers do not follow.
    """
    direct_url_path = dist_info / "direct_url.json"
    try:
        data = json.loads(direct_url_path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return False
    dir_info = data.get("dir_info")
    if not isinstance(dir_info, dict):
        return False
    return bool(dir_info.get("editable"))


def _editable_dist_info_for_command(venv_root: Path, command_name: str) -> Path | None:
    """Return the ``.dist-info`` directory that editably installed ``command_name``.

    ``None`` when ``site-packages`` cannot be found, no ``.dist-info`` claims
    the command via a ``[console_scripts]`` entry point, or the dist-info that
    does claim it is a regular (non-editable) install.
    """
    site_packages = _venv_site_packages(venv_root)
    if site_packages is None:
        return None
    for dist_info in sorted(site_packages.glob("*.dist-info")):
        if not _dist_info_declares_console_script(dist_info, command_name):
            continue
        if _dist_info_is_editable(dist_info):
            return dist_info
        return None
    return None


# Maximum symlink hops followed while chasing a venv's interpreter out to an
# external toolchain (see :func:`_external_toolchain_roots`). A `uv venv`'s
# interpreter is one hop from its real target on this machine; the headroom
# tolerates an extra alias layer without chasing an unbounded or cyclic chain.
_INTERPRETER_SYMLINK_MAX_HOPS = 8


#: Prefixes that must never be bound wholesale as a computed "toolchain root".
#: Every entry in :data:`_BASE_RUNTIME_PATHS` is already read-only bound by the
#: baseline, so a system interpreter needs no toolchain bind at all -- and
#: binding one would be actively harmful, because the grandparent of
#: ``/usr/bin/python3`` is ``/usr`` and of ``/bin/python3`` is ``/``. The
#: remaining entries are host locations a relocatable distribution never lives
#: directly under, but whose wholesale exposure would hand a node the host's
#: configuration, state or other users' data.
_NON_TOOLCHAIN_PREFIXES: frozenset[Path] = frozenset(
    Path(p) for p in (*_BASE_RUNTIME_PATHS, "/", "/etc", "/var", "/srv", "/home", "/root", "/tmp")
)


def _has_installation_shape(folder: Path) -> bool:
    """Return whether ``folder`` holds ``bin`` with ``lib`` or ``lib64`` beside it."""
    # `lib` OR `lib64`: a relocatable distribution on a RHEL/SUSE-shaped tree
    # keeps its libraries in `lib64`, and requiring `lib` rejected it -- a
    # false rejection means the bind is never established and node execution
    # fails on that host with an obscure loader error.
    return os.path.isdir(folder / "bin") and any(
        os.path.isdir(folder / name) for name in ("lib", "lib64")
    )


def _is_bindable_toolchain_root(candidate: Path, venv_root: Path) -> bool:
    """Return whether ``candidate`` may be read-only bound as a toolchain root.

    :func:`_external_toolchain_roots` derives a candidate by taking a symlink
    hop's grandparent, which is the right answer only for a relocatable
    ``python-build-standalone``-shaped distribution. Applied blindly it is a
    sandbox escape: a venv whose ``bin/python`` points at ``/usr/bin/python3``
    yields ``/usr``, and one pointing at ``/bin/python3`` yields ``/`` -- so a
    single executable grant would bind the entire host filesystem read-only
    into the namespace, against deny-by-default and untrusted-by-default.

    Three conditions must hold:

    * the candidate is not a system prefix (:data:`_NON_TOOLCHAIN_PREFIXES`);
      those are either already in the read-only baseline, making the bind
      redundant, or must never be exposed wholesale;
    * it has the standalone-distribution shape -- ``bin/`` plus ``lib/`` or
      ``lib64/`` as sibling directories -- so a path that merely happens to be
      two levels up from some interpreter is not mistaken for a distribution
      root;
    * it is not an ancestor of ``venv_root``, which would pull the whole
      surrounding project tree (and any sibling workspace) into the sandbox.
    """
    if candidate in _NON_TOOLCHAIN_PREFIXES:
        return False
    # Anything at or inside a baseline prefix is already read-only bound, so
    # the extra bind is redundant at best. Refusing it keeps the one code
    # path that computes a bind source from a symlink's shape unable to
    # widen host exposure at all.
    if any(candidate.is_relative_to(base) for base in _BASE_RUNTIME_PATHS):
        return False
    if not _has_installation_shape(candidate):
        return False
    return not venv_root.is_relative_to(candidate)


def _external_toolchain_roots(interpreter: Path, venv_root: Path) -> list[Path]:
    """Return the external toolchain directories ``interpreter`` symlinks through.

    A ``uv venv``-created venv's ``bin/python`` is typically not a real
    interpreter file but a symlink to a shared, relocatable
    ``python-build-standalone`` distribution living outside the venv (e.g.
    ``~/.local/share/uv/python/cpython-3.12.../bin/python3.12``). Binding
    ``venv_root`` alone (see the venv-root bind in :func:`build_sandbox_argv`)
    never reaches that real binary, so ``exec`` still fails with ``ENOENT``
    even though the venv itself is fully bound (bug-026).

    The chain is walked one hop at a time using the *literal* (unresolved)
    text each symlink names, not a single jump to the fully-resolved real
    path: on this machine ``uv`` names an unversioned alias directory
    (``cpython-3.12-linux-x86_64-gnu``) that is itself a symlink to the
    version-pinned real directory, so a bind built from the fully-resolved
    path alone would still leave that alias unresolvable inside the sandbox's
    own mount namespace -- the kernel resolves a symlink's target text
    component by component against what is actually mounted there, it does
    not consult the host's canonical answer. Binding each hop's *own* literal
    path is what makes every component resolvable; ``bwrap`` itself
    dereferences that source against the real host filesystem when it builds
    the bind mount, so the destination ends up holding real directory content
    (bin/, lib/, include/, share/) rather than another symlink, confirmed
    empirically against this machine's real ``uv``-managed CPython install.

    For each hop landing outside ``venv_root``, the directory bound is the
    hop target's grandparent, i.e. the directory whose child is
    ``bin/<interpreter-filename>`` -- the root a
    ``python-build-standalone`` distribution keeps ``bin/``, ``lib/``,
    ``include/``, and ``share/`` under as siblings, so binding it once is
    enough for the interpreter to run standalone (``bin/python``'s
    ``$ORIGIN/../lib`` rpath resolves within it). Following continues past
    that hop in case of a chained alias; hops that land back inside
    ``venv_root`` need no bind of their own but are still followed.

    Returns an empty list when the interpreter is a real file already inside
    ``venv_root`` (the ordinary, non-symlinked venv shape), which needs no
    additional bind, or once ``_INTERPRETER_SYMLINK_MAX_HOPS`` is exhausted.
    """
    roots: list[Path] = []
    current = interpreter
    for _ in range(_INTERPRETER_SYMLINK_MAX_HOPS):
        if not current.is_symlink():
            break
        try:
            raw_target = os.readlink(current)
        except OSError:
            break
        target = Path(raw_target)
        if not target.is_absolute():
            target = current.parent / target
        if not target.is_relative_to(venv_root):
            candidate_root = target.parent.parent
            if _is_bindable_toolchain_root(candidate_root, venv_root):
                if candidate_root not in roots:
                    roots.append(candidate_root)
        current = target
    return roots


# How far the out-of-memory score of an execution lies above the engine's own. The kernel adds
# the score in thousandths of the machine's memory to what a process really uses, so a process of
# an execution is ended before a server that uses up to half of the memory more.
_OUT_OF_MEMORY_SCORE_RAISE = 500
_HIGHEST_OUT_OF_MEMORY_SCORE = 1000
_OWN_OUT_OF_MEMORY_SCORE = Path("/proc/self/oom_score_adj")

# How often :func:`guard_wall_clock` re-checks a budget that is currently
# paused for an engine-mediated human wait. The wait itself is unbounded, so
# this only sets how promptly the deadline re-arms once the human answers.
_WALL_CLOCK_PAUSE_POLL_SECONDS = 1.0

# How often a synchronous run re-checks a caller-supplied :data:`AbortProbe`.
# The probe measures something outside the process (disk written so far, for
# instance), so it is sampled on this interval rather than continuously.
_ABORT_PROBE_POLL_SECONDS = 1.0


class SandboxError(Exception):
    """Base class for sandbox construction and enforcement failures."""


class SandboxUnavailableError(SandboxError):
    """Raised when the sandbox mechanism is not usable on this host.

    Enforcement fails closed: when the engine cannot confine extension code it
    refuses to run it rather than falling back to a direct host spawn.
    """


class SandboxUnsupportedExecutableError(SandboxError):
    """Raised when a granted executable cannot be made to work inside the sandbox.

    Currently the sole case: the executable resolves to an editable
    (``pip install -e`` / ``uv pip install -e``) console-script inside a venv.
    Binding the venv's root -- the fix that makes a *regular* venv install work,
    see the venv-root bind mount in :func:`build_sandbox_argv` -- does not help
    an editable install, because its actual package source lives outside the
    venv at an arbitrary host path, reachable only through a ``.pth`` redirect
    or a PEP 610 ``direct_url.json``. Supporting it would mean binding that
    host source path into the sandbox too, which exposes an operator-chosen,
    unbounded amount of the host filesystem per capability grant -- directly
    against the module's deny-by-default posture (see the module docstring's
    "Deny-by-default" section).

    This is a deliberate, permanent architectural boundary, not a TODO:
    install the granted executable as a regular (non-editable) package, or run
    the workflow with ``ARTALIZED_SANDBOX=disabled`` if this is a trusted
    development flow that does not need confinement.
    """


class SandboxLimitExceeded(SandboxError):
    """Raised when a sandboxed execution exceeds one of its resource limits.

    Attributes:
        limit: The name of the exceeded limit -- ``"cpu"``, ``"memory"``, or
            ``"wall_clock"``. Callers surface this verbatim so a node's
            failure reason names the limit that terminated it.
        ending: What happened to the execution, to follow its name in a message.
    """

    def __init__(self, limit: str, detail: str) -> None:
        self.limit = limit
        self.ending = f"was terminated for exceeding its {limit} limit"
        super().__init__(detail)


class HostMemoryExhausted(SandboxLimitExceeded):
    """Raised when the kernel ended an execution because memory ran out outside of it.

    ``limit`` is ``"memory"``, so whoever records why an execution ended needs no further case.
    """

    def __init__(self) -> None:
        super().__init__(
            "memory",
            "the kernel ended its processes to free memory, although the execution reached no "
            "limit of its own: the machine, or a service or container around the server, had no "
            "memory left",
        )
        self.ending = "was ended because memory ran out on the host"


@dataclass(frozen=True)
class SandboxLimits:
    """Resource limits for a single sandboxed execution; ``None``, the default, is no limit.

    Attributes:
        cpu_seconds: Per-process CPU-time ceiling (``RLIMIT_CPU``).
        memory_bytes: Ceiling on the real memory of the whole process tree,
            applied through a control group. Where the engine cannot create
            control groups it is the per-process address-space ceiling
            (``RLIMIT_AS``).
        wall_clock_seconds: Elapsed-time ceiling for the whole execution,
            enforced by the engine rather than the kernel. Time the execution
            spends blocked on an engine-mediated human response does not count
            against it (see :class:`WallClockBudget`). It binds the whole
            process tree, because it is applied by killing the process group.
            Fractional, because a caller that splits one
            budget across several executions has a remainder to pass on, not a
            whole number of seconds.
    """

    cpu_seconds: int | None = None
    memory_bytes: int | None = None
    wall_clock_seconds: float | None = None

    def __post_init__(self) -> None:
        for name in ("cpu_seconds", "memory_bytes", "wall_clock_seconds"):
            value = getattr(self, name)
            if value is not None and value <= 0:
                raise ValueError(f"SandboxLimits.{name} must be positive; got {value}")

    def within_wall_clock(self, seconds: float) -> "SandboxLimits":
        """Return these limits with a wall clock of at most ``seconds``.

        For work that is not a pipeline step and must end by itself, whatever the operator set.
        """
        configured = self.wall_clock_seconds
        return replace(
            self, wall_clock_seconds=seconds if configured is None else min(configured, seconds)
        )


@dataclass(frozen=True)
class SandboxPolicy:
    """The complete capability set granted to one sandboxed execution.

    Construct through :meth:`for_execution`, which starts from zero
    capabilities. Every field beyond ``workspace_root`` is an explicit grant;
    an absent grant is a denial.

    Attributes:
        workspace_root: The single workspace the execution is scoped to. It is
            the only read-write host location the sandbox sees by default.
        exec_cwd: Working directory inside the sandbox. Must resolve inside
            ``workspace_root`` or one of ``writable_paths``.
        writable_paths: Engine-owned channel directories (the per-node tmp
            directory, an interactive node's dialog directory, a routed
            output file) that the engine creates and hands to the execution.
            They are engine-provided endpoints, not ambient filesystem reach.
        readable_paths: Host paths the execution needs to read but never
            write -- typically the resolved interpreter or CLI binary that
            lives outside the base runtime, such as a project virtualenv.
        executables: Host binaries the execution must be able to invoke *by
            name*, keyed by the command name it invokes them as. Each is bound
            read-only into :data:`_SANDBOX_EXECUTABLE_DIR`, which the baseline
            ``PATH`` names, so the command resolves without the engine having
            to know -- or leak -- where the host installed it. Keys are bare
            command names; anything path-like is rejected. When a resolved
            executable's shebang names an interpreter inside a venv,
            :func:`build_sandbox_argv` additionally binds that venv's root
            read-only at its own real path -- and, when the venv's own
            interpreter is itself a symlink to a shared toolchain outside the
            venv (the ``uv venv`` layout), the resolved toolchain root too --
            or raises :class:`SandboxUnsupportedExecutableError` if the
            install is editable -- see that function's docstring.
        socket_binds: Unix sockets of a host service the execution is
            explicitly granted, keyed by the destination path inside the
            sandbox and valued by the host socket path. Each is bound
            read-only after the writable binds so a destination inside a
            writable channel directory is mounted first. A grant, never a
            default: the only caller is a pack capability that conveys one
            agent socket (REQ-SECURITY-011).
        file_binds: Single host files the execution is explicitly granted
            read-only, keyed by the destination path inside the sandbox and
            valued by the host file path. Bound strictly (``--ro-bind``) after
            the socket binds. A grant, never a default: the callers are a
            pack capability that conveys an engine-written file (the
            ``git_signing`` password-database stand-in, REQ-SECURITY-011)
            and an owner link to a file inside an approved tool folder.
        home_dir: The writable directory the execution sees as ``HOME``.
            Required: the caller always decides it and it is never the
            workspace root or a path inside it, so a tool that writes under
            ``$HOME`` (``~/.cache``, ``~/.claude``) cannot dirty the
            repository. It is bound read-write like any other entry of
            ``writable_paths``.
        tool_folders: Host folders with tools the owner approved for this
            workspace, resolved and already checked
            (:func:`.tool_folders.with_approved_tool_folders`). Each is bound
            read-only at its own path and at every link beside it that leads to
            it, and its ``bin`` (or the folder itself) comes last on ``PATH``.
        network: Whether the execution holds a network egress grant.
        env: Variables the engine explicitly injects for this execution --
            channel handles and any granted secret. Nothing from the engine's
            own process environment is inherited; see :meth:`sandbox_env` for
            the synthesized baseline these are layered onto.
        limits: CPU, memory, and wall-clock limits; none by default.
    """

    workspace_root: Path
    exec_cwd: Path
    home_dir: Path
    writable_paths: tuple[Path, ...] = ()
    readable_paths: tuple[Path, ...] = ()
    executables: Mapping[str, Path] = field(default_factory=dict)
    socket_binds: Mapping[Path, Path] = field(default_factory=dict)
    file_binds: Mapping[Path, Path] = field(default_factory=dict)
    writable_binds: Mapping[Path, Path] = field(default_factory=dict)
    tool_folders: tuple[Path, ...] = ()
    network: bool = False
    env: Mapping[str, str] = field(default_factory=dict)
    limits: SandboxLimits = field(default_factory=SandboxLimits)

    @classmethod
    def for_execution(
        cls,
        workspace_root: Path,
        exec_cwd: Path | None = None,
        *,
        home_dir: Path,
        writable_paths: Iterable[Path] = (),
        readable_paths: Iterable[Path] = (),
        executables: Mapping[str, Path] | None = None,
        socket_binds: Mapping[Path, Path] | None = None,
        file_binds: Mapping[Path, Path] | None = None,
        writable_binds: Mapping[Path, Path] | None = None,
        network: bool = False,
        env: Mapping[str, str] | None = None,
        limits: SandboxLimits | None = None,
    ) -> "SandboxPolicy":
        """Build a deny-by-default policy scoped to a single workspace.

        Omitting every optional keyword yields the baseline: the workspace is
        writable, there is no network, and the environment is empty.
        ``home_dir`` is required and must lie outside the workspace.
        """
        resolved_workspace = Path(workspace_root).resolve()
        resolved_cwd = Path(exec_cwd).resolve() if exec_cwd is not None else resolved_workspace
        resolved_home = Path(home_dir).resolve()
        return cls(
            workspace_root=resolved_workspace,
            exec_cwd=resolved_cwd,
            writable_paths=_normalize_paths((*writable_paths, resolved_home)),
            readable_paths=_normalize_paths(readable_paths),
            executables=_normalize_executables(executables),
            socket_binds=_normalize_bind_map(socket_binds),
            file_binds=_normalize_bind_map(file_binds),
            writable_binds=_normalize_bind_map(writable_binds, spelled=True),
            home_dir=resolved_home,
            network=network,
            env=dict(env or {}),
            limits=limits or SandboxLimits(),
        )

    def sandbox_env(self) -> dict[str, str]:
        """Return the complete environment visible inside the sandbox.

        A synthesized baseline (``PATH``, ``HOME``, ``TMPDIR``, ``LANG``)
        layered under :attr:`env`. Every baseline value is a constant or a
        granted path (:attr:`home_dir`, :attr:`tool_folders`), never a reading
        of the engine's own environment, so an extension can locate ordinary
        utilities without any host value leaking in. Explicit injections win
        on conflict.
        """
        baseline = {
            "PATH": os.pathsep.join(
                (_SANDBOX_BASELINE_PATH, *map(_tool_folder_path_entry, self.tool_folders))
            ),
            "HOME": self._home_value(),
            "TMPDIR": _SANDBOX_TMPDIR,
            "LANG": _SANDBOX_BASELINE_LANG,
        }
        return {**baseline, **self.env}

    def _home_value(self) -> str:
        """The ``HOME`` an execution sees: always the supplied home directory."""
        return str(self.home_dir)

    def unconfined_env(self) -> dict[str, str]:
        """Return the environment for an unconfined run of this execution.

        Used only when an operator has disabled the sandbox. The environment is
        built from a host allowlist (:data:`_UNCONFINED_ENV_ALLOWLIST`) rather
        than inherited, so the server's sandbox switch, pack-source override,
        ``PYTHONPATH`` and every other ambient value stay out of the shell.
        Explicit :attr:`env` injections, such as credential grants, are layered
        last and win on conflict.

        This deliberately differs from :meth:`sandbox_env`. Inside the sandbox
        the environment is a fixed baseline of constants and workspace paths,
        because ``--clearenv`` leaves nothing to forward and an extension must
        not see any host value. An unconfined run shares the host, so ordinary
        tooling still needs the host's ``PATH``, locale, terminal and user
        identity; those come from the allowlist instead of a baseline. ``HOME``
        is the same in both -- :attr:`home_dir`, never the workspace -- so the
        owner's home directory (``~/.artalized`` included) is never named by
        ``HOME``.

        One owner path is exposed on purpose: ``GIT_CONFIG_GLOBAL`` points at
        the owner's global git config (``~/.gitconfig`` or the XDG
        ``git/config``) so commits keep the owner's identity. That value names
        the owner's home directory, and git resolves any ``include`` or
        ``includeIf`` path written with ``~/`` in that file against the
        execution's ``HOME``, not the owner's, so such includes do not resolve.
        A ``GIT_CONFIG_GLOBAL`` the caller already exported is kept as is.
        """
        forwarded = {
            name: value for name, value in os.environ.items() if _is_unconfined_env_allowed(name)
        }
        git_config = _owner_git_global_config()
        if git_config is not None:
            forwarded.setdefault("GIT_CONFIG_GLOBAL", str(git_config))
        return {**forwarded, "HOME": self._home_value(), **self.env}

    def writable_locations(self) -> tuple[Path, ...]:
        """Return every path the execution can write, on the host and as it sees them."""
        return tuple(
            dict.fromkeys(
                (
                    self.workspace_root,
                    self.home_dir,
                    *self.writable_paths,
                    *self.writable_binds.keys(),
                    *self.writable_binds.values(),
                )
            )
        )

    def granting_network(self) -> "SandboxPolicy":
        """Return a copy holding an explicit network egress grant."""
        return replace(self, network=True)

    def with_env(self, extra: Mapping[str, str]) -> "SandboxPolicy":
        """Return a copy whose injected environment is extended by ``extra``."""
        return replace(self, env={**self.env, **extra})

    def with_writable_paths(self, paths: Iterable[Path]) -> "SandboxPolicy":
        """Return a copy that also exposes ``paths`` as writable endpoints."""
        merged = self.writable_paths + _normalize_paths(paths)
        return replace(self, writable_paths=tuple(dict.fromkeys(merged)))

    def with_readable_paths(self, paths: Iterable[Path]) -> "SandboxPolicy":
        """Return a copy that also exposes ``paths`` read-only."""
        merged = self.readable_paths + _normalize_paths(paths)
        return replace(self, readable_paths=tuple(dict.fromkeys(merged)))

    def with_executables(self, executables: Mapping[str, Path]) -> "SandboxPolicy":
        """Return a copy that also exposes ``executables`` invocable by name."""
        merged = {**self.executables, **_normalize_executables(executables)}
        return replace(self, executables=merged)

    def with_socket_binds(self, socket_binds: Mapping[Path, Path]) -> "SandboxPolicy":
        """Return a copy that also binds the host sockets in ``socket_binds``."""
        merged = {**self.socket_binds, **_normalize_bind_map(socket_binds)}
        return replace(self, socket_binds=merged)

    def with_file_binds(self, file_binds: Mapping[Path, Path]) -> "SandboxPolicy":
        """Return a copy that also binds the host files in ``file_binds`` read-only."""
        merged = {**self.file_binds, **_normalize_bind_map(file_binds)}
        return replace(self, file_binds=merged)


def _tool_folder_path_entry(folder: Path) -> str:
    """Return the ``PATH`` entry of an approved tool folder: its ``bin``, or else itself."""
    commands = folder / "bin"
    return str(commands if os.path.isdir(commands) else folder)


def _tool_folder_binds(tool_folders: Sequence[Path]) -> list[tuple[Path, Path]]:
    """Return the (source, destination) binds of the approved tool folders.

    A ``uv`` virtual environment names its Python through an unversioned link beside the
    versioned folder, and the sandbox resolves that text as written, so each such link is
    bound under its own name too. A link in a directory the sandbox already shows is there
    as it is, and bubblewrap cannot mount over it.
    """
    binds: list[tuple[Path, Path]] = []
    for folder in tool_folders:
        binds.append((folder, folder))
        shown = (*map(Path, _BASE_RUNTIME_PATHS), *tool_folders)
        if not any(folder.parent.is_relative_to(path) for path in shown):
            binds.extend((folder, alias) for alias in _links_beside(folder))
    return binds


def _links_beside(folder: Path) -> list[Path]:
    """Return the links in the parent of ``folder`` that resolve to it, sorted by name."""
    try:
        with os.scandir(folder.parent) as entries:
            links = [entry.path for entry in entries if entry.is_symlink()]
    except OSError:
        links = []
    return [Path(link) for link in sorted(links) if os.path.realpath(link) == str(folder)]


GIT_CONFIG_COUNT_VAR = "GIT_CONFIG_COUNT"


def merge_git_config_env(
    existing_env: Mapping[str, str], entries: tuple[tuple[str, str], ...]
) -> dict[str, str]:
    """Append git config ``entries`` after any ``GIT_CONFIG_COUNT`` entries already present.

    A caller or a credential grant may already use the channel, so existing
    entries are never dropped; the count is rewritten to cover both.
    """
    merged = dict(existing_env)
    try:
        existing_count = int(merged.get(GIT_CONFIG_COUNT_VAR, "0"))
    except ValueError:
        existing_count = 0
    for offset, (key, value) in enumerate(entries):
        merged[f"GIT_CONFIG_KEY_{existing_count + offset}"] = key
        merged[f"GIT_CONFIG_VALUE_{existing_count + offset}"] = value
    if entries:
        merged[GIT_CONFIG_COUNT_VAR] = str(existing_count + len(entries))
    return merged


def _owner_git_global_config() -> Path | None:
    """Return the owner's global git config file, or None when there is none.

    An unconfined run homes at the workspace, which hides ``~/.gitconfig``;
    pointing ``GIT_CONFIG_GLOBAL`` at it keeps the owner's commit identity
    without naming the rest of the owner's home directory.
    """
    owner_home = os.environ.get("HOME", "")
    if not owner_home:
        return None
    config_home = os.environ.get("XDG_CONFIG_HOME") or str(Path(owner_home) / ".config")
    candidates = (Path(owner_home) / ".gitconfig", Path(config_home) / "git" / "config")
    return next((path for path in candidates if path.is_file()), None)


def _is_unconfined_env_allowed(name: str) -> bool:
    """Return whether the host variable ``name`` may reach an unconfined run."""
    return any(
        name.startswith(entry[:-1]) if entry.endswith("*") else name == entry
        for entry in _UNCONFINED_ENV_ALLOWLIST
    )


def _normalize_paths(paths: Iterable[Path]) -> tuple[Path, ...]:
    """Resolve and de-duplicate ``paths``, preserving caller order."""
    resolved = [Path(path).resolve() for path in paths]
    return tuple(dict.fromkeys(resolved))


def _normalize_executables(
    executables: "Mapping[str, Path] | None",
) -> dict[str, Path]:
    """Resolve executable grants, rejecting keys that are not bare command names.

    A key becomes the final component of a mount destination under
    :data:`_SANDBOX_EXECUTABLE_DIR`, so anything path-like -- a separator, a
    traversal segment, an empty string -- would aim the bind somewhere the
    caller does not own. Rejecting it here keeps the destination decision
    entirely inside this module.
    """
    if not executables:
        return {}

    normalized: dict[str, Path] = {}
    for name, source in executables.items():
        if not name or "/" in name or name in (".", ".."):
            raise ValueError(
                f"SandboxPolicy.executables key must be a bare command name; got {name!r}"
            )
        normalized[name] = Path(source).resolve()
    return normalized


def _normalize_bind_map(
    binds: "Mapping[Path, Path] | None", *, spelled: bool = False
) -> dict[Path, Path]:
    """Normalise destination -> host source grants, keyed by in-sandbox destination.

    The source is always resolved. The destination is resolved too, unless *spelled* is set:
    then it keeps the caller's spelling, so a path reached through a symlink is also bound at
    the name the caller uses for it (REQ-PIPELINE-153), which resolving would lose.
    """
    if not binds:
        return {}
    return {
        _normalize_destination(destination, spelled=spelled): Path(source).resolve()
        for destination, source in binds.items()
    }


def _normalize_destination(destination: Path, *, spelled: bool) -> Path:
    """Resolve a bind destination, or only lexically normalise a spelled one.

    Raises:
        ValueError: When a spelled destination is not absolute, since it would then be
            resolved against the engine's working directory rather than the sandbox root.
    """
    if not spelled:
        return Path(destination).resolve()
    if not os.path.isabs(destination):
        raise ValueError(f"a spelled bind destination must be absolute; got {destination!r}")
    return Path(os.path.normpath(destination))


def sandbox_available(*, refresh: bool = False) -> bool:
    """Return whether a usable sandbox mechanism is present on this host.

    Probes ``bwrap`` end-to-end rather than merely checking the binary exists:
    a kernel with unprivileged user namespaces disabled has the binary but
    cannot build a namespace, and that difference must surface here.

    The verdict is cached for the life of the process: the probe spawns a real
    namespace and is far too costly to repeat per extension spawn, and the
    host capability it measures does not change under a running engine.

    Args:
        refresh: Re-run the probe instead of reusing the cached verdict. Used
            by tests that manipulate ``PATH`` to simulate a host without
            bubblewrap.
    """
    global _availability_cache
    if _availability_cache is not None and not refresh:
        return _availability_cache
    _availability_cache = _probe_sandbox()
    return _availability_cache


def _probe_sandbox() -> bool:
    """Run the end-to-end bubblewrap probe, uncached."""
    executable = shutil.which(_BWRAP_COMMAND)
    if executable is None:
        return False
    probe_argv = [executable]
    for base_path in _BASE_RUNTIME_PATHS:
        probe_argv += ["--ro-bind-try", base_path, base_path]
    probe_argv += ["--unshare-all", "--clearenv", "--", "/usr/bin/env", "true"]
    try:
        probe = subprocess.run(probe_argv, capture_output=True, timeout=10)
    except (OSError, subprocess.SubprocessError):
        return False
    return probe.returncode == 0


def _unavailable_remedy() -> str:
    """Return the shared, distribution-specific remedy for an unusable sandbox.

    Imported lazily because `sandbox_prerequisite` builds on this module's probe.
    """
    from artalized_pipeline import sandbox_prerequisite

    return sandbox_prerequisite.prerequisite_hint(sandbox_prerequisite.detect_distribution_family())


def require_sandbox_available() -> None:
    """Raise unless this host can actually establish a sandbox.

    The engine calls this once at startup under ``enforced`` mode so a host
    that cannot confine extension code refuses to start, rather than accepting
    a pipeline and failing at its first extension node. The end-to-end probe
    catches the case :func:`resolve_sandbox_executable` cannot: ``bwrap`` is
    installed but the kernel denies unprivileged user namespaces, which is the
    common hardened-kernel and container-in-container configuration.

    Raises:
        SandboxUnavailableError: When no usable sandbox can be established.
    """
    resolve_sandbox_executable()
    if sandbox_available():
        return
    raise SandboxUnavailableError(_unavailable_remedy())


def resolve_sandbox_executable() -> str:
    """Return the absolute ``bwrap`` path, or raise when it is absent.

    Raises:
        SandboxUnavailableError: When ``bwrap`` is not on ``PATH``.
    """
    executable = shutil.which(_BWRAP_COMMAND)
    if executable is None:
        raise SandboxUnavailableError(_unavailable_remedy())
    return executable


def build_sandbox_argv(
    policy: SandboxPolicy,
    argv: Sequence[str],
    *,
    executable: str | None = None,
    environment_descriptor: int | None = None,
) -> list[str]:
    """Wrap ``argv`` in a ``bwrap`` invocation enforcing ``policy``.

    The mount table is built additively: nothing is visible inside the sandbox
    unless a bind below places it there.

    Network-grant scope
    -------------------

    Without a grant the sandbox gets its own empty network namespace and has
    no reach at all. A grant is implemented by *omitting* ``--unshare-net``,
    which leaves the execution in the host's network namespace. Its scope is
    therefore host network reach -- outbound egress, but also ``127.0.0.1``
    and the host's private interfaces, so an engine service bound to loopback
    is reachable from a granted execution and must authenticate its callers on
    its own (REQ-SECURITY-001) rather than treat namespace membership as
    trust. Narrowing a grant to egress-only needs a userspace network stack
    (``pasta``/``slirp4netns``) inside a private namespace; that is a
    deliberate future step rather than something bubblewrap can express, and
    it would add a second hard host prerequisite.

    Executable-grant venv reach
    ---------------------------

    A granted executable that resolves to a venv console-script needs its
    interpreter and ``site-packages`` reachable, not just the script file --
    see the venv-root bind mount below, and :class:`SandboxUnsupportedExecutableError`
    for the one shape of venv install (editable) that is refused outright
    rather than partially supported. A ``uv venv``-created venv's interpreter
    is itself commonly a symlink to a shared toolchain outside the venv; see
    the toolchain-root bind below (:func:`_external_toolchain_roots`) for how
    that real interpreter binary is additionally reached (bug-026).

    Args:
        policy: The capability set for this execution.
        argv: The command to run inside the sandbox, already resolved to an
            executable and its arguments.
        executable: The ``bwrap`` path to build the vector around. Defaults to
            resolving it on this host. Injecting it keeps argv construction --
            which is pure string assembly and asserts the engine's *intent* to
            confine -- testable on a host with no bubblewrap installed, so the
            structural tests do not silently skip alongside the behavioural
            ones.
        environment_descriptor: An open file with the options of
            :func:`_environment_options`, which ``bwrap`` reads instead of
            finding them in the vector. Every user of the host can read the
            arguments of a process, and the environment holds credentials, so
            each launch passes it.

    Returns:
        The full argument vector to spawn, beginning with the ``bwrap`` path.

    Raises:
        SandboxUnavailableError: When ``bwrap`` is not installed.
        SandboxError: When the policy is internally inconsistent.
        SandboxUnsupportedExecutableError: When a granted executable resolves
            to an editable install inside a venv.
    """
    if not argv:
        raise SandboxError("cannot sandbox an empty command")

    args: list[str] = [executable if executable is not None else resolve_sandbox_executable()]

    # Namespace isolation. The sandbox gets its own user, IPC, PID, UTS, and
    # cgroup namespaces; the network namespace is unshared unless granted.
    args += [
        "--unshare-user",
        "--unshare-ipc",
        "--unshare-pid",
        "--unshare-uts",
        "--unshare-cgroup-try",
    ]
    # Omitted only under an explicit grant, which leaves the execution in the
    # host network namespace -- see "Network-grant scope" above for what that
    # does and does not confine.
    if not policy.network:
        args += ["--unshare-net"]

    # Reap the sandbox when the engine dies so a crashed run never strands a
    # live extension process on the host.
    args += ["--die-with-parent"]

    # Detach from the controlling terminal. Without this a sandboxed process
    # could push characters into the engine operator's terminal input queue
    # via TIOCSTI and escape confinement by driving the shell that owns it.
    args += ["--new-session"]

    # Drop the engine's entire environment; only explicit injections survive.
    args += ["--clearenv"]

    for base_path in _BASE_RUNTIME_PATHS:
        args += ["--ro-bind-try", base_path, base_path]
    for etc_entry in _BASE_RUNTIME_ETC_ENTRIES:
        args += ["--ro-bind-try", etc_entry, etc_entry]
    if policy.network:
        for etc_entry in _NETWORK_ETC_ENTRIES:
            args += ["--ro-bind-try", etc_entry, etc_entry]

    # Private kernel and device filesystems. ``--dev`` supplies a minimal
    # device set (null, zero, random, tty) and deliberately omits block
    # devices, so raw host disks are unreachable.
    args += ["--proc", "/proc", "--dev", "/dev"]

    # A private /tmp keeps temp files written by one execution invisible to
    # the host and to concurrently running extensions.
    args += ["--tmpfs", "/tmp", "--tmpfs", "/var/tmp"]

    args += ["--bind", str(policy.workspace_root), str(policy.workspace_root)]
    for writable in policy.writable_paths:
        args += ["--bind-try", str(writable), str(writable)]
    # Granted repository paths (checkouts, git directories, worktrees) and their spelled
    # aliases are bound strictly: a checkout that vanished fails the node loudly instead of
    # leaving it with a silently absent repository (REQ-PIPELINE-153).
    for destination, source in sorted(policy.writable_binds.items()):
        args += ["--bind", str(source), str(destination)]
    # ``-try``: a tool folder that vanished since it was checked must not fail the step.
    for source, destination in _tool_folder_binds(policy.tool_folders):
        args += ["--ro-bind-try", str(source), str(destination)]
    for readable in policy.readable_paths:
        args += ["--ro-bind-try", str(readable), str(readable)]

    # A granted unix socket is bound strictly (``--ro-bind``, not ``-try``) so
    # a socket that vanished fails loudly instead of leaving the node with a
    # silently signing-less sandbox. Connecting to a unix socket works through
    # a read-only bind.
    for destination, source in sorted(policy.socket_binds.items()):
        args += ["--ro-bind", str(source), str(destination)]
    for destination, source in sorted(policy.file_binds.items()):
        args += ["--ro-bind", str(source), str(destination)]

    # A granted executable that is a venv console-script has an absolute
    # shebang naming its own venv's interpreter (``#!<venv>/bin/python``) and
    # typically needs that venv's ``site-packages`` to import anything at all.
    # Binding only the script (below) leaves both unreachable inside the
    # sandbox's mount namespace, so the interpreter fails with a bare ENOENT
    # that is indistinguishable from "capability not granted" (bug-023).
    # Detect that case here and additionally bind the venv's root read-only at
    # its own real path -- not the synthesized executable-grant name -- so the
    # interpreter resolves itself and its site-packages exactly as it would
    # unsandboxed. Roots are deduplicated so two granted executables sharing
    # one venv bind it only once.
    #
    # Binding the venv root is not always enough: a ``uv venv``-created venv's
    # ``bin/python`` is itself a symlink to a shared toolchain living outside
    # the venv, so the real interpreter binary is still unbound and exec still
    # fails (bug-026). When that is the shape, additionally bind the resolved
    # toolchain root(s) read-only -- see :func:`_external_toolchain_roots` -- again
    # deduplicated so two grants sharing one shared toolchain bind it once.
    #
    # An *editable* install cannot be fixed this way: its package source lives
    # outside the venv at an arbitrary host path, so it is refused outright
    # rather than left to fail confusingly at import time inside the sandbox
    # -- see :class:`SandboxUnsupportedExecutableError` for why that refusal
    # is a deliberate boundary rather than a gap to close later.
    venv_roots: list[Path] = []
    toolchain_roots: list[Path] = []
    for name, source in sorted(policy.executables.items()):
        interpreter = _shebang_interpreter(source)
        if interpreter is None:
            continue
        venv_root = _venv_root(interpreter)
        if venv_root is None:
            continue
        editable_dist_info = _editable_dist_info_for_command(venv_root, name)
        if editable_dist_info is not None:
            raise SandboxUnsupportedExecutableError(
                f"granted executable {name!r} (resolved to {source}) is an "
                f"editable install ({editable_dist_info.name} in {venv_root}); "
                "editable installs are not supported for sandboxed executable "
                "grants -- install a regular (non-editable) build of the "
                "package, or set ARTALIZED_SANDBOX=disabled if this is a "
                "trusted development workflow that does not need confinement."
            )
        if venv_root not in venv_roots:
            venv_roots.append(venv_root)
        for toolchain_root in _external_toolchain_roots(interpreter, venv_root):
            if toolchain_root not in toolchain_roots:
                toolchain_roots.append(toolchain_root)
    for venv_root in venv_roots:
        args += ["--ro-bind-try", str(venv_root), str(venv_root)]
    for toolchain_root in toolchain_roots:
        args += ["--ro-bind-try", str(toolchain_root), str(toolchain_root)]

    # Bound last so the destination directory is materialised after the base
    # runtime, and bound under a synthesized name so the command resolves on
    # the baseline PATH regardless of what the host called the file.
    for name, source in sorted(policy.executables.items()):
        args += [
            "--ro-bind-try",
            str(source),
            f"{_SANDBOX_EXECUTABLE_DIR}/{name}",
        ]

    # Last of the mounts, so that no grant above shows one of these files after all.
    for destination, source in sorted(owner_file_binds(policy.workspace_root).items()):
        args += ["--ro-bind", str(source), str(destination)]

    if environment_descriptor is None:
        args += _environment_options(policy)
    else:
        args += ["--args", str(environment_descriptor)]

    args += ["--chdir", str(policy.exec_cwd)]
    args += ["--"]
    args += list(argv)
    return args


def _environment_options(policy: SandboxPolicy) -> list[str]:
    options: list[str] = []
    for key, value in sorted(policy.sandbox_env().items()):
        options += ["--setenv", key, value]
    return options


def _nameless_file() -> BinaryIO:
    """Open a file that no other process can find by name, for options that hold credentials.

    It is in memory. Python builds made for an old C library, such as the Python 3.12.7 of uv,
    have no `memfd_create`; there it is a file that is deleted while it is open, on the memory
    file system when the host has one.
    """
    if hasattr(os, "memfd_create"):
        return os.fdopen(os.memfd_create("sandbox-environment"), "w+b")
    in_memory = os.access(_SHARED_MEMORY_DIR, os.W_OK | os.X_OK)
    return tempfile.TemporaryFile(dir=_SHARED_MEMORY_DIR if in_memory else None)


@contextlib.contextmanager
def _confined_command(
    policy: SandboxPolicy, argv: Sequence[str]
) -> Iterator[tuple[list[str], tuple[int, ...]]]:
    """Yield the command that runs ``argv`` confined, and the descriptors to pass to it."""
    with _nameless_file() as environment_file:
        environment_file.write(
            b"".join(os.fsencode(option) + b"\0" for option in _environment_options(policy))
        )
        environment_file.seek(0)
        descriptor = environment_file.fileno()
        yield build_sandbox_argv(policy, argv, environment_descriptor=descriptor), (descriptor,)


def _clamp_to_inherited_hard_limit(resource_id: int, requested: int) -> int:
    """Return ``requested`` lowered to the hard limit this process already carries.

    An unprivileged process may lower a hard limit but never raise it, so a request
    above the inherited ceiling cannot be honoured; the inherited ceiling already
    bounds the whole subtree, which is the strongest guarantee available.
    """
    _, inherited_hard = resource.getrlimit(resource_id)
    return requested if inherited_hard == resource.RLIM_INFINITY else min(requested, inherited_hard)


def _clamp_cpu_limit(cpu_seconds: int) -> tuple[int, int]:
    """Return the ``(soft, hard)`` ``RLIMIT_CPU`` pair, the soft limit one second below the hard one.

    Both are clamped to the inherited hard limit; the soft limit keeps its second of
    headroom below a clamped hard limit so the catchable ``SIGXCPU`` still precedes
    the unmaskable ``SIGKILL`` whenever the ceiling is above one second.
    """
    hard = _clamp_to_inherited_hard_limit(resource.RLIMIT_CPU, cpu_seconds + 1)
    soft = min(cpu_seconds, max(hard - 1, 1))
    return soft, hard


def _out_of_memory_score() -> bytes | None:
    """Return the out-of-memory score of an execution, or None where the host has no such score."""
    try:
        own_score = int(_OWN_OUT_OF_MEMORY_SCORE.read_text())
    except (OSError, ValueError):
        return None
    score = min(own_score + _OUT_OF_MEMORY_SCORE_RAISE, _HIGHEST_OUT_OF_MEMORY_SCORE)
    return str(score).encode()


def _set_out_of_memory_score(score: bytes) -> None:
    """Set the score of the calling process; everything it starts inherits it.

    Best effort: an execution without the score still runs, it only loses its place in the order
    in which the kernel ends processes.
    """
    with contextlib.suppress(OSError):
        descriptor = os.open(_OWN_OUT_OF_MEMORY_SCORE, os.O_WRONLY | os.O_CLOEXEC)
        try:
            os.write(descriptor, score)
        finally:
            os.close(descriptor)


def build_rlimit_preexec(
    limits: SandboxLimits, step_group_descriptor: int | None = None
) -> Callable[[], None]:
    """Return a ``preexec_fn`` applying the configured ``limits`` as POSIX rlimits.

    With ``step_group_descriptor`` (see ``StepGroup.open_for_joining``) the
    process joins that control group, which carries the memory limit of the
    whole execution, and gets no address-space cap. Without it ``RLIMIT_AS`` is
    the memory limit. A limit that is not configured sets no rlimit, so what
    the engine itself inherited stays in force.

    It also raises the out-of-memory score above the engine's, so that the
    kernel ends the execution and not the server when memory runs out. Raising
    needs no privileges.

    Applied to the ``bwrap`` process itself. Rlimits survive ``exec`` and are
    inherited by every descendant, so each process in the sandbox runs under
    these ceilings.

    What this does and does not bound
    ---------------------------------

    ``RLIMIT_CPU`` and ``RLIMIT_AS`` are *per-process*: a forked child
    inherits the limit value but starts with its own CPU counter and its own
    address space, so ``n`` processes may consume up to ``n`` times either
    ceiling. They bound a single runaway process, **not** a runaway process
    tree, and an extension that forks is not held to a total by them.

    The control group carries a memory limit for the tree, and the engine's
    wall-clock guard one for its elapsed time: it kills the whole process group
    (:func:`guard_wall_clock`, :func:`run_sandboxed`), so with a wall-clock
    limit a fork-bombing extension is still terminated in full.

    ``RLIMIT_NPROC`` deliberately is *not* set here. It would be the obvious
    way to cap the fan-out, but it is counted per real UID across the whole
    host rather than per execution, so it would be shared with the engine and
    every concurrent run; and setting it on the ``bwrap`` process makes
    unprivileged user-namespace creation fail with ``EAGAIN`` below a
    host-dependent threshold, breaking the sandbox outright. A per-execution
    CPU or process-count bound would need ``cpu.max`` and ``pids.max`` of the
    control group, which are not used.

    A limit above the hard ceiling the launching process already inherited is
    lowered to that ceiling rather than refused, so a sandboxed process that
    itself launches sandboxed work (a throwaway server started by a script node,
    which then spawns a pack generator) keeps working under the outer bound.

    ``RLIMIT_CPU`` is set with a soft limit one second below the hard limit so
    the kernel first delivers a catchable ``SIGXCPU`` and then an
    unmaskable ``SIGKILL``, denying a runaway extension the chance to trap the
    signal and continue burning CPU.
    """

    # Resolved here, in the parent, before the fork. A rlimit cannot be raised
    # above the hard ceiling the process inherited, so a launch nested inside an
    # already-limited process (a throwaway server started from a script node, which
    # then spawns its own generator) must be clamped to that ceiling. Doing the
    # arithmetic in the parent also keeps the child's preexec function free of any
    # step that can fail: CPython reports every exception raised there only as the
    # opaque "Exception occurred in preexec_fn", hiding which call failed and why.
    rlimits: list[tuple[int, tuple[int, int]]] = []
    if limits.cpu_seconds is not None:
        rlimits.append((resource.RLIMIT_CPU, _clamp_cpu_limit(limits.cpu_seconds)))
    if limits.memory_bytes is not None and step_group_descriptor is None:
        cap = _clamp_to_inherited_hard_limit(resource.RLIMIT_AS, limits.memory_bytes)
        rlimits.append((resource.RLIMIT_AS, (cap, cap)))
    out_of_memory_score = _out_of_memory_score()

    def _apply_limits() -> None:
        if out_of_memory_score is not None:
            _set_out_of_memory_score(out_of_memory_score)
        for resource_id, values in rlimits:
            resource.setrlimit(resource_id, values)
        if step_group_descriptor is not None:
            os.write(step_group_descriptor, b"0")
        # Start a new process group so a wall-clock kill can signal the whole
        # sandboxed process tree rather than only its root.
        os.setsid()

    return _apply_limits


@contextlib.contextmanager
def _limited_launch(
    limits: SandboxLimits,
) -> Iterator[tuple[Callable[[], None], "memory_control_group.StepGroup | None"]]:
    """Yield the ``preexec_fn`` and the control group for one spawn made inside the block.

    The group is None where it cannot be created; a configured memory limit is
    then an address-space cap. A spawn that fails leaves no group behind.
    """
    group = memory_control_group.StepGroup.create(limits.memory_bytes)
    if group is None:
        yield build_rlimit_preexec(limits), None
        return
    descriptor: int | None = None
    try:
        descriptor = group.open_for_joining()
        yield build_rlimit_preexec(limits, descriptor), group
    except BaseException:
        group.remove()
        raise
    finally:
        if descriptor is not None:
            os.close(descriptor)


def classify_limit_failure(returncode: int) -> str | None:
    """Map a terminating signal to the resource limit that produced it.

    ``RLIMIT_CPU`` expiry delivers ``SIGXCPU``. Two encodings must be handled:
    a signal-terminated direct child reports a negative return code, while
    ``bwrap`` -- which is the direct child and acts as init inside the PID
    namespace -- relays its own child's signal death as the shell convention
    ``128 + signum``.

    An ``RLIMIT_AS`` breach normally manifests as the program's own allocation
    failure rather than a signal, so a memory verdict is inferred by the caller
    from the captured output instead of here.

    Args:
        returncode: A process return code.

    Returns:
        ``"cpu"`` when the code indicates CPU exhaustion, else ``None``.
    """
    if returncode in (-signal.SIGXCPU, 128 + signal.SIGXCPU):
        return "cpu"
    return None


# Diagnostics a runtime emits when an RLIMIT_AS ceiling denies an allocation.
# An address-space breach is reported by the program rather than by a signal,
# so the verdict is drawn from its output.
# Every marker names an allocation failure specifically. A bare "killed" is
# deliberately absent: it appears in far too many unrelated failures, and a
# misattributed limit is worse than an unattributed one.
_MEMORY_EXHAUSTION_MARKERS: tuple[str, ...] = (
    "cannot allocate memory",
    "out of memory",
    "memoryerror",
    "std::bad_alloc",
    "javascript heap out of memory",
    "fatal error: reached heap limit",
)


def indicates_memory_exhaustion(output: str) -> bool:
    """Return whether ``output`` shows the execution hit its memory ceiling."""
    lowered = output.lower()
    return any(marker in lowered for marker in _MEMORY_EXHAUSTION_MARKERS)


class ExecutionExitCode(int):
    """The exit code of an execution that also tells whether it ran under an address-space cap.

    The limit is decided per launch, so it travels with the result to whatever classifies the
    failure.
    """

    address_space_capped: bool

    def __new__(cls, returncode: int, *, address_space_capped: bool) -> "ExecutionExitCode":
        code = super().__new__(cls, returncode)
        code.address_space_capped = address_space_capped
        return code


def shows_address_space_breach(returncode: int, output: str) -> bool:
    """Return whether a failed execution's ``output`` shows it hit the address-space cap.

    Only for an execution that ran under that cap. A control group reports a
    breach itself, and an execution without a memory limit has none to breach,
    so output that mentions memory is then the program's own.
    """
    capped = getattr(returncode, "address_space_capped", False)
    return capped and indicates_memory_exhaustion(output)


def _terminate_process_group(pid: int) -> None:
    """Kill the sandbox's entire process group, ignoring an already-dead group.

    :func:`build_rlimit_preexec` puts the sandbox in its own session, so
    signalling the group reaches every process the extension spawned rather
    than only ``bwrap`` itself.
    """
    try:
        os.killpg(os.getpgid(pid), signal.SIGKILL)
    except (ProcessLookupError, PermissionError):
        pass


# Marks every process of one unconfined execution: a child inherits the variable, so a process
# that left the execution's process group (an agent's shell commands each run in a session of
# their own) is still found when the execution ends. A confined execution needs no mark, its
# pid namespace ends with it.
EXTENSION_TOKEN_ENV_VAR = "ARTALIZED_EXTENSION_TOKEN"
_PROC_ROOT = Path("/proc")
# A process may fork while it is being ended, so the sweep repeats until it finds nothing.
_END_PROCESSES_MAX_SWEEPS = 25
_END_PROCESSES_SWEEP_SECONDS = 0.02


class _LiveProcess(NamedTuple):
    """The launch of an execution: what ends everything it started, and how it is limited.

    Its environment mark and its control group end what it started.
    """

    token: str | None
    group: "memory_control_group.StepGroup | None"
    limits: SandboxLimits

    @property
    def address_space_capped(self) -> bool:
        return self.group is None and self.limits.memory_bytes is not None


# Every agent or script process this engine spawned and has not seen exit. Each runs in its own session (`build_rlimit_preexec`), so a signal to the
# engine never reaches it: the engine must end those processes itself when the server
# terminates it. Weak references keep a finished process from being held alive by the registry.
_live_processes: "weakref.WeakKeyDictionary" = weakref.WeakKeyDictionary()
_live_processes_lock = threading.Lock()


def track_live_process(
    process,
    limits: SandboxLimits,
    *,
    token: str | None = None,
    group: "memory_control_group.StepGroup | None" = None,
):
    """Record a spawned extension process so the engine can end everything it started.

    ``token`` marks an unconfined execution, ``group`` is its control group if it has one.

    Returns ``process`` unchanged so a spawn site can wrap its result in place.
    """
    with _live_processes_lock:
        _live_processes[process] = _LiveProcess(token, group, limits)
    return process


def exit_code_of(process) -> ExecutionExitCode:
    """Return the exit code of an exited extension process, with the cap it ran under."""
    with _live_processes_lock:
        live = _live_processes.get(process)
    return ExecutionExitCode(
        process.returncode, address_space_capped=live is not None and live.address_space_capped
    )


def _read_process(entry: Path) -> tuple[int, bytes] | None:
    """Return a running process's parent pid and environment, or None when it is gone or a zombie."""
    try:
        state, parent = (entry / "stat").read_text(errors="replace").rsplit(")", 1)[1].split()[:2]
        environment = (entry / "environ").read_bytes()
    except (OSError, ValueError, IndexError):
        return None
    return None if state == "Z" else (int(parent), environment)


def _processes_of_token(token: str) -> set[int]:
    """Return the running processes carrying *token* and every descendant of one."""
    mark = f"{EXTENSION_TOKEN_ENV_VAR}={token}".encode()
    children: dict[int, list[int]] = {}
    pending: list[int] = []
    for entry in _PROC_ROOT.glob("[0-9]*"):
        process = _read_process(entry)
        if process is None:
            continue
        parent, environment = process
        children.setdefault(parent, []).append(int(entry.name))
        if mark in environment.split(b"\0"):
            pending.append(int(entry.name))
    found: set[int] = set()
    while pending:
        pid = pending.pop()
        if pid not in found:
            found.add(pid)
            pending.extend(children.get(pid, ()))
    return found


def end_started_processes(process) -> None:
    """End every process an execution started, whatever process group it is in.

    Its control group, where it has one, holds all of them and is removed here. Without a group,
    an unconfined execution is swept by its mark: a process that cleared its environment is
    reached only while a marked ancestor of it still runs. Does nothing for a process this module
    did not spawn.
    """
    with _live_processes_lock:
        live = _live_processes.get(process)
    if live is None:
        return
    if live.group is not None:
        live.group.remove()
    if live.token is not None:
        _end_marked_processes(live.token)


def _end_marked_processes(token: str) -> None:
    """End the running processes that carry *token* and their descendants."""
    for _ in range(_END_PROCESSES_MAX_SWEEPS):
        running = _processes_of_token(token)
        if not running:
            return
        for pid in running:
            with contextlib.suppress(ProcessLookupError, PermissionError):
                os.kill(pid, signal.SIGKILL)
        time.sleep(_END_PROCESSES_SWEEP_SECONDS)


def _raise_if_ended_for_memory(process) -> None:
    """Raise when the kernel ended the execution for memory, as its control group recorded it."""
    with _live_processes_lock:
        live = _live_processes.get(process)
    if live is None or live.group is None:
        return
    if live.group.ended_for_memory_outside_the_group():
        raise HostMemoryExhausted
    if live.limits.memory_bytes is not None and live.group.exceeded_memory_limit():
        raise SandboxLimitExceeded(
            "memory",
            f"all processes of the execution together used more than the configured "
            f"{live.limits.memory_bytes // (1024 * 1024)} MB of memory and were ended",
        )


def _has_exited(process) -> bool:
    """Whether a tracked ``subprocess.Popen`` or asyncio process has exited."""
    poll = getattr(process, "poll", None)
    if poll is not None:
        return poll() is not None
    return process.returncode is not None


def terminate_live_process_groups() -> int:
    """Kill the process group of every tracked extension process still running.

    Returns:
        The number of groups signalled.
    """
    with _live_processes_lock:
        processes = list(_live_processes)
    signalled = 0
    for process in processes:
        if not _has_exited(process):
            end_started_processes(process)
            _terminate_process_group(process.pid)
            signalled += 1
    return signalled


def end_extension_processes_on_sigterm(before_exit: Callable[[], None] | None = None) -> None:
    """Make a SIGTERM to this engine end its agent and script process groups first.

    The server ends a cancelled or timed-out run by signalling the engine; without this
    handler the engine dies and the extension processes, each in its own session, keep
    running. The handler then restores the default disposition and re-delivers the
    signal, so the engine still exits as a SIGTERM death, exactly as before.

    *before_exit* runs after the process groups ended and before the engine dies
    (REQ-PIPELINE-134: the run keeps its session store and records its workspace);
    it is best effort, so an exception in it never keeps the engine alive.
    """

    def _handle_sigterm(signal_number: int, _frame) -> None:
        terminate_live_process_groups()
        if before_exit is not None:
            with contextlib.suppress(Exception):
                before_exit()
        signal.signal(signal_number, signal.SIG_DFL)
        os.kill(os.getpid(), signal_number)

    signal.signal(signal.SIGTERM, _handle_sigterm)


# Line-buffer ceiling for the asyncio pipes of a spawned extension. asyncio's
# 64 KiB default makes `readline()` raise on any single line longer than that, so
# a script printing one large line (a JSON document, a stream-json event) failed
# its node with "Separator is not found, and chunk exceed the limit".
STREAM_LINE_LIMIT_BYTES = 64 * 1024 * 1024


async def spawn_sandboxed(
    argv: Sequence[str],
    policy: SandboxPolicy,
    *,
    stdin: int | None = None,
    stdout: int | None = subprocess.PIPE,
    stderr: int | None = subprocess.PIPE,
) -> "asyncio.subprocess.Process":
    """Spawn ``argv`` confined by ``policy`` as an asyncio subprocess.

    The returned process is the ``bwrap`` root of the sandbox. Callers stream
    its pipes as usual and must wrap the streaming await in
    :func:`guard_wall_clock`, which enforces a configured time limit and ends
    what the execution left behind.

    Raises:
        SandboxUnavailableError: When the sandbox mechanism is unusable.
    """
    with (
        _confined_command(policy, argv) as (sandbox_argv, descriptors),
        _limited_launch(policy.limits) as (preexec, group),
    ):
        process = await asyncio.create_subprocess_exec(
            *sandbox_argv,
            stdin=stdin,
            stdout=stdout,
            stderr=stderr,
            env={},
            pass_fds=descriptors,
            preexec_fn=preexec,
            limit=STREAM_LINE_LIMIT_BYTES,
        )
        return track_live_process(process, policy.limits, group=group)


class WallClockBudget:
    """The elapsed-time budget of one execution, excluding human-wait time.

    The wall-clock ceiling bounds how long an extension may *run*, not how
    long a human may take to answer it. A node paused on the engine's own
    human-in-the-loop channel is not consuming anything, and terminating it on
    an elapsed-time deadline would contradict the platform's "Human-in-the-Loop
    by Design" principle, under which such a wait ends only through resolution
    or explicit run cancellation.

    This object draws that line: :meth:`pause` marks a window as engine-
    mediated human-wait time, and the time inside it is credited back so it
    never counts against the ceiling. Pauses nest, so an outer watcher and an
    inner handler may both mark the same wait without double-crediting it.

    Without a limit (``None``) the budget never expires.
    """

    def __init__(
        self,
        limit_seconds: float | None,
        *,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._limit_seconds = limit_seconds
        self._clock = clock
        self._started_at = clock()
        self._credited_seconds = 0.0
        self._paused_at: float | None = None
        self._pause_depth = 0

    @property
    def limit_seconds(self) -> float | None:
        """Return the running-time ceiling this budget enforces, None when there is none."""
        return self._limit_seconds

    @property
    def paused(self) -> bool:
        """Whether the execution is currently inside a human-wait window."""
        return self._pause_depth > 0

    def begin_pause(self) -> None:
        """Start (or nest inside) a human-wait window."""
        self._pause_depth += 1
        if self._pause_depth == 1:
            self._paused_at = self._clock()

    def end_pause(self) -> None:
        """Close the innermost human-wait window, crediting its duration back.

        Tolerates an unmatched call so a resume signal that arrives without a
        recorded pause (a duplicate event, a replayed status transition) never
        corrupts the budget.
        """
        if self._pause_depth == 0:
            return
        self._pause_depth -= 1
        if self._pause_depth == 0 and self._paused_at is not None:
            self._credited_seconds += self._clock() - self._paused_at
            self._paused_at = None

    @contextlib.contextmanager
    def pause(self) -> Iterator[None]:
        """Mark the enclosed block as engine-mediated human-wait time."""
        self.begin_pause()
        try:
            yield
        finally:
            self.end_pause()

    def elapsed_seconds(self) -> float:
        """Return the running time consumed so far, human waits excluded."""
        credited = self._credited_seconds
        if self.paused and self._paused_at is not None:
            credited += self._clock() - self._paused_at
        return (self._clock() - self._started_at) - credited

    def remaining_seconds(self) -> float | None:
        """Return how much of the ceiling is left, never below zero, or None without a ceiling."""
        if self._limit_seconds is None:
            return None
        return max(self._limit_seconds - self.elapsed_seconds(), 0.0)

    def expired(self) -> bool:
        """Whether the ceiling is exhausted and no human wait is in progress."""
        return not self.paused and self.remaining_seconds() == 0.0


async def guard_wall_clock(
    awaitable: Awaitable[_T],
    process: "asyncio.subprocess.Process",
    limits: SandboxLimits,
    *,
    budget: WallClockBudget | None = None,
) -> _T:
    """Await ``awaitable``, killing ``process`` if the wall-clock limit expires.

    The deadline is evaluated against ``budget`` rather than plain elapsed
    time, so a node paused on the engine's human-in-the-loop channel is not
    terminated for a wait the human owns. While the budget is paused the guard
    re-checks periodically instead of holding a deadline, and the deadline
    re-arms from whatever was left the moment the wait ends.

    Args:
        awaitable: The streaming/collection coroutine to bound.
        process: The sandbox root process, killed by process group on expiry.
        limits: Supplies ``wall_clock_seconds`` when no ``budget`` is given.
        budget: An existing budget shared with whatever marks the human-wait
            windows. Defaults to a fresh budget that is never paused, which is
            the plain elapsed-time deadline.

    Whichever way the execution ends, the processes it left behind end with it.

    Returns:
        Whatever ``awaitable`` returns when it completes in time.

    Raises:
        SandboxLimitExceeded: When the limit expires first, or when the
            execution was ended for its memory.
    """
    try:
        result = await _await_within_budget(awaitable, process, limits, budget)
        _raise_if_ended_for_memory(process)
        return result
    finally:
        end_started_processes(process)


async def _await_within_budget(
    awaitable: Awaitable[_T],
    process: "asyncio.subprocess.Process",
    limits: SandboxLimits,
    budget: WallClockBudget | None,
) -> _T:
    """Await ``awaitable`` for :func:`guard_wall_clock`, killing the process group on expiry."""
    effective_budget = budget if budget is not None else WallClockBudget(limits.wall_clock_seconds)
    task: "asyncio.Task[_T]" = asyncio.ensure_future(awaitable)
    try:
        while True:
            timeout = (
                _WALL_CLOCK_PAUSE_POLL_SECONDS
                if effective_budget.paused
                else effective_budget.remaining_seconds()
            )
            try:
                return await asyncio.wait_for(asyncio.shield(task), timeout=timeout)
            except (asyncio.TimeoutError, TimeoutError):
                if task.done():
                    # The work ended meanwhile, or the timeout is its own error.
                    return task.result()
                # A slice expiring is not a breach: it may simply be the
                # re-check of a budget that is paused, or one whose deadline
                # moved because a human wait was credited back mid-slice.
                if not effective_budget.expired():
                    continue
                break
    except BaseException:
        # Includes cancellation of the guard itself: the inner task owns the
        # subprocess pipes, so it must never outlive the guard awaiting it.
        task.cancel()
        raise

    task.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await task
    _terminate_process_group(process.pid)
    try:
        await process.wait()
    except ProcessLookupError:
        pass
    raise SandboxLimitExceeded(
        "wall_clock",
        f"execution exceeded its wall-clock limit of "
        f"{effective_budget.limit_seconds}s of running time (time spent waiting on "
        f"a human response is excluded) and was terminated",
    )


def _budget_slice_seconds(
    budget: WallClockBudget,
    human_wait_probe: "HumanWaitProbe | None",
    abort_probe: "AbortProbe | None" = None,
) -> float | None:
    """Return how long the next collection slice may block, None for until the process ends.

    With no probe at all there is nothing that could move the deadline or end
    the run mid-wait, so the whole remaining budget is one slice. Without a
    time limit there is no deadline to move, so only an ``abort_probe`` slices. A probe caps
    the slice at its poll interval, so a human wait that starts -- or a
    caller-owned ceiling that is breached -- while the process is running is
    noticed while it is still running rather than after it finishes.
    """
    remaining_seconds = budget.remaining_seconds()
    if remaining_seconds is None:
        return None if abort_probe is None else _ABORT_PROBE_POLL_SECONDS
    if human_wait_probe is None and abort_probe is None:
        return remaining_seconds
    if human_wait_probe is not None and budget.paused:
        return _WALL_CLOCK_PAUSE_POLL_SECONDS
    poll_seconds = min(
        interval
        for interval, probe in (
            (_WALL_CLOCK_PAUSE_POLL_SECONDS, human_wait_probe),
            (_ABORT_PROBE_POLL_SECONDS, abort_probe),
        )
        if probe is not None
    )
    return min(remaining_seconds, poll_seconds)


def _apply_human_wait_probe(
    budget: WallClockBudget, human_wait_probe: "HumanWaitProbe | None"
) -> None:
    """Align ``budget``'s pause state with what the probe currently reports.

    A probe that cannot tell (``None``) leaves the state untouched: an
    unreadable status is not evidence that a human wait ended.
    """
    if human_wait_probe is None:
        return
    waiting = human_wait_probe()
    if waiting is None:
        return
    if waiting and not budget.paused:
        budget.begin_pause()
    elif not waiting and budget.paused:
        budget.end_pause()


def _detach_stdin_writer(
    process: subprocess.Popen, input_text: str | None
) -> threading.Thread | None:
    """Hand ``input_text`` to the child from a thread that owns the write end.

    The write end is detached from the ``Popen`` object first, so
    ``communicate`` never touches stdin at all. That is what makes the sliced
    collection version-independent: on CPython below 3.14 a re-entered
    ``communicate`` only registers stdin for writing when it is handed input,
    so a buffer left partly written at a slice boundary would otherwise be
    dropped and the pipe never closed -- the child would block on read forever.
    A dedicated writer instead drains the whole buffer and closes the pipe
    regardless of how many slices the collection takes.
    """
    if input_text is None:
        return None
    write_end = process.stdin
    process.stdin = None

    def _write() -> None:
        try:
            write_end.write(input_text)
        except (BrokenPipeError, OSError, ValueError):
            pass
        finally:
            with contextlib.suppress(BrokenPipeError, OSError, ValueError):
                write_end.close()

    writer = threading.Thread(target=_write, daemon=True)
    writer.start()
    return writer


def _collect_within_budget(
    process: subprocess.Popen,
    budget: WallClockBudget,
    human_wait_probe: "HumanWaitProbe | None",
    abort_probe: "AbortProbe | None" = None,
) -> tuple[str, str]:
    """Collect ``process`` output, bounded by ``budget`` rather than raw time.

    The synchronous counterpart to :func:`guard_wall_clock`: it re-checks the
    probe between slices so time the node run spends at ``hitl_needed`` is
    credited back instead of counting against the ceiling. Re-entering
    ``communicate`` after a timeout resumes the same collection, so slicing
    changes nothing the process observes. Stdin is not this function's
    concern: :func:`_detach_stdin_writer` owns the write end, so no slice ever
    carries input.

    An ``abort_probe`` is sampled at the same slice boundaries, so a ceiling
    only the caller can measure ends the run through the same termination path
    the wall clock uses.

    Raises:
        SandboxLimitExceeded: When the running-time ceiling is exhausted, or
            when ``abort_probe`` reports a breach of a caller-owned ceiling.
    """
    while True:
        try:
            return process.communicate(
                timeout=_budget_slice_seconds(budget, human_wait_probe, abort_probe),
            )
        except subprocess.TimeoutExpired as exc:
            _apply_human_wait_probe(budget, human_wait_probe)
            aborted = abort_probe() if abort_probe is not None else None
            if aborted is not None:
                raise SandboxLimitExceeded("abort", aborted) from exc
            if not budget.expired():
                continue
            raise SandboxLimitExceeded(
                "wall_clock",
                f"execution exceeded its wall-clock limit of "
                f"{budget.limit_seconds}s of running time (time spent waiting "
                f"on a human response is excluded) and was terminated",
            ) from exc


def _run_bounded(
    spawn_argv: Sequence[str],
    policy: SandboxPolicy,
    *,
    env: Mapping[str, str],
    cwd: Path | None,
    input_text: str | None,
    human_wait_probe: "HumanWaitProbe | None" = None,
    abort_probe: "AbortProbe | None" = None,
    token: str | None = None,
    descriptors: tuple[int, ...] = (),
) -> subprocess.CompletedProcess:
    """Run ``spawn_argv`` to completion under this policy's resource ceilings.

    Shared by the confined and unconfined synchronous paths so the ceilings are
    applied in exactly one place. The rlimits and the wall-clock kill need no
    namespace support, so an operator who disabled confinement still keeps
    them; only the mount, network, and environment isolation differ between
    the two callers.

    Args:
        human_wait_probe: Reports whether the execution is currently parked on
            the engine's human-in-the-loop channel. Supplied by the node
            executors that can be paused by a human, so the ceiling excludes
            that wait exactly as the streaming path does.
        abort_probe: Reports a caller-owned ceiling breach that should end the
            execution. Sampled while the process runs, so the breach is caught
            in flight rather than after the damage is done.
        token: The mark ``env`` carries for an unconfined execution, by which
            the processes it leaves behind are ended with it.
        descriptors: Open files that ``spawn_argv`` names.

    Raises:
        SandboxLimitExceeded: When the wall-clock limit expires, when the
            execution was ended for its memory, or when ``abort_probe``
            reports a breach.
    """
    with _limited_launch(policy.limits) as (preexec, group):
        process = subprocess.Popen(
            list(spawn_argv),
            stdin=subprocess.PIPE if input_text is not None else None,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            cwd=str(cwd) if cwd is not None else None,
            env=dict(env),
            pass_fds=descriptors,
            preexec_fn=preexec,
        )
        track_live_process(process, policy.limits, token=token, group=group)
    budget = WallClockBudget(policy.limits.wall_clock_seconds)
    _detach_stdin_writer(process, input_text)
    try:
        stdout, stderr = _collect_within_budget(process, budget, human_wait_probe, abort_probe)
        _raise_if_ended_for_memory(process)
    except SandboxLimitExceeded:
        _terminate_process_group(process.pid)
        process.wait()
        raise
    finally:
        end_started_processes(process)
    return subprocess.CompletedProcess(
        process.args, exit_code_of(process), stdout or "", stderr or ""
    )


def run_sandboxed(
    argv: Sequence[str],
    policy: SandboxPolicy,
    *,
    input_text: str | None = None,
    human_wait_probe: "HumanWaitProbe | None" = None,
    abort_probe: "AbortProbe | None" = None,
) -> subprocess.CompletedProcess:
    """Run ``argv`` confined by ``policy`` and block until it exits.

    The synchronous counterpart to :func:`spawn_sandboxed`, used by the
    non-streaming node paths. Enforces the wall-clock limit itself, killing
    the whole sandbox process group rather than only ``bwrap`` so no
    grandchild survives the timeout. A caller-owned ceiling supplied as
    ``abort_probe`` ends the run through that same kill.

    Raises:
        SandboxLimitExceeded: When the wall-clock limit expires or
            ``abort_probe`` reports a breach.
        SandboxUnavailableError: When the sandbox mechanism is unusable.
    """
    with _confined_command(policy, argv) as (sandbox_argv, descriptors):
        return _run_bounded(
            sandbox_argv,
            policy,
            env={},
            cwd=None,
            input_text=input_text,
            human_wait_probe=human_wait_probe,
            abort_probe=abort_probe,
            descriptors=descriptors,
        )


def _warn_unconfined(policy: SandboxPolicy) -> None:
    """Emit a one-line warning that extension code is running unconfined.

    Names what is actually lost: the mount and network isolation. The
    environment is still an allowlist, never the engine's own.
    Configured limits still apply on this path, so the warning says so.
    """
    print(
        f"warning: sandbox disabled -- running extension code directly on the "
        f"host with an allowlisted environment, an unrestricted filesystem "
        f"and network reach (workspace: {policy.workspace_root}). Configured CPU, "
        f"memory and wall-clock limits still apply. This is unsafe for any "
        f"workspace running untrusted packs.",
        file=sys.stderr,
    )


async def spawn_extension(
    argv: Sequence[str],
    policy: SandboxPolicy,
    *,
    enforced: bool,
    stdin: int | None = None,
    stdout: int | None = subprocess.PIPE,
    stderr: int | None = subprocess.PIPE,
) -> "asyncio.subprocess.Process":
    """Spawn extension code, confined unless an operator disabled the sandbox.

    The streaming counterpart to :func:`run_extension`. Both exist so that the
    confined and unconfined paths are chosen in exactly one place rather than
    at every node-type call site.

    The unconfined path still applies the resource ceilings and still starts
    its own process group. It marks the execution's environment, so
    :func:`guard_wall_clock` ends the processes that left that group too.
    """
    if not enforced:
        _warn_unconfined(policy)
        token = uuid.uuid4().hex
        with _limited_launch(policy.limits) as (preexec, group):
            process = await asyncio.create_subprocess_exec(
                *argv,
                stdin=stdin,
                stdout=stdout,
                stderr=stderr,
                cwd=policy.exec_cwd,
                env={**policy.unconfined_env(), EXTENSION_TOKEN_ENV_VAR: token},
                preexec_fn=preexec,
                limit=STREAM_LINE_LIMIT_BYTES,
            )
            return track_live_process(process, policy.limits, token=token, group=group)
    return await spawn_sandboxed(argv, policy, stdin=stdin, stdout=stdout, stderr=stderr)


def run_extension(
    argv: Sequence[str],
    policy: SandboxPolicy,
    *,
    enforced: bool,
    input_text: str | None = None,
    human_wait_probe: "HumanWaitProbe | None" = None,
    abort_probe: "AbortProbe | None" = None,
) -> subprocess.CompletedProcess:
    """Run extension code to completion, confined unless the sandbox is off.

    The unconfined path keeps the resource ceilings: they need no namespace
    support, so a host that cannot confine an extension can still bound one.
    Without this, disabling confinement would silently remove the last
    protection against a runaway node on exactly the hosts least able to
    absorb it.

    Args:
        human_wait_probe: Passed through to the ceiling enforcement so an
            execution parked on a human is not killed for that wait. Node
            executors that cannot be paused by a human pass nothing.
        abort_probe: Passed through so a ceiling the caller measures itself --
            bytes staged on disk, say -- terminates the execution. Kept on both
            branches so disabling confinement does not disable the ceiling.

    Raises:
        SandboxLimitExceeded: When the wall-clock limit expires or
            ``abort_probe`` reports a breach.
    """
    if not enforced:
        _warn_unconfined(policy)
        token = uuid.uuid4().hex
        return _run_bounded(
            list(argv),
            policy,
            env={**policy.unconfined_env(), EXTENSION_TOKEN_ENV_VAR: token},
            cwd=policy.exec_cwd,
            input_text=input_text,
            human_wait_probe=human_wait_probe,
            abort_probe=abort_probe,
            token=token,
        )
    return run_sandboxed(
        argv,
        policy,
        input_text=input_text,
        human_wait_probe=human_wait_probe,
        abort_probe=abort_probe,
    )


def describe_setup_failure(returncode: int, stderr: str) -> str | None:
    """Return a diagnostic when ``bwrap`` failed to build the namespace.

    Distinguishes a sandbox that could not start from a program that ran and
    exited non-zero, so an infrastructure problem is never misreported as an
    extension bug.

    Two exit codes carry that meaning. ``bwrap`` exits 1 when it cannot build
    the namespace, and 127 when the namespace was built but the program is not
    reachable *inside* it -- the shape an unbound host path takes, where the
    file plainly exists on the host and is invisible to the sandbox. Both are
    confinement problems, and reporting the second as an extension failure sends
    the reader hunting a bug in a script that was never executed. The
    ``bwrap:`` prefix is what keeps a genuine 127 from the extension itself
    (a command it invoked and could not find) out of this branch.
    """
    if returncode not in (_BWRAP_SETUP_FAILURE_EXIT_CODE, _BWRAP_EXEC_FAILURE_EXIT_CODE):
        return None
    if "bwrap:" not in stderr:
        return None
    return stderr.strip()
