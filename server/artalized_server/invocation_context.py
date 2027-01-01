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

"""The invocation-context contract attached to terminal-triggered runs.

A terminal-triggered run carries where the developer launched it from — their
current working directory, git branch, git worktree, and repository root — plus
the server-resolved execution directory (``exec_cwd``). The set is a single,
named, versioned JSON contract persisted in the ``runs.invocation_context``
column and mirrored by a Dart model in the UI (the shared field-name/semantics
source of truth for the UI-side consumer).

Evolution is additive-only:

- ``schema_version`` bumps ONLY on a breaking change (a field removal or a
  semantic change). Adding a new optional field does NOT bump it.
- Consumers ignore unknown fields (forward-compatible) and tolerate missing
  optionals (backward-compatible).
- An absent column on a pre-feature run means "no context".

The server is the authoritative constructor: the client sends normalized facts
only, and the server resolves ``exec_cwd`` against its registered workspace
roots before persisting the contract. The :class:`InvocationContext` dataclass
is mirrored verbatim in ``pipeline/artalized_pipeline/invocation_context.py`` (the engine reads
``exec_cwd`` back on resume) per the same two-writer convention the run schema
follows — the two packages are independent projects that integrate only through
the CLI/subprocess contract, so cross-package imports are avoided. The trigger-time
resolution (:func:`resolve_invocation_context`) lives only here because it is a
server concern.
"""

import json
import os
import subprocess
from collections.abc import Callable
from dataclasses import dataclass

import yaml

from .pack_key_scope import run_start_resolution_scope
from .pack_resolution import pipeline_yaml_path

# Upper bound for the server-side ``git worktree list`` used to verify a worktree.
_WORKTREE_LIST_TIMEOUT_SECONDS: float = 5.0

# Current contract version. Bumps only on a breaking change (field removal or a
# field's semantic redefinition); additive changes leave it untouched.
SCHEMA_VERSION: int = 1


@dataclass(frozen=True)
class InvocationContext:
    """Ambient facts about where a terminal-triggered run was launched.

    Attributes:
        cwd: The caller's absolute current working directory.
        branch: The caller's current git branch, or ``None`` outside a repo.
        worktree: The caller's git worktree root (``git rev-parse
            --show-toplevel``), or ``None`` outside a repo.
        repo_root: The owning repository's main checkout root (the parent of
            ``git rev-parse --git-common-dir``), or ``None`` outside a repo.
            For a linked worktree this maps back to the main checkout.
        exec_cwd: The server-resolved directory the run executes in. ``None``
            until the server resolves it; on a resumed run it is re-supplied to
            the engine so the run lands in the same worktree.
        schema_version: The contract version this instance was authored under.
    """

    cwd: str
    branch: str | None = None
    worktree: str | None = None
    repo_root: str | None = None
    exec_cwd: str | None = None
    schema_version: int = SCHEMA_VERSION

    def to_dict(self) -> dict:
        """Serialise to the canonical contract dict (``schema_version`` first)."""
        return {
            "schema_version": self.schema_version,
            "cwd": self.cwd,
            "branch": self.branch,
            "worktree": self.worktree,
            "repo_root": self.repo_root,
            "exec_cwd": self.exec_cwd,
        }

    def to_json(self) -> str:
        """Serialise to the JSON string persisted in ``runs.invocation_context``."""
        return json.dumps(self.to_dict())

    def with_exec_cwd(self, exec_cwd: str) -> "InvocationContext":
        """Return a copy with ``exec_cwd`` set (server-side resolution result)."""
        return InvocationContext(
            cwd=self.cwd,
            branch=self.branch,
            worktree=self.worktree,
            repo_root=self.repo_root,
            exec_cwd=exec_cwd,
            schema_version=self.schema_version,
        )

    @classmethod
    def from_dict(cls, data: dict) -> "InvocationContext":
        """Build from a contract dict, tolerating missing optionals + extras.

        Unknown keys are ignored (forward-compatible) and every field except
        ``cwd`` defaults when absent (backward-compatible). ``cwd`` falls back
        to an empty string rather than raising so a malformed pre-feature blob
        never crashes a consumer.
        """
        return cls(
            cwd=str(data.get("cwd") or ""),
            branch=data.get("branch"),
            worktree=data.get("worktree"),
            repo_root=data.get("repo_root"),
            exec_cwd=data.get("exec_cwd"),
            schema_version=int(data.get("schema_version", SCHEMA_VERSION)),
        )

    @classmethod
    def from_json(cls, raw: str | None) -> "InvocationContext | None":
        """Parse the persisted JSON string; ``None``/blank/invalid yields ``None``.

        An absent or unparseable column means "no context" — the caller treats
        a ``None`` result as an un-instrumented (pre-feature) run.
        """
        if not raw:
            return None
        try:
            data = json.loads(raw)
        except (json.JSONDecodeError, ValueError):
            return None
        if not isinstance(data, dict):
            return None
        return cls.from_dict(data)


class InvocationContextError(ValueError):
    """Raised when a terminal caller's invocation facts cannot be resolved.

    The primary cause is a caller whose cwd lies under no registered workspace
    root — the point at which REQ-SERVER-027 registration gating applies. The
    trigger handler surfaces this as a structured ``error`` envelope rather than
    silently executing in the registered workspace path.
    """


def _resolve(path: str) -> str:
    """Return the canonical, symlink-resolved absolute form of ``path``."""
    return os.path.realpath(path)


def _is_within(resolved_path: str, resolved_root: str) -> bool:
    """Return whether an already-resolved ``resolved_path`` is contained in ``resolved_root``.

    Containment is a true path-boundary check: the path equals the root or sits
    under ``root + os.sep`` so ``/w/app`` is never treated as contained in a
    registered ``/w/app-two``. Both arguments must already be symlink-resolved.
    """
    return resolved_path == resolved_root or resolved_path.startswith(resolved_root + os.sep)


def longest_prefix_workspace(cwd: str, workspace_roots: list[str]) -> str | None:
    """Return the registered root that is the longest path-ancestor of ``cwd``.

    Both sides are symlink-resolved before comparison, and a match requires a
    true path-boundary containment (``cwd`` equals the root or sits under it)
    so ``/w/app`` never matches a registered ``/w/app-two``. Under nested
    registrations the longest matching root wins, mapping the caller back to
    the most specific owning workspace. Returns ``None`` when ``cwd`` is under
    no registered root.
    """
    resolved_cwd = _resolve(cwd)
    best: str | None = None
    for root in workspace_roots:
        resolved_root = _resolve(root)
        if _is_within(resolved_cwd, resolved_root) and (
            best is None or len(resolved_root) > len(best)
        ):
            best = resolved_root
    return best


def list_git_worktrees(root: str) -> list[str] | None:
    """Return the symlink-resolved worktree paths git lists for the repository at ``root``.

    Runs the server's own ``git worktree list --porcelain`` with every ``GIT_*``
    environment variable removed so nothing inherited can redirect which
    repository is queried. Bare entries are skipped because they are not
    checkouts. Returns ``None`` for any failure (git missing, non-zero exit,
    timeout, no parsable ``worktree`` line): the caller treats ``None`` as "not
    verified" and never falls back to a client-supplied fact.
    """
    environment = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")}
    try:
        completed = subprocess.run(
            ["git", "-C", root, "worktree", "list", "--porcelain"],
            check=False,
            capture_output=True,
            text=True,
            timeout=_WORKTREE_LIST_TIMEOUT_SECONDS,
            env=environment,
        )
    except (OSError, subprocess.SubprocessError):
        return None
    if completed.returncode != 0:
        return None
    worktrees: list[str] = []
    for block in completed.stdout.split("\n\n"):
        lines = block.strip().splitlines()
        if not lines or not lines[0].startswith("worktree ") or "bare" in lines[1:]:
            continue
        worktrees.append(_resolve(lines[0][len("worktree ") :]))
    return worktrees or None


def _verified_outside_worktree(
    resolved_cwd: str,
    claimed_repo_root: str | None,
    workspace_roots: list[str],
    worktree_lister: Callable[[str], list[str] | None],
) -> tuple[str, str] | None:
    """Return ``(registered_root, worktree)`` when git confirms ``resolved_cwd`` is in a linked worktree.

    The registered root's own ``git worktree list`` is the only proof. The
    client's ``repo_root`` merely decides which registered root is asked first;
    it is never evidence. A worktree equal to the registered root is the main
    checkout, which the in-root path already handles, so it is never accepted
    here.
    """
    resolved_roots = [_resolve(root) for root in workspace_roots]
    if claimed_repo_root:
        claimed = _resolve(claimed_repo_root)
        resolved_roots.sort(key=lambda candidate: candidate != claimed)
    for registered_root in resolved_roots:
        listed = worktree_lister(registered_root)
        for worktree in listed or []:
            if worktree != registered_root and _is_within(resolved_cwd, worktree):
                return registered_root, worktree
    return None


def resolve_invocation_context(
    facts: dict,
    workspace_roots: list[str],
    worktree_lister: Callable[[str], list[str] | None] = list_git_worktrees,
) -> InvocationContext:
    """Resolve client-sent normalized facts into a persisted contract.

    The client sends only normalized facts — ``cwd`` (absolute), ``branch``,
    ``worktree`` (``git rev-parse --show-toplevel``), and ``repo_root`` (the
    main checkout, derived from ``git rev-parse --git-common-dir``). The server
    resolves ``exec_cwd`` here: it validates the caller's cwd sits under a
    registered workspace root (longest-prefix match) and sets ``exec_cwd`` to
    the caller's worktree — a worktree under ``<workspace>/.worktrees/`` or the
    workspace root itself — falling back to the cwd when the caller is not in a
    git worktree. All stored paths are symlink-resolved.

    ``exec_cwd`` is constrained to the matched registered workspace root: the
    client-supplied ``worktree`` (its ``git rev-parse --show-toplevel``) is
    always an ancestor of ``cwd`` and, in a nested-git / monorepo-subpackage
    topology, that git toplevel can sit ABOVE the registered root. Persisting it
    verbatim would let the run's execution directory escape the registered
    boundary (REQ-SERVER-027 gating). When the resolved worktree is not
    contained within the matched root, ``exec_cwd`` falls back to the caller's
    ``cwd`` — which the longest-prefix gate already proved contained — so a
    persisted ``exec_cwd`` never escapes the registered workspace.

    The one exception is a linked worktree of a registered repository that lives
    outside the workspace directory. A ``cwd`` under no registered root is
    accepted only when ``worktree_lister`` (the server's own ``git worktree
    list`` of a registered root) names a worktree containing it; the stored
    ``worktree``, ``repo_root`` and ``exec_cwd`` are then the server-verified
    values, never the client's.

    Raises:
        InvocationContextError: When ``cwd`` is absent, or lies under no
            registered workspace root and is not a server-verified linked
            worktree of one (REQ-SERVER-027 gating point).
    """
    cwd = facts.get("cwd")
    if not cwd:
        raise InvocationContextError("invocation context is missing 'cwd'")
    resolved_cwd = _resolve(cwd)
    matched_root = longest_prefix_workspace(cwd, workspace_roots)
    if matched_root is None:
        verified = _verified_outside_worktree(
            resolved_cwd, facts.get("repo_root"), workspace_roots, worktree_lister
        )
        if verified is None:
            raise InvocationContextError(
                f"invocation cwd {cwd!r} is under no registered workspace root"
            )
        verified_root, verified_worktree = verified
        return InvocationContext(
            cwd=resolved_cwd,
            branch=facts.get("branch"),
            worktree=verified_worktree,
            repo_root=verified_root,
            exec_cwd=verified_worktree,
        )
    worktree = facts.get("worktree")
    repo_root = facts.get("repo_root")
    resolved_worktree = _resolve(worktree) if worktree else None
    # The worktree fact is descriptive and stored verbatim, but exec_cwd is the
    # operative execution directory and must never escape the matched root. A
    # worktree above (or outside) the registered root clamps back to the gated cwd.
    if resolved_worktree is not None and _is_within(resolved_worktree, matched_root):
        exec_cwd = resolved_worktree
    else:
        exec_cwd = resolved_cwd
    return InvocationContext(
        cwd=resolved_cwd,
        branch=facts.get("branch"),
        worktree=resolved_worktree,
        repo_root=_resolve(repo_root) if repo_root else None,
        exec_cwd=exec_cwd,
    )


def lock_key_for(context: "InvocationContext | None") -> str | None:
    """Return the worktree path a run with *context* locks, or ``None``.

    Only a run launched from inside a git worktree takes a lock
    (REQ-PLATFORM-058 AC-001): the context must name a ``worktree`` and the
    resolved ``exec_cwd`` must be that worktree. A run with no context, or whose
    cwd was clamped to a non-worktree directory, is unlocked. Shared by the
    runner's acquire and the trigger pre-check so both agree on the key.
    """
    if context is None or context.worktree is None:
        return None
    if context.worktree != context.exec_cwd:
        return None
    return context.worktree


def pipeline_takes_worktree_lock(workspace_path: str, pipeline_config: str) -> bool:
    """Return whether runs of a registered pipeline take the worktree lock.

    *pipeline_config* is the registration's value: a pack address for a pack pipeline or a
    workspace-relative path, resolved against *workspace_path* the way the server reads it.

    ``worktree_lock: false`` under ``pipeline:`` (REQ-CLI-035) declines it; a missing,
    unreadable or malformed file, an absent key and a non-boolean value all keep the
    default of ``True``, because schema validation is the engine's job at load time and
    an unreadable declaration must never silently disable the occupancy guard.
    """
    try:
        with run_start_resolution_scope():
            yaml_path = pipeline_yaml_path(workspace_path, pipeline_config)
        parsed = yaml.safe_load(yaml_path.read_text(encoding="utf-8"))
    except (OSError, yaml.YAMLError):
        return True
    section = parsed.get("pipeline") if isinstance(parsed, dict) else None
    declared = section.get("worktree_lock", True) if isinstance(section, dict) else True
    return declared is not False
