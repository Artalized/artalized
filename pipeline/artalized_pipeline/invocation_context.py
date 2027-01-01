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
mirrors ``server/artalized_server/invocation_context.py`` verbatim (the engine reads
``exec_cwd`` back on resume) per the same two-writer convention the run schema
follows — the two packages are independent projects that integrate only through
the CLI/subprocess contract, so cross-package imports are avoided. The server-only
trigger-time resolution is not mirrored here.
"""

import json
from dataclasses import dataclass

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
