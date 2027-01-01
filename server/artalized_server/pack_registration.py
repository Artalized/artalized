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

"""Registration of a pack declared from a git checkout (REQ-CLI-038).

A pack that a project loads from a git checkout is pinned in the project's
`dependencies.json` by the commit the workspace is tested against. This module
holds the pieces `register_pack` and `deploy_pack` share: the record a
background registration reports through `pack_registration_status`, the checks
that refuse a checkout that does not match what the caller expects, the move of
a checkout to a commit, and the atomic rewrite of the pinned `ref`.

The pin is the only thing written to the declaration. Moving the declared ref
in the repository-tracked file stays a separate, reviewed change: this module
never commits or pushes in the workspace repository.
"""

import json
import os
import shlex
import subprocess
import tempfile
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from pathlib import Path

from artalized_pipeline.config_root import config_root
from artalized_pipeline.host_git import host_git_environment

from .pack_resolution import ReferencedPack, referenced_pack_checkout

_DEPENDENCIES_FILENAME = "dependencies.json"
_GIT_TIMEOUT_SECONDS = 60
_RETAINED_REGISTRATIONS = 50


class PackRegistrationRefusal(Exception):
    """A register or deploy request the server does not start; `code` names why."""

    code: str


class PackCheckoutError(PackRegistrationRefusal):
    """A checkout the caller asked to register or deploy cannot be used as asked."""

    code = "checkout_mismatch"


class PackRegistrationRunningError(PackRegistrationRefusal):
    """A registration of the same project and pack has not finished yet."""

    code = "registration_running"


@dataclass
class PackRegistration:
    """The followable state of one background pack registration.

    `pipelines` grows as each pipeline registers, so a client that polls the
    status prints progress rather than waiting for the end. `moved` is set by
    `deploy_pack` only: the previous and new commit of the moved checkout.
    """

    registration_id: str
    project_id: str
    packs: list[str]
    state: str = "running"
    pipelines: list[str] = field(default_factory=list)
    pipelines_registered: int = 0
    pipeline_errors: list[dict] = field(default_factory=list)
    error: str | None = None
    pinned: list[dict] = field(default_factory=list)
    moved: dict | None = None

    def to_dict(self) -> dict:
        return {
            "type": "pack_registration_status",
            "registration_id": self.registration_id,
            "project_id": self.project_id,
            "packs": list(self.packs),
            "state": self.state,
            "pipelines": list(self.pipelines),
            "pipelines_registered": self.pipelines_registered,
            "pipeline_errors": list(self.pipeline_errors),
            "error": self.error,
            "pinned": list(self.pinned),
            "moved": self.moved,
        }


class PackRegistrationLog:
    """The most recent registrations by id, so a status stays readable after the client left."""

    def __init__(self) -> None:
        self._registrations: dict[str, PackRegistration] = {}

    @contextmanager
    def claim(self, project_id: str, packs: list[str]) -> Iterator[PackRegistration]:
        """Start a registration, refusing one that overlaps a running one (REQ-BUG-042).

        The claim is taken before the block's checks and checkout move, so two requests
        cannot both pass them. A block that raises gives the claim up again.
        """
        running = self._running_overlap(project_id, packs)
        if running is not None:
            raise PackRegistrationRunningError(
                f"Refusing to register: registration {running.registration_id} of "
                f"{', '.join(running.packs) or 'every pack'} is still running for this project. "
                f"Follow it with: artalized pack status {running.registration_id} "
                "and retry when it has finished."
            )
        registration = PackRegistration(uuid.uuid4().hex, project_id, list(packs))
        self._registrations[registration.registration_id] = registration
        while len(self._registrations) > _RETAINED_REGISTRATIONS:
            del self._registrations[next(iter(self._registrations))]
        try:
            yield registration
        except BaseException:
            self._registrations.pop(registration.registration_id, None)
            raise

    def _running_overlap(self, project_id: str, packs: list[str]) -> PackRegistration | None:
        """The running registration that shares a pack with *packs*; an empty list is every pack."""
        return next(
            (
                registration
                for registration in self._registrations.values()
                if registration.state == "running"
                and registration.project_id == project_id
                and (not packs or not registration.packs or set(packs) & set(registration.packs))
            ),
            None,
        )

    def get(self, registration_id: str) -> PackRegistration | None:
        return self._registrations.get(registration_id)


def _git(checkout: Path, *arguments: str) -> str:
    """Run git in *checkout* and return its stdout, raising `PackCheckoutError` on failure."""
    try:
        result = subprocess.run(
            ["git", "-C", str(checkout), *arguments],
            capture_output=True,
            text=True,
            check=False,
            timeout=_GIT_TIMEOUT_SECONDS,
            env=host_git_environment(checkout),
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        raise PackCheckoutError(f"git {arguments[0]} failed in {checkout}: {exc}") from exc
    if result.returncode != 0:
        raise PackCheckoutError(
            f"git {arguments[0]} failed in {checkout}: {result.stderr.strip() or result.stdout.strip()}"
        )
    return result.stdout.strip()


def checkout_head(checkout: Path) -> str:
    """Return the full commit `HEAD` of the checkout."""
    return _git(checkout, "rev-parse", "HEAD")


def refuse_dirty_checkout(referenced: ReferencedPack, checkout: Path) -> None:
    """Refuse a checkout with uncommitted changes to tracked files, naming the fix."""
    if _git(checkout, "status", "--porcelain", "--untracked-files=no"):
        raise PackCheckoutError(
            f"Pack '{referenced.name}': checkout {checkout} has uncommitted changes to tracked "
            f"files, so its HEAD does not describe what would be registered. Commit or discard "
            f"them first, for example: git -C {shlex.quote(str(checkout))} stash"
        )


def refuse_unexpected_commit(
    referenced: ReferencedPack, checkout: Path, expected_commit: str
) -> None:
    """Refuse a checkout whose HEAD is not the commit the caller asserted.

    Names the pinned ref, the expected commit and the actual one, and prints the
    git command that moves the checkout (`pack deploy` does the same move).
    """
    actual = checkout_head(checkout)
    if actual.startswith(expected_commit.lower()):
        return
    raise PackCheckoutError(
        f"Pack '{referenced.name}': expected commit {expected_commit} but checkout {checkout} "
        f"is at {actual} (pinned ref: {referenced.ref}). Fix it with: "
        f"git -C {shlex.quote(str(checkout))} checkout --detach {shlex.quote(expected_commit)}"
    )


def _holds_commit(checkout: Path, commit: str) -> bool:
    """Whether the checkout's object store has *commit*."""
    try:
        _git(checkout, "rev-parse", "--verify", "--quiet", f"{commit}^{{commit}}")
    except PackCheckoutError:
        return False
    return True


def move_checkout(checkout: Path, commit: str) -> dict:
    """Move the checkout to *commit*, detached, and return the previous and new HEAD.

    A commit the checkout does not hold yet, such as one merged a moment ago, is fetched
    from its remotes first.
    """
    previous = checkout_head(checkout)
    if not _holds_commit(checkout, commit):
        _git(checkout, "fetch", "--quiet", "--all")
    _git(checkout, "checkout", "--detach", f"{commit}^{{commit}}")
    return {"previous": previous, "new": checkout_head(checkout)}


def pin_referenced_ref(workspace_root: Path, pack_name: str, new_ref: str) -> dict | None:
    """Set the `ref` of the pack's checkout entry to *new_ref*, atomically, keeping a backup.

    The previous file is copied beside the original as
    `dependencies.json.bak-<previous ref>` and the new document is written to a
    temporary file in the same directory, then renamed over the original, so a
    reader never sees a partial file. Every other entry and field is carried over
    unchanged. Returns `{"pack", "previous", "ref"}`, or None when nothing needed
    changing (the entry already pins *new_ref*, or is not a checkout entry).
    """
    path = config_root(workspace_root) / _DEPENDENCIES_FILENAME
    original = path.read_bytes()
    document = json.loads(original)
    entry = next(
        (
            candidate
            for candidate in document.get("packs", [])
            if isinstance(candidate, dict)
            and candidate.get("name") == pack_name
            and "checkout" in candidate
        ),
        None,
    )
    if entry is None or entry.get("ref") == new_ref:
        return None
    previous = entry["ref"]
    entry["ref"] = new_ref
    (path.parent / f"{path.name}.bak-{previous}").write_bytes(original)
    handle, temporary = tempfile.mkstemp(dir=path.parent, prefix=f".{path.name}.")
    try:
        with os.fdopen(handle, "w") as stream:
            json.dump(document, stream, indent=2)
            stream.write("\n")
        os.replace(temporary, path)
    except BaseException:
        Path(temporary).unlink(missing_ok=True)
        raise
    return {"pack": pack_name, "previous": previous, "ref": new_ref}


def pin_to_checkout_head(
    workspace_root: Path, referenced: ReferencedPack, failed_packs: set[str]
) -> dict | None:
    """Pin one successfully registered pack to its checkout's HEAD; a failed pack pins nothing."""
    if referenced.name in failed_packs:
        return None
    checkout = referenced_pack_checkout(workspace_root, referenced)
    return pin_referenced_ref(workspace_root, referenced.name, checkout_head(checkout))
