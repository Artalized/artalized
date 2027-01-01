#!/usr/bin/env python3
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

"""Check out every referenced pack repository at its pinned revision (REQ-PLATFORM-070).

A workspace declares a referenced pack as a `packs` entry in
`.artalized/dependencies.json` carrying `name`, `git`, `ref` and `checkout`. This script
reads that declaration and, for each such entry, makes the `checkout` path a clone of `git`
at the full commit SHA `ref`. It is the one checkout step CI and the dev setup both run, so
the repository list lives in the declaration alone.

An absent checkout is cloned; an existing checkout already at `ref` is left untouched; an
existing checkout at another revision is fetched and moved to `ref`; a path that exists but
is not a git checkout is refused rather than overwritten. A workspace that references no
pack is a no-op.

With `--keep-existing` an existing checkout is never moved, which is what the dev setup
passes so a checkout holding work in progress is left alone.

With `--warn-unreachable` a pack that cannot be cloned or fetched (typically a private
repository a public contributor has no access to) is reported as a warning naming it and
skipped, and the exit code stays 0. Declaration errors still fail. CI leaves the flag off so
a missing pack stays a hard failure.

A checkout is also never moved when another process depends on where it stands: a path
that reaches the checkout through a symbolic link (a worktree's sibling checkout
points at the live checkout the server reads) or a checkout that another project's
`~/.artalized/projects/*/dependencies.json` declares at a different revision. Such a
checkout is refused rather than moved.

Authentication for a private repository is read from the environment variable named by
`--token-env` (default `REFERENCED_PACKS_TOKEN`) and handed to git through its environment,
never through argv, so it stays out of the process list and the logs. With no token set,
git uses whatever credentials the machine already has -- which is what a developer's fresh
machine relies on.

Usage:

    scripts/checkout-referenced-packs.py [--workspace DIR] [--token-env NAME]
        [--keep-existing] [--warn-unreachable]
"""

import argparse
import base64
import json
import os
import re
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path

DEFAULT_TOKEN_ENV = "REFERENCED_PACKS_TOKEN"

_DEPENDENCIES_RELATIVE_PATH = Path(".artalized") / "dependencies.json"
_CHECKOUT_KEY = "checkout"
_COMMIT_SHA_PATTERN = re.compile(r"^[0-9a-f]{40}$")
_GITHUB_HTTPS_PREFIX = "https://github.com/"
_PROJECTS_RELATIVE_PATH = Path(".artalized") / "projects"


class CheckoutError(Exception):
    """Raised when a referenced pack cannot be read from the declaration or checked out."""


@dataclass(frozen=True)
class ReferencedEntry:
    """The fields of one referenced `packs` entry this script acts on."""

    name: str
    git: str
    ref: str
    checkout: str


def read_referenced_entries(workspace: Path) -> list[ReferencedEntry]:
    """Return the referenced entries of the workspace's declaration, in order.

    An absent declaration, and entries without a `checkout` key, contribute nothing.
    A referenced entry missing a field or carrying a ref that is not a full commit SHA
    is refused: the pin is what this script checks out, so it cannot be guessed at.
    """
    declaration = workspace / _DEPENDENCIES_RELATIVE_PATH
    if not declaration.is_file():
        return []
    try:
        document = json.loads(declaration.read_text())
    except (OSError, ValueError) as error:
        raise CheckoutError(f"{declaration} is not valid JSON: {error}") from error
    entries = document.get("packs") if isinstance(document, dict) else None
    if not isinstance(entries, list):
        return []
    return [
        _parse_entry(entry, index)
        for index, entry in enumerate(entries)
        if isinstance(entry, dict) and _CHECKOUT_KEY in entry
    ]


def _parse_entry(entry: dict, index: int) -> ReferencedEntry:
    values = {key: entry.get(key) for key in ("name", "git", "ref", _CHECKOUT_KEY)}
    missing = [
        key for key, value in values.items() if not isinstance(value, str) or not value.strip()
    ]
    if missing:
        raise CheckoutError(
            f"packs[{index}] references a checkout but has no usable {', '.join(missing)}"
        )
    parsed = ReferencedEntry(**{key: value.strip() for key, value in values.items()})
    if not _COMMIT_SHA_PATTERN.match(parsed.ref.lower()):
        raise CheckoutError(
            f"packs[{index}] ('{parsed.name}') pins ref {parsed.ref!r}; a referenced pack "
            "is pinned to a full 40-character commit SHA"
        )
    return ReferencedEntry(parsed.name, parsed.git, parsed.ref.lower(), parsed.checkout)


def authentication_environment(token: str | None, repository: str) -> dict[str, str]:
    """Return the git environment that authenticates *repository* with *token*.

    The token travels as an `http.extraheader` supplied through `GIT_CONFIG_*` environment
    variables, scoped to GitHub over HTTPS, so it appears in no argv and no `.git/config`.
    """
    environment = dict(os.environ)
    if token and repository.startswith(_GITHUB_HTTPS_PREFIX):
        credentials = base64.b64encode(f"x-access-token:{token}".encode()).decode()
        environment["GIT_CONFIG_COUNT"] = "1"
        environment["GIT_CONFIG_KEY_0"] = f"http.{_GITHUB_HTTPS_PREFIX}.extraheader"
        environment["GIT_CONFIG_VALUE_0"] = f"AUTHORIZATION: basic {credentials}"
    environment["GIT_TERMINAL_PROMPT"] = "0"
    return environment


def _reaches_checkout_through_symlink(declared_path: Path) -> bool:
    """Whether the declared checkout path differs from its fully resolved location."""
    return Path(os.path.abspath(declared_path)) != declared_path.resolve()


def _declaring_other_project(path: Path, ref: str, workspace: Path) -> str | None:
    """The other project declaration that places *path* at a revision other than *ref*.

    The projects the server registered live under the home directory; each declares the
    checkouts it reads. A declaration that already names *ref* does not object to a move.
    """
    own_declaration = (workspace / _DEPENDENCIES_RELATIVE_PATH).resolve()
    for declaration in sorted((Path.home() / _PROJECTS_RELATIVE_PATH).glob("*/dependencies.json")):
        for entry in _packs_of(declaration):
            declared_checkout = entry.get(_CHECKOUT_KEY)
            if (
                declaration.resolve() != own_declaration
                and isinstance(declared_checkout, str)
                and (declaration.parent / declared_checkout).resolve() == path
                and str(entry.get("ref", "")).lower() != ref
            ):
                return str(declaration)
    return None


def _packs_of(declaration: Path) -> list[dict]:
    try:
        document = json.loads(declaration.read_text())
    except (OSError, ValueError):
        return []
    packs = document.get("packs") if isinstance(document, dict) else None
    return [entry for entry in packs if isinstance(entry, dict)] if isinstance(packs, list) else []


def _refuse_moving_shared_checkout(entry: ReferencedEntry, workspace: Path, path: Path) -> None:
    """Raise when moving *path* would change a checkout something else relies on."""
    declared_path = workspace / entry.checkout
    if _reaches_checkout_through_symlink(declared_path):
        raise CheckoutError(
            f"{declared_path} reaches {path} through a symbolic link, so another checkout "
            f"may be reading it; not moving '{entry.name}' to {entry.ref}"
        )
    other = _declaring_other_project(path, entry.ref, workspace)
    if other:
        raise CheckoutError(
            f"{other} declares {path} at another revision; not moving '{entry.name}' "
            f"to {entry.ref}"
        )


def _git(arguments: list[str], environment: dict[str, str], failure: str) -> str:
    completed = subprocess.run(
        ["git", *arguments],
        capture_output=True,
        text=True,
        check=False,
        env=environment,
    )
    if completed.returncode != 0:
        detail = (completed.stderr or completed.stdout).strip().splitlines()
        reason = detail[-1] if detail else f"git exited {completed.returncode}"
        raise CheckoutError(f"{failure}: {reason}")
    return completed.stdout.strip()


def checkout_entry(
    entry: ReferencedEntry, workspace: Path, token: str | None, keep_existing: bool = False
) -> str:
    """Make *entry*'s checkout path a clone of its repository at its pinned revision.

    With `keep_existing`, a checkout that already exists is never moved: a developer's
    checkout may carry work in progress, and startup already warns when it is not at the
    pinned revision.

    Returns a one-word description of what was done: `cloned`, `moved`, `unchanged` or `kept`.
    """
    path = (workspace / entry.checkout).resolve()
    environment = authentication_environment(token, entry.git)
    if not path.exists():
        path.parent.mkdir(parents=True, exist_ok=True)
        _git(
            ["clone", "--quiet", "--no-checkout", entry.git, str(path)],
            environment,
            f"cannot clone {entry.git} into {path}",
        )
        _git(
            ["-C", str(path), "checkout", "--quiet", "--detach", entry.ref],
            environment,
            f"cannot check out {entry.ref} in {path}",
        )
        return "cloned"
    if not (path / ".git").exists():
        raise CheckoutError(
            f"{path} exists but is not a git checkout; move it aside so '{entry.name}' "
            f"can be cloned from {entry.git}"
        )
    if (
        _git(["-C", str(path), "rev-parse", "HEAD"], environment, f"cannot read {path}")
        == entry.ref
    ):
        return "unchanged"
    if keep_existing:
        return "kept"
    _refuse_moving_shared_checkout(entry, workspace, path)
    _git(
        ["-C", str(path), "fetch", "--quiet", "origin"],
        environment,
        f"cannot fetch {entry.git} into {path}",
    )
    _git(
        ["-C", str(path), "checkout", "--quiet", "--detach", entry.ref],
        environment,
        f"cannot check out {entry.ref} in {path}",
    )
    return "moved"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "--workspace",
        type=Path,
        default=Path(__file__).resolve().parents[1],
        help="workspace root holding .artalized/dependencies.json (default: this repository)",
    )
    parser.add_argument(
        "--token-env",
        default=DEFAULT_TOKEN_ENV,
        help="environment variable holding a token for private repositories",
    )
    parser.add_argument(
        "--keep-existing",
        action="store_true",
        help="never move a checkout that already exists (the dev setup, where it may hold work)",
    )
    parser.add_argument(
        "--warn-unreachable",
        action="store_true",
        help="warn about and skip a pack that cannot be cloned or fetched instead of failing",
    )
    arguments = parser.parse_args(argv)
    token = os.environ.get(arguments.token_env) or None
    exit_code = 0
    try:
        entries = read_referenced_entries(arguments.workspace)
        for entry in entries:
            try:
                action = checkout_entry(entry, arguments.workspace, token, arguments.keep_existing)
            except CheckoutError as error:
                if not arguments.warn_unreachable:
                    raise
                print(
                    f"warning: cannot check out referenced pack '{entry.name}' from "
                    f"{entry.git}: {error}; skipping it",
                    file=sys.stderr,
                )
                continue
            print(f"{entry.name}: {action} at {entry.ref} ({entry.checkout})")
        if not entries:
            print("no referenced packs declared; nothing to check out")
    except CheckoutError as error:
        print(f"checkout-referenced-packs: {error}", file=sys.stderr)
        exit_code = 1
    return exit_code


if __name__ == "__main__":
    sys.exit(main())
