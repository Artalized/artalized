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

"""Collect the change to review: uncommitted work, or else the latest commit.

Typed outputs: ``state`` (``changes`` or ``nothing``), ``scope`` (what was collected, in words),
``files`` (the reviewed files, the only ones a fix may touch) and ``diff``. Files that usually hold
secrets or generated text are never sent to the model, and neither is anything git ignores.
"""

from __future__ import annotations

import fnmatch
import json
import os
import subprocess
import sys
from pathlib import Path

MAX_DIFF_CHARACTERS = 100_000
SKIPPED_PATTERNS = (
    ".env*",
    "*.pem",
    "*.key",
    "*.p12",
    "id_rsa*",
    "id_ed25519*",
    "credentials.json",
    ".netrc",
    ".npmrc",
    ".pypirc",
    "*.lock",
    "*-lock.json",
    "*-lock.yaml",
    "*.min.js",
    "*.min.css",
    "*.map",
)


def run_git(*arguments: str, accepted_codes: tuple[int, ...] = (0,)) -> str:
    """Run git and return its output; an unexpected exit code ends the node with git's message."""
    completed = subprocess.run(
        ["git", "-c", "core.quotepath=off", *arguments], capture_output=True, check=False
    )
    if completed.returncode not in accepted_codes:
        message = completed.stderr.decode("utf-8", "replace").strip()
        raise SystemExit(f"git {arguments[0]} failed: {message}")
    return completed.stdout.decode("utf-8", "replace")


def split_paths(output: str) -> list[str]:
    return [path for path in output.split("\0") if path]


def has_commits() -> bool:
    completed = subprocess.run(
        ["git", "rev-parse", "--verify", "--quiet", "HEAD"], capture_output=True, check=False
    )
    return completed.returncode == 0


def diff_of(revisions: list[str], path: str) -> str:
    return run_git("diff", "--no-ext-diff", "--no-color", *revisions, "--", path)


def uncommitted_changes(base: str) -> list[tuple[str, str]]:
    """Return (path, diff) for every changed tracked file and every new file git does not ignore."""
    tracked = split_paths(run_git("diff", "--name-only", "--no-renames", "-z", base))
    changes = [(path, diff_of([base], path)) for path in tracked]
    for path in split_paths(run_git("ls-files", "--others", "--exclude-standard", "-z")):
        if path.startswith(".artalized/"):
            continue
        # `--no-index` exits 1 when the files differ, which a new file always does.
        diff = run_git(
            "diff", "--no-ext-diff", "--no-color", "--no-index", "--", "/dev/null", path,
            accepted_codes=(0, 1),
        )  # fmt: skip
        changes.append((path, diff))
    return changes


def latest_commit_changes(empty_tree: str) -> list[tuple[str, str]]:
    """Return (path, diff) for the latest commit, against its first parent."""
    has_parent = len(run_git("rev-list", "--parents", "-n", "1", "HEAD").split()) > 1
    revisions = ["HEAD^1" if has_parent else empty_tree, "HEAD"]
    paths = split_paths(run_git("diff", "--name-only", "--no-renames", "-z", *revisions))
    return [(path, diff_of(revisions, path)) for path in paths]


def is_reviewable(path: str, diff: str) -> bool:
    name = Path(path).name
    is_skipped = any(fnmatch.fnmatch(name, pattern) for pattern in SKIPPED_PATTERNS)
    is_binary = "\nBinary files " in f"\n{diff}"
    return bool(diff) and not is_skipped and not is_binary and Path(path).is_file()


def select_within_limit(changes: list[tuple[str, str]]) -> tuple[list[str], str]:
    """Keep whole files, smallest first, until the size limit is reached."""
    files: list[str] = []
    diffs: list[str] = []
    remaining = MAX_DIFF_CHARACTERS
    for path, diff in sorted(changes, key=lambda change: (len(change[1]), change[0])):
        if len(diff) <= remaining:
            files.append(path)
            diffs.append(diff)
            remaining -= len(diff)
    return files, "".join(diffs)


def count_of(number: int, noun: str) -> str:
    return f"{number} {noun}" if number == 1 else f"{number} {noun}s"


def collect() -> dict:
    empty_tree = run_git("hash-object", "-t", "tree", "/dev/null").strip()
    committed = has_commits()
    changes = uncommitted_changes("HEAD" if committed else empty_tree)
    source = "your uncommitted changes"
    if not changes and committed:
        changes = latest_commit_changes(empty_tree)
        subject = run_git("log", "-1", "--format=%h %s").strip()
        source = f"your latest commit ({subject})"
    files, diff = select_within_limit(
        [(path, diff) for path, diff in changes if is_reviewable(path, diff)]
    )
    scope = f"{source}, {count_of(len(files), 'file')}"
    left_out = len(changes) - len(files)
    if left_out:
        scope += f" ({left_out} left out: deleted, binary, generated, secret or too large)"
    return {
        "state": "changes" if files else "nothing",
        "scope": scope,
        "files": files,
        "diff": diff,
    }


def main() -> int:
    os.chdir(run_git("rev-parse", "--show-toplevel").strip())
    Path(os.environ["ARTALIZED_OUTPUT_FILE"]).write_text(json.dumps(collect()), encoding="utf-8")
    return 0


if __name__ == "__main__":
    sys.exit(main())
