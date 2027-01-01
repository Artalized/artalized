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

"""Scan every git-tracked text file for unresolved merge-conflict markers.

Line-anchored, exactly-seven-character markers only, so prose and longer
separator rules never produce a false positive.
"""

import argparse
import re
import subprocess
import sys
from pathlib import Path

_MARKER_RE = re.compile(r"^(?:<{7}(?: |$)|={7}$|>{7}(?: |$))")


def list_tracked_files(root: Path) -> list[Path]:
    """Return the repo-relative paths of every git-tracked file under root."""
    result = subprocess.run(
        ["git", "-C", str(root), "ls-files", "-z"],
        check=True,
        capture_output=True,
    )
    raw = result.stdout.decode("utf-8", errors="replace")
    return [Path(entry) for entry in raw.split("\0") if entry]


def _is_binary(data: bytes) -> bool:
    return b"\0" in data[:8192]


def find_markers(text: str) -> list[tuple[int, str]]:
    """Return (1-based line number, marker) pairs found in text."""
    findings = []
    for line_number, line in enumerate(text.splitlines(), start=1):
        match = _MARKER_RE.match(line)
        if match:
            marker = line[:7]
            findings.append((line_number, marker))
    return findings


def scan(root: Path) -> list[tuple[Path, int, str]]:
    """Scan all tracked files under root and return (path, line, marker) findings."""
    findings: list[tuple[Path, int, str]] = []
    for relative_path in list_tracked_files(root):
        absolute_path = root / relative_path
        if not absolute_path.is_file():
            continue
        data = absolute_path.read_bytes()
        if _is_binary(data):
            continue
        text = data.decode("utf-8", errors="replace")
        for line_number, marker in find_markers(text):
            findings.append((relative_path, line_number, marker))
    return findings


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--root",
        type=Path,
        default=Path(__file__).resolve().parents[1],
        help="Repository root to scan (default: the repository this script lives in).",
    )
    args = parser.parse_args(argv)

    try:
        findings = scan(args.root)
    except subprocess.CalledProcessError as error:
        print(f"error: {error}", file=sys.stderr)
        return 2

    if findings:
        for relative_path, line_number, marker in findings:
            print(f"{relative_path}:{line_number}: conflict marker '{marker}'")
        file_count = len({relative_path for relative_path, _, _ in findings})
        print(f"{len(findings)} conflict marker(s) found in {file_count} file(s)")
        return 1

    file_count = len(list_tracked_files(args.root))
    print(f"No conflict markers found in {file_count} tracked files.")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
