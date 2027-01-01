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

"""Print the PYTHONPATH that makes every demo process run this checkout's source.

A worktree's `.venv` may be shared with, or symlinked to, another checkout's venv,
whose editable installs of the Artalized packages point at THAT checkout. The demo
server is started from `<repo>/server`, so it imports this checkout's server code,
but the `artalized-engine` subprocess it spawns would import the other checkout's
engine -- a live run then exercises code that does not contain the change under
demo (REQ-PIPELINE-120 bug-002: runs recorded no applied overlay). Putting each
package's source root first on PYTHONPATH, which the server and its subprocesses
inherit, makes the engine, server, CLI and mock agent all resolve to this checkout
regardless of where the venv's editable installs point.

Usage:
    python3 demo/scripts/worktree_source_path.py <repo-root>
"""

import os
import sys
from pathlib import Path

PACKAGE_SOURCE_ROOTS = ("pipeline", "server", "cli", "mock")


def worktree_source_path(repo_root: Path, inherited: str = "") -> str:
    """The PYTHONPATH value: this checkout's package source roots, then ``inherited``."""
    roots = [str(repo_root / name) for name in PACKAGE_SOURCE_ROOTS if (repo_root / name).is_dir()]
    if inherited:
        roots.append(inherited)
    return os.pathsep.join(roots)


def main() -> int:
    if len(sys.argv) != 2:
        print("usage: worktree_source_path.py <repo-root>", file=sys.stderr)
        return 2
    print(worktree_source_path(Path(sys.argv[1]).resolve(), os.environ.get("PYTHONPATH", "")))
    return 0


if __name__ == "__main__":
    sys.exit(main())
