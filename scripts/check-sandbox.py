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
#
# Preflight probe for the extension sandbox.
#
# Every `script`, `agent`, and `agent_router` node runs inside a
# bubblewrap sandbox, so a host without a usable one cannot execute a pipeline at
# all -- and nearly every demo pipeline starts with a script node. Running this at
# setup time surfaces that as one actionable message instead of a failed first node.
#
# Usage:
#   scripts/check-sandbox.py [--warn-only]
#
# Exits 0 when a sandbox can be established, 1 otherwise (0 under --warn-only).

from __future__ import annotations

import argparse
import sys
from pathlib import Path

_INSTALL_HINT = """\
The extension sandbox is unusable on this host.

Artalized runs every script, agent, and agent_router node inside a
bubblewrap sandbox, so pipelines cannot run without one.

Install bubblewrap:
  Debian / Ubuntu   sudo apt install bubblewrap
  Fedora / RHEL     sudo dnf install bubblewrap
  Arch              sudo pacman -S bubblewrap

If bubblewrap is already installed, the kernel is most likely denying
unprivileged user namespaces. Check:
  sysctl kernel.unprivileged_userns_clone   # must be 1, where present
  sysctl user.max_user_namespaces           # must be non-zero

To run extensions unconfined instead (unsafe for any workspace running
untrusted packs), set:
  export ARTALIZED_SANDBOX=disabled

See doc/configuration.md#extension-sandbox for details."""


def _load_probe():
    """Return the engine's own sandbox probe.

    Imported from the engine rather than reimplemented here so the preflight
    and the runtime gate can never disagree about what "usable" means. The
    engine source is added to ``sys.path`` directly, which keeps this script
    runnable from a bare interpreter before the dev venv exists.
    """
    engine_src = Path(__file__).resolve().parent.parent / "pipeline"
    if str(engine_src) not in sys.path:
        sys.path.insert(0, str(engine_src))
    from artalized_pipeline.sandbox import sandbox_available

    return sandbox_available


def main() -> int:
    parser = argparse.ArgumentParser(description="Probe the extension sandbox.")
    parser.add_argument(
        "--warn-only",
        action="store_true",
        help="Report an unusable sandbox as a warning and exit 0.",
    )
    args = parser.parse_args()

    try:
        sandbox_available = _load_probe()
    except ImportError as exc:
        print(f"ERROR: cannot import the engine sandbox probe: {exc}", file=sys.stderr)
        print("Run ./scripts/dev-setup.sh first.", file=sys.stderr)
        return 1

    if sandbox_available():
        print("ok: extension sandbox is usable (bubblewrap + user namespaces)")
        return 0

    label = "WARNING" if args.warn_only else "ERROR"
    print(f"{label}: {_INSTALL_HINT}", file=sys.stderr)
    return 0 if args.warn_only else 1


if __name__ == "__main__":
    sys.exit(main())
