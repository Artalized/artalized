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

"""Show ``artalized doctor`` reporting stale project overlays (REQ-CLI-030).

Builds a throwaway workspace (never the demo workspace, whose working
``example-project-overlay`` overlay stays untouched) holding three overlays for the
first-party ``reference`` pack:

Doctor runs twice in that workspace. First with a good copy of the demo overlay
for ``example-project-overlay`` alone (one PASS line). Then with that overlay
replaced by a stale one -- a node id the pipeline does not have, a field outside
the three allowed ones, an MCP server configured nowhere -- plus an orphan
overlay for a pipeline the ``reference`` pack does not ship (a FAIL per file
naming every failing entry, exit code 1). It prints the overlay lines of each
report, asserts what it expects, and removes the workspace. Needs no server and no run.

Usage:
    python demo/scripts/doctor_overlay_demo.py
"""

import json
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
GOOD_OVERLAY = REPO_ROOT / "demo/fixtures/overlays/reference/example-project-overlay.yaml"
STALE_OVERLAY = """\
mcp_servers:
  - configured-nowhere
nodes:
  renamed-away:
    tools:
      - Read
  override:
    model:
      - haiku
"""
EXIT_RUNTIME = 1


def run_doctor(workspace: Path) -> tuple[int, list[str]]:
    """Run ``artalized doctor`` in ``workspace`` and keep the overlay-related lines."""
    completed = subprocess.run(
        [str(Path(sys.executable).parent / "artalized"), "doctor"],
        cwd=workspace,
        capture_output=True,
        text=True,
        check=False,
    )
    lines = completed.stdout.splitlines()
    overlay_lines = [
        line for line in lines if line.startswith("  ") or "project overlay" in line.lower()
    ]
    return completed.returncode, overlay_lines


def expect(condition: bool, message: str) -> None:
    """Fail the demo loudly when an expectation does not hold."""
    if not condition:
        print(f"UNEXPECTED: {message}", file=sys.stderr)
        sys.exit(1)


def main() -> int:
    """Walk the passing then the stale workspace and print what doctor says."""
    workspace = Path(tempfile.mkdtemp(prefix="doctor-overlay-demo-"))
    try:
        (workspace / ".artalized").mkdir()
        (workspace / ".mcp.json").write_text(
            json.dumps({"mcpServers": {"reference-tools": {"command": "true"}}})
        )
        overlays = workspace / ".artalized/overlays/reference"
        overlays.mkdir(parents=True)
        shutil.copy(GOOD_OVERLAY, overlays / "example-project-overlay.yaml")

        print("== Only the good overlay ==")
        _, lines = run_doctor(workspace)
        print("\n".join(lines))
        expect(
            any(line.startswith("PASS") and "1 project overlay" in line for line in lines),
            "a PASS line for the one resolving overlay",
        )

        (overlays / "example-project-overlay.yaml").write_text(STALE_OVERLAY)
        (overlays / "no-such-pipeline.yaml").write_text("tools:\n  - Read\n")

        print("\n== Plus a stale overlay and an orphan ==")
        exit_code, lines = run_doctor(workspace)
        print("\n".join(lines))
        expect(exit_code == EXIT_RUNTIME, "doctor exits 1 on a stale overlay")
        joined = "\n".join(lines)
        for fragment in (
            "entry 'nodes.renamed-away' names a node id",
            "entry 'nodes.override.model' is not an overlayable field",
            "entry 'mcp_servers'",
            "pack 'reference' has no pipeline 'no-such-pipeline'",
        ):
            expect(fragment in joined, f"the report names {fragment!r}")
    finally:
        shutil.rmtree(workspace, ignore_errors=True)
    print("\nOK: doctor reported every stale overlay entry; workspace removed.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
