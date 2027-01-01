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

"""Print the project overlays a run applied (REQ-PIPELINE-120).

Every run records on its run row each project overlay it applied: the overlay
file, the SHA-256 of its content, the node ids whose effective `mcp_servers`,
`instruction_files`, `context_sources` or `tools` it changed, and per changed node and field
the overlay entry that set the value, the base value it replaced and the effective value
(the data the run monitor's node detail shows as the overlay marker, REQ-UI-119). This reads
that record back from the demo workspace's state store, for one run or for the latest run of
a pipeline.

Usage:
    python demo/scripts/show_run_overlays.py --db <workspace>/.artalized/state.db
    python demo/scripts/show_run_overlays.py --db <state.db> --run-id <run id>
    python demo/scripts/show_run_overlays.py --db <state.db> --pipeline-id example-project-overlay
    python demo/scripts/show_run_overlays.py --db <state.db> --pack reference --pipeline-id <name>

Trigger `example-project-overlay` first (registered by ./demo/register.sh); the
overlay it applies is written by ./demo/setup.sh.
"""

import argparse
import json
import sqlite3
import sys
from pathlib import Path

NO_VALUE = "none"
DEFAULT_PIPELINE_ID = "example-project-overlay"
DEFAULT_PACK = "reference"


def find_run(
    connection: sqlite3.Connection,
    run_id: str | None,
    pipeline_id: str,
    pack: str = DEFAULT_PACK,
) -> sqlite3.Row | None:
    """The named run, else the latest run of ``pipeline_id`` shipped by ``pack``.

    ``runs.pipeline_id`` holds the registration's UUID, so the pipeline is
    resolved through the registration's ``pipeline_config``, matched in full and
    by equality (``reference:pipelines/example-project-overlay.yaml``): a
    pipeline of another pack with the same file name is never selected, and
    characters such as ``_`` in a name are literal.
    """
    if run_id is not None:
        return connection.execute("SELECT * FROM runs WHERE id = ?", (run_id,)).fetchone()
    return connection.execute(
        "SELECT runs.* FROM runs JOIN pipelines ON pipelines.id = runs.pipeline_id "
        "WHERE pipelines.pipeline_config = ? "
        "ORDER BY runs.start_timestamp DESC LIMIT 1",
        (f"{pack}:pipelines/{pipeline_id}.yaml",),
    ).fetchone()


def _format_value(value: list[str] | None) -> str:
    """A recorded value as the marker spells it: ``none`` when the pack declared nothing."""
    return NO_VALUE if value is None else "[" + ", ".join(value) + "]"


def describe_field_changes(entry: dict) -> list[str]:
    """One line per marked node field: node, field, the setting entry, base and effective value.

    A record written before the per-field data existed has none, so it lists nothing.
    """
    return [
        f"    {change['node_id']}.{change['field']}: {_format_value(change['base'])} -> "
        f"{_format_value(change['effective'])}  (set by {change['entry']})"
        for change in entry.get("field_changes", [])
    ]


def describe_overlays(run: sqlite3.Row) -> list[str]:
    """One line per overlay the run applied, or a single line saying none was."""
    recorded = json.loads(run["applied_overlays"] or "[]")
    if not recorded:
        return [f"run {run['id']}: no project overlay applied"]
    lines = [f"run {run['id']}: {len(recorded)} project overlay(s) applied"]
    for entry in recorded:
        changed = ", ".join(entry["changed_node_ids"]) or "(no node)"
        lines.append(f"  {entry['file']}  sha256={entry['content_hash']}  changed nodes: {changed}")
        lines.extend(describe_field_changes(entry))
    return lines


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--db", required=True, type=Path, help="path to the workspace state.db")
    parser.add_argument(
        "--run-id", help="run to inspect; default is the latest run of --pipeline-id"
    )
    parser.add_argument("--pipeline-id", default=DEFAULT_PIPELINE_ID)
    parser.add_argument("--pack", default=DEFAULT_PACK, help="pack that ships --pipeline-id")
    arguments = parser.parse_args()

    connection = sqlite3.connect(f"file:{arguments.db}?mode=ro", uri=True)
    connection.row_factory = sqlite3.Row
    run = find_run(connection, arguments.run_id, arguments.pipeline_id, arguments.pack)
    if run is None:
        print("no matching run found; trigger example-project-overlay first", file=sys.stderr)
        return 1
    print("\n".join(describe_overlays(run)))
    return 0


if __name__ == "__main__":
    sys.exit(main())
