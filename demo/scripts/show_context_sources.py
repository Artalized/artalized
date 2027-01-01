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

"""Print each node's effective context sources and their token cost (REQ-PIPELINE-124).

Every run records, per AI-invoking node of an isolated pipeline, the effective
`context_sources` (and `instruction_files` and `optional_instruction_files`) with
the level they came from: node, pipeline, workspace or an overlay level. The offered-context record of each
node's invocation attempts adds, once a real session ran, the prefix tokens
attributed to each source. This reads both back from the demo workspace's state
store for one run or for the latest run of a pipeline.

Usage:
    python demo/scripts/show_context_sources.py --db <workspace>/.artalized/state.db
    python demo/scripts/show_context_sources.py --db <state.db> --run-id <run id>
    python demo/scripts/show_context_sources.py --db <state.db> --pipeline-id example-context-presets

Trigger `example-context-presets` first (registered by ./demo/register.sh). Under
the mock profile no session loads context, so the per-source token lines are
absent; the declared sources and their levels are still recorded.
"""

import argparse
import json
import sqlite3
import sys
from pathlib import Path

DEFAULT_PIPELINE_ID = "example-context-presets"
DEFAULT_PACK = "reference"
RECORDED_FIELDS = ("context_sources", "instruction_files", "optional_instruction_files")


def find_run(
    connection: sqlite3.Connection,
    run_id: str | None,
    pipeline_id: str,
    pack: str = DEFAULT_PACK,
) -> sqlite3.Row | None:
    """The named run, else the latest run of ``pipeline_id`` shipped by ``pack``.

    ``runs.pipeline_id`` holds the registration's UUID, so the pipeline is
    resolved through the registration's ``pipeline_config``, matched in full and
    by equality, as `show_run_overlays.py` does.
    """
    if run_id is not None:
        return connection.execute("SELECT * FROM runs WHERE id = ?", (run_id,)).fetchone()
    return connection.execute(
        "SELECT runs.* FROM runs JOIN pipelines ON pipelines.id = runs.pipeline_id "
        "WHERE pipelines.pipeline_config = ? "
        "ORDER BY runs.start_timestamp DESC LIMIT 1",
        (f"{pack}:pipelines/{pipeline_id}.yaml",),
    ).fetchone()


def latest_attempt_sources(connection: sqlite3.Connection, run_id: str) -> dict[str, list[dict]]:
    """Per node id, the per-source token attribution of its latest attempt.

    Empty when the database predates the `prefix_instruction_sources` column or
    no attempt recorded an attribution (a stand-in AI tool loads nothing).
    """
    columns = {row[1] for row in connection.execute("PRAGMA table_info(node_run_offered_context)")}
    if "prefix_instruction_sources" not in columns:
        return {}
    rows = connection.execute(
        "SELECT node_id, prefix_instruction_sources FROM node_run_offered_context "
        "WHERE run_id = ? AND prefix_instruction_sources IS NOT NULL "
        "ORDER BY attempt_number",
        (run_id,),
    ).fetchall()
    return {row[0]: json.loads(row[1]) for row in rows}


def describe_sources(run: sqlite3.Row, attributed: dict[str, list[dict]]) -> list[str]:
    """One line per recorded node field, followed by its per-source tokens when known."""
    recorded = json.loads(run["agent_context_sources"] or "{}")
    if not recorded:
        return [f"run {run['id']}: no agent context sources recorded"]
    lines = [f"run {run['id']}:"]
    for pipeline_id, by_node in sorted(recorded.items()):
        for node_id, fields in sorted(by_node.items()):
            for field_name in RECORDED_FIELDS:
                if field_name not in fields:
                    continue
                entry = fields[field_name]
                value = ", ".join(entry["value"]) or "(none)"
                lines.append(
                    f"  {pipeline_id}.{node_id}  {field_name}: {value}  (level: {entry['level']})"
                )
            for source in attributed.get(node_id, []):
                tokens = source.get("tokens")
                shown = "unknown" if tokens is None else str(tokens)
                lines.append(f"    {source['source']}: {shown} prefix tokens")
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
        print("no matching run found; trigger example-context-presets first", file=sys.stderr)
        return 1
    if "agent_context_sources" not in run.keys():
        print("state database predates agent context sources recording", file=sys.stderr)
        return 1
    print("\n".join(describe_sources(run, latest_attempt_sources(connection, run["id"]))))
    return 0


if __name__ == "__main__":
    sys.exit(main())
