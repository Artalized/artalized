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

"""Seed a token-economics ledger onto a finished `forked-review` demo run.

The scripted `artalized-mock-agent` never reports token usage, so a mock run
of `forked-review` leaves the run monitor's Tokens tab and the inspector's
Interactions tab empty (REQ-PIPELINE-090). This script writes the ledger a
real `claude` run of the same pipeline would have produced straight into the
state database, in the same two tables the engine writes
(`node_run_usage`, `node_run_turns`), so every state the views draw can be
seen without a real LLM:

  * two models -- `prepare` and `verdict` ran on sonnet, the `review` forks on
    haiku;
  * a cold start -- `prepare` opens the session chain, so its zero cache read
    is expected;
  * a cache miss -- the first `review` fork re-bills the whole prefix as a
    cache write (zero cache read on a non-first invocation of a chain);
  * cache hits -- the second fork and the verdict read the prefix back;
  * per-turn data -- `prepare`'s turns: the node prompt, then two tool round
    trips, so the Interactions tab has a timeline to draw;
  * prefix composition (REQ-PIPELINE-111) -- one `node_run_offered_context` row
    per invocation splits the turn-0 prefix into instruction files, listings
    and node prompt, leaves the MCP tool schemas NULL (`unknown:...`) and
    carries the remainder as the unattributed figure, so the node history
    screen shows a composition with an unobtainable component.

Every figure is synthetic: seeded by this script, not measured from any model
call. The seeder says so on every run.

The server derives `cache_status` and serves both messages from these rows
(`runs.usage`, `runs.interactions`); nothing here touches the wire shape.

Usage:
    python demo/scripts/seed_token_economics.py --run-id <run-id> [--db PATH]
    python demo/scripts/seed_token_economics.py --latest [--db PATH]

Run `artalized run forked-review` (or trigger it from the UI) first, then seed the
finished run and open it in the run monitor.
"""

import argparse
import json
import os
import sqlite3
import sys
import uuid
from pathlib import Path

_SONNET = "claude-sonnet-5"
_HAIKU = "claude-haiku-5"

# (input, output, cache_write, cache_read) per invocation, keyed by node id.
# `review` has one entry per fork in start order: the first is the miss.
_INVOCATIONS = {
    "prepare": [(_SONNET, 14, 520, 11800, 0)],
    "review": [
        (_HAIKU, 6, 260, 3400, 0),
        (_HAIKU, 5, 240, 120, 3400),
    ],
    "verdict": [(_SONNET, 9, 410, 640, 11800)],
}

# (turn_kind, prompt_source, tool_name, cache_read, cache_write, input, output)
_PREPARE_TURNS = [
    ("human_prompt", "node_prompt", None, 0, 11800, 8, 90),
    ("tool_round_trip", None, "Read", 11800, 0, 3, 210),
    ("tool_round_trip", None, "Read", 11800, 0, 3, 220),
]


# Turn-0 prefix composition per invocation, keyed like `_INVOCATIONS`:
# (instruction_files, listings, node_prompt) estimated tokens. The measured
# total is the invocation's input + cache write + cache read; the MCP tool
# schemas are never reported by the backend, so that component stays NULL and
# the unattributed figure carries the remainder.
_PREFIX_COMPONENTS = {
    "prepare": [(310, 84, 120)],
    "review": [(310, 84, 96), (310, 84, 96)],
    "verdict": [(310, 84, 140)],
}

_PREFIX_DERIVATION = json.dumps(
    {
        "total": "measured:turn0.input+cache_write+cache_read",
        "mcp_tool_schemas": "unknown:schemas_not_reported_by_backend",
        "instruction_files": "estimated:chars/4",
        "listings": "estimated:chars/4",
        "node_prompt": "estimated:chars/4",
    }
)


def default_db_path() -> Path:
    configured = os.environ.get("ARTALIZED_DB_PATH")
    return Path(configured) if configured else Path.home() / ".artalized" / "state.db"


def find_latest_run(connection: sqlite3.Connection) -> str | None:
    """Return the newest run that executed both `prepare` and `verdict`."""
    row = connection.execute(
        "SELECT r.id FROM runs r "
        "WHERE EXISTS (SELECT 1 FROM node_runs n WHERE n.run_id = r.id AND COALESCE(NULLIF(n.short_id, ''), n.node_id) = 'prepare') "
        "AND EXISTS (SELECT 1 FROM node_runs n WHERE n.run_id = r.id AND COALESCE(NULLIF(n.short_id, ''), n.node_id) = 'verdict') "
        "ORDER BY r.start_timestamp DESC, r.rowid DESC LIMIT 1"
    ).fetchone()
    return row[0] if row else None


def seed_run(connection: sqlite3.Connection, run_id: str) -> int:
    """Write the demo ledger for `run_id`; return the invocation rows written.

    Returns 0 without writing when the run already has *reported* ledger rows
    (a second seed would double every figure). A mock run leaves one
    `usage_reported = 0` placeholder row per invocation; those carry no data,
    so they are replaced by the seeded rows -- otherwise the reader would list
    each invocation twice, once with null tokens.
    """
    existing = connection.execute(
        "SELECT COUNT(*) FROM node_run_usage WHERE run_id = ? AND usage_reported = 1",
        (run_id,),
    ).fetchone()[0]
    if existing:
        return 0
    connection.execute(
        "DELETE FROM node_run_usage WHERE run_id = ? AND usage_reported = 0", (run_id,)
    )
    node_runs = connection.execute(
        "SELECT id, node_id, short_id FROM node_runs WHERE run_id = ? "
        "ORDER BY start_timestamp, rowid",
        (run_id,),
    ).fetchall()
    remaining = {node_id: list(plan) for node_id, plan in _INVOCATIONS.items()}
    components = {node_id: list(plan) for node_id, plan in _PREFIX_COMPONENTS.items()}
    written = 0
    for node_run_id, stored_node_id, short_id in node_runs:
        # Real runs store a UUID in node_id and the DAG name in short_id;
        # older rows carry the name in node_id alone.
        node_id = short_id or stored_node_id
        plan = remaining.get(node_id)
        if not plan:
            continue
        model, input_tokens, output_tokens, cache_write, cache_read = plan.pop(0)
        usage_id = str(uuid.uuid4())
        connection.execute(
            "INSERT INTO node_run_usage (id, run_id, node_run_id, node_id, "
            "attempt_number, invocation_kind, outcome_status, usage_reported, "
            "usage_input_tokens, usage_output_tokens, usage_cache_creation_tokens, "
            "usage_cache_read_tokens, served_model, created_at) "
            "VALUES (?, ?, ?, ?, 1, 'agent_node', 'success', 1, ?, ?, ?, ?, ?, "
            "strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))",
            (usage_id, run_id, node_run_id, node_id, input_tokens, output_tokens,
             cache_write, cache_read, model),
        )
        written += 1
        _refresh_node_run_usage_cache(connection, node_run_id, model)
        _seed_offered_context(
            connection,
            (run_id, node_run_id, node_id),
            components[node_id].pop(0),
            input_tokens + cache_write + cache_read,
        )
        if node_id == "prepare":
            _seed_turns(connection, run_id, node_run_id, node_id)
    connection.commit()
    return written


def _refresh_node_run_usage_cache(
    connection: sqlite3.Connection, node_run_id: str, model: str
) -> None:
    """Mirror `IdentityStore.refresh_node_run_usage_cache` for the seeded row."""
    connection.execute(
        "UPDATE node_runs SET "
        "usage_input_tokens = (SELECT SUM(usage_input_tokens) FROM node_run_usage WHERE node_run_id = ? AND usage_reported = 1), "
        "usage_output_tokens = (SELECT SUM(usage_output_tokens) FROM node_run_usage WHERE node_run_id = ? AND usage_reported = 1), "
        "usage_cache_creation_tokens = (SELECT SUM(usage_cache_creation_tokens) FROM node_run_usage WHERE node_run_id = ? AND usage_reported = 1), "
        "usage_cache_read_tokens = (SELECT SUM(usage_cache_read_tokens) FROM node_run_usage WHERE node_run_id = ? AND usage_reported = 1), "
        "served_model = ? WHERE id = ?",
        (node_run_id, node_run_id, node_run_id, node_run_id, model, node_run_id),
    )


def _seed_offered_context(
    connection: sqlite3.Connection,
    identifiers: tuple[str, str, str],
    components: tuple[int, int, int],
    prefix_tokens: int,
) -> None:
    """Write the prefix composition row of one invocation; skip a node run that has one."""
    run_id, node_run_id, node_id = identifiers
    already_seeded = connection.execute(
        "SELECT 1 FROM node_run_offered_context WHERE node_run_id = ? AND attempt_number = 1",
        (node_run_id,),
    ).fetchone()
    if already_seeded:
        return
    instruction_files, listings, node_prompt = components
    unattributed = prefix_tokens - instruction_files - listings - node_prompt
    connection.execute(
        "INSERT INTO node_run_offered_context (id, run_id, node_run_id, node_id, "
        "attempt_number, source, prefix_tokens, prefix_derivation, "
        "prefix_assistant_base_tokens, prefix_mcp_tool_schema_tokens, "
        "prefix_instruction_file_tokens, prefix_listing_tokens, "
        "prefix_node_prompt_tokens, prefix_unattributed_tokens, created_at) "
        "VALUES (?, ?, ?, ?, 1, 'claude_code.init', ?, ?, NULL, NULL, ?, ?, ?, ?, "
        "strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))",
        (str(uuid.uuid4()), run_id, node_run_id, node_id, prefix_tokens,
         _PREFIX_DERIVATION, instruction_files, listings, node_prompt, unattributed),
    )


def _seed_turns(
    connection: sqlite3.Connection, run_id: str, node_run_id: str, node_id: str
) -> None:
    for index, (kind, source, tool, read, write, inp, out) in enumerate(_PREPARE_TURNS):
        connection.execute(
            "INSERT INTO node_run_turns (id, run_id, node_run_id, node_id, "
            "attempt_number, turn_index, turn_kind, prompt_source, tool_name, "
            "cache_read_tokens, cache_write_tokens, input_tokens, output_tokens, "
            "created_at) VALUES (?, ?, ?, ?, 1, ?, ?, ?, ?, ?, ?, ?, ?, "
            "strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))",
            (str(uuid.uuid4()), run_id, node_run_id, node_id, index, kind, source,
             tool, read, write, inp, out),
        )


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    target = parser.add_mutually_exclusive_group(required=True)
    target.add_argument("--run-id", help="the finished forked-review run to seed")
    target.add_argument("--latest", action="store_true",
                        help="seed the newest finished forked-review run")
    parser.add_argument("--db", type=Path, default=None,
                        help="state database (default: $ARTALIZED_DB_PATH or ~/.artalized/state.db)")
    args = parser.parse_args()

    db_path = args.db or default_db_path()
    if not db_path.exists():
        print(f"ERROR: state database not found: {db_path}", file=sys.stderr)
        return 1
    connection = sqlite3.connect(db_path)
    try:
        run_id = args.run_id or find_latest_run(connection)
        if run_id is None:
            print("ERROR: no forked-review run found; run the pipeline first", file=sys.stderr)
            return 1
        written = seed_run(connection, run_id)
    finally:
        connection.close()
    if written == 0:
        print(f"Run {run_id} already has a usage ledger (or no matching nodes); nothing seeded.")
        return 0
    print(f"Seeded {written} invocations for run {run_id}. Open it in the run monitor: "
          "Tokens tab (bottom panel) and the `prepare` node's Interactions tab.")
    print("NOTE: these token figures are SEEDED demo data, not measured usage -- "
          "no model was called to produce them.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
