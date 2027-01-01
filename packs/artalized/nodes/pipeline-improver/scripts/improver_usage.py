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

"""Per-variant usage analysis of offered versus used context (REQ-PLATFORM-062).

``capture_usage`` reads one run's isolated state DB at measurement time;
``variant_usage`` aggregates the stored per-run captures into a remove list
(offered tools no run called) and an administration list per node. An unknown
offered context stays ``None`` -- never "remove nothing" or "remove everything".
"""

from __future__ import annotations

import json
import sqlite3
import statistics
from pathlib import Path
from typing import Any

import improver_admin
from improver_trace import SIMULATED_USER_KEY

_EVIDENCE_CAP = 5


def _node_key(node_id: str, short_id: str | None) -> str:
    return short_id or node_id


def _is_agent(pipeline_doc: dict[str, Any], node_id: str, short_id: str | None) -> bool:
    nodes = (pipeline_doc.get("pipeline", {}) or {}).get("nodes", {}) or {}
    declared = nodes.get(short_id) or nodes.get(node_id)
    node_type = declared.get("type") if isinstance(declared, dict) else None
    return node_type in (None, "agent")


def _decode(value: str | None) -> Any:
    return None if value is None else json.loads(value)


def _offered_row(conn: sqlite3.Connection, run_id: str) -> dict[str, dict[str, Any]]:
    rows = conn.execute(
        "SELECT node_id, attempt_number, builtin_tools, mcp_servers, instruction_files, prefix_tokens "
        "FROM node_run_offered_context WHERE run_id = ? ORDER BY attempt_number, created_at, rowid",
        (run_id,),
    ).fetchall()
    latest: dict[str, dict[str, Any]] = {}
    for node_id, _attempt, builtin, servers, files, prefix in rows:
        latest[node_id] = {
            "builtin_tools": _decode(builtin),
            "mcp_servers": _decode(servers),
            "instruction_files": _decode(files),
            "prefix_tokens": prefix,
        }
    return latest


def _main_agent_filter(conn: sqlite3.Connection) -> str:
    """SQL predicate keeping only the node's own agent turns (REQ-PIPELINE-119).

    A ledger created before the sub-agent marker existed has every turn on the
    main agent, so it needs no predicate.
    """
    columns = {row[1] for row in conn.execute("PRAGMA table_info(node_run_turns)")}
    return " AND sub_agent_tool_use_id IS NULL" if "sub_agent_tool_use_id" in columns else ""


def _called_tools(conn: sqlite3.Connection, run_id: str) -> dict[str, set[str]]:
    called: dict[str, set[str]] = {}
    for node_id, tool_name in conn.execute(
        "SELECT DISTINCT node_id, tool_name FROM node_run_turns WHERE run_id = ? AND tool_name IS NOT NULL"
        + _main_agent_filter(conn),
        (run_id,),
    ):
        called.setdefault(node_id, set()).add(tool_name)
    return called


def _chunk_calls(conn: sqlite3.Connection, run_id: str) -> dict[str, list[tuple[str, Any]]]:
    calls: dict[str, list[tuple[str, Any]]] = {}
    rows = conn.execute(
        "SELECT node_runs.node_id, chunks.content FROM node_run_output_chunks AS chunks "
        "JOIN node_runs ON node_runs.id = chunks.node_run_id "
        "WHERE chunks.run_id = ? ORDER BY node_runs.rowid, chunks.seq",
        (run_id,),
    )
    for node_id, content in rows:
        for line in str(content).splitlines():
            parsed = improver_admin.parse_tool_chunk(line)
            if parsed is not None:
                calls.setdefault(node_id, []).append(parsed)
    return calls


def tool_call_counts(db_path: Path, run_id: str | None) -> dict[str, int]:
    """Count recorded tool-call turns per node key for one run.

    A node whose turns called no tool counts 0. A node with no ``node_run_turns`` rows is absent (count unknown), never 0.
    """
    if run_id is None or not Path(db_path).is_file():
        return {}
    conn = sqlite3.connect(str(db_path))
    try:
        short_ids = dict(
            conn.execute("SELECT DISTINCT node_id, short_id FROM node_runs WHERE run_id = ?", (run_id,)).fetchall()
        )
        rows = conn.execute(
            "SELECT node_id, COUNT(tool_name) FROM node_run_turns WHERE run_id = ?"
            + _main_agent_filter(conn)
            + " GROUP BY node_id",
            (run_id,),
        ).fetchall()
    except sqlite3.Error:
        return {}
    finally:
        conn.close()
    return {_node_key(node_id, short_ids.get(node_id)): count for node_id, count in rows}


def turn_counts(db_path: Path, run_id: str | None) -> dict[str, int]:
    """Count every recorded main-agent turn per node key for one run.

    Unlike ``tool_call_counts`` this counts all of a node's own turns, with or
    without a tool call. A node with no ``node_run_turns`` rows is absent
    (turns unknown), never 0.
    """
    if run_id is None or not Path(db_path).is_file():
        return {}
    conn = sqlite3.connect(str(db_path))
    try:
        short_ids = dict(
            conn.execute("SELECT DISTINCT node_id, short_id FROM node_runs WHERE run_id = ?", (run_id,)).fetchall()
        )
        rows = conn.execute(
            "SELECT node_id, COUNT(*) FROM node_run_turns WHERE run_id = ?"
            + _main_agent_filter(conn)
            + " GROUP BY node_id",
            (run_id,),
        ).fetchall()
    except sqlite3.Error:
        return {}
    finally:
        conn.close()
    return {_node_key(node_id, short_ids.get(node_id)): count for node_id, count in rows}


def capture_usage(db_path: Path, run_id: str | None, pipeline_doc: dict[str, Any]) -> dict[str, Any]:
    """Return per-agent-node offered/called/classified data for one run (``{}`` if unavailable)."""
    result: dict[str, Any] = {}
    if run_id is None or not Path(db_path).is_file():
        return result
    conn = sqlite3.connect(str(db_path))
    try:
        node_rows = conn.execute(
            "SELECT DISTINCT node_id, short_id FROM node_runs WHERE run_id = ? ORDER BY rowid", (run_id,)
        ).fetchall()
        offered = _offered_row(conn, run_id)
        called = _called_tools(conn, run_id)
        chunk_calls = _chunk_calls(conn, run_id)
    except sqlite3.Error:
        return {}
    finally:
        conn.close()
    for node_id, short_id in node_rows:
        if node_id == SIMULATED_USER_KEY or not _is_agent(pipeline_doc, node_id, short_id):
            continue
        calls = chunk_calls.get(node_id, [])
        names = set(called.get(node_id, set())) | {name for name, _input in calls}
        result[_node_key(node_id, short_id)] = {
            "offered": offered.get(node_id),
            "called_tools": sorted(names),
            "calls": [dict(item) for item in improver_admin.classify_calls(calls)],
        }
    return result


def _offered_tool_names(offered: dict[str, Any]) -> set[str] | None:
    builtin, servers = offered.get("builtin_tools"), offered.get("mcp_servers")
    if builtin is None and servers is None:
        return None
    names = set(builtin or [])
    for server in servers or []:
        for tool in server.get("tools") or []:
            names.add(tool if tool.startswith("mcp__") else f"mcp__{server.get('name')}__{tool}")
    return names


def _median(values: list[int]) -> float | None:
    return statistics.median(values) if values else None


def _node_usage(captures: list[dict[str, Any]]) -> dict[str, Any]:
    offered_names: set[str] = set()
    known = False
    called: set[str] = set()
    builtin_count: set[str] = set()
    server_names: set[str] = set()
    mcp_tools: set[str] = set()
    files: set[str] = set()
    prefixes: list[int] = []
    entries: list[dict[str, Any]] = []
    for capture in captures:
        called.update(capture.get("called_tools") or [])
        entries.extend(item for item in capture.get("calls") or [] if item["kind"] == improver_admin.KIND_ADMINISTRATION)
        offered = capture.get("offered")
        if not offered:
            continue
        names = _offered_tool_names(offered)
        if names is not None:
            known = True
            offered_names |= names
        builtin_count.update(offered.get("builtin_tools") or [])
        for server in offered.get("mcp_servers") or []:
            server_names.add(server.get("name"))
            mcp_tools.update(f"{server.get('name')}/{tool}" for tool in server.get("tools") or [])
        files.update(offered.get("instruction_files") or [])
        if offered.get("prefix_tokens") is not None:
            prefixes.append(offered["prefix_tokens"])
    counts: dict[str, int] = {}
    capped: dict[str, list[dict[str, Any]]] = {}
    for item in entries:
        counts[item["category"]] = counts.get(item["category"], 0) + 1
        bucket = capped.setdefault(item["category"], [])
        if len(bucket) < _EVIDENCE_CAP:
            bucket.append(item)
    has_offered = any(capture.get("offered") for capture in captures)
    return {
        "remove_list": sorted(offered_names - called) if known else None,
        "administration": {"counts": counts, "evidence": capped},
        "offered_totals": {
            "builtin_tools": len(builtin_count) if has_offered else None,
            "mcp_servers": len(server_names) if has_offered else None,
            "mcp_tools": len(mcp_tools) if has_offered else None,
            "instruction_files": len(files) if has_offered else None,
            "prefix_tokens_median": _median(prefixes),
        },
    }


def variant_usage(runs: list[dict[str, Any] | None]) -> dict[str, Any]:
    """Aggregate per-run ``capture_usage`` dicts into per-node remove and administration lists."""
    by_node: dict[str, list[dict[str, Any]]] = {}
    for usage in runs:
        for node_key, capture in (usage or {}).items():
            by_node.setdefault(node_key, []).append(capture)
    return {node_key: _node_usage(captures) for node_key, captures in by_node.items()}
