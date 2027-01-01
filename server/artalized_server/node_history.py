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

"""Node execution history queries (REQ-SERVER-039 AC-002, AC-003).

One execution is one `node_runs` row (each retry attempt is its own row).
Listing is project-scoped, newest first, with keyset pagination on
`(start_timestamp, id)`. Detail is assembled from existing records only:
`node_runs` columns, the run variable store, `node_run_turns` and the
engine incident table (watchdog recoveries). The detail also carries the
latest attempt's prefix composition from `node_run_offered_context`
(REQ-PIPELINE-111 AC-005).
"""

from __future__ import annotations

import base64
import hashlib
import json
import sqlite3
from pathlib import Path

from artalized_pipeline.history_blobs import blob_root_for, resolve_blob_fields
from artalized_pipeline.history_blobs import load as load_blob
from artalized_pipeline.identity import _decode_prefix_derivation
from artalized_pipeline.invocation_evidence import SECRET_KEY_PATTERN
from artalized_pipeline.node_turns import sub_agent_marker
from artalized_pipeline.watchdog_status import watchdog_not_attempted

from .audit_verdicts import (
    execution_audit_tokens,
    list_deep_verdicts_for_node_run,
    list_verdicts_for_node_run,
)
from .node_type_names import with_current_node_type_names

DEFAULT_PAGE_LIMIT = 50
MAX_PAGE_LIMIT = 200
REDACTED_VALUE = "***"

_PROJECT_SCOPE = (
    "EXISTS (SELECT 1 FROM pipelines p "
    "JOIN projects pr ON rtrim(p.workspace_path, '/') = rtrim(pr.workspace_path, '/') "
    "WHERE p.id = r.pipeline_id AND pr.id = ?)"
)
_DURATION_SQL = "((julianday(n.end_timestamp) - julianday(n.start_timestamp)) * 86400.0)"
_TOKENS_SQL = (
    "(COALESCE(n.usage_input_tokens, 0) + COALESCE(n.usage_output_tokens, 0) "
    "+ COALESCE(n.usage_cache_creation_tokens, 0) + COALESCE(n.usage_cache_read_tokens, 0) "
    "+ COALESCE(n.usage_thinking_tokens, 0))"
)
# The profile the attempt resolved, stamped per node run; older rows fall back
# to the run's override column (NULL there means the declared default).
_BINDING_PROFILE_SQL = "COALESCE(n.binding_profile, r.binding_profile)"
# filter name -> (SQL predicate, takes a value)
_FILTERS: dict[str, str] = {
    "started_after": "n.start_timestamp >= ?",
    "started_before": "n.start_timestamp <= ?",
    "status": "n.status = ?",
    # Prefix match: the UI and CLI show a short hash that can be typed back in;
    # a full 64-character hash still matches only itself.
    "definition_hash": "instr(n.definition_hash, ?) = 1",
    "pack_revision": "n.pack_revision = ?",
    "served_model": "n.served_model = ?",
    "binding_profile": f"{_BINDING_PROFILE_SQL} = ?",
    "run_id": "n.run_id = ?",
    "sub_run_depth": "n.sub_run_depth = ?",
    "min_duration_seconds": f"{_DURATION_SQL} >= ?",
    "max_duration_seconds": f"{_DURATION_SQL} <= ?",
    "min_tokens": f"{_TOKENS_SQL} >= ?",
    "max_tokens": f"{_TOKENS_SQL} <= ?",
}
# Replay runs (REQ-PIPELINE-108) are experiments, not production executions, so
# every node-history and analytics scope leaves them out unless a caller opts in.
REPLAY_EXCLUSION_SQL = "r.replay_of_node_run_id IS NULL"
INCLUDE_REPLAYS_FILTER = "include_replays"
FILTER_NAMES = frozenset(_FILTERS) | {INCLUDE_REPLAYS_FILTER}
# Recovery attempts the Agent Watchdog recorded in `engine_incidents` for one
# `node_runs` row `n`; shared by the execution detail and the analytics so the
# per-execution count and the recovery rate never disagree.
WATCHDOG_RECOVERIES_SQL = (
    "(SELECT COALESCE(SUM(e.attempts), 0) FROM engine_incidents e "
    "WHERE e.run_id = n.run_id "
    "AND (e.node_id = n.node_id OR e.node_id = COALESCE(NULLIF(n.short_id, ''), n.node_id)))"
)
PROJECT_SCOPE_SQL = _PROJECT_SCOPE
DURATION_SQL = _DURATION_SQL


class NodeHistoryQueryError(ValueError):
    """Raised for a malformed filter, cursor or limit."""


def _encode_cursor(start_timestamp: str, node_run_id: str) -> str:
    raw = json.dumps([start_timestamp, node_run_id]).encode("utf-8")
    return base64.urlsafe_b64encode(raw).decode("ascii")


def _decode_cursor(cursor: str) -> tuple[str, str]:
    try:
        start_timestamp, node_run_id = json.loads(base64.urlsafe_b64decode(cursor.encode("ascii")))
        if not isinstance(start_timestamp, str) or not isinstance(node_run_id, str):
            raise ValueError
    except (ValueError, TypeError) as error:
        raise NodeHistoryQueryError("invalid cursor") from error
    return start_timestamp, node_run_id


def _duration_seconds(row: sqlite3.Row) -> float | None:
    if row["duration_seconds"] is None:
        return None
    return round(row["duration_seconds"], 3)


def _summary(row: sqlite3.Row) -> dict:
    return {
        "node_run_id": row["id"],
        "run_id": row["run_id"],
        "node_identity": row["node_identity"],
        "definition_hash": row["definition_hash"],
        "execution_root_commit": row["execution_root_commit"],
        "sub_run_depth": row["sub_run_depth"],
        "status": row["status"],
        "start_timestamp": row["start_timestamp"],
        "end_timestamp": row["end_timestamp"],
        "duration_seconds": _duration_seconds(row),
        "attempt": row["attempt"],
        "pack_revision": row["pack_revision"],
        "served_model": row["served_model"],
        "binding_profile": row["effective_binding_profile"],
        "total_tokens": row["total_tokens"],
        "usage": {
            "input_tokens": row["usage_input_tokens"],
            "output_tokens": row["usage_output_tokens"],
            "cache_creation_tokens": row["usage_cache_creation_tokens"],
            "cache_read_tokens": row["usage_cache_read_tokens"],
            "thinking_tokens": row["usage_thinking_tokens"],
        },
        "detail_pruned": bool(row["detail_pruned"]),
    }


def build_execution_scope(
    project_id: str, identity: str, filters: dict | None
) -> tuple[list[str], list]:
    """Return the WHERE clauses and parameters selecting a node identity's executions.

    The one definition of "the executions of this node under these filters",
    shared by the listing and the analytics so both always cover the same set.
    Clauses reference `node_runs n JOIN runs r`. Replay runs are excluded unless
    the `include_replays` filter is true (REQ-PIPELINE-108).

    Raises:
        NodeHistoryQueryError: a filter name is not in `FILTER_NAMES`, or
            `include_replays` is not a boolean.
    """
    filters = filters or {}
    unknown = set(filters) - FILTER_NAMES
    if unknown:
        raise NodeHistoryQueryError(f"unknown filter(s): {', '.join(sorted(unknown))}")
    include_replays = filters.get(INCLUDE_REPLAYS_FILTER)
    if include_replays is not None and not isinstance(include_replays, bool):
        raise NodeHistoryQueryError(f"{INCLUDE_REPLAYS_FILTER} must be a boolean")
    clauses = ["n.node_identity = ?", _PROJECT_SCOPE]
    params: list = [identity, project_id]
    if not include_replays:
        clauses.append(REPLAY_EXCLUSION_SQL)
    for name, value in filters.items():
        if value is None or name == INCLUDE_REPLAYS_FILTER:
            continue
        clauses.append(_FILTERS[name])
        params.append(value)
    return clauses, params


def list_node_executions(
    conn: sqlite3.Connection,
    project_id: str,
    identity: str,
    filters: dict | None = None,
    cursor: str | None = None,
    limit: int | None = None,
) -> dict:
    """Return one page of a node identity's executions, newest first."""
    clauses, params = build_execution_scope(project_id, identity, filters)
    page_limit = DEFAULT_PAGE_LIMIT if limit is None else limit
    if isinstance(page_limit, bool) or not isinstance(page_limit, int) or page_limit < 1:
        raise NodeHistoryQueryError("limit must be a positive integer")
    page_limit = min(page_limit, MAX_PAGE_LIMIT)

    if cursor:
        cursor_start, cursor_id = _decode_cursor(cursor)
        clauses.append("(n.start_timestamp < ? OR (n.start_timestamp = ? AND n.id < ?))")
        params.extend([cursor_start, cursor_start, cursor_id])

    rows = conn.execute(
        f"SELECT n.*, {_BINDING_PROFILE_SQL} AS effective_binding_profile, "
        f"{_DURATION_SQL} AS duration_seconds, {_TOKENS_SQL} AS total_tokens "
        "FROM node_runs n JOIN runs r ON r.id = n.run_id "
        f"WHERE {' AND '.join(clauses)} "
        "ORDER BY n.start_timestamp DESC, n.id DESC LIMIT ?",
        (*params, page_limit + 1),
    ).fetchall()
    page = rows[:page_limit]
    next_cursor = (
        _encode_cursor(page[-1]["start_timestamp"], page[-1]["id"])
        if len(rows) > page_limit
        else None
    )
    return {
        "node_identity": identity,
        "executions": [_summary(row) for row in page],
        "next_cursor": next_cursor,
    }


def _redact(key: str, value: str) -> str:
    return REDACTED_VALUE if SECRET_KEY_PATTERN.search(key) else value


def resolved_inputs(conn: sqlite3.Connection, row: sqlite3.Row, blob_root: Path) -> dict | None:
    """The execution's inputs from the variable store; None once pruned."""
    if row["detail_pruned"]:
        return None
    scope_run_id = row["variable_scope"] or row["run_id"]
    try:
        rows = conn.execute(
            "SELECT key, value FROM run_variables WHERE run_id = ? AND scope = ?",
            (scope_run_id, f"nodes.{row['node_id']}.input"),
        ).fetchall()
    except sqlite3.OperationalError:  # no run has written variables yet
        rows = []
    return {item["key"]: _redact(item["key"], load_blob(blob_root, item["value"])) for item in rows}


def inputs_digest(inputs: dict | None) -> str | None:
    """Stable digest of an execution's recorded inputs; None when none were recorded.

    Sorted-key JSON hashed with sha256, so the same inputs digest identically
    however they were stored. A recorded empty input set (a node that takes no
    inputs) digests like any other; `None` means the inputs are unavailable
    (pruned), which is not evidence that they matched.
    """
    digest = None
    if inputs is not None:
        canonical = json.dumps(inputs, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
        digest = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
    return digest


def _watchdog_recoveries(conn: sqlite3.Connection, row: sqlite3.Row) -> int:
    """Recovery attempts the Agent Watchdog recorded in `engine_incidents` for this node."""
    result = conn.execute(
        f"SELECT {WATCHDOG_RECOVERIES_SQL} FROM node_runs n WHERE n.id = ?", (row["id"],)
    ).fetchone()
    return int(result[0])


def _watchdog_not_attempted(conn: sqlite3.Connection, row: sqlite3.Row) -> dict | None:
    """Why an enabled Agent Watchdog did not attempt recovery of this node (REQ-UI-115).

    Reads the node's incidents the way `WATCHDOG_RECOVERIES_SQL` does and
    returns the latest incident's structured reason, or None when no incident
    records a skipped recovery.
    """
    incidents = conn.execute(
        "SELECT e.attempts, e.suggested_fix FROM engine_incidents e "
        "WHERE e.run_id = ? "
        "AND (e.node_id = ? OR e.node_id = COALESCE(NULLIF(?, ''), ?)) "
        "ORDER BY e.last_occurred_at DESC, e.id DESC",
        (row["run_id"], row["node_id"], row["short_id"], row["node_id"]),
    ).fetchall()
    reason = None
    for incident in incidents:
        reason = watchdog_not_attempted(incident["attempts"], incident["suggested_fix"])
        if reason is not None:
            break
    return reason


_PREFIX_COMPONENT_COLUMNS = {
    "total_tokens": "prefix_tokens",
    "assistant_base_tokens": "prefix_assistant_base_tokens",
    "mcp_tool_schema_tokens": "prefix_mcp_tool_schema_tokens",
    "instruction_file_tokens": "prefix_instruction_file_tokens",
    "listing_tokens": "prefix_listing_tokens",
    "node_prompt_tokens": "prefix_node_prompt_tokens",
    "unattributed_tokens": "prefix_unattributed_tokens",
}


def _prefix_composition(conn: sqlite3.Connection, node_run_id: str) -> dict | None:
    """The latest attempt's prefix composition; None when no row was recorded or it was pruned.

    A column missing from a pre-migration database reads as `None` (unknown),
    never as 0.
    """
    row = conn.execute(
        "SELECT * FROM node_run_offered_context WHERE node_run_id = ? "
        "ORDER BY attempt_number DESC, created_at DESC, rowid DESC LIMIT 1",
        (node_run_id,),
    ).fetchone()
    composition = None
    if row is not None:
        available = row.keys()
        composition = {
            "attempt_number": row["attempt_number"],
            "source": row["source"],
        }
        for field, column in _PREFIX_COMPONENT_COLUMNS.items():
            composition[field] = row[column] if column in available else None
        stored_derivation = row["prefix_derivation"] if "prefix_derivation" in available else None
        composition["derivation"] = _decode_prefix_derivation(stored_derivation)
        # REQ-PIPELINE-124: per-source attribution of `instruction_file_tokens`; None
        # when the node declared no sources or the database predates the column.
        stored_sources = (
            row["prefix_instruction_sources"] if "prefix_instruction_sources" in available else None
        )
        composition["instruction_sources"] = (
            None if stored_sources is None else json.loads(stored_sources)
        )
    return composition


def get_node_execution(
    conn: sqlite3.Connection, db_path: Path, project_id: str, node_run_id: str
) -> dict | None:
    """Return one execution's detail, or None when absent or outside the project."""
    row = conn.execute(
        f"SELECT n.*, {_BINDING_PROFILE_SQL} AS effective_binding_profile, "
        f"{_DURATION_SQL} AS duration_seconds, {_TOKENS_SQL} AS total_tokens "
        "FROM node_runs n JOIN runs r ON r.id = n.run_id "
        f"WHERE n.id = ? AND {_PROJECT_SCOPE}",
        (node_run_id, project_id),
    ).fetchone()
    if row is None:
        return None
    blob_root = blob_root_for(db_path)
    detail = _summary(row)
    outputs = with_current_node_type_names(
        resolve_blob_fields(
            blob_root,
            {
                "output": row["output"],
                "output_detail": row["output_detail"],
                "failure_diagnostic": row["failure_diagnostic"],
            },
            ("output", "output_detail"),
        )
    )
    turns = conn.execute(
        "SELECT * FROM node_run_turns WHERE node_run_id = ? "
        "ORDER BY sub_agent_tool_use_id IS NOT NULL, turn_index, rowid",
        (node_run_id,),
    ).fetchall()
    detail.update(
        {
            "inputs": resolved_inputs(conn, row, blob_root),
            "output": outputs["output"],
            "output_detail": outputs["output_detail"],
            "retries": max(int(row["attempt"] or 1) - 1, 0),
            "watchdog_recoveries": _watchdog_recoveries(conn, row),
            "watchdog_not_attempted": _watchdog_not_attempted(conn, row),
            "failure_reason": row["failure_reason"],
            "failure_diagnostic": outputs["failure_diagnostic"],
            # REQ-PIPELINE-121 AC-006: when the engine ended an agent process that
            # idled after its final result; None for an execution it never ended.
            "stall_terminated_at": row["stall_terminated_at"],
            "prefix_composition": _prefix_composition(conn, node_run_id),
            # REQ-PIPELINE-107 AC-005: the run audit's verdicts for this execution
            # (empty when never audited) and the audit's own measured token cost of
            # the execution -- one auditor session judged every scope, so the cost
            # is the execution's, never a scope's.
            "audit_verdicts": list_verdicts_for_node_run(conn, node_run_id),
            # REQ-PIPELINE-152: the deep verdicts resting on this execution, each with the
            # deep audit that wrote it and every execution it judged.
            "deep_audit_verdicts": list_deep_verdicts_for_node_run(conn, node_run_id),
            "audit_tokens": execution_audit_tokens(conn, node_run_id),
            "turns": [
                {
                    "turn_index": turn["turn_index"],
                    "turn_kind": turn["turn_kind"],
                    "prompt_source": turn["prompt_source"],
                    "tool_name": turn["tool_name"],
                    "cache_read_tokens": turn["cache_read_tokens"],
                    "cache_write_tokens": turn["cache_write_tokens"],
                    "input_tokens": turn["input_tokens"],
                    "output_tokens": turn["output_tokens"],
                    "sub_agent": sub_agent_marker(turn),
                }
                for turn in turns
            ],
        }
    )
    return detail
