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

"""Node execution analytics (REQ-UI-112).

Aggregates, a per-execution time series, a two-definition comparison and a
per-pipeline rollup over `node_runs` rows. The execution set of every query is
the one `node_history.build_execution_scope` selects for the listing, so an
aggregate always describes exactly the executions the history lists for the
same filters. One execution is one `node_runs` row; rows whose detail was
pruned still count because every aggregated column survives retention pruning.
"""

from __future__ import annotations

import sqlite3
from typing import Any

from artalized_pipeline.sample_statistics import nearest_rank as _nearest_rank

from .node_history import (
    DURATION_SQL,
    PROJECT_SCOPE_SQL,
    REPLAY_EXCLUSION_SQL,
    WATCHDOG_RECOVERIES_SQL,
    NodeHistoryQueryError,
    build_execution_scope,
)

SERIES_LIMIT = 500
ROLLUP_SORT_KEYS = ("total_tokens", "failure_rate", "p95_duration")
DEFAULT_ROLLUP_SORT = "total_tokens"
_TOKEN_KINDS = {
    "input": "usage_input_tokens",
    "output": "usage_output_tokens",
    "cache_creation": "usage_cache_creation_tokens",
    "cache_read": "usage_cache_read_tokens",
    "thinking": "usage_thinking_tokens",
}
_KNOWN_STATUSES = ("completed", "failed", "cancelled", "skipped")
_RATE_DIGITS = 4
_DURATION_DIGITS = 3
_COMPARED_METRICS = (
    "failure_rate",
    "duration_seconds.p50",
    "duration_seconds.p95",
    "duration_seconds.max",
    *(f"tokens.{kind}.mean" for kind in (*_TOKEN_KINDS, "total")),
    "cost.mean",
    "retry_rate",
    "watchdog_recovery_rate",
)
SELECT_COLUMNS = (
    "n.id AS node_run_id, n.run_id, n.status, n.start_timestamp, n.attempt, "
    "n.definition_hash, n.sub_run_depth, n.node_identity, n.reported_cost, "
    + ", ".join(f"n.{column}" for column in _TOKEN_KINDS.values())
    + f", {DURATION_SQL} AS duration_seconds, {WATCHDOG_RECOVERIES_SQL} AS watchdog_recoveries"
)


class NodeAnalyticsQueryError(NodeHistoryQueryError):
    """Raised for a malformed analytics request (bad sort key, hash, sample size or range)."""


def _fetch_rows(conn: sqlite3.Connection, clauses: list[str], params: list) -> list[sqlite3.Row]:
    return conn.execute(
        f"SELECT {SELECT_COLUMNS} FROM node_runs n JOIN runs r ON r.id = n.run_id "
        f"WHERE {' AND '.join(clauses)} ORDER BY n.start_timestamp ASC, n.id ASC",
        params,
    ).fetchall()


def _rate(count: int, total: int) -> float | None:
    return round(count / total, _RATE_DIGITS) if total else None


def _duration_block(rows: list[sqlite3.Row]) -> dict:
    durations = sorted(
        row["duration_seconds"]
        for row in rows
        if row["status"] in ("completed", "failed") and row["duration_seconds"] is not None
    )
    if not durations:
        return {"p50": None, "p95": None, "max": None, "sample_count": 0}
    return {
        "p50": round(_nearest_rank(durations, 0.5), _DURATION_DIGITS),
        "p95": round(_nearest_rank(durations, 0.95), _DURATION_DIGITS),
        "max": round(durations[-1], _DURATION_DIGITS),
        "sample_count": len(durations),
    }


def _value_block(values: list[float | int], empty_total: float | None) -> dict:
    """Total, mean and reporting count over the values that were reported (non-NULL).

    `empty_total` is the total when nothing was reported: 0 for token counts,
    None for cost, which is "not reported" rather than zero.
    """
    if not values:
        return {"total": empty_total, "mean": None, "reported_count": 0}
    total = sum(values)
    return {
        "total": round(total, 6) if isinstance(total, float) else total,
        "mean": round(total / len(values), _RATE_DIGITS),
        "reported_count": len(values),
    }


def _token_blocks(rows: list[sqlite3.Row]) -> dict:
    blocks = {
        kind: _value_block([row[column] for row in rows if row[column] is not None], 0)
        for kind, column in _TOKEN_KINDS.items()
    }
    per_execution_totals = []
    for row in rows:
        reported = [row[column] for column in _TOKEN_KINDS.values() if row[column] is not None]
        if reported:
            per_execution_totals.append(sum(reported))
    blocks["total"] = _value_block(per_execution_totals, 0)
    return blocks


def aggregate_rows(rows: list[sqlite3.Row]) -> dict:
    """Return the metric block for a set of executions (see design.md wire contract)."""
    execution_count = len(rows)
    status_counts = {status: 0 for status in _KNOWN_STATUSES}
    status_counts["other"] = 0
    for row in rows:
        key = row["status"] if row["status"] in _KNOWN_STATUSES else "other"
        status_counts[key] += 1
    judged = status_counts["completed"] + status_counts["failed"]
    return {
        "execution_count": execution_count,
        "status_counts": status_counts,
        "failure_rate": _rate(status_counts["failed"], judged),
        "duration_seconds": _duration_block(rows),
        "tokens": _token_blocks(rows),
        "cost": _value_block(
            [row["reported_cost"] for row in rows if row["reported_cost"] is not None], None
        ),
        "retry_rate": _rate(sum(1 for row in rows if (row["attempt"] or 1) > 1), execution_count),
        "watchdog_recovery_rate": _rate(
            sum(1 for row in rows if row["watchdog_recoveries"] > 0), execution_count
        ),
        "watchdog_recoveries": sum(int(row["watchdog_recoveries"]) for row in rows),
    }


def _series_points(rows: list[sqlite3.Row]) -> list[dict]:
    points = []
    previous_hash = None
    for index, row in enumerate(rows):
        reported = [row[column] for column in _TOKEN_KINDS.values() if row[column] is not None]
        points.append(
            {
                "node_run_id": row["node_run_id"],
                "run_id": row["run_id"],
                "start_timestamp": row["start_timestamp"],
                "status": row["status"],
                "duration_seconds": (
                    None
                    if row["duration_seconds"] is None
                    else round(row["duration_seconds"], _DURATION_DIGITS)
                ),
                "attempt": row["attempt"],
                "definition_hash": row["definition_hash"],
                "hash_changed": index > 0 and row["definition_hash"] != previous_hash,
                "total_tokens": sum(reported) if reported else None,
                "usage": {
                    "input_tokens": row["usage_input_tokens"],
                    "output_tokens": row["usage_output_tokens"],
                    "cache_creation_tokens": row["usage_cache_creation_tokens"],
                    "cache_read_tokens": row["usage_cache_read_tokens"],
                    "thinking_tokens": row["usage_thinking_tokens"],
                },
                "reported_cost": row["reported_cost"],
                "watchdog_recoveries": int(row["watchdog_recoveries"]),
            }
        )
        previous_hash = row["definition_hash"]
    return points


def node_analytics(
    conn: sqlite3.Connection, project_id: str, identity: str, filters: dict | None = None
) -> dict:
    """Return the aggregates and the newest-500 time series of a node's filtered executions."""
    clauses, params = build_execution_scope(project_id, identity, filters)
    rows = _fetch_rows(conn, clauses, params)
    truncated = len(rows) > SERIES_LIMIT
    return {
        "node_identity": identity,
        "filters": {name: value for name, value in (filters or {}).items() if value is not None},
        "aggregates": aggregate_rows(rows),
        "series": _series_points(rows[-SERIES_LIMIT:]),
        "series_truncated": truncated,
    }


def definition_hash_aggregates(conn: sqlite3.Connection, definition_hash: str) -> dict:
    """Return the metric block over every executed run of one definition hash.

    The efficiency baseline of the deep audit (REQ-PIPELINE-152): the same
    aggregates the node analytics report, over the executions that actually ran
    (completed or failed), whatever project or run they belong to.
    """
    rows = _fetch_rows(
        conn,
        ["n.definition_hash = ?", "n.status IN ('completed', 'failed')", REPLAY_EXCLUSION_SQL],
        [definition_hash],
    )
    return aggregate_rows(rows)


def _validate_min_sample(min_sample: object) -> int:
    if isinstance(min_sample, bool) or not isinstance(min_sample, int) or min_sample < 1:
        raise NodeAnalyticsQueryError("min_sample must be a positive integer")
    return min_sample


def _resolve_hash(
    conn: sqlite3.Connection, project_id: str, identity: str, hash_prefix: object
) -> str | None:
    """Resolve a hash prefix to the one full hash it matches for the identity, or None."""
    if not isinstance(hash_prefix, str) or not hash_prefix:
        raise NodeAnalyticsQueryError("definition hashes must be non-empty strings")
    clauses, params = build_execution_scope(project_id, identity, {"definition_hash": hash_prefix})
    matches = [
        row[0]
        for row in conn.execute(
            "SELECT DISTINCT n.definition_hash FROM node_runs n JOIN runs r ON r.id = n.run_id "
            f"WHERE {' AND '.join(clauses)} ORDER BY n.definition_hash",
            params,
        )
    ]
    if len(matches) > 1:
        raise NodeAnalyticsQueryError(f"ambiguous definition hash prefix: {hash_prefix}")
    return matches[0] if matches else None


def _side(
    conn: sqlite3.Connection,
    project_id: str,
    identity: str,
    hash_prefix: str,
    filters: dict,
) -> dict:
    resolved = _resolve_hash(conn, project_id, identity, hash_prefix)
    clauses, params = build_execution_scope(
        project_id, identity, {**filters, "definition_hash": resolved or hash_prefix}
    )
    return {
        "hash_prefix": hash_prefix,
        "definition_hash": resolved,
        "aggregates": aggregate_rows(_fetch_rows(conn, clauses, params)),
    }


def _metric_value(aggregates: dict, path: str) -> float | None:
    value: Any = aggregates
    for part in path.split("."):
        value = value[part]
    return value


def _delta(aggregates_a: dict, aggregates_b: dict) -> dict:
    delta: dict[str, dict[str, float | None]] = {}
    for path in _COMPARED_METRICS:
        before, after = _metric_value(aggregates_a, path), _metric_value(aggregates_b, path)
        if before is None or after is None:
            delta[path] = {"absolute": None, "relative": None}
            continue
        delta[path] = {
            "absolute": round(after - before, 6),
            "relative": round((after - before) / before, _RATE_DIGITS) if before else None,
        }
    return delta


def _insufficient_reason(count_a: int, count_b: int, min_sample: int) -> str | None:
    short_a, short_b = count_a < min_sample, count_b < min_sample
    if short_a and short_b:
        return (
            f"side A has {count_a} executions and side B has {count_b} executions, "
            f"below the minimum sample of {min_sample}"
        )
    if short_a:
        return f"side A has {count_a} executions, below the minimum sample of {min_sample}"
    if short_b:
        return f"side B has {count_b} executions, below the minimum sample of {min_sample}"
    return None


def compare_definitions(
    conn: sqlite3.Connection,
    project_id: str,
    identity: str,
    hash_a: str,
    hash_b: str,
    filters: dict | None,
    min_sample: int,
) -> dict:
    """Compare two definition hashes of one node; no delta when a side is under `min_sample`."""
    _validate_min_sample(min_sample)
    side_filters = {name: value for name, value in (filters or {}).items() if value is not None}
    if "definition_hash" in side_filters:
        raise NodeAnalyticsQueryError("filters may not contain definition_hash in a comparison")
    side_a = _side(conn, project_id, identity, hash_a, side_filters)
    side_b = _side(conn, project_id, identity, hash_b, side_filters)
    reason = _insufficient_reason(
        side_a["aggregates"]["execution_count"],
        side_b["aggregates"]["execution_count"],
        min_sample,
    )
    return {
        "node_identity": identity,
        "min_sample": min_sample,
        "a": side_a,
        "b": side_b,
        "delta": None if reason else _delta(side_a["aggregates"], side_b["aggregates"]),
        "reason": reason,
    }


def _rollup_sort_value(entry: dict, sort_by: str) -> float | None:
    aggregates = entry["aggregates"]
    if sort_by == "total_tokens":
        return aggregates["tokens"]["total"]["total"]
    if sort_by == "failure_rate":
        return aggregates["failure_rate"]
    return aggregates["duration_seconds"]["p95"]


def _sorted_rollup(entries: list[dict], sort_by: str) -> list[dict]:
    scored: list[tuple[float, dict]] = []
    missing: list[dict] = []
    for entry in entries:
        value = _rollup_sort_value(entry, sort_by)
        if value is None:
            missing.append(entry)
        else:
            scored.append((value, entry))
    scored.sort(key=lambda pair: pair[1]["node_identity"])
    scored.sort(key=lambda pair: pair[0], reverse=True)
    missing.sort(key=lambda entry: entry["node_identity"])
    return [entry for _, entry in scored] + missing


def pipeline_rollup(
    conn: sqlite3.Connection,
    project_id: str,
    pipeline_id: str,
    started_after: object = None,
    started_before: object = None,
    sort_by: str | None = None,
) -> dict:
    """Rank the nodes that ran in a pipeline's runs, across every sub-run depth.

    A pipeline not registered in the project, or an inverted time range, yields
    no nodes rather than an error, so the response never reveals whether another
    project owns the pipeline.
    """
    sort_key = DEFAULT_ROLLUP_SORT if sort_by is None else sort_by
    if sort_key not in ROLLUP_SORT_KEYS:
        raise NodeAnalyticsQueryError(f"sort_by must be one of: {', '.join(ROLLUP_SORT_KEYS)}")
    clauses = [
        "r.pipeline_id = ?",
        PROJECT_SCOPE_SQL,
        "n.node_identity IS NOT NULL",
        REPLAY_EXCLUSION_SQL,
    ]
    params: list = [pipeline_id, project_id]
    for name, predicate, value in (
        ("started_after", "n.start_timestamp >= ?", started_after),
        ("started_before", "n.start_timestamp <= ?", started_before),
    ):
        if value is None:
            continue
        if not isinstance(value, str):
            raise NodeAnalyticsQueryError(f"{name} must be a string")
        clauses.append(predicate)
        params.append(value)
    grouped: dict[str, list[sqlite3.Row]] = {}
    for row in _fetch_rows(conn, clauses, params):
        grouped.setdefault(row["node_identity"], []).append(row)
    entries = [
        {
            "node_identity": identity,
            "sub_run_depth": min(row["sub_run_depth"] or 0 for row in rows),
            "aggregates": aggregate_rows(rows),
        }
        for identity, rows in grouped.items()
    ]
    return {
        "pipeline_id": pipeline_id,
        "sort_by": sort_key,
        "nodes": _sorted_rollup(entries, sort_key),
    }
