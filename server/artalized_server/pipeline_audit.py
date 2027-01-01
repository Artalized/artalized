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

"""Pipeline audit core (REQ-PIPELINE-151): run selection, node grouping and trend.

One call reads the terminal runs of one pipeline (newest first, replays left
out, scoped to the project), loads every `node_runs` row of those runs at every
sub-run depth and groups the rows by node identity with the `#attempt<N>`
suffix of a retried nested pipeline stripped, so a node is one entry however
often it was retried. Per node it reports the `node_analytics` aggregates
unchanged, a trend over time, a trend per pack revision and a shift mark at
each pack-revision boundary where a metric moved by more than
`SHIFT_RELATIVE_THRESHOLD`. Handoff runs, linked only by `parent_run_id`, are
not part of the selection, as in `pipeline_rollup`.

On top of the trend it reports findings, each naming the node-run and run ids it
rests on: inconsistency findings (the same definition and inputs ending differently,
a failure that passed on a retry, a failure rate that rises under overlap) and
no-earn-place findings (a node that never executed, a completed node that changed
nothing and whose output nobody reads, an agent whose output barely varies). A node
below `analytics_min_sample` executions is reported `too_few_runs` and judged by none
of them except `never_executed`. Findings are ranked into `suspects` (design D-11).

The audit is computed on every call and writes nothing.
"""

from __future__ import annotations

import json
import sqlite3
from datetime import datetime
from pathlib import Path
from typing import Any

from artalized_pipeline.audit_model import is_deterministic
from artalized_pipeline.history_blobs import blob_root_for, resolve_blob_fields
from artalized_pipeline.history_config import load_history_settings_or_defaults
from artalized_pipeline.ids import scope_attempt, strip_attempt_suffix

from .dag_edge_kinds import EDGE_KIND_RETRY
from .node_analytics import SELECT_COLUMNS, NodeAnalyticsQueryError, aggregate_rows
from .node_history import (
    PROJECT_SCOPE_SQL,
    REPLAY_EXCLUSION_SQL,
    inputs_digest,
    resolved_inputs,
)
from .node_type_names import current_node_type

DEFAULT_LAST_RUNS = 20
# A metric counts as shifted at a pack-revision boundary when it changed by more than this
# fraction of its value before the boundary (0.5 is a 50% relative change).
SHIFT_RELATIVE_THRESHOLD = 0.5
# The overlapped failure rate must exceed the solo failure rate by more than this.
OVERLAP_MARGIN = 0.25
# An agent node's output barely varies when distinct outputs / distinct inputs is below this.
LOW_VARIATION_SHARE = 0.5
UNKNOWN_ATTRIBUTION = "unknown"
ATTRIBUTED = "attributed"
CATEGORY_INCONSISTENCY = "inconsistency"
CATEGORY_NO_EARN_PLACE = "no_earn_place"
_CATEGORY_ORDER = {CATEGORY_INCONSISTENCY: 0, CATEGORY_NO_EARN_PLACE: 1}
_CONTAINER_TYPES = frozenset({"pipeline", "fan-out"})
_SETTLED_STATUSES = ("completed", "failed")
_TERMINAL_RUN_STATUSES = ("completed", "failed", "cancelled", "incomplete")
_ID_CHUNK = 500
_ROUND_DIGITS = 4
_SHIFT_METRICS = (
    "cost",
    "tokens",
    "duration_seconds",
    "failure_rate",
    "retry_rate",
    "watchdog_repair_rate",
    "skip_rate",
)
_NODE_SELECT_COLUMNS = (
    f"{SELECT_COLUMNS}, n.node_id, n.variable_scope, n.end_timestamp, n.pack_revision, "
    "n.node_type, n.workspace_files_changed, n.workspace_commits_made, "
    "n.workspace_change_attribution, n.workspace_root, n.detail_pruned, n.output"
)


def _validated_window_value(name: str, value: object) -> str | None:
    if value is not None and not isinstance(value, str):
        raise NodeAnalyticsQueryError(f"{name} must be a string")
    return value


def _validated_last_runs(last_runs: object) -> int | None:
    if last_runs is None:
        return None
    if isinstance(last_runs, bool) or not isinstance(last_runs, int) or last_runs < 1:
        raise NodeAnalyticsQueryError("last_runs must be a positive integer")
    return last_runs


def select_runs(
    conn: sqlite3.Connection,
    project_id: str,
    pipeline_id: str,
    last_runs: int | None = None,
    started_after: str | None = None,
    started_before: str | None = None,
) -> list[sqlite3.Row]:
    """The pipeline's terminal runs, newest first.

    Without a window the newest `DEFAULT_LAST_RUNS` (or `last_runs`) runs are
    selected. With `started_after` and/or `started_before` the window selects the
    runs and `last_runs`, when given, only caps it. Replay runs are excluded and the
    pipeline must belong to the project, so a foreign pipeline yields no runs.
    """
    cap = _validated_last_runs(last_runs)
    after = _validated_window_value("started_after", started_after)
    before = _validated_window_value("started_before", started_before)
    placeholders = ",".join("?" for _ in _TERMINAL_RUN_STATUSES)
    clauses = [
        "r.pipeline_id = ?",
        PROJECT_SCOPE_SQL,
        REPLAY_EXCLUSION_SQL,
        f"r.status IN ({placeholders})",
    ]
    params: list = [pipeline_id, project_id, *_TERMINAL_RUN_STATUSES]
    for predicate, value in (("r.start_timestamp >= ?", after), ("r.start_timestamp <= ?", before)):
        if value is not None:
            clauses.append(predicate)
            params.append(value)
    if cap is None and after is None and before is None:
        cap = DEFAULT_LAST_RUNS
    limit_sql = ""
    if cap is not None:
        limit_sql = " LIMIT ?"
        params.append(cap)
    return conn.execute(
        "SELECT r.id, r.run_number, r.start_timestamp, r.status, r.dag_snapshot_id FROM runs r "
        f"WHERE {' AND '.join(clauses)} ORDER BY r.start_timestamp DESC, r.id DESC{limit_sql}",
        params,
    ).fetchall()


def load_node_runs(conn: sqlite3.Connection, run_ids: list[str]) -> list[sqlite3.Row]:
    """The identified node runs of the given runs with their analytics columns, oldest first."""
    rows: list[sqlite3.Row] = []
    for start in range(0, len(run_ids), _ID_CHUNK):
        chunk = run_ids[start : start + _ID_CHUNK]
        marks = ",".join("?" for _ in chunk)
        rows.extend(
            conn.execute(
                f"SELECT {_NODE_SELECT_COLUMNS} FROM node_runs n "
                f"WHERE n.run_id IN ({marks}) AND n.node_identity IS NOT NULL",
                chunk,
            ).fetchall()
        )
    rows.sort(key=lambda row: (row["start_timestamp"], row["node_run_id"]))
    return rows


def _attempt_entry(row: sqlite3.Row) -> dict:
    attribution = row["workspace_change_attribution"]
    return {
        "node_run_id": row["node_run_id"],
        "run_id": row["run_id"],
        "attempt": row["attempt"],
        "scope_attempt": scope_attempt(row["variable_scope"]),
        "status": row["status"],
        "start_timestamp": row["start_timestamp"],
        "end_timestamp": row["end_timestamp"],
        "definition_hash": row["definition_hash"],
        "pack_revision": row["pack_revision"],
        "workspace_change": {
            "files_changed": row["workspace_files_changed"],
            "commits_made": row["workspace_commits_made"],
            "attribution": attribution if attribution else UNKNOWN_ATTRIBUTION,
        },
    }


def total_tokens(row: sqlite3.Row) -> int | None:
    """The tokens an execution reported, over all kinds; None when it reported none."""
    reported = [
        row[column]
        for column in (
            "usage_input_tokens",
            "usage_output_tokens",
            "usage_cache_creation_tokens",
            "usage_cache_read_tokens",
            "usage_thinking_tokens",
        )
        if row[column] is not None
    ]
    return sum(reported) if reported else None


def _time_point(row: sqlite3.Row) -> dict:
    duration = row["duration_seconds"]
    return {
        "node_run_id": row["node_run_id"],
        "run_id": row["run_id"],
        "start_timestamp": row["start_timestamp"],
        "cost": row["reported_cost"],
        "tokens": total_tokens(row),
        "duration_seconds": None if duration is None else round(duration, 3),
        "status": row["status"],
        "attempt": row["attempt"],
        "watchdog_recoveries": int(row["watchdog_recoveries"]),
        "pack_revision": row["pack_revision"],
    }


def _revision_block(pack_revision: str | None, rows: list[sqlite3.Row]) -> dict:
    aggregates = aggregate_rows(rows)
    count = aggregates["execution_count"]
    return {
        "pack_revision": pack_revision,
        "first_start_timestamp": rows[0]["start_timestamp"],
        "execution_count": count,
        "node_run_ids": [row["node_run_id"] for row in rows],
        "cost": aggregates["cost"]["mean"],
        "tokens": aggregates["tokens"]["total"]["mean"],
        "duration_seconds": aggregates["duration_seconds"]["p50"],
        "failure_rate": aggregates["failure_rate"],
        "retry_rate": aggregates["retry_rate"],
        "watchdog_repair_rate": aggregates["watchdog_recovery_rate"],
        "skip_rate": round(aggregates["status_counts"]["skipped"] / count, _ROUND_DIGITS),
    }


def _revision_blocks(rows: list[sqlite3.Row]) -> list[dict]:
    """One block per pack revision, ordered by the revision's first execution."""
    grouped: dict[str | None, list[sqlite3.Row]] = {}
    for row in rows:
        grouped.setdefault(row["pack_revision"], []).append(row)
    return [_revision_block(revision, group) for revision, group in grouped.items()]


def _shift(metric: str, before_block: dict, after_block: dict) -> dict | None:
    before, after = before_block[metric], after_block[metric]
    shift = None
    if before is not None and after is not None and before != after:
        relative = None if before == 0 else round((after - before) / before, _ROUND_DIGITS)
        if relative is None or abs(relative) > SHIFT_RELATIVE_THRESHOLD:
            shift = {
                "metric": metric,
                "from_pack_revision": before_block["pack_revision"],
                "to_pack_revision": after_block["pack_revision"],
                "before": before,
                "after": after,
                "relative_change": relative,
                "before_node_run_ids": before_block["node_run_ids"],
                "after_node_run_ids": after_block["node_run_ids"],
            }
    return shift


def _shifts(blocks: list[dict]) -> list[dict]:
    shifts = []
    for before_block, after_block in zip(blocks, blocks[1:]):
        for metric in _SHIFT_METRICS:
            shift = _shift(metric, before_block, after_block)
            if shift is not None:
                shifts.append(shift)
    return shifts


def _node_entry(
    identity: str, rows: list[sqlite3.Row], depth: int, node_type: str | None, min_sample: int
) -> dict:
    aggregates = aggregate_rows(rows)
    too_few_runs = len(rows) < min_sample
    blocks = _revision_blocks(rows) if rows else []
    return {
        "node_identity": identity,
        "sub_run_depth": depth,
        "node_type": node_type,
        "execution_count": len(rows),
        "total_cost": aggregates["cost"]["total"] or 0.0,
        "too_few_runs": too_few_runs,
        "aggregates": aggregates,
        "trend": {
            "by_time": [_time_point(row) for row in rows],
            "by_pack_revision": blocks,
            "shifts": [] if too_few_runs else _shifts(blocks),
        },
        "checks": {},
        "attempts": [_attempt_entry(row) for row in rows],
    }


def _walk_declared(
    nodes: list[dict], sub_dags: dict[str, Any], depth: int, path: tuple[str, ...]
) -> list[tuple[int, tuple[str, ...], str | None]]:
    """Every node a DAG declares as `(depth, path of parent node ids, node type)` with its id last."""
    declared: list[tuple[int, tuple[str, ...], str | None]] = []
    for node in nodes:
        node_id = str(node.get("id"))
        declared.append((depth, (*path, node_id), current_node_type(node.get("type"))))
        callee = (sub_dags or {}).get(node_id)
        if isinstance(callee, dict):
            declared.extend(
                _walk_declared(
                    callee.get("nodes") or [],
                    callee.get("sub_dags") or {},
                    depth + 1,
                    (*path, node_id),
                )
            )
    return declared


def _declared_nodes(conn: sqlite3.Connection, snapshot_ids: list[str]) -> list[tuple]:
    declared: list[tuple] = []
    for snapshot_id in dict.fromkeys(snapshot_ids):
        record = conn.execute(
            "SELECT nodes, sub_dags FROM dag_snapshots WHERE id = ?", (snapshot_id,)
        ).fetchone()
        if record is not None:
            declared.extend(
                _walk_declared(
                    json.loads(record["nodes"] or "[]"),
                    json.loads(record["sub_dags"] or "{}"),
                    0,
                    (),
                )
            )
    return declared


def _identity_prefix(pipeline_id: str, observed: list[str]) -> str:
    """`<pack>:<pipeline>/` as the engine recorded it, from the first observed top-level node."""
    prefix = f"workspace:{pipeline_id}/"
    if observed:
        prefix = observed[0].rsplit("/", 1)[0] + "/"
    return prefix


def _unexecuted_entries(
    declared: list[tuple],
    grouped: dict[str, list[sqlite3.Row]],
    pipeline_id: str,
    min_sample: int,
) -> list[dict]:
    """Entries for declared nodes no audited run executed.

    A top-level node is matched by its exact identity; a sub-run node by the last
    segment of an identity observed at the same depth, because the callee's own pack
    and pipeline name are not in the snapshot. An unmatched sub-run node is named
    `<prefix><parent ids>/<node id>`.
    """
    top_level = [
        identity
        for identity, rows in grouped.items()
        if all((row["sub_run_depth"] or 0) == 0 for row in rows)
    ]
    prefix = _identity_prefix(pipeline_id, top_level)
    seen_at_depth = {
        (min(row["sub_run_depth"] or 0 for row in rows), identity.rsplit("/", 1)[-1])
        for identity, rows in grouped.items()
    }
    entries: list[dict] = []
    listed: set[str] = set()
    for depth, path, node_type in declared:
        identity = prefix + "/".join(path)
        if (depth, path[-1]) in seen_at_depth or identity in grouped or identity in listed:
            continue
        listed.add(identity)
        entries.append(_node_entry(identity, [], depth, node_type, min_sample))
    return entries


class _FindingContext:
    """What the per-node checks share: the connection, thresholds and cross-node facts."""

    def __init__(
        self,
        conn: sqlite3.Connection,
        blob_root: Path | None,
        min_sample: int,
        overlapped: set[str],
        consumed: set[tuple[int, str]],
        run_ids: list[str],
        digests: dict[str, str | None],
    ) -> None:
        self.conn = conn
        self.blob_root = blob_root
        self.min_sample = min_sample
        self.overlapped = overlapped
        self.consumed = consumed
        self.run_ids = run_ids
        self.digests = digests


def _blob_root(conn: sqlite3.Connection) -> Path | None:
    database_file = conn.execute("PRAGMA database_list").fetchone()[2]
    return blob_root_for(Path(database_file)) if database_file else None


def _parse_time(stamp: str | None) -> datetime | None:
    parsed = None
    if stamp:
        try:
            parsed = datetime.fromisoformat(stamp)
        except ValueError:
            parsed = None
    return parsed


def _overlapped_node_run_ids(rows: list[sqlite3.Row]) -> set[str]:
    """Node-run ids whose recorded interval intersected another execution's on one workspace.

    Two executions share a workspace when they record the same non-NULL `workspace_root`; an
    execution with no recorded root (a pre-migration row) falls back to its run as the
    workspace, so only same-run executions are compared with it. Container rows (pipeline, fan-out) span their children and
    are left out. An execution with no readable interval is never reported as overlapped.
    """
    intervals = []
    for row in rows:
        start, end = _parse_time(row["start_timestamp"]), _parse_time(row["end_timestamp"])
        if row["node_type"] not in _CONTAINER_TYPES and start is not None and end is not None:
            intervals.append((start, end, row))
    overlapped: set[str] = set()
    buckets: dict[tuple[str, str], list] = {}
    for interval in intervals:
        row = interval[2]
        if row["workspace_root"]:
            buckets.setdefault(("workspace", row["workspace_root"]), []).append(interval)
        else:
            buckets.setdefault(("run", row["run_id"]), []).append(interval)
    for bucket in buckets.values():
        bucket.sort(key=lambda interval: interval[0])
        active: list = []
        for start, end, row in bucket:
            active = [other for other in active if other[1] > start]
            for other in active:
                overlapped.add(row["node_run_id"])
                overlapped.add(other[2]["node_run_id"])
            active.append((start, end, row))
    return overlapped


def _dag_consumed_keys(
    nodes: list[dict], edges: list[dict], sub_dags: dict[str, Any], depth: int
) -> set[tuple[int, str]]:
    """`(depth, node id)` of every node of a DAG (and its callee DAGs) that something reads.

    A `retry` edge is the back-edge of a loop, not a read of the declaring node's output.
    """
    consumed = {
        (depth, str(edge.get("source")))
        for edge in edges or []
        if edge.get("kind") != EDGE_KIND_RETRY
    }
    for node in nodes:
        node_id = str(node.get("id"))
        others = " ".join(json.dumps(other) for other in nodes if other is not node)
        if "${nodes." + node_id + "." in others:
            consumed.add((depth, node_id))
        callee = (sub_dags or {}).get(node_id)
        if isinstance(callee, dict):
            consumed |= _dag_consumed_keys(
                callee.get("nodes") or [],
                callee.get("edges") or [],
                callee.get("sub_dags") or {},
                depth + 1,
            )
    return consumed


def _consumed_node_keys(conn: sqlite3.Connection, snapshot_ids: list[str]) -> set[tuple[int, str]]:
    consumed: set[tuple[int, str]] = set()
    for snapshot_id in dict.fromkeys(snapshot_ids):
        record = conn.execute(
            "SELECT nodes, edges, sub_dags FROM dag_snapshots WHERE id = ?", (snapshot_id,)
        ).fetchone()
        if record is not None:
            consumed |= _dag_consumed_keys(
                json.loads(record["nodes"] or "[]"),
                json.loads(record["edges"] or "[]"),
                json.loads(record["sub_dags"] or "{}"),
                0,
            )
    return consumed


def _digest(context: _FindingContext, row: sqlite3.Row) -> str | None:
    node_run_id = row["node_run_id"]
    if node_run_id not in context.digests:
        digest = None
        if context.blob_root is not None:
            digest = inputs_digest(resolved_inputs(context.conn, row, context.blob_root))
        context.digests[node_run_id] = digest
    return context.digests[node_run_id]


def _output(context: _FindingContext, row: sqlite3.Row) -> str | None:
    value = row["output"]
    if context.blob_root is not None and value is not None:
        value = resolve_blob_fields(context.blob_root, {"output": value}, ("output",))["output"]
    return value


def _finding(
    kind: str, category: str, entry: dict, summary: str, figures: dict, rows: list[sqlite3.Row]
) -> dict:
    return {
        "kind": kind,
        "category": category,
        "node_identity": entry["node_identity"],
        "summary": summary,
        "figures": figures,
        "node_run_ids": [row["node_run_id"] for row in rows],
        "run_ids": list(dict.fromkeys(row["run_id"] for row in rows)),
    }


def _same_inputs_findings(
    entry: dict, rows: list[sqlite3.Row], context: _FindingContext
) -> list[dict]:
    """Executions with one definition hash and one inputs digest that ended differently.

    A differing status counts for every node type; a differing output only for a
    deterministic type, because an agent's output varies by nature.
    """
    groups: dict[tuple[str, str], list[sqlite3.Row]] = {}
    for row in rows:
        digest = _digest(context, row)
        if row["status"] in _SETTLED_STATUSES and row["definition_hash"] and digest is not None:
            groups.setdefault((row["definition_hash"], digest), []).append(row)
    deterministic = is_deterministic(entry["node_type"] or "")
    findings = []
    for (definition_hash, digest), group in groups.items():
        statuses = sorted({row["status"] for row in group})
        outputs = {_output(context, row) for row in group if row["status"] == "completed"}
        outputs.discard(None)
        differing = None
        if len(statuses) > 1:
            differing = "status"
        elif deterministic and len(outputs) > 1:
            differing = "output"
        if differing is not None:
            findings.append(
                _finding(
                    "same_inputs_different_result",
                    CATEGORY_INCONSISTENCY,
                    entry,
                    f"{len(group)} executions with the same definition and inputs differ in {differing}",
                    {
                        "differs_in": differing,
                        "definition_hash": definition_hash,
                        "inputs_digest": digest,
                        "statuses": statuses,
                        "distinct_outputs": len(outputs),
                    },
                    group,
                )
            )
    return findings


def _retry_findings(entry: dict, rows: list[sqlite3.Row], context: _FindingContext) -> list[dict]:
    """A failed attempt followed by a completed one with the same definition and inputs."""
    scopes: dict[tuple[str, str], list[sqlite3.Row]] = {}
    for row in rows:
        scope = strip_attempt_suffix(row["variable_scope"] or row["run_id"])
        scopes.setdefault((row["run_id"], scope), []).append(row)
    findings = []
    for (run_id, scope), group in scopes.items():
        ordered = sorted(
            group,
            key=lambda row: (
                scope_attempt(row["variable_scope"]) or 1,
                row["attempt"] or 1,
                row["start_timestamp"],
            ),
        )
        for failed, passed in zip(ordered, ordered[1:]):
            digest = _digest(context, failed)
            unchanged = (
                failed["status"] == "failed"
                and passed["status"] == "completed"
                and failed["definition_hash"]
                and failed["definition_hash"] == passed["definition_hash"]
                and digest is not None
                and digest == _digest(context, passed)
            )
            if unchanged:
                findings.append(
                    _finding(
                        "failure_passed_on_retry",
                        CATEGORY_INCONSISTENCY,
                        entry,
                        "a failed attempt passed on retry with the same definition and inputs",
                        {
                            "failed_node_run_id": failed["node_run_id"],
                            "passed_node_run_id": passed["node_run_id"],
                            "definition_hash": failed["definition_hash"],
                            "run_id": run_id,
                        },
                        [failed, passed],
                    )
                )
    return findings


def _failure_rate(rows: list[sqlite3.Row]) -> float:
    return sum(1 for row in rows if row["status"] == "failed") / len(rows)


def _overlap_findings(entry: dict, rows: list[sqlite3.Row], context: _FindingContext) -> list[dict]:
    settled = [row for row in rows if row["status"] in _SETTLED_STATUSES]
    overlapped = [row for row in settled if row["node_run_id"] in context.overlapped]
    solo = [row for row in settled if row["node_run_id"] not in context.overlapped]
    findings = []
    if entry["node_type"] not in _CONTAINER_TYPES and min(len(overlapped), len(solo)) >= (
        context.min_sample
    ):
        overlapped_rate, solo_rate = _failure_rate(overlapped), _failure_rate(solo)
        if overlapped_rate - solo_rate > OVERLAP_MARGIN:
            failed = [row for row in overlapped if row["status"] == "failed"]
            findings.append(
                _finding(
                    "overlap_failure_rate",
                    CATEGORY_INCONSISTENCY,
                    entry,
                    f"failure rate {overlapped_rate:.0%} when overlapped versus {solo_rate:.0%} alone",
                    {
                        "overlapped_failure_rate": round(overlapped_rate, _ROUND_DIGITS),
                        "solo_failure_rate": round(solo_rate, _ROUND_DIGITS),
                        "overlapped_sample": len(overlapped),
                        "solo_sample": len(solo),
                    },
                    failed,
                )
            )
    return findings


def _no_op_check(
    entry: dict, rows: list[sqlite3.Row], context: _FindingContext
) -> tuple[str, list[dict]]:
    """The no-op check state and its finding: completed, nothing changed, output unread."""
    completed = [row for row in rows if row["status"] == "completed"]
    attributed = [row for row in completed if row["workspace_change_attribution"] == ATTRIBUTED]
    excluded = [row for row in completed if row not in attributed]
    entry["checks"]["no_op_excluded_node_run_ids"] = [row["node_run_id"] for row in excluded]
    state, findings = "applicable", []
    if entry["node_type"] in _CONTAINER_TYPES or not completed:
        state = "not_applicable"
    elif not attributed:
        state = "not_applicable"
    elif len(attributed) < context.min_sample:
        state = "too_few_runs"
    else:
        depth, node_id = entry["sub_run_depth"], rows[0]["node_id"]
        unchanged = all(
            not row["workspace_files_changed"] and not row["workspace_commits_made"]
            for row in attributed
        )
        if unchanged and (depth, node_id) not in context.consumed:
            findings.append(
                _finding(
                    "no_op_unread_output",
                    CATEGORY_NO_EARN_PLACE,
                    entry,
                    "completed without changing the workspace and no later node reads its output",
                    {
                        "attributed_executions": len(attributed),
                        "excluded_executions": len(excluded),
                    },
                    attributed,
                )
            )
    return state, findings


def _low_variation_check(
    entry: dict, rows: list[sqlite3.Row], context: _FindingContext
) -> tuple[str, list[dict]]:
    state, findings = "not_applicable", []
    if entry["node_type"] == "agent":
        pairs = [
            (row, _digest(context, row), _output(context, row))
            for row in rows
            if row["status"] == "completed"
        ]
        pairs = [pair for pair in pairs if pair[1] is not None and pair[2] is not None]
        distinct_inputs = {digest for _, digest, _ in pairs}
        distinct_outputs = {output for _, _, output in pairs}
        state = "applicable"
        if len(distinct_inputs) >= 2:
            share = len(distinct_outputs) / len(distinct_inputs)
            if share < LOW_VARIATION_SHARE:
                findings.append(
                    _finding(
                        "low_output_variation",
                        CATEGORY_NO_EARN_PLACE,
                        entry,
                        f"{len(distinct_outputs)} distinct outputs across {len(distinct_inputs)} "
                        "distinct inputs",
                        {
                            "distinct_outputs": len(distinct_outputs),
                            "distinct_inputs": len(distinct_inputs),
                            "share": round(share, _ROUND_DIGITS),
                            "threshold": LOW_VARIATION_SHARE,
                        },
                        [row for row, _, _ in pairs],
                    )
                )
    return state, findings


def _never_executed_findings(
    entry: dict, rows: list[sqlite3.Row], context: _FindingContext
) -> list[dict]:
    findings = []
    if not any(row["status"] in _SETTLED_STATUSES for row in rows):
        finding = _finding(
            "never_executed",
            CATEGORY_NO_EARN_PLACE,
            entry,
            "declared but never completed or failed in the audited runs",
            {"execution_count": len(rows), "audited_runs": len(context.run_ids)},
            rows,
        )
        finding["run_ids"] = list(context.run_ids)
        findings.append(finding)
    return findings


def _audit_node(entry: dict, rows: list[sqlite3.Row], context: _FindingContext) -> list[dict]:
    """Fill the node's `checks` and return its findings; the sample gate applies to all but one."""
    findings = _never_executed_findings(entry, rows, context)
    checks = entry["checks"]
    if entry["too_few_runs"]:
        checks.update(
            {
                "inconsistency": "too_few_runs",
                "no_op": "too_few_runs",
                "low_variation": "too_few_runs",
            }
        )
    else:
        checks["inconsistency"] = "applicable"
        findings.extend(_same_inputs_findings(entry, rows, context))
        findings.extend(_retry_findings(entry, rows, context))
        findings.extend(_overlap_findings(entry, rows, context))
        checks["no_op"], no_op = _no_op_check(entry, rows, context)
        checks["low_variation"], low_variation = _low_variation_check(entry, rows, context)
        findings.extend(no_op)
        findings.extend(low_variation)
    return findings


def _suspects(findings: list[dict], nodes: list[dict]) -> list[dict]:
    """Findings ranked: inconsistency first, then executions cited, node cost, node identity."""
    cost = {entry["node_identity"]: entry["total_cost"] for entry in nodes}
    ordered = sorted(
        findings,
        key=lambda finding: (
            _CATEGORY_ORDER[finding["category"]],
            -len(finding["node_run_ids"]),
            -cost[finding["node_identity"]],
            finding["node_identity"],
            finding["kind"],
        ),
    )
    return [
        {
            "rank": position,
            "kind": finding["kind"],
            "category": finding["category"],
            "node_identity": finding["node_identity"],
            "node_run_ids": finding["node_run_ids"],
            "run_ids": finding["run_ids"],
            "total_cost": cost[finding["node_identity"]],
        }
        for position, finding in enumerate(ordered, start=1)
    ]


def build_pipeline_audit(
    conn: sqlite3.Connection,
    project_id: str,
    pipeline_id: str,
    last_runs: int | None = None,
    started_after: str | None = None,
    started_before: str | None = None,
) -> dict:
    """Return the audit of a pipeline over its selected terminal runs (design wire shape)."""
    min_sample = load_history_settings_or_defaults().analytics_min_sample
    runs = select_runs(conn, project_id, pipeline_id, last_runs, started_after, started_before)
    rows = load_node_runs(conn, [run["id"] for run in runs])
    grouped: dict[str, list[sqlite3.Row]] = {}
    for row in rows:
        grouped.setdefault(strip_attempt_suffix(row["node_identity"]), []).append(row)
    nodes = [
        _node_entry(
            identity,
            group,
            min(row["sub_run_depth"] or 0 for row in group),
            current_node_type(next((row["node_type"] for row in group if row["node_type"]), None)),
            min_sample,
        )
        for identity, group in grouped.items()
    ]
    snapshot_ids = [run["dag_snapshot_id"] for run in runs]
    declared = _declared_nodes(conn, snapshot_ids)
    nodes.extend(_unexecuted_entries(declared, grouped, pipeline_id, min_sample))
    nodes.sort(key=lambda entry: (entry["sub_run_depth"], entry["node_identity"]))
    context = _FindingContext(
        conn=conn,
        blob_root=_blob_root(conn),
        min_sample=min_sample,
        overlapped=_overlapped_node_run_ids(rows),
        consumed=_consumed_node_keys(conn, snapshot_ids),
        run_ids=[run["id"] for run in runs],
        digests={},
    )
    findings: list[dict] = []
    for entry in nodes:
        findings.extend(_audit_node(entry, grouped.get(entry["node_identity"], []), context))
    return {
        "type": "pipeline_audit",
        "pipeline_id": pipeline_id,
        "min_sample": min_sample,
        "thresholds": {
            "shift_relative": SHIFT_RELATIVE_THRESHOLD,
            "overlap_margin": OVERLAP_MARGIN,
            "low_variation_share": LOW_VARIATION_SHARE,
        },
        "runs": [
            {
                "run_id": run["id"],
                "run_number": run["run_number"],
                "start_timestamp": run["start_timestamp"],
                "status": run["status"],
            }
            for run in runs
        ],
        "nodes": nodes,
        "findings": findings,
        "suspects": _suspects(findings, nodes),
    }
