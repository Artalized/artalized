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


"""Read side of the audit verdicts: the deep ones and the recorded per-run history.

Both kinds are rows of `node_run_audit_verdicts`; a deep verdict carries a `deep_audit_id`. The
readers of one kind leave the other out.

Deep verdicts (REQ-PIPELINE-152): `DeepVerdict` is what an auditor session stores. The deep
reads return each verdict with every execution it rests on, by deep audit, node execution or
definition hash. `standing_deep_verdict_ids` decides which verdicts stand for a definition.

Per-run history (REQ-PIPELINE-107, whose audit was removed): `runs.get` carries one `audit`
block per audited run and, per node run, a compact `audit_verdicts` list and the execution's
`audit_tokens`; `node_history.get` carries the full verdict entries of one execution and its
`audit_tokens`. Both are assembled here so the two APIs and the change-detection poll can never
disagree on the shape. That token cost belongs to the execution, not to a verdict: one session
judged every scope of an execution, so its measured tokens are never split across the scopes.
"""

from __future__ import annotations

import json
import sqlite3
from dataclasses import dataclass

from artalized_pipeline.audit_model import SCOPES, AuditOption, AuditOptionError
from artalized_pipeline.ids import strip_attempt_suffix

_TOKEN_KINDS = ("input", "output", "cache_creation", "cache_read", "thinking")
PER_RUN_AUDIT_REMOVED_REASON = (
    "the per-run audit was removed before this run was audited; "
    "use `artalized deep-audit` to judge its nodes"
)
_VERDICT_SELECT = (
    "SELECT v.rowid AS rowid, v.*, n.node_id AS node_id, n.short_id AS short_id, "
    "n.sub_run_depth AS sub_run_depth, n.start_timestamp AS node_start "
    "FROM node_run_audit_verdicts v JOIN node_runs n ON n.id = v.node_run_id "
)
_LEDGER_USAGE_COLUMNS = {
    "input": "usage_input_tokens",
    "output": "usage_output_tokens",
    "cache_creation": "usage_cache_creation_tokens",
    "cache_read": "usage_cache_read_tokens",
    "thinking": "usage_thinking_tokens",
}


@dataclass(frozen=True)
class DeepVerdict:
    """One scope's verdict of a deep-audit session, as it is stored."""

    scope: str
    scope_version: int
    verdict: str
    severity: str | None = None
    reason: str | None = None
    origin: str | None = None
    handbook_rule: str | None = None
    proposal: str | None = None

    @property
    def judges(self) -> bool:
        """Whether the node counts as judged on this scope; `unauditable` judges nothing."""
        return self.verdict != "unauditable"


def token_block(values: dict[str, int | None]) -> dict[str, int | None]:
    """Render per-kind token counts plus their `total` (None when nothing was measured)."""
    block: dict[str, int | None] = {kind: values.get(kind) for kind in _TOKEN_KINDS}
    measured = [count for count in block.values() if count is not None]
    block["total"] = sum(measured) if measured else None
    return block


def verdict_wire(row: sqlite3.Row) -> dict:
    """Render one joined verdict row (verdict columns plus its node run's identity)."""
    return {
        "node_run_id": row["node_run_id"],
        "node_id": row["node_id"],
        "short_id": row["short_id"],
        "sub_run_depth": row["sub_run_depth"],
        "scope": row["scope"],
        "scope_version": row["scope_version"],
        "verdict": row["verdict"],
        "severity": row["severity"],
        "reason": row["reason"],
        "origin": row["origin"],
        "handbook_rule": row["handbook_rule"],
        "proposal": row["proposal"],
        "evidence": json.loads(row["evidence"]) if row["evidence"] else [],
        "cached_from_node_run_id": row["cached_from_node_run_id"],
        "cached_verdict": row["cached_verdict"],
        "inputs_digest": row["inputs_digest"],
    }


def _cost_block(row: sqlite3.Row) -> dict[str, int | None] | None:
    """One execution's measured audit tokens; None when the session measured nothing."""
    block = token_block(
        {
            "input": row["audit_input_tokens"],
            "output": row["audit_output_tokens"],
            "cache_creation": row["audit_cache_creation_tokens"],
            "cache_read": row["audit_cache_read_tokens"],
            "thinking": row["audit_thinking_tokens"],
        }
    )
    return None if block["total"] is None else block


def execution_audit_tokens(conn: sqlite3.Connection, node_run_id: str) -> dict | None:
    """The audit's measured cost of one execution; None when none was measured.

    None both for an execution no auditor session judged (every verdict cached or
    unauditable before dispatch) and for a session whose binding reported no
    usage, as the mock binding never does: an unmeasured cost is never shown as 0.
    """
    row = conn.execute(
        "SELECT * FROM node_run_audit_costs WHERE node_run_id = ?", (node_run_id,)
    ).fetchone()
    return _cost_block(row) if row is not None else None


def execution_audit_costs_for_run(conn: sqlite3.Connection, audited_run_id: str) -> dict:
    """`{node_run_id: token block}` for the executions of one audited run that have a cost."""
    costs: dict[str, dict] = {}
    for row in conn.execute(
        "SELECT * FROM node_run_audit_costs WHERE audited_run_id = ?", (audited_run_id,)
    ):
        block = _cost_block(row)
        if block is not None:
            costs[row["node_run_id"]] = block
    return costs


def _ordered(rows: list[sqlite3.Row]) -> list[dict]:
    """Verdicts in node-start order, then canonical scope order."""
    ordered = sorted(
        rows,
        key=lambda row: (row["node_start"], SCOPES.index(row["scope"]), row["rowid"]),
    )
    return [verdict_wire(row) for row in ordered]


def list_verdicts_for_run(conn: sqlite3.Connection, audited_run_id: str) -> list[dict]:
    """Every per-run verdict of one audited run, ordered by node start then scope.

    Deep verdicts are left out, as in `list_verdicts_for_node_run`: they belong to a deep
    audit and would mix with the run's own recorded history.
    """
    rows = conn.execute(
        _VERDICT_SELECT + "WHERE v.audited_run_id = ? AND v.deep_audit_id IS NULL",
        (audited_run_id,),
    ).fetchall()
    return _ordered(rows)


def list_verdicts_for_node_run(conn: sqlite3.Connection, node_run_id: str) -> list[dict]:
    """Every per-run verdict of one node execution, in canonical scope order.

    A deep verdict rests on several executions and is read with
    `list_deep_verdicts_for_node_run`, so it is not repeated here.
    """
    rows = conn.execute(
        _VERDICT_SELECT + "WHERE v.node_run_id = ? AND v.deep_audit_id IS NULL",
        (node_run_id,),
    ).fetchall()
    return _ordered(rows)


_DEEP_VERDICT_SELECT = (
    "SELECT v.rowid AS rowid, v.*, n.node_id AS node_id, n.short_id AS short_id, "
    "n.sub_run_depth AS sub_run_depth, n.start_timestamp AS node_start, "
    "n.node_identity AS node_identity "
    "FROM node_run_audit_verdicts v JOIN node_runs n ON n.id = v.node_run_id "
)


def _deep_verdict_wire(conn: sqlite3.Connection, row: sqlite3.Row) -> dict:
    """A verdict wire entry plus its id, its deep audit and every execution it judged."""
    wire = verdict_wire(row)
    wire["verdict_id"] = row["id"]
    wire["deep_audit_id"] = row["deep_audit_id"]
    wire["node_identity"] = strip_attempt_suffix(row["node_identity"] or "") or None
    wire["execution_node_run_ids"] = [
        entry["node_run_id"]
        for entry in conn.execute(
            "SELECT node_run_id FROM deep_verdict_executions WHERE verdict_id = ? ORDER BY position",
            (row["id"],),
        )
    ]
    return wire


def _deep_ordered(conn: sqlite3.Connection, rows: list[sqlite3.Row]) -> list[dict]:
    ordered = sorted(rows, key=lambda row: (SCOPES.index(row["scope"]), row["rowid"]))
    return [_deep_verdict_wire(conn, row) for row in ordered]


def standing_deep_verdict_ids(
    conn: sqlite3.Connection, definition_hash: str, scope_versions: dict[str, int] | None
) -> dict[str, str]:
    """`{scope: verdict id}` of the deep verdicts standing for one node definition.

    The one place that rule lives. A verdict stands until the definition changes: it is the one
    the cache holds under the empty inputs digest, whatever deep audit wrote it. It stands only at
    the scope's current version in `scope_versions`; None (the scope catalog could not be read)
    applies no version rule.
    """
    rows = conn.execute(
        "SELECT c.scope, c.scope_version, c.verdict_id FROM node_audit_cache c "
        "JOIN node_run_audit_verdicts v ON v.id = c.verdict_id "
        "WHERE c.definition_hash = ? AND c.inputs_digest = '' AND v.deep_audit_id IS NOT NULL "
        "ORDER BY c.scope, c.scope_version",
        (definition_hash,),
    ).fetchall()
    return {
        row["scope"]: row["verdict_id"]
        for row in rows
        if scope_versions is None or scope_versions.get(row["scope"]) == row["scope_version"]
    }


def list_deep_verdicts_for_definition_hash(
    conn: sqlite3.Connection, definition_hash: str, scope_versions: dict[str, int] | None
) -> list[dict]:
    """The deep verdicts standing for one node definition (REQ-PIPELINE-109's read)."""
    verdict_ids = list(standing_deep_verdict_ids(conn, definition_hash, scope_versions).values())
    placeholders = ",".join("?" for _ in verdict_ids)
    rows = conn.execute(
        _DEEP_VERDICT_SELECT + f"WHERE v.id IN ({placeholders})", verdict_ids
    ).fetchall()
    return _deep_ordered(conn, rows)


def latest_deep_verdicts_by_definition(
    conn: sqlite3.Connection, definition_hashes: list[str], scope_versions: dict[str, int] | None
) -> dict[str, list[dict]]:
    """`{definition hash: compact verdicts}`, one per scope in canonical scope order (REQ-UI-138).

    Per scope it is the standing verdict, else the newest `unauditable` one: that one judges
    nothing, so it only shows where no deep audit of the definition reached a verdict. A
    definition without any is left out.
    """
    chosen: dict[str, dict[str, sqlite3.Row]] = {}
    unauditable = conn.execute(
        "SELECT v.*, n.definition_hash AS definition_hash "
        "FROM node_run_audit_verdicts v JOIN node_runs n ON n.id = v.node_run_id "
        "WHERE v.deep_audit_id IS NOT NULL AND v.verdict = 'unauditable' "
        "AND n.definition_hash IN (SELECT value FROM json_each(?)) ORDER BY v.rowid",
        (json.dumps(definition_hashes),),
    )
    for row in unauditable:
        if scope_versions is None or scope_versions.get(row["scope"]) == row["scope_version"]:
            chosen.setdefault(row["definition_hash"], {})[row["scope"]] = row
    for definition_hash in definition_hashes:
        standing = standing_deep_verdict_ids(conn, definition_hash, scope_versions)
        for scope, verdict_id in standing.items():
            chosen.setdefault(definition_hash, {})[scope] = conn.execute(
                "SELECT * FROM node_run_audit_verdicts WHERE id = ?", (verdict_id,)
            ).fetchone()
    return {
        definition_hash: [
            {
                "scope": scope,
                "scope_version": by_scope[scope]["scope_version"],
                "verdict": by_scope[scope]["verdict"],
                "severity": by_scope[scope]["severity"],
                "deep_audit_id": by_scope[scope]["deep_audit_id"],
            }
            for scope in SCOPES
            if scope in by_scope
        ]
        for definition_hash, by_scope in chosen.items()
    }


def list_deep_verdicts_for_deep_audit(conn: sqlite3.Connection, deep_audit_id: str) -> list[dict]:
    """Every verdict one deep audit wrote, in canonical scope order."""
    rows = conn.execute(
        _DEEP_VERDICT_SELECT + "WHERE v.deep_audit_id = ?", (deep_audit_id,)
    ).fetchall()
    return _deep_ordered(conn, rows)


def list_deep_verdicts_for_node_run(conn: sqlite3.Connection, node_run_id: str) -> list[dict]:
    """Every deep verdict that rests on one node execution, whether or not it was the first."""
    rows = conn.execute(
        _DEEP_VERDICT_SELECT + "WHERE v.deep_audit_id IS NOT NULL AND v.id IN "
        "(SELECT verdict_id FROM deep_verdict_executions WHERE node_run_id = ?)",
        (node_run_id,),
    ).fetchall()
    return _deep_ordered(conn, rows)


def compact_verdicts_by_node_run(verdicts: list[dict]) -> dict[str, list[dict]]:
    """Group verdicts into the compact list a node run carries.

    Each entry is `{scope, verdict, severity, cached_verdict}`: `cached_verdict`
    tells a reused finding (which badges like a finding) from a reused pass.
    """
    grouped: dict[str, list[dict]] = {}
    for entry in verdicts:
        grouped.setdefault(entry["node_run_id"], []).append(
            {
                "scope": entry["scope"],
                "verdict": entry["verdict"],
                "severity": entry["severity"],
                "cached_verdict": entry["cached_verdict"],
            }
        )
    return grouped


def audit_token_cost(conn: sqlite3.Connection, audit_run_id: str | None) -> dict:
    """The measured token cost of the auditor run, from its own usage ledger.

    A kind no invocation reported is `None`, never 0: absence of a report is
    not a measured zero. The audited run's own totals never include these.
    """
    totals: dict[str, int | None] = {kind: None for kind in _TOKEN_KINDS}
    if audit_run_id is not None:
        rows = conn.execute(
            "SELECT * FROM node_run_usage WHERE run_id = ? AND usage_reported = 1", (audit_run_id,)
        ).fetchall()
        for row in rows:
            for kind, column in _LEDGER_USAGE_COLUMNS.items():
                if row[column] is not None:
                    totals[kind] = (totals[kind] or 0) + row[column]
    return token_block(totals)


def _parse_option(stored: str | None) -> AuditOption | None:
    option = None
    if stored:
        try:
            option = AuditOption.from_json(stored)
        except AuditOptionError:
            option = None
    return option


def run_audit_block(conn: sqlite3.Connection, run_id: str) -> dict | None:
    """The `audit` object of `runs.get`; None when the run has no audit option.

    A run whose option never got an audit row reports `unavailable`: no audit will start.
    """
    run_row = conn.execute("SELECT audit_option FROM runs WHERE id = ?", (run_id,)).fetchone()
    option = _parse_option(run_row["audit_option"] if run_row is not None else None)
    if option is None:
        return None
    audit_row = conn.execute(
        "SELECT * FROM run_audits WHERE audited_run_id = ?", (run_id,)
    ).fetchone()
    audit_run_id = audit_row["audit_run_id"] if audit_row is not None else None
    return {
        "scopes": list(option.scopes),
        "agent_sample": option.agent_sample,
        "status": audit_row["status"] if audit_row is not None else "unavailable",
        "status_reason": (
            audit_row["status_reason"] if audit_row is not None else PER_RUN_AUDIT_REMOVED_REASON
        ),
        "audit_run_id": audit_run_id,
        "progress": {
            "done": (audit_row["items_done"] or 0) if audit_row is not None else 0,
            "total": (audit_row["items_total"] or 0) if audit_row is not None else 0,
        },
        "token_cost": audit_token_cost(conn, audit_run_id),
        "verdicts": list_verdicts_for_run(conn, run_id),
    }


def list_run_audit_states(conn: sqlite3.Connection, run_ids: list[str]) -> dict[str, dict]:
    """`{run_id: {status, progress}}` for the given runs that have an audit row."""
    states: dict[str, dict] = {}
    for start in range(0, len(run_ids), 500):
        chunk = run_ids[start : start + 500]
        placeholders = ",".join("?" for _ in chunk)
        rows = conn.execute(
            "SELECT audited_run_id, status, items_done, items_total FROM run_audits "
            f"WHERE audited_run_id IN ({placeholders})",
            chunk,
        ).fetchall()
        for row in rows:
            states[row["audited_run_id"]] = {
                "status": row["status"],
                "progress": {"done": row["items_done"] or 0, "total": row["items_total"] or 0},
            }
    return states
