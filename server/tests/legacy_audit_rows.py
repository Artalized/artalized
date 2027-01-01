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

"""Rows the removed per-run audit wrote (REQ-PIPELINE-107), for tests of the history that stays.

Production only reads these tables (REQ-PIPELINE-152); the writers live on here so a test can seed
what a database from before the removal holds.
"""

import json
import sqlite3

import uuid6

from artalized_server.run_monitor import RunMonitorStore, _now_iso8601


def audit_verdict_row_to_dict(row: sqlite3.Row) -> dict:
    """Render a `node_run_audit_verdicts` row, decoding the stored evidence list."""
    return {**dict(row), "evidence": json.loads(row["evidence"]) if row["evidence"] else []}


def _run_audit_row_to_dict(row: sqlite3.Row) -> dict:
    """Render a `run_audits` row, decoding the stored scope list."""
    return {
        "audited_run_id": row["audited_run_id"],
        "audit_run_id": row["audit_run_id"],
        "status": row["status"],
        "status_reason": row["status_reason"],
        "scopes": json.loads(row["scopes"]) if row["scopes"] else [],
        "agent_sample": row["agent_sample"],
        "items_total": row["items_total"],
        "items_done": row["items_done"],
        "created_at": row["created_at"],
        "updated_at": row["updated_at"],
    }


def upsert_run_audit(
    store: RunMonitorStore,
    audited_run_id: str,
    status: str,
    *,
    status_reason: str | None = None,
    audit_run_id: str | None = None,
    scopes: list[str] | None = None,
    agent_sample: int | None = None,
    items_total: int | None = None,
    items_done: int | None = None,
) -> dict:
    """Create or update the audit lifecycle row of one audited run.

    `status` always replaces the stored value. `status_reason` is rewritten
    with it (a new status carries its own reason or none); every other
    field keeps its stored value when passed as None.
    """
    now = _now_iso8601()
    with store._lock, store._connect() as conn:
        conn.execute(
            "INSERT INTO run_audits (audited_run_id, audit_run_id, status, status_reason, "
            "scopes, agent_sample, items_total, items_done, created_at, updated_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?) "
            "ON CONFLICT(audited_run_id) DO UPDATE SET "
            "status = excluded.status, status_reason = excluded.status_reason, "
            "audit_run_id = COALESCE(excluded.audit_run_id, audit_run_id), "
            "scopes = COALESCE(excluded.scopes, scopes), "
            "agent_sample = COALESCE(excluded.agent_sample, agent_sample), "
            "items_total = COALESCE(excluded.items_total, items_total), "
            "items_done = COALESCE(excluded.items_done, items_done), "
            "updated_at = excluded.updated_at",
            (
                audited_run_id,
                audit_run_id,
                status,
                status_reason,
                json.dumps(scopes) if scopes is not None else None,
                agent_sample,
                items_total,
                items_done,
                now,
                now,
            ),
        )
        row = conn.execute(
            "SELECT * FROM run_audits WHERE audited_run_id = ?", (audited_run_id,)
        ).fetchone()
    return _run_audit_row_to_dict(row)


def get_run_audit(store: RunMonitorStore, audited_run_id: str) -> dict | None:
    """Return the audit lifecycle row of a run, or None when it was never audited."""
    with store._connect() as conn:
        row = conn.execute(
            "SELECT * FROM run_audits WHERE audited_run_id = ?", (audited_run_id,)
        ).fetchone()
    return _run_audit_row_to_dict(row) if row is not None else None


def insert_audit_verdict(
    store: RunMonitorStore,
    audited_run_id: str,
    node_run_id: str,
    scope: str,
    scope_version: int,
    verdict: str,
    *,
    severity: str | None = None,
    reason: str | None = None,
    origin: str | None = None,
    handbook_rule: str | None = None,
    proposal: str | None = None,
    evidence: list[dict] | None = None,
    cached_from_node_run_id: str | None = None,
    cached_verdict: str | None = None,
    inputs_digest: str | None = None,
    audit_node_run_id: str | None = None,
) -> dict:
    """Record one verdict for a node execution and scope.

    `cached_verdict` is, on a `cached` verdict, the verdict it reused (`pass`
    or `finding`), so a reused finding is still read as a finding. The
    audit's token cost is not a verdict's: it is recorded once per execution
    with `record_audit_cost`.

    Raises:
        sqlite3.IntegrityError: a per-run verdict for the same execution and
            scope already exists, the node run is unknown, or a value falls
            outside the CHECK vocabulary.
    """
    verdict_id = str(uuid6.uuid7())
    with store._lock, store._connect() as conn:
        conn.execute(
            "INSERT INTO node_run_audit_verdicts (id, audited_run_id, node_run_id, scope, "
            "scope_version, verdict, severity, reason, origin, handbook_rule, proposal, "
            "evidence, cached_from_node_run_id, cached_verdict, inputs_digest, "
            "audit_node_run_id, created_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                verdict_id,
                audited_run_id,
                node_run_id,
                scope,
                scope_version,
                verdict,
                severity,
                reason,
                origin,
                handbook_rule,
                proposal,
                json.dumps(evidence if evidence is not None else []),
                cached_from_node_run_id,
                cached_verdict,
                inputs_digest,
                audit_node_run_id,
                _now_iso8601(),
            ),
        )
        row = conn.execute(
            "SELECT * FROM node_run_audit_verdicts WHERE id = ?", (verdict_id,)
        ).fetchone()
    return audit_verdict_row_to_dict(row)


def record_audit_cost(
    store: RunMonitorStore,
    audited_run_id: str,
    node_run_id: str,
    audit_node_run_id: str | None,
    usage: dict[str, int | None],
) -> None:
    """Record the audit's measured token cost of one execution, once.

    `usage` is the auditor session's measured tokens keyed `input`, `output`,
    `cache_creation`, `cache_read`, `thinking`; a kind it did not report stays
    NULL, never 0. One session judges every scope of the execution, so this is
    the execution's cost; a second call for the same execution changes nothing.
    """
    with store._lock, store._connect() as conn:
        conn.execute(
            "INSERT OR IGNORE INTO node_run_audit_costs (node_run_id, audited_run_id, "
            "audit_node_run_id, audit_input_tokens, audit_output_tokens, "
            "audit_cache_creation_tokens, audit_cache_read_tokens, audit_thinking_tokens, "
            "created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                node_run_id,
                audited_run_id,
                audit_node_run_id,
                usage.get("input"),
                usage.get("output"),
                usage.get("cache_creation"),
                usage.get("cache_read"),
                usage.get("thinking"),
                _now_iso8601(),
            ),
        )


def get_audit_cache(
    store: RunMonitorStore,
    definition_hash: str,
    scope: str,
    scope_version: int,
    inputs_digest: str = "",
) -> dict | None:
    """Return the cache entry (verdict row plus sample count) for a definition and scope.

    `inputs_digest` is part of the key for deterministic nodes; agent nodes
    use the empty digest, so their entry stays per definition hash.
    """
    with store._connect() as conn:
        row = conn.execute(
            "SELECT c.sample_count AS sample_count, v.* "
            "FROM node_audit_cache c JOIN node_run_audit_verdicts v ON v.id = c.verdict_id "
            "WHERE c.definition_hash = ? AND c.inputs_digest = ? AND c.scope = ? "
            "AND c.scope_version = ?",
            (definition_hash, inputs_digest, scope, scope_version),
        ).fetchone()
    entry = None
    if row is not None:
        entry = {
            "definition_hash": definition_hash,
            "inputs_digest": inputs_digest,
            "sample_count": row["sample_count"],
            "verdict": audit_verdict_row_to_dict(row),
        }
    return entry


def upsert_audit_cache(
    store: RunMonitorStore,
    definition_hash: str,
    scope: str,
    scope_version: int,
    verdict_id: str,
    sample_count: int,
    inputs_digest: str = "",
) -> None:
    """Point the cache entry of a definition, inputs digest and scope at a verdict."""
    with store._lock, store._connect() as conn:
        conn.execute(
            "INSERT INTO node_audit_cache "
            "(definition_hash, inputs_digest, scope, scope_version, verdict_id, sample_count) "
            "VALUES (?, ?, ?, ?, ?, ?) "
            "ON CONFLICT(definition_hash, inputs_digest, scope, scope_version) DO UPDATE SET "
            "verdict_id = excluded.verdict_id, sample_count = excluded.sample_count",
            (definition_hash, inputs_digest, scope, scope_version, verdict_id, sample_count),
        )
