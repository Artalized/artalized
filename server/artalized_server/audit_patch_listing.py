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

"""The listing of audit patches with their integration and their effect (REQ-PIPELINE-109).

An entry holds what is stored on the patch: status, reason, comparisons and the compared figures.
Everything that happens after the proof is read when it is listed and never stored: the
patch-integration run, the commit of its `merge` node, the definition the node runs under since that
merge and the before/after delta of the node analytics.
"""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path

from artalized_pipeline.history_blobs import blob_root_for, resolve_blob_fields
from artalized_pipeline.history_config import load_history_settings_or_defaults

from .audit_patch import PATCH_PROVEN
from .node_analytics import compare_definitions
from .node_history import build_execution_scope
from .run_monitor import RunMonitorStore

INTEGRATION_MERGED = "merged"
INTEGRATION_NOT_STARTED = "not_started"
MERGE_SHORT_ID = "merge"

_STORED_FIELDS = (
    "plan_id",
    "deep_audit_id",
    "verdict_id",
    "node_identity",
    "scope",
    "status",
    "reason",
    "comparison_ids",
    "decision",
    "finding_path",
    "created_at",
    "updated_at",
)


_AUTHORED_FIELDS = ("assets", "reason", "regression_test", "absent_reason", "results")
_COST_FIELDS = (
    "kind",
    "state",
    "run_id",
    "comparison_id",
    "estimate_tokens",
    "measured_tokens",
    "charged_tokens",
)


class AuditPatchListing:
    """Reads the patches of a deep audit, of a run or of a plan as clients see them."""

    def __init__(self, store: RunMonitorStore, db_path: Path) -> None:
        self._store = store
        self._blob_root = blob_root_for(db_path)

    def entries(self, project_id: str, deep_audit_id: str | None, run_id: str | None) -> list[dict]:
        """The project's patches of one deep audit or of one run, oldest first.

        A run's patches are those whose verdict rests on one of its executions. An unknown id and
        an id of another project both give an empty list.

        Raises:
            ValueError: not exactly one of `deep_audit_id` and `run_id` is given.
        """
        if (deep_audit_id is None) == (run_id is None):
            raise ValueError("exactly one of deep_audit_id and run_id is required")
        if run_id is not None:
            patches = self._store.list_audit_patches_for_run(run_id)
        else:
            patches = self._store.list_audit_patches(deep_audit_id=deep_audit_id)
        with self._store.open_read_connection() as conn:
            return [
                self._entry(conn, patch) for patch in patches if patch["project_id"] == project_id
            ]

    def details(self, plan_id: str) -> list[dict]:
        """The patches of one plan, oldest first: each entry with its patched files and its costs."""
        patches = self._store.list_audit_patches(plan_id=plan_id)
        with self._store.open_read_connection() as conn:
            return [
                {
                    **self._entry(conn, patch),
                    "patch": _authored(patch["patch"]),
                    "costs": [
                        {name: step[name] for name in _COST_FIELDS} for step in patch["steps"]
                    ],
                }
                for patch in patches
            ]

    def _entry(self, conn: sqlite3.Connection, patch: dict) -> dict:
        merge = self._merge(conn, patch["finding_path"])
        executions = conn.execute(
            "SELECT node_run_id FROM deep_verdict_executions WHERE verdict_id = ? ORDER BY position",
            (patch["verdict_id"],),
        )
        return {
            "patch_id": patch["id"],
            **{name: patch[name] for name in _STORED_FIELDS},
            "execution_node_run_ids": [row["node_run_id"] for row in executions],
            "integration": self._integration(conn, patch, merge),
            "definitions": _definitions(conn, patch, merge["merged_at"]) if merge else None,
        }

    def _integration(
        self, conn: sqlite3.Connection, patch: dict, merge: dict | None
    ) -> dict | None:
        """How far the integration of a patch got; None when there is nothing to say about it."""
        claim = None
        if patch["finding_path"] is not None:
            claim = self._store.get_repair_integration(patch["finding_path"])
        integration = None
        if merge is not None:
            integration = {
                "status": INTEGRATION_MERGED,
                "reason": None,
                "run_status": _run_status(conn, merge["run_id"]),
                **merge,
            }
        elif claim is not None:
            integration = {
                "status": claim["status"],
                "reason": claim["reason"],
                "run_status": _run_status(conn, claim["integration_run_id"]),
                "run_id": claim["integration_run_id"],
                "commit": None,
                "merged_at": None,
            }
        elif patch["status"] == PATCH_PROVEN and patch["integration_reason"] is not None:
            integration = {
                "status": INTEGRATION_NOT_STARTED,
                "reason": patch["integration_reason"],
                "run_status": None,
                "run_id": None,
                "commit": None,
                "merged_at": None,
            }
        return integration

    def _merge(self, conn: sqlite3.Connection, finding_path: str | None) -> dict | None:
        """The run that merged a finding, its commit and when; None while it is not merged.

        Every triggered run stores its inputs, so this finds the run a claim names, a retry of it
        and a run a person started by hand alike.
        """
        if finding_path is None:
            return None
        rows = conn.execute(
            "SELECT n.run_id, n.output, n.end_timestamp FROM runs r "
            "JOIN node_runs n ON n.run_id = r.id "
            "WHERE CASE WHEN json_valid(r.trigger_metadata) "
            "THEN json_extract(r.trigger_metadata, '$.finding_path') END = ? "
            "AND n.short_id = ? AND n.status = 'completed' ORDER BY n.end_timestamp, n.rowid",
            (finding_path, MERGE_SHORT_ID),
        ).fetchall()
        for row in rows:
            commit = self._commit(row)
            if commit is not None:
                return {
                    "run_id": row["run_id"],
                    "commit": commit,
                    "merged_at": row["end_timestamp"],
                }
        return None

    def _commit(self, row: sqlite3.Row) -> str | None:
        """The `commit` output of a merge node, or None when it recorded none."""
        output = resolve_blob_fields(self._blob_root, dict(row), ("output",))["output"]
        try:
            outputs = json.loads(output or "null")
        except ValueError:
            outputs = None
        return (outputs.get("commit") or None) if isinstance(outputs, dict) else None


def _authored(patch: dict | None) -> dict | None:
    """What the author returned, None before it did; a part it left out is None."""
    return None if patch is None else {name: patch.get(name) for name in _AUTHORED_FIELDS}


def _run_status(conn: sqlite3.Connection, run_id: str | None) -> str | None:
    row = conn.execute("SELECT status FROM runs WHERE id = ?", (run_id,)).fetchone()
    return row["status"] if row is not None else None


def _definitions(conn: sqlite3.Connection, patch: dict, merged_at: str) -> dict:
    """The judged definition against the one installed since the merge, as the analytics see them.

    Both hashes are shown because another change installed in the same period is part of the delta.
    """
    before_hash = patch["judged_definition_hash"]
    after_hash = _hash_after(conn, patch, merged_at)
    definitions = {
        "before_hash": before_hash,
        "after_hash": None,
        "before": None,
        "after": None,
        "delta": None,
        "reason": "no run started after the merge has executed the node under a new definition",
    }
    if after_hash is not None and after_hash != before_hash:
        compared = compare_definitions(
            conn,
            patch["project_id"],
            patch["node_identity"],
            before_hash,
            after_hash,
            None,
            load_history_settings_or_defaults().analytics_min_sample,
        )
        definitions = {
            "before_hash": before_hash,
            "after_hash": after_hash,
            "before": compared["a"]["aggregates"],
            "after": compared["b"]["aggregates"],
            "delta": compared["delta"],
            "reason": compared["reason"],
        }
    return definitions


def _hash_after(conn: sqlite3.Connection, patch: dict, merged_at: str) -> str | None:
    """The newest definition hash of the node in the runs started after the merge, replays aside."""
    clauses, params = build_execution_scope(patch["project_id"], patch["node_identity"], None)
    row = conn.execute(
        "SELECT n.definition_hash FROM node_runs n JOIN runs r ON r.id = n.run_id "
        f"WHERE {' AND '.join(clauses)} AND n.definition_hash IS NOT NULL "
        "AND r.start_timestamp > ? ORDER BY n.start_timestamp DESC, n.rowid DESC LIMIT 1",
        (*params, merged_at),
    ).fetchone()
    return row["definition_hash"] if row is not None else None
