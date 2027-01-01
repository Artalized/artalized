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

"""What the deep audit needs of one execution and one answer: evidence and verdict validation.

`deep_audit.py` and `deep_audit_service.py` plan and run the approval-gated audit of chosen nodes
(REQ-PIPELINE-152) on top of this module:

- `ExecutionEvidenceCollector` collects the recorded facts of one node execution.
- `load_scope_catalog` reads the scopes the auditor pack judges.
- `validate_verdict` and `validate_item_response` check each verdict before it is stored.

The audit only reads recorded evidence: it re-executes nothing and never edits a pipeline (a
`fit` finding carries proposal text and nothing else).
"""

from __future__ import annotations

import json
import re
import sqlite3
from dataclasses import dataclass
from pathlib import Path

from artalized_pipeline.audit_model import ORIGINS, SCOPES, SEVERITIES
from artalized_pipeline.failure_diagnostic import FailureDiagnostic
from artalized_pipeline.history_blobs import blob_root_for, resolve_blob_fields
from artalized_pipeline.ids import parse_watchdog_recovery_segment
from artalized_pipeline.run_chain import earlier_attempts

from .node_history import (
    WATCHDOG_RECOVERIES_SQL,
    _prefix_composition,
    resolved_inputs,
)
from .pack_resolution import resolve_pack_file
from .run_monitor import RunMonitorStore

AUDITOR_PACK = "artalized"
AUDITOR_PIPELINE_CONFIG = "artalized:pipelines/run-auditor.yaml"
AUDITOR_BINDING_STEM = "run-auditor"
AUDIT_ITEM_SHORT_ID = "audit_item"
TERMINAL_RUN_STATUSES = ("completed", "failed", "cancelled", "incomplete")
_FENCED_JSON = re.compile(r"```json\s*\n(.*?)\n\s*```", re.DOTALL)
_TEXT_LIMIT = 4000
_LEDGER_LIMIT = 40
_TURN_ID_LIMIT = 200


@dataclass(frozen=True)
class ScopeSpec:
    """One scope of the auditor pack: its prompt version and the handbook anchors it may cite."""

    version: int
    handbook_rules: frozenset[str]


def load_scope_catalog(workspace_root: Path) -> dict[str, ScopeSpec] | None:
    """Read the auditor pack's `scopes.json`; None when it is missing or malformed.

    The version beside each scope's prompt is the cache key: bumping it misses
    every cached verdict of that scope.
    """
    path = resolve_pack_file(workspace_root, AUDITOR_PACK, "nodes", "run-auditor", "scopes.json")
    catalog: dict[str, ScopeSpec] | None = None
    if path is not None:
        try:
            raw = json.loads(path.read_text(encoding="utf-8"))
            parsed = {
                scope: ScopeSpec(
                    version=int(raw[scope]["version"]),
                    handbook_rules=frozenset(raw[scope].get("handbook_rules", [])),
                )
                for scope in SCOPES
            }
            catalog = parsed
        except (OSError, ValueError, KeyError, TypeError):
            catalog = None
    return catalog


def clip_text(text: str | None, limit: int = _TEXT_LIMIT) -> str | None:
    """The first *limit* characters of a text, with a marker naming how many were left out."""
    if text is None or len(text) <= limit:
        return text
    return f"{text[:limit]}...[truncated {len(text) - limit} characters]"


class ExecutionEvidenceCollector:
    """Collects the recorded facts of one node execution; reads only, calls no model."""

    def __init__(self, store: RunMonitorStore, db_path: Path) -> None:
        self._store = store
        self._blob_root = blob_root_for(db_path)

    def collect(
        self, conn: sqlite3.Connection, execution: sqlite3.Row
    ) -> tuple[dict, list[dict], list[str]]:
        """Return `(evidence, citations, missing)` for one execution.

        An agent node is evidenced by its per-turn ledger and prefix composition, a
        deterministic node by its recorded inputs, output, duration and exit
        status. `missing` names what a node of its class lacks. The failed run attempts
        a retry followed (oldest first) become the execution's retries evidence.
        """
        name_map = self._store.get_node_name_map_for_run(execution["run_id"])
        prior = prior_attempts(conn, execution["run_id"])
        run_row = conn.execute(
            "SELECT timeout_seconds FROM runs WHERE id = ?", (execution["run_id"],)
        ).fetchone()
        run_timeout = run_row["timeout_seconds"] if run_row is not None else None
        node_run_id = execution["id"]
        duration = conn.execute(
            "SELECT (julianday(end_timestamp) - julianday(start_timestamp)) * 86400.0 "
            "FROM node_runs WHERE id = ?",
            (node_run_id,),
        ).fetchone()[0]
        outputs = resolve_blob_fields(
            self._blob_root,
            {"output": execution["output"], "output_detail": execution["output_detail"]},
            ("output", "output_detail"),
        )
        inputs = resolved_inputs(conn, execution, self._blob_root)
        short_id = execution["short_id"] or execution["node_id"]
        diagnostic = _failure_diagnostic(execution["failure_diagnostic"])
        evidence: dict = {
            "node_identity": execution["node_identity"],
            "status": execution["status"],
            "failure_reason": clip_text(execution["failure_reason"]),
            "attempts": execution["attempt"] or 1,
            "duration": None if duration is None else round(duration, 3),
            "inputs": {key: clip_text(value) for key, value in (inputs or {}).items()},
            "outputs": clip_text(outputs["output"]),
            "usage": _usage_of(execution),
        }
        purpose = name_map.get(short_id)
        if purpose and purpose != short_id:
            evidence["purpose"] = purpose
        if diagnostic is not None:
            evidence["contract"] = {
                "declared_inputs": [field.name for field in diagnostic.declared_inputs],
                "declared_outputs": [field.name for field in diagnostic.declared_outputs],
            }
            evidence["failure_class"] = diagnostic.failure_class
        if run_timeout is not None:
            evidence["timeout_seconds"] = run_timeout
        recovery, recovery_invocation_ids = self._recovery_evidence(conn, execution, diagnostic)
        if recovery:
            evidence["watchdog_recovery"] = recovery
        citations: list[dict] = [
            {
                "kind": "node_run",
                "id": node_run_id,
                "fields": ["inputs", "output", "duration", "status"],
            }
        ]
        if prior:
            evidence["retries"] = _retries_evidence(conn, execution, prior)
            citations.append(
                {
                    "kind": "runs",
                    "ids": [attempt["id"] for attempt in prior],
                    "fields": ["status", "failure_reason"],
                }
            )
        if execution["node_type"] == "agent":
            self._agent_evidence(conn, execution, evidence, citations)
        if recovery:
            citations.append(
                {
                    "kind": "engine_incidents",
                    "run_id": execution["run_id"],
                    "node_id": execution["node_id"],
                }
            )
        if recovery_invocation_ids:
            # AMD-002: the recovery invocations the robustness verdict counts.
            citations.append(
                {
                    "kind": "node_run_usage",
                    "invocation_kind": "watchdog_recovery",
                    "ids": recovery_invocation_ids,
                }
            )
        return evidence, citations, self.missing_evidence(conn, execution)

    @staticmethod
    def missing_evidence(conn: sqlite3.Connection, execution: sqlite3.Row) -> list[str]:
        """What a node of the execution's class should have recorded and this one lacks."""
        missing: list[str] = []
        if execution["node_type"] == "agent":
            has_turns = conn.execute(
                "SELECT 1 FROM node_run_turns WHERE node_run_id = ? LIMIT 1", (execution["id"],)
            ).fetchone()
            if has_turns is None and _prefix_composition(conn, execution["id"]) is None:
                missing.append("turn ledger and prefix composition")
        else:
            if execution["detail_pruned"]:
                missing.append("recorded inputs and output (pruned by history retention)")
            if execution["start_timestamp"] is None or execution["end_timestamp"] is None:
                missing.append("duration")
        return missing

    @staticmethod
    def _agent_evidence(
        conn: sqlite3.Connection,
        execution: sqlite3.Row,
        evidence: dict,
        citations: list[dict],
    ) -> None:
        node_run_id = execution["id"]
        turns = conn.execute(
            "SELECT id, attempt_number, turn_index, turn_kind, tool_name, input_tokens, "
            "output_tokens, cache_read_tokens, cache_write_tokens FROM node_run_turns "
            "WHERE node_run_id = ? ORDER BY attempt_number, turn_index, rowid",
            (node_run_id,),
        ).fetchall()
        prefix = _prefix_composition(conn, node_run_id)
        if turns:
            evidence["turns"] = {
                "count": len(turns),
                "tool_round_trips": sum(
                    1 for turn in turns if turn["turn_kind"] == "tool_round_trip"
                ),
                "ledger": [
                    {
                        "turn_index": turn["turn_index"],
                        "kind": turn["turn_kind"],
                        "tool": turn["tool_name"],
                        "input": turn["input_tokens"],
                        "output": turn["output_tokens"],
                        "cache_read": turn["cache_read_tokens"],
                        "cache_write": turn["cache_write_tokens"],
                    }
                    for turn in turns[:_LEDGER_LIMIT]
                ],
            }
            citations.append(
                {"kind": "node_run_turns", "ids": [turn["id"] for turn in turns[:_TURN_ID_LIMIT]]}
            )
        if prefix is not None:
            evidence["prefix_composition"] = prefix
            citations.append(
                {
                    "kind": "offered_context",
                    "node_run_id": node_run_id,
                    "attempt_number": prefix["attempt_number"],
                }
            )

    @staticmethod
    def _recovery_evidence(
        conn: sqlite3.Connection, execution: sqlite3.Row, diagnostic: FailureDiagnostic | None
    ) -> tuple[dict | None, list[str]]:
        """Watchdog recovery facts for an execution, in either recovery shape.

        A skill-bound recovery has no node run of its own: it is the failed node's
        `watchdog_recovery` invocations on the usage ledger and incident attempts.
        A repair-pipeline recovery is a nested run whose nodes sit under a
        `<failed node>__agent_watchdog_recovery` scope in the same run.

        Returns the facts and the usage-ledger ids of the skill-bound recovery
        invocations they count, so the verdict can cite them.
        """
        recovery: dict | None = None
        attempts = int(
            conn.execute(
                f"SELECT {WATCHDOG_RECOVERIES_SQL} FROM node_runs n WHERE n.id = ?",
                (execution["id"],),
            ).fetchone()[0]
        )
        ledger = conn.execute(
            "SELECT id, usage_input_tokens, usage_output_tokens, usage_cache_creation_tokens, "
            "usage_cache_read_tokens, usage_thinking_tokens FROM node_run_usage "
            "WHERE node_run_id = ? AND invocation_kind = 'watchdog_recovery' ORDER BY rowid",
            (execution["id"],),
        ).fetchall()
        if attempts or ledger:
            recovery = {
                "shape": "skill",
                "attempts": attempts,
                "recovery_invocations": len(ledger),
                "recovery_tokens": sum(
                    value or 0 for invocation in ledger for value in tuple(invocation)[1:]
                ),
            }
            if diagnostic is not None:
                recovery["failure_class"] = diagnostic.failure_class
                recovery["environmental"] = diagnostic.configuration_finding
        nested = _nested_recovery_failed_node(conn, execution)
        if nested is not None:
            recovery = {"shape": "repair_pipeline", **nested}
        return recovery, [invocation["id"] for invocation in ledger]


def prior_attempts(conn: sqlite3.Connection, run_id: str) -> list[sqlite3.Row]:
    """The earlier attempts of a retried run, oldest first.

    A run-level retry is a new `runs` row whose `parent_run_id` names the attempt
    it retried, so the chain `run_chain` defines is walked back from the audited
    (final) attempt; a run a watch or an edge started is not an attempt of it.
    """

    def fetch_run(attempt_id: str) -> sqlite3.Row | None:
        return conn.execute(
            "SELECT id, status, failure_reason, parent_run_id, pipeline_id, trigger_source, "
            "is_continuation FROM runs WHERE id = ?",
            (attempt_id,),
        ).fetchone()

    audited = fetch_run(run_id)
    attempts = earlier_attempts(audited, fetch_run) if audited is not None else []
    attempts.reverse()
    return attempts


def _retries_evidence(
    conn: sqlite3.Connection, execution: sqlite3.Row, attempts: list[sqlite3.Row]
) -> dict:
    """The retries a final attempt needed, with what this node did in each earlier attempt.

    `node_status` is the status of the same node in that attempt, or None when the
    attempt failed before reaching it.
    """
    entries = []
    for attempt in attempts:
        node_row = conn.execute(
            "SELECT status, failure_reason FROM node_runs "
            "WHERE run_id = ? AND node_id = ? ORDER BY rowid DESC LIMIT 1",
            (attempt["id"], execution["node_id"]),
        ).fetchone()
        entries.append(
            {
                "run_id": attempt["id"],
                "status": attempt["status"],
                "failure_reason": clip_text(attempt["failure_reason"]),
                "node_status": node_row["status"] if node_row is not None else None,
                "node_failure_reason": (
                    clip_text(node_row["failure_reason"]) if node_row is not None else None
                ),
            }
        )
    return {"count": len(attempts), "prior_attempts": entries}


def _failure_diagnostic(stored: str | None) -> FailureDiagnostic | None:
    diagnostic = None
    if stored:
        try:
            diagnostic = FailureDiagnostic.from_dict(json.loads(stored))
        except (ValueError, KeyError, TypeError):
            diagnostic = None
    return diagnostic


def _usage_of(execution: sqlite3.Row) -> dict:
    return {
        "input": execution["usage_input_tokens"],
        "output": execution["usage_output_tokens"],
        "cache_creation": execution["usage_cache_creation_tokens"],
        "cache_read": execution["usage_cache_read_tokens"],
        "thinking": execution["usage_thinking_tokens"],
    }


def _nested_recovery_failed_node(conn: sqlite3.Connection, execution: sqlite3.Row) -> dict | None:
    """Identify the failed node a repair-pipeline execution is repairing, if it is one."""
    scope = execution["variable_scope"] or ""
    parsed = parse_watchdog_recovery_segment(scope.rsplit("/", 1)[-1])
    if parsed is None:
        return None
    failed_node_id = parsed[0]
    failed = conn.execute(
        "SELECT id, node_id, failure_diagnostic FROM node_runs WHERE run_id = ? AND node_id = ? "
        "ORDER BY (failure_diagnostic IS NULL), start_timestamp DESC, rowid DESC LIMIT 1",
        (execution["run_id"], failed_node_id),
    ).fetchone()
    nested: dict = {"failed_node_id": failed_node_id}
    if failed is not None:
        nested["failed_node_run_id"] = failed["id"]
        diagnostic = _failure_diagnostic(failed["failure_diagnostic"])
        if diagnostic is not None:
            nested["failure_class"] = diagnostic.failure_class
            nested["environmental"] = diagnostic.configuration_finding
    return nested


# ----------------------------------------------------------------------
# Verdict validation
# ----------------------------------------------------------------------


class InvalidVerdictError(ValueError):
    """The auditor's answer for an item is not an acceptable verdict."""


def extract_verdict_object(output: str | None) -> dict:
    """Parse the verdict object an auditor node run returned in its final message.

    Raises:
        InvalidVerdictError: no JSON object could be read from the output.
    """
    text = (output or "").strip()
    candidates = [match.group(1) for match in _FENCED_JSON.finditer(text)]
    parsed: object = None
    if candidates:
        try:
            parsed = json.loads(candidates[-1])
        except ValueError:
            parsed = None
    elif text:
        try:
            parsed = json.loads(text)
        except ValueError:
            parsed = None
    if not isinstance(parsed, dict):
        raise InvalidVerdictError("the final message holds no JSON verdict object")
    return parsed


@dataclass(frozen=True)
class ValidatedVerdict:
    verdict: str
    severity: str | None
    reason: str
    origin: str | None
    handbook_rule: str | None
    proposal: str | None


def validate_verdict(raw: object, scope: str, spec: ScopeSpec) -> ValidatedVerdict:
    """Check one scope's verdict against the shared vocabulary and the scope's rules.

    An efficiency or fit finding must name an origin and cite a handbook rule the
    auditor pack lists for the scope (AC-009); the other scopes carry neither.

    Raises:
        InvalidVerdictError: the verdict violates the vocabulary or the scope rules.
    """
    if not isinstance(raw, dict):
        raise InvalidVerdictError("the verdict is not a JSON object")
    verdict = raw.get("verdict")
    if verdict not in ("pass", "finding"):
        raise InvalidVerdictError(f"verdict {verdict!r} is not pass or finding")
    reason = raw.get("reason")
    if not isinstance(reason, str) or not reason.strip():
        raise InvalidVerdictError("the verdict carries no reason")
    severity = origin = handbook_rule = proposal = None
    if verdict == "finding":
        severity = raw.get("severity")
        if severity not in SEVERITIES:
            raise InvalidVerdictError(f"finding severity {severity!r} is not one of {SEVERITIES}")
        if scope in ("efficiency", "fit"):
            origin = raw.get("origin")
            if origin not in ORIGINS:
                raise InvalidVerdictError(f"{scope} finding origin {origin!r} is not valid")
            handbook_rule = raw.get("handbook_rule")
            if handbook_rule not in spec.handbook_rules:
                raise InvalidVerdictError(
                    f"{scope} finding cites handbook rule {handbook_rule!r}, "
                    "which the auditor pack does not list for the scope"
                )
        if scope == "fit":
            proposal_value = raw.get("proposal")
            proposal = (
                proposal_value if isinstance(proposal_value, str) and proposal_value else None
            )
    return ValidatedVerdict(verdict, severity, reason.strip(), origin, handbook_rule, proposal)


def uncatalogued_scope_reason(scope: str) -> str:
    """The unauditable reason of a requested scope the auditor pack's catalog lacks."""
    return f"the {scope} scope is missing from the auditor pack's scope catalog"


def validate_item_response(
    raw: dict, item: dict, catalog: dict[str, ScopeSpec]
) -> dict[str, ValidatedVerdict | InvalidVerdictError]:
    """Match an auditor's answer for one item to the scopes the item asked for.

    An item is one node across its chosen executions, and each verdict covers them all.

    The answer is `{"item_id", "verdicts": [{"scope", "verdict", ...}, ...]}`. The
    result has exactly one entry per requested scope: its validated verdict, or the
    error that makes it unauditable -- a scope the answer leaves out is an error,
    never silently dropped, and so is a scope answered twice. A verdict for a scope
    the item did not ask for is not stored, because the auditor was not asked to judge it.

    Raises:
        InvalidVerdictError: the answer as a whole is unusable (wrong item, no list, a
            verdict whose scope is not a scope name).
    """
    echoed = raw.get("item_id")
    if echoed is not None and echoed != item["item_id"]:
        raise InvalidVerdictError(f"item_id {echoed!r} does not match the audited item")
    answered = raw.get("verdicts")
    if not isinstance(answered, list):
        raise InvalidVerdictError("the answer carries no verdicts list")
    requested = [entry["scope"] for entry in item["scopes"]]
    by_scope: dict[str, list[object]] = {scope: [] for scope in requested}
    for entry in answered:
        if not isinstance(entry, dict):
            continue
        scope = entry.get("scope")
        if "scope" in entry and not isinstance(scope, str):
            raise InvalidVerdictError(
                f"a verdict names its scope as a {type(scope).__name__}, not a scope name"
            )
        if scope in by_scope:
            by_scope[scope].append(entry)
    results: dict[str, ValidatedVerdict | InvalidVerdictError] = {}
    for scope in requested:
        entries = by_scope[scope]
        spec = catalog.get(scope)
        if spec is None:
            results[scope] = InvalidVerdictError(uncatalogued_scope_reason(scope))
        elif not entries:
            results[scope] = InvalidVerdictError(
                f"the auditor returned no verdict for the requested {scope} scope"
            )
        elif len(entries) > 1:
            results[scope] = InvalidVerdictError(
                f"the auditor returned {len(entries)} verdicts for the {scope} scope"
            )
        else:
            try:
                results[scope] = validate_verdict(entries[0], scope, spec)
            except InvalidVerdictError as error:
                results[scope] = error
    return results


# ----------------------------------------------------------------------
# Auditor run
# ----------------------------------------------------------------------


class AuditorUnavailableError(RuntimeError):
    """The first-party auditor pipeline cannot be started for this run."""


def measured_usage(conn: sqlite3.Connection, row: sqlite3.Row) -> dict[str, int | None]:
    """The auditor node run's measured tokens, from its invocation ledger."""
    ledger = conn.execute(
        "SELECT * FROM node_run_usage WHERE node_run_id = ? AND usage_reported = 1", (row["id"],)
    ).fetchall()
    columns = {
        "input": "usage_input_tokens",
        "output": "usage_output_tokens",
        "cache_creation": "usage_cache_creation_tokens",
        "cache_read": "usage_cache_read_tokens",
        "thinking": "usage_thinking_tokens",
    }
    usage: dict[str, int | None] = {kind: None for kind in columns}
    for entry in ledger:
        for kind, column in columns.items():
            if entry[column] is not None:
                usage[kind] = (usage[kind] or 0) + entry[column]
    if not ledger:
        usage = {kind: row[column] for kind, column in columns.items()}
    return usage
