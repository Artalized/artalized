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

"""Deep audit: the model-free plan (REQ-PIPELINE-152).

A deep audit judges chosen nodes of a pipeline across several recorded executions.
`DeepAuditPlanner` builds the proposal without a model call: which executions of each
node are judged, what static evidence the auditor receives, one session per node at the
`sonnet` tier, an estimate in measured tokens and the spending cap the plan asks for.
The plan is stored as `proposed`; nothing is spent until it is approved.
"""

from __future__ import annotations

import hashlib
import json
import sqlite3
from dataclasses import dataclass
from pathlib import Path

from artalized_pipeline.audit_model import NOT_AUDITED_TYPES, SCOPES
from artalized_pipeline.ids import strip_attempt_suffix

from .audit_verdicts import standing_deep_verdict_ids
from .deep_audit_evidence import DeepAuditEvidence, changed_since, node_sources
from .node_analytics import definition_hash_aggregates
from .node_type_names import current_node_type
from .pipeline_audit import (
    CATEGORY_INCONSISTENCY,
    build_pipeline_audit,
    load_node_runs,
    select_runs,
    total_tokens,
)
from .plan_approval import key_list_problem
from .run_audit import ScopeSpec, load_scope_catalog
from .run_monitor import RunMonitorStore

# The `model` of the auditor pack's `audit_item` node (design D-3); a test holds the two equal.
DEEP_AUDIT_MODEL_TIER = "sonnet"
SESSIONS_PER_NODE = 1
EFFICIENCY_SCOPE = "efficiency"
ESTIMATE_BASIS_DEEP_COSTS = "deep_audit_costs"
ESTIMATE_BASIS_RUN_AUDIT_COSTS = "node_run_audit_costs"
ESTIMATE_BASIS_EVIDENCE_SIZE = "evidence_size"
_CHARACTERS_PER_TOKEN = 4
OUTPUT_ALLOWANCE_TOKENS = 1500
EXECUTED_STATUSES = ("completed", "failed")
# The token kinds of a `deep_audit_costs` row that count towards an estimate, a cap and a total.
DEEP_AUDIT_COST_COLUMNS = (
    "input_tokens",
    "output_tokens",
    "cache_creation_tokens",
    "cache_read_tokens",
    "thinking_tokens",
)


@dataclass(frozen=True)
class BuiltPlan:
    """A plan that has been built and not yet stored."""

    plan: dict
    cap_tokens: int
    evidence_fingerprint: str | None
    not_covered: list[dict]


class DeepAuditPlanError(ValueError):
    """A plan request was refused; `field` names the argument at fault."""

    def __init__(self, field: str, message: str) -> None:
        super().__init__(message)
        self.field = field


@dataclass(frozen=True)
class TokenEstimate:
    tokens: int
    basis: str


@dataclass(frozen=True)
class _ScopeState:
    """How the scopes of one node definition stand when a plan is built.

    `open_scopes` is empty when the node counts as judged. `withheld` holds
    `{"scope", "reason"}` for each scope that cannot be judged yet, and `in_progress_ids` the
    approved deep audits that are judging a scope now.
    """

    verdict_ids: list[str]
    open_scopes: list[str]
    withheld: list[dict]
    in_progress_ids: list[str]


def scope_versions(catalog: dict[str, ScopeSpec] | None) -> dict[str, int] | None:
    """The current version of each scope, or None when the scope catalog is unreadable."""
    return None if catalog is None else {scope: spec.version for scope, spec in catalog.items()}


def approved_nodes(record: dict) -> list[dict]:
    """The planned nodes the approval kept, in plan order (the order of the work list)."""
    dropped = set(record["dropped_nodes"])
    return [node for node in record["plan"]["nodes"] if node["node_identity"] not in dropped]


def current_definition_hashes(
    conn: sqlite3.Connection, project_id: str, pipeline_id: str
) -> dict[str, str]:
    """`{node identity: definition hash}` of what each node of a pipeline ran with last.

    It covers the runs a pipeline audit reads by default, as a plan does. A node whose last
    execution recorded no definition hash is left out.
    """
    run_ids = [run["id"] for run in select_runs(conn, project_id, pipeline_id)]
    statuses = ",".join("?" for _ in EXECUTED_STATUSES)
    rows = conn.execute(
        "SELECT node_identity, definition_hash FROM node_runs "
        "WHERE run_id IN (SELECT value FROM json_each(?)) AND node_identity IS NOT NULL "
        f"AND status IN ({statuses}) ORDER BY start_timestamp, id",
        (json.dumps(run_ids), *EXECUTED_STATUSES),
    ).fetchall()
    latest = {strip_attempt_suffix(row["node_identity"]): row["definition_hash"] for row in rows}
    return {identity: found for identity, found in latest.items() if found is not None}


def average_measured_tokens(
    conn: sqlite3.Connection, table: str, prefix: str = "", where: str = "1", parameters: tuple = ()
) -> float | None:
    """The mean token total of the sessions in `table` that measured any; None without one.

    A session that reported nothing is a missing measurement, not a free one, so it is left out.
    """
    columns = [f"{prefix}{column}" for column in DEEP_AUDIT_COST_COLUMNS]
    total = " + ".join(f"COALESCE({column}, 0)" for column in columns)
    return conn.execute(
        f"SELECT AVG({total}) FROM {table} "
        f"WHERE COALESCE({', '.join(columns)}) IS NOT NULL AND {where}",
        parameters,
    ).fetchone()[0]


def tokens_for_characters(characters: int) -> int:
    """The tokens a text of that length is estimated to take."""
    return -(-characters // _CHARACTERS_PER_TOKEN)


class DeepAuditPlanner:
    """Builds and stores the proposed deep-audit plan of a pipeline; never calls a model."""

    def __init__(self, store: RunMonitorStore, db_path: Path) -> None:
        self._store = store
        self._evidence = DeepAuditEvidence(store, db_path)

    def plan(
        self,
        project_id: str,
        pipeline_id: str,
        workspace_root: Path,
        *,
        nodes: list[str] | None = None,
        suspects: bool = False,
        rejudge: list[str] | None = None,
        last_runs: int | None = None,
    ) -> dict:
        """Build the plan for `nodes` (node identities) or the ranked `suspects`, and store it.

        Returns the stored plan record (`id`, `status == "proposed"`, `plan`, `cap_tokens`,
        `evidence_fingerprint`, `not_covered`).

        Raises:
            DeepAuditPlanError: neither `nodes` nor `suspects` selects a node.
        """
        built = self.build(
            project_id,
            pipeline_id,
            workspace_root,
            nodes=nodes,
            suspects=suspects,
            rejudge=rejudge,
            last_runs=last_runs,
        )
        return self.store(project_id, pipeline_id, built)

    def store(self, project_id: str, pipeline_id: str, built: "BuiltPlan") -> dict:
        """Record a built plan as `proposed` and return the stored record."""
        return self._store.create_deep_audit_plan(
            project_id,
            pipeline_id,
            built.plan,
            built.cap_tokens,
            built.evidence_fingerprint,
            not_covered=built.not_covered,
        )

    def rebuild(self, record: dict, workspace_root: Path) -> "BuiltPlan":
        """Build the plan of a stored record's own request again, against the current history."""
        request = record["plan"]["request"]
        return self.build(
            record["project_id"],
            record["pipeline_id"],
            workspace_root,
            nodes=request["nodes"],
            suspects=request["suspects"],
            rejudge=request["rejudge"],
            last_runs=request["last_runs"],
        )

    def build(
        self,
        project_id: str,
        pipeline_id: str,
        workspace_root: Path,
        *,
        nodes: list[str] | None = None,
        suspects: bool = False,
        rejudge: list[str] | None = None,
        last_runs: int | None = None,
    ) -> "BuiltPlan":
        """Build a plan without storing it. No model is called.

        Raises:
            DeepAuditPlanError: `nodes` or `rejudge` is no list of node identities, or neither
                `nodes` nor `suspects` selects a node.
        """
        for field, value in (("nodes", nodes), ("rejudge", rejudge)):
            problem = key_list_problem(value, "node identities")
            if problem is not None:
                raise DeepAuditPlanError(field, f"{field}: {problem}")
        if not nodes and not suspects:
            raise DeepAuditPlanError(
                "nodes", "name the nodes to judge, or ask for the ranked suspects"
            )
        rejudge_identities = set(rejudge or [])
        catalog = load_scope_catalog(workspace_root)
        # Read before the verdicts: an audit that ends in between is then seen in both, not in none.
        in_progress = self._scopes_in_progress()
        with self._store.open_read_connection() as conn:
            audit = build_pipeline_audit(conn, project_id, pipeline_id, last_runs)
            requested = (
                list(dict.fromkeys(nodes))
                if nodes
                else list(dict.fromkeys(entry["node_identity"] for entry in audit["suspects"]))
            )
            planned, already_judged, not_covered = self._plan_nodes(
                conn, audit, requested, rejudge_identities, workspace_root, catalog, in_progress
            )
            fingerprint = self._fingerprint(audit, planned, already_judged)
        cap_tokens = sum(item["estimate_tokens"] for item in planned)
        plan = {
            "nodes": planned,
            "already_judged": already_judged,
            "model_tier": DEEP_AUDIT_MODEL_TIER,
            "cap_tokens": cap_tokens,
            "audited_run_ids": [run["run_id"] for run in audit["runs"]],
            "request": {
                "nodes": list(nodes) if nodes else None,
                "suspects": suspects,
                "rejudge": sorted(rejudge_identities),
                "last_runs": last_runs,
            },
        }
        return BuiltPlan(plan, cap_tokens, fingerprint, not_covered)

    # ------------------------------------------------------------------
    # Per node
    # ------------------------------------------------------------------

    def _scopes_in_progress(self) -> dict[str, dict[str, str]]:
        """`{definition hash: {scope: deep audit id}}` of what approved audits are judging now.

        Verdicts are stored only once the auditor run has ended, so until then this is what
        keeps a second plan from paying for the same judgement. Like a standing verdict it goes
        by definition hash, whatever pipeline the audit is of.
        """
        scopes: dict[str, dict[str, str]] = {}
        for status in ("approved", "running"):
            for record in self._store.list_deep_audit_plans(status=status):
                for node in approved_nodes(record):
                    by_scope = scopes.setdefault(node["definition_hash"], {})
                    by_scope.update(dict.fromkeys(node["scopes"], record["id"]))
        return scopes

    def _plan_nodes(
        self,
        conn: sqlite3.Connection,
        audit: dict,
        requested: list[str],
        rejudge: set[str],
        workspace_root: Path,
        catalog: dict[str, ScopeSpec] | None,
        in_progress: dict[str, dict[str, str]],
    ) -> tuple[list[dict], list[dict], list[dict]]:
        run_ids = [run["run_id"] for run in audit["runs"]]
        rows_by_identity: dict[str, list[sqlite3.Row]] = {}
        for row in load_node_runs(conn, run_ids):
            if row["status"] in EXECUTED_STATUSES:
                rows_by_identity.setdefault(strip_attempt_suffix(row["node_identity"]), []).append(
                    row
                )
        planned: list[dict] = []
        already_judged: list[dict] = []
        not_covered: list[dict] = []
        for identity in requested:
            current, refusal = _executions_to_judge(rows_by_identity.get(identity, []))
            if refusal is not None:
                not_covered.append({"node_identity": identity, "reason": refusal})
                continue
            definition_hash = current[-1]["definition_hash"]
            scope_state = self._settle_scopes(
                conn,
                definition_hash,
                catalog,
                audit["min_sample"],
                in_progress.get(definition_hash, {}),
                rejudge=identity in rejudge,
            )
            if not scope_state.open_scopes:
                already_judged.append(
                    {
                        "node_identity": identity,
                        "definition_hash": definition_hash,
                        "verdict_ids": scope_state.verdict_ids,
                        "withheld_scopes": scope_state.withheld,
                        "in_progress_deep_audit_ids": scope_state.in_progress_ids,
                    }
                )
                continue
            missing = {
                row["node_run_id"]: self._evidence.missing(conn, row["node_run_id"])
                for row in current
            }
            if all(missing.values()):
                lacking = sorted({entry for entries in missing.values() for entry in entries})
                not_covered.append(
                    {
                        "node_identity": identity,
                        "reason": f"missing recorded evidence: {', '.join(lacking)}",
                    }
                )
                continue
            chosen = _select_executions(
                current,
                _diverging_node_run_ids(audit, identity, current),
                {node_run_id for node_run_id, entries in missing.items() if entries},
            )
            planned.append(
                self._plan_node(conn, identity, current, chosen, scope_state, workspace_root)
            )
        return planned, already_judged, not_covered

    def _plan_node(
        self,
        conn: sqlite3.Connection,
        identity: str,
        rows: list[sqlite3.Row],
        chosen: list[tuple[sqlite3.Row, str]],
        scope_state: _ScopeState,
        workspace_root: Path,
    ) -> dict:
        latest = conn.execute(
            "SELECT * FROM node_runs WHERE id = ?", (rows[-1]["node_run_id"],)
        ).fetchone()
        definition = self.execution_definition(conn, latest)
        sources = [
            {
                **source.to_plan(),
                "changed_since_run": changed_since(
                    workspace_root, source, latest["execution_root_commit"]
                ),
            }
            for source in node_sources(workspace_root, identity, definition)
        ]
        executions = [self._execution_entry(conn, row, reason) for row, reason in chosen]
        evidence_characters = sum(entry["evidence_size"] for entry in executions) + sum(
            source["size"] for source in sources
        )
        estimate = self.estimate_session(conn, len(chosen), evidence_characters)
        return {
            "node_identity": identity,
            "node_type": current_node_type(latest["node_type"]),
            "definition_hash": latest["definition_hash"],
            "definition": definition,
            "sources": sources,
            "executions": executions,
            "scopes": scope_state.open_scopes,
            "withheld_scopes": scope_state.withheld,
            "sessions": SESSIONS_PER_NODE,
            "model_tier": DEEP_AUDIT_MODEL_TIER,
            "estimate_tokens": estimate.tokens,
            "estimate_basis": estimate.basis,
        }

    def _execution_entry(self, conn: sqlite3.Connection, row: sqlite3.Row, reason: str) -> dict:
        record = self._evidence.of_execution(conn, row["node_run_id"])
        return {
            "node_run_id": row["node_run_id"],
            "run_id": row["run_id"],
            "status": row["status"],
            "reason": reason,
            **record.sizes(),
            "missing_evidence": record.missing,
        }

    # ------------------------------------------------------------------
    # Definition
    # ------------------------------------------------------------------

    @staticmethod
    def execution_definition(conn: sqlite3.Connection, execution: sqlite3.Row) -> dict:
        """The node's definition from the DAG snapshot of the run that executed it."""
        snapshot = conn.execute(
            "SELECT d.nodes, d.sub_dags FROM runs r JOIN dag_snapshots d ON d.id = r.dag_snapshot_id "
            "WHERE r.id = ?",
            (execution["run_id"],),
        ).fetchone()
        found = None
        if snapshot is not None:
            nodes = json.loads(snapshot["nodes"] or "[]")
            sub_dags = json.loads(snapshot["sub_dags"] or "{}")
            wanted = {execution["short_id"], execution["node_id"]} - {None}
            found = _node_at_path(
                nodes, sub_dags, node_path(execution["node_identity"])
            ) or _find_node(nodes, sub_dags, wanted)
        definition = {"id": execution["node_id"]}
        if found is not None:
            # A snapshot nests the declared fields under `config`.
            declared = {key: value for key, value in found.items() if key != "config"}
            definition = {**declared, **(found.get("config") or {})}
        definition["type"] = current_node_type(definition.get("type") or execution["node_type"])
        return definition

    # ------------------------------------------------------------------
    # Estimate, judged state, fingerprint
    # ------------------------------------------------------------------

    @staticmethod
    def estimate_session(
        conn: sqlite3.Connection, execution_count: int, evidence_characters: int
    ) -> TokenEstimate:
        """A node's token estimate from the first measured basis that exists.

        A deep session that did not complete measured only a part of what a session costs, so
        its cost stays on its own audit and out of the average.
        """
        deep = average_measured_tokens(
            conn,
            "deep_audit_costs",
            where="model_tier = ? AND EXISTS (SELECT 1 FROM node_runs session "
            "WHERE session.id = audit_node_run_id AND session.status = 'completed')",
            parameters=(DEEP_AUDIT_MODEL_TIER,),
        )
        per_execution = average_measured_tokens(conn, "node_run_audit_costs", prefix="audit_")
        if deep:
            estimate = TokenEstimate(round(deep), ESTIMATE_BASIS_DEEP_COSTS)
        elif per_execution:
            estimate = TokenEstimate(
                round(per_execution * execution_count), ESTIMATE_BASIS_RUN_AUDIT_COSTS
            )
        else:
            estimate = TokenEstimate(
                tokens_for_characters(evidence_characters) + OUTPUT_ALLOWANCE_TOKENS,
                ESTIMATE_BASIS_EVIDENCE_SIZE,
            )
        return estimate

    @staticmethod
    def _settle_scopes(
        conn: sqlite3.Connection,
        definition_hash: str,
        catalog: dict[str, ScopeSpec] | None,
        min_sample: int,
        in_progress: dict[str, str],
        *,
        rejudge: bool,
    ) -> _ScopeState:
        """Which scopes of a definition a session judges now, and which it cannot judge yet.

        A scope with a standing verdict, or one that an approved deep audit is judging now
        (`in_progress`, `{scope: deep audit id}`), is not judged again unless `rejudge` is set.
        Efficiency compares executions with the definition's own history, so it is withheld until
        that holds `min_sample` executions; a node that lacks nothing else is therefore already
        judged.
        Without the scope catalog any such verdict or audit counts as judging the whole node.
        """
        versions = scope_versions(catalog)
        standing: dict[str, str] = {}
        judging: dict[str, str] = {}
        if not rejudge:
            standing = standing_deep_verdict_ids(conn, definition_hash, versions)
            judging = {scope: id_ for scope, id_ in in_progress.items() if scope not in standing}
        withheld: list[dict] = []
        if EFFICIENCY_SCOPE not in {*standing, *judging}:
            recorded = definition_hash_aggregates(conn, definition_hash)["execution_count"]
            if recorded < min_sample:
                reason = (
                    f"insufficient history: {recorded} of the {min_sample} executions of this "
                    "definition that a cost comparison needs"
                )
                withheld.append({"scope": EFFICIENCY_SCOPE, "reason": reason})
        settled = {*standing, *judging, *(entry["scope"] for entry in withheld)}
        open_scopes = [scope for scope in SCOPES if scope not in settled]
        if (standing or judging) and versions is None:
            open_scopes = []
        return _ScopeState(
            list(standing.values()), open_scopes, withheld, sorted(set(judging.values()))
        )

    @staticmethod
    def _fingerprint(audit: dict, planned: list[dict], already_judged: list[dict]) -> str | None:
        """Hash of the terminal runs considered, the definition hashes and the planned sources.

        Planned and already-judged definitions are hashed apart, and so are the scopes
        to judge: a planned node that another deep audit judged in the meantime makes the plan
        stale. The auditor reads the sources
        from the workspace, so an edit to one of them does so too, even when no run recorded a
        new definition hash. So does history retention that removed the evidence of a planned
        execution.
        """
        fingerprint = None
        if planned or already_judged:
            material = {
                "runs": sorted(run["run_id"] for run in audit["runs"]),
                "planned": _definition_keys(planned),
                "scopes": sorted(
                    f"{item['node_identity']}={','.join(item['scopes'])}" for item in planned
                ),
                "already_judged": _definition_keys(already_judged),
                "executions": sorted(
                    f"{item['node_identity']}|{entry['node_run_id']}={entry['missing_evidence']}"
                    for item in planned
                    for entry in item["executions"]
                ),
                "sources": sorted(
                    f"{item['node_identity']}|{source['kind']}|{source['path']}={source['digest']}"
                    for item in planned
                    for source in item["sources"]
                ),
            }
            fingerprint = hashlib.sha256(
                json.dumps(material, sort_keys=True).encode("utf-8")
            ).hexdigest()
        return fingerprint


def _executions_to_judge(rows: list[sqlite3.Row]) -> tuple[list[sqlite3.Row], str | None]:
    """The executions of a node's newest definition, or why the node cannot be judged.

    A verdict is stored under the definition hash, so only that definition's executions are
    evidence. An execution without a node type is none: which records it should have is unknown.
    """
    definition_hash = rows[-1]["definition_hash"] if rows else None
    current = [
        row for row in rows if row["definition_hash"] == definition_hash and row["node_type"]
    ]
    refusal = None
    if not rows:
        refusal = "no executed run in the audited window"
    elif definition_hash is None:
        refusal = "no definition hash recorded"
    elif not current:
        refusal = "node type not recorded"
    elif current[-1]["node_type"] in NOT_AUDITED_TYPES:
        refusal = (
            "a pipeline call node has no evidence of its own; "
            "judge the nodes of the called pipeline"
        )
    return current, refusal


def _select_executions(
    rows: list[sqlite3.Row], inconsistent_node_run_ids: list[str] | None, incomplete: set[str]
) -> list[tuple[sqlite3.Row, str]]:
    """The executions to judge: the diverging pair, else cheapest, dearest and a failed one.

    `incomplete` names the executions that lack recorded evidence; at least one of `rows` is
    not among them. An incomplete execution is chosen only where no complete one fills its role,
    and never without a complete one beside it.
    """
    pair = _diverging_pair(
        [row for row in rows if row["node_run_id"] in (inconsistent_node_run_ids or [])],
        incomplete,
    )
    if any(row["node_run_id"] not in incomplete for row in pair):
        chosen = [(row, "diverging") for row in pair]
    else:
        chosen = _cost_extremes_and_failure(rows, incomplete)
    return chosen


def _diverging_pair(members: list[sqlite3.Row], incomplete: set[str]) -> list[sqlite3.Row]:
    """Two of the diverging executions, with different outcomes when there are any."""
    ordered = sorted(members, key=lambda row: row["node_run_id"] in incomplete)
    pair: list[sqlite3.Row] = []
    seen: set[tuple[str, str | None]] = set()
    for row in ordered:
        outcome = (row["status"], row["output"])
        if outcome not in seen and len(pair) < 2:
            seen.add(outcome)
            pair.append(row)
    for row in ordered:
        if len(pair) < 2 and all(row is not other for other in pair):
            pair.append(row)
    return pair


def _cost_extremes_and_failure(
    rows: list[sqlite3.Row], incomplete: set[str]
) -> list[tuple[sqlite3.Row, str]]:
    """The cheapest and dearest complete executions, and a failed one.

    An execution that reported no usage is a missing measurement, not a free one, so it is ranked
    only when no complete execution reported any.
    """
    complete = [row for row in rows if row["node_run_id"] not in incomplete]
    measured = [row for row in complete if total_tokens(row) is not None]
    by_cost = sorted(
        measured or complete, key=lambda row: (total_tokens(row) or 0, row["node_run_id"])
    )
    failed = next((row for row in [*complete, *rows] if row["status"] == "failed"), None)
    chosen: list[tuple[sqlite3.Row, str]] = []
    for row, reason in (
        (by_cost[0], "cheapest"),
        (by_cost[-1], "most_expensive"),
        (failed, "failed"),
    ):
        if row is not None and all(row["node_run_id"] != c["node_run_id"] for c, _ in chosen):
            chosen.append((row, reason))
    return chosen


def _definition_keys(items: list[dict]) -> list[str]:
    return sorted(f"{item['node_identity']}={item['definition_hash']}" for item in items)


def _diverging_node_run_ids(
    audit: dict, identity: str, rows: list[sqlite3.Row]
) -> list[str] | None:
    """The executions of the node's first inconsistency finding that rests on `rows` alone."""
    available = {row["node_run_id"] for row in rows}
    return next(
        (
            finding["node_run_ids"]
            for finding in audit["findings"]
            if finding["category"] == CATEGORY_INCONSISTENCY
            and finding["node_identity"] == identity
            and available.issuperset(finding["node_run_ids"])
        ),
        None,
    )


def node_path(node_identity: str) -> list[str]:
    """The node ids from the top-level pipeline down to the node, one per sub-run level."""
    return strip_attempt_suffix(node_identity).split("/")[1:]


def _node_at_path(nodes: list[dict], sub_dags: dict, path: list[str]) -> dict | None:
    """The snapshot node at `path`, stepping into the callee of each calling node."""
    for caller in path[:-1]:
        callee = (sub_dags or {}).get(caller) or {}
        nodes, sub_dags = callee.get("nodes") or [], callee.get("sub_dags") or {}
    return next((node for node in nodes if path and str(node.get("id")) == path[-1]), None)


def _find_node(nodes: list[dict], sub_dags: dict, wanted: set[str]) -> dict | None:
    found = None
    for node in nodes:
        if str(node.get("id")) in wanted:
            found = node
            break
    if found is None:
        for callee in (sub_dags or {}).values():
            if isinstance(callee, dict):
                found = _find_node(callee.get("nodes") or [], callee.get("sub_dags") or {}, wanted)
                if found is not None:
                    break
    return found
