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

"""Continuing a run that ended failed, cancelled or incomplete (REQ-PIPELINE-134, REQ-PIPELINE-136).

A continuation is a new run that reuses the recorded result of every node of its
source run the platform can show is still valid and runs the rest. This module
holds the parts that need no engine: the reuse rule and the reuse plan over
recorded rows, and the workspace record taken when a run ends, with its
comparison, with the context a continuing run holds and the take-over of a reused
node's record. The planner over the engine's own scoping lives in
`run_continuation_plan`.

The plan module owns the reason codes; the server and the CLI import them.
"""

import hashlib
import json
from collections.abc import Callable, Collection, Iterable, Mapping, Sequence
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any

from artalized_pipeline.identity import IdentityStore, NodeRunStatus
from artalized_pipeline.replay_snapshot import capture_workspace_diff, git_output
from artalized_pipeline.retry_record import BranchAttempts
from artalized_pipeline.run_session_store import keep_session_store, kept_session_store_exists
from artalized_pipeline.state import SQLiteStateStore
from artalized_pipeline.timestamps import now_iso8601

REUSE = "reuse"
RERUN = "rerun"
# REQ-PIPELINE-136: a node an entry plan supplies the outputs of; it executes nothing.
ASSUMED = "assumed"

# Variable key under which a run records the definition hash of a fan-out node,
# which records no node run of its own for a continuation to compare against.
FAN_OUT_DEFINITION_HASH_KEY = "definition_hash"

REASON_FAILED = "failed"
REASON_CANCELLED = "cancelled"
REASON_NOT_RUN = "not_run"
REASON_DEFINITION_CHANGED = "definition_changed"
REASON_INPUT_CHANGED = "input_changed"
REASON_UPSTREAM_RERUN = "upstream_rerun"
REASON_SESSION_UNAVAILABLE = "session_unavailable"
REASON_REGION_INCOMPLETE = "region_incomplete"
REASON_REQUESTED = "requested"
REASON_NO_RECORD = "no_record"
# REQ-PIPELINE-136 AC-001: the node that declared the ending of an `incomplete` run, and
# the nodes whose edges led to an unconditional ending node.
REASON_ENDED_RUN = "ended_run"

REASON_CODES: tuple[str, ...] = (
    REASON_FAILED,
    REASON_CANCELLED,
    REASON_NOT_RUN,
    REASON_DEFINITION_CHANGED,
    REASON_INPUT_CHANGED,
    REASON_UPSTREAM_RERUN,
    REASON_SESSION_UNAVAILABLE,
    REASON_REGION_INCOMPLETE,
    REASON_REQUESTED,
    REASON_NO_RECORD,
    REASON_ENDED_RUN,
)

# The chain's source run ended with one of these; any other status has no node to continue from.
# `incomplete` (REQ-PIPELINE-136) is a declared `halted` ending or a failing `delivery_verdict`.
CONTINUABLE_RUN_STATUSES: tuple[str, ...] = ("failed", "cancelled", "incomplete")

# Run failure kinds that settle a cleanly finished run as `incomplete`.
INCOMPLETE_FAILURE_KINDS: frozenset[str] = frozenset({"halted", "verdict_failed"})
FAILURE_KIND_VERDICT_FAILED = "verdict_failed"

# Node-run statuses of a node that was interrupted rather than failed.
_INTERRUPTED_NODE_STATUSES = frozenset(
    {"cancelled", "running", "hitl_needed", "paused", "recovering"}
)

DIFFERENCE_COMMIT = "commit"
DIFFERENCE_BRANCH = "branch"
DIFFERENCE_UNCOMMITTED = "uncommitted_changes"
DIFFERENCE_MISSING_DIRECTORY = "missing_directory"
DIFFERENCE_MISSING_RECORD = "missing_record"

# Working directories this engine process started a node in; one engine process runs one run.
_working_directories_used: set[str] = set()


@dataclass(frozen=True)
class SourceRecord:
    """What the source run recorded about one node of one scope.

    `status` is `completed` only when every recorded execution of the node
    completed (a fan-out interior node has one per branch). `definition_hash`
    and `resolved_inputs` are `None` when the source did not record them.
    """

    node_run_id: str
    status: str
    definition_hash: str | None
    resolved_inputs: Mapping[str, str] | None


@dataclass(frozen=True)
class Decision:
    """The plan entry of one node: reuse or rerun with exactly one reason code."""

    decision: str
    reason: str | None = None
    source_node_run_id: str | None = None

    @property
    def reused(self) -> bool:
        return self.decision == REUSE


def _decide_pass(
    node_keys: Sequence[str],
    upstream: Mapping[str, Sequence[str]],
    records: Mapping[str, SourceRecord],
    current_hash: Callable[[str], str | None],
    current_inputs: Callable[[str], Mapping[str, str] | None],
    rerun: Collection[str],
    ending_key: str | None,
    settled_skips: Collection[str],
    forced: Mapping[str, str],
    ending_reason: str = REASON_FAILED,
    ended_run: Collection[str] = (),
    caller_upstream_reran: bool = False,
) -> dict[str, Decision]:
    decisions: dict[str, Decision] = {}
    skipped_again = set(settled_skips)
    for key in node_keys:
        record = records.get(key)
        upstream_reruns = caller_upstream_reran or any(
            upstream_key in decisions
            and not decisions[upstream_key].reused
            and upstream_key not in skipped_again
            for upstream_key in upstream.get(key, ())
        )
        reason = _rerun_reason(
            key,
            record,
            upstream_reruns,
            rerun,
            ending_key,
            current_hash,
            current_inputs,
            ending_reason,
            ended_run,
        )
        if key in forced:
            reason = forced[key]
        elif reason == REASON_NOT_RUN and record is not None and record.status == "skipped":
            # A runtime skip (an untaken agent_router arm, a false edge condition) holds
            # while nothing upstream of it reruns: the engine skips the node again
            # from the reused producers, so its readers keep their recorded results.
            skipped_again.add(key)
        decisions[key] = (
            Decision(RERUN, reason)
            if reason is not None
            else Decision(REUSE, None, record.node_run_id if record is not None else None)
        )
    return decisions


def _rerun_reason(
    key: str,
    record: SourceRecord | None,
    upstream_reruns: bool,
    rerun: Collection[str],
    ending_key: str | None,
    current_hash: Callable[[str], str | None],
    current_inputs: Callable[[str], Mapping[str, str] | None],
    ending_reason: str = REASON_FAILED,
    ended_run: Collection[str] = (),
) -> str | None:
    """Return the one reason a node reruns, or `None` when its recorded result holds up.

    The order is the precedence of the reasons: the request, the node's own
    failure or interruption, a node it reads from rerunning, then what the
    source recorded (no run, no definition, a changed definition, changed inputs).
    """
    reason: str | None = None
    if key in rerun:
        reason = REASON_REQUESTED
    elif record is not None and record.status == "failed":
        reason = REASON_FAILED
    elif record is not None and record.status in _INTERRUPTED_NODE_STATUSES:
        reason = REASON_CANCELLED
    elif record is not None and record.status == "completed" and key == ending_key:
        reason = ending_reason
    elif record is not None and record.status == "completed" and key in ended_run:
        reason = REASON_ENDED_RUN
    elif upstream_reruns:
        reason = REASON_UPSTREAM_RERUN
    elif record is None or record.status != "completed":
        reason = REASON_NOT_RUN
    elif record.definition_hash is None:
        reason = REASON_NO_RECORD
    elif record.definition_hash != current_hash(key):
        reason = REASON_DEFINITION_CHANGED
    else:
        present_inputs = current_inputs(key)
        if present_inputs is not None and (record.resolved_inputs or {}) != dict(present_inputs):
            reason = REASON_INPUT_CHANGED
    return reason


def plan_reuse(
    node_keys: Sequence[str],
    *,
    upstream: Mapping[str, Sequence[str]],
    records: Mapping[str, SourceRecord],
    current_hash: Callable[[str], str | None],
    current_inputs: Callable[[str], Mapping[str, str] | None],
    session_dependency: Mapping[str, str] | None = None,
    session_available: Callable[[str], bool] = lambda _key: True,
    regions: Sequence[Sequence[str]] = (),
    rerun: Collection[str] = (),
    ending_key: str | None = None,
    settled_skips: Collection[str] = (),
    ending_reason: str = REASON_FAILED,
    ended_run: Collection[str] = (),
    caller_upstream_reran: bool = False,
) -> dict[str, Decision]:
    """Decide reuse or rerun for every node of one scope, in the order *node_keys* gives.

    A node is reused only when its node run ended `completed` in the source run
    (or was reused there, which a continuation's copied row records the same
    way), its definition hash equals the recorded one, its resolved inputs equal
    the recorded ones, every node it reads from is reused and the request does
    not name it in *rerun*. Every other node reruns with one reason code.

    `session_dependency` maps a node that resumes a session to the node that
    owns it: when the resuming node reruns and the owner would be reused, the
    owner reruns instead with `session_unavailable` unless `session_available`
    says its session store is still there, because a node never starts a new
    session in place of a recorded one. A fan-out region (*regions*, each a list
    of its member keys) is reused whole or reruns whole: a region with a member
    that reruns reruns its other members with `region_incomplete`.
    `settled_skips` are nodes the `when` gate skips again, which never force
    their readers to rerun; a node the source run recorded `skipped` is settled
    the same way for as long as no node it reads from reruns. `current_inputs` returns `None` for a node whose
    inputs cannot be compared (a fan-out interior node), which skips that check.

    `ending_key` is the node that declared the ending of the source run and reruns
    with `ending_reason` (`failed`, or `ended_run` for an `incomplete` run); `ended_run`
    names the nodes whose edges led to an unconditional ending node, which rerun with
    `ended_run` too (REQ-PIPELINE-136).

    `caller_upstream_reran` says the node that calls this pipeline reads from a node that
    runs again. The called pipeline works on what that node leaves behind (a commit, a
    file), which its inputs do not show, so none of its recorded results holds.
    """
    forced: dict[str, str] = {}
    decisions: dict[str, Decision] = {}
    for _ in range(len(node_keys) + len(regions) + 2):
        decisions = _decide_pass(
            node_keys,
            upstream,
            records,
            current_hash,
            current_inputs,
            rerun,
            ending_key,
            settled_skips,
            forced,
            ending_reason,
            ended_run,
            caller_upstream_reran,
        )
        changed = False
        for members in regions:
            present = [member for member in members if member in decisions]
            if any(not decisions[m].reused for m in present):
                for member in present:
                    if decisions[member].reused and member not in forced:
                        forced[member] = REASON_REGION_INCOMPLETE
                        changed = True
        for dependent, owner in (session_dependency or {}).items():
            if (
                dependent in decisions
                and owner in decisions
                and not decisions[dependent].reused
                and decisions[owner].reused
                and not session_available(owner)
                and owner not in forced
            ):
                forced[owner] = REASON_SESSION_UNAVAILABLE
                changed = True
        if not changed:
            break
    return decisions


def source_records_for_scope(
    node_runs: Iterable[Mapping[str, Any]],
    scope: str,
    inputs_for: Callable[[Mapping[str, Any]], Mapping[str, str] | None],
) -> dict[str, SourceRecord]:
    """Reduce the source run's node-run rows of one variable scope to one record per node.

    A node recorded more than once (a bounded retry, one row per fan-out
    branch) is `completed` only when the latest row of each branch completed;
    otherwise the status of its latest unfinished row stands. The rows of other
    scopes (called pipelines) are ignored. `inputs_for` reads the recorded
    resolved inputs of a node run.
    """
    latest: dict[tuple[str, str | None], Mapping[str, Any]] = {}
    for row in node_runs:
        if (row.get("variable_scope") or row.get("run_id")) != scope:
            continue
        slot = (row["node_id"], row.get("item_key"))
        held = latest.get(slot)
        if held is None or (row.get("attempt") or 1, row["start_timestamp"]) >= (
            held.get("attempt") or 1,
            held["start_timestamp"],
        ):
            latest[slot] = row
    grouped: dict[str, list[Mapping[str, Any]]] = {}
    for (node_id, _item), row in latest.items():
        grouped.setdefault(node_id, []).append(row)
    records: dict[str, SourceRecord] = {}
    for node_id, rows in grouped.items():
        unfinished = [row for row in rows if row["status"] != "completed"]
        representative = unfinished[0] if unfinished else rows[0]
        records[node_id] = SourceRecord(
            node_run_id=representative["id"],
            status=representative["status"],
            definition_hash=representative.get("definition_hash"),
            resolved_inputs=inputs_for(representative) if len(rows) == 1 else None,
        )
    return records


def aggregate_region_member(
    records: Mapping[str, SourceRecord], fanout_key: str, member_key: str
) -> SourceRecord | None:
    """Fold the per-branch records of one fan-out interior node into one record.

    The source run records an interior node once per branch, under the
    branch-qualified id `<fanout>.branches.<n>.nodes.<member>`. The member is
    `completed` only when every branch it ran in completed; otherwise the first
    unfinished branch stands. `None` when no branch recorded it.
    """
    prefix = f"{fanout_key}.branches."
    suffix = f".nodes.{member_key}"
    branch_records = [
        record
        for node_id, record in records.items()
        if node_id.startswith(prefix) and node_id.endswith(suffix)
    ]
    aggregated: SourceRecord | None = None
    if branch_records:
        unfinished = next((r for r in branch_records if r.status != "completed"), None)
        representative = unfinished or branch_records[0]
        aggregated = SourceRecord(
            node_run_id=representative.node_run_id,
            status=representative.status,
            definition_hash=representative.definition_hash,
            resolved_inputs=None,
        )
    return aggregated


def effective_source_run_id(identity_store: Any, source_run_id: str) -> str:
    """Return the run whose recorded results a continuation of *source_run_id* reuses.

    A continuation that ended before it ran any node (its startup validation
    failed) recorded nothing, so a continuation of it reuses what the run it
    continued recorded, at any depth.
    """
    effective = source_run_id
    run = identity_store.get_run(effective)
    while (
        run is not None
        and run.get("is_continuation")
        and run.get("parent_run_id")
        and not identity_store.list_node_runs(effective)
    ):
        effective = run["parent_run_id"]
        run = identity_store.get_run(effective)
    return effective


def plan_entries(
    decisions: Mapping[str, Decision],
    short_ids: Mapping[str, str],
    prefix: str = "",
    retry_budget: Mapping[str, str] | None = None,
) -> list[dict[str, Any]]:
    """Render *decisions* as the plan the server answers: one entry per node, in order.

    `retry_budget` maps the node that declares a `retry:` region to `full` (the region
    starts over) or `continued` (it goes on from the attempt count reached); only such
    a node's entry carries the `retry_budget` field.
    """
    entries: list[dict[str, Any]] = []
    for key, decision in decisions.items():
        entry: dict[str, Any] = {
            "node_id": f"{prefix}{short_ids.get(key, key)}",
            "decision": decision.decision,
            "reason": decision.reason,
            "source_node_run_id": decision.source_node_run_id,
        }
        if retry_budget and key in retry_budget:
            entry["retry_budget"] = retry_budget[key]
        entries.append(entry)
    return entries


# ---------------------------------------------------------------------------
# Workspace record (AC-004)
# ---------------------------------------------------------------------------


def capture_directory_state(directory: Path | str) -> dict[str, Any]:
    """Return the HEAD commit, branch and uncommitted-change digest of *directory*.

    The digest is the SHA-256 of the uncommitted change set (tracked, staged and
    untracked files, engine state excluded), `None` for a clean tree. A directory
    that is gone or is not a git checkout records an explicit `missing` state
    rather than raising.
    """
    path = Path(directory)
    commit = git_output(path, "rev-parse", "HEAD") if path.is_dir() else None
    state: dict[str, Any]
    if commit is None:
        state = {"missing": True, "commit": None, "branch": None, "dirty_digest": None}
    else:
        diff = capture_workspace_diff(path)
        state = {
            "missing": False,
            "commit": commit,
            "branch": git_output(path, "rev-parse", "--abbrev-ref", "HEAD"),
            "dirty_digest": hashlib.sha256(diff.encode("utf-8")).hexdigest() if diff else None,
        }
    return state


def capture_workspace_state(directories: Iterable[Path | str]) -> dict[str, Any]:
    """Return the workspace record of *directories*, keyed by their resolved path."""
    return {
        "recorded_at": now_iso8601(),
        "directories": {
            str(Path(directory).resolve()): capture_directory_state(directory)
            for directory in sorted({str(Path(d)) for d in directories})
        },
    }


def compare_workspace_state(
    record: Mapping[str, Any] | None,
    expected_directories: Iterable[Path | str] = (),
) -> list[dict[str, Any]]:
    """Compare the workspace *record* with the present state; one entry per difference.

    Each entry names the `directory` and what differs: `commit`, `branch`,
    `uncommitted_changes`, `missing_directory` (the recorded directory is gone or
    no longer a checkout) or `missing_record` (nothing was recorded; named once
    per directory in *expected_directories*). An empty list means the workspace
    is as the run left it.
    """
    differences: list[dict[str, Any]] = []
    if not record or not record.get("directories"):
        expected = sorted({str(Path(d).resolve()) for d in expected_directories})
        named: list[str | None] = list(expected) or [None]
        for directory in named:
            differences.append({"directory": directory, "difference": DIFFERENCE_MISSING_RECORD})
        return differences
    for directory, recorded in record["directories"].items():
        present = capture_directory_state(directory)
        if present["missing"]:
            differences.append({"directory": directory, "difference": DIFFERENCE_MISSING_DIRECTORY})
            continue
        if recorded.get("missing"):
            differences.append({"directory": directory, "difference": DIFFERENCE_MISSING_RECORD})
            continue
        for record_key, difference in (
            ("commit", DIFFERENCE_COMMIT),
            ("branch", DIFFERENCE_BRANCH),
            ("dirty_digest", DIFFERENCE_UNCOMMITTED),
        ):
            if recorded.get(record_key) != present[record_key]:
                differences.append(
                    {
                        "directory": directory,
                        "difference": difference,
                        "recorded": recorded.get(record_key),
                        "present": present[record_key],
                    }
                )
    return differences


def encode_workspace_state(record: Mapping[str, Any]) -> str:
    return json.dumps(record, sort_keys=True)


def note_working_directory(directory: Path | str) -> None:
    """Remember that a node of this run started in *directory*."""
    _working_directories_used.add(str(directory))


def working_directories_used(execution_root: Path | str) -> list[str]:
    """Return every working directory the run's nodes used, the execution directory included."""
    return sorted({str(execution_root), *_working_directories_used})


def run_ended_incomplete(identity_store: Any, run_id: str) -> bool:
    """Return whether *run_id* finished its work with a declared `halted` ending or a failing verdict.

    Such a run leaves the engine cleanly, but it settles as `incomplete`, which
    `runs.continue` accepts (REQ-PIPELINE-136), so it keeps what a failed run keeps.
    """
    run = identity_store.get_run(run_id) or {}
    return run.get("end_status") == "halted" or run.get("failure_kind") in INCOMPLETE_FAILURE_KINDS


def retry_budget_run_id(identity_store: Any, run_id: str) -> str:
    """Return the run whose bounded-retry budget *run_id* spends.

    A continuation of a `failed` or `cancelled` run goes on from the attempt count its
    source run reached, so both spend the budget of the run the chain began with. A
    continuation of an `incomplete` run starts the budget over and spends its own, as
    does every run that continues none.
    """
    owner = run_id
    run = identity_store.get_run(owner) or {}
    while run.get("is_continuation") and run.get("parent_run_id"):
        source = effective_source_run_id(identity_store, run["parent_run_id"])
        if run_ended_incomplete(identity_store, source):
            break
        owner = source
        run = identity_store.get_run(owner) or {}
    return owner


def preserve_unfinished_run(
    identity_store: Any,
    run_id: str,
    *,
    workspace_root: Path | str,
    execution_root: Path | str,
    scratch_root: Path,
) -> None:
    """Record what a run that ends `failed`, `cancelled` or `incomplete` leaves behind.

    The workspace record of every working directory its nodes used goes onto the
    run row, and its agent session stores are kept under
    `<config_root>/runs/<run_id>/`, without the operator's credentials, before
    the engine removes its scratch directories. Best effort: neither failure may
    mask the run's own outcome.
    """
    try:
        record = capture_workspace_state(working_directories_used(execution_root))
        identity_store.record_workspace_state(run_id, encode_workspace_state(record))
    except Exception:  # noqa: BLE001 - the run's outcome is already decided
        pass
    keep_session_store(workspace_root, run_id, scratch_root)


@dataclass(frozen=True)
class ContinuationContext:
    """What a run knows about the source run it continues, for one variable scope.

    `source_scope` is the variable scope the source run held this pipeline's
    node results under: the source run id for the triggered pipeline, the
    qualified namespace of the invoking node for a called pipeline.
    `rerun` holds the nodes the request named for a rerun. `session_store_present`
    says the source run's session store was kept. `source_end_status` is the
    ending a node declared on the source run (`failed` for a run an `ends_run`
    node failed, `halted` for one that ended `incomplete`), which has no failed
    node run; `source_failure_kind` is the failure kind the source run recorded,
    which tells a failing `delivery_verdict` (`verdict_failed`) from the rest.
    `caller_upstream_reran` says no recorded result of this scope holds, because of
    what ran before the calling node, at any depth (see `plan_reuse`).
    """

    source_run_id: str
    source_scope: str
    rerun: frozenset[str] = frozenset()
    session_store_present: bool = False
    source_end_status: str | None = None
    source_failure_kind: str | None = None
    caller_upstream_reran: bool = False

    def child(
        self,
        invocation_key: str,
        attempt_suffix: str = "",
        short_id: str | None = None,
        upstream_reran: bool = False,
    ) -> "ContinuationContext":
        """Return the context of the pipeline the node *invocation_key* calls.

        A rerun request names a node the way the reuse plan prints it: a bare id, or
        a path through the calling nodes (``call_implement/verify/checks``). The
        called pipeline sees each path that starts with its calling node's
        *short_id* without that head, and every bare id; a path through another
        calling node is not about it. *upstream_reran* says the recorded results of the
        called pipeline no longer hold (`ContinuationScopePlan.callee_results_are_stale`).
        """
        rerun = self.rerun
        if short_id is not None:
            head = f"{short_id}/"
            rerun = frozenset(
                {name[len(head) :] for name in self.rerun if name.startswith(head)}
                | {name for name in self.rerun if "/" not in name}
            )
        return replace(
            self,
            source_scope=f"{self.source_scope}/{invocation_key}{attempt_suffix}",
            rerun=rerun,
            caller_upstream_reran=self.caller_upstream_reran or upstream_reran,
        )


@dataclass(frozen=True)
class ReusableBranch:
    """One completed branch of a sequential fan-out that a continuation takes over (REQ-BUG-035).

    `item` is the branch's item as the source run recorded it and `rows` the
    source node runs of the branch's interior nodes (each `completed` or
    `skipped`).
    """

    item: str
    rows: tuple[dict, ...]


@dataclass(frozen=True)
class BranchRetryState:
    """How far the retries of the branch a sequential fan-out resumes at had got.

    `attempts` is the branch's attempt record of the source run and
    `retries_used` the retries each deciding node spent, by node id. They hold only
    while the branch still has the item it had in the source run.
    """

    index: int
    item: str
    attempts: BranchAttempts
    retries_used: Mapping[str, int]


@dataclass(frozen=True)
class BranchReuse:
    """What a continuation takes over of a sequential fan-out, per storage key of one scope.

    `source_scope` is the variable scope the source run held the branches under,
    `branches` the completed branches and `retry_states` the retry state of the first
    one that did not complete.
    """

    source_scope: str
    branches: Mapping[str, tuple[ReusableBranch, ...]]
    retry_states: Mapping[str, BranchRetryState]


@dataclass
class ContinuationScopePlan:
    """The reuse decision of every node of one scope and the retry state to restore.

    `reusable_branches` maps a sequential fan-out that reruns to the leading
    branches of its source run that completed (REQ-BUG-035): the fan-out region
    is otherwise reused whole or reruns whole, and a sequential one resumes at
    its first branch that did not complete, with the retry state in
    `branch_retry_states`. `upstream_reran` holds the nodes that read
    from a node that runs again, whatever their own reason is, and `source_attempts`
    the attempt the source run reached per node; both are keyed by storage key.
    """

    decisions: dict[str, Decision]
    source_rows: list[dict]
    node_attempts: dict[str, int] = field(default_factory=dict)
    retries_done: dict[str, int] = field(default_factory=dict)
    short_ids: dict[str, str] = field(default_factory=dict)
    retry_budget: dict[str, str] = field(default_factory=dict)
    source_resolver: Callable[[str, str], str | None] | None = None
    reusable_branches: dict[str, tuple[ReusableBranch, ...]] = field(default_factory=dict)
    branch_retry_states: dict[str, BranchRetryState] = field(default_factory=dict)
    upstream_reran: frozenset[str] = frozenset()
    source_attempts: dict[str, int] = field(default_factory=dict)

    def reused_keys(self) -> set[str]:
        return {key for key, decision in self.decisions.items() if decision.reused}

    def callee_results_are_stale(self, key: str, node_id: str, attempt: int) -> bool:
        """Say whether the pipeline the node *key* calls on *attempt* must run whole.

        Its recorded results hold only for the first call the continuation makes, when
        that call repeats the last one of the source run and nothing the calling node
        reads from ran in between. A later attempt follows a retry of its region, and an
        earlier attempt number names a round the source run itself replaced.
        """
        return (
            key in self.upstream_reran
            or attempt != self.node_attempts.get(node_id, 1)
            or attempt != self.source_attempts.get(key, 1)
        )


def load_continuation_context(
    identity_store: IdentityStore, run_id: str, workspace_root: Path
) -> ContinuationContext | None:
    """Return the context of *run_id* when it is a continuation, else `None`."""
    run = identity_store.get_run(run_id)
    context: ContinuationContext | None = None
    if run is not None and run.get("is_continuation") and run.get("parent_run_id"):
        source_run_id = effective_source_run_id(identity_store, run["parent_run_id"])
        source_run = identity_store.get_run(source_run_id) or {}
        raw_rerun = run.get("continuation_rerun")
        context = ContinuationContext(
            source_run_id=source_run_id,
            source_scope=source_run_id,
            rerun=frozenset(json.loads(raw_rerun) if raw_rerun else ()),
            session_store_present=kept_session_store_exists(workspace_root, source_run_id),
            source_end_status=source_run.get("end_status"),
            source_failure_kind=source_run.get("failure_kind"),
        )
    return context


def seed_continuation_scope(
    plan: ContinuationScopePlan,
    context: ContinuationContext,
    *,
    state: SQLiteStateStore,
    identity_store: IdentityStore | None,
    pipeline_id: str,
    run_id: str | None,
    target_scope: str,
) -> set[str]:
    """Take over the recorded result of every reused node into the continuation's scope.

    The node's execution rows and variables are copied under *target_scope* and,
    when the run records node runs, a completed node run naming its source is
    created, so the dispatch loop finds the node completed exactly as it does on
    a re-entered run and executes nothing for it. The source rows are only read.
    Returns the storage keys of the reused nodes.
    """
    reused = plan.reused_keys()
    for key in sorted(reused):
        state.copy_node_state(pipeline_id, context.source_scope, target_scope, key)
    if identity_store is not None and run_id is not None:
        for row in plan.source_rows:
            takes_over = row["node_id"] in reused or any(
                row["node_id"].startswith(f"{key}.branches.") for key in reused
            )
            if takes_over and row["status"] == NodeRunStatus.COMPLETED.value:
                identity_store.create_reused_node_run(run_id, row, variable_scope=target_scope)
    return reused
