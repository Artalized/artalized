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

"""The reuse plan of a continuation over the engine's own scoping (REQ-PIPELINE-134).

The engine decides with `plan_continuation_scope` when it enters a scope, and the
server answers the same decision as the reuse plan (`build_continuation_plan`), so
the two cannot disagree. This module is the engine adapter of the pure reuse rule
in `run_continuation`: it reads the recorded rows and variables of the source run
and resolves the current inputs the way the engine does, by sharing the engine's
own scope seeding and resolvers. It imports the engine, so the engine imports it
only where a continuation enters a scope.

The module also compares the settings a continuation carries from its source run with
the project's current ones (`continuation_setting_differences`, REQ-PIPELINE-155). That
comparison is independent of the reuse plan: neither reads the other's result.
"""

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from artalized_pipeline.config_sources import RunConfigContext, canonical_value_text
from artalized_pipeline.engine import (
    DEFAULT_OUTPUT_CHANNEL,
    NodeExecutionError,
    PipelineStartupError,
    _bind_run_repository_access,
    _load_invocation_context,
    _load_pipeline_config_sources,
    _load_trigger_inputs,
    _NodeHistoryStamper,
    _prepare_nested_config,
    _producers_by_consumer,
    _resolve_node_output_schema,
    _resolve_pipeline_path,
    _resolve_run_config,
    _retry_region_ids,
    _run_scope_config,
    _seed_runtime_scope_variables,
    _select_base_node_id,
    _source_run_config_record,
    _storage_key,
    _unvalidated_ai_tool,
    _upstream_storage_key,
    _when_gate_skip_sets,
    load_pipeline_config,
    load_project_config,
    resolve_expression,
    resolve_input_map,
    topological_order,
    validate_pipeline_startup,
)
from artalized_pipeline.identity import IdentityStore, NodeRunStatus
from artalized_pipeline.ids import attempt_scope_suffix
from artalized_pipeline.models import (
    AI_INVOKING_NODE_TYPES,
    ContextMode,
    NodeType,
    PipelineConfig,
    PipelineNode,
)
from artalized_pipeline.pack_resolution import pack_of_pipeline_path
from artalized_pipeline.repository_binding import RunRepositories, pipeline_reach_scope
from artalized_pipeline.retry_record import (
    BranchAttempts,
    branch_attempts_scope,
    branch_key_prefix,
    read_retries_used,
)
from artalized_pipeline.run_continuation import (
    FAILURE_KIND_VERDICT_FAILED,
    FAN_OUT_DEFINITION_HASH_KEY,
    REASON_ENDED_RUN,
    REASON_FAILED,
    REASON_NOT_RUN,
    REUSE,
    BranchRetryState,
    ContinuationContext,
    ContinuationScopePlan,
    Decision,
    ReusableBranch,
    SourceRecord,
    aggregate_region_member,
    effective_source_run_id,
    plan_entries,
    plan_reuse,
    source_records_for_scope,
)
from artalized_pipeline.run_session_store import kept_session_store_exists
from artalized_pipeline.state import SQLiteStateStore


def _source_output_resolver(
    state: SQLiteStateStore,
    pipeline_id: str,
    source_scope: str,
    node_map: dict[str, PipelineNode],
    workspace_root: Path,
    attempt_of: Mapping[str, int],
) -> Callable[[str, str], str | None]:
    """Return a `${nodes.*}` resolver that reads what the source run recorded.

    It mirrors the scoping of the run's own resolver, so the inputs a node would
    resolve to, given that every node it reads from is reused, can be compared
    with the inputs the source run recorded for it.
    """

    def resolve(node_id: str, key: str) -> str | None:
        upstream_key = _upstream_storage_key(node_id, node_map)
        upstream_node = node_map.get(node_id)
        typed = bool(key) and (
            key != DEFAULT_OUTPUT_CHANNEL
            or (
                upstream_node is not None
                and bool(_resolve_node_output_schema(upstream_node, workspace_root))
            )
        )
        value: str | None = None
        if typed:
            value = state.get_variable(source_scope, f"nodes.{upstream_key}.output", key)
            if (
                value is None
                and key != DEFAULT_OUTPUT_CHANNEL
                and upstream_node is not None
                and key in _resolve_node_output_schema(upstream_node, workspace_root)
            ):
                value = ""
        if value is None:
            value = state.get_node_output(
                pipeline_id,
                upstream_key,
                run_id=source_scope,
                instance_index=attempt_of.get(upstream_key, 1) - 1,
            )
        return value

    return resolve


def _ending_candidates(config: PipelineConfig, status: str) -> set[str]:
    """Return the storage keys of the nodes that can end a run with *status*, and of the called pipelines."""
    candidates: set[str] = set()
    for node in config.nodes:
        endings = [node.ends_run]
        if node.non_interactive is not None:
            endings.append(node.non_interactive.ends_run)
        if node.type == NodeType.PIPELINE or any(
            ending is not None and ending.status == status for ending in endings
        ):
            candidates.add(_storage_key(node))
    return candidates


def _last_completed(rows: list[dict], candidates: set[str]) -> str | None:
    completed = [
        row
        for row in rows
        if row["status"] == NodeRunStatus.COMPLETED.value
        and row["node_id"] in candidates
        and row.get("end_timestamp")
    ]
    last = max(completed, key=lambda row: row["end_timestamp"], default=None)
    return last["node_id"] if last is not None else None


_STRUCTURAL_NODE_TYPES = frozenset({NodeType.FAN_OUT, NodeType.MERGE, NodeType.PIPELINE})


def _source_retries_used(
    state: SQLiteStateStore, source_scope: str, config: PipelineConfig
) -> Callable[[PipelineNode, int], int]:
    """Return how to look up the retries a deciding node outside a branch used in the source run.

    The lookup takes the node and the attempt its retried part reached. Every retry leaves a
    record, so when the scope has one, a node without one used none. A source run of a platform
    version that kept no records has none at all; only there the attempt number stands in.
    """
    recorded: dict[str, int] = {}
    for deciding_node in config.nodes:
        if deciding_node.retry is not None:
            used = read_retries_used(state, source_scope, _storage_key(deciding_node))
            if used is not None:
                recorded[deciding_node.id] = used

    def retries_used(node: PipelineNode, reached: int) -> int:
        return recorded.get(node.id, 0) if recorded else reached - 1

    return retries_used


def _branch_retry_state(
    state: SQLiteStateStore,
    source_scope: str,
    fanout_key: str,
    interior: Sequence[PipelineNode],
    index: int,
    item: str,
) -> BranchRetryState | None:
    """Return the retry state the source run stored for one branch, `None` without a record."""
    attempts = state.get_variable(source_scope, branch_attempts_scope(fanout_key), str(index))
    if attempts is None:
        return None
    retries_used: dict[str, int] = {}
    for node in interior:
        qualified = f"{branch_key_prefix(fanout_key, index)}{_storage_key(node)}"
        used = read_retries_used(state, source_scope, qualified)
        if node.retry is not None and used is not None:
            retries_used[node.id] = used
    return BranchRetryState(index, item, BranchAttempts.from_json(attempts), retries_used)


def _resumable_sequential_branches(
    config: PipelineConfig,
    *,
    decisions: Mapping[str, Decision],
    upstream: Mapping[str, Sequence[str]],
    rerun_keys: set[str],
    records: Mapping[str, SourceRecord],
    source_rows: Sequence[dict],
    state: SQLiteStateStore,
    pipeline_id: str,
    source_scope: str,
    current_hash: Callable[[str], str | None],
    recorded_fan_out_hash: Callable[[str], str | None],
) -> tuple[dict[str, tuple[ReusableBranch, ...]], dict[str, BranchRetryState]]:
    """Return, per rerunning sequential fan-out, the leading branches the source run completed (REQ-BUG-035).

    The second mapping holds the retry state of the branch the fan-out resumes at, when
    the source run started that branch and did not complete it.

    A parallel fan-out region is reused whole or reruns whole. A sequential one
    resumes at its first branch that did not complete, so a continuation of a run
    that failed in branch *n* reuses branches 0..n-1. A branch is reused only
    when the fan-out's request, its own definition and every node it reads from
    still hold, the source run completed the branch's instance, and each of the
    branch's interior nodes completed (or was skipped) under the definition it
    has now. A fan-out nested in another region, or with a structural interior
    node (a nested fan-out, a merge, a called pipeline), reruns whole.
    """
    nested_interiors = {
        interior for region in config.fan_out_regions.values() for interior in region.interior_ids
    }
    node_by_id = {node.id: node for node in config.nodes}
    latest_row: dict[str, dict] = {}
    for row in source_rows:
        held = latest_row.get(row["node_id"])
        if held is None or (row.get("attempt") or 1, row["start_timestamp"]) >= (
            held.get("attempt") or 1,
            held["start_timestamp"],
        ):
            latest_row[row["node_id"]] = row
    reusable: dict[str, tuple[ReusableBranch, ...]] = {}
    retry_states: dict[str, BranchRetryState] = {}
    for fanout_id, region in config.fan_out_regions.items():
        fanout = node_by_id[fanout_id]
        fanout_key = _storage_key(fanout)
        interior = [node_by_id[interior_id] for interior_id in region.interior_ids]
        eligible = (
            fanout.fan_out_config is not None
            and fanout.fan_out_config.concurrency == "sequential"
            and fanout_id not in nested_interiors
            and not any(node.type in _STRUCTURAL_NODE_TYPES for node in interior)
            and fanout_key not in rerun_keys
            and fanout_key in decisions
            and not decisions[fanout_key].reused
            and all(
                upstream_key in decisions and decisions[upstream_key].reused
                for upstream_key in upstream.get(fanout_key, ())
            )
            and recorded_fan_out_hash(fanout_key) == current_hash(fanout_key)
        )
        if not eligible:
            continue
        instances = {
            row["instance_index"]: row
            for row in state.get_instance_rows(pipeline_id, fanout_key, run_id=source_scope)
        }
        branches: list[ReusableBranch] = []
        index = 0
        while index in instances and instances[index]["status"] == "complete":
            rows: list[dict] = []
            for node in interior:
                member_key = _storage_key(node)
                qualified = f"{branch_key_prefix(fanout_key, index)}{member_key}"
                record = records.get(qualified)
                latest = latest_row.get(qualified)
                holds = record is not None and (
                    record.status == "skipped"
                    or (
                        record.status == "completed"
                        and record.definition_hash == current_hash(member_key)
                    )
                )
                if latest is None or not holds:
                    rows = []
                    break
                rows.append(latest)
            if not rows and interior:
                break
            branches.append(ReusableBranch(item=str(instances[index]["output"]), rows=tuple(rows)))
            index += 1
        if branches:
            reusable[fanout_key] = tuple(branches)
        if index in instances and instances[index]["status"] != "complete":
            item = str(instances[index]["output"])
            retry_state = _branch_retry_state(
                state, source_scope, fanout_key, interior, index, item
            )
            if retry_state is not None:
                retry_states[fanout_key] = retry_state
    return reusable, retry_states


@dataclass(frozen=True)
class ScopeEnding:
    """The node that declared the ending of the source run in one scope, and how it reruns.

    `reason` is `failed` after a failed ending and `ended_run` after an `incomplete` one
    (REQ-PIPELINE-136 AC-001). `leading` holds the nodes whose edges led to an
    unconditional `ends_run` node; they rerun with `ended_run` as well.
    """

    key: str | None = None
    reason: str = REASON_FAILED
    leading: frozenset[str] = frozenset()


def _scope_ending(
    config: PipelineConfig,
    rows: list[dict],
    context: ContinuationContext,
    upstream: Mapping[str, Sequence[str]],
) -> ScopeEnding:
    """Return the node that declared the ending of the source run in this scope.

    The declaring node completed and the loop stopped there, so it is the
    candidate that completed last; a called pipeline completing last means the
    ending was declared inside it. A run that ended `incomplete` has either a
    `halted` ending, found the same way, or a failing `delivery_verdict`, which the
    node that declares it names directly.
    """
    ending = ScopeEnding()
    node_by_key = {_storage_key(node): node for node in config.nodes}
    if context.source_end_status == "failed":
        ending = ScopeEnding(_last_completed(rows, _ending_candidates(config, "failed")))
    elif context.source_end_status == "halted":
        key = _last_completed(rows, _ending_candidates(config, "halted"))
        declaring = node_by_key.get(key) if key is not None else None
        unconditional = (
            declaring is not None
            and declaring.ends_run is not None
            and declaring.ends_run.status == "halted"
            and declaring.ends_run.when is None
        )
        ending = ScopeEnding(
            key,
            REASON_ENDED_RUN,
            frozenset(upstream.get(key, ())) if unconditional and key is not None else frozenset(),
        )
    elif context.source_failure_kind == FAILURE_KIND_VERDICT_FAILED:
        verdict_keys = {
            _storage_key(node) for node in config.nodes if node.delivery_verdict is not None
        }
        key = _last_completed(rows, verdict_keys) or _last_completed(
            rows, {_storage_key(node) for node in config.nodes if node.type == NodeType.PIPELINE}
        )
        ending = ScopeEnding(key, REASON_ENDED_RUN)
    return ending


def plan_continuation_scope(
    context: ContinuationContext,
    config: PipelineConfig,
    *,
    state: SQLiteStateStore,
    identity_store: IdentityStore,
    pipeline_id: str,
    workspace_root: Path,
    runtime_variables: dict[str, str],
    runtime_config: dict[str, str],
    history_stamper: "_NodeHistoryStamper",
) -> ContinuationScopePlan:
    """Decide, for every node of one scope, whether the continuation reuses its recorded result.

    The engine decides with this when it enters a scope and the server answers
    the same decision as the reuse plan, so the two cannot disagree. Nothing is
    written.
    """
    node_map: dict[str, PipelineNode] = {n.id: n for n in config.nodes}
    ordered_nodes = topological_order(config)
    order = [_storage_key(node) for node in ordered_nodes]
    node_by_key = {_storage_key(node): node for node in config.nodes}
    id_by_key = {key: node.id for key, node in node_by_key.items()}
    source_rows = [
        row
        for row in identity_store.list_node_runs(context.source_run_id)
        if (row.get("variable_scope") or row["run_id"]) == context.source_scope
    ]

    def recorded_inputs(row: Mapping[str, Any]) -> dict[str, str]:
        rows = state.list_run_variables(context.source_scope, {f"nodes.{row['node_id']}.input"})
        return {entry["key"]: entry["value"] for entry in rows}

    records = source_records_for_scope(source_rows, context.source_scope, recorded_inputs)
    attempt_of: dict[str, int] = {}
    for row in source_rows:
        attempt_of[row["node_id"]] = max(attempt_of.get(row["node_id"], 1), row.get("attempt") or 1)

    retries_used = _source_retries_used(state, context.source_scope, config)
    node_attempts: dict[str, int] = {}
    retries_done: dict[str, int] = {}
    retry_budget: dict[str, str] = {}
    # After an `incomplete` source run the budget of a region that runs again starts over,
    # which is decided once the plan is known; after `failed` or `cancelled` it continues.
    incomplete_source = context.source_end_status == "halted" or (
        context.source_failure_kind == FAILURE_KIND_VERDICT_FAILED
    )
    deferred_regions: list[tuple[PipelineNode, int, set[str], set[str]]] = []
    for node in config.nodes:
        if node.retry is None:
            continue
        region_ids = _retry_region_ids(config, node.retry.from_node, node.id)
        region_keys = {_storage_key(node_map[region_id]) for region_id in region_ids}
        reached = max((attempt_of.get(key, 1) for key in region_keys), default=1)
        if reached > 1 and incomplete_source:
            deferred_regions.append((node, reached, region_ids, region_keys))
        elif reached > 1:
            retries_done[node.id] = retries_used(node, reached)
            retry_budget[_storage_key(node)] = "continued"
            for region_id in region_ids:
                node_attempts[region_id] = reached
            for key in region_keys:
                row_attempt = max(
                    (r.get("attempt") or 1 for r in source_rows if r["node_id"] == key), default=0
                )
                if key in records and row_attempt < reached:
                    del records[key]

    hash_cache: dict[str, str | None] = {}

    def current_hash(key: str) -> str | None:
        if key not in hash_cache:
            hash_cache[key] = history_stamper.definition_hash(node_by_key[key])
        return hash_cache[key]

    def recorded_fan_out_hash(fanout_key: str) -> str | None:
        """The hash the source run recorded for a fan-out node; an older run records none."""
        rows = state.list_run_variables(context.source_scope, {f"nodes.{fanout_key}.definition"})
        recorded = {row["key"]: row["value"] for row in rows}
        return recorded.get(FAN_OUT_DEFINITION_HASH_KEY, current_hash(fanout_key))

    region_member_keys: set[str] = set()
    regions: list[list[str]] = []
    for fanout_id, region in config.fan_out_regions.items():
        member_ids = [fanout_id, *region.interior_ids]
        if region.merge_id is not None:
            member_ids.append(region.merge_id)
        member_keys = [_storage_key(node_map[member_id]) for member_id in member_ids]
        regions.append(member_keys)
        region_member_keys.update(member_keys)
        fanout_key = member_keys[0]
        for member_key in member_keys[1:]:
            aggregated = aggregate_region_member(records, fanout_key, member_key)
            if aggregated is not None:
                records[member_key] = aggregated
        others = [records.get(key) for key in member_keys[1:]]
        unfinished = next((r for r in others if r is None or r.status != "completed"), None)
        completed_all = bool(others) and unfinished is None
        if not others:
            completed_all = False
        records[fanout_key] = SourceRecord(
            node_run_id="",
            status="completed"
            if completed_all
            else (unfinished.status if unfinished else "not_run"),
            definition_hash=recorded_fan_out_hash(fanout_key) if completed_all else None,
            resolved_inputs=None,
        )
        if not completed_all and unfinished is None:
            del records[fanout_key]

    producers = _producers_by_consumer(config)
    upstream = {
        _storage_key(node_map[consumer]): [
            _storage_key(node_map[producer]) for producer in producer_ids if producer in node_map
        ]
        for consumer, producer_ids in producers.items()
    }
    source_resolver = _source_output_resolver(
        state, pipeline_id, context.source_scope, node_map, workspace_root, attempt_of
    )

    def current_inputs(key: str) -> dict[str, str] | None:
        node = node_by_key[key]
        present: dict[str, str] | None
        if key in region_member_keys:
            present = None
        elif not node.input_map:
            present = {}
        else:
            try:
                present = resolve_input_map(
                    node.input_map,
                    runtime_variables,
                    source_resolver,
                    runtime_config=runtime_config,
                )
            except NodeExecutionError:
                present = {"__unresolvable__": ""}
        return present

    session_dependency: dict[str, str] = {}
    for node in config.nodes:
        resumes = node.context in (ContextMode.SHARED, ContextMode.FORK) and (
            node.type in AI_INVOKING_NODE_TYPES
        )
        if resumes or node.base_session:
            base_id = _select_base_node_id(node, node_map)
            if base_id is not None and base_id in node_map:
                session_dependency[_storage_key(node)] = _storage_key(node_map[base_id])

    def session_available(owner_key: str) -> bool:
        return context.session_store_present and bool(
            state.get_node_session_id(pipeline_id, owner_key, run_id=context.source_scope)
        )

    pruned_ids, continue_ids = _when_gate_skip_sets(
        config, load_project_config(workspace_root), runtime_config
    )
    settled_skips = {_storage_key(node_map[node_id]) for node_id in pruned_ids | continue_ids}
    rerun_keys = {
        _storage_key(node_map[name]) if name in node_map else name for name in context.rerun
    }

    ending = _scope_ending(config, source_rows, context, upstream)
    decisions = plan_reuse(
        order,
        upstream=upstream,
        records=records,
        current_hash=current_hash,
        current_inputs=current_inputs,
        session_dependency=session_dependency,
        session_available=session_available,
        regions=regions,
        rerun=rerun_keys,
        ending_key=ending.key,
        settled_skips=settled_skips,
        ending_reason=ending.reason,
        ended_run=ending.leading,
        caller_upstream_reran=context.caller_upstream_reran,
    )
    # A node that is skipped again leaves nothing new behind for its readers.
    skipped_again = settled_skips | {
        key
        for key, decision in decisions.items()
        if decision.reason == REASON_NOT_RUN and key in records and records[key].status == "skipped"
    }
    upstream_reran = frozenset(
        key
        for key in decisions
        if any(
            producer in decisions
            and not decisions[producer].reused
            and producer not in skipped_again
            for producer in upstream.get(key, ())
        )
    )
    for node, reached, region_ids, region_keys in deferred_regions:
        if any(not decisions[key].reused for key in region_keys if key in decisions):
            retries_done[node.id] = 0
            retry_budget[_storage_key(node)] = "full"
        else:
            retries_done[node.id] = retries_used(node, reached)
            retry_budget[_storage_key(node)] = "continued"
            for region_id in region_ids:
                node_attempts[region_id] = reached
    reusable_branches: dict[str, tuple[ReusableBranch, ...]] = {}
    branch_retry_states: dict[str, BranchRetryState] = {}
    if not context.caller_upstream_reran:
        reusable_branches, branch_retry_states = _resumable_sequential_branches(
            config,
            decisions=decisions,
            upstream=upstream,
            rerun_keys=rerun_keys,
            records=records,
            source_rows=source_rows,
            state=state,
            pipeline_id=pipeline_id,
            source_scope=context.source_scope,
            current_hash=current_hash,
            recorded_fan_out_hash=recorded_fan_out_hash,
        )
    if incomplete_source:
        branch_retry_states = {}
    for retry_state in branch_retry_states.values():
        for node_id in retry_state.retries_used:
            retry_budget[_storage_key(node_map[node_id])] = "continued"
    return ContinuationScopePlan(
        decisions=decisions,
        source_rows=source_rows,
        node_attempts=node_attempts,
        retries_done=retries_done,
        short_ids=id_by_key,
        retry_budget=retry_budget,
        source_resolver=source_resolver,
        upstream_reran=upstream_reran,
        source_attempts=attempt_of,
        reusable_branches=reusable_branches,
        branch_retry_states=branch_retry_states,
    )


def _recorded_config_values(
    identity_store: IdentityStore, source_run_id: str, config: PipelineConfig
) -> dict[str, str]:
    """The config values the source run used for *config*'s settings, defaults for any it did not record.

    The engine resolves a continuation from what the source run recorded (REQ-PIPELINE-141), so
    the reuse plan evaluates the same `when:` gates against the same values.
    """
    values = {key: setting.value for key, setting in config.declared_config.items()}
    recorded = identity_store.get_run_resolved_config(source_run_id, config.id)
    values.update(
        {key: entry["value"] for key, entry in recorded.items() if key in config.declared_config}
    )
    return values


def build_continuation_plan(
    *,
    workspace_root: Path,
    pipeline_path: Path,
    state: SQLiteStateStore,
    identity_store: IdentityStore,
    source_run_id: str,
    rerun: Sequence[str] = (),
    binding_profile: str | None = None,
) -> list[dict]:
    """Return the reuse plan a continuation of *source_run_id* would run, writing nothing.

    One entry per node, called pipelines included (qualified `<node>/<inner>`),
    each `reuse` or `rerun` with one reason code. It is the decision the engine
    takes when it enters each scope, computed over the same recorded rows.

    Raises:
        PipelineStartupError: the pipeline no longer passes startup validation.
    """
    config = validate_pipeline_startup(
        workspace_root, pipeline_path, binding_profile=binding_profile
    )
    # REQ-BUG-030: callee scopes are planned on the profile the run resolved.
    binding_profile = config.binding_profile
    source_run_id = effective_source_run_id(identity_store, source_run_id)
    source_run = identity_store.get_run(source_run_id) or {}
    context = ContinuationContext(
        source_run_id=source_run_id,
        source_scope=source_run_id,
        rerun=frozenset(rerun),
        session_store_present=kept_session_store_exists(workspace_root, source_run_id),
        source_end_status=source_run.get("end_status"),
        source_failure_kind=source_run.get("failure_kind"),
    )
    runtime_variables = _seed_runtime_scope_variables(
        config,
        _load_trigger_inputs(identity_store, source_run_id),
        _load_invocation_context(identity_store, source_run_id),
    )
    runtime_config = _recorded_config_values(identity_store, source_run_id, config)
    return _continuation_plan_entries(
        context,
        config,
        pipeline_path,
        pipeline_id=config.id,
        workspace_root=workspace_root,
        state=state,
        identity_store=identity_store,
        runtime_variables=runtime_variables,
        runtime_config=runtime_config,
        prefix="",
        binding_profile=binding_profile,
    )


def _callee_base_session(
    node: PipelineNode,
    config: PipelineConfig,
    state: SQLiteStateStore,
    pipeline_id: str,
    source_scope: str,
) -> str | None:
    """Return the session id the source run handed the pipeline *node* calls, if it declares one.

    It resolves the caller-side `base_session` the way the engine does when it
    invokes the callee, from the session the source run recorded for the base node.
    """
    session_id: str | None = None
    if node.base_session:
        node_map = {candidate.id: candidate for candidate in config.nodes}
        base_node_id = _select_base_node_id(node, node_map)
        if base_node_id:
            session_id = state.get_node_session_id(
                pipeline_id, _upstream_storage_key(base_node_id, node_map), run_id=source_scope
            )
    return session_id


def _continuation_plan_entries(
    context: ContinuationContext,
    config: PipelineConfig,
    pipeline_path: Path,
    *,
    pipeline_id: str,
    workspace_root: Path,
    state: SQLiteStateStore,
    identity_store: IdentityStore,
    runtime_variables: dict[str, str],
    runtime_config: dict[str, str],
    prefix: str,
    binding_profile: str | None,
) -> list[dict]:
    """Plan one scope and, for a called pipeline that did not complete, the scope inside it."""
    stamper = _NodeHistoryStamper(
        config,
        workspace_root,
        pack_of_pipeline_path(workspace_root, pipeline_path),
        pipeline_id,
        context.source_run_id,
        context.source_scope,
    )
    plan = plan_continuation_scope(
        context,
        config,
        state=state,
        identity_store=identity_store,
        pipeline_id=pipeline_id,
        workspace_root=workspace_root,
        runtime_variables=runtime_variables,
        runtime_config=runtime_config,
        history_stamper=stamper,
    )
    entries = plan_entries(plan.decisions, plan.short_ids, prefix, plan.retry_budget)
    for fanout_key, branches in plan.reusable_branches.items():
        fanout_name = plan.short_ids.get(fanout_key, fanout_key)
        for position, branch in enumerate(branches):
            entries.append(
                {
                    "node_id": f"{prefix}{fanout_name}.branches.{position}",
                    "decision": REUSE,
                    "reason": None,
                    "source_node_run_id": branch.rows[0]["id"] if branch.rows else None,
                }
            )
    for node in config.nodes:
        decision = plan.decisions.get(_storage_key(node))
        cfg = node.pipeline_node_config
        if node.type != NodeType.PIPELINE or cfg is None or decision is None or decision.reused:
            continue
        callee_path = _resolve_pipeline_path(workspace_root, cfg.name)
        if callee_path is None or plan.source_resolver is None:
            continue
        attempt = plan.node_attempts.get(node.id, 1)
        suffix = attempt_scope_suffix(attempt)
        child = context.child(
            _storage_key(node),
            suffix,
            short_id=node.id,
            upstream_reran=plan.callee_results_are_stale(_storage_key(node), node.id, attempt),
        )
        if not any(
            (row.get("variable_scope") or row["run_id"]) == child.source_scope
            for row in identity_store.list_node_runs(context.source_run_id)
        ):
            continue
        supplied = {
            name: resolve_expression(
                expr, runtime_variables, plan.source_resolver, runtime_config=runtime_config
            )
            for name, expr in cfg.inputs.items()
        }
        for name, default in cfg.defaults.items():
            supplied.setdefault(name, default)
        callee_config = validate_pipeline_startup(
            workspace_root, callee_path, binding_profile=binding_profile
        )
        callee_config_values = {
            key: setting.value for key, setting in callee_config.declared_config.items()
        }
        for key, value in runtime_config.items():
            if key in callee_config.declared_config:
                callee_config_values[key] = value
        callee_config_values.update(
            _recorded_config_values(identity_store, context.source_run_id, callee_config)
        )
        entries.extend(
            _continuation_plan_entries(
                child,
                callee_config,
                callee_path,
                pipeline_id=f"{pipeline_id}/{node.id}{suffix}",
                workspace_root=workspace_root,
                state=state,
                identity_store=identity_store,
                runtime_variables=_seed_runtime_scope_variables(
                    callee_config,
                    {},
                    None,
                    supplied,
                    _callee_base_session(node, config, state, pipeline_id, context.source_scope),
                ),
                runtime_config=callee_config_values,
                prefix=f"{prefix}{node.id}/",
                binding_profile=binding_profile,
            )
        )
    return entries


@dataclass(frozen=True)
class _SettingsSide:
    """One side of the settings comparison: what its pipelines resolve their settings from."""

    run_config: RunConfigContext
    repositories: RunRepositories


class _SettingsComparison:
    """Resolves each pipeline of a run tree as a new run would and as the continuation will (REQ-PIPELINE-155).

    Both sides use the engine's own resolvers. The current side resolves first and shares its
    source snapshot with the carried one, so a pack's settings command runs once, and a pack the
    source run took no snapshot of reads the same on both sides. A configuration object belongs to
    one side only: its resolved settings are what the pipelines it calls inherit.
    """

    def __init__(
        self,
        workspace_root: Path,
        record: Mapping[str, Any],
        binding_profile: str | None,
        db_path: Path | None,
    ) -> None:
        self._workspace_root = workspace_root
        self._binding_profile = (binding_profile or "").strip()
        self._db_path = db_path
        self._project_config = load_project_config(workspace_root)
        current = RunConfigContext()
        self._current = _SettingsSide(current, RunRepositories())
        self._carried = _SettingsSide(
            RunConfigContext(
                recorded_pipelines=record["pipelines"],
                recorded_sources=record["sources"],
                recorded_source_files=record["source_files"],
                new_source_snapshot=current.new_source_snapshot,
            ),
            RunRepositories(
                recorded=record["repositories"], refused=record["repositories_refused"]
            ),
        )
        self._visited: set[Path] = set()
        self._entries: dict[tuple[str, str, str], dict] = {}

    def differences(self, pipeline_path: Path) -> list[dict]:
        """Compare the pipeline at *pipeline_path* and every pipeline it calls."""
        self._visited.add(pipeline_path.resolve())
        current = self._resolve_root(self._current, pipeline_path)
        carried = self._resolve_root(self._carried, pipeline_path)
        self._compare_tree(current, carried)
        return list(self._entries.values())

    def _resolve_root(self, side: _SettingsSide, path: Path) -> PipelineConfig:
        config = load_pipeline_config(path, workspace_root=self._workspace_root)
        self._binding_profile = self._binding_profile or config.binding_profile
        config.ai_tool = _unvalidated_ai_tool(
            config, path, self._workspace_root, self._binding_profile
        )
        config.config_sources = _load_pipeline_config_sources(self._workspace_root, path)
        errors: list[str] = []
        config.repository_access = _bind_run_repository_access(
            config, path, self._workspace_root, self._db_path, side.repositories, errors
        )
        self._raise_collected(errors)
        config.resolved_config = _resolve_run_config(
            config, side.run_config, pipeline_reach_scope(self._workspace_root, config)
        )
        return config

    def _resolve_called(
        self, side: _SettingsSide, name: str, path: Path, caller: PipelineConfig
    ) -> PipelineConfig:
        config = load_pipeline_config(path, workspace_root=self._workspace_root)
        errors: list[str] = []
        _prepare_nested_config(
            config,
            path,
            self._workspace_root,
            side.run_config,
            caller,
            _run_scope_config(caller),
            errors,
            f"pipeline '{name}': ",
            self._binding_profile,
            self._db_path,
            repositories=side.repositories,
        )
        self._raise_collected(errors)
        return config

    @staticmethod
    def _raise_collected(errors: list[str]) -> None:
        if errors:
            raise PipelineStartupError("; ".join(errors))

    def _compare_tree(self, current: PipelineConfig, carried: PipelineConfig) -> None:
        """Compare one pipeline, then the ones it calls and the carried gates keep, each once."""
        self._compare_settings(current, carried)
        # Not `_startup_gate_skipped_node_ids`: that ignores the gates of a pipeline without agents.
        pruned_ids, continue_ids = _when_gate_skip_sets(
            carried, self._project_config, _run_scope_config(carried)
        )
        for node in carried.nodes:
            call = node.pipeline_node_config
            if node.type != NodeType.PIPELINE or call is None:
                continue
            if node.id in pruned_ids or node.id in continue_ids:
                continue
            path = _resolve_pipeline_path(self._workspace_root, call.name)
            if path is None or path.resolve() in self._visited:
                continue
            self._visited.add(path.resolve())
            self._compare_tree(
                self._resolve_called(self._current, call.name, path, current),
                self._resolve_called(self._carried, call.name, path, carried),
            )

    def _compare_settings(self, current: PipelineConfig, carried: PipelineConfig) -> None:
        for setting_id, declaration in carried.declared_config.items():
            carried_text, current_text = (
                value if (text := canonical_value_text(value, declaration.type)) is None else text
                for value in (
                    carried.resolved_config[setting_id].value,
                    current.resolved_config[setting_id].value,
                )
            )
            if carried_text == current_text:
                continue
            entry = self._entries.setdefault(
                (setting_id, carried_text, current_text),
                {
                    "setting": setting_id,
                    "carried": carried_text,
                    "current": current_text,
                    "pipelines": [],
                },
            )
            entry["pipelines"].append(carried.id)


def continuation_setting_differences(
    *,
    workspace_root: Path,
    pipeline_path: Path,
    identity_store: IdentityStore,
    source_run_id: str,
    binding_profile: str | None = None,
    db_path: Path | None = None,
) -> list[dict]:
    """Return the settings a continuation of *source_run_id* carries that differ from the current ones.

    One `{"setting", "carried", "current", "pipelines"}` per distinct pair of values, in
    declaration order, writing nothing. *current* is what a new run without overrides would
    use; *pipelines* are the ids of the pipelines that share the entry.

    Raises:
        PipelineStartupError: the settings of a pipeline in the tree cannot be resolved.
    """
    comparison = _SettingsComparison(
        workspace_root,
        _source_run_config_record(identity_store, source_run_id),
        binding_profile,
        db_path,
    )
    return comparison.differences(pipeline_path)
