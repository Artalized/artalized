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

"""Build the entry plan of a start from the recorded rows, the state probe and the caller's plan.

The adapter around the pure derivation (`entry_plan_derivation`): it reads the reuse
plan of a source run, runs the state probe of the pipeline and of every pipeline it
enters, derives each scope's decisions, validates the result with the one validator and
answers one `BuiltEntryPlan`. It spends no token and writes nothing; a probe that
failed, changed the workspace or returned an invalid result raises `StateProbeError`
and nothing has started (REQ-PIPELINE-136 AC-005, AC-006).
"""

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from artalized_pipeline.engine import (
    NodeExecutionError,
    _resolve_node_output_schema,
    _seed_runtime_scope_variables,
    _when_skipped_node_ids,
    load_project_config,
    resolve_expression,
    validate_pipeline_startup,
)
from artalized_pipeline.entry_plan import (
    ORIGIN_CALLER,
    ORIGIN_PROBE,
    ORIGIN_RECORDED,
    PIPELINE_PROBE_SCOPE,
    STATE_PROBE_TIMEOUT_SECONDS,
    EntryPlan,
    EntryPlanError,
    EntryPlanRefusal,
)
from artalized_pipeline.entry_plan_derivation import (
    DerivedEntryPlan,
    RecordedNode,
    derive_entry_plan,
)
from artalized_pipeline.entry_plan_validator import load_callee_config, validate_entry_plan
from artalized_pipeline.identity import IdentityStore
from artalized_pipeline.invocation_context import InvocationContext
from artalized_pipeline.models import NodeType, PipelineConfig, StateProbeConfig
from artalized_pipeline.pack_resolution import pack_of_pipeline_path
from artalized_pipeline.run_continuation import ASSUMED, RERUN, REUSE, effective_source_run_id
from artalized_pipeline.run_continuation_plan import (
    _recorded_config_values,
    build_continuation_plan,
)
from artalized_pipeline.startup_memo import derivation_scoped
from artalized_pipeline.state import SQLiteStateStore
from artalized_pipeline.state_probe import run_state_probe
from artalized_pipeline.state_probe_result import StateProbeResult

PROBE_ALWAYS = "always"
PROBE_WHEN_NEEDED = "when_needed"

_PROBE_DECIDES_REASONS = frozenset({"no_record", "definition_changed", "session_unavailable"})


@dataclass
class BuiltEntryPlan:
    """The answer of one entry-plan derivation: the plan, why, and whether it may start.

    `decisions` holds one entry per node of every scope, in order, with qualified ids for
    the nodes of an entered pipeline. `probe_results` maps a scope (`""` for the pipeline
    itself, `<node>/` for an entered one) to the result the probe returned.
    `refusal_code` is set when the plan must not start by itself; `refusal_nodes` and
    `errors` say which nodes.
    """

    plan: EntryPlan
    decisions: list[dict[str, Any]] = field(default_factory=list)
    probe_results: dict[str, dict[str, Any]] = field(default_factory=dict)
    differences: list[dict[str, Any]] = field(default_factory=list)
    contradictions: list[dict[str, Any]] = field(default_factory=list)
    undecided: list[str] = field(default_factory=list)
    refusal_code: EntryPlanRefusal | None = None
    refusal_message: str | None = None
    refusal_nodes: list[str] = field(default_factory=list)
    errors: list[EntryPlanError] = field(default_factory=list)
    reused: set[str] = field(default_factory=set)
    consulted_probe: bool = False

    @property
    def has_assumed_nodes(self) -> bool:
        return bool(self.plan.assumed)

    def to_record(self, *, fresh: bool = False) -> dict[str, Any]:
        """Return the record the run row keeps (`runs.entry_plan`)."""
        return {
            "plan": self.plan.to_dict(),
            "decisions": self.decisions,
            "probe_result": self.probe_results.get(PIPELINE_PROBE_SCOPE),
            "probe_results": {
                scope: result for scope, result in self.probe_results.items() if scope
            },
            "differences": self.differences,
            "contradictions": self.contradictions,
            "undecided": self.undecided,
            "fresh": fresh,
        }

    def reported_work(self) -> bool:
        """Return whether the probe found work: a done node or a contradiction (AC-007)."""
        return bool(self.plan.assumed) or bool(self.contradictions)


def _recorded_by_scope(entries: Sequence[Mapping[str, Any]]) -> dict[str, dict[str, RecordedNode]]:
    """Group the reuse plan's entries by scope (`""` or `<node>/`), keyed by the id inside it."""
    scopes: dict[str, dict[str, RecordedNode]] = {}
    for entry in entries:
        scope, _separator, inner = entry["node_id"].rpartition("/")
        key = f"{scope}/" if scope else ""
        scopes.setdefault(key, {})[inner] = RecordedNode(
            entry["decision"], entry.get("reason"), entry.get("source_node_run_id")
        )
    return scopes


def _needs_probe(recorded: Mapping[str, RecordedNode] | None, from_state: bool) -> bool:
    return (
        from_state
        or recorded is None
        or any(
            item.decision == RERUN and item.reason in _PROBE_DECIDES_REASONS
            for item in recorded.values()
        )
    )


@dataclass
class _Scope:
    config: PipelineConfig
    path: Path
    prefix: str
    runtime_variables: dict[str, str]
    runtime_config: dict[str, str]
    inputs: dict[str, str]
    invocation_context: InvocationContext | None


def _run_probe_for(
    scope: _Scope,
    probe_config: StateProbeConfig,
    workspace_root: Path,
    exec_root: Path,
    db_path: Path | None,
    timeout: float,
) -> StateProbeResult:
    config = scope.config
    context = scope.invocation_context.to_dict() if scope.invocation_context is not None else None
    return run_state_probe(
        probe_config,
        workspace_root=workspace_root,
        exec_root=exec_root,
        inputs=scope.inputs,
        invocation_context=context,
        scope_node_ids=[node.id for node in config.nodes],
        output_schemas={
            node.id: _resolve_node_output_schema(node, workspace_root) for node in config.nodes
        },
        pipeline_pack=pack_of_pipeline_path(workspace_root, scope.path),
        db_path=db_path,
        timeout_seconds=timeout,
    )


class _Builder:
    def __init__(
        self,
        *,
        workspace_root: Path,
        exec_root: Path,
        recorded_scopes: Mapping[str, Mapping[str, RecordedNode]],
        caller_plan: EntryPlan | None,
        from_state: bool,
        probe_mode: str,
        timeout: float,
        recorded_resolver: Any,
        db_path: Path | None,
        recorded_config: Callable[[PipelineConfig], dict[str, str]] | None,
    ) -> None:
        self.workspace_root = workspace_root
        self.exec_root = exec_root
        self.recorded_scopes = recorded_scopes
        self.caller_plan = caller_plan
        self.from_state = from_state
        self.probe_mode = probe_mode
        self.timeout = timeout
        self.recorded_resolver = recorded_resolver
        self.db_path = db_path
        self.recorded_config = recorded_config
        self.top_gate_skipped: set[str] = set()
        self.result = BuiltEntryPlan(plan=EntryPlan())
        self.assumed: dict[str, Any] = {}
        self.entry_nodes: list[str] = []
        self.derived: dict[str, DerivedEntryPlan] = {}

    def caller_scope_plan(self, prefix: str) -> EntryPlan | None:
        if self.caller_plan is None:
            return None
        return EntryPlan(
            entry_nodes=tuple(
                n[len(prefix) :]
                for n in self.caller_plan.entry_nodes
                if n.startswith(prefix) and "/" not in n[len(prefix) :]
            ),
            assumed={
                n[len(prefix) :]: v
                for n, v in self.caller_plan.assumed.items()
                if n.startswith(prefix) and "/" not in n[len(prefix) :]
            },
            origin=ORIGIN_CALLER,
        )

    def gate_skipped(self, scope: _Scope) -> set[str]:
        """The nodes a falsy `when:` gate skips, on the config values the start will use.

        A continuation runs on the values its source run recorded.
        """
        values = (
            self.recorded_config(scope.config) if self.recorded_config else scope.runtime_config
        )
        return _when_skipped_node_ids(
            scope.config, load_project_config(self.workspace_root), values
        )

    def add_scope(self, scope: _Scope) -> None:
        recorded = self.recorded_scopes.get(scope.prefix)
        probe_config = scope.config.state_probe
        probe_declared = probe_config is not None
        want_probe = probe_declared and (
            self.probe_mode == PROBE_ALWAYS
            and scope.prefix == PIPELINE_PROBE_SCOPE
            or _needs_probe(recorded, self.from_state)
        )
        probe_result: StateProbeResult | None = None
        if want_probe and probe_config is not None:
            probe_result = _run_probe_for(
                scope, probe_config, self.workspace_root, self.exec_root, self.db_path, self.timeout
            )
            self.result.consulted_probe = True
            self.result.probe_results[scope.prefix] = probe_result.to_dict()
        skipped = self.gate_skipped(scope)
        if scope.prefix == PIPELINE_PROBE_SCOPE:
            self.top_gate_skipped = skipped
        derived = derive_entry_plan(
            scope.config,
            recorded=recorded,
            probe_result=probe_result,
            caller_plan=self.caller_scope_plan(scope.prefix),
            from_state=self.from_state and probe_declared,
            probe_available=probe_declared,
            gate_skipped=skipped,
        )
        self.derived[scope.prefix] = derived
        self._merge(scope, derived)
        self._enter_called_pipelines(scope, derived)

    def _merge(self, scope: _Scope, derived: DerivedEntryPlan) -> None:
        prefix = scope.prefix
        for node_id, item in derived.decisions.items():
            entry = item.to_dict()
            entry["node_id"] = f"{prefix}{node_id}"
            self.result.decisions.append(entry)
        plan = derived.to_entry_plan(prefix=prefix)
        self.assumed.update(plan.assumed)
        self.entry_nodes.extend(
            f"{prefix}{node}" for node in derived.entry_nodes if derived.assumed() or self.assumed
        )
        self.result.differences.extend(
            {**item, "node_id": f"{prefix}{item['node_id']}"} for item in derived.differences
        )
        self.result.contradictions.extend(
            {**item, "nodes": [f"{prefix}{node}" for node in item["nodes"]]}
            for item in derived.contradictions
        )
        self.result.undecided.extend(f"{prefix}{node}" for node in derived.undecided)
        self.result.reused.update(f"{prefix}{node}" for node in derived.reused())

    def _enter_called_pipelines(self, scope: _Scope, derived: DerivedEntryPlan) -> None:
        for node in scope.config.nodes:
            cfg = node.pipeline_node_config
            decision = derived.decisions.get(node.id)
            if node.type != NodeType.PIPELINE or cfg is None or decision is None:
                continue
            if decision.decision != RERUN:
                continue
            if not self._enters_callee(scope, node.id, decision):
                continue
            callee = load_callee_config(self.workspace_root, scope.config, node)
            if (
                callee is None
                or callee.state_probe is None
                and not self._callee_has_plan(scope, node.id)
            ):
                continue
            supplied = self._resolve_call_inputs(scope, node, derived)
            if supplied is None:
                continue
            callee_path = _callee_path(self.workspace_root, scope.config, node)
            self.add_scope(
                _Scope(
                    config=callee,
                    path=callee_path,
                    prefix=f"{scope.prefix}{node.id}/",
                    runtime_variables=_seed_runtime_scope_variables(callee, {}, None, supplied),
                    runtime_config={k: s.value for k, s in callee.declared_config.items()},
                    inputs=supplied,
                    invocation_context=scope.invocation_context,
                )
            )

    def _enters_callee(self, scope: _Scope, node_id: str, decision: Any) -> bool:
        """Return whether a rerunning call node's callee scope is decided now (AC-007).

        A call node that reruns for a recorded reason and has no recorded callee scope never ran
        in the source run: there is nothing for the callee's probe to decide, so the callee
        runs from its first node.
        """
        return (
            decision.origin != ORIGIN_RECORDED
            or self.from_state
            or self._callee_has_plan(scope, node_id)
        )

    def _callee_has_plan(self, scope: _Scope, node_id: str) -> bool:
        prefix = f"{scope.prefix}{node_id}/"
        return prefix in self.recorded_scopes or (
            self.caller_plan is not None
            and any(
                n.startswith(prefix)
                for n in (*self.caller_plan.entry_nodes, *self.caller_plan.assumed)
            )
        )

    def _resolve_call_inputs(
        self, scope: _Scope, node: Any, derived: DerivedEntryPlan
    ) -> dict[str, str] | None:
        """Resolve the inputs the call node would pass; `None` when a value is not available yet."""
        cfg = node.pipeline_node_config

        def resolve(node_id: str, key: str) -> str | None:
            item = derived.decisions.get(node_id)
            if item is not None and item.decision == ASSUMED:
                value = item.outputs.get(key)
                return None if value is None else str(value)
            if item is not None and item.decision == REUSE and self.recorded_resolver is not None:
                return self.recorded_resolver(node_id, key)
            return None

        supplied: dict[str, str] = {}
        try:
            for name, expression in cfg.inputs.items():
                supplied[name] = resolve_expression(
                    expression,
                    scope.runtime_variables,
                    resolve,
                    runtime_config=scope.runtime_config,
                )
        except NodeExecutionError:
            return None
        for name, default in cfg.defaults.items():
            supplied.setdefault(name, default)
        return supplied


def _callee_path(workspace_root: Path, config: PipelineConfig, node: Any) -> Path:
    from artalized_pipeline.engine import _resolve_pipeline_path

    path = _resolve_pipeline_path(workspace_root, node.pipeline_node_config.name)
    assert path is not None
    return path


@derivation_scoped
def build_entry_plan(
    *,
    workspace_root: Path,
    pipeline_path: Path,
    exec_root: Path,
    inputs: Mapping[str, str],
    invocation_context: InvocationContext | None,
    state: SQLiteStateStore | None = None,
    identity_store: IdentityStore | None = None,
    source_run_id: str | None = None,
    use_recorded: bool = True,
    rerun: Sequence[str] = (),
    caller_plan: EntryPlan | None = None,
    from_state: bool = False,
    probe_mode: str = PROBE_WHEN_NEEDED,
    binding_profile: str | None = None,
    probe_timeout_seconds: float = STATE_PROBE_TIMEOUT_SECONDS,
    db_path: Path | None = None,
) -> BuiltEntryPlan:
    """Derive the entry plan of a start, spending no token and writing nothing.

    *source_run_id* names the run whose recorded results come first (`runs.continue`);
    *use_recorded* is false when its workspace comparison reported a difference nobody
    accepted. The probe is consulted (`probe_mode`) always (`runs.enter`) or only for
    the nodes the record cannot decide (`runs.continue`). A caller's plan decides the
    nodes it names. *db_path* is the state database holding the pack capability
    grants the probe's script runs under.

    Raises:
        StateProbeError: the probe failed, changed the workspace or returned an invalid result.
        PipelineStartupError: the pipeline no longer passes startup validation.
    """
    config = validate_pipeline_startup(
        workspace_root, pipeline_path, binding_profile=binding_profile
    )
    unknown = _unknown_caller_nodes(config, caller_plan)
    if caller_plan is not None and unknown:
        return BuiltEntryPlan(
            plan=caller_plan,
            refusal_code=EntryPlanRefusal.UNKNOWN_NODE,
            refusal_nodes=unknown,
            refusal_message=f"the entry plan names nodes the pipeline does not have: {unknown}",
            errors=[
                EntryPlanError(
                    EntryPlanRefusal.UNKNOWN_NODE, node, f"the pipeline has no node '{node}'"
                )
                for node in unknown
            ],
        )
    recorded_scopes: dict[str, dict[str, RecordedNode]] = {}
    recorded_resolver = None
    if (
        source_run_id is not None
        and use_recorded
        and state is not None
        and identity_store is not None
    ):
        entries = build_continuation_plan(
            workspace_root=workspace_root,
            pipeline_path=pipeline_path,
            state=state,
            identity_store=identity_store,
            source_run_id=source_run_id,
            rerun=rerun,
            binding_profile=binding_profile,
        )
        recorded_scopes = _recorded_by_scope(entries)
        recorded_resolver = _source_value_resolver(state, identity_store, source_run_id, config)

    recorded_config = None
    if source_run_id is not None and identity_store is not None:
        config_run_id = effective_source_run_id(identity_store, source_run_id)

        def recorded_config(scope_config: PipelineConfig) -> dict[str, str]:
            return _recorded_config_values(identity_store, config_run_id, scope_config)

    builder = _Builder(
        workspace_root=workspace_root,
        exec_root=exec_root,
        recorded_scopes=recorded_scopes,
        caller_plan=caller_plan,
        from_state=from_state,
        probe_mode=probe_mode,
        timeout=probe_timeout_seconds,
        recorded_resolver=recorded_resolver,
        db_path=db_path,
        recorded_config=recorded_config,
    )
    top_inputs = dict(inputs)
    builder.add_scope(
        _Scope(
            config=config,
            path=pipeline_path,
            prefix=PIPELINE_PROBE_SCOPE,
            runtime_variables=_seed_runtime_scope_variables(config, top_inputs, invocation_context),
            runtime_config={key: setting.value for key, setting in config.declared_config.items()},
            inputs=top_inputs,
            invocation_context=invocation_context,
        )
    )
    return _finish(builder, config, workspace_root, caller_plan)


def _unknown_caller_nodes(config: PipelineConfig, caller_plan: EntryPlan | None) -> list[str]:
    """Return the caller's top-level node names that the pipeline does not have."""
    if caller_plan is None:
        return []
    known = {node.id for node in config.nodes}
    named = [*caller_plan.entry_nodes, *caller_plan.assumed]
    return sorted({name for name in named if "/" not in name and name not in known})


def _source_value_resolver(
    state: SQLiteStateStore,
    identity_store: IdentityStore,
    source_run_id: str,
    config: PipelineConfig,
):
    from artalized_pipeline.engine import _upstream_storage_key
    from artalized_pipeline.run_continuation import effective_source_run_id

    scope = effective_source_run_id(identity_store, source_run_id)
    node_map = {node.id: node for node in config.nodes}

    def resolve(node_id: str, key: str) -> str | None:
        upstream_key = _upstream_storage_key(node_id, node_map)
        value = state.get_variable(scope, f"nodes.{upstream_key}.output", key)
        return (
            value
            if value is not None
            else state.get_node_output(config.id, upstream_key, run_id=scope)
        )

    return resolve


def _finish(
    builder: _Builder,
    config: PipelineConfig,
    workspace_root: Path,
    caller_plan: EntryPlan | None,
) -> BuiltEntryPlan:
    result = builder.result
    used_probe = result.consulted_probe
    origin = (
        ORIGIN_CALLER
        if caller_plan is not None
        else ORIGIN_PROBE
        if used_probe
        else ORIGIN_RECORDED
    )
    result.plan = EntryPlan(
        entry_nodes=tuple(builder.entry_nodes) if builder.assumed else (),
        assumed=dict(builder.assumed),
        origin=origin,
    )
    top = builder.derived[PIPELINE_PROBE_SCOPE]
    refusal = top.refusal()
    if result.contradictions:
        result.refusal_code = EntryPlanRefusal.STATE_CONTRADICTION
        result.refusal_nodes = sorted({n for item in result.contradictions for n in item["nodes"]})
    elif result.undecided:
        if config.state_probe is None and builder.probe_mode == PROBE_ALWAYS:
            result.refusal_code = EntryPlanRefusal.NO_STATE_PROBE
        else:
            result.refusal_code = EntryPlanRefusal.ENTRY_UNDECIDED
        result.refusal_nodes = sorted(result.undecided)
    assert refusal is None or result.refusal_code is not None
    if result.refusal_code is not None:
        result.refusal_message = _refusal_message(result)
        return result
    errors = validate_entry_plan(
        config,
        result.plan,
        workspace_root=workspace_root,
        reused=builder.derived[PIPELINE_PROBE_SCOPE].reused(),
        gate_skipped=builder.top_gate_skipped,
    )
    if errors:
        from_probe = {
            key for key, item in result.plan.assumed.items() if item.origin == ORIGIN_PROBE
        }
        probe_defect = any(
            error.node in from_probe or error.reader in from_probe for error in errors
        )
        result.refusal_code = EntryPlanRefusal.PROBE_INVALID if probe_defect else errors[0].code
        result.errors = errors
        result.refusal_nodes = sorted({error.node for error in errors})
        result.refusal_message = "; ".join(f"{e.code.value}: {e.message}" for e in errors)
    return result


def _refusal_message(result: BuiltEntryPlan) -> str:
    code = result.refusal_code
    nodes = result.refusal_nodes
    if code is EntryPlanRefusal.STATE_CONTRADICTION:
        return f"the artifacts contradict each other about {nodes}; decide those nodes with an entry plan"
    if code is EntryPlanRefusal.NO_STATE_PROBE:
        return (
            f"the pipeline declares no state probe and the plan does not decide {nodes}; "
            "supply an entry plan that decides every node before the entry nodes"
        )
    return f"the state of {nodes} cannot be told; decide those nodes with an entry plan"
