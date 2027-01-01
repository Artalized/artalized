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

"""The one validator of an entry plan (REQ-PIPELINE-136 AC-003).

The engine calls `validate_entry_plan` before any node runs and the server calls
the same function before it creates a run row, so a plan from the caller, the
probe or the recorded results gets the same check. It refuses a plan with one
documented `EntryPlanRefusal` code per problem, naming the node. A value the plan
does not supply is missing, never empty.

A node of the plan is *assumed* (it executes nothing and its outputs are the
values the plan supplies), *reused* (its recorded result holds, so its values
exist) or *runs*. A node of a called pipeline is addressed `<node>/<inner>`.
"""

from collections.abc import Callable, Collection, Iterable
from pathlib import Path

from artalized_pipeline.engine import (
    DEFAULT_OUTPUT_CHANNEL,
    _extract_expressions,
    _extract_node_refs,
    _producers_by_consumer,
    _resolve_node_output_schema,
    _resolve_pipeline_path,
    _select_base_node_id,
    validate_pipeline_startup,
)
from artalized_pipeline.entry_plan import (
    EntryPlan,
    EntryPlanError,
    EntryPlanRefusal,
)
from artalized_pipeline.models import (
    AI_INVOKING_NODE_TYPES,
    ContextMode,
    NodeType,
    PipelineConfig,
    PipelineNode,
)
from artalized_pipeline.output_schema import (
    OutputValidationError,
    validate_outputs,
)
from artalized_pipeline.startup_memo import active_startup_memo, file_version

CalleeLoader = Callable[[PipelineConfig, PipelineNode], PipelineConfig | None]


def load_callee_config(
    workspace_root: Path, config: PipelineConfig, node: PipelineNode
) -> PipelineConfig | None:
    """Return the validated config of the pipeline *node* calls, or `None` when it does not resolve.

    Inside a start derivation a callee is validated once per version of its file and binding
    profile, and each caller gets its own copy; a callee that fails validation raises every time.
    """
    cfg = node.pipeline_node_config
    path = _resolve_pipeline_path(workspace_root, cfg.name) if cfg is not None else None
    if path is None:
        return None
    memo = active_startup_memo()
    version = file_version(path) if memo is not None else None

    def validate() -> PipelineConfig:
        return validate_pipeline_startup(
            workspace_root, path, binding_profile=config.binding_profile
        )

    if memo is None or version is None:
        return validate()
    return memo.validated(
        (str(path), str(workspace_root), config.binding_profile, version), validate
    )


def _node_refs_in_text(text: str | None) -> list[tuple[str, str]]:
    """Return the `(node, key)` pairs of every `${nodes.<id>.<key>}` expression in *text*."""
    refs: list[tuple[str, str]] = []
    for body in _extract_expressions(text or ""):
        if body.startswith("nodes."):
            rest = body[len("nodes.") :]
            dot = rest.find(".")
            if dot != -1:
                refs.append((rest[:dot], rest[dot + 1 :]))
    return refs


def _reads_of(node: PipelineNode) -> list[tuple[str, str]]:
    """Every `(node, key)` a node that runs reads: inputs, `when:` gate, edge conditions, ending messages."""
    refs = list(_extract_node_refs(node.input_map, node.additional_context, node.prompt))
    if node.when is not None:
        refs.extend(node.when.node_refs)
    for condition in node.input_conditions.values():
        refs.extend(condition.node_refs)
    endings = [node.ends_run]
    if node.non_interactive is not None:
        endings.append(node.non_interactive.ends_run)
    for ending in endings:
        if ending is not None:
            refs.extend(_node_refs_in_text(ending.message))
    return refs


def _supplied_key_problem(
    node: PipelineNode, key: str, value: object, workspace_root: Path
) -> str | None:
    """Return why the supplied *value* of *key* does not fit what *node* declares, else `None`."""
    schema = _resolve_node_output_schema(node, workspace_root)
    problem: str | None = None
    if key not in schema:
        if key != DEFAULT_OUTPUT_CHANNEL or schema:
            declared = sorted(schema) or [DEFAULT_OUTPUT_CHANNEL]
            problem = f"node '{node.id}' declares no output '{key}' (declared: {declared})"
    else:
        try:
            validate_outputs({key: schema[key]}, {key: value}, node.id)
        except OutputValidationError as exc:
            problem = str(exc)
    return problem


def _check_assumed_outputs(
    config: PipelineConfig,
    plan: EntryPlan,
    assumed: Collection[str],
    workspace_root: Path,
) -> list[EntryPlanError]:
    errors: list[EntryPlanError] = []
    by_id = {node.id: node for node in config.nodes}
    for node_id in sorted(assumed):
        node = by_id[node_id]
        for key, value in plan.assumed[node_id].outputs.items():
            problem = _supplied_key_problem(node, key, value, workspace_root)
            if problem is not None:
                errors.append(
                    EntryPlanError(EntryPlanRefusal.INVALID_OUTPUT, node_id, problem, key=key)
                )
    return errors


def _check_closed(
    config: PipelineConfig, assumed: Collection[str], running: Collection[str]
) -> list[EntryPlanError]:
    errors: list[EntryPlanError] = []
    producers = _producers_by_consumer(config)
    for node_id in sorted(assumed):
        for producer in sorted(producers.get(node_id, ())):
            if producer in running:
                errors.append(
                    EntryPlanError(
                        EntryPlanRefusal.NOT_CLOSED,
                        node_id,
                        f"assumed node '{node_id}' reads from node '{producer}', which runs",
                        reader=node_id,
                    )
                )
    return errors


def _missing(
    plan: EntryPlan, reader: str, source: str, key: str, described: str
) -> EntryPlanError | None:
    supplied = plan.assumed[source].outputs
    if key in supplied:
        return None
    return EntryPlanError(
        EntryPlanRefusal.MISSING_UPSTREAM_OUTPUT,
        source,
        f"{described} reads '{source}.{key}', which the plan does not supply for assumed node "
        f"'{source}'",
        reader=reader,
        key=key,
    )


def _check_reads(
    config: PipelineConfig,
    plan: EntryPlan,
    assumed: Collection[str],
    running: Iterable[str],
) -> list[EntryPlanError]:
    errors: list[EntryPlanError] = []
    by_id = {node.id: node for node in config.nodes}
    for reader_id in sorted(running):
        for source, key in _reads_of(by_id[reader_id]):
            if source in assumed:
                missing = _missing(plan, reader_id, source, key, f"node '{reader_id}'")
                if missing is not None:
                    errors.append(missing)
    for output_name, declared in config.outputs.items():
        for source, key in _node_refs_in_text(declared.value):
            if source in assumed:
                missing = _missing(
                    plan, f"outputs.{output_name}", source, key, f"declared output '{output_name}'"
                )
                if missing is not None:
                    errors.append(missing)
    return errors


def _check_sessions(
    config: PipelineConfig, assumed: Collection[str], running: Iterable[str]
) -> list[EntryPlanError]:
    errors: list[EntryPlanError] = []
    by_id = {node.id: node for node in config.nodes}
    for reader_id in sorted(running):
        node = by_id[reader_id]
        resumes = node.context in (ContextMode.SHARED, ContextMode.FORK) and (
            node.type in AI_INVOKING_NODE_TYPES
        )
        if not (resumes or node.base_session):
            continue
        base_id = _select_base_node_id(node, by_id)
        if base_id in assumed:
            errors.append(
                EntryPlanError(
                    EntryPlanRefusal.SESSION_UNAVAILABLE,
                    base_id or reader_id,
                    f"node '{reader_id}' resumes the session of assumed node '{base_id}'; an "
                    f"assumed node has no session and a node never starts a new session in "
                    f"place of the one it is declared to resume",
                    reader=reader_id,
                )
            )
    return errors


def _region_members(config: PipelineConfig) -> list[tuple[str, list[str]]]:
    regions: list[tuple[str, list[str]]] = []
    for fanout_id, region in config.fan_out_regions.items():
        members = [fanout_id, *region.interior_ids]
        if region.merge_id is not None:
            members.append(region.merge_id)
        regions.append((fanout_id, members))
    return regions


def _check_regions(
    config: PipelineConfig, assumed: Collection[str], reused: Collection[str]
) -> list[EntryPlanError]:
    errors: list[EntryPlanError] = []
    for fanout_id, members in _region_members(config):
        settled = [member for member in members if member in assumed or member in reused]
        if settled and any(member in assumed for member in members) and len(settled) < len(members):
            errors.append(
                EntryPlanError(
                    EntryPlanRefusal.REGION_INCOMPLETE,
                    fanout_id,
                    f"fan-out region of '{fanout_id}' is partly assumed; it is assumed whole or "
                    f"runs whole (members: {members})",
                )
            )
    return errors


def _interior_ids(config: PipelineConfig) -> set[str]:
    return {member for _fan, members in _region_members(config) for member in members[1:]}


def _split_qualified(node_ids: Iterable[str]) -> tuple[set[str], dict[str, set[str]]]:
    """Split plan ids into this scope's own ids and the ids inside each called pipeline."""
    own: set[str] = set()
    inner: dict[str, set[str]] = {}
    for node_id in node_ids:
        head, separator, rest = node_id.partition("/")
        if separator:
            inner.setdefault(head, set()).add(rest)
        else:
            own.add(node_id)
    return own, inner


def validate_entry_plan(
    config: PipelineConfig,
    plan: EntryPlan,
    *,
    workspace_root: Path,
    reused: Collection[str] = (),
    gate_skipped: Collection[str] = (),
    load_callee: CalleeLoader | None = None,
) -> list[EntryPlanError]:
    """Check *plan* against the resolved pipeline *config*; an empty list means it may start.

    *reused* names the nodes of this scope whose recorded result holds (their
    values exist) and *gate_skipped* the ones a falsy `when:` gate skips, which execute
    nothing. Every node that is neither assumed, reused nor skipped runs. An id
    `<node>/<inner>` addresses a node of the pipeline a `pipeline` node calls,
    which the plan then enters.
    """
    loader = load_callee or (lambda cfg, node: load_callee_config(workspace_root, cfg, node))
    by_id = {node.id: node for node in config.nodes}
    interior = _interior_ids(config)
    own_assumed, inner_assumed = _split_qualified(plan.assumed)
    own_entry, inner_entry = _split_qualified(plan.entry_nodes)
    errors: list[EntryPlanError] = []

    for node_id in sorted(own_entry | own_assumed):
        if node_id not in by_id:
            errors.append(
                EntryPlanError(
                    EntryPlanRefusal.UNKNOWN_NODE,
                    node_id,
                    f"the resolved pipeline '{config.id}' has no node '{node_id}'",
                )
            )
    for node_id in sorted(own_entry & interior):
        errors.append(
            EntryPlanError(
                EntryPlanRefusal.UNKNOWN_NODE,
                node_id,
                f"node '{node_id}' is inside a fan-out region; a region is entered whole, at its "
                f"fan-out node",
            )
        )
    if errors:
        return errors

    assumed = own_assumed
    running = set(by_id) - assumed - set(reused) - set(gate_skipped)
    errors.extend(_check_regions(config, assumed, reused))
    errors.extend(_check_assumed_outputs(config, plan, assumed, workspace_root))
    errors.extend(_check_closed(config, assumed, running))
    errors.extend(_check_reads(config, plan, assumed, running))
    errors.extend(_check_sessions(config, assumed, running))

    for head in sorted(inner_assumed.keys() | inner_entry.keys()):
        errors.extend(_check_called(config, plan, head, assumed, loader, workspace_root))
    return errors


def _check_called(
    config: PipelineConfig,
    plan: EntryPlan,
    head: str,
    assumed_here: Collection[str],
    loader: CalleeLoader,
    workspace_root: Path,
) -> list[EntryPlanError]:
    node = next((candidate for candidate in config.nodes if candidate.id == head), None)
    prefix = f"{head}/"
    if node is None or node.type != NodeType.PIPELINE or head in assumed_here:
        return [
            EntryPlanError(
                EntryPlanRefusal.UNKNOWN_NODE,
                node_id,
                f"'{node_id}' addresses a node inside '{head}', which is not a called pipeline "
                f"the plan enters",
            )
            for node_id in sorted([*plan.entry_nodes, *plan.assumed], key=str)
            if node_id.startswith(prefix)
        ]
    callee = loader(config, node)
    if callee is None:
        return [
            EntryPlanError(
                EntryPlanRefusal.UNKNOWN_NODE,
                head,
                f"the pipeline called by '{head}' does not resolve",
            )
        ]
    sub_plan = EntryPlan(
        entry_nodes=tuple(n[len(prefix) :] for n in plan.entry_nodes if n.startswith(prefix)),
        assumed={n[len(prefix) :]: v for n, v in plan.assumed.items() if n.startswith(prefix)},
        origin=plan.origin,
    )
    nested = validate_entry_plan(
        callee, sub_plan, workspace_root=workspace_root, load_callee=loader
    )
    return [
        EntryPlanError(error.code, f"{prefix}{error.node}", error.message, error.reader, error.key)
        for error in nested
    ]


def entry_plan_refusal_details(errors: Iterable[EntryPlanError]) -> list[dict[str, object]]:
    """Render *errors* as the list a refusal carries."""
    return [error.to_dict() for error in errors]
