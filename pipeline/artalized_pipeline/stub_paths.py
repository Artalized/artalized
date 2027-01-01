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

"""Static path enumeration and terminal-node simulation (REQ-PIPELINE-071).

This module derives, from a validated :class:`~artalized_pipeline.models.PipelineConfig`
alone -- no execution -- the set of paths a stubbed run must exercise and,
for each one, the terminal node(s) it is expected to reach. It is the single
source of truth both the live stub-run driver (`stub_run.py`) and the
deterministic coverage-artifact generator (`stub_coverage.py`) build on, so
the two can never disagree about what "the path set" is (AC-008: the path
set is derived from the pipeline itself, never from the artifact).

**Decision coverage, not combinatorial path coverage.** A pipeline may
declare several independent branch points (multiple ``agent_router`` nodes, several
routing ``script`` nodes). Enumerating the full cross-product of their
outcomes is combinatorially explosive and unnecessary to prove "every
declared path is exercised" in the sense this requirement cares about: this
module enumerates one path PER DECISION OUTCOME, forcing exactly one
decision node to one specific value while every other decision node stays at
its structural default (the same default the stub dispatcher itself falls
back to -- see `runner.py::_stub_dispatch_node`). This is the standard
decision/branch-coverage discipline, and it is what keeps a full run fast
enough to execute synchronously on open (AC-014).

**Fan-out arity is not a path dimension.** A dynamic fan-out always executes
every one of its resolved branches in a real run; it never "chooses" one
over another the way an agent_router/routing node does. Sizing it (via a declared
`stub_arity`, Task 01) is therefore applied uniformly to every enumerated
path rather than multiplying the path count.

**Fan-out interiors are a black box for terminal derivation.** Once a
fan-out node itself activates, this module marks its entire interior region
(and closing merge) as completed in one step, using the region already
computed by `validate_pipeline_startup` (`PipelineConfig.fan_out_regions`).
Branching inside a fan-out region does not affect which node the ENCLOSING
pipeline treats as terminal, so it is not separately enumerated.
"""

from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path

from .binding import list_binding_profiles
from .engine import (
    PipelineStartupError,
    _bind_config_clauses,
    _consumer_suppressed_by_edges,
    _extract_node_refs,
    _group_agent_router_refs_by_producer,
    _merged_when_config,
    _when_gate_skip_sets,
    branch_keys_for_agent_router_node,
    load_project_config,
    topological_order,
    validate_pipeline_startup,
)
from .models import NodeType, PipelineConfig, PipelineNode
from .output_schema import OutputField
from .retry_when_steering import (
    apply_forced_retry_when_value,
    apply_forced_when_value,
    primary_edge_condition,
)
from .runner import _stub_resolve_output_schema, synthesize_stub_value
from .when_expr import WhenExpression, evaluate_node_when_expression


@dataclass(frozen=True)
class PathSpec:
    """One enumerated stubbed-run path: one decision forced to one outcome.

    ``path_id`` is a stable, human-readable identifier (``"<node>=<value>"``)
    used as the coverage artifact's key and in failure/coverage reports.
    ``forced_node_id`` is empty and ``forced_value`` is ``""`` for the single
    trivial path a pipeline with no declared branch point still gets (a
    pipeline with nothing to enumerate is still covered by its one trace).
    """

    path_id: str
    forced_node_id: str
    forced_value: str
    expected_terminals: tuple[str, ...]


@dataclass
class PathEnumerationResult:
    """Everything a stub-run driver or the coverage generator needs.

    ``fanout_overrides`` names the value every path must additionally force
    on a dynamic fan-out's upstream producer to size it (applied uniformly,
    never varied per path). ``non_derivable_fanouts`` names a dynamic
    fan-out node whose arity this module could not derive -- either it
    declares no `stub_arity` (Task 01) or its upstream producer is not a
    plain (untyped, unrouted) node the override mechanism can drive -- so a
    caller can report it rather than silently proceeding with an
    unconstrained default.
    """

    paths: tuple[PathSpec, ...] = field(default_factory=tuple)
    fanout_overrides: dict[str, str] = field(default_factory=dict)
    non_derivable_fanouts: tuple[str, ...] = field(default_factory=tuple)


def mock_bound_skills(
    workspace_root: Path, pipeline_path: Path, pipeline_id: str, pack: str | None
) -> dict[str, tuple[str, "str | None"]]:
    """Resolve every ``agent`` node's skill/pack under the "mock" binding profile.

    Computed independently of whatever profile this stub run's own
    structural config uses (REQ-PIPELINE-071 AC-002/AC-005): a pipeline may
    have no "mock" profile at all, in which case every agent node falls back
    to placeholder synthesis. Any failure resolving the mock profile is
    treated the same way -- this is a best-effort enrichment, never a reason
    to fail the stub run itself.

    Lives here rather than in `stub_run.py` because path enumeration needs it
    too: an unforced, non-interactive agent this map names runs its scripted
    mock for real, so the value its edge conditions read is the mock's, not a
    synthesized placeholder the simulator could predict.
    """
    try:
        if "mock" not in list_binding_profiles(workspace_root, pipeline_id, pack):
            return {}
    except OSError:
        return {}
    try:
        mock_config = validate_pipeline_startup(
            workspace_root, pipeline_path, binding_profile="mock"
        )
    except PipelineStartupError:
        return {}
    return {
        n.id: (n.skill, n.pack) for n in mock_config.nodes if n.type == NodeType.AGENT and n.skill
    }


def _conditional_edge_producer_ids(config: PipelineConfig) -> set[str]:
    """Every node id that is the producer side of a deterministic edge condition.

    A consumer declares an edge condition via the ``{from, when}`` input-map
    object form (REQ-EXTENSION-026); the parsed expression's ``node_id``
    names the producer the condition is over (`engine.py::_condition_ok`
    reads the very same field). Gathered once per pipeline so the producer
    can be treated as a two-outcome decision point below without rescanning
    every consumer's ``input_conditions`` per node.
    """
    return {
        condition.node_id for node in config.nodes for condition in node.input_conditions.values()
    }


def _is_routing_node(node: PipelineNode) -> bool:
    """True for a node whose dispatch fires exactly one of several channels.

    Deliberately excludes a deterministic edge condition's producer: unlike an
    `agent_router`/routing-`script` node, its "outcome" (condition true/false) is
    independent of its actual output channel/key -- an ordinary, unconditioned
    consumer may still read that SAME producer's real output key, and the two
    must not be conflated into one `fired_channel` value (see
    `simulate_terminals`'s separate ``condition_state`` map).
    """
    if node.type == NodeType.AGENT_ROUTER:
        return True
    return node.type == NodeType.SCRIPT and node.outputs_config is not None


def _ending_applies(node: PipelineNode, fired: str | None) -> bool:
    """Whether the node's own ``ends_run`` stops the stubbed walk (REQ-PIPELINE-127).

    An unconditional ending always applies. A channel-conditioned ending applies
    when the channel the node fires is the one it names. An output-conditioned
    ending reads a typed value a stubbed run does not produce, so by the module's
    default convention the condition does not hold and the node routes on.
    """
    if node.ends_run is None:
        return False
    condition = node.ends_run.when
    if condition is None:
        return True
    return condition.channel is not None and fired == condition.channel


def _default_choice(node: PipelineNode, config: PipelineConfig) -> str | None:
    """The channel/branch a routing node fires on absent an override.

    Mirrors `runner.py::_stub_dispatch_node`'s own default exactly -- the two
    must never drift, since the static terminal a path expects has to match
    what a real stubbed run of that path will actually do for every OTHER
    decision node it leaves at its default.
    """
    if node.type == NodeType.AGENT_ROUTER:
        keys = branch_keys_for_agent_router_node(config, node.id)
        return keys[0] if keys else None
    if node.outputs_config is not None:
        cfg = node.outputs_config
        return cfg.default if cfg.default else next(iter(cfg.map.values()), None)
    return None


def decision_values(config: PipelineConfig) -> dict[str, list[str]]:
    """Public view of every decision node's currently-declared value set.

    Used by the coverage generator's reconcile step to tell "this path's
    forced node/value no longer exists at all" (a stale override, reported)
    apart from "this path's node/value still exists but nothing currently
    reaches it" (simply no longer reachable, silently pruned).
    """
    return {node.id: values for node, values in _decision_points(config)}


def _decision_points(config: PipelineConfig) -> list[tuple[PipelineNode, list[str]]]:
    """Every node whose dispatch outcome varies, with its declared value set.

    A deterministic edge condition's producer contributes its two outcomes
    (``"true"``/``"false"``) alongside `agent_router` and routing `script` nodes.
    A node declaring a bounded ``retry:`` block (REQ-EXTENSION-026)
    separately contributes ``"retry-taken"``/``"retry-exhausted"`` -- not a
    branch over this node's own consumers (a retry loops back to an
    ancestor; it never selects among downstream edges), so it is additive
    rather than exclusive with the type-based checks above: a node can be
    both a routing node and a retry-declaring node. `simulate_terminals`
    never reads a `retry:` node's forced value at all (it is not a routing
    node), so forcing either retry outcome deliberately predicts the same
    terminal -- decision coverage for AC-004, without unrolling attempts.
    """
    conditional_producer_ids = _conditional_edge_producer_ids(config)
    points: list[tuple[PipelineNode, list[str]]] = []
    for node in config.nodes:
        if node.type == NodeType.AGENT_ROUTER:
            keys = branch_keys_for_agent_router_node(config, node.id)
            if keys:
                points.append((node, keys))
        elif node.type == NodeType.SCRIPT and node.outputs_config is not None:
            cfg = node.outputs_config
            channels = list(dict.fromkeys(cfg.map.values()))
            if cfg.default and cfg.default not in channels:
                channels.append(cfg.default)
            if channels:
                points.append((node, channels))
        elif node.id in conditional_producer_ids:
            points.append((node, ["true", "false"]))
        if node.retry is not None:
            points.append((node, ["retry-taken", "retry-exhausted"]))
    return points


def _is_plain_producer(node: PipelineNode) -> bool:
    """True for a node whose stub dispatch honours a verbatim value override.

    Only a node with no routing (`outputs_config`) and no typed output
    schema returns its override text verbatim (`_stub_dispatch_node`'s plain
    branch) -- exactly the shape a dynamic fan-out's upstream producer must
    have for `fanout_overrides` to size it.
    """
    if node.type == NodeType.AGENT_ROUTER:
        return False
    if node.type == NodeType.SCRIPT:
        return node.outputs_config is None and not node.output_schema
    if node.type == NodeType.AGENT:
        return not node.output_schema and not node.contract
    return False


def _fan_out_sizing(
    config: PipelineConfig,
) -> tuple[dict[str, str], tuple[str, ...]]:
    """Compute the uniform fan-out arity overrides and the non-derivable set."""
    node_map = {n.id: n for n in config.nodes}
    overrides: dict[str, str] = {}
    non_derivable: list[str] = []
    for node in config.nodes:
        if node.type != NodeType.FAN_OUT or node.fan_out_config is None:
            continue
        if not node.fan_out_config.dynamic:
            continue
        arity = node.fan_out_config.stub_arity
        refs = list(dict.fromkeys(_extract_node_refs(node.input_map)))
        producer_id = refs[0][0] if len(refs) == 1 else None
        producer = node_map.get(producer_id) if producer_id else None
        if arity is None or producer is None or not _is_plain_producer(producer):
            non_derivable.append(node.id)
            continue
        overrides[producer_id] = "\n".join(f"stub-item-{i}" for i in range(arity))
    return overrides, tuple(non_derivable)


def _region_owned_ids(config: PipelineConfig) -> tuple[set[str], set[str]]:
    """Return (root_fanout_ids, ids completed in bulk once their root fires).

    A "root" fan-out is one not itself listed as another region's
    `nested_fanout_ids` -- its region's `interior_ids` already flattens in
    any nested fan-out's own interior (see `FanOutRegion`'s docstring), so
    only root regions are walked to avoid double-processing.
    """
    nested: set[str] = set()
    for region in config.fan_out_regions.values():
        nested.update(region.nested_fanout_ids)
    roots = {fid for fid in config.fan_out_regions if fid not in nested}
    owned: set[str] = set()
    for fanout_id in roots:
        region = config.fan_out_regions[fanout_id]
        owned.update(region.interior_ids)
        if region.merge_id:
            owned.add(region.merge_id)
    return roots, owned


def _ref_satisfied(
    producer_id: str,
    channel: str,
    completed: set[str],
    fired_channel: dict[str, str],
    typed_keys: Mapping[str, frozenset[str]] | None = None,
) -> bool:
    if producer_id not in completed:
        return False
    if channel in (typed_keys or {}).get(producer_id, frozenset()):
        # REQ-PIPELINE-126 AC-002: a typed output a routing script returns beside its channel
        # is read by any consumer once the node completed; it selects no branch.
        return True
    if producer_id in fired_channel:
        return fired_channel[producer_id] == channel
    return True


def _condition_holds_via_retry(
    condition: WhenExpression, producer: PipelineNode, forced_label: str | None
) -> bool | None:
    """Derive one edge condition's truth from a co-located `retry:` block.

    Returns ``None`` when `producer` has no `retry:` block, or its
    `retry.when` reads a different key than `condition` -- the caller falls
    back to the cruder shared-state check in that case. Otherwise reuses
    `retry_when_steering.apply_forced_retry_when_value`'s exact satisfy/violate
    convention (REQ-EXTENSION-026 task-06) to compute the one concrete
    value the forced label implies for the shared key, then evaluates
    `condition` against that SAME concrete value -- correctly distinguishing
    two complementary conditions (e.g. `== 0` and `!= 0`) over one producer,
    which a single true/false flag per producer cannot express.
    """
    retry = producer.retry
    condition_keys = {key for _node_id, key in condition.node_refs}
    if retry is None or not condition_keys <= {key for _node_id, key in retry.when.node_refs}:
        return None
    synthesized: dict[str, object] = dict.fromkeys(condition_keys)
    apply_forced_retry_when_value(retry, forced_label or "true", synthesized)
    return evaluate_node_when_expression(condition, lambda _node_id, key: synthesized[key])


@dataclass(frozen=True)
class StubConditionProducer:
    """The typed output stub dispatch synthesizes for one edge-condition producer.

    A deterministic edge condition reads one concrete value, and the conditions
    over one producer's key are rarely independent (a decline node's
    ``== 'decline'`` and every continuation's ``!= 'decline'``), so a single
    true/false flag per producer predicted the impossible "all of them hold".
    This carries what `runner.py::_stub_dispatch_node` itself uses -- the
    node's output schema and the one condition a forced label steers
    (`primary_edge_condition`) -- so the simulator evaluates every condition
    against the very value the stubbed run will record.

    ``synthesized_when_unforced`` is ``False`` for an agent that runs its
    scripted mock when left unforced: that value is the mock's, which nothing
    here can derive, so such a producer falls back to the flag model.
    """

    schema: Mapping[str, OutputField]
    primary: WhenExpression | None
    synthesized_when_unforced: bool

    def values(self, forced_label: str | None) -> dict[str, object] | None:
        """The synthesized output for this path, or ``None`` when it is not derivable."""
        if forced_label is None and not self.synthesized_when_unforced:
            return None
        synthesized = {key: synthesize_stub_value(spec, key) for key, spec in self.schema.items()}
        if forced_label is not None and self.primary is not None:
            apply_forced_when_value(self.primary, forced_label, synthesized, self.schema)
        return synthesized


def stub_condition_producers(
    config: PipelineConfig, workspace_root: Path, mock_run_node_ids: set[str]
) -> dict[str, StubConditionProducer]:
    """Model every edge-condition producer whose stubbed value is synthesized.

    Mirrors `runner.py::_stub_dispatch_node`'s branches: a typed, unrouted
    script always synthesizes (a forced label steers the primary condition);
    a typed agent synthesizes when forced, and when unforced unless it is a
    non-interactive node in ``mock_run_node_ids``. A retry-declaring producer
    is left to `_condition_holds_via_retry`, whose steering reads `retry.when`
    instead; a routed or untyped producer has no schema to synthesize from.
    """
    node_map = {node.id: node for node in config.nodes}
    producers: dict[str, StubConditionProducer] = {}
    for producer_id in _conditional_edge_producer_ids(config):
        node = node_map.get(producer_id)
        if node is None or node.retry is not None:
            continue
        if node.type == NodeType.SCRIPT:
            if node.outputs_config is not None:
                continue
            synthesized_when_unforced = True
        elif node.type == NodeType.AGENT:
            synthesized_when_unforced = node.interactive or node.id not in mock_run_node_ids
        else:
            continue
        schema = _stub_resolve_output_schema(node, workspace_root)
        if not schema:
            continue
        producers[producer_id] = StubConditionProducer(
            schema=schema,
            primary=primary_edge_condition(config, producer_id),
            synthesized_when_unforced=synthesized_when_unforced,
        )
    return producers


def _conditions_hold_concretely(
    conditions: list[WhenExpression],
    producer: StubConditionProducer | None,
    forced_label: str | None,
) -> bool | None:
    """Evaluate ``conditions`` against the producer's synthesized value, or ``None``."""
    if producer is None:
        return None
    values = producer.values(forced_label)
    if values is None or any(
        key not in values for condition in conditions for _node_id, key in condition.node_refs
    ):
        return None
    try:
        return all(
            evaluate_node_when_expression(condition, lambda _node_id, key: values[key])
            for condition in conditions
        )
    except TypeError:
        return None


def simulate_terminals(
    config: PipelineConfig,
    skipped: set[str],
    forced: dict[str, str],
    continue_skipped: set[str] | None = None,
    condition_producers: Mapping[str, StubConditionProducer] | None = None,
) -> tuple[str, ...]:
    """Statically derive the terminal node(s) one forced-decision trace reaches.

    ``forced`` names the ONE decision node this trace forces (or is empty for
    the trivial no-branch-point trace); every other routing node fires its
    structural default. Mirrors `engine.py::_resolve_run_result`'s own
    result-node derivation (``result:``-marked nodes, else untraversed
    sinks) so the terminal this module predicts is the same notion the real
    engine's run result uses.

    ``skipped`` is the *prune* set (REQ-PIPELINE-086): these nodes are
    skipped along with their transitive descendants, so a reference to one
    of them never resolves and their consumers stay unreached, exactly like
    today's behaviour. ``continue_skipped`` is the disjoint *continue* set:
    a node whose falsy `when` gate declares `when_false: continue` is itself
    skipped (never dispatched, contributes no output), but the engine still
    runs every one of its consumers with the reference resolving empty --
    mirroring `engine.py`'s own dispatch loop. Such a node is therefore
    treated here as vacuously satisfying any reference to it (so its
    consumers are never blocked on its account) while remaining ineligible
    to be a terminal itself, since it never actually ran.
    """
    continue_skipped = continue_skipped or set()
    known_producers = condition_producers or {}
    node_map: dict[str, PipelineNode] = {n.id: n for n in config.nodes}
    conditional_producer_ids = _conditional_edge_producer_ids(config)
    root_fanout_ids, fanout_owned_ids = _region_owned_ids(config)
    # A fan-out region's per-branch interior nodes run once per branch under a
    # branch-qualified storage key, not the run's single top-level completion
    # ledger a real run's terminal-node derivation reads (`_resolve_run_result`
    # only ever sees the sequential/top-level dispatch loop's completions) --
    # so an interior node can never itself BE the pipeline's terminal, even
    # though it must count as "completed" for anything past the region
    # (the merge, or a merge-less fan-out's own downstream) to activate.
    terminal_ineligible: set[str] = set(continue_skipped)
    for region in config.fan_out_regions.values():
        terminal_ineligible.update(region.interior_ids)
    # A `when_false: continue` node never itself runs, but the engine still
    # activates every one of its consumers with the reference resolving
    # empty -- so it is seeded into `completed` up front (vacuously
    # satisfying any ref to it via `_ref_satisfied`) rather than visited by
    # the topological walk below, which `continue`s past it like the prune
    # set. `terminal_ineligible` above keeps it from being mistaken for a
    # real terminal.
    completed: set[str] = set(continue_skipped)
    fired_channel: dict[str, str] = {}
    typed_keys: dict[str, frozenset[str]] = {
        n.id: frozenset(n.output_schema) | frozenset(n.stdout_output_keys)
        for n in config.nodes
        if n.outputs_config is not None and (n.output_schema or n.stdout_output_keys)
    }
    # Separate from `fired_channel`: a conditional edge's producer's
    # true/false outcome, keyed by producer id. Kept apart from
    # `fired_channel` because that map's value is compared against an
    # ordinary ref's requested output KEY (`_ref_satisfied`) -- reusing it
    # for "true"/"false" would corrupt an unconditioned sibling consumer's
    # own ref to the very same producer's real output key.
    condition_state: dict[str, str] = {}
    # Nodes established as being on a path this trace did not take: a node
    # wired to a routing node's channel that fired elsewhere, and anything
    # transitively behind one. Iteration is topological, so a node's producers
    # are classified before the node itself and exclusion propagates in a
    # single pass. Distinct from "uncompleted": an ordinary producer that has
    # not completed still blocks its consumer.
    untaken: set[str] = set()

    for node in topological_order(config):
        if node.id in skipped or node.id in continue_skipped or node.id in fanout_owned_ids:
            continue
        if node.type == NodeType.MERGE and node.merge_inputs:
            merge_refs = [
                (ref.upstream_node, ref.output_channel)
                for ref in node.merge_inputs
                if ref.is_upstream
            ]
            satisfied = [
                _ref_satisfied(pid, key, completed, fired_channel, typed_keys)
                for pid, key in merge_refs
            ]
            ok = any(satisfied)
            refs = merge_refs
            on_untaken_path = [pid in untaken for pid, _key in merge_refs]
        else:
            raw_refs = list(
                dict.fromkeys(
                    _extract_node_refs(node.input_map, node.additional_context, node.prompt)
                )
            )
            # An AGENT_ROUTER producer's refs are grouped and OR'd within that single
            # producer (the fired channel need only match ONE of the channels
            # this node reads from it) before being ANDed against every other
            # wired producer -- mirrors engine.py's own
            # `_suppress_untaken_branches` via the shared
            # `_group_agent_router_refs_by_producer` helper, so the simulator can
            # never independently drift from the real engine on this rule
            # again (bug-009, bug-012). A ref to a non-AGENT_ROUTER producer (an
            # ordinary producer, or a SCRIPT routing channel -- the engine
            # does not suppress untaken arms for those) keeps the original
            # per-ref check.
            agent_router_groups = _group_agent_router_refs_by_producer(raw_refs, node_map)
            plain_refs = [(pid, key) for pid, key in raw_refs if pid not in agent_router_groups]
            # A ref to a producer this node also declares a deterministic edge
            # condition over (REQ-EXTENSION-026) is unsatisfied when that
            # condition's simulated outcome is "false" -- mirrors
            # `engine.py::_activate_consumers`'s own `_condition_ok`, which
            # suppresses the whole consumer for that producer regardless of
            # which input_map key the condition names (see
            # `_conditional_edge_producer_ids`'s docstring). A producer that
            # ALSO carries a `retry:` block over the SAME key one of these
            # conditions reads (e.g. `call_review` feeding both `call_test`'s
            # `== 0` and `lifecycle_retry_exhausted`'s `!= 0`, both over
            # `findings_open`) cannot be modelled by one shared true/false
            # flag -- the two conditions are complementary, not independent,
            # so `_condition_holds_via_retry` derives THIS specific
            # condition's own truth from the forced retry label instead.
            conditioned_producer_ids = {
                condition.node_id for condition in node.input_conditions.values()
            }

            def _plain_ref_condition_suppressed(pid: str) -> bool:
                if pid not in conditioned_producer_ids:
                    return False
                conditions = [c for c in node.input_conditions.values() if c.node_id == pid]
                producer = node_map.get(pid)
                if conditions and producer is not None:
                    via_retry = _condition_holds_via_retry(conditions[0], producer, forced.get(pid))
                    if via_retry is not None:
                        return not via_retry
                # Every condition this consumer declares over `pid` must hold
                # (`engine.py::_condition_ok`), judged against the one value the
                # stubbed run will synthesize for it.
                concretely = _conditions_hold_concretely(
                    conditions, known_producers.get(pid), forced.get(pid)
                )
                if concretely is not None:
                    return not concretely
                return condition_state.get(pid) == "false"

            plain_satisfied = [
                _ref_satisfied(pid, key, completed, fired_channel, typed_keys)
                and not _plain_ref_condition_suppressed(pid)
                for pid, key in plain_refs
            ]
            group_producer_ids = list(agent_router_groups.keys())
            group_satisfied = [
                producer_id in completed
                and fired_channel.get(producer_id) in agent_router_groups[producer_id]
                for producer_id in group_producer_ids
            ]
            # `refs` collapses each AGENT_ROUTER group to a single (producer_id, None)
            # unit so the shared "not ok" handling below -- common to both this
            # branch and the MERGE one above -- can keep treating `refs` as a
            # flat list of (producer_id, channel-or-None) pairs zipped
            # one-for-one against `satisfied`.
            refs = plain_refs + [(producer_id, None) for producer_id in group_producer_ids]
            satisfied = plain_satisfied + group_satisfied
            # A reference to a producer established as being on an untaken path
            # can never arrive, and the engine does not wait on it, so it must
            # not block a consumer whose other inputs are satisfied -- a
            # converge join's downstream deliberately reads every arm so it can
            # take whichever one ran. Deliberately narrower than "any producer
            # this trace passed without completing", which every uncompleted
            # producer satisfies under topological iteration and which would
            # therefore reduce the gate to a plain `any(satisfied)`: a producer
            # that is `when:`-skipped, or blocked further upstream for an
            # unrelated reason, still blocks its consumer the way an AND join
            # requires.
            on_untaken_path = [pid in untaken for pid, _key in refs]
            # An edge condition over a producer on the untaken path is decided
            # against its empty value, mirroring `engine.py::run_pipeline`'s
            # suppression step: a false condition suppresses the consumer even
            # when another live producer would otherwise activate it.
            condition_on_untaken_false = _consumer_suppressed_by_edges(node, untaken)
            ok = not condition_on_untaken_false and (
                not refs
                or (
                    any(satisfied)
                    and all(
                        is_satisfied or is_untaken
                        for is_satisfied, is_untaken in zip(satisfied, on_untaken_path)
                    )
                )
            )
            if condition_on_untaken_false:
                untaken.add(node.id)
        if not ok:
            # What puts a node ON an untaken path, so its own consumers may
            # treat it as vacuous above: a reference to a completed routing
            # node that fired a different channel (that IS the branch mechanism
            # -- such a reference blocks, it is never vacuous), or a reference
            # to a producer already established as untaken. A node blocked only
            # by an ordinary uncompleted producer is merely waiting, not
            # excluded, and stays out of the set.
            #
            # A converge MERGE is classified here too, not only the plain nodes.
            # It used to sit inside the `else` above, so a MERGE was never
            # marked untaken -- while the engine's own
            # `_unreachable_after_suppression` kills a join every one of whose
            # arms was suppressed and lets its consumer run with the join
            # reference resolving empty. The simulator predicted the consumer
            # blocked; the engine completed it. The engine is the side that is
            # right (a join with no live arm IS on the untaken path, and its
            # consumer deliberately reads every arm), so the marking is hoisted
            # out to cover both shapes.
            branch_excluded = any(
                pid in completed and not is_satisfied
                for (pid, _key), is_satisfied in zip(refs, satisfied)
            )
            if branch_excluded or any(on_untaken_path):
                untaken.add(node.id)
            if node.id in root_fanout_ids:
                region = config.fan_out_regions[node.id]
                _settle_suppressed_region_merge(region, node.id, node_map, completed, fired_channel)
                # A fan-out on an untaken path takes its whole region with it:
                # the engine suppresses the interior and the merge, and a
                # consumer that also reads a live producer still runs with the
                # merge reference resolving empty -- the same vacuous treatment
                # any other untaken producer gets. A merely blocked fan-out
                # (waiting, not excluded) leaves its region unclassified.
                if node.id in untaken and region.merge_id and region.merge_id not in completed:
                    untaken.update(region.interior_ids)
                    untaken.add(region.merge_id)
            continue
        completed.add(node.id)
        if _is_routing_node(node):
            fired_channel[node.id] = forced.get(node.id, _default_choice(node, config))
        if _ending_applies(node, fired_channel.get(node.id)):
            # REQ-PIPELINE-126 AC-004: a node that ends the run stops the walk -- the engine
            # schedules nothing after it, so the ending node is the trace's terminal. (A gate's
            # `non_interactive` ending applies to a non-interactive run only; the stubbed run is
            # interactive.)
            break
        if node.id in conditional_producer_ids:
            # Documented default: the condition HOLDS when this producer's
            # decision is left unforced (see `_conditional_edge_producer_ids`
            # and the module's decision-coverage default convention) -- an
            # unforced conditional producer never suppresses a path that
            # isn't specifically exercising its false outcome.
            condition_state[node.id] = forced.get(node.id, "true")
        if node.id in root_fanout_ids:
            region = config.fan_out_regions[node.id]
            completed.update(region.interior_ids)
            if region.merge_id:
                completed.add(region.merge_id)

    return terminal_from_completed(config, completed, terminal_ineligible)


def _settle_suppressed_region_merge(
    region,
    fanout_id: str,
    node_map: dict[str, PipelineNode],
    completed: set[str],
    fired_channel: dict[str, str],
) -> None:
    """Decide a fan-out region's merge when its trigger never fired.

    The merge is fan-out-owned, so the main walk never visits it; normally it
    completes with the region. When the trigger itself is suppressed (a false
    edge condition over an empty collection), the engine still runs a merge that
    reads a completed producer outside the region -- its other live producer --
    and the run continues past the region. A merge with no such edge is left
    unclassified, exactly as before: the engine does not run it or anything
    that waits on it.
    """
    merge = node_map.get(region.merge_id) if region.merge_id else None
    if merge is None:
        return
    outside_refs = [
        (pid, key)
        for pid, key in dict.fromkeys(_extract_node_refs(merge.input_map))
        if pid != fanout_id and pid not in region.interior_ids
    ]
    if outside_refs and all(
        _ref_satisfied(pid, key, completed, fired_channel) for pid, key in outside_refs
    ):
        completed.add(merge.id)


def terminal_from_completed(
    config: PipelineConfig,
    completed: set[str],
    terminal_ineligible: set[str] | None = None,
) -> tuple[str, ...]:
    """Derive the terminal node(s) from a set of completed node ids.

    Shared by the static simulator above (its own simulated ``completed``
    set) and the live stub-run driver (`stub_run.py`, the ACTUAL completed
    set a real stubbed run of one path left behind) -- both need the exact
    same "which node is the terminal" notion, mirroring
    `engine.py::_resolve_run_result`: a ``result:``-marked completed node
    wins; otherwise every completed node with no completed downstream
    consumer (excluding ``start``/``watch``, which are structural).

    ``terminal_ineligible`` excludes fan-out region interior node ids (see
    `simulate_terminals`'s docstring) from candidacy; the live driver has no
    such notion (a real completed set never contains a bare interior node id
    under its unqualified short id) and omits it.
    """
    node_map = {n.id: n for n in config.nodes}
    ineligible = terminal_ineligible or set()

    explicit_terminals = {
        n for n in completed if n in node_map and node_map[n].result and n not in ineligible
    }
    if explicit_terminals:
        return tuple(sorted(explicit_terminals))

    edge_taken_producers: set[str] = set()
    for node in config.nodes:
        if node.id not in completed:
            continue
        if node.type == NodeType.MERGE and node.merge_inputs:
            for ref in node.merge_inputs:
                if ref.is_upstream and ref.upstream_node in completed:
                    edge_taken_producers.add(ref.upstream_node)
            continue
        for pid, _key in _extract_node_refs(node.input_map, node.additional_context, node.prompt):
            if pid in completed:
                edge_taken_producers.add(pid)

    sinks = {
        n
        for n in completed
        if n not in edge_taken_producers
        and n not in ineligible
        and n in node_map
        and node_map[n].type not in (NodeType.START, NodeType.WATCH)
    }
    return tuple(sorted(sinks))


def enumerate_paths(
    workspace_root: Path, pipeline_path: Path, binding_profile: str | None = None
) -> PathEnumerationResult:
    """Derive the full REQ-PIPELINE-071 path set for one pipeline.

    Performs full startup validation (needed for `fan_out_regions` and
    `when` evaluation) but no execution whatsoever.
    """
    config = validate_pipeline_startup(
        workspace_root, pipeline_path, binding_profile=binding_profile
    )
    project_config = load_project_config(workspace_root)
    skipped, continue_skipped = _when_gate_skip_sets(config, project_config)
    config = _bind_config_clauses(config, _merged_when_config(config, project_config))
    fanout_overrides, non_derivable = _fan_out_sizing(config)
    decision_points = _decision_points(config)
    mock_run_node_ids = set(
        mock_bound_skills(workspace_root, pipeline_path, config.id, config.pack)
    )
    condition_producers = stub_condition_producers(config, workspace_root, mock_run_node_ids)

    if not decision_points:
        terminals = simulate_terminals(config, skipped, {}, continue_skipped, condition_producers)
        return PathEnumerationResult(
            paths=(PathSpec("default", "", "", terminals),),
            fanout_overrides=fanout_overrides,
            non_derivable_fanouts=non_derivable,
        )

    paths: list[PathSpec] = []
    for node, values in decision_points:
        for value in values:
            terminals = simulate_terminals(
                config, skipped, {node.id: value}, continue_skipped, condition_producers
            )
            paths.append(
                PathSpec(
                    path_id=f"{node.id}={value}",
                    forced_node_id=node.id,
                    forced_value=value,
                    expected_terminals=terminals,
                )
            )
    return PathEnumerationResult(
        paths=tuple(paths),
        fanout_overrides=fanout_overrides,
        non_derivable_fanouts=non_derivable,
    )
