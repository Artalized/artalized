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

from dataclasses import dataclass, field
from enum import Enum
from typing import TYPE_CHECKING

from .exercises import ExerciseSet
from .node_capabilities import NodeCapabilities
from .output_schema import DecisionForm, OutputField
from .repository_types import OwnerLink, RepositoryAccess
from .when_expr import WhenExpression

if TYPE_CHECKING:
    from .config_sources import ConfigSources, ResolvedSetting


class NodeType(str, Enum):
    SCRIPT = "script"
    AGENT = "agent"
    AGENT_ROUTER = "agent_router"
    START = "start"
    WATCH = "watch"
    PIPELINE = "pipeline"
    FAN_OUT = "fan-out"
    MERGE = "merge"
    REVIEW = "review"


# Node types that invoke an AI tool, and so can continue or fork a session
# and declare the built-in tools that invocation may use.
AI_INVOKING_NODE_TYPES = (NodeType.AGENT, NodeType.AGENT_ROUTER)
# The same types as a refusal message names them.
AI_INVOKING_NODE_TYPE_NAMES = ", ".join(node_type.value for node_type in AI_INVOKING_NODE_TYPES)


class PipelineInputType(str, Enum):
    """Declared type for a pipeline-level ``inputs:`` entry (REQ-PIPELINE-035 AC-001).

    Covers the v1 set: ``text``, ``choice``, ``number``, ``boolean``. Richer
    types (regex constraints, script-sourced choices) are deferred to a future
    requirement.
    """

    TEXT = "text"
    CHOICE = "choice"
    NUMBER = "number"
    BOOLEAN = "boolean"
    # A free-text branch name. Validated like ``text`` (any string); the UI
    # renders a type-to-filter picker populated from the workspace's local
    # branches (``branches.list``).
    BRANCH = "branch"
    # A session id handed down from a calling pipeline's ``base_session``
    # (REQ-PIPELINE-079 AC-001). Never externally triggerable — always paired
    # with ``source: caller``.
    SESSION = "session"


class PipelineInputSource(str, Enum):
    """Who supplies the value for a pipeline-level ``inputs:`` entry (REQ-PIPELINE-035 AC-001).

    ``external`` — the triggering caller passes the value at trigger time.
    ``hitl`` — a human provides the value during the run via an interactive node.
    ``caller`` — the calling pipeline's ``pipeline`` node hands it down via
    ``base_session`` (REQ-PIPELINE-079 AC-001); only valid paired with
    ``type: session``.
    """

    EXTERNAL = "external"
    HITL = "hitl"
    CALLER = "caller"


class ContextMode(str, Enum):
    FRESH = "fresh"
    SHARED = "shared"
    # Starts from a copy of the base session's conversation (``--resume
    # <id> --fork-session``) and leaves the base untouched, so any number of
    # nodes -- including concurrent fan-out branches -- can build on one
    # prepared session without racing to extend it.
    FORK = "fork"


class OutputDelivery(str, Enum):
    """How an ``agent`` node returns its declared outputs (REQ-PIPELINE-116).

    ``WRITE_OUTPUT`` records each key through the ``write_output`` MCP tool
    during the invocation. ``FINAL_MESSAGE`` takes them from one fenced
    ``json`` block ending the node's final message, which removes the tool
    turn (and the turn that reads its result) at the cost of having no
    per-key write feedback inside the session.
    """

    WRITE_OUTPUT = "write_output"
    FINAL_MESSAGE = "final_message"


class CacheTtl(str, Enum):
    """Explicit prompt-cache retention window for an AI-invoking node.

    Mirrors the two TTL buckets the Claude Code CLI accepts via
    ``CLAUDE_CODE_PROMPT_CACHE_TTL``/``CLAUDE_CODE_SUBAGENT_PROMPT_CACHE_TTL``
    (REQ-PIPELINE-088): the default short-lived bucket (``5m``) and the
    longer, pricier-to-write bucket (``1h``) worth paying for when gaps
    between chained nodes outlast the short bucket. ``None`` on a node means
    "no explicit choice" -- the pipeline-level value applies, else the
    engine-wide default (REQ-EXTENSION-049, built-in ``5m``).
    """

    FIVE_MINUTES = "5m"
    ONE_HOUR = "1h"


class AgentEnvironment(str, Enum):
    """What a pipeline's AI-tool invocations may load beyond what the pipeline declares."""

    # The AI tool's own discovery applies: workspace and user instruction
    # files, settings, plugins and MCP servers all load.
    AMBIENT = "ambient"
    # Nothing ambient loads: a node's context is the engine's own tools plus
    # exactly what the pipeline declares.
    ISOLATED = "isolated"


class ScriptInterpreter(str, Enum):
    """Accepted values of a ``script`` node's ``interpreter:`` field (REQ-PIPELINE-139).

    ``platform`` runs the script file under the interpreter that runs the engine.
    """

    PLATFORM = "platform"


class SideEffects(str, Enum):
    """What replaying a node's recorded execution may touch (REQ-PIPELINE-108).

    The declaration selects the replay environment. A node that omits it
    resolves to ``EXTERNAL``, the safe default: a replay never repeats an
    external action live unless the author says the node is safe to repeat.
    """

    # Replays in place against a scratch copy; nothing outside the node's own
    # cwd changes.
    NONE = "none"
    # Replays in a throwaway git worktree at the recorded commit.
    WORKSPACE = "workspace"
    # Never replays live; uses recorded responses or the mock profile.
    EXTERNAL = "external"


# Implicit output channel name for non-agent_router nodes. Consumers reference it as
# ``<node>.output``. agent_router nodes have one channel per branch key instead.
DEFAULT_OUTPUT_CHANNEL = "output"


@dataclass(frozen=True)
class OutputContract:
    """A node's declared output contract (REQ-PIPELINE-051 AC-001).

    Declares whether a node hands a payload downstream via
    ``${nodes.<id>.output}`` (``in_band``), whether it only mutates the
    workspace on disk (``out_of_band_paths``), or both. Defaults to
    ``in_band=True`` with no declared paths so every pre-existing pipeline
    (none of which declares ``produces:``) keeps behaving exactly as before —
    the default matches the implicit contract every node already had.

    ``out_of_band_paths`` is the resolved Open Question #2 answer for
    REQ-PIPELINE-051: an explicit list of paths the producer declares (not a
    computed workspace diff), so a downstream ``review`` node can render a
    real view of the affected files without the engine snapshotting the
    workspace.
    """

    in_band: bool = True
    out_of_band_paths: tuple[str, ...] = ()
    decision_form: DecisionForm | None = None


@dataclass
class PipelineNodeConfig:
    """Configuration for a nested pipeline node (REQ-PIPELINE-010 / REQ-PIPELINE-030).

    ``name`` identifies the nested pipeline by reference, resolved through the
    shared pack-layer pipeline-reference resolver (``pack_resolution.py``).
    Two forms are accepted: a bare reference (``<id>``), searched first
    across the workspace's own ``.artalized/pipelines/`` and
    ``.artalized/extended/pipelines/`` namespaces, then across every pack's
    own ``pipelines/`` in pack-name order (first match wins, ambiguous only
    when more than one pack ships the same id); and a pack-qualified
    reference (``<pack>:<id>``), which resolves ``<id>.yaml`` under that
    pack's own ``pipelines/`` only, with no fallback.

    ``inputs`` carries the call-site parameter bindings the parent supplies to
    the subpipeline (REQ-PIPELINE-030 AC-001/AC-001a). Each value is either a
    ``${...}`` expression resolved in the **parent's** scope or a scalar
    literal (the pre-REQ-PIPELINE-030 form, retained as a valid subset).

    ``defaults`` carries the longhand optional form
    ``<name>: {default: <scalar>}`` (AC-001b): the call site binds no parent
    value, and the engine seeds the declared scalar into the subpipeline's
    ``${pipeline.<name>}`` scope. Kept separate from ``inputs`` because these
    entries are never resolved against the parent scope.
    """

    name: str
    inputs: dict[str, str] = field(default_factory=dict)
    defaults: dict[str, str] = field(default_factory=dict)

    @property
    def bound_names(self) -> set[str]:
        """Every parameter name the call site supplies a value for."""
        return set(self.inputs) | set(self.defaults)


@dataclass
class ScheduleConfig:
    """Cron-based schedule for automatic pipeline triggering.

    Declared per-pipeline in the YAML config. When a registered pipeline has
    a schedule config, the Artalized server triggers the pipeline automatically
    at the specified times.
    """

    cron: str


@dataclass
class WatchdogConfig:
    """Agent Watchdog: run-level autonomous recovery for unhandled node failures.

    Declared per-pipeline via the pipeline-level ``watchdog:`` block (analogous
    to :class:`ScheduleConfig`, not a positional DAG node). When ``enabled``,
    the engine invokes the bound recovery ``skill`` through the existing agent
    execution path whenever a node reaches a terminal failed state from an
    unhandled runtime failure, after its own retry budget is exhausted
    (REQ-PIPELINE-060).

    This is a distinct mechanism from the unrelated ``watch:``-node condition
    monitor, which the codebase already calls the "server watchdog"
    elsewhere (``pipeline/artalized_pipeline/engine.py``,
    ``pipeline/artalized_pipeline/runner.py``). Do not conflate the two: this
    dataclass and its callers always spell out "Agent Watchdog" in prose.

    ``max_attempts`` and ``max_budget`` (REQ-PIPELINE-063) bound recovery cost
    for API-metered deployments while leaving the REQ-PIPELINE-060 baseline
    unchanged by default:

    - ``max_attempts``: the number of recovery cycles attempted for one failed
      node before the run is allowed to fail terminally. Defaults to ``1``,
      preserving the original fixed single-recovery-cycle behavior.
    - ``max_budget``: a per-run ceiling on tokens consumed across every
      recovery attempt in the run (not per-node), measured on a best-effort
      basis from whatever token-usage signal the recovery invocation exposes
      (REQ-PIPELINE-063 Open Questions: no such signal exists in the codebase
      today, so consumption is recorded as unmeasured and the cap is a no-op
      until one does -- an absent cost signal never trips the cap). ``None``
      (the default) means unlimited, matching subscription-based usage where
      individual API calls carry no direct cost. An operator on an
      API-metered platform sets this explicitly (e.g. ``5000``) alongside
      ``max_attempts`` to bound spend.

    Both fields are validated at pipeline startup by
    ``engine._validate_watchdog_config`` (a malformed value is a startup
    configuration error, never a runtime failure) rather than coerced here,
    so a bad YAML value (wrong type, non-positive number) survives parsing
    unchanged and is reported with the pipeline's other startup errors.

    The recovery is bound to exactly one of two things (REQ-EXTENSION-084):

    - ``skill``: an agent skill the engine invokes as a synthetic agent node
      (REQ-PIPELINE-060), unchanged.
    - ``pipeline``: a ``<pack>:<id>`` pipeline reference the engine starts as a
      nested run in the same recovery cycle, passing it the failed node's
      evidence as typed inputs (``watchdog_repair.REPAIR_INPUT_NAMES``). A
      pipeline binding recovers a node only through the engine's patched
      re-run (REQ-PIPELINE-097), never through a candidate output.

    ``engine._validate_watchdog_config`` rejects a block that names both or
    neither.

    ``integration`` (REQ-PIPELINE-123) optionally names a ``<pack>:<id>`` pipeline
    the server starts, as a run of its own, for each repair finding a pipeline
    binding proved. It is valid only beside ``pipeline`` and the named pipeline
    must declare a ``finding_path`` input; the engine records the finding on the
    recovered node run and never starts the run itself.
    """

    skill: str = ""
    enabled: bool = True
    max_attempts: int = 1
    max_budget: int | None = None
    pipeline: str = ""
    integration: str = ""
    # Set by startup validation when it switches a declared watchdog off
    # (REQ-CLI-035): "pack_absent" for a repair pack the workspace does not carry.
    # Never read from the YAML.
    inactive_reason: str = field(default="", compare=False, repr=False)


@dataclass(frozen=True)
class StateProbeConfig:
    """The pipeline-level ``state_probe:`` block (REQ-PIPELINE-136 AC-004).

    A state probe is a script, never an agent, that reports where the work of a
    run's inputs stands (see ``state_probe_result``). Exactly one of ``script``
    and ``command`` is required, each with the meaning and resolution it has on a
    ``script`` node; ``capabilities`` is the same request a script node declares.
    ``engine._validate_state_probe_config`` is the authority on the pair; the
    block declares no timeout key, the probe takes the default of a script node.
    """

    script: str | None = None
    command: str | None = None
    capabilities: NodeCapabilities | None = None


@dataclass(frozen=True)
class DeliveryVerdictConfig:
    """The node-level ``delivery_verdict:`` declaration (REQ-PIPELINE-112).

    Names two of the declaring node's own declared outputs: ``output`` is an
    ``enum`` of ``pass`` / ``fail`` that decides whether the run delivered, and
    ``reason`` is a ``string`` carrying why. A run whose declared deciding node
    reports ``fail`` ends ``incomplete`` -- distinct from ``completed`` and from
    ``failed`` with an error -- recorded as "<node>: <reason>".

    A pipeline declares at most one deciding node. Validated at pipeline
    startup by ``engine._validate_delivery_verdict``.
    """

    output: str
    reason: str


#: Statuses a node may end the run with (REQ-PIPELINE-126 AC-004).
VALID_RUN_END_STATUSES: frozenset[str] = frozenset({"completed", "halted", "failed"})


#: The typed outputs a ``pipeline`` node declaring ``capture_ending`` gains, as
#: ``name -> output type`` (REQ-PIPELINE-135 AC-001).
CAPTURED_ENDING_OUTPUT_TYPES: dict[str, str] = {
    "ended": "boolean",
    "end_status": "string",
    "end_message": "string",
}


@dataclass(frozen=True)
class RunEndCondition:
    """The ``ends_run.when:`` condition over the declaring node's own outcome (REQ-PIPELINE-127 AC-001).

    Exactly one form is set: ``channel`` -- the routing channel the node's exit
    signal selected -- or ``output`` with ``equals`` -- a typed output of the node
    holding that value. Only the node's own outcome is read, never another node's
    value, so the condition is decided the moment the node completes.
    """

    channel: str | None = None
    output: str | None = None
    equals: object = None


@dataclass(frozen=True)
class RunEndConfig:
    """The node-level ``ends_run:`` declaration (REQ-PIPELINE-126 AC-004).

    When the node completes, the run ends with ``status`` -- ``completed``,
    ``halted`` (a deliberate stop that delivers nothing, recorded as the terminal
    ``incomplete`` run status) or ``failed`` -- and ``message``. No node that is
    not yet reached runs. ``message`` may carry ``${...}`` expressions, resolved
    when the node completes.

    ``when`` (REQ-PIPELINE-127 AC-001) limits the ending to one of the node's own
    outcomes; when it does not hold the node routes along its edges as if no ending
    were declared. ``None`` ends the run whatever the outcome.
    """

    status: str
    message: str
    when: RunEndCondition | None = None


@dataclass(frozen=True)
class NonInteractiveOutcome:
    """The node-level ``non_interactive:`` declaration of a gate (REQ-PIPELINE-126 AC-003).

    A gate asks a human. When the run is non-interactive the gate takes this
    outcome instead, with no prompt: either it ``continues`` with the declared
    ``outputs`` as its own output values (the node does not run), or it
    ``ends_run`` with a status and message. Exactly one of the two is set.
    """

    outputs: dict[str, object] = field(default_factory=dict)
    ends_run: RunEndConfig | None = None


@dataclass(frozen=True)
class RetryBudget:
    """A retry budget read from a declared setting: ``{setting: <id>, offset: <int>}`` (REQ-PIPELINE-145).

    The budget is the run's value of the integer setting ``setting`` plus ``offset``, so a
    loop bound that follows a project setting (``orchestrator.max_iterations``) needs no
    regeneration when the setting changes. It resolves once, at run start, from the run's
    resolved settings.
    """

    setting: str
    offset: int = 0


@dataclass
class RetryConfig:
    """Bounded retry declared on the deciding node (REQ-EXTENSION-026).

    Declared via the node-level ``retry:`` block: ``{max_attempts, from,
    when}``. ``from_node`` names the re-entry node -- the head of the region
    re-executed when ``when`` evaluates truthy against the declaring node's
    own typed outputs after an attempt. ``max_attempts`` bounds the number of
    additional attempts (``0`` is legal and means the region runs once with
    no retry, per AC-006). It is a whole number, or a :class:`RetryBudget`
    (REQ-PIPELINE-145): then ``budget`` holds it and ``max_attempts`` is
    ``None`` until the engine binds the run's value at run start.

    Unlike :class:`WatchdogConfig` (a pipeline-level, single-block recovery
    mechanism for unhandled failures), ``RetryConfig`` is per-node and
    declares an ordinary, expected control-flow loop back to an ancestor
    node -- not a failure-recovery escape hatch.

    Validated at pipeline startup by ``engine._validate_retry_config``: a
    malformed value (non-int/negative ``max_attempts``, an unknown or
    non-ancestor ``from_node``, or a ``when`` referencing something other
    than the declaring node's own declared outputs) is a startup
    configuration error, never a runtime failure.
    """

    max_attempts: int | None
    from_node: str
    when: WhenExpression
    budget: RetryBudget | None = None


@dataclass
class InputRef:
    """Upstream graph edge for a ``merge`` node's ``converge`` list entry.

    Used by ``PipelineNode.merge_inputs`` to carry the ``<node>.<channel>``
    edge declared in a ``converge`` list.  All other node types express their
    upstream dependencies via ``${nodes.<id>.<key>}`` expressions in
    ``PipelineNode.input_map`` (REQ-PIPELINE-028).

    - ``upstream_node`` set, ``output_channel`` set: reference to an upstream
      node's output channel.
    - All fields ``None``: no graph edge (entry not yet resolved).
    """

    upstream_node: str | None = None
    output_channel: str | None = None

    @property
    def is_absent(self) -> bool:
        return self.upstream_node is None and self.output_channel is None

    @property
    def is_upstream(self) -> bool:
        return self.upstream_node is not None


VALID_WATCH_CONDITION_TYPES: frozenset[str] = frozenset(
    {
        "git.commit",
        "git.pr_review",
        "git.pr_opened",
        "fs.change",
        "schedule",
    }
)


@dataclass
class StartNodeConfig:
    run_lane: str
    max_concurrent_runs: int = 1
    on_cap_reached: str = "queue"
    # REQ-PIPELINE-140: template over the run's inputs; the lane cap counts per resolved value.
    concurrency_key: str | None = None


@dataclass
class WatchCondition:
    """Condition declaration for a watch node.

    ``type`` is one of the five supported condition types defined in
    ``VALID_WATCH_CONDITION_TYPES``. Type-specific fields are optional and
    only applicable for the listed type:
    - ``events``: ``git.pr_review`` — list of review events to monitor (default: ``["approved"]``)
    - ``path``: ``fs.change`` — glob pattern (e.g. ``"src/**/*.py"``)
    - ``cron``: ``schedule`` — cron expression (e.g. ``"0 9 * * 1-5"``)
    """

    type: str
    events: list[str] | None = None
    path: str | None = None
    cron: str | None = None


VALID_FAN_OUT_POLICIES: frozenset[str] = frozenset({"fail_fast", "partial_success"})

VALID_FAN_OUT_CONCURRENCY: frozenset[str] = frozenset({"parallel", "sequential"})


@dataclass(frozen=True)
class AggregatedOutputRef:
    """One entry in a fan-out node's ``outputs:`` aggregation block (REQ-PIPELINE-031 AC-001).

    Parsed from an ``aggregated_name: "${nodes.<inner_id>.<output_key>}[]"``
    expression declared on a ``fan-out`` node. The trailing ``[]`` suffix marks
    the value as "collect across all branches into a list, preserving branch
    order" — the only aggregation mode in v1 (open-question decision: object-by-key
    and reduce-to-scalar are deferred until a concrete demand surfaces).

    - ``inner_node_id``: short ID of the inner node (inside the fan-out region)
      whose output is collected.
    - ``output_key``: the inner node's output key to collect (``output`` for the
      implicit single channel, or a typed output key from REQ-PIPELINE-032).
    """

    inner_node_id: str
    output_key: str


@dataclass
class FanOutConfig:
    """Configuration for a ``fan-out`` node.

    Static fan-out (REQ-PIPELINE-012): ``dynamic`` is ``False`` and the
    ``items`` list is declared inline in the YAML; each list element drives one
    parallel instance of the fan-out node. The list must be non-empty and its
    length must not exceed the platform-wide arity cap configured in
    :class:`artalized_pipeline.engine_config.EngineConfig`. Items are stored as
    strings; non-string YAML scalars are coerced to their string representation
    at parse time.

    Dynamic fan-out (REQ-PIPELINE-017): ``dynamic`` is ``True`` and ``items``
    is empty. The fan-out node reads its upstream node's output at runtime,
    parses it as a newline-delimited list of strings, and spawns one branch
    per non-empty line. The arity cap is enforced at runtime when the items
    list resolves, not at startup. Dynamic fan-out requires an ``input``
    reference to the upstream node that produces the items list.

    ``policy`` controls branch-failure behaviour for both modes:
    ``fail_fast`` (default) aborts the fan-out as soon as any branch fails;
    ``partial_success`` lets every branch run to a terminal state and passes
    failed branches to the downstream merge as error records.

    ``concurrency`` declares the ordering guarantee between branches. ``parallel``
    (default) promises no ordering: the engine may dispatch branches in any order
    or at once. ``sequential`` guarantees that a branch starts only after the
    previous one reached a terminal state, in item order; under ``fail_fast`` a
    failed branch stops every later branch, which is recorded as ``not_started``.

    ``max_parallel`` is the optional cap on how many branches of a ``parallel``
    fan-out run at once. ``None`` means the engine setting
    ``ARTALIZED_MAX_FAN_OUT_PARALLEL`` applies. It is refused on a
    ``sequential`` fan-out, which never runs two branches at once.

    ``aggregated_outputs`` (REQ-PIPELINE-031 AC-001) declares which inner-node
    outputs are collected across branches into ordered lists. Each entry maps an
    author-chosen aggregated name to the inner reference it collects. When empty,
    the fan-out produces no aggregated output (legacy structural fan-out).

    ``as_alias`` (REQ-PIPELINE-031 AC-005) is the optional ``as: <name>`` field:
    a named iteration scope so ``${<name>.*}`` disambiguates the fan-out's own
    iteration variables from those of a nested fan-out (whose ``${item.*}`` always
    binds the innermost iteration).

    ``stub_arity`` (REQ-PIPELINE-071 AC-003) is an optional declared branch count
    for a *dynamic* fan-out node, consulted only by the stubbed-run path
    enumerator and coverage generator -- it has no effect on a real run, where N
    is still resolved from the upstream node's output at runtime. Static
    fan-out needs no such field (its arity is `len(items)`, already known).
    A dynamic fan-out node that omits it is reported by the enumerator as
    non-derivable rather than defaulted to a fixed number of stub branches.
    """

    items: list[str] = field(default_factory=list)
    dynamic: bool = False
    policy: str = "fail_fast"
    concurrency: str = "parallel"
    max_parallel: int | None = None
    aggregated_outputs: dict[str, AggregatedOutputRef] = field(default_factory=dict)
    as_alias: str | None = None
    stub_arity: int | None = None


@dataclass(frozen=True)
class FanOutRegion:
    """The subgraph a ``fan-out`` node fans over (REQ-PIPELINE-031 AC-002).

    Computed once at startup by ``validate_pipeline_startup`` and stored on
    :class:`PipelineConfig`. Identifies, for one fan-out node, the interior
    nodes that execute once per branch and the enclosing merge that closes the
    region (a synchronisation barrier), if any.

    - ``fanout_id``: short ID of the owning fan-out node.
    - ``merge_id``: short ID of the single-input ``merge`` that closes the region
      (its synchronisation barrier), or ``None`` for a fire-and-forget fan-out
      with no downstream merge.
    - ``interior_ids``: topologically-ordered short IDs of the nodes strictly
      between the fan-out and its merge — the nodes that execute once per branch.
      Includes the interior of any nested fan-out; the executor delegates nested
      fan-outs to their own region.
    - ``nested_fanout_ids``: short IDs of fan-out nodes whose region is nested
      directly inside this one, so the executor skips their interior (owned by the
      nested region's recursion).
    """

    fanout_id: str
    merge_id: str | None
    interior_ids: tuple[str, ...]
    nested_fanout_ids: tuple[str, ...]


VALID_INPUT_SOURCES: frozenset[str] = frozenset(s.value for s in PipelineInputSource)


#: Declarable field names for a pipeline-level ``context:`` block (REQ-UI-063
#: AC-003). Matches exactly the human-suppliable fields of the
#: ``InvocationContext`` contract (``pipeline/artalized_pipeline/invocation_context.py``);
#: ``exec_cwd`` is server-resolved only and is deliberately excluded.
VALID_CONTEXT_FIELDS: frozenset[str] = frozenset({"cwd", "branch", "worktree", "repo_root"})

#: The only mode a ``context:` field may currently declare. Kept as an explicit
#: value set (rather than a bare presence flag) so a future amendment can add a
#: stricter (blocking) mode per field without a schema-breaking change.
VALID_CONTEXT_MODES: frozenset[str] = frozenset({"relevant"})


@dataclass
class PipelineInputConfig:
    """Pipeline-level input declaration (REQ-PIPELINE-035 AC-001).

    Each entry in the top-level ``inputs:`` map declares one parameter a
    pipeline needs at trigger time. Values are written to ``${pipeline.<input_id>}``
    alongside ``variables:`` entries and are immutable for the run.

    Fields:
    - ``type``: one of ``text``, ``choice``, ``number``, ``boolean``
    - ``label``: human-readable description shown in launcher forms
    - ``source``: ``external`` (supplied by the triggering caller) or ``hitl``
      (filled by a human during the run via a HITL node)
    - ``hitl_node``: short ID of the interactive node that collects this input
      (required when ``source: hitl``)
    - ``choices``: closed option set (required when ``type: choice``)
    - ``default``: value used when the trigger payload omits the key
    """

    type: PipelineInputType
    label: str
    source: PipelineInputSource
    hitl_node: str | None = None
    choices: list[str] | None = None
    default: str | None = None


class ConfigValueType(str, Enum):
    """Scalar type of a declared pipeline configuration setting (REQ-PIPELINE-055 AC-001).

    Inferred from the native YAML type of the setting's default value in the
    pipeline's dedicated configuration file — unlike ``inputs:``, the type is
    not separately declared.
    """

    STRING = "string"
    NUMBER = "number"
    BOOLEAN = "boolean"


@dataclass(frozen=True)
class ConfigSettingDeclaration:
    """One entry in a pipeline's configuration file (REQ-PIPELINE-055 AC-001).

    A pipeline may ship a dedicated configuration file, separate from the
    pipeline DAG YAML, that declares operator-tunable settings with default
    values. The triggering caller may override any declared setting at
    invocation time via a dedicated ``config`` overrides map — distinct from
    ``inputs:`` (REQ-PIPELINE-035, user-facing launcher parameters) and
    ``variables:`` (REQ-PIPELINE-028, in-YAML constants) — and the override
    replaces the file default for that run only. Values are exposed to nodes
    via ``${config.<setting_id>}`` and are immutable for the duration of the
    run.

    Fields:
    - ``value``: the declared default, stored as its ``str()`` form (matching
      the ``variables:`` block's storage convention)
    - ``type``: scalar type inferred from the default value's native YAML type
    """

    value: str
    type: ConfigValueType


#: Scalar type names a subpipeline ``outputs:`` entry may declare.
VALID_SUBPIPELINE_OUTPUT_SCALARS: frozenset[str] = frozenset(
    {"string", "number", "boolean", "object", "list"}
)


#: Inputs a backport handler pipeline must declare (REQ-EXTENSION-047).
BACKPORT_CONTRACT_INPUTS: tuple[str, ...] = ("diff", "findings_entry")

#: Outputs a backport handler pipeline must declare (REQ-EXTENSION-047).
BACKPORT_CONTRACT_OUTPUTS: tuple[str, ...] = ("source_changes", "overlay", "status")

#: Values the backport contract's ``status`` output may take.
BACKPORT_STATUSES: frozenset[str] = frozenset({"backported", "overlay-only", "inexpressible"})


@dataclass(frozen=True)
class Provenance:
    """Top-level ``provenance:`` block of a generated pipeline (REQ-EXTENSION-047).

    Declares where a generated pipeline comes from so an improvement applied to
    the generated YAML can be carried back to its source instead of being lost
    on the next regeneration. The block is generator-agnostic: the engine and
    the pipeline improver only read these fields and never learn what the
    generator is.

    ``generator`` names the tool that produced the pipeline, ``sources`` lists
    the source references it was generated from, ``backport_handler`` is the id
    of a pipeline honouring the backport contract
    (:data:`BACKPORT_CONTRACT_INPUTS` / :data:`BACKPORT_CONTRACT_OUTPUTS`), and
    ``regenerate`` optionally names the command (run in the workspace root)
    whose stdout is the regenerated pipeline YAML.

    ``manifest`` and ``build_identity`` (REQ-EXTENSION-054) record the
    workspace-relative path of the deployed manifest the pipeline was projected
    from and that manifest's build identity at projection time. Startup refuses
    a pipeline whose recorded identity differs from the deployed manifest's.

    ``config`` records the setting values of the workspace the pipeline was
    generated against: dotted setting key to its flattened string value.
    Build-time resolved settings are recorded here instead of in pipeline
    config, so a regeneration check can name the setting whose value drifted.
    """

    generator: str
    sources: list[str]
    backport_handler: str
    regenerate: str | None = None
    manifest: str | None = None
    build_identity: str | None = None
    config: dict[str, str] | None = None


@dataclass(frozen=True)
class SubpipelineOutput:
    """One entry in a pipeline's top-level ``outputs:`` block (REQ-PIPELINE-030 AC-001).

    A pipeline invoked as a subpipeline declares the values it returns to its
    caller. Each entry names the return value, declares its type, and binds it
    to an expression resolved in the **subpipeline's own** run scope
    (``${nodes.<id>.<key>}`` or ``${pipeline.<key>}``).

    ``type`` is one of :data:`VALID_SUBPIPELINE_OUTPUT_SCALARS`, or the
    parametrised list form ``list[<inner_type>]`` used when the entry binds a
    fan-out aggregated output (AC-003a) — the aggregated list crosses the
    boundary unchanged.
    """

    type: str
    value: str

    @property
    def is_list(self) -> bool:
        """True when the declared type is ``list`` or ``list[<inner_type>]``."""
        return self.type == "list" or self.type.startswith("list[")


@dataclass
class PipelineInputDescriptor:
    """Scan result for a single declared pipeline input (REQ-PIPELINE-035 AC-006).

    Returned by :func:`artalized_pipeline.engine.scan_input_descriptors` and surfaced
    to the server (REQ-SERVER-019) for the launcher form (REQ-UI-034).

    ``dynamic`` is ``True`` when ``source: hitl`` and the referenced ``hitl_node``
    is transitively downstream of a ``fan-out`` node — computed at registration,
    not declared by the author.
    """

    input_id: str
    label: str
    type: PipelineInputType
    source: PipelineInputSource
    dynamic: bool
    choices: list[str] | None = None
    default: str | None = None


@dataclass
class WatchNodeConfig:
    """Configuration for a ``watch`` node.

    Extends the run-lane/cap properties of ``StartNodeConfig`` with a required
    ``condition``. ``run_lane`` is required for entry-point watch nodes (those
    with no input); for mid-pipeline watch nodes it may be empty.
    """

    condition: WatchCondition
    run_lane: str = ""
    max_concurrent_runs: int = 1
    on_cap_reached: str = "queue"


@dataclass(frozen=True)
class InvokeConfig:
    """CLI-args invocation template for a ``script`` node (REQ-PIPELINE-034 AC-002/AC-003).

    Declared via the optional ``invoke:`` block. ``args`` is a list of string
    templates rendered (in order) against the node's already-resolved
    ``input`` map and appended to the process argument list after the
    resolved script path. Each template is one of:

    - A literal string, passed through unchanged.
    - A string containing one or more ``{name}`` placeholders, interpolated
      from the resolved ``input`` map's scalar values.
    - A string that is *exactly* ``{name[*]}`` (list-expansion form): the
      named input is expanded into repeated argument pairs, one occurrence of
      the immediately preceding literal-flag template per element (or a bare
      repeated element when ``{name[*]}`` is the first template).

    ``{name}``/``{name[*]}`` interpolate only from the node's own
    already-resolved ``input`` map keys (OQ-1 decision) -- never dotted
    ``${...}`` expressions, which the engine resolves upstream before
    ``args`` rendering ever runs. Env vars, ``$ARTALIZED_INPUT_FILE``, and
    ``$ARTALIZED_OUTPUT_FILE`` remain set alongside a declared ``invoke:``
    block (AC-003) -- ``invoke`` adds a channel, it does not replace the
    others.

    Only valid on ``script`` nodes.
    """

    args: list[str]


@dataclass
class ScriptOutputsConfig:
    """Output routing configuration for ``script`` nodes (REQ-PIPELINE-020).

    Declares multiple named outputs whose selection is driven by the script's
    exit signal after execution.  When absent, the node behaves as before with
    a single implicit ``output`` channel.

    Fields:
    - ``mode``: ``"return_code"`` — route by exit code; ``"stdout"`` — route by
      last non-empty whitespace-stripped stdout line; ``"output_file"`` — route
      by JSONPath evaluation of a script-written JSON file.
    - ``map``: ``{pattern: output_name}`` — maps observed signal to output name.
    - ``default``: output name fired when no map entry matches (optional).
    - ``expression``: JSONPath expression, required for ``output_file`` mode only.
    """

    mode: str
    map: dict[str, str]
    default: str | None = None
    expression: str | None = None


@dataclass(frozen=True)
class ModelSwitch:
    """A node's ``model_when:``: the tier it takes instead of ``model:`` while ``condition`` holds."""

    condition: WhenExpression
    model: str


@dataclass
class PipelineNode:
    """A single node in a pipeline DAG.

    Upstream dependencies are expressed via ``${nodes.<id>.<key>}`` expressions
    inside ``input_map`` (REQ-PIPELINE-028).  This applies to all node types
    including HITL.  The graph is built by extracting every ``${nodes.*}``
    reference from each node's ``input_map``; a node with an empty map (or no
    ``input:`` key in the YAML) is an entry node.

    HITL nodes carry their metadata (``input_id``, ``label``, ``type``) in
    ``hitl_config``, parsed from the ``hitl:`` YAML block
    (REQ-PIPELINE-037).  Their upstream edge is expressed via ``input_map``
    like every other node type.

    For ``start`` nodes, ``start_config`` carries the run-lane-level settings.
    All other type-specific fields (``skill``, ``script``, etc.) are ``None``
    for ``start`` nodes.

    ``uuid`` is the editor-managed stable identifier (REQ-PIPELINE-029): when
    present, the engine uses it as the persistent storage key for SQLite state,
    node-run rows, and broadcast events, so renaming the human-readable short
    ID in YAML does not invalidate prior run state. The dict key ``id`` remains
    the human reference used in ``${nodes.<id>.*}`` expressions. Nodes that
    omit ``uuid`` fall back to the short ID as the storage key.

    ``prompt`` carries an inline instruction string for inline-prompt agent nodes
    (REQ-PIPELINE-036). When only ``prompt`` is set, the agent runs with this
    string as its instructions and no workflow-pack skill is loaded. When both
    ``contract`` and ``prompt`` are set, the workflow skill is invoked and
    ``prompt`` is passed as additional per-invocation instructions alongside it.

    ``prompt_file`` is the file-sourced alternative to ``prompt`` on an agent
    node: a pack address (``<pack>:<relative/path>``) or workspace-relative path
    of a file whose contents are the instruction text. It is mutually exclusive
    with ``prompt`` and combines with ``contract`` exactly as ``prompt`` does.
    The address is checked at startup; the file is read when the node executes,
    and its contents are used verbatim as that invocation's prompt.

    ``when`` carries a parsed :class:`~artalized_pipeline.when_expr.WhenExpression`
    gate (REQ-PIPELINE-021). When present, the node is gated on a single
    expression evaluated once against ``.artalized/config.json`` at pipeline
    startup; a falsy result marks the node -- and, by default, every
    transitive downstream descendant -- ``skipped``. ``None`` means the node
    always runs.

    ``when_false`` (REQ-PIPELINE-086) controls what a falsy ``when`` gate does
    to this node's downstream consumers: ``"prune"`` (the default when the
    field is absent) keeps today's behaviour -- every transitive descendant is
    also marked ``skipped``. ``"continue"`` marks only this node ``skipped``,
    resolves its declared outputs to type-appropriate empty values, and lets
    its consumers run as though it had completed normally. Only meaningful
    alongside a declared ``when:`` gate; ``engine.py`` refuses at startup
    otherwise (Fail Fast at Startup).

    ``result`` declares this node's output as the pipeline's run result: the
    run result is the output of the result-marked node run(s) actually
    traversed. Marking several nodes is legal and expected — at most one
    terminal path is traversed per run. A pipeline declaring none falls back
    to the traversed sink node runs (no traversed outgoing edge) in
    completion order.

    ``headline`` is an optional concise progress line emitted on the node's
    output chunk channel (stream ``headline``) when the node starts. Variable
    interpolation is resolved as for ``input:`` values.

    ``pack`` is populated alongside ``skill`` during startup binding
    resolution (REQ-PLATFORM-046): the pack this node's ``contract`` resolves
    against, once resolution has normalized ``contract`` to its fully
    pack-qualified ``<pack>:<name>`` form. It lets a runtime call site that
    only has the node in scope (e.g. mock-workflow dispatch) resolve a
    pack-scoped artifact without re-deriving the pipeline's own pack.
    ``None`` for every node this resolution never touches.

    ``interpolate_inputs`` opts an ``agent`` node into interpolating its
    resolved ``input:`` values directly into the prompt at build time instead
    of the default ``read_input``-per-key round trip (REQ-PIPELINE-065
    AC-001/AC-002). Opt-in and per node -- both modes coexist across a
    pipeline's nodes with no code change between runs. ``False`` (the
    default) is unchanged, existing ``read_input`` behavior; valid only on
    ``agent`` nodes.

    ``single_shot`` is the author's declaration (REQ-FEATURE-004) that an
    ``agent`` or ``agent_router`` node only turns a short input into a short output
    (or picks one branch key), so the binding may serve it without a Claude
    Code session. It is a stated fact about the node, distinct from
    ``PipelineConfig.single_shot_agent_ids``, the set REQ-PIPELINE-091 infers
    to disable prompt caching: routing reads this field and never that set.
    Valid only on ``agent`` and ``agent_router`` nodes; startup refuses it alongside
    ``tools``, ``mcp_servers``, ``interactive`` or a non-fresh ``context``.

    ``batch`` (REQ-PIPELINE-131) declares that a ``single_shot`` ``agent`` node
    is submitted as a request of the Anthropic Message Batches API and the run
    waits for the result. Parsed as a strict boolean here; its combination
    rules are enforced by startup validation.

    ``output_delivery`` selects how an ``agent`` node returns its declared
    outputs (REQ-PIPELINE-116): ``write_output`` (the default, unchanged
    ``write_output`` MCP round trip) or ``final_message`` (the outputs are
    read from one fenced ``json`` block ending the final message, and the node
    is given no ``write_output`` directive). Opt-in and per node; valid only on
    ``agent`` nodes that declare output keys.

    ``base_session`` names which prior agent session a ``shared``-context
    node continues (REQ-PIPELINE-078). Valid only alongside
    ``context: shared``. Two forms: the literal ``"predecessor"`` -- the
    omitted-field default -- continues the immediately preceding agent
    session in traversal order, unchanged from today's implicit behavior;
    an upstream node id instead names a specific earlier agent node's
    session to continue, independent of traversal order. ``None`` and
    ``"predecessor"`` are treated identically by the engine; the literal is
    preserved rather than normalized away so an explicitly authored
    ``base_session: predecessor`` round-trips through the editor unchanged.

    ``capabilities`` carries what this node's execution asks the platform for --
    network egress, named credential injection -- as a request the platform
    answers rather than a grant the node takes. ``None`` means the node
    declared nothing and keeps the deny-by-default posture: its workspace, no
    network, no host environment.

    ``input_conditions`` (REQ-EXTENSION-026) carries the parsed ``when``
    expression for any ``input:`` entry declared in the object form
    ``{from, when}``, keyed by the same param name as ``input_map`` -- the
    ``from`` string still lives in ``input_map`` unchanged, so
    ``resolve_input_map``'s existing string-valued shape is untouched. Empty
    when no edge in this node's ``input:`` map declares a condition.
    ``required_inputs`` (REQ-EXTENSION-148) names the ``input:`` entries declared
    ``required: true``: a node is skipped with a producer a required edge reads when that
    producer was skipped, even when the node also reads a live node. Empty when none.
    ``delivery_verdict`` (REQ-PIPELINE-112) marks this node as the one whose
    verdict decides whether the run delivered: a ``fail`` verdict ends the run
    ``incomplete`` instead of ``completed``. ``None`` when the node does not
    decide delivery. At most one node per pipeline may declare it.

    ``capture_ending`` (REQ-PIPELINE-135) lists the callee end statuses a
    ``pipeline`` node captures as ``ended``, ``end_status`` and ``end_message``
    outputs instead of ending the caller's run;
    ``ends_run`` (REQ-PIPELINE-126 AC-004) ends the run with a declared status
    and message once this node completes; ``non_interactive`` (AC-003) is the
    outcome a gate takes with no prompt in a non-interactive run;
    ``working_directory`` (AC-005) is the directory an ``agent`` node starts in.
    ``reference`` (REQ-PIPELINE-125) is a ``script`` node's reference document: what the step
    is for, its outcomes and retry guidance, handed to the watchdog's repair on a failure.
    ``retry`` is the optional bounded-retry declaration for this node (the
    deciding node); ``None`` when the node declares no ``retry:`` block.
    ``command`` names a command directly for a ``script`` node instead of a
    generated shim path (REQ-EXTENSION-027 AC-003): the engine decodes the
    node's resolved inputs into the child environment, runs the command, and
    -- when the node declares ``outputs:`` -- parses its stdout as
    ``NAME=VALUE`` lines. A script node declares exactly one of ``script:``
    or ``command:``; ``engine.py`` refuses at startup otherwise (Fail Fast at
    Startup).
    ``invoke_config`` carries the optional ``invoke:`` CLI-args template
    (REQ-PIPELINE-034 AC-002), ``script`` nodes only. ``stdout_output_keys``
    names the ``outputs:`` entries declared with the ``"stdout"`` shorthand
    (REQ-PIPELINE-034 AC-005): their value is sourced from the last non-empty
    stripped line of the script's stdout rather than from
    ``$ARTALIZED_OUTPUT_FILE``. Both are ``script``
    only and empty/``None`` for every other node type.
    """

    id: str
    type: NodeType
    contract: str | None = None
    skill: str | None = None
    pack: str | None = None
    prompt: str | None = None
    prompt_file: str | None = None
    script: str | None = None
    command: str | None = None
    # REQ-PIPELINE-139: ``None`` leaves the script file to its shebang.
    interpreter: ScriptInterpreter | None = None
    model: str | None = None
    context: ContextMode = ContextMode.FRESH
    # REQ-PIPELINE-088 AC-001/AC-002/AC-004: optional explicit prompt-cache
    # TTL for this node's spawned claude subprocess. ``None`` means this node
    # declares no override and falls back to the pipeline-level
    # ``PipelineConfig.cache_ttl`` default, resolved via
    # ``engine.effective_cache_ttl``; if that is also ``None``, no TTL env
    # var is injected and today's ambient-default behavior is unchanged.
    # Valid only on nodes that invoke an AI tool (``AI_INVOKING_NODE_TYPES``);
    # rejected at parse time on every other node type.
    cache_ttl: CacheTtl | None = None
    # REQ-PIPELINE-108: what replaying this node may touch. ``side_effects_declared``
    # distinguishes an explicit ``external`` from the safe default that a missing
    # key resolves to, so startup can refuse a declaration on structural nodes.
    side_effects: SideEffects = SideEffects.EXTERNAL
    side_effects_declared: bool = False
    # The display group the node belongs to, trimmed; ``None`` when it names none.
    # It only tells a client how to draw the run and changes no run behavior.
    group: str | None = None
    base_session: str | None = None
    # REQ-PIPELINE-095 AC-007: why this shared/fork node deliberately runs on
    # a different model than its base session. Presence suppresses the
    # startup cross-model warning; it has no runtime effect.
    model_reason: str | None = None
    model_when: ModelSwitch | None = None
    additional_context: str | None = None
    interactive: bool = False
    input_map: dict[str, str] = field(default_factory=dict)
    merge_inputs: list[InputRef] | None = None
    start_config: StartNodeConfig | None = None
    watch_config: WatchNodeConfig | None = None
    pipeline_node_config: PipelineNodeConfig | None = None
    fan_out_config: FanOutConfig | None = None
    outputs_config: ScriptOutputsConfig | None = None
    output_schema: dict[str, OutputField] = field(default_factory=dict)
    invoke_config: InvokeConfig | None = None
    stdout_output_keys: frozenset[str] = field(default_factory=frozenset)
    uuid: str | None = None
    when: WhenExpression | None = None
    when_false: str | None = None
    result: bool = False
    headline: str | None = None
    output_contract: OutputContract = field(default_factory=OutputContract)
    interpolate_inputs: bool = False
    single_shot: bool = False
    batch: bool = False
    output_delivery: OutputDelivery = OutputDelivery.WRITE_OUTPUT
    # Built-in tools the node's AI tool may use, or ``None`` for the tool's
    # full default set. Declared tools are also pre-allowed, so permission
    # comes from the node contract rather than ambient workspace settings.
    tools: tuple[str, ...] | None = None
    # REQ-PIPELINE-085: what an isolated node loads back in -- MCP server
    # names and workspace instruction-file paths/globs. ``None`` inherits the
    # pipeline-level value; any declared value (``()`` included) replaces it.
    mcp_servers: tuple[str, ...] | None = None
    instruction_files: tuple[str, ...] | None = None
    # REQ-PIPELINE-124: named project-context presets (``project_memory``,
    # ``local_memory``, ``rules``); same node-replaces-pipeline rule.
    context_sources: tuple[str, ...] | None = None
    # REQ-PIPELINE-150: files loaded when present and skipped when absent;
    # same node-replaces-pipeline rule, no workspace default.
    optional_instruction_files: tuple[str, ...] | None = None
    capabilities: NodeCapabilities | None = None
    input_conditions: dict[str, WhenExpression] = field(default_factory=dict)
    # REQ-EXTENSION-148: param names of ``input:`` entries declared ``required: true``.
    required_inputs: frozenset[str] = frozenset()
    retry: RetryConfig | None = None
    delivery_verdict: DeliveryVerdictConfig | None = None
    # REQ-PIPELINE-126 AC-004: ends the run when this node completes.
    ends_run: RunEndConfig | None = None
    # REQ-PIPELINE-135 AC-001: the ``ends_run`` end statuses of its callee a
    # ``pipeline`` node captures instead of letting them end the caller's run.
    # Kept as declared (``None`` when absent); startup validation refuses an
    # empty list, an unknown status and a node type other than ``pipeline``.
    capture_ending: tuple[str, ...] | None = None
    # REQ-PIPELINE-126 AC-003: what a gate takes, with no prompt, when the run is
    # non-interactive. Only a node that can ask a human may declare it.
    non_interactive: NonInteractiveOutcome | None = None
    # REQ-PIPELINE-126 AC-005: the directory an ``agent`` node starts in, an input
    # expression resolved at run time; ``None`` keeps the run's execution root.
    working_directory: str | None = None
    # REQ-PIPELINE-125 AC-001: a ``script`` node's optional reference document, a pack
    # address or workspace-relative path to a Markdown file explaining the step. It is read
    # only when the Agent Watchdog repairs the node after a failure and is never delivered
    # to the script process or to any agent node. Its config regions and sites resolve from the
    # run's settings like instruction text (REQ-PIPELINE-143).
    reference: str | None = None
    # REQ-EXTENSION-036 AC-003: optional per-node ceiling on the number of
    # output-schema re-prompts an ``agent`` node gets, declared as a sibling
    # ``retry_budget:`` key. ``None`` means "use the engine-wide default"
    # (``EngineConfig.agent_output_retry_budget``). Distinct from ``retry``
    # above, which is region retry (REQ-EXTENSION-026) and unrelated.
    output_retry_budget: int | None = None

    @property
    def interpolates_inputs(self) -> bool:
        """Whether this node's resolved inputs are embedded in its prompt.

        An ``interpolate_inputs`` agent opts in (REQ-PIPELINE-065); a
        ``single_shot`` node always does (REQ-FEATURE-004), because a
        single-message call has no ``read_input`` tool to fetch them with.
        """
        return self.interpolate_inputs or self.single_shot


def effective_mcp_servers(config: "PipelineConfig", node: PipelineNode) -> tuple[str, ...] | None:
    """The ``mcp_servers`` in effect for ``node``: its own declaration, else the pipeline's."""
    return node.mcp_servers if node.mcp_servers is not None else config.mcp_servers


def effective_instruction_files(
    config: "PipelineConfig", node: PipelineNode
) -> tuple[str, ...] | None:
    """The ``instruction_files`` in effect for ``node``: its own, else the pipeline's, else the workspace default."""
    if node.instruction_files is not None:
        return node.instruction_files
    if config.instruction_files is not None:
        return config.instruction_files
    return config.workspace_instruction_files


def effective_context_sources(
    config: "PipelineConfig", node: PipelineNode
) -> tuple[str, ...] | None:
    """The ``context_sources`` in effect for ``node``: its own, else the pipeline's, else the workspace default."""
    if node.context_sources is not None:
        return node.context_sources
    if config.context_sources is not None:
        return config.context_sources
    return config.workspace_context_sources


def effective_optional_instruction_files(
    config: "PipelineConfig", node: PipelineNode
) -> tuple[str, ...] | None:
    """The ``optional_instruction_files`` in effect for ``node``: its own, else the pipeline's."""
    if node.optional_instruction_files is not None:
        return node.optional_instruction_files
    return config.optional_instruction_files


# The agent-context fields a workspace default can set besides a pipeline and a node.
WORKSPACE_DEFAULT_FIELDS = ("context_sources", "instruction_files")
# The agent-context fields whose effective value and level a run records.
AGENT_CONTEXT_ORIGIN_FIELDS = (*WORKSPACE_DEFAULT_FIELDS, "optional_instruction_files")

LEVEL_NODE = "node"
LEVEL_OVERLAY_NODE = "overlay:node"
LEVEL_PIPELINE = "pipeline"
LEVEL_OVERLAY_PIPELINE = "overlay:pipeline"
LEVEL_WORKSPACE = "workspace"


def effective_agent_context_origin(
    config: "PipelineConfig", node: PipelineNode
) -> dict[str, dict[str, object]]:
    """Each effective agent-context field of ``node`` with the level it came from (REQ-PIPELINE-124).

    Maps ``context_sources`` / ``instruction_files`` /
    ``optional_instruction_files`` to ``{"value": [...],
    "level": <level>}`` for every field that has an effective value (an explicit
    empty list included, since it wins over a lower level). The level is one of
    ``node``, ``overlay:node``, ``pipeline``, ``overlay:pipeline`` and
    ``workspace``; the overlay levels come from what the applied project overlay set.
    """
    overlay_scopes = config.applied_overlay.field_scopes if config.applied_overlay else ()
    origin: dict[str, dict[str, object]] = {}
    for field_name in AGENT_CONTEXT_ORIGIN_FIELDS:
        node_value = getattr(node, field_name)
        pipeline_value = getattr(config, field_name)
        workspace_value = (
            getattr(config, f"workspace_{field_name}")
            if field_name in WORKSPACE_DEFAULT_FIELDS
            else None
        )
        if node_value is not None:
            from_overlay = f"nodes.{node.id}.{field_name}" in overlay_scopes
            value, level = node_value, LEVEL_OVERLAY_NODE if from_overlay else LEVEL_NODE
        elif pipeline_value is not None:
            from_overlay = field_name in overlay_scopes
            value = pipeline_value
            level = LEVEL_OVERLAY_PIPELINE if from_overlay else LEVEL_PIPELINE
        elif workspace_value is not None:
            value, level = workspace_value, LEVEL_WORKSPACE
        else:
            continue
        origin[field_name] = {"value": list(value), "level": level}
    return origin


OVERLAY_SCOPE_PIPELINE = "pipeline"
OVERLAY_SCOPE_NODE = "node"


@dataclass(frozen=True)
class OverlayFieldChange:
    """One agent-context field of one node whose effective value a project overlay changed.

    ``entry`` names the overlay entry that set the value (``"tools"`` for the pipeline
    level, ``"nodes.<id>.tools"`` for a node) and ``scope`` is that entry's level,
    ``"pipeline"`` or ``"node"``. ``base`` is the value the pack declared for the node
    before the overlay (``None`` when the pack declared nothing) and ``effective`` is the
    value the node runs with.
    """

    node_id: str
    field: str
    entry: str
    scope: str
    base: tuple[str, ...] | None
    effective: tuple[str, ...] | None

    def to_record(self) -> dict[str, object]:
        """The JSON-serialisable form: lists for the values, ``None`` kept as null."""
        return {
            "node_id": self.node_id,
            "field": self.field,
            "entry": self.entry,
            "scope": self.scope,
            "base": None if self.base is None else list(self.base),
            "effective": None if self.effective is None else list(self.effective),
        }


@dataclass(frozen=True)
class AppliedOverlay:
    """What a load applied of a project overlay (REQ-PIPELINE-120).

    Names the overlay file, the hash of its content and the node ids whose
    effective ``mcp_servers``, ``instruction_files``, ``context_sources`` or ``tools`` it changed. Only
    AI-invoking nodes are listed: a node that invokes no AI tool inherits none of
    those values, so an overlay cannot change it.

    ``field_scopes`` names every entry the overlay set (``"context_sources"`` for
    the pipeline level, ``"nodes.<id>.instruction_files"`` for a node), so a
    value's level can be told apart from the pack's own declaration. It is not
    part of the stored record.

    ``field_changes`` lists, per changed node and field, the entry that set the value,
    the base value it replaced and the effective value (REQ-UI-119), so a client can
    mark the node without reading the overlay file. ``pack`` and ``pipeline`` name the
    pipeline the overlay belongs to, as its file path spells them.
    """

    file: str
    content_hash: str
    changed_node_ids: tuple[str, ...]
    field_scopes: tuple[str, ...] = ()
    field_changes: tuple[OverlayFieldChange, ...] = ()
    pack: str = ""
    pipeline: str = ""

    def to_record(self) -> dict[str, object]:
        """The JSON-serialisable form stored on the run row."""
        return {
            "file": self.file,
            "content_hash": self.content_hash,
            "changed_node_ids": list(self.changed_node_ids),
            "pack": self.pack,
            "pipeline": self.pipeline,
            "field_changes": [change.to_record() for change in self.field_changes],
        }


def effective_tools(config: "PipelineConfig", node: PipelineNode) -> tuple[str, ...] | None:
    """The ``tools`` in effect for ``node``: its own declaration, else the pipeline's."""
    return node.tools if node.tools is not None else config.tools


def storage_key(node: PipelineNode) -> str:
    """Return the stable storage key for ``node`` (REQ-PIPELINE-029).

    When the YAML declares a sibling ``uuid:`` field, that UUID is used as
    the persistent key for SQLite state, node-run rows, and broadcast events
    so renaming the short ID between runs does not invalidate prior state.
    Falls back to the short ID for nodes that omit ``uuid:``.

    Lives on ``models.py`` (rather than ``engine.py``) so both ``engine.py``
    and ``runner.py`` can compute it without a circular import — ``engine.py``
    imports from ``runner.py``, not the reverse (REQ-PIPELINE-033 AC-001a:
    the MCP spawn's ``ARTALIZED_NODE_ID`` env var is built from this key).
    """
    return node.uuid if node.uuid else node.id


def short_id_for_storage(node: PipelineNode) -> str | None:
    """Return the short ID to record alongside ``node``'s storage key.

    Returns the dict-key alias only when it differs from the storage key
    (i.e. the node declared a ``uuid:`` sibling). ``None`` when the dict key
    already IS the storage key, signalling no separate alias is needed.
    """
    return node.id if node.uuid else None


def upstream_storage_key(
    short_id: str,
    node_map: dict[str, "PipelineNode"],
) -> str:
    """Translate a YAML-level ``short_id`` reference into its storage key.

    Used wherever the engine receives a short ID from an expression
    (``${nodes.<short_id>.output}``), a MERGE ``merge_inputs`` ref, or a
    dynamic-fan-out upstream pointer and needs to look up the persisted row.
    Returns ``node.uuid`` when the upstream node declares one (the storage
    key flipped to UUID by REQ-PIPELINE-029), else the short ID itself.

    Falls back to ``short_id`` unchanged when ``node_map`` does not contain
    the reference — defensive guard for synthetic/derived names that may not
    match any declared node (e.g. fan-out instance suffixes).
    """
    node = node_map.get(short_id)
    return storage_key(node) if node is not None else short_id


@dataclass
class PipelineConfig:
    """Parsed and validated pipeline configuration.

    Produced by ``load_pipeline_config`` after successfully parsing the
    pipeline YAML. Consumers should treat all fields as read-only after
    construction.

    ``variables`` holds the top-level ``variables:`` block (REQ-PIPELINE-028):
    scalar ``key: value`` pairs that are exposed at runtime as
    ``${pipeline.<key>}`` and are immutable for the run.  When
    ``run_pipeline`` is called with ``initial_inputs``, those values override
    the declared defaults for the duration of the run.

    ``declared_config`` holds the settings declared in the sibling
    ``<pipeline>.config.json`` file, when one is co-located with the pipeline
    YAML (REQ-PIPELINE-055 AC-001) — operator-tunable settings with
    file-provided defaults, distinct from both ``variables`` and ``inputs``.
    Values are exposed at runtime as ``${config.<setting_id>}`` and are
    immutable for the run. When ``run_pipeline`` is called with
    ``config_overrides``, those values replace the declared defaults for the
    duration of the run only (AC-002).

    ``parallel_levels`` is populated by :func:`validate_pipeline_startup`:
    each list is a set of node ids with identical topological depth
    (no mutual dependency). Level 0 contains the entry nodes. Whether the
    engine runs these concurrently or sequentially is out of scope for this
    requirement -- both are valid.

    ``pipeline_context`` holds the contents of the sibling
    ``<pipeline>.context.md`` file when one is co-located with the pipeline
    YAML (REQ-PIPELINE-011). The runner prepends this text to the ``-p``
    prompt of every new LLM session started for this pipeline; shared-mode
    nodes resuming a predecessor session do not re-inject it.

    ``user_invocable`` is a declarative UI-side filter (REQ-PIPELINE-016):
    pipelines with ``user_invocable: false`` are intended only as
    subpipelines and are hidden by default in client launchers. The flag
    does **not** gate invocation -- both the user-facing ``trigger_pipeline``
    API and the subpipeline-node path run pipelines regardless of its value.
    Absence in the YAML normalizes to ``True``.

    ``worktree_lock`` (REQ-CLI-035) is ``False`` for a pipeline that only
    observes the worktree it was started in: the server then takes no
    worktree occupancy lock for its runs and does not refuse its trigger
    while another run holds the worktree. The pipeline supervisor declares it
    so the target run it launches from the same worktree is not refused with
    ``worktree_locked``. Absence in the YAML normalizes to ``True``.

    ``description`` and ``keywords`` (REQ-CLI-032) are the pipeline's one-line
    purpose and trigger keywords. The generated assistant skill embeds them so
    a chat agent can pick a launchable pipeline; the loader checks only their
    types, and pack validation enforces presence and caps.

    ``outputs`` holds the top-level ``outputs:`` block (REQ-PIPELINE-030
    AC-001): the values this pipeline returns when it is invoked as a
    subpipeline. An empty map means the pipeline returns nothing to its
    caller — fire-and-forget composition is valid.

    ``context_fields`` holds the top-level ``context:`` block (REQ-UI-063
    AC-003): a map of declared ``InvocationContext`` field name (one of
    :data:`VALID_CONTEXT_FIELDS`) to its declared mode (currently always
    ``"relevant"``, see :data:`VALID_CONTEXT_MODES`). Each declared field is
    seeded into ``${pipeline.<field>}`` at run time from the run's persisted
    ``invocation_context`` — the same contract a terminal-triggered run
    populates from ambient facts, or the launcher populates from a
    human-supplied form value (server-side, both resolve through
    ``resolve_invocation_context``). An empty map means this pipeline declares
    no context field relevant, so the launcher renders none and no
    ``${pipeline.*}`` seeding beyond ``inputs``/``variables`` occurs.

    ``pack`` is populated by :func:`engine._resolve_binding_for_pipeline`
    (REQ-PLATFORM-046) from :func:`pack_resolution.pack_of_pipeline_path`:
    the bare pack directory name this pipeline was loaded from, or ``None``
    when it lives outside any pack namespace. It is the implicit pack a bare
    (unqualified) ``contract:``, binding-profile or mock-workflow reference
    resolves against, cached here so every runtime consumer of the loaded
    config -- not only the startup-validation call site that first computed
    it -- can resolve a pack-scoped artifact without re-deriving it.
    """

    id: str
    nodes: list[PipelineNode]
    ai_tool: str = ""
    binding_profile: str = "default"
    streaming: bool = False
    thinking_budget_tokens: int = 0
    variables: dict[str, str] = field(default_factory=dict)
    # The ``groups:`` block: group name to parent group name, ``None`` for a group
    # without a parent. A group named only by a node or as a parent has no entry.
    groups: dict[str, str | None] = field(default_factory=dict)
    inputs: dict[str, "PipelineInputConfig"] = field(default_factory=dict)
    declared_config: dict[str, "ConfigSettingDeclaration"] = field(default_factory=dict)
    exercises: ExerciseSet = field(default_factory=ExerciseSet)
    outputs: dict[str, "SubpipelineOutput"] = field(default_factory=dict)
    context_fields: dict[str, str] = field(default_factory=dict)
    confidence_threshold: str | None = None
    schedule: ScheduleConfig | None = None
    watchdog: WatchdogConfig | None = None
    # REQ-PIPELINE-136: the pipeline-level state probe; ``None`` when none is declared.
    state_probe: StateProbeConfig | None = None
    parallel_levels: list[list[str]] = field(default_factory=list)
    pipeline_context: str | None = None
    user_invocable: bool = True
    # REQ-CLI-035: False declines the worktree occupancy lock (see the class docstring).
    worktree_lock: bool = True
    # REQ-PIPELINE-143: the upstream export schema version the instruction text's region
    # markup was generated against; ``None`` means the version this engine implements.
    region_markup_version: int | None = None
    # REQ-CLI-032: one-line purpose and trigger keywords the generated assistant
    # skill lists for a launchable pipeline; absent for a pipeline that declares none.
    description: str | None = None
    keywords: tuple[str, ...] = ()
    # REQ-PIPELINE-117: isolated is the engine default; ``agent_environment_declared``
    # records whether the pipeline named an environment itself, because an
    # explicit ``isolated`` is refused on a tool that cannot isolate while an
    # undeclared default is only refused for a real AI tool.
    agent_environment: AgentEnvironment = AgentEnvironment.ISOLATED
    agent_environment_declared: bool = False
    agent_environment_reason: str | None = None
    # REQ-PIPELINE-085: pipeline-level defaults of the node fields of the same
    # name; ``None`` when the pipeline declares none.
    mcp_servers: tuple[str, ...] | None = None
    instruction_files: tuple[str, ...] | None = None
    context_sources: tuple[str, ...] | None = None
    optional_instruction_files: tuple[str, ...] | None = None
    # REQ-PIPELINE-124: the workspace default (``.artalized/agent-context.yaml``),
    # set by the loader on an isolated pipeline only; the lowest level, below the
    # pipeline's own declaration.
    workspace_context_sources: tuple[str, ...] | None = None
    workspace_instruction_files: tuple[str, ...] | None = None
    # REQ-PIPELINE-120: pipeline-level default of ``PipelineNode.tools``, set
    # only by a project overlay; ``None`` leaves each node on its own value.
    tools: tuple[str, ...] | None = None
    # REQ-PIPELINE-120: the project overlay merged onto this pipeline at load
    # (an ``AppliedOverlay``), or ``None`` when no overlay applied.
    applied_overlay: AppliedOverlay | None = None
    fan_out_regions: dict[str, "FanOutRegion"] = field(default_factory=dict)
    pack: str | None = None
    # REQ-EXTENSION-047: declared generator provenance; ``None`` for a
    # hand-authored pipeline.
    provenance: Provenance | None = None
    # REQ-PIPELINE-088 AC-001/AC-002: pipeline-level default prompt-cache TTL
    # applied to every AI-invoking node that does not declare its own
    # ``cache_ttl:``. ``None`` means no pipeline-level default -- a node
    # with no override gets today's unchanged ambient behavior.
    cache_ttl: CacheTtl | None = None
    # REQ-PIPELINE-095 AC-005: pipeline-level default model tier applied to
    # every AI-invoking node that declares no ``model:`` of its own (and, for
    # a shared/fork node, inherits no base-session model). ``None`` keeps the
    # tool default.
    model: str | None = None
    # REQ-PIPELINE-091: ids of agent nodes classified as single-shot at
    # startup (one model call, no downstream resume). The runner disables
    # prompt caching for exactly these nodes.
    single_shot_agent_ids: frozenset[str] = field(default_factory=frozenset)
    # REQ-PIPELINE-141: the workspace configuration sources the owning pack declares
    # (``None`` when it declares none or the pipeline is in no pack), set by
    # ``validate_pipeline_startup``; and, when a run's resolution is supplied to it,
    # this pipeline's settings as that run resolved them, each with its value and origin.
    config_sources: "ConfigSources | None" = None
    resolved_config: dict[str, "ResolvedSetting"] = field(default_factory=dict)
    # REQ-PIPELINE-153: the repositories each node is granted, keyed by node id, resolved once at
    # startup from the run's declaration; never read from YAML. A node that requests none has no entry.
    repository_access: dict[str, RepositoryAccess] = field(default_factory=dict)
    # REQ-PIPELINE-154: the links the owner made into a project, fixed at run start; every node reaches them.
    owner_links: tuple[OwnerLink, ...] = ()
    # The run whose bounded-retry budget this run spends, set by ``run_pipeline`` and never read
    # from YAML; ``None`` when no recorded run executes the pipeline.
    retry_budget_run_id: str | None = None
