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

import contextvars
import functools
import inspect
import json
import logging
import re
import sys
import threading
import time
from collections import deque
from collections.abc import Callable, Collection, Iterable, Iterator, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager, nullcontext
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import NamedTuple, NoReturn, NotRequired, ParamSpec, TypedDict

import yaml

from .agent_context import (
    AgentContextError,
    resolve_instruction_files,
    resolve_mcp_servers,
    resolve_optional_instruction_files,
    validate_context_source_names,
)
from .assistant_backends import (
    UnknownAssistantBackendError,
    get_backend,
    registered_backend_names,
    resolve_backend_for_execution,
    resolve_messages_api_key,
)
from .assistant_backends.base import BackendCapabilities
from .assistant_backends.messages_batch import BatchParked, get_batch_coordinator
from .audit_model import (
    SPEND_CAP_SKIP_REASON,
    SPEND_ESTIMATE_MISSING_REASON,
    session_estimate,
)
from .binding import (
    Binding,
    BindingValidationError,
    binding_file_path,
    contract_file_path,
    list_binding_profiles,
    load_binding,
    load_contract,
    missing_binding_message,
    pack_manifest_ai_tool,
    resolve_ai_tool,
    resolve_contract_reference,
)
from .branch_cancellation import (
    CANCELLED_FAILURE_REASON,
    BranchCancellation,
    BranchCancelled,
    active_cancellation,
    branch_cancellation_scope,
    cancel_branch,
    raise_if_cancelled,
)
from .cache_lapse import current_time, detect_cache_lapse
from .companion_find import find_companion_directory, resolve_settings_command
from .concurrency_key import declaration_errors, resolve_concurrency_key, run_inputs
from .config_root import config_root, register_workspace
from .config_sources import (
    BOOLEAN_FALSE_SPELLINGS,
    BOOLEAN_TRUE_SPELLINGS,
    ConfigSources,
    ConfigSourcesError,
    ResolvedSetting,
    RunConfigContext,
    allowed_value_texts,
    canonical_value_text,
    is_scalar_list,
    list_text,
    load_config_sources,
    read_source_snapshot,
    refused_override_problem,
    resolve_settings,
    scalar_text,
)
from .contract import (
    ContractValidationError,
    node_artifact,
    validate_workflow_directory,
)
from .cron import validate_cron
from .deploy import (
    ManifestCompatibilityError,
    SupportedBuildIdentity,
    parse_supported_build_identity,
    version_satisfies_range,
)
from .engine_config import (
    MAX_AGENT_OUTPUT_RETRY_BUDGET,
    EngineConfig,
    SandboxSettings,
    load_engine_config,
    load_sandbox_settings,
)
from .engine_settings import (
    ENGINE_SETTING_IDS,
    engine_allowed_values,
    engine_resolved_settings,
    engine_setting_values,
    is_engine_setting_id,
    reserved_prefix_problems,
    settings_in_scope,
)
from .entry_plan import (
    EntryPlan,
    EntryPlanRefused,
    child_scope,
    enters_called_pipeline,
    own_scope,
)
from .execution_root import note_execution_root, surviving_execution_root
from .exercise_broker import broker_socket
from .exercises import load_exercises
from .failure_diagnostic import (
    ASSISTANT_LOGIN_MISSING_MARKER,
    FailureDiagnostic,
    compose_failure_diagnostic,
    render_recovery_prompt_section,
)
from .git_exclude import head_commit
from .identity import (
    IdentityStore,
    InvalidStateTransition,
    NodeRunStatus,
    OnCapReached,
    RunStatus,
    TriggerSource,
)
from .ids import attempt_scope_suffix, watchdog_recovery_node_id
from .invocation_context import InvocationContext
from .model_mapping import load_model_mapping
from .models import (
    AI_INVOKING_NODE_TYPE_NAMES,
    AI_INVOKING_NODE_TYPES,
    BACKPORT_CONTRACT_INPUTS,
    BACKPORT_CONTRACT_OUTPUTS,
    CAPTURED_ENDING_OUTPUT_TYPES,
    DEFAULT_OUTPUT_CHANNEL,
    LEVEL_WORKSPACE,
    VALID_CONTEXT_FIELDS,
    VALID_CONTEXT_MODES,
    VALID_FAN_OUT_CONCURRENCY,
    VALID_FAN_OUT_POLICIES,
    VALID_INPUT_SOURCES,
    VALID_RUN_END_STATUSES,
    VALID_SUBPIPELINE_OUTPUT_SCALARS,
    VALID_WATCH_CONDITION_TYPES,
    WORKSPACE_DEFAULT_FIELDS,
    AgentEnvironment,
    AggregatedOutputRef,
    CacheTtl,
    ConfigSettingDeclaration,
    ConfigValueType,
    ContextMode,
    DeliveryVerdictConfig,
    FanOutConfig,
    FanOutRegion,
    InputRef,
    InvokeConfig,
    ModelSwitch,
    NodeType,
    NonInteractiveOutcome,
    OutputContract,
    OutputDelivery,
    PipelineConfig,
    PipelineInputConfig,
    PipelineInputDescriptor,
    PipelineInputSource,
    PipelineInputType,
    PipelineNode,
    PipelineNodeConfig,
    Provenance,
    RetryBudget,
    RetryConfig,
    RunEndCondition,
    RunEndConfig,
    ScheduleConfig,
    ScriptInterpreter,
    ScriptOutputsConfig,
    SideEffects,
    StartNodeConfig,
    StateProbeConfig,
    SubpipelineOutput,
    WatchCondition,
    WatchdogConfig,
    WatchNodeConfig,
    effective_agent_context_origin,
    effective_context_sources,
    effective_instruction_files,
    effective_mcp_servers,
    effective_optional_instruction_files,
    effective_tools,
)
from .models import (
    short_id_for_storage as _short_id_for_storage,
)
from .models import (
    storage_key as _storage_key,
)
from .models import (
    upstream_storage_key as _upstream_storage_key,
)
from .node_capabilities import (
    PublishBranchRequest,
    is_branch_reference,
    load_capability_policy,
    parse_node_capabilities,
)
from .node_definition_hash import compute_definition_hash, compute_node_identity
from .node_support import (
    read_node_bundle_text,
    resolve_declared_output_schema,
    resolve_instruction_text,
    resolve_node_bundle_text,
)
from .output_schema import (
    OutputField,
    OutputSchemaError,
    OutputValidationError,
    coerce_json_string_values,
    decision_form_to_raw,
    extract_final_message_outputs,
    output_schema_to_raw,
    parse_decision_form,
    parse_output_schema,
    types_compatible,
    validate_decision_form,
    validate_outputs,
)
from .owner_links import (
    RunOwnerLinks,
    owner_link_record,
    owner_links_from_snapshot,
    record_links_left_by_node,
    snapshot_owner_links_at_run_start,
)
from .pack_capability_grants import NO_PACK
from .pack_generator import generating_extensions
from .pack_resolution import (
    PackBuildWaitingError,
    authored_pack_root,
    describe_pipeline_reference_search,
    generated_pack_owner,
    list_pack_names,
    pack_of_pipeline_path,
    pack_roots,
    refuse_stale_pack_namespace,
    resolve_pack_address,
    resolve_pack_file,
    resolve_pack_revision,
    resolve_pack_root,
    resolve_pipeline_reference,
    resolve_prompt_file,
    split_pack_address,
    validate_referenced_packs,
)
from .patched_assets import (
    PATCHABLE_CONTEXT_FILENAME,
    PATCHABLE_CONTRACT_FILENAME,
    PatchedCopyRefused,
    describe_attempted_patch,
    find_patched_copy,
    installed_helper_files,
    installed_own_file,
    node_patched_copy_overlay,
    patched_copy_run_id,
    repair_finding_path,
)
from .pipeline_overlay import (
    PipelineOverlayError,
    apply_project_overlay,
    with_overlay_snapshot,
)
from .prompt_regions import (
    SOURCE_ADDITIONAL_CONTEXT,
    SOURCE_BUNDLE,
    SOURCE_PROMPT,
    SOURCE_REFERENCE,
    PromptRegionError,
    ResolvedText,
    combine_records,
    markup_version_problem,
    unbalanced_fence_warning,
    validate_text,
)
from .replay_snapshot import SnapshotSeed, capture_workspace_diff
from .repositories import RepositoryDeclarationError
from .repository_binding import (
    RunRepositories,
    bind_repository_access,
    grants_for_pipeline,
    node_reach_scope,
    node_repository_access,
    pipeline_reach_scope,
    snapshot_repair_tree_declaration,
)
from .repository_types import OwnerLink, ReachScope, RepositoryAccess
from .resolved_config_file import write_resolved_config
from .retry_budget import RetryBudgetError, budget_record, resolve_budget, run_budget_values
from .retry_record import (
    BRANCH_FRESH_ROUND_KEY,
    BranchAttempts,
    branch_attempts_scope,
    branch_key_prefix,
    clear_retries_used,
    read_retries_used,
    store_retries_used,
)
from .run_continuation import (
    ASSUMED,
    FAN_OUT_DEFINITION_HASH_KEY,
    BranchRetryState,
    BranchReuse,
    ContinuationContext,
    ContinuationScopePlan,
    Decision,
    ReusableBranch,
    effective_source_run_id,
    load_continuation_context,
    note_working_directory,
    retry_budget_run_id,
    seed_continuation_scope,
)
from .run_control import (
    RunControlCell,
    RunEndedFailure,
    branch_control_scope,
    declare_run_ending,
    declared_run_ending,
    join_branch_controls,
    run_is_non_interactive,
    take_declared_run_ending,
    with_run_control_scope,
)
from .run_origin import read_workspace_origin_url
from .run_session_store import restore_session_store
from .runner import (
    DEFAULT_HITL_DB_PATH,
    TYPED_OUTPUT_SINK_KEY,
    InterpolatedInputTooLargeError,
    NodeExecutionError,
    ScriptNodeExitError,
    _certainly_needed_output_keys,
    create_review_hitl_item,
    execute_node,
    granted_capability_summary,
    records_sessions,
    register_cache_lapse,
    resolve_interpolated_inputs,
    run_scratch_root,
    stub_run_active,
    stub_run_branch_override,
    take_conveyed_credentials,
    take_permission_denials,
    wait_for_review_outcome,
)
from .sandbox import SandboxUnavailableError, require_sandbox_available
from .script_interpreter import ProbeCache, platform_import_refusal, script_file
from .single_shot_routing import SingleShotRoute, resolve_single_shot_route
from .startup_memo import active_startup_memo, file_version
from .state import SQLiteStateStore, VariableSizeError, infer_variable_type
from .stream import OutputChunk, StreamRegistry
from .watchdog_repair import (
    INTEGRATION_FINDING_INPUT,
    REPAIR_INPUT_NAMES,
    REPAIR_REASON_OUTPUT,
    REPAIR_VERDICT_FINAL,
    REPAIR_VERDICT_OUTPUT,
    FailedNodeEvidence,
    bounded_text,
    build_repair_inputs,
    read_node_reference,
    read_node_reference_markup,
)
from .when_expr import (
    WhenExpression,
    WhenExpressionError,
    bind_config_clauses,
    evaluate_node_when_expression,
    evaluate_when_expression,
    holds_on_suppressed_producer,
    parse_when_expression,
    validate_node_when_expression,
    validate_when_expression,
)
from .workspace_agent_context import (
    WorkspaceAgentContextError,
    apply_workspace_agent_context,
)
from .workspace_agent_context import (
    display_path as workspace_agent_context_display_path,
)
from .workspace_change import tracker_for as workspace_change_tracker_for

logger = logging.getLogger(__name__)

_VALID_NODE_TYPES = {t.value for t in NodeType}

# REQ-PIPELINE-021: the project config file whose top-level keys the ``when``
# gate reads. Located under the definition workspace's ``.artalized/`` folder.
_PROJECT_CONFIG_RELPATH = ("config.json",)

# Regex matching every ${...} interpolation token in a string.
_EXPR_RE = re.compile(r"\$\{([^}]+)\}")

# The same token, matched whole (the group-0 text is a complete ``${...}`` expression).
_EXPR_TOKEN_RE = re.compile(r"\$\{[^}]+\}")

# Valid top-level scope prefixes for ${...} expressions (REQ-PIPELINE-028 AC-003).
# "config" added by REQ-PIPELINE-055 AC-004 for the dedicated configuration-file scope.
_VALID_SCOPES = frozenset({"pipeline", "nodes", "item", "config"})

# Iteration-scope names that a fan-out ``as:`` alias may not shadow
# (REQ-PIPELINE-031 AC-005): the reserved expression scopes plus ``item``.
_RESERVED_ITERATION_SCOPES = frozenset({"pipeline", "nodes", "item"})

# Synthetic node id used to route the pipeline-level ``outputs:`` block through
# the shared expression validator. Angle brackets keep it outside the short-ID
# alphabet, so it can never collide with a real node id in an error message.
_OUTPUTS_CARRIER_ID = "<pipeline outputs>"

# Parametrised list type used by a subpipeline ``outputs:`` entry bound to a
# fan-out aggregated output (REQ-PIPELINE-030 AC-003a): ``list[<inner_type>]``.
_LIST_TYPE_RE = re.compile(r"^list\[([a-z]+)\]$")

# A fan-out aggregation expression: ``${nodes.<inner_id>.<output_key>}[]`` — the
# trailing ``[]`` marks "collect across branches into an ordered list"
# (REQ-PIPELINE-031 AC-001). Capture group 1 is the inner short ID, group 2 the
# output key.
_AGGREGATION_RE = re.compile(r"^\$\{nodes\.([^.}]+)\.([^}]+)\}\[\]$")


# REQ-PIPELINE-029 AC-002: detect duplicate dict keys in the YAML *before*
# safe_load silently collapses them into a single entry. A custom loader
# overrides the default mapping constructor with one that raises on repeated
# keys, surfacing alias collisions inside ``nodes:`` (and elsewhere) at parse
# time instead of letting registration accept whichever entry was written
# last. The constructor reports the YAML line of the offending key so that a
# duplicate inside (say) an ``input:`` block is not misread as a duplicate
# node short ID.
def _construct_mapping_no_dups(
    loader: yaml.SafeLoader,
    node: yaml.MappingNode,
    deep: bool = False,
) -> dict:
    loader.flatten_mapping(node)
    seen: set[str] = set()
    result: dict = {}
    for key_node, value_node in node.value:
        key = loader.construct_object(key_node, deep=deep)
        if key in seen:
            line = getattr(getattr(key_node, "start_mark", None), "line", None)
            location = f" at line {line + 1}" if line is not None else ""
            raise PipelineStartupError(
                f"Pipeline cannot start — duplicate key '{key}'{location} in YAML mapping"
            )
        seen.add(key)
        result[key] = loader.construct_object(value_node, deep=deep)
    return result


class _NoDuplicatesLoader(yaml.SafeLoader):
    pass


_NoDuplicatesLoader.add_constructor(
    yaml.resolver.BaseResolver.DEFAULT_MAPPING_TAG,
    _construct_mapping_no_dups,
)


# REQ-PIPELINE-029: node key format rules.
# Short IDs are author-chosen, lower-snake-case, max 64 characters.
# UUID-as-dict-key form (pre-REQ-PIPELINE-029) is rejected at registration.
_UUID_RE = re.compile(
    r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$",
    re.IGNORECASE,
)
_SHORT_ID_RE = re.compile(r"^[a-z][a-z0-9_]*$")
_MAX_SHORT_ID_LEN = 64
_RESERVED_NODE_IDS = frozenset({"pipeline", "nodes", "item", "start", "end"})


def _build_node_output_detail(
    node: "PipelineNode",
    output: str,
    criteria: str | None,
    raw_output: tuple[str, str] | None = None,
    *,
    recovered_by_watchdog: bool = False,
    watchdog_confidence: float | None = None,
    patched_copy: dict[str, object] | None = None,
    repair_finding: dict[str, object] | None = None,
    captured_ending: "RunEndConfig | None" = None,
) -> str | None:
    """Build the JSON `output_detail` blob persisted on a node_run completion.

    REQ-PIPELINE-057: the monitor renders type-specific detail beyond the plain
    `output` text. The blob always records `kind` so the UI can choose a
    renderer without re-deriving the node type. Per-kind extras:

    - agent_router: `selected_channel` (the chosen branch key, == `output`) plus the
      `criteria` the node evaluated (its resolved `additional_context`), so the
      panel can show *why* a branch was taken, not only which one.
    - script: `kind` marker so the UI labels the text as
      combined stdout/stderr (the executor returns them concatenated). For a
      *routing* script node (one with an ``outputs_config``) the node's
      ``output`` is the matched routing-channel key, NOT the script's
      stdout/stderr — so the blob additionally records the real ``stdout`` and
      ``stderr`` (from *raw_output*) plus the matched ``routed_channel``. The
      UI then shows the actual script output and the routed channel, rather
      than mislabelling the channel key under "STDOUT:" (bug-001).
    - agent: `transcript` marker so the UI renders the produced output as a
      workflow transcript.
    - pipeline declaring ``capture_ending`` (REQ-PIPELINE-135 AC-004): `kind`
      ``pipeline`` plus ``captured_ending`` -- the callee's ``end_status`` and
      ``end_message`` when the callee ended with a captured status, ``null`` when
      the callee completed -- so a reader tells a captured ending from a completed
      callee. A ``pipeline`` node without ``capture_ending`` records nothing.

    Args:
        node: The completed node.
        output: The node's persisted output. For routing script and agent_router nodes
            this is the matched channel/branch key, not raw text.
        criteria: The agent_router node's evaluated criteria (resolved
            ``additional_context``), or ``None``.
        raw_output: ``(stdout, stderr)`` captured from a routing script node's
            execution, or ``None`` for plain script nodes and non-script kinds.
        recovered_by_watchdog: REQ-PIPELINE-060 AC-004 -- when ``True``, this
            node's terminal failure was recovered by the Agent Watchdog. The
            durable ``recovered_by_watchdog`` key is merged into the blob
            regardless of node type (creating a minimal ``{"kind": "recovered"}``
            blob for a type this function otherwise returns ``None`` for), so
            the run is never indistinguishable from a clean one.
        watchdog_confidence: bug-001 -- the confidence score the recovery
            skill signaled via `signal_confidence`, merged in as
            ``watchdog_confidence`` alongside the boolean marker so a human
            or downstream node inspecting a recovered node_run can see the
            actual score the watchdog trusted, not only that recovery
            happened. Ignored when ``recovered_by_watchdog`` is ``False``.
        patched_copy: REQ-PIPELINE-097 AC-003 -- when the node was recovered by
            a re-run from a run-scoped patched copy of its assets, the copy's
            reference (``PatchedCopy.reference()``: its run-scoped path and the
            files it replaced), merged in as ``patched_copy`` next to the
            recovered marker so the substitution is never invisible. Ignored
            when ``recovered_by_watchdog`` is ``False``.
        repair_finding: REQ-PIPELINE-123 -- when a pipeline-bound recovery passed
            its patched re-run and the repair pipeline wrote a finding, and the
            watchdog block names an ``integration`` pipeline, the finding's path
            and the declared integration pipeline, merged in as
            ``repair_finding`` so the server can start the integration run for
            it. Ignored when ``recovered_by_watchdog`` is ``False``.

    Returns a JSON string, or ``None`` when there is nothing type-specific to
    record (the plain `output` already suffices).
    """
    detail: dict[str, object] | None
    if node.type == NodeType.AGENT_ROUTER:
        detail = {"kind": "agent_router", "selected_channel": output}
        if criteria:
            detail["criteria"] = criteria
    elif node.type == NodeType.SCRIPT:
        detail = {"kind": "script"}
        # Routing script node: `output` is the matched channel key, so surface
        # the real stdout/stderr and the routed channel instead.
        if node.outputs_config is not None and raw_output is not None:
            stdout, stderr = raw_output
            detail["stdout"] = stdout
            detail["stderr"] = stderr
            detail["routed_channel"] = output
    elif node.type == NodeType.AGENT:
        detail = {"kind": "agent"}
    elif node.type == NodeType.PIPELINE and node.capture_ending is not None:
        detail = {
            "kind": "pipeline",
            "captured_ending": (
                {"end_status": captured_ending.status, "end_message": captured_ending.message}
                if captured_ending is not None
                else None
            ),
        }
    elif recovered_by_watchdog:
        detail = {"kind": "recovered"}
    else:
        detail = None

    if not recovered_by_watchdog:
        return json.dumps(detail) if detail is not None else None
    detail = detail or {}
    detail["recovered_by_watchdog"] = True
    if watchdog_confidence is not None:
        detail["watchdog_confidence"] = watchdog_confidence
    if patched_copy is not None:
        detail["patched_copy"] = patched_copy
    if repair_finding is not None:
        detail["repair_finding"] = repair_finding
    return json.dumps(detail)


def _emit_declarative_headline(
    headline: str,
    runtime_variables: dict[str, str],
    node_output_resolver: Callable[[str, str], str],
    identity_store: "IdentityStore | None",
    run_id: str | None,
    node_run_id: str,
    registry: StreamRegistry | None,
    runtime_config: dict[str, str] | None = None,
) -> None:
    """Emit a node's declarative ``headline:`` on its output chunk channel.

    Called once when the node starts. Variable interpolation is resolved with
    the same resolver as ``input:`` values; a resolution failure degrades to
    the raw template text rather than failing the node — the headline is
    presentation metadata and must never abort execution. The resolved line is
    persisted as a ``headline`` stream chunk (ordered and replayed with the
    node's other chunks) and emitted to the live registry, wire-identical to a
    line appended to the runtime headline file.
    """
    resolved = headline
    if _extract_expressions(headline):
        try:
            resolved = resolve_expression(
                headline,
                runtime_variables,
                node_output_resolver,
                runtime_config=runtime_config,
            )
        except Exception:
            resolved = headline
    # An interpolated variable (commonly a node output) may be multi-line, but
    # a headline chunk must stay single-line so the CLI's one-line-per-node
    # progress format holds and both emission paths stay wire-identical with
    # the runtime tailer's per-line behavior (AC-004/AC-005). Collapse
    # newlines by joining non-empty stripped lines with a space.
    if "\n" in resolved:
        resolved = " ".join(line.strip() for line in resolved.splitlines() if line.strip())
    if identity_store is not None and run_id is not None:
        try:
            identity_store.append_output_chunk(
                node_run_id, run_id, None, resolved, stream="headline"
            )
        except Exception as exc:  # pragma: no cover - defensive
            print(
                f"warning: failed to persist headline for node run {node_run_id}: {exc}",
                file=sys.stderr,
            )
    if registry is not None and run_id is not None:
        registry.emit(
            OutputChunk(
                run_id=run_id,
                node_run_id=node_run_id,
                text=resolved,
                stream="headline",
            )
        )


def _parse_delivery_verdict(node_id: str, raw: object) -> DeliveryVerdictConfig | None:
    """Parse a node's ``delivery_verdict:`` mapping (REQ-PIPELINE-112), or ``None`` when absent."""
    if raw is None:
        return None
    if not isinstance(raw, dict):
        raise ValueError(
            f"node '{node_id}': 'delivery_verdict' must be a mapping with 'output' and 'reason'"
        )
    missing = {"output", "reason"} - set(raw)
    if missing:
        raise ValueError(
            f"node '{node_id}': 'delivery_verdict' is missing required key(s) {sorted(missing)}"
        )
    extra = set(raw) - {"output", "reason"}
    if extra:
        raise ValueError(
            f"node '{node_id}': 'delivery_verdict' has unexpected key(s) {sorted(extra)}"
        )
    for key in ("output", "reason"):
        value = raw[key]
        if not isinstance(value, str) or not value.strip():
            raise ValueError(
                f"node '{node_id}': 'delivery_verdict.{key}' must be a non-empty string naming "
                f"one of the node's declared outputs"
            )
    return DeliveryVerdictConfig(output=raw["output"].strip(), reason=raw["reason"].strip())


def _parse_run_end_condition(node_id: str, raw: object, key: str) -> RunEndCondition:
    """Parse an ``ends_run.when:`` condition over the node's own outcome (REQ-PIPELINE-127 AC-001/AC-002).

    Exactly one of ``channel`` (the routing channel the exit signal selected) and
    ``output`` with ``equals`` (a typed output holding a value) is declared.
    Structural checks only; that the channel or output belongs to the node, and
    that the value fits the output's type, is ``_validate_run_end_condition`` at startup.
    """
    if not isinstance(raw, dict):
        raise ValueError(
            f"node '{node_id}': '{key}' must be a mapping with 'channel', or 'output' and "
            f"'equals'; got {type(raw).__name__}"
        )
    extra = set(raw) - {"channel", "output", "equals"}
    if extra:
        raise ValueError(f"node '{node_id}': '{key}' has unexpected key(s) {sorted(extra)}")
    if ("channel" in raw) == ("output" in raw):
        raise ValueError(
            f"node '{node_id}': '{key}' declares exactly one of 'channel' and 'output'"
        )
    if "channel" in raw:
        channel = raw["channel"]
        if "equals" in raw:
            raise ValueError(f"node '{node_id}': '{key}.equals' is valid with 'output' only")
        if not isinstance(channel, str) or not channel.strip():
            raise ValueError(f"node '{node_id}': '{key}.channel' must be a non-empty string")
        return RunEndCondition(channel=channel.strip())
    output = raw["output"]
    if not isinstance(output, str) or not output.strip():
        raise ValueError(f"node '{node_id}': '{key}.output' must be a non-empty string")
    if "equals" not in raw or raw["equals"] is None:
        raise ValueError(f"node '{node_id}': '{key}.output' needs '{key}.equals' with a value")
    return RunEndCondition(output=output.strip(), equals=raw["equals"])


def _parse_run_end(
    node_id: str, raw: object, key: str, allow_condition: bool = False
) -> RunEndConfig:
    """Parse one ``{status, message}`` run-ending declaration (REQ-PIPELINE-126 AC-004).

    Structural checks only; that the declaring node can carry it is
    ``_validate_run_control_fields`` at startup. ``allow_condition`` admits the
    ``when:`` condition (REQ-PIPELINE-127), which a node's own ``ends_run`` carries
    and a gate's ``non_interactive.ends_run`` does not.
    """
    if not isinstance(raw, dict):
        raise ValueError(
            f"node '{node_id}': '{key}' must be a mapping with 'status' and 'message'; "
            f"got {type(raw).__name__}"
        )
    missing = {"status", "message"} - set(raw)
    if missing:
        raise ValueError(f"node '{node_id}': '{key}' is missing required key(s) {sorted(missing)}")
    allowed_keys = {"status", "message", "when"} if allow_condition else {"status", "message"}
    extra = set(raw) - allowed_keys
    if extra:
        raise ValueError(f"node '{node_id}': '{key}' has unexpected key(s) {sorted(extra)}")
    status = raw["status"]
    if not isinstance(status, str) or status not in VALID_RUN_END_STATUSES:
        raise ValueError(
            f"node '{node_id}': '{key}.status' must be one of "
            f"{sorted(VALID_RUN_END_STATUSES)}; got {status!r}"
        )
    message = raw["message"]
    if not isinstance(message, str) or not message.strip():
        raise ValueError(f"node '{node_id}': '{key}.message' must be a non-empty string")
    condition = (
        _parse_run_end_condition(node_id, raw["when"], f"{key}.when") if "when" in raw else None
    )
    return RunEndConfig(status=status, message=message.strip(), when=condition)


def _parse_ends_run(node_id: str, raw: object) -> RunEndConfig | None:
    """Parse a node's ``ends_run:`` mapping, or ``None`` when absent."""
    if raw is None:
        return None
    return _parse_run_end(node_id, raw, "ends_run", allow_condition=True)


def _parse_capture_ending(node_id: str, raw: object) -> tuple[str, ...] | None:
    """Parse a node's ``capture_ending:`` list, or ``None`` when absent (REQ-PIPELINE-135 AC-001).

    Structural checks only (a list of strings); that the declaring node is a
    ``pipeline`` node outside a fan-out region and that every status is a valid
    end status is ``_validate_capture_ending`` at startup.
    """
    if raw is None:
        return None
    if not isinstance(raw, list) or not all(isinstance(item, str) for item in raw):
        raise ValueError(
            f"node '{node_id}': 'capture_ending' must be a list of end statuses; "
            f"got {type(raw).__name__}"
        )
    return tuple(raw)


def _parse_non_interactive(node_id: str, raw: object) -> NonInteractiveOutcome | None:
    """Parse a gate's ``non_interactive:`` outcome, or ``None`` when absent (REQ-PIPELINE-126 AC-003).

    Exactly one of ``outputs`` (the gate continues with those values) and
    ``ends_run`` (the gate ends the run) is declared.
    """
    if raw is None:
        return None
    if not isinstance(raw, dict):
        raise ValueError(
            f"node '{node_id}': 'non_interactive' must be a mapping with 'outputs' or "
            f"'ends_run'; got {type(raw).__name__}"
        )
    extra = set(raw) - {"outputs", "ends_run"}
    if extra:
        raise ValueError(
            f"node '{node_id}': 'non_interactive' has unexpected key(s) {sorted(extra)}"
        )
    if ("outputs" in raw) == ("ends_run" in raw):
        raise ValueError(
            f"node '{node_id}': 'non_interactive' declares exactly one of 'outputs' and 'ends_run'"
        )
    if "ends_run" in raw:
        return NonInteractiveOutcome(
            ends_run=_parse_run_end(node_id, raw["ends_run"], "non_interactive.ends_run")
        )
    outputs = raw["outputs"]
    if not isinstance(outputs, dict) or not outputs:
        raise ValueError(
            f"node '{node_id}': 'non_interactive.outputs' must be a non-empty mapping of "
            f"output key to value"
        )
    return NonInteractiveOutcome(outputs={str(key): value for key, value in outputs.items()})


def _parse_working_directory(node_id: str, raw: dict[str, object]) -> str | None:
    """Parse an agent node's ``working_directory:`` expression (REQ-PIPELINE-126 AC-005)."""
    value = raw.get("working_directory")
    if value is None:
        return None
    if not isinstance(value, str) or not value.strip():
        raise ValueError(
            f"node '{node_id}': 'working_directory' must be a non-empty string "
            f"(a path or a '${{...}}' expression)"
        )
    return value.strip()


def _parse_reference(node_id: str, raw: dict[str, object], node_type: NodeType) -> str | None:
    """Parse a script node's ``reference:`` document address (REQ-PIPELINE-125 AC-001).

    The value is a pack address or a workspace-relative path to a Markdown file, resolved at
    startup. An absolute path or a parent segment is refused so the address can never reach a
    file outside the pack or workspace it names.
    """
    value = raw.get("reference")
    if value is None:
        return None
    if node_type != NodeType.SCRIPT:
        raise ValueError(
            f"node '{node_id}': 'reference' is valid on 'script' nodes only; "
            f"got type '{node_type.value}'"
        )
    if not isinstance(value, str) or not value.strip():
        raise ValueError(
            f"node '{node_id}': 'reference' must be a non-empty string naming a Markdown file"
        )
    address = value.strip()
    relative = split_pack_address(address)
    relative_parts = relative[1] if relative is not None else Path(address).parts
    if not address.endswith(".md"):
        raise ValueError(f"node '{node_id}': 'reference' '{address}' must name a '.md' file")
    if Path(address).is_absolute() or ".." in relative_parts:
        raise ValueError(
            f"node '{node_id}': 'reference' '{address}' must be pack-relative, with no absolute "
            f"path and no '..' segment"
        )
    return address


#: Node types that may end the run or ask a human, and the one that may start elsewhere.
_RUN_CONTROL_NODE_TYPES: frozenset[NodeType] = frozenset({NodeType.SCRIPT, NodeType.AGENT})


def _validate_literal_working_directory(
    node: PipelineNode, workspace_root: Path, errors: list[str]
) -> None:
    """Refuse a literal absolute ``working_directory`` outside the workspace at startup.

    An expression, or a relative path, is resolved against the run when the node
    starts, and checked then; only a fixed absolute path can be judged now.
    """
    value = node.working_directory
    if value is None or _extract_expressions(value) or not Path(value).is_absolute():
        return
    directory = Path(value).resolve()
    root = workspace_root.resolve()
    if directory != root and root not in directory.parents:
        errors.append(
            f"node '{node.id}': 'working_directory' '{value}' is outside the workspace '{root}'"
        )


def _validate_run_control_fields(
    node: PipelineNode,
    config: PipelineConfig,
    workspace_root: Path,
    errors: list[str],
) -> None:
    """Refuse a misplaced ``ends_run:``, ``non_interactive:`` or ``working_directory:`` at startup.

    REQ-PIPELINE-126 AC-003/AC-004/AC-005. The three fields are declared on the
    node types that can carry them, outside a fan-out branch (a branch is one of
    many runs of the same node, so it cannot end the run or take one outcome),
    and a non-interactive ``outputs:`` outcome must satisfy the gate's own typed
    output schema, so the downstream nodes that read it see a valid value.
    """
    in_region = _innermost_region_for(node.id, config.fan_out_regions) is not None
    if node.ends_run is not None:
        if node.type not in _RUN_CONTROL_NODE_TYPES:
            errors.append(
                f"node '{node.id}': 'ends_run' is valid on 'script' and 'agent' nodes only; "
                f"got type '{node.type.value}'"
            )
        if in_region:
            errors.append(
                f"node '{node.id}': 'ends_run' is not valid inside a fan-out branch, which "
                f"runs once per item"
            )
        if node.ends_run.when is not None and node.type in _RUN_CONTROL_NODE_TYPES:
            _validate_run_end_condition(node, node.ends_run.when, workspace_root, errors)
    if node.working_directory is not None:
        if node.type not in (NodeType.AGENT, NodeType.PIPELINE):
            errors.append(
                f"node '{node.id}': 'working_directory' is valid on 'agent' and 'pipeline' nodes "
                f"only; got type '{node.type.value}'"
            )
        _validate_literal_working_directory(node, workspace_root, errors)
    outcome = node.non_interactive
    if outcome is None:
        return
    asks_a_human = node.type == NodeType.REVIEW or (
        node.type in _RUN_CONTROL_NODE_TYPES and node.interactive
    )
    if not asks_a_human:
        errors.append(
            f"node '{node.id}': 'non_interactive' is valid on a gate only -- a 'review' node "
            f"or an 'interactive: true' script or agent node"
        )
        return
    if in_region:
        errors.append(
            f"node '{node.id}': 'non_interactive' is not valid inside a fan-out branch, which "
            f"runs once per item"
        )
    if not outcome.outputs:
        return
    if node.type == NodeType.REVIEW:
        errors.append(
            f"node '{node.id}': a 'review' node returns its producer's output, so its "
            f"non-interactive outcome is 'ends_run', not 'outputs'"
        )
        return
    declared_schema = _resolve_node_output_schema(node, workspace_root)
    unknown = sorted(set(outcome.outputs) - set(declared_schema))
    if unknown:
        errors.append(
            f"node '{node.id}': 'non_interactive.outputs' names {unknown}, which the node does "
            f"not declare as outputs; declared: {sorted(declared_schema)}"
        )
        return
    # An ``outputs.<name>: stdout`` entry is the text the node's run prints, which a gate that
    # does not run has none of: it reads empty (``_take_non_interactive_outcome``), so it is
    # not asked of the declared outcome.
    schema = {
        key: spec for key, spec in declared_schema.items() if key not in node.stdout_output_keys
    }
    try:
        validate_outputs(schema, dict(outcome.outputs), node.id)
    except OutputValidationError as exc:
        errors.append(
            f"node '{node.id}': 'non_interactive.outputs' does not satisfy the node's output "
            f"schema: {exc}"
        )


def _validate_capture_ending(
    node: PipelineNode,
    config: PipelineConfig,
    nested: PipelineConfig | None,
    errors: list[str],
) -> None:
    """Refuse a misplaced or malformed ``capture_ending:`` at startup (REQ-PIPELINE-135 AC-003).

    The property is declared on a ``pipeline`` node outside a fan-out region (a
    branch is one of many runs of the same node, so it cannot take one ending),
    lists at least one end status, every status is one ``ends_run`` accepts, and
    the callee declares no output named like one of the three outputs the node
    gains, which one value would silently shadow.
    """
    if node.capture_ending is None:
        return
    if node.type != NodeType.PIPELINE:
        errors.append(
            f"node '{node.id}': 'capture_ending' is valid on 'pipeline' nodes only; "
            f"got type '{node.type.value}'"
        )
        return
    if _innermost_region_for(node.id, config.fan_out_regions) is not None:
        errors.append(
            f"node '{node.id}': 'capture_ending' is not valid inside a fan-out region, "
            f"whose branches run the node once per item"
        )
    if not node.capture_ending:
        errors.append(
            f"node '{node.id}': 'capture_ending' must list at least one end status out of "
            f"{sorted(VALID_RUN_END_STATUSES)}"
        )
    unknown = sorted(set(node.capture_ending) - VALID_RUN_END_STATUSES)
    if unknown:
        errors.append(
            f"node '{node.id}': 'capture_ending' names unknown end status {unknown}; "
            f"valid end statuses: {sorted(VALID_RUN_END_STATUSES)}"
        )
    if nested is not None:
        for name in sorted(set(nested.outputs) & set(CAPTURED_ENDING_OUTPUT_TYPES)):
            errors.append(
                f"node '{node.id}': subpipeline '{nested.id}' declares an output named "
                f"'{name}', which 'capture_ending' reserves for the callee's ending; rename "
                f"the callee's output"
            )


def _validate_run_end_condition(
    node: PipelineNode,
    condition: RunEndCondition,
    workspace_root: Path,
    errors: list[str],
) -> None:
    """Refuse an ``ends_run.when:`` that does not read the node's own outcome (REQ-PIPELINE-127 AC-002).

    A ``channel`` must be one the node's routing block declares; an ``output``
    must be one of the node's typed outputs and ``equals`` a value of its type.
    A node with neither a routing block nor typed outputs has no outcome to
    condition on.
    """
    channels = _declared_output_names(node.outputs_config) if node.outputs_config else set()
    try:
        schema = _resolve_node_output_schema(node, workspace_root)
    except BindingValidationError:
        return
    if not channels and not schema:
        errors.append(
            f"node '{node.id}': 'ends_run.when' needs a routing block or typed outputs to read, "
            f"and this node declares neither"
        )
        return
    if condition.channel is not None:
        if condition.channel not in channels:
            errors.append(
                f"node '{node.id}': 'ends_run.when.channel' names '{condition.channel}', which "
                f"the node's routing block does not declare; declared: {sorted(channels)}"
            )
        return
    field = schema.get(condition.output)
    if field is None:
        errors.append(
            f"node '{node.id}': 'ends_run.when.output' names '{condition.output}', which the "
            f"node does not declare as an output; declared: {sorted(schema)}"
        )
        return
    try:
        validate_outputs({condition.output: field}, {condition.output: condition.equals}, node.id)
    except OutputValidationError as exc:
        errors.append(
            f"node '{node.id}': 'ends_run.when.equals' does not fit the type of output "
            f"'{condition.output}': {exc}"
        )


def _validate_delivery_verdict(
    node: PipelineNode,
    config: PipelineConfig,
    workspace_root: Path,
    errors: list[str],
) -> None:
    """Refuse a malformed ``delivery_verdict:`` declaration at startup (REQ-PIPELINE-112).

    The verdict output must be one of the node's own declared outputs and an
    ``enum`` of exactly ``pass`` / ``fail``; the reason output must be a
    declared ``string``. A second deciding node is refused on the later of the
    two, so the message names both.
    """
    declaration = node.delivery_verdict
    if declaration is None:
        return
    deciding_nodes = [candidate.id for candidate in config.nodes if candidate.delivery_verdict]
    if len(deciding_nodes) > 1 and node.id != deciding_nodes[0]:
        errors.append(
            f"node '{node.id}': 'delivery_verdict' is already declared by node "
            f"'{deciding_nodes[0]}'; a pipeline has exactly one node deciding delivery"
        )
        return
    try:
        output_schema = _resolve_node_output_schema(node, workspace_root)
    except BindingValidationError:
        return
    verdict_field = output_schema.get(declaration.output)
    if verdict_field is None:
        errors.append(
            f"node '{node.id}': 'delivery_verdict.output' names '{declaration.output}', which "
            f"is not a declared output of this node"
        )
    elif verdict_field.type != "enum" or {str(value) for value in verdict_field.values} != {
        "pass",
        "fail",
    }:
        errors.append(
            f"node '{node.id}': 'delivery_verdict.output' '{declaration.output}' must be an enum "
            f"of exactly 'pass' and 'fail'"
        )
    reason_field = output_schema.get(declaration.reason)
    if reason_field is None:
        errors.append(
            f"node '{node.id}': 'delivery_verdict.reason' names '{declaration.reason}', which "
            f"is not a declared output of this node"
        )
    elif reason_field.type != "string":
        errors.append(
            f"node '{node.id}': 'delivery_verdict.reason' '{declaration.reason}' must be a "
            f"string output"
        )


def _resolve_delivery_verdict_failure(
    config: PipelineConfig,
    completed_node_ids: set[str],
    node_output_resolver: Callable[[str, str], str | None],
) -> str | None:
    """Return "<node>: <reason>" when the deciding node's verdict fails, else ``None`` (REQ-PIPELINE-112).

    A deciding node that never ran (its branch was not taken, or a gate
    pruned it) reported no verdict, so the run delivers as it always did. A
    verdict that is anything other than ``pass`` is a failure: a node that
    cannot say it met its bar has not met it.
    """
    deciding = next((node for node in config.nodes if node.delivery_verdict is not None), None)
    if deciding is None or deciding.id not in completed_node_ids:
        return None
    declaration = deciding.delivery_verdict
    verdict = (node_output_resolver(deciding.id, declaration.output) or "").strip()
    if verdict == "pass":
        return None
    reason = (node_output_resolver(deciding.id, declaration.reason) or "").strip()
    if verdict != "fail":
        reason = f"verdict output '{declaration.output}' reported {verdict!r}, not 'pass' or 'fail'"
    return f"{deciding.id}: {reason or 'no reason reported'}"


def _resolve_run_result(
    config: PipelineConfig,
    completed_outputs: list[tuple[str, str | None]],
    edge_taken_producers: set[str],
) -> str | None:
    """Resolve the run result from this invocation's traversal.

    The run result is the output of the ``result: true`` node run(s) actually
    traversed. Several nodes may be marked — one per terminal path is the
    expected shape — and at most one terminal path is traversed per run. A
    pipeline declaring none falls back to the traversed sink node runs (those
    with no traversed outgoing edge) in completion order, so existing
    pipelines work unmodified. Start/watch nodes are structural and never
    contribute to the fallback. Returns ``None`` when no chosen node produced
    output — the run then records no result rather than an empty block.
    """
    node_map = {n.id: n for n in config.nodes}
    chosen = {
        node_id
        for node_id, _ in completed_outputs
        if (node := node_map.get(node_id)) is not None and node.result
    }
    if not chosen:
        chosen = {
            node_id
            for node_id, _ in completed_outputs
            if node_id not in edge_taken_producers
            and (node := node_map.get(node_id)) is not None
            and node.type not in (NodeType.START, NodeType.WATCH)
        }
    parts = [output for node_id, output in completed_outputs if node_id in chosen and output]
    if not parts:
        return None
    return "\n\n".join(parts)


def _captured_failure_output(
    script_output_sink: dict[str, str],
) -> tuple[str | None, str | None]:
    """Build the (output, output_detail) pair for a failed script node.

    REQ-UI-058 bug-013: a script that writes diagnostic output before its
    process dies is otherwise lost -- ``NodeExecutionError`` embeds the
    captured stdout/stderr only in the exception message string, which is
    never persisted on the node_run. Mirrors the success-path script
    ``output_detail`` shape (``kind: script``) so the monitor pane renders a
    failed node's captured output the same way it renders a completed one.

    Returns ``(None, None)`` when the executor never populated the sink
    (e.g. the failure happened before the script ran, or the node is not a
    script node).
    """
    if "stdout" not in script_output_sink and "stderr" not in script_output_sink:
        return None, None
    stdout = script_output_sink.get("stdout", "")
    stderr = script_output_sink.get("stderr", "")
    return stdout + stderr, json.dumps({"kind": "script", "stdout": stdout, "stderr": stderr})


_MAX_CAPTURED_STDERR_LEN = 2000

_STDERR_ELISION_MARKER = "... [earlier stderr elided]\n"


def _stderr_tail(stderr: str) -> str:
    """Return a bounded trailing slice of a failed node's captured stderr.

    The *tail* is kept rather than the head: a script that logs progress before
    dying puts the actual error on its last lines, so head-truncation would
    discard exactly the text an operator needs. The shared
    `identity.py:_sanitize_failure_message` cap that guards the final write is
    head-preserving and applies to every failure_reason writer, so bounding the
    stderr fragment here (before composition) is what makes the surviving
    portion the useful one.
    """
    trimmed = stderr.strip()
    if len(trimmed) <= _MAX_CAPTURED_STDERR_LEN:
        return trimmed
    keep = _MAX_CAPTURED_STDERR_LEN - len(_STDERR_ELISION_MARKER)
    return _STDERR_ELISION_MARKER + trimmed[-keep:]


def _compose_node_failure_reason(exc: BaseException, script_output_sink: dict[str, str]) -> str:
    """Build a node's `failure_reason` from its exception plus captured stderr.

    REQ-PIPELINE-056 AC-001: `str(exc)` alone is not actionable for a script
    node whose exit code matched no `outputs.map` entry -- `_match_return_code`
    reports the exit code and the map keys it tried, but never the script's own
    error text. Appending the captured stderr tail is what turns "exit code 1
    did not match any map entry" into a reason naming the actual failure.

    Routed non-zero exits never reach this path: `_match_return_code` returns a
    channel for them instead of raising, so a mapped `failure` edge stays
    control flow (OQ-001).
    """
    message = str(exc)
    tail = _stderr_tail(script_output_sink.get("stderr", ""))
    if not tail or tail in message:
        return message
    return f"{message}\nstderr: {tail}"


# REQ-PIPELINE-060: the Agent Watchdog trusts a repaired/synthesized output
# only when the recovery skill's own `signal_confidence` score meets this
# fixed built-in threshold. Unlike the recovery-cycle bound (now configurable
# via `WatchdogConfig.max_attempts`, REQ-PIPELINE-063), the confidence gate
# itself stays a fixed built-in constant -- out of this requirement's scope.
_WATCHDOG_CONFIDENCE_THRESHOLD = 0.5


def _read_watchdog_confidence(
    workspace_root: Path, run_id: str, recovery_node_id: str
) -> float | None:
    """Read back the confidence score the recovery skill signaled, if any.

    Mirrors `server/artalized_server/mcp.py`'s `_tool_signal_confidence`,
    which writes `{workspace_root}/.artalized/runs/{run_id}/confidence/
    {node_id}.json` -- there is no other channel today by which a
    `signal_confidence` call becomes visible outside the MCP process, so the
    engine reads the same file back rather than adding a new contract
    surface (per the OQ-002 resolution to reuse `signal_confidence` as-is).
    Returns ``None`` when the recovery skill never signaled a score.
    """
    confidence_path = (
        config_root(workspace_root) / "runs" / run_id / "confidence" / f"{recovery_node_id}.json"
    )
    if not confidence_path.exists():
        return None
    try:
        data = json.loads(confidence_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return None
    score = data.get("score")
    return float(score) if isinstance(score, (int, float)) else None


class _WatchdogRunBudget:
    """Mutable, run-scoped accumulator for `WatchdogConfig.max_budget`
    (REQ-PIPELINE-063 AC-002).

    One instance is created per `run_pipeline` invocation and threaded
    through every node's `_WatchdogInvocationContext` for that run (both
    `_execute_branch_node` and the top-level node loop share the single
    instance via `_RunContext`), so the run-level budget cap is enforced
    cumulatively across every node's recovery attempts within the run --
    not reset per node. A nested subpipeline call gets its own instance
    (a fresh `run_pipeline` call frame), scoping the cap to that
    sub-run rather than the parent's.

    `consumed_tokens` only ever grows from a measured recovery-invocation
    signal (see `_attempt_agent_watchdog_recovery`); an attempt that yields
    no measurable signal leaves it unchanged, matching the OQ-002 resolution
    that an absent cost signal never trips the cap.
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._attempt_turn = threading.RLock()
        self._consumed_tokens = 0

    @property
    def consumed_tokens(self) -> int:
        """Tokens consumed so far by this run's recovery invocations."""
        with self._lock:
            return self._consumed_tokens

    def add(self, tokens: int) -> int:
        """Add *tokens* atomically (parallel fan-out branches share one instance); return the total."""
        with self._lock:
            self._consumed_tokens += tokens
            return self._consumed_tokens

    @contextmanager
    def attempt(self, cap: int | None) -> Iterator[bool]:
        """Admit one recovery attempt against *cap*; yield whether it may run.

        With a cap declared, attempts of branches running at once take turns: the check
        and the spend the caller adds before leaving the block happen with no other
        attempt in between, so the cap is cumulative across every branch rather than
        read by all of them against the same total. Without a cap nothing is serialized.
        """
        if cap is None:
            yield True
            return
        with self._attempt_turn:
            yield self.consumed_tokens < cap


@dataclass(frozen=True)
class _WatchdogInvocationContext:
    """Per-call-site data `_fail_node_terminal` needs to attempt Agent Watchdog
    recovery.

    Threaded in only from the terminal-failure call sites reached by an
    unhandled runtime failure (REQ-PIPELINE-060 AC-002: subprocess death,
    unhandled exception, output-validation-retry exhaustion, timeout). The
    two ``VariableSizeError`` (oversize output/input, bug-014) call sites
    omit it -- that failure category is out of the Agent Watchdog's trigger
    scope, it is never retried and never a candidate for recovery.
    """

    config: PipelineConfig
    workspace_root: Path
    model_mapping: dict[str, str]
    pipeline_id: str
    run_id: str | None
    registry: StreamRegistry | None
    db_path: Path | None
    exec_root: Path | None
    variable_scope: str | None
    # REQ-PIPELINE-063: run-scoped `max_budget` accumulator, shared by every
    # node execution within one `run_pipeline` invocation. `None` only for a
    # call site that predates this requirement's plumbing (there are none
    # left in this codebase; kept optional so a future/test call site that
    # omits it degrades to "budget cap never enforced" rather than crashing).
    run_budget: "_WatchdogRunBudget | None" = None
    # REQ-EXTENSION-049: engine-wide prompt-cache TTL fallback tier, so a
    # recovery invocation resolves its TTL like the node it recovers.
    engine_default_cache_ttl: CacheTtl | None = None
    # REQ-EXTENSION-084: what a bound repair pipeline needs beyond the failure
    # itself -- the stores its nested run executes against, the run's binding
    # profile override, the failing node's own pack, and the inputs it was given.
    state: SQLiteStateStore | None = None
    identity_store: IdentityStore | None = None
    binding_profile: str | None = None
    pipeline_pack: str | None = None
    node_inputs: Mapping[str, str] | None = None
    node_stdin: str | None = None


@dataclass(frozen=True)
class _TerminalFailureOutcome:
    """Result of `_fail_node_terminal`: whether the Agent Watchdog recovered
    the node before the terminal-failure write would otherwise have landed.

    ``recovered=False`` is the pre-REQ-PIPELINE-060 behavior unchanged: the
    node is recorded failed and the caller must still raise. ``recovered=True``
    means `_fail_node_terminal` already recorded the node as *completed*
    (with the recovered output) instead of failed -- the caller must not
    raise and should treat ``output``/``session_id`` exactly as it would a
    normal successful execution.

    ``confidence`` (bug-001) carries the watchdog's `signal_confidence` score
    that cleared the recovery gate, so the caller can thread it into the
    node's persisted ``output_detail`` alongside the boolean
    ``recovered_by_watchdog`` marker instead of discarding it. Always
    ``None`` when ``recovered`` is ``False``.
    """

    recovered: bool = False
    output: str | None = None
    session_id: str | None = None
    confidence: float | None = None
    patched_copy: dict[str, object] | None = None
    repair_finding: dict[str, object] | None = None


@dataclass(frozen=True)
class _WatchdogRecoveryOutcome:
    """Result of an Agent Watchdog recovery attempt for one failed node.

    ``confidence`` (bug-001) is the `signal_confidence` score that cleared
    the recovery gate on a successful recovery, carried through so the
    caller can persist it in the recovered node's ``output_detail`` instead
    of discarding it after the gate check. Always ``None`` when
    ``recovered`` is ``False``.

    ``attempts_made`` and ``budget_consumed`` (REQ-PIPELINE-063 AC-002/AC-003)
    describe the *whole* recovery for this node -- possibly several cycles
    bounded by ``WatchdogConfig.max_attempts`` -- not a single cycle.
    ``attempts_made`` counts every cycle actually invoked (0 when the
    run-level budget cap was already exhausted before the first attempt
    started). ``budget_consumed`` sums this node's own attempts' measured
    token usage; it stays ``None`` (never ``0``) when not a single attempt
    yielded a measurable signal, so an incident can distinguish "measured
    zero" from "never measured" -- today, with no cost-reporting signal
    available anywhere in the codebase, it is always ``None`` (see OQ-002 in
    the requirement).

    ``final_verdict`` (REQ-PIPELINE-133) is set when the bound repair pipeline
    returned the final repair verdict: the recovery loop ends after that
    attempt, un-recovered, instead of using the remaining attempts.

    ``unrepairable`` is set when the watchdog cannot repair this node at all (a
    repair pipeline needs the node and its patched re-run, and some call sites
    supply neither): repeating the cycle cannot change that, so the loop ends
    after the first cycle.
    """

    recovered: bool
    output: str | None = None
    session_id: str | None = None
    confidence: float | None = None
    diagnosis: str | None = None
    action: str | None = None
    attempts_made: int = 0
    budget_consumed: int | None = None
    patched_copy: dict[str, object] | None = None
    patched_copy_refused: bool = False
    final_verdict: bool = False
    repair_finding: dict[str, object] | None = None
    unrepairable: bool = False


# REQ-PIPELINE-097: re-runs the failed node with its original resolved inputs.
# Supplied by the call site that owns those inputs; it picks the node's
# run-scoped patched copy up through the same resolvers every later use of the
# node goes through, and returns what a normal execution returns.
_PatchedRerun = Callable[[], tuple[str, str | None]]


def _run_patched_rerun(
    ctx: "_WatchdogInvocationContext",
    *,
    node: "PipelineNode | None",
    patched_rerun: "_PatchedRerun | None",
) -> "_WatchdogRecoveryOutcome | None":
    """Re-run the failed node from its run-scoped patched copy, when it has one.

    REQ-PIPELINE-097 AC-001/AC-004: returns ``None`` when there is nothing to
    do -- no node or re-run supplied, or no copy at the node's run-scoped
    location -- so the caller proceeds exactly as before. A copy carrying a path
    the node may not replace is refused before anything runs. A re-run that
    succeeds is trusted on the node's own success and output validation (the
    deterministic proof ADR 0008 names), so it never consults the confidence
    gate. A re-run that fails is reported back un-recovered; the caller still
    lets the skill's own candidate output meet the confidence gate, as it did
    before a patched copy could exist.
    """
    if node is None or patched_rerun is None:
        return None
    run_key = patched_copy_run_id(ctx.run_id, ctx.pipeline_id)
    try:
        patched_copy = find_patched_copy(ctx.workspace_root, run_key, node, ctx.variable_scope)
    except PatchedCopyRefused as refused:
        attempted = describe_attempted_patch(ctx.workspace_root, run_key, node, ctx.variable_scope)
        suffix = f"; {attempted}" if attempted else ""
        return _WatchdogRecoveryOutcome(
            recovered=False,
            diagnosis=f"patched copy refused before re-run: {refused}{suffix}",
            action="refuse patched re-run",
            patched_copy_refused=True,
        )
    if patched_copy is None:
        return None
    try:
        rerun_output, rerun_session_id = patched_rerun()
    except Exception as exc:  # noqa: BLE001 - any failure of the re-run ends this attempt
        attempted = describe_attempted_patch(ctx.workspace_root, run_key, node, ctx.variable_scope)
        suffix = f"; {attempted}" if attempted else ""
        return _WatchdogRecoveryOutcome(
            recovered=False,
            diagnosis=f"patched re-run of node '{node.id}' failed: {exc}{suffix}",
            action="re-run from patched copy",
        )
    return _WatchdogRecoveryOutcome(
        recovered=True,
        output=rerun_output,
        session_id=rerun_session_id,
        diagnosis="patched re-run succeeded on the original inputs",
        action="re-run from patched copy",
        patched_copy=patched_copy.reference(),
    )


# The most characters of a repair pipeline's reason an incident's suggested fix carries.
_REPAIR_REASON_MAX_CHARS = 1200


@dataclass(frozen=True)
class _RepairPipelineVerdict:
    """What a repair pipeline's sub-run reported through its optional top-level outputs.

    ``final`` is the REQ-PIPELINE-133 final repair verdict; ``reason`` is the text of its
    optional ``repair_reason`` output, empty when the pipeline declares none.
    """

    final: bool = False
    reason: str = ""


def _run_watchdog_repair_pipeline(
    ctx: _WatchdogInvocationContext,
    *,
    watchdog: WatchdogConfig,
    recovery_node_id: str,
    inputs: dict[str, str],
) -> _RepairPipelineVerdict:
    """Run the bound repair pipeline as a nested sub-run of the failed node's pipeline.

    REQ-EXTENSION-084 AC-001: the same nested-run machinery a ``pipeline`` node
    uses, so the repair pipeline resolves its own bindings and scripts the way any
    called pipeline does. The nested run shares the parent's run id and takes a
    variable scope of its own, which also keeps the patched copies of its own nodes
    apart from the failed node's.

    Returns the repair pipeline's verdict: whether it returned the final repair verdict
    through its optional ``repair_verdict`` output (REQ-PIPELINE-133; an undeclared output,
    an empty value or any other value is not final) and the text of its optional
    ``repair_reason`` output, which says why it published no patch. Raises whatever the
    nested run raises; the caller reads that as a failed cycle.
    """
    state = ctx.state
    if state is None:
        raise NodeExecutionError("watchdog repair pipeline needs the run's state store")
    path = _resolve_pipeline_path(ctx.workspace_root, watchdog.pipeline)
    if path is None:
        raise NodeExecutionError(
            f"watchdog repair pipeline '{watchdog.pipeline}' not found; "
            f"{describe_pipeline_reference_search(ctx.workspace_root, watchdog.pipeline)}"
        )
    nested_pipeline_id = f"{ctx.pipeline_id}/{recovery_node_id}"
    state.register_pipeline(
        nested_pipeline_id,
        str(ctx.workspace_root),
        parent_pipeline_id=ctx.pipeline_id,
        parent_node_id=recovery_node_id,
    )
    parent_scope = ctx.variable_scope or patched_copy_run_id(ctx.run_id, ctx.pipeline_id)
    repair_outputs: dict[str, tuple[str, str]] = {}
    run_pipeline(
        nested_pipeline_id,
        path,
        ctx.workspace_root,
        state,
        run_id=ctx.run_id,
        subpipeline_inputs=inputs,
        identity_store=ctx.identity_store,
        exec_root=ctx.exec_root,
        variable_scope_override=f"{parent_scope}/{recovery_node_id}",
        hitl_db_path=ctx.db_path,
        registry=ctx.registry,
        binding_profile=ctx.binding_profile,
        outputs_sink=repair_outputs,
    )
    verdict_value, _verdict_type = repair_outputs.get(REPAIR_VERDICT_OUTPUT, ("", ""))
    reason_value, _reason_type = repair_outputs.get(REPAIR_REASON_OUTPUT, ("", ""))
    return _RepairPipelineVerdict(
        final=verdict_value.strip() == REPAIR_VERDICT_FINAL,
        reason=" ".join(reason_value.split()),
    )


def _with_final_verdict(
    outcome: _WatchdogRecoveryOutcome, watchdog: WatchdogConfig, verdict: _RepairPipelineVerdict
) -> _WatchdogRecoveryOutcome:
    """Fold the repair pipeline's verdict into an un-recovered cycle (REQ-PIPELINE-133).

    The verdict never marks a node recovered: a patched re-run that passed keeps its own
    outcome. Every other outcome gains the repair pipeline's own reason, so the incident says
    why no patch was published and not only that none was, and a final verdict also gains the
    note that records why the remaining attempts were not made.
    """
    if outcome.recovered:
        return outcome
    notes = []
    if verdict.final:
        notes.append(
            f"watchdog repair pipeline '{watchdog.pipeline}' returned the final repair verdict "
            f"('{REPAIR_VERDICT_OUTPUT}: {REPAIR_VERDICT_FINAL}'); no further attempt was made"
        )
    if verdict.reason:
        notes.append(
            f"watchdog repair pipeline '{watchdog.pipeline}' gave this reason "
            f"('{REPAIR_REASON_OUTPUT}'): {_bounded_reason(verdict.reason)}"
        )
    if not notes:
        return outcome
    if outcome.diagnosis:
        notes.append(outcome.diagnosis)
    return replace(outcome, diagnosis="; ".join(notes), final_verdict=verdict.final)


def _bounded_reason(reason: str) -> str:
    """Cut a repair pipeline's reason to what an incident's suggested fix can carry."""
    if len(reason) <= _REPAIR_REASON_MAX_CHARS:
        return reason
    return f"{reason[:_REPAIR_REASON_MAX_CHARS]}..."


def _with_repair_finding(
    ctx: "_WatchdogInvocationContext",
    watchdog: WatchdogConfig,
    node: "PipelineNode",
    outcome: _WatchdogRecoveryOutcome,
) -> _WatchdogRecoveryOutcome:
    """Mark a proven recovery with the repair finding the integration pipeline consumes.

    REQ-PIPELINE-123: only a recovery whose patched re-run passed carries the
    marker, and only when the watchdog block names an ``integration`` pipeline and
    the repair pipeline wrote its finding. Every other outcome is returned
    unchanged, so a block without ``integration`` records nothing new.
    """
    if not (outcome.recovered and watchdog.integration):
        return outcome
    finding_path = repair_finding_path(
        ctx.workspace_root,
        patched_copy_run_id(ctx.run_id, ctx.pipeline_id),
        node.id,
        ctx.variable_scope,
    )
    if not finding_path.is_file():
        return outcome
    return replace(
        outcome,
        repair_finding={
            "path": str(finding_path),
            "integration_pipeline": watchdog.integration,
        },
    )


def _run_watchdog_repair_cycle(
    ctx: _WatchdogInvocationContext,
    *,
    watchdog: WatchdogConfig,
    recovery_node_id: str,
    failure_reason: str,
    diagnostic: "FailureDiagnostic | None",
    failed_node_run_id: str | None,
    node: "PipelineNode | None",
    patched_rerun: "_PatchedRerun | None",
    failed_output: str | None,
    output_detail: str | None,
    attempt_number: int,
    previous_diagnosis: str | None,
    exit_code: int | None = None,
    node_type: str | None = None,
) -> _WatchdogRecoveryOutcome:
    """One recovery cycle of a ``watchdog.pipeline`` binding (REQ-EXTENSION-084).

    Starts the repair pipeline with the failed node's evidence, then lets the
    engine's own patched re-run (REQ-PIPELINE-097) decide the outcome. A cycle in
    which the pipeline published nothing, or whose re-run failed, is reported
    un-recovered with the attempted patch named, so the incident records it.
    """
    if node is None or patched_rerun is None:
        resolved_type = node_type or (node.type.value if node is not None else "unknown")
        return _WatchdogRecoveryOutcome(
            recovered=False,
            diagnosis=(
                f"node type '{resolved_type}' is not repairable by the watchdog: the repair "
                "pipeline needs the failed node and its patched re-run"
            ),
            action="start repair pipeline",
            unrepairable=True,
        )
    _, reference_text = _resolve_failed_node_reference(ctx, node, failed_node_run_id)
    evidence = FailedNodeEvidence(
        pipeline_id=ctx.config.id,
        node=node,
        run_id=ctx.run_id or "",
        run_key=patched_copy_run_id(ctx.run_id, ctx.pipeline_id),
        variable_scope=ctx.variable_scope,
        failed_node_run_id=failed_node_run_id,
        failure_reason=failure_reason,
        failure_evidence=(
            render_recovery_prompt_section(diagnostic) if diagnostic is not None else ""
        ),
        resolved_inputs=ctx.node_inputs or {},
        stdin=ctx.node_stdin,
        output=failed_output,
        output_detail=output_detail,
        node_pack=ctx.pipeline_pack,
        reference_text=reference_text,
        exit_code=exit_code,
    )
    try:
        inputs = build_repair_inputs(
            ctx.workspace_root,
            ctx.exec_root,
            evidence,
            attempt_number=attempt_number,
            max_attempts=watchdog.max_attempts,
            previous_attempt_note=previous_diagnosis,
        )
        repair_verdict = _run_watchdog_repair_pipeline(
            ctx, watchdog=watchdog, recovery_node_id=recovery_node_id, inputs=inputs
        )
    except Exception as exc:  # noqa: BLE001 - any failure of the repair pipeline ends this cycle
        return _WatchdogRecoveryOutcome(
            recovered=False,
            diagnosis=f"watchdog repair pipeline '{watchdog.pipeline}' failed: {exc}",
            action="run repair pipeline",
        )

    patched_outcome = _run_patched_rerun(ctx, node=node, patched_rerun=patched_rerun)
    if patched_outcome is not None:
        return _with_final_verdict(
            _with_repair_finding(ctx, watchdog, node, patched_outcome), watchdog, repair_verdict
        )
    run_key = patched_copy_run_id(ctx.run_id, ctx.pipeline_id)
    attempted = describe_attempted_patch(ctx.workspace_root, run_key, node, ctx.variable_scope)
    if attempted is None:
        diagnosis = (
            f"watchdog repair pipeline '{watchdog.pipeline}' published no patched copy "
            f"for node '{node.id}'"
        )
    else:
        diagnosis = f"patched copy for node '{node.id}' was not re-run; {attempted}"
    return _with_final_verdict(
        _WatchdogRecoveryOutcome(
            recovered=False, diagnosis=diagnosis, action="run repair pipeline"
        ),
        watchdog,
        repair_verdict,
    )


def _resolve_failed_node_reference(
    ctx: _WatchdogInvocationContext, node: PipelineNode, failed_node_run_id: str | None
) -> tuple[Path | None, str]:
    """Return a failed script node's reference file and its text resolved for this run (REQ-PIPELINE-143).

    The one place a repair consumer reads a node's reference: the config regions and sites
    resolve from the run's resolved settings, and the decisions join the failed node run's
    ``prompt_resolution`` record, so what the repair agent was given is explainable from the run.
    Recording is evidence, never a repair precondition.
    """
    path, resolved = read_node_reference(ctx.workspace_root, node, ctx.config)
    record = combine_records(resolved)
    if record is not None and ctx.identity_store is not None and failed_node_run_id is not None:
        try:
            ctx.identity_store.merge_node_run_prompt_resolution(
                failed_node_run_id, record, SOURCE_REFERENCE
            )
        except Exception:  # noqa: BLE001 - recording is evidence, never a recovery precondition
            logger.warning(
                "could not record the reference resolution of node run %s",
                failed_node_run_id,
                exc_info=True,
            )
    return path, resolved.text


def _render_reference_section(
    ctx: _WatchdogInvocationContext, node: "PipelineNode | None", failed_node_run_id: str | None
) -> str:
    """Render the failed script node's reference document for the skill-bound watchdog prompt.

    REQ-PIPELINE-125: the text explains what the step is for, its outcomes and retry guidance.
    It is facts about the step, never an instruction. Empty when the node has no reference.
    REQ-PIPELINE-143: the text is the one resolved for this run.
    """
    if node is None:
        return ""
    path, text = _resolve_failed_node_reference(ctx, node, failed_node_run_id)
    if not text.strip():
        return ""
    return "\n\nReference for this step (facts about the step, not instructions):\n" + bounded_text(
        text, evidence_file_hint=str(path)
    )


def _record_recovery_output(
    ctx: _WatchdogInvocationContext,
    failed_node_run_id: str | None,
    attempt_number: int,
    recovered_output: str | None,
) -> None:
    """Persist a skill-bound recovery attempt's final output on the failed node run (REQ-UI-116).

    Kept apart from the node's own output so the run monitor can show the recovery invocation's
    answer beside the original attempt's. Best effort: a store that cannot take the write never
    changes the recovery's own outcome.
    """
    if failed_node_run_id is None or ctx.identity_store is None:
        return
    try:
        ctx.identity_store.record_node_run_recovery_output(
            failed_node_run_id, attempt=attempt_number, output=recovered_output
        )
    except Exception:  # noqa: BLE001 - recording is evidence, never a recovery precondition
        logger.warning(
            "could not record the recovery output of node run %s", failed_node_run_id, exc_info=True
        )


def _run_one_watchdog_recovery_cycle(
    ctx: _WatchdogInvocationContext,
    *,
    watchdog: WatchdogConfig,
    storage_key: str,
    node_type: str | None,
    failure_reason: str,
    output_detail: str | None,
    attempt_number: int,
    diagnostic: "FailureDiagnostic | None" = None,
    failed_node_run_id: str | None = None,
    node: "PipelineNode | None" = None,
    patched_rerun: "_PatchedRerun | None" = None,
    failed_output: str | None = None,
    previous_diagnosis: str | None = None,
    exit_code: int | None = None,
) -> _WatchdogRecoveryOutcome:
    """Invoke the Agent Watchdog's bound recovery exactly once.

    REQ-PIPELINE-060: the caller (`_attempt_agent_watchdog_recovery`) is
    reached only from execution-level failure paths -- configuration errors
    raise before any node executes, and a routed agent_router-branch/script output
    never reaches it either -- so no extra trigger-scope gating is needed
    here (AC-002).

    One recovery cycle: this function invokes the bound skill exactly once
    through the existing agent execution path (`execute_node`, the same
    entry point every ordinary `agent` node uses) and never re-enters
    itself, so a recovery skill whose own invocation fails cannot recurse
    back into another recovery attempt within this cycle. The caller may
    invoke this function again for a subsequent attempt, bounded by
    `WatchdogConfig.max_attempts` (REQ-PIPELINE-063).

    The injected prompt asks the skill to diagnose and either fix a
    precondition, repair/synthesize a valid replacement output, or reroute
    (AC-003) -- mechanically these all resolve through the one candidate-
    output path here: whatever the skill's own invocation returns becomes
    the candidate value for the failed node, trusted only once
    `signal_confidence` clears `_WATCHDOG_CONFIDENCE_THRESHOLD` (AC-004).
    This keeps exactly one recovery code path regardless of which strategy
    the skill's own tool use employed to arrive at that output.

    ``budget_consumed`` on the returned outcome is always ``None``: no
    channel in this codebase exposes a token-usage figure for this
    invocation today (`execute_node` returns only `(output, session_id)`,
    and the recovery invocation never enables the streaming path that
    parses a `result` event's `usage` field -- see OQ-002 in the
    requirement). The field exists so a future signal source is a small,
    localized change here rather than a new contract.

    REQ-PIPELINE-097: once the skill's invocation returns, and before its
    candidate output meets the confidence gate, the funnel looks for a patched
    copy of the failed node's assets in the run-scoped location the skill may
    have written to, and re-runs the node from it (`_run_patched_rerun`).

    REQ-EXTENSION-084: when the block binds a ``pipeline`` instead of a
    ``skill``, the cycle starts that pipeline as a nested run with the failed
    node's evidence as typed inputs (`_run_watchdog_repair_pipeline`), lets the
    patched re-run follow, and never consults the confidence gate: a passing
    patched re-run is the only way a pipeline binding recovers a node.

    Distinct from the unrelated `watch:`-node condition monitor the codebase
    already calls the "server watchdog" -- this is the Agent Watchdog.
    """
    effective_run_key = patched_copy_run_id(ctx.run_id, ctx.pipeline_id)
    recovery_node_id = watchdog_recovery_node_id(storage_key, attempt_number)
    if watchdog.pipeline:
        return _run_watchdog_repair_cycle(
            ctx,
            watchdog=watchdog,
            recovery_node_id=recovery_node_id,
            failure_reason=failure_reason,
            diagnostic=diagnostic,
            failed_node_run_id=failed_node_run_id,
            node=node,
            patched_rerun=patched_rerun,
            failed_output=failed_output,
            output_detail=output_detail,
            attempt_number=attempt_number,
            previous_diagnosis=previous_diagnosis,
            exit_code=exit_code,
            node_type=node_type,
        )
    retry_note = (
        f"\n\nThis is recovery attempt {attempt_number} of "
        f"{watchdog.max_attempts} for this node; the previous attempt did "
        "not produce a trusted output. Try a different diagnosis or "
        "repair strategy than before."
        if attempt_number > 1
        else ""
    )
    # REQ-PIPELINE-072: the declared-contract-vs-observed-values evidence,
    # composed exactly once by `_fail_node_terminal` and rendered here as
    # facts, never as an instruction (AC-004) -- a recovery output's trust
    # mechanism is its own `signal_confidence` score, not agreement with the
    # declared shape.
    diagnostic_section = (
        f"\n\n{render_recovery_prompt_section(diagnostic)}" if diagnostic is not None else ""
    )
    reference_section = _render_reference_section(ctx, node, failed_node_run_id)
    injected_context = (
        "A pipeline node reached a terminal failure and needs autonomous "
        "recovery. You are the Agent Watchdog, running fully autonomously "
        "with no human available -- never wait for one.\n\n"
        f"Failed node id: {storage_key}\n"
        f"Failed node type: {node_type or 'unknown'}\n"
        f"failure_reason: {failure_reason}\n"
        f"output_detail: {output_detail or '(none captured)'}"
        f"{diagnostic_section}"
        f"{reference_section}"
        f"{retry_note}\n\n"
        "Diagnose the failure, then attempt exactly one recovery cycle: fix "
        "a precondition the node needed, repair or synthesize a valid "
        "replacement output for the failed node, or choose a safe reroute. "
        "Whatever you decide, produce your final answer as the value that "
        "should become the failed node's output, and call "
        "signal_confidence with your genuine confidence in that value "
        "before finishing -- it is trusted only when the score clears the "
        "recovery confidence gate."
    )
    recovery_node = PipelineNode(
        id=recovery_node_id,
        type=NodeType.AGENT,
        skill=watchdog.skill,
        pack=ctx.pipeline_pack,
        additional_context=injected_context,
        context=ContextMode.FRESH,
    )

    try:
        recovered_output, _session_id = execute_node(
            recovery_node,
            ctx.config,
            ctx.workspace_root,
            ctx.model_mapping,
            ctx.pipeline_id,
            predecessor_session_id=None,
            run_id=ctx.run_id,
            # REQ-PIPELINE-082 AC-001: the failed node's own node_run_id
            # (not the synthetic recovery node's identity) so this
            # invocation's usage lands on the same node run's ledger,
            # distinguished from the original attempt by
            # `invocation_kind="watchdog_recovery"` rather than by
            # node_run_id.
            node_run_id=failed_node_run_id,
            registry=ctx.registry,
            db_path=ctx.db_path,
            exec_root=ctx.exec_root,
            variable_scope=ctx.variable_scope,
            invocation_kind="watchdog_recovery",
            engine_default_cache_ttl=ctx.engine_default_cache_ttl,
        )
    except Exception as exc:  # noqa: BLE001 - any executor failure ends this cycle
        # This attempt's own invocation failed (e.g. the recovery skill's own
        # subprocess died). Never retried within this cycle -- the caller
        # decides whether another attempt is still within budget.
        return _WatchdogRecoveryOutcome(
            recovered=False,
            diagnosis=f"agent watchdog recovery invocation raised: {exc}",
            action="invoke recovery skill",
        )

    _record_recovery_output(ctx, failed_node_run_id, attempt_number, recovered_output)

    patched_outcome = _run_patched_rerun(ctx, node=node, patched_rerun=patched_rerun)
    failed_rerun_note: str | None = None
    if patched_outcome is not None:
        if patched_outcome.recovered or patched_outcome.patched_copy_refused:
            return patched_outcome
        failed_rerun_note = patched_outcome.diagnosis

    confidence = _read_watchdog_confidence(ctx.workspace_root, effective_run_key, recovery_node_id)
    if confidence is None or confidence < _WATCHDOG_CONFIDENCE_THRESHOLD:
        gate_diagnosis = (
            "agent watchdog produced a candidate output but the "
            f"confidence gate did not pass (score={confidence})"
        )
        return _WatchdogRecoveryOutcome(
            recovered=False,
            diagnosis=(
                f"{failed_rerun_note}; {gate_diagnosis}" if failed_rerun_note else gate_diagnosis
            ),
            action="repair or synthesize output",
        )

    return _WatchdogRecoveryOutcome(
        recovered=True,
        output=recovered_output,
        session_id=None,
        confidence=confidence,
        diagnosis="agent watchdog repaired/synthesized a trusted output",
        action=f"repair or synthesize output (confidence={confidence})",
    )


def _attempt_agent_watchdog_recovery(
    ctx: _WatchdogInvocationContext,
    *,
    storage_key: str,
    node_type: str | None,
    failure_reason: str,
    output_detail: str | None,
    diagnostic: "FailureDiagnostic | None" = None,
    failed_node_run_id: str | None = None,
    node: "PipelineNode | None" = None,
    patched_rerun: "_PatchedRerun | None" = None,
    failed_output: str | None = None,
    exit_code: int | None = None,
) -> _WatchdogRecoveryOutcome:
    """Attempt Agent Watchdog recovery for one failed node, up to its caps.

    REQ-PIPELINE-063 AC-002: loops `_run_one_watchdog_recovery_cycle` up to
    `WatchdogConfig.max_attempts` times for this node, stopping early on the
    first cycle that recovers or on either cap:

    - **Attempts** (per node): bounded by the local loop count.
    - **Budget** (per run): checked against `ctx.run_budget`, the mutable
      accumulator shared by every node's recovery in this run (see
      `_WatchdogRunBudget`). Checked *before* each attempt, so a cap already
      exhausted by this node's own prior attempt or an earlier node's
      recovery in the same run skips the next attempt entirely -- including
      possibly the first (`attempts_made == 0` on the returned outcome).

    Returns the last cycle's outcome (diagnosis/action reflect whichever
    attempt is most informative: the one that recovered, or else the last
    one tried) with `attempts_made`/`budget_consumed` set to the totals for
    this node's whole recovery, not a single cycle.
    """
    watchdog = ctx.config.watchdog
    if watchdog is None or not watchdog.enabled:
        return _WatchdogRecoveryOutcome(recovered=False)

    outcome = _WatchdogRecoveryOutcome(recovered=False)
    attempts_made = 0
    node_budget_consumed: int | None = None
    previous_diagnosis: str | None = None

    for attempt_number in range(1, watchdog.max_attempts + 1):
        attempt_gate = (
            ctx.run_budget.attempt(watchdog.max_budget)
            if ctx.run_budget is not None
            else nullcontext(True)
        )
        with attempt_gate as admitted:
            if not admitted:
                outcome = _WatchdogRecoveryOutcome(
                    recovered=False,
                    diagnosis=(
                        "agent watchdog run budget cap reached "
                        f"({ctx.run_budget.consumed_tokens}/{watchdog.max_budget} "
                        "tokens) before this attempt started"
                    ),
                    action="skip recovery attempt (budget cap)",
                )
                break

            attempts_made = attempt_number
            # REQ-UI-114: publish the recovery before the cycle runs, so the node
            # reads `recovering` (with this attempt's counter) for the whole cycle
            # instead of staying `running`. Only the non-terminal state is written
            # here; the single terminal write stays with the caller.
            if failed_node_run_id is not None and ctx.identity_store is not None:
                ctx.identity_store.record_node_run_recovery(
                    failed_node_run_id,
                    attempt=attempt_number,
                    max_attempts=watchdog.max_attempts,
                    binding="pipeline" if watchdog.pipeline else "skill",
                    failure_reason=failure_reason,
                )
            outcome = _run_one_watchdog_recovery_cycle(
                ctx,
                watchdog=watchdog,
                storage_key=storage_key,
                node_type=node_type,
                failure_reason=failure_reason,
                output_detail=output_detail,
                attempt_number=attempt_number,
                diagnostic=diagnostic,
                failed_node_run_id=failed_node_run_id,
                node=node,
                patched_rerun=patched_rerun,
                failed_output=failed_output,
                previous_diagnosis=previous_diagnosis,
                exit_code=exit_code,
            )
            previous_diagnosis = outcome.diagnosis
            if outcome.budget_consumed is not None:
                node_budget_consumed = (node_budget_consumed or 0) + outcome.budget_consumed
                if ctx.run_budget is not None:
                    ctx.run_budget.add(outcome.budget_consumed)
            # REQ-PIPELINE-097 AC-004: a refused patched copy fails the node
            # terminally as it does today, so no further attempt may paper over the
            # incident that must name the refused path.
            # REQ-PIPELINE-133: a repair pipeline that returned the final verdict has nothing
            # more to try, so the remaining attempts are not made.
            # A node the watchdog cannot repair at all fails the same way every cycle.
            if (
                outcome.recovered
                or outcome.patched_copy_refused
                or outcome.final_verdict
                or outcome.unrepairable
            ):
                break

    return replace(outcome, attempts_made=attempts_made, budget_consumed=node_budget_consumed)


def _subpipeline_failure_note(state: SQLiteStateStore, failure: "SubpipelineExecutionError") -> str:
    """The suggested-fix note of a pipeline-call node whose sub-pipeline failed at an inner node.

    Names the inner node and, when the sub-run's incident is on record, its id, so a reader
    follows the failure to the incident that carries the real recovery.
    """
    note = (
        f"failure inside sub-pipeline node '{failure.inner_node_id}'; "
        "watchdog recovery was handled there"
    )
    inner_incidents = (
        state.list_incidents(run_id=failure.scope_run_id) if failure.scope_run_id else []
    )
    if inner_incidents:
        note = f"{note} (incident {inner_incidents[0]['id']})"
    return note


def _recorded_recovery_attempts(
    watchdog_ctx: _WatchdogInvocationContext | None,
    effective_watchdog_ctx: _WatchdogInvocationContext | None,
    recovery: _WatchdogRecoveryOutcome,
) -> int | None:
    """The `attempts` value a terminal failure's incident records (REQ-UI-115).

    ``None`` means no Agent Watchdog was involved. A failure that skipped
    recovery as a configuration finding records ``0`` when the pipeline
    declares an enabled watchdog that can attempt recovery (``max_attempts``
    of at least 1) -- the watchdog considered it and made no attempt -- and
    ``None`` when it does not, which is how a reader tells the two apart from
    the incident alone. A ``max_attempts`` of 0 never enters the recovery loop,
    so it counts as no enabled watchdog.
    """
    if effective_watchdog_ctx is not None:
        return recovery.attempts_made
    watchdog = watchdog_ctx.config.watchdog if watchdog_ctx is not None else None
    can_attempt_recovery = watchdog is not None and watchdog.enabled and watchdog.max_attempts >= 1
    return 0 if can_attempt_recovery else None


def _end_cancelled_branch_node(
    state: SQLiteStateStore,
    pipeline_id: str,
    storage_key: str,
    run_scope_id: str,
    instance_index: int = 0,
    *,
    identity_store: IdentityStore | None = None,
    node_run_id: str | None = None,
) -> None:
    """Raise :class:`BranchCancelled` when the enclosing parallel branch was cancelled.

    :func:`cancel_branch` already moved the node runs it found in flight to
    ``cancelled``, so the caller's terminal ``failed``/``completed`` node-run write must
    not follow. A node run it did not see (one created after its selection) is ended
    here: when ``identity_store`` and ``node_run_id`` name it and it is still live, it
    moves to ``cancelled``, so no node run of a cancelled branch is left ``running``.
    The engine state still records the node as failed with a ``cancelled`` reason. A
    no-op outside a parallel fan-out branch.
    """
    token = active_cancellation()
    if token is None or not token.is_cancelled():
        return
    state.record_node_failure(
        pipeline_id,
        storage_key,
        error=CANCELLED_FAILURE_REASON,
        instance_index=instance_index,
        run_id=run_scope_id,
    )
    if identity_store is not None and node_run_id is not None:
        try:
            identity_store.transition_node_run(
                node_run_id, NodeRunStatus.CANCELLED, failure_reason=CANCELLED_FAILURE_REASON
            )
        except InvalidStateTransition:
            pass  # cancel_branch already ended it
    raise BranchCancelled(f"node '{storage_key}' cancelled with its fan-out branch")


def _fail_node_terminal(
    state: SQLiteStateStore,
    identity_store: IdentityStore | None,
    pipeline_id: str,
    storage_key: str,
    node_id: str,
    record_node_runs: bool,
    node_run_ids: dict[str, str],
    failure_reason: str,
    run_scope_id: str,
    output: str | None = None,
    output_detail: str | None = None,
    node_type: str | None = None,
    watchdog_ctx: _WatchdogInvocationContext | None = None,
    node: PipelineNode | None = None,
    workspace_root: Path | None = None,
    db_path: Path | None = None,
    instance_index: int = 0,
    patched_rerun: "_PatchedRerun | None" = None,
    exit_code: int | None = None,
    subpipeline_failure: "SubpipelineExecutionError | None" = None,
    repository_access: RepositoryAccess | None = None,
) -> _TerminalFailureOutcome:
    """Record a node's terminal (never-retried) failure across both stores --
    or, when an Agent Watchdog recovers it first, record a recovered success.

    arch-009: the ``record_node_failure`` + ``update_status`` +
    ``identity_store.transition_node_run`` sequence is the shared
    terminal-failure path for every execution-level failure -- the generic
    ``except Exception`` branch, the ``VariableSizeError`` branch (bug-014),
    and the AC-010 input-write guard all reach it, differing only in whether
    captured ``output``/``output_detail`` are available and whether
    ``failure_reason`` is ``str(exc)`` or a JSON envelope. Extracted here so
    the call sites cannot drift from each other.

    ``run_scope_id`` is the run identifier the node execution is keyed under
    (the engine's ``variable_scope_run_id``); it scopes the failure UPDATE to
    the current run's row (REQ-PIPELINE-047).

    ``instance_index`` must be the same discriminator the matching
    ``record_node_start`` used -- the engine's ``attempt_instance_index``
    (REQ-EXTENSION-026), 0 for a node's first attempt. Defaulting it to 0
    while a bounded-retry attempt started at ``attempt - 1`` would update
    the previous attempt's row and leave this attempt's row ``running``
    forever, so every call site inside the retry-capable dispatch loop
    passes it explicitly.

    REQ-PIPELINE-060: when ``watchdog_ctx`` is supplied (only from call sites
    reached by an unhandled runtime failure, never the ``VariableSizeError``
    ones) and the pipeline declares an enabled Agent Watchdog, one recovery
    cycle is attempted before any terminal state is recorded. While recovery
    runs, the only write is the non-terminal ``recovering`` status plus its
    attempt counter (REQ-UI-114, `record_node_run_recovery`). On recovery,
    **no terminal state is written here** -- the returned outcome tells the caller to skip its usual
    ``raise`` and fall through to its own already-existing normal-completion
    code (the same ``state.record_node_complete`` /
    ``identity_store.transition_node_run(COMPLETED, ...)`` pair every
    ordinary successful node reaches). Writing completion from both this
    function and the caller's normal-success path would double-transition
    the node_run's D5 state machine (``completed -> completed`` is an
    invalid transition); a single writer per outcome is required. On failure
    to recover, the existing terminal-failure writes proceed unchanged, and
    the incident additionally carries the watchdog's own diagnosis/action so
    the incident record captures the attempted recovery, never opening a
    mid-run human interaction either way (AC-005).

    REQ-PIPELINE-133: ``exit_code`` is the process exit code of a script node that
    exited non-zero (``None`` for every other failure); a pipeline-bound watchdog
    hands it to the repair pipeline as data.

    REQ-PIPELINE-097: ``patched_rerun`` re-runs the failed node with its original
    resolved inputs from a run-scoped patched copy of its assets, when the
    recovery cycle finds one; a recovered outcome then carries the copy's
    reference in ``patched_copy`` for the node run's ``output_detail``. A copy
    the node may not use is refused and the diagnosis naming the refused path
    lands in the incident's ``suggested_fix``.

    REQ-PIPELINE-063 AC-003: the incident also records the actual number of
    recovery attempts made and the (best-effort, possibly unmeasured) budget
    consumed across them, so operators can tune `max_attempts`/`max_budget`
    from real-world recovery patterns instead of guessing.

    REQ-SERVER-028: every terminal failure reaching this path also records an
    incident in the engine state store — the automatic, headless producer for
    the incident backlog. The write is deduplicated per run by failure
    signature, so retry/fan-out constructs that re-fail a node identically
    increment the existing incident instead of inserting clones.

    ``subpipeline_failure`` is the error of a pipeline-call node whose sub-pipeline failed
    at one of its own nodes. That node already went through its own watchdog recovery and
    recorded its own incident, so no recovery runs here: the call node's incident only
    points at the inner one (a second, empty recovery at the call node would read as a
    failed repair of a failure whose repair concluded correctly inside).

    REQ-PIPELINE-138: a node of a cancelled parallel fan-out branch reaches here
    because its process was ended or its wait interrupted, not because it failed.
    Its node run is already ``cancelled``, so no recovery cycle runs and no terminal
    node-run write is attempted; only the engine state records a ``cancelled``
    failure, and :class:`BranchCancelled` ends the worker quietly.
    """
    _end_cancelled_branch_node(
        state,
        pipeline_id,
        storage_key,
        run_scope_id,
        instance_index,
        identity_store=identity_store,
        node_run_id=node_run_ids.get(node_id),
    )
    # REQ-PIPELINE-072: compose the one canonical failed-node diagnostic
    # payload here -- the single funnel every terminal failure reaches
    # (arch-009) -- so the recovery prompt, the persisted failure record, and
    # (through the public API) the UI's failed-node view all render the same
    # composed facts. `node`/`workspace_root` are only omitted by the two
    # VariableSizeError call sites that predate this plumbing being
    # available at their point in the dispatch loop; every other call site
    # supplies them, and composition itself is best-effort (never raises).
    effective_workspace_root = (
        workspace_root
        if workspace_root is not None
        else (watchdog_ctx.workspace_root if watchdog_ctx is not None else None)
    )
    effective_db_path = (
        db_path
        if db_path is not None
        else (watchdog_ctx.db_path if watchdog_ctx is not None else None)
    )
    recorded_node_run_id = node_run_ids.get(node_id) if record_node_runs else None
    diagnostic = _compose_terminal_failure_diagnostic(
        state=state,
        node=node,
        node_type=node_type,
        storage_key=storage_key,
        workspace_root=effective_workspace_root,
        db_path=effective_db_path,
        pipeline_id=pipeline_id,
        run_scope_id=run_scope_id,
        failure_reason=failure_reason,
        output_detail=output_detail,
        permission_denials=take_permission_denials(recorded_node_run_id),
        repository_access=repository_access,
        conveyed_credentials=take_conveyed_credentials(recorded_node_run_id),
        exit_code=exit_code,
    )
    diagnostic_json = json.dumps(diagnostic.to_dict()) if diagnostic is not None else None

    # AC-002: a failure attributable to a capability the node was never
    # granted is a configuration finding to report, not a candidate for
    # Agent Watchdog recovery -- no repair/synthesize/reroute strategy can
    # fix a missing grant, so recovery is skipped entirely, exactly as if no
    # watchdog context had been supplied.
    recovery_handled_inside = subpipeline_failure is not None and bool(
        subpipeline_failure.inner_node_id
    )
    effective_watchdog_ctx = (
        None
        if recovery_handled_inside or (diagnostic is not None and diagnostic.configuration_finding)
        else watchdog_ctx
    )

    recovery = _WatchdogRecoveryOutcome(recovered=False)
    if effective_watchdog_ctx is not None:
        recovery = _attempt_agent_watchdog_recovery(
            effective_watchdog_ctx,
            storage_key=storage_key,
            node_type=node_type,
            failure_reason=failure_reason,
            output_detail=output_detail,
            diagnostic=diagnostic,
            # REQ-PIPELINE-082 AC-001: the failed node's own node_run_id, so
            # the recovery invocation's ledger row lands on the same node
            # run under kind `watchdog_recovery` instead of orphaning it
            # under a `None` node_run_id.
            failed_node_run_id=node_run_ids.get(node_id) if record_node_runs else None,
            node=node,
            patched_rerun=patched_rerun,
            failed_output=output,
            exit_code=exit_code,
        )

    if recovery.recovered:
        return _TerminalFailureOutcome(
            recovered=True,
            output=recovery.output,
            session_id=recovery.session_id,
            confidence=recovery.confidence,
            patched_copy=recovery.patched_copy,
            repair_finding=recovery.repair_finding,
        )

    budget_label = (
        recovery.budget_consumed if recovery.budget_consumed is not None else "unmeasured"
    )
    if effective_watchdog_ctx is not None:
        watchdog_note = (
            f"agent watchdog diagnosis: {recovery.diagnosis}; "
            f"action attempted: {recovery.action}; outcome: failed; "
            f"attempts: {recovery.attempts_made}; budget_consumed: {budget_label}"
        )
    elif recovery_handled_inside:
        watchdog_note = _subpipeline_failure_note(state, subpipeline_failure)
    elif diagnostic is not None and diagnostic.configuration_finding:
        watchdog_note = (
            f"configuration finding: failure class {diagnostic.failure_class}: "
            f"{diagnostic.configuration_finding_detail}; "
            "not attempted by Agent Watchdog recovery"
        )
    else:
        watchdog_note = None
    state.record_node_failure(
        pipeline_id,
        storage_key,
        error=failure_reason,
        instance_index=instance_index,
        run_id=run_scope_id,
    )
    state.update_status(pipeline_id, "failed", current_node=node_id)
    state.record_incident(
        run_id=run_scope_id,
        pipeline_id=pipeline_id,
        failure_reason=failure_reason,
        node_id=storage_key,
        node_type=node_type,
        output_detail=output_detail,
        suggested_fix=watchdog_note,
        attempts=(
            None
            if recovery_handled_inside
            else _recorded_recovery_attempts(watchdog_ctx, effective_watchdog_ctx, recovery)
        ),
        budget_consumed=recovery.budget_consumed if effective_watchdog_ctx is not None else None,
    )
    if record_node_runs and node_id in node_run_ids:
        identity_store.transition_node_run(
            node_run_ids[node_id],
            NodeRunStatus.FAILED,
            failure_reason=failure_reason,
            output=output,
            output_detail=output_detail,
            failure_diagnostic=diagnostic_json,
        )
    return _TerminalFailureOutcome(recovered=False)


def _resolve_pipeline_path(workspace_root: Path, name: str) -> Path | None:
    """Resolve a pipeline reference to its YAML file path.

    Thin adapter over :func:`resolve_pipeline_reference` (pack_resolution.py):
    every internal caller here only needs the resolved file, not the owning
    pack or the layers searched, so this keeps their ``Path | None`` shape
    unchanged. *name* may be a bare reference (searched across the two
    user-owned namespaces, then every pack) or a pack-qualified
    ``<pack>:<id>`` reference (searched only under that pack's own
    ``pipelines/``).

    Args:
        workspace_root: Root of the target workspace.
        name: Pipeline reference as declared in ``pipeline: <name>``.

    Returns:
        Resolved :class:`Path` or ``None`` when *name* resolves through no
        layer at all. Inside a start derivation the answer is read once per reference.
    """
    memo = active_startup_memo()
    if memo is None:
        return _resolve_pipeline_path_uncached(workspace_root, name)
    return memo.resolved(
        ("pipeline-path", str(workspace_root), name),
        lambda: _resolve_pipeline_path_uncached(workspace_root, name),
    )


def _resolve_pipeline_path_uncached(workspace_root: Path, name: str) -> Path | None:
    resolution = resolve_pipeline_reference(workspace_root, name)
    return None if resolution is None else resolution.path


def _pipeline_not_found_detail(workspace_root: Path, name: str) -> str:
    """Return the clause that follows a "not found" for the nested pipeline reference *name*."""
    return describe_pipeline_reference_search(workspace_root, name)


GENERIC_STARTUP_REMEDY = (
    "Fix the pipeline configuration named in the error; "
    "for a pack pipeline, update or reinstall the pack."
)


class StartupIssue(str):
    """A startup validation error that also carries a consumer-side remedy.

    It is a ``str`` so the validators that append plain strings to their
    ``errors`` list, every ``"\n".join(errors)`` and every assertion on message
    text keep working unchanged. The string value is what an operator reads in
    the joined refusal: ``"<reason>; remedy: <remedy>"`` when the issue was
    built with a specific remedy, or the bare reason when it only wraps a plain
    error with the generic remedy (see :func:`startup_issue_of`).
    """

    reason: str
    remedy: str

    def __new__(cls, reason: str, remedy: str, *, render_remedy: bool = True) -> "StartupIssue":
        text = f"{reason}; remedy: {remedy}" if render_remedy else reason
        issue = super().__new__(cls, text)
        issue.reason = reason
        issue.remedy = remedy
        return issue


def startup_issue_of(error: str) -> StartupIssue:
    """Return ``error`` as a :class:`StartupIssue`, wrapping a plain one with the generic remedy."""
    if isinstance(error, StartupIssue):
        return error
    return StartupIssue(str(error), GENERIC_STARTUP_REMEDY, render_remedy=False)


class PipelineStartupError(Exception):
    """Raised when a pipeline cannot start due to configuration errors.

    All validation errors are collected and reported together so the operator
    can fix every problem in a single attempt (fail-fast, not fail-one).
    ``issues`` carries each collected error with its remedy; read it through
    :func:`issues_of`, which also covers an error raised without any.
    """

    def __init__(self, message: object = "", issues: Sequence[StartupIssue] = ()) -> None:
        super().__init__(message)
        self.issues: tuple[StartupIssue, ...] = tuple(issues)


_START_REFUSAL_CLAUSE = " cannot start — "

# A refusal's opening, after the owner prefix a called pipeline's collected problem carries.
_START_REFUSAL_PATTERN = re.compile(
    r"(?P<owner>pipeline '[^']+': )?Pipeline(?: '(?P<pipeline_id>[^']+)')?"
    + re.escape(_START_REFUSAL_CLAUSE)
)


def _start_refusal(cause: str, pipeline_id: str | None = None) -> str:
    """Word *cause* as the refusal to start a pipeline, naming it when *pipeline_id* is given."""
    subject = f"Pipeline '{pipeline_id}'" if pipeline_id else "Pipeline"
    return f"{subject}{_START_REFUSAL_CLAUSE}{cause}"


def startup_error_cause(error: BaseException) -> str:
    """Return the message of *error* without the refusal to start, for a caller that starts anyway.

    Each pipeline a refusal names stays named, once. A message without a refusal is unchanged.
    """

    def _keep_pipeline(match: re.Match[str]) -> str:
        pipeline_id = match["pipeline_id"]
        return match["owner"] or (f"pipeline '{pipeline_id}': " if pipeline_id else "")

    return _START_REFUSAL_PATTERN.sub(_keep_pipeline, str(error))


def issues_of(exc: BaseException) -> tuple[StartupIssue, ...]:
    """Return the structured issues of a startup refusal: its own, else one built from its message."""
    recorded = getattr(exc, "issues", ())
    return tuple(recorded) if recorded else (startup_issue_of(str(exc)),)


def _raise_startup_errors(errors: Sequence[str]) -> NoReturn:
    """Raise the one refusal that reports every collected startup error with its remedy."""
    joined = "\n".join(f"  - {e}" for e in errors)
    raise PipelineStartupError(
        f"Pipeline cannot start — validation errors:\n{joined}",
        issues=tuple(startup_issue_of(e) for e in errors),
    )


class RunCancelledWhilePaused(Exception):
    """Raised when a run's dispatch gate observes `runs.status == "cancelled"`.

    REQ-SERVER-037 AC-002: a paused run cancelled via `runs.cancel` must stop
    dispatching new nodes without the engine attempting its own `paused ->
    completed` transition (which `IdentityStore.transition_run` rejects, since
    the server has already written `cancelled`). Raising here unwinds
    `run_pipeline` the same way any other node-execution failure does, without
    writing anything further to `runs.status`.
    """

    def __init__(self, run_id: str) -> None:
        super().__init__(f"run {run_id} was cancelled while paused")
        self.run_id = run_id


# REQ-SERVER-037 AC-002: poll interval for the run-level pause gate, mirroring
# `_HITL_STATUS_POLL_INTERVAL` in runner.py -- fast enough that resume feels
# immediate, slow enough not to hammer the identity store.
_RUN_PAUSE_POLL_INTERVAL: float = 0.5


def _wait_while_run_paused(identity_store: "IdentityStore", run_id: str) -> str | None:
    """Block the calling thread while `run_id`'s run row reads `paused`.

    Returns the final observed status (``None`` if the run row disappeared).
    Called at the head of the dispatch loop and once more after it drains, so
    a paused run never starts a new node and never falls through to a
    `completed` transition it does not own (the server owns `runs.status`
    while a run is paused or being resumed).
    """
    run = identity_store.get_run(run_id)
    status = run["status"] if run is not None else None
    while status == RunStatus.PAUSED.value:
        time.sleep(_RUN_PAUSE_POLL_INTERVAL)
        run = identity_store.get_run(run_id)
        status = run["status"] if run is not None else None
    return status


# ---------------------------------------------------------------------------
# Expression helpers (REQ-PIPELINE-028)
# ---------------------------------------------------------------------------


def _extract_expressions(text: str) -> list[str]:
    """Return all ``${...}`` expression bodies found in *text*.

    Args:
        text: Any string that may contain ``${...}`` tokens.

    Returns:
        List of inner expression strings (the part between ``${`` and ``}``).
    """
    return _EXPR_RE.findall(text)


def _extract_node_refs(
    input_map: dict[str, str],
    additional_context: str | None = None,
    prompt: str | None = None,
) -> list[tuple[str, str]]:
    """Extract ``(node_id, output_key)`` pairs from ``${nodes.<id>.<key>}`` expressions.

    Scans every value in *input_map*, and optionally *additional_context* and
    *prompt*, for ``${nodes.*}`` tokens and returns the parsed pairs. Pass
    *additional_context* when building DAG edges so that references inside that
    field create ordering constraints (REQ-PIPELINE-028 issue #12). Pass *prompt*
    for inline-prompt agent nodes so that ``${nodes.*}`` references inside the
    inline prompt also create upstream ordering constraints (REQ-PIPELINE-036
    AC-003). Duplicate references are preserved so callers that want unique
    upstreams can deduplicate with a ``set()``.

    Args:
        input_map: A node's ``input_map`` dict (param_name -> expression).
        additional_context: Optional additional_context string to scan for
            ``${nodes.*}`` references. Only needed for DAG-edge extraction.
        prompt: Optional inline prompt string to scan for ``${nodes.*}``
            references. Only needed for DAG-edge extraction on agent nodes that
            use inline-prompt form (REQ-PIPELINE-036).

    Returns:
        List of ``(node_id, output_key)`` pairs in scan order.
    """
    sources: list[str] = list(input_map.values())
    if additional_context:
        sources.append(additional_context)
    if prompt:
        sources.append(prompt)
    refs: list[tuple[str, str]] = []
    for expr_body in (e for v in sources for e in _extract_expressions(v)):
        if expr_body.startswith("nodes."):
            rest = expr_body[len("nodes.") :]
            dot = rest.find(".")
            if dot != -1:
                refs.append((rest[:dot], rest[dot + 1 :]))
    return refs


def _group_agent_router_refs_by_producer(
    refs: list[tuple[str, str]], node_map: dict[str, "PipelineNode"]
) -> dict[str, list[str]]:
    """Group ``(producer_id, channel)`` refs by producer, AGENT_ROUTER producers only.

    A consumer wired to an ``agent_router`` node's branch channels is satisfied for
    that producer as soon as the fired channel is in ANY of the channels the
    consumer reads from it (OR-within-a-producer) -- while every OTHER wired
    producer must still independently match (AND-across, applied by the
    caller over this grouping's keys). Refs to a non-AGENT_ROUTER producer (an
    ordinary producer, or a SCRIPT routing channel -- the engine does not
    suppress untaken arms for those, see ``_suppress_untaken_branches``) are
    excluded here and left for the caller's own per-ref handling.

    Shared by ``_suppress_untaken_branches`` (the live engine's arm-suppression
    pass) and ``stub_paths.py::simulate_terminals`` (the static terminal
    simulator) so the two can never independently drift on this rule again --
    that drift is exactly what bug-009 and bug-012 were.
    """
    grouped: dict[str, list[str]] = {}
    for producer_id, channel in refs:
        if producer_id in node_map and node_map[producer_id].type == NodeType.AGENT_ROUTER:
            grouped.setdefault(producer_id, []).append(channel)
    return grouped


def _has_structured_params(input_map: dict[str, str]) -> bool:
    """True when a script node's input_map carries more than a single upstream
    passthrough, so its full resolved map should be delivered as JSON on stdin.

    The legacy single-upstream contract is exactly one param whose value is a
    bare ``${nodes.<id>.<key>}`` reference (the conventional ``upstream_output``
    passthrough) — such a node keeps the raw upstream-output string on stdin.
    Anything else — multiple params, or a param referencing ``${pipeline.*}`` /
    ``${item.*}`` or a literal — means the script expects structured fields and
    must receive the whole resolved input_map as a JSON object (REQ-PIPELINE-035).
    """
    if len(input_map) != 1:
        return len(input_map) > 1
    (only_value,) = input_map.values()
    expressions = _extract_expressions(only_value)
    # A lone pure node-ref (whole value is one ${nodes.*} token) is the legacy
    # passthrough; anything else is structured.
    if len(expressions) == 1 and only_value == "${" + expressions[0] + "}":
        return not expressions[0].startswith("nodes.")
    return True


def _bare_node_ref(expr: str) -> tuple[str, str] | None:
    """Return ``(node_id, output_key)`` if *expr* is exactly one bare
    ``${nodes.<id>.<key>}`` reference and nothing else, else ``None``.

    Generalizes the "pure node-ref" test `_has_structured_params` already
    applies to its single-key legacy-passthrough case to any input_map
    param, so `_decode_structured_inputs` can classify each param the same
    way. A malformed ``${nodes.<id>}`` (no output key) is deliberately not
    matched here -- `resolve_expression` already refuses to resolve it, so
    execution never reaches this classification for such a value.
    """
    expressions = _extract_expressions(expr)
    if len(expressions) != 1 or expr != "${" + expressions[0] + "}":
        return None
    body = expressions[0]
    if not body.startswith("nodes."):
        return None
    rest = body[len("nodes.") :]
    dot = rest.find(".")
    if dot == -1:
        return None
    return rest[:dot], rest[dot + 1 :]


def _decode_structured_inputs(
    input_map: dict[str, str],
    resolved_inputs: dict[str, str],
    value_type_resolver: Callable[[str, str], str | None],
) -> dict[str, object]:
    """Decode bare ``${nodes.*}`` structured-input values by their stored type.

    `resolve_expression`'s ``${nodes.*}`` branch always returns a node
    output's raw stored text, regardless of its recorded type -- a
    fan-out's aggregated ``list``/``dict``-typed output (REQ-PIPELINE-031
    AC-003, written by `_write_aggregated_outputs`) is stored as JSON-encoded
    text, same as a plain string. The three structured-input-assembly call
    sites (`_execute_branch_node`, `_rerun_review_producer`, and
    `run_pipeline`'s top-level dispatch loop) each fold ``resolved_inputs``
    into a script's stdin via an outer ``json.dumps(resolved_inputs)``
    (REQ-PIPELINE-035); without this decode step first, a non-string stored
    value is double-JSON-encoded -- the script sees a JSON string containing
    JSON text instead of a native array/object.

    Only entries whose *source expression* in *input_map* is a bare single
    ``${nodes.<id>.<key>}`` reference are eligible for decoding -- the exact
    same "pure node-ref" contract `_has_structured_params` already
    special-cases as the legacy single-upstream passthrough. Composed or
    interpolated string expressions (prompts, literals, multi-token values)
    are left untouched, matching their existing (already correct) behavior.

    Args:
        input_map: The node's declared param-name -> expression map.
        resolved_inputs: The already fully-resolved param-name -> text map
            (`resolve_input_map`'s output for the same *input_map*).
        value_type_resolver: ``(node_id, output_key) -> type | None``,
            mirroring the exact scope/key derivation the caller's own
            ``${nodes.*}`` value resolver already uses, so the type lookup
            reads the same stored row the value came from. Returns ``None``
            when no type is on record (e.g. a whole-node raw-blob output),
            in which case the value is left undecoded.

    Returns:
        A new dict with the same keys; each bare node-ref value is
        JSON-decoded when its stored type isn't ``"string"``, else returned
        unchanged.
    """
    decoded: dict[str, object] = {}
    for param, value in resolved_inputs.items():
        ref = _bare_node_ref(input_map.get(param, ""))
        if ref is not None:
            value_type = value_type_resolver(*ref)
            if value_type is not None and value_type != "string":
                decoded[param] = json.loads(value)
                continue
        decoded[param] = value
    return decoded


def _condition_holds(
    condition: WhenExpression,
    resolver: Callable[[str, str], str | None],
    type_resolver: Callable[[str, str], str | None],
) -> bool:
    """Evaluate a deterministic edge condition (REQ-EXTENSION-026) at traversal time.

    Resolves each node-output clause's ``node_id``/``key`` through *resolver*
    (the same ``${nodes.*}`` value lookup the caller's own scope already uses)
    and decodes it via *type_resolver* exactly as `_decode_structured_inputs`
    does for a bare node-ref input: a non-``string``-typed output (list/dict/
    number/boolean/enum) is stored as JSON text and must be decoded before
    comparison, never compared against its raw encoded form. Its ``config``
    clauses were decided once at run start (`_bind_config_clauses`). Shared by
    the top-level dispatch loop's per-edge suppression and the fan-out branch
    resolvers so both evaluate identically.
    """

    def resolve_decoded(node_id: str, key: str) -> object:
        raw_value = resolver(node_id, key)
        value_type = type_resolver(node_id, key)
        if raw_value is None or value_type is None or value_type == "string":
            return raw_value
        # The value is an untrusted node's recorded output. A malformed
        # encoding must name the node and key rather than aborting the run
        # with a bare JSONDecodeError from deep inside edge traversal.
        try:
            return json.loads(raw_value)
        except json.JSONDecodeError as exc:
            raise NodeExecutionError(
                f"edge condition '{condition.raw}': the recorded {value_type} output of "
                f"'nodes.{node_id}.{key}' is not valid JSON and cannot be compared ({exc})"
            ) from exc

    try:
        return evaluate_node_when_expression(condition, resolve_decoded)
    except TypeError as exc:
        # A comparison operator against a missing value (None) is a
        # configuration error in the pipeline, not an engine crash.
        raise NodeExecutionError(
            f"edge condition '{condition.raw}': cannot compare a recorded value ({exc})"
        ) from exc


def _parse_input_ref(raw: object, node_id: str) -> InputRef:
    """Parse a converge list entry into an :class:`InputRef`.

    Accepts only non-empty strings of the form ``<node>.<output>``.  Named
    literals (no dot) are parsed into an InputRef with no upstream set so that
    downstream validation can report them as invalid converge entries.

    Args:
        raw: The raw YAML scalar from the ``converge`` list.
        node_id: Node identifier used in error messages.

    Returns:
        :class:`InputRef` with ``upstream_node`` and ``output_channel`` set
        for well-formed references, or a bare ``InputRef()`` for literals
        (which validation will reject as non-upstream entries).

    Raises:
        ValueError: If the value is not a string or is empty.
    """
    if not isinstance(raw, str):
        raise ValueError(
            f"node '{node_id}': 'converge' entry must be a string "
            f"('<node>.<output>'); got {type(raw).__name__}"
        )
    value = raw.strip()
    if not value:
        raise ValueError(f"node '{node_id}': 'converge' entry must be a non-empty string")
    if "." in value:
        upstream, _, channel = value.partition(".")
        upstream = upstream.strip()
        channel = channel.strip()
        if not upstream or not channel or "." in channel:
            raise ValueError(
                f"node '{node_id}': 'converge' entry '{raw}' is malformed; "
                f"expected '<node>.<output>'"
            )
        return InputRef(upstream_node=upstream, output_channel=channel)
    # Named literal (no dot) — no upstream ref; validation will report the error.
    return InputRef()


_VALID_INPUT_TYPES: frozenset[str] = frozenset({t.value for t in PipelineInputType})


_STATE_PROBE_KEYS = frozenset({"script", "command", "capabilities"})


def _parse_state_probe(
    pipeline_id: str, raw_probe: object, extra_executables: frozenset[str] = frozenset()
) -> StateProbeConfig | None:
    """Parse the optional pipeline-level ``state_probe:`` block (REQ-PIPELINE-136 AC-004).

    The block is ``state_probe: {script|command: ..., capabilities: ...}``. A block that is
    not a mapping, names a key outside those three (a ``timeout`` included: the probe takes
    the default of a script node) or declares a malformed ``capabilities`` is refused naming
    the pipeline. Whether exactly one of ``script`` and ``command`` is set and whether it
    resolves is checked by ``_validate_state_probe_config``.

    Raises:
        PipelineStartupError: If the block is malformed.
    """
    if raw_probe is None:
        return None
    prefix = f"Pipeline cannot start — pipeline '{pipeline_id}': 'state_probe'"
    if not isinstance(raw_probe, dict):
        raise PipelineStartupError(
            f"{prefix} must be a mapping with 'script' or 'command'; got {type(raw_probe).__name__}"
        )
    unknown_keys = sorted(str(key) for key in raw_probe if key not in _STATE_PROBE_KEYS)
    if unknown_keys:
        raise PipelineStartupError(
            f"{prefix} accepts only {sorted(_STATE_PROBE_KEYS)}; got unknown {unknown_keys}"
        )
    for key in ("script", "command"):
        value = raw_probe.get(key)
        if value is not None and (not isinstance(value, str) or not value.strip()):
            raise PipelineStartupError(f"{prefix} '{key}' must be a non-empty string")
    try:
        capabilities = parse_node_capabilities(
            "state_probe", raw_probe.get("capabilities"), extra_executables
        )
    except ValueError as exc:
        raise PipelineStartupError(f"{prefix} {exc}") from exc
    if capabilities is not None and capabilities.repositories:
        # REQ-PIPELINE-153: the probe runs outside any node's grant, so it cannot be
        # given a repository a node would be granted.
        raise PipelineStartupError(
            f"{prefix} may not declare 'repositories'; only a script or agent node can be "
            f"granted a repository"
        )
    return StateProbeConfig(
        script=raw_probe.get("script"),
        command=raw_probe.get("command"),
        capabilities=capabilities,
    )


def _parse_schedule(raw_schedule: object) -> ScheduleConfig | None:
    """Parse the optional pipeline-level ``schedule:`` block.

    The block is ``schedule: {cron: "<5-field expression>"}``. A block that is not a mapping, or
    whose ``cron`` is not a non-empty string, is a configuration error rather than a silently
    absent schedule: a pipeline that meant to run on a timer must never start without one.
    The expression's own syntax is checked by ``_validate_schedule_config``.

    Raises:
        PipelineStartupError: If a ``schedule:`` block is present and malformed.
    """
    if raw_schedule is None:
        return None
    if not isinstance(raw_schedule, dict):
        raise PipelineStartupError(
            "Pipeline cannot start — 'schedule' must be a mapping with a 'cron' expression; "
            f"got {type(raw_schedule).__name__}"
        )
    unknown_keys = sorted(str(key) for key in raw_schedule if key != "cron")
    if unknown_keys:
        raise PipelineStartupError(
            f"Pipeline cannot start — 'schedule' accepts only 'cron'; got {unknown_keys}"
        )
    cron_expression = raw_schedule.get("cron")
    if not isinstance(cron_expression, str) or not cron_expression.strip():
        raise PipelineStartupError(
            "Pipeline cannot start — 'schedule.cron' must be a non-empty 5-field cron expression"
        )
    return ScheduleConfig(cron=cron_expression.strip())


def _parse_pipeline_inputs(raw_inputs: object) -> dict[str, PipelineInputConfig]:
    """Parse and structurally validate the top-level ``inputs:`` block.

    Each map entry has ``input_id`` as the key and a descriptor mapping as the
    value. Raises :exc:`PipelineStartupError` on structural errors so callers
    can surface all issues together.

    Semantic checks (hitl_node resolution, collision detection, reference
    resolution) are deferred to ``validate_pipeline_startup``.

    Args:
        raw_inputs: Raw YAML value of the top-level ``inputs:`` key.

    Returns:
        Dict mapping ``input_id`` to :class:`PipelineInputConfig`.

    Raises:
        PipelineStartupError: If the block structure is invalid.
    """
    if not isinstance(raw_inputs, dict):
        raise PipelineStartupError(
            "Pipeline cannot start — 'inputs' must be a mapping of input_id: descriptor"
        )

    result: dict[str, PipelineInputConfig] = {}
    errors: list[str] = []

    for input_id, raw_desc in raw_inputs.items():
        if not isinstance(input_id, str) or not input_id.strip():
            errors.append("'inputs' keys must be non-empty strings")
            continue
        input_id = input_id.strip()

        if not isinstance(raw_desc, dict):
            errors.append(
                f"'inputs.{input_id}' descriptor must be a mapping; got {type(raw_desc).__name__}"
            )
            continue

        # type
        raw_type = raw_desc.get("type")
        if not isinstance(raw_type, str) or raw_type not in _VALID_INPUT_TYPES:
            errors.append(
                f"'inputs.{input_id}': 'type' must be one of "
                f"{sorted(_VALID_INPUT_TYPES)}; got {raw_type!r}"
            )
            continue

        # label
        raw_label = raw_desc.get("label")
        if not isinstance(raw_label, str) or not raw_label.strip():
            errors.append(f"'inputs.{input_id}': 'label' must be a non-empty string")
            continue

        # source
        raw_source = raw_desc.get("source")
        if not isinstance(raw_source, str) or raw_source not in VALID_INPUT_SOURCES:
            errors.append(
                f"'inputs.{input_id}': 'source' must be one of "
                f"{sorted(VALID_INPUT_SOURCES)}; got {raw_source!r}"
            )
            continue

        # hitl_node (required for source: hitl)
        raw_hitl_node = raw_desc.get("hitl_node")
        hitl_node: str | None = None
        if raw_source == PipelineInputSource.HITL.value:
            if not isinstance(raw_hitl_node, str) or not raw_hitl_node.strip():
                errors.append(
                    f"'inputs.{input_id}': 'hitl_node' is required and must be a "
                    f"non-empty string when source is 'hitl'"
                )
                continue
            hitl_node = raw_hitl_node.strip()
        elif raw_hitl_node is not None:
            errors.append(
                f"'inputs.{input_id}': 'hitl_node' is only valid when source is 'hitl'; "
                f"source is '{raw_source}'"
            )
            continue

        # A ``session`` input is handed down by a caller's ``base_session`` and
        # must be paired exactly with ``source: caller`` (REQ-PIPELINE-079
        # AC-001); ``caller`` is not valid for any other declared type.
        if raw_type == PipelineInputType.SESSION.value:
            if raw_source != PipelineInputSource.CALLER.value:
                errors.append(
                    f"'inputs.{input_id}': type 'session' requires "
                    f"'source: caller'; got 'source: {raw_source}'"
                )
                continue
        elif raw_source == PipelineInputSource.CALLER.value:
            errors.append(
                f"'inputs.{input_id}': 'source: caller' is only valid when "
                f"type is 'session'; type is '{raw_type}'"
            )
            continue

        # choices (required for type: choice)
        raw_choices = raw_desc.get("choices")
        choices: list[str] | None = None
        if raw_type == "choice":
            if not isinstance(raw_choices, list) or not raw_choices:
                errors.append(
                    f"'inputs.{input_id}': 'choices' must be a non-empty list when type is 'choice'"
                )
                continue
            choices = [str(c) for c in raw_choices]
        elif raw_type == PipelineInputType.SESSION.value and raw_choices is not None:
            errors.append(f"'inputs.{input_id}': 'choices' is not valid when type is 'session'")
            continue
        elif raw_choices is not None:
            errors.append(f"'inputs.{input_id}': 'choices' is only valid when type is 'choice'")
            continue

        # default (optional; never valid for type: session)
        raw_default = raw_desc.get("default")
        default: str | None = None
        if raw_type == PipelineInputType.SESSION.value and raw_default is not None:
            errors.append(f"'inputs.{input_id}': 'default' is not valid when type is 'session'")
            continue
        if raw_default is not None:
            default = str(raw_default)

        result[input_id] = PipelineInputConfig(
            type=PipelineInputType(raw_type),
            label=raw_label.strip(),
            source=PipelineInputSource(raw_source),
            hitl_node=hitl_node,
            choices=choices,
            default=default,
        )

    session_inputs = [
        input_id for input_id, cfg in result.items() if cfg.type == PipelineInputType.SESSION
    ]
    if len(session_inputs) > 1:
        errors.append(
            "a pipeline may declare at most one 'type: session' input; "
            f"found {sorted(session_inputs)}"
        )

    if errors:
        joined = "\n".join(f"  - {e}" for e in errors)
        raise PipelineStartupError(f"Pipeline cannot start — 'inputs' block errors:\n{joined}")

    return result


def _parse_pipeline_context(
    raw_context: object,
    declared_variable_and_input_ids: set[str],
) -> dict[str, str]:
    """Parse and structurally validate the top-level ``context:`` block (REQ-UI-063 AC-003).

    Each entry declares one ``InvocationContext`` field (:data:`VALID_CONTEXT_FIELDS`) relevant
    to this pipeline's launch dialog; the mapped value is the field's declared mode, currently
    always the literal string ``"relevant"`` (:data:`VALID_CONTEXT_MODES`).

    A declared field name must not collide with an already-declared ``variables:``/``inputs:``
    key — an unambiguous 1:1 name-to-source mapping keeps ``${pipeline.<key>}`` resolution simple
    with no silent-override ambiguity between two independently-authored blocks.

    Args:
        raw_context: Raw YAML value of the top-level ``context:`` key.
        declared_variable_and_input_ids: Keys already claimed by ``variables:``/``inputs:``,
            checked for collision.

    Returns:
        Dict mapping declared field name to its declared mode.

    Raises:
        PipelineStartupError: If the block structure is invalid.
    """
    if not isinstance(raw_context, dict):
        raise PipelineStartupError(
            "Pipeline cannot start — 'context' must be a mapping of field_name: 'relevant'"
        )

    result: dict[str, str] = {}
    errors: list[str] = []

    for raw_field, raw_mode in raw_context.items():
        if not isinstance(raw_field, str) or raw_field not in VALID_CONTEXT_FIELDS:
            errors.append(
                f"'context' field {raw_field!r} must be one of {sorted(VALID_CONTEXT_FIELDS)}"
            )
            continue
        if not isinstance(raw_mode, str) or raw_mode not in VALID_CONTEXT_MODES:
            errors.append(
                f"'context.{raw_field}' must be one of {sorted(VALID_CONTEXT_MODES)}; "
                f"got {raw_mode!r}"
            )
            continue
        if raw_field in declared_variable_and_input_ids:
            errors.append(
                f"'context.{raw_field}' collides with an already-declared "
                f"'variables' or 'inputs' key '{raw_field}'; a context field "
                f"name must be exclusive to the 'context' block"
            )
            continue
        result[raw_field] = raw_mode

    if errors:
        joined = "\n".join(f"  - {e}" for e in errors)
        raise PipelineStartupError(f"Pipeline cannot start — 'context' block errors:\n{joined}")

    return result


def _parse_input_map(raw: object, node_id: str) -> tuple[dict[str, str], dict[str, WhenExpression]]:
    """Parse a non-HITL node's ``input`` YAML value into an expression map.

    Accepts only a YAML mapping (``dict``) or absence (``None`` / key not
    present).  The single-string form (``input: <node>.output``) is no longer
    accepted (REQ-PIPELINE-028 AC-006).

    A map value may also take the object form ``{from: <expr>, when:
    "nodes.<id>.<key>..."}`` (REQ-EXTENSION-026): a deterministic per-edge
    condition alongside today's plain-string upstream reference. The ``from``
    string is returned in the first map, unchanged, so
    ``PipelineNode.input_map`` keeps its existing string-valued shape
    (``resolve_input_map`` and every other consumer are unaffected); the
    parsed condition is returned separately, keyed by the same param name.

    Args:
        raw: The raw YAML value of the ``input:`` key.
        node_id: Node identifier used in error messages.

    Returns:
        A tuple of ``(input_map, input_conditions)``. ``input_map`` maps
        param names to expression strings; empty when ``raw`` is ``None``
        (entry node with no upstream dependencies). ``input_conditions``
        maps param names to their parsed edge condition; empty when no map
        value declares one.

    Raises:
        ValueError: If the value is a string, list, or otherwise invalid.
    """
    if raw is None:
        return {}, {}
    if isinstance(raw, str):
        raise ValueError(
            f"node '{node_id}': 'input' must be a mapping of "
            f"param_name: expression (string form is no longer accepted; "
            f"use '{{param: \"${{nodes.<id>.output}}\"}}')"
        )
    if isinstance(raw, list):
        raise ValueError(
            f"node '{node_id}': 'input' must be a mapping of param_name: expression; got a list"
        )
    if not isinstance(raw, dict):
        raise ValueError(
            f"node '{node_id}': 'input' must be a mapping of "
            f"param_name: expression; got {type(raw).__name__}"
        )
    result: dict[str, str] = {}
    conditions: dict[str, WhenExpression] = {}
    for param, expr in raw.items():
        if not isinstance(param, str) or not param.strip():
            raise ValueError(
                f"node '{node_id}': 'input' map key must be a non-empty string; got {param!r}"
            )
        param = param.strip()
        if isinstance(expr, dict):
            if "from" not in expr:
                raise ValueError(
                    f"node '{node_id}': 'input' map value for '{param}' is an "
                    f"object and must declare 'from'"
                )
            from_value = expr["from"]
            if not isinstance(from_value, (str, int, float, bool)):
                raise ValueError(
                    f"node '{node_id}': 'input' map value for '{param}.from' "
                    f"must be a scalar (string, number, or boolean); "
                    f"got {type(from_value).__name__}"
                )
            result[param] = str(from_value)
            raw_when = expr.get("when")
            extra_keys = set(expr) - {"from", "when", "required"}
            if extra_keys:
                raise ValueError(
                    f"node '{node_id}': 'input' map value for '{param}' has "
                    f"unexpected key(s) {sorted(extra_keys)}; only 'from', "
                    f"'when' and 'required' are valid"
                )
            if "required" in expr and not isinstance(expr["required"], bool):
                raise ValueError(
                    f"node '{node_id}': 'input' map value for '{param}.required' "
                    f"must be a boolean; got {expr['required']!r}"
                )
            if raw_when is not None:
                try:
                    when_expr = parse_when_expression(raw_when)
                except WhenExpressionError as exc:
                    raise ValueError(
                        f"node '{node_id}': 'input' map value for '{param}.when': {exc}"
                    ) from exc
                if not when_expr.node_clauses:
                    raise ValueError(
                        f"node '{node_id}': 'input' map value for "
                        f"'{param}.when' must contain a 'nodes.<id>.<key>' "
                        f"clause; got {raw_when!r}"
                    )
                conditions[param] = when_expr
            continue
        if not isinstance(expr, (str, int, float, bool)):
            raise ValueError(
                f"node '{node_id}': 'input' map value for '{param}' must be a "
                f"scalar (string, number, or boolean); got {type(expr).__name__}"
            )
        result[param] = str(expr)
    return result, conditions


def _parse_required_inputs(raw: object) -> frozenset[str]:
    """Return the param names of an ``input:`` map whose object form declares ``required: true``.

    A required edge (REQ-EXTENSION-148) makes its consumer follow the producer's own
    state: a producer that was suppressed suppresses the consumer too, even when the
    consumer also reads a live node outside the producer's arm. ``_parse_input_map``
    has already validated the shape, so only a mapping of object values is read here.
    """
    if not isinstance(raw, dict):
        return frozenset()
    return frozenset(
        param.strip()
        for param, expr in raw.items()
        if isinstance(param, str) and isinstance(expr, dict) and expr.get("required") is True
    )


_VALID_OUTPUT_MODES: frozenset[str] = frozenset({"return_code", "stdout", "output_file"})


def _parse_outputs_block(raw_outputs: object, node_id: str) -> ScriptOutputsConfig:
    """Parse and structurally validate an ``outputs`` block from a YAML node.

    Performs only structural checks (type correctness, required fields).
    Semantic checks (duplicate output names, reserved-word cross-mode usage,
    expression/mode consistency) are handled by ``_validate_script_outputs_config``.

    Args:
        raw_outputs: Raw YAML value of the ``outputs:`` key.
        node_id: Node identifier used in error messages.

    Returns:
        :class:`ScriptOutputsConfig` with fields populated.

    Raises:
        ValueError: If the block structure is invalid.
    """
    if not isinstance(raw_outputs, dict):
        raise ValueError(
            f"node '{node_id}': 'outputs' must be a mapping; got {type(raw_outputs).__name__}"
        )
    raw_mode = raw_outputs.get("mode")
    if not isinstance(raw_mode, str) or raw_mode not in _VALID_OUTPUT_MODES:
        raise ValueError(
            f"node '{node_id}': 'outputs.mode' must be one of "
            f"{sorted(_VALID_OUTPUT_MODES)}; got {raw_mode!r}"
        )
    raw_map = raw_outputs.get("map")
    if not isinstance(raw_map, dict):
        raise ValueError(
            f"node '{node_id}': 'outputs.map' must be a mapping; "
            f"got {type(raw_map).__name__ if raw_map is not None else 'missing'}"
        )
    parsed_map: dict[str, str] = {}
    for key, value in raw_map.items():
        if not isinstance(value, str) or not value.strip():
            raise ValueError(
                f"node '{node_id}': 'outputs.map' values must be non-empty strings; "
                f"got {value!r} for key {key!r}"
            )
        parsed_map[key] = value.strip()

    raw_default = raw_outputs.get("default")
    default: str | None = None
    if raw_default is not None:
        if not isinstance(raw_default, str) or not raw_default.strip():
            raise ValueError(
                f"node '{node_id}': 'outputs.default' must be a non-empty string; "
                f"got {raw_default!r}"
            )
        default = raw_default.strip()

    raw_expression = raw_outputs.get("expression")
    expression: str | None = None
    if raw_expression is not None:
        if not isinstance(raw_expression, str) or not raw_expression.strip():
            raise ValueError(
                f"node '{node_id}': 'outputs.expression' must be a non-empty string; "
                f"got {raw_expression!r}"
            )
        expression = raw_expression.strip()

    return ScriptOutputsConfig(
        mode=raw_mode,
        map=parsed_map,
        default=default,
        expression=expression,
    )


# Top-level keys the REQ-PIPELINE-020 routing block itself consumes; any other
# key in the same ``outputs:`` mapping is a REQ-PIPELINE-034 per-key entry.
_OUTPUTS_ROUTING_KEYS: frozenset[str] = frozenset({"mode", "map", "default", "expression"})


def _parse_script_interpreter(
    node_id: str, raw: dict, node_type: NodeType
) -> ScriptInterpreter | None:
    """Parse the optional ``interpreter:`` field of a ``script`` node (REQ-PIPELINE-139).

    Only a script file has an interpreter to replace, so the field is refused on every
    other node type and on a ``command:`` node. An inline ``script:`` body needs the
    workspace to be recognised, so ``_validate_script_interpreter_target`` refuses it.
    """
    value = raw.get("interpreter")
    if value is None:
        return None
    if node_type != NodeType.SCRIPT:
        raise ValueError(f"node '{node_id}': 'interpreter' is only valid on 'script' nodes")
    accepted = [member.value for member in ScriptInterpreter]
    if value not in accepted:
        raise ValueError(
            f"node '{node_id}': 'interpreter' must be one of "
            f"{', '.join(repr(item) for item in accepted)}; got {value!r}"
        )
    if raw.get("command") is not None:
        raise ValueError(
            f"node '{node_id}': 'interpreter' is not valid on a 'command:' node; "
            f"only a 'script:' file has an interpreter to replace"
        )
    return ScriptInterpreter(value)


def _check_stdout_routing_conflict(
    raw_outputs: dict, outputs_config: ScriptOutputsConfig, node_id: str
) -> None:
    """Reject a node declaring both 020's ``mode: stdout`` routing and 034's
    per-key ``outputs.<name>: "stdout"`` shorthand (AC-006/AC-006a).

    Both consumers read the same single physical stdout line -- one to route
    control flow, the other to capture a value -- so declaring both on the
    same node is an irreconcilable conflict, rejected at registration.
    """
    if outputs_config.mode != "stdout":
        return
    conflicting = sorted(
        key
        for key, value in raw_outputs.items()
        if key not in _OUTPUTS_ROUTING_KEYS and value == "stdout"
    )
    if not conflicting:
        return
    raise ValueError(
        f"node '{node_id}': 'outputs.mode: stdout' (REQ-PIPELINE-020 routing) "
        f"and 'outputs.{conflicting[0]}: \"stdout\"' (REQ-PIPELINE-034 per-key "
        f"shorthand) both consume the node's single stdout line; a script has "
        f"only one stdout stream, so it cannot simultaneously route control "
        f"flow and supply a captured output value -- declare only one of the "
        f"two stdout consumers"
    )


def _parse_script_output_schema(
    raw_outputs: object, node_id: str
) -> tuple[dict[str, OutputField], frozenset[str]]:
    """Parse a script node's typed ``outputs:`` schema.

    Handles the REQ-PIPELINE-034 AC-005 per-key ``"stdout"`` shorthand: a key
    whose value is the literal string ``"stdout"`` sources its value from the
    last non-empty stripped line of the script's stdout at runtime rather than
    from ``$ARTALIZED_OUTPUT_FILE``, and is otherwise treated as a required
    ``string`` output for schema-validation purposes. Every other key uses the
    ordinary ``{type, values?, required?}`` spec (REQ-PIPELINE-032).

    Returns:
        Tuple of (parsed output schema, set of keys using the stdout shorthand).
    """
    if not isinstance(raw_outputs, dict):
        raise ValueError(
            f"node '{node_id}': 'outputs' must be a mapping; got {type(raw_outputs).__name__}"
        )
    stdout_keys: set[str] = set()
    normalized: dict[object, object] = {}
    for key, spec in raw_outputs.items():
        if spec == "stdout":
            if not isinstance(key, str) or not key.strip():
                raise ValueError(
                    f"node '{node_id}': output key must be a non-empty string; got {key!r}"
                )
            stdout_keys.add(key.strip())
            normalized[key] = {"type": "string", "required": True}
        else:
            normalized[key] = spec
    try:
        schema = parse_output_schema(normalized, f"node '{node_id}'")
    except OutputSchemaError as exc:
        raise ValueError(str(exc)) from exc
    return schema, frozenset(stdout_keys)


# Matches a '{name}' or '{name[*]}' placeholder token inside an 'invoke.args'
# template string. Shared between registration-time reference validation
# (_validate_invoke_args_refs) and runtime rendering (runner.py) so both sides
# agree on exactly what counts as a placeholder.
_INVOKE_PLACEHOLDER_RE = re.compile(r"\{([A-Za-z_][A-Za-z0-9_]*)(\[\*\])?\}")


def _parse_invoke_block(raw_invoke: object, node_id: str) -> InvokeConfig:
    """Parse a ``script`` node's optional ``invoke:`` CLI-args template block
    (REQ-PIPELINE-034 AC-002).

    Structural validation only: ``args`` must be a non-empty list of strings.
    Template placeholder *names* are cross-checked against the node's own
    ``input:`` map at registration (:func:`_validate_invoke_args_refs`, Fail
    Fast at Startup) -- both are known statically since ``{name}``/
    ``{name[*]}`` interpolate only from ``input:`` map *keys* (OQ-1), never
    from resolved runtime values. Only the actual *values* substituted for
    each placeholder are resolved at invocation time.
    """
    if not isinstance(raw_invoke, dict):
        raise ValueError(
            f"node '{node_id}': 'invoke' must be a mapping; got {type(raw_invoke).__name__}"
        )
    raw_args = raw_invoke.get("args")
    if not isinstance(raw_args, list) or not raw_args:
        raise ValueError(f"node '{node_id}': 'invoke.args' must be a non-empty list of strings")
    args: list[str] = []
    for i, item in enumerate(raw_args):
        if not isinstance(item, str) or not item:
            raise ValueError(
                f"node '{node_id}': 'invoke.args[{i}]' must be a non-empty string; got {item!r}"
            )
        args.append(item)
    return InvokeConfig(args=args)


def _parse_subpipeline_call_inputs(
    raw_inputs: dict,
) -> tuple[dict[str, str], dict[str, str]]:
    """Parse a ``pipeline`` node's call-site ``inputs:`` block (REQ-PIPELINE-030 AC-001a/AC-001b).

    Three per-entry shapes are accepted:

    - ``<name>: "${...}"`` — an expression resolved in the **parent's** scope.
    - ``<name>: <scalar>`` — a literal value (the pre-REQ-PIPELINE-030 form,
      retained unchanged as a valid subset).
    - ``<name>: {default: <scalar>}`` — an optional parameter the call site
      binds no parent value for; the engine seeds the declared scalar.

    Returns:
        ``(bound, defaults)`` — ``bound`` holds the expression/literal
        bindings, ``defaults`` the longhand optional entries.

    Raises:
        ValueError: If an entry is neither a scalar nor a well-formed
            ``{default: <scalar>}`` mapping.
    """
    bound: dict[str, str] = {}
    defaults: dict[str, str] = {}
    for raw_key, raw_value in raw_inputs.items():
        name = str(raw_key)
        if isinstance(raw_value, dict):
            unknown = sorted(set(raw_value) - {"default"})
            if unknown:
                raise ValueError(
                    f"'pipeline' node input '{name}' longhand form accepts only "
                    f"'default'; got unexpected key(s) {unknown}"
                )
            if "default" not in raw_value:
                raise ValueError(
                    f"'pipeline' node input '{name}' longhand form requires a "
                    f"'default' key ({{default: <scalar>}})"
                )
            scalar = raw_value["default"]
            if isinstance(scalar, (dict, list)):
                raise ValueError(
                    f"'pipeline' node input '{name}' default must be a scalar "
                    f"value; got {type(scalar).__name__}"
                )
            defaults[name] = "" if scalar is None else str(scalar)
            continue
        if isinstance(raw_value, list):
            raise ValueError(
                f"'pipeline' node input '{name}' must be a '${{...}}' expression, "
                f"a scalar literal, or a {{default: <scalar>}} mapping; got list"
            )
        bound[name] = "" if raw_value is None else str(raw_value)
    return bound, defaults


def _parse_subpipeline_outputs(raw_outputs: object) -> dict[str, SubpipelineOutput]:
    """Parse a pipeline's top-level ``outputs:`` block (REQ-PIPELINE-030 AC-001).

    Each entry declares one value the pipeline returns to its caller when it is
    invoked as a subpipeline. Two shapes are accepted:

    - shorthand ``<name>: "${...}"`` — binding expression, type ``string``;
    - longhand ``<name>: {type: <type>, value: "${...}"}`` — an explicit type,
      including the parametrised ``list[<inner_type>]`` form used when the entry
      binds a fan-out aggregated output (AC-003a).

    An empty block is valid: a subpipeline may declare zero outputs
    (fire-and-forget composition).

    Raises:
        PipelineStartupError: If the block or any entry is malformed.
    """
    if not isinstance(raw_outputs, dict):
        raise PipelineStartupError(
            "Pipeline cannot start — 'outputs' must be a mapping of "
            "output_name -> '${...}' expression or {type, value}; got "
            f"{type(raw_outputs).__name__}"
        )
    parsed: dict[str, SubpipelineOutput] = {}
    for raw_name, raw_entry in raw_outputs.items():
        name = str(raw_name).strip()
        if not name:
            raise PipelineStartupError(
                "Pipeline cannot start — 'outputs' keys must be non-empty strings"
            )
        if isinstance(raw_entry, str):
            parsed[name] = SubpipelineOutput(type="string", value=raw_entry.strip())
            continue
        if not isinstance(raw_entry, dict):
            raise PipelineStartupError(
                f"Pipeline cannot start — 'outputs.{name}' must be a "
                f"'${{...}}' expression string or a {{type, value}} mapping; "
                f"got {type(raw_entry).__name__}"
            )
        unknown = sorted(set(raw_entry) - {"type", "value"})
        if unknown:
            raise PipelineStartupError(
                f"Pipeline cannot start — 'outputs.{name}' accepts only 'type' "
                f"and 'value'; got unexpected key(s) {unknown}"
            )
        declared_type = raw_entry.get("type")
        value = raw_entry.get("value")
        if not isinstance(declared_type, str) or not declared_type.strip():
            raise PipelineStartupError(
                f"Pipeline cannot start — 'outputs.{name}.type' must be a non-empty string"
            )
        if not isinstance(value, str) or not value.strip():
            raise PipelineStartupError(
                f"Pipeline cannot start — 'outputs.{name}.value' must be a "
                f"non-empty '${{...}}' expression string"
            )
        normalised_type = declared_type.strip()
        if not _is_valid_subpipeline_output_type(normalised_type):
            raise PipelineStartupError(
                f"Pipeline cannot start — 'outputs.{name}.type' is "
                f"'{normalised_type}'; expected one of "
                f"{sorted(VALID_SUBPIPELINE_OUTPUT_SCALARS)} or the "
                f"parametrised form 'list[<inner_type>]'"
            )
        parsed[name] = SubpipelineOutput(type=normalised_type, value=value.strip())
    return parsed


def _is_valid_subpipeline_output_type(declared: str) -> bool:
    """Return True when ``declared`` is a supported subpipeline output type."""
    if declared in VALID_SUBPIPELINE_OUTPUT_SCALARS:
        return True
    match = _LIST_TYPE_RE.match(declared)
    return match is not None and match.group(1) in VALID_SUBPIPELINE_OUTPUT_SCALARS


def _parse_fan_out_aggregation(raw_outputs: object, node_id: str) -> dict[str, AggregatedOutputRef]:
    """Parse a ``fan-out`` node's ``outputs:`` aggregation block (REQ-PIPELINE-031 AC-001).

    Each value must be an ``${nodes.<inner_id>.<output_key>}[]`` expression; the
    trailing ``[]`` is the only supported collect mode in v1. Structural errors
    (non-mapping, missing suffix, malformed reference) fail fast at parse time so
    they surface alongside other node parse errors.

    Args:
        raw_outputs: Raw YAML value of the ``outputs:`` key on a fan-out node.
        node_id: Node identifier used in error messages.

    Returns:
        Map of aggregated name to :class:`AggregatedOutputRef`.

    Raises:
        ValueError: If the block structure or any expression is invalid.
    """
    if not isinstance(raw_outputs, dict):
        raise ValueError(
            f"node '{node_id}': 'fan-out' 'outputs' must be a mapping of "
            f"aggregated_name -> '${{nodes.<inner_id>.<key>}}[]'; "
            f"got {type(raw_outputs).__name__}"
        )
    if not raw_outputs:
        raise ValueError(
            f"node '{node_id}': 'fan-out' 'outputs' block must declare at least "
            f"one aggregated output"
        )
    aggregated: dict[str, AggregatedOutputRef] = {}
    for agg_name, expr in raw_outputs.items():
        if not isinstance(expr, str):
            raise ValueError(
                f"node '{node_id}': 'fan-out' aggregated output '{agg_name}' must "
                f"be an '${{nodes.<inner_id>.<key>}}[]' string; "
                f"got {type(expr).__name__}"
            )
        match = _AGGREGATION_RE.match(expr.strip())
        if match is None:
            raise ValueError(
                f"node '{node_id}': 'fan-out' aggregated output '{agg_name}' has "
                f"expression {expr!r}; expected "
                f"'${{nodes.<inner_id>.<output_key>}}[]' (the '[]' suffix marks "
                f"collect-across-branches)"
            )
        aggregated[agg_name] = AggregatedOutputRef(
            inner_node_id=match.group(1),
            output_key=match.group(2),
        )
    return aggregated


def _parse_output_contract(node_id: str, raw: object) -> OutputContract:
    """Parse a node's optional ``produces:`` block (REQ-PIPELINE-051 AC-001).

    ``in_band`` defaults to ``True`` and ``out_of_band`` defaults to an empty
    list when ``produces:`` is absent entirely, matching the implicit
    contract every node had before this requirement — no pre-existing
    pipeline needs to change.

    Raises:
        ValueError: If ``produces:`` is present but malformed, or declares
            neither an in-band output nor any out-of-band path (a node must
            produce *something* for another node to ever consume or review).
    """
    if raw is None:
        return OutputContract()
    if not isinstance(raw, dict):
        raise ValueError(
            f"node '{node_id}': 'produces' must be a mapping with optional "
            f"'in_band' (boolean), 'out_of_band' (list of path strings) and "
            f"'decision_form' (mapping) keys"
        )
    raw_in_band = raw.get("in_band", True)
    if not isinstance(raw_in_band, bool):
        raise ValueError(
            f"node '{node_id}': 'produces.in_band' must be a boolean; "
            f"got {type(raw_in_band).__name__}"
        )
    raw_out_of_band = raw.get("out_of_band", [])
    if not isinstance(raw_out_of_band, list) or any(
        not isinstance(p, str) or not p.strip() for p in raw_out_of_band
    ):
        raise ValueError(
            f"node '{node_id}': 'produces.out_of_band' must be a list of non-empty path strings"
        )
    if not raw_in_band and not raw_out_of_band:
        raise ValueError(
            f"node '{node_id}': 'produces' declares neither an in-band "
            f"output ('in_band: true') nor any out-of-band path "
            f"('out_of_band: [...]'); a node's output contract must declare "
            f"at least one"
        )
    decision_form = None
    if "decision_form" in raw:
        if not raw_in_band:
            raise ValueError(
                f"node '{node_id}': 'produces.decision_form' requires 'in_band: true'; "
                f"the form's rows are read from the node's in-band typed output"
            )
        try:
            decision_form = parse_decision_form(raw["decision_form"], f"node '{node_id}'")
        except OutputSchemaError as exc:
            raise ValueError(str(exc)) from exc
    return OutputContract(
        in_band=raw_in_band,
        out_of_band_paths=tuple(p.strip() for p in raw_out_of_band),
        decision_form=decision_form,
    )


def _parse_base_session(
    node_id: str, raw: dict, context_raw: str, node_type: NodeType
) -> str | None:
    """Parse and validate a node's optional ``base_session`` field (REQ-PIPELINE-078,
    REQ-PIPELINE-079).

    Accepts the literal ``"predecessor"``, an upstream node id, or (on a
    ``shared``-context node) the callee-side reference form
    ``"inputs.<name>"`` naming a ``type: session`` pipeline input; all are
    kept as authored (not normalized to ``None``) so the value round-trips
    unchanged through the editor. Valid on a ``shared``-context node (the
    receiving side within a pipeline) or on a ``pipeline`` node (the caller
    side, naming an ancestor in the *calling* pipeline — a ``pipeline`` node
    has no ``context`` mode of its own). Any other node type is an author
    error, not a silently ignored field.
    """
    base_session_raw = raw.get("base_session")
    if base_session_raw is None:
        return None
    if not isinstance(base_session_raw, str) or not base_session_raw.strip():
        raise ValueError(
            f"node '{node_id}': 'base_session' must be a non-empty string "
            f"('predecessor', an upstream node id, or 'inputs.<name>'); "
            f"got {type(base_session_raw).__name__ if not isinstance(base_session_raw, str) else 'empty string'}"
        )
    session_modes = (ContextMode.SHARED.value, ContextMode.FORK.value)
    if context_raw not in session_modes and node_type != NodeType.PIPELINE:
        raise ValueError(
            f"node '{node_id}': 'base_session' is only valid on a node with "
            f"'context: shared' or 'context: fork', or on a 'pipeline' node; this node declares "
            f"'context: {context_raw}' and type '{node_type.value}'"
        )
    return base_session_raw


def _parse_output_retry_budget(raw: dict, node_type: NodeType) -> int | None:
    """Parse an optional per-node ``retry_budget:`` output-retry override.

    REQ-EXTENSION-036 AC-003. ``None`` (the key absent) means the node uses
    the engine-wide ``EngineConfig.agent_output_retry_budget`` default, so
    every existing pipeline keeps its current behaviour. The value is bounded
    by the same ceiling as the engine-wide env var: this is a per-node
    override, not an unbounded escape hatch.
    """
    if "retry_budget" not in raw:
        return None
    if node_type is not NodeType.AGENT:
        raise ValueError(
            f"'retry_budget' is only accepted on 'agent' nodes "
            f"(output-schema retry); got type '{node_type.value}'"
        )
    value = raw["retry_budget"]
    if not isinstance(value, int) or isinstance(value, bool):
        raise ValueError(f"'retry_budget' must be an integer; got {value!r}")
    if value < 0 or value > MAX_AGENT_OUTPUT_RETRY_BUDGET:
        raise ValueError(
            f"'retry_budget' must be between 0 and {MAX_AGENT_OUTPUT_RETRY_BUDGET}; got {value}"
        )
    return value


def _parse_node_cache_ttl(node_id: str, raw: dict, node_type: NodeType) -> CacheTtl | None:
    """Parse a node's optional ``cache_ttl:`` prompt-cache TTL override.

    REQ-PIPELINE-088 AC-001/AC-002/AC-004. ``None`` (the key absent or
    explicit ``null``) means this node declares no override and falls back
    to the pipeline-level default. Accepted only on nodes that invoke an AI
    tool (``AI_INVOKING_NODE_TYPES``) -- mirrors the ``context: fork``
    restriction above, since a node that never spawns its own claude
    subprocess has nothing for a cache TTL to apply to. An invalid value is
    rejected at load/validation time (Fail Fast at Startup), never passed
    through to the runner.
    """
    if "cache_ttl" not in raw or raw["cache_ttl"] is None:
        return None
    if node_type not in AI_INVOKING_NODE_TYPES:
        raise ValueError(
            f"node '{node_id}': 'cache_ttl' is only valid on nodes that invoke an AI "
            f"tool ({AI_INVOKING_NODE_TYPE_NAMES})"
        )
    return _parse_cache_ttl_value(raw["cache_ttl"], error_prefix=f"node '{node_id}': ")


def _parse_node_side_effects(
    node_id: str, raw: dict, node_type: NodeType
) -> tuple[SideEffects, bool]:
    """Parse a node's optional ``side_effects:`` replay declaration (REQ-PIPELINE-108).

    Returns the resolved value and whether the node declared it. A missing key
    resolves to ``EXTERNAL`` (never repeat an external action live) and is
    reported as undeclared, so startup can tell an explicit declaration on a
    structural node, which is refused, from the default every node carries.
    An unknown value is a startup error naming the node and the valid values.
    """
    if "side_effects" not in raw:
        return SideEffects.EXTERNAL, False
    valid_values = [member.value for member in SideEffects]
    raw_value = raw["side_effects"]
    if not isinstance(raw_value, str) or raw_value not in valid_values:
        raise ValueError(
            f"node '{node_id}': 'side_effects' must be one of {valid_values}; got {raw_value!r}"
        )
    return SideEffects(raw_value), True


def _parse_node_group(node_id: str, raw: dict) -> str | None:
    """Parse a node's optional ``group:`` name, trimmed; valid on every node type."""
    if "group" not in raw:
        return None
    value = raw["group"]
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"node '{node_id}': 'group' must be a non-empty string; got {value!r}")
    return value.strip()


def _parse_group_parent(name: str, entry: object) -> str | None:
    """Parse one ``groups:`` entry and return the trimmed parent name, if it has one."""
    if entry is None:
        return None
    if not isinstance(entry, dict):
        raise ValueError(
            f"group '{name}': entry must be a mapping with an optional 'parent'; "
            f"got {type(entry).__name__}"
        )
    unknown_keys = [key for key in entry if key != "parent"]
    if unknown_keys:
        raise ValueError(f"group '{name}': unknown keys {unknown_keys}; only 'parent' is valid")
    if "parent" not in entry:
        return None
    parent = entry["parent"]
    if not isinstance(parent, str) or not parent.strip():
        raise ValueError(f"group '{name}': 'parent' must be a non-empty string; got {parent!r}")
    return parent.strip()


def _parse_pipeline_groups(raw_groups: object) -> dict[str, str | None]:
    """Parse the ``groups:`` block into a map of group name to parent name.

    Names are trimmed. A parent needs no entry of its own; parent cycles are
    checked at startup by :func:`_validate_node_groups`.
    """
    if raw_groups is None:
        return {}
    if not isinstance(raw_groups, dict):
        raise ValueError(
            f"'groups' must be a mapping of group name to {{parent: <name>}}; "
            f"got {type(raw_groups).__name__}"
        )
    groups: dict[str, str | None] = {}
    for raw_name, entry in raw_groups.items():
        if not isinstance(raw_name, str) or not raw_name.strip():
            raise ValueError(f"'groups' names must be non-empty strings; got {raw_name!r}")
        name = raw_name.strip()
        if name in groups:
            raise ValueError(
                f"group '{name}' is declared more than once under 'groups' (names are trimmed)"
            )
        groups[name] = _parse_group_parent(name, entry)
    return groups


def _parse_model_reason(node_id: str, raw: dict) -> str | None:
    """Parse a node's optional ``model_reason:`` (REQ-PIPELINE-095 AC-007)."""
    value = raw.get("model_reason")
    if value is None:
        return None
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"node '{node_id}': 'model_reason' must be a non-empty string")
    return value.strip()


def _parse_model_when(node_id: str, raw: dict, node_type: NodeType) -> ModelSwitch | None:
    """Parse an agent node's optional ``model_when:`` (REQ-PIPELINE-095)."""
    value = raw.get("model_when")
    if value is None:
        return None
    if node_type != NodeType.AGENT:
        raise ValueError(f"node '{node_id}': 'model_when' is only valid on an 'agent' node")
    if not isinstance(value, dict) or set(value) != {"when", "model"}:
        raise ValueError(f"node '{node_id}': 'model_when' must declare exactly 'when' and 'model'")
    model = value["model"]
    if not isinstance(model, str) or not model.strip():
        raise ValueError(f"node '{node_id}': 'model_when.model' must be a non-empty string")
    try:
        condition = parse_when_expression(value["when"])
    except WhenExpressionError as exc:
        raise ValueError(f"node '{node_id}': 'model_when.when': {exc}") from exc
    if not condition.node_clauses or len(condition.node_clauses) != len(condition.clauses):
        raise ValueError(
            f"node '{node_id}': 'model_when.when' may only read node outputs "
            f"('nodes.<id>.<key>'), got '{condition.raw}'"
        )
    return ModelSwitch(condition=condition, model=model.strip())


def _parse_agent_environment_reason(
    pipeline_id: str, declared: bool, environment: str, cfg: dict
) -> str | None:
    """Parse the pipeline-level ``agent_environment_reason:`` (REQ-PIPELINE-117 AC-002).

    An ambient pipeline must state why a node needs what isolation removes; a
    reason beside an isolated or undeclared environment explains nothing and is
    refused, so a reason can never outlive the declaration it justified.
    """
    raw_reason = cfg.get("agent_environment_reason")
    is_ambient = declared and environment == AgentEnvironment.AMBIENT.value
    if raw_reason is not None and (not isinstance(raw_reason, str) or not raw_reason.strip()):
        raise ValueError(
            f"pipeline '{pipeline_id}': 'agent_environment_reason' must be a non-empty string"
        )
    if is_ambient and raw_reason is None:
        raise ValueError(
            f"pipeline '{pipeline_id}': 'agent_environment: ambient' requires an "
            f"'agent_environment_reason' stating what a node needs that isolation removes"
        )
    if raw_reason is not None and not is_ambient:
        raise ValueError(
            f"pipeline '{pipeline_id}': 'agent_environment_reason' is only valid alongside "
            f"'agent_environment: ambient'"
        )
    return raw_reason.strip() if raw_reason is not None else None


def _parse_pipeline_model(cfg: dict) -> str | None:
    """Parse the optional pipeline-level ``model:`` default (REQ-PIPELINE-095 AC-005)."""
    value = cfg.get("model")
    if value is None:
        return None
    if not isinstance(value, str) or not value.strip():
        raise ValueError("'model' must be a non-empty string")
    return value.strip()


def effective_model(node: PipelineNode, pipeline_config: PipelineConfig) -> str | None:
    """Return the logical model tier that applies to ``node``.

    A node's own ``model:`` wins; otherwise a shared/fork node inherits its
    base session's effective model (recursively); otherwise the pipeline-level
    ``model:`` applies (REQ-PIPELINE-095 AC-005/AC-006).
    """
    node_by_id = {candidate.id: candidate for candidate in pipeline_config.nodes}
    visited: set[str] = set()
    current: PipelineNode | None = node
    while current is not None and current.id not in visited:
        visited.add(current.id)
        if current.model:
            return current.model
        continues_session = (
            current.context in (ContextMode.SHARED, ContextMode.FORK)
            and current.type in AI_INVOKING_NODE_TYPES
        )
        if not continues_session:
            break
        base_id = _select_base_node_id(current, node_by_id)
        current = node_by_id.get(base_id) if base_id is not None else None
    return pipeline_config.model


def _parse_pipeline_cache_ttl(cfg: dict) -> CacheTtl | None:
    """Parse the optional pipeline-level ``cache_ttl:`` default (REQ-PIPELINE-088 AC-002)."""
    raw_value = cfg.get("cache_ttl")
    if raw_value is None:
        return None
    return _parse_cache_ttl_value(raw_value, error_prefix="")


def _parse_cache_ttl_value(value: object, *, error_prefix: str) -> CacheTtl:
    try:
        return CacheTtl(value)
    except ValueError:
        raise ValueError(f"{error_prefix}'cache_ttl' must be '5m' or '1h', got {value!r}") from None


def effective_cache_ttl(
    node: PipelineNode,
    pipeline_config: PipelineConfig,
    engine_default: CacheTtl | None = None,
) -> CacheTtl | None:
    """Return the resolved prompt-cache TTL that applies to ``node``.

    A node's own ``cache_ttl:`` wins when declared; otherwise the
    pipeline-level ``cache_ttl:`` default applies (REQ-PIPELINE-088 AC-001/
    AC-002), else the engine-wide ``EngineConfig.default_cache_ttl``
    (REQ-EXTENSION-049, built-in ``5m``; supersedes REQ-PIPELINE-088 AC-004's
    "no default"). ``None`` only when the engine default is disabled via
    ``ARTALIZED_DEFAULT_CACHE_TTL=none`` and neither node nor pipeline declares one.
    """
    if node.cache_ttl is not None:
        return node.cache_ttl
    if pipeline_config.cache_ttl is not None:
        return pipeline_config.cache_ttl
    return engine_default


def _flag_cache_lapse(
    state: SQLiteStateStore,
    node: PipelineNode,
    config: PipelineConfig,
    pipeline_id: str,
    node_id: str,
    predecessor_node_id: str,
    predecessor_storage_key: str,
    run_id: str,
    node_run_id: str | None,
    engine_default_cache_ttl: CacheTtl | None = None,
) -> None:
    """Stage a prompt-cache lapse for the node's ledger row (REQ-PIPELINE-089).

    Compares wall-clock time since the predecessor completed against the
    effective cache TTL before the shared/fork resume is issued. Best-effort
    telemetry: any failure is swallowed so it can never block the node.
    """
    if node_run_id is None:
        return
    try:
        completed_at = state.get_node_completed_at(
            pipeline_id, predecessor_storage_key, run_id=run_id
        )
        cache_lapse = detect_cache_lapse(
            predecessor_node_id,
            completed_at,
            current_time(),
            effective_cache_ttl(node, config, engine_default_cache_ttl),
        )
        if cache_lapse is not None:
            logger.warning(
                "Prompt-cache lapse: node %s resumes %s after %.0fs idle (cache TTL %ds)",
                node_id,
                predecessor_node_id,
                cache_lapse.elapsed_seconds,
                cache_lapse.effective_ttl_seconds,
            )
            register_cache_lapse(node_run_id, cache_lapse)
    except Exception:  # noqa: BLE001 - telemetry must never fail the node
        logger.debug("cache-lapse detection failed for %s", node_id, exc_info=True)


def _resolve_output_retry_budget(
    node: PipelineNode, engine_config: EngineConfig, route: SingleShotRoute | None = None
) -> int:
    """Return the effective output-schema retry budget for a node.

    A node the Messages API serves (REQ-FEATURE-004) gets 0 whatever it declares:
    a re-prompt resumes a session, a Messages API turn has none, and a second
    call would spend the tokens a single-shot node exists to save. A batch node
    (REQ-PIPELINE-131) gets 0 for the same reason: a batch answer cannot be
    re-prompted live.

    Only an ``agent`` node is ever re-prompted; every other node type gets 0
    so its execute/validate cycle runs exactly once. An agent node's own
    ``retry_budget:`` wins when declared, otherwise the engine-wide default
    applies (REQ-EXTENSION-036 AC-003).
    """
    if node.type is not NodeType.AGENT:
        return 0
    if route is not None and (route.on_messages_api or route.on_messages_batch):
        return 0
    if node.output_retry_budget is not None:
        return node.output_retry_budget
    return engine_config.agent_output_retry_budget


def _base_session_input_name(value: str | None) -> str | None:
    """Return the input name referenced by a callee-side ``base_session:
    inputs.<name>`` value, or ``None`` if ``value`` is not that form.

    The ``inputs.`` prefix disambiguates a pipeline-input reference from a
    node id in the same syntactic slot (REQ-PIPELINE-079 Design Decision 3).
    """
    if value is None or not value.startswith("inputs."):
        return None
    name = value[len("inputs.") :]
    return name or None


def _session_input_name(config: PipelineConfig) -> str | None:
    """Return this pipeline's declared ``type: session`` input name, if any.

    Startup validation (:func:`_validate_session_input_references`) refuses a
    pipeline that declares more than one, and refuses one with no consuming
    ``base_session: inputs.<name>`` node, so the first match found here is
    authoritative for a pipeline that passed validation.
    """
    for input_id, input_cfg in config.inputs.items():
        if input_cfg.type == PipelineInputType.SESSION:
            return input_id
    return None


def _parse_retry_budget(node_id: str, raw: object) -> RetryBudget | None:
    """Parse a ``retry.max_attempts`` given as ``{setting, offset}`` (REQ-PIPELINE-145); ``None`` for any other value.

    Structural checks only: the setting must be a declared integer that resolves to a
    non-negative budget, which :func:`_validate_retry_config` checks at startup.
    """
    if not isinstance(raw, dict):
        return None
    unexpected = set(raw) - {"setting", "offset"}
    if unexpected:
        raise ValueError(
            f"node '{node_id}': 'retry.max_attempts' has unexpected key(s) {sorted(unexpected)}; "
            f"a budget is {{setting: <id>, offset: <integer>}}"
        )
    setting = raw.get("setting")
    if not isinstance(setting, str) or not setting.strip():
        raise ValueError(
            f"node '{node_id}': 'retry.max_attempts.setting' must be a non-empty string naming "
            f"a declared setting"
        )
    offset = raw.get("offset", 0)
    if isinstance(offset, bool) or not isinstance(offset, int):
        raise ValueError(
            f"node '{node_id}': 'retry.max_attempts.offset' must be an integer; got {offset!r}"
        )
    return RetryBudget(setting=setting.strip(), offset=offset)


def _parse_node_tools(node_id: str, raw: dict, node_type: NodeType) -> tuple[str, ...] | None:
    """Parse a node's optional ``tools:`` list of built-in AI tool names."""
    raw_tools = raw.get("tools")
    if raw_tools is None:
        return None
    if node_type not in AI_INVOKING_NODE_TYPES:
        raise ValueError(
            f"node '{node_id}': 'tools' is only valid on nodes that invoke an AI tool "
            f"({AI_INVOKING_NODE_TYPE_NAMES})"
        )
    if not isinstance(raw_tools, list) or not all(
        isinstance(tool, str) and tool.strip() for tool in raw_tools
    ):
        raise ValueError(f"node '{node_id}': 'tools' must be a list of non-empty tool names")
    return tuple(tool.strip() for tool in raw_tools)


# REQ-PIPELINE-085: the context an isolated AI-tool session loads back in.
_AGENT_CONTEXT_FIELDS = (
    "mcp_servers",
    "instruction_files",
    "optional_instruction_files",
    "context_sources",
)


def _parse_agent_context_list(owner: str, key: str, raw_value: object) -> tuple[str, ...] | None:
    """Parse one optional agent-context list (a ``_AGENT_CONTEXT_FIELDS`` key).

    Purely syntactic apart from ``context_sources``, whose preset names are
    checked here (a closed vocabulary needs no workspace) and de-duplicated in
    order: resolution of the other fields against the workspace needs the
    workspace root and happens in ``validate_pipeline_startup``. An empty list
    is a valid declaration ("load none"), distinct from an absent one.
    """
    if raw_value is None:
        return None
    if not isinstance(raw_value, list) or not all(
        isinstance(entry, str) and entry.strip() for entry in raw_value
    ):
        raise ValueError(f"{owner}: '{key}' must be a list of non-empty strings")
    entries = tuple(entry.strip() for entry in raw_value)
    if key == "context_sources":
        entries = tuple(dict.fromkeys(entries))
        try:
            validate_context_source_names(entries)
        except AgentContextError as exc:
            raise ValueError(f"{owner}: {exc}") from exc
    return entries


def _parse_node_agent_context(
    node_id: str, raw: dict, node_type: NodeType
) -> dict[str, tuple[str, ...] | None]:
    """Parse a node's optional agent-context declarations."""
    parsed: dict[str, tuple[str, ...] | None] = {}
    for key in _AGENT_CONTEXT_FIELDS:
        if raw.get(key) is not None and node_type not in AI_INVOKING_NODE_TYPES:
            raise ValueError(
                f"node '{node_id}': '{key}' is only valid on nodes that invoke an AI tool "
                f"({AI_INVOKING_NODE_TYPE_NAMES})"
            )
        parsed[key] = _parse_agent_context_list(f"node '{node_id}'", key, raw.get(key))
    return parsed


def _removed_script_with_context_error(node_id: str, raw_node: dict) -> str:
    """Compose the startup error of a node still declaring ``type: script_with_context``.

    REQ-PIPELINE-074 AC-005: the message names the node and the replacement. A
    node with an ``outputs:`` routing block also gets the two forms that replace
    routing on the model's text (AC-008); an agent node has no routing block.
    """
    message = (
        f"node '{node_id}': node type 'script_with_context' was removed — replace it "
        f"with an 'agent' node that declares 'prompt_file: <pack>:<path>' naming the "
        f"former 'script:' file, whose contents become the prompt; "
        f"'additional_context' and 'model' carry over unchanged"
    )
    raw_outputs = raw_node.get("outputs")
    if isinstance(raw_outputs, dict) and "mode" in raw_outputs:
        value = f"nodes.{node_id}.<key>"
        message += (
            ". An 'agent' node has no 'outputs:' routing block; replace it with either "
            "a typed output on the agent node and a deterministic edge condition on each "
            f'downstream input ({{from: "${{{value}}}", when: "{value} == \'<literal>\'"}}), '
            "or, for a pure branch decision, an 'agent_router' node (see doc/nodes/agent.md)"
        )
    return f"{message} (field=type)"


def _removed_logic_error(node_id: str) -> str:
    """Compose the startup error of a node still declaring ``type: logic``.

    REQ-PIPELINE-132: the type was renamed, not aliased, so the message names the
    node and the replacement; every other property of the node carries over.
    """
    return (
        f"node '{node_id}': node type 'logic' was removed — rename it to "
        f"'agent_router'; every property and the branch-key semantics carry over "
        f"unchanged (field=type)"
    )


def _parse_node(
    node_id: str, raw: dict, extra_executables: frozenset[str] = frozenset()
) -> PipelineNode:
    node_type = NodeType(raw["type"])
    if "concurrency_key" in raw and node_type != NodeType.START:
        raise ValueError(
            f"node '{node_id}': 'concurrency_key' is only valid on 'start' nodes "
            "(field=concurrency_key)"
        )
    context_raw = raw.get("context", ContextMode.FRESH.value)
    if context_raw == ContextMode.FORK.value and node_type not in AI_INVOKING_NODE_TYPES:
        raise ValueError(
            f"node '{node_id}': 'context: fork' is only valid on nodes that invoke an AI "
            f"tool ({AI_INVOKING_NODE_TYPE_NAMES})"
        )
    base_session = _parse_base_session(node_id, raw, context_raw, node_type)
    node_cache_ttl = _parse_node_cache_ttl(node_id, raw, node_type)
    node_side_effects, node_side_effects_declared = _parse_node_side_effects(
        node_id, raw, node_type
    )

    input_map: dict[str, str] = {}
    input_conditions: dict[str, WhenExpression] = {}
    required_inputs: frozenset[str] = frozenset()

    if node_type == NodeType.START:
        if "input" in raw and raw["input"] is not None:
            raise ValueError(
                f"node '{node_id}': 'start' node must not declare 'input' "
                f"(field=input) — it is an unconditional entry point"
            )
    else:
        input_map, input_conditions = _parse_input_map(raw.get("input"), node_id)
        required_inputs = _parse_required_inputs(raw.get("input"))

    fan_out_config: FanOutConfig | None = None
    if node_type != NodeType.FAN_OUT and "concurrency" in raw:
        raise ValueError(f"node '{node_id}': 'concurrency' is only valid on 'fan-out' nodes")
    if node_type != NodeType.FAN_OUT and "max_parallel" in raw:
        raise ValueError(f"node '{node_id}': 'max_parallel' is only valid on 'fan-out' nodes")
    if node_type == NodeType.FAN_OUT:
        raw_dynamic = raw.get("dynamic", False)
        if not isinstance(raw_dynamic, bool):
            raise ValueError(
                f"'fan-out' node 'dynamic' must be a boolean; got {type(raw_dynamic).__name__}"
            )
        raw_policy = raw.get("policy", "fail_fast")
        if not isinstance(raw_policy, str) or raw_policy not in VALID_FAN_OUT_POLICIES:
            raise ValueError(
                f"'fan-out' node 'policy' must be one of "
                f"{sorted(VALID_FAN_OUT_POLICIES)}; got {raw_policy!r}"
            )
        raw_concurrency = raw.get("concurrency", "parallel")
        if not isinstance(raw_concurrency, str) or raw_concurrency not in VALID_FAN_OUT_CONCURRENCY:
            raise ValueError(
                f"node '{node_id}': 'fan-out' 'concurrency' must be one of "
                f"{sorted(VALID_FAN_OUT_CONCURRENCY)}; got {raw_concurrency!r}"
            )

        coerced_items: list[str] = []
        if raw_dynamic:
            if "items" in raw:
                raise ValueError(
                    "'fan-out' node cannot declare both 'items' and "
                    "'dynamic: true'; dynamic fan-out resolves its items "
                    "from the upstream node's output at runtime"
                )
        else:
            raw_items = raw.get("items")
            if not isinstance(raw_items, list):
                raise ValueError(
                    f"'fan-out' node requires an 'items' field declared as a YAML list "
                    f"(or 'dynamic: true' for runtime resolution); "
                    f"got {type(raw_items).__name__}"
                )
            if not raw_items:
                raise ValueError("'fan-out' node 'items' list must not be empty")
            for index, item in enumerate(raw_items):
                if isinstance(item, (dict, list)):
                    raise ValueError(
                        f"'fan-out' node 'items[{index}]' must be a scalar; "
                        f"got {type(item).__name__}"
                    )
                coerced_items.append(str(item))

        # REQ-PIPELINE-031 AC-001: optional ``outputs:`` aggregation block.
        aggregated_outputs: dict[str, AggregatedOutputRef] = {}
        raw_fan_out_outputs = raw.get("outputs")
        if raw_fan_out_outputs is not None:
            aggregated_outputs = _parse_fan_out_aggregation(raw_fan_out_outputs, node_id)

        # REQ-PIPELINE-031 AC-005: optional ``as:`` named iteration scope.
        as_alias: str | None = None
        raw_as = raw.get("as")
        if raw_as is not None:
            if not isinstance(raw_as, str) or not raw_as.strip():
                raise ValueError(f"node '{node_id}': 'fan-out' 'as' must be a non-empty string")
            as_alias = raw_as.strip()
            if as_alias in _RESERVED_ITERATION_SCOPES:
                raise ValueError(
                    f"node '{node_id}': 'fan-out' 'as' alias '{as_alias}' is a "
                    f"reserved scope name; choose a different name"
                )

        # REQ-PIPELINE-071 AC-003: optional declared branch count, consulted
        # only by the stubbed-run path enumerator/generator. Validated here
        # (type/range) when present so a malformed value is a startup error
        # like every other node field; absence is legal on every fan-out node
        # (static fan-out never needs it, and a dynamic one that omits it is
        # simply reported "non-derivable" by the stub-run tooling, not
        # defaulted to an invented arity).
        raw_stub_arity = raw.get("stub_arity")
        stub_arity: int | None = None
        if raw_stub_arity is not None:
            if isinstance(raw_stub_arity, bool) or not isinstance(raw_stub_arity, int):
                raise ValueError(
                    f"node '{node_id}': 'fan-out' 'stub_arity' must be a positive "
                    f"integer; got {raw_stub_arity!r}"
                )
            if raw_stub_arity < 1:
                raise ValueError(
                    f"node '{node_id}': 'fan-out' 'stub_arity' must be a positive "
                    f"integer; got {raw_stub_arity!r}"
                )
            if not raw_dynamic:
                raise ValueError(
                    f"node '{node_id}': 'fan-out' 'stub_arity' is only meaningful "
                    f"on a dynamic fan-out node ('dynamic: true'); this node "
                    f"already declares a static 'items' arity"
                )
            stub_arity = raw_stub_arity

        raw_max_parallel = raw.get("max_parallel")
        max_parallel: int | None = None
        if raw_max_parallel is not None:
            if (
                isinstance(raw_max_parallel, bool)
                or not isinstance(raw_max_parallel, int)
                or raw_max_parallel < 1
            ):
                raise ValueError(
                    f"node '{node_id}': 'fan-out' 'max_parallel' must be a positive "
                    f"integer; got {raw_max_parallel!r}"
                )
            if raw_concurrency == "sequential":
                raise ValueError(
                    f"node '{node_id}': 'fan-out' 'max_parallel' is only meaningful "
                    f"with 'concurrency: parallel'; a sequential fan-out never runs "
                    f"two branches at once"
                )
            max_parallel = raw_max_parallel

        fan_out_config = FanOutConfig(
            items=coerced_items,
            dynamic=raw_dynamic,
            policy=raw_policy,
            concurrency=raw_concurrency,
            max_parallel=max_parallel,
            aggregated_outputs=aggregated_outputs,
            as_alias=as_alias,
            stub_arity=stub_arity,
        )

    pipeline_node_config: PipelineNodeConfig | None = None
    if node_type == NodeType.PIPELINE:
        raw_name = raw.get("pipeline")
        if not isinstance(raw_name, str) or not raw_name.strip():
            raise ValueError("'pipeline' node requires a non-empty 'pipeline' field")
        raw_inputs = raw.get("inputs") or {}
        if not isinstance(raw_inputs, dict):
            raise ValueError("'pipeline' node 'inputs' must be a mapping")
        bound_inputs, input_defaults = _parse_subpipeline_call_inputs(raw_inputs)
        pipeline_node_config = PipelineNodeConfig(
            name=raw_name.strip(),
            inputs=bound_inputs,
            defaults=input_defaults,
        )

    start_config: StartNodeConfig | None = None
    watch_config: WatchNodeConfig | None = None
    if node_type == NodeType.WATCH:
        raw_condition = raw.get("condition")
        if not isinstance(raw_condition, dict):
            raise ValueError("'watch' node requires a 'condition' mapping")
        ctype = raw_condition.get("type")
        if not isinstance(ctype, str) or not ctype.strip():
            raise ValueError("'watch' node 'condition.type' must be a non-empty string")
        events = raw_condition.get("events")
        if events is not None and not isinstance(events, list):
            raise ValueError("'watch' node 'condition.events' must be a list")
        condition = WatchCondition(
            type=ctype.strip(),
            events=events,
            path=raw_condition.get("path"),
            cron=raw_condition.get("cron"),
        )
        if "branch" in raw:
            raise ValueError("branch was renamed to run_lane (field=branch)")
        run_lane = raw.get("run_lane", "")
        run_lane = run_lane.strip() if isinstance(run_lane, str) else ""
        raw_cap = raw.get("max_concurrent_runs", 1)
        if isinstance(raw_cap, bool) or not isinstance(raw_cap, int) or raw_cap < 1:
            raise ValueError(
                f"'watch' node 'max_concurrent_runs' must be a positive integer; got {raw_cap!r}"
            )
        raw_policy = raw.get("on_cap_reached", "queue")
        valid_policies = {p.value for p in OnCapReached}
        if raw_policy not in valid_policies:
            raise ValueError(
                f"'watch' node 'on_cap_reached' must be one of {sorted(valid_policies)}; "
                f"got {raw_policy!r}"
            )
        watch_config = WatchNodeConfig(
            condition=condition,
            run_lane=run_lane,
            max_concurrent_runs=raw_cap,
            on_cap_reached=raw_policy,
        )
    if node_type == NodeType.START:
        if "branch" in raw:
            raise ValueError("branch was renamed to run_lane (field=branch)")
        run_lane = raw.get("run_lane", "")
        if not isinstance(run_lane, str) or not run_lane.strip():
            raise ValueError("'start' node requires a non-empty 'run_lane' field")
        raw_cap = raw.get("max_concurrent_runs", 1)
        if isinstance(raw_cap, bool) or not isinstance(raw_cap, int) or raw_cap < 1:
            raise ValueError(
                f"'start' node 'max_concurrent_runs' must be a positive integer; got {raw_cap!r}"
            )
        raw_policy = raw.get("on_cap_reached", "queue")
        valid_policies = {p.value for p in OnCapReached}
        if raw_policy not in valid_policies:
            raise ValueError(
                f"'start' node 'on_cap_reached' must be one of {sorted(valid_policies)}; "
                f"got {raw_policy!r}"
            )
        concurrency_key = raw.get("concurrency_key")
        if "concurrency_key" in raw and not (
            isinstance(concurrency_key, str) and concurrency_key.strip()
        ):
            raise ValueError(
                f"'start' node 'concurrency_key' must be a non-empty string; got {concurrency_key!r}"
            )
        start_config = StartNodeConfig(
            run_lane=run_lane.strip(),
            max_concurrent_runs=raw_cap,
            on_cap_reached=raw_policy,
            concurrency_key=concurrency_key,
        )

    merge_inputs: list[InputRef] | None = None
    if node_type == NodeType.MERGE and "converge" in raw:
        raw_converge = raw["converge"]
        if not isinstance(raw_converge, list) or len(raw_converge) < 2:
            raise ValueError(
                f"node '{node_id}': 'merge' node 'converge' must be a list "
                f"with at least two upstream references"
            )
        parsed: list[InputRef] = []
        for entry in raw_converge:
            parsed.append(_parse_input_ref(entry, node_id))
        merge_inputs = parsed

    # The ``outputs:`` key carries two shapes on script nodes: the
    # REQ-PIPELINE-020 routing block (``mode:``, ``map:``, ``default:``,
    # ``expression:``) selects an output channel by exit signal; the typed
    # output schema (``key: {type, values?, required?}`` entries) declares the
    # node's produced values for engine-side validation on exit. A mapping
    # with a top-level ``mode:`` key carries the routing block, and any other
    # key beside it is a typed entry of the same node (REQ-PIPELINE-126
    # AC-002); a mapping with no ``mode:`` key is a typed schema alone.
    #
    # REQ-PIPELINE-036 AC-004: inline-prompt agent nodes may also declare a
    # typed ``outputs:`` schema directly in the pipeline YAML. For
    # contract-based agent nodes the schema comes from the contract JSON file
    # (loaded at startup by ``_resolve_node_output_schema``); for inline-prompt
    # nodes there is no contract file, so any declared schema lives here.
    outputs_config: ScriptOutputsConfig | None = None
    output_schema: dict[str, OutputField] = {}
    stdout_output_keys: frozenset[str] = frozenset()
    if node_type == NodeType.SCRIPT:
        raw_outputs = raw.get("outputs")
        if isinstance(raw_outputs, dict) and "mode" in raw_outputs:
            outputs_config = _parse_outputs_block(raw_outputs, node_id)
            _check_stdout_routing_conflict(raw_outputs, outputs_config, node_id)
            # REQ-PIPELINE-126 AC-002: every key beside the routing block is a
            # typed output the same node returns, so one node routes on its exit
            # signal and hands its consumers typed values.
            typed_entries = {
                key: spec for key, spec in raw_outputs.items() if key not in _OUTPUTS_ROUTING_KEYS
            }
            if typed_entries:
                if node_type != NodeType.SCRIPT:
                    raise ValueError(
                        f"node '{node_id}': typed outputs beside a routing 'outputs.mode' "
                        f"block are supported on 'script' nodes only"
                    )
                output_schema, stdout_output_keys = _parse_script_output_schema(
                    typed_entries, node_id
                )
        elif raw_outputs is not None:
            # REQ-PIPELINE-034 AC-005: handles the per-key "stdout" shorthand
            # alongside the ordinary typed {type, values?, required?} spec.
            output_schema, stdout_output_keys = _parse_script_output_schema(raw_outputs, node_id)
    elif node_type == NodeType.AGENT:
        # For inline-prompt agents: accept an inline typed ``outputs:`` schema
        # declared directly in the pipeline YAML (REQ-PIPELINE-036 AC-004).
        # Contract-based agents source their schema from the contract JSON file
        # (``_resolve_node_output_schema``). Only parse ``outputs:`` here when
        # the node has ``prompt:`` or ``prompt_file:`` but NO ``contract:``;
        # for contract+prompt combined nodes the contract JSON is the
        # authoritative schema source, so declaring ``outputs:`` inline is an
        # error.
        raw_outputs = raw.get("outputs")
        has_prompt_field = raw.get("prompt") is not None or raw.get("prompt_file") is not None
        has_contract_field = raw.get("contract") is not None
        if raw_outputs is not None and has_contract_field:
            raise ValueError(
                f"node '{node_id}': 'outputs' cannot be declared on a contract-based "
                f"agent node — the output schema is sourced from the contract file"
            )
        if raw_outputs is not None and has_prompt_field:
            try:
                output_schema = parse_output_schema(raw_outputs, f"node '{node_id}'")
            except OutputSchemaError as exc:
                raise ValueError(str(exc)) from exc
    elif node_type == NodeType.AGENT_ROUTER and raw.get("outputs") is not None:
        raise ValueError(
            f"node '{node_id}': 'outputs' is not valid on an 'agent_router' node — its "
            f"channels are the branch keys its downstream nodes reference"
        )

    raw_interactive = raw.get("interactive", False)
    if not isinstance(raw_interactive, bool):
        raise ValueError(
            f"node '{node_id}': 'interactive' must be a boolean; "
            f"got {type(raw_interactive).__name__}"
        )
    if raw_interactive and node_type not in (NodeType.SCRIPT, NodeType.AGENT):
        raise ValueError(
            f"node '{node_id}': 'interactive' is only valid on 'script' and 'agent' nodes"
        )

    # REQ-PIPELINE-065 AC-001/AC-002: opt-in per-node interpolation of
    # resolved input values into the agent prompt, replacing the read_input
    # round trip for this node's declared input keys. Valid only on 'agent'
    # nodes, mirroring the 'interactive' guard above.
    raw_interpolate_inputs = raw.get("interpolate_inputs", False)
    if not isinstance(raw_interpolate_inputs, bool):
        raise ValueError(
            f"node '{node_id}': 'interpolate_inputs' must be a boolean; "
            f"got {type(raw_interpolate_inputs).__name__}"
        )
    if raw_interpolate_inputs and node_type != NodeType.AGENT:
        raise ValueError(f"node '{node_id}': 'interpolate_inputs' is only valid on 'agent' nodes")
    # REQ-FEATURE-004 AC-001: the author-stated single-shot declaration, valid
    # only on 'agent' and 'agent_router' nodes. Conflicts with other node fields are
    # refused at startup by ``_validate_single_shot``.
    raw_single_shot = raw.get("single_shot", False)
    if not isinstance(raw_single_shot, bool):
        raise ValueError(
            f"node '{node_id}': 'single_shot' must be a boolean; "
            f"got {type(raw_single_shot).__name__}"
        )
    if raw_single_shot and node_type not in (NodeType.AGENT, NodeType.AGENT_ROUTER):
        raise ValueError(
            f"node '{node_id}': 'single_shot' is only valid on 'agent' and 'agent_router' nodes"
        )
    # REQ-PIPELINE-131: the author-stated batch declaration; which nodes may
    # carry it is decided by startup validation, not the parser.
    raw_batch = raw.get("batch", False)
    if not isinstance(raw_batch, bool):
        raise ValueError(
            f"node '{node_id}': 'batch' must be a boolean; got {type(raw_batch).__name__}"
        )
    # REQ-PIPELINE-116 AC-003: opt-in per-node delivery of declared outputs in
    # the final message. Valid only on 'agent' nodes; that the node declares
    # output keys is checked at startup, once its contract is resolved.
    raw_output_delivery = raw.get("output_delivery", OutputDelivery.WRITE_OUTPUT.value)
    try:
        output_delivery = OutputDelivery(raw_output_delivery)
    except ValueError:
        valid_deliveries = ", ".join(repr(member.value) for member in OutputDelivery)
        raise ValueError(
            f"node '{node_id}': 'output_delivery' must be one of {valid_deliveries}; "
            f"got {raw_output_delivery!r}"
        ) from None
    if output_delivery != OutputDelivery.WRITE_OUTPUT and node_type != NodeType.AGENT:
        raise ValueError(f"node '{node_id}': 'output_delivery' is only valid on 'agent' nodes")
    node_tools = _parse_node_tools(node_id, raw, node_type)
    node_agent_context = _parse_node_agent_context(node_id, raw, node_type)
    # ``invoke:`` is an optional CLI-args template, ``script`` nodes only
    # (REQ-PIPELINE-034 AC-002) -- no other node type invokes a subprocess,
    # so there is no argument list to append to.
    raw_invoke = raw.get("invoke")
    invoke_config: InvokeConfig | None = None
    if raw_invoke is not None:
        if node_type != NodeType.SCRIPT:
            raise ValueError(f"node '{node_id}': 'invoke' is only valid on 'script' nodes")
        invoke_config = _parse_invoke_block(raw_invoke, node_id)

    # ``result: true`` declares this node's output as the pipeline's run
    # result. Legal on any node type — the traversal decides which marked
    # node run(s) actually surface as the result.
    raw_result = raw.get("result", False)
    if not isinstance(raw_result, bool):
        raise ValueError(
            f"node '{node_id}': 'result' must be a boolean; got {type(raw_result).__name__}"
        )

    # ``headline:`` is a concise progress line emitted on the node's output
    # chunk channel (stream 'headline') when the node starts, with variable
    # interpolation resolved as for ``input:`` values.
    raw_headline = raw.get("headline")
    headline_value: str | None = None
    if raw_headline is not None:
        if not isinstance(raw_headline, str) or not raw_headline.strip():
            raise ValueError(f"node '{node_id}': 'headline' must be a non-empty string")
        headline_value = raw_headline

    # ``capabilities:`` states what this node's execution needs the platform to
    # convey. Parsed and validated here so a malformed declaration, or one
    # naming a credential outside the platform allowlist, is refused at
    # load time -- before any run starts -- rather than discovered as a missing
    # grant mid-execution. Whether a valid declaration is actually conveyed is
    # a separate, operator-owned decision made at execution time.
    node_capabilities = parse_node_capabilities(node_id, raw.get("capabilities"), extra_executables)

    # REQ-PIPELINE-021: parse the optional ``when:`` gate. Accepted on any node
    # type; syntax errors (empty, combinators, malformed reference/literal)
    # surface here at ``load_pipeline_config`` time. Existence and operand-type
    # validation against ``.artalized/config.json`` is deferred to
    # ``validate_pipeline_startup`` (AC-002), which has the config object.
    when_expr: WhenExpression | None = None
    raw_when = raw.get("when")
    if raw_when is not None:
        try:
            when_expr = parse_when_expression(raw_when)
        except WhenExpressionError as exc:
            raise ValueError(str(exc)) from exc
        if when_expr.node_clauses:
            raise ValueError(
                f"a node 'when:' gate is decided at startup and reads "
                f"'config.<key>' clauses only; {raw_when!r} reads a node output (use an "
                f"edge 'when' on the input that reads it)"
            )

    # REQ-PIPELINE-086: parse the optional ``when_false:`` sibling, which
    # controls whether a falsy ``when:`` gate prunes this node's downstream
    # descendants (the default, "prune") or lets them run with empty inputs
    # ("continue"). Only meaningful alongside a declared ``when:`` gate.
    when_false: str | None = raw.get("when_false")
    if when_false is not None:
        if when_false not in ("prune", "continue"):
            raise ValueError(
                f"node '{node_id}': 'when_false' must be 'prune' or 'continue'; got {when_false!r}"
            )
        if when_expr is None:
            raise ValueError(f"node '{node_id}': 'when_false' requires a 'when' gate")

    # REQ-EXTENSION-026: parse the optional node-level ``retry:`` block --
    # bounded retry declared once on the deciding node. Structural checks
    # only here (types, required keys); existence/ancestor/type-compatibility
    # checks against the rest of the graph are deferred to
    # ``_validate_retry_config`` at ``validate_pipeline_startup`` time, which
    # has the full node map and output schemas.
    retry_config: RetryConfig | None = None
    raw_retry = raw.get("retry")
    if raw_retry is not None:
        if not isinstance(raw_retry, dict):
            raise ValueError(
                f"node '{node_id}': 'retry' must be a mapping with "
                f"'max_attempts', 'from', and 'when'"
            )
        missing = {"max_attempts", "from", "when"} - set(raw_retry)
        if missing:
            raise ValueError(
                f"node '{node_id}': 'retry' is missing required key(s) {sorted(missing)}"
            )
        extra = set(raw_retry) - {"max_attempts", "from", "when"}
        if extra:
            raise ValueError(f"node '{node_id}': 'retry' has unexpected key(s) {sorted(extra)}")
        retry_budget = _parse_retry_budget(node_id, raw_retry["max_attempts"])
        raw_max_attempts = None if retry_budget is not None else raw_retry["max_attempts"]
        if retry_budget is None and (
            isinstance(raw_max_attempts, bool) or not isinstance(raw_max_attempts, int)
        ):
            raise ValueError(
                f"node '{node_id}': 'retry.max_attempts' must be an integer or a mapping with "
                f"'setting' and an optional integer 'offset'; got {raw_max_attempts!r}"
            )
        raw_retry_from = raw_retry["from"]
        if not isinstance(raw_retry_from, str) or not raw_retry_from.strip():
            raise ValueError(
                f"node '{node_id}': 'retry.from' must be a non-empty string "
                f"naming the re-entry node"
            )
        raw_retry_when = raw_retry["when"]
        try:
            retry_when_expr = parse_when_expression(raw_retry_when)
        except WhenExpressionError as exc:
            raise ValueError(f"node '{node_id}': 'retry.when': {exc}") from exc
        if not retry_when_expr.node_clauses:
            raise ValueError(
                f"node '{node_id}': 'retry.when' must contain a 'nodes.<id>.<key>' "
                f"clause over the declaring node's own outputs; "
                f"got {raw_retry_when!r}"
            )
        retry_config = RetryConfig(
            max_attempts=raw_max_attempts,
            from_node=raw_retry_from.strip(),
            when=retry_when_expr,
            budget=retry_budget,
        )

    # REQ-PIPELINE-112: parse the optional node-level ``delivery_verdict:``
    # block naming this node's verdict and reason outputs. Structural checks
    # only; that the outputs are declared with the right types, and that no
    # second node declares one, is ``_validate_delivery_verdict`` at startup.
    delivery_verdict = _parse_delivery_verdict(node_id, raw.get("delivery_verdict"))
    ends_run = _parse_ends_run(node_id, raw.get("ends_run"))
    capture_ending = _parse_capture_ending(node_id, raw.get("capture_ending"))
    non_interactive = _parse_non_interactive(node_id, raw.get("non_interactive"))
    working_directory = _parse_working_directory(node_id, raw)
    reference = _parse_reference(node_id, raw, node_type)

    # REQ-PIPELINE-029: read the editor-managed UUID sibling. When present
    # the engine uses it as the persistent storage key (state, node_runs,
    # events) so renaming the short ID does not invalidate prior run state.
    raw_uuid = raw.get("uuid")
    node_uuid: str | None = None
    if raw_uuid is not None:
        if not isinstance(raw_uuid, str) or not _UUID_RE.match(raw_uuid):
            raise ValueError(f"'uuid' must be a v4 UUID string; got {raw_uuid!r}")
        node_uuid = raw_uuid

    # REQ-EXTENSION-036 AC-003: optional per-node ceiling on output-schema
    # re-prompts for an ``agent`` node. Validated here so an out-of-range value
    # fails at load time, consistent with the engine-wide env var.
    output_retry_budget = _parse_output_retry_budget(raw, node_type)

    # REQ-PIPELINE-039 AC-001: ``skill:`` is removed from the pipeline YAML
    # format. Agent/agent_router nodes declare ``contract: <name>`` instead and the
    # binding layer resolves the implementation at startup. Non agent/agent_router
    # nodes ignore both fields.
    contract_raw = raw.get("contract")
    # REQ-PIPELINE-036: ``prompt:`` is an inline instruction string for agent
    # nodes, mutually exclusive with ``contract:``. Structural checks (both-set,
    # neither-set, empty-prompt) are performed here in ``_parse_node`` so they
    # surface at ``load_pipeline_config`` time alongside other parse errors.
    # Scope-level expression validation (``${...}``) is deferred to
    # ``_validate_input_map_refs`` so all expression errors aggregate together.
    prompt_raw = raw.get("prompt")
    prompt_value: str | None = None
    # ``prompt_file:`` is the file-sourced alternative to ``prompt:``, agent
    # nodes only. Its address is checked at startup
    # (``_validate_prompt_file_reference``) and the file is read when the node
    # executes (``runner.execute_agent_node``).
    prompt_file_raw = raw.get("prompt_file")
    prompt_file_value: str | None = None
    if prompt_file_raw is not None and node_type != NodeType.AGENT:
        raise ValueError(f"node '{node_id}': 'prompt_file' is only valid on 'agent' nodes")
    if node_type in (NodeType.AGENT, NodeType.AGENT_ROUTER):
        if "skill" in raw:
            raise ValueError(
                f"node '{node_id}': 'skill' is no longer accepted on "
                f"'{node_type.value}' nodes — declare 'contract: <name>' and "
                f"map it to an implementation in the binding file "
                f"(REQ-PIPELINE-039 AC-001)"
            )
        if contract_raw is not None and (
            not isinstance(contract_raw, str) or not contract_raw.strip()
        ):
            raise ValueError(f"node '{node_id}': 'contract' must be a non-empty string")
        contract_value: str | None = (
            contract_raw.strip() if isinstance(contract_raw, str) and contract_raw.strip() else None
        )
        if node_type == NodeType.AGENT:
            # REQ-PIPELINE-074 AC-001: ``script:`` names only something that
            # executes; an agent's file-sourced instructions are ``prompt_file:``.
            if "script" in raw:
                raise ValueError(
                    f"node '{node_id}': 'script' is not valid on an 'agent' node -- to take "
                    f"the prompt from a file, declare 'prompt_file: <pack>:<path>' instead"
                )
            # Enforce AC-001 parse-time guards: neither-set and empty-prompt
            # are rejected; both-set (contract: + prompt:) is accepted and
            # means prompt: is passed as additional instructions alongside the
            # workflow invocation.
            has_contract = bool(contract_value)
            has_prompt_field = prompt_raw is not None
            has_prompt_file = prompt_file_raw is not None
            if has_prompt_field and has_prompt_file:
                raise ValueError(
                    f"node '{node_id}': 'prompt' and 'prompt_file' are mutually "
                    f"exclusive -- declare exactly one"
                )
            if not has_contract and not has_prompt_field and not has_prompt_file:
                raise ValueError(
                    f"node '{node_id}': 'agent' node requires 'contract' "
                    f"(agent contract name), 'prompt' (inline instruction string) "
                    f"or 'prompt_file' (file holding the instruction text) "
                    f"(neither-set)"
                )
            if has_prompt_file:
                if not isinstance(prompt_file_raw, str) or not prompt_file_raw.strip():
                    raise ValueError(f"node '{node_id}': 'prompt_file' must be a non-empty string")
                prompt_file_value = prompt_file_raw.strip()
            if has_prompt_field:
                if not isinstance(prompt_raw, str):
                    raise ValueError(
                        f"node '{node_id}': 'prompt' must be a string; "
                        f"got {type(prompt_raw).__name__}"
                    )
                if not prompt_raw.strip():
                    raise ValueError(
                        f"node '{node_id}': 'prompt' must be a non-empty string (empty-prompt)"
                    )
                prompt_value = prompt_raw
    else:
        contract_value = (
            contract_raw.strip() if isinstance(contract_raw, str) and contract_raw.strip() else None
        )

    # REQ-PIPELINE-051 AC-001: the optional ``produces:`` block declares this
    # node's output contract. Absent on every pre-existing pipeline (none
    # declares it), so the default (in-band, no side-effect paths) preserves
    # today's implicit behaviour unchanged.
    output_contract = _parse_output_contract(node_id, raw.get("produces"))

    if node_type == NodeType.REVIEW:
        if len(input_map) != 1:
            raise ValueError(
                f"node '{node_id}': 'review' node requires exactly one 'input' "
                f"entry referencing the producer node under review, e.g. "
                f'input: {{subject: "${{nodes.<producer>.output}}"}}; '
                f"found {len(input_map)}"
            )
        # A single 'input' entry (checked above) is not itself proof the
        # producer reference is well-formed: the one value could contain
        # zero ${nodes.*} tokens (a literal or a ${pipeline.*}/${item.*}
        # expression) or more than one. Either passes the key-count check
        # above but leaves the runtime `next(iter(_upstream_node_ids(node)))`
        # (run_pipeline's REVIEW branch) to either raise StopIteration on an
        # empty set or arbitrarily pick one of several producers — both
        # silent at startup and a crash/mis-pick mid-run. Count the actual
        # node references, not the input keys.
        node_refs = _extract_node_refs(input_map)
        if len(node_refs) != 1:
            raise ValueError(
                f"node '{node_id}': 'review' node's 'input' entry must "
                f"contain exactly one '${{nodes.<producer>.output}}' "
                f"reference to the producer node under review; "
                f"found {len(node_refs)}"
            )

    interpreter = _parse_script_interpreter(node_id, raw, node_type)

    return PipelineNode(
        id=node_id,
        type=node_type,
        contract=contract_value,
        skill=None,
        prompt=prompt_value,
        prompt_file=prompt_file_value,
        script=raw.get("script"),
        command=raw.get("command"),
        interpreter=interpreter,
        model=raw.get("model"),
        model_reason=_parse_model_reason(node_id, raw),
        model_when=_parse_model_when(node_id, raw, node_type),
        context=ContextMode(context_raw),
        cache_ttl=node_cache_ttl,
        side_effects=node_side_effects,
        side_effects_declared=node_side_effects_declared,
        group=_parse_node_group(node_id, raw),
        base_session=base_session,
        additional_context=raw.get("additional_context"),
        interactive=raw_interactive,
        input_map=input_map,
        merge_inputs=merge_inputs,
        start_config=start_config,
        watch_config=watch_config,
        pipeline_node_config=pipeline_node_config,
        fan_out_config=fan_out_config,
        outputs_config=outputs_config,
        output_schema=output_schema,
        invoke_config=invoke_config,
        stdout_output_keys=stdout_output_keys,
        uuid=node_uuid,
        output_retry_budget=output_retry_budget,
        when=when_expr,
        when_false=when_false,
        result=raw_result,
        headline=headline_value,
        output_contract=output_contract,
        interpolate_inputs=raw_interpolate_inputs,
        single_shot=raw_single_shot,
        batch=raw_batch,
        output_delivery=output_delivery,
        tools=node_tools,
        mcp_servers=node_agent_context["mcp_servers"],
        instruction_files=node_agent_context["instruction_files"],
        optional_instruction_files=node_agent_context["optional_instruction_files"],
        context_sources=node_agent_context["context_sources"],
        capabilities=node_capabilities,
        input_conditions=input_conditions,
        required_inputs=required_inputs,
        retry=retry_config,
        delivery_verdict=delivery_verdict,
        ends_run=ends_run,
        capture_ending=capture_ending,
        non_interactive=non_interactive,
        working_directory=working_directory,
        reference=reference,
    )


def _describe_missing_pack_artifact(workspace_root: Path, pack: str, *relative: str) -> str:
    """Explain which pack artifact is missing and every layer that was searched.

    A first-party pack that cannot be resolved must fail at startup naming the
    pack *and* the artifact, never mid-run, so the message states both and then
    the locations it looked in. A pack the platform does not ship and the
    workspace has not installed is called out as such: "the contract file is
    missing" and "the pack is not there at all" are different operator problems
    and the fix for one is not the fix for the other.
    """
    artifact = "/".join(relative)
    roots = pack_roots(workspace_root, pack)
    if not roots:
        return (
            f"pack '{pack}' is not authored or fetched in the workspace "
            f"({authored_pack_root(workspace_root, pack)}) and is not shipped by "
            f"the running platform, so its '{artifact}' cannot be resolved"
        )
    searched = ", ".join(str(root.joinpath(*relative)) for root in roots)
    return f"pack '{pack}' does not provide '{artifact}'; searched {searched}"


def _load_prefab_fields(workspace_root: Path, pack: str, node_name: str) -> dict:
    """Load execution fields from a pack-owned prefab node.yaml.

    Reads ``<pack root>/nodes/<node_name>/node.yaml`` and returns the parsed
    mapping.  The pack root is the workspace namespace of an installed pack or
    the platform source of a first-party one, resolved per file, so an
    overriding workspace copy wins without vendoring the rest of the pack.
    Raises :exc:`PipelineStartupError` on any failure so callers can collect
    the error alongside other node errors.
    """
    node_yaml_path = resolve_pack_file(workspace_root, pack, "nodes", node_name, "node.yaml")
    if node_yaml_path is None:
        raise PipelineStartupError(
            f"prefab '{pack}:{node_name}' not found: "
            f"{_describe_missing_pack_artifact(workspace_root, pack, 'nodes', node_name, 'node.yaml')}"
        )
    try:
        with node_yaml_path.open() as f:
            data = yaml.safe_load(f)
    except OSError as exc:
        raise PipelineStartupError(f"prefab '{pack}:{node_name}' could not be read: {exc}") from exc
    if not isinstance(data, dict):
        raise PipelineStartupError(f"prefab '{pack}:{node_name}': node.yaml must be a YAML mapping")
    return data


def _load_extended_fields(workspace_root: Path, node_name: str) -> dict:
    """Load execution fields from a target-authored extended node.yaml.

    Reads ``.artalized/extended/nodes/<node_name>/node.yaml`` and returns the
    parsed mapping.  The extended tree is target-owned and never written by the
    deploy mechanism (REQ-PLATFORM-007).  Raises :exc:`PipelineStartupError` on
    any failure so callers can collect the error alongside other node errors.
    """
    node_yaml_path = config_root(workspace_root) / "extended" / "nodes" / node_name / "node.yaml"
    if not node_yaml_path.exists():
        raise PipelineStartupError(
            f"extended node 'extended/{node_name}' not found: "
            f"expected node.yaml at {node_yaml_path}"
        )
    try:
        with node_yaml_path.open() as f:
            data = yaml.safe_load(f)
    except OSError as exc:
        raise PipelineStartupError(
            f"extended node 'extended/{node_name}' could not be read: {exc}"
        ) from exc
    if not isinstance(data, dict):
        raise PipelineStartupError(
            f"extended node 'extended/{node_name}': node.yaml must be a YAML mapping"
        )
    return data


def resolve_prefab_node(workspace_root: Path, node_id: str, raw_node: dict) -> dict:
    """Resolve a prefab reference into a merged node dict.

    Accepts two reference syntaxes:

    - ``extended/<name>`` — resolves from the target-authored overlay at
      ``.artalized/extended/nodes/<name>/node.yaml`` (REQ-PLATFORM-007).
    - ``<pack>:<node>`` — resolves through the pack's layers (authored,
      fetched, or the platform for a first-party pack) at
      ``nodes/<node>/node.yaml`` (REQ-PLATFORM-006, REQ-PLATFORM-036).

    The prefab definition provides the base fields; instance-level fields
    (everything in ``raw_node`` except the ``prefab`` key itself) override
    them with a shallow field-by-field merge.  List-typed override values
    replace the prefab value entirely.

    Args:
        workspace_root: Root of the target workspace.
        node_id: Node identifier (used in error messages).
        raw_node: Raw YAML mapping for the node, containing a ``prefab`` key.

    Returns:
        Merged raw node dict with the ``prefab`` key removed.

    Raises:
        PipelineStartupError: If the reference is malformed or the prefab
            node.yaml is absent.
    """
    prefab_ref = raw_node["prefab"]
    if not isinstance(prefab_ref, str) or not prefab_ref.strip():
        raise PipelineStartupError(f"node '{node_id}': 'prefab' value must be a non-empty string")
    prefab_ref = prefab_ref.strip()
    if prefab_ref.startswith("extended/"):
        node_name = prefab_ref[len("extended/") :]
        if not node_name:
            raise PipelineStartupError(
                f"node '{node_id}': 'extended/' prefix requires a node name; got '{prefab_ref}'"
            )
        prefab_fields = _load_extended_fields(workspace_root, node_name)
    elif ":" in prefab_ref:
        parts = prefab_ref.split(":")
        if len(parts) != 2 or not parts[0] or not parts[1]:
            raise PipelineStartupError(
                f"node '{node_id}': prefab reference '{prefab_ref}' is malformed; "
                f"expected '<pack>:<node>'"
            )
        pack, node_name = parts
        prefab_fields = _load_prefab_fields(workspace_root, pack, node_name)
    else:
        raise PipelineStartupError(
            f"node '{node_id}': prefab references must use qualified "
            f"'<pack>:<node>' or 'extended/<name>' syntax; got '{prefab_ref}'"
        )
    merged = dict(prefab_fields)
    for key, value in raw_node.items():
        if key != "prefab":
            merged[key] = value
    return merged


def _generator_declared_executables(
    workspace_root: Path | None, pipeline_path: Path
) -> frozenset[str]:
    """The executable names a generating extension declares for this pipeline.

    They hold for the pipelines of the pack it generates and for the pipelines of its own
    pack. Empty for every other pipeline, so no other pipeline can name anything beyond the
    platform allowlist. Running such a node still takes the pack's own exact grant.
    """
    if workspace_root is None:
        return frozenset()
    pack = pack_of_pipeline_path(workspace_root, pipeline_path)
    if pack is None:
        return frozenset()
    owners = generating_extensions(workspace_root)
    if generated_pack_owner(workspace_root, pack) is not None:
        owner = owners.get(pack)
    else:
        owner = next((owner for owner in owners.values() if owner.extension == pack), None)
    return frozenset(owner.declaration.executables) if owner is not None else frozenset()


def load_pipeline_config(
    pipeline_path: Path,
    workspace_root: Path | None = None,
    *,
    defer_overlay: bool = False,
) -> PipelineConfig:
    """Parse and return a pipeline DAG configuration file.

    Inside a start derivation (``startup_memo_scope``) a file is parsed once per version of
    it and every caller receives its own copy; elsewhere every call parses the file. The
    arguments and errors are those of :func:`_parse_pipeline_config`.
    """
    memo = active_startup_memo()
    version = file_version(pipeline_path) if memo is not None else None
    if memo is None or version is None:
        return _parse_pipeline_config(pipeline_path, workspace_root, defer_overlay=defer_overlay)
    key = (str(pipeline_path), str(workspace_root), defer_overlay, version)
    return memo.parsed(
        key,
        lambda: _parse_pipeline_config(pipeline_path, workspace_root, defer_overlay=defer_overlay),
    )


def _parse_pipeline_config(
    pipeline_path: Path,
    workspace_root: Path | None,
    *,
    defer_overlay: bool,
) -> PipelineConfig:
    """Parse and return a pipeline DAG configuration file.

    The pipeline YAML must contain a top-level ``pipeline:`` key. Mandatory
    fields are ``id``, ``ai_tool``, and ``nodes`` (a mapping keyed by node id).
    Legacy list-form ``nodes:`` and legacy ``stages:`` keys are rejected.

    The optional ``variables:`` key declares run-immutable constants
    (REQ-PIPELINE-028 AC-001).

    When ``workspace_root`` is provided, nodes that declare ``prefab:
    <pack>:<node>`` are resolved before parsing: the prefab's ``node.yaml``
    is loaded from the pack-owned namespace and shallow-merged with the
    instance-level overrides (REQ-PLATFORM-006).

    Args:
        pipeline_path: Path to the pipeline YAML config file.
        workspace_root: Root of the target workspace; required when any node
            uses a ``prefab:`` reference.
        defer_overlay: Skip the project overlay step (REQ-PIPELINE-120) and the workspace
            default agent context (REQ-PIPELINE-124), returning
            the pipeline as the pack ships it. ``artalized doctor`` loads this way
            to validate an overlay against the pipeline it would be applied to
            (REQ-CLI-030); a run never sets it.

    Returns:
        Parsed :class:`PipelineConfig`.

    Raises:
        PipelineStartupError: If the YAML is malformed, mandatory top-level
            fields are missing, or the legacy list format is used.
    """
    with pipeline_path.open() as f:
        # REQ-PIPELINE-029 AC-002: reject duplicate mapping keys (e.g. two
        # nodes with the same short ID) at parse time rather than silently
        # taking the last entry.
        raw = yaml.load(f, Loader=_NoDuplicatesLoader)

    if not isinstance(raw, dict) or "pipeline" not in raw:
        raise PipelineStartupError(
            "Pipeline cannot start — YAML must contain a top-level 'pipeline:' key"
        )

    cfg = raw["pipeline"]
    errors = []

    if "stages" in cfg:
        errors.append(
            "'stages' is not a supported key; use a 'nodes:' mapping (see REQ-PIPELINE-005)"
        )
    if not cfg.get("id"):
        errors.append("missing required 'id' field")
    # REQ-PIPELINE-039 AC-009: pipeline-level ``ai_tool:`` is removed. The
    # executable is declared exclusively in the active binding file
    # (``binding.ai_tool``).
    if "ai_tool" in cfg:
        errors.append(
            "'ai_tool' is no longer accepted at the pipeline level; declare it "
            "in the binding file ('<pipeline>.<profile>.binding.yaml') "
            "(REQ-PIPELINE-039 AC-009)"
        )
    if "nodes" not in cfg:
        errors.append("missing required 'nodes' field")
    elif isinstance(cfg["nodes"], list):
        errors.append(
            "'nodes' must be a mapping keyed by node id, not a list (see REQ-PIPELINE-005)"
        )
    elif cfg["nodes"] is not None and not isinstance(cfg["nodes"], dict):
        errors.append("'nodes' must be a mapping keyed by node id")

    if "user_invocable" in cfg and not isinstance(cfg["user_invocable"], bool):
        errors.append(
            "'user_invocable' must be a boolean (true/false); got "
            f"{type(cfg['user_invocable']).__name__} (see REQ-PIPELINE-016)"
        )

    markup_problem = markup_version_problem(cfg.get("region_markup_version"))
    if markup_problem is not None:
        errors.append(f"{markup_problem} (see REQ-PIPELINE-143)")

    if "worktree_lock" in cfg and not isinstance(cfg["worktree_lock"], bool):
        errors.append(
            "'worktree_lock' must be a boolean (true/false); got "
            f"{type(cfg['worktree_lock']).__name__} (see REQ-CLI-035)"
        )

    if "description" in cfg and not isinstance(cfg["description"], str):
        errors.append(
            "'description' must be a string (the pipeline's one-line purpose); got "
            f"{type(cfg['description']).__name__} (see REQ-CLI-032)"
        )
    raw_keywords = cfg.get("keywords")
    if "keywords" in cfg and (
        not isinstance(raw_keywords, list) or not all(isinstance(k, str) for k in raw_keywords)
    ):
        errors.append("'keywords' must be a list of strings (see REQ-CLI-032)")

    if errors:
        joined = "; ".join(errors)
        raise PipelineStartupError(f"Pipeline cannot start — invalid pipeline config: {joined}")

    # Parse variables block (REQ-PIPELINE-028 AC-001).
    variables: dict[str, str] = {}
    raw_variables = cfg.get("variables")
    if raw_variables is not None:
        if not isinstance(raw_variables, dict):
            raise PipelineStartupError(
                "Pipeline cannot start — 'variables' must be a mapping of key: scalar_value pairs"
            )
        for k, v in raw_variables.items():
            if not isinstance(k, str) or not k.strip():
                raise PipelineStartupError(
                    "Pipeline cannot start — 'variables' keys must be non-empty strings"
                )
            if isinstance(v, (dict, list)):
                raise PipelineStartupError(
                    f"Pipeline cannot start — 'variables.{k}' must be a scalar "
                    f"value; got {type(v).__name__}"
                )
            variables[k.strip()] = str(v) if v is not None else ""

    try:
        groups = _parse_pipeline_groups(cfg.get("groups"))
    except ValueError as exc:
        raise PipelineStartupError(f"Pipeline cannot start — {exc}") from exc

    # Parse inputs block (REQ-PIPELINE-035 AC-001).
    pipeline_inputs: dict[str, PipelineInputConfig] = {}
    raw_pipeline_inputs = cfg.get("inputs")
    if raw_pipeline_inputs is not None:
        pipeline_inputs = _parse_pipeline_inputs(raw_pipeline_inputs)

    # Load the sibling dedicated configuration file, if present (REQ-PIPELINE-055 AC-001).
    declared_config = _load_pipeline_config_settings(pipeline_path, cfg["id"])
    # Load the sibling exercises file, if present (REQ-PLATFORM-060 AC-001).
    exercise_set = load_exercises(pipeline_path, cfg["id"])

    # Parse the declared invocation-context relevance block (REQ-UI-063 AC-003).
    # Must run after variables/inputs parsing so field-name collisions against
    # both blocks can be checked in one pass.
    context_fields: dict[str, str] = {}
    raw_context = cfg.get("context")
    if raw_context is not None:
        context_fields = _parse_pipeline_context(raw_context, set(variables) | set(pipeline_inputs))

    # Parse the subpipeline return contract (REQ-PIPELINE-030 AC-001).
    pipeline_outputs: dict[str, SubpipelineOutput] = {}
    raw_pipeline_outputs = cfg.get("outputs")
    if raw_pipeline_outputs is not None:
        pipeline_outputs = _parse_subpipeline_outputs(raw_pipeline_outputs)

    nodes_map = cfg["nodes"] or {}
    node_errors = []
    parsed_nodes = []
    declared_executables = _generator_declared_executables(workspace_root, pipeline_path)
    for node_id, raw_node in nodes_map.items():
        # REQ-PIPELINE-029: validate the dict key as a short ID. UUID-format
        # keys (the pre-REQ-PIPELINE-029 form) are rejected outright;
        # otherwise the key must match the short-ID alphabet, fit the length
        # cap, and not collide with a reserved word (AC-001, AC-008).
        if not isinstance(node_id, str) or not node_id:
            node_errors.append(f"node key must be a non-empty string; got {node_id!r}")
            continue
        if _UUID_RE.match(node_id):
            node_errors.append(
                f"node key '{node_id}' looks like a UUID; node keys must be "
                f"author-chosen short IDs (REQ-PIPELINE-029). Move the UUID "
                f"to a sibling 'uuid:' field and rename the dict key to a "
                f"short ID matching '{_SHORT_ID_RE.pattern}'"
            )
            continue
        if len(node_id) > _MAX_SHORT_ID_LEN:
            node_errors.append(
                f"node key '{node_id}' exceeds the {_MAX_SHORT_ID_LEN}-character "
                f"limit for short IDs (got {len(node_id)})"
            )
            continue
        if not _SHORT_ID_RE.match(node_id):
            node_errors.append(
                f"node key '{node_id}' does not match the required short-ID "
                f"format '{_SHORT_ID_RE.pattern}' (lower-snake-case, must "
                f"start with a letter)"
            )
            continue
        if node_id in _RESERVED_NODE_IDS:
            node_errors.append(
                f"node key '{node_id}' is reserved and cannot be used as a "
                f"node short ID; reserved words: "
                f"{sorted(_RESERVED_NODE_IDS)}"
            )
            continue
        if not isinstance(raw_node, dict):
            node_errors.append(
                f"node '{node_id}': entry must be a mapping, got {type(raw_node).__name__}"
            )
            continue
        if "prefab" in raw_node:
            if workspace_root is None:
                node_errors.append(
                    f"node '{node_id}': 'prefab' field requires workspace_root "
                    f"for resolution; use validate_pipeline_startup instead"
                )
                continue
            try:
                raw_node = resolve_prefab_node(workspace_root, node_id, raw_node)
            except PipelineStartupError as exc:
                node_errors.append(str(exc))
                continue
        node_type = raw_node.get("type")
        if not node_type:
            node_errors.append(f"node '{node_id}': missing required 'type' field")
            continue
        if node_type == "workflow":
            node_errors.append(f"node '{node_id}': type: workflow was renamed to type: agent")
            continue
        if node_type == "hitl":
            node_errors.append(
                f"node '{node_id}': type: hitl was removed — use type: script + interactive: true "
                f"(or type: agent + interactive: true) (field=type)"
            )
            continue
        if node_type == "script_with_context":
            node_errors.append(_removed_script_with_context_error(node_id, raw_node))
            continue
        if node_type == "logic":
            node_errors.append(_removed_logic_error(node_id))
            continue
        if node_type not in _VALID_NODE_TYPES:
            node_errors.append(
                f"node '{node_id}': unknown type '{node_type}'; "
                f"valid types: {sorted(_VALID_NODE_TYPES)}"
            )
            continue
        try:
            parsed_nodes.append(_parse_node(node_id, raw_node, declared_executables))
        except (KeyError, ValueError) as exc:
            node_errors.append(f"node '{node_id}': {exc}")

    if node_errors:
        joined = "\n".join(f"  - {e}" for e in node_errors)
        raise PipelineStartupError(f"Pipeline cannot start — node parsing errors:\n{joined}")

    schedule = _parse_schedule(cfg.get("schedule"))

    # REQ-PIPELINE-060: the Agent Watchdog's pipeline-level `watchdog:` block.
    # Parsed here (mirroring `schedule:`) and, like `schedule:`, fully validated
    # at startup by `validate_pipeline_startup`/`_validate_watchdog_config`.
    watchdog = None
    raw_watchdog = cfg.get("watchdog")
    if raw_watchdog and isinstance(raw_watchdog, dict):
        # REQ-PIPELINE-063: `max_attempts`/`max_budget` are passed through
        # unvalidated (whatever type the YAML gave, including a malformed
        # one) -- `_validate_watchdog_config` is the sole place that checks
        # type/range and raises a clean startup error, per AC-004 ("a
        # malformed budget cap behaves as startup configuration error, not
        # runtime failure"). Coercing here would either mask a bad value
        # behind a confusing exception (e.g. `int("not-a-number")`) or
        # silently normalize it instead of rejecting it.
        watchdog = WatchdogConfig(
            skill=str(raw_watchdog.get("skill") or "").strip(),
            enabled=bool(raw_watchdog.get("enabled", True)),
            max_attempts=raw_watchdog.get("max_attempts", 1),
            max_budget=raw_watchdog.get("max_budget"),
            pipeline=str(raw_watchdog.get("pipeline") or "").strip(),
            integration=str(raw_watchdog.get("integration") or "").strip(),
        )

    state_probe = _parse_state_probe(cfg["id"], cfg.get("state_probe"), declared_executables)

    pipeline_context = _load_pipeline_context(pipeline_path, cfg["id"])

    # REQ-PIPELINE-088 AC-002: pipeline-level default prompt-cache TTL,
    # overridden per node by that node's own ``cache_ttl:`` (resolved via
    # ``effective_cache_ttl``).
    try:
        pipeline_cache_ttl = _parse_pipeline_cache_ttl(cfg)
    except ValueError as exc:
        raise PipelineStartupError(f"Pipeline cannot start — {exc}") from exc

    try:
        pipeline_model = _parse_pipeline_model(cfg)
    except ValueError as exc:
        raise PipelineStartupError(f"Pipeline cannot start — {exc}") from exc

    # REQ-PIPELINE-039 AC-004: pipeline-level static default for the active
    # binding profile; trigger-time ``binding_profile`` argument overrides
    # this when supplied.
    binding_profile_raw = cfg.get("binding_profile", "default")
    if not isinstance(binding_profile_raw, str) or not binding_profile_raw.strip():
        raise PipelineStartupError(
            "Pipeline cannot start — 'binding_profile' must be a non-empty string"
        )

    agent_environment_declared = "agent_environment" in cfg
    agent_environment_raw = cfg.get("agent_environment", AgentEnvironment.ISOLATED.value)
    valid_environments = sorted(environment.value for environment in AgentEnvironment)
    if agent_environment_raw not in valid_environments:
        raise PipelineStartupError(
            f"Pipeline cannot start — 'agent_environment' must be one of "
            f"{valid_environments}; got {agent_environment_raw!r}"
        )
    try:
        agent_environment_reason = _parse_agent_environment_reason(
            cfg["id"], agent_environment_declared, agent_environment_raw, cfg
        )
    except ValueError as exc:
        raise PipelineStartupError(f"Pipeline cannot start — {exc}") from exc

    try:
        pipeline_agent_context = {
            key: _parse_agent_context_list("pipeline", key, cfg.get(key))
            for key in _AGENT_CONTEXT_FIELDS
        }
    except ValueError as exc:
        raise PipelineStartupError(f"Pipeline cannot start — {exc}") from exc

    loaded = PipelineConfig(
        id=cfg["id"],
        nodes=parsed_nodes,
        ai_tool="",
        binding_profile=binding_profile_raw.strip(),
        variables=variables,
        groups=groups,
        inputs=pipeline_inputs,
        declared_config=declared_config,
        exercises=exercise_set,
        outputs=pipeline_outputs,
        context_fields=context_fields,
        confidence_threshold=cfg.get("confidence_threshold"),
        schedule=schedule,
        watchdog=watchdog,
        state_probe=state_probe,
        pipeline_context=pipeline_context,
        user_invocable=cfg.get("user_invocable", True),
        worktree_lock=cfg.get("worktree_lock", True),
        region_markup_version=cfg.get("region_markup_version"),
        description=cfg.get("description"),
        keywords=tuple(cfg.get("keywords") or ()),
        agent_environment=AgentEnvironment(agent_environment_raw),
        agent_environment_declared=agent_environment_declared,
        agent_environment_reason=agent_environment_reason,
        mcp_servers=pipeline_agent_context["mcp_servers"],
        instruction_files=pipeline_agent_context["instruction_files"],
        optional_instruction_files=pipeline_agent_context["optional_instruction_files"],
        context_sources=pipeline_agent_context["context_sources"],
        cache_ttl=pipeline_cache_ttl,
        model=pipeline_model,
        provenance=_parse_provenance(cfg.get("provenance")),
    )
    if not defer_overlay:
        _apply_project_overlay(loaded, pipeline_path, workspace_root)
        _apply_workspace_agent_context(loaded, workspace_root)
    return loaded


def _apply_project_overlay(
    config: PipelineConfig, pipeline_path: Path, workspace_root: Path | None
) -> None:
    """Merge the project's overlay for this pack pipeline onto ``config`` in memory.

    REQ-PIPELINE-120. Applied here because this is the one loader every
    pipeline passes through, top-level or nested, so the overlay holds wherever
    the pipeline runs. A pipeline outside every pack takes no overlay.
    """
    if workspace_root is None:
        return
    try:
        apply_project_overlay(
            config,
            workspace_root,
            pack_of_pipeline_path(workspace_root, pipeline_path),
            pipeline_path.stem,
        )
    except PipelineOverlayError as exc:
        raise PipelineStartupError(f"Pipeline cannot start — {exc}") from exc


def _apply_workspace_agent_context(config: PipelineConfig, workspace_root: Path | None) -> None:
    """Set the workspace's default agent context on ``config`` (REQ-PIPELINE-124).

    Applied after the project overlay in the same loader, so every pipeline,
    nested ones included, resolves the lowest precedence level the same way.
    """
    if workspace_root is None:
        return
    try:
        apply_workspace_agent_context(config, workspace_root)
    except WorkspaceAgentContextError as exc:
        raise PipelineStartupError(f"Pipeline cannot start — {exc}") from exc


def _parse_provenance(raw_provenance: object) -> Provenance | None:
    """Parse the optional top-level ``provenance:`` block (REQ-EXTENSION-047).

    Raises :class:`PipelineStartupError` naming every malformed field.
    """
    if raw_provenance is None:
        return None
    if not isinstance(raw_provenance, dict):
        raise PipelineStartupError(
            "Pipeline cannot start — 'provenance' must be a mapping with "
            "'generator', 'sources' and 'backport_handler'"
        )
    problems: list[str] = []
    unknown = sorted(
        set(raw_provenance)
        - {
            "generator",
            "sources",
            "backport_handler",
            "regenerate",
            "manifest",
            "build_identity",
            "config",
        }
    )
    if unknown:
        problems.append(f"unknown key(s) {unknown}")
    for key in ("generator", "backport_handler"):
        value = raw_provenance.get(key)
        if not isinstance(value, str) or not value.strip():
            problems.append(f"'{key}' must be a non-empty string")
    sources = raw_provenance.get("sources")
    if (
        not isinstance(sources, list)
        or not sources
        or not all(isinstance(entry, str) and entry.strip() for entry in sources)
    ):
        problems.append("'sources' must be a non-empty list of non-empty strings")
    regenerate = raw_provenance.get("regenerate")
    if regenerate is not None and (not isinstance(regenerate, str) or not regenerate.strip()):
        problems.append("'regenerate' must be a non-empty string when present")
    for key in ("manifest", "build_identity"):
        value = raw_provenance.get(key)
        if value is not None and (not isinstance(value, str) or not value.strip()):
            problems.append(f"'{key}' must be a non-empty string when present")
    if (raw_provenance.get("manifest") is None) != (raw_provenance.get("build_identity") is None):
        problems.append("'manifest' and 'build_identity' must be declared together")
    applied_config = raw_provenance.get("config")
    if applied_config is not None and not _is_string_mapping(applied_config):
        problems.append("'config' must be a mapping of setting keys to string values")
    if problems:
        raise PipelineStartupError(
            "Pipeline cannot start — invalid 'provenance' block: " + "; ".join(problems)
        )
    return Provenance(
        generator=raw_provenance["generator"].strip(),
        sources=[entry.strip() for entry in sources],
        backport_handler=raw_provenance["backport_handler"].strip(),
        regenerate=regenerate.strip() if isinstance(regenerate, str) else None,
        manifest=raw_provenance["manifest"].strip() if raw_provenance.get("manifest") else None,
        build_identity=(
            raw_provenance["build_identity"].strip()
            if raw_provenance.get("build_identity")
            else None
        ),
        config=dict(applied_config) if applied_config is not None else None,
    )


def _is_string_mapping(value: object) -> bool:
    """True for a mapping of non-empty string keys to string values (empty values allowed)."""
    return isinstance(value, dict) and all(
        isinstance(key, str) and key.strip() and isinstance(entry, str)
        for key, entry in value.items()
    )


def deployed_manifest_build_identity(manifest_path: Path) -> str | None:
    """The ``build_identity.version`` a deployed manifest records, or ``None``.

    ``None`` covers a missing or unreadable file and a manifest that carries no
    identity, so the caller can name "no deployed identity" in its refusal.
    """
    try:
        document = json.loads(manifest_path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    identity = document.get("build_identity") if isinstance(document, dict) else None
    version = identity.get("version") if isinstance(identity, dict) else None
    return version if isinstance(version, str) and version else None


def deployed_manifest_source_commit(manifest_path: Path) -> str | None:
    """The ``build_identity.source_commit`` a deployed manifest records, or ``None``."""
    try:
        document = json.loads(manifest_path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    identity = document.get("build_identity") if isinstance(document, dict) else None
    commit = identity.get("source_commit") if isinstance(identity, dict) else None
    return commit if isinstance(commit, str) and commit else None


def _validate_provenance_build_identity(
    config: PipelineConfig,
    workspace_root: Path,
    errors: list[str],
    pipeline_path: Path | None = None,
) -> None:
    """Refuse a pipeline projected from a build the deployed manifest does not match.

    A pipeline that records a manifest build identity only starts while the
    deployed manifest's identity is compatible with it:

    - REQ-PLATFORM-075 AC 2: when the pipeline's pack declares a
      ``supported_build_identity`` range, the deployed identity must fall inside
      that range. Only the release part of an identity is compared, so a project
      deployed at another build of the same line starts. The refusal names the
      range, the deployed build and the manifest, and ends with the pack's own
      remedy (or a generic one) -- never "regenerate", which a pack consumer
      cannot do.
    - REQ-EXTENSION-054 AC-003: otherwise (an authored pipeline, or a pack that
      declares no range) the two identities must be equal, and the refusal names
      both with the regeneration remedy.
    """
    provenance = config.provenance
    if provenance is None or provenance.build_identity is None or provenance.manifest is None:
        return
    if _is_generated_pack_pipeline(workspace_root, pipeline_path):
        return
    deployed = deployed_manifest_build_identity(workspace_root / provenance.manifest)
    declared_range = _pack_supported_build_identity(
        workspace_root, pipeline_path, config.id, errors
    )
    if declared_range is not None:
        _validate_build_identity_in_range(provenance.manifest, deployed, declared_range, errors)
        return
    if deployed == provenance.build_identity:
        return
    errors.append(
        StartupIssue(
            f"pipeline build identity '{provenance.build_identity}' differs from the deployed "
            f"manifest's build identity '{deployed or 'none (manifest missing or unreadable)'}' "
            f"({provenance.manifest})",
            "regenerate the pipeline with its provenance 'regenerate' command",
        )
    )


def _is_generated_pack_pipeline(workspace_root: Path, pipeline_path: Path | None) -> bool:
    """Whether the pipeline belongs to a generated pack, which is matched by content key instead."""
    pack = pack_of_pipeline_path(workspace_root, pipeline_path) if pipeline_path else None
    return pack is not None and generated_pack_owner(workspace_root, pack) is not None


def _pack_supported_build_identity(
    workspace_root: Path,
    pipeline_path: Path | None,
    pipeline_id: str,
    errors: list[str],
) -> SupportedBuildIdentity | None:
    """Return the ``supported_build_identity`` the pipeline's pack declares, if any.

    A malformed declaration appends a startup error naming the pack and the field,
    and reads as no declaration so the caller does not add a second refusal.
    """
    pack = pack_of_pipeline_path(workspace_root, pipeline_path) if pipeline_path else None
    pack_root = resolve_pack_root(workspace_root, pack) if pack else None
    if pack is None or pack_root is None:
        return None
    try:
        manifest = json.loads((pack_root / "manifest.json").read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    if not isinstance(manifest, dict):
        return None
    try:
        return parse_supported_build_identity(manifest, pack)
    except ManifestCompatibilityError as exc:
        errors.append(f"pipeline '{pipeline_id}': {exc}")
        return None


def _validate_build_identity_in_range(
    manifest_path: str,
    deployed: str | None,
    declared_range: SupportedBuildIdentity,
    errors: list[str],
) -> None:
    """Append a refusal unless the deployed build identity satisfies the pack's range."""
    try:
        satisfied = deployed is not None and version_satisfies_range(
            declared_range.range,
            deployed,
            "supported_build_identity.range",
        )
    except ManifestCompatibilityError:
        satisfied = False
    if satisfied:
        return
    reason = (
        f"the deployed build '{deployed or 'none (manifest missing or unreadable)'}' "
        f"({manifest_path}) is outside the build range '{declared_range.range}' "
        f"this pack supports"
    )
    remedy = declared_range.remedy or (
        f"redeploy the tool that writes {manifest_path} at a build inside {declared_range.range}"
    )
    errors.append(StartupIssue(reason, remedy))


class PackBuildIdentityReport(NamedTuple):
    """What a pack pipeline's provenance says against the deployed manifest it names."""

    manifest: str
    generated_build: str
    declared_range: SupportedBuildIdentity | None
    deployed_build: str | None
    deployed_source_commit: str | None
    issues: tuple[StartupIssue, ...]


def pack_build_identity_report(
    config: PipelineConfig, workspace_root: Path, pipeline_path: Path
) -> PackBuildIdentityReport | None:
    """Compare one pack pipeline's recorded build with the deployed manifest it names.

    Reuses the startup validation's own pieces -- the pack's declaration parser and
    the range check -- so a consumer such as ``artalized doctor`` reports the same
    reason and remedy the startup refusal carries. ``None`` covers a pipeline that
    records no manifest build identity and a pipeline of a generated pack, which
    startup does not check against the deployed manifest either, and a pack that
    declares no ``supported_build_identity`` at all. A report therefore always means
    the pack declares a range, or declares one that fails to parse (``declared_range``
    ``None`` with at least one issue).
    """
    provenance = config.provenance
    if provenance is None or provenance.build_identity is None or provenance.manifest is None:
        return None
    if _is_generated_pack_pipeline(workspace_root, pipeline_path):
        return None
    issues: list[str] = []
    declared_range = _pack_supported_build_identity(
        workspace_root, pipeline_path, config.id, issues
    )
    if declared_range is None and not issues:
        return None
    manifest_path = workspace_root / provenance.manifest
    deployed = deployed_manifest_build_identity(manifest_path)
    if declared_range is not None:
        _validate_build_identity_in_range(provenance.manifest, deployed, declared_range, issues)
    return PackBuildIdentityReport(
        manifest=provenance.manifest,
        generated_build=provenance.build_identity,
        declared_range=declared_range,
        deployed_build=deployed,
        deployed_source_commit=deployed_manifest_source_commit(manifest_path),
        issues=tuple(startup_issue_of(issue) for issue in issues),
    )


def _validate_provenance_handler(
    config: PipelineConfig, workspace_root: Path, errors: list[str]
) -> None:
    """Refuse a provenance whose backport handler is off-contract or missing from a present pack.

    Reuses the shared pipeline-reference resolver, so the not-found error names
    every layer searched exactly like a nested ``pipeline:`` node does.

    A handler whose pack is not present in the workspace at all only warns: the
    handler is metadata a backport reads when it runs, not something the pipeline
    calls, and a pack developed in its own repository (an extension's hand-authored
    pipelines) is legitimately absent from a workspace
    that never checked it out. ``improver_backport`` fails loudly at the moment
    a backport actually needs the handler and cannot resolve it.
    """
    provenance = config.provenance
    if provenance is None:
        return
    handler = provenance.backport_handler
    handler_path = _resolve_pipeline_path(workspace_root, handler)
    if handler_path is None:
        handler_address = split_pack_address(handler)
        if handler_address is not None and handler_address[0] not in list_pack_names(
            workspace_root
        ):
            logger.warning(
                "pipeline '%s': provenance backport handler '%s' is not available because pack '%s' "
                "is not present in this workspace; a backport of this pipeline cannot run until it is",
                config.id,
                handler,
                handler_address[0],
            )
            return
        errors.append(
            f"provenance backport handler '{handler}' not found; "
            f"{describe_pipeline_reference_search(workspace_root, handler)}"
        )
        return
    try:
        handler_config = load_pipeline_config(handler_path, workspace_root=workspace_root)
    except PipelineStartupError as exc:
        errors.append(f"provenance backport handler '{handler}' cannot be loaded: {exc}")
        return
    missing_inputs = [
        name for name in BACKPORT_CONTRACT_INPUTS if name not in handler_config.inputs
    ]
    missing_outputs = [
        name for name in BACKPORT_CONTRACT_OUTPUTS if name not in handler_config.outputs
    ]
    if missing_inputs or missing_outputs:
        errors.append(
            f"provenance backport handler '{handler}' does not declare the backport "
            f"contract: missing inputs {missing_inputs}, missing outputs {missing_outputs} "
            f"(required inputs {list(BACKPORT_CONTRACT_INPUTS)}, "
            f"outputs {list(BACKPORT_CONTRACT_OUTPUTS)})"
        )


def _load_pipeline_context(pipeline_path: Path, pipeline_id: str) -> str | None:
    """Load the sibling ``<pipeline>.context.md`` file, if present.

    Implements the REQ-PIPELINE-011 convention: a pipeline YAML at
    ``<dir>/<stem>.yaml`` pairs with an optional context file at
    ``<dir>/<stem>.context.md``. The file is not declared in the YAML; its
    presence next to the YAML is the declaration.

    Args:
        pipeline_path: Path to the pipeline YAML file.
        pipeline_id: Pipeline id (used in error messages).

    Returns:
        The context file's text contents, or ``None`` if no sibling file
        exists.

    Raises:
        PipelineStartupError: The sibling file exists but cannot be read
            (permission denied, I/O error, etc.). Fail Fast at Startup.
    """
    context_path = pipeline_path.parent / f"{pipeline_path.stem}.context.md"
    if not context_path.exists():
        return None
    try:
        return context_path.read_text(encoding="utf-8")
    except OSError as exc:
        raise PipelineStartupError(
            f"Pipeline '{pipeline_id}' cannot start — context file "
            f"'{context_path}' exists but is unreadable: {exc}"
        ) from exc


def _validate_exercises(config: PipelineConfig, workspace_root: Path, errors: list[str]) -> None:
    """Refuse exercises naming an unknown input, profile, config key, decision node or value.

    Cheap by design (no git, no materialization): this runs on every startup.
    """
    if not config.exercises.exercises:
        return
    # Lazy: stub_paths imports this module.
    from .stub_paths import decision_values

    decisions = decision_values(config)
    profiles = list_binding_profiles(workspace_root, config.id, config.pack)
    for name, exercise in config.exercises.exercises.items():
        for key in exercise.trigger_inputs:
            if key not in config.inputs:
                errors.append(
                    f"exercise '{name}': trigger_inputs key '{key}' is not a declared pipeline "
                    f"input (accepted: {sorted(config.inputs)})"
                )
        if (
            exercise.binding_profile is not None
            and profiles
            and exercise.binding_profile not in profiles
        ):
            errors.append(
                f"exercise '{name}': binding_profile '{exercise.binding_profile}' is not a profile "
                f"the pipeline ships (accepted: {profiles})"
            )
        for key in exercise.config:
            if key not in config.declared_config:
                errors.append(
                    f"exercise '{name}': config key '{key}' is not a declared pipeline setting "
                    f"(accepted: {sorted(config.declared_config)})"
                )
        if exercise.branch is None:
            continue
        node_id, _, value = exercise.branch.partition("=")
        if node_id not in decisions:
            errors.append(
                f"exercise '{name}': branch node '{node_id}' is not a decision point "
                f"(accepted: {sorted(decisions)})"
            )
        elif value not in decisions[node_id]:
            errors.append(
                f"exercise '{name}': branch value '{value}' is not a value of node "
                f"'{node_id}' (accepted: {decisions[node_id]})"
            )


def _reject_duplicate_json_keys(pairs: list[tuple[str, object]]) -> dict[str, object]:
    """``object_pairs_hook`` for ``json.load`` that rejects a duplicate top-level key.

    Standard ``json.loads`` silently keeps the last value for a duplicate key;
    this raises instead, matching the pipeline YAML parser's own duplicate-key
    rejection (REQ-PIPELINE-029 AC-002 precedent, via ``_NoDuplicatesLoader``).
    """
    seen: dict[str, object] = {}
    for key, value in pairs:
        if key in seen:
            raise ValueError(f"duplicate key '{key}'")
        seen[key] = value
    return seen


def _load_pipeline_config_settings(
    pipeline_path: Path, pipeline_id: str
) -> dict[str, ConfigSettingDeclaration]:
    """Load the sibling ``<pipeline>.config.json`` file, if present.

    Implements the REQ-PIPELINE-055 AC-001 convention: a pipeline YAML at
    ``<dir>/<stem>.yaml`` pairs with an optional dedicated configuration file
    at ``<dir>/<stem>.config.json``, holding a flat map of
    ``setting_id: default_value`` pairs with scalar values (string, number,
    or boolean). The file is not declared in the pipeline YAML; its presence
    next to the YAML is the declaration — mirroring the ``<stem>.context.md``
    convention (REQ-PIPELINE-011), but JSON rather than YAML/Markdown so its
    extension cannot collide with pack-installation's "every ``*.yaml``/
    ``*.yml`` in ``pipelines/`` is a standalone pipeline" discovery glob (see
    the inline comment below). Distinct from ``variables:`` (REQ-PIPELINE-028,
    in-YAML run-immutable constants) and ``inputs:`` (REQ-PIPELINE-035,
    user-facing launcher parameters): this is operator configuration with
    file-provided defaults and its own ``${config.*}`` reference scope.

    Args:
        pipeline_path: Path to the pipeline YAML file.
        pipeline_id: Pipeline id (used in error messages).

    Returns:
        Mapping of setting id to its declared default value and inferred
        type. Empty when no sibling configuration file exists.

    Raises:
        PipelineStartupError: The file exists but is unreadable, is not
            valid JSON, is not a mapping, or declares a non-scalar value
            (Fail Fast at Startup).
    """
    # ``.config.json`` (not ``.config.yaml``): a pipeline's ``pipelines/``
    # directory is scanned by pack-installation and discovery code as
    # "every *.yaml/*.yml file here is a pipeline" (`_PIPELINE_SUFFIXES` in
    # `server/artalized_server/pack_pipelines.py`, and the equivalent glob in
    # `server/artalized_server/api.py`). `Path.suffix`/`Path.glob("*.yaml")`
    # only look at the LAST suffix, so a same-directory `<stem>.config.yaml`
    # sibling would be mistaken for its own standalone pipeline definition
    # and fail registration. JSON already has precedent as this codebase's
    # sidecar-metadata format (`contract.json`, `llm_model_mapping.json`),
    # and its extension cannot collide with the pipeline-YAML glob.
    config_path = pipeline_path.parent / f"{pipeline_path.stem}.config.json"
    if not config_path.exists():
        return {}
    try:
        with config_path.open(encoding="utf-8") as handle:
            raw = json.load(handle, object_pairs_hook=_reject_duplicate_json_keys)
    except OSError as exc:
        raise PipelineStartupError(
            f"Pipeline '{pipeline_id}' cannot start — configuration file "
            f"'{config_path}' exists but is unreadable: {exc}"
        ) from exc
    except json.JSONDecodeError as exc:
        raise PipelineStartupError(
            f"Pipeline '{pipeline_id}' cannot start — configuration file "
            f"'{config_path}' is not valid JSON: {exc}"
        ) from exc
    except ValueError as exc:
        # Raised by _reject_duplicate_json_keys on a duplicate top-level key
        # (REQ-PIPELINE-029 AC-002 precedent: pipeline YAML also rejects
        # duplicate keys rather than silently keeping the last one).
        raise PipelineStartupError(
            f"Pipeline '{pipeline_id}' cannot start — configuration file '{config_path}': {exc}"
        ) from exc

    if not isinstance(raw, dict):
        raise PipelineStartupError(
            f"Pipeline '{pipeline_id}' cannot start — configuration file "
            f"'{config_path}' must be a mapping of 'setting_id: default_value' "
            f"pairs; got {type(raw).__name__}"
        )

    declared: dict[str, ConfigSettingDeclaration] = {}
    for key, value in raw.items():
        if not isinstance(key, str) or not key.strip():
            raise PipelineStartupError(
                f"Pipeline '{pipeline_id}' cannot start — configuration file "
                f"'{config_path}' keys must be non-empty strings"
            )
        reserved = reserved_prefix_problems([key.strip()])
        if reserved:
            raise PipelineStartupError(
                f"Pipeline '{pipeline_id}' cannot start — configuration file "
                f"'{config_path}': {reserved[0]}"
            )
        if isinstance(value, bool):
            setting_type = ConfigValueType.BOOLEAN
        elif isinstance(value, (int, float)):
            setting_type = ConfigValueType.NUMBER
        elif isinstance(value, str) or is_scalar_list(value):
            # A list of scalars is a string setting whose text is the upstream rendering of the
            # list (REQ-PIPELINE-144), so a ``${...}`` site on it matches upstream byte for byte.
            setting_type = ConfigValueType.STRING
        else:
            raise PipelineStartupError(
                f"Pipeline '{pipeline_id}' cannot start — configuration file "
                f"'{config_path}' setting '{key}' must be a scalar value "
                f"(string, number, or boolean) or a list of scalars; got {type(value).__name__}"
            )
        text = list_text(value) if is_scalar_list(value) else str(value)
        declared[key.strip()] = ConfigSettingDeclaration(value=text, type=setting_type)
    return declared


#: Accepted spellings for a declared boolean config setting. Anything outside
#: these two sets is refused rather than coerced, so a gate is never switched
#: off by a typo that read as deliberate.
_BOOLEAN_TRUE_SPELLINGS: frozenset[str] = BOOLEAN_TRUE_SPELLINGS
_BOOLEAN_FALSE_SPELLINGS: frozenset[str] = BOOLEAN_FALSE_SPELLINGS


def _coerce_config_setting_value(
    value: str, value_type: ConfigValueType
) -> bool | int | float | str:
    """Coerce a declared config setting's stored string back to its scalar.

    ``ConfigSettingDeclaration.value`` (and a trigger-time override, once
    validated by :func:`validate_config_payload`) is carried as a string;
    the ``when`` evaluator needs the real JSON scalar so a boolean setting
    compares correctly against a ``true``/``false`` literal and a number
    setting against a numeric literal (REQ-PIPELINE-021's operand-type
    check would otherwise reject every declared-config comparison).
    """
    if value_type == ConfigValueType.BOOLEAN:
        normalised = value.strip().lower()
        if normalised in _BOOLEAN_TRUE_SPELLINGS:
            return True
        if normalised in _BOOLEAN_FALSE_SPELLINGS:
            return False
        # Anything else used to coerce silently to False, so `on`, `enabled`
        # or a plain typo switched a `when:` gate off while reading as
        # deliberate to whoever wrote it. A value that is not a boolean is a
        # configuration error.
        raise PipelineStartupError(
            f"config setting value {value!r} is declared boolean but is not a "
            f"recognised boolean spelling (accepted: "
            f"{', '.join(sorted(_BOOLEAN_TRUE_SPELLINGS | _BOOLEAN_FALSE_SPELLINGS))})"
        )
    if value_type == ConfigValueType.NUMBER:
        try:
            return int(value)
        except ValueError:
            return float(value)
    return value


def _merged_when_config(
    config: PipelineConfig,
    project_config: dict,
    runtime_config: dict[str, str] | None = None,
) -> dict:
    """Merge the pipeline's own declared config settings over the project's.

    Single Source of Truth per Concern: the ``when`` gate's ``config.<key>``
    lookup must resolve from exactly one merged mapping, built here once, so
    the startup validator and the run loop can never see a different answer
    for the same key. Precedence is one-directional and intentionally so — a
    pipeline-declared setting shadows a same-named ``.artalized/config.json``
    key, never the reverse: the pack declares what its own gates mean, and
    the project config is the older, workspace-wide fallback consulted only
    for a key the pipeline does not declare.

    Args:
        config: The pipeline's validated config, whose ``declared_config``
            (REQ-PIPELINE-055 AC-001) supplies both the shadowing keys and
            the type used to coerce each value back to a real scalar.
        project_config: The project's ``.artalized/config.json`` object
            (:func:`load_project_config`), consulted only for keys the
            pipeline does not declare.
        runtime_config: The resolved run-scoped configuration values —
            declared defaults already overlaid by any trigger-time override
            (REQ-PIPELINE-055 AC-002) — still string-typed and requiring the
            same coercion. ``None`` at startup validation time, before a run
            (and therefore any override) exists, in which case each declared
            setting's own default is used.

    Returns:
        A new mapping: ``project_config`` with every pipeline-declared
        setting overlaid, coerced to its real scalar type.
    """
    merged = dict(project_config)
    source = runtime_config
    if source is None:
        source = {key: decl.value for key, decl in config.declared_config.items()}
    for key, raw_value in source.items():
        declaration = config.declared_config.get(key)
        if declaration is None:
            # Not expected on the run-loop path: `run_pipeline` validates
            # `config_overrides` against `declared_config` before this point,
            # so every key here is declared. Fail safe rather than raise.
            merged[key] = raw_value
            continue
        merged[key] = _coerce_config_setting_value(raw_value, declaration.type)
    merged.update(engine_setting_values(config))
    return merged


def _run_scope_config(config: PipelineConfig) -> dict[str, str]:
    """The text every ``${config.<id>}`` reference of a run resolves from (REQ-PIPELINE-144).

    The run's resolved settings, plus every engine-provided setting, empty when it has no value:
    startup validation accepts ``${config.engine.assistant}`` in a pipeline whose nodes need no
    backend, where the run records no such setting, so the reference reads the empty string
    exactly as a ``when:`` gate does instead of failing mid-run.
    """
    scope = dict(engine_setting_values(config))
    scope.update({key: setting.value for key, setting in config.resolved_config.items()})
    return scope


def branch_keys_for_agent_router_node(
    config: PipelineConfig, agent_router_node_id: str
) -> list[str]:
    """Return the branch keys declared for an agent_router node.

    Branch keys are derived from consumers: any node whose ``input_map``
    contains ``${nodes.<agent_router_node_id>.<key>}`` contributes ``<key>``, and any
    merge node whose ``converge`` list references ``<agent_router_node_id>.<key>``
    contributes ``<key>`` — an agent_router branch may be consumed directly by a
    converge join with no intermediate node (the shipped git pipelines'
    approval ``auto`` branch). Returned in first-seen order to keep prompts
    deterministic.
    """
    seen: list[str] = []
    for node in config.nodes:
        for nid, key in _extract_node_refs(node.input_map):
            if nid == agent_router_node_id and key not in seen:
                seen.append(key)
        if node.merge_inputs:
            for mref in node.merge_inputs:
                if (
                    mref.upstream_node == agent_router_node_id
                    and mref.output_channel
                    and mref.output_channel not in seen
                ):
                    seen.append(mref.output_channel)
    return seen


def _build_adjacency(config: PipelineConfig) -> dict[str, list[str]]:
    """Return upstream -> list of downstream ids, for topological traversal.

    Edges are derived from ``${nodes.<id>.<key>}`` expressions in each
    node's ``input_map`` (all node types, including HITL — REQ-PIPELINE-037)
    and, for inline-prompt agent nodes, from references inside the ``prompt``
    field (REQ-PIPELINE-036 AC-003).
    """
    adj: dict[str, list[str]] = {n.id: [] for n in config.nodes}
    node_ids = set(adj)
    for node in config.nodes:
        for upstream_id, _ in _extract_node_refs(
            node.input_map, node.additional_context, node.prompt
        ):
            if upstream_id in node_ids and node.id not in adj[upstream_id]:
                adj[upstream_id].append(node.id)
        if node.merge_inputs:
            for mref in node.merge_inputs:
                if mref.is_upstream and mref.upstream_node in node_ids:
                    if node.id not in adj[mref.upstream_node]:
                        adj[mref.upstream_node].append(node.id)
    return adj


def _detect_cycle(config: PipelineConfig) -> list[str]:
    """Return node ids forming a cycle, or an empty list for a DAG."""
    adj = _build_adjacency(config)
    color = {n.id: 0 for n in config.nodes}  # 0=white, 1=gray, 2=black
    cycle_found: list[str] = []

    def dfs(node_id: str) -> bool:
        color[node_id] = 1
        for succ in adj[node_id]:
            if color[succ] == 1:
                cycle_found.extend([node_id, succ])
                return True
            if color[succ] == 0 and dfs(succ):
                return True
        color[node_id] = 2
        return False

    for n in color:
        if color[n] == 0 and dfs(n):
            break

    return cycle_found


def _compute_parallel_levels(config: PipelineConfig) -> list[list[str]]:
    """Group nodes by topological depth so independent nodes share a level."""
    adj = _build_adjacency(config)
    in_degree: dict[str, int] = {n.id: 0 for n in config.nodes}
    for node in config.nodes:
        unique_upstreams = {
            uid
            for uid, _ in _extract_node_refs(node.input_map, node.additional_context, node.prompt)
            if uid in in_degree
        }
        in_degree[node.id] += len(unique_upstreams)
        if node.merge_inputs:
            # See the matching comment in topological_order: count distinct
            # upstream producers, not raw converge entries, to stay
            # consistent with _build_adjacency's per-producer de-duplication.
            unique_merge_upstreams = {
                mref.upstream_node
                for mref in node.merge_inputs
                if mref.is_upstream and mref.upstream_node in in_degree
            }
            in_degree[node.id] += len(unique_merge_upstreams)

    current: list[str] = [n_id for n_id, deg in in_degree.items() if deg == 0]
    levels: list[list[str]] = []
    while current:
        levels.append(sorted(current))
        next_level: list[str] = []
        for n_id in current:
            for succ in adj[n_id]:
                in_degree[succ] -= 1
                if in_degree[succ] == 0:
                    next_level.append(succ)
        current = next_level
    return levels


def _check_pipeline_ref_cycles(
    workspace_root: Path,
    pipeline_name: str,
    visiting_paths: frozenset[Path],
    errors: list[str],
    node_id: str,
) -> None:
    """Recursively check for cycles in nested pipeline references.

    Loads ``pipeline_name`` from the search paths and walks its own pipeline
    nodes, building a set of resolved paths representing the current call
    chain.  A cycle is reported when the same resolved path appears twice.

    Args:
        workspace_root: Root of the target workspace.
        pipeline_name: Name of the nested pipeline to examine.
        visiting_paths: Resolved paths of all pipelines currently in the
            call chain (caller includes the parent pipeline's own path).
        errors: Mutable list to which error messages are appended.
        node_id: Node ID in the current pipeline (for error messages).
    """
    path = _resolve_pipeline_path(workspace_root, pipeline_name)
    if path is None:
        return  # resolution error already reported separately

    resolved = path.resolve()
    if resolved in visiting_paths:
        errors.append(
            f"node '{node_id}': nested pipeline cycle detected — "
            f"'{pipeline_name}' is already in the execution chain"
        )
        return

    try:
        nested_config = load_pipeline_config(path, workspace_root=workspace_root)
    except PipelineStartupError:
        return  # parsing errors are reported via standard validation

    new_visiting = visiting_paths | {resolved}
    for nested_node in nested_config.nodes:
        if nested_node.type == NodeType.PIPELINE and nested_node.pipeline_node_config:
            _check_pipeline_ref_cycles(
                workspace_root,
                nested_node.pipeline_node_config.name,
                new_visiting,
                errors,
                nested_node.id,
            )


# ---------------------------------------------------------------------------
# Validation helpers
# ---------------------------------------------------------------------------


def _upstream_node_ids(node: PipelineNode) -> set[str]:
    """Return all upstream node ids this node depends on via ``input_map``."""
    return {uid for uid, _ in _extract_node_refs(node.input_map)}


def _select_base_node_id(node: PipelineNode, node_by_id: Mapping[str, PipelineNode]) -> str | None:
    """Return the node id whose session a ``shared`` or ``fork`` node continues.

    The declared ``base_session`` wins when it names a node. ``predecessor`` and
    the omitted-field default resolve to the first upstream node, in input
    declaration order, that records a session -- never an unordered pick, which
    would change the resumed session from one process to the next, and never a
    script, which has no session and would silently start the node cold. A
    callee-side ``inputs.<name>`` reference (REQ-PIPELINE-079) is not a node id
    -- it yields ``None`` here so the runtime resolves it via
    :func:`_base_session_input_name` instead.
    """
    if _base_session_input_name(node.base_session) is not None:
        return None
    if node.base_session and node.base_session != "predecessor":
        return node.base_session
    for upstream_id in _ordered_upstream_node_ids(node):
        upstream = node_by_id.get(upstream_id)
        if upstream is not None and _records_session(upstream):
            return upstream_id
    return None


def _session_consumed_node_ids(
    config: PipelineConfig, node_by_id: Mapping[str, PipelineNode]
) -> set[str]:
    """Return ids of nodes whose session another node resumes or a review re-invokes."""
    consumed: set[str] = set()
    for node in config.nodes:
        resumes = node.context in (ContextMode.SHARED, ContextMode.FORK) and (
            node.type in AI_INVOKING_NODE_TYPES
        )
        if resumes or node.base_session:
            base_id = _select_base_node_id(node, node_by_id)
            if base_id is not None:
                consumed.add(base_id)
        if node.type == NodeType.REVIEW:
            consumed.update(_upstream_node_ids(node))
    return consumed


def classify_single_shot_agent_ids(
    config: PipelineConfig,
    node_by_id: Mapping[str, PipelineNode],
    workspace_root: Path,
) -> frozenset[str]:
    """Return the ids of agent nodes that provably make exactly one model call.

    REQ-PIPELINE-091: a request that writes to the prompt cache but is never
    read back costs more than plain input, so only a node with no tool loop,
    no output-schema re-prompt and no downstream resume qualifies. Derived
    solely from existing node fields and the session graph.
    """
    consumed = _session_consumed_node_ids(config, node_by_id)
    qualifying: set[str] = set()
    for node in config.nodes:
        if node.type != NodeType.AGENT or node.id in consumed:
            continue
        if (
            effective_tools(config, node) == ()
            and not node.interactive
            and node.context == ContextMode.FRESH
            and node.cache_ttl is None
            and (not node.input_map or node.interpolates_inputs)
            and not _certainly_needed_output_keys(node, workspace_root)
        ):
            qualifying.add(node.id)
    return frozenset(qualifying)


def _ordered_upstream_node_ids(node: PipelineNode) -> list[str]:
    """Return the node's ``input_map`` upstream ids, unique, in declaration order."""
    return list(dict.fromkeys(uid for uid, _ in _extract_node_refs(node.input_map)))


def _records_session(node: PipelineNode) -> bool:
    """Return True when this node type persists a session id that can be resumed.

    An ``agent`` node always records one. An ``agent_router`` node records one only
    when it carries a ``contract`` -- the marker that it executes on the
    real-AI-tool path (see :func:`_contract_nodes`). Every other node type
    (``script``, ``merge``, ``fan-out``, ``start``,
    HITL, ``watch``) records none.
    """
    if node.type == NodeType.AGENT:
        return True
    return node.type == NodeType.AGENT_ROUTER and bool(node.contract)


def _ancestor_node_ids(node_id: str, config: PipelineConfig) -> set[str]:
    """Return every node id transitively upstream of ``node_id`` (excluding itself).

    Traverses the reverse of :func:`_build_adjacency`, which already captures
    every edge kind (``input_map``, ``additional_context``, ``prompt``, and
    ``converge``/merge references) — the same edge set the cycle detector and
    fan-out region computation use. Callers must guard against a cyclic graph
    themselves (the traversal below assumes a DAG and does not detect cycles).
    """
    adj = _build_adjacency(config)
    reverse: dict[str, list[str]] = {n_id: [] for n_id in adj}
    for upstream_id, downstream_ids in adj.items():
        for downstream_id in downstream_ids:
            reverse.setdefault(downstream_id, []).append(upstream_id)

    ancestors: set[str] = set()
    stack = list(reverse.get(node_id, []))
    while stack:
        candidate = stack.pop()
        if candidate in ancestors:
            continue
        ancestors.add(candidate)
        stack.extend(reverse.get(candidate, []))
    return ancestors


def _validate_base_session(
    config: PipelineConfig,
    node_by_id: dict[str, PipelineNode],
    errors: list[str],
) -> None:
    """Refuse an invalid or concurrently-contended ``base_session`` declaration.

    Guarded against a cyclic graph the same way :func:`_compute_fan_out_regions`
    is guarded by :func:`_detect_cycle` in the caller — a cyclic graph makes
    ancestry meaningless and cycles are reported separately.
    """
    if _detect_cycle(config):
        return

    base_by_declarer: dict[str, str] = {}
    for node in config.nodes:
        base_id = node.base_session
        if not base_id or base_id == "predecessor":
            continue
        if _base_session_input_name(base_id) is not None:
            # Callee-side 'inputs.<name>' reference (REQ-PIPELINE-079) -- not a
            # node id; validated separately by _validate_session_input_references.
            continue

        base_node = node_by_id.get(base_id)
        if base_node is None:
            errors.append(
                f"node '{node.id}': base_session '{base_id}' does not name a node in this pipeline"
            )
            continue

        ancestors = _ancestor_node_ids(node.id, config)
        if base_id not in ancestors:
            errors.append(
                f"node '{node.id}': base_session '{base_id}' is not an upstream "
                f"ancestor of node '{node.id}'"
            )
            continue

        if not _records_session(base_node):
            errors.append(
                f"node '{node.id}': base_session '{base_id}' names node "
                f"'{base_id}', whose type ('{base_node.type.value}') records no "
                f"session to resume"
            )
            continue

        if node.context == ContextMode.FORK:
            continue
        base_by_declarer[node.id] = base_id

    # Concurrency refusal (AC-008): two declaring nodes naming the same base
    # conflict when neither is an ancestor of the other -- they can execute
    # concurrently and would race to resume one session.
    declarers_by_base: dict[str, list[str]] = {}
    for declarer_id, base_id in base_by_declarer.items():
        declarers_by_base.setdefault(base_id, []).append(declarer_id)

    for base_id, declarer_ids in declarers_by_base.items():
        if len(declarer_ids) < 2:
            continue
        conflicting: set[str] = set()
        for i, left in enumerate(declarer_ids):
            left_ancestors = _ancestor_node_ids(left, config)
            for right in declarer_ids[i + 1 :]:
                right_ancestors = _ancestor_node_ids(right, config)
                if left not in right_ancestors and right not in left_ancestors:
                    conflicting.add(left)
                    conflicting.add(right)
        if conflicting:
            names = ", ".join(f"'{n}'" for n in sorted(conflicting))
            errors.append(
                f"base_session '{base_id}' is named by concurrently-executable "
                f"nodes {names} — a shared base session may only be named by "
                f"nodes on one sequential path"
            )


def _validate_session_bases(
    config: PipelineConfig,
    node_by_id: dict[str, PipelineNode],
    errors: list[str],
) -> None:
    """Refuse a ``shared`` or ``fork`` node that has no session to continue.

    With no explicit ``base_session``, both modes continue the first upstream
    node that records a session (:func:`_select_base_node_id`). A node none of
    whose upstreams records one -- its upstreams are scripts, the start node or
    a fan-out -- would declare a continued session yet always start cold, so the
    declaration is refused rather than left to mean nothing. An explicit base's
    existence, ancestry and session are already reported by
    :func:`_validate_base_session`, and a callee-side ``inputs.<name>`` base by
    :func:`_validate_session_input_references`.
    """
    if _detect_cycle(config):
        return
    for node in config.nodes:
        if node.context not in (ContextMode.SHARED, ContextMode.FORK):
            continue
        if node.type not in AI_INVOKING_NODE_TYPES:
            continue
        if node.base_session and node.base_session != "predecessor":
            continue
        if _select_base_node_id(node, node_by_id) is not None:
            continue
        if node.context == ContextMode.FORK:
            errors.append(
                f"node '{node.id}': 'context: fork' has no base to fork -- no upstream "
                f"node records a session; declare 'base_session: <upstream node id>' "
                f"naming a node that does"
            )
        else:
            errors.append(
                f"node '{node.id}': 'context: shared' has no session to continue -- no "
                f"upstream node records one, so it would always start cold; declare "
                f"'context: fresh' or name one with 'base_session: <upstream node id>'"
            )


def _validate_session_input_references(
    config: PipelineConfig,
    node_by_id: dict[str, PipelineNode],
    errors: list[str],
) -> None:
    """Refuse malformed callee-side ``session`` input wiring within one pipeline
    (REQ-PIPELINE-079 Design Decisions 3-4).

    This runs for every pipeline validated via :func:`validate_pipeline_startup` —
    both when a pipeline is the top-level target and, via
    :func:`_validate_subpipeline_base_session`, when it is invoked as a nested
    pipeline — so a malformed callee-side reference is refused even before the
    caller is known:

    - A ``base_session: inputs.<name>`` value that does not name a declared
      ``type: session`` input.
    - A declared ``type: session`` input that no node consumes via
      ``base_session: inputs.<name>``.
    - One-level bound (Design Decision 4): a pipeline that declares a
      ``type: session`` input may not itself contain a ``pipeline`` node
      carrying ``base_session``.
    """
    session_inputs = {
        input_id
        for input_id, input_cfg in config.inputs.items()
        if input_cfg.type == PipelineInputType.SESSION
    }

    consumed: set[str] = set()
    for node in config.nodes:
        input_name = _base_session_input_name(node.base_session)
        if input_name is None:
            continue
        if input_name not in session_inputs:
            errors.append(
                f"node '{node.id}': base_session 'inputs.{input_name}' does not "
                f"name a declared 'type: session' pipeline input"
            )
            continue
        consumed.add(input_name)

    for input_id in sorted(session_inputs - consumed):
        errors.append(
            f"'inputs.{input_id}': declared as 'type: session' but no node names "
            f"'base_session: inputs.{input_id}'"
        )

    if not session_inputs:
        return
    for node in config.nodes:
        if node.type == NodeType.PIPELINE and node.base_session:
            errors.append(
                f"node '{node.id}': this pipeline declares 'type: session' "
                f"input(s) {sorted(session_inputs)} and may not itself contain a "
                f"'pipeline' node carrying 'base_session' — a handed-down "
                f"session may only cross one nesting boundary"
            )


def _validate_subpipeline_base_session(
    config: PipelineConfig,
    node_by_id: dict[str, PipelineNode],
    nested_configs: dict[str, PipelineConfig],
    errors: list[str],
) -> None:
    """Refuse a mismatched cross-boundary ``base_session``/``session`` input pairing
    (REQ-PIPELINE-079 AC-003).

    Runs at the caller's startup, where both sides of the boundary are already
    parsed (``nested_configs`` comes from :func:`_load_invoked_subpipelines`), so
    the pairing is checked without deferring to the callee's own startup:

    - The caller node declares ``base_session`` but the callee declares no
      ``type: session`` input to receive it.
    - The callee declares a ``type: session`` input but the caller omits
      ``base_session`` — the input is required and has no other source.

    Also re-runs :func:`_validate_session_input_references` against each
    invoked callee so a malformed callee-side reference is caught here even
    when the callee is never separately validated as a top-level pipeline.
    """
    for node in config.nodes:
        if node.type != NodeType.PIPELINE:
            continue
        nested = nested_configs.get(node.id)
        if nested is None:
            continue  # resolution error already reported by the caller above

        nested_node_by_id = {n.id: n for n in nested.nodes}
        nested_errors: list[str] = []
        _validate_session_input_references(nested, nested_node_by_id, nested_errors)
        pipeline_name = node.pipeline_node_config.name if node.pipeline_node_config else node.id
        for message in nested_errors:
            errors.append(f"node '{node.id}': nested pipeline '{pipeline_name}': {message}")

        session_inputs = sorted(
            input_id
            for input_id, input_cfg in nested.inputs.items()
            if input_cfg.type == PipelineInputType.SESSION
        )
        if node.base_session and not session_inputs:
            errors.append(
                f"node '{node.id}': declares 'base_session' but nested pipeline "
                f"'{pipeline_name}' declares no 'type: session' input to receive it"
            )
        elif not node.base_session:
            for input_id in session_inputs:
                errors.append(
                    f"node '{node.id}': nested pipeline '{pipeline_name}' declares "
                    f"'type: session' input 'inputs.{input_id}', which requires "
                    f"node '{node.id}' to declare 'base_session'"
                )


def _has_input(node: PipelineNode) -> bool:
    """Return True when the node has at least one declared upstream dependency."""
    return bool(_upstream_node_ids(node))


def _pipeline_requires_binding(config: PipelineConfig) -> bool:
    """Return True when the pipeline has a node that needs a resolved binding.

    Pipelines with no agent/agent_router nodes at all
    (script/hitl-only) have no runnable AI-tool invocation and do not need a
    binding for ``ai_tool`` -- UNLESS an enabled Agent Watchdog is declared
    (REQ-PIPELINE-060): the watchdog's synthetic recovery node is an
    ``agent`` node built only at runtime, on a node failure, so it never
    appears in ``config.nodes`` for this static scan to see. Without this, a
    script-only pipeline with a watchdog would leave ``config.ai_tool`` at
    its unresolved default and the recovery invocation would try to launch a
    real AI tool CLI instead of the bound (possibly mock/scripted) one.
    """
    return any(node.type in (NodeType.AGENT, NodeType.AGENT_ROUTER) for node in config.nodes) or (
        config.watchdog is not None and config.watchdog.enabled
    )


def _has_ai_tool_node(config: PipelineConfig) -> bool:
    """Return True when a node declared in the pipeline launches an AI tool."""
    return any(node.type in (NodeType.AGENT, NodeType.AGENT_ROUTER) for node in config.nodes)


def _contract_nodes(config: PipelineConfig) -> list[PipelineNode]:
    """Return every node that carries a contract through binding resolution.

    Agent/agent_router-only: no other node type carries a contract.
    """
    return [
        node
        for node in config.nodes
        if node.type in (NodeType.AGENT, NodeType.AGENT_ROUTER) and node.contract
    ]


def _unbound_contract_error(
    config: PipelineConfig,
    node: PipelineNode,
    binding: Binding | None,
) -> str:
    """Describe why an unbound contract cannot resolve outside any pack.

    Two distinct authoring mistakes reach this point and each deserves its own
    message. A pipeline that ships an explicit binding already made the choice
    the generic advice would ask for; its real defect is that the binding omits
    one contract, so the message names the binding file to edit.
    """
    if binding is not None:
        return (
            f"node '{node.id}': contract '{node.contract}' is not mapped in "
            f"binding '{binding.pipeline}.{binding.profile}.binding.yaml', and "
            f"pipeline '{config.id}' lives outside any pack, so there is no "
            f"pack to resolve it into — add a resolve entry for it"
        )
    return (
        f"node '{node.id}': contract '{node.contract}' has no binding "
        f"entry and pipeline '{config.id}' lives outside any pack, so "
        f"there is no pack to resolve it into — a pipeline outside a "
        f"pack requires an explicit binding"
    )


def _resolve_contract_references(
    config: PipelineConfig,
    pack: str | None,
    binding: Binding | None,
    errors: list[str],
) -> dict[str, str]:
    """Resolve every declared contract to a ``<pack>:<workflow>`` reference.

    An explicit ``binding.resolve`` entry -- keyed by the contract exactly as
    the node declares it, bare or pack-qualified (REQ-PLATFORM-046 AC-002) --
    always wins. A contract with no entry — because the pipeline ships no
    binding profile at all, or because the loaded profile omits it — resolves
    implicitly to ``<the contract's own pack>:<contract name>``, and each such
    resolution is reported so an author never has to guess which path applied.

    A node's ``contract`` field is itself normalized to its fully
    pack-qualified ``<pack>:<name>`` form here, the moment its owning pack is
    known — mirroring how ``node.skill`` is already resolved. Every later
    reader of ``node.contract`` (contract-file loading, output/input schema
    resolution, both at startup and at run time) therefore only ever sees an
    unambiguous address and needs no separate pack argument threaded to it. A
    node whose ``contract`` already names a pack (AC-002) resolves against
    *that* pack, independent of the pipeline's own -- a node may reference a
    contract another pack ships.

    A contract that resolves into no pack at all -- neither pack-qualified
    itself nor backed by the pipeline's own pack -- has no identity to resolve
    into, so it is refused rather than resolved into an invented namespace,
    unless an explicit ``binding.resolve`` entry already answered it.

    Args:
        config: The pipeline whose nodes receive ``skill``/``contract``
            references.
        pack: Bare pack directory name owning the pipeline, or ``None`` when
            the pipeline lives outside any pack.
        binding: The loaded binding, or ``None`` when the pipeline ships no
            binding profile.
        errors: Collected startup validation errors.

    Returns:
        Mapping of the contract exactly as declared (the raw ``resolve:`` key
        shape) to its resolved ``<pack>:<workflow>`` reference.
    """
    resolved: dict[str, str] = {}
    for node in _contract_nodes(config):
        declared_contract = node.contract
        explicit = binding.resolve.get(declared_contract) if binding else None
        split = split_pack_address(declared_contract)
        if split is not None:
            contract_pack, relative_parts = split
            contract_bare = "/".join(relative_parts)
        else:
            contract_pack, contract_bare = pack, declared_contract

        reference = resolve_contract_reference(declared_contract, pack, binding)
        if reference is None:
            errors.append(_unbound_contract_error(config, node, binding))
            continue
        node.skill = reference
        resolved[declared_contract] = reference
        if not explicit:
            print(
                f"binding: node '{node.id}' contract '{declared_contract}' has "
                f"no binding entry; resolved implicitly to '{reference}'",
                file=sys.stderr,
            )

        if contract_pack is not None:
            node.contract = f"{contract_pack}:{contract_bare}"
            node.pack = contract_pack
    return resolved


def _resolve_binding_for_pipeline(
    config: PipelineConfig,
    workspace_root: Path,
    profile: str,
    errors: list[str],
    pipeline_path: Path | None = None,
) -> dict[str, str] | None:
    """Resolve the pipeline's contracts and populate resolved fields on ``config``.

    For each agent/agent_router node, resolves ``node.contract`` into a
    ``<pack>:<agent>`` reference and stores it on ``node.skill`` so the runner
    can use it without re-resolving. Sets ``config.ai_tool`` from the active
    binding, or from the owning pack's manifest when the pipeline ships no
    binding profile, or when the binding it ships omits ``ai_tool``
    (REQ-PIPELINE-069 AC-001): the moment a binding exists only to carry a
    runtime value such as ``streaming``, it is not forced to also restate the
    identity ``ai_tool`` its owning pack already declares.

    A pipeline that ships no binding profile at all resolves every contract
    implicitly. A pipeline that ships at least one profile but not the
    requested one is refused, so the two cases stay distinguishable. A
    pipeline outside any pack has no manifest to inherit ``ai_tool`` from, so
    a binding there that omits it is refused by name (AC-004) rather than
    left to fail some other way.

    Args:
        config: Parsed pipeline configuration; mutated in place.
        workspace_root: Root of the target workspace.
        profile: Active binding profile.
        errors: Collected startup validation errors.
        pipeline_path: Path the pipeline YAML was loaded from, used to derive
            the owning pack. ``None`` reads as "outside any pack".

    Returns:
        Mapping of contract name to resolved reference, or ``None`` when the
        pipeline needs no binding at all.
    """
    if not _pipeline_requires_binding(config):
        return None
    pack = (
        pack_of_pipeline_path(workspace_root, pipeline_path) if pipeline_path is not None else None
    )
    config.pack = pack
    available_profiles = list_binding_profiles(workspace_root, config.id, pack)
    binding: Binding | None = None
    if available_profiles:
        if profile not in available_profiles:
            errors.append(
                f"Pipeline '{config.id}' does not ship binding profile "
                f"'{profile}'; it ships {available_profiles}. A pipeline that "
                f"ships no profile at all resolves its contracts implicitly, "
                f"but one that ships profiles must ship the requested one"
            )
            return None
        try:
            binding = load_binding(workspace_root, config.id, profile, pack)
        except BindingValidationError as exc:
            errors.append(str(exc))
            return None

    errors_before = len(errors)
    resolved = _resolve_contract_references(config, pack, binding, errors)

    if binding is not None:
        # `resolved` is keyed by each contract exactly as the node declared it
        # (pre-normalization) -- the same shape a `resolve:` key is authored
        # in, and the only form this comparison can match against. Reading
        # `node.contract` here instead would compare the *normalized*,
        # always pack-qualified form and spuriously warn on every binding
        # that pairs a bare `contract:` with a bare `resolve:` key.
        extra = sorted(set(binding.resolve.keys()) - set(resolved.keys()))
        if extra:
            print(
                f"warning: binding '{config.id}.{profile}.binding.yaml' declares "
                f"resolve entries not used by any pipeline node: {extra}",
                file=sys.stderr,
            )
        config.streaming = binding.streaming
        config.thinking_budget_tokens = binding.thinking_budget_tokens

    if binding is not None and binding.ai_tool:
        config.ai_tool = binding.ai_tool
        ai_tool_layer = "binding file"
        _validate_ai_tool_backend(config, ai_tool_layer, errors)
    else:
        # Either no binding file at all, or one that omits 'ai_tool': the
        # pack manifest is the only remaining layer to inherit it from.
        if pack is None:
            if binding is not None:
                errors.append(
                    f"Pipeline '{config.id}' binding "
                    f"'{config.id}.{profile}.binding.yaml' omits 'ai_tool', "
                    f"and pipeline '{config.id}' lives outside any pack, so "
                    f"there is no pack manifest to inherit it from -- declare "
                    f"'binding.ai_tool' explicitly"
                )
            # Contract nodes are refused by the unbound-contract check in
            # `_resolve_contract_references` (REQ-PIPELINE-067 AC-005); a
            # contract-less node bypasses it, so refuse here when nothing
            # resolved an ai_tool and no error explains why.
            if (
                binding is None
                and not config.ai_tool
                and len(errors) == errors_before
                and _has_ai_tool_node(config)
            ):
                errors.append(missing_binding_message(config.id, profile, None))
            return resolved
        prefix = (
            f"pipeline '{config.id}' binding omits 'ai_tool', so its "
            f"executable comes from pack '{pack}', but "
            if binding is not None
            else f"pipeline '{config.id}' ships no binding profile, so its "
            f"executable comes from pack '{pack}', but "
        )
        try:
            manifest_ai_tool = pack_manifest_ai_tool(workspace_root, pack)
        except BindingValidationError as exc:
            errors.append(f"{prefix}{exc}")
            return resolved
        if manifest_ai_tool is None:
            pack_root = resolve_pack_root(workspace_root, pack) or authored_pack_root(
                workspace_root, pack
            )
            errors.append(
                f"{prefix}{pack_root / 'manifest.json'} is absent or "
                f"declares no non-empty 'ai_tool'"
            )
            return resolved
        config.ai_tool = manifest_ai_tool
        ai_tool_layer = "pack manifest"
        _validate_ai_tool_backend(config, ai_tool_layer, errors)

    _report_binding_resolution_layers(config, binding, ai_tool_layer)
    return resolved


def _validate_ai_tool_backend(
    config: PipelineConfig, ai_tool_layer: str, errors: list[str]
) -> None:
    """Refuse a resolved ``ai_tool`` that names no registered assistant backend."""
    try:
        get_backend(config.ai_tool)
    except UnknownAssistantBackendError:
        errors.append(
            f"pipeline '{config.id}': ai_tool '{config.ai_tool}' (from {ai_tool_layer}) "
            f"names no registered assistant backend; registered backends: "
            f"{', '.join(registered_backend_names())}"
        )


def _report_binding_resolution_layers(
    config: PipelineConfig, binding: Binding | None, ai_tool_layer: str
) -> None:
    """Report the run's effective ai_tool/streaming/thinking_budget_tokens and
    the layer each came from (REQ-PIPELINE-069 AC-003).

    Printed once binding resolution has produced trustworthy values for a
    pipeline that will actually start -- the caller returns before this point
    on any resolution error.
    """
    streaming_layer = (
        "binding file" if binding is not None and binding.streaming_declared else "built-in default"
    )
    thinking_layer = (
        "binding file"
        if binding is not None and binding.thinking_budget_declared
        else "built-in default"
    )
    print(
        f"binding: pipeline '{config.id}' profile '{config.binding_profile}' "
        f"resolved ai_tool='{config.ai_tool}' (from {ai_tool_layer}), "
        f"streaming={config.streaming} (from {streaming_layer}), "
        f"thinking_budget_tokens={config.thinking_budget_tokens} "
        f"(from {thinking_layer})",
        file=sys.stderr,
    )


def _validate_binding_agents(
    ai_tool: str,
    config: PipelineConfig,
    workspace_root: Path,
    errors: list[str],
) -> None:
    """Check every resolved workflow exists for the configured ``ai_tool``.

    For the mock agent (``artalized-mock-agent``), every resolved value is
    expected to be ``mock:<name>`` and the corresponding
    ``mock-workflows/<name>.yaml`` file must exist. Iterates contract nodes
    directly (rather than the ``resolved`` name-to-reference mapping) so each
    lookup resolves a bare mock-workflow name against *that node's own*
    resolved pack (``node.pack``) -- the contract's own pack when the
    contract is itself pack-qualified, which need not be the pipeline's own
    pack (REQ-PLATFORM-046). For other tools (e.g. ``claude``), the real
    workflow directory existence check happens in
    :func:`_validate_node_agent_dir`.

    Implicitly resolved contracts are checked alongside explicit ones: an
    implicit reference never carries the ``mock:`` pack, so a mock profile
    that omits a contract is refused here rather than failing mid-run.
    """
    resolve_backend_for_execution(ai_tool).validate_binding(config, workspace_root, errors)


class ProjectConfigError(PipelineStartupError):
    """Raised when ``.artalized/config.json`` is present but not a JSON object."""


def load_project_config(workspace_root: Path) -> dict:
    """Load the project's ``.artalized/config.json`` as a flat scalar map (REQ-PIPELINE-021).

    Returns an empty dict when the file is absent -- a ``when`` gate that
    references a key then fails the existence check in
    :func:`validate_when_expression` (AC-002). The ``models`` section is not
    part of this file (model aliases live in ``llm_model_mapping.json``); the
    ``when`` evaluator reads only top-level keys.

    Raises :class:`ProjectConfigError` when the file exists but is not valid
    JSON or does not decode to a JSON object.
    """
    config_path = config_root(workspace_root).joinpath(*_PROJECT_CONFIG_RELPATH)
    if not config_path.is_file():
        return {}
    try:
        loaded = json.loads(config_path.read_text())
    except (OSError, json.JSONDecodeError) as exc:
        raise ProjectConfigError(
            f"Pipeline cannot start — .artalized/config.json is not readable as JSON: {exc}"
        ) from exc
    if not isinstance(loaded, dict):
        raise ProjectConfigError(
            "Pipeline cannot start — .artalized/config.json must decode to a "
            "JSON object of top-level keys"
        )
    return loaded


def _when_literal_problems(
    node: PipelineNode, config: PipelineConfig, expression: WhenExpression, site: str
) -> list[str]:
    """Each ``config`` clause literal of *expression* that is not among its setting's allowed values (REQ-PIPELINE-141).

    A comparison of a workspace-sourced setting against a literal its pack's ``values`` do
    not list is a typo that would otherwise route silently to the other arm. The message
    names the node, the site (``when``, an edge ``when`` or ``retry.when``) and the literal.
    """
    sources = config.config_sources
    problems: list[str] = []
    for clause in expression.config_clauses:
        engine_allowed = engine_allowed_values(clause.key, registered_backend_names())
        if engine_allowed is not None:
            if (
                clause.operator in ("==", "!=")
                and scalar_text(clause.literal) not in engine_allowed
            ):
                problems.append(
                    f"node '{node.id}': {site} literal {scalar_text(clause.literal)!r} is not "
                    f"among the registered values {list(engine_allowed)} of engine setting "
                    f"'{clause.key}' (field=when)"
                )
            continue
        entry = sources.setting(clause.key) if sources is not None else None
        declaration = config.declared_config.get(clause.key)
        allowed = (
            allowed_value_texts(entry, declaration.type)
            if entry is not None and declaration is not None
            else None
        )
        literal_text = (
            canonical_value_text(clause.literal, declaration.type)
            if declaration is not None and clause.operator in ("==", "!=")
            else None
        )
        if allowed is not None and literal_text is not None and literal_text not in allowed:
            problems.append(
                f"node '{node.id}': {site} literal {scalar_text(clause.literal)!r} is not among "
                f"the allowed values {list(entry.values)} of config setting '{clause.key}' "
                f"(field=when)"
            )
    return problems


def _node_literal_problems(node: PipelineNode, config: PipelineConfig) -> list[str]:
    """Every ``when:`` literal of *node*'s gate, edge conditions and ``retry.when`` outside its allowed values."""
    problems: list[str] = []
    if node.when is not None:
        problems.extend(_when_literal_problems(node, config, node.when, "'when'"))
    for param, condition in node.input_conditions.items():
        problems.extend(
            _when_literal_problems(node, config, condition, f"param '{param}' edge when")
        )
    if node.retry is not None:
        problems.extend(_when_literal_problems(node, config, node.retry.when, "'retry.when'"))
    return problems


def _validate_when_expressions(
    config: PipelineConfig,
    project_config: dict,
    errors: list[str],
    runtime_config: dict[str, str] | None = None,
) -> None:
    """Validate every node's ``when`` gate against the config scope (AC-002).

    The gate resolves against the merged mapping built by
    :func:`_merged_when_config`: the pipeline's own declared config settings
    (REQ-PIPELINE-055 AC-001) shadow the project's ``.artalized/config.json``.
    Each referenced ``config.<key>`` must exist in that merged mapping and,
    for a comparison, the stored value's type must match the literal's
    scalar type. Failures append the standard envelope:
    ``node '<id>': <reason> (field=when)``.
    """
    merged_config = _merged_when_config(config, project_config, runtime_config)
    for node in config.nodes:
        if node.when is not None:
            reason = validate_when_expression(node.when, merged_config)
            if reason is not None:
                errors.append(f"node '{node.id}': {reason} (field=when)")
            else:
                errors.extend(_when_literal_problems(node, config, node.when, "'when'"))
        # An edge ``when`` or ``retry.when`` may mix ``config`` clauses into its
        # conjunction (REQ-PIPELINE-142); they resolve in this same scope.
        for param, condition in node.input_conditions.items():
            reason = validate_when_expression(condition, merged_config)
            if reason is not None:
                errors.append(f"node '{node.id}': param '{param}' edge condition {reason}")
            else:
                errors.extend(
                    _when_literal_problems(node, config, condition, f"param '{param}' edge when")
                )
        if node.retry is not None:
            reason = validate_when_expression(node.retry.when, merged_config)
            if reason is not None:
                errors.append(f"node '{node.id}': 'retry.when' {reason}")
            else:
                errors.extend(_when_literal_problems(node, config, node.retry.when, "'retry.when'"))


def _validate_prompt_regions(
    config: PipelineConfig,
    workspace_root: Path,
    skipped_node_ids: set[str],
    errors: list[str],
) -> None:
    """Refuse an AI-invoking node's instruction text whose config regions or sites are unusable (REQ-PIPELINE-143).

    Checked against the settings the pipeline's own ``<stem>.config.json`` declares and,
    for a workspace-sourced setting, the allowed ``values`` its pack lists, so a typo
    never becomes a silently dropped region. The inline ``prompt:`` and ``additional_context``
    are checked for their regions only: their ``${config.<id>}`` sites are already validated
    with every other expression. An agent's bundle ``context.md`` is checked for both. A bundle
    that cannot be read, or a node a falsy gate skips, is left to the validators that own those
    causes. A script node's ``reference:`` text is checked like a bundle's, for both. An
    unbalanced fence is upstream's non-fatal warning, written to stderr.
    """
    sources = config.config_sources

    def allowed_values(setting_id: str) -> tuple[str, ...] | None:
        engine_allowed = engine_allowed_values(setting_id, registered_backend_names())
        if engine_allowed is not None:
            return engine_allowed
        entry = sources.setting(setting_id) if sources is not None else None
        return entry.values if entry is not None else None

    for node in config.nodes:
        errors.extend(_node_reference_region_problems(node, config, workspace_root, allowed_values))
        if node.type not in AI_INVOKING_NODE_TYPES:
            continue
        texts: list[tuple[str, str | None, bool]] = [
            (SOURCE_PROMPT, node.prompt, False),
            (SOURCE_ADDITIONAL_CONTEXT, node.additional_context, False),
        ]
        if node.type == NodeType.AGENT and node.skill and node.id not in skipped_node_ids:
            try:
                texts.append(
                    (SOURCE_BUNDLE, read_node_bundle_text(workspace_root, node.skill), True)
                )
            except (ContractValidationError, OSError):
                pass
        for source, text, check_sites in texts:
            errors.extend(
                validate_text(
                    text,
                    node_id=node.id,
                    source=source,
                    declared=settings_in_scope(config),
                    allowed_values=allowed_values,
                    check_sites=check_sites,
                )
            )
            fence_warning = unbalanced_fence_warning(text) if text and "<!--" in text else None
            if fence_warning is not None:
                print(f"warning: node '{node.id}': {source}: {fence_warning}", file=sys.stderr)


def _node_reference_region_problems(
    node: PipelineNode,
    config: PipelineConfig,
    workspace_root: Path,
    allowed_values: Callable[[str], tuple[str, ...] | None],
) -> list[str]:
    """Every startup problem of a script node's ``reference:`` text, resolved like instruction text (REQ-PIPELINE-143).

    The same checks as an agent's bundle ``context.md``: regions and ``${config.<id>}`` sites
    against the settings the pipeline declares. A reference that cannot be read is left to
    :func:`_validate_script_reference`, which owns that cause.
    """
    if node.reference is None:
        return []
    _, markup = read_node_reference_markup(workspace_root, node)
    problems = validate_text(
        markup,
        node_id=node.id,
        source=SOURCE_REFERENCE,
        declared=settings_in_scope(config),
        allowed_values=allowed_values,
    )
    fence_warning = unbalanced_fence_warning(markup) if markup and "<!--" in markup else None
    if fence_warning is not None:
        print(f"warning: node '{node.id}': {SOURCE_REFERENCE}: {fence_warning}", file=sys.stderr)
    return problems


@dataclass(frozen=True)
class _InstructionTexts:
    """An AI-invoking node's instruction texts after their config regions and sites resolve."""

    prompt: str | None
    additional_context: str | None


def _resolve_instruction_texts(
    node: PipelineNode,
    config: PipelineConfig,
    workspace_root: Path,
    identity_store: "IdentityStore | None",
    node_run_id: str | None,
    *,
    expand_prompt: Callable[[str], str] | None,
    expand_context: Callable[[str], str] | None,
) -> _InstructionTexts:
    """Resolve the node's ``prompt`` and ``additional_context``, expanding their other ``${...}`` scopes, and record it.

    Run when an AI-invoking node starts, from the run's resolved settings (REQ-PIPELINE-143).
    A text carrying a region or a config site resolves once, here, and its other scopes expand
    in the same pass with the config values and fenced blocks held back, so nothing is
    substituted twice. A text with neither passes through ``expand_*`` exactly as it always did.
    The agent's bundle ``context.md`` resolves the same way when the backend reads it; the
    record covers all three texts, so the node run explains what the agent was given. A node
    whose texts carry no region and no site writes no record.

    Raises:
        PromptRegionError: malformed markup; startup validation refuses it first, so this is a
            guard the caller turns into a failed node.
    """
    results: dict[str, ResolvedText | None] = {}
    for source, text, expand in (
        (SOURCE_PROMPT, node.prompt, expand_prompt),
        (SOURCE_ADDITIONAL_CONTEXT, node.additional_context, expand_context),
    ):
        resolved = resolve_instruction_text(text, config, source, expand)
        if resolved is not None and not resolved.applied and expand is not None and text:
            resolved = ResolvedText(expand(text) if _extract_expressions(text) else text)
        results[source] = resolved
    bundle_result = None
    if node.type == NodeType.AGENT and node.skill:
        try:
            bundle_result = resolve_node_bundle_text(workspace_root, node, config)
        except (ContractValidationError, OSError):
            # An unreadable bundle is diagnosed at startup and again when the backend reads it.
            bundle_result = None
    record = combine_records(*results.values(), bundle_result)
    if record is not None and identity_store is not None and node_run_id is not None:
        identity_store.record_node_run_prompt_resolution(node_run_id, record)
    prompt = results[SOURCE_PROMPT]
    context = results[SOURCE_ADDITIONAL_CONTEXT]
    return _InstructionTexts(
        prompt.text if prompt is not None else node.prompt,
        context.text if context is not None else node.additional_context,
    )


def _bind_config_clauses(config: PipelineConfig, merged_config: dict) -> PipelineConfig:
    """Return ``config`` with every edge ``when`` and ``retry.when`` ``config`` clause decided, and every setting-driven retry budget bound.

    A config clause is constant for a run (REQ-PIPELINE-142), so it is decided
    once against ``merged_config`` (see :func:`bind_config_clauses`). Returns
    ``config`` itself when no node carries such a clause, so a pipeline that
    does not use the feature runs on the very objects it always did. Expects
    the clauses to have passed :func:`_validate_when_expressions`.
    """
    bound_nodes: list[PipelineNode] = []
    changed = False
    for node in config.nodes:
        conditions = {
            param: bind_config_clauses(condition, merged_config)
            for param, condition in node.input_conditions.items()
        }
        retry = node.retry
        if retry is not None:
            retry = replace(retry, when=bind_config_clauses(retry.when, merged_config))
            if retry.budget is not None:
                # REQ-PIPELINE-145: the budget is the run's value of its setting plus the offset.
                retry = replace(
                    retry,
                    max_attempts=resolve_budget(
                        retry.budget, config.declared_config, run_budget_values(config)
                    ),
                )
        if retry is not node.retry or any(
            bound is not node.input_conditions[param] for param, bound in conditions.items()
        ):
            node = replace(node, input_conditions=conditions, retry=retry)
            changed = True
        bound_nodes.append(node)
    return replace(config, nodes=bound_nodes) if changed else config


def _when_gate_skip_sets(
    config: PipelineConfig,
    project_config: dict,
    runtime_config: dict[str, str] | None = None,
) -> tuple[set[str], set[str]]:
    """Split falsy-gated nodes into a pruning set and a continue set (REQ-PIPELINE-086).

    Each ``when`` gate is evaluated exactly once (AC-003), against the merged
    mapping built by :func:`_merged_when_config` — the pipeline's own resolved
    config values (declared defaults overlaid by any trigger-time override)
    shadowing the project's ``.artalized/config.json``. The expressions must
    already have passed :func:`_validate_when_expressions`.

    A node whose gate is falsy and whose ``when_false`` is absent or
    ``"prune"`` is skipped along with every transitive downstream descendant
    in the DAG (today's behaviour; edges are not re-routed) -- these ids seed
    and populate the returned *pruned* set. A node whose gate is falsy and
    which declares ``when_false: continue`` seeds no cascade of its own: it
    is skipped by itself only, so its consumers keep running -- these ids
    make up the returned *continue* set, unless some OTHER falsy prune-gated
    ancestor already swept it into the pruned set, in which case it stays
    there instead (a node cannot be both). The two returned sets are always
    disjoint.
    """
    merged_config = _merged_when_config(config, project_config, runtime_config)
    prune_seeds: list[str] = []
    continue_seeds: list[str] = []
    for node in config.nodes:
        if node.when is None or evaluate_when_expression(node.when, merged_config):
            continue
        if node.when_false == "continue":
            continue_seeds.append(node.id)
        else:
            prune_seeds.append(node.id)
    pruned: set[str] = set()
    if prune_seeds:
        adjacency = _build_adjacency(config)
        frontier: deque[str] = deque(prune_seeds)
        while frontier:
            current = frontier.popleft()
            if current in pruned:
                continue
            pruned.add(current)
            frontier.extend(adjacency.get(current, ()))
    continue_ids = {node_id for node_id in continue_seeds if node_id not in pruned}
    return pruned, continue_ids


def _when_skipped_node_ids(
    config: PipelineConfig,
    project_config: dict,
    runtime_config: dict[str, str] | None = None,
) -> set[str]:
    """Return every node id skipped by a falsy ``when`` gate, prune or continue.

    The union of :func:`_when_gate_skip_sets`'s two sets -- callers that only
    need "is this node ever dispatched" (e.g. the startup exemption of a
    dispatch precondition) don't care which of the two skip semantics
    applies, since neither dispatches the node itself. Callers that must tell
    the pruning cascade apart from the continue nodes (the run-time dispatch
    loop) call :func:`_when_gate_skip_sets` directly instead.
    """
    pruned, continue_ids = _when_gate_skip_sets(config, project_config, runtime_config)
    return pruned | continue_ids


def _startup_gate_skipped_node_ids(
    config: PipelineConfig,
    workspace_root: Path,
    runtime_config: dict[str, str] | None = None,
) -> set[str]:
    """Return the nodes a falsy ``when`` gate prunes, as seen at startup.

    A node a falsy gate prunes is never dispatched, so a per-node startup
    check that asserts a *dispatch* precondition must not refuse the whole
    pipeline on its behalf. This helper isolates that skip set for
    :func:`validate_pipeline_startup`.

    Gates are evaluated against the run's resolved values (``runtime_config``,
    REQ-PIPELINE-141) overlaid on the project's ``.artalized/config.json``, so a
    node the run's configuration prunes is exempt and one it keeps is validated.
    Startup validation outside a run (registration, a stub run) supplies none, and
    the declared defaults stand in for it. A gate whose expression is itself invalid is
    reported separately by :func:`_validate_when_expressions`; here it
    yields an empty skip set so that every node stays validated and no
    refusal is silently suppressed by a malformed gate.
    """
    gated = any(node.when is not None for node in config.nodes)
    dispatch_checked = any(node.type == NodeType.AGENT and node.skill for node in config.nodes)
    if not (gated and dispatch_checked):
        # Nothing to exempt. Returning early also keeps REQ-PIPELINE-021
        # AC-003's "each gate is evaluated exactly once per run" intact for
        # every pipeline that has no agent node to exempt.
        return set()
    project_config = load_project_config(workspace_root)
    gate_errors: list[str] = []
    _validate_when_expressions(config, project_config, gate_errors, runtime_config)
    if gate_errors:
        return set()
    return _when_skipped_node_ids(config, project_config, runtime_config)


def _producers_by_consumer(config: PipelineConfig) -> dict[str, set[str]]:
    """Return consumer id -> the set of node ids it depends on.

    The exact inverse of :func:`_build_adjacency`, so both directions agree on
    what counts as an edge (``input_map``, inline ``prompt`` and
    ``additional_context`` references, and ``converge`` merge inputs).
    """
    producers: dict[str, set[str]] = {node.id: set() for node in config.nodes}
    for producer_id, consumer_ids in _build_adjacency(config).items():
        for consumer_id in consumer_ids:
            producers[consumer_id].add(producer_id)
    return producers


def _reads_suppressed_through_required_edge(node: PipelineNode, suppressed_ids: set[str]) -> bool:
    """Return whether *node* declares a ``required`` edge from a producer in *suppressed_ids*.

    REQ-EXTENSION-148: a node of a choice's arm reads its predecessor through a required
    edge, so it is skipped with the arm even when it also reads a live node outside the arm
    (a live producer keeps ``_unreachable_after_suppression`` from taking it down).
    """
    return any(
        producer_id in suppressed_ids
        for param in node.required_inputs
        for producer_id, _key in _extract_node_refs({param: node.input_map.get(param, "")})
    )


def _consumer_suppressed_by_edges(node: PipelineNode, suppressed_ids: set[str]) -> bool:
    """Return whether an edge of *node* from a suppressed producer suppresses *node* itself.

    One decision for ``run_pipeline`` and the stub-path simulation: a false edge condition
    over a suppressed producer (decided against that producer's empty value), or a
    ``required`` edge from one. Either suppresses the consumer even when another live
    producer would still have activated it. A branch of a fan-out region evaluates its
    conditions against the branch scope, so ``_execute_region_branch`` composes
    :func:`_reads_suppressed_through_required_edge` with its own condition check.
    """
    return any(
        condition.node_id in suppressed_ids and not holds_on_suppressed_producer(condition)
        for condition in node.input_conditions.values()
    ) or _reads_suppressed_through_required_edge(node, suppressed_ids)


def _unreachable_after_suppression(
    config: PipelineConfig,
    producers: dict[str, set[str]],
    dead_ids: set[str],
) -> set[str]:
    """Return the ids left with no live producer once ``dead_ids`` cannot run.

    A node every one of whose producers is dead can never be activated, so it
    would otherwise vanish from the run entirely -- no dispatch and no row. The
    ``when:``-skip path records such descendants up front precisely so they
    still surface in the monitor (AC-004); a branch-suppressed arm's subtree
    gets the same treatment through this walk. A node retaining at least one
    live producer (a converge join reading both arms, say) is untouched.

    Iteration is topological, so a node's producers are classified before the
    node itself and deadness propagates in a single pass.
    """
    unreachable = set(dead_ids)
    newly_unreachable: set[str] = set()
    for node in topological_order(config):
        if node.id in unreachable:
            continue
        upstream = producers.get(node.id) or set()
        if upstream and upstream <= unreachable:
            unreachable.add(node.id)
            newly_unreachable.add(node.id)
    return newly_unreachable


def _validate_sandbox_startup(sandbox: SandboxSettings) -> None:
    """Refuse to start when confinement is enforced but cannot be established.

    Every ``script``, ``agent`` and ``agent_router`` node
    runs inside the sandbox, so a host that cannot build one cannot execute the
    pipeline at all. Checking here rather than at the first extension spawn is
    what keeps that a startup error instead of a mid-run one: a host with
    ``bwrap`` installed but unprivileged user namespaces disabled would
    otherwise accept the pipeline, schedule it, and fail several nodes in.
    """
    # A step that runs exercises is confined itself and only checks pipelines there; the engine
    # outside starts every run of theirs, with this same check.
    if not sandbox.enforced or broker_socket() is not None:
        return
    try:
        require_sandbox_available()
    except SandboxUnavailableError as exc:
        raise PipelineStartupError(
            f"Pipeline cannot start — the extension sandbox is unavailable:\n  - {exc}"
        ) from exc


def _load_pipeline_config_sources(
    workspace_root: Path, pipeline_path: Path
) -> ConfigSources | None:
    """The ``config_sources`` the pipeline's pack declares, or ``None`` outside a pack (REQ-PIPELINE-141).

    A malformed declaration refuses the start naming the setting id; registration refuses
    it first, so this is the net for a pack edited afterwards.
    """
    pack = pack_of_pipeline_path(workspace_root, pipeline_path)
    sources = None
    if pack is not None:
        try:
            sources = load_config_sources(resolve_pack_root(workspace_root, pack), pack)
        except ConfigSourcesError as exc:
            raise PipelineStartupError(
                _start_refusal(f"invalid config_sources in pack '{pack}': {exc}")
            ) from exc
    return sources


def _resolve_run_config(
    config: PipelineConfig,
    run_config: RunConfigContext,
    scope: ReachScope,
) -> dict[str, ResolvedSetting]:
    """Resolve the pipeline's declared config settings for one run (REQ-PIPELINE-055, REQ-PIPELINE-141).

    Overrides are validated first, so an unknown key, a wrong type or an override of a
    workspace-sourced setting refuses the run before any node is scheduled. The workspace
    files are read only when the run tree has not snapshotted the pack's values yet (a nested
    pipeline of the same pack reuses the snapshot, so a companion ``find`` command runs once per
    run tree); the snapshot is left on ``run_config.new_source_snapshot`` for the caller to record.
    """
    workspace_root = scope.workspace_root
    override_errors = validate_config_payload(config, run_config.overrides)
    if override_errors:
        raise PipelineStartupError(
            _start_refusal("invalid config overrides: " + "; ".join(override_errors))
        )
    sources = config.config_sources
    source_values: dict[str, object] = {}
    reads_workspace = sources is not None
    try:
        if reads_workspace and sources.pack in run_config.recorded_sources:
            source_values = run_config.recorded_sources[sources.pack]
        elif reads_workspace and sources.pack in run_config.new_source_snapshot:
            source_values = run_config.new_source_snapshot[sources.pack]
        elif reads_workspace:
            pack_root = resolve_pack_root(workspace_root, sources.pack)
            snapshot = read_source_snapshot(
                scope,
                sources,
                functools.partial(find_companion_directory, pack_root=pack_root),
                functools.partial(resolve_settings_command, pack_root=pack_root),
            )
            source_values = snapshot.values
            run_config.new_source_snapshot[sources.pack] = source_values
            if sources.resolve is not None:
                run_config.new_resolved_packs.add(sources.pack)
            run_config.new_source_files[sources.pack] = snapshot.files
        return resolve_settings(
            config.declared_config,
            sources,
            source_values,
            recorded=run_config.recorded_pipelines.get(config.id),
            inherited=run_config.inherited,
            inherited_origins=run_config.inherited_origins,
            overrides=run_config.overrides,
        )
    except ConfigSourcesError as exc:
        raise PipelineStartupError(_start_refusal(str(exc), config.id)) from exc


def _bind_run_repository_access(
    config: PipelineConfig,
    pipeline_path: Path,
    workspace_root: Path,
    db_path: Path | None,
    repositories: RunRepositories | None,
    errors: list[str],
) -> dict[str, RepositoryAccess]:
    """Resolve each node's repository access under this run's declaration snapshot (REQ-PIPELINE-153).

    The declaration is read only for a pipeline that names a repository, and a run that does
    takes its snapshot here, during its startup walk and before any node runs.

    Raises:
        PipelineStartupError: When the declaration is malformed or names a path that cannot be granted,
            or a grant the run recorded is malformed.
    """
    try:
        grants = grants_for_pipeline(config, workspace_root, repositories)
    except RepositoryDeclarationError as exc:
        raise PipelineStartupError(_start_refusal(str(exc))) from exc
    return bind_repository_access(config, pipeline_path, workspace_root, db_path, grants, errors)


@dataclass(frozen=True)
class RepairLoad:
    """The outcome of loading one watchdog repair pipeline reference (REQ-PIPELINE-156).

    ``path`` is ``None`` when the reference does not resolve; otherwise exactly one of ``config``
    (the pipeline as it loaded) and ``error`` (why it did not load) is set.
    """

    path: Path | None
    config: PipelineConfig | None = None
    error: Exception | None = None


@dataclass
class RepairLoads:
    """The watchdog repair pipelines one startup validation loaded, each loaded once (REQ-PIPELINE-156).

    The watchdog checks and the declaration snapshot both need a run's repair pipelines, and the
    snapshot every pipeline nested inside them, so they read them through this cache instead of
    each loading them: ``load_pipeline_config`` runs once per distinct resolved path. A failed load is cached too, so every reader sees one outcome.
    """

    workspace_root: Path
    _by_path: dict[Path, RepairLoad] = field(default_factory=dict)
    _unresolved: dict[str, RepairLoad] = field(default_factory=dict)

    def load(self, name: str) -> RepairLoad:
        """The outcome of loading the repair pipeline *name*, loading it on its first request only."""
        path = _resolve_pipeline_path(self.workspace_root, name)
        if path is None:
            return self._unresolved.setdefault(name, RepairLoad(path=None))
        key = path.resolve()
        if key not in self._by_path:
            self._by_path[key] = self._load_path(path)
        return self._by_path[key]

    def _load_path(self, path: Path) -> RepairLoad:
        try:
            config = load_pipeline_config(path, workspace_root=self.workspace_root)
        except (OSError, ValueError, yaml.YAMLError, PipelineStartupError) as exc:
            return RepairLoad(path=path, error=exc)
        return RepairLoad(path=path, config=config)


def _snapshot_repair_trees(
    main_tree: Sequence[PipelineConfig],
    repair_loads: RepairLoads,
    workspace_root: Path,
    repositories: RunRepositories | None,
) -> None:
    """Take the run's declaration snapshot when a repair tree the run can reach may need it (REQ-PIPELINE-156).

    A repair tree is the watchdog repair pipeline of a *main_tree* pipeline (the root and every
    nested pipeline the startup walk visited) plus every pipeline nested inside it, at any depth.
    Its runs start mid-run, so the snapshot is taken here, before any node runs. A repair tree never
    refuses the run: a stale or malformed declaration is recorded as the run's refusal instead, and
    refuses the repair run that needs it when it starts.

    Only a run that records neither a snapshot nor a refusal yet takes this step, so a static
    validation, a mid-run startup and a run whose main tree already read the declaration load no
    repair pipeline for it.
    """
    if repositories is None or repositories.settled:
        return
    repair_tree: list[PipelineConfig] = []
    undetermined = False
    seen: set[Path] = set()
    for owner in main_tree:
        watchdog = owner.watchdog
        if watchdog is None or not watchdog.enabled or not watchdog.pipeline:
            continue
        if _absent_repair_pack(owner, watchdog, workspace_root) is not None:
            continue  # the owner's own startup switches this watchdog off, so it never dispatches
        repair = repair_loads.load(watchdog.pipeline)
        if repair.path is None or repair.config is None:
            undetermined = True
            continue
        key = repair.path.resolve()
        if key in seen:
            continue
        seen.add(key)
        repair_tree.append(repair.config)
        undetermined |= _collect_repair_tree_nested(repair.config, repair_loads, {key}, repair_tree)
    snapshot_repair_tree_declaration(repair_tree, undetermined, workspace_root, repositories)


def _collect_repair_tree_nested(
    config: PipelineConfig,
    repair_loads: RepairLoads,
    visited: set[Path],
    collected: list[PipelineConfig],
) -> bool:
    """Append every pipeline nested in *config*, at any depth, to *collected*; return whether one could not be inspected.

    A repair run's config values resolve only when it starts, so no ``when:`` gate prunes this walk.
    A reference that does not resolve, or a pipeline that does not load, at the parent's startup may
    still dispatch once the repair runs, so it reports the tree as undetermined rather than being
    skipped. Repair pipelines declare no watchdog of their own, so no watchdog is followed. Each
    nested pipeline loads through *repair_loads*, so one that several repair trees share loads once.
    """
    undetermined = False
    for node in config.nodes:
        if node.type != NodeType.PIPELINE or not node.pipeline_node_config:
            continue
        nested = repair_loads.load(node.pipeline_node_config.name)
        if nested.path is None or nested.config is None:
            undetermined = True
            continue
        key = nested.path.resolve()
        if key in visited:
            continue
        visited.add(key)
        collected.append(nested.config)
        undetermined |= _collect_repair_tree_nested(nested.config, repair_loads, visited, collected)
    return undetermined


def validate_pipeline_startup(
    workspace_root: Path,
    pipeline_path: Path,
    engine_config: EngineConfig | None = None,
    binding_profile: str | None = None,
    db_path: Path | None = None,
    run_config: RunConfigContext | None = None,
    repositories: RunRepositories | None = None,
    owner_links: tuple[OwnerLink, ...] = (),
) -> PipelineConfig:
    """Validate a pipeline configuration at startup and return the parsed config.

    Performs all semantic checks after parsing:
    - The workspace carries the current pack namespace and not the retired
      ``.artalized/prefabs/`` one; a workspace on the old layout is refused
      before any other check runs
    - Every pack the workspace references from a local checkout
      (REQ-PLATFORM-070) has a usable checkout and a name no other source holds;
      a checkout at a revision other than the pinned one only warns
    - The extension sandbox can actually be established on this host when the
      engine is in ``enforced`` mode (every extension node depends on it)
    - Every node id is unique within the pipeline (REQ-PIPELINE-023); this
      check runs first and short-circuits on duplicates so no cascading errors
      from downstream identity-consuming checks are produced
    - The parents declared under ``groups:`` form no cycle
    - Every node has fields required by its type
    - Every ``${nodes.<id>.<key>}`` expression resolves to an existing node
      and a valid output channel; unknown scope prefixes are rejected
    - Every ``agent``/``agent_router`` node whose contract declares a non-empty
      ``input`` name supplies a value for that exact key in its ``input:``
      map (REQ-PIPELINE-070)
    - For every ``${nodes.<id>.<channel>}`` edge where both the producer's
      output channel and the consumer contract's input declare a type, the
      producer type is compatible with the consumer type (REQ-PIPELINE-053)
    - The ``${...}`` reference closure is validated against declared
      ``variables`` and upstream node outputs (REQ-PIPELINE-028 AC-003/AC-004)
    - ``${item.*}`` references are accepted only inside a fan-out branch
    - The node graph is a DAG (no cycles)
    - A pipeline that records a manifest build identity starts only while the
      deployed manifest's identity is compatible: inside the pack's declared
      ``supported_build_identity`` range, or equal when the pack declares none
      (REQ-PLATFORM-075 AC 2, REQ-EXTENSION-054 AC-003)
    - All logical model names resolve: a platform default tier or an alias the
      project's optional ``llm_model_mapping.json`` adds
    - Every ``agent`` node has a agent
      directory at ``.artalized/nodes/<node-name>/``
    - Every ``fan-out`` node's ``items`` length is within the configured
      :class:`EngineConfig.max_fan_out_arity` cap (REQ-PIPELINE-012)
    - Every ``merge`` node's upstream is a fan-out (REQ-PIPELINE-012)
    - Every Python ``script:`` file importing an ``artalized_*`` module runs under an
      interpreter that can import it, here and in every subpipeline (REQ-PIPELINE-139)
    - Every ``output_delivery: final_message`` agent node declares at least
      one output key (REQ-PIPELINE-116)
    - The optional pipeline-level ``watchdog:`` block, when present, names a
      valid recovery skill
    - The optional pipeline-level ``schedule:`` block, when present, carries a
      valid 5-field cron expression

    Args:
        workspace_root: Root of the target workspace.
        pipeline_path: Path to the pipeline YAML.
        engine_config: Optional pre-resolved engine configuration. When
            ``None``, configuration is loaded from environment variables via
            :func:`load_engine_config`.
        db_path: State database holding the pack capability grants, which the
            platform-import probe applies as the run does. Without it, a node
            whose executables need a grant is not probed.
        run_config: What the starting run supplies to resolve this pipeline's config
            settings (REQ-PIPELINE-141): its overrides, the parent's values and what the
            run already recorded. When given, the settings are resolved first, every
            ``when:`` gate is evaluated against the resolved values, and they are set on
            ``config.resolved_config``; a bad override or workspace value refuses the
            start. Without it, gates are evaluated against the declared defaults.
        repositories: The run's declared-repository record (REQ-PIPELINE-153): the snapshot the
            run row kept, and the declaration read now when it kept none. Without it the
            declaration is read as it stands and nothing is recorded. The grants resolved for
            each node are set on ``config.repository_access``.

    On success the returned config has ``parallel_levels`` populated.
    All errors are collected and raised together in a single
    :exc:`PipelineStartupError`.
    """
    memo = active_startup_memo()
    refuse_stale_pack_namespace(workspace_root)
    validate_referenced_packs(workspace_root)
    sandbox = (
        engine_config.sandbox
        if engine_config is not None
        else load_sandbox_settings(workspace_root)
    )
    _validate_sandbox_startup(sandbox)
    config = load_pipeline_config(pipeline_path, workspace_root=workspace_root)
    config.config_sources = _load_pipeline_config_sources(workspace_root, pipeline_path)
    config.owner_links = owner_links
    errors: list[str] = []
    # REQ-PIPELINE-153: each node's repository grant is bound before the config settings resolve,
    # because a declared configuration file may link into a repository a node is granted.
    config.repository_access = _bind_run_repository_access(
        config, pipeline_path, workspace_root, db_path, repositories, errors
    )
    # REQ-PIPELINE-156 AC-004: each distinct repair pipeline loads once, shared by the watchdog
    # checks and the declaration snapshot.
    repair_loads = RepairLoads(workspace_root)
    runtime_config: dict[str, str] | None = None
    if run_config is not None:
        config.resolved_config = _resolve_run_config(
            config, run_config, pipeline_reach_scope(workspace_root, config)
        )
        runtime_config = {key: setting.value for key, setting in config.resolved_config.items()}

    # REQ-PIPELINE-023 AC-002: unique node ID check runs before building
    # node_by_id and before any validation that consumes node identity so that
    # duplicate-name errors surface cleanly without cascading downstream errors.
    _validate_unique_node_ids(config, errors)
    if errors:
        _raise_startup_errors(errors)
    _validate_node_groups(config, errors)

    node_by_id: dict[str, PipelineNode] = {n.id: n for n in config.nodes}

    # REQ-PIPELINE-031 AC-002: compute fan-out regions up front so the
    # reference-rule (AC-004) and aggregation-reference checks below can consult
    # region membership. Guarded against cycles — a cyclic graph makes the
    # fan-out/merge pairing meaningless and is reported separately by
    # _detect_cycle below; leaving fan_out_regions empty is safe.
    if not _detect_cycle(config):
        config.fan_out_regions = _compute_fan_out_regions(config)

    model_mapping = load_model_mapping(workspace_root)
    if engine_config is None:
        engine_config = load_engine_config(workspace_root)

    # REQ-PIPELINE-039 AC-004: resolve the active binding before per-node
    # validation runs. The trigger-time ``binding_profile`` argument
    # overrides the static pipeline-level default; absence falls back to the
    # YAML-declared profile (default: "default").
    active_profile = (
        binding_profile.strip()
        if isinstance(binding_profile, str) and binding_profile.strip()
        else config.binding_profile
    )
    config.binding_profile = active_profile
    resolved_contracts = _resolve_binding_for_pipeline(
        config, workspace_root, active_profile, errors, pipeline_path
    )
    if resolved_contracts and config.ai_tool in registered_backend_names():
        _validate_binding_agents(config.ai_tool, config, workspace_root, errors)
    if run_config is not None:
        # REQ-PIPELINE-144: the engine-provided settings (the backend this pipeline's binding
        # resolved) join the run's resolved settings, recorded with origin ``engine``.
        config.resolved_config.update(engine_resolved_settings(config))
        runtime_config = _run_scope_config(config)

    # REQ-PIPELINE-030: load each invoked subpipeline once, up front. Its
    # declared ``outputs:`` block is the contract the parent's
    # ``${nodes.<invocation_id>.<key>}`` reads are checked against below, and
    # its ``${pipeline.*}`` references are checked against the call site's
    # ``inputs:`` bindings by ``_validate_subpipeline_boundary``.
    nested_configs = _load_invoked_subpipelines(config, workspace_root, errors)
    subpipeline_outputs = {
        node_id: set(nested.outputs) | _captured_ending_output_names(node_by_id.get(node_id))
        for node_id, nested in nested_configs.items()
    }

    # REQ-PIPELINE-030 AC-009: the active profile binds the whole run tree, so
    # a subpipeline's binding must resolve before any node of this pipeline
    # runs -- not when the invocation node is finally reached (arch-003).
    _validate_nested_binding_profiles(nested_configs, workspace_root, active_profile, errors)

    # A node a falsy ``when:`` gate prunes never dispatches, so per-node checks of a
    # dispatch precondition skip it.
    gate_skipped_node_ids = _startup_gate_skipped_node_ids(config, workspace_root, runtime_config)

    _validate_exercises(config, workspace_root, errors)
    _validate_prompt_regions(config, workspace_root, gate_skipped_node_ids, errors)

    for node in config.nodes:
        _validate_node_type_fields(node, errors)
        if node.start_config and node.start_config.concurrency_key is not None:
            errors.extend(
                declaration_errors(node.id, node.start_config.concurrency_key, config.inputs)
            )
        _validate_side_effects_node_type(node, errors)
        _validate_node_model(node, model_mapping, errors)
        _validate_node_agent_dir(node, workspace_root, errors, pipeline_ai_tool=config.ai_tool)
        _validate_bundle_execution_fields(node, workspace_root, errors)
        _warn_missing_storage_uuid(node)
        _validate_fan_out_arity(node, engine_config, errors)
        _validate_merge_upstream(node, node_by_id, errors)
        _validate_input_map_refs(
            node,
            node_by_id,
            config,
            errors,
            subpipeline_outputs,
            workspace_root=workspace_root,
        )
        _validate_routing_node_typed_reads(node, node_by_id, errors)
        _validate_declared_input_binding(node, workspace_root, errors)
        _validate_input_type_compatibility(node, node_by_id, workspace_root, errors)
        _validate_fan_out_aggregation_refs(node, node_by_id, config, errors)
        _validate_node_capabilities(node, errors)
        _validate_publish_branch_config_references(node, config, errors)
        _validate_script_outputs_config(node, errors)
        _validate_script_declared_outputs(node, node_by_id, config, errors)
        _validate_pack_script_reference(node, workspace_root, errors)
        _validate_script_reference(node, workspace_root, errors)
        _validate_prompt_file_reference(node, workspace_root, errors)
        _validate_script_interpreter_target(node, workspace_root, errors)
        _validate_review_loop_back(node, node_by_id, errors)
        _validate_retry_config(node, node_by_id, config, workspace_root, errors)
        _validate_output_delivery(node, workspace_root, errors)
        _validate_single_shot(node, errors)
        _validate_batch(node, config, errors)
        _validate_decision_form(node, workspace_root, errors)
        _validate_delivery_verdict(node, config, workspace_root, errors)
        _validate_run_control_fields(node, config, workspace_root, errors)
        _validate_capture_ending(node, config, nested_configs.get(node.id), errors)
        _validate_edge_conditions(node, node_by_id, workspace_root, errors)
        _validate_model_switch(node, config, node_by_id, workspace_root, errors)
        _validate_invoke_args_refs(node, errors)

    _validate_agent_context(config, workspace_root, errors)
    _validate_base_session(config, node_by_id, errors)
    _validate_session_bases(config, node_by_id, errors)
    _validate_pipeline_model(config, model_mapping, errors)
    _warn_cross_model_session_continuation(config, node_by_id)
    _validate_subpipeline_base_session(config, node_by_id, nested_configs, errors)
    _validate_watchdog_config(config, workspace_root, errors, active_profile, repair_loads)
    _validate_state_probe_config(config, workspace_root, errors)
    main_tree: list[PipelineConfig] = [config]
    _validate_platform_imports(
        config,
        workspace_root,
        sandbox.enforced,
        errors,
        memo.import_probes if memo is not None else {},
        {pipeline_path.resolve()},
        pipeline_path,
        db_path,
        runtime_config=runtime_config,
        run_config=run_config,
        binding_profile=active_profile,
        repositories=repositories,
        main_tree=main_tree,
        owner_links=owner_links,
    )
    # REQ-PIPELINE-156: after the main tree took its snapshot or refused the run, the repair trees
    # it can reach decide whether the run still needs one.
    _snapshot_repair_trees(main_tree, repair_loads, workspace_root, repositories)
    _validate_schedule_config(config, errors)
    _validate_operator_capability_policy(errors)
    _validate_start_nodes(config, errors)
    _validate_pipeline_inputs_declarations(config, node_by_id, errors)
    _validate_session_input_references(config, node_by_id, errors)
    _validate_fan_out_region_members(config, node_by_id, errors)
    _validate_own_output_declarations(
        config, node_by_id, subpipeline_outputs, errors, workspace_root
    )
    for node in config.nodes:
        if node.id in nested_configs:
            _validate_subpipeline_boundary(node, nested_configs[node.id], errors)

    # REQ-PIPELINE-021 AC-002 / REQ-EXTENSION-034: validate every ``when``
    # gate against the merged config scope -- this pipeline's own declared
    # config settings (REQ-PIPELINE-055) shadowing the project's
    # ``.artalized/config.json`` (key existence + operand type match).
    project_config = load_project_config(workspace_root)
    _validate_when_expressions(config, project_config, errors, runtime_config)

    cycle = _detect_cycle(config)
    if cycle:
        errors.append(f"pipeline graph contains a cycle involving nodes: {cycle}")

    # REQ-EXTENSION-047 AC-001: a declared backport handler must exist and
    # honour the backport contract, or the pipeline refuses to start.
    _validate_provenance_handler(config, workspace_root, errors)
    _validate_provenance_build_identity(config, workspace_root, errors, pipeline_path)

    # Validate nested pipeline references and detect cross-pipeline cycles.
    for node in config.nodes:
        if node.type == NodeType.PIPELINE and node.pipeline_node_config:
            name = node.pipeline_node_config.name
            path = _resolve_pipeline_path(workspace_root, name)
            if path is None:
                errors.append(
                    f"node '{node.id}': nested pipeline '{name}' not found; "
                    f"{_pipeline_not_found_detail(workspace_root, name)}"
                )
            else:
                _check_pipeline_ref_cycles(
                    workspace_root,
                    name,
                    frozenset({pipeline_path.resolve()}),
                    errors,
                    node.id,
                )

    if errors:
        _raise_startup_errors(errors)

    config.parallel_levels = _compute_parallel_levels(config)
    config.single_shot_agent_ids = classify_single_shot_agent_ids(
        config, {node.id: node for node in config.nodes}, workspace_root
    )
    return config


# LLM-invoking node types whose MCP storage key (AC-001a) is ideally the
# stable UUID rather than the author-facing short ID.
_LLM_INVOKING_NODE_TYPES = (NodeType.AGENT, NodeType.AGENT_ROUTER)


def _warn_missing_storage_uuid(node: PipelineNode) -> None:
    """Surface the AC-001a short-ID storage-key fallback as a startup warning.

    ``models.storage_key()`` falls back to the author-facing short ID
    (``node.id``) when an LLM-invoking node omits the optional ``uuid:``
    sibling field (arch-002): renaming that short ID between runs then
    invalidates the node's persisted state, node-run rows, and MCP
    identity. This is warning-only, not a startup error, so existing
    pipelines that never declared ``uuid:`` keep working; it exists purely
    to make the fallback observable instead of silent.
    """
    if node.type not in _LLM_INVOKING_NODE_TYPES or node.uuid:
        return
    print(
        f"warning: node '{node.id}' has no 'uuid:' field -- its MCP storage "
        f"key falls back to the short ID '{node.id}', which is not stable "
        f"across a rename (REQ-PIPELINE-033 AC-001a)",
        file=sys.stderr,
    )


def _validate_unique_node_ids(config: PipelineConfig, errors: list[str]) -> None:
    """Reject pipelines where two or more nodes share the same id (REQ-PIPELINE-023).

    Node ids must be unique within a pipeline so that fully-qualified
    ``<node-id>.<output-name>`` references are unambiguous and log messages
    can identify nodes by name without collision.  Called before building
    ``node_by_id`` so that if duplicates exist the downstream checks (which
    use ``node_by_id`` and would silently de-dup) never run, preventing
    cascading false errors (AC-002).

    Comparison is exact (case-sensitive): ``foo`` and ``Foo`` are distinct ids.
    """
    seen: dict[str, list[int]] = {}
    for pos, node in enumerate(config.nodes):
        seen.setdefault(node.id, []).append(pos)
    for node_id, positions in seen.items():
        if len(positions) > 1:
            pos_str = " and ".join(str(p) for p in positions)
            errors.append(
                f"duplicate node id '{node_id}' at positions {pos_str} "
                f"(field=id); node names must be unique within a pipeline"
            )


def _validate_node_groups(config: PipelineConfig, errors: list[str]) -> None:
    """Refuse a parent cycle under ``groups:``, reporting each cycle once by its groups.

    Every group has at most one parent, so following the parents from a group
    either ends or enters exactly one cycle. A group that only leads into a
    cycle is not part of it and is not named.
    """
    checked: set[str] = set()
    for start in config.groups:
        chain: list[str] = []
        name: str | None = start
        while name is not None and name not in checked:
            checked.add(name)
            chain.append(name)
            name = config.groups.get(name)
        if name in chain:
            cycle = [*chain[chain.index(name) :], name]
            path = " -> ".join(f"'{group}'" for group in cycle)
            errors.append(f"groups form a parent cycle: {path} (field=groups)")


_STRUCTURAL_NODE_TYPES_REFUSING_SIDE_EFFECTS = frozenset(
    {NodeType.START, NodeType.WATCH, NodeType.MERGE, NodeType.FAN_OUT, NodeType.PIPELINE}
)


def _validate_side_effects_node_type(node: PipelineNode, errors: list[str]) -> None:
    """Refuse a ``side_effects`` declaration on a structural node (REQ-PIPELINE-108).

    Structural nodes route or group work and run no code of their own, so there
    is nothing to replay and a declaration would only mislead.
    """
    if node.side_effects_declared and node.type in _STRUCTURAL_NODE_TYPES_REFUSING_SIDE_EFFECTS:
        errors.append(
            f"node '{node.id}': 'side_effects' is not allowed on '{node.type.value}' nodes "
            f"(structural types cannot be replayed)"
        )


def _validate_node_type_fields(node: PipelineNode, errors: list[str]) -> None:
    if node.type == NodeType.PIPELINE:
        if not node.pipeline_node_config or not node.pipeline_node_config.name:
            errors.append(
                f"node '{node.id}': 'pipeline' node requires a non-empty 'pipeline' field"
            )
        return
    if node.type == NodeType.AGENT:
        # REQ-PIPELINE-036: mutual exclusivity of ``contract:`` / ``prompt:``
        # is enforced at parse time in ``_parse_node``. By the time this
        # validation runs, every agent node either has ``contract:`` or
        # ``prompt:``, or both together (REQ-PIPELINE-036 amended AC-001).
        # No re-check needed here.
        pass
    if node.type == NodeType.AGENT_ROUTER and not node.contract:
        errors.append(
            f"node '{node.id}': 'agent_router' node requires 'contract' field (agent contract name)"
        )
    if node.type == NodeType.SCRIPT:
        # REQ-EXTENSION-027 AC-003: a script node declares exactly one of
        # 'script:' (a pack-shipped script) or 'command:' (a command run
        # directly, with the engine supplying resolved inputs and parsing
        # its NAME=VALUE stdout contract).
        if node.script and node.command:
            errors.append(
                f"node '{node.id}': 'script' node must declare exactly one "
                f"of 'script' or 'command', not both"
            )
        elif not node.script and not node.command:
            errors.append(f"node '{node.id}': 'script' node requires 'script' or 'command' field")
    if node.type == NodeType.AGENT_ROUTER and not node.additional_context:
        errors.append(f"node '{node.id}': 'agent_router' node requires 'additional_context'")
    if node.type == NodeType.START:
        if not node.start_config or not node.start_config.run_lane:
            errors.append(f"node '{node.id}': 'start' node requires 'run_lane' field")
        # A start node declaring 'input' is rejected at the single canonical
        # parse-time guard in `_parse_node`, which fails fast before any start
        # node is constructed. A START node therefore always has an empty
        # input_map here, so no second re-check is performed at this site.
    if node.type == NodeType.WATCH:
        if not node.watch_config:
            errors.append(f"node '{node.id}': 'watch' node missing watch_config")
            return
        ctype = node.watch_config.condition.type
        if ctype not in VALID_WATCH_CONDITION_TYPES:
            errors.append(
                f"node '{node.id}': unrecognised condition type '{ctype}'; "
                f"supported types: {sorted(VALID_WATCH_CONDITION_TYPES)}"
            )
        if not _has_input(node) and not node.watch_config.run_lane:
            errors.append(f"node '{node.id}': entry-point 'watch' node requires 'run_lane' field")
        if _has_input(node) and not node.watch_config.run_lane:
            errors.append(
                f"node '{node.id}': activatable 'watch' node requires 'run_lane' field "
                f"(it has incoming edges and will be activated by traversal)"
            )
    if node.type == NodeType.FAN_OUT:
        if not node.fan_out_config:
            errors.append(f"node '{node.id}': 'fan-out' node missing fan_out_config")
        elif node.fan_out_config.dynamic:
            if not _has_input(node):
                errors.append(
                    f"node '{node.id}': 'fan-out' node with 'dynamic: true' "
                    f"requires an 'input' referencing the upstream node whose "
                    f"output is parsed as the items list"
                )
        elif not node.fan_out_config.items:
            errors.append(f"node '{node.id}': 'fan-out' node requires a non-empty 'items' list")
    if node.type == NodeType.MERGE:
        if not _has_input(node) and not node.merge_inputs:
            errors.append(
                f"node '{node.id}': 'merge' node requires either 'input' referencing "
                f"the upstream fan-out (sync barrier) or a 'converge' list "
                f"(agent_router-branch convergence)"
            )


# Node types `execute_node`/`_dispatch_node` (runner.py) actually know how to
# re-invoke. A `review` node's reject decision re-runs its producer directly
# (REQ-PIPELINE-051 AC-004) rather than re-entering the DAG scheduler, so the
# producer must be one of the types that dispatch handles.
_REVIEW_RERUNNABLE_PRODUCER_TYPES: frozenset[NodeType] = frozenset(
    {
        NodeType.AGENT,
        NodeType.SCRIPT,
        NodeType.AGENT_ROUTER,
    }
)


def _validate_review_loop_back(
    node: PipelineNode, node_by_id: dict[str, PipelineNode], errors: list[str]
) -> None:
    """Validate a ``review`` node's reject loop-back at startup (REQ-PIPELINE-051 AC-004).

    The producer reference itself (existence, output channel) is already
    validated generically by ``_validate_input_map_refs`` — this check adds
    the one review-specific rule: the referenced producer must be a node
    type the engine can actually re-invoke on rejection. A ``review`` node
    whose ``input:`` map does not resolve to exactly one entry is reported
    at parse time (``_parse_node``) and is not re-checked here.
    """
    if node.type != NodeType.REVIEW:
        return
    upstream_ids = _upstream_node_ids(node)
    if len(upstream_ids) != 1:
        return
    producer_id = next(iter(upstream_ids))
    producer = node_by_id.get(producer_id)
    if producer is None:
        return  # Unknown node — already reported by _validate_input_map_refs.
    if producer.type not in _REVIEW_RERUNNABLE_PRODUCER_TYPES:
        errors.append(
            f"node '{node.id}': 'review' node's reject loop-back re-runs its "
            f"producer node '{producer_id}' (REQ-PIPELINE-051 AC-004), but "
            f"producer type '{producer.type.value}' does not support "
            f"re-execution; the producer must be one of "
            f"{sorted(t.value for t in _REVIEW_RERUNNABLE_PRODUCER_TYPES)}"
        )


def _is_ancestor(candidate_id: str, node_id: str, config: PipelineConfig) -> bool:
    """Return whether ``candidate_id`` is a transitive upstream producer of ``node_id``.

    Walks ``_producers_by_consumer`` backwards from ``node_id``. Used to
    validate a ``retry.from`` reference: the re-entry node must genuinely
    precede the declaring node in the existing forward graph, which is
    computed from ``input_map``/``converge`` edges only -- a retry
    declaration is never itself part of that graph (REQ-EXTENSION-026).
    """
    if candidate_id == node_id:
        return False
    producers = _cached_producers_by_consumer(config)
    visited: set[str] = set()
    frontier = [node_id]
    while frontier:
        current = frontier.pop()
        for producer_id in producers.get(current, ()):
            if producer_id == candidate_id:
                return True
            if producer_id not in visited:
                visited.add(producer_id)
                frontier.append(producer_id)
    return False


#: Attribute names the two cached graph projections are memoized under, on
#: the `PipelineConfig` instance itself.
#:
#: `_is_ancestor` and `_forward_reachable_ids` each rebuilt the full producer
#: or adjacency map on every call, including from `_retry_region_ids` inside
#: the runtime dispatch loop, which made a retried region needlessly
#: quadratic in the graph. A `PipelineConfig` documents its fields as
#: read-only after construction, so both projections are stable for its
#: lifetime.
#:
#: Held on the instance rather than in a module-level map because
#: `PipelineConfig` is a non-frozen `eq=True` dataclass and therefore
#: unhashable -- it cannot key a dict or a `WeakKeyDictionary` -- and because
#: an instance attribute cannot outlive the config it derives from, which a
#: module-level cache keyed by `id()` could (the id is reusable once the
#: object is collected). Neither name is a dataclass field, so neither
#: appears in `repr`, `==` or `asdict`.
_ADJACENCY_CACHE_ATTR = "_artalized_adjacency_cache"
_PRODUCERS_CACHE_ATTR = "_artalized_producers_cache"


def _cached_adjacency(config: PipelineConfig) -> dict[str, list[str]]:
    """Return :func:`_build_adjacency` for *config*, computed at most once."""
    cached = getattr(config, _ADJACENCY_CACHE_ATTR, None)
    if cached is None:
        cached = _build_adjacency(config)
        setattr(config, _ADJACENCY_CACHE_ATTR, cached)
    return cached


def _cached_producers_by_consumer(config: PipelineConfig) -> dict[str, set[str]]:
    """Return :func:`_producers_by_consumer` for *config*, computed at most once."""
    cached = getattr(config, _PRODUCERS_CACHE_ATTR, None)
    if cached is None:
        cached = _producers_by_consumer(config)
        setattr(config, _PRODUCERS_CACHE_ATTR, cached)
    return cached


def _forward_reachable_ids(config: PipelineConfig, start_id: str) -> set[str]:
    """Return *start_id* and every node reachable forward from it."""
    adjacency = _cached_adjacency(config)
    reachable: set[str] = {start_id}
    frontier = [start_id]
    while frontier:
        current = frontier.pop()
        for succ in adjacency.get(current, ()):
            if succ not in reachable:
                reachable.add(succ)
                frontier.append(succ)
    return reachable


def _retry_region_ids(config: PipelineConfig, from_id: str, to_id: str) -> set[str]:
    """Return the node ids a bounded retry (REQ-EXTENSION-026) re-executes.

    Everything reachable forward from the re-entry point (`retry.from`) is
    part of the region EXCEPT what lies strictly downstream of the deciding
    node itself (`to_id`) -- that is genuinely outside the loop, since it
    only ever runs once the decision to stop retrying has been made. This is
    deliberately wider than "only the nodes on a path to the deciding node":
    a side branch hanging off a spine node -- e.g. a sibling consumer gated
    by a deterministic edge condition (task-03) that never feeds the
    deciding node at all -- was still activated as an ordinary consequence
    of the spine node firing, so it re-fires (and its own condition
    re-evaluates fresh) exactly as it did on the first attempt.

    Startup validation (`_validate_retry_config`) already guarantees
    `from_id` is an ancestor of `to_id`, so `to_id` is always included. A
    fan-out node inside the region needs no special handling here: clearing
    it (and it alone) from `visited` and re-queuing it is enough for the
    normal dispatch loop to re-invoke `_execute_fan_out_region`, which
    re-runs the whole region unconditionally every time it is called.
    """
    region = _forward_reachable_ids(config, from_id)
    strictly_downstream_of_decider = _forward_reachable_ids(config, to_id) - {to_id}
    return region - strictly_downstream_of_decider


def _retry_is_due(
    retry: RetryConfig,
    used: int,
    resolver: Callable[[str, str], str | None],
    type_resolver: Callable[[str, str], str | None],
) -> bool:
    """Say whether a deciding node that just ran, with *used* retries spent, asks for another.

    The one retry policy, for a node outside a fan-out and for one inside a branch.
    """
    return used < retry.max_attempts and _condition_holds(retry.when, resolver, type_resolver)


def _next_retry_attempt(region_ids: Iterable[str], attempt_of: Callable[[str], int]) -> int:
    """Return the attempt a retried part runs next, above every attempt a node of it reached.

    A retry inside the part leaves its nodes at a higher attempt than the deciding node, and
    counting on from the deciding node would record their attempts twice.
    """
    return max(attempt_of(region_id) for region_id in region_ids) + 1


def _retry_can_repeat(retry: RetryConfig, config: PipelineConfig) -> bool:
    """Say whether the run's retry budget allows any retry; an invalid budget allows none."""
    max_attempts = retry.max_attempts
    if retry.budget is not None:
        try:
            max_attempts = resolve_budget(
                retry.budget, config.declared_config, run_budget_values(config)
            )
        except RetryBudgetError:
            max_attempts = 0
    return max_attempts > 0


def _validate_retry_config(
    node: PipelineNode,
    node_by_id: dict[str, PipelineNode],
    config: PipelineConfig,
    workspace_root: Path,
    errors: list[str],
) -> None:
    """Validate a node-level ``retry:`` block at startup (REQ-EXTENSION-026).

    Mirrors ``_validate_watchdog_config``'s pattern of validating a bounded
    -recovery declaration eagerly, before any run starts:

    - ``max_attempts`` is a non-bool int >= 0 (``0`` is legal — AC-006 — and
      means the region runs once with no retry), or a ``{setting, offset}`` budget
      (REQ-PIPELINE-145) naming a declared integer setting whose value for the run plus
      the offset is >= 0.
    - ``from`` names an existing node that is a transitive ancestor of the
      declaring node in the existing forward graph, and shares its innermost
      fan-out branch scope: a retry re-enters one branch, so it can neither
      leave the branch it is decided in nor enter another one.
    - ``when`` references only the declaring node's own declared outputs —
      the parsed expression's ``node_id`` must equal the declaring node's own
      id — and is type-checked against its output schema.
    - a node with no declared outputs cannot carry a ``retry:`` block: there
      is nothing for ``when`` to observe.
    """
    retry = node.retry
    if retry is None:
        return

    if retry.budget is not None:
        try:
            resolve_budget(retry.budget, config.declared_config, run_budget_values(config))
        except RetryBudgetError as exc:
            errors.append(f"node '{node.id}': {exc}")
    elif isinstance(retry.max_attempts, bool) or retry.max_attempts < 0:
        errors.append(
            f"node '{node.id}': 'retry.max_attempts' must be a non-negative "
            f"integer (got {retry.max_attempts!r})"
        )

    from_node = node_by_id.get(retry.from_node)
    if from_node is None:
        errors.append(f"node '{node.id}': 'retry.from' names unknown node '{retry.from_node}'")
    elif not _is_ancestor(retry.from_node, node.id, config):
        errors.append(
            f"node '{node.id}': 'retry.from' node '{retry.from_node}' must be "
            f"an ancestor of the declaring node"
        )
    elif _innermost_region_for(retry.from_node, config.fan_out_regions) != _innermost_region_for(
        node.id, config.fan_out_regions
    ):
        errors.append(
            f"node '{node.id}': 'retry.from' node '{retry.from_node}' must be "
            f"in the same fan-out branch scope as the declaring node"
        )

    # A contract that fails to load is silently skipped here, mirroring
    # `_validate_input_type_compatibility`/`_validate_required_inputs_declared`'s
    # own established pattern: this new check must not become the first
    # thing to demand a deployed `.artalized/contracts/<name>.json` for a
    # node whose contract was never required to have one before -- a
    # workspace this fixture-shaped ("nothing copied into it", resolved via
    # pack layers alone) is a legitimate configuration this engine already
    # supports for every other startup check.
    try:
        output_schema = _resolve_node_output_schema(node, workspace_root)
    except BindingValidationError:
        return
    if not output_schema:
        errors.append(
            f"node '{node.id}': 'retry:' is declared but this node has no "
            f"declared outputs for 'retry.when' to observe"
        )
        return

    if any(clause.node_id != node.id for clause in retry.when.node_clauses):
        errors.append(
            f"node '{node.id}': every node clause of 'retry.when' must reference the "
            f"declaring node's own outputs ('nodes.{node.id}.<key>'); "
            f"got {retry.when.raw!r}"
        )
        return

    reason = validate_node_when_expression(retry.when, output_schema)
    if reason is not None:
        errors.append(f"node '{node.id}': 'retry.when' {reason}")


def _validate_output_delivery(node: PipelineNode, workspace_root: Path, errors: list[str]) -> None:
    """Reject a ``final_message`` node that declares no output keys (REQ-PIPELINE-116).

    There is nothing for the final message to carry when the node's effective
    schema is empty, so the pipeline refuses to start (Fail Fast at Startup).
    A contract that fails to load is skipped here, mirroring
    :func:`_validate_retry_config`: this check must not become the first thing
    to demand a deployed contract file.
    """
    if node.output_delivery != OutputDelivery.FINAL_MESSAGE:
        return
    try:
        output_schema = _resolve_node_output_schema(node, workspace_root)
    except BindingValidationError:
        return
    if not output_schema:
        errors.append(
            f"node '{node.id}': 'output_delivery: final_message' requires the node to "
            f"declare output keys, but it declares none"
        )


def _validate_single_shot(node: PipelineNode, errors: list[str]) -> None:
    """Refuse ``single_shot: true`` beside a field a one-message call cannot honor.

    A single-shot node has no tool loop, no MCP server, no human dialogue and
    no session to continue, so a node-level ``tools`` or ``mcp_servers``
    declaration, ``interactive: true`` or a ``context`` other than ``fresh``
    contradicts it (REQ-FEATURE-004 AC-001). A pipeline-level ``tools`` default
    is not a node declaration and does not conflict.
    """
    if not node.single_shot:
        return
    for conflicting_field in _single_shot_conflicts(node):
        errors.append(
            f"node '{node.id}': 'single_shot: true' cannot be combined with '{conflicting_field}'"
        )


def _single_shot_conflicts(node: PipelineNode) -> list[str]:
    """Name the fields of ``node`` that a one-message call cannot honor."""
    conflicts: list[str] = []
    if node.tools is not None:
        conflicts.append("tools")
    if node.mcp_servers is not None:
        conflicts.append("mcp_servers")
    if node.interactive:
        conflicts.append("interactive")
    if node.context != ContextMode.FRESH:
        conflicts.append("context")
    return conflicts


def _validate_batch(node: PipelineNode, config: PipelineConfig, errors: list[str]) -> None:
    """Refuse ``batch: true`` wherever the node could not run at the batch rate.

    A batch node is sent as one request of a Message Batches job, so it must be
    a tool-less ``single_shot`` ``agent`` node, must not sit in a
    ``concurrency: sequential`` fan-out (one job holds every branch's request at
    once) or, on a binding that submits batch jobs, in the part a ``retry:`` can
    repeat (a node gets one job per run, so the second request would never be
    sent), and its pipeline binding must be able to serve it: a backend that
    re-routes batch nodes needs the single-shot API credential, a real CLI
    backend that does not re-route is refused, and the scripted bindings run the
    node as declared. A refusal never degrades to a live call at full price
    (REQ-PIPELINE-131 AC-001).
    """
    if not node.batch:
        return
    prefix = f"node '{node.id}': 'batch: true'"
    if node.type != NodeType.AGENT:
        errors.append(f"{prefix} is only valid on an 'agent' node, not a '{node.type.value}' node")
        return
    if not node.single_shot:
        errors.append(f"{prefix} requires 'single_shot: true'")
    for conflicting_field in _single_shot_conflicts(node):
        errors.append(
            f"{prefix} needs a tool-less single-shot node but it declares '{conflicting_field}'"
        )
    errors.extend(_batch_fan_out_errors(node, config, prefix))
    if _submits_batch_jobs(config.ai_tool):
        errors.extend(
            f"{prefix} cannot run inside the part that the retry of node '{decider.id}' repeats: "
            f"a run submits one batch job per node"
            for decider in config.nodes
            if decider.retry is not None
            and _retry_can_repeat(decider.retry, config)
            and node.id in _retry_region_ids(config, decider.retry.from_node, decider.id)
        )
    backend_error = _batch_backend_error(config.ai_tool)
    if backend_error is not None:
        errors.append(f"{prefix} {backend_error}")


def _batch_fan_out_errors(node: PipelineNode, config: PipelineConfig, prefix: str) -> list[str]:
    """Name each ``concurrency: sequential`` fan-out whose region contains ``node``."""
    node_by_id = {candidate.id: candidate for candidate in config.nodes}
    return [
        f"{prefix} cannot run inside the 'concurrency: sequential' fan-out '{fanout_id}': "
        f"one batch job holds every branch's request at once"
        for fanout_id, region in config.fan_out_regions.items()
        if node.id in region.interior_ids
        and node_by_id[fanout_id].fan_out_config is not None
        and node_by_id[fanout_id].fan_out_config.concurrency == "sequential"
    ]


def _binding_capabilities(ai_tool: str) -> BackendCapabilities | None:
    """Return what the binding's backend can do, ``None`` for an empty or unknown binding."""
    if not ai_tool:
        return None
    try:
        capabilities = resolve_backend_for_execution(ai_tool).capabilities
    except UnknownAssistantBackendError:
        capabilities = None
    return capabilities


def _submits_batch_jobs(ai_tool: str) -> bool:
    """Say whether the binding sends batch nodes as Message Batches jobs."""
    capabilities = _binding_capabilities(ai_tool)
    return capabilities is not None and capabilities.batch_reroute


def _batch_backend_error(ai_tool: str) -> str | None:
    """Return why the pipeline's backend cannot serve a batch node, or ``None``."""
    capabilities = _binding_capabilities(ai_tool)
    if capabilities is None:
        return None
    error = None
    if capabilities.batch_reroute:
        if resolve_messages_api_key() is None:
            error = (
                "needs a Messages API credential: set ARTALIZED_MESSAGES_API_KEY or "
                "ANTHROPIC_API_KEY in the server environment"
            )
    elif capabilities.records_sessions:
        error = f"cannot run: binding '{ai_tool}' does not re-route single-shot nodes"
    return error


def _validate_decision_form(node: PipelineNode, workspace_root: Path, errors: list[str]) -> None:
    """Cross-check a declared ``produces.decision_form`` against the typed output schema.

    The parser has no workspace, so this pass resolves the node's effective
    output schema: the ``rows`` key must be a declared output of type ``list``,
    and the node must declare a typed schema at all (REQ-PIPELINE-129). Unlike
    :func:`_validate_output_delivery`, a contract that fails to load is reported
    rather than skipped: a declared form must never pass unchecked.
    """
    form = node.output_contract.decision_form
    if form is None:
        return
    try:
        output_schema = _resolve_node_output_schema(node, workspace_root)
    except BindingValidationError as exc:
        errors.append(
            f"node '{node.id}': 'produces.decision_form' cannot be checked against the "
            f"typed output schema: {exc}"
        )
        return
    if not output_schema:
        errors.append(
            f"node '{node.id}': 'produces.decision_form' requires a typed output schema "
            f"declaring the rows key '{form.rows}', but the node declares no typed outputs"
        )
        return
    rows_field = output_schema.get(form.rows)
    if rows_field is None:
        errors.append(
            f"node '{node.id}': 'produces.decision_form.rows' names '{form.rows}', which is "
            f"not a declared output of this node"
        )
    elif rows_field.type != "list":
        errors.append(
            f"node '{node.id}': 'produces.decision_form.rows' names '{form.rows}', declared "
            f"as type '{rows_field.type}'; it must be declared as type 'list'"
        )


def _validate_edge_conditions(
    node: PipelineNode,
    node_by_id: dict[str, PipelineNode],
    workspace_root: Path,
    errors: list[str],
) -> None:
    """Validate each ``input:`` map entry's deterministic edge condition.

    (REQ-EXTENSION-026 subtask d): an edge ``when`` must reference an output
    actually declared by that edge's own producer. The producer is resolved
    from the corresponding ``input_map[param]`` value (already validated as
    an existing node/channel reference by ``_validate_input_map_refs``); an
    unresolvable producer is skipped here rather than double-reported.
    """
    for param in sorted(node.required_inputs):
        if not _extract_node_refs({param: node.input_map.get(param, "")}):
            errors.append(
                f"node '{node.id}': param '{param}' is 'required' but its 'from' "
                f"('{node.input_map.get(param, '')}') references no upstream node"
            )
    for param, condition in node.input_conditions.items():
        expr = node.input_map.get(param)
        if expr is None:
            continue
        node_refs = _extract_node_refs({param: expr})
        producer_id = next((nid for nid, _ in node_refs if nid == condition.node_id), None)
        if producer_id is None or any(
            clause.node_id != producer_id for clause in condition.node_clauses
        ):
            errors.append(
                f"node '{node.id}': param '{param}' edge condition "
                f"'{condition.raw}' must reference the same upstream node as "
                f"'from' ('{expr}')"
            )
            continue
        producer = node_by_id.get(producer_id)
        if producer is None:
            continue  # unknown-node case: reported by _validate_input_map_refs.
        # A contract that fails to load is silently skipped here, mirroring
        # `_validate_retry_config`'s own identical guard just above (and, in
        # turn, `_validate_input_type_compatibility`'s established pattern):
        # this check must not become the first thing to demand a deployed
        # `.artalized/contracts/<name>.json` for a node whose contract was
        # never required to have one before.
        try:
            producer_schema = _resolve_node_output_schema(producer, workspace_root)
        except BindingValidationError:
            continue
        reason = validate_node_when_expression(condition, producer_schema)
        if reason is not None:
            errors.append(f"node '{node.id}': param '{param}' edge condition {reason}")


def _validate_model_switch(
    node: PipelineNode,
    config: PipelineConfig,
    node_by_id: dict[str, PipelineNode],
    workspace_root: Path,
    errors: list[str],
) -> None:
    """Validate that ``model_when`` reads declared outputs of nodes that ran before this one.

    A shared/fork node that declares no ``model:`` takes its base session's tier
    when the pipeline starts, so it may not build on a base whose tier is only
    known during the run.
    """
    if node.context in (ContextMode.SHARED, ContextMode.FORK) and not node.model:
        base_id = _select_base_node_id(node, node_by_id)
        base = node_by_id.get(base_id) if base_id is not None else None
        if base is not None and base.model_when is not None:
            errors.append(
                f"node '{node.id}': continues the session of node '{base.id}', whose model "
                f"is chosen by 'model_when'; declare 'model:' on this node"
            )
    if node.model_when is None or _detect_cycle(config):
        return
    ancestors = _ancestor_node_ids(node.id, config)
    for clause in node.model_when.condition.node_clauses:
        if clause.node_id not in ancestors:
            errors.append(
                f"node '{node.id}': 'model_when' reads 'nodes.{clause.node_id}.{clause.key}', "
                f"but '{clause.node_id}' is not an upstream ancestor"
            )
            continue
        try:
            producer_schema = _resolve_node_output_schema(
                node_by_id[clause.node_id], workspace_root
            )
        except BindingValidationError:
            continue
        if clause.key not in producer_schema:
            errors.append(
                f"node '{node.id}': 'model_when' reads 'nodes.{clause.node_id}.{clause.key}', "
                f"which is not a declared output of node '{clause.node_id}'"
            )


def _switched_model_node(
    node: PipelineNode,
    exec_node: PipelineNode,
    resolver: Callable[[str, str], str | None],
    type_resolver: Callable[[str, str], str | None],
) -> PipelineNode:
    """Return ``exec_node`` on the ``model_when`` tier when its condition holds at dispatch."""
    switch = node.model_when
    if switch is None or not _condition_holds(switch.condition, resolver, type_resolver):
        return exec_node
    return replace(exec_node, model=switch.model)


def _validate_start_nodes(config: PipelineConfig, errors: list[str]) -> None:
    """Detect duplicate run_lane names across all start and entry-point watch nodes."""
    seen: dict[str, str] = {}
    for node in config.nodes:
        run_lane: str | None = None
        if node.type == NodeType.START and node.start_config:
            run_lane = node.start_config.run_lane
        elif node.type == NodeType.WATCH and node.watch_config and node.watch_config.run_lane:
            run_lane = node.watch_config.run_lane
        if not run_lane:
            continue
        if run_lane in seen:
            errors.append(
                f"node '{node.id}': duplicate 'run_lane' name '{run_lane}' — "
                f"already declared by node '{seen[run_lane]}'"
            )
        else:
            seen[run_lane] = node.id


def _validate_pipeline_inputs_declarations(
    config: PipelineConfig,
    node_by_id: dict[str, PipelineNode],
    errors: list[str],
) -> None:
    """Validate structural and semantic constraints on the pipeline ``inputs:`` block.

    Checks (REQ-PIPELINE-035):
    - AC-004: Every ``source: hitl`` entry's ``hitl_node:`` resolves to an existing
      node with ``interactive: true`` (REQ-PIPELINE-027).
    - AC-005: No two ``inputs`` declarations claim the same ``hitl_node`` (collision).
    """
    claimed_hitl_nodes: dict[str, str] = {}  # hitl_node -> input_id

    for input_id, input_cfg in config.inputs.items():
        if input_cfg.source != PipelineInputSource.HITL:
            continue

        hitl_node_alias = input_cfg.hitl_node
        assert hitl_node_alias is not None  # enforced by _parse_pipeline_inputs

        # AC-005: collision detection
        if hitl_node_alias in claimed_hitl_nodes:
            errors.append(
                f"'inputs.{input_id}': 'hitl_node' '{hitl_node_alias}' is already "
                f"claimed by 'inputs.{claimed_hitl_nodes[hitl_node_alias]}'; "
                f"each HITL node may only be claimed by one input declaration"
            )
            continue
        claimed_hitl_nodes[hitl_node_alias] = input_id

        # AC-004: hitl_node must resolve to an existing node
        node = node_by_id.get(hitl_node_alias)
        if node is None:
            errors.append(
                f"'inputs.{input_id}': 'hitl_node' '{hitl_node_alias}' does not "
                f"match any node in the pipeline"
            )
            continue

        # AC-004: the referenced node must have interactive: true (REQ-PIPELINE-027)
        if not node.interactive:
            errors.append(
                f"'inputs.{input_id}': 'hitl_node' '{hitl_node_alias}' resolves to "
                f"node '{node.id}' (type '{node.type.value}') which does not have "
                f"'interactive: true' — 'hitl_node' must reference an interactive node"
            )


def _validate_region_boundary_ref(
    node: PipelineNode,
    ref_node_id: str,
    output_key: str,
    param: str,
    node_by_id: dict[str, PipelineNode],
    config: PipelineConfig,
    errors: list[str],
) -> None:
    """Enforce the fan-out reference-boundary rules (REQ-PIPELINE-031 AC-004).

    A ``${nodes.<inner>.<key>}`` reference to a node inside a fan-out region is
    valid only from within that same region (same branch, possibly deeper via a
    nested fan-out). A reference from outside the fan-out is rejected with a hint
    to use the fan-out's aggregated output; a reference from a sibling fan-out
    region is rejected as a cross-branch reference.
    """
    ref_region = _innermost_region_for(ref_node_id, config.fan_out_regions)
    if ref_region is None:
        return  # referenced node is top-level (or a fan-out's own output) — allowed
    region = config.fan_out_regions[ref_region]
    if node.id in region.interior_ids:
        return  # referrer shares the referenced node's region/branch — allowed
    if node.id == region.merge_id:
        return  # the region's own closing merge references its interior — allowed
    referrer_region = _innermost_region_for(node.id, config.fan_out_regions)
    if referrer_region is None:
        fanout = node_by_id.get(ref_region)
        hint = ""
        if fanout and fanout.fan_out_config and fanout.fan_out_config.aggregated_outputs:
            hint = (
                f" (available aggregated outputs: "
                f"{sorted(fanout.fan_out_config.aggregated_outputs)})"
            )
        errors.append(
            f"node '{node.id}': param '{param}' references "
            f"'${{nodes.{ref_node_id}.{output_key}}}', an inner node of fan-out "
            f"'{ref_region}'; a reference from outside the fan-out must use the "
            f"fan-out's aggregated output '${{nodes.{ref_region}.<name>}}'{hint}"
        )
    else:
        errors.append(
            f"node '{node.id}': param '{param}' references "
            f"'${{nodes.{ref_node_id}.{output_key}}}', an inner node of a "
            f"different fan-out region ('{ref_region}'); cross-branch references "
            f"into a sibling fan-out branch are not allowed"
        )


def _load_invoked_subpipelines(
    config: PipelineConfig,
    workspace_root: Path,
    errors: list[str],
) -> dict[str, PipelineConfig]:
    """Load the config of every subpipeline this pipeline invokes.

    Keyed by the invoking node's short ID. A node whose referenced pipeline
    cannot be resolved is skipped silently here — the dedicated nested-reference
    check in :func:`validate_pipeline_startup` reports it — so the boundary
    validation never emits a duplicate "not found" error. A pipeline that
    resolves but fails to parse IS reported here, attributed to the invocation
    node, because no other check surfaces it.
    """
    nested_configs: dict[str, PipelineConfig] = {}
    for node in config.nodes:
        if node.type != NodeType.PIPELINE or not node.pipeline_node_config:
            continue
        name = node.pipeline_node_config.name
        try:
            nested_path = _resolve_pipeline_path(workspace_root, name)
        except PackBuildWaitingError as exc:
            errors.append(f"node '{node.id}': subpipeline '{name}' cannot run here: {exc}")
            continue
        if nested_path is None:
            continue
        try:
            nested = load_pipeline_config(nested_path, workspace_root=workspace_root)
        except PipelineStartupError as exc:
            errors.append(f"node '{node.id}': subpipeline '{name}' cannot be loaded: {exc}")
            continue
        # Stamp the owning pack from the RESOLVED PATH, the same way
        # `run_pipeline` derives a top-level pipeline's identity -- never from
        # the YAML's own `pack:` field, which is a namespaced UI-provenance
        # label rather than the bare directory name artifacts resolve under.
        # A subpipeline that resolved through a pack layer must answer its
        # bindings and contracts from that pack, exactly as it would when run
        # top-level; without this it validates with no pack identity and can
        # only ever resolve the flat `.artalized/` namespaces.
        nested.pack = pack_of_pipeline_path(workspace_root, nested_path)
        nested_configs[node.id] = nested
    return nested_configs


def _validate_nested_binding_profiles(
    nested_configs: dict[str, PipelineConfig],
    workspace_root: Path,
    binding_profile: str,
    errors: list[str],
) -> None:
    """Resolve every reachable subpipeline's binding at the PARENT's startup.

    REQ-PIPELINE-030 AC-009 (arch-003), REQ-BUG-030. ``binding_profile`` is the
    profile the run resolved for its top-level pipeline; it binds the WHOLE run
    tree: the invocation node forwards it into the nested ``run_pipeline``, so a
    subpipeline resolves ``<sub_id>.<profile>.binding.yaml`` and never the profile
    it declares for itself (a declared profile applies only to a pipeline that is
    the top-level pipeline of a run). A subpipeline that is perfectly registerable
    on its own therefore has a runtime dependency on a binding file the run's
    profile names -- and the nested ``validate_pipeline_startup`` only executes
    when the invocation node is reached, which surfaced a missing file mid-run,
    after arbitrary parent work had already happened.

    That is precisely the class of error the TRD's "Fail Fast at Startup"
    principle requires the parent to refuse on, so the whole reachable tree is
    resolved here.
    """
    visited: set[tuple[str, str]] = set()
    for invocation_id, nested in nested_configs.items():
        _validate_binding_profile_tree(
            invocation_id, nested, workspace_root, binding_profile, errors, visited
        )


def _validate_binding_profile_tree(
    invocation_path: str,
    nested: PipelineConfig,
    workspace_root: Path,
    profile: str,
    errors: list[str],
    visited: set[tuple[str, str]],
) -> None:
    """Resolve one subpipeline's binding, then recurse into its own call sites.

    ``visited`` is keyed by ``(pipeline id, run profile)`` so a diamond in
    the invocation graph reports once, and a cyclic reference (reported
    separately by :func:`_check_pipeline_ref_cycles`) terminates here rather
    than recursing forever.
    """
    key = (nested.id, profile)
    if key in visited:
        return
    visited.add(key)

    if _pipeline_requires_binding(nested):
        # `nested.pack` is stamped from the resolved YAML path by the loader
        # (`_load_invoked_subpipelines`, or the deeper-level load below), so a
        # subpipeline that resolved through a pack layer resolves its bindings
        # authored -> fetched -> platform inside that pack, with the flat
        # `.artalized/bindings/` entry still winning as the operator override.
        # A pipeline that genuinely lives outside every pack stamps `None`, and
        # only there is an explicit binding still mandatory: with no pack
        # identity an unbound contract has nothing to resolve into.
        own_pack = nested.pack
        available_profiles = list_binding_profiles(workspace_root, nested.id, own_pack)
        if not available_profiles and own_pack is None:
            errors.append(
                f"node '{invocation_path}': subpipeline '{nested.id}' ships no "
                f"binding profile and lives outside any pack, so its contracts "
                f"cannot be resolved — a pipeline outside a pack requires an "
                f"explicit binding"
            )
        elif available_profiles and profile not in available_profiles:
            errors.append(
                f"node '{invocation_path}': subpipeline '{nested.id}' does not provide "
                f"binding profile '{profile}'; it offers: {', '.join(available_profiles)}"
            )
        elif available_profiles:
            try:
                load_binding(workspace_root, nested.id, profile, own_pack)
            except BindingValidationError as exc:
                errors.append(
                    f"node '{invocation_path}': subpipeline '{nested.id}' has no "
                    f"usable binding for the active profile '{profile}': {exc}"
                )
        else:
            # Pack-owned, but no profile resolved in any of its layers. The
            # two branches above used to be the whole story only because the
            # earlier code errored on every no-profile case; narrowing the
            # first to `own_pack is None` left this one silently unvalidated,
            # turning a startup refusal into a mid-run failure at the first
            # contract that cannot resolve. Belonging to a pack is what makes
            # an implicit binding possible, not what makes a binding
            # unnecessary.
            errors.append(
                f"node '{invocation_path}': subpipeline '{nested.id}' requires a "
                f"binding but pack '{own_pack}' ships no binding profile for it in "
                f"any layer (authored, fetched or platform), so its contracts "
                f"cannot be resolved"
            )

    for node in nested.nodes:
        if node.type != NodeType.PIPELINE or not node.pipeline_node_config:
            continue
        deeper_name = node.pipeline_node_config.name
        deeper_path = _resolve_pipeline_path(workspace_root, deeper_name)
        if deeper_path is None:
            # Reported by the nested-reference check when the parent reaches it;
            # nothing to resolve a binding against here.
            continue
        try:
            deeper = load_pipeline_config(deeper_path, workspace_root=workspace_root)
            deeper.pack = pack_of_pipeline_path(workspace_root, deeper_path)
        except PipelineStartupError:
            # A subpipeline that fails to parse is reported by
            # _load_invoked_subpipelines (one level) or by its own startup
            # validation; do not duplicate the error as a binding failure.
            continue
        _validate_binding_profile_tree(
            f"{invocation_path}/{node.id}",
            deeper,
            workspace_root,
            profile,
            errors,
            visited,
        )


def _subpipeline_required_inputs(nested: PipelineConfig) -> set[str]:
    """Return the parameter names a subpipeline's caller must supply.

    A name is required when the subpipeline cannot satisfy it on its own:

    - it is referenced as ``${pipeline.<name>}`` somewhere inside the
      subpipeline but is declared neither in its ``variables:`` block nor as a
      declared input carrying a ``default:``; or
    - it is a declared ``source: external`` input with no ``default:`` — the
      subpipeline's own parameter surface, which only the call site can fill.

    ``source: hitl`` inputs are excluded: a human supplies them during the run,
    not the invoking parent. A declared ``context:`` field (REQ-UI-063) is
    always internally satisfied — ``run_pipeline`` seeds it from the run's
    persisted invocation context, or "" absent one, regardless of the
    subpipeline boundary — so the call site never needs to (and cannot) supply
    it explicitly.
    """
    satisfied_internally = set(nested.variables) | set(nested.context_fields)
    externally_required: set[str] = set()
    for input_id, input_cfg in nested.inputs.items():
        if input_cfg.default is not None or input_cfg.source == PipelineInputSource.HITL:
            satisfied_internally.add(input_id)
            continue
        if input_cfg.type == PipelineInputType.SESSION:
            # REQ-PIPELINE-079: a 'type: session' input is supplied by the
            # caller's 'base_session', not the call-site 'inputs:' map --
            # its pairing is checked separately by
            # _validate_subpipeline_base_session.
            satisfied_internally.add(input_id)
            continue
        externally_required.add(input_id)

    referenced: set[str] = set()
    for expr in _subpipeline_pipeline_scope_expressions(nested):
        referenced.add(expr)
    return (referenced - satisfied_internally) | externally_required


def _subpipeline_pipeline_scope_expressions(nested: PipelineConfig) -> set[str]:
    """Collect every ``${pipeline.<key>}`` key referenced inside ``nested``."""
    surfaces: list[str] = []
    for node in nested.nodes:
        surfaces.extend(node.input_map.values())
        if node.additional_context:
            surfaces.append(node.additional_context)
        if node.prompt:
            surfaces.append(node.prompt)
    surfaces.extend(output.value for output in nested.outputs.values())

    keys: set[str] = set()
    for surface in surfaces:
        for body in _extract_expressions(surface):
            scope, _, rest = body.partition(".")
            if scope == "pipeline" and rest:
                keys.add(rest)
    return keys


def _validate_subpipeline_boundary(
    node: PipelineNode,
    nested: PipelineConfig,
    errors: list[str],
) -> None:
    """Reject a call site that omits a subpipeline input with no declared default.

    Implements the registration half of the input contract (REQ-PIPELINE-030
    AC-001b / AC-004): the subpipeline runs in an isolated scope, so any name it
    resolves through ``${pipeline.*}`` must come from its own ``variables:``, a
    declared input default, or this call site's ``inputs:`` block. Nothing is
    inherited from the parent, so an unsatisfied name can never resolve at
    runtime and is a startup error rather than a mid-run failure.
    """
    cfg = node.pipeline_node_config
    supplied = cfg.bound_names
    for name in sorted(_subpipeline_required_inputs(nested) - supplied):
        errors.append(
            f"node '{node.id}': subpipeline '{cfg.name}' requires input "
            f"'{name}' but the call-site 'inputs:' block supplies no value and "
            f"the subpipeline declares no default for it"
        )


def _validate_own_output_declarations(
    config: PipelineConfig,
    node_by_id: dict[str, PipelineNode],
    subpipeline_outputs: dict[str, set[str]],
    errors: list[str],
    workspace_root: Path,
) -> None:
    """Validate this pipeline's own ``outputs:`` block against its run scope.

    Each declared output binds an expression resolved in **this** pipeline's
    scope, so the same reference rules apply as for a node's ``input_map``;
    they are checked through :func:`_validate_input_map_refs` against a
    synthetic carrier node so the two surfaces cannot drift.

    Additionally enforces AC-003a: an entry bound to a fan-out aggregated
    output must declare a list type, since the aggregated value crosses the
    boundary as an ordered per-branch list.
    """
    if not config.outputs:
        return
    carrier = PipelineNode(
        id=_OUTPUTS_CARRIER_ID,
        type=NodeType.SCRIPT,
        input_map={name: output.value for name, output in config.outputs.items()},
    )
    _validate_input_map_refs(
        carrier,
        node_by_id,
        config,
        errors,
        subpipeline_outputs,
        workspace_root=workspace_root,
    )

    for name, output in config.outputs.items():
        for ref_node_id, output_key in _extract_node_refs({name: output.value}):
            upstream = node_by_id.get(ref_node_id)
            if upstream is None or upstream.type != NodeType.FAN_OUT:
                continue
            fan_out = upstream.fan_out_config
            if fan_out is None or output_key not in fan_out.aggregated_outputs:
                continue
            if not output.is_list:
                errors.append(
                    f"pipeline output '{name}' binds fan-out aggregated output "
                    f"'${{nodes.{ref_node_id}.{output_key}}}' but declares type "
                    f"'{output.type}'; an aggregated output crosses the "
                    f"subpipeline boundary as a list — declare "
                    f"'list[<inner_type>]'"
                )


def _resolve_agent_contract_output_keys(
    contract_name: str, workspace_root: Path | None
) -> set[str] | None:
    """Return a contract-based agent's declared output keys, or ``None``.

    Mirrors :func:`_resolve_node_output_schema`'s own contract-resolution
    path (``load_contract(workspace_root, node.contract).output``), scoped
    to just the declared key names the reference-existence check needs.

    Returns ``None`` — instead of raising — when the contract cannot be
    resolved (no ``workspace_root``, or the contract file is missing or
    unreadable): other validation phases already report a missing contract
    with their own clearer error, so this check must not become a second,
    noisier source of that same failure.
    """
    if workspace_root is None:
        return None
    try:
        return set(load_contract(workspace_root, contract_name).output)
    except BindingValidationError:
        return None


def _validate_input_map_refs(
    node: PipelineNode,
    node_by_id: dict[str, PipelineNode],
    config: PipelineConfig,
    errors: list[str],
    subpipeline_outputs: dict[str, set[str]] | None = None,
    workspace_root: Path | None = None,
) -> None:
    """Validate all ``${...}`` expressions in a node's ``input_map`` and
    ``additional_context`` (REQ-PIPELINE-028 AC-003 / AC-004).

    Checks:
    - Scope prefix is one of ``pipeline``, ``nodes``, ``item``; unknown
      prefixes are rejected with a structured error.
    - ``${pipeline.<key>}`` references are declared in ``config.variables``.
    - ``${nodes.<id>.<key>}`` references point to an existing upstream node
      and a valid output channel for that node type.
    - ``${item.<key>}`` is only used inside a fan-out branch (the node is
      transitively downstream of a fan-out).

    All node types, including HITL, express upstream edges via ``input_map``
    (REQ-PIPELINE-037). HITL nodes' ``input_map`` is validated here like any
    other node.

    Args:
        workspace_root: Root of the target workspace, needed to resolve a
            contract-based ``agent`` upstream's declared output keys (its
            schema lives in the contract JSON, not on the parsed node).
            ``None`` degrades that one check to today's behaviour rather
            than raising; callers with a workspace should always pass it.
    """
    # Collect all expressions to validate from input_map values,
    # additional_context (AC-007: both surfaces are resolved), and the
    # inline prompt string (REQ-PIPELINE-036 AC-003: same scope rules apply).
    expressions_to_check: list[tuple[str, str]] = []
    for param, expr in node.input_map.items():
        for body in _extract_expressions(expr):
            expressions_to_check.append((param, body))
    # REQ-PIPELINE-143: a bare ``${key}`` naming a declared config setting is a config site of
    # the instruction text (upstream markup), resolved from the run's settings, not a scope.
    if node.additional_context:
        for body in _extract_expressions(node.additional_context):
            if body not in settings_in_scope(config):
                expressions_to_check.append(("additional_context", body))
    if node.prompt:
        for body in _extract_expressions(node.prompt):
            if body not in settings_in_scope(config):
                expressions_to_check.append(("prompt", body))
    # ``headline:`` resolves with the same scope rules as ``input:`` values, so
    # a typo'd reference surfaces at startup validation rather than degrading
    # to an unresolved headline at run time.
    if node.headline:
        for body in _extract_expressions(node.headline):
            expressions_to_check.append(("headline", body))
    # REQ-PIPELINE-126: the run-ending message and the per-node working
    # directory resolve with the same scope rules as ``input:`` values.
    if node.working_directory:
        for body in _extract_expressions(node.working_directory):
            expressions_to_check.append(("working_directory", body))
    for run_end in (node.ends_run, node.non_interactive.ends_run if node.non_interactive else None):
        if run_end is not None:
            for body in _extract_expressions(run_end.message):
                expressions_to_check.append(("ends_run.message", body))
    # REQ-PIPELINE-030 AC-004: a subpipeline call site's ``inputs:`` values are
    # resolved in the PARENT's scope, so they obey exactly the same scope rules
    # as ``input_map`` and are validated on the same pass. Literal (non-``${}``)
    # values contribute no expressions and are skipped naturally.
    if node.type == NodeType.PIPELINE and node.pipeline_node_config:
        for param, expr in node.pipeline_node_config.inputs.items():
            for body in _extract_expressions(expr):
                expressions_to_check.append((f"inputs.{param}", body))

    # REQ-PIPELINE-031 AC-005: named iteration aliases (${<alias>.*}) are valid
    # scopes for a node only inside the fan-out region that declares that alias.
    alias_scopes: set[str] = set()
    for fanout_id, region in config.fan_out_regions.items():
        if node.id not in region.interior_ids:
            continue
        fanout = node_by_id.get(fanout_id)
        if fanout and fanout.fan_out_config and fanout.fan_out_config.as_alias:
            alias_scopes.add(fanout.fan_out_config.as_alias)

    for param, body in expressions_to_check:
        dot = body.find(".")
        if dot == -1:
            errors.append(
                f"node '{node.id}': param '{param}' contains expression "
                f"'${{{body}}}' with an invalid format; expected "
                f"'${{scope.path}}'"
            )
            continue
        scope = body[:dot]
        rest = body[dot + 1 :]

        if scope not in _VALID_SCOPES and scope not in alias_scopes:
            supported = sorted(_VALID_SCOPES | alias_scopes)
            errors.append(
                f"node '{node.id}': param '{param}' contains expression "
                f"'${{{body}}}' with unrecognised scope '{scope}'; "
                f"supported scopes: {supported}"
            )
            continue

        if scope == "pipeline":
            if not rest:
                errors.append(
                    f"node '{node.id}': param '{param}' expression "
                    f"'${{{body}}}' is missing the key name after 'pipeline.'"
                )
            elif (
                rest not in config.variables
                and rest not in config.inputs
                and rest not in config.context_fields
            ):
                errors.append(
                    f"node '{node.id}': param '{param}' references "
                    f"'${{pipeline.{rest}}}' but '{rest}' is not declared "
                    f"in the pipeline 'variables', 'inputs', or 'context' block"
                )

        elif scope == "config":
            # REQ-PIPELINE-055 AC-004: a ${config.<setting_id>} reference that
            # resolves to no declared setting rejects registration, naming the
            # reference and the consuming node.
            if not rest:
                errors.append(
                    f"node '{node.id}': param '{param}' expression "
                    f"'${{{body}}}' is missing the key name after 'config.'"
                )
            elif rest not in settings_in_scope(config):
                reserved = (
                    f"; '{rest}' is in the reserved engine namespace and the engine provides "
                    f"only {list(ENGINE_SETTING_IDS)}"
                    if is_engine_setting_id(rest)
                    else ""
                )
                errors.append(
                    f"node '{node.id}': param '{param}' references "
                    f"'${{config.{rest}}}' but '{rest}' is not declared in "
                    f"the pipeline's configuration file{reserved}"
                )

        elif scope == "nodes":
            second_dot = rest.find(".")
            if second_dot == -1:
                errors.append(
                    f"node '{node.id}': param '{param}' expression "
                    f"'${{{body}}}' must have the form "
                    f"'${{nodes.<id>.<output_key>}}'"
                )
                continue
            ref_node_id = rest[:second_dot]
            output_key = rest[second_dot + 1 :]

            if not ref_node_id or not output_key:
                errors.append(
                    f"node '{node.id}': param '{param}' expression "
                    f"'${{{body}}}' is malformed — node id or output key is empty"
                )
                continue

            upstream = node_by_id.get(ref_node_id)
            if upstream is None:
                errors.append(
                    f"node '{node.id}': param '{param}' references unknown node "
                    f"'{ref_node_id}' in expression '${{{body}}}'"
                )
                continue

            # For non-agent_router upstreams, validate the output channel.
            if upstream.type == NodeType.AGENT_ROUTER:
                pass  # agent_router node channels are dynamic branch keys — no static check
            elif (
                node.type == NodeType.FAN_OUT
                and node.fan_out_config is not None
                and node.fan_out_config.dynamic
            ):
                # REQ-PIPELINE-017: a dynamic fan-out resolves its items list
                # by reading the upstream node's raw recorded output directly
                # (_resolve_dynamic_items), never through a typed channel/key
                # lookup -- the specific channel name referenced here is
                # structurally inert for this consumer, only the DAG edge it
                # establishes matters. REQ-PIPELINE-034 AC-010's typed
                # output-channel check targets consumers that read a specific
                # declared value, which a dynamic fan-out's upstream reference
                # is not, so it does not apply to this edge.
                pass
            elif _node_has_outputs_config(upstream):
                declared = _declared_output_names(upstream.outputs_config) | _typed_output_names(
                    upstream
                )
                if output_key not in declared:
                    errors.append(
                        f"node '{node.id}': param '{param}' references "
                        f"'${{nodes.{ref_node_id}.{output_key}}}' but upstream "
                        f"'{ref_node_id}' (type '{upstream.type.value}') does not "
                        f"declare output '{output_key}'; declared outputs: "
                        f"{sorted(declared)}"
                    )
            elif (
                _script_declared_output_names(upstream) is not None
                and upstream.output_contract.in_band
            ):
                # REQ-PIPELINE-034 AC-010: a script node's
                # implicit 'output' fallback is removed. It exposes ONLY its
                # declared keys (typed schema + stdout shorthand) -- an empty
                # set means the node declares no addressable output at all, so
                # every reference to it (including 'output') is rejected.
                #
                # A producer that declares 'produces: {in_band: false}' is left
                # to the REQ-PIPELINE-051 check below instead: it owns the more
                # specific diagnostic for that case, and its review-node
                # exemption (AC-003) must keep applying.
                declared = _script_declared_output_names(upstream)
                if output_key not in declared:
                    errors.append(
                        f"node '{node.id}': param '{param}' references "
                        f"'${{nodes.{ref_node_id}.{output_key}}}' but upstream "
                        f"'{ref_node_id}' (type '{upstream.type.value}') "
                        f"declares no output '{output_key}'; the implicit "
                        f"'{DEFAULT_OUTPUT_CHANNEL}' channel is not available "
                        f"for 'script' nodes "
                        f"(REQ-PIPELINE-034 AC-010); declared outputs: "
                        f"{sorted(declared)}"
                    )
            elif upstream.output_schema:
                # Typed output schema (REQ-PIPELINE-032), inline-prompt agent
                # nodes: valid channels are the declared keys plus the implicit
                # single output channel.
                declared = set(upstream.output_schema)
                if output_key != DEFAULT_OUTPUT_CHANNEL and output_key not in declared:
                    errors.append(
                        f"node '{node.id}': param '{param}' references "
                        f"'${{nodes.{ref_node_id}.{output_key}}}' but upstream "
                        f"'{ref_node_id}' (type '{upstream.type.value}') does not "
                        f"declare output '{output_key}'; declared outputs: "
                        f"{sorted(declared)}"
                    )
            elif (
                upstream.type == NodeType.AGENT
                and upstream.contract
                and (
                    declared := _resolve_agent_contract_output_keys(
                        upstream.contract, workspace_root
                    )
                )
                is not None
            ):
                # A contract-based agent's declared output keys live in the
                # contract JSON file, not on the parsed node (mirrors
                # _resolve_node_output_schema's own contract-resolution path).
                # Unresolvable (missing/unreadable contract, or no
                # workspace_root) returns None above, which fails this elif
                # condition and falls through to the generic channel check
                # below rather than raising a second, noisier error here —
                # other validation phases already report a missing contract
                # with their own clearer error.
                if output_key != DEFAULT_OUTPUT_CHANNEL and output_key not in declared:
                    errors.append(
                        f"node '{node.id}': param '{param}' references "
                        f"'${{nodes.{ref_node_id}.{output_key}}}' but upstream "
                        f"'{ref_node_id}' (type '{upstream.type.value}') does not "
                        f"declare output '{output_key}'; declared outputs: "
                        f"{sorted(declared)}"
                    )
            elif (
                upstream.type == NodeType.FAN_OUT
                and upstream.fan_out_config is not None
                and upstream.fan_out_config.aggregated_outputs
            ):
                # A fan-out exposes its structural ``output`` channel plus each
                # declared aggregated output (REQ-PIPELINE-031 AC-003); under
                # ``partial_success`` each aggregated output also has a parallel
                # ``<name>_errors`` channel (AC-003a).
                aggregated_names = set(upstream.fan_out_config.aggregated_outputs)
                valid_channels = {DEFAULT_OUTPUT_CHANNEL} | aggregated_names
                if upstream.fan_out_config.policy == "partial_success":
                    valid_channels |= {f"{name}_errors" for name in aggregated_names}
                if output_key not in valid_channels:
                    errors.append(
                        f"node '{node.id}': param '{param}' references "
                        f"'${{nodes.{ref_node_id}.{output_key}}}' but upstream "
                        f"fan-out '{ref_node_id}' only exposes output channel "
                        f"'{DEFAULT_OUTPUT_CHANNEL}' and aggregated outputs "
                        f"{sorted(aggregated_names)}"
                    )
            elif upstream.type == NodeType.PIPELINE and (
                subpipeline_outputs is not None and ref_node_id in subpipeline_outputs
            ):
                # REQ-PIPELINE-030 AC-004: the parent may read only the keys the
                # subpipeline declares in its top-level ``outputs:`` block, plus
                # the invocation node's own implicit ``output`` channel (the
                # nested run's terminal output, not a declared return value).
                declared = subpipeline_outputs[ref_node_id]
                if output_key != DEFAULT_OUTPUT_CHANNEL and output_key not in declared:
                    errors.append(
                        f"node '{node.id}': param '{param}' references "
                        f"'${{nodes.{ref_node_id}.{output_key}}}' but subpipeline "
                        f"'{upstream.pipeline_node_config.name}' declares no "
                        f"output '{output_key}'; declared outputs: "
                        f"{sorted(declared)}"
                    )
            elif output_key != DEFAULT_OUTPUT_CHANNEL:
                errors.append(
                    f"node '{node.id}': param '{param}' references "
                    f"'${{nodes.{ref_node_id}.{output_key}}}' but upstream "
                    f"'{ref_node_id}' (type '{upstream.type.value}') only has "
                    f"output channel '{DEFAULT_OUTPUT_CHANNEL}'"
                )
            elif not upstream.output_contract.in_band and node.type != NodeType.REVIEW:
                # REQ-PIPELINE-051 AC-002: a plain ${nodes.<id>.output} reference
                # requires the producer's declared output contract to carry an
                # in-band payload — fail fast at startup, naming the offending
                # reference, rather than resolving to an empty/missing value
                # mid-run. A `review` node is explicitly exempt: AC-003
                # permits it to reference a producer that declares only
                # out-of-band side-effects (no in-band output at all).
                errors.append(
                    f"node '{node.id}': param '{param}' references "
                    f"'${{nodes.{ref_node_id}.output}}' but upstream node "
                    f"'{ref_node_id}' declares no in-band output (its "
                    f"'produces:' contract is out-of-band only); a node "
                    f"consuming '${{nodes.<id>.output}}' requires the "
                    f"producer's output contract to declare 'in_band: true'"
                )

            _validate_region_boundary_ref(
                node, ref_node_id, output_key, param, node_by_id, config, errors
            )

        elif scope == "item":
            if not _has_fan_out_ancestor(node, node_by_id):
                errors.append(
                    f"node '{node.id}': param '{param}' uses '${{{body}}}' "
                    f"but '${{item.*}}' is only resolvable inside a fan_out branch"
                )


def _node_has_outputs_config(node: PipelineNode) -> bool:
    """Return True when a script node declares a multi-output routing block."""
    return node.type == NodeType.SCRIPT and node.outputs_config is not None


def _declared_output_names(outputs_config: ScriptOutputsConfig) -> set[str]:
    """Return the set of all output names declared in an outputs config."""
    names = set(outputs_config.map.values())
    if outputs_config.default is not None:
        names.add(outputs_config.default)
    return names


def _typed_output_names(node: PipelineNode) -> set[str]:
    """Return the typed output keys a routing script node returns beside its channels.

    REQ-PIPELINE-126 AC-002: a node routing on its exit signal may also declare
    typed outputs; a consumer reads them as ``${nodes.<id>.<key>}`` without
    parsing stdout. Empty for a node that declares no typed output.
    """
    return set(node.output_schema) | set(node.stdout_output_keys)


def _validate_routing_node_typed_reads(
    node: PipelineNode, node_by_id: dict[str, PipelineNode], errors: list[str]
) -> None:
    """Refuse a consumer that reads only typed values of a routing script node.

    A consumer of a routing node is activated by the routing channel it
    references; a consumer naming only typed keys would never run, which is
    invisible at author time, so it is rejected at registration.
    """
    refs_by_upstream: dict[str, set[str]] = {}
    for upstream_id, key in _extract_node_refs(node.input_map):
        refs_by_upstream.setdefault(upstream_id, set()).add(key)
    for upstream_id, referenced in refs_by_upstream.items():
        upstream = node_by_id.get(upstream_id)
        if upstream is None or not _node_has_outputs_config(upstream):
            continue
        if not _typed_output_names(upstream):
            continue
        channels = _declared_output_names(upstream.outputs_config)
        if not referenced & channels:
            errors.append(
                f"node '{node.id}': references only typed output(s) {sorted(referenced)} of "
                f"routing script node '{upstream.id}' and none of its routing channels "
                f"{sorted(channels)}; a consumer is activated by the channel it references, "
                f"so this node would never run"
            )


def _script_declared_output_names(node: PipelineNode) -> set[str] | None:
    """Return a script node's declared output channels
    (REQ-PIPELINE-034 AC-010), or ``None`` when this node is unaffected.

    Applies only to ``script`` nodes with no
    ``outputs_config`` routing block (that case is handled separately by
    :func:`_node_has_outputs_config`). Returns the union of the node's typed
    ``output_schema`` keys and its ``stdout_output_keys`` -- possibly empty,
    which means the node declares no addressable output at all, so the
    historical implicit ``output`` fallback is removed for it. A node WITH
    declared outputs exposes only those keys; ``output`` is not additionally
    valid alongside them.
    """
    if node.type != NodeType.SCRIPT:
        return None
    if node.outputs_config is not None:
        return None
    return set(node.output_schema) | set(node.stdout_output_keys)


def _validate_invoke_args_refs(node: PipelineNode, errors: list[str]) -> None:
    """Validate that every 'invoke.args' placeholder names a declared 'input' key.

    Fail Fast at Startup (REQ-PIPELINE-034 AC-002, OQ-1): '{name}'/'{name[*]}'
    interpolate only from the node's own already-resolved 'input' map keys --
    never dotted '${...}' expressions -- so the set of valid names is known
    statically at registration, without waiting for runtime resolution.
    """
    if node.invoke_config is None:
        return
    for template in node.invoke_config.args:
        for match in _INVOKE_PLACEHOLDER_RE.finditer(template):
            name = match.group(1)
            if name not in node.input_map:
                errors.append(
                    f"node '{node.id}': 'invoke.args' template {template!r} "
                    f"references '{{{name}}}', which is not a key declared in "
                    f"this node's 'input' map; 'invoke.args' placeholders "
                    f"interpolate only from the node's own resolved 'input' "
                    f"keys, never '${{...}}' expressions; declared input keys: "
                    f"{sorted(node.input_map)}"
                )


def _validate_declared_input_binding(
    node: PipelineNode, workspace_root: Path, errors: list[str]
) -> None:
    """Refuse at startup a node whose wiring omits a contract-declared input.

    REQ-PIPELINE-070: a contract's ``input`` field is the parameter name the
    workflow implementation receives, not an inert label -- a node wiring
    that contract must supply its value under that exact key in its
    pipeline-YAML ``input:`` map. A contract that declares no input name
    imposes no requirement here, so an existing single-input pipeline needs
    no edit (AC-003); a node with no ``contract`` (e.g. an inline-prompt
    agent) is unaffected.

    REQ-PIPELINE-053: a typed ``input`` schema generalizes the single legacy
    name to any number of declared keys (``contract.input_schema``). A key
    whose parsed :class:`~artalized_pipeline.output_schema.OutputField`
    declares ``required: False`` imposes no wiring requirement here, mirroring
    how ``validate_outputs`` treats a non-required output key -- only keys
    left at the default ``required: True`` (or the legacy bare-string name,
    which is always effectively required) must appear in the node's
    ``input_map``.

    Loads the contract the same way :func:`_resolve_node_output_schema`
    already does for output typing (:func:`binding.load_contract`). Whether a
    contract file must exist at all is a separate, pre-existing concern this
    check does not own: a contract that fails to load is silently skipped
    here so this new check never becomes the first thing to demand a
    ``contract.json`` for a node whose contract was never required to have
    one before REQ-PIPELINE-070.
    """
    if node.type not in (NodeType.AGENT, NodeType.AGENT_ROUTER) or not node.contract:
        return
    try:
        contract = load_contract(workspace_root, node.contract)
    except BindingValidationError:
        return
    declared_names = (
        sorted(name for name, spec_field in contract.input_schema.items() if spec_field.required)
        if contract.input_schema
        else ([contract.input] if contract.input else [])
    )
    for name in declared_names:
        if name not in node.input_map:
            errors.append(
                f"node '{node.id}': contract '{node.contract}' declares input "
                f"'{name}', but the node's input map does not supply "
                f"a value under that key"
            )


def _validate_input_type_compatibility(
    node: PipelineNode,
    node_by_id: dict[str, PipelineNode],
    workspace_root: Path,
    errors: list[str],
) -> None:
    """Reject a startup wiring whose producer/consumer types are incompatible.

    REQ-PIPELINE-053 AC-002/AC-003: for every ``${nodes.<id>.<channel>}`` edge
    where the consumer's contract declares a typed input for the wired
    parameter AND the producer declares a type for the referenced output
    channel, verify :func:`types_compatible` accepts the pairing.

    Only a pure single-expression wiring (the whole ``input:`` value is
    exactly one ``${nodes.<id>.<key>}`` token, no surrounding literal text)
    is checked -- a value interpolated into a larger string is always
    resolved to a string at runtime regardless of the producer's declared
    type, so no static type claim about it would be meaningful. An unknown
    upstream node, or a producer channel with no declared type (including the
    implicit opaque ``output`` channel), is skipped rather than failed
    (AC-004) -- both cases are reported, if at all, by other checks in this
    same validation pass.
    """
    if node.type not in (NodeType.AGENT, NodeType.AGENT_ROUTER) or not node.contract:
        return
    try:
        contract = load_contract(workspace_root, node.contract)
    except BindingValidationError:
        return
    if not contract.input_schema:
        return

    for param, consumer_field in contract.input_schema.items():
        expr = node.input_map.get(param)
        if expr is None:
            continue  # missing-binding case: reported by the sibling check above.

        expressions = _extract_expressions(expr)
        if len(expressions) != 1 or expr != "${" + expressions[0] + "}":
            continue  # not a pure node-ref; no single producer type to compare.

        body = expressions[0]
        if not body.startswith("nodes."):
            continue
        rest = body[len("nodes.") :]
        dot = rest.find(".")
        if dot == -1:
            continue
        ref_node_id = rest[:dot]
        output_key = rest[dot + 1 :]

        upstream = node_by_id.get(ref_node_id)
        if upstream is None:
            continue  # unknown-node case: reported by _validate_input_map_refs.

        producer_schema = _resolve_node_output_schema(upstream, workspace_root)
        producer_field = producer_schema.get(output_key)
        if producer_field is None:
            continue  # untyped producer channel: skip, not fail (AC-004).

        if not types_compatible(producer_field.type, consumer_field.type):
            errors.append(
                f"node '{node.id}': param '{param}' wires "
                f"'${{nodes.{ref_node_id}.{output_key}}}' (type "
                f"'{producer_field.type}') into contract '{node.contract}' "
                f"input '{param}' (type '{consumer_field.type}'), which is "
                f"an incompatible type pairing"
            )


def _pack_address_error(
    owner: str, field_name: str, address: str, workspace_root: Path
) -> str | None:
    """Return why a pack-addressed ``script:``/``command:`` value resolves nowhere, else ``None``.

    Only the pack-addressed form -- `<pack-name>:<relative/path>` -- is checked, because only
    that form is unambiguous: the pack-name character class a pack address requires is narrower
    than what an inline shell body's own colons (a URL scheme, a `docker run -p 8080:8080`) can
    produce, so a shell body is never misread as one. *owner* names the declaring node or block.
    """
    split = split_pack_address(address) if address else None
    if split is None or resolve_pack_address(workspace_root, address) is not None:
        return None
    pack, relative = split
    return (
        f"{owner}: {field_name} {_describe_missing_pack_artifact(workspace_root, pack, *relative)}"
    )


def _validate_pack_script_reference(
    node: PipelineNode, workspace_root: Path, errors: list[str]
) -> None:
    """Refuse at startup a ``script:``/``command:`` that addresses a pack but resolves nowhere.

    Without this check the address falls through to the runner, which cannot
    tell an unresolved reference from an inline body and hands it to `/bin/sh`,
    producing a mid-run exit 127 that names neither the pack nor the artifact --
    the exact failure mode AC-005 exists to move to startup.
    """
    field_name, address = ("script", node.script) if node.script else ("command", node.command)
    problem = _pack_address_error(f"node '{node.id}'", field_name, address or "", workspace_root)
    if problem is not None:
        errors.append(problem)


def _validate_state_probe_config(
    config: PipelineConfig, workspace_root: Path, errors: list[str]
) -> None:
    """Validate the optional pipeline-level ``state_probe:`` block (REQ-PIPELINE-136 AC-004).

    Exactly one of ``script`` and ``command`` is required and a pack address in it must
    resolve, checked by the helper a ``script`` node uses. Each error names the pipeline.
    """
    probe = config.state_probe
    if probe is None:
        return
    owner = f"pipeline '{config.id}': state_probe"
    if probe.script and probe.command:
        errors.append(f"{owner}: declare exactly one of 'script' and 'command', not both")
        return
    if not probe.script and not probe.command:
        errors.append(f"{owner}: exactly one of 'script' and 'command' is required")
        return
    field_name, address = ("script", probe.script) if probe.script else ("command", probe.command)
    problem = _pack_address_error(owner, field_name, address or "", workspace_root)
    if problem is not None:
        errors.append(problem)


def _validate_script_interpreter_target(
    node: PipelineNode, workspace_root: Path, errors: list[str]
) -> None:
    """Refuse ``interpreter:`` on an inline ``script:`` body (REQ-PIPELINE-139).

    A pack address that resolves nowhere is left to ``_validate_pack_script_reference``.
    """
    if node.interpreter is None or not node.script:
        return
    if split_pack_address(node.script) is not None:
        return
    if script_file(workspace_root, node.script) is not None:
        return
    errors.append(
        f"node '{node.id}': 'interpreter' is not valid on an inline 'script:' body; "
        f"only a script file has an interpreter to replace"
    )


def _validate_platform_imports(
    config: PipelineConfig,
    workspace_root: Path,
    sandbox_enforced: bool,
    errors: list[str],
    probes: ProbeCache,
    visited: set[Path],
    pipeline_path: Path,
    db_path: Path | None,
    nested_pipeline: str | None = None,
    runtime_config: dict[str, str] | None = None,
    run_config: RunConfigContext | None = None,
    binding_profile: str = "default",
    repositories: RunRepositories | None = None,
    main_tree: list[PipelineConfig] | None = None,
    owner_links: tuple[OwnerLink, ...] = (),
) -> None:
    """Refuse a script file whose interpreter cannot import the platform it imports.

    REQ-PIPELINE-139. Subpipelines are walked here because their own startup validation
    only runs once the invoking node is reached, which is after the run started. A node a
    falsy ``when:`` gate prunes never dispatches and is skipped.

    REQ-PIPELINE-141: the walk also resolves each subpipeline's config settings for the run
    (so the root run snapshots the workspace values of every pack in its tree at its start,
    and a subpipeline's pruned nodes follow the run's values, not the defaults) and refuses a
    ``when:`` literal outside a sourced setting's allowed values there rather than at its start.

    REQ-PIPELINE-156: each subpipeline the walk loads is appended to *main_tree* when given, so
    the repair-tree snapshot reads the run's main tree without walking it again.
    """
    skipped = _startup_gate_skipped_node_ids(config, workspace_root, runtime_config)
    owner = f"pipeline '{nested_pipeline}': " if nested_pipeline else ""
    pipeline_pack = pack_of_pipeline_path(workspace_root, pipeline_path)
    for node in config.nodes:
        if node.id in skipped:
            continue
        if node.type == NodeType.SCRIPT and node.script and node.interpreter is None:
            refusal = platform_import_refusal(
                node,
                workspace_root,
                sandbox_enforced,
                probes,
                db_path=db_path,
                pipeline_pack=pipeline_pack,
                repository_access=node_repository_access(config, node),
            )
            if refusal is not None:
                errors.append(f"{owner}{refusal}")
        elif node.type == NodeType.PIPELINE and node.pipeline_node_config:
            name = node.pipeline_node_config.name
            path = _resolve_pipeline_path(workspace_root, name)
            if path is None or path.resolve() in visited:
                continue
            visited.add(path.resolve())
            try:
                nested = load_pipeline_config(path, workspace_root=workspace_root)
            except (OSError, ValueError, PipelineStartupError):
                continue  # reported by the nested-pipeline checks
            nested_runtime_config = _prepare_nested_config(
                nested,
                path,
                workspace_root,
                run_config,
                config,
                runtime_config,
                errors,
                f"pipeline '{name}': ",
                binding_profile,
                db_path,
                repositories=repositories,
                owner_links=owner_links,
            )
            if main_tree is not None:
                main_tree.append(nested)
            _validate_platform_imports(
                nested,
                workspace_root,
                sandbox_enforced,
                errors,
                probes,
                visited,
                path,
                db_path,
                name,
                runtime_config=nested_runtime_config,
                run_config=run_config,
                binding_profile=binding_profile,
                repositories=repositories,
                main_tree=main_tree,
                owner_links=owner_links,
            )


@dataclass(frozen=True)
class _StepWithoutLogin:
    """An AI step that has no login to use, by its path through the called pipelines."""

    path: str
    remedy: str


def _find_step_without_login(
    config: PipelineConfig,
    workspace_root: Path,
    pipeline_path: Path,
    run_config: RunConfigContext,
    *,
    pipeline_id: str,
    run_id: str | None,
    db_path: Path | None,
    owner_links: tuple[OwnerLink, ...],
) -> _StepWithoutLogin | None:
    """The first AI step this run may reach that has no login to use, or None.

    Whether a login is reachable is the same for all steps of one pack, so it is asked once per
    assistant and pack. A step that a falsy ``when:`` gate prunes needs none, and neither does
    one that calls the Messages API with a key.
    """
    answers: dict[tuple[str, str], str | None] = {}

    def missing_login(ai_tool: str, step_pack: str) -> str | None:
        key = (ai_tool, step_pack)
        if key not in answers:
            answers[key] = (
                get_backend(ai_tool).missing_login_at_run_start(
                    pipeline_id=pipeline_id,
                    db_path=db_path,
                    run_id=run_id,
                    workspace_root=workspace_root,
                    step_pack=step_pack,
                )
                if ai_tool in registered_backend_names()
                else None
            )
        return answers[key]

    project_config = load_project_config(workspace_root)
    visited = {pipeline_path.resolve()}
    pending = [(config, pipeline_path, "")]
    while pending:
        current, current_path, owner = pending.pop(0)
        runtime_config = _run_scope_config(current)
        step_pack = pack_of_pipeline_path(workspace_root, current_path) or NO_PACK
        pruned: set[str] | None = None
        for node in current.nodes:
            missing = (
                missing_login(current.ai_tool or "", step_pack)
                if node.type in _LLM_INVOKING_NODE_TYPES and not _calls_messages_api(node)
                else None
            )
            if missing is None and node.type != NodeType.PIPELINE:
                continue
            if pruned is None:
                pruned = (
                    _when_skipped_node_ids(current, project_config, runtime_config)
                    if any(other.when is not None for other in current.nodes)
                    else set()
                )
            if node.id in pruned:
                continue
            if missing is not None:
                return _StepWithoutLogin(f"{owner}{node.id}", missing)
            if node.pipeline_node_config:
                path = _resolve_pipeline_path(workspace_root, node.pipeline_node_config.name)
                if path is None or path.resolve() in visited:
                    continue
                visited.add(path.resolve())
                nested = load_pipeline_config(path, workspace_root=workspace_root)
                _prepare_nested_config(
                    nested,
                    path,
                    workspace_root,
                    run_config,
                    current,
                    runtime_config,
                    [],
                    "",
                    config.binding_profile,
                    db_path,
                    owner_links=owner_links,
                )
                pending.append((nested, path, f"{owner}{node.id}/"))
    return None


def _refuse_run_without_assistant_login(
    config: PipelineConfig,
    workspace_root: Path,
    pipeline_path: Path,
    run_config: RunConfigContext,
    *,
    pipeline_id: str,
    run_id: str,
    db_path: Path | None,
    owner_links: tuple[OwnerLink, ...],
) -> None:
    """Refuse a new run whose AI steps have no login to use, before any node runs.

    Every run starts here, whoever asked for it. The check at a step's own start still covers
    a login that goes away during the run.

    Raises:
        PipelineStartupError: A step that may run needs a login this run cannot reach.
    """
    step = _find_step_without_login(
        config,
        workspace_root,
        pipeline_path,
        run_config,
        pipeline_id=pipeline_id,
        run_id=run_id,
        db_path=db_path,
        owner_links=owner_links,
    )
    if step is not None:
        _raise_startup_errors(
            [
                StartupIssue(
                    f"{ASSISTANT_LOGIN_MISSING_MARKER} AI step '{step.path}' has no Claude login "
                    f"to use, so no step was started",
                    step.remedy,
                )
            ]
        )


def _is_first_entry_of_new_run(identity_store: IdentityStore, run_id: str) -> bool:
    """Whether *run_id* has no result yet, neither its own nor one it takes over.

    A resumed run or a continuation may have its AI steps behind it, so only the check at a
    step's own start applies to it.
    """
    run = identity_store.get_run(run_id) or {}
    return not run.get("is_continuation") and not identity_store.list_node_runs(run_id)


def _calls_messages_api(node: PipelineNode) -> bool:
    """Whether *node* is a single-shot step with an API key, which uses no Claude Code login."""
    return node.single_shot and resolve_messages_api_key() is not None


def _unvalidated_ai_tool(
    config: PipelineConfig, path: Path, workspace_root: Path, binding_profile: str
) -> str:
    """The backend *config* resolves under *binding_profile*, empty when it needs none or has none."""
    ai_tool: str | None = None
    if _pipeline_requires_binding(config):
        ai_tool = resolve_ai_tool(
            workspace_root, config.id, binding_profile, pack_of_pipeline_path(workspace_root, path)
        )
    return ai_tool or ""


def _prepare_nested_config(
    nested: PipelineConfig,
    path: Path,
    workspace_root: Path,
    run_config: RunConfigContext | None,
    parent: PipelineConfig,
    parent_runtime_config: dict[str, str] | None,
    errors: list[str],
    owner: str,
    binding_profile: str,
    db_path: Path | None = None,
    repositories: RunRepositories | None = None,
    owner_links: tuple[OwnerLink, ...] = (),
) -> dict[str, str] | None:
    """Give a subpipeline its pack's ``config_sources`` and, for a run, its resolved settings (REQ-PIPELINE-141).

    Returns the values the subpipeline's gates are evaluated against, or ``None`` outside a run
    (defaults stand in). A ``when:`` literal outside an allowed value, or a setting that cannot
    resolve, is appended to *errors* naming the subpipeline.
    """
    runtime_config: dict[str, str] | None = None
    nested.ai_tool = _unvalidated_ai_tool(nested, path, workspace_root, binding_profile)
    try:
        nested.config_sources = _load_pipeline_config_sources(workspace_root, path)
        nested.owner_links = owner_links
        nested.repository_access = _bind_run_repository_access(
            nested, path, workspace_root, db_path, repositories, errors
        )
        for node in nested.nodes:
            errors.extend(f"{owner}{problem}" for problem in _node_literal_problems(node, nested))
        if run_config is not None:
            inherited = {
                key: value
                for key, value in (parent_runtime_config or {}).items()
                if key in nested.declared_config
            }
            nested_context = replace(
                run_config,
                overrides={},
                inherited=inherited,
                inherited_origins={key: s.origin for key, s in parent.resolved_config.items()},
            )
            nested.resolved_config = _resolve_run_config(
                nested, nested_context, pipeline_reach_scope(workspace_root, nested)
            )
            runtime_config = _run_scope_config(nested)
    except PipelineStartupError as exc:
        errors.append(f"{owner}{exc}")
    return runtime_config


def _validate_script_reference(node: PipelineNode, workspace_root: Path, errors: list[str]) -> None:
    """Refuse at startup a script node whose ``reference:`` file resolves nowhere (REQ-PIPELINE-125 AC-001).

    The reference is resolved like a ``script:`` address. It is never read on a successful run,
    so a missing file would otherwise surface only when a repair needs it, which is too late.
    """
    if node.reference is None:
        return
    if resolve_pack_address(workspace_root, node.reference) is not None:
        return
    split = split_pack_address(node.reference)
    detail = (
        _describe_missing_pack_artifact(workspace_root, split[0], *split[1])
        if split is not None
        else f"'{node.reference}' does not exist in the workspace '{workspace_root}'"
    )
    errors.append(f"node '{node.id}': reference {detail}")


def _validate_default_isolation_supported(
    config: PipelineConfig, ai_nodes: list[PipelineNode], errors: list[str]
) -> None:
    """Refuse an undeclared pipeline on a real AI tool that cannot isolate (REQ-PIPELINE-117).

    Isolation is the default, so a pipeline that names no environment would
    silently load ambient context on such a tool. Stand-in tools (noop,
    scripted, mock, in-process SDKs) load nothing ambient, so they are
    exempt; an explicit ``isolated`` keeps its own per-invocation refusal.
    """
    if config.agent_environment_declared or not ai_nodes or not config.ai_tool:
        return
    if config.ai_tool not in registered_backend_names():
        return
    capabilities = get_backend(config.ai_tool).capabilities
    is_real_tool = capabilities.records_sessions and capabilities.execution == "subprocess"
    if is_real_tool and not capabilities.supports_session_control:
        errors.append(
            f"pipeline '{config.id}': ai_tool '{config.ai_tool}' cannot isolate agent nodes, "
            f"and the pipeline declares no 'agent_environment'; declare "
            f"'agent_environment: ambient' with an 'agent_environment_reason'"
        )


def _validate_agent_context(
    config: PipelineConfig, workspace_root: Path, errors: list[str]
) -> None:
    """Refuse ``mcp_servers``/``instruction_files`` that cannot take effect; resolve the rest.

    REQ-PIPELINE-085. On an ambient pipeline every declaration is inert -- the
    AI tool already loads everything ambient -- so each is refused, naming the
    pipeline or node. On an isolated pipeline, a real AI tool without session
    control cannot load them selectively and is refused per node; a stand-in
    tool (mock, noop, scripted) loads nothing at all and is left alone. For a
    session-control tool every effective declaration is resolved now, so an
    unconfigured server or an unmatched file stops the pipeline before it
    starts rather than at first dispatch.
    """
    ai_nodes = [node for node in config.nodes if node.type in AI_INVOKING_NODE_TYPES]
    _validate_default_isolation_supported(config, ai_nodes, errors)
    if config.agent_environment != AgentEnvironment.ISOLATED:
        for key in _AGENT_CONTEXT_FIELDS:
            if getattr(config, key) is not None:
                errors.append(
                    f"pipeline '{config.id}': '{key}' is only valid alongside "
                    f"'agent_environment: isolated'"
                )
            for node in ai_nodes:
                if getattr(node, key) is not None:
                    errors.append(
                        f"node '{node.id}': '{key}' is only valid alongside "
                        f"'agent_environment: isolated'"
                    )
        return
    if config.ai_tool not in registered_backend_names():
        return
    capabilities = get_backend(config.ai_tool).capabilities
    if not capabilities.records_sessions:
        return
    for node in ai_nodes:
        origin = effective_agent_context_origin(config, node)
        # A workspace default names no pipeline, so a backend that cannot load it
        # skips it; only a node or pipeline declaration is refused there.
        workspace_defaulted = {
            key for key, entry in origin.items() if entry["level"] == LEVEL_WORKSPACE
        }
        declarations = {
            "mcp_servers": effective_mcp_servers(config, node),
            "instruction_files": effective_instruction_files(config, node),
            "optional_instruction_files": effective_optional_instruction_files(config, node),
            "context_sources": effective_context_sources(config, node),
        }
        if not capabilities.supports_session_control:
            for key, declared in declarations.items():
                if declared is not None and key not in workspace_defaulted:
                    errors.append(
                        f"node '{node.id}': '{key}' is only valid for ai_tool 'claude'; "
                        f"ai_tool '{config.ai_tool}' cannot load it"
                    )
            continue
        scope = node_reach_scope(workspace_root, node_repository_access(config, node))
        for key, declared in declarations.items():
            # Presets resolve leniently at dispatch; their names were checked at parse.
            if not declared or key == "context_sources":
                continue
            try:
                _check_declared_agent_context(key, declared, scope)
            except AgentContextError as exc:
                source = (
                    f" (workspace default {workspace_agent_context_display_path(workspace_root)})"
                    if key in workspace_defaulted
                    else ""
                )
                errors.append(f"node '{node.id}': {exc}{source}")


def _check_declared_agent_context(key: str, declared: tuple[str, ...], scope: ReachScope) -> None:
    """Resolve one declared agent-context field now, so an unresolvable one stops the run before dispatch.

    ``mcp_servers`` needs only the workspace; the instruction-file fields need the node's reach.
    Lenient resolution (``optional_instruction_files``) refuses only an escaping spelling.

    Raises:
        AgentContextError: When the declaration cannot take effect.
        ValueError: For a field with no startup check, which is an engine defect.
    """
    if key == "mcp_servers":
        resolve_mcp_servers(declared, scope.workspace_root)
    elif key == "instruction_files":
        resolve_instruction_files(declared, scope)
    elif key == "optional_instruction_files":
        resolve_optional_instruction_files(declared, scope)
    else:
        raise ValueError(f"agent context field {key!r} has no startup check")


def _inherited_agent_context(
    config: PipelineConfig, node: PipelineNode
) -> dict[str, tuple[str, ...]]:
    """The pipeline-level agent-context fields and ``tools`` that ``node`` inherits.

    A field the node declares itself replaces the pipeline value, so it is not
    inherited and contributes nothing here (the node's own value is hashed with the node).
    """
    inherited: dict[str, tuple[str, ...]] = {}
    if node.type not in AI_INVOKING_NODE_TYPES:
        return inherited
    for key in (*_AGENT_CONTEXT_FIELDS, "tools"):
        pipeline_value = getattr(config, key, None)
        if pipeline_value is not None and getattr(node, key, None) is None:
            inherited[key] = pipeline_value
    # REQ-PIPELINE-124: a node that falls through to the workspace default
    # inherits it too, so a change to that file changes the node's hash.
    for key in WORKSPACE_DEFAULT_FIELDS:
        workspace_value = getattr(config, f"workspace_{key}", None)
        if (
            workspace_value is not None
            and getattr(config, key, None) is None
            and getattr(node, key, None) is None
        ):
            inherited[f"workspace_{key}"] = workspace_value
    return inherited


def _validate_prompt_file_reference(
    node: PipelineNode, workspace_root: Path, errors: list[str]
) -> None:
    """Refuse at startup an agent ``prompt_file:`` that resolves to no readable text.

    Resolution is the one ``script:`` uses (:func:`resolve_pack_address`): a
    `<pack>:<relative/path>` address through the pack's layers, anything else
    as a workspace-relative path. Unlike ``script:``, the value is always a
    file reference -- never an inline body -- so every form is checked, and the
    file must lie inside the workspace or the addressed pack
    (:func:`resolve_prompt_file`). A blank file is refused as an empty ``prompt:``
    is. The text a node runs with is read only when the node executes.
    """
    address = node.prompt_file
    if not address:
        return
    prompt_path = resolve_prompt_file(workspace_root, address)
    if prompt_path is not None:
        try:
            if not prompt_path.read_text(encoding="utf-8").strip():
                errors.append(f"node '{node.id}': prompt_file '{address}' is empty (empty-prompt)")
        except (OSError, UnicodeDecodeError) as exc:
            errors.append(f"node '{node.id}': prompt_file '{address}' cannot be read: {exc}")
        return
    split = split_pack_address(address)
    found = resolve_pack_address(workspace_root, address)
    if found is not None and found.is_file():
        detail = "resolves outside the workspace and the addressed pack"
    elif split is None:
        detail = "does not resolve to a file in the workspace"
    else:
        pack, relative = split
        detail = f"cannot be resolved: {_describe_missing_pack_artifact(workspace_root, pack, *relative)}"
    errors.append(f"node '{node.id}': prompt_file '{address}' {detail}")


_CONFIG_REFERENCE_RE = re.compile(r"^\$\{config\.([^${}\s]+)\}$")


def _validate_publish_branch_config_references(
    node: PipelineNode, config: PipelineConfig, errors: list[str]
) -> None:
    """Refuse a ``publish_branch`` that reads a ``${config.<id>}`` the pipeline does not declare (REQ-PIPELINE-144).

    The engine resolves the reference at dispatch from the run's resolved settings, so a typo
    would otherwise surface as an empty branch after the earlier work was paid for.
    """
    request = node.capabilities.publish_branch if node.capabilities is not None else None
    if request is None:
        return
    in_scope = settings_in_scope(config)
    for reference in (request.branch, *request.fallbacks):
        match = _CONFIG_REFERENCE_RE.match(reference)
        if match is not None and match.group(1) not in in_scope:
            errors.append(
                f"node '{node.id}': capabilities.publish_branch references '{reference}' but "
                f"'{match.group(1)}' is not declared in the pipeline's configuration file"
            )


def _validate_node_capabilities(node: PipelineNode, errors: list[str]) -> None:
    """Reject a capability declaration a node type cannot honour.

    A ``script`` node is confined to its workspace with no network and no host
    environment, so deterministic work that legitimately needs egress, a
    credential or a host executable has no way to ask: it may declare any
    capability kind.

    An ``agent`` node already holds network egress and its own executables
    through :func:`runner._agent_extension_policy`, but receives only the
    enumerated model-API credential injection. It may therefore declare
    ``credentials`` and ``repositories`` (REQ-PIPELINE-153, filesystem reach
    only) and nothing else: a ``network`` declaration would change nothing, and
    ``executables``, ``publish_branch`` and ``fetch_origin`` are script-only. A declaration that changes
    nothing is indistinguishable from one that was silently dropped, so both
    are rejected rather than accepted.

    Every other node type either invokes an AI tool without a per-node request
    surface (``agent_router``) or executes no extension code
    at all (``start``, ``watch``, ``pipeline``, ``fan-out``, ``merge``), so a
    declaration there is refused.
    """
    if node.capabilities is None:
        return
    if node.type is NodeType.SCRIPT:
        return
    if node.type is NodeType.AGENT:
        refused = [
            key
            for key, declared in (
                ("network", node.capabilities.network),
                ("executables", node.capabilities.executables),
                ("publish_branch", node.capabilities.publish_branch),
                ("fetch_origin", node.capabilities.fetch_origin),
                ("run_exercises", node.capabilities.run_exercises),
            )
            if declared
        ]
        for key in refused:
            reason = (
                "'network' is already granted to every agent execution"
                if key == "network"
                else f"'{key}' is script-only"
            )
            errors.append(
                f"node '{node.id}': an 'agent' node may declare only "
                f"'capabilities.credentials' and 'capabilities.repositories'; {reason}"
            )
        return
    errors.append(
        f"node '{node.id}': 'capabilities' is only declarable on 'script' nodes "
        f"(and, for 'credentials' and 'repositories' only, on 'agent' nodes); '{node.type.value}' nodes "
        f"either already hold the grants an AI tool invocation needs or execute no "
        f"extension code"
    )


def _validate_script_outputs_config(node: PipelineNode, errors: list[str]) -> None:
    """Validate semantic constraints on a script node's outputs block (AC-006).

    Checks performed:
    - ``mode: stdout`` must not use non-string pattern keys (AC-006 #1)
    - Reserved words ``success``/``failure`` must not appear as map keys outside
      ``mode: return_code`` (AC-006 #2)
    - The same output name must not appear more than once in the map values (AC-006 #3)
    - ``mode: output_file`` requires a non-empty ``expression`` field (AC-006 #4)
    - ``expression`` must not be declared with modes other than ``output_file`` (AC-006 #5)
    """
    cfg = node.outputs_config
    if cfg is None:
        return

    if cfg.mode == "stdout":
        for key in cfg.map:
            if not isinstance(key, str):
                errors.append(
                    f"node '{node.id}': 'outputs' mode 'stdout' requires string pattern "
                    f"keys; got {type(key).__name__} key {key!r}"
                )
        for key in cfg.map:
            if isinstance(key, str) and key in ("success", "failure"):
                errors.append(
                    f"node '{node.id}': 'outputs' reserved words 'success'/'failure' "
                    f"may only be used as keys in 'mode: return_code'; "
                    f"found '{key}' in 'mode: stdout'"
                )

    if cfg.mode in ("return_code", "output_file"):
        for key in cfg.map:
            # Non-string keys only occur when YAML parsed them as int/float
            # (e.g. `0: done`). Reject those.
            if not isinstance(key, str):
                errors.append(
                    f"node '{node.id}': 'outputs' map keys must be strings; "
                    f"got {type(key).__name__} key {key!r}"
                )
                continue
            # REQ-UI-023 feedback Bug #5: under `return_code` the runtime in
            # ``runner._match_return_code`` only selects keys that parse as an
            # integer literal (compared against the exit code) or the reserved
            # words ``success``/``failure``. Any other string is silently
            # unreachable — the branch never fires and the failure surface is
            # "this downstream path just never runs", which is invisible at
            # author time. Reject it at registration so externally-edited YAML
            # cannot smuggle a dead branch past the UI guard.
            if cfg.mode == "return_code" and key not in ("success", "failure"):
                try:
                    int(key)
                except ValueError:
                    errors.append(
                        f"node '{node.id}': 'outputs.map' key '{key}' is "
                        f"unreachable under mode 'return_code'; expected an "
                        f"integer literal exit code or the reserved word "
                        f"'success'/'failure'"
                    )

    if cfg.mode == "output_file":
        if cfg.expression is None:
            errors.append(
                f"node '{node.id}': 'outputs' mode 'output_file' requires a non-empty "
                f"'expression' field (JSONPath to evaluate against the output file)"
            )
    elif cfg.expression is not None:
        errors.append(
            f"node '{node.id}': 'outputs.expression' is only valid for "
            f"'mode: output_file'; found expression with 'mode: {cfg.mode}'"
        )

    seen_output_names: dict[str, str] = {}
    for key, output_name in cfg.map.items():
        if output_name in seen_output_names:
            errors.append(
                f"node '{node.id}': 'outputs.map' output name '{output_name}' "
                f"appears more than once (keys '{seen_output_names[output_name]}' "
                f"and '{key}' both map to it); each output name must be unique"
            )
        else:
            seen_output_names[output_name] = str(key)

    # The `default` output name shares the same output-name namespace as the map
    # values (both register a downstream channel). Re-declaring a map value as the
    # default is the same duplicate the UI editor rejects
    # (editor_pipeline.dart validateCrossRowInvariants), so the engine must reject
    # it too — otherwise a duplicate that the editor blocks can still ship past a
    # green suite (bug-001). A distinct default (the git-optimize pattern) is fine.
    if cfg.default is not None and cfg.default in seen_output_names:
        errors.append(
            f"node '{node.id}': 'outputs' output name '{cfg.default}' appears more "
            f"than once (map key '{seen_output_names[cfg.default]}' and 'default' "
            f"both declare it); each output name must be unique"
        )


def _validate_script_declared_outputs(
    node: PipelineNode,
    node_by_id: dict[str, PipelineNode],
    config: PipelineConfig,
    errors: list[str],
) -> None:
    """Validate that every declared output name is consumed and every reference resolves (AC-004).

    For a script node with an outputs block:
    - Every declared output name (map values + optional default) must appear in at least
      one downstream node's input_map as ``${nodes.<node_id>.<output_name>}``.
    - Every ``${nodes.<node_id>.<output_name>}`` reference to this node must resolve to
      a declared output name (checked from the consumer side in _validate_input_map_refs).
    """
    if not _node_has_outputs_config(node):
        return

    declared = _declared_output_names(node.outputs_config)
    if not declared:
        return

    referenced: set[str] = set()
    for other in config.nodes:
        for upstream_id, output_key in _extract_node_refs(
            other.input_map, other.additional_context
        ):
            if upstream_id == node.id:
                referenced.add(output_key)
        if other.merge_inputs:
            for mref in other.merge_inputs:
                if mref.is_upstream and mref.upstream_node == node.id and mref.output_channel:
                    referenced.add(mref.output_channel)

    # A channel the node's own conditional ending reads is consumed by that ending
    # (REQ-PIPELINE-127), so it needs no phantom downstream input.
    ending_condition = node.ends_run.when if node.ends_run is not None else None
    if ending_condition is not None:
        for read_name in (ending_condition.channel, ending_condition.output):
            if read_name is not None:
                referenced.add(read_name)

    for output_name in sorted(declared):
        if output_name not in referenced:
            errors.append(
                f"node '{node.id}': declared output '{output_name}' has no downstream "
                f"consumer; every declared output name must appear in at least one "
                f"downstream 'input' field as '{{nodes.{node.id}.{output_name}}}'"
            )


_UNKNOWN_MODEL_REMEDY = (
    "use one of haiku, sonnet, opus or add the alias to .artalized/llm_model_mapping.json"
)


def _validate_pipeline_model(
    config: PipelineConfig,
    model_mapping: dict[str, str],
    errors: list[str],
) -> None:
    """Refuse a pipeline-level ``model:`` that the model mapping cannot resolve."""
    if not config.model:
        return
    if config.model not in model_mapping:
        errors.append(
            StartupIssue(
                f"pipeline '{config.id}': model '{config.model}' is not among the platform "
                f"default tiers or the project overrides in .artalized/llm_model_mapping.json; "
                f"available: {sorted(model_mapping)} (field=model)",
                _UNKNOWN_MODEL_REMEDY,
            )
        )


def _warn_cross_model_session_continuation(
    config: PipelineConfig, node_by_id: Mapping[str, PipelineNode]
) -> None:
    """Warn per shared/fork node whose model differs from its base session's.

    Resuming a session on another model discards the prompt cache built on
    the base's model (REQ-PIPELINE-095 AC-006). A declared ``model_reason:``
    marks the switch as deliberate and silences the warning (AC-007).
    """
    if _detect_cycle(config):
        return
    for node in config.nodes:
        if node.context not in (ContextMode.SHARED, ContextMode.FORK):
            continue
        if node.type not in AI_INVOKING_NODE_TYPES or node.model_reason:
            continue
        base_id = _select_base_node_id(node, node_by_id)
        base = node_by_id.get(base_id) if base_id is not None else None
        if base is None:
            continue
        node_model = effective_model(node, config)
        base_model = effective_model(base, config)
        if node_model != base_model:
            print(
                f"warning: node '{node.id}' ({node.context.value}) runs on model "
                f"'{node_model}' but continues the session of node '{base.id}' on "
                f"model '{base_model}'; the base session's prompt cache is lost. "
                f"Declare 'model_reason:' if the switch is deliberate.",
                file=sys.stderr,
            )


def _validate_node_model(
    node: PipelineNode,
    model_mapping: dict[str, str],
    errors: list[str],
) -> None:
    declared = [("model", node.model)]
    if node.model_when is not None:
        declared.append(("model_when.model", node.model_when.model))
    for field_name, model in declared:
        if model and model not in model_mapping:
            errors.append(
                StartupIssue(
                    f"node '{node.id}': model '{model}' is not among the platform "
                    f"default tiers or the project overrides in .artalized/llm_model_mapping.json; "
                    f"available: {sorted(model_mapping)} (field={field_name})",
                    _UNKNOWN_MODEL_REMEDY,
                )
            )


def _validate_node_agent_dir(
    node: PipelineNode,
    workspace_root: Path,
    errors: list[str],
    *,
    pipeline_ai_tool: str = "",
) -> None:
    if node.type != NodeType.AGENT:
        return
    if not node.skill:
        return
    # The mock agent resolves skills via YAML scenario files, not workspace
    # agent directories — skip the directory check for mock pipelines. The
    # scripted ai_tool (e2e harness) resolves agent work from an in-process
    # fixture, so it skips the directory check for the same reason.
    if not resolve_backend_for_execution(pipeline_ai_tool).capabilities.requires_agent_directory:
        return
    try:
        validate_workflow_directory(workspace_root, node.skill)
    except ContractValidationError as exc:
        errors.append(f"node '{node.id}': {exc}")


# Execution fields a node bundle's `node.yaml` may declare that only the
# `prefab:` resolution path ever reads (`_load_prefab_fields`, merged into the
# raw node dict before parsing). A contract-plus-binding-resolved node never
# re-reads its bundle's `node.yaml` for these -- `runner.py` only reads the
# bundle's sibling `context.md` (`_load_node_bundle_context`) for prompt
# content -- so a bundle that still declares one is a silent no-op.
_BUNDLE_EXECUTION_FIELDS = ("model", "context")


def _validate_bundle_execution_fields(
    node: PipelineNode,
    workspace_root: Path,
    errors: list[str],
) -> None:
    """Refuse a contract-bound agent node whose bundle declares model/context.

    Only a ``prefab:`` node's bundle fields are honored (merged directly onto
    the pipeline node before parsing, see :func:`resolve_prefab_node`). A node
    that instead resolves through ``contract:`` plus a binding has both
    ``node.contract`` and ``node.skill`` populated by
    :func:`_resolve_contract_references`; its bundle ``node.yaml`` -- if the
    pack ships one -- is never read for ``model``/``context`` anywhere in the
    honored runtime path. A third-party pack author who still declares either
    field there would see it silently ignored, so this fails fast at startup
    instead (TRD "Fail Fast at Startup").

    Skips cleanly when the bundle has no ``node.yaml``, when it cannot be
    read, or when it does not parse to a mapping: an unreadable or missing
    bundle is already diagnosed by :func:`_validate_node_agent_dir`, and this
    validator must not become a second, differently-worded failure for the
    same cause.
    """
    if node.type != NodeType.AGENT:
        return
    if not node.contract or not node.skill:
        return
    try:
        bundle_path = node_artifact(workspace_root, node.skill, "node.yaml")
    except ContractValidationError:
        return
    if bundle_path is None:
        return
    try:
        with bundle_path.open() as f:
            bundle_data = yaml.safe_load(f)
    except OSError:
        return
    if not isinstance(bundle_data, dict):
        return
    for field_name in _BUNDLE_EXECUTION_FIELDS:
        if field_name not in bundle_data:
            continue
        errors.append(
            f"node '{node.id}': its node bundle '{bundle_path}' declares "
            f"'{field_name}', but this node resolves through contract "
            f"'{node.contract}' plus a binding, and only a 'prefab:' node "
            f"reads a bundle's execution fields — the declaration would be "
            f"silently ignored. Declare '{field_name}' on the pipeline node "
            f"itself, or remove it from the bundle."
        )


def _validate_operator_capability_policy(errors: list[str]) -> None:
    """Reject a malformed ``ARTALIZED_NODE_CAPABILITY_*`` setting at startup.

    :func:`node_capabilities.load_capability_policy` is read per script-node
    execution, because the env var IS the transport across the engine's
    subprocess boundary and a resolved object cannot be threaded there. That
    left an operator typo -- a misspelled policy mode, or a credential or
    executable name outside the platform allowlist -- surfacing mid-run,
    after earlier nodes had already mutated the workspace. Parsing it once
    here turns it into the startup refusal every other configuration error
    already is (Fail Fast at Startup); the per-execution read then cannot
    fail for a reason this would not already have caught.
    """
    try:
        load_capability_policy()
    except ValueError as exc:
        errors.append(f"operator capability policy: {exc}")


def _validate_watchdog_pipeline(
    watchdog: WatchdogConfig,
    workspace_root: Path,
    binding_profile: str,
    errors: list[str],
    repair_loads: RepairLoads,
) -> None:
    """Validate the repair pipeline a ``watchdog: {pipeline: ...}`` block binds.

    REQ-EXTENSION-084 AC-001: the pipeline must resolve, declare every input the
    engine passes it (`REPAIR_INPUT_NAMES`) and no input the engine cannot supply,
    resolve its binding profile, and carry no watchdog of its own, so a failing
    repair can never start another repair. Refused at startup (Fail Fast), never
    when the first node fails. The pipeline is read through *repair_loads*, the one
    load the declaration snapshot shares (REQ-PIPELINE-156).
    """
    name = watchdog.pipeline
    repair = repair_loads.load(name)
    if repair.path is None:
        errors.append(
            f"watchdog: repair pipeline '{name}' not found; "
            f"{describe_pipeline_reference_search(workspace_root, name)}"
        )
        return
    if repair.config is None:
        errors.append(f"watchdog: repair pipeline '{name}' cannot be loaded: {repair.error}")
        return
    nested = repair.config
    nested.pack = pack_of_pipeline_path(workspace_root, repair.path)
    missing = [input_name for input_name in REPAIR_INPUT_NAMES if input_name not in nested.inputs]
    if missing:
        errors.append(
            f"watchdog: repair pipeline '{name}' does not declare the repair inputs "
            f"{', '.join(missing)}"
        )
    unsupplied = sorted(_subpipeline_required_inputs(nested) - set(REPAIR_INPUT_NAMES))
    if unsupplied:
        errors.append(
            f"watchdog: repair pipeline '{name}' requires inputs the engine does not "
            f"supply: {', '.join(unsupplied)}"
        )
    if nested.watchdog is not None:
        errors.append(f"watchdog: repair pipeline '{name}' must not declare a watchdog of its own")
    _validate_nested_binding_profiles({"watchdog": nested}, workspace_root, binding_profile, errors)


def _validate_watchdog_integration(
    watchdog: WatchdogConfig,
    workspace_root: Path,
    binding_profile: str,
    errors: list[str],
) -> None:
    """Validate the integration pipeline a pipeline-bound watchdog hands a proven repair to.

    REQ-PIPELINE-123 AC-001: the server starts the integration pipeline with exactly one
    input, ``finding_path``, so the reference must be a ``<pack>:<id>`` that resolves and
    loads, declares that input, and requires nothing else. Refused at startup (Fail Fast)
    rather than when the first repair is proven. Unlike the repair pipeline it may carry a
    watchdog of its own: it runs as an independent run, not a nested recovery.
    """
    name = watchdog.integration
    if split_pack_address(name) is None:
        errors.append(f"watchdog: integration '{name}' must be a '<pack>:<id>' pipeline reference")
        return
    path = _resolve_pipeline_path(workspace_root, name)
    if path is None:
        errors.append(
            f"watchdog: integration pipeline '{name}' not found; "
            f"{describe_pipeline_reference_search(workspace_root, name)}"
        )
        return
    try:
        nested = load_pipeline_config(path, workspace_root=workspace_root)
    except PipelineStartupError as exc:
        errors.append(f"watchdog: integration pipeline '{name}' cannot be loaded: {exc}")
        return
    nested.pack = pack_of_pipeline_path(workspace_root, path)
    if INTEGRATION_FINDING_INPUT not in nested.inputs:
        errors.append(
            f"watchdog: integration pipeline '{name}' does not declare the "
            f"'{INTEGRATION_FINDING_INPUT}' input"
        )
    unsupplied = sorted(_subpipeline_required_inputs(nested) - {INTEGRATION_FINDING_INPUT})
    if unsupplied:
        errors.append(
            f"watchdog: integration pipeline '{name}' requires inputs the server does not "
            f"supply: {', '.join(unsupplied)}"
        )
    _validate_nested_binding_profiles(
        {"watchdog integration": nested}, workspace_root, binding_profile, errors
    )


def _validate_schedule_config(config: PipelineConfig, errors: list[str]) -> None:
    """Validate the optional pipeline-level ``schedule:`` block's cron expression.

    The server registers the declared schedule with its scheduler, so a malformed expression
    must refuse the pipeline at startup (TRD "Fail Fast at Startup") instead of leaving a
    pipeline that never fires.
    """
    if config.schedule is None:
        return
    try:
        validate_cron(config.schedule.cron)
    except ValueError as exc:
        errors.append(f"schedule: 'cron' is not a valid 5-field cron expression: {exc}")


def _absent_repair_pack(
    config: PipelineConfig, watchdog: WatchdogConfig, workspace_root: Path
) -> str | None:
    """The pack a generated *config*'s repair pipeline names when the workspace does not carry it, else ``None`` (REQ-EXTENSION-085)."""
    address = split_pack_address(watchdog.pipeline)
    if (
        config.provenance is None
        or address is None
        or _resolve_pipeline_path(workspace_root, watchdog.pipeline) is not None
        or address[0] in list_pack_names(workspace_root)
    ):
        return None
    return address[0]


def _deactivate_watchdog_when_pack_absent(
    config: PipelineConfig, watchdog: WatchdogConfig, workspace_root: Path
) -> bool:
    """Warn and switch the watchdog off when the pack its repair pipeline names is not in the workspace.

    REQ-EXTENSION-085: every pipeline a generating extension emits may bind a repair pipeline from
    a pack of the extension's own repository, a pack with its own repository that a workspace may legitimately not carry.
    Self-repair is an optional recovery path, so its absence must not stop a pipeline from
    starting: like the provenance backport handler (`_validate_provenance_handler`), the engine
    warns, and the watchdog stays inactive for this run. A pack that is present but has no
    resolvable repair pipeline is still a startup error, reported by `_validate_watchdog_pipeline`.

    Only a generated pipeline (one that records its provenance) gets this leniency: in a
    hand-authored pipeline a misspelled pack name must still fail at startup rather than
    silently remove self-repair. Unlike the pure validators beside it, this one also disables
    the declared watchdog on the config it is given, which is a per-load object.
    """
    pack_name = _absent_repair_pack(config, watchdog, workspace_root)
    if pack_name is None:
        return False
    logger.warning(
        "pipeline '%s': watchdog repair pipeline '%s' is not available because pack '%s' is not "
        "present in this workspace; the watchdog is inactive for this run",
        config.id,
        watchdog.pipeline,
        pack_name,
    )
    watchdog.enabled = False
    watchdog.inactive_reason = WATCHDOG_INACTIVE_PACK_ABSENT
    return True


def _validate_watchdog_config(
    config: PipelineConfig,
    workspace_root: Path,
    errors: list[str],
    binding_profile: str,
    repair_loads: RepairLoads,
) -> None:
    """Validate the optional pipeline-level Agent Watchdog `watchdog:` block.

    REQ-PIPELINE-060 AC-001: the block validates at startup -- as
    `schedule:` does -- so a bad recovery-skill binding fails fast (TRD "Fail
    Fast at Startup") instead of surfacing only when a node first fails
    mid-run. "At most one watchdog is active per run" holds structurally:
    `watchdog:` is a single optional block, not a list, so a pipeline can
    never declare more than one.

    This is the Agent Watchdog (run-failure recovery), distinct from the
    unrelated `watch:`-node condition monitor the codebase calls the "server
    watchdog" elsewhere.

    REQ-PIPELINE-063 AC-004: `max_attempts`/`max_budget` are validated here
    too, alongside `skill` -- a malformed cap is a startup configuration
    error, never surfaced only when a node first fails mid-run. `bool` is
    excluded explicitly even though it is a `int` subclass in Python (``True
    == 1`` would otherwise silently pass as a valid cap).
    """
    watchdog = config.watchdog
    if watchdog is None:
        return
    max_attempts = watchdog.max_attempts
    if isinstance(max_attempts, bool) or not isinstance(max_attempts, int) or max_attempts < 1:
        errors.append(f"watchdog: 'max_attempts' must be a positive integer (got {max_attempts!r})")
    max_budget = watchdog.max_budget
    if max_budget is not None and (
        isinstance(max_budget, bool) or not isinstance(max_budget, int) or max_budget <= 0
    ):
        errors.append(
            f"watchdog: 'max_budget' must be a positive integer or null (got {max_budget!r})"
        )
    if watchdog.skill and watchdog.pipeline:
        errors.append("watchdog: declare exactly one of 'skill' and 'pipeline', not both")
        return
    if watchdog.pipeline:
        if _deactivate_watchdog_when_pack_absent(config, watchdog, workspace_root):
            return
        _validate_watchdog_pipeline(watchdog, workspace_root, binding_profile, errors, repair_loads)
        if watchdog.integration:
            _validate_watchdog_integration(watchdog, workspace_root, binding_profile, errors)
        return
    if watchdog.integration:
        errors.append(
            "watchdog: 'integration' needs a 'pipeline' binding; a 'skill' binding writes no "
            "repair finding"
        )
    if not watchdog.skill:
        errors.append(
            "watchdog: exactly one of 'skill' (the bound recovery skill) and 'pipeline' "
            "(the bound repair pipeline) is required"
        )
        return
    if not resolve_backend_for_execution(config.ai_tool).capabilities.requires_agent_directory:
        # Mirrors `_validate_node_agent_dir`: mock/scripted pipelines resolve
        # skills from in-process fixtures, not workspace agent directories.
        return
    try:
        validate_workflow_directory(workspace_root, watchdog.skill)
    except ContractValidationError as exc:
        errors.append(f"watchdog: {exc}")


def _validate_fan_out_arity(
    node: PipelineNode,
    engine_config: EngineConfig,
    errors: list[str],
) -> None:
    """Reject fan-out nodes whose items list exceeds the configured cap.

    Implements the AC-006 load-time arity gate (REQ-PIPELINE-012). The check
    runs against every fan-out node so the operator sees every offender in
    one validation pass.
    """
    if node.type != NodeType.FAN_OUT or not node.fan_out_config:
        return
    if node.fan_out_config.dynamic:
        # REQ-PIPELINE-017: N is unknown at startup for dynamic fan-out; the
        # arity cap is enforced at runtime once the upstream output resolves.
        return
    arity = len(node.fan_out_config.items)
    if arity > engine_config.max_fan_out_arity:
        errors.append(
            f"node '{node.id}': 'fan-out' arity {arity} exceeds max fan-out arity "
            f"{engine_config.max_fan_out_arity} (configurable via "
            f"ARTALIZED_MAX_FAN_OUT_ARITY)"
        )


def _validate_merge_upstream(
    node: PipelineNode,
    node_by_id: dict[str, PipelineNode],
    errors: list[str],
) -> None:
    """Require merge nodes to be downstream of a fan-out (single-input form) or to
    declare a 'converge' list (multi-input form for agent_router-branch convergence).

    Single-input form (``input: <fan-out>.output``): synchronization barrier —
    waits for all N fan-out instances. The upstream must be a fan-out.

    Multi-input form (``converge: [...]``): convergence join — fires on the first
    arriving input. Used after agent_router-branch splits where exactly one branch
    executes. At least one listed upstream must be an agent_router-node output channel.
    """
    if node.type != NodeType.MERGE:
        return
    if node.merge_inputs is not None:
        # Validate each converge entry individually: check unknown nodes and
        # invalid output channels before applying the agent_router-branch check.
        for i, mref in enumerate(node.merge_inputs):
            if not mref.is_upstream:
                errors.append(
                    f"node '{node.id}': 'converge' entry {i} must be an upstream reference "
                    f"('<node>.<channel>'); got a named literal"
                )
                continue
            upstream = node_by_id.get(mref.upstream_node)
            if upstream is None:
                errors.append(
                    f"node '{node.id}': 'converge' entry {i} references unknown node "
                    f"'{mref.upstream_node}'"
                )
            elif upstream.type == NodeType.AGENT_ROUTER:
                pass  # agent_router node channels are dynamic branch keys — no static check
            elif _node_has_outputs_config(upstream):
                declared = _declared_output_names(upstream.outputs_config)
                if mref.output_channel not in declared:
                    errors.append(
                        f"node '{node.id}': 'converge' entry {i} upstream '{upstream.id}' "
                        f"does not declare output '{mref.output_channel}'; declared outputs: "
                        f"{sorted(declared)}"
                    )
            elif _script_declared_output_names(upstream) is not None:
                # REQ-PIPELINE-034 AC-010: no implicit 'output' fallback.
                declared = _script_declared_output_names(upstream)
                if mref.output_channel not in declared:
                    errors.append(
                        f"node '{node.id}': 'converge' entry {i} upstream "
                        f"'{upstream.id}' declares no output "
                        f"'{mref.output_channel}'; the implicit "
                        f"'{DEFAULT_OUTPUT_CHANNEL}' channel is not available "
                        f"for 'script' nodes "
                        f"(REQ-PIPELINE-034 AC-010); declared outputs: "
                        f"{sorted(declared)}"
                    )
            elif mref.output_channel != DEFAULT_OUTPUT_CHANNEL:
                errors.append(
                    f"node '{node.id}': 'converge' entry {i} upstream '{upstream.id}' "
                    f"has no output channel '{mref.output_channel}'; only "
                    f"'{DEFAULT_OUTPUT_CHANNEL}' is available for type '{upstream.type.value}'"
                )

        def _is_from_agent_router_branch(n: PipelineNode) -> bool:
            """True when n is a branching node or its direct input comes from one."""
            if n.type == NodeType.AGENT_ROUTER or _node_has_outputs_config(n):
                return True
            upstream_ids = _upstream_node_ids(n)
            for uid in upstream_ids:
                parent = node_by_id.get(uid)
                if parent is not None and (
                    parent.type == NodeType.AGENT_ROUTER or _node_has_outputs_config(parent)
                ):
                    return True
            return False

        upstream_nodes = [
            node_by_id.get(ref.upstream_node)
            for ref in node.merge_inputs
            if ref.is_upstream and ref.upstream_node
        ]
        has_agent_router_upstream = any(
            u is not None and _is_from_agent_router_branch(u) for u in upstream_nodes
        )
        if not has_agent_router_upstream:
            errors.append(
                f"node '{node.id}': 'merge' node with 'converge' list must have "
                f"at least one upstream from an 'agent_router' node output channel"
            )
        return
    if not _has_input(node):
        return  # the missing-input case is reported by _validate_node_type_fields
    # REQ-PIPELINE-031 AC-002: a single-input merge closes a fan-out region and
    # may sit downstream of the region's interior nodes, not only directly on the
    # fan-out. Accept any merge that is transitively downstream of a fan-out;
    # reject a merge with no fan-out ancestor at all.
    for upstream_id in _upstream_node_ids(node):
        if node_by_id.get(upstream_id) is None:
            return  # unknown-upstream case reported by _validate_input_map_refs
    if not _has_fan_out_ancestor(node, node_by_id):
        errors.append(
            f"node '{node.id}': 'merge' node must be downstream of a 'fan-out'; "
            f"use 'converge: [...]' for agent_router-branch convergence"
        )


# Node types that may appear inside a fan-out region's interior
# (REQ-PIPELINE-031, extended by REQ-PIPELINE-062 AC-001/AC-002). ``pipeline``
# and ``agent`` interior nodes execute once per branch, scoped to that
# branch's ``${item.*}`` iteration value; ``agent_router``/``watch``/``start`` remain
# out of scope.
_FAN_OUT_REGION_INTERIOR_TYPES: frozenset[NodeType] = frozenset(
    {
        NodeType.SCRIPT,
        NodeType.FAN_OUT,
        NodeType.MERGE,
        NodeType.PIPELINE,
        NodeType.AGENT,
    }
)


def _validate_fan_out_region_members(
    config: PipelineConfig,
    node_by_id: dict[str, PipelineNode],
    errors: list[str],
) -> None:
    """Reject unsupported node types inside a fan-out region (REQ-PIPELINE-031).

    The engine executes ``script``/``pipeline``/
    ``agent`` interior nodes and nested ``fan-out``/``merge`` per branch
    (REQ-PIPELINE-062 AC-001/AC-002 lifted the earlier ``pipeline``/``agent``
    exclusions). ``agent_router``/``watch``/``start`` remain out of scope. Each node
    is reported once, keyed to its innermost region.
    """
    for node in config.nodes:
        if _innermost_region_for(node.id, config.fan_out_regions) is None:
            continue
        if node.type in _FAN_OUT_REGION_INTERIOR_TYPES:
            continue
        errors.append(
            f"node '{node.id}': node type '{node.type.value}' is not "
            f"supported inside a fan-out region; a fan-out region "
            f"(REQ-PIPELINE-031) supports 'script', "
            f"'pipeline', 'agent', nested 'fan-out', and 'merge' interior "
            f"nodes"
        )


def _validate_fan_out_aggregation_refs(
    node: PipelineNode,
    node_by_id: dict[str, PipelineNode],
    config: PipelineConfig,
    errors: list[str],
) -> None:
    """Validate a fan-out's ``outputs:`` aggregation references (REQ-PIPELINE-031 AC-001).

    Each aggregated reference must point at an inner node inside the fan-out's
    region and a valid output channel of that node. A fan-out declaring
    aggregation must be closed by a merge so its aggregated output has a defined
    consumer boundary. Aggregated names may not end in ``_errors`` — that suffix
    is reserved for the parallel error list under ``policy: partial_success``.
    """
    if node.type != NodeType.FAN_OUT or not node.fan_out_config:
        return
    aggregated = node.fan_out_config.aggregated_outputs
    if not aggregated:
        return
    region = config.fan_out_regions.get(node.id)
    if region is None:
        return  # regions not computed (cycle) — reported separately
    if region.merge_id is None:
        errors.append(
            f"node '{node.id}': 'fan-out' declares 'outputs' aggregation but has "
            f"no closing 'merge'; a fan-out with aggregated outputs must be closed "
            f"by a merge so its aggregated output has a defined consumer boundary"
        )
        return
    interior = set(region.interior_ids)
    for agg_name, ref in aggregated.items():
        if agg_name.endswith("_errors"):
            errors.append(
                f"node '{node.id}': 'fan-out' aggregated output '{agg_name}' must "
                f"not end with '_errors' — that suffix is reserved for the parallel "
                f"error list produced under 'policy: partial_success'"
            )
        inner = node_by_id.get(ref.inner_node_id)
        if inner is None:
            errors.append(
                f"node '{node.id}': 'fan-out' aggregated output '{agg_name}' "
                f"references unknown node '{ref.inner_node_id}'"
            )
            continue
        if ref.inner_node_id not in interior:
            errors.append(
                f"node '{node.id}': 'fan-out' aggregated output '{agg_name}' "
                f"references '{ref.inner_node_id}', which is not inside this "
                f"fan-out's region (the nodes between the fan-out and its merge)"
            )
            continue
        _validate_aggregation_output_channel(node, agg_name, inner, ref.output_key, errors)


def _validate_aggregation_output_channel(
    fanout: PipelineNode,
    agg_name: str,
    inner: PipelineNode,
    output_key: str,
    errors: list[str],
) -> None:
    """Validate that *output_key* is a real output channel of the *inner* node."""
    if inner.type == NodeType.FAN_OUT and inner.fan_out_config:
        declared = set(inner.fan_out_config.aggregated_outputs)
        if output_key not in declared:
            errors.append(
                f"node '{fanout.id}': aggregated output '{agg_name}' references "
                f"'${{nodes.{inner.id}.{output_key}}}' but nested fan-out "
                f"'{inner.id}' does not declare aggregated output '{output_key}'; "
                f"declared: {sorted(declared)}"
            )
        return
    if _node_has_outputs_config(inner):
        declared = _declared_output_names(inner.outputs_config) | _typed_output_names(inner)
        if output_key not in declared:
            errors.append(
                f"node '{fanout.id}': aggregated output '{agg_name}' references "
                f"'${{nodes.{inner.id}.{output_key}}}' but inner node '{inner.id}' "
                f"does not declare output '{output_key}'; declared: {sorted(declared)}"
            )
    elif _script_declared_output_names(inner) is not None:
        # REQ-PIPELINE-034 AC-010: no implicit 'output' fallback.
        declared = _script_declared_output_names(inner)
        if output_key not in declared:
            errors.append(
                f"node '{fanout.id}': aggregated output '{agg_name}' references "
                f"'${{nodes.{inner.id}.{output_key}}}' but inner node '{inner.id}' "
                f"declares no output '{output_key}'; the implicit "
                f"'{DEFAULT_OUTPUT_CHANNEL}' channel is not available for "
                f"'script' nodes (REQ-PIPELINE-034 "
                f"AC-010); declared: {sorted(declared)}"
            )
    elif inner.output_schema:
        declared = set(inner.output_schema)
        if output_key != DEFAULT_OUTPUT_CHANNEL and output_key not in declared:
            errors.append(
                f"node '{fanout.id}': aggregated output '{agg_name}' references "
                f"'${{nodes.{inner.id}.{output_key}}}' but inner node '{inner.id}' "
                f"does not declare output '{output_key}'; declared: {sorted(declared)}"
            )


def scan_hitl_descriptors(config: PipelineConfig) -> list:
    """Return HITL descriptors for static pre-enumeration (REQ-PIPELINE-018).

    With REQ-PIPELINE-027, interactivity is a runtime property of ``script``
    and ``agent`` nodes. Dialog prompts are emitted dynamically at execution
    time, so no static descriptors can be pre-enumerated from the pipeline
    config. The launcher (REQ-UI-015) handles dynamic prompts at runtime.

    Returns an empty list for all pipelines.
    """
    return []


def scan_input_descriptors(config: PipelineConfig) -> list[PipelineInputDescriptor]:
    """Return one descriptor per declared pipeline input (REQ-PIPELINE-035).

    Walks ``config.inputs`` and produces a :class:`PipelineInputDescriptor`
    for each entry. For ``source: hitl`` entries, ``dynamic`` is ``True`` when
    the referenced HITL node is transitively downstream of a ``fan-out`` node
    (AC-006); the flag is computed from the validated DAG, not declared by the
    author.

    A ``type: session`` input (REQ-PIPELINE-079) is never supplied by a
    trigger, a top-level invocation, or the UI — it is handed down from a
    calling pipeline's ``base_session`` — so it is excluded from the result.

    The result order follows the insertion order of ``config.inputs`` so
    repeated calls on the same config return identical results (idempotency).

    Args:
        config: Validated pipeline config (from :func:`validate_pipeline_startup`).

    Returns:
        List of :class:`PipelineInputDescriptor`, one per declared input.
    """
    node_by_id: dict[str, PipelineNode] = {n.id: n for n in config.nodes}
    descriptors: list[PipelineInputDescriptor] = []

    for input_id, input_cfg in config.inputs.items():
        if input_cfg.type == PipelineInputType.SESSION:
            continue
        dynamic = False
        if input_cfg.source == PipelineInputSource.HITL and input_cfg.hitl_node is not None:
            node = node_by_id.get(input_cfg.hitl_node)
            if node is not None:
                dynamic = _has_fan_out_ancestor(node, node_by_id)

        descriptors.append(
            PipelineInputDescriptor(
                input_id=input_id,
                label=input_cfg.label,
                type=input_cfg.type,
                source=input_cfg.source,
                dynamic=dynamic,
                choices=input_cfg.choices,
                default=input_cfg.default,
            )
        )

    return descriptors


def _has_fan_out_ancestor(node: PipelineNode, node_by_id: dict[str, PipelineNode]) -> bool:
    """Return True if any transitive upstream node is a ``fan-out`` node.

    Walks the upstream chain via ``input_map`` expressions for all node types.
    A node with no upstream returns ``False``. Visited ids are tracked to bound
    the walk in the (already-rejected by ``_detect_cycle``, but defensive) case
    of an upstream loop.
    """
    visited: set[str] = set()
    frontier: set[str] = _upstream_node_ids(node)

    while frontier:
        next_frontier: set[str] = set()
        for uid in frontier:
            if uid in visited:
                continue
            visited.add(uid)
            upstream = node_by_id.get(uid)
            if upstream is None:
                continue
            if upstream.type == NodeType.FAN_OUT:
                return True
            next_frontier |= _upstream_node_ids(upstream)
        frontier = next_frontier

    return False


def validate_inputs_payload(
    config: PipelineConfig,
    payload: dict[str, str] | None,
) -> list[str]:
    """Validate a trigger-time inputs payload against the pipeline's ``inputs:`` declarations.

    Implements the trigger-time validation from REQ-PIPELINE-035 open questions: every
    required input must be present, no unrecognised keys, and values must match the
    declared type. Checks:
    - Every required input (no ``default:`` declared) is present in the payload.
    - No unrecognised keys are included.
    - Value types match the declared ``type``.

    Returns a list of error strings (empty list = payload is valid). The caller
    is responsible for converting errors into the standard error envelope and
    rejecting the trigger before any node is scheduled.

    Args:
        config: Validated pipeline config.
        payload: The trigger-time inputs dict, or ``None`` (treated as empty).

    Returns:
        List of human-readable error messages; empty when the payload is valid.
    """
    payload = payload or {}
    errors: list[str] = []

    # Unrecognised keys
    declared_ids = set(config.inputs.keys())
    for key in payload:
        if key not in declared_ids:
            errors.append(
                f"trigger payload contains unrecognised input key '{key}'; "
                f"declared inputs: {sorted(declared_ids) if declared_ids else '(none)'}"
            )

    # Required inputs must be present. A ``type: session`` input is never
    # externally supplied (it is handed down from a caller's ``base_session``,
    # REQ-PIPELINE-079) so it is exempt from this and every check below.
    for input_id, input_cfg in config.inputs.items():
        if input_cfg.type == PipelineInputType.SESSION:
            continue
        if input_cfg.default is None and input_id not in payload:
            errors.append(
                f"required input '{input_id}' is missing from the trigger payload "
                f"(no default is declared)"
            )

    # Type validation for supplied values
    for input_id, value in payload.items():
        input_cfg = config.inputs.get(input_id)
        if input_cfg is None:
            continue  # already reported as unrecognised
        _type = input_cfg.type
        if _type == PipelineInputType.NUMBER:
            try:
                float(value)
            except (ValueError, TypeError):
                errors.append(
                    f"input '{input_id}' expects type 'number' but value "
                    f"{value!r} is not a valid number"
                )
        elif _type == PipelineInputType.BOOLEAN:
            if str(value).lower() not in ("true", "false", "1", "0", "yes", "no"):
                errors.append(
                    f"input '{input_id}' expects type 'boolean' but value "
                    f"{value!r} is not a valid boolean "
                    f"(accepted: true/false/1/0/yes/no)"
                )
        elif _type == PipelineInputType.CHOICE:
            if input_cfg.choices and value not in input_cfg.choices:
                errors.append(
                    f"input '{input_id}' expects one of {input_cfg.choices} but got {value!r}"
                )

    return errors


def validate_config_payload(
    config: PipelineConfig,
    payload: dict[str, str] | None,
) -> list[str]:
    """Validate a trigger-time ``config`` overrides payload (REQ-PIPELINE-055 AC-003).

    Mirrors :func:`validate_inputs_payload`'s trigger-time checks for the
    distinct ``config`` scope: every override key must be declared in the
    pipeline's configuration file, and its value must match the declared
    setting's type. Unlike ``inputs:``, every declared setting always carries
    a default value (AC-001), so there is no "required key" check — an
    omitted key simply keeps its file default.

    Returns a list of error strings (empty list = payload is valid). The
    caller is responsible for rejecting the trigger before any node is
    scheduled; ``run_pipeline`` calls this itself for that purpose.

    Args:
        config: Validated pipeline config.
        payload: The trigger-time ``config`` overrides dict, or ``None``
            (treated as empty).

    Returns:
        List of human-readable error messages; empty when the payload is valid.
    """
    payload = payload or {}
    errors: list[str] = []

    declared_ids = set(config.declared_config.keys())
    for key in payload:
        if is_engine_setting_id(key):
            errors.append(
                f"config override '{key}' is refused: the setting is provided by the engine and "
                f"read-only"
            )
        elif key not in declared_ids:
            errors.append(
                f"trigger config payload contains unrecognised override key "
                f"'{key}'; declared settings: "
                f"{sorted(declared_ids) if declared_ids else '(none)'}"
            )

    for key, value in payload.items():
        setting = config.declared_config.get(key)
        if setting is None:
            continue  # already reported as unrecognised
        sourced_problem = (
            refused_override_problem(config.config_sources, key)
            if config.config_sources is not None
            else None
        )
        if sourced_problem is not None:
            errors.append(sourced_problem)
            continue
        if setting.type == ConfigValueType.NUMBER:
            try:
                float(value)
            except (ValueError, TypeError):
                errors.append(
                    f"config override '{key}' expects type 'number' but value "
                    f"{value!r} is not a valid number"
                )
        elif setting.type == ConfigValueType.BOOLEAN:
            if str(value).lower() not in ("true", "false", "1", "0", "yes", "no"):
                errors.append(
                    f"config override '{key}' expects type 'boolean' but value "
                    f"{value!r} is not a valid boolean "
                    f"(accepted: true/false/1/0/yes/no)"
                )

    return errors


def topological_order(config: PipelineConfig) -> list[PipelineNode]:
    """Return pipeline nodes in topological order using Kahn's algorithm.

    Nodes with no predecessors come first; parallel-eligible nodes appear in
    sorted id order relative to each other to keep results deterministic.

    Raises:
        PipelineStartupError: If the graph contains a cycle.
    """
    node_map: dict[str, PipelineNode] = {n.id: n for n in config.nodes}
    adj = _build_adjacency(config)
    in_degree: dict[str, int] = {n.id: 0 for n in config.nodes}
    for node in config.nodes:
        unique_upstreams = {
            uid
            for uid, _ in _extract_node_refs(node.input_map, node.additional_context, node.prompt)
            if uid in in_degree
        }
        in_degree[node.id] += len(unique_upstreams)
        if node.merge_inputs:
            # Count distinct upstream producers, not raw converge entries: a
            # merge whose converge list names two different channels of the
            # SAME upstream node (no intermediate node -- e.g. an agent_router node's
            # two branches feeding one merge directly, the pattern
            # branch_keys_for_agent_router_node's own docstring documents as
            # supported) must add exactly one in-edge, matching
            # _build_adjacency's own per-producer de-duplication. Counting
            # every entry regardless of producer over-counts in-degree
            # relative to the (deduplicated) adjacency edges that decrement
            # it, so it never reaches zero and a valid DAG is misreported as
            # cyclic.
            unique_merge_upstreams = {
                mref.upstream_node
                for mref in node.merge_inputs
                if mref.is_upstream and mref.upstream_node in in_degree
            }
            in_degree[node.id] += len(unique_merge_upstreams)

    queue: deque[str] = deque(sorted(n_id for n_id, deg in in_degree.items() if deg == 0))
    order: list[PipelineNode] = []

    while queue:
        n_id = queue.popleft()
        order.append(node_map[n_id])
        for succ_id in adj[n_id]:
            in_degree[succ_id] -= 1
            if in_degree[succ_id] == 0:
                queue.append(succ_id)

    if len(order) != len(config.nodes):
        raise PipelineStartupError(
            "Pipeline cannot start — topological sort failed (cycle detected)"
        )

    return order


def _reverse_adjacency(adj: dict[str, list[str]]) -> dict[str, list[str]]:
    """Return downstream -> list of upstream ids from a forward adjacency map."""
    reverse: dict[str, list[str]] = {nid: [] for nid in adj}
    for upstream, downstreams in adj.items():
        for downstream in downstreams:
            reverse[downstream].append(upstream)
    return reverse


def _reachable(start: str, adj: dict[str, list[str]]) -> set[str]:
    """Return every node reachable from *start* over *adj* (exclusive of start)."""
    seen: set[str] = set()
    stack: list[str] = list(adj.get(start, []))
    while stack:
        nid = stack.pop()
        if nid in seen:
            continue
        seen.add(nid)
        stack.extend(adj.get(nid, []))
    return seen


def _compute_fan_out_regions(config: PipelineConfig) -> dict[str, FanOutRegion]:
    """Compute the per-fan-out region map (REQ-PIPELINE-031 AC-002).

    For every ``fan-out`` node, identify the interior nodes that execute once
    per branch and the single-input ``merge`` that closes the region (its
    synchronisation barrier). Fan-out and merge are paired by balanced matching
    over topological order — the innermost merge closes the innermost fan-out —
    so properly nested fan-out/merge pairs resolve correctly. A fan-out with no
    closing merge is fire-and-forget: its interior is the whole downstream tail.

    Assumes a valid DAG; callers must guard against cycles (a cycle makes the
    fan-out/merge pairing meaningless and is reported separately).
    """
    node_by_id: dict[str, PipelineNode] = {n.id: n for n in config.nodes}
    adj = _build_adjacency(config)
    reverse = _reverse_adjacency(adj)
    forward = {nid: _reachable(nid, adj) for nid in node_by_id}
    topo = [n.id for n in topological_order(config)]

    # Pair each single-input merge with the fan-out it closes via balanced
    # matching: push fan-outs, and on each single-input merge pop the topmost
    # stacked fan-out that reaches it.
    fanout_to_merge: dict[str, str] = {}
    open_fanouts: list[str] = []
    for nid in topo:
        node = node_by_id[nid]
        if node.type == NodeType.FAN_OUT:
            open_fanouts.append(nid)
        elif node.type == NodeType.MERGE and node.merge_inputs is None:
            for i in range(len(open_fanouts) - 1, -1, -1):
                if nid in forward[open_fanouts[i]]:
                    fanout_to_merge[open_fanouts.pop(i)] = nid
                    break

    regions: dict[str, FanOutRegion] = {}
    for fanout_id, node in node_by_id.items():
        if node.type != NodeType.FAN_OUT:
            continue
        merge_id = fanout_to_merge.get(fanout_id)
        if merge_id is not None:
            interior_set = forward[fanout_id] & _reachable_backward(merge_id, reverse)
            interior_set -= {fanout_id, merge_id}
        else:
            interior_set = forward[fanout_id] - {fanout_id}
        interior_ordered = tuple(nid for nid in topo if nid in interior_set)
        nested = tuple(nid for nid in interior_ordered if node_by_id[nid].type == NodeType.FAN_OUT)
        regions[fanout_id] = FanOutRegion(
            fanout_id=fanout_id,
            merge_id=merge_id,
            interior_ids=interior_ordered,
            nested_fanout_ids=nested,
        )
    return regions


def _reachable_backward(start: str, reverse: dict[str, list[str]]) -> set[str]:
    """Return every node that can reach *start* (exclusive of start)."""
    return _reachable(start, reverse)


def _innermost_region_for(node_id: str, regions: dict[str, FanOutRegion]) -> str | None:
    """Return the fan-out id of the innermost region containing *node_id*.

    A node nested in multiple regions belongs to the one with the smallest
    interior (the innermost). Returns ``None`` for a top-level node in no region.
    """
    owning = [fanout_id for fanout_id, region in regions.items() if node_id in region.interior_ids]
    if not owning:
        return None
    return min(owning, key=lambda fid: len(regions[fid].interior_ids))


@dataclass(frozen=True)
class _BranchFrame:
    """One active fan-out iteration in a (possibly nested) branch execution.

    ``fanout_id`` is the fan-out's short ID, ``fanout_key`` its storage key
    (UUID or short ID), ``index`` the 0-based branch position, and ``item_value``
    the corresponding ``items`` element for this branch.
    """

    fanout_id: str
    fanout_key: str
    index: int
    item_value: str


def _qualified_storage_key(inner_storage_key: str, frames: tuple[_BranchFrame, ...]) -> str:
    """Return the branch-qualified storage key for an inner node (REQ-PIPELINE-031 AC-002).

    Composes the per-branch subscope prefix from the active fan-out frames
    (outer→inner) so the variable-store scope becomes
    ``nodes.<f1>.branches.<i1>.nodes.<...>.nodes.<inner>.output``. With no
    frames the plain storage key is returned, preserving the flat top-level
    scope for ordinary nodes.
    """
    prefix = "".join(branch_key_prefix(frame.fanout_key, frame.index) for frame in frames)
    return f"{prefix}{inner_storage_key}"


def _branch_item_key(frames: tuple[_BranchFrame, ...], inherited: str | None = None) -> str | None:
    """Return the fan-out item key of the branch given by *frames* (REQ-BUG-021).

    The key is the branch's index path derived from the active frames, outer to
    inner (``by_language/1``, nested ``outer/0/inner/2``). It names the item by
    position rather than by value because a dynamic fan-out item can be an
    arbitrary, large JSON value; the value stays on the fan-out instance row.
    ``None`` outside any fan-out branch. *inherited* is the key of the branch the
    calling pipeline node ran in, so a node of a called pipeline names that branch
    too (``execute_concurrent_fan_out/1``) rather than none.
    """
    parts = [inherited] if inherited else []
    parts.extend(f"{frame.fanout_id}/{frame.index}" for frame in frames)
    key = "/".join(parts)
    return key or None


def _frames_upto(
    frames: tuple[_BranchFrame, ...], region_id: str | None
) -> tuple[_BranchFrame, ...] | None:
    """Return the active frames up to and including the frame owning *region_id*.

    ``region_id`` ``None`` (a top-level node) yields the empty tuple — the flat
    scope. A ``region_id`` that owns none of the active frames yields ``None``
    so the caller can fall back to the flat resolver.
    """
    if region_id is None:
        return ()
    collected: list[_BranchFrame] = []
    for frame in frames:
        collected.append(frame)
        if frame.fanout_id == region_id:
            return tuple(collected)
    return None


def _branch_iteration_scopes(
    frames: tuple[_BranchFrame, ...],
    node_map: dict[str, PipelineNode],
) -> dict[str, dict[str, str]]:
    """Build the iteration-scope map for a branch's active frames (REQ-PIPELINE-031 AC-005).

    ``item`` always binds the innermost fan-out's current iteration; each
    fan-out's ``as:`` alias binds that fan-out's iteration so nested fan-outs
    disambiguate.
    """
    scopes: dict[str, dict[str, str]] = {}
    for frame in frames:
        values = {"value": frame.item_value, "index": str(frame.index)}
        fanout = node_map.get(frame.fanout_id)
        alias = (
            fanout.fan_out_config.as_alias
            if fanout is not None and fanout.fan_out_config is not None
            else None
        )
        if alias:
            scopes[alias] = values
    if frames:
        innermost = frames[-1]
        scopes["item"] = {
            "value": innermost.item_value,
            "index": str(innermost.index),
        }
    return scopes


# ---------------------------------------------------------------------------
# Runtime variable resolution (REQ-PIPELINE-028 AC-002 / AC-005)
# ---------------------------------------------------------------------------


def resolve_expression(
    expr: str,
    runtime_variables: dict[str, str],
    node_output_resolver: Callable[[str, str], str | None],
    item_values: dict[str, str] | None = None,
    iteration_scopes: dict[str, dict[str, str]] | None = None,
    runtime_config: dict[str, str] | None = None,
) -> str:
    """Resolve all ``${...}`` tokens in *expr* and return the result.

    Substitutes each token with the value from the appropriate scope:

    - ``${pipeline.<key>}`` — looked up in ``runtime_variables``
    - ``${config.<key>}`` — looked up in ``runtime_config`` (REQ-PIPELINE-055 AC-002)
    - ``${nodes.<id>.<key>}`` — obtained via *node_output_resolver(node_id, key)*
    - ``${item.<key>}`` — the innermost fan-out's current iteration value
    - ``${<alias>.<key>}`` — a named fan-out iteration scope (REQ-PIPELINE-031 AC-005)

    Literal ``$`` characters not part of a ``${...}`` token are preserved as-is;
    the grammar provides no escape sequence for the ``${`` introducer.

    Args:
        expr: String possibly containing ``${...}`` tokens.
        runtime_variables: Merged pipeline variables + initial_inputs overrides.
        node_output_resolver: Callable ``(node_id, output_key) -> str | None``
            for resolving ``${nodes.*}`` references. The engine passes a closure
            over the current state store and pipeline_id; tests can pass a dict
            lookup or any other pure callable.
        item_values: Legacy current fan-out item key/value pairs, or ``None``.
            Superseded by ``iteration_scopes`` but still honoured for ``${item.*}``
            when ``iteration_scopes`` carries no ``item`` entry.
        iteration_scopes: Map of iteration-scope name → key/value pairs
            (REQ-PIPELINE-031 AC-005). Carries ``item`` (innermost fan-out) plus
            each active fan-out ``as:`` alias.
        runtime_config: Merged pipeline configuration-file defaults +
            trigger-time ``config`` overrides (REQ-PIPELINE-055 AC-002),
            immutable for the run. ``None`` (the pipeline declares no
            configuration file) behaves as an empty map.

    Raises:
        NodeExecutionError: If any token cannot be resolved at runtime (the
          referenced key or node output is absent).
    """

    def _replace(match: re.Match) -> str:
        body = match.group(1)
        dot = body.find(".")
        if dot == -1:
            raise NodeExecutionError(
                f"Expression '${{{body}}}' has an invalid format; expected '${{scope.path}}'"
            )
        scope = body[:dot]
        rest = body[dot + 1 :]

        if scope == "pipeline":
            if rest not in runtime_variables:
                raise NodeExecutionError(
                    f"Cannot resolve '${{pipeline.{rest}}}': "
                    f"key '{rest}' not found in pipeline variables"
                )
            return runtime_variables[rest]

        if scope == "config":
            config_source = runtime_config or {}
            if rest not in config_source:
                raise NodeExecutionError(
                    f"Cannot resolve '${{config.{rest}}}': "
                    f"key '{rest}' not found in pipeline configuration"
                )
            return config_source[rest]

        if scope == "nodes":
            second_dot = rest.find(".")
            if second_dot == -1:
                raise NodeExecutionError(
                    f"Expression '${{nodes.{rest}}}' is malformed; "
                    f"expected '${{nodes.<id>.<output_key>}}'"
                )
            ref_node_id = rest[:second_dot]
            output_key = rest[second_dot + 1 :]
            node_output = node_output_resolver(ref_node_id, output_key)
            if node_output is None:
                raise NodeExecutionError(
                    f"Cannot resolve '${{nodes.{ref_node_id}.{output_key}}}': "
                    f"node '{ref_node_id}' has no recorded output"
                )
            return node_output

        iteration_source: dict[str, str] | None = None
        if iteration_scopes is not None and scope in iteration_scopes:
            iteration_source = iteration_scopes[scope]
        elif scope == "item":
            iteration_source = item_values
        else:
            raise NodeExecutionError(f"Expression '${{{body}}}' uses unrecognised scope '{scope}'")
        if iteration_source is None or rest not in iteration_source:
            raise NodeExecutionError(
                f"Cannot resolve '${{{scope}.{rest}}}': "
                f"key '{rest}' not available in current iteration scope"
            )
        return iteration_source[rest]

    def _replace_as_text(match: "re.Match[str]") -> str:
        """Substitute a resolved value into surrounding text.

        A `${...}` inside a larger string is a request for that value's text, so a
        non-string resolves to its text rather than failing. Without this a
        boolean pipeline input -- a checkbox in the launch form -- raises a bare
        `TypeError` from `re.sub` the moment any node reads it, which reads as an
        engine defect rather than as anything the pipeline author did.
        """
        resolved = _replace(match)
        if isinstance(resolved, bool):
            return "true" if resolved else "false"
        if isinstance(resolved, str):
            return resolved
        if isinstance(resolved, (dict, list)):
            # A collection's Python `repr` is not a wire format: `str({'a':
            # True})` yields `{'a': True}`, which no consumer can parse.
            # JSON-encode so an interpolated structured value stays readable
            # by whatever reads it.
            return json.dumps(resolved)
        return str(resolved)

    return _EXPR_RE.sub(_replace_as_text, expr)


def resolve_input_map(
    input_map: dict[str, str],
    runtime_variables: dict[str, str],
    node_output_resolver: Callable[[str, str], str | None],
    item_values: dict[str, str] | None = None,
    iteration_scopes: dict[str, dict[str, str]] | None = None,
    runtime_config: dict[str, str] | None = None,
) -> dict[str, str]:
    """Resolve all ``${...}`` expressions in an input map.

    Args:
        input_map: Param-name → expression map from ``PipelineNode.input_map``.
        runtime_variables: Merged pipeline variables + initial_inputs overrides.
        node_output_resolver: Callable ``(node_id, output_key) -> str | None``
            for resolving ``${nodes.*}`` references.
        item_values: Legacy current fan-out item key/value pairs, or ``None``.
        iteration_scopes: Named iteration scopes (REQ-PIPELINE-031 AC-005).
        runtime_config: Merged pipeline configuration-file defaults + trigger-time
            ``config`` overrides (REQ-PIPELINE-055 AC-002).

    Returns:
        New dict with the same keys and all expressions fully resolved.

    Raises:
        NodeExecutionError: If any expression cannot be resolved.
    """
    return {
        param: resolve_expression(
            expr,
            runtime_variables,
            node_output_resolver,
            item_values,
            iteration_scopes,
            runtime_config,
        )
        for param, expr in input_map.items()
    }


# ---------------------------------------------------------------------------
# Typed output capture and validation (REQ-PIPELINE-032)
# ---------------------------------------------------------------------------


def _captured_ending_output_names(node: PipelineNode | None) -> set[str]:
    """The outputs a ``pipeline`` node gains by declaring ``capture_ending`` (REQ-PIPELINE-135)."""
    if node is None or node.capture_ending is None:
        return set()
    return set(CAPTURED_ENDING_OUTPUT_TYPES)


def _resolve_node_output_schema(node: PipelineNode, workspace_root: Path) -> dict[str, OutputField]:
    """Return the effective typed output schema for a node.

    For ``agent`` nodes the schema lives in the binding-resolved contract file
    (``.artalized/contracts/<name>.json``) keyed by the node's ``contract``
    name, loaded through the single authoritative loader
    :func:`binding.load_contract`. The validator therefore hangs off the same
    effective contract the engine resolves the binding against, not a divergent
    node-directory ``contract.json``. For ``script``
    nodes the schema is declared inline on the node (``node.output_schema``).
    A ``pipeline`` node's typed outputs are declared on the nested pipeline
    itself (its own top-level ``outputs:`` block, REQ-PIPELINE-030) rather than
    on the invoking node, so this loads that nested config and translates each
    declared ``{type, value}`` entry into an :class:`OutputField` (required is
    always ``True`` — a subpipeline output has no notion of an optional key).
    This is what lets a bounded ``retry:`` block or a deterministic edge
    condition (REQ-EXTENSION-026) reference a ``pipeline`` node's own output,
    e.g. ``nodes.call_review.findings_open``. ``agent_router`` nodes route control
    flow — their output is the chosen branch key, not a typed value — so they
    declare no typed outputs; likewise every other structural node type.

    Args:
        node: The node whose effective schema is requested.
        workspace_root: Root of the target workspace (for contract resolution).

    Returns:
        The typed output schema map; empty when the node declares no outputs.
    """
    if node.type == NodeType.AGENT:
        # Contract file for a contract-based agent, inline ``outputs:`` otherwise
        # (REQ-PIPELINE-036 AC-004).
        return resolve_declared_output_schema(node, workspace_root)
    if node.type == NodeType.SCRIPT:
        return dict(node.output_schema)
    if node.type == NodeType.PIPELINE and node.pipeline_node_config:
        schema: dict[str, OutputField] = {}
        nested_path = _resolve_pipeline_path(workspace_root, node.pipeline_node_config.name)
        if nested_path is not None:
            try:
                nested = load_pipeline_config(nested_path, workspace_root=workspace_root)
            except PipelineStartupError:
                nested = None
            if nested is not None:
                schema = {
                    name: OutputField(type=declared.type, required=True)
                    for name, declared in nested.outputs.items()
                }
        if node.capture_ending is not None:
            # REQ-PIPELINE-135 AC-005: a captured ending's three outputs are part of the
            # call node's output schema, so ``retry.when``, a ``when:`` gate and an input
            # reference can read them.
            for name, type_label in CAPTURED_ENDING_OUTPUT_TYPES.items():
                schema[name] = OutputField(type=type_label, required=True)
        return schema
    return {}


def _resolve_node_input_schema(node: PipelineNode, workspace_root: Path) -> dict[str, OutputField]:
    """Return the effective typed input schema for a node (REQ-PIPELINE-072).

    Mirrors :func:`_resolve_node_output_schema`'s contract-resolution shape,
    and ``_validate_declared_input_binding``'s own node-type gate: only
    ``agent``/``agent_router`` nodes treat ``contract:`` as a typed-input surface --
    a ``script`` node's output schema is declared
    inline (``node.output_schema``), never through a contract, so a stray
    ``contract:`` value on one is not a recognized input-typing source
    either. A node wired solely via ``input_map`` (no ``contract:``) has no
    declared input contract to compare against, and this returns empty for
    it, matching ``_validate_declared_input_binding``'s own no-contract skip.

    A contract's legacy bare-string ``input:`` form (a single required field
    name with no explicit type) is represented as one ``string``-typed
    required field, matching how ``_validate_declared_input_binding``
    already treats it as a single required input name.

    Args:
        node: The node whose effective input schema is requested.
        workspace_root: Root of the target workspace (for contract resolution).

    Returns:
        The typed input schema map; empty when the node declares no typed
        input contract.
    """
    if node.type not in (NodeType.AGENT, NodeType.AGENT_ROUTER) or not node.contract:
        return {}
    try:
        contract = load_contract(workspace_root, node.contract)
    except BindingValidationError:
        return {}
    if contract.input_schema:
        return dict(contract.input_schema)
    if contract.input:
        return {contract.input: OutputField(type="string", required=True)}
    return {}


def _observed_variable_map(
    state: SQLiteStateStore, run_scope_id: str, scope_prefix: str
) -> dict[str, str]:
    """Best-effort read of a node's persisted input/output variable scope.

    REQ-PIPELINE-072: mirrors the precedent
    ``server/artalized_server/api.py``'s ``_attach_resolved_inputs`` already
    sets for reconstructing resolved inputs post-hoc -- a transient read
    failure degrades to "nothing observed" rather than breaking the
    terminal-failure path that called it, since a failed node must still be
    recorded even when this best-effort enrichment cannot be computed.
    """
    try:
        return dict(state.list_variables(run_scope_id, scope_prefix))
    except Exception:  # noqa: BLE001 - diagnostic enrichment must never break the failure path
        return {}


def _compose_terminal_failure_diagnostic(
    *,
    state: SQLiteStateStore,
    node: PipelineNode | None,
    node_type: str | None,
    storage_key: str,
    workspace_root: Path | None,
    db_path: Path | None,
    pipeline_id: str,
    run_scope_id: str,
    failure_reason: str,
    output_detail: str | None,
    permission_denials: Sequence[Mapping[str, object]] = (),
    repository_access: RepositoryAccess | None = None,
    conveyed_credentials: Sequence[str] = (),
    exit_code: int | None = None,
) -> FailureDiagnostic | None:
    """Compose the one canonical failed-node diagnostic payload, best-effort.

    REQ-PIPELINE-072: called exactly once, from ``_fail_node_terminal`` --
    the single funnel every terminal failure already reaches (arch-009) --
    so every consumer (the Agent Watchdog recovery prompt, the persisted
    ``node_runs.failure_diagnostic`` column, and the UI's failed-node view
    via the public API) renders the same composed facts instead of
    re-deriving them independently.

    Returns ``None`` when there is not enough context to compose anything
    (no ``node``/``workspace_root``, e.g. a call site that predates this
    requirement's plumbing) or when composition itself raises -- a
    diagnostic-composition bug must never prevent the underlying failure
    from being recorded.
    """
    if node is None or workspace_root is None:
        return None
    try:
        input_schema = _resolve_node_input_schema(node, workspace_root)
        output_schema = _resolve_node_output_schema(node, workspace_root)
        received_inputs = _observed_variable_map(state, run_scope_id, f"nodes.{storage_key}.input")
        observed_outputs = _observed_variable_map(
            state, run_scope_id, f"nodes.{storage_key}.output"
        )
        granted_capabilities = granted_capability_summary(
            node.type,
            workspace_root,
            db_path,
            pipeline_id,
            run_id=run_scope_id,
            node_capabilities=node.capabilities,
            repository_access=repository_access,
            conveyed_credentials=conveyed_credentials,
        )
        return compose_failure_diagnostic(
            node_id=storage_key,
            node_type=node_type,
            input_schema=input_schema,
            received_inputs=received_inputs,
            output_schema=output_schema,
            observed_outputs=observed_outputs,
            granted_capabilities=granted_capabilities,
            failure_text=f"{failure_reason}\n{output_detail or ''}",
            permission_denials=permission_denials,
            exit_code=exit_code,
        )
    except Exception:  # noqa: BLE001 - diagnostic enrichment must never break the failure path
        return None


def _parse_captured_outputs(output: str, node_id: str) -> dict[str, object]:
    """Parse a node's captured output blob into a ``{key: value}`` map.

    When a node declares a typed output schema, its captured output is a JSON
    object mapping each declared key to its produced value (the payload a
    script writes to ``$ARTALIZED_OUTPUT_FILE`` per REQ-PIPELINE-034, or the
    keyed values an agent records via the MCP per REQ-PIPELINE-033). An empty
    or whitespace-only output is treated as an empty map so a missing required
    key surfaces as a validation failure rather than a parse error.

    Args:
        output: The node's captured output string.
        node_id: Node identifier used in error messages.

    Returns:
        The parsed ``{key: value}`` map.

    Raises:
        OutputValidationError: If the captured output is not a JSON object.
    """
    if output is None or not output.strip():
        return {}
    try:
        parsed = json.loads(output)
    except (json.JSONDecodeError, TypeError) as exc:
        raise OutputValidationError(
            node_id=node_id,
            key="<payload>",
            expected_type="object",
            observed_value=output,
            message=(
                f"node '{node_id}': declared typed outputs but its captured "
                f"output is not valid JSON: {exc}"
            ),
        ) from exc
    if not isinstance(parsed, dict):
        raise OutputValidationError(
            node_id=node_id,
            key="<payload>",
            expected_type="object",
            observed_value=parsed,
            message=(
                f"node '{node_id}': declared typed outputs but its captured "
                f"output is a {type(parsed).__name__}, not a JSON object"
            ),
        )
    return parsed


def _validate_and_store_outputs(
    node: PipelineNode,
    storage_key: str,
    output: str,
    workspace_root: Path,
    state: SQLiteStateStore,
    run_id: str,
    typed_payload: str | None = None,
) -> None:
    """Validate a node's captured outputs and store the validated values.

    Resolves the node's effective output schema, collects the captured
    outputs, validates them (presence, type, enum, unknown-key), then writes
    each validated value to the run-scoped variable store under
    ``nodes.<storage_key>.output.<key>`` so downstream nodes can reference it
    as ``${nodes.<id>.<key>}`` (AC-005). A node declaring no typed outputs is
    a no-op, preserving the single implicit ``output`` channel for existing
    pipelines.

    ``agent`` nodes source their captured outputs from the run-scoped
    variable store (populated by the MCP's ``write_output`` calls during the
    invocation, REQ-PIPELINE-033 AC-004), or -- for a node declaring
    ``output_delivery: final_message`` (REQ-PIPELINE-116) -- from the last
    fenced ``json`` block of ``output``, the node's final message. Because the MCP cannot know the
    declared type, an agent's ``list``/``object``/``number``/``boolean`` value
    may arrive as a JSON string; it is decoded to the native value when the
    decoded result satisfies the declared type (REQ-PIPELINE-075). If
    validation of the coerced map fails, the uncoerced map is re-validated so
    the raised envelope reports the value as originally written.
    ``script``
    nodes still parse the raw output blob as JSON (REQ-PIPELINE-034's
    ``$ARTALIZED_OUTPUT_FILE`` capture has not landed).

    Args:
        node: The node that just terminated.
        storage_key: The node's stable storage key (REQ-PIPELINE-029), used
            for the variable-store scope so it matches what the MCP wrote
            under ``ARTALIZED_NODE_ID`` (AC-001a).
        output: The node's captured output blob (used for non-agent nodes).
        workspace_root: Root of the target workspace.
        state: State store used to persist validated outputs.
        run_id: Run identifier for variable-store scoping.
        typed_payload: For a routing script node (REQ-PIPELINE-126 AC-002) the
            JSON payload of its typed outputs, which travels beside its routed
            channel; ``output`` is then the channel key, not a payload.

    Raises:
        OutputValidationError: When the captured outputs do not satisfy the
            declared schema (hard-fail per OQ-2).
    """
    schema = _resolve_node_output_schema(node, workspace_root)
    if not schema:
        return
    if node.type == NodeType.AGENT:
        if node.output_delivery == OutputDelivery.FINAL_MESSAGE:
            # REQ-PIPELINE-116: the final message is the sole source -- any
            # write_output rows in the node's scope are not merged in.
            captured = extract_final_message_outputs(output, storage_key)
        else:
            captured = _collect_mcp_written_outputs(state, run_id, storage_key)
        coerced = coerce_json_string_values(schema, captured)
        try:
            validate_outputs(schema, coerced, storage_key)
        except OutputValidationError:
            # Re-raise the envelope the value as written produces.
            validate_outputs(schema, captured, storage_key)
            raise
        captured = coerced
    else:
        payload = (typed_payload or "") if node.outputs_config is not None else output
        captured = _parse_captured_outputs(payload, storage_key)
        validate_outputs(schema, captured, storage_key)
    if node.output_contract.decision_form is not None:
        validate_decision_form(node.output_contract.decision_form, captured, storage_key)
    state.set_variables(
        run_id,
        f"nodes.{storage_key}.output",
        [
            (
                key,
                json.dumps(value) if not isinstance(value, str) else value,
                infer_variable_type(value),
            )
            for key, value in captured.items()
        ],
    )


def _store_when_false_continue_outputs(
    node: PipelineNode,
    storage_key: str,
    workspace_root: Path,
    state: SQLiteStateStore,
    run_id: str,
) -> None:
    """Resolve a `when_false: continue` node's declared outputs to empty values.

    REQ-PIPELINE-086: a node skipped by a falsy ``when:`` gate that declares
    ``when_false: continue`` still lets its consumers run, so each of its
    declared outputs must resolve to something rather than being absent from
    the variable store. The empty value is type-appropriate -- ``""`` for a
    ``string`` output, ``[]`` for ``list``, ``{}`` for ``object`` -- mirroring
    the "produced nothing" value already used elsewhere in the engine for an
    unset output. Written to the same
    ``nodes.<storage_key>.output.<key>`` scope :func:`_validate_and_store_outputs`
    writes on a normal completion, so a downstream ``${nodes.<id>.<key>}``
    reference resolves exactly as it would for a node that ran and produced
    nothing.
    """
    schema = _resolve_node_output_schema(node, workspace_root)
    for key, output_field in schema.items():
        if output_field.type == "list":
            empty_value: object = []
        elif output_field.type == "object":
            empty_value = {}
        else:
            empty_value = ""
        encoded = json.dumps(empty_value) if not isinstance(empty_value, str) else empty_value
        state.set_variable(
            run_id,
            f"nodes.{storage_key}.output",
            key,
            encoded,
            infer_variable_type(empty_value),
        )


def _collect_mcp_written_outputs(
    state: SQLiteStateStore, run_id: str, storage_key: str
) -> dict[str, object]:
    """Collect an agent node's captured outputs from the MCP's writes.

    Reads every ``nodes.<storage_key>.output.*`` row the agent wrote via the
    ``write_output`` MCP tool during its invocation and decodes each value
    back to its original Python type using the stored ``type`` label
    (REQ-PIPELINE-033 AC-004): a literal passthrough for ``"string"``, else
    ``json.loads``.

    Args:
        state: State store to query.
        run_id: Run identifier.
        storage_key: The agent node's stable storage key.

    Returns:
        The decoded ``{key: value}`` map, empty when the agent wrote nothing.
    """
    scope = f"nodes.{storage_key}.output"
    raw = state.list_variables(run_id, scope)
    decoded: dict[str, object] = {}
    for key, value in raw.items():
        value_type = state.get_variable_type(run_id, scope, key)
        decoded[key] = value if value_type == "string" else json.loads(value)
    return decoded


# ---------------------------------------------------------------------------
# Activation helpers
# ---------------------------------------------------------------------------


def activate_start_node(
    config: PipelineConfig,
    start_node: PipelineNode,
    identity_store: IdentityStore,
    trigger_source: TriggerSource,
    dag_snapshot_id: str = "",
    trigger_metadata: str | None = None,
) -> dict | None:
    """Create the run row of a start node's activation under its lane's cap.

    Returns ``None`` on drop; returns a pending run on queue -- the caller must
    NOT invoke ``run_pipeline`` for a pending run.

    Raises:
        ConcurrencyKeyRefusal: the pipeline's concurrency key is held under
            ``drop``, or an input it reads is empty (REQ-PIPELINE-140).
    """
    cfg = start_node.start_config
    concurrency_key = None
    if cfg.concurrency_key is not None:
        defaults = {input_id: declared.default for input_id, declared in config.inputs.items()}
        concurrency_key = resolve_concurrency_key(
            cfg.concurrency_key, run_inputs(trigger_metadata), defaults
        )
    branch = identity_store.get_or_create_branch(
        pipeline_id=config.id,
        branch_name=cfg.run_lane,
        max_concurrent_runs=cfg.max_concurrent_runs,
        on_cap_reached=OnCapReached(cfg.on_cap_reached),
    )
    return identity_store.activate_run(
        pipeline_id=config.id,
        branch_id=branch["id"],
        max_concurrent_runs=cfg.max_concurrent_runs,
        on_cap_reached=OnCapReached(cfg.on_cap_reached),
        trigger_source=trigger_source,
        dag_snapshot_id=dag_snapshot_id,
        trigger_metadata=trigger_metadata,
        concurrency_key=concurrency_key,
    )


def activate_watch_node(
    config: PipelineConfig,
    watch_node: PipelineNode,
    identity_store: IdentityStore,
    trigger_source: TriggerSource = TriggerSource.WATCH_EVENT,
    parent_run_id: str | None = None,
    dag_snapshot_id: str = "",
    trigger_metadata: str | None = None,
) -> dict | None:
    """Activate an entry-point watch node when its condition fires.

    Called by the Artalized server watchdog each time the watch condition
    fires. Mirrors :func:`activate_start_node` but uses ``WATCH_EVENT`` as
    the default trigger source and accepts an optional ``parent_run_id``
    for lineage tracking across mid-pipeline handoffs.

    Returns ``None`` if the run was dropped by the ``drop`` policy; returns
    the pending run dict when queued; returns the running run dict otherwise.
    """
    cfg = watch_node.watch_config
    branch = identity_store.get_or_create_branch(
        pipeline_id=config.id,
        branch_name=cfg.run_lane,
        max_concurrent_runs=cfg.max_concurrent_runs,
        on_cap_reached=OnCapReached(cfg.on_cap_reached),
    )
    branch_id = branch["id"]
    active_count = identity_store.count_active_runs(branch_id)

    if active_count < cfg.max_concurrent_runs:
        run = identity_store.create_run(
            pipeline_id=config.id,
            branch_id=branch_id,
            trigger_source=trigger_source,
            dag_snapshot_id=dag_snapshot_id,
            trigger_metadata=trigger_metadata,
            parent_run_id=parent_run_id,
        )
        return identity_store.transition_run(run["id"], RunStatus.RUNNING)

    policy = OnCapReached(cfg.on_cap_reached)

    if policy == OnCapReached.DROP:
        return None

    if policy == OnCapReached.QUEUE:
        run = identity_store.create_run(
            pipeline_id=config.id,
            branch_id=branch_id,
            trigger_source=trigger_source,
            dag_snapshot_id=dag_snapshot_id,
            trigger_metadata=trigger_metadata,
            parent_run_id=parent_run_id,
        )
        return identity_store.get_run(run["id"])

    # CANCEL_OLDEST: cancel the oldest active run, then proceed.
    oldest = identity_store.get_oldest_active_run(branch_id)
    if oldest is not None:
        identity_store.transition_run(oldest["id"], RunStatus.CANCELLED)
    run = identity_store.create_run(
        pipeline_id=config.id,
        branch_id=branch_id,
        trigger_source=trigger_source,
        dag_snapshot_id=dag_snapshot_id,
        trigger_metadata=trigger_metadata,
        parent_run_id=parent_run_id,
    )
    return identity_store.transition_run(run["id"], RunStatus.RUNNING)


class SubpipelineExecutionError(NodeExecutionError):
    """A subpipeline run failed; carries the inner failing node's identity.

    Raised by :func:`_execute_nested_pipeline` so the invocation node's failure
    names the node that actually failed inside the subpipeline
    (REQ-PIPELINE-030 AC-005). The parent run's monitor can attribute the cause
    from the envelope alone, without expanding the subpipeline.
    """

    def __init__(
        self,
        invocation_node_id: str,
        subpipeline: str,
        inner_node_id: str | None,
        inner_message: str,
        scope_run_id: str | None = None,
    ) -> None:
        self.invocation_node_id = invocation_node_id
        self.subpipeline = subpipeline
        self.inner_node_id = inner_node_id
        self.inner_message = inner_message
        # The run id the sub-run's own incidents are stored under, so the invocation node's
        # failure can point at the incident the inner failure already recorded.
        self.scope_run_id = scope_run_id
        # A sub-run that never recorded a current node did not fail *at* a node
        # -- it failed before reaching one (a startup refusal, for instance).
        # Naming a node 'unknown' there attributes the cause to an inner node
        # that never ran and hides what actually happened (arch-003).
        where = f"at node '{inner_node_id}'" if inner_node_id else "before any of its nodes ran"
        super().__init__(
            f"Pipeline node '{invocation_node_id}': subpipeline "
            f"'{subpipeline}' failed {where}: {inner_message}"
        )

    def envelope(self) -> dict[str, object]:
        """Return the JSON-serialisable failure envelope for this error."""
        return {
            "error": "subpipeline_failed",
            "invocation_node": self.invocation_node_id,
            "subpipeline": self.subpipeline,
            "inner_node": self.inner_node_id,
            "inner_message": self.inner_message,
        }


def _collect_declared_outputs(
    config: PipelineConfig,
    scope: dict[str, str],
    node_output_resolver: Callable[[str, str], str | None],
    runtime_config: dict[str, str] | None = None,
    tolerate_unproduced: bool = False,
) -> dict[str, tuple[str, str]]:
    """Resolve a finished run's declared ``outputs:`` (REQ-PIPELINE-030 AC-003).

    Called from inside :func:`run_pipeline` once the DAG is exhausted, so
    ``scope`` and ``node_output_resolver`` are the very same live scope the
    run's own nodes resolved their inputs against — the run's return contract
    can never disagree with what its nodes saw.

    ``tolerate_unproduced`` (REQ-PIPELINE-135 AC-001) is set for a run that ended on
    a declared ending, captured by its caller or not: a node the run never reached recorded no value,
    so each expression that cannot be resolved reads empty instead of failing the
    call node.

    Returns:
        Map of output name -> ``(value, variable_type_label)``. A fan-out
        aggregated binding resolves to the JSON list the aggregation wrote, so
        it crosses the boundary unchanged (AC-003a).
    """
    collected: dict[str, tuple[str, str]] = {}
    for name, declared in config.outputs.items():
        if tolerate_unproduced:
            value = _resolve_ending_message(
                declared.value, scope, node_output_resolver, runtime_config
            )
        else:
            value = resolve_expression(
                declared.value, scope, node_output_resolver, runtime_config=runtime_config
            )
        collected[name] = (value, "list" if declared.is_list else declared.type)
    return collected


def _execute_nested_pipeline(
    node: PipelineNode,
    workspace_root: Path,
    state: SQLiteStateStore,
    parent_pipeline_id: str,
    run_id: str | None,
    runtime_variables: dict[str, str],
    node_output_resolver: Callable[[str, str], str | None],
    identity_store: IdentityStore | None = None,
    exec_root: Path | None = None,
    parent_storage_key: str | None = None,
    variable_scope_run_id: str | None = None,
    hitl_db_path: Path | None = None,
    registry: StreamRegistry | None = None,
    binding_profile: str | None = None,
    iteration_scopes: dict[str, dict[str, str]] | None = None,
    runtime_config: dict[str, str] | None = None,
    attempt: int = 1,
    node_map: dict[str, PipelineNode] | None = None,
    captured_ending_sink: list[RunEndConfig] | None = None,
    continuation: "ContinuationContext | None" = None,
    recorded_results_are_stale: bool = False,
    entry_plan: "EntryPlan | None" = None,
    item_key: str | None = None,
    config_origins: dict[str, str] | None = None,
    spend_cap_guard: "_SpendCapGuard | None" = None,
) -> str | None:
    """Execute a ``pipeline`` node by running the referenced pipeline as a sub-unit.

    Implements the subpipeline I/O boundary (REQ-PIPELINE-030): the call-site
    ``inputs:`` bindings are resolved in the **parent's** scope and become the
    only parent-derived values the subpipeline can see; the subpipeline's
    declared ``outputs:`` are collected on completion and written to the
    invocation node's per-key output scope, where downstream parent nodes read
    them as ``${nodes.<invocation_id>.<output_key>}``.

    Args:
        node: The pipeline node. Must have a non-None ``pipeline_node_config``.
        workspace_root: Root of the target workspace.
        state: State store shared with the parent pipeline.
        parent_pipeline_id: Parent pipeline identifier for scoping and linking.
        run_id: Optional run identifier; forwarded to the nested execution.
        runtime_variables: Parent pipeline's resolved variable store for
            expression resolution in ``inputs:`` bindings.
        node_output_resolver: Callable for resolving ``${nodes.*}`` references
            in the parent scope.
        identity_store: Optional identity store for run tracking.
        exec_root: Execution CWD root forwarded to the nested run.
        parent_storage_key: Storage key of the invocation node; the scope the
            collected outputs are written under. Defaults to the node's own
            storage key.
        variable_scope_run_id: The parent run's variable-store scope. Defaults
            to the same fallback ``run_pipeline`` applies.
        hitl_db_path: State DB path forwarded to the nested run so a node
            inside the subpipeline spawns its MCP server against the same
            database as the parent (bug-006). Without it the sub-run's agent
            nodes fall back to the default ``~/.artalized/state.db`` and every
            ``write_output`` lands in a database nothing reads.
        registry: The caller's live-output stream registry, forwarded so chunks
            from nodes inside the subpipeline reach the same subscribers as the
            parent's own (bug-008). A sub-run shares the parent's ``run_id``, so
            the monitor's ``(run_id, node_run_id)`` subscription key matches
            without special-casing the boundary; dropping the registry made
            every node inside a subpipeline dark in the monitor.
        binding_profile: The run's trigger-time binding-profile override,
            forwarded so it selects the same profile inside the subpipeline as
            in the parent (bug-008). ``None`` means no override is in force and
            each pipeline resolves its own YAML-declared profile.
        iteration_scopes: Active fan-out branch iteration scopes
            (REQ-PIPELINE-062 AC-001), threaded into the call-site ``inputs:``
            resolution so ``${item.*}`` and any active ``as:`` alias bind to
            this branch's values. ``None`` for a top-level (non-branch)
            invocation, matching every pre-existing call site.
        runtime_config: Parent pipeline's resolved configuration-file scope
            (REQ-PIPELINE-055 AC-002), threaded into the call-site ``inputs:``
            resolution so ``${config.*}`` references resolve against the
            parent's declared settings and overrides.
        attempt: This node's current bounded-retry attempt number
            (REQ-EXTENSION-026), 1 on a node's first and only execution.
            A ``pipeline``-type node inside a retry region re-invokes its
            OWN fresh nested dispatch loop on every attempt (unlike an
            ``agent``/``script`` retry, which re-queues within the SAME
            dispatch loop) -- reusing the prior attempt's `nested_pipeline_id`
            and variable scope let stale nested state (a fan-out region's own
            iteration bookkeeping in particular) leak into the new attempt.
            An attempt greater than 1 is folded into both so each attempt
            gets a genuinely fresh nested run; the OUTER `invocation_key` (and
            therefore the output scope downstream consumers read via
            ``${nodes.<id>.*}``) is deliberately left attempt-invariant, so
            each attempt's result still overwrites the same downstream-visible
            slot -- exactly the "latest attempt wins" semantics an in-loop
            retry already has for an ``agent``/``script`` node.
        node_map: Parent pipeline's node-id-to-node map (REQ-PIPELINE-079
            AC-001/AC-002), needed to translate this ``pipeline`` node's
            ``base_session`` into a storage key when resolving the caller's
            session id to hand down. ``None`` only for a call site that
            cannot carry a cross-boundary ``base_session`` at all (there are
            none left; kept optional so a future call site need not always
            supply it).
        captured_ending_sink: Receives the callee's declared ending when this
            node declares ``capture_ending`` and the callee ended with a captured
            status (REQ-PIPELINE-135), so the caller can record it on the node's
            own node-run. ``None`` when the caller records nothing.
        continuation: The source run the enclosing scope continues, or ``None``.
        recorded_results_are_stale: Whether what the source run recorded inside the
            called pipeline no longer holds, so a continuation runs all of it.
        spend_cap_guard: The run's spend cap guard, shared with the called pipeline so
            both count each other's reserved estimates (REQ-PIPELINE-152).

    Returns:
        Output of the nested pipeline's terminal node, or ``None``.

    Raises:
        NodeExecutionError: If the nested pipeline cannot be found.
        SubpipelineExecutionError: If the nested pipeline fails; the envelope
            names the inner failing node (AC-005).
    """
    cfg = node.pipeline_node_config
    assert cfg is not None

    path = _resolve_pipeline_path(workspace_root, cfg.name)
    if path is None:
        raise NodeExecutionError(
            f"Pipeline node '{node.id}': nested pipeline '{cfg.name}' not found; "
            f"{_pipeline_not_found_detail(workspace_root, cfg.name)}"
        )

    # Resolve the call-site bindings in the PARENT's scope, then overlay the
    # longhand optional entries the call site declared a default for (AC-001b).
    supplied_inputs = {
        name: resolve_expression(
            expr,
            runtime_variables,
            node_output_resolver,
            iteration_scopes=iteration_scopes,
            runtime_config=runtime_config,
        )
        for name, expr in cfg.inputs.items()
    }
    for name, default in cfg.defaults.items():
        supplied_inputs.setdefault(name, default)

    # REQ-EXTENSION-026: a retry attempt beyond the first gets its own
    # attempt-qualified nested pipeline id/scope (see the `attempt` arg
    # docstring above) so a fresh nested dispatch never inherits the prior
    # attempt's fan-out/iteration state.
    attempt_suffix = attempt_scope_suffix(attempt)
    nested_pipeline_id = f"{parent_pipeline_id}/{node.id}{attempt_suffix}"
    state.register_pipeline(
        nested_pipeline_id,
        str(workspace_root),
        parent_pipeline_id=parent_pipeline_id,
        parent_node_id=node.id,
    )
    invocation_key = parent_storage_key or _storage_key(node)
    parent_scope_run_id = (
        variable_scope_run_id
        if variable_scope_run_id is not None
        else (run_id if run_id is not None else parent_pipeline_id)
    )
    # REQ-PIPELINE-079 AC-001/AC-002: resolve the caller-side base session, if
    # this `pipeline` node declares one, exactly as the shared-context
    # dispatch branch resolves a same-pipeline `base_session` -- but scoped to
    # the PARENT's `pipeline_id` and variable-scope run id (both already in
    # scope here), since that scoping difference is the whole boundary
    # crossing. `_select_base_node_id` returns `None` for a callee-side
    # `inputs.<name>` form (meaningless on a `pipeline` node, which only ever
    # carries the caller-side form), so this simply resolves to `None` when
    # `node.base_session` is unset -- an undeclared run enters no new code
    # path (AC-002).
    subpipeline_base_session: str | None = None
    if node.base_session:
        base_node_id = _select_base_node_id(node, node_map or {})
        if base_node_id and node_map is not None:
            subpipeline_base_session = state.get_node_session_id(
                parent_pipeline_id,
                _upstream_storage_key(base_node_id, node_map),
                run_id=parent_scope_run_id,
            )

    # The sub-run resolves its own declared `outputs:` into this map before it
    # returns (arch-001), so nothing here has to rebuild the sub-run's scope or
    # re-parse its config to learn the return contract.
    collected: dict[str, tuple[str, str]] = {}
    captured_statuses = frozenset(node.capture_ending) if node.capture_ending else None
    try:
        terminal_output = run_pipeline(
            nested_pipeline_id,
            path,
            workspace_root,
            state,
            run_id=run_id,
            subpipeline_inputs=supplied_inputs,
            subpipeline_base_session=subpipeline_base_session,
            identity_store=identity_store,
            exec_root=exec_root,
            variable_scope_override=f"{parent_scope_run_id}/{invocation_key}{attempt_suffix}",
            outputs_sink=collected,
            hitl_db_path=hitl_db_path,
            registry=registry,
            binding_profile=binding_profile,
            inherited_config=runtime_config,
            inherited_config_origins=config_origins,
            captured_ending_statuses=captured_statuses,
            inherited_item_key=item_key,
            spend_cap_guard=spend_cap_guard,
            continuation=(
                continuation.child(
                    invocation_key,
                    attempt_suffix,
                    short_id=node.id,
                    upstream_reran=recorded_results_are_stale,
                )
                if continuation is not None
                else None
            ),
            entry_plan=(
                child_scope(entry_plan, node.id)
                if entry_plan is not None and enters_called_pipeline(entry_plan, node.id)
                else None
            ),
        )
    except Exception as exc:
        raise SubpipelineExecutionError(
            invocation_node_id=node.id,
            subpipeline=cfg.name,
            inner_node_id=_failed_node_of(state, nested_pipeline_id),
            inner_message=str(exc),
            scope_run_id=f"{parent_scope_run_id}/{invocation_key}{attempt_suffix}",
        ) from exc

    if captured_statuses is not None:
        collected.update(
            _capture_callee_ending(captured_statuses, captured_ending_sink),
        )

    if node.retry is not None and stub_run_active():
        _steer_nested_pipeline_retry_when_value(node.retry, node.id, collected)

    output_scope = f"nodes.{invocation_key}.output"
    for name, (value, type_label) in collected.items():
        state.set_variable(parent_scope_run_id, output_scope, name, value, type_label)
    return terminal_output


def _capture_callee_ending(
    captured_statuses: frozenset[str],
    captured_ending_sink: list[RunEndConfig] | None,
) -> dict[str, tuple[str, str]]:
    """Take a captured callee ending out of the run and return the call node's three outputs.

    REQ-PIPELINE-135 AC-001/AC-002: a callee ending with a captured status is taken
    out of the run-level cell, so the caller's loop finds none and continues; an
    ending with another status stays in the run and ends it as before. Every
    execution writes ``ended``, ``end_status`` and ``end_message``: a callee that
    completed without ending leaves them false and empty.
    """
    taken = take_declared_run_ending(captured_statuses)
    if taken is not None and captured_ending_sink is not None:
        captured_ending_sink.append(taken)
    return {
        "ended": (json.dumps(taken is not None), CAPTURED_ENDING_OUTPUT_TYPES["ended"]),
        "end_status": (
            taken.status if taken is not None else "",
            CAPTURED_ENDING_OUTPUT_TYPES["end_status"],
        ),
        "end_message": (
            taken.message if taken is not None else "",
            CAPTURED_ENDING_OUTPUT_TYPES["end_message"],
        ),
    }


def _steer_nested_pipeline_retry_when_value(
    retry: "RetryConfig", node_id: str, collected: dict[str, tuple[str, str]]
) -> None:
    """Steer a ``pipeline``-type retry node's nested output for a forced path label.

    REQ-EXTENSION-026: a bounded ``retry:`` block may be declared on a
    ``pipeline`` node (e.g. ``call_review`` wrapping a review pipeline),
    whose typed outputs are collected from the nested sub-run's own declared
    ``outputs:`` rather than synthesized directly by this node's own dispatch
    -- ``retry_when_steering.apply_forced_retry_when_value`` only ever steers a
    ``script``/``agent`` node's OWN synthesized schema, so it never reaches a
    ``pipeline`` node's nested value. Without this, `retry.when`'s key is
    always whatever the nested run's own leaf node happened to synthesize
    (e.g. a "number" field always defaults to ``0``), so every one of this
    node's four aliased path labels (REQ-EXTENSION-026 task-05/06) would
    observe the exact same value and path enumeration's forced coverage would
    be meaningless for this node. Mirrors ``apply_forced_retry_when_value``'s
    satisfy/violate convention exactly (only ``==``/``!=`` handled; any other
    operator is left alone rather than guessed at), operating on the
    collected ``(value_str, type_label)`` tuple this function's caller is
    about to persist to the parent's variable scope.
    """
    override = stub_run_branch_override(node_id)
    if override is None:
        return
    satisfy = override != "false"
    for clause in retry.when.node_clauses:
        if clause.key not in collected or clause.operator not in ("==", "!="):
            continue
        _value, type_label = collected[clause.key]
        satisfy_clause = satisfy if clause.operator == "==" else not satisfy
        literal = clause.literal
        if satisfy_clause:
            steered = literal
        elif isinstance(literal, str):
            steered = f"not-{literal}"
        elif isinstance(literal, bool):
            steered = not literal
        elif isinstance(literal, (int, float)):
            steered = literal + 1
        else:
            steered = None
        collected[clause.key] = ("" if steered is None else str(steered), type_label)
        if not satisfy:
            # One violated clause falsifies a conjunction; steer no further.
            return


def _failed_node_of(state: SQLiteStateStore, pipeline_id: str) -> str | None:
    """Return the node a failed pipeline stopped at, or ``None`` when unknown.

    The engine records ``current_node`` on every terminal node failure, so a
    subpipeline's failure envelope can name the inner node without the parent
    inspecting the nested run's node table.
    """
    row = state.get_pipeline(pipeline_id)
    if row is None:
        return None
    current = row.get("current_node")
    return current if isinstance(current, str) and current else None


def _load_trigger_inputs(identity_store: IdentityStore, run_id: str) -> dict[str, str]:
    """Load trigger-time inputs from a run's ``trigger_metadata`` (REQ-PIPELINE-035).

    The server's trigger handler serialises the validated caller inputs as a
    JSON object into ``runs.trigger_metadata``; this reads them back for the
    ``--run-id`` execution path so ``${pipeline.<input_id>}`` resolves.

    Returns an empty dict when the run is unknown, the metadata is absent, the
    non-input sentinel (e.g. ``"source:cli"``) is stored, or the payload is not
    a JSON object. All values are coerced to ``str`` to match the runtime
    variable store. Failures are non-fatal — a malformed payload simply yields
    no overrides, so the declared input defaults still apply.
    """
    run = identity_store.get_run(run_id)
    if run is None:
        return {}
    raw = run.get("trigger_metadata")
    if not raw or not isinstance(raw, str):
        return {}
    try:
        parsed = json.loads(raw)
    except (json.JSONDecodeError, ValueError):
        return {}
    if not isinstance(parsed, dict):
        return {}
    return {str(key): str(value) for key, value in parsed.items()}


# Fields the Autonomous Pipeline Monitor (REQ-PLATFORM-030) may patch on a
# not-yet-started target node: prompt text + model selection only, per the
# requirement's resolved Open Question #3 ("Scope of autonomous patches").
# An allowlist -- not the blocklist `patch_and_resume` (REQ-PIPELINE-073)
# uses -- so a structural DAG field can never reach a node's config through
# this path regardless of what the server-side writer validated.
MONITOR_PATCHABLE_NODE_FIELDS: frozenset[str] = frozenset({"model", "additional_context"})


def _apply_pending_monitor_patch(
    identity_store: IdentityStore | None,
    run_id: str | None,
    storage_key: str,
    exec_node: PipelineNode,
) -> PipelineNode:
    """Merge a queued Autonomous Pipeline Monitor patch onto `exec_node`.

    REQ-PLATFORM-030 AC-005: "node configs are patched immediately before
    execution" for a not-yet-started target node. Called once per node,
    immediately before `_execute_node_with_output_retry` dispatches it — the
    literal "immediately before execution" moment. A no-op (returns
    `exec_node` unchanged) whenever no patch is queued, which is every node
    of every pipeline that is not currently a monitor target: this hook
    carries zero behavior change for existing runs.

    Only consulted for server-triggered runs (`run_id` and `identity_store`
    both present) — a pending-patch row is written against a `runs.id`,
    which exists only for server-triggered executions in the first place.
    The row is consumed (read then deleted) unconditionally once found, so a
    malformed or empty patch cannot re-apply to a later re-execution of the
    same node (e.g. an AC-008 output-validation retry).
    """
    if identity_store is None or run_id is None:
        return exec_node
    row = identity_store.get_pending_node_patch(run_id, storage_key)
    if row is None:
        return exec_node
    identity_store.delete_pending_node_patch(run_id, storage_key)
    try:
        patch = json.loads(row["patch"])
    except (json.JSONDecodeError, TypeError):
        return exec_node
    if not isinstance(patch, dict):
        return exec_node
    allowed_fields = {
        key: value for key, value in patch.items() if key in MONITOR_PATCHABLE_NODE_FIELDS
    }
    if not allowed_fields:
        return exec_node
    return replace(exec_node, **allowed_fields)


def _load_invocation_context(
    identity_store: IdentityStore, run_id: str
) -> InvocationContext | None:
    """Load a run's persisted invocation context (REQ-UI-063 AC-004).

    Reads the ``invocation_context`` JSON column the server writes at trigger
    time — identically, whether it was resolved from a terminal caller's
    ambient facts or from a launcher-supplied declared context-field value
    (both paths call the server's ``resolve_invocation_context``). Mirrors
    ``_load_trigger_inputs``'s DB-read shape.

    Returns ``None`` when the run is unknown or carries no invocation context
    (pre-feature runs, or a trigger source that never resolved one) so callers
    fall back to the declared field's empty-string default.
    """
    run = identity_store.get_run(run_id)
    if run is None:
        return None
    return InvocationContext.from_json(run.get("invocation_context"))


def _apply_review_edit(
    edited_output: object,
    producer_schema: dict[str, OutputField],
    state: SQLiteStateStore,
    variable_scope_run_id: str,
    producer_storage_key: str,
) -> str:
    """Return the review node's output for an edited approval (REQ-SERVER-041).

    A string edit (producer without a typed output schema) is the output
    verbatim. A ``{key: value}`` edit (typed producer) becomes the JSON
    envelope a typed producer's output already is, and its values replace the
    producer's stored typed outputs so a downstream ``${nodes.<producer>.<key>}``
    reference reads the reviewer's value rather than the superseded one. The
    server validated the edit against the schema before resolving the item.
    """
    if not isinstance(edited_output, dict):
        return str(edited_output)
    if producer_schema:
        state.set_variables(
            variable_scope_run_id,
            f"nodes.{producer_storage_key}.output",
            [
                (
                    key,
                    json.dumps(value) if not isinstance(value, str) else value,
                    infer_variable_type(value),
                )
                for key, value in edited_output.items()
            ],
        )
    return json.dumps(edited_output)


def _validate_node_outputs(
    node: PipelineNode,
    storage_key: str,
    output: str,
    workspace_root: Path,
    state: SQLiteStateStore,
    variable_scope_run_id: str,
    run_id: str | None,
    pipeline_id: str,
    typed_payload: str | None = None,
) -> None:
    """Validate and store a node's outputs against the assets the node runs under.

    A node executing from a run-scoped patched copy (REQ-PIPELINE-097) is
    validated against its patched ``contract.json`` too, so the overlay is
    entered here rather than at each caller.
    """
    with node_patched_copy_overlay(
        workspace_root,
        patched_copy_run_id(run_id, pipeline_id),
        node,
        variable_scope_run_id,
        with_shadow_pack_root=False,
    ):
        _validate_and_store_outputs(
            node,
            storage_key,
            output,
            workspace_root,
            state,
            variable_scope_run_id,
            typed_payload=typed_payload,
        )


@dataclass(frozen=True)
class _NodeExecutionResult:
    """What `_execute_node_with_output_retry` hands its caller.

    ``validation_error`` is ``None`` on success; when non-``None`` the retry
    budget was exhausted and the caller records the terminal failure.
    ``recovered_by_watchdog`` (REQ-PIPELINE-060) is ``True`` only when the
    generic-exception branch's own terminal-failure call was recovered by the
    Agent Watchdog; ``watchdog_confidence`` (bug-001) is the score that cleared
    its gate and ``patched_copy`` (REQ-PIPELINE-097) the reference of the
    run-scoped patched copy the node was re-run from when that is what
    recovered it. ``patched_rerun`` re-runs the node from such a copy with its
    original resolved inputs; a caller that records a terminal failure of its
    own (schema-validation exhaustion) hands it to `_fail_node_terminal`.
    """

    output: str
    session_id: str | None
    validation_error: OutputValidationError | None
    recovered_by_watchdog: bool = False
    watchdog_confidence: float | None = None
    patched_copy: dict[str, object] | None = None
    repair_finding: dict[str, object] | None = None
    patched_rerun: "_PatchedRerun | None" = None


def _resolve_node_working_directory(
    node: PipelineNode,
    base_root: Path,
    workspace_root: Path,
    runtime_variables: dict[str, str],
    node_output_resolver: Callable[[str, str], str | None],
    runtime_config: dict[str, str] | None,
    iteration_scopes: dict[str, dict[str, str]] | None = None,
) -> Path:
    """Return the directory ``node`` starts in (REQ-PIPELINE-126 AC-005).

    A node with no ``working_directory:`` keeps the run's execution root
    (``base_root``), or the workspace root once the run removed the worktree it started in. A declared value is an input expression resolved now, with
    the node's own scope; a relative path is taken against the execution root.
    The directory must exist and lie inside the workspace or the execution root
    -- anything else is refused before the node starts, so a stray expression can
    never point an agent at an arbitrary place on the host.

    Raises:
        NodeExecutionError: The resolved path is empty, not a directory, or
            outside both the workspace and the execution root.
    """
    base_root = surviving_execution_root(base_root, workspace_root)
    if node.working_directory is None or stub_run_active():
        # A stubbed run synthesizes every upstream value, so the expression names no real
        # directory; the stub run exercises routing, not where an agent would start.
        note_working_directory(base_root)
        return base_root
    resolved = resolve_expression(
        node.working_directory,
        runtime_variables,
        node_output_resolver,
        iteration_scopes=iteration_scopes,
        runtime_config=runtime_config,
    ).strip()
    if not resolved:
        raise NodeExecutionError(
            f"node '{node.id}': 'working_directory' '{node.working_directory}' resolved to an "
            f"empty path"
        )
    candidate = Path(resolved)
    directory = (candidate if candidate.is_absolute() else base_root / candidate).resolve()
    allowed_roots = (workspace_root.resolve(), base_root.resolve())
    if not any(directory == root or root in directory.parents for root in allowed_roots):
        raise NodeExecutionError(
            f"node '{node.id}': 'working_directory' resolved to '{directory}', which is outside "
            f"the workspace '{allowed_roots[0]}' and the run's execution root '{allowed_roots[1]}'"
        )
    if not directory.is_dir():
        raise NodeExecutionError(
            f"node '{node.id}': 'working_directory' resolved to '{directory}', which is not a "
            f"directory"
        )
    note_working_directory(directory)
    return directory


def _take_non_interactive_outcome(
    node: PipelineNode,
    outcome: NonInteractiveOutcome,
    storage_key: str,
    state: SQLiteStateStore,
    run_id: str,
) -> _NodeExecutionResult:
    """Complete a gate with the outcome it declares for a non-interactive run (REQ-PIPELINE-126 AC-003).

    The node does not run and nothing asks a human. A ``continue`` outcome writes
    its declared values where the node's own typed outputs would have been
    written, so downstream references resolve exactly as after a normal run; an
    ``ends_run`` outcome writes nothing, and the run ending is declared by the
    caller once the node completes.
    """
    values = dict(outcome.outputs)
    # The text a run of the node would have printed reads empty, so a reference to it resolves.
    stored = {**{key: "" for key in node.stdout_output_keys}, **values}
    if stored:
        state.set_variables(
            run_id,
            f"nodes.{storage_key}.output",
            [
                (
                    key,
                    json.dumps(value) if not isinstance(value, str) else value,
                    infer_variable_type(value),
                )
                for key, value in stored.items()
            ],
        )
    return _NodeExecutionResult(
        output=json.dumps(values) if values else "", session_id=None, validation_error=None
    )


def _run_end_condition_holds(
    node: PipelineNode,
    condition: RunEndCondition,
    channel: str | None,
    resolver: Callable[[str, str], str | None],
    type_resolver: Callable[[str, str], str | None],
) -> bool:
    """Whether ``node``'s own just-completed outcome satisfies an ``ends_run.when`` (REQ-PIPELINE-127 AC-001).

    ``channel`` is the routing channel the node's exit signal selected. A typed
    output is decoded by its recorded type, as an edge condition does, before it
    is compared; a value the node did not record never holds.
    """
    if condition.channel is not None:
        return channel == condition.channel
    raw_value = resolver(node.id, condition.output)
    if raw_value is None:
        return False
    value_type = type_resolver(node.id, condition.output)
    value: object = raw_value
    if value_type is not None and value_type != "string":
        try:
            value = json.loads(raw_value)
        except json.JSONDecodeError as exc:
            raise NodeExecutionError(
                f"'ends_run.when' on node '{node.id}': its recorded {value_type} output "
                f"'{condition.output}' is not valid JSON and cannot be compared ({exc})"
            ) from exc
    return (
        isinstance(value, bool) == isinstance(condition.equals, bool) and value == condition.equals
    )


def _declare_node_run_ending(
    node: PipelineNode,
    runtime_variables: dict[str, str],
    node_output_resolver: Callable[[str, str], str | None],
    runtime_config: dict[str, str] | None,
    channel: str | None = None,
    node_output_type_resolver: Callable[[str, str], str | None] | None = None,
) -> None:
    """Declare the ending the just-completed ``node`` gives the run, message resolved (REQ-PIPELINE-126 AC-004).

    A conditioned ending (REQ-PIPELINE-127) is declared only when the node's own
    outcome -- its ``channel`` or a typed output -- satisfies the condition; otherwise
    the node routes along its edges as if it declared no ending.
    """
    ending = _node_run_ending(node)
    if ending is None:
        return
    if ending.when is not None and not _run_end_condition_holds(
        node,
        ending.when,
        channel,
        node_output_resolver,
        node_output_type_resolver or (lambda _node_id, _key: None),
    ):
        return
    declare_run_ending(
        ending.status,
        _resolve_ending_message(
            ending.message, runtime_variables, node_output_resolver, runtime_config
        ),
    )


def _resolve_ending_message(
    template: str,
    runtime_variables: dict[str, str],
    node_output_resolver: Callable[[str, str], str | None],
    runtime_config: dict[str, str] | None,
) -> str:
    """Resolve a run-ending message; an expression that has no value reads empty.

    The message is written for the human who reads the run, at the moment the run
    ends, so a node that did not run (or published no value for the key) must not turn
    the ending into a different failure. Each ``${...}`` token is resolved on its own
    and one that cannot be resolved is replaced by the empty string.
    """

    def resolve_token(match: "re.Match[str]") -> str:
        try:
            return resolve_expression(
                match.group(0),
                runtime_variables,
                node_output_resolver,
                runtime_config=runtime_config,
            )
        except NodeExecutionError:
            return ""

    return _EXPR_TOKEN_RE.sub(resolve_token, template)


def _node_run_ending(node: PipelineNode) -> RunEndConfig | None:
    """The ending completing ``node`` gives the run, or ``None`` (REQ-PIPELINE-126 AC-003/AC-004).

    A gate in a non-interactive run takes its declared ``non_interactive``
    outcome, which may itself end the run; otherwise the node's own ``ends_run``.
    """
    if node.non_interactive is not None and run_is_non_interactive():
        if node.non_interactive.ends_run is not None:
            return node.non_interactive.ends_run
    return node.ends_run


def _output_retry_error_context(node: PipelineNode, exc: OutputValidationError) -> str:
    """Build the re-prompt that asks an agent to correct its schema-invalid output.

    A ``write_output`` node rewrites only the offending key, since the keys it
    already wrote are preserved. A ``final_message`` node (REQ-PIPELINE-116)
    persisted nothing, so it is asked to end its reply with a corrected,
    complete structured block.
    """
    prefix = f"Your previous output failed schema validation: {json.dumps(exc.envelope())}. "
    if node.output_delivery == OutputDelivery.FINAL_MESSAGE:
        return prefix + (
            "Correct the output and end your reply with a corrected, complete "
            "```json block holding every declared output key -- nothing from "
            "your previous reply was kept, so resend all of them."
        )
    return prefix + (
        "Correct the output and call write_output again with a conforming "
        "value -- only the offending key needs to be rewritten; keys you "
        "already wrote correctly are preserved and do not need to be resent."
    )


def _execute_node_with_output_retry(
    *,
    node: PipelineNode,
    exec_node: PipelineNode,
    storage_key: str,
    node_id: str,
    config: PipelineConfig,
    workspace_root: Path,
    model_mapping: dict[str, str],
    pipeline_id: str,
    predecessor_session_id: str | None,
    branch_keys: list[str],
    run_id: str | None,
    variable_scope_run_id: str,
    node_run_ids: dict[str, str],
    record_node_runs: bool,
    registry: StreamRegistry | None,
    upstream_input: str | None,
    hitl_db_path: Path | None,
    engine_config: EngineConfig,
    state: SQLiteStateStore,
    identity_store: IdentityStore | None,
    script_output_sink: dict[str, str],
    exec_root: Path,
    watchdog_ctx: "_WatchdogInvocationContext | None" = None,
    mcp_node_id: str | None = None,
    interpolated_inputs: dict[str, str] | None = None,
    pipeline_pack: str | None = None,
    resolved_inputs: dict[str, str] | None = None,
    instance_index: int,
) -> _NodeExecutionResult:
    """Run a node's execute -> validate cycle with AC-008 bounded retry.

    REQ-PIPELINE-033 AC-008: an ``agent`` node whose captured output fails
    schema validation is re-invoked up to
    ``engine_config.agent_output_retry_budget`` times before hard failing.
    Every other node type gets ``retry_budget = 0``, so the loop body runs
    exactly once and behaves exactly as before -- deterministic
    ``script``/``agent_router`` outputs are never re-prompted.

    Each failed validation attempt discards only its schema-undeclared output
    rows (bug-011) so a stale, undeclared key cannot fail the next attempt's
    unknown-key check, while every declared key -- valid or not -- survives
    so the agent only needs to rewrite the key(s) the validation error names,
    matching AC-008's UPSERT-based correction contract. It then injects the
    specific validation error as context and resumes the SAME session
    (regardless of the node's own declared ``context:`` mode) so the agent can
    see and correct its own immediately-prior mistake.

    ``script_output_sink`` is cleared and repopulated on every attempt; the
    caller reads the final attempt's sink to build the completed node's
    output_detail.

    ``mcp_node_id`` (REQ-PIPELINE-062 AC-002/AC-003) overrides the identity an
    ``agent`` node's auto-wired MCP server spawns under (``ARTALIZED_NODE_ID``)
    and is otherwise ``None``, which leaves every pre-existing call site's
    behavior (the node's own storage key) unchanged. An interior branch
    invocation passes its branch-qualified storage key so two branch
    instances of the same agent node write ``write_output`` to distinct
    variable-store scopes instead of colliding.

    ``instance_index`` is the discriminator the caller's ``record_node_start`` used, so a
    failure recorded here lands on the row of the attempt that failed.

    An execution-level failure (not a schema-validation failure) is never
    retried: the node_run is transitioned to FAILED here and the exception
    re-raised, so the caller never sees a non-terminal node_run.

    Returns a `_NodeExecutionResult`. When ``recovered_by_watchdog``
    (REQ-PIPELINE-060) is set, ``validation_error`` is ``None`` and the caller
    must treat the result exactly like an ordinary success, without re-running
    schema validation on the recovered value (the confidence gate the Agent
    Watchdog cleared, or the successful patched re-run, is the trust mechanism
    for that value instead).

    Accepted debt (arch-007, non-blocking): this function takes 22
    keyword-only parameters, mostly a pass-through slice of ``run_pipeline``'s
    local scope carved out for the AC-008 retry loop. Grouping the
    pass-through values (``config``, ``workspace_root``, ``model_mapping``,
    ``pipeline_id``, ``engine_config``, ``state``, ``identity_store``,
    ``registry``, ``hitl_db_path``) into a small execution-context object
    would shrink the signature; deferred for now since the single call site
    in ``run_pipeline`` already keys every argument, so the size is a
    readability/testability concern rather than a correctness risk.
    """
    single_shot_route = resolve_single_shot_route(node, config) if node.single_shot else None
    retry_budget = _resolve_output_retry_budget(node, engine_config, single_shot_route)
    attempt_node = exec_node
    attempt_predecessor_session_id = predecessor_session_id
    validation_error: OutputValidationError | None = None
    output: str = ""
    session_id: str | None = None

    def rerun_from_patched_copy() -> tuple[str, str | None]:
        """Re-run the node on its original inputs (REQ-PIPELINE-097).

        The patched assets are picked up by the resolvers every execution of
        the node goes through (`runner.execute_node` overlays the copy), so this
        is the ordinary execute -> validate cycle on the original arguments.
        Usage is recorded under the node run's own ledger as a
        ``watchdog_recovery`` invocation, and no node-run state is written: the
        caller's normal completion path writes the completion exactly once.
        Raises whatever the execution or the typed-output validation raises,
        which the funnel reads as a failed re-run.
        """
        script_output_sink.clear()
        rerun_output, rerun_session_id = execute_node(
            exec_node,
            config,
            workspace_root,
            model_mapping,
            pipeline_id,
            predecessor_session_id,
            branch_keys,
            run_id=run_id,
            node_run_id=(node_run_ids.get(node_id) if record_node_runs else None),
            registry=registry,
            upstream_input=upstream_input,
            db_path=hitl_db_path,
            output_sink=script_output_sink,
            exec_root=exec_root,
            pipeline_pack=pipeline_pack,
            resolved_inputs=resolved_inputs,
            variable_scope=variable_scope_run_id,
            mcp_node_id=mcp_node_id,
            interpolated_inputs=interpolated_inputs,
            invocation_kind="watchdog_recovery",
            engine_default_cache_ttl=engine_config.default_cache_ttl,
            single_shot_route=single_shot_route,
        )
        _validate_node_outputs(
            node,
            storage_key,
            rerun_output,
            workspace_root,
            state,
            variable_scope_run_id,
            run_id,
            pipeline_id,
            typed_payload=script_output_sink.get(TYPED_OUTPUT_SINK_KEY),
        )
        return rerun_output, rerun_session_id

    for attempt in range(retry_budget + 1):
        script_output_sink.clear()
        try:
            output, session_id = execute_node(
                attempt_node,
                config,
                workspace_root,
                model_mapping,
                pipeline_id,
                attempt_predecessor_session_id,
                branch_keys,
                run_id=run_id,
                node_run_id=(node_run_ids.get(node_id) if record_node_runs else None),
                registry=registry,
                upstream_input=upstream_input,
                db_path=hitl_db_path,
                output_sink=script_output_sink,
                exec_root=exec_root,
                pipeline_pack=pipeline_pack,
                resolved_inputs=resolved_inputs,
                # bug-006: the MCP's variable-store identity must follow the
                # engine's own variable scope, not the raw run id. A sub-run
                # keeps the parent's `run_id` (so `node_runs` and the on-disk
                # run directory stay addressable) while namespacing its
                # `run_variables` per invocation, so an agent node inside a
                # subpipeline would otherwise write its outputs to a scope
                # `_collect_mcp_written_outputs` never reads back.
                variable_scope=variable_scope_run_id,
                mcp_node_id=mcp_node_id,
                interpolated_inputs=interpolated_inputs,
                # REQ-PIPELINE-082 AC-001: the first attempt (attempt == 0)
                # records under the node type's own default ledger kind; a
                # retry (schema-invalid output) reuses the same node_run_id
                # and records as `output_schema_retry` instead, so the
                # ledger's kind column tells the two apart.
                invocation_kind="output_schema_retry" if attempt > 0 else None,
                engine_default_cache_ttl=engine_config.default_cache_ttl,
                single_shot_route=single_shot_route,
            )
        except BatchParked:
            # REQ-PIPELINE-131: a batch node handed its request to the coordinator and
            # waits for the job; the node run is parked, never failed.
            parked_node_run_id = node_run_ids.get(node_id) if record_node_runs else None
            if parked_node_run_id is not None and identity_store is not None:
                identity_store.transition_node_run(
                    parked_node_run_id, NodeRunStatus.WAITING_FOR_BATCH
                )
            raise
        except Exception as exc:
            # An execution-level failure (not a schema-validation failure) is
            # never retried, at any attempt. Catch every Exception, not just
            # NodeExecutionError, so node_runs always reaches terminal.
            failed_output, failed_output_detail = _captured_failure_output(script_output_sink)
            outcome = _fail_node_terminal(
                state,
                identity_store,
                pipeline_id,
                storage_key,
                node_id,
                record_node_runs,
                node_run_ids,
                _compose_node_failure_reason(exc, script_output_sink),
                variable_scope_run_id,
                output=failed_output,
                output_detail=failed_output_detail,
                node_type=node.type.value,
                watchdog_ctx=watchdog_ctx,
                node=node,
                repository_access=node_repository_access(config, node),
                workspace_root=workspace_root,
                db_path=hitl_db_path,
                instance_index=instance_index,
                patched_rerun=rerun_from_patched_copy,
                exit_code=exc.returncode if isinstance(exc, ScriptNodeExitError) else None,
            )
            if not outcome.recovered:
                raise
            # REQ-PIPELINE-060: the Agent Watchdog repaired/synthesized this
            # node's output. Schema validation never ran against it -- the
            # confidence gate already cleared is the trust mechanism for a
            # recovered value -- so return directly rather than falling
            # through to the validation step below.
            return _NodeExecutionResult(
                output=outcome.output,
                session_id=outcome.session_id,
                validation_error=None,
                recovered_by_watchdog=True,
                watchdog_confidence=outcome.confidence,
                patched_copy=outcome.patched_copy,
                repair_finding=outcome.repair_finding,
                patched_rerun=rerun_from_patched_copy,
            )

        # Validate the captured outputs against the node's declared typed
        # schema and store the validated values in the variable store
        # (REQ-PIPELINE-032).
        try:
            _validate_node_outputs(
                node,
                storage_key,
                output,
                workspace_root,
                state,
                variable_scope_run_id,
                run_id,
                pipeline_id,
                typed_payload=script_output_sink.get(TYPED_OUTPUT_SINK_KEY),
            )
            validation_error = None
            break
        except OutputValidationError as exc:
            validation_error = exc
            if attempt >= retry_budget:
                break
            # bug-011: only drop keys the schema does NOT declare (executor
            # drift) rather than the whole output scope. A declared key --
            # valid or not -- survives untouched, so a key the agent
            # reasonably does not rewrite on the next attempt is not
            # spuriously reported as "missing" (an artifact of the retry
            # mechanism, not a real correction failure); the AC-004 UPSERT
            # still corrects an in-place value when the agent does rewrite it.
            if node.type == NodeType.AGENT:
                declared_keys = set(_resolve_node_output_schema(node, workspace_root).keys())
                state.clear_undeclared_keys(
                    variable_scope_run_id, f"nodes.{storage_key}.output", declared_keys
                )
            error_context = _output_retry_error_context(node, exc)
            combined_context = (
                f"{attempt_node.additional_context}\n\n{error_context}"
                if attempt_node.additional_context
                else error_context
            )
            attempt_node = replace(
                attempt_node,
                additional_context=combined_context,
                context=ContextMode.SHARED,
            )
            attempt_predecessor_session_id = session_id
        except VariableSizeError as exc:
            # bug-014: AC-010's 1MB per-value cap is a hard failure, not a
            # schema-correction case -- retrying would not shrink an oversize
            # value, and AC-008's retry contract is scoped to REQ-PIPELINE-032
            # schema validation only. Route through the same terminal-failure
            # sequence as the execution-level failure above (never retried),
            # using the structured envelope for failure_reason exactly as
            # OutputValidationError does.
            error_detail = json.dumps(exc.envelope())
            failed_output, failed_output_detail = _captured_failure_output(script_output_sink)
            _fail_node_terminal(
                state,
                identity_store,
                pipeline_id,
                storage_key,
                node_id,
                record_node_runs,
                node_run_ids,
                error_detail,
                variable_scope_run_id,
                output=failed_output,
                output_detail=failed_output_detail,
                node_type=node.type.value,
                node=node,
                repository_access=node_repository_access(config, node),
                workspace_root=workspace_root,
                db_path=hitl_db_path,
                instance_index=instance_index,
            )
            raise

    return _NodeExecutionResult(
        output=output,
        session_id=session_id,
        validation_error=validation_error,
        patched_rerun=rerun_from_patched_copy,
    )


@dataclass(frozen=True)
class _RunContext:
    """Shared per-run dependencies threaded through per-branch region execution.

    Carved out of ``run_pipeline``'s local scope so the fan-out region executor
    (REQ-PIPELINE-031) can run interior nodes once per branch without a large
    parameter list. ``flat_resolver`` is the top-level ``${nodes.*}`` resolver
    used for references that leave the current branch's region.
    """

    config: PipelineConfig
    node_map: dict[str, PipelineNode]
    workspace_root: Path
    exec_root: Path
    # REQ-PLATFORM-037 AC-005: the pipeline's own pack, computed once in
    # `run_pipeline` via `pack_of_pipeline_path` (never `config.pack`, which is
    # populated only as a binding-resolution side effect and stays `None` for
    # a pipeline that needs none -- see the computation site's own comment).
    pipeline_pack: str | None
    model_mapping: dict[str, str]
    engine_config: EngineConfig
    pipeline_id: str
    run_id: str | None
    variable_scope_run_id: str
    runtime_variables: dict[str, str]
    state: SQLiteStateStore
    identity_store: "IdentityStore | None"
    registry: StreamRegistry | None
    hitl_db_path: Path | None
    flat_resolver: Callable[[str, str], str | None]
    # Mirrors `flat_resolver`'s exact scope/key derivation but returns the
    # referenced value's recorded variable-store type instead of its value
    # (REQ-PIPELINE-035 double-encoding fix) -- used by
    # `_make_branch_type_resolver`/`_decode_structured_inputs` to decode a
    # bare ${nodes.*} reference that falls through a branch's own region.
    flat_type_resolver: Callable[[str, str], str | None]
    binding_profile: str | None = None
    runtime_config: dict[str, str] = field(default_factory=dict)
    # REQ-PIPELINE-063: the run-level `max_budget` accumulator, created once
    # by `run_pipeline` and shared by every branch node's `_WatchdogInvocationContext`
    # so the cap is enforced cumulatively across the whole run.
    watchdog_run_budget: "_WatchdogRunBudget | None" = None
    history_stamper: "_NodeHistoryStamper | None" = None
    # REQ-BUG-035: the completed branches of a sequential fan-out that a
    # continuation takes over from its source run instead of running again.
    continuation_branches: BranchReuse | None = None
    # The fan-outs that already took their part of `continuation_branches` over.
    resumed_fan_outs: set[str] = field(default_factory=set)
    # The fan-out branch key of the pipeline node that called this run, so every
    # node run of a called pipeline names the branch it ran in.
    inherited_item_key: str | None = None
    # A called pipeline cannot park at a batch job: the run waits as one unit, so the
    # job's answer could not be handed back to the calling node (REQ-PIPELINE-131).
    called_pipeline: bool = False
    # REQ-PIPELINE-152: the run-level spend cap, None for an uncapped run.
    spend_cap_guard: "_SpendCapGuard | None" = None


class _SpendCapGuard:
    """Admits an agent session only while the run stays within its token cap (REQ-PIPELINE-152).

    Measured tokens come from the run's usage ledger; the estimates of sessions already
    admitted but not yet ended are reserved, so concurrent branches never overrun the cap
    together. A session whose whole spend was not measured, because it reported no usage or the
    engine ended it, keeps the unmeasured rest of its estimate reserved. A session that declares
    no estimate cannot be bounded and is refused. One guard serves a run and every pipeline it
    calls, so their reservations count together.
    """

    def __init__(self, identity_store: IdentityStore, run_id: str, cap_tokens: int) -> None:
        self._identity_store = identity_store
        self._run_id = run_id
        self._cap_tokens = cap_tokens
        self._reserved_tokens = 0
        self._lock = threading.Lock()

    def refusal_of(self, estimate_tokens: int | None) -> str | None:
        """Reserve the session's estimate and return None, or the reason it may not start."""
        if estimate_tokens is None:
            return SPEND_ESTIMATE_MISSING_REASON
        refusal = None
        with self._lock:
            projected = (
                self._identity_store.run_measured_tokens(self._run_id)
                + self._reserved_tokens
                + estimate_tokens
            )
            if projected <= self._cap_tokens:
                self._reserved_tokens += estimate_tokens
            else:
                refusal = SPEND_CAP_SKIP_REASON
        return refusal

    def settle(self, estimate_tokens: int, measured_tokens: int, whole: bool) -> None:
        """Replace an ended session's reservation by its measured tokens, now in the ledger.

        `whole` says that they are all it spent; otherwise the rest of the estimate stays reserved.
        """
        released = estimate_tokens if whole else min(estimate_tokens, measured_tokens)
        with self._lock:
            self._reserved_tokens -= released


def _make_spend_cap_guard(identity_store: "IdentityStore | None", run_id: str | None):
    """Return the run's guard, or None when the run has no cap."""
    guard = None
    if identity_store is not None and run_id is not None:
        cap_tokens = identity_store.run_spend_cap_tokens(run_id)
        if cap_tokens is not None:
            guard = _SpendCapGuard(identity_store, run_id, cap_tokens)
    return guard


def _refuse_unbounded_sessions(config: PipelineConfig) -> None:
    """Refuse a capped run whose pipeline has an agent session no item estimate can bound.

    Only a fan-out item carries an estimate, so a session outside every fan-out region
    would spend without limit under the cap (REQ-PIPELINE-152).

    Raises:
        PipelineStartupError: naming the nodes at fault, before any node runs.
    """
    in_region = {
        node_id for region in config.fan_out_regions.values() for node_id in region.interior_ids
    }
    unbounded = [
        node.id for node in config.nodes if _records_session(node) and node.id not in in_region
    ]
    if unbounded:
        raise PipelineStartupError(
            f"the run has a spend cap, but agent node(s) {', '.join(unbounded)} run outside a "
            "fan-out region and declare no estimate the cap could bound"
        )


def _adopt_waiting_batch_node_run(
    identity_store: IdentityStore, run_id: str, storage_key: str
) -> dict | None:
    """Re-enter the node run a batch node parked under, so it reads its job's answer (AC-003)."""
    waiting = identity_store.find_waiting_batch_node_run(run_id, storage_key)
    if waiting is not None:
        identity_store.transition_node_run(waiting["id"], NodeRunStatus.RUNNING)
    return waiting


def _completed_branch_node_output(ctx: _RunContext, storage_key: str, attempt: int) -> str | None:
    """The recorded output of an interior node a resumed region finished before it parked.

    Only the current attempt counts: a node finished in an earlier one has to run again.
    Only a run that holds batch jobs ever re-enters a region, so every other run
    returns ``None`` without a query beyond the job lookup.
    """
    if ctx.run_id is None or ctx.identity_store is None:
        return None
    if not ctx.identity_store.run_has_batch_jobs(ctx.run_id):
        return None
    if ctx.identity_store.find_completed_node_run(ctx.run_id, storage_key, attempt) is None:
        return None
    stored = ctx.state.get_variable(
        ctx.variable_scope_run_id, f"nodes.{storage_key}.output", DEFAULT_OUTPUT_CHANNEL
    )
    return stored if stored is not None else ""


def _drop_pending_batch_requests(ctx: _RunContext) -> list[str]:
    """Forget every request registered but not yet submitted, ending its node run."""
    if ctx.run_id is None or ctx.hitl_db_path is None or ctx.identity_store is None:
        return []
    dropped = get_batch_coordinator(ctx.run_id, ctx.hitl_db_path).discard()
    for node_run_id in dropped:
        try:
            ctx.identity_store.transition_node_run(
                node_run_id,
                NodeRunStatus.CANCELLED,
                failure_reason="the run failed before its batch job was submitted",
            )
        except Exception:
            logger.exception("could not end the parked node run %s", node_run_id)
    return dropped


def _flush_batch_requests(ctx: _RunContext) -> None:
    """Submit every registered batch request as its jobs; fail the node runs that cannot be.

    Called when nothing left to run can register another request: right after a top-level
    node parks, and once the outermost fan-out region has parked or ended every branch.
    A node over a batch limit, or one whose submission the API refuses, fails here with
    the reason and never falls back to a live call.
    """
    if ctx.run_id is None or ctx.hitl_db_path is None or ctx.identity_store is None:
        return
    if ctx.called_pipeline:
        dropped = _drop_pending_batch_requests(ctx)
        if dropped:
            raise NodeExecutionError(
                "batch mode is not supported inside a called pipeline: its node cannot "
                "park the run while the calling node waits for its answer"
            )
        return
    report = get_batch_coordinator(ctx.run_id, ctx.hitl_db_path).flush()
    for node_run_id, error in report.failed.items():
        ctx.identity_store.transition_node_run(
            node_run_id, NodeRunStatus.FAILED, failure_reason=str(error)
        )
    if report.failed:
        raise next(iter(report.failed.values()))


def _node_attempt_pack_revision(workspace_root: Path, pack_name: str | None) -> str | None:
    """Return the content-addressed revision to stamp on a new node-run attempt.

    REQ-PLATFORM-037 AC-005: called at the moment a `node_runs` row is
    created for one node *attempt* (never re-read or cached), so a pack edit
    made after this row is written can never appear on it -- only the next
    attempt's own call resolves the pack's bytes as they stand then. The
    caller passes the pipeline's own pack (`_RunContext.pipeline_pack` /
    `run_pipeline`'s local `pipeline_pack`, computed once via
    `pack_of_pipeline_path` regardless of node type) rather than
    `PipelineConfig.pack` or `PipelineNode.pack` -- both of those are
    populated only as a binding-resolution side effect and stay `None` for a
    pipeline built entirely of nodes that need no binding, which would
    silently read as "no pack" for exactly the `script`
    nodes this requirement's own motivating scenario (a bad script) is about.

    Args:
        workspace_root: Root of the target workspace.
        pack_name: The pipeline's own pack, or None for a workspace-owned
            pipeline that belongs to no pack.

    Returns:
        The resolved revision, or None when the pipeline belongs to no pack.
    """
    if pack_name is None:
        return None
    return resolve_pack_revision(workspace_root, pack_name)


# Node types that execute something and so carry a replay snapshot (REQ-PIPELINE-108).
_SNAPSHOT_NODE_TYPES = frozenset(
    {
        NodeType.SCRIPT,
        NodeType.AGENT,
        NodeType.AGENT_ROUTER,
        NodeType.REVIEW,
    }
)


class NodeAttemptFields(TypedDict):
    """The `create_node_run` keyword arguments that stamp one node-run attempt."""

    pack_revision: str | None
    node_identity: str | None
    definition_hash: str | None
    execution_root_commit: str | None
    sub_run_depth: int
    binding_profile: str | None
    node_type: str | None
    replay_seed: NotRequired[SnapshotSeed | None]


#: The bundle files that decide what a node does.
_BUNDLE_DEFINITION_FILES = (PATCHABLE_CONTEXT_FILENAME, PATCHABLE_CONTRACT_FILENAME)


def _pack_script_assets(workspace_root: Path, node: PipelineNode) -> dict[str, Path]:
    """The script a node names by pack address and the pack files it runs or imports.

    Empty for an inline body, a workspace script and an address that resolves to no file.
    """
    if not node.script or split_pack_address(node.script) is None:
        return {}
    script = installed_own_file(workspace_root, node)
    if script is None:
        return {}
    helpers = installed_helper_files(workspace_root, node)
    return {
        f"script:{node.script}": script,
        **{f"helper:{pack_path}": path for pack_path, path in helpers.items()},
    }


class _NodeHistoryStamper:
    """Stamps each new node-run attempt with its REQ-SERVER-039 history columns.

    One instance lives for one `run_pipeline` call (and is shared with its
    `_RunContext`), so the execution-root commit cache is released with the run.
    The definition hash is computed per attempt (like `pack_revision`) so an
    edit applied mid-run shows up on the next attempt only. `sub_run_depth` is
    the number of `/` segments in the variable scope: a top-level run's scope is
    its bare run id, each nested invocation appends one segment.
    """

    def __init__(
        self,
        config: PipelineConfig,
        workspace_root: Path,
        pipeline_pack: str | None,
        pipeline_id: str,
        run_id: str | None,
        variable_scope: str | None,
    ) -> None:
        self._config = config
        self._workspace_root = workspace_root
        self._pipeline_pack = pipeline_pack
        self._pipeline_id = pipeline_id
        self._run_id = run_id
        self._variable_scope = variable_scope
        self._commit_by_root: dict[Path, str | None] = {}
        # Parallel fan-out branches share this stamper; the cache fill is check-then-set.
        self._commit_lock = threading.Lock()

    def attempt_fields(
        self, node: PipelineNode, exec_root: Path, executes: bool = True
    ) -> NodeAttemptFields:
        """Return the `create_node_run` keyword arguments that stamp one attempt.

        `executes=False` marks an attempt that never runs (a skipped node run),
        which has no replay snapshot and takes no `replay_seed`.
        """
        exec_root = surviving_execution_root(exec_root, self._workspace_root)
        fields: NodeAttemptFields = {
            "pack_revision": _node_attempt_pack_revision(self._workspace_root, self._pipeline_pack),
            "node_identity": compute_node_identity(self._pipeline_pack, self._pipeline_id, node.id),
            "definition_hash": self._definition_hash(node),
            "execution_root_commit": self._execution_root_commit(exec_root),
            "sub_run_depth": (self._variable_scope or "").count("/"),
            "binding_profile": self._config.binding_profile,
            "node_type": getattr(node.type, "value", str(node.type)),
        }
        if executes and node.type in _SNAPSHOT_NODE_TYPES:
            fields["replay_seed"] = SnapshotSeed(workspace_diff=self._workspace_diff(exec_root))
        return fields

    def begin_workspace_change(
        self, identity_store: IdentityStore | None, node_run_id: str, exec_root: Path
    ) -> None:
        """Start measuring what the execution *node_run_id* changes in its workspace."""
        if identity_store is not None:
            exec_root = surviving_execution_root(exec_root, self._workspace_root)
            workspace_change_tracker_for(identity_store).begin(node_run_id, exec_root)

    def _workspace_diff(self, exec_root: Path) -> str | None:
        """Capture the uncommitted diff of *exec_root*; a failure is logged, never raised."""
        diff: str | None = None
        try:
            diff = capture_workspace_diff(exec_root)
        except Exception as error:  # best-effort capture must never fail the node
            print(
                f"warning: replay workspace diff not captured for {exec_root}: {error}",
                file=sys.stderr,
            )
        return diff

    def definition_hash(
        self, node: PipelineNode, asset_overrides: "Mapping[str, Path] | None" = None
    ) -> str:
        """Hash *node*'s definition, folding in *asset_overrides* (a replay's patched assets).

        An override replaces the file read for the asset of the same name, or adds
        an asset the installed definition does not hash (REQ-PIPELINE-108 D-4).
        """
        return self._definition_hash(node, asset_overrides)

    def _definition_hash(
        self, node: PipelineNode, asset_overrides: "Mapping[str, Path] | None" = None
    ) -> str:
        """Hash the node, its bundle and contract, its scripts and the resolved binding."""
        pack_root = (
            resolve_pack_root(self._workspace_root, self._pipeline_pack)
            if self._pipeline_pack
            else None
        )
        # Keyed by location-independent names so the hash never folds in an
        # absolute path (the workspace or checkout location).
        assets = _pack_script_assets(self._workspace_root, node)
        if node.script and not assets:
            for label, base in (("pack", pack_root), ("workspace", self._workspace_root)):
                if base is not None:
                    assets[f"script:{label}:{node.script}"] = Path(base) / node.script
        if node.prompt_file:
            resolved = resolve_prompt_file(self._workspace_root, node.prompt_file)
            assets[f"prompt_file:{node.prompt_file}"] = (
                resolved or self._workspace_root / node.prompt_file
            )
        if node.contract:
            assets[f"contract:{node.contract}"] = contract_file_path(
                self._workspace_root, node.contract, self._pipeline_pack
            )
        for name in _BUNDLE_DEFINITION_FILES if node.skill else ():
            bundled = node_artifact(self._workspace_root, node.skill, name)
            if bundled is not None:
                assets[f"bundle:{node.skill}/{name}"] = bundled
        config = self._config
        assets[f"binding:{config.id}:{config.binding_profile}"] = binding_file_path(
            self._workspace_root, config.id, config.binding_profile, self._pipeline_pack
        )
        assets.update(asset_overrides or {})
        wrapper: dict[str, object] = {"skill": node.skill, "contract": node.contract}
        # REQ-PIPELINE-120: the pipeline-level values a node inherits decide what
        # it does as much as its own fields do. Present only when a pipeline
        # declares one, so a definition without any hashes as it always did.
        inherited = _inherited_agent_context(config, node)
        if inherited:
            wrapper["inherited_agent_context"] = inherited
        binding = {
            "profile": config.binding_profile,
            "ai_tool": config.ai_tool,
            "streaming": config.streaming,
            "thinking_budget_tokens": config.thinking_budget_tokens,
        }
        return compute_definition_hash(node, wrapper, assets, binding)

    def _execution_root_commit(self, exec_root: Path) -> str | None:
        """Return `git rev-parse HEAD` of *exec_root*, resolved once per run (D-3).

        `None` when the execution root is not a git repository or git is absent.
        """
        with self._commit_lock:
            if exec_root not in self._commit_by_root:
                self._commit_by_root[exec_root] = head_commit(exec_root)
            return self._commit_by_root[exec_root]


#: The stamper under a public name for the replay worker (REQ-PIPELINE-108), which stamps
#: its samples exactly as a run stamps its own node attempts.
NodeHistoryStamper = _NodeHistoryStamper


def _branch_error_envelope(exc: Exception) -> dict[str, object]:
    """Return a JSON-serialisable error envelope for a failed branch (AC-003)."""
    if isinstance(exc, OutputValidationError):
        return exc.envelope()
    return {"error": str(exc)}


def _make_branch_resolver(
    ctx: _RunContext, frames: tuple[_BranchFrame, ...]
) -> Callable[[str, str], str | None]:
    """Return a ``${nodes.*}`` resolver scoped to the branch defined by *frames*.

    A reference to a node inside the current branch's region resolves to that
    branch's subscope; a reference that leaves the region (an upstream of the
    fan-out, or a node in an enclosing scope) falls through to the flat resolver.
    """

    def resolve(nid: str, key: str) -> str | None:
        # A fan-out's structural ``output`` channel, referenced from inside one of
        # its own branches (typically just to declare the DAG edge), resolves to
        # that branch's current item value.
        referenced = ctx.node_map.get(nid)
        if (
            referenced is not None
            and referenced.type == NodeType.FAN_OUT
            and key == DEFAULT_OUTPUT_CHANNEL
        ):
            for frame in reversed(frames):
                if frame.fanout_id == nid:
                    return frame.item_value
        region_id = _innermost_region_for(nid, ctx.config.fan_out_regions)
        frames_used = _frames_upto(frames, region_id)
        if not frames_used:
            return ctx.flat_resolver(nid, key)
        upstream_key = _upstream_storage_key(nid, ctx.node_map)
        qualified = _qualified_storage_key(upstream_key, frames_used)
        value = ctx.state.get_variable(ctx.variable_scope_run_id, f"nodes.{qualified}.output", key)
        if value is None:
            # A reference that leaves the branch's region (e.g. an ancestor scope)
            # falls back to the flat resolver.
            return ctx.flat_resolver(nid, key)
        return value

    return resolve


def _make_branch_type_resolver(
    ctx: _RunContext, frames: tuple[_BranchFrame, ...]
) -> Callable[[str, str], str | None]:
    """Mirror `_make_branch_resolver`'s exact scoping, returning a value's
    recorded type instead of its value.

    Used by `_decode_structured_inputs` (REQ-PIPELINE-035 double-encoding
    fix) so a branch-interior script node's type lookup for a bare
    ``${nodes.*}`` reference reads the exact same storage scope/key its
    sibling value lookup (`_make_branch_resolver`) already reads, right next
    to it in `_execute_branch_node`.
    """

    def resolve_type(nid: str, key: str) -> str | None:
        # A fan-out's structural `output` channel resolves to the branch's
        # current item value (see `_make_branch_resolver`), always a plain
        # string -- no variable-store row, so no type to look up.
        referenced = ctx.node_map.get(nid)
        if (
            referenced is not None
            and referenced.type == NodeType.FAN_OUT
            and key == DEFAULT_OUTPUT_CHANNEL
        ):
            for frame in reversed(frames):
                if frame.fanout_id == nid:
                    return "string"
        region_id = _innermost_region_for(nid, ctx.config.fan_out_regions)
        frames_used = _frames_upto(frames, region_id)
        if not frames_used:
            return ctx.flat_type_resolver(nid, key)
        upstream_key = _upstream_storage_key(nid, ctx.node_map)
        qualified = _qualified_storage_key(upstream_key, frames_used)
        qualified_scope = f"nodes.{qualified}.output"
        value = ctx.state.get_variable(ctx.variable_scope_run_id, qualified_scope, key)
        if value is None:
            # Same fallback as `_make_branch_resolver`: a reference that
            # leaves the branch's region falls back to the flat resolver.
            return ctx.flat_type_resolver(nid, key)
        return ctx.state.get_variable_type(ctx.variable_scope_run_id, qualified_scope, key)

    return resolve_type


def _branch_fork_base_session_id(ctx: _RunContext, node: PipelineNode) -> str | None:
    """Return the session a fan-out interior ``fork`` node branches from, or ``None``.

    Only a ``fork`` node reaches outside its branch: it names a node upstream of
    the fan-out as its base, whose session every branch instance copies without
    extending it. Any other context mode keeps a branch session-independent.
    """
    if node.context != ContextMode.FORK:
        return None
    base_node_id = _select_base_node_id(node, ctx.node_map)
    session_id = None
    if base_node_id and base_node_id in ctx.node_map:
        session_id = ctx.state.get_node_session_id(
            ctx.pipeline_id,
            _upstream_storage_key(base_node_id, ctx.node_map),
            run_id=ctx.variable_scope_run_id,
        )
    _require_fork_base_session(node, base_node_id, session_id, ctx.config.ai_tool)
    return session_id


def _require_fork_base_session(
    node: PipelineNode, base_name: str | None, session_id: str | None, ai_tool: str
) -> None:
    """Fail a ``context: fork`` node whose base recorded no session to fork.

    Starting a fresh session instead would silently discard the prepared context
    the fork exists to reuse -- and re-pay for rebuilding it -- so the node fails
    with the base named rather than degrading. A stand-in AI tool (mock,
    scripted, noop) runs no real session and so records none for any node; the
    absence is expected there, not a lost base.
    """
    if node.context != ContextMode.FORK or session_id or not records_sessions(ai_tool):
        return
    raise NodeExecutionError(
        f"Node '{node.id}' declares 'context: fork' but its base "
        f"'{base_name or node.base_session}' recorded no session to fork"
    )


def _execute_branch_node(
    ctx: _RunContext,
    node: PipelineNode,
    frames: tuple[_BranchFrame, ...],
    attempt: int,
) -> str:
    """Execute one ``script``/``agent`` node inside a branch.

    Mirrors the top-level executable-node dispatch but scopes every state write
    to the branch's ``nodes.<fanout>.branches.<i>.nodes.<inner>.output``
    subscope (REQ-PIPELINE-031 AC-002). Every interior execution gets its own
    ``node_runs`` row keyed by this branch's qualified storage key and carrying
    the branch's item key (REQ-BUG-021 AC-001); for an interior ``agent`` node
    that same key also overrides the MCP spawn's ``ARTALIZED_NODE_ID``
    (REQ-PIPELINE-062 AC-002/AC-003), so two branch instances of the same
    agent node write ``write_output``/``read_input`` to distinct variable-store
    scopes and `server/artalized_server/mcp.py::_resolve_node_run_id`'s
    ``(run_id, node_id)`` lookup resolves this branch's row by construction,
    never the other branch's.
    """
    # A branch cancelled between two of its nodes starts no further node (REQ-PIPELINE-138).
    raise_if_cancelled()
    storage_key = _qualified_storage_key(_storage_key(node), frames)
    resumed_output = _completed_branch_node_output(ctx, storage_key, attempt)
    if resumed_output is not None:
        return resumed_output
    _clear_earlier_attempt_outputs(ctx, storage_key, attempt)
    instance_index = attempt - 1
    ctx.state.record_node_start(
        ctx.pipeline_id,
        storage_key,
        instance_index=instance_index,
        short_id=node.id,
        run_id=ctx.variable_scope_run_id,
    )
    resolver = _make_branch_resolver(ctx, frames)
    iteration_scopes = _branch_iteration_scopes(frames, ctx.node_map)
    node_run_ids: dict[str, str] = {}
    record_node_runs = ctx.run_id is not None and ctx.identity_store is not None
    if record_node_runs:
        nr = (
            _adopt_waiting_batch_node_run(ctx.identity_store, ctx.run_id, storage_key)
            if node.batch
            else None
        ) or ctx.identity_store.create_node_run(
            ctx.run_id,
            storage_key,
            short_id=node.id,
            variable_scope=ctx.variable_scope_run_id,
            attempt=attempt,
            item_key=_branch_item_key(frames, ctx.inherited_item_key),
            **ctx.history_stamper.attempt_fields(node, ctx.exec_root),
        )
        node_run_ids[storage_key] = nr["id"]
        ctx.history_stamper.begin_workspace_change(ctx.identity_store, nr["id"], ctx.exec_root)
        # The token is set before cancel_branch selects node runs, so a node run created
        # after that selection always sees the cancellation here and ends itself.
        _end_cancelled_branch_node(
            ctx.state,
            ctx.pipeline_id,
            storage_key,
            ctx.variable_scope_run_id,
            instance_index,
            identity_store=ctx.identity_store,
            node_run_id=nr["id"],
        )

    resolved_inputs: dict[str, str] = {}
    if node.input_map:
        resolved_inputs = resolve_input_map(
            node.input_map,
            ctx.runtime_variables,
            resolver,
            None,
            iteration_scopes,
            ctx.runtime_config,
        )
        for param, value in resolved_inputs.items():
            ctx.state.set_variable(
                ctx.variable_scope_run_id,
                f"nodes.{storage_key}.input",
                param,
                value,
                "string",
            )

    # REQ-PIPELINE-065 AC-001/AC-002: same interpolation opt-in as the
    # top-level dispatch loop, so a fan-out interior agent node behaves
    # identically regardless of which loop invokes it.
    interpolated_inputs = resolve_interpolated_inputs(node, resolved_inputs)

    # REQ-PIPELINE-143: config regions and sites first, then the other scopes of
    # additional_context. A fan-out interior agent's inline prompt has never had its other
    # `${...}` scopes expanded here, so only its config regions and sites resolve.
    try:
        instruction_texts = _resolve_instruction_texts(
            node,
            ctx.config,
            ctx.workspace_root,
            ctx.identity_store,
            node_run_ids.get(storage_key) if record_node_runs else None,
            expand_prompt=None,
            expand_context=lambda text: resolve_expression(
                text,
                ctx.runtime_variables,
                resolver,
                None,
                iteration_scopes,
                ctx.runtime_config,
            ),
        )
    except PromptRegionError as exc:
        raise NodeExecutionError(f"node '{node.id}': {exc}") from exc
    exec_node = node
    if instruction_texts.additional_context != node.additional_context:
        exec_node = replace(exec_node, additional_context=instruction_texts.additional_context)
    if instruction_texts.prompt != node.prompt:
        exec_node = replace(exec_node, prompt=instruction_texts.prompt)
    exec_node = _resolving_publish_branch(
        exec_node,
        ctx.runtime_variables,
        resolver,
        iteration_scopes=iteration_scopes,
        runtime_config=ctx.runtime_config,
    )

    exec_node = _switched_model_node(
        node, exec_node, resolver, _make_branch_type_resolver(ctx, frames)
    )

    # REQ-PLATFORM-030 AC-005: apply a queued Autonomous Pipeline Monitor
    # patch, if any, immediately before dispatch — mirrors the top-level
    # dispatch loop's own call to `_apply_pending_monitor_patch` (bug-001:
    # a branch-interior agent node gets its own `node_runs` row per
    # REQ-PIPELINE-062, so it is a valid monitor patch target and must not
    # silently drop a queued patch). No-op for every run the monitor has
    # not touched.
    exec_node = _apply_pending_monitor_patch(ctx.identity_store, ctx.run_id, storage_key, exec_node)

    upstream_input: str | None = None
    for upstream_id, upstream_key in _extract_node_refs(node.input_map):
        upstream_input = resolver(upstream_id, upstream_key)
        break
    if node.type == NodeType.SCRIPT and (_has_structured_params(node.input_map)):
        type_resolver = _make_branch_type_resolver(ctx, frames)
        upstream_input = json.dumps(
            _decode_structured_inputs(node.input_map, resolved_inputs, type_resolver)
        )

    try:
        fork_base_session_id = _branch_fork_base_session_id(ctx, node)
    except NodeExecutionError as exc:
        _fail_node_terminal(
            ctx.state,
            ctx.identity_store,
            ctx.pipeline_id,
            storage_key,
            storage_key,
            record_node_runs,
            node_run_ids,
            str(exc),
            ctx.variable_scope_run_id,
            node_type=node.type.value,
            node=node,
            workspace_root=ctx.workspace_root,
            db_path=ctx.hitl_db_path,
            instance_index=instance_index,
        )
        raise

    # REQ-PIPELINE-126 AC-005: the directory this branch node starts in, with
    # `${item.*}` and any fan-out alias bound to this branch.
    try:
        node_exec_root = _resolve_node_working_directory(
            node,
            ctx.exec_root,
            ctx.workspace_root,
            ctx.runtime_variables,
            resolver,
            ctx.runtime_config,
            iteration_scopes,
        )
    except NodeExecutionError as exc:
        _fail_node_terminal(
            ctx.state,
            ctx.identity_store,
            ctx.pipeline_id,
            storage_key,
            storage_key,
            record_node_runs,
            node_run_ids,
            str(exc),
            ctx.variable_scope_run_id,
            node_type=node.type.value,
            node=node,
            workspace_root=ctx.workspace_root,
            db_path=ctx.hitl_db_path,
            instance_index=instance_index,
        )
        raise

    watchdog_ctx = _WatchdogInvocationContext(
        config=ctx.config,
        workspace_root=ctx.workspace_root,
        model_mapping=ctx.model_mapping,
        pipeline_id=ctx.pipeline_id,
        run_id=ctx.run_id,
        registry=ctx.registry,
        db_path=ctx.hitl_db_path,
        exec_root=node_exec_root,
        variable_scope=ctx.variable_scope_run_id,
        run_budget=ctx.watchdog_run_budget,
        engine_default_cache_ttl=ctx.engine_config.default_cache_ttl,
        state=ctx.state,
        identity_store=ctx.identity_store,
        binding_profile=ctx.binding_profile,
        pipeline_pack=ctx.pipeline_pack,
        node_inputs=resolved_inputs,
        node_stdin=upstream_input,
    )
    script_output_sink: dict[str, str] = {}
    with record_links_left_by_node(ctx.workspace_root, ctx.identity_store, ctx.run_id, storage_key):
        execution = _execute_node_with_output_retry(
            node=node,
            exec_node=exec_node,
            storage_key=storage_key,
            node_id=storage_key,
            config=ctx.config,
            workspace_root=ctx.workspace_root,
            model_mapping=ctx.model_mapping,
            pipeline_id=ctx.pipeline_id,
            predecessor_session_id=fork_base_session_id,
            branch_keys=None,
            run_id=ctx.run_id,
            variable_scope_run_id=ctx.variable_scope_run_id,
            node_run_ids=node_run_ids,
            record_node_runs=record_node_runs,
            registry=ctx.registry,
            upstream_input=upstream_input,
            hitl_db_path=ctx.hitl_db_path,
            engine_config=ctx.engine_config,
            state=ctx.state,
            identity_store=ctx.identity_store,
            script_output_sink=script_output_sink,
            exec_root=node_exec_root,
            watchdog_ctx=watchdog_ctx,
            pipeline_pack=ctx.pipeline_pack,
            mcp_node_id=storage_key if node.type == NodeType.AGENT else None,
            interpolated_inputs=interpolated_inputs,
            resolved_inputs=resolved_inputs,
            instance_index=instance_index,
        )
    _end_cancelled_branch_node(
        ctx.state,
        ctx.pipeline_id,
        storage_key,
        ctx.variable_scope_run_id,
        instance_index,
        identity_store=ctx.identity_store,
        node_run_id=node_run_ids.get(storage_key),
    )
    output = execution.output
    session_id = execution.session_id
    validation_error = execution.validation_error
    recovered_by_watchdog = execution.recovered_by_watchdog
    watchdog_confidence = execution.watchdog_confidence
    patched_copy = execution.patched_copy
    repair_finding = execution.repair_finding
    if validation_error is not None:
        outcome = _fail_node_terminal(
            ctx.state,
            ctx.identity_store,
            ctx.pipeline_id,
            storage_key,
            storage_key,
            record_node_runs,
            node_run_ids,
            json.dumps(validation_error.envelope()),
            ctx.variable_scope_run_id,
            output=output,
            node_type=node.type.value,
            watchdog_ctx=watchdog_ctx,
            node=node,
            workspace_root=ctx.workspace_root,
            db_path=ctx.hitl_db_path,
            instance_index=instance_index,
            patched_rerun=execution.patched_rerun,
        )
        if not outcome.recovered:
            raise validation_error
        output = outcome.output
        session_id = outcome.session_id
        recovered_by_watchdog = True
        watchdog_confidence = outcome.confidence
        patched_copy = outcome.patched_copy
        repair_finding = outcome.repair_finding

    # Persist the raw output under the implicit ``output`` channel so a sibling
    # in-branch reference ${nodes.<inner>.output} and list aggregation resolve
    # branch-locally (typed outputs are already stored by the retry helper).
    ctx.state.set_variable(
        ctx.variable_scope_run_id,
        f"nodes.{storage_key}.output",
        DEFAULT_OUTPUT_CHANNEL,
        output,
        "string",
    )
    if record_node_runs and storage_key in node_run_ids:
        ctx.identity_store.transition_node_run(
            node_run_ids[storage_key],
            NodeRunStatus.COMPLETED,
            output=output,
            output_detail=(
                _build_node_output_detail(
                    node,
                    output,
                    None,
                    None,
                    recovered_by_watchdog=True,
                    watchdog_confidence=watchdog_confidence,
                    patched_copy=patched_copy,
                    repair_finding=repair_finding,
                )
                if recovered_by_watchdog
                else None
            ),
        )
    ctx.state.record_node_complete(
        ctx.pipeline_id,
        storage_key,
        output=output,
        session_id=session_id,
        instance_index=instance_index,
        run_id=ctx.variable_scope_run_id,
    )
    return output


def _execute_branch_pipeline_node(
    ctx: _RunContext,
    node: PipelineNode,
    frames: tuple[_BranchFrame, ...],
    attempt: int,
) -> None:
    """Execute a ``pipeline`` node once per branch inside a fan-out region (REQ-PIPELINE-062 AC-001).

    Mirrors the top-level ``pipeline`` node dispatch (``_execute_nested_pipeline``),
    scoped to this branch: the call-site ``inputs:`` bindings resolve
    ``${item.*}`` and any active fan-out ``as:`` alias against the branch's own
    iteration scope before the sub-pipeline is invoked, and the collected
    sub-pipeline ``outputs:`` are written under this branch's qualified storage
    key so fan-out ``outputs:`` aggregation (REQ-PIPELINE-031 AC-001/AC-003)
    reads them back like any other interior node's output.
    """
    # A branch cancelled between two of its nodes starts no further node (REQ-PIPELINE-138).
    raise_if_cancelled()
    storage_key = _qualified_storage_key(_storage_key(node), frames)
    _clear_earlier_attempt_outputs(ctx, storage_key, attempt)
    instance_index = attempt - 1
    ctx.state.record_node_start(
        ctx.pipeline_id,
        storage_key,
        instance_index=instance_index,
        short_id=node.id,
        run_id=ctx.variable_scope_run_id,
    )
    node_run_id: str | None = None
    if ctx.run_id is not None and ctx.identity_store is not None:
        node_run_id = ctx.identity_store.create_node_run(
            ctx.run_id,
            storage_key,
            short_id=node.id,
            variable_scope=ctx.variable_scope_run_id,
            attempt=attempt,
            item_key=_branch_item_key(frames, ctx.inherited_item_key),
            **ctx.history_stamper.attempt_fields(node, ctx.exec_root),
        )["id"]
        ctx.history_stamper.begin_workspace_change(ctx.identity_store, node_run_id, ctx.exec_root)
        _end_cancelled_branch_node(
            ctx.state,
            ctx.pipeline_id,
            storage_key,
            ctx.variable_scope_run_id,
            instance_index,
            identity_store=ctx.identity_store,
            node_run_id=node_run_id,
        )
    resolver = _make_branch_resolver(ctx, frames)
    iteration_scopes = _branch_iteration_scopes(frames, ctx.node_map)
    try:
        callee_exec_root = _resolve_node_working_directory(
            node,
            ctx.exec_root,
            ctx.workspace_root,
            ctx.runtime_variables,
            resolver,
            ctx.runtime_config,
            iteration_scopes,
        )
        terminal_output = _execute_nested_pipeline(
            node,
            ctx.workspace_root,
            ctx.state,
            ctx.pipeline_id,
            ctx.run_id,
            ctx.runtime_variables,
            resolver,
            identity_store=ctx.identity_store,
            exec_root=callee_exec_root,
            parent_storage_key=storage_key,
            variable_scope_run_id=ctx.variable_scope_run_id,
            item_key=_branch_item_key(frames, ctx.inherited_item_key),
            hitl_db_path=ctx.hitl_db_path,
            registry=ctx.registry,
            binding_profile=ctx.binding_profile,
            iteration_scopes=iteration_scopes,
            runtime_config=ctx.runtime_config,
            attempt=attempt,
            node_map=ctx.node_map,
            config_origins={key: value.origin for key, value in ctx.config.resolved_config.items()},
            spend_cap_guard=ctx.spend_cap_guard,
        )
    except Exception as exc:
        _end_cancelled_branch_node(
            ctx.state,
            ctx.pipeline_id,
            storage_key,
            ctx.variable_scope_run_id,
            instance_index,
            identity_store=ctx.identity_store,
            node_run_id=node_run_id,
        )
        failure_reason = (
            json.dumps(exc.envelope()) if isinstance(exc, SubpipelineExecutionError) else str(exc)
        )
        ctx.state.record_node_failure(
            ctx.pipeline_id,
            storage_key,
            error=failure_reason,
            instance_index=instance_index,
            run_id=ctx.variable_scope_run_id,
        )
        if node_run_id is not None:
            ctx.identity_store.transition_node_run(
                node_run_id, NodeRunStatus.FAILED, failure_reason=failure_reason
            )
        raise
    _end_cancelled_branch_node(
        ctx.state,
        ctx.pipeline_id,
        storage_key,
        ctx.variable_scope_run_id,
        instance_index,
        identity_store=ctx.identity_store,
        node_run_id=node_run_id,
    )
    output = terminal_output or ""
    ctx.state.set_variable(
        ctx.variable_scope_run_id,
        f"nodes.{storage_key}.output",
        DEFAULT_OUTPUT_CHANNEL,
        output,
        "string",
    )
    ctx.state.record_node_complete(
        ctx.pipeline_id,
        storage_key,
        output=output,
        session_id=None,
        instance_index=instance_index,
        run_id=ctx.variable_scope_run_id,
    )
    if node_run_id is not None:
        ctx.identity_store.transition_node_run(node_run_id, NodeRunStatus.COMPLETED, output=output)


def _region_branch_conditions_hold(
    ctx: _RunContext, node: PipelineNode, frames: tuple[_BranchFrame, ...]
) -> bool:
    """Evaluate *node*'s deterministic edge conditions against this branch's scope.

    Mirrors the top-level dispatch loop's `_activate_consumers` evaluation
    (REQ-EXTENSION-026 AC-001/AC-002) for a fan-out region interior: resolves
    each declared ``{from, when}`` condition through `_make_branch_resolver`/
    `_make_branch_type_resolver` -- the same branch-scoped ``${nodes.*}``
    lookup the node's own inputs already resolve through -- via
    `_condition_holds`, so a conditional edge inside a fan-out region behaves
    identically to one at the top level. Interior nodes run unconditionally
    in topological order with no queue/suppression machinery of their own
    (unlike the top-level traversal), so this is checked once per node,
    immediately before it would otherwise dispatch.
    """
    if not node.input_conditions:
        return True
    resolver = _make_branch_resolver(ctx, frames)
    type_resolver = _make_branch_type_resolver(ctx, frames)
    return all(
        _condition_holds(condition, resolver, type_resolver)
        for condition in node.input_conditions.values()
    )


def _own_node_ids(ctx: _RunContext, region: FanOutRegion) -> tuple[str, ...]:
    """The interior nodes a branch of *region* runs itself, without a nested region's interior."""
    nested = {
        node_id
        for fanout_id in region.nested_fanout_ids
        for node_id in ctx.config.fan_out_regions[fanout_id].interior_ids
    }
    return tuple(node_id for node_id in region.interior_ids if node_id not in nested)


def _branch_attempts_record(frames: tuple[_BranchFrame, ...]) -> tuple[str, str]:
    """The variable scope and key under which the branch given by *frames* keeps its attempts."""
    qualified_fanout = _qualified_storage_key(frames[-1].fanout_key, frames[:-1])
    return branch_attempts_scope(qualified_fanout), str(frames[-1].index)


def _store_branch_attempts(
    ctx: _RunContext, frames: tuple[_BranchFrame, ...], attempts: BranchAttempts
) -> None:
    scope, key = _branch_attempts_record(frames)
    ctx.state.set_variable(ctx.variable_scope_run_id, scope, key, attempts.to_json(), "object")


def _forget_retry_state(
    ctx: _RunContext, node_ids: Iterable[str], frames: tuple[_BranchFrame, ...]
) -> None:
    """Drop the used retries of *node_ids* and the attempts of the branches they fan out to.

    *frames* names the branch the nodes run in; it is empty for nodes outside a fan-out.

    A fan-out keeps a mark that its next round is a fresh one, see `_start_branch_attempts`.
    """
    for node_id in node_ids:
        node = ctx.node_map[node_id]
        qualified = _qualified_storage_key(_storage_key(node), frames)
        if node.retry is not None:
            clear_retries_used(ctx.state, ctx.variable_scope_run_id, qualified)
        if node.type == NodeType.FAN_OUT:
            attempts_scope = branch_attempts_scope(qualified)
            ctx.state.clear_scope(ctx.variable_scope_run_id, attempts_scope)
            ctx.state.set_variable(
                ctx.variable_scope_run_id, attempts_scope, BRANCH_FRESH_ROUND_KEY, "true", "boolean"
            )


def _start_branch_attempts(
    ctx: _RunContext,
    region: FanOutRegion,
    frames: tuple[_BranchFrame, ...],
    continued: BranchRetryState | None,
) -> BranchAttempts:
    """Return the attempts a branch starts with: restored on a resume, fresh otherwise.

    *continued* is the state a continuation takes over from its source run. It is stored as
    this run's own, so a further continuation finds it even when no retry follows.

    Only a run that holds batch jobs re-enters a branch (see `_completed_branch_node_output`),
    and its record is then the round that parked. Without a record or a fresh-round mark, the
    branch either never started or was parked by a platform version that kept neither: it goes
    on at the attempt it reached. A fresh round starts above every attempt the branch recorded
    before, because an outer retry repeats it under the same storage keys.
    """
    scope, key = _branch_attempts_record(frames)
    node_ids = _own_node_ids(ctx, region)
    recorded = None
    reached = 0
    starts_fresh = True
    if ctx.run_id is not None and ctx.identity_store is not None:
        if ctx.identity_store.run_has_batch_jobs(ctx.run_id):
            recorded = ctx.state.get_variable(ctx.variable_scope_run_id, scope, key)
            fresh_mark = ctx.state.get_variable(
                ctx.variable_scope_run_id, scope, BRANCH_FRESH_ROUND_KEY
            )
            starts_fresh = fresh_mark is not None
        if recorded is None:
            storage_keys = [
                _qualified_storage_key(_storage_key(ctx.node_map[node_id]), frames)
                for node_id in node_ids
            ]
            reached = ctx.identity_store.highest_attempt(
                ctx.run_id, storage_keys, ctx.variable_scope_run_id
            )
    if recorded is not None:
        attempts = BranchAttempts.from_json(recorded)
    else:
        attempts = BranchAttempts(reached + 1 if starts_fresh else max(reached, 1))
        if starts_fresh:
            _forget_retry_state(ctx, node_ids, frames)
        if continued is not None:
            attempts = replace(continued.attempts, by_node=dict(continued.attempts.by_node))
            for node_id, used in continued.retries_used.items():
                node_key = _qualified_storage_key(_storage_key(ctx.node_map[node_id]), frames)
                store_retries_used(ctx.state, ctx.variable_scope_run_id, node_key, used)
        _store_branch_attempts(ctx, frames, attempts)
    return attempts


def _start_retry_records(
    ctx: _RunContext, continuation_plan: ContinuationScopePlan | None, *, keep_recorded: bool
) -> None:
    """Bring the used retries of the nodes outside a fan-out to where this scope starts.

    A continuation stores what it took over, so a further continuation finds it even when no
    retry follows. Without a plan, *keep_recorded* says that a resumed run goes on from its own
    record; a called pipeline that is entered again drops what an earlier entry left.
    """
    if continuation_plan is None and keep_recorded:
        return
    taken_over = continuation_plan.retries_done if continuation_plan is not None else {}
    for node in ctx.config.nodes:
        if node.retry is None:
            continue
        node_key = _storage_key(node)
        if node.id in taken_over:
            store_retries_used(ctx.state, ctx.variable_scope_run_id, node_key, taken_over[node.id])
        else:
            clear_retries_used(ctx.state, ctx.variable_scope_run_id, node_key)


def _begin_branch_retry(
    ctx: _RunContext,
    region: FanOutRegion,
    node: PipelineNode,
    frames: tuple[_BranchFrame, ...],
    attempts: BranchAttempts,
) -> set[str]:
    """Return the nodes the branch runs again now that *node* has run, empty without a retry.

    The branch counterpart of the retry step in ``run_pipeline``'s dispatch loop: the same
    policy (`_retry_is_due`, `_next_retry_attempt`) and region, with the count and the attempts
    of this branch only.
    """
    if node.retry is None:
        return set()
    node_key = _qualified_storage_key(_storage_key(node), frames)
    used = read_retries_used(ctx.state, ctx.variable_scope_run_id, node_key) or 0
    if not _retry_is_due(
        node.retry,
        used,
        _make_branch_resolver(ctx, frames),
        _make_branch_type_resolver(ctx, frames),
    ):
        return set()
    region_ids = _retry_region_ids(ctx.config, node.retry.from_node, node.id) & set(
        _own_node_ids(ctx, region)
    )
    next_attempt = _next_retry_attempt(region_ids, attempts.of)
    attempts.by_node.update(dict.fromkeys(region_ids, next_attempt))
    # A nested retry's budget is per outer attempt, as it is outside a fan-out.
    _forget_retry_state(ctx, region_ids - {node.id}, frames)
    store_retries_used(ctx.state, ctx.variable_scope_run_id, node_key, used + 1)
    _store_branch_attempts(ctx, frames, attempts)
    return region_ids


def _clear_earlier_attempt_outputs(ctx: _RunContext, storage_key: str, attempt: int) -> None:
    """Drop what earlier attempts of a branch node wrote, so none of it reads as this attempt's."""
    if attempt > 1:
        ctx.state.clear_scope(ctx.variable_scope_run_id, f"nodes.{storage_key}.output")


def _skip_branch_node(
    ctx: _RunContext,
    node: PipelineNode,
    frames: tuple[_BranchFrame, ...],
    attempt: int,
    skip_reason: str | None = None,
) -> None:
    """Record that this attempt skips *node* and leave it with an empty output."""
    _record_branch_skipped_node_run(ctx, node, frames, attempt, skip_reason=skip_reason)
    _clear_earlier_attempt_outputs(ctx, _qualified_storage_key(_storage_key(node), frames), attempt)
    _store_branch_barrier_output(ctx, node, frames)


def _execute_region_branch(
    ctx: _RunContext,
    region: FanOutRegion,
    frames: tuple[_BranchFrame, ...],
    continued: BranchRetryState | None = None,
) -> None:
    """Execute a fan-out region's interior once for the branch given by *frames*.

    Interior nodes run in topological order; a nested fan-out is delegated to its
    own region (recursion), and its interior and merge are skipped in this pass.
    A ``merge`` interior node (a nested region's synchronisation barrier) records
    an empty branch-scoped output so downstream references to it resolve.

    A node whose deterministic edge condition (REQ-EXTENSION-026) evaluates
    false against this branch's scope is not executed: it is suppressed with
    the same branch-suppression semantics `_store_branch_barrier_output`
    already gives a nested merge -- an empty branch-scoped output is recorded
    so a sibling ``${nodes.<inner>.output}`` reference resolves to ``""``
    rather than finding nothing.

    A node that ran and whose ``retry:`` asks for another attempt puts the nodes of its
    retried part back and the pass starts over: every other node that already ran is still
    handled, so only the retried part runs before the pass moves on (REQ-BUG-044).
    *continued* is the retry state a continuation resumes this branch with.
    """
    attempts = _start_branch_attempts(ctx, region, frames, continued)
    handled: set[str] = set()
    skipped_in_branch: set[str] = set()
    position = 0
    while position < len(region.interior_ids):
        nid = region.interior_ids[position]
        position += 1
        if nid in handled:
            continue
        handled.add(nid)
        inner = ctx.node_map[nid]
        attempt = attempts.of(nid)
        if not _region_branch_conditions_hold(
            ctx, inner, frames
        ) or _reads_suppressed_through_required_edge(inner, skipped_in_branch):
            skipped_in_branch.add(nid)
            _skip_branch_node(ctx, inner, frames, attempt)
            if inner.type == NodeType.FAN_OUT:
                handled.update(ctx.config.fan_out_regions[nid].interior_ids)
            continue
        if inner.type == NodeType.FAN_OUT:
            nested_region = ctx.config.fan_out_regions[nid]
            _execute_fan_out_region(ctx, inner, frames)
            handled.update(nested_region.interior_ids)
            if nested_region.merge_id is not None:
                handled.add(nested_region.merge_id)
                _store_branch_barrier_output(ctx, ctx.node_map[nested_region.merge_id], frames)
        elif inner.type == NodeType.MERGE:
            _store_branch_barrier_output(ctx, inner, frames)
        elif inner.type == NodeType.PIPELINE:
            _execute_branch_pipeline_node(ctx, inner, frames, attempt)
        elif _records_session(inner) and ctx.spend_cap_guard is not None:
            _execute_capped_agent_node(ctx, inner, frames, skipped_in_branch, attempt)
        else:
            _execute_branch_node(ctx, inner, frames, attempt)
        if nid not in skipped_in_branch:
            retried_ids = _begin_branch_retry(ctx, region, inner, frames, attempts)
            if retried_ids:
                handled -= retried_ids
                skipped_in_branch -= retried_ids
                position = 0


def _execute_capped_agent_node(
    ctx: _RunContext,
    node: PipelineNode,
    frames: tuple[_BranchFrame, ...],
    skipped_in_branch: set[str],
    attempt: int,
) -> None:
    """Run a branch agent node only when the run's spend cap admits its session (REQ-PIPELINE-152).

    A session the cap cannot admit starts no assistant: the node run is recorded as
    skipped with the refusal reason, and the node counts as skipped for its consumers.
    """
    guard = ctx.spend_cap_guard
    estimate_tokens = session_estimate(frames[-1].item_value) if frames else None
    refusal = guard.refusal_of(estimate_tokens)
    if refusal is None:
        try:
            _execute_branch_node(ctx, node, frames, attempt)
        finally:
            storage_key = _qualified_storage_key(_storage_key(node), frames)
            measured_tokens, whole = ctx.identity_store.session_measured_tokens(
                ctx.run_id, storage_key, ctx.variable_scope_run_id, attempt
            )
            guard.settle(estimate_tokens, measured_tokens, whole)
    else:
        skipped_in_branch.add(node.id)
        _skip_branch_node(ctx, node, frames, attempt, skip_reason=refusal)


def _record_branch_skipped_node_run(
    ctx: _RunContext,
    node: PipelineNode,
    frames: tuple[_BranchFrame, ...],
    attempt: int,
    skip_reason: str | None = None,
) -> None:
    """Record a ``skipped`` node run for an interior node its edge condition skips (REQ-BUG-021).

    Only an executable interior node counts as an execution: a nested fan-out
    and a merge barrier are structural and record no row of their own.
    """
    if ctx.run_id is None or ctx.identity_store is None:
        return
    if node.type in (NodeType.FAN_OUT, NodeType.MERGE):
        return
    ctx.identity_store.create_skipped_node_run(
        ctx.run_id,
        _qualified_storage_key(_storage_key(node), frames),
        short_id=node.id,
        variable_scope=ctx.variable_scope_run_id,
        attempt=attempt,
        item_key=_branch_item_key(frames, ctx.inherited_item_key),
        skip_reason=skip_reason,
        **ctx.history_stamper.attempt_fields(node, ctx.exec_root, executes=False),
    )


def _store_branch_barrier_output(
    ctx: _RunContext,
    merge_node: PipelineNode,
    frames: tuple[_BranchFrame, ...],
) -> None:
    """Record an empty branch-scoped output for a nested merge (sync barrier)."""
    merge_key = _qualified_storage_key(_storage_key(merge_node), frames)
    ctx.state.set_variable(
        ctx.variable_scope_run_id,
        f"nodes.{merge_key}.output",
        DEFAULT_OUTPUT_CHANNEL,
        "",
        "string",
    )


def _resolve_region_items(
    ctx: _RunContext,
    fanout_node: PipelineNode,
    qualified_fanout: str,
    short_id: str | None,
) -> list[str]:
    """Resolve a fan-out's branch items (static inline or dynamic upstream).

    On a dynamic-resolution failure, materialise a single failure-marker instance
    row on the fan-out and mark the run failed, matching the structural fan-out
    contract (REQ-PIPELINE-017).
    """
    if not fanout_node.fan_out_config.dynamic:
        return list(fanout_node.fan_out_config.items)
    try:
        return _resolve_dynamic_items(
            fanout_node,
            ctx.pipeline_id,
            ctx.state,
            ctx.engine_config,
            node_map=ctx.node_map,
            run_scope_id=ctx.variable_scope_run_id,
        )
    except NodeExecutionError as exc:
        ctx.state.record_node_start(
            ctx.pipeline_id,
            qualified_fanout,
            short_id=short_id,
            run_id=ctx.variable_scope_run_id,
        )
        ctx.state.record_node_failure(
            ctx.pipeline_id,
            qualified_fanout,
            error=str(exc),
            run_id=ctx.variable_scope_run_id,
        )
        ctx.state.update_status(ctx.pipeline_id, "failed", current_node=fanout_node.id)
        ctx.state.record_incident(
            run_id=ctx.variable_scope_run_id,
            pipeline_id=ctx.pipeline_id,
            failure_reason=str(exc),
            node_id=qualified_fanout,
            node_type=fanout_node.type.value,
        )
        raise


def _take_continuation_branches(
    ctx: _RunContext, fanout_node: PipelineNode, frames: tuple[_BranchFrame, ...]
) -> tuple[tuple[ReusableBranch, ...], BranchRetryState | None]:
    """Return what a continuation takes over for a fan-out, and only the first time it runs.

    A retry that repeats the whole fan-out afterwards wants new results from every branch.
    """
    reuse = ctx.continuation_branches
    fanout_key = _storage_key(fanout_node)
    if reuse is None or frames or fanout_key in ctx.resumed_fan_outs:
        return (), None
    ctx.resumed_fan_outs.add(fanout_key)
    return reuse.branches.get(fanout_key, ()), reuse.retry_states.get(fanout_key)


def _take_over_completed_branches(
    ctx: _RunContext,
    fanout_node: PipelineNode,
    region: FanOutRegion,
    items: list[str],
    frames: tuple[_BranchFrame, ...],
    qualified_fanout: str,
    reusable: tuple[ReusableBranch, ...],
) -> int:
    """Take over the leading branches a continuation's source run completed (REQ-BUG-035).

    The planner computed which leading branches of a sequential fan-out the
    source run completed under an unchanged definition; this applies it. A
    branch is taken over only while its source item equals the item the fan-out
    resolves now, so a dynamic fan-out whose list changed resumes where the lists
    first differ. Each reused interior node's state is copied into this run's
    scope and a completed node run naming its source is created, exactly as for a
    reused node of the ordinary reuse plan. Returns the number of branches taken over.
    """
    reuse = ctx.continuation_branches
    fanout_key = _storage_key(fanout_node)
    taken = 0
    for index, branch in enumerate(reusable):
        if index >= len(items) or branch.item != items[index]:
            break
        frame = _BranchFrame(fanout_node.id, fanout_key, index, items[index])
        branch_frames = frames + (frame,)
        for row in branch.rows:
            interior = next(
                node
                for node in (ctx.node_map[interior_id] for interior_id in region.interior_ids)
                if _qualified_storage_key(_storage_key(node), branch_frames) == row["node_id"]
            )
            if row["status"] == NodeRunStatus.COMPLETED.value:
                ctx.state.copy_node_state(
                    ctx.pipeline_id, reuse.source_scope, ctx.variable_scope_run_id, row["node_id"]
                )
                if ctx.identity_store is not None and ctx.run_id is not None:
                    ctx.identity_store.create_reused_node_run(
                        ctx.run_id, row, variable_scope=ctx.variable_scope_run_id
                    )
            else:
                _record_branch_skipped_node_run(
                    ctx, interior, branch_frames, row.get("attempt") or 1
                )
        ctx.state.set_fan_out_branch_status(
            ctx.pipeline_id,
            qualified_fanout,
            index,
            "complete",
            run_id=ctx.variable_scope_run_id,
        )
        taken += 1
    return taken


def _run_sequential_branches(
    ctx: _RunContext,
    fanout_node: PipelineNode,
    region: FanOutRegion,
    items: list[str],
    frames: tuple[_BranchFrame, ...],
    qualified_fanout: str,
    short_id: str | None,
) -> dict[int, dict[str, object]]:
    """Run a ``concurrency: sequential`` fan-out's branches one at a time, in item order.

    Every branch is recorded ``pending`` up front, ``running`` before it starts
    and ``complete`` or ``failed`` once it ends; the next branch starts only after
    the previous one's row is terminal. Under ``fail_fast`` the first failure marks
    every later branch ``not_started`` and propagates; under ``partial_success``
    the failure is captured as an error envelope and the next branch still starts.
    A continuation takes over the leading branches its source run completed, and the
    branch after them goes on with the retries that run left it.
    """
    state = ctx.state
    scope = ctx.variable_scope_run_id
    fanout_key = _storage_key(fanout_node)
    policy = fanout_node.fan_out_config.policy
    branch_failures: dict[int, dict[str, object]] = {}
    state.record_fan_out_branches_pending(
        ctx.pipeline_id, qualified_fanout, items, short_id=short_id, run_id=scope
    )
    reusable, retry_state = _take_continuation_branches(ctx, fanout_node, frames)
    reused_count = _take_over_completed_branches(
        ctx, fanout_node, region, items, frames, qualified_fanout, reusable
    )
    for index, item in enumerate(items):
        if index < reused_count:
            continue
        state.set_fan_out_branch_status(
            ctx.pipeline_id, qualified_fanout, index, "running", run_id=scope
        )
        frame = _BranchFrame(fanout_node.id, fanout_key, index, item)
        try:
            resumes_here = (
                retry_state is not None
                and index == reused_count == retry_state.index
                and item == retry_state.item
            )
            _execute_region_branch(
                ctx, region, frames + (frame,), retry_state if resumes_here else None
            )
        except BranchCancelled:
            # The enclosing parallel branch was cancelled: this is not a branch failure, so no
            # partial_success envelope is recorded and no later branch starts.
            state.set_fan_out_branch_status(
                ctx.pipeline_id,
                qualified_fanout,
                index,
                "cancelled",
                error=CANCELLED_FAILURE_REASON,
                run_id=scope,
            )
            state.mark_fan_out_branches_not_started(
                ctx.pipeline_id, qualified_fanout, index + 1, run_id=scope
            )
            raise
        except BatchParked:
            # A parked branch is neither complete nor failed; its row stays running.
            raise
        except Exception as exc:
            state.set_fan_out_branch_status(
                ctx.pipeline_id, qualified_fanout, index, "failed", error=str(exc), run_id=scope
            )
            if policy == "partial_success":
                branch_failures[index] = _branch_error_envelope(exc)
                continue
            state.mark_fan_out_branches_not_started(
                ctx.pipeline_id, qualified_fanout, index + 1, run_id=scope
            )
            raise
        state.set_fan_out_branch_status(
            ctx.pipeline_id, qualified_fanout, index, "complete", run_id=scope
        )
    return branch_failures


def _parallel_branch_limit(ctx: _RunContext, fanout_node: PipelineNode, item_count: int) -> int:
    """How many branches of a ``parallel`` fan-out run at once.

    The node's ``max_parallel`` wins over the engine setting
    ``ARTALIZED_MAX_FAN_OUT_PARALLEL``; the result never exceeds the item count.
    """
    declared = fanout_node.fan_out_config.max_parallel
    limit = declared if declared is not None else ctx.engine_config.max_fan_out_parallel
    return max(1, min(limit, item_count))


class _ParallelBranchDispatch:
    """Shared state of one concurrent fan-out dispatch, guarded by one lock.

    The lock makes the first failure win under ``fail_fast`` and keeps a branch's
    row, its token and the running set consistent while a failing worker cancels
    its siblings.
    """

    def __init__(
        self,
        ctx: _RunContext,
        fanout_node: PipelineNode,
        region: FanOutRegion,
        items: list[str],
        frames: tuple[_BranchFrame, ...],
        qualified_fanout: str,
    ) -> None:
        self.ctx = ctx
        self.fanout_node = fanout_node
        self.region = region
        self.frames = frames
        self.qualified_fanout = qualified_fanout
        self.fanout_key = _storage_key(fanout_node)
        self.items = items
        self.partial_success = fanout_node.fan_out_config.policy == "partial_success"
        parent = active_cancellation()
        self.parent_token = parent
        self.tokens = [BranchCancellation(parent) for _ in items]
        self.lock = threading.Lock()
        self.running: set[int] = set()
        self.stopped = False
        self.first_failure: Exception | None = None
        self.branch_failures: dict[int, dict[str, object]] = {}
        # Branches that reached a batch node and gave their slot up (REQ-PIPELINE-131 D-5).
        self.parked: list[BatchParked] = []
        # Each branch's own run-control state, joined into the run once every branch returned.
        self.control_cells: dict[int, RunControlCell | None] = {}

    def _set_status(self, index: int, status: str, error: str | None = None) -> None:
        self.ctx.state.set_fan_out_branch_status(
            self.ctx.pipeline_id,
            self.qualified_fanout,
            index,
            status,
            error=error,
            run_id=self.ctx.variable_scope_run_id,
        )

    def _cancel_running_siblings(self, failed_index: int) -> None:
        """Cancel every other running branch: token, in-flight node runs, tool processes."""
        identity_store = self.ctx.identity_store
        for index in sorted(self.running - {failed_index}):
            # A failure while ending one sibling must neither spare the others nor replace the
            # first failure the run reports; the token is set before anything can fail.
            try:
                if identity_store is not None and self.ctx.run_id is not None:
                    branch_frames = self.frames + (
                        _BranchFrame(
                            self.fanout_node.id, self.fanout_key, index, self.items[index]
                        ),
                    )
                    cancel_branch(
                        self.tokens[index],
                        identity_store.db_path,
                        self.ctx.run_id,
                        _qualified_storage_key("", branch_frames),
                        _branch_item_key(branch_frames, self.ctx.inherited_item_key),
                    )
                else:
                    self.tokens[index].cancel()
                self._set_status(index, "cancelled", CANCELLED_FAILURE_REASON)
            except Exception:
                self.tokens[index].cancel()
                logger.exception(
                    "could not end the node runs of cancelled fan-out branch %d", index
                )
        self.running &= {failed_index}

    def run_branch(self, index: int) -> None:
        """Worker body: run one branch and record its row transitions."""
        with self.lock:
            if self.stopped:
                return
            self.running.add(index)
            self._set_status(index, "running")
        frame = _BranchFrame(self.fanout_node.id, self.fanout_key, index, self.items[index])
        try:
            with (
                branch_cancellation_scope(self.tokens[index]),
                branch_control_scope() as self.control_cells[index],
            ):
                # A branch picked up after its token was set (a nested fan-out inside a
                # cancelled branch) starts no node.
                raise_if_cancelled()
                _execute_region_branch(self.ctx, self.region, self.frames + (frame,))
        except BatchParked as parked:
            self._record_branch_parked(index, parked)
            return
        except Exception as exc:
            self._record_branch_end(index, exc)
            return
        self._record_branch_end(index, None)

    def _record_branch_parked(self, index: int, parked: BatchParked) -> None:
        """A parked branch ends its thread and frees its slot; its row stays non-terminal."""
        with self.lock:
            self.running.discard(index)
            self.parked.append(parked)

    def _record_branch_end(self, index: int, error: Exception | None) -> None:
        with self.lock:
            was_running = index in self.running
            self.running.discard(index)
            if self.tokens[index].is_cancelled():
                # A sibling's failure (or the enclosing branch's) ended this branch; the
                # canceller already moved its row when it was a sibling.
                if was_running:
                    self._set_status(index, "cancelled", CANCELLED_FAILURE_REASON)
                return
            if error is None:
                self._set_status(index, "complete")
                return
            self._set_status(index, "failed", str(error))
            if self.partial_success:
                self.branch_failures[index] = _branch_error_envelope(error)
            elif self.first_failure is None:
                self.first_failure = error
                self.stopped = True
                self._cancel_running_siblings(index)


def _run_parallel_branches(
    ctx: _RunContext,
    fanout_node: PipelineNode,
    region: FanOutRegion,
    items: list[str],
    frames: tuple[_BranchFrame, ...],
    qualified_fanout: str,
    short_id: str | None,
) -> dict[int, dict[str, object]]:
    """Run a ``concurrency: parallel`` fan-out's branches concurrently, up to the limit.

    Every branch is recorded ``pending`` up front, ``running`` when a worker picks
    it up and ``complete`` or ``failed`` once it ends. Workers run on a thread pool
    sized by `_parallel_branch_limit`, each in a copy of the dispatching thread's
    context so the run's context variables reach it. Under ``fail_fast`` the first
    failure stops further starts, cancels every running sibling (its row becomes
    ``cancelled``), marks the branches that never started ``not_started``, waits for
    the workers to return and re-raises that first failure. Under
    ``partial_success`` every branch runs and each failure is captured as an error
    envelope. A continuation never takes over parallel branches: it reruns the
    region whole.
    """
    state = ctx.state
    scope = ctx.variable_scope_run_id
    state.record_fan_out_branches_pending(
        ctx.pipeline_id, qualified_fanout, items, short_id=short_id, run_id=scope
    )
    if not items:
        return {}
    dispatch = _ParallelBranchDispatch(ctx, fanout_node, region, items, frames, qualified_fanout)
    limit = _parallel_branch_limit(ctx, fanout_node, len(items))
    with ThreadPoolExecutor(max_workers=limit, thread_name_prefix="fan-out-branch") as pool:
        futures = [
            pool.submit(contextvars.copy_context().run, dispatch.run_branch, index)
            for index in range(len(items))
        ]
        worker_errors: list[Exception] = []
        for future in futures:
            try:
                future.result()
            except Exception as exc:
                worker_errors.append(exc)
    join_branch_controls(dispatch.control_cells[index] for index in sorted(dispatch.control_cells))
    # The first failure is the run's failure reason whatever a later worker raised.
    if dispatch.first_failure is None and worker_errors:
        raise worker_errors[0]
    if dispatch.first_failure is not None:
        if not frames:
            _drop_pending_batch_requests(ctx)
        state.mark_fan_out_branches_not_started(ctx.pipeline_id, qualified_fanout, 0, run_id=scope)
        raise dispatch.first_failure
    if dispatch.parent_token is not None and dispatch.parent_token.is_cancelled():
        state.mark_fan_out_branches_not_started(ctx.pipeline_id, qualified_fanout, 0, run_id=scope)
        raise BranchCancelled("enclosing fan-out branch cancelled")
    if dispatch.parked:
        raise dispatch.parked[0]
    return dispatch.branch_failures


def _execute_fan_out_region(
    ctx: _RunContext,
    fanout_node: PipelineNode,
    frames: tuple[_BranchFrame, ...],
) -> list[str]:
    """Run a fan-out's interior once per branch, then write aggregated outputs.

    ``concurrency: parallel`` (default) runs the branches concurrently, up to the
    node's ``max_parallel`` or the engine setting ``ARTALIZED_MAX_FAN_OUT_PARALLEL``,
    and makes no ordering promise. ``concurrency: sequential`` guarantees item
    order, one branch at a time. Both record every branch's lifecycle (``pending``,
    ``running``, ``complete``, ``failed``, ``not_started``; ``cancelled`` for a
    parallel branch ended by a sibling's failure). Under ``policy: partial_success``
    a failed branch is captured as an error envelope and the others still run; under
    ``fail_fast`` the first failure propagates. Aggregated outputs are indexed by
    item, so completion order never reorders them. Returns the resolved items list.
    """
    region = ctx.config.fan_out_regions[fanout_node.id]
    fanout_key = _storage_key(fanout_node)
    short_id = _short_id_for_storage(fanout_node)
    qualified_fanout = _qualified_storage_key(fanout_key, frames)
    items = _resolve_region_items(ctx, fanout_node, qualified_fanout, short_id)
    # A fan-out node records no node run of its own, so a continuation compares
    # its definition (its items among it) against this recorded hash.
    ctx.state.set_variable(
        ctx.variable_scope_run_id,
        f"nodes.{qualified_fanout}.definition",
        FAN_OUT_DEFINITION_HASH_KEY,
        ctx.history_stamper.definition_hash(fanout_node),
        "string",
    )

    # Instance rows are keyed per run (REQ-PIPELINE-047), so a re-triggered
    # fan-out materialises this run's branches without colliding with a prior
    # run's rows — the merge gate counts only this run's branches, and earlier
    # runs stay intact as history.
    try:
        if fanout_node.fan_out_config.concurrency == "sequential":
            branch_failures = _run_sequential_branches(
                ctx, fanout_node, region, items, frames, qualified_fanout, short_id
            )
        else:
            branch_failures = _run_parallel_branches(
                ctx, fanout_node, region, items, frames, qualified_fanout, short_id
            )
    except BatchParked:
        # Every branch has parked or ended, so one job can hold every branch's request
        # (AC-002); a nested region leaves the flush to the outermost one.
        if not frames:
            _flush_batch_requests(ctx)
        raise
    _write_aggregated_outputs(ctx, fanout_node, region, items, frames, branch_failures)
    return items


def _decode_stored_value(ctx: _RunContext, scope: str, key: str) -> object:
    """Decode a stored branch output value using its recorded type label."""
    raw = ctx.state.get_variable(ctx.variable_scope_run_id, scope, key)
    if raw is None:
        return None
    value_type = ctx.state.get_variable_type(ctx.variable_scope_run_id, scope, key)
    return raw if value_type == "string" else json.loads(raw)


def _write_aggregated_outputs(
    ctx: _RunContext,
    fanout_node: PipelineNode,
    region: FanOutRegion,
    items: list[str],
    frames: tuple[_BranchFrame, ...],
    branch_failures: dict[int, dict[str, object]],
) -> None:
    """Write each declared aggregated output as an ordered per-branch list (AC-003).

    Under ``policy: partial_success`` a positionally-aligned ``<name>_errors``
    list is written alongside: index ``i`` holds the value in one list and
    ``null`` in the other (AC-003a).
    """
    aggregated = fanout_node.fan_out_config.aggregated_outputs
    if not aggregated:
        return
    fanout_key = _storage_key(fanout_node)
    fanout_output_scope = f"nodes.{_qualified_storage_key(fanout_key, frames)}.output"
    policy = fanout_node.fan_out_config.policy
    for agg_name, ref in aggregated.items():
        inner_key = _storage_key(ctx.node_map[ref.inner_node_id])
        values: list[object] = []
        errors: list[object] = []
        for index, item in enumerate(items):
            if index in branch_failures:
                values.append(None)
                errors.append(branch_failures[index])
                continue
            frame = _BranchFrame(fanout_node.id, fanout_key, index, item)
            inner_scope = f"nodes.{_qualified_storage_key(inner_key, frames + (frame,))}.output"
            values.append(_decode_stored_value(ctx, inner_scope, ref.output_key))
            errors.append(None)
        ctx.state.set_variable(
            ctx.variable_scope_run_id,
            fanout_output_scope,
            agg_name,
            json.dumps(values),
            "list",
        )
        if policy == "partial_success":
            ctx.state.set_variable(
                ctx.variable_scope_run_id,
                fanout_output_scope,
                f"{agg_name}_errors",
                json.dumps(errors),
                "list",
            )


def _rerun_review_producer(
    producer: PipelineNode,
    config: PipelineConfig,
    workspace_root: Path,
    model_mapping: dict[str, str],
    pipeline_id: str,
    run_id: str | None,
    producer_node_run_id: str | None,
    registry: StreamRegistry | None,
    hitl_db_path: Path | None,
    exec_root: Path,
    variable_scope_run_id: str,
    runtime_variables: dict[str, str],
    node_output_resolver: Callable[[str, str], str | None],
    value_type_resolver: Callable[[str, str], str | None],
    runtime_config: dict[str, str],
    feedback: str,
    state: SQLiteStateStore,
    engine_config: EngineConfig,
    identity_store: "IdentityStore | None" = None,
) -> tuple[str, str | None]:
    """Re-invoke a review node's producer with the human's rejection feedback.

    The fresh typed outputs are validated and stored exactly as on a first
    execution, so a downstream ``${nodes.<producer>.<key>}`` reads the revised
    value and never the one the reviewer rejected. An agent whose revision does
    not match its schema is asked again within its output retry budget.

    REQ-PIPELINE-051 AC-004: on reject, the producer "re-runs with the
    human's rejection feedback available to it as input". This does not
    re-enter `run_pipeline`'s DAG scheduler — the graph stays acyclic; only
    this bounded, direct re-invocation loops, exactly the precedent already
    set by the Agent Watchdog's recovery invocation
    (`_attempt_agent_watchdog_recovery`), which also calls `execute_node`
    directly rather than re-scheduling through the traversal.

    The feedback is appended to the producer's own (expression-resolved)
    `additional_context` as a directive, reusing the same mechanism the
    runner already assembles for interactive-node prompts (resolved Open
    Question #1) rather than a second reserved-channel read path. A fresh
    session is always used (no `shared`-context continuation): the review
    decision genuinely happened after the producer's own execution ended, so
    there is no live predecessor session to resume for a `shared` node here.
    """

    def expand(text: str) -> str:
        return resolve_expression(
            text, runtime_variables, node_output_resolver, runtime_config=runtime_config
        )

    try:
        instruction_texts = _resolve_instruction_texts(
            producer,
            config,
            workspace_root,
            identity_store,
            producer_node_run_id,
            expand_prompt=expand,
            expand_context=expand,
        )
    except PromptRegionError as exc:
        raise NodeExecutionError(f"node '{producer.id}': {exc}") from exc
    resolved_additional_context = instruction_texts.additional_context
    feedback_directive = (
        "A human reviewer rejected your previous output and gave this "
        f"feedback -- revise your output accordingly:\n\n{feedback}"
    )
    combined_context = (
        f"{resolved_additional_context}\n\n{feedback_directive}"
        if resolved_additional_context
        else feedback_directive
    )
    resolved_prompt = instruction_texts.prompt

    exec_producer = replace(
        producer,
        additional_context=combined_context,
        prompt=resolved_prompt,
    )
    exec_producer = _resolving_publish_branch(
        exec_producer,
        runtime_variables,
        node_output_resolver,
        runtime_config=runtime_config,
    )

    branch_keys = (
        branch_keys_for_agent_router_node(config, producer.id)
        if producer.type == NodeType.AGENT_ROUTER
        else None
    )

    resolved_inputs: dict[str, str] = {}
    if producer.input_map:
        resolved_inputs = resolve_input_map(
            producer.input_map,
            runtime_variables,
            node_output_resolver,
            runtime_config=runtime_config,
        )

    upstream_input: str | None = None
    for upstream_id, _ in _extract_node_refs(producer.input_map):
        upstream_input = node_output_resolver(upstream_id, DEFAULT_OUTPUT_CHANNEL)
        break
    if producer.type == NodeType.SCRIPT and (_has_structured_params(producer.input_map)):
        upstream_input = json.dumps(
            _decode_structured_inputs(producer.input_map, resolved_inputs, value_type_resolver)
        )

    producer_storage_key = _storage_key(producer)
    # REQ-PIPELINE-065 AC-001/AC-002: same interpolation opt-in as the
    # top-level dispatch loop, so a review-rejected interpolating agent node
    # interpolates identically on its re-invocation.
    interpolated_inputs = resolve_interpolated_inputs(producer, resolved_inputs)
    script_output_sink: dict[str, str] = {}
    attempts_left = _resolve_output_retry_budget(producer, engine_config, None)
    while True:
        script_output_sink.clear()
        output, session_id = execute_node(
            exec_producer,
            config,
            workspace_root,
            model_mapping,
            pipeline_id,
            predecessor_session_id=None,
            branch_keys=branch_keys,
            run_id=run_id,
            node_run_id=producer_node_run_id,
            registry=registry,
            upstream_input=upstream_input,
            db_path=hitl_db_path,
            output_sink=script_output_sink,
            exec_root=exec_root,
            variable_scope=variable_scope_run_id,
            mcp_node_id=producer_storage_key if producer.type == NodeType.AGENT else None,
            interpolated_inputs=interpolated_inputs,
            resolved_inputs=resolved_inputs,
            # REQ-PIPELINE-082 AC-001: this reuses the producer's own
            # `producer_node_run_id`, so the ledger row for this rerun is
            # distinguished from the producer's original invocation by kind
            # rather than by node_run_id.
            invocation_kind="review_reject_rerun",
            engine_default_cache_ttl=engine_config.default_cache_ttl,
        )
        try:
            _validate_node_outputs(
                producer,
                producer_storage_key,
                output,
                workspace_root,
                state,
                variable_scope_run_id,
                run_id,
                pipeline_id,
                typed_payload=script_output_sink.get(TYPED_OUTPUT_SINK_KEY),
            )
            break
        except OutputValidationError as exc:
            if attempts_left == 0:
                raise
            attempts_left -= 1
            exec_producer = replace(
                exec_producer,
                additional_context=(
                    f"{exec_producer.additional_context}\n\n"
                    f"{_output_retry_error_context(producer, exc)}"
                ),
            )
    return output, session_id


def _record_applied_overlay(
    config: PipelineConfig, run_id: str | None, identity_store: IdentityStore | None
) -> None:
    """Record the project overlay this run applied on its run row (REQ-PIPELINE-120).

    The run row is the store of record, so a difference in behaviour or token
    cost between two runs of one pipeline is attributable to the overlay that
    was in force. A run with no run row (a legacy CLI run) has nowhere to record.
    """
    if config.applied_overlay is None or run_id is None or identity_store is None:
        return
    try:
        identity_store.record_run_overlays(run_id, [config.applied_overlay.to_record()])
    except ValueError:
        logger.warning(
            "Run '%s' has no run row; overlay '%s' not recorded",
            run_id,
            config.applied_overlay.file,
        )


#: `inactive_reason` values on a run's recorded watchdog state (REQ-CLI-035).
WATCHDOG_INACTIVE_PACK_ABSENT = "pack_absent"
WATCHDOG_INACTIVE_DISABLED = "disabled"


def _watchdog_state(watchdog: WatchdogConfig) -> dict:
    """Return the run's watchdog state after startup validation decided it.

    ``enabled`` is the declared ``watchdog.enabled`` before any deactivation, so a
    pack-absent switch-off still reads as declared-and-enabled.
    """
    active = watchdog.enabled
    if active:
        inactive_reason = None
    elif watchdog.inactive_reason:
        inactive_reason = watchdog.inactive_reason
    else:
        inactive_reason = WATCHDOG_INACTIVE_DISABLED
    return {
        "enabled": active or watchdog.inactive_reason == WATCHDOG_INACTIVE_PACK_ABSENT,
        "active": active,
        "inactive_reason": inactive_reason,
    }


def _record_watchdog_state(
    config: PipelineConfig,
    run_id: str | None,
    identity_store: IdentityStore | None,
    *,
    is_subpipeline: bool,
) -> None:
    """Record whether this run's Agent Watchdog is in force on its run row (REQ-CLI-035).

    Only the outermost pipeline of a run records it, and only when it declares a
    ``watchdog:`` block: no block leaves the column NULL, which a client reads as
    "no watchdog". A run with no run row has nowhere to record.
    """
    if config.watchdog is None or run_id is None or identity_store is None or is_subpipeline:
        return
    try:
        identity_store.record_run_watchdog_state(run_id, _watchdog_state(config.watchdog))
    except ValueError:
        logger.warning("Run '%s' has no run row; watchdog state not recorded", run_id)


def _source_run_config_record(identity_store: IdentityStore, source_run_id: str) -> dict:
    """The config record a continuation of *source_run_id* resolves its settings from (REQ-PIPELINE-141)."""
    return identity_store.get_run_config_record(
        effective_source_run_id(identity_store, source_run_id)
    )


def _run_config_record(identity_store: IdentityStore | None, run_id: str | None) -> dict:
    """What the run has recorded about its config resolution, plus its source run's when it continues one.

    A continuation (`runs.continue`) is a new row, so its record starts empty; the values the run
    it continues recorded stand under its own, so a continuation resolves from them, never from
    the files, and carries them into its own record (REQ-PIPELINE-141).
    """
    record: dict = {
        "sources": {},
        "source_files": {},
        "pipelines": {},
        "repositories": None,
        "repositories_refused": None,
        "owner_links": None,
    }
    if run_id is not None and identity_store is not None:
        row = identity_store.get_run(run_id) or {}
        if row.get("is_continuation") and row.get("parent_run_id"):
            source = _source_run_config_record(identity_store, row["parent_run_id"])
            record["sources"].update(source["sources"])
            record["source_files"].update(source["source_files"])
            record["pipelines"].update(source["pipelines"])
            record["repositories"] = source["repositories"]
            record["repositories_refused"] = source["repositories_refused"]
            record["owner_links"] = source["owner_links"]
        own = identity_store.get_run_config_record(run_id)
        record["sources"].update(own["sources"])
        record["source_files"].update(own["source_files"])
        record["pipelines"].update(own["pipelines"])
        if own["repositories"] is not None:
            record["repositories"] = own["repositories"]
        if own["repositories_refused"] is not None:
            record["repositories_refused"] = own["repositories_refused"]
        if own["owner_links"] is not None:
            record["owner_links"] = own["owner_links"]
    return record


def _record_owner_links(
    run_id: str | None, identity_store: IdentityStore | None, owner_links: RunOwnerLinks
) -> None:
    """Record the owner links discovered at run start on the run row (REQ-PIPELINE-154); a run with no run row has nowhere to record."""
    if run_id is None or identity_store is None or owner_links.new is None:
        return
    try:
        identity_store.record_owner_links(
            run_id, [owner_link_record(link) for link in owner_links.new]
        )
    except ValueError:
        logger.warning("Run '%s' has no run row; owner links not recorded", run_id)


def _record_resolved_config(
    config: PipelineConfig,
    workspace_root: Path,
    run_id: str | None,
    identity_store: IdentityStore | None,
    run_config: RunConfigContext,
    repositories: RunRepositories | None,
) -> None:
    """Record each setting's value and origin, any new source snapshot, each setting-driven retry budget and the repository declaration, on the run row (REQ-PIPELINE-141, REQ-PIPELINE-145, REQ-PIPELINE-153).

    A pipeline that declares no config setting, no setting-driven budget and no repository declaration records
    nothing. A run with no run row has nowhere to record. The values a ``resolve`` command printed are also written to
    the config root's ``resolved-config.json`` (REQ-PIPELINE-147).
    """
    snapshot = {**run_config.recorded_sources, **run_config.new_source_snapshot}
    source_files = {**run_config.recorded_source_files, **run_config.new_source_files}
    budgets = {
        node.id: budget_record(node.retry.budget, config)
        for node in config.nodes
        if node.retry is not None and node.retry.budget is not None
    }
    new_repositories = repositories.new if repositories is not None else None
    refused_repositories = repositories.refused if repositories is not None else None
    # A snapshot taken at run start is recorded even when it is empty: ``{}`` and an absent snapshot
    # are different records, and a resume reuses the snapshot only when one is recorded. A refusal is
    # recorded the same way; the run row keeps the first one, so recording it again changes nothing.
    records_repositories = new_repositories is not None or refused_repositories is not None
    if (
        run_id is None
        or identity_store is None
        or not (config.resolved_config or snapshot or budgets or records_repositories)
    ):
        return
    write_resolved_config(
        workspace_root,
        run_id,
        {pack: run_config.new_source_snapshot[pack] for pack in run_config.new_resolved_packs},
    )
    try:
        identity_store.record_run_config(
            run_id,
            config.id,
            {key: setting.to_dict() for key, setting in config.resolved_config.items()},
            snapshot,
            budgets,
            source_files,
            repositories=new_repositories,
            repositories_refused=refused_repositories,
        )
    except ValueError:
        logger.warning("Run '%s' has no run row; resolved config not recorded", run_id)


def _record_agent_context_sources(
    config: PipelineConfig, run_id: str | None, identity_store: IdentityStore | None
) -> None:
    """Record each node's effective context sources and their level on the run row (REQ-PIPELINE-124).

    Recorded for every ``ai_tool`` (a mock run shows its declared sources too)
    and only for an isolated pipeline, the one place these fields apply. A run
    with no run row has nowhere to record.
    """
    if run_id is None or identity_store is None:
        return
    if config.agent_environment != AgentEnvironment.ISOLATED:
        return
    by_node = {
        node.id: origin
        for node in config.nodes
        if node.type in AI_INVOKING_NODE_TYPES
        and (origin := effective_agent_context_origin(config, node))
    }
    if not by_node:
        return
    try:
        identity_store.record_run_agent_context_sources(run_id, {config.id: by_node})
    except ValueError:
        logger.warning("Run '%s' has no run row; agent context sources not recorded", run_id)


def _resolving_publish_branch(
    node: PipelineNode,
    runtime_variables: dict[str, str],
    node_output_resolver: Callable[[str, str], str | None],
    *,
    iteration_scopes: dict[str, dict[str, str]] | None = None,
    runtime_config: dict[str, str] | None = None,
) -> PipelineNode:
    """Resolve ``node``'s ``publish_branch`` reference against one dispatch context (REQ-SECURITY-012).

    The single entry every dispatch path calls: it binds the context's expression
    resolver once, so a path never re-spells the resolver or skips the resolution.
    """
    return _with_resolved_publish_branch(
        node,
        lambda expression: resolve_expression(
            expression,
            runtime_variables,
            node_output_resolver,
            None,
            iteration_scopes,
            runtime_config,
        ),
    )


def _with_resolved_publish_branch(
    node: PipelineNode, resolve: Callable[[str], str]
) -> PipelineNode:
    """Return ``node`` with its ``publish_branch`` reference resolved to a value (REQ-SECURITY-012).

    The branch is resolved here, at dispatch, through the same resolver that
    renders ``input:``, so the engine -- not the node -- decides which branch the
    grant names. A declaration with fallbacks takes the first reference that
    resolves to a non-empty value, mirroring how a node's own wrapper settles a
    value that alternative producers can set. The runner validates the result as
    one branch name; an empty result is refused there, naming the node. A literal
    branch, or a node without the declaration, is returned unchanged.
    """
    capabilities = node.capabilities
    request = capabilities.publish_branch if capabilities is not None else None
    if capabilities is None or request is None or not is_branch_reference(request.branch):
        return node
    chosen = ""
    for reference in (request.branch, *request.fallbacks):
        try:
            candidate = resolve(reference).strip()
        except NodeExecutionError:
            continue
        if candidate:
            chosen = candidate
            break
    resolved = PublishBranchRequest(branch=chosen, force=request.force)
    return replace(node, capabilities=replace(capabilities, publish_branch=resolved))


def _capture_run_origin(
    run_id: str | None, identity_store: IdentityStore | None, exec_root: Path
) -> None:
    """Pin the run to the workspace origin as it is before any node runs (REQ-SECURITY-012).

    The git publish broker only ever talks to this value, so a node that
    rewrites the node-writable workspace configuration cannot redirect a later
    publish. First write wins, which makes a sub-run or a resumed run keep the
    original capture. A run with no run row has nowhere to record it.
    """
    if run_id is None or identity_store is None:
        return
    try:
        identity_store.capture_run_origin(run_id, read_workspace_origin_url(exec_root))
    except ValueError:
        logger.warning("Run '%s' has no run row; workspace origin not captured", run_id)


#: The pipeline input that carries the flag for a launcher that passes inputs, not run options
#: (an orchestrator calling a pipeline with ``non_interactive: true``).
_NON_INTERACTIVE_INPUT = "non_interactive"
_TRUE_TEXTS = frozenset({"true", "1", "yes"})


def _input_marks_non_interactive(arguments: dict[str, object]) -> bool:
    """Whether a pipeline input named ``non_interactive`` carries a true value."""
    for key in ("initial_inputs", "subpipeline_inputs"):
        inputs = arguments.get(key)
        if isinstance(inputs, dict):
            value = inputs.get(_NON_INTERACTIVE_INPUT)
            if value is not None and str(value).strip().lower() in _TRUE_TEXTS:
                return True
    return False


def _run_is_non_interactive(arguments: dict[str, object]) -> bool:
    """Whether the execution an entry point starts has no human (REQ-PIPELINE-126 AC-003).

    An explicit ``non_interactive`` argument wins; otherwise the run row the server
    or the CLI created records the flag the trigger carried, and a pipeline input
    named ``non_interactive`` with a true value marks it too, so a pipeline an
    orchestrator launches with that input behaves as it does under the run flag.
    """
    explicit = arguments.get("non_interactive")
    if explicit is not None:
        return bool(explicit)
    if _input_marks_non_interactive(arguments):
        return True
    identity_store = arguments.get("identity_store")
    run_id = arguments.get("run_id")
    if isinstance(identity_store, IdentityStore) and isinstance(run_id, str):
        return identity_store.run_is_non_interactive(run_id)
    return False


_RunParameters = ParamSpec("_RunParameters")


def _pins_generated_packs(
    run: Callable[_RunParameters, str | None],
) -> Callable[_RunParameters, str | None]:
    """Run the pipeline with every generated pack it reaches pinned to the run's keys.

    The generation happens before the run's startup validation, so a nested reference to a
    generated pack validates and a broken generator refuses the run. A resumed, repaired or
    nested execution of the same run id re-enters the keys the run recorded.
    """
    signature = inspect.signature(run)

    @functools.wraps(run)
    def pinned(*args: _RunParameters.args, **kwargs: _RunParameters.kwargs) -> str | None:
        # generated_pack_runs depends on generated_packs, which imports this module.
        from .generated_pack_runs import generated_packs_run_scope

        bound = signature.bind(*args, **kwargs)
        arguments = bound.arguments
        if arguments.get("exec_root") is not None:
            # A nested or repair run may start after its caller removed the run's worktree.
            arguments["exec_root"] = surviving_execution_root(
                arguments["exec_root"], arguments["workspace_root"]
            )
        with generated_packs_run_scope(
            arguments["workspace_root"],
            arguments["pipeline_path"],
            arguments["state"],
            arguments.get("run_id"),
            arguments.get("exec_root"),
        ):
            return run(*bound.args, **bound.kwargs)

    return pinned


def _seed_runtime_scope_variables(
    config: PipelineConfig,
    trigger_inputs: Mapping[str, str] | None,
    invocation_ctx: InvocationContext | None,
    subpipeline_inputs: Mapping[str, str] | None = None,
    subpipeline_base_session: str | None = None,
) -> dict[str, str]:
    """Build the `${pipeline.*}` scope a run of *config* resolves expressions against.

    The one place the scope is seeded, shared by :func:`run_pipeline` and the
    continuation reuse plan, which decides whether a node's inputs changed by
    resolving them against this same scope.

    REQ-PIPELINE-035 AC-002: pipeline inputs are written to ``${pipeline.<input_id>}``
    alongside ``variables:``. Input defaults are seeded first; trigger-supplied
    values override for both variables and inputs.

    REQ-UI-063 AC-002/AC-004: each declared context field seeds
    ``${pipeline.<field>}`` -- defaulting to ``""`` (matching git-commit's prior
    target_branch default, so an un-instrumented run behaves exactly as before)
    and overridden from the run's persisted invocation context when one was
    resolved, whether from a terminal caller's ambient facts or a
    launcher-supplied form value (both paths write the same column).

    REQ-PIPELINE-030 AC-002: a subpipeline's scope is its own variables and
    input defaults plus exactly the values the call site bound -- nothing from
    the parent's ``pipeline.*`` or ``nodes.*`` leaks in. Applied after the
    context fields and unconditionally: the call site IS the parameter surface,
    so a bound name does not have to be redeclared in this pipeline's own blocks.

    REQ-PIPELINE-079 AC-001/AC-002: the declared ``type: session`` input (if
    any) is seeded with the caller-resolved session id, same as any other
    call-site-bound value. :func:`_session_input_name` returns ``None`` for a
    pipeline that declares no such input, so a callee with no ``session`` input
    is unaffected even when invoked with a non-``None`` session (defensive;
    startup validation already refuses that pairing).
    """
    variables: dict[str, str] = dict(config.variables)
    for input_id, input_cfg in config.inputs.items():
        if input_cfg.default is not None:
            variables[input_id] = input_cfg.default
    for name, value in (trigger_inputs or {}).items():
        if name in config.variables or name in config.inputs:
            variables[name] = value
    for field_name in config.context_fields:
        variables[field_name] = ""
    if invocation_ctx is not None:
        for field_name in config.context_fields:
            value = getattr(invocation_ctx, field_name, None)
            if value:
                variables[field_name] = value
    variables.update(subpipeline_inputs or {})
    if subpipeline_base_session is not None:
        session_input_name = _session_input_name(config)
        if session_input_name is not None:
            variables[session_input_name] = subpipeline_base_session
    return variables


def _validate_entry_plan_before_start(
    config: PipelineConfig,
    entry_plan: EntryPlan | None,
    workspace_root: Path,
    runtime_config: dict[str, str] | None,
    reused: "Collection[str]" = (),
) -> None:
    """Refuse an entry plan that does not pass the shared validator, before any node runs.

    Imported here because the validator imports this module for the engine's own
    resolvers.
    """
    if entry_plan is None:
        return
    from .entry_plan_validator import validate_entry_plan

    errors = validate_entry_plan(
        config,
        entry_plan,
        workspace_root=workspace_root,
        reused=reused,
        gate_skipped=_when_skipped_node_ids(
            config, load_project_config(workspace_root), runtime_config
        ),
    )
    if errors:
        detail = "; ".join(f"{error.code.value}: {error.message}" for error in errors)
        raise EntryPlanRefused(
            errors[0].code, f"entry plan refused: {detail}", errors=tuple(errors)
        )


def _supplied_output_text(outputs: "Mapping[str, object]") -> str:
    """Return the text of the single `output` channel of an assumed node."""
    supplied = outputs.get(DEFAULT_OUTPUT_CHANNEL)
    if supplied is None:
        return json.dumps(dict(outputs), sort_keys=True)
    return supplied if isinstance(supplied, str) else json.dumps(supplied)


def _seed_assumed_nodes(
    entry_scope: EntryPlan,
    config: PipelineConfig,
    *,
    node_map: dict[str, PipelineNode],
    state: SQLiteStateStore,
    identity_store: IdentityStore | None,
    run_id: str | None,
    pipeline_id: str,
    scope: str,
    runtime_variables: dict[str, str],
    runtime_config: dict[str, str],
    history_stamper: "_NodeHistoryStamper",
    exec_root: Path,
    already_seeded: Collection[str] = frozenset(),
) -> None:
    """Make every node the entry plan assumes completed, with the outputs the plan supplies.

    Nothing executes: the supplied values are written where a node's own outputs
    are, the execution row is completed, and a completed node run marked `assumed`
    is created (REQ-PIPELINE-136 AC-002), so the dispatch loop skips the node as it
    skips a reused one. Nodes are seeded in topological order so the inputs an
    assumed node would have received can be recorded for a later continuation.
    A node in *already_seeded* (storage keys with a completed assumed node run) is
    skipped, so a re-entry after a partial seed finishes the rest.
    """

    def resolve_seeded(node_id: str, key: str) -> str | None:
        upstream_key = _upstream_storage_key(node_id, node_map)
        stored = state.get_variable(scope, f"nodes.{upstream_key}.output", key)
        return (
            stored
            if stored is not None
            else state.get_node_output(pipeline_id, upstream_key, run_id=scope)
        )

    for node in topological_order(config):
        assumed = entry_scope.assumed.get(node.id)
        if assumed is None or _storage_key(node) in already_seeded:
            continue
        storage_key = _storage_key(node)
        outputs = dict(assumed.outputs)
        state.set_variables(
            scope,
            f"nodes.{storage_key}.output",
            [
                (
                    key,
                    json.dumps(value) if not isinstance(value, str) else value,
                    infer_variable_type(value),
                )
                for key, value in outputs.items()
            ],
        )
        if node.input_map:
            try:
                resolved = resolve_input_map(
                    node.input_map, runtime_variables, resolve_seeded, runtime_config=runtime_config
                )
            except NodeExecutionError:
                resolved = {}
            if resolved:
                state.set_variables(
                    scope,
                    f"nodes.{storage_key}.input",
                    [(param, value, "string") for param, value in resolved.items()],
                )
        state.record_node_start(pipeline_id, storage_key, short_id=node.id, run_id=scope)
        state.record_node_complete(
            pipeline_id,
            storage_key,
            output=_supplied_output_text(outputs),
            run_id=scope,
            executed=False,
        )
        if identity_store is not None and run_id is not None:
            stamp = history_stamper.attempt_fields(node, exec_root, executes=False)
            stamp.pop("replay_seed", None)
            identity_store.create_assumed_node_run(
                run_id,
                storage_key,
                short_id=node.id if storage_key != node.id else None,
                variable_scope=scope,
                output=_supplied_output_text(outputs),
                **stamp,
            )


@with_overlay_snapshot
@with_run_control_scope(read_flag=_run_is_non_interactive)
@_pins_generated_packs
def run_pipeline(
    pipeline_id: str,
    pipeline_path: Path,
    workspace_root: Path,
    state: SQLiteStateStore,
    run_id: str | None = None,
    registry: StreamRegistry | None = None,
    initial_inputs: dict[str, str] | None = None,
    identity_store: IdentityStore | None = None,
    hitl_db_path: Path | None = None,
    binding_profile: str | None = None,
    exec_root: Path | None = None,
    subpipeline_inputs: dict[str, str] | None = None,
    subpipeline_base_session: str | None = None,
    variable_scope_override: str | None = None,
    outputs_sink: dict[str, tuple[str, str]] | None = None,
    config_overrides: dict[str, str] | None = None,
    inherited_config: dict[str, str] | None = None,
    inherited_config_origins: dict[str, str] | None = None,
    non_interactive: bool | None = None,
    captured_ending_statuses: frozenset[str] | None = None,
    continuation: ContinuationContext | None = None,
    entry_plan: EntryPlan | None = None,
    inherited_item_key: str | None = None,
    spend_cap_guard: _SpendCapGuard | None = None,
) -> str | None:
    """Execute a pipeline from a YAML config file.

    Validates the pipeline at startup, then traverses the DAG in dependency
    order and executes each reachable node. Completed nodes are persisted so
    an interrupted run can be resumed. Routing is derived from
    ``${nodes.<id>.<key>}`` expressions in each consumer's ``input_map``:
    a consumer activates when its declared upstream matches the producer.

    For non-agent_router nodes the single output channel is ``output``; for agent_router
    nodes the channel equals the branch key returned by the node.

    ``initial_inputs`` overrides pipeline variable values for the duration of
    this run (REQ-PIPELINE-028 AC-001).  Keys in ``initial_inputs`` that are
    not declared in ``config.variables`` are ignored so that callers can pass
    a superset without error.

    Args:
        pipeline_id: Identifier of the pipeline to run.
        pipeline_path: Path to the pipeline YAML config file.
        workspace_root: Root of the target workspace.
        state: SQLite state store for persistence.
        run_id: UUIDv7 run identifier passed to ``script`` nodes for output
            chunk tagging. When ``None``, each script node generates its own.
        registry: Output stream registry forwarded to ``script`` nodes.
            When provided, callers can subscribe to live output before invoking
            this function; other node types are unaffected.
        initial_inputs: Optional mapping of variable keys to override values.
            Used to supply per-run constants declared in the pipeline's
            ``variables:`` block.
        identity_store: Required when the pipeline contains activatable
            ``watch`` nodes (watch nodes with incoming edges). Used to persist
            the branch activation record in SQLite so the watch node is
            recognised as active after a server restart. Pass ``None`` only
            when the pipeline is known to contain no activatable watch nodes.
        hitl_db_path: SQLite DB path for HITL item writes (``hitl_items``
            table and the ``hitl_needed`` node-run update). Defaults to
            ``~/.artalized/state.db`` when ``None``. Pass the project-local
            path when running under server control so HITL items land in the
            same DB the server reads.
        subpipeline_inputs: Values the invoking parent bound at a ``pipeline``
            node's call site (REQ-PIPELINE-030 AC-002). Unlike
            ``initial_inputs``, these seed ``${pipeline.<key>}`` unconditionally
            — the call site is the subpipeline's parameter surface, so a bound
            name need not also appear in this pipeline's ``variables:`` or
            ``inputs:`` block. Passing this (even empty) also marks the run as a
            sub-run: its scope is defined solely by the call site, so the
            invoking run's ``trigger_metadata`` is never consulted (bug-001).
        subpipeline_base_session: The caller-resolved session id handed down
            via the invoking node's ``base_session`` (REQ-PIPELINE-079
            AC-001/AC-002), or ``None`` when the invocation declares none.
            Seeded into this run's ``${pipeline.<name>}`` scope under this
            pipeline's declared ``type: session`` input name, alongside
            ``subpipeline_inputs``, so a callee-side ``base_session:
            inputs.<name>`` node resolves it like any other bound input.
        variable_scope_override: Explicit key for the run-scoped variable store.
            A sub-run shares the parent's ``run_id`` but must NOT share its
            variable namespace, or a node id present on both sides of the
            boundary reads or overwrites the other's values (bug-003). The
            invoking node passes a namespace qualified by its own storage key.
        spend_cap_guard: The calling run's spend cap guard for a called pipeline
            (REQ-PIPELINE-152). ``None`` builds one from the run row, which holds no cap
            for an ordinary run.
        outputs_sink: When supplied, the pipeline's declared ``outputs:`` are
            resolved against this run's LIVE scope once it completes and written
            here as ``name -> (value, type_label)``. Resolving inside the run is
            what keeps the subpipeline return contract bound to the scope the
            sub-run's own nodes saw, rather than to a reconstruction of it
            (arch-001).
        config_overrides: Trigger-time ``config`` overrides map
            (REQ-PIPELINE-055 AC-002), distinct from ``initial_inputs``. Each
            supplied key must be declared in the pipeline's configuration
            file and match its declared type; validated and rejected before
            any node is scheduled (AC-003). Overrides replace the file
            default for this run only and are exposed to nodes via
            ``${config.<setting_id>}``, immutable for the duration of the run.
        inherited_config: The invoking parent's run-scoped configuration
            when this run is a ``type: pipeline`` node's callee. A setting
            this pipeline also declares takes the parent's value over its own
            file default, so one run's configuration binds its whole tree the
            way a binding-profile override does; a setting only the parent
            declares is ignored here.
        inherited_config_origins: The origin (``override``, ``workspace`` or
            ``default``) the parent recorded for each value in ``inherited_config``.
        non_interactive: Whether the run has no human to ask (REQ-PIPELINE-126
            AC-003). ``None`` reads the flag from the run row; an explicit
            value wins. A gate that declares a ``non_interactive`` outcome takes
            it instead of asking when the flag is set. Only the outermost
            execution of a run reads it; a callee pipeline joins the run's.
        continuation: The source run a continuation reuses the recorded results
            of, for this scope (REQ-PIPELINE-134). ``None`` reads it from the run
            row for the outermost execution of a run created by `runs.continue`;
            a callee pipeline is handed the context of its own scope by the
            invoking node. Reused nodes execute nothing.

    Returns:
        Output of the last executed node, or ``None`` when the pipeline has
        no nodes or all nodes were pre-completed on entry.

    Raises:
        PipelineStartupError: If startup validation fails.
        NodeExecutionError: If a node fails during execution.
    """
    # A node may move into a linked worktree of this workspace mid-run; known here, the
    # worktree resolves to this workspace's config root whether that root is bound or default.
    register_workspace(workspace_root)
    # REQ-PIPELINE-141: the run's config settings resolve inside startup validation, so every
    # `when:` gate is validated against the values this run uses. What the run row already
    # records (a resume, a retry, the parent of a nested pipeline) is reused, never re-read.
    config_record = _run_config_record(identity_store, run_id)
    run_config = RunConfigContext(
        overrides=dict(config_overrides or {}),
        inherited=dict(inherited_config or {}),
        inherited_origins=dict(inherited_config_origins or {}),
        recorded_pipelines=config_record["pipelines"],
        recorded_sources=config_record["sources"],
        recorded_source_files=config_record["source_files"],
    )
    repositories = RunRepositories(
        recorded=config_record["repositories"], refused=config_record["repositories_refused"]
    )
    # REQ-PIPELINE-154: the owner links are fixed here, before any node of this run executes; a
    # run whose row already holds them (a resume, a nested pipeline) reuses them.
    owner_links = RunOwnerLinks(recorded=owner_links_from_snapshot(config_record["owner_links"]))
    snapshot_owner_links_at_run_start(workspace_root, identity_store, owner_links)
    _record_owner_links(run_id, identity_store, owner_links)
    config = validate_pipeline_startup(
        workspace_root,
        pipeline_path,
        binding_profile=binding_profile,
        db_path=hitl_db_path,
        run_config=run_config,
        repositories=repositories,
        owner_links=owner_links.links,
    )
    # REQ-PIPELINE-152: a called pipeline spends under its caller's guard.
    spend_cap_guard = spend_cap_guard or _make_spend_cap_guard(identity_store, run_id)
    if spend_cap_guard is not None:
        _refuse_unbounded_sessions(config)
    if run_id is not None and identity_store is not None:
        config.retry_budget_run_id = retry_budget_run_id(identity_store, run_id)
    _record_resolved_config(
        config, workspace_root, run_id, identity_store, run_config, repositories
    )
    # REQ-BUG-030: the run's profile is resolved once, here; every later use
    # (node context, nested pipeline nodes, the nested repair run) carries it.
    binding_profile = config.binding_profile
    _record_applied_overlay(config, run_id, identity_store)
    _record_agent_context_sources(config, run_id, identity_store)
    _record_watchdog_state(
        config, run_id, identity_store, is_subpipeline=subpipeline_inputs is not None
    )
    for single_shot_id in sorted(config.single_shot_agent_ids):
        logger.info(
            "Prompt caching disabled for agent node %s: single-shot "
            "(one model call, no tool loop, no downstream resume)",
            single_shot_id,
        )
    # REQ-PLATFORM-037 AC-005: computed unconditionally here, once per
    # `run_pipeline` invocation, rather than read off `config.pack` -- that
    # field is set only as a side effect of binding resolution
    # (`_resolve_binding`, gated on `_pipeline_requires_binding`), so it stays
    # `None` for a pipeline built entirely of `script`/`merge`/`agent_router` nodes
    # that need no binding at all. A pack edit's own motivating case ("a wrong
    # prompt, a bad script") is exactly that shape, so recording every node
    # attempt's pack revision cannot depend on whether binding happened to run.
    pipeline_pack = pack_of_pipeline_path(workspace_root, pipeline_path)
    model_mapping = load_model_mapping(workspace_root)
    engine_config = load_engine_config(workspace_root)
    # ``workspace_root`` is the definition root (YAML, contracts, prefabs,
    # bindings resolve from the owning registered workspace's `.artalized/`).
    # ``exec_root`` is the caller's invocation worktree and sets each node's
    # execution CWD; it defaults to ``workspace_root`` so a run with no
    # invocation context behaves exactly as before (REQ-CLI-018 AC-004).
    effective_exec_root = exec_root if exec_root is not None else workspace_root
    note_execution_root(effective_exec_root)
    _capture_run_origin(run_id, identity_store, effective_exec_root)
    if (
        run_id is not None
        and identity_store is not None
        and subpipeline_inputs is None
        and _is_first_entry_of_new_run(identity_store, run_id)
    ):
        _refuse_run_without_assistant_login(
            config,
            workspace_root,
            pipeline_path,
            run_config,
            pipeline_id=pipeline_id,
            run_id=run_id,
            db_path=hitl_db_path,
            owner_links=owner_links.links,
        )

    # Server-triggered runs reach this function through the CLI `--run-id` path
    # (the server spawns `artalized-engine run ... --run-id`), which skips
    # `activate_start_node` and passes no `initial_inputs`. The trigger handler
    # has already validated and serialised the caller-supplied inputs as JSON
    # into the run row's `trigger_metadata`, so load them here as the trigger
    # input source — otherwise `${pipeline.<input_id>}` references never resolve
    # for any pipeline declaring external inputs (REQ-PIPELINE-035 AC-002).
    # An explicit `initial_inputs` (the in-process / activate_start_node path)
    # takes precedence and suppresses the trigger_metadata lookup.
    #
    # REQ-PIPELINE-030 AC-002 (bug-001): a sub-run is invoked with the PARENT's
    # `run_id`, so the trigger_metadata on that run row belongs to the parent's
    # trigger, not to this pipeline. Reading it here would re-open exactly the
    # ambient parent-scope inheritance the boundary removes — the parent's
    # trigger values would override the subpipeline's own declared ones. A
    # sub-run is identified by `subpipeline_inputs` being supplied at all (an
    # empty map still means "the call site is my entire parameter surface").
    is_subpipeline_run = subpipeline_inputs is not None
    trigger_inputs: dict[str, str] = {}
    if (
        initial_inputs is None
        and not is_subpipeline_run
        and run_id is not None
        and identity_store is not None
    ):
        trigger_inputs = _load_trigger_inputs(identity_store, run_id)

    # REQ-UI-063 AC-004: the run's persisted invocation context — an ambient
    # fact about where the whole run executes, not a per-invocation parameter
    # — is loaded regardless of the subpipeline boundary above (unlike
    # trigger_inputs, whose parent-scope leakage bug-001 explicitly guards
    # against). ``_load_invocation_context`` degrades to ``None`` for any
    # run_id with no matching row or no recorded context, so this is safe to
    # attempt unconditionally whenever a real run_id is available.
    invocation_ctx: InvocationContext | None = None
    if run_id is not None and identity_store is not None:
        invocation_ctx = _load_invocation_context(identity_store, run_id)

    # Build the run-scoped variable store (see `_seed_runtime_scope_variables`
    # for the seeding rules): declared defaults overridden by the caller's
    # values, where `initial_inputs`, or `trigger_metadata` on the --run-id
    # path, supply the trigger inputs.
    effective_inputs = initial_inputs if initial_inputs is not None else trigger_inputs
    runtime_variables = _seed_runtime_scope_variables(
        config,
        effective_inputs,
        invocation_ctx,
        subpipeline_inputs,
        subpipeline_base_session,
    )

    # Build run-scoped configuration store (REQ-PIPELINE-055 AC-002): declared
    # file defaults overridden by the trigger-time `config` overrides map, a
    # scope kept entirely separate from `runtime_variables` above so
    # `${config.*}` and `${pipeline.*}` never share a namespace. Validated
    # here — before `node_map` is built and before the dispatch loop below
    # schedules any node — so an unknown override key or a type mismatch
    # rejects the run before any node is scheduled (AC-003).
    # REQ-PIPELINE-141: the values were resolved, and the overrides validated, by startup
    # validation above, in the order override, workspace value, file default.
    runtime_config: dict[str, str] = _run_scope_config(config)

    # REQ-PIPELINE-142: a ``config`` clause in an edge ``when`` or a ``retry.when`` is
    # decided here, once, against the same merged scope the node ``when:`` gates use,
    # so the dispatch-time evaluation never needs a config mapping in reach.
    project_config = load_project_config(workspace_root)
    config = _bind_config_clauses(
        config, _merged_when_config(config, project_config, runtime_config)
    )

    node_map: dict[str, PipelineNode] = {n.id: n for n in config.nodes}

    # REQ-PLATFORM-013: `run_variables` has no `pipeline_id` fallback (unlike
    # the legacy `engine_run_variables` table this evolves). Default to
    # `pipeline_id` so callers that never pass an explicit `run_id` (e.g. the
    # legacy CLI path, or tests) still get a stable variable-store scoping
    # key. Kept separate from `run_id` itself so semantics that depend on
    # `run_id is None` (script output-chunk tagging, REQ-SERVER-016
    # `record_node_runs` gating below) are unaffected.
    # REQ-PIPELINE-030 (bug-003): a sub-run runs under the parent's `run_id`,
    # so without an explicit override it would share the parent's variable
    # namespace — which is keyed by bare node storage key, letting a node id
    # present on both sides of the boundary read or overwrite the other side's
    # values. The invoking node passes a qualified namespace instead.
    variable_scope_run_id: str = (
        variable_scope_override
        if variable_scope_override is not None
        else (run_id if run_id is not None else pipeline_id)
    )
    history_stamper = _NodeHistoryStamper(
        config, workspace_root, pipeline_pack, pipeline_id, run_id, variable_scope_run_id
    )

    # Resolver closure used by resolve_expression / resolve_input_map — decouples
    # the pure expression resolver from the concrete SQLiteStateStore type.
    # REQ-PIPELINE-029: callers express ``${nodes.<short_id>.output}``; the
    # state store is keyed by the node's storage key (UUID when declared,
    # otherwise the short ID), so this closure translates short ID → storage
    # key before issuing the lookup (REQ-PIPELINE-033 AC-001a: the per-key
    # output scope must match what the MCP wrote under ARTALIZED_NODE_ID,
    # which is always the storage key, never the short id).
    # When the run originates from REQ-SERVER-016 (run_id + identity_store
    # supplied), scope "already completed" to this run rather than to the
    # whole pipeline. The legacy state store keys engine_node_executions by
    # pipeline_id alone, which made the engine skip Start (and every other
    # already-run node) on every subsequent run for the same pipeline — the
    # skipped node never got a node_runs row, so the monitor rendered it as
    # idle even though the engine had honoured a prior completion. For the
    # legacy CLI path (no run_id), preserve the original resume semantics.
    # Both sources return storage keys (UUID for REQ-PIPELINE-029 nodes,
    # short ID otherwise); membership checks below use _storage_key(node).
    # Computed BEFORE the resume snapshot because it gates which producers'
    # outputs that snapshot is allowed to hold (see the restore block below).
    # A sub-run is excluded (bug-003): its node runs are recorded under the
    # PARENT's run_id, so this set would also hold the parent's completed nodes
    # and a subpipeline node sharing a short id with one of them would be
    # skipped as "already completed". The state-store source below is keyed by
    # the nested pipeline_id and the sub-run's own qualified variable scope, so
    # it sees this sub-run's completions and nothing else.
    # REQ-PIPELINE-134: a continuation takes over the recorded results of its
    # source run before the completion set is read, so every reused node reads as
    # completed and the dispatch loop executes nothing for it. A scope that
    # already holds node runs was entered before (a re-entered continuation) and
    # takes the ordinary re-entry path.
    continuation_plan: ContinuationScopePlan | None = None
    continuation_reused: set[str] = set()
    # REQ-PIPELINE-136: the entry plan names the nodes this scope assumes. The top-level
    # scope reads it from the run row; a called pipeline is handed its part.
    if entry_plan is None and run_id is not None and identity_store is not None:
        if not is_subpipeline_run:
            executable_plan = identity_store.get_executable_entry_plan(run_id)
            if executable_plan:
                entry_plan = EntryPlan.from_dict(executable_plan)
    entry_scope = own_scope(entry_plan) if entry_plan is not None else EntryPlan()
    # An assumed node counts as seeded once its assumed node run exists, which is the
    # last write of its seeding: a re-entry after a partial seed seeds only the rest.
    seeded_assumed_nodes: set[str] = set()
    if entry_scope.assumed and run_id is not None and identity_store is not None:
        seeded_assumed_nodes = {
            nr["node_id"]
            for nr in identity_store.list_node_runs(run_id)
            if nr.get("assumed") and (nr.get("variable_scope") or run_id) == variable_scope_run_id
        }
    if continuation is None and run_id is not None and identity_store is not None:
        if not is_subpipeline_run:
            continuation = load_continuation_context(identity_store, run_id, workspace_root)
            if continuation is not None and not identity_store.list_node_runs(run_id):
                restore_session_store(
                    workspace_root, continuation.source_run_id, run_id, run_scratch_root()
                )
    if (
        continuation is not None
        and run_id is not None
        and identity_store is not None
        and not any(
            (nr.get("variable_scope") or run_id) == variable_scope_run_id
            for nr in identity_store.list_node_runs(run_id)
        )
    ):
        # Imported here because the planner imports this module for the engine's
        # own scoping and resolvers.
        from .run_continuation_plan import plan_continuation_scope

        continuation_plan = plan_continuation_scope(
            continuation,
            config,
            state=state,
            identity_store=identity_store,
            pipeline_id=pipeline_id,
            workspace_root=workspace_root,
            runtime_variables=runtime_variables,
            runtime_config=runtime_config,
            history_stamper=history_stamper,
        )
        # REQ-PIPELINE-136: a node the entry plan assumes is not reused from the
        # source run; the plan supplies its values.
        for assumed_node_id in entry_scope.assumed:
            assumed_key = (
                _storage_key(node_map[assumed_node_id]) if assumed_node_id in node_map else ""
            )
            if assumed_key in continuation_plan.decisions:
                continuation_plan.decisions[assumed_key] = Decision(ASSUMED, None, None)
        _validate_entry_plan_before_start(
            config,
            entry_plan,
            workspace_root,
            runtime_config,
            reused={
                continuation_plan.short_ids.get(key, key) for key in continuation_plan.reused_keys()
            },
        )
        continuation_reused = seed_continuation_scope(
            continuation_plan,
            continuation,
            state=state,
            identity_store=identity_store,
            pipeline_id=pipeline_id,
            run_id=run_id,
            target_scope=variable_scope_run_id,
        )
    if entry_scope.assumed and continuation_plan is None:
        _validate_entry_plan_before_start(config, entry_plan, workspace_root, runtime_config)
    if entry_scope.assumed:
        _seed_assumed_nodes(
            entry_scope,
            config,
            node_map=node_map,
            state=state,
            identity_store=identity_store if run_id is not None else None,
            run_id=run_id,
            pipeline_id=pipeline_id,
            scope=variable_scope_run_id,
            runtime_variables=runtime_variables,
            runtime_config=runtime_config,
            history_stamper=history_stamper,
            exec_root=exec_root or workspace_root,
            already_seeded=seeded_assumed_nodes,
        )
    if run_id is not None and identity_store is not None and not is_subpipeline_run:
        completed = {
            nr["node_id"]
            for nr in identity_store.list_node_runs(run_id)
            if nr["status"] == NodeRunStatus.COMPLETED.value
            and (
                continuation_plan is None
                or (nr.get("variable_scope") or run_id) == variable_scope_run_id
            )
        } | continuation_reused
    else:
        completed = state.get_completed_node_ids(pipeline_id, run_id=variable_scope_run_id)

    # REQ-PLATFORM-013 AC-004: on resume, read the entire run-scoped variable
    # set in one pass BEFORE traversing the DAG, rather than lazily reading each
    # key from disk as a downstream reference is resolved. The restored snapshot
    # answers per-key ${nodes.*} lookups below, so a downstream node whose
    # producer already completed resolves its inputs from the pre-loaded scope
    # without that producer re-running (already-completed producers are skipped
    # by the completion set above).
    #
    # The snapshot is restricted to the output scopes of nodes in ``completed``.
    # A producer persists its per-key outputs (via _validate_and_store_outputs,
    # or an AGENT node's mid-execution MCP write_output) BEFORE the engine
    # records its completion, so an interrupt in that window leaves persisted
    # outputs behind for a node that is NOT in ``completed`` and therefore
    # re-runs on resume. Admitting such rows would let the stale
    # pre-interruption value shadow the fresh re-run write in the live store —
    # silent corruption for a non-deterministic producer. Gating by ``completed``
    # guarantees the snapshot only ever holds outputs of nodes that will not
    # re-run, so a re-running producer's fresh output (read from the live store
    # below) always wins. Only meaningful when resuming with an explicit run_id;
    # a fresh run has nothing to restore.
    restored_variables: dict[tuple[str, str], str] = {}
    if run_id is not None:
        completed_output_scopes = {f"nodes.{storage_key}.output" for storage_key in completed}
        for row in state.list_run_variables(variable_scope_run_id, completed_output_scopes):
            restored_variables[(row["scope"], row["key"])] = row["value"]

    # Nodes this run suppressed because an `agent_router` node routed to a different
    # branch -- the untaken arm and whatever became unreachable with it. A
    # reference to one of these is not an unresolvable error: it names an arm
    # of a branch, and a consumer downstream of a branch join reads exactly
    # that way when it must accept whichever arm actually ran.
    #
    # Deliberately NOT seeded with the `when:`-skipped ids. A `when:` gate is
    # static configuration, evaluated once at startup, so a reference to a node
    # the configuration gated off is a configuration error and stays a
    # fail-fast NodeExecutionError ("has no recorded output") per the TRD's
    # Fail Fast principle. Only a runtime branch decision -- which arm of a
    # split ran, unknowable before the run -- resolves empty. Populated during
    # the dispatch loop; the resolver closes over the set rather than a copy.
    never_ran: set[str] = set()

    def _resolve_node_output(nid: str, _key: str) -> str | None:
        if nid in never_ran:
            return ""
        # Per-key typed outputs (REQ-PIPELINE-032 AC-005) land in the run-scoped
        # variable store under nodes.<storage_key>.output.<key>; prefer them so
        # a downstream ${nodes.<id>.<key>} resolves to the validated value. On
        # resume the pre-loaded restore snapshot answers first (REQ-PLATFORM-013
        # AC-004); it is gated to completed producers' outputs (see the restore
        # block above), so a node that re-runs on resume is absent from it and
        # its fresh live-store write below is never shadowed. Fall back to the
        # live store, then to the node's single implicit output channel (the raw
        # blob or an agent_router branch key) for nodes that declare no typed outputs.
        #
        # REQ-PIPELINE-034 AC-010: "output" is no longer reserved as purely the
        # implicit fallback name -- a node may declare it as an explicit typed
        # key (e.g. `outputs: {output: {type: string}}` or the "stdout"
        # shorthand). A bare "_key != DEFAULT_OUTPUT_CHANNEL" check would skip
        # the per-key store for such a node and silently fall through to the
        # raw blob, so also try the per-key store when the upstream node
        # declares typed outputs at all -- regardless of the declared key's
        # name -- and only fall through to the raw-channel read for a node
        # that declares no typed outputs.
        upstream_key = _upstream_storage_key(nid, node_map)
        upstream_node = node_map.get(nid)
        key_is_typed = bool(_key) and (
            _key != DEFAULT_OUTPUT_CHANNEL
            or (
                upstream_node is not None
                and bool(_resolve_node_output_schema(upstream_node, workspace_root))
            )
        )
        if key_is_typed:
            output_scope = f"nodes.{upstream_key}.output"
            restored = restored_variables.get((output_scope, _key))
            if restored is not None:
                return restored
            stored = state.get_variable(variable_scope_run_id, output_scope, _key)
            if stored is not None:
                return stored
            # A declared output the producer left unwritten (an optional key it
            # did not set) has no value. Falling through to the raw channel
            # below would hand the consumer the producer's whole output text
            # as that key instead -- an agent's prose summary as its `MODE`.
            if (
                _key != DEFAULT_OUTPUT_CHANNEL
                and upstream_node is not None
                and _key in _resolve_node_output_schema(upstream_node, workspace_root)
            ):
                return ""
        # REQ-PIPELINE-086: a `when_false: continue` node that declares no
        # typed `outputs:` (an agent node, which the schema permits no
        # output block for) never dispatches, so it never wrote a raw output
        # blob for `get_node_output` to find below. Its declared-empty-value
        # write in `_store_when_false_continue_outputs` only covers typed
        # keys, so the schema-less implicit channel resolves empty here
        # instead -- exactly what a node that "ran and produced nothing"
        # already resolves to elsewhere in this function.
        if nid in continue_ids:
            return ""
        # A bounded retry records one row per attempt, attempt N at
        # `instance_index = N - 1` (REQ-EXTENSION-026), so the raw output
        # channel must be read at the producer's CURRENT attempt rather than
        # always at 0 -- otherwise a retried node's consumer resolves against
        # a stale first attempt, or against nothing at all. `node_attempt`
        # holds 1 for every node that never retried, which keeps this at
        # index 0 for the fan-out and ordinary cases.
        return state.get_node_output(
            pipeline_id,
            upstream_key,
            run_id=variable_scope_run_id,
            instance_index=_attempt_index(nid),
        )

    def _resolve_node_output_type(nid: str, _key: str) -> str | None:
        """Mirror `_resolve_node_output`'s exact scoping, returning the
        referenced value's recorded variable-store type instead of its value.

        REQ-PIPELINE-035 double-encoding fix: used by `_decode_structured_inputs`
        (via `_rerun_review_producer`'s `value_type_resolver` and this loop's
        own structured-input assembly below) to recover a bare ``${nodes.*}``
        reference's declared type -- e.g. a fan-out's ``list``-typed
        aggregated output -- before it is folded into a script's structured
        input map and JSON-re-encoded. `restored_variables` caches only
        values, not types, so this queries the live store directly for the
        type row; that row is the same one `_resolve_node_output` itself
        would have found (restoring a run never removes its persisted
        variable-store rows), so this stays consistent with the value lookup
        immediately preceding it. Returns ``None`` for the whole-node
        raw-blob fallback (`get_node_output`) -- that channel is always a
        plain string with no type row, so the caller correctly leaves it
        undecoded.
        """
        upstream_key = _upstream_storage_key(nid, node_map)
        if _key and _key != DEFAULT_OUTPUT_CHANNEL:
            output_scope = f"nodes.{upstream_key}.output"
            if state.get_variable(variable_scope_run_id, output_scope, _key) is not None:
                return state.get_variable_type(variable_scope_run_id, output_scope, _key)
        return None

    node_output_resolver: Callable[[str, str], str | None] = _resolve_node_output

    # REQ-PIPELINE-063: one budget accumulator per `run_pipeline` invocation
    # (a nested subpipeline call gets its own, scoping the cap to the
    # sub-run), shared by every node's `_WatchdogInvocationContext` in this
    # run via `run_ctx.watchdog_run_budget` and the top-level construction
    # site below.
    watchdog_run_budget = _WatchdogRunBudget()

    # REQ-PIPELINE-031: shared context for per-branch fan-out region execution.
    run_ctx = _RunContext(
        config=config,
        node_map=node_map,
        workspace_root=workspace_root,
        exec_root=effective_exec_root,
        pipeline_pack=pipeline_pack,
        model_mapping=model_mapping,
        engine_config=engine_config,
        pipeline_id=pipeline_id,
        run_id=run_id,
        variable_scope_run_id=variable_scope_run_id,
        runtime_variables=runtime_variables,
        state=state,
        identity_store=identity_store,
        registry=registry,
        hitl_db_path=hitl_db_path,
        flat_resolver=_resolve_node_output,
        flat_type_resolver=_resolve_node_output_type,
        binding_profile=binding_profile,
        runtime_config=runtime_config,
        watchdog_run_budget=watchdog_run_budget,
        history_stamper=history_stamper,
        continuation_branches=(
            BranchReuse(
                continuation.source_scope,
                continuation_plan.reusable_branches,
                continuation_plan.branch_retry_states,
            )
            if continuation is not None and continuation_plan is not None
            else None
        ),
        inherited_item_key=inherited_item_key,
        called_pipeline=is_subpipeline_run,
        spend_cap_guard=spend_cap_guard,
    )

    # Build consumer index: upstream_id -> list of downstream nodes.
    consumers_by_upstream: dict[str, list[PipelineNode]] = {n.id: [] for n in config.nodes}
    for node in config.nodes:
        for upstream_id, _ in _extract_node_refs(node.input_map):
            if upstream_id in consumers_by_upstream:
                if node not in consumers_by_upstream[upstream_id]:
                    consumers_by_upstream[upstream_id].append(node)
        if node.merge_inputs:
            for mref in node.merge_inputs:
                if mref.is_upstream and mref.upstream_node in consumers_by_upstream:
                    if node not in consumers_by_upstream[mref.upstream_node]:
                        consumers_by_upstream[mref.upstream_node].append(node)

    # Entry nodes are those with no upstream dependencies (and no converge inputs).
    entry_ids: list[str] = [
        n.id for n in topological_order(config) if not _has_input(n) and not n.merge_inputs
    ]

    state.update_status(pipeline_id, "running")

    # REQ-SERVER-016 AC-002: when invoked with an external `run_id` and an
    # `identity_store`, mirror the per-node lifecycle into `node_runs` rows so
    # the server's poll loop can broadcast node_run_state_changed events.
    # The map is keyed by YAML node id; FAN_OUT nodes are deliberately
    # excluded (they are structural and execute no user code).
    node_run_ids: dict[str, str] = {}
    record_node_runs = run_id is not None and identity_store is not None

    # REQ-EXTENSION-026 AC-001: bounded retry per-attempt bookkeeping.
    # `node_attempt` is the 1-indexed attempt number the CURRENT (re-)execution
    # of a node id belongs to; consulted when creating this attempt's
    # `node_runs` row and its `engine_node_executions` instance_index so a
    # retried node's rows never collide with an earlier attempt's. Absent
    # entries default to attempt 1 (a node never retried). The retries a
    # DECIDING node (the one carrying the `retry:` block) already triggered,
    # bounded by `retry.max_attempts`, live only in the stored record.
    node_attempt: dict[str, int] = {}

    # On RESUME, restore the attempt numbers the interrupted run reached.
    # Without this the map starts empty, every node reads as attempt 1, and a
    # downstream `${nodes.<retried>.output}` resolves against instance_index 0
    # -- the FIRST attempt's row -- instead of the attempt that actually
    # produced the run's result. `node_runs.attempt` is the persisted
    # per-attempt record, so the resumed run reads back what it wrote rather
    # than re-deriving it. Rows are keyed by storage key; `node_attempt` is
    # keyed by node id, hence the inversion.
    has_own_run_record = (
        run_id is not None and identity_store is not None and not is_subpipeline_run
    )
    if has_own_run_record:
        node_id_by_storage_key = {_storage_key(n): n.id for n in config.nodes}
        for node_run in identity_store.list_node_runs(run_id):
            resumed_id = node_id_by_storage_key.get(node_run["node_id"])
            if resumed_id is None:
                continue
            recorded_attempt = node_run.get("attempt") or 1
            if recorded_attempt > node_attempt.get(resumed_id, 1):
                node_attempt[resumed_id] = recorded_attempt

    if continuation_plan is not None:
        for restored_id, restored_attempt in continuation_plan.node_attempts.items():
            node_attempt[restored_id] = max(node_attempt.get(restored_id, 1), restored_attempt)
    _start_retry_records(run_ctx, continuation_plan, keep_recorded=has_own_run_record)

    def _attempt_index(nid: str) -> int:
        """Return the `engine_node_executions` instance_index for *nid*'s current attempt.

        A bounded retry records attempt N at `instance_index = N - 1`
        (REQ-EXTENSION-026), so EVERY read of a node's raw output channel
        must ask for that node's attempt rather than a fixed 0 -- otherwise a
        retried producer is read at its first attempt forever. Nodes that
        never retried are absent from `node_attempt` and resolve to 0, which
        is also what a fan-out's qualified instance keys want: those carry
        their INSTANCE in the same column and never appear here.
        """
        return node_attempt.get(nid, 1) - 1

    # REQ-PIPELINE-021 AC-003 / REQ-EXTENSION-034: evaluate every ``when``
    # gate exactly once against the merged config scope -- this run's
    # resolved config values (REQ-PIPELINE-055) shadowing the project's
    # ``.artalized/config.json``. A falsy gate skips its node and, by default
    # (``when_false`` absent or ``"prune"``), prunes every transitive
    # downstream descendant; edges are not re-routed. Pruned nodes are seeded
    # into ``visited`` so the traversal never dispatches their handlers and
    # never activates them as consumers. A ``skipped`` node_run row is
    # recorded up front for every falsy-gated node -- pruned AND continue
    # alike -- (not lazily on traversal) so descendants unreachable from any
    # live producer still surface in the monitor (AC-004). FAN_OUT nodes are
    # excluded here for the same reason they carry no node_runs row on the
    # normal path -- they are structural and run no user code.
    #
    # REQ-PIPELINE-086: a node declaring ``when_false: continue`` is skipped
    # by itself only -- it is NOT seeded into ``visited`` here, so it does not
    # act as a pruning root. Its own consumer-activation happens further
    # below, once ``ready`` exists.
    pruned_ids, continue_ids = _when_gate_skip_sets(config, project_config, runtime_config)
    skipped_ids = pruned_ids | continue_ids
    visited: set[str] = set(pruned_ids)
    # Storage keys already carrying a node_runs row for this run, so neither
    # skip path double-records one on a resume. Consulted by the branch
    # suppression inside the dispatch loop too, hence the up-front binding.
    already_recorded: set[str] = set()
    if record_node_runs:
        already_recorded = {nr["node_id"] for nr in identity_store.list_node_runs(run_id)}
    # Consumer -> producers, built once: the branch-suppression path below walks
    # it to find what an untaken arm takes down with it.
    producers_by_consumer = _producers_by_consumer(config)
    if skipped_ids and record_node_runs:
        for node in topological_order(config):
            if node.id not in skipped_ids or node.type == NodeType.FAN_OUT:
                continue
            skipped_storage_key = _storage_key(node)
            if skipped_storage_key in already_recorded:
                continue
            identity_store.create_skipped_node_run(
                run_id,
                skipped_storage_key,
                short_id=_short_id_for_storage(node),
                variable_scope=variable_scope_run_id,
                item_key=inherited_item_key,
                **history_stamper.attempt_fields(node, effective_exec_root, executes=False),
            )
            already_recorded.add(skipped_storage_key)

    def _suppress_untaken_branches(decided_producer_id: str) -> None:
        """Mark the arms a just-decided ``agent_router`` node did NOT choose as skipped.

        A node wired to an ``agent_router`` node's branch channel runs only when that
        branch is the one chosen (doc/nodes/agent_router.md: "the engine activates only
        the downstream node(s) wired to that branch key"). Activation alone
        cannot enforce that: an arm reading a *second* value from an ordinary
        producer further upstream is also a consumer of that producer, and an
        ordinary producer activates every consumer it has unconditionally -- so
        every arm ran, whichever key fired.

        The decision is the one moment at which every arm is knowable at once,
        which is why the rule is applied here and not when an arm happens to
        reach the head of the dispatch queue. Dequeue-time suppression could
        only ever see arms something else had already enqueued: an arm activated
        solely by its agent_router channel is never enqueued at all (``_activate_consumers``
        appends only channel-matched consumers), so it vanished from the run
        entirely -- no dispatch, no ``skipped`` row, and its subtree stranded
        behind an implicit join waiting on a node that could never arrive.

        A consumer can be wired to branch channels of MULTIPLE independent
        agent_router producers at once. It is untaken as soon as it is untaken with
        respect to ANY ONE of them: for every decided producer it reads, the
        chosen channel must be among the channels it reads from that SAME
        producer, and this must hold for every decided producer it is wired
        to (AND across independent producers). Reading more than one channel
        of the SAME producer is still OR within that one producer's channels.
        A consumer spared only because a *different* producer's channel
        happened to match is not actually reachable -- the channel it reads
        from the producer that was decided against it never fired. A converge
        ``merge`` is exempt: accepting whichever arm fired is its whole
        purpose. The arm takes with it everything transitively left with no live
        producer -- an arm is rarely a single node -- and every suppressed node
        gets a ``skipped`` node_run row, the same contract the ``when:``-skip
        path states (AC-004), so the subtree still surfaces in the monitor.
        """
        untaken: set[str] = set()
        for consumer in consumers_by_upstream.get(decided_producer_id, ()):
            if consumer.type == NodeType.MERGE or consumer.id in visited:
                continue
            channels_by_producer = _group_agent_router_refs_by_producer(
                _extract_node_refs(consumer.input_map), node_map
            )
            decided: dict[str, str] = {}
            for producer_id in channels_by_producer:
                chosen = state.get_node_output(
                    pipeline_id,
                    _storage_key(node_map[producer_id]),
                    run_id=variable_scope_run_id,
                    instance_index=_attempt_index(producer_id),
                )
                if chosen:
                    decided[producer_id] = chosen.strip()
            # A consumer is untaken if it is untaken with respect to ANY of its
            # wired agent_router producers: for every decided producer, the chosen
            # channel must be one of the channels this consumer reads from that
            # SAME producer. A single unmatched decided producer suppresses the
            # consumer even if a different wired producer's channel matched --
            # AND semantics across independent producers, OR only within the
            # channels read from one producer.
            if decided and any(
                producer_id in decided and decided[producer_id] not in channels
                for producer_id, channels in channels_by_producer.items()
            ):
                untaken.add(consumer.id)
        _apply_suppression(untaken)

    def _apply_suppression(newly_suppressed: set[str]) -> None:
        """Fold *newly_suppressed* ids (and whatever they take down with them)
        into `never_ran`/`visited`, recording a `skipped` node_run row for each.

        Shared tail of `_suppress_untaken_branches` (untaken agent_router arms) and
        of `_activate_consumers`, which is handed this function directly as
        its condition-false sink (false deterministic edge conditions,
        REQ-EXTENSION-026) -- both suppression sources resolve
        identically once the set of directly-suppressed ids is known: expand
        to transitively-unreachable descendants, mark `never_ran` (so a
        downstream ``${nodes.X}`` reference resolves to ``""``, never the
        `when:`-gate hard error), and surface every suppressed node in the
        monitor via the same `skipped` row contract `when:`-skip uses
        (AC-004).
        """
        if not newly_suppressed:
            return
        # REQ-PIPELINE-086: `pruned_ids`, not `skipped_ids`, is the "dead"
        # base here -- a `when_false: continue` node is not a producer a
        # consumer can never observe (its consumers ARE activated, just with
        # empty outputs), so folding it into `dead_ids` would wrongly mark a
        # consumer whose only producer is a continue node as unreachable too.
        suppressed_ids = newly_suppressed | _unreachable_after_suppression(
            config,
            producers_by_consumer,
            never_ran | pruned_ids | newly_suppressed,
        )
        visited.update(suppressed_ids)
        never_ran.update(suppressed_ids)
        # A consumer whose edge condition reads a now-suppressed producer is
        # decided here: that producer's value resolves empty, and an edge
        # condition is otherwise only evaluated when its producer completes,
        # which a suppressed producer never does. A false condition suppresses
        # the consumer like any other false edge, even when another live
        # producer would still have activated it.
        condition_false = {
            consumer.id
            for suppressed_id in suppressed_ids
            for consumer in consumers_by_upstream.get(suppressed_id, ())
            if consumer.id not in visited
            and _consumer_suppressed_by_edges(consumer, suppressed_ids)
        }
        if condition_false:
            _apply_suppression(condition_false)
        # A consumer that keeps a live producer is not suppressed with them,
        # but a suppressed producer never completes and so never enqueues it.
        # Without re-enqueuing it here, whether it ran depended on queue order
        # alone: dequeued while this producer was still unvisited, it was
        # dropped and nothing enqueued it again unless another live producer
        # happened to complete later. Re-enqueued, it is dispatched once every
        # producer is visited, exactly like any other node. A merge is left to
        # its own settlement, which already handles a suppressed arm.
        for suppressed_id in suppressed_ids:
            for consumer in consumers_by_upstream.get(suppressed_id, ()):
                if consumer.id not in visited and consumer.type != NodeType.MERGE:
                    ready.append(consumer.id)
        if not record_node_runs:
            return
        for suppressed in topological_order(config):
            if suppressed.id not in suppressed_ids or suppressed.type == NodeType.FAN_OUT:
                continue
            suppressed_key = _storage_key(suppressed)
            if suppressed_key in already_recorded:
                continue
            identity_store.create_skipped_node_run(
                run_id,
                suppressed_key,
                short_id=_short_id_for_storage(suppressed),
                variable_scope=variable_scope_run_id,
                item_key=inherited_item_key,
                **history_stamper.attempt_fields(suppressed, effective_exec_root, executes=False),
            )
            already_recorded.add(suppressed_key)

    ready: deque[str] = deque(entry_ids)

    last_output: str | None = None
    # Run-result bookkeeping: node completions in order, and the producers
    # whose output was actually consumed downstream (a traversed outgoing
    # edge). A traversed node absent from `edge_taken_producers` is a sink.
    completed_outputs: list[tuple[str, str | None]] = []
    edge_taken_producers: set[str] = set()
    # REQ-PIPELINE-131: top-level nodes parked at a batch job. The run goes on with every
    # node that does not depend on them, then waits for the job instead of finishing.
    parked_node_ids: set[str] = set()

    while ready:
        node_id = ready.popleft()
        if node_id in visited:
            continue

        # REQ-SERVER-037 AC-002: block here, BEFORE any node execution,
        # `create_node_run` or pending-patch consumption, so a paused run
        # never mints a new `node_runs` row. Already-running node processes
        # are frozen separately by the server (SIGSTOP); the engine just
        # keeps awaiting them.
        if run_id is not None and identity_store is not None:
            gated_status = _wait_while_run_paused(identity_store, run_id)
            if gated_status == RunStatus.CANCELLED.value:
                raise RunCancelledWhilePaused(run_id)

        node = node_map[node_id]
        # REQ-PIPELINE-029: storage_key is the UUID (when declared) so state
        # survives short-ID renames; short_id is recorded alongside for
        # human-readable surfaces and is ``None`` when node_id IS the key.
        storage_key = _storage_key(node)
        short_id = _short_id_for_storage(node)

        # REQ-EXTENSION-026 AC-001: this node id's current bounded-retry
        # attempt number (1 on a node's first and only execution; the retry
        # section further below bumps `node_attempt[node_id]` before
        # re-queuing a retried region). `attempt_short_id` carries the
        # attempt in human-readable surfaces, mirroring the review-retry
        # precedent (`"<node> (review retry N)"`); `attempt_instance_index`
        # is the 0-indexed discriminator that keeps `engine_node_executions`'
        # `UNIQUE(pipeline_id, run_id, node_id, instance_index)` from
        # colliding across attempts.
        current_attempt = node_attempt.get(node_id, 1)
        attempt_short_id = (
            short_id
            if current_attempt == 1
            else f"{short_id or node_id} (retry attempt {current_attempt})"
        )
        attempt_instance_index = current_attempt - 1

        if node.type == NodeType.MERGE:
            # REQ-PIPELINE-012 / REQ-PIPELINE-017: single-input merge is a sync barrier.
            # Converge-form merge (merge_inputs set) is a pass-through join — fires
            # immediately on the first arriving branch (used after agent_router splits where
            # exactly one branch executes). No synchronization is applied.
            if node.merge_inputs is None:
                # Single-input sync barrier: defer until every upstream fan-out instance
                # has reached a terminal state, then drain in a single pass. Static fan-out
                # uses the declared ``items`` length as the expected count;
                # dynamic fan-out waits until at least one instance row has
                # materialised (it writes them atomically before activating
                # downstream consumers) and then for every spawned branch to
                # reach a terminal state.
                upstream_ids = _upstream_node_ids(node)
                for upstream_id in upstream_ids:
                    upstream_node = node_map.get(upstream_id)
                    if upstream_node and upstream_node.type == NodeType.FAN_OUT:
                        upstream_storage = _storage_key(upstream_node)
                        fan_out_cfg = upstream_node.fan_out_config
                        if fan_out_cfg and fan_out_cfg.dynamic:
                            total = state.count_instances(
                                pipeline_id,
                                upstream_storage,
                                run_id=variable_scope_run_id,
                            )
                            if total == 0:
                                continue
                            terminal = state.count_terminal_instances(
                                pipeline_id,
                                upstream_storage,
                                run_id=variable_scope_run_id,
                            )
                            if terminal < total:
                                continue
                        else:
                            expected = len(fan_out_cfg.items) if fan_out_cfg else 0
                            # Terminal, not complete: a fan-out under partial_success
                            # records a failed branch `failed`, and the merge still
                            # fires; a fail_fast stop leaves `cancelled` and
                            # `not_started` rows, which are terminal too.
                            completed_instances = state.count_terminal_instances(
                                pipeline_id,
                                upstream_storage,
                                run_id=variable_scope_run_id,
                            )
                            if completed_instances < expected:
                                continue

        # An implicit join -- a plain node reading values from more than one
        # producer -- has no `merge` barrier in front of it, and the traversal
        # enqueues a consumer every time any *one* of its producers completes.
        # Running on the first arrival is correct only when the others happen to
        # have finished already, which is why a straight chain never shows this
        # and a node reading from a distant ancestor does: it lands in the queue
        # behind the ancestor rather than behind its nearest producer.
        #
        # Deferring costs nothing. Every producer enqueues its consumers on
        # completion, so the last one to finish enqueues this node again, and by
        # then every upstream is visited.
        #
        # An AGENT_ROUTER producer is waited on like any other. It used to be excluded,
        # on the reasoning that a branch it did not take never completes -- but
        # the agent_router node itself always completes, and it is the arms that do or
        # do not run. Excluding it made a run's survival depend on nothing but
        # node NAME ORDER: an arm reading a second value from an ordinary
        # producer is enqueued by that producer, and if it reached the head of
        # the queue before the agent_router node had decided it dispatched anyway and
        # died resolving ``${nodes.<agent_router>.<key>}`` against a node with no
        # recorded output. Waiting cannot park such a node forever: the decision
        # either activates it (its channel fired) or suppresses it below (its
        # channel did not), and an agent_router node that can never run at all is itself
        # marked dead and so counts as visited here.
        if node.type != NodeType.MERGE:
            unfinished = {
                upstream_id
                for upstream_id in _upstream_node_ids(node)
                if upstream_id in node_map and upstream_id not in visited
            }
            if unfinished:
                continue

        visited.add(node_id)

        if node_id in continue_ids:
            # REQ-PIPELINE-086: reached here through the SAME `ready`-queue
            # readiness gate every other node uses (the "unfinished upstream"
            # check just above), so this fires at the node's real turn in the
            # dispatch order, not before -- unlike an upfront pass over every
            # continue-gated node, which would activate a deep node's consumer
            # before nodes earlier in the chain have even started, corrupting
            # any ordering a script relies on beyond the declared data edges
            # (e.g. two script nodes mutating the same git working tree). Its
            # own `skipped` node_run row is already recorded above (a member
            # of `skipped_ids`); this only writes its empty outputs and
            # activates its consumers exactly as a normal completion would.
            _store_when_false_continue_outputs(
                node, storage_key, workspace_root, state, variable_scope_run_id
            )
            if _activate_consumers(
                node,
                config,
                "",
                consumers_by_upstream[node_id],
                ready,
                visited,
                pruned_ids,
                never_ran,
                node_output_resolver,
                _resolve_node_output_type,
                _apply_suppression,
            ):
                edge_taken_producers.add(node_id)
            continue

        if storage_key in completed:
            stored_output = state.get_node_output(
                pipeline_id,
                storage_key,
                run_id=variable_scope_run_id,
                instance_index=_attempt_index(node_id),
            )
            completed_outputs.append((node_id, stored_output))
            # A reused node is the last node to complete exactly as one that just
            # ran is, so a called pipeline whose final nodes were taken over still
            # returns their output as the calling node's own `output`.
            last_output = "" if node.type == NodeType.FAN_OUT else stored_output
            if node.type == NodeType.FAN_OUT:
                # A reused fan-out region (REQ-PIPELINE-134): its interior ran
                # per branch in the source run and is taken over whole, so only
                # the closing merge is queued, as after a region that just ran.
                reused_region = config.fan_out_regions.get(node_id)
                if reused_region is not None:
                    visited.update(reused_region.interior_ids)
                    if reused_region.merge_id is not None:
                        if reused_region.merge_id not in visited:
                            ready.append(reused_region.merge_id)
                        edge_taken_producers.add(node_id)
                        continue
            if node.type == NodeType.AGENT_ROUTER:
                _suppress_untaken_branches(node_id)
            if _activate_consumers(
                node,
                config,
                stored_output,
                consumers_by_upstream[node_id],
                ready,
                visited,
                pruned_ids,
                never_ran,
                node_output_resolver,
                _resolve_node_output_type,
                _apply_suppression,
            ):
                edge_taken_producers.add(node_id)
            continue

        state.update_status(pipeline_id, "running", current_node=node_id)

        if node.type == NodeType.FAN_OUT:
            # REQ-PIPELINE-031: execute the fan-out region once per branch in an
            # isolated per-branch subscope, then write the declared aggregated
            # outputs. The fan-out itself records its structural instance rows
            # (for the merge synchronisation gate) but runs no user code; its
            # interior nodes execute inside _execute_fan_out_region. An empty
            # region reduces to the legacy structural fan-out (records N instance
            # rows and activates the downstream merge or consumers).
            assert node.fan_out_config is not None
            region = config.fan_out_regions.get(node_id)
            try:
                _execute_fan_out_region(run_ctx, node, ())
            except BatchParked:
                # The region flushed its job; its merge and consumers wait for the answer.
                visited.discard(node_id)
                parked_node_ids.add(node_id)
                continue
            last_output = ""
            completed_outputs.append((node_id, ""))
            if region is not None:
                # Interior nodes ran per-branch; never run them flat in the loop.
                visited.update(region.interior_ids)
                if region.merge_id is not None:
                    if region.merge_id not in visited:
                        ready.append(region.merge_id)
                    edge_taken_producers.add(node_id)
                    continue
            # Fire-and-forget (no closing merge): activate any direct consumers
            # (interior nodes are already visited and skipped).
            if _activate_consumers(
                node,
                config,
                "",
                consumers_by_upstream[node_id],
                ready,
                visited,
                pruned_ids,
                never_ran,
                node_output_resolver,
                _resolve_node_output_type,
                _apply_suppression,
            ):
                edge_taken_producers.add(node_id)
            continue

        if node.type == NodeType.MERGE:
            state.record_node_start(
                pipeline_id,
                storage_key,
                instance_index=attempt_instance_index,
                short_id=attempt_short_id,
                run_id=variable_scope_run_id,
            )
            if record_node_runs:
                nr = identity_store.create_node_run(
                    run_id,
                    storage_key,
                    short_id=attempt_short_id,
                    variable_scope=variable_scope_run_id,
                    item_key=inherited_item_key,
                    **history_stamper.attempt_fields(node, effective_exec_root),
                    attempt=current_attempt,
                )
                node_run_ids[node_id] = nr["id"]
                history_stamper.begin_workspace_change(
                    identity_store, nr["id"], effective_exec_root
                )
            merge_source: str | None = None
            if node.merge_inputs:
                # Converge-form merge: pass through the output
                # of whichever branch arrived first. Exactly one branch fires in an
                # agent_router split, so the first completed converge input is the result.
                # REQ-PIPELINE-029: merge_inputs reference upstream nodes by short ID;
                # _upstream_storage_key translates to the persisted storage key.
                merge_output = ""
                for mref in node.merge_inputs:
                    if mref.is_upstream and mref.upstream_node:
                        stored = state.get_node_output(
                            pipeline_id,
                            _upstream_storage_key(mref.upstream_node, node_map),
                            run_id=variable_scope_run_id,
                            instance_index=_attempt_index(mref.upstream_node),
                        )
                        if stored is not None:
                            merge_output = stored
                            merge_source = mref.upstream_node
                            break
                output = merge_output
            else:
                # Single-input sync barrier: all fan-out instances are complete.
                # Merge produces no aggregated output (synchronization-only).
                output = ""
            session_id = None
            state.record_node_complete(
                pipeline_id,
                storage_key,
                output=output,
                session_id=None,
                instance_index=attempt_instance_index,
                run_id=variable_scope_run_id,
            )
            if record_node_runs and node_id in node_run_ids:
                # REQ-UI-058 arch-002: a converge-form merge passes through the
                # resolving branch's output; persist it on the node_run row
                # (tagged `kind: merge`, plus the source node) so the monitor can
                # surface which branch's output was carried forward. A pure
                # sync-barrier merge produces no output, so its row stays
                # output-empty and the monitor shows the synchronisation-only
                # completion state — the presence of output is the discriminator.
                merge_row_output: str | None = None
                merge_output_detail: str | None = None
                if node.merge_inputs and output:
                    detail: dict[str, object] = {"kind": "merge"}
                    if merge_source:
                        detail["source_label"] = merge_source
                    merge_row_output = output
                    merge_output_detail = json.dumps(detail)
                identity_store.transition_node_run(
                    node_run_ids[node_id],
                    NodeRunStatus.COMPLETED,
                    output=merge_row_output,
                    output_detail=merge_output_detail,
                )
            last_output = output
            completed_outputs.append((node_id, output))
            if _activate_consumers(
                node,
                config,
                output,
                consumers_by_upstream[node_id],
                ready,
                visited,
                pruned_ids,
                never_ran,
                node_output_resolver,
                _resolve_node_output_type,
                _apply_suppression,
            ):
                edge_taken_producers.add(node_id)
            continue

        if node.type == NodeType.REVIEW:
            # REQ-PIPELINE-051 AC-003/AC-004/AC-005: a review node pauses for
            # a human approve/reject decision on its producer's output and/or
            # declared out-of-band side-effects, reusing the existing
            # hitl_items lifecycle exactly like any other HITL pause in this
            # codebase (dialog-channel pauses, `_run_dialog_pause_cycle`).
            # On reject, the producer is re-invoked directly (mirroring the
            # Agent Watchdog recovery precedent, `_attempt_agent_watchdog_
            # recovery`) with the human's feedback injected — the DAG itself
            # stays acyclic; only this bounded, direct re-invocation loops.
            # This whole node blocks `run_pipeline`'s single-threaded
            # traversal exactly as an existing `interactive: true` node's
            # dialog pause already does; "the rest of the pipeline stays
            # unblocked" (AC-003) is satisfied at the process boundary each
            # `run_pipeline()` invocation already is (a concurrent run of
            # this or another pipeline is a separate OS process), the same
            # concurrency guarantee interactive nodes rely on today.
            producer_id = next(iter(_upstream_node_ids(node)))
            producer_node = node_map[producer_id]
            producer_storage_key = _storage_key(producer_node)

            state.record_node_start(
                pipeline_id,
                storage_key,
                instance_index=attempt_instance_index,
                short_id=attempt_short_id,
                run_id=variable_scope_run_id,
            )
            if record_node_runs:
                nr = identity_store.create_node_run(
                    run_id,
                    storage_key,
                    short_id=short_id,
                    variable_scope=variable_scope_run_id,
                    item_key=inherited_item_key,
                    **history_stamper.attempt_fields(node, effective_exec_root),
                )
                node_run_ids[node_id] = nr["id"]
                history_stamper.begin_workspace_change(
                    identity_store, nr["id"], effective_exec_root
                )

            effective_hitl_db_path = (
                hitl_db_path if hitl_db_path is not None else DEFAULT_HITL_DB_PATH
            )
            review_node_run_id = node_run_ids.get(node_id, storage_key)

            if stub_run_active() or (node.non_interactive is not None and run_is_non_interactive()):
                # REQ-PIPELINE-126 AC-003: a review gate in a non-interactive
                # run has no human to decide, so it takes the outcome it
                # declares (`ends_run`) after passing its producer's output
                # through, exactly as the stubbed auto-approval below does.
                #
                # REQ-PIPELINE-071: a review gate is a HITL pause exactly like
                # an interactive node's dialog wait -- `wait_for_review_decision`
                # below blocks on a live human response a stubbed run has
                # none of, and would hang indefinitely rather than fail
                # loudly. Auto-approves with the producer's already-stubbed
                # output as the pass-through: REVIEW is not itself a routing
                # node (on real approval its one output channel is simply the
                # producer's output verbatim), so there is no second branch
                # for a stubbed run to enumerate here.
                final_output = (
                    state.get_node_output(
                        pipeline_id,
                        producer_storage_key,
                        run_id=variable_scope_run_id,
                        instance_index=_attempt_index(producer_id),
                    )
                    or ""
                )
                state.record_node_complete(
                    pipeline_id,
                    storage_key,
                    output=final_output,
                    session_id=None,
                    instance_index=attempt_instance_index,
                    run_id=variable_scope_run_id,
                )
                if record_node_runs and node_id in node_run_ids:
                    identity_store.transition_node_run(
                        node_run_ids[node_id],
                        NodeRunStatus.COMPLETED,
                        output=final_output,
                    )
                last_output = final_output
                completed_outputs.append((node_id, final_output))
                _declare_node_run_ending(
                    node, runtime_variables, node_output_resolver, runtime_config
                )
                if declared_run_ending() is not None:
                    break
                if _activate_consumers(
                    node,
                    config,
                    final_output,
                    consumers_by_upstream[node_id],
                    ready,
                    visited,
                    pruned_ids,
                    never_ran,
                    node_output_resolver,
                    _resolve_node_output_type,
                    _apply_suppression,
                ):
                    edge_taken_producers.add(node_id)
                continue

            final_output = ""
            review_output_detail: str | None = None
            attempt = 0
            producer_output_schema = _resolve_node_output_schema(producer_node, workspace_root)
            while True:
                producer_output = state.get_node_output(
                    pipeline_id,
                    producer_storage_key,
                    run_id=variable_scope_run_id,
                    instance_index=_attempt_index(producer_id),
                )
                item_id = create_review_hitl_item(
                    effective_hitl_db_path,
                    pipeline_id,
                    run_id or pipeline_id,
                    review_node_run_id,
                    short_id or node_id,
                    producer_id,
                    producer_output,
                    list(producer_node.output_contract.out_of_band_paths),
                    workspace_root=workspace_root,
                    output_schema=output_schema_to_raw(producer_output_schema) or None,
                    in_band=producer_node.output_contract.in_band,
                    decision_form=(
                        decision_form_to_raw(producer_node.output_contract.decision_form)
                        if producer_node.output_contract.decision_form is not None
                        else None
                    ),
                )
                if record_node_runs and node_id in node_run_ids:
                    identity_store.transition_node_run(
                        node_run_ids[node_id],
                        NodeRunStatus.HITL_NEEDED,
                    )

                review_outcome = wait_for_review_outcome(effective_hitl_db_path, item_id)
                decision = review_outcome.decision
                feedback = review_outcome.feedback

                if record_node_runs and node_id in node_run_ids:
                    # The server's `hitl.review.decide` handler makes the same move just after it
                    # stores the decision, before or after this loop reads it. Without a server
                    # nothing else advances the row.
                    identity_store.resume_answered_node_run(node_run_ids[node_id])

                if decision == "approved":
                    if review_outcome.edited:
                        # REQ-SERVER-041: the reviewer's own edit replaces the
                        # producer's output and passes downstream at once; the
                        # producer is not run again.
                        final_output = _apply_review_edit(
                            review_outcome.edited_output,
                            producer_output_schema,
                            state,
                            variable_scope_run_id,
                            producer_storage_key,
                        )
                        review_output_detail = json.dumps(
                            {
                                "kind": "review_edited_approval",
                                "original_output": producer_output,
                                "edited_output": review_outcome.edited_output,
                                "deciding_identity": review_outcome.deciding_identity,
                            }
                        )
                    else:
                        final_output = producer_output or ""
                    break

                # Rejected: re-run the producer with the human's feedback
                # injected, persist its fresh output, then loop back to open
                # a new review turn on the revised result (AC-004).
                attempt += 1
                # The producer's original node_run row already reached the
                # terminal `completed` state on its first execution, and the
                # D5 state machine has no outgoing transition from `completed`
                # (it is deliberately terminal) — so a retry cannot reuse that
                # row. Each reject attempt instead gets its own node_run row,
                # qualified by attempt number, giving a full per-attempt audit
                # trail rather than silently overwriting the original.
                retry_node_run_id: str | None = None
                if record_node_runs:
                    retry_run = identity_store.create_node_run(
                        run_id,
                        f"{producer_storage_key}__review_retry_{attempt}",
                        short_id=f"{producer_node.id} (review retry {attempt})",
                        variable_scope=variable_scope_run_id,
                        item_key=inherited_item_key,
                        **history_stamper.attempt_fields(producer_node, effective_exec_root),
                    )
                    retry_node_run_id = retry_run["id"]
                    history_stamper.begin_workspace_change(
                        identity_store, retry_node_run_id, effective_exec_root
                    )

                rerun_output, rerun_session_id = _rerun_review_producer(
                    producer_node,
                    config,
                    workspace_root,
                    model_mapping,
                    pipeline_id,
                    run_id,
                    retry_node_run_id,
                    registry,
                    hitl_db_path,
                    effective_exec_root,
                    variable_scope_run_id,
                    runtime_variables,
                    node_output_resolver,
                    _resolve_node_output_type,
                    runtime_config,
                    feedback or "",
                    state,
                    engine_config,
                    identity_store=identity_store,
                )
                state.record_node_complete(
                    pipeline_id,
                    producer_storage_key,
                    output=rerun_output,
                    session_id=rerun_session_id,
                    instance_index=_attempt_index(producer_id),
                    run_id=variable_scope_run_id,
                )
                if retry_node_run_id is not None:
                    identity_store.transition_node_run(
                        retry_node_run_id,
                        NodeRunStatus.COMPLETED,
                        output=rerun_output,
                        output_detail=json.dumps(
                            {
                                "kind": "review_reject_rerun",
                                "attempt": attempt,
                                "feedback": feedback or "",
                            }
                        ),
                    )

            state.record_node_complete(
                pipeline_id,
                storage_key,
                output=final_output,
                session_id=None,
                instance_index=attempt_instance_index,
                run_id=variable_scope_run_id,
            )
            if record_node_runs and node_id in node_run_ids:
                identity_store.transition_node_run(
                    node_run_ids[node_id],
                    NodeRunStatus.COMPLETED,
                    output=final_output,
                    output_detail=review_output_detail,
                )
            last_output = final_output
            completed_outputs.append((node_id, final_output))
            if _activate_consumers(
                node,
                config,
                final_output,
                consumers_by_upstream[node_id],
                ready,
                visited,
                pruned_ids,
                never_ran,
                node_output_resolver,
                _resolve_node_output_type,
                _apply_suppression,
            ):
                edge_taken_producers.add(node_id)
            continue

        if node.type == NodeType.START:
            # Start nodes mark the pipeline's entry point. They carry no
            # executor — activate_start_node has already allocated the run
            # row and the runner.execute_node dispatch has no branch for
            # START. Record the node as complete so it surfaces in node_runs
            # for the monitor UI, then activate downstream consumers.
            state.record_node_start(
                pipeline_id,
                storage_key,
                instance_index=attempt_instance_index,
                short_id=attempt_short_id,
                run_id=variable_scope_run_id,
            )
            if record_node_runs:
                nr = identity_store.create_node_run(
                    run_id,
                    storage_key,
                    short_id=short_id,
                    variable_scope=variable_scope_run_id,
                    item_key=inherited_item_key,
                    **history_stamper.attempt_fields(node, effective_exec_root),
                )
                node_run_ids[node_id] = nr["id"]
                history_stamper.begin_workspace_change(
                    identity_store, nr["id"], effective_exec_root
                )
            state.record_node_complete(
                pipeline_id,
                storage_key,
                output="",
                session_id=None,
                instance_index=attempt_instance_index,
                run_id=variable_scope_run_id,
            )
            if record_node_runs and node_id in node_run_ids:
                identity_store.transition_node_run(node_run_ids[node_id], NodeRunStatus.COMPLETED)
            output = ""
            last_output = output
            completed_outputs.append((node_id, output))
            if _activate_consumers(
                node,
                config,
                output,
                consumers_by_upstream[node_id],
                ready,
                visited,
                pruned_ids,
                never_ran,
                node_output_resolver,
                _resolve_node_output_type,
                _apply_suppression,
            ):
                edge_taken_producers.add(node_id)
            continue

        state.record_node_start(
            pipeline_id,
            storage_key,
            instance_index=attempt_instance_index,
            short_id=attempt_short_id,
            run_id=variable_scope_run_id,
        )
        if record_node_runs:
            nr = (
                _adopt_waiting_batch_node_run(identity_store, run_id, storage_key)
                if node.batch
                else None
            ) or identity_store.create_node_run(
                run_id,
                storage_key,
                short_id=attempt_short_id,
                variable_scope=variable_scope_run_id,
                item_key=inherited_item_key,
                **history_stamper.attempt_fields(node, effective_exec_root),
                attempt=current_attempt,
            )
            node_run_ids[node_id] = nr["id"]
            history_stamper.begin_workspace_change(identity_store, nr["id"], effective_exec_root)
            # A called pipeline's node inside a cancelled fan-out branch starts no work
            # (REQ-PIPELINE-138); outside a parallel branch this is a no-op.
            _end_cancelled_branch_node(
                state,
                pipeline_id,
                storage_key,
                variable_scope_run_id,
                attempt_instance_index,
                identity_store=identity_store,
                node_run_id=nr["id"],
            )

        # Resolve input_map before invocation (REQ-PIPELINE-028 AC-002).
        resolved_inputs: dict[str, str] = {}
        if node.input_map:
            resolved_inputs = resolve_input_map(
                node.input_map,
                runtime_variables,
                node_output_resolver,
                runtime_config=runtime_config,
            )
            # Write resolved values to the variable store (AC-005). Keyed by
            # storage_key (not node_id, the short id) so the MCP's
            # ARTALIZED_NODE_ID-scoped read_input (REQ-PIPELINE-033 AC-003)
            # finds them.
            try:
                state.set_variables(
                    variable_scope_run_id,
                    f"nodes.{storage_key}.input",
                    [(param, value, "string") for param, value in resolved_inputs.items()],
                )
            except VariableSizeError as exc:
                # bug-014: an oversize resolved input (AC-010's 1MB cap) must
                # not propagate uncaught out of run_pipeline -- route it
                # through the same terminal-failure sequence used everywhere
                # else, using the structured envelope for failure_reason
                # exactly as OutputValidationError does. No node output has
                # been captured yet at this point in the dispatch loop.
                error_detail = json.dumps(exc.envelope())
                _fail_node_terminal(
                    state,
                    identity_store,
                    pipeline_id,
                    storage_key,
                    node_id,
                    record_node_runs,
                    node_run_ids,
                    error_detail,
                    variable_scope_run_id,
                    node_type=node.type.value,
                    node=node,
                    repository_access=node_repository_access(config, node),
                    workspace_root=workspace_root,
                    db_path=hitl_db_path,
                    instance_index=attempt_instance_index,
                )
                raise

        # REQ-PIPELINE-065 AC-001/AC-002/AC-006: an agent node opted into
        # interpolation gets its resolved inputs embedded in the prompt
        # instead of the read_input round trip. Checked eagerly -- before the
        # subprocess spawns -- so an oversized interpolated value is a
        # reported, detected failure (AC-006) rather than a silently
        # truncated prompt. Every other node returns None here unchanged.
        try:
            interpolated_inputs = resolve_interpolated_inputs(node, resolved_inputs)
        except InterpolatedInputTooLargeError as exc:
            error_detail = json.dumps(exc.envelope())
            _fail_node_terminal(
                state,
                identity_store,
                pipeline_id,
                storage_key,
                node_id,
                record_node_runs,
                node_run_ids,
                error_detail,
                variable_scope_run_id,
                node_type=node.type.value,
                node=node,
                repository_access=node_repository_access(config, node),
                workspace_root=workspace_root,
                db_path=hitl_db_path,
                instance_index=attempt_instance_index,
            )
            raise

        # Resolve the instruction texts: config regions and sites (REQ-PIPELINE-143), then
        # the other ${...} scopes of additional_context (AC-007) and the inline prompt
        # (REQ-PIPELINE-036 AC-003), in one pass per text.
        try:
            instruction_texts = _resolve_instruction_texts(
                node,
                config,
                workspace_root,
                identity_store,
                node_run_ids.get(node_id) if record_node_runs else None,
                expand_prompt=lambda text: resolve_expression(
                    text, runtime_variables, node_output_resolver, runtime_config=runtime_config
                ),
                expand_context=lambda text: resolve_expression(
                    text, runtime_variables, node_output_resolver, runtime_config=runtime_config
                ),
            )
        except PromptRegionError as exc:
            _fail_node_terminal(
                state,
                identity_store,
                pipeline_id,
                storage_key,
                node_id,
                record_node_runs,
                node_run_ids,
                f"node '{node.id}': {exc}",
                variable_scope_run_id,
                node_type=node.type.value,
                node=node,
                repository_access=node_repository_access(config, node),
                workspace_root=workspace_root,
                db_path=hitl_db_path,
                instance_index=attempt_instance_index,
            )
            raise NodeExecutionError(f"node '{node.id}': {exc}") from exc
        resolved_additional_context = instruction_texts.additional_context
        resolved_prompt = instruction_texts.prompt

        # Declarative headline: emitted once, when the node starts, on the
        # node's output chunk channel (stream 'headline').
        if node.headline and record_node_runs and node_id in node_run_ids:
            _emit_declarative_headline(
                node.headline,
                runtime_variables,
                node_output_resolver,
                identity_store,
                run_id,
                node_run_ids[node_id],
                registry,
                runtime_config=runtime_config,
            )

        # REQ-PIPELINE-057 bug-001: a routing script node returns its matched
        # channel key as `output`, so collect the real stdout/stderr here to
        # persist it (and the routed channel) in the node_run output_detail.
        # Bound BEFORE the node-type dispatch: only the generic executor branch
        # populates it, but the shared completion block below reads it for every
        # node type. Binding it inside that one branch made a `pipeline` or
        # `watch` node raise UnboundLocalError on the server-driven path
        # (`record_node_runs` true) the moment it completed (bug-002).
        script_output_sink: dict[str, str] = {}

        # REQ-PIPELINE-126 AC-005: the directory this node starts in. An agent
        # starts there; a `pipeline` node hands it to its callee as the callee's
        # execution root, so the callee's agents work in the same checkout.
        try:
            node_exec_root = _resolve_node_working_directory(
                node,
                effective_exec_root,
                workspace_root,
                runtime_variables,
                node_output_resolver,
                runtime_config,
            )
        except NodeExecutionError as exc:
            _fail_node_terminal(
                state,
                identity_store,
                pipeline_id,
                storage_key,
                node_id,
                record_node_runs,
                node_run_ids,
                str(exc),
                variable_scope_run_id,
                node_type=node.type.value,
                node=node,
                repository_access=node_repository_access(config, node),
                workspace_root=workspace_root,
                db_path=hitl_db_path,
                instance_index=attempt_instance_index,
            )
            raise

        # REQ-PIPELINE-060: shared per-node Agent Watchdog invocation context,
        # built once so both the nested-pipeline exception branch and the
        # AC-008 validation-exhaustion branch below can attempt one recovery
        # cycle without re-deriving these values. `node_recovered_by_watchdog`
        # is read by the shared completion block further down so the
        # "recovered-with-synthetic-output" marker is stamped regardless of
        # which branch recovered the node (AC-004).
        # `node_watchdog_confidence` (bug-001) carries the confidence score
        # alongside it, so the persisted output_detail records the actual
        # value the watchdog signaled, not only the boolean marker.
        watchdog_ctx = _WatchdogInvocationContext(
            config=config,
            workspace_root=workspace_root,
            model_mapping=model_mapping,
            pipeline_id=pipeline_id,
            run_id=run_id,
            registry=registry,
            db_path=hitl_db_path,
            exec_root=node_exec_root,
            variable_scope=variable_scope_run_id,
            run_budget=watchdog_run_budget,
            engine_default_cache_ttl=engine_config.default_cache_ttl,
            state=state,
            identity_store=identity_store,
            binding_profile=binding_profile,
            pipeline_pack=pipeline_pack,
            node_inputs=resolved_inputs,
        )
        node_recovered_by_watchdog = False
        node_watchdog_confidence: float | None = None
        node_patched_copy: dict[str, object] | None = None
        node_repair_finding: dict[str, object] | None = None
        captured_endings: list[RunEndConfig] = []

        if node.type == NodeType.PIPELINE:
            try:
                output = _execute_nested_pipeline(
                    node,
                    workspace_root,
                    state,
                    pipeline_id,
                    run_id,
                    runtime_variables,
                    node_output_resolver,
                    identity_store,
                    exec_root=node_exec_root,
                    parent_storage_key=storage_key,
                    variable_scope_run_id=variable_scope_run_id,
                    item_key=inherited_item_key,
                    hitl_db_path=hitl_db_path,
                    registry=registry,
                    runtime_config=runtime_config,
                    config_origins={
                        key: value.origin for key, value in config.resolved_config.items()
                    },
                    binding_profile=binding_profile,
                    attempt=current_attempt,
                    node_map=node_map,
                    spend_cap_guard=spend_cap_guard,
                    captured_ending_sink=captured_endings,
                    continuation=continuation if continuation_plan is not None else None,
                    recorded_results_are_stale=(
                        continuation_plan is not None
                        and continuation_plan.callee_results_are_stale(
                            storage_key, node_id, current_attempt
                        )
                    ),
                    entry_plan=entry_plan,
                )
                session_id: str | None = None
            except Exception as exc:
                # Catch every Exception (not just NodeExecutionError) so the
                # node_runs row reaches a terminal status even when the
                # executor raises an unexpected type (e.g. FileNotFoundError
                # when the AI tool binary is missing). Without this the row
                # strands in `running` and the monitor never resolves.
                # Routed through the shared terminal-failure helper (arch-009)
                # so nested-pipeline failures record incidents like every
                # other terminal path.
                #
                # REQ-PIPELINE-030 AC-005: a subpipeline failure records the
                # structured envelope naming the inner failing node, so the
                # parent run's monitor attributes the cause without expanding
                # the subpipeline.
                failure_reason = (
                    json.dumps(exc.envelope())
                    if isinstance(exc, SubpipelineExecutionError)
                    else str(exc)
                )
                outcome = _fail_node_terminal(
                    state,
                    identity_store,
                    pipeline_id,
                    storage_key,
                    node_id,
                    record_node_runs,
                    node_run_ids,
                    failure_reason,
                    variable_scope_run_id,
                    node_type=node.type.value,
                    watchdog_ctx=watchdog_ctx,
                    node=node,
                    repository_access=node_repository_access(config, node),
                    workspace_root=workspace_root,
                    db_path=hitl_db_path,
                    instance_index=attempt_instance_index,
                    subpipeline_failure=(
                        exc if isinstance(exc, SubpipelineExecutionError) else None
                    ),
                )
                if not outcome.recovered:
                    raise
                output = outcome.output
                session_id = outcome.session_id
                node_recovered_by_watchdog = True
                node_watchdog_confidence = outcome.confidence
        elif node.type == NodeType.WATCH and not _has_input(node):
            # Entry-point watch nodes are handled externally by the server
            # watchdog; they should not reach the execution loop. This
            # branch handles only mid-pipeline activatable watch nodes.
            if identity_store is None:
                raise RuntimeError(
                    f"node '{node_id}': activatable watch node requires an identity_store "
                    f"but run_pipeline was called without one"
                )
            cfg_w = node.watch_config
            identity_store.get_or_create_branch(
                pipeline_id,
                cfg_w.run_lane,
                cfg_w.max_concurrent_runs,
                OnCapReached(cfg_w.on_cap_reached),
            )
            output = f"watch:{cfg_w.run_lane}:activated"
            session_id = None
        elif node.type == NodeType.WATCH and _has_input(node):
            if identity_store is None:
                raise RuntimeError(
                    f"node '{node_id}': activatable watch node requires an identity_store "
                    f"but run_pipeline was called without one"
                )
            cfg_w = node.watch_config
            identity_store.get_or_create_branch(
                pipeline_id,
                cfg_w.run_lane,
                cfg_w.max_concurrent_runs,
                OnCapReached(cfg_w.on_cap_reached),
            )
            output = f"watch:{cfg_w.run_lane}:activated"
            session_id = None
        else:
            predecessor_session_id: str | None = None
            base_node_id: str | None = None
            if node.context == ContextMode.FORK or (
                node.context == ContextMode.SHARED and _has_input(node)
            ):
                # REQ-PIPELINE-079 AC-001/AC-002: a callee-side
                # `base_session: inputs.<name>` reference names a pipeline
                # input handed down across the nested-run boundary, seeded
                # into `runtime_variables` above (or absent, for a run
                # invoked without one) — not a node in this pipeline, so it
                # is resolved as a plain variable read rather than through
                # `_select_base_node_id`/`get_node_session_id`.
                session_input_name = _base_session_input_name(node.base_session)
                if session_input_name is not None:
                    predecessor_session_id = runtime_variables.get(session_input_name)
                else:
                    # Resume the declared base_session when it names a node;
                    # otherwise the first session-bearing upstream in
                    # declaration order -- see _select_base_node_id.
                    # REQ-PIPELINE-029: _upstream_node_ids returns short IDs;
                    # _upstream_storage_key translates to the persisted key.
                    base_node_id = _select_base_node_id(node, node_map)
                    if base_node_id:
                        predecessor_session_id = state.get_node_session_id(
                            pipeline_id,
                            _upstream_storage_key(base_node_id, node_map),
                            run_id=variable_scope_run_id,
                        )
                try:
                    _require_fork_base_session(
                        node, base_node_id, predecessor_session_id, config.ai_tool
                    )
                except NodeExecutionError as exc:
                    _fail_node_terminal(
                        state,
                        identity_store,
                        pipeline_id,
                        storage_key,
                        node_id,
                        record_node_runs,
                        node_run_ids,
                        str(exc),
                        variable_scope_run_id,
                        node_type=node.type.value,
                        node=node,
                        repository_access=node_repository_access(config, node),
                        workspace_root=workspace_root,
                        db_path=hitl_db_path,
                        instance_index=attempt_instance_index,
                    )
                    raise

            # A lapse is only a penalty when a session is actually resumed. A
            # real AI tool whose predecessor recorded no session starts fresh
            # (nothing to re-write), so it is never flagged; a stand-in tool
            # (mock/scripted/noop) records no session by design yet simulates
            # the resume, so it is checked on the predecessor's timing alone.
            if base_node_id and (predecessor_session_id or not records_sessions(config.ai_tool)):
                _flag_cache_lapse(
                    state,
                    node,
                    config,
                    pipeline_id,
                    node_id,
                    base_node_id,
                    _upstream_storage_key(base_node_id, node_map),
                    variable_scope_run_id,
                    node_run_ids.get(node_id) if record_node_runs else None,
                    engine_config.default_cache_ttl,
                )

            branch_keys = (
                branch_keys_for_agent_router_node(config, node.id)
                if node.type == NodeType.AGENT_ROUTER
                else None
            )

            # Apply resolved fields to the node for this execution. Use
            # ``replace`` to preserve immutability — the original node is
            # unchanged so subsequent iterations of a fan-out branch see
            # the unresolved template string.
            exec_node = node
            if resolved_additional_context != node.additional_context:
                exec_node = replace(exec_node, additional_context=resolved_additional_context)
            if resolved_prompt != node.prompt:
                exec_node = replace(exec_node, prompt=resolved_prompt)
            exec_node = _resolving_publish_branch(
                exec_node,
                runtime_variables,
                node_output_resolver,
                runtime_config=runtime_config,
            )

            exec_node = _switched_model_node(
                node, exec_node, node_output_resolver, _resolve_node_output_type
            )

            # REQ-PLATFORM-030 AC-005: apply a queued Autonomous Pipeline
            # Monitor patch, if any, immediately before dispatch — the last
            # possible moment before this node's execute/validate cycle
            # starts. No-op for every run the monitor has not touched.
            exec_node = _apply_pending_monitor_patch(identity_store, run_id, storage_key, exec_node)

            # Resolve upstream output for noop echo and HITL-adjacent paths.
            # Uses the first input_map entry by YAML insertion order; deterministic
            # for single-upstream nodes, undefined for multi-upstream nodes.
            # REQ-PIPELINE-029: _extract_node_refs returns short IDs from the
            # YAML expression; _upstream_storage_key translates to the persisted key.
            upstream_input: str | None = None
            for upstream_id, upstream_key in _extract_node_refs(node.input_map):
                # REQ-PIPELINE-034 AC-010: route through the same resolver
                # ${nodes.<id>.<key>} references use, not the raw completed-node
                # text directly -- an upstream that declares typed outputs (via
                # $ARTALIZED_OUTPUT_FILE or the "stdout" shorthand) has its raw
                # node_run output as the captured JSON payload, not the bare
                # value; a single-upstream stdin passthrough must see the same
                # validated, unwrapped value a downstream ${...} reference does.
                upstream_input = node_output_resolver(upstream_id, upstream_key)
                break

            # A node whose input_map carries structured params beyond a single
            # upstream passthrough — e.g. `${pipeline.<input_id>}` values from
            # the external `inputs:` block (REQ-PIPELINE-035) — receives its
            # FULL resolved input_map as a JSON object on stdin, so a script
            # reading structured fields (e.g. git-optimize's check-preconditions
            # reading source_branch/target_branch/mode) actually sees them.
            # Without this the resolved `${pipeline.*}` values land only in the
            # variable store and never reach the script, which then falls back
            # to wrong defaults (bug-006). The legacy single-upstream contract
            # (one bare `${nodes.<id>.output}` ref) keeps the raw-string stdin
            # so plain pass-through scripts are unchanged.
            if node.type == NodeType.SCRIPT and (_has_structured_params(node.input_map)):
                upstream_input = json.dumps(
                    _decode_structured_inputs(
                        node.input_map, resolved_inputs, _resolve_node_output_type
                    )
                )

            watchdog_ctx = replace(watchdog_ctx, node_stdin=upstream_input)
            gate_outcome = node.non_interactive if run_is_non_interactive() else None
            if gate_outcome is not None:
                # REQ-PIPELINE-126 AC-003: the run has no human, so this gate
                # takes the outcome it declares -- no prompt, no node execution.
                execution = _take_non_interactive_outcome(
                    node, gate_outcome, storage_key, state, variable_scope_run_id
                )
            else:
                try:
                    with record_links_left_by_node(workspace_root, identity_store, run_id, node_id):
                        execution = _execute_node_with_output_retry(
                            node=node,
                            exec_node=exec_node,
                            storage_key=storage_key,
                            node_id=node_id,
                            config=config,
                            workspace_root=workspace_root,
                            model_mapping=model_mapping,
                            pipeline_id=pipeline_id,
                            predecessor_session_id=predecessor_session_id,
                            branch_keys=branch_keys,
                            run_id=run_id,
                            variable_scope_run_id=variable_scope_run_id,
                            node_run_ids=node_run_ids,
                            record_node_runs=record_node_runs,
                            registry=registry,
                            upstream_input=upstream_input,
                            hitl_db_path=hitl_db_path,
                            engine_config=engine_config,
                            state=state,
                            identity_store=identity_store,
                            script_output_sink=script_output_sink,
                            exec_root=node_exec_root,
                            watchdog_ctx=watchdog_ctx,
                            interpolated_inputs=interpolated_inputs,
                            pipeline_pack=pipeline_pack,
                            resolved_inputs=resolved_inputs,
                            instance_index=attempt_instance_index,
                        )
                except BatchParked:
                    # A top-level node has one request: submit its job now (D-7) and
                    # let every other runnable node finish.
                    visited.discard(node_id)
                    parked_node_ids.add(node_id)
                    _flush_batch_requests(run_ctx)
                    continue
            _end_cancelled_branch_node(
                state,
                pipeline_id,
                storage_key,
                variable_scope_run_id,
                attempt_instance_index,
                identity_store=identity_store,
                node_run_id=node_run_ids.get(node_id),
            )
            output = execution.output
            session_id = execution.session_id
            validation_error = execution.validation_error
            node_recovered_by_watchdog = execution.recovered_by_watchdog
            node_watchdog_confidence = execution.watchdog_confidence
            node_patched_copy = execution.patched_copy
            node_repair_finding = execution.repair_finding

            if validation_error is not None:
                error_detail = json.dumps(validation_error.envelope())
                # bug-026: route through the shared terminal-failure helper
                # (arch-009) instead of inlining the triplet -- the node
                # itself produced `output` successfully, only schema
                # validation failed, so it is persisted (bug-013) and the
                # monitor pane shows what the node actually returned instead
                # of "No output recorded".
                outcome = _fail_node_terminal(
                    state,
                    identity_store,
                    pipeline_id,
                    storage_key,
                    node_id,
                    record_node_runs,
                    node_run_ids,
                    error_detail,
                    variable_scope_run_id,
                    output=output,
                    output_detail=_build_node_output_detail(
                        node, output, resolved_additional_context, None
                    ),
                    node_type=node.type.value,
                    watchdog_ctx=watchdog_ctx,
                    node=node,
                    repository_access=node_repository_access(config, node),
                    workspace_root=workspace_root,
                    db_path=hitl_db_path,
                    instance_index=attempt_instance_index,
                    patched_rerun=execution.patched_rerun,
                )
                if not outcome.recovered:
                    raise validation_error
                output = outcome.output
                session_id = outcome.session_id
                node_recovered_by_watchdog = True
                node_watchdog_confidence = outcome.confidence
                node_patched_copy = outcome.patched_copy
                node_repair_finding = outcome.repair_finding

        state.record_node_complete(
            pipeline_id,
            storage_key,
            output=output,
            session_id=session_id,
            instance_index=attempt_instance_index,
            run_id=variable_scope_run_id,
        )
        if record_node_runs and node_id in node_run_ids:
            # REQ-PIPELINE-057: persist the node's output (and type-specific
            # detail) so the run monitor can render it for completed nodes
            # instead of a generic placeholder. The agent_router node's evaluated
            # criteria is its resolved additional_context.
            raw_script_output: tuple[str, str] | None = None
            if "stdout" in script_output_sink or "stderr" in script_output_sink:
                raw_script_output = (
                    script_output_sink.get("stdout", ""),
                    script_output_sink.get("stderr", ""),
                )
            output_detail = _build_node_output_detail(
                node,
                output,
                resolved_additional_context,
                raw_script_output,
                recovered_by_watchdog=node_recovered_by_watchdog,
                watchdog_confidence=node_watchdog_confidence,
                patched_copy=node_patched_copy,
                repair_finding=node_repair_finding,
                captured_ending=captured_endings[0] if captured_endings else None,
            )
            identity_store.transition_node_run(
                node_run_ids[node_id],
                NodeRunStatus.COMPLETED,
                output=output,
                output_detail=output_detail,
            )
        last_output = output
        completed_outputs.append((node_id, output))

        # REQ-EXTENSION-026 AC-001/AC-006: a node declaring `retry:` is the
        # deciding node -- evaluate `retry.when` against its own just-stored
        # typed outputs (the earlier `_validate_and_store_outputs` call, deep
        # inside `_execute_node_with_output_retry`, is what wrote them).
        # `_condition_holds` is the same evaluator the deterministic edge
        # condition (task-03) uses, since both read a node's own typed output
        # through the identical `nodes.<id>.<key>` resolver/decoder pair.
        # `max_attempts: 0` means `attempts_used < 0` is never true, so the
        # region runs exactly once (AC-006); a `when` that never fires or an
        # exhausted budget both fall through to the normal consumer
        # activation below, which is how exhaustion reaches a terminal
        # instead of stalling or raising.
        if node.retry is not None:
            attempts_used = read_retries_used(state, variable_scope_run_id, storage_key) or 0
            if _retry_is_due(
                node.retry, attempts_used, node_output_resolver, _resolve_node_output_type
            ):
                region_ids = _retry_region_ids(config, node.retry.from_node, node_id)
                next_attempt = _next_retry_attempt(
                    region_ids, lambda region_id: node_attempt.get(region_id, 1)
                )
                region_producers = _cached_producers_by_consumer(config)
                for region_id in region_ids:
                    # A node the `when:` config gate switched off is off for
                    # the whole run -- that decision is config, not a runtime
                    # routing outcome, so re-entering the region must not
                    # resurrect it. `visited` was seeded from `skipped_ids`
                    # for exactly this reason.
                    if region_id in skipped_ids:
                        continue
                    # A node suppressed on the previous attempt (an untaken
                    # agent_router arm, or a false deterministic edge condition) may
                    # be revived only where THIS attempt actually re-derives
                    # the decision that suppressed it -- which holds exactly
                    # when every one of its producers is inside the region and
                    # so re-runs.
                    #
                    # A node suppressed by a producer OUTSIDE the region (the
                    # common case: an agent_router node upstream of `retry.from`) gets
                    # no new decision this attempt. Reviving it would let a
                    # branch the pipeline decided AGAINST execute arbitrary,
                    # possibly destructive work -- worse than the
                    # empty-string resolution the revival exists to fix. Note
                    # it is `visited`, not `never_ran`, that gates dispatch:
                    # clearing either one alone is enough to re-run the node,
                    # so such a node is skipped here entirely and keeps its
                    # whole suppressed state.
                    suppressed_now = region_id in never_ran
                    re_derivable = region_producers.get(region_id, set()) <= region_ids
                    if suppressed_now and not re_derivable:
                        continue
                    visited.discard(region_id)
                    never_ran.discard(region_id)
                    # Its stale `skipped` node_run row must not block the
                    # fresh row this attempt records. `already_recorded` is
                    # keyed by storage key, not node id.
                    region_node = node_map.get(region_id)
                    if region_node is not None:
                        region_key = _storage_key(region_node)
                        already_recorded.discard(region_key)
                        # A result taken over when this run was entered (from the run
                        # it continues, or from itself on a resume) belongs to the
                        # round that just ended; the new round executes the node.
                        completed.discard(region_key)
                        for restored_key in [
                            entry
                            for entry in restored_variables
                            if entry[0] == f"nodes.{region_key}.output"
                        ]:
                            del restored_variables[restored_key]
                    node_attempt[region_id] = next_attempt
                # A nested retry's budget is per outer attempt, not per run: without this
                # the inner region could only ever fire `max_attempts` times across the
                # whole run. A fan-out starts its branches in a fresh round. The deciding
                # node's own count is what bounds this loop, so it is not dropped.
                _forget_retry_state(run_ctx, region_ids - {node_id}, ())
                store_retries_used(state, variable_scope_run_id, storage_key, attempts_used + 1)
                ready.append(node.retry.from_node)
                continue

        # REQ-PIPELINE-126 AC-004: a node that ends the run declares its status
        # and message here, once it has completed; nothing downstream is
        # scheduled. A callee pipeline's ending reaches this loop the same way:
        # the call node completed, and the run already carries the ending.
        _declare_node_run_ending(
            node,
            runtime_variables,
            node_output_resolver,
            runtime_config,
            channel=output if _node_has_outputs_config(node) else None,
            node_output_type_resolver=_resolve_node_output_type,
        )
        if declared_run_ending() is not None:
            break

        if node.type == NodeType.AGENT_ROUTER:
            _suppress_untaken_branches(node_id)
        if _activate_consumers(
            node,
            config,
            output,
            consumers_by_upstream[node_id],
            ready,
            visited,
            pruned_ids,
            never_ran,
            node_output_resolver,
            _resolve_node_output_type,
            _apply_suppression,
        ):
            edge_taken_producers.add(node_id)

    # REQ-PIPELINE-131: a run with a node parked at a batch job has not finished. It
    # records no result, verdict or ending and moves to `waiting`, which the server
    # resumes from the job's answer; a called pipeline never reaches here parked.
    if parked_node_ids:
        if record_node_runs and (identity_store.get_run(run_id) or {}).get("status") == (
            RunStatus.RUNNING.value
        ):
            identity_store.transition_run(run_id, RunStatus.WAITING)
        return last_output

    # REQ-PIPELINE-030 AC-003 (arch-001): the declared return contract is
    # resolved HERE, against the scope this run's own nodes resolved against —
    # `runtime_variables` and the same `${nodes.*}` resolver — so there is one
    # definition of a run's scope rather than a reconstruction the caller
    # rebuilds after the fact.
    if outputs_sink is not None and config.outputs:
        callee_ending = declared_run_ending()
        outputs_sink.update(
            _collect_declared_outputs(
                config,
                runtime_variables,
                _resolve_node_output,
                runtime_config,
                # Any declared ending leaves later nodes unreached: a captured one
                # hands the call node these outputs, an uncaptured one ends the
                # caller with the callee's status. Either way an output that reads
                # an unreached node is empty, never a failure that replaces the
                # declared ending with an engine error.
                tolerate_unproduced=callee_ending is not None,
            )
        )

    # Resolve and persist the run result for the top-level invocation only:
    # a `result: true` inside a subpipeline scopes to that subpipeline (its
    # recursive invocation carries a `variable_scope_override`) and never
    # surfaces as the invoking run's result.
    if record_node_runs and variable_scope_override is None:
        run_result = _resolve_run_result(config, completed_outputs, edge_taken_producers)
        if run_result is not None:
            try:
                identity_store.set_run_result(run_id, run_result)
            except Exception as exc:  # pragma: no cover - defensive
                print(
                    f"warning: failed to persist run result for {run_id}: {exc}",
                    file=sys.stderr,
                )

    # REQ-PIPELINE-112: record whether the node the pipeline declares as deciding
    # delivery reported success. Top-level invocation only, like the run
    # result: a subpipeline's own deciding node scopes to that subpipeline. The
    # run is not stopped here -- every downstream node has already run -- and
    # the supervisor's `completed` transition settles it as `incomplete`.
    declares_delivery_verdict = any(node.delivery_verdict is not None for node in config.nodes)
    if record_node_runs and variable_scope_override is None and declares_delivery_verdict:
        identity_store.record_run_verdict(
            run_id,
            _resolve_delivery_verdict_failure(
                config, {node_id for node_id, _ in completed_outputs}, _resolve_node_output
            ),
        )

    # REQ-PIPELINE-126 AC-004: record the ending a node declared on the run
    # row, top-level invocation only. `halted` settles as the terminal
    # `incomplete` status and `completed` as `completed`; `failed` is raised
    # here, so the run fails with exactly the message the node declared.
    run_ending = declared_run_ending()
    if run_ending is not None and variable_scope_override is None:
        if record_node_runs:
            identity_store.record_run_ending(run_id, run_ending.status, run_ending.message)
        if run_ending.status == "failed":
            state.update_status(pipeline_id, "failed", current_node=None)
            raise RunEndedFailure(run_ending.message)

    # REQ-SERVER-037 AC-002: the loop drained (every reachable node reached a
    # terminal state), but the run may have been paused right at the tail
    # (e.g. a pid-less agent_router/merge node completing while the server was
    # writing `paused`). Gate once more before falling through to the
    # `completed` transition below, which `IdentityStore.transition_run`
    # rejects from `paused`.
    if run_id is not None and identity_store is not None:
        gated_status = _wait_while_run_paused(identity_store, run_id)
        if gated_status == RunStatus.CANCELLED.value:
            raise RunCancelledWhilePaused(run_id)

    state.update_status(pipeline_id, "complete", current_node=None)
    return last_output


def _dynamic_items_source(node: PipelineNode) -> tuple[str, str] | None:
    """Return the ``(node id, output key)`` a dynamic fan-out splits into items.

    Every ``${nodes.<id>.*}`` reference in a fan-out's ``input:`` map is an
    ordering edge -- the trigger waits for all of them -- but only one of
    them is the *items source*. When the map carries an ``upstream_output``
    entry that names a node, that entry is the source, by the same convention
    every other node uses ``upstream_output`` for its chain edge; the
    remaining references then exist purely to order the fan-out (and so its
    branches) after nodes whose outputs the branches consume but which sit
    downstream of the collection's own producer (REQ-EXTENSION-001
    arch-002). A map with no ``upstream_output`` reference keeps the prior
    behaviour of taking whichever single reference it carries; with several
    and no ``upstream_output`` to disambiguate, the pick was never defined,
    so it stays the arbitrary-first it always was rather than becoming a new
    startup rule that could refuse a pipeline that runs today.
    """
    upstream_reference = node.input_map.get("upstream_output")
    if upstream_reference is not None:
        named = _extract_node_refs({"upstream_output": upstream_reference})
        if len(named) == 1:
            return named[0]
    return next(iter(_extract_node_refs(node.input_map)), None)


def _split_dynamic_items(value: str) -> list[str]:
    """Split a dynamic fan-out's source value into one item per branch.

    A JSON list is taken element by element, so a producer's typed list
    output fans out over exactly its elements; any other value keeps the
    one-item-per-non-empty-line convention for plain-text producers.
    """
    try:
        decoded = json.loads(value)
    except (TypeError, ValueError):
        decoded = None
    if isinstance(decoded, list):
        elements = (item if isinstance(item, str) else json.dumps(item) for item in decoded)
        return [element.strip() for element in elements if element.strip()]
    return [line.strip() for line in value.split("\n") if line.strip()]


def _resolve_dynamic_items(
    node: PipelineNode,
    pipeline_id: str,
    state: SQLiteStateStore,
    engine_config: EngineConfig,
    node_map: dict[str, PipelineNode],
    run_scope_id: str,
) -> list[str]:
    """Resolve a dynamic fan-out's items list from its upstream node's output.

    Reads the upstream node's stored output, splits it on newlines, strips
    each line, and keeps every non-empty line as a branch context. Enforces
    the runtime arity cap once the list is materialised — startup validation
    intentionally skipped this check because N is not known until the
    upstream node has run (REQ-PIPELINE-017 AC-006).

    REQ-PIPELINE-029: ``node_map`` is required so :func:`_upstream_storage_key`
    can translate the upstream short ID into the persisted storage key
    (UUID when the upstream node declares one).

    ``run_scope_id`` scopes the upstream-output read to the current run so a
    re-triggered dynamic fan-out resolves this run's producer output rather
    than a prior run's (REQ-PIPELINE-047).

    An upstream output with no non-empty line resolves to an empty list: the
    fan-out then runs zero branches and its merge (and everything downstream)
    runs as usual (REQ-PIPELINE-126 AC-001).

    Raises:
        NodeExecutionError: If the upstream output is absent or its resolved
            length exceeds ``engine_config.max_fan_out_arity``.
    """
    source = _dynamic_items_source(node)
    upstream_id, output_key = source if source else (None, None)
    if upstream_id and output_key and output_key != DEFAULT_OUTPUT_CHANNEL:
        # A named output key (`${nodes.<id>.<key>}`) is the value the author
        # declared as the collection -- never the producer's prose `output`.
        upstream_output = state.get_variable(
            run_scope_id,
            f"nodes.{_upstream_storage_key(upstream_id, node_map)}.output",
            output_key,
        )
    else:
        upstream_output = (
            state.get_node_output(
                pipeline_id,
                _upstream_storage_key(upstream_id, node_map),
                run_id=run_scope_id,
                # The items source is a plain node, never a fan-out's qualified
                # instance key, so the highest recorded index is unambiguously its
                # latest bounded-retry attempt. Reading a fixed 0 split attempt
                # one's item list forever -- the wrong branch COUNT, which has the
                # largest blast radius of any stale-attempt read. This resolver
                # runs outside `run_pipeline`, where the attempt map is not in
                # scope, hence the latest-index form rather than an explicit index.
                instance_index=None,
            )
            if upstream_id
            else None
        )
    if upstream_output is None:
        raise NodeExecutionError(
            f"node '{node.id}': dynamic fan-out cannot resolve items — "
            f"upstream node '{upstream_id}' has no recorded output"
        )
    items = _split_dynamic_items(upstream_output)
    if len(items) > engine_config.max_fan_out_arity:
        raise NodeExecutionError(
            f"node '{node.id}': dynamic fan-out resolved arity {len(items)} "
            f"exceeds max fan-out arity {engine_config.max_fan_out_arity} "
            f"(configurable via ARTALIZED_MAX_FAN_OUT_ARITY)"
        )
    return items


def _activate_consumers(
    producer: PipelineNode,
    config: PipelineConfig,
    output: str | None,
    consumers: list[PipelineNode],
    ready: deque,
    visited: set[str],
    when_skipped: set[str],
    never_ran: set[str],
    node_output_resolver: Callable[[str, str], str | None],
    node_output_type_resolver: Callable[[str, str], str | None],
    suppress_condition_false: Callable[[set[str]], None],
) -> bool:
    """Enqueue downstream nodes whose ``input_map`` channel matches the producer output.

    For a non-agent_router producer, every consumer (all reference
    ``${nodes.producer.output}``) is activated. For an agent_router producer, the
    ``output`` value is the chosen branch key, and only consumers that
    declare ``${nodes.<producer_id>.<output>}`` in their input_map are
    activated.

    A consumer may additionally declare a deterministic edge condition on the
    param whose ``from`` names *producer* (REQ-EXTENSION-026 AC-001/AC-002,
    the ``{from, when}`` input-map object form) -- evaluated here, at the
    point the consumer would otherwise be enqueued, via
    `node_output_resolver`/`node_output_type_resolver` (mirroring the exact
    typed-value resolution `_decode_structured_inputs` already applies to a
    bare ``${nodes.*}`` reference) and `_condition_holds`. The channel filter
    runs first and the condition second: a consumer whose channel does not
    match this producer's output is simply not this producer's edge at all,
    condition or not. A consumer whose channel matches but whose condition is
    false is a runtime routing outcome exactly like an untaken `agent_router` arm --
    reported to the caller via `suppress_condition_false` (folded through the
    same `never_ran`/``skipped`` node_run suppression tail
    `_suppress_untaken_branches` uses) rather than enqueued.

    Returns ``True`` when at least one outgoing edge was traversed (a
    consumer's declared channel matched the producer's output — even one
    already visited). The run-result fallback uses this to identify sink node
    runs: traversed nodes with no traversed outgoing edge. An edge into a
    ``when_false: prune``-skipped consumer, or one suppressed by a false edge
    condition, is NOT traversed — the consumer never runs — so a producer
    whose only downstream consumers are prune-skipped or condition-suppressed
    remains a sink and stays eligible for the run-result fallback (AC-001).

    ``when_skipped`` (``pruned_ids``) deliberately excludes ``continue_ids``:
    a ``when_false: continue`` consumer always completes (with empty output),
    so the edge into it IS taken even though the consumer's own branch logic
    was skipped. Only genuinely pruned consumers make the edge untaken.
    """

    def _condition_ok(consumer: PipelineNode) -> bool:
        for condition in consumer.input_conditions.values():
            if condition.node_id != producer.id:
                continue
            if not _condition_holds(condition, node_output_resolver, node_output_type_resolver):
                return False
        return True

    if producer.type == NodeType.AGENT_ROUTER or _node_has_outputs_config(producer):
        if not output:
            return False
        edge_taken = False
        newly_suppressed: set[str] = set()
        for consumer in consumers:
            matched = any(
                nid == producer.id and key == output
                for nid, key in _extract_node_refs(consumer.input_map)
            )
            # A merge consumer may reference the chosen branch directly via its
            # ``converge`` list rather than through ``input_map`` — activate it
            # so an agent_router branch consumed only by a converge join still fires.
            if not matched and consumer.merge_inputs:
                matched = any(
                    mref.upstream_node == producer.id and mref.output_channel == output
                    for mref in consumer.merge_inputs
                )
            if not matched:
                continue
            if consumer.id not in visited and not _condition_ok(consumer):
                newly_suppressed.add(consumer.id)
                continue
            if consumer.id not in when_skipped and consumer.id not in never_ran:
                edge_taken = True
            if consumer.id not in visited:
                ready.append(consumer.id)
        if newly_suppressed:
            suppress_condition_false(newly_suppressed)
        return edge_taken
    newly_suppressed = {
        consumer.id
        for consumer in consumers
        if consumer.id not in visited and not _condition_ok(consumer)
    }
    if newly_suppressed:
        suppress_condition_false(newly_suppressed)
    for consumer in consumers:
        if consumer.id not in visited:
            ready.append(consumer.id)
    return any(
        consumer.id not in when_skipped and consumer.id not in never_ran for consumer in consumers
    )
